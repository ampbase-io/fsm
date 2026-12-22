package fsm

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/oklog/ulid/v2"
)

// startOutcome sends a START of run from s, which is unowned or this node's.
func startOutcome(s *objectStore, run *Run, unowned bool) error {
	return appendStartedWith(s, run, &startRecord{Resource: []byte("{}"), Transitions: []string{"created", "done"}, Unowned: unowned})
}

func deployRun(id string) Run {
	return Run{ID: id, StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
}

// lockHeld reports whether the run's lock is stored.
func (h *nodeHarness) lockHeld(run Run) bool {
	h.t.Helper()
	_, _, err := h.peer.getObject(context.Background(), h.peer.lockKey(run))
	if err != nil && !errors.Is(err, ErrFsmNotFound) {
		h.t.Fatalf("failed to read the lock: %v", err)
	}
	return err == nil
}

// TestCommittedStartStaysCommitted verifies a START whose manifest landed and whose answer was lost
// succeeds, whoever owns the run by the time its starter reads it back and whatever became of it. The
// starter has the lease only if the manifest still names it, whether or not the client sends the
// create again.
func TestCommittedStartStaysCommitted(t *testing.T) {
	t.Parallel()
	for _, answer := range []struct {
		name   string
		status int
	}{
		{"sent again", http.StatusInternalServerError},
		{"not sent again", unanswered},
	} {
		for _, unowned := range []bool{false, true} {
			for _, since := range []string{"untouched", "claimed", "finished"} {
				t.Run(fmt.Sprintf("%s/unowned=%t/%s", answer.name, unowned, since), func(t *testing.T) {
					t.Parallel()
					h := newNodeHarness(t)
					run := deployRun("committed")
					h.next(putRun(run), func(req *http.Request, send sender) (*http.Response, error) {
						if _, err := send(req); err != nil {
							return nil, err
						}
						h.takenByPeer(run, since)
						return reply(req, answer.status, ""), nil
					})

					if err := startOutcome(h.self, &run, unowned); err != nil {
						t.Errorf("the START committed and returned %T: %v", err, err)
					}
					if got, want := owns(h.self, run.StartVersion), !unowned && since == "untouched"; got != want {
						t.Errorf("the starter holds the lease: %t, want %t", got, want)
					}
					if got, want := h.lockHeld(run), since != "finished"; got != want {
						t.Errorf("the lock is held: %t, want %t", got, want)
					}
				})
			}
		}
	}
}

// takenByPeer has the peer claim the run, once self is fenced, and finish it if since says so.
func (h *nodeHarness) takenByPeer(run Run, since string) {
	h.t.Helper()
	if since == "untouched" {
		return
	}
	h.rewriteNode("self", func(l *fsmv1.NodeLiveness) { l.Fenced = true })
	claimed, err := h.peer.claimRuns(context.Background(), []fsmKey{deployKey})
	if err != nil || len(claimed) != 1 {
		h.t.Errorf("the peer claimed %v (err=%v), want the run", claimed, err)
		return
	}
	if since == "claimed" {
		return
	}
	run.token = claimed[0].resource.token
	if err := appendFinished(h.peer, run); err != nil {
		h.t.Errorf("the peer failed to finish the run: %v", err)
	}
}

// TestUnsettledStartIsUnknown verifies a START that cannot learn what became of its manifest's create
// says so, names its version, and keeps the lock for whoever settles it.
func TestUnsettledStartIsUnknown(t *testing.T) {
	t.Parallel()
	for name, storage := range map[string]func(*nodeHarness, Run){
		"landed, and cannot be read": func(h *nodeHarness, run Run) {
			h.next(putRun(run), func(req *http.Request, send sender) (*http.Response, error) {
				if _, err := send(req); err != nil {
					return nil, err
				}
				return reply(req, unanswered, ""), nil
			})
			h.down(getRun(run))
		},
		"may yet land, and nothing is there": func(h *nodeHarness, run Run) { h.down(putRun(run)) },
	} {
		for _, unowned := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/unowned=%t", name, unowned), func(t *testing.T) {
				t.Parallel()
				h := newNodeHarness(t)
				run := deployRun("unknown")
				storage(h, run)

				err := startOutcome(h.self, &run, unowned)
				unknown, ok := errors.AsType[*StartUnknownError](err)
				switch {
				case !ok:
					t.Errorf("the START returned %T, want a StartUnknownError: %v", err, err)
				case unknown.Version != run.StartVersion:
					t.Errorf("the error names %s, want %s", unknown.Version, run.StartVersion)
				}
				if owns(h.self, run.StartVersion) {
					t.Error("the starter holds a lease on a run it does not know exists")
				}
				if !h.lockHeld(run) {
					t.Error("the lock was released")
				}
			})
		}
	}
}

// TestHungCreateIsSettled verifies a START returns although its manifest's create is never answered,
// with what became of it: here, that the run exists.
func TestHungCreateIsSettled(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	self := h.open(func(cfg *ObjectStorageConfig) { cfg.LeaseTimeout = 300 * time.Millisecond })
	run := deployRun("hung")
	over := make(chan struct{})
	defer close(over)
	h.next(putRun(run), func(req *http.Request, send sender) (*http.Response, error) {
		if _, err := send(req); err != nil {
			return nil, err
		}
		select {
		case <-req.Context().Done():
			return nil, req.Context().Err()
		case <-over:
			return nil, errors.New("the test is over")
		}
	})

	returned := make(chan error, 1)
	go func() {
		started := run
		returned <- startOutcome(self, &started, false)
	}()
	if err := within(t, returned, 5*time.Second, "the START to return"); err != nil {
		t.Errorf("the START committed and returned %T: %v", err, err)
	}
}

// TestStartWritesEventAndLinkTogether verifies a child's START event and its parent's link are in
// flight at once, and that the manifest is created only when both have landed.
func TestStartWritesEventAndLinkTogether(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := deployRun("child")
	run.Parent = ulid.Make()

	linkSent := make(chan struct{})
	h.next("PUT "+h.self.childKey(run.Parent, run.StartVersion), after(func() { close(linkSent) }))
	together := false
	// The event's key is not known before it is sent, so no fault on the wire can name it.
	events := "PUT " + h.self.eventPrefix(run.ID, run.Action, run.StartVersion)
	self := h.open(func(cfg *ObjectStorageConfig) {
		cfg.Client = s3.New(cfg.Client.Options(), func(o *s3.Options) {
			next := o.HTTPClient
			o.HTTPClient = smithyhttp.ClientDoFunc(func(req *http.Request) (*http.Response, error) {
				if strings.HasPrefix(requestName(req, h.s3.Bucket()), events) {
					select {
					case <-linkSent:
						together = true
					case <-time.After(2 * time.Second):
					}
				}
				return next.Do(req)
			})
		})
	})
	h.next(putRun(run), func(req *http.Request, send sender) (*http.Response, error) {
		children, err := h.peer.listChildren(context.Background(), run.Parent)
		if err != nil || len(children) != 1 {
			t.Errorf("the manifest is created over links %v (err=%v)", children, err)
		}
		return send(req)
	})

	if err := startOutcome(self, &run, false); err != nil {
		t.Fatalf("the START failed: %v", err)
	}
	if !together {
		t.Error("the link was not sent until the event had been answered")
	}
}
