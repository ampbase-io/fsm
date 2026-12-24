package fsm

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"connectrpc.com/connect"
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
				if errors.Is(err, ErrFsmNotFound) || errors.Is(err, ErrStartAborted) {
					t.Errorf("a run that may exist is also reported as none: %v", err)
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

// startWrites names the writes of a START of run, in order.
func startWrites(s *objectStore, run Run) map[string]string {
	return map[string]string{
		"lock":     "PUT " + s.lockKey(run),
		"event":    "PUT " + s.eventPrefix(run.ID, run.Action, run.StartVersion),
		"link":     "PUT " + s.childKey(run.Parent, run.StartVersion),
		"manifest": "PUT " + s.manifestKey(run.StartVersion),
	}
}

// faulted is a node whose first request under a prefix meets a fault: an event's key is not known
// before it is sent, so the wire cannot name it.
func (h *nodeHarness) faulted(prefix string, configure func(*ObjectStorageConfig), fault func(*http.Request, sender) (*http.Response, error)) *objectStore {
	h.t.Helper()
	var met atomic.Bool
	return h.open(func(cfg *ObjectStorageConfig) {
		if configure != nil {
			configure(cfg)
		}
		cfg.Client = s3.New(cfg.Client.Options(), func(o *s3.Options) {
			next := o.HTTPClient
			o.HTTPClient = smithyhttp.ClientDoFunc(func(req *http.Request) (*http.Response, error) {
				if strings.HasPrefix(requestName(req, h.s3.Bucket()), prefix) && met.CompareAndSwap(false, true) {
					return fault(req, next.Do)
				}
				return next.Do(req)
			})
		})
	})
}

// leftOf is what a START of run left besides its manifest or its record: its lock, events and link.
func (h *nodeHarness) leftOf(run Run) (left []string) {
	h.t.Helper()
	left = append(left, listed(h.t, h.peer, h.peer.eventPrefix(run.ID, run.Action, run.StartVersion))...)
	left = append(left, listed(h.t, h.peer, h.peer.childPrefix(run.Parent))...)
	if hold, err := h.peer.lockOwner(context.Background(), h.peer.lockKey(run)); err == nil && hold.version == run.StartVersion {
		left = append(left, hold.key)
	}
	return left
}

func childRun(id string) Run {
	run := deployRun(id)
	run.Parent = ulid.Make()
	return run
}

// checkAborted verifies a START of run ended aborted by its starter, with storage's error still to be
// found in it, and that nothing of it is left but its record and one marker.
func (h *nodeHarness) checkAborted(run Run, err error) {
	h.t.Helper()
	if !errors.Is(err, ErrStartAborted) {
		h.t.Fatalf("the START = %v, want ErrStartAborted", err)
	}
	if _, ok := errors.AsType[*smithyhttp.ResponseError](err); !ok {
		h.t.Errorf("the START lost what storage answered: %v", err)
	}
	record := h.abortOf(run)
	if record.GetAbortCause() != fsmv1.StartAbortCause_START_ABORT_CAUSE_STARTER || string(record.GetParent()) != string(optionalVersionBytes(run.Parent)) {
		h.t.Errorf("the record is %v, want its starter's, with its parent", record)
	}
	if got, want := h.markers(), []string{h.peer.archiveDueKey(record.GetCompletionStamp(), run.StartVersion)}; !slices.Equal(got, want) {
		h.t.Errorf("the markers are %q, want %q", got, want)
	}
	if left := h.leftOf(run); len(left) != 0 {
		h.t.Errorf("the START left %q", left)
	}
}

// TestFailedStartIsAborted fails each write of a START in turn, before it lands or after, and has
// another START of the resource follow at once.
func TestFailedStartIsAborted(t *testing.T) {
	t.Parallel()
	for _, write := range []string{"lock", "event", "link", "manifest"} {
		for name, fault := range map[string]func(*http.Request, sender) (*http.Response, error){
			"not landed": answers(unanswered, ""),
			"landed":     losesAnswer(unanswered),
		} {
			for _, unowned := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/unowned=%t", write, name, unowned), func(t *testing.T) {
					t.Parallel()
					h := newNodeHarness(t)
					run := childRun("failed")
					self := h.faulted(startWrites(h.peer, run)[write], nil, fault)

					sent := h.sentBy(func() {
						err := startOutcome(self, &run, unowned)
						// A lock that landed is found to be this START's own, and a manifest that did
						// refuses the abort: either way the run exists.
						if name == "landed" && (write == "lock" || write == "manifest") {
							if err != nil {
								t.Errorf("the START = %v, want it committed", err)
							}
							if owns(self, run.StartVersion) == unowned {
								t.Errorf("holds a lease on the run: %t", unowned)
							}
							return
						}
						h.checkAborted(run, err)
						if owns(self, run.StartVersion) {
							t.Error("the START holds a lease on a run that does not exist")
						}
						next := deployRun(run.ID)
						if err := startOutcome(h.peer, &next, true); err != nil {
							t.Errorf("the next START: %v", err)
						}
					})
					// Everything but the manifest, the record and marker, the lock's read; then what it
					// wrote is deleted.
					if write == "manifest" && name == "not landed" {
						if n := countRequests(slices.DeleteFunc(sent, aboutNodes)); n.puts != 5 || n.gets != 1 || n.deletes != 3 {
							t.Errorf("the START sent %+v: %q", n, sent)
						}
					}
				})
			}
		}
	}
}

// TestStorageLostDuringStart takes storage away from each write of a START on, which is also what
// a process that dies there leaves. Only a START that sent its manifest's create does not know. When
// storage is back, a scan leaves the record and one marker, or finds there was no run at all.
func TestStorageLostDuringStart(t *testing.T) {
	t.Parallel()
	for _, write := range []string{"lock", "event", "link", "manifest"} {
		for _, landed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/landed=%t", write, landed), func(t *testing.T) {
				t.Parallel()
				h := newNodeHarness(t)
				run := oldRun(t, "lost")
				run.Parent = ulid.Make()
				self := h.faulted(startWrites(h.peer, run)[write], nil, func(req *http.Request, send sender) (*http.Response, error) {
					if landed {
						if _, err := send(req); err != nil {
							return nil, err
						}
					}
					h.wire.refuse("")
					return reply(req, unanswered, ""), nil
				})

				err := startOutcome(self, &run, false)
				_, unknown := errors.AsType[*StartUnknownError](err)
				if err == nil || errors.Is(err, ErrStartAborted) || unknown != (write == "manifest") {
					t.Errorf("the START = %v", err)
				}
				h.wire.allow()

				claimed, err := h.peer.claimRuns(context.Background(), []fsmKey{deployKey})
				if err != nil {
					t.Fatalf("the scan: %v", err)
				}
				if write == "manifest" && landed {
					if !h.lockHeld(run) || len(claimed) != 0 {
						t.Errorf("the lock is held: %t, claimed %v; want the live node's run left alone", h.lockHeld(run), claimed)
					}
					return
				}
				if h.lockHeld(run) || len(claimed) != 0 {
					t.Errorf("the lock is held: %t, claimed %v", h.lockHeld(run), claimed)
				}
				if children, err := h.peer.Children(context.Background(), run.Parent); err != nil || len(children) != 0 {
					t.Errorf("the parent has children %v (%v)", children, err)
				}
				if want := write != "lock" || landed; (len(h.markers()) == 1) != want {
					t.Errorf("the markers are %q", h.markers())
				}
			})
		}
	}
}

// TestStartersAbortFails fails the writes of the abort itself.
func TestStartersAbortFails(t *testing.T) {
	t.Parallel()

	t.Run("record landed unanswered", func(t *testing.T) {
		t.Parallel()
		h := newNodeHarness(t)
		run := childRun("abort")
		h.next(putRun(run), answers(unanswered, ""))
		h.nth(putRun(run), 2, losesAnswer(unanswered))
		h.checkAborted(run, startOutcome(h.self, &run, false))
	})

	t.Run("record refused before the commit", func(t *testing.T) {
		t.Parallel()
		h := newNodeHarness(t)
		run := childRun("abort")
		h.next(startWrites(h.self, run)["link"], answers(unanswered, ""))
		h.down(putRun(run))
		err := startOutcome(h.self, &run, false)
		if _, unknown := errors.AsType[*StartUnknownError](err); err == nil || unknown || errors.Is(err, ErrStartAborted) {
			t.Errorf("the START = %v, want storage's error alone", err)
		}
		if !strings.Contains(err.Error(), "may stay locked") {
			t.Errorf("the START does not say its resource may stay locked: %v", err)
		}
		if !h.lockHeld(run) {
			t.Error("the lock went with nothing at the version")
		}
	})

	t.Run("marker", func(t *testing.T) {
		t.Parallel()
		h := newNodeHarness(t)
		run := childRun("abort")
		h.next(putRun(run), answers(unanswered, ""))
		h.wire.refuse("PUT " + h.self.archiveDuePrefix())
		if err := startOutcome(h.self, &run, false); !errors.Is(err, ErrStartAborted) {
			t.Errorf("the START = %v, want ErrStartAborted", err)
		}
		if len(h.leftOf(run)) != 3 {
			t.Errorf("left %q, want the lock, the event and the link", h.leftOf(run))
		}
		h.wire.allow()
		h.claim()
		if h.lockHeld(run) || len(h.markers()) != 1 {
			t.Errorf("after a scan the lock is held: %t, and the markers are %q", h.lockHeld(run), h.markers())
		}
	})

	t.Run("deletes", func(t *testing.T) {
		t.Parallel()
		h := newNodeHarness(t)
		run := childRun("abort")
		h.next(putRun(run), answers(unanswered, ""))
		h.wire.refuse("DELETE " + h.self.eventPrefix(run.ID, run.Action, run.StartVersion))
		if err := startOutcome(h.self, &run, false); !errors.Is(err, ErrStartAborted) {
			t.Errorf("the START = %v, want ErrStartAborted", err)
		}
		if h.lockHeld(run) || len(h.markers()) != 1 || len(h.leftOf(run)) != 1 {
			t.Errorf("the lock is held: %t; markers %q; left %q", h.lockHeld(run), h.markers(), h.leftOf(run))
		}
	})
}

// TestFailedEventWaitsForTheLink fails a START's event while its link is on its way: until that has
// returned, nothing is aborted, deleted or released.
func TestFailedEventWaitsForTheLink(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := childRun("waits")
	writes := startWrites(h.peer, run)
	returned := make(chan struct{})
	h.next(writes["link"], func(req *http.Request, send sender) (*http.Response, error) {
		defer close(returned)
		before := len(h.wire.all())
		time.Sleep(200 * time.Millisecond)
		if sent := h.wire.all()[before:]; slices.ContainsFunc(sent, func(r string) bool {
			return strings.Contains(r, run.StartVersion.String()) || strings.HasPrefix(r, "DELETE")
		}) {
			t.Errorf("sent beside the link: %q", sent)
		}
		return send(req)
	})
	self := h.faulted(writes["event"], nil, answers(unanswered, ""))
	err := startOutcome(self, &run, false)
	<-returned
	h.checkAborted(run, err)
}

// TestLateLockBlocksNobody has the create of a START's lock land after the START gave up, on a free
// resource and behind the run that had it. The version is used up by then, so the next START clears
// the lock at once.
func TestLateLockBlocksNobody(t *testing.T) {
	t.Parallel()
	for _, held := range []bool{false, true} {
		t.Run(fmt.Sprintf("held=%t", held), func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			var holder Run
			if held {
				holder = startRun(t, h.peer, "late")
			}
			run := deployRun("late")
			h.next("PUT "+h.self.lockKey(run), answers(unanswered, ""))

			err := startOutcome(h.self, &run, false)
			running, ok := errors.AsType[*AlreadyRunningError](err)
			switch {
			case !held:
				h.checkAborted(run, err)
			case !ok || running.Version != holder.StartVersion || errors.Is(err, ErrStartAborted):
				t.Errorf("the START = %v, want the holder named and nothing else", err)
			default:
				h.abortOf(run)
				finishRun(t, h.peer, holder)
			}

			putLock(t, h.peer, h.peer.lockKey(run), run.StartVersion)
			next := deployRun("late")
			if err := startOutcome(h.self, &next, false); err != nil {
				t.Errorf("the next START: %v", err)
			}
		})
	}
}

// TestHungLockNamesTheHolder never answers the create of a START's lock on a resource that is taken.
// What comes after has time of its own, so the START still says whose the resource is.
func TestHungLockNamesTheHolder(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	holder := startRun(t, h.peer, "held")
	self := h.open(func(cfg *ObjectStorageConfig) { cfg.LeaseTimeout = 300 * time.Millisecond })
	run := deployRun("held")
	h.next("PUT "+self.lockKey(run), func(req *http.Request, _ sender) (*http.Response, error) {
		<-req.Context().Done()
		return nil, req.Context().Err()
	})
	err := startOutcome(self, &run, true)
	if running, ok := errors.AsType[*AlreadyRunningError](err); !ok || running.Version != holder.StartVersion {
		t.Errorf("the START = %v, want the holder %s named", err, holder.StartVersion)
	}
}

// TestRefusedStartWritesNothingMore verifies a START told by storage that another run has the
// resource leaves no record: nothing of it can be there.
func TestRefusedStartWritesNothingMore(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	startRun(t, h.peer, "taken")
	run := deployRun("taken")
	sent := h.sentBy(func() {
		if _, running := errors.AsType[*AlreadyRunningError](startOutcome(h.self, &run, false)); !running {
			t.Error("the START was not told of the run")
		}
	})
	if n := countRequests(sent); n.puts != 1 || n.gets != 2 || n.deletes != 0 {
		t.Errorf("the START sent %q, want the lock's create and two reads", sent)
	}
}

// TestMalformedLockIsNotOurs verifies a START refused by a lock that was read and names no run leaves
// nothing: the lock is not its own, and a START sent again and again would store a record each time.
func TestMalformedLockIsNotOurs(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := deployRun("malformed")
	seed(t, h.s3, h.self.lockKey(run), []byte("not a lock"))
	var err error
	sent := h.sentBy(func() { err = startOutcome(h.self, &run, false) })
	if _, running := errors.AsType[*AlreadyRunningError](err); err == nil || running || errors.Is(err, ErrStartAborted) {
		t.Errorf("the START = %v, want the lock's error", err)
	}
	if n := countRequests(sent); n.puts != 1 || n.gets != 1 || n.deletes != 0 {
		t.Errorf("the START sent %q, want the lock's create and its read", sent)
	}
	if n := h.violations(violationLock); n != 1 {
		t.Errorf("%d violations counted, want 1", n)
	}
}

// TestUnreadableLockMayBeOurs verifies a START whose lock is taken and cannot be read uses its version
// up: the lock may be its own, sent twice by the client.
func TestUnreadableLockMayBeOurs(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := deployRun("unreadable")
	h.next("PUT "+h.self.lockKey(run), losesAnswer(http.StatusInternalServerError))
	h.next("GET "+h.self.lockKey(run), answers(unanswered, ""))
	h.checkAborted(run, startOutcome(h.self, &run, false))
}

// TestHungAbortDoesNotHideACommit never answers the abort of a START whose manifest landed. The
// read that decides has time of its own, and finds the run.
func TestHungAbortDoesNotHideACommit(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := deployRun("hung")
	h.next(putRun(run), losesAnswer(unanswered))
	h.nth(putRun(run), 2, func(req *http.Request, _ sender) (*http.Response, error) {
		<-req.Context().Done()
		return nil, req.Context().Err()
	})
	if err := startOutcome(h.self, &run, false); err != nil {
		t.Errorf("the START = %v, want it committed", err)
	}
	if !owns(h.self, run.StartVersion) {
		t.Error("the START holds no lease")
	}
}

// TestStartOutcomesOverRPC verifies the codes a client tells a START's failures apart by, whatever
// storage error is behind them, and that an unknown one names the version to wait on.
func TestStartOutcomesOverRPC(t *testing.T) {
	t.Parallel()
	version := ulid.Make()
	behind := fmt.Errorf("%w: storage said \xff", ErrNodeUnregistered)

	err := startError(&StartUnknownError{Version: version, Err: behind})
	connErr, ok := errors.AsType[*connect.Error](err)
	if !ok || connErr.Code() != connect.CodeUnknown || len(connErr.Details()) != 1 {
		t.Fatalf("an unknown START = %v, want unknown with a detail", err)
	}
	detail, err := connErr.Details()[0].Value()
	if response, ok := detail.(*fsmv1.StartResponse); err != nil || !ok || response.GetVersion() != version.String() {
		t.Errorf("the detail is %v (%v), want the version", detail, err)
	}
	if !utf8.ValidString(connErr.Message()) {
		t.Error("the message is not valid UTF-8, which does not marshal")
	}

	// The record keeps why for an operator. A client waiting gets no more than the outcome.
	err = (&adminServer{m: &Manager{logger: slog.New(slog.DiscardHandler)}}).waitError(context.Background(), version, &startAborted{record: abortRecordOf(deployRun("aborted"))})
	if connect.CodeOf(err) != connect.CodeAborted || strings.Contains(err.Error(), "gave up") {
		t.Errorf("Wait on an aborted START = %v, want aborted and no detail", err)
	}

	err = startError(&startAborted{record: abortRecordOf(deployRun("aborted")), cause: behind})
	if connect.CodeOf(err) != connect.CodeAborted {
		t.Errorf("an aborted START = %v, want aborted", err)
	}
}

// TestStartResumedAfterItsArchive stalls a START before its event while its version is aborted and
// the archive pass collects the abort, marker and all. What the START writes when it goes on is led
// to by nothing, so it has to clean up itself.
func TestStartResumedAfterItsArchive(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := oldRun(t, "resumed")
	run.Parent = ulid.Make()
	self := h.faulted(startWrites(h.peer, run)["event"], nil, after(func() {
		if _, err := h.peer.claimRuns(context.Background(), []fsmKey{deployKey}); err != nil {
			t.Errorf("the scan: %v", err)
		}
		marker := h.peer.archiveDueKey(h.abortOf(run).GetCompletionStamp(), run.StartVersion)
		if got, err := visit(h.peer, marker); got != archiveAborted || err != nil {
			t.Errorf("the pass made %q of the marker (%v)", got, err)
		}
	}))
	if err := startOutcome(self, &run, false); !errors.Is(err, ErrStartAborted) {
		t.Errorf("the START = %v, want ErrStartAborted", err)
	}
	if left := h.leftOf(run); len(left) != 0 {
		t.Errorf("the START left %q", left)
	}
	if got, want := h.markers(), []string{h.peer.archiveDueKey(h.abortOf(run).GetCompletionStamp(), run.StartVersion)}; !slices.Equal(got, want) {
		t.Errorf("the markers are %q, want %q for what may land yet", got, want)
	}
}

// TestStartOverAnotherRecord sends a START whose version's key is taken by a record that is not its
// run's. It says nothing about the START's create once that was sent: the record may be its own run's,
// damaged since. A START that never sent it has no run, whatever is there. The record is not written
// over, and is reported.
func TestStartOverAnotherRecord(t *testing.T) {
	t.Parallel()
	another := func(change func(m *fsmv1.RunManifest, version []byte)) func(*testing.T, *nodeHarness, Run) []byte {
		return func(t *testing.T, h *nodeHarness, run Run) []byte {
			other := mustManifest(t, h.peer, h.unowned("other").StartVersion)
			change(other, versionBytes(run.StartVersion))
			return objectOf(t, other)
		}
	}
	records := map[string]func(t *testing.T, h *nodeHarness, run Run) []byte{
		"another's run":            another(func(m *fsmv1.RunManifest, version []byte) { m.RunVersion = version }),
		"a run of another version": another(func(*fsmv1.RunManifest, []byte) {}),
		"another's abort": func(t *testing.T, _ *nodeHarness, run Run) []byte {
			run.ID = "other"
			return objectOf(t, abortRecordOf(run))
		},
		"garbage": func(*testing.T, *nodeHarness, Run) []byte { return []byte{0xff} },
	}
	for name, stored := range records {
		for fault, tc := range map[string]struct {
			place   func(h *nodeHarness, run Run)
			unknown bool
		}{
			// The abort is not tried: the manifest's create was refused.
			"create refused": {func(*nodeHarness, Run) {}, true},
			// The abort's create, the second, is refused by the record.
			"create not answered": {func(h *nodeHarness, run Run) { h.next(putRun(run), answers(unanswered, "")) }, true},
			"create not sent": {func(h *nodeHarness, run Run) {
				h.wire.refuse("PUT " + h.self.eventPrefix(run.ID, run.Action, run.StartVersion))
			}, false},
		} {
			t.Run(name+"/"+fault, func(t *testing.T) {
				t.Parallel()
				h := newNodeHarness(t)
				run := deployRun("taken")
				body := stored(t, h, run)
				seed(t, h.s3, h.self.manifestKey(run.StartVersion), body)
				tc.place(h, run)

				err := startOutcome(h.self, &run, false)
				if _, unknown := errors.AsType[*StartUnknownError](err); err == nil || unknown != tc.unknown {
					t.Errorf("the START = %v, want unknown %t", err, tc.unknown)
				}
				if errors.Is(err, ErrStartAborted) || tc.unknown && errors.Is(err, errLockMismatch) {
					t.Errorf("the START = %v, which passes for an answer", err)
				}
				if owns(h.self, run.StartVersion) {
					t.Error("the START holds a lease")
				}
				if n := h.violations(violationLock); n != 1 {
					t.Errorf("%d violations counted, want 1", n)
				}
				if got := objectAt(t, h.s3, h.self.manifestKey(run.StartVersion)); !slices.Equal(got, body) || len(h.markers()) != 0 {
					t.Error("the record was written over, or marked")
				}
			})
		}
	}
}
