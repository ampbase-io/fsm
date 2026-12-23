package fsm

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
	"google.golang.org/protobuf/proto"
)

// TestNoWriteOverAnotherGeneration verifies every write this node makes to a manifest is refused by
// one of another storage generation, or of none, whose ownership is still this node's: nothing in
// the protocol writes that. The run is stopped here, the violation counted, and no node takes the run.
func TestNoWriteOverAnotherGeneration(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	// held is a write to a run this node holds, whose manifest was changed before it.
	held := func(write func(*objectStore, Run) error) func(*testing.T, *nodeHarness, func(*fsmv1.RunManifest)) (Run, error) {
		return func(t *testing.T, h *nodeHarness, change func(*fsmv1.RunManifest)) (Run, error) {
			run := startRun(t, h.self, "changed")
			h.rewriteRun(run.StartVersion, change)
			return run, write(h.self, run)
		}
	}
	// landing changes the manifest between a write's landing and its answer, which is status.
	landing := func(h *nodeHarness, run Run, status int, change func(*fsmv1.RunManifest)) {
		h.next(putRun(run), func(req *http.Request, send sender) (*http.Response, error) {
			if _, err := send(req); err != nil {
				return nil, err
			}
			h.rewriteRun(run.StartVersion, change)
			return reply(req, status, ""), nil
		})
	}
	started := func(unowned bool) func(*testing.T, *nodeHarness, func(*fsmv1.RunManifest)) (Run, error) {
		return func(_ *testing.T, h *nodeHarness, change func(*fsmv1.RunManifest)) (Run, error) {
			run := Run{ID: "changed", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
			landing(h, run, http.StatusPreconditionFailed, change)
			start := &startRecord{Resource: []byte("{}"), Transitions: []string{"created", "done"}, Unowned: unowned}
			if err := appendStartedWith(h.self, &run, start); err != nil {
				return run, fmt.Errorf("the run exists, and its start returned: %v", err)
			}
			return run, ErrLeaseLost // the slot tells, and it has no caller to
		}
	}

	for name, write := range map[string]func(*testing.T, *nodeHarness, func(*fsmv1.RunManifest)) (Run, error){
		"complete": held(appendComplete),
		"finish":   held(appendFinished),
		"running":  held(func(s *objectStore, run Run) error { return s.SetRunning(ctx, run) }),
		"settle": held(func(s *objectStore, run Run) error {
			return s.cancelOwnedRun(ctx, run.token, errors.New("stop"))
		}),
		"release": held(func(s *objectStore, run Run) error {
			s.releaseLease(ctx, acquisitionFor(run), 0)
			return ErrLeaseLost // it has no caller to tell
		}),
		"start":         started(false),
		"unowned start": started(true),
		"claim": func(_ *testing.T, h *nodeHarness, change func(*fsmv1.RunManifest)) (Run, error) {
			run := h.unowned("changed")
			landing(h, run, unanswered, change)
			if claimed := h.claim(); len(claimed) != 0 {
				return run, fmt.Errorf("claimed %v", claimed)
			}
			return run, ErrLeaseLost
		},
	} {
		for _, generation := range []int32{0, storageGeneration + 1} {
			t.Run(fmt.Sprintf("%s over generation %d", name, generation), func(t *testing.T) {
				t.Parallel()
				h := newNodeHarness(t)
				var changed *fsmv1.RunManifest
				run, err := write(t, h, func(m *fsmv1.RunManifest) {
					m.Generation = generation
					changed = proto.Clone(m).(*fsmv1.RunManifest)
				})
				if !errors.Is(err, ErrLeaseLost) {
					t.Errorf("the write returned %v, want a lost lease", err)
				}
				if counted := h.violations(violationOwnership); counted != 1 {
					t.Errorf("%d violations counted, want 1", counted)
				}

				h.claim()
				if _, err := h.peer.claimRuns(ctx, []fsmKey{deployKey}); err != nil {
					t.Fatal(err)
				}
				if got := slot(h.self, run.StartVersion); got != leaseFree {
					t.Errorf("the slot is %v, want it free", got)
				}
				after := mustManifest(t, h.peer, run.StartVersion)
				after.UpdatedAt = changed.GetUpdatedAt() // set by the change's own write
				if !proto.Equal(after, changed) {
					t.Errorf("the manifest went from %v to %v", changed, after)
				}
			})
		}
	}
}

// TestChangedQueuedRunFreesItsSlot verifies a queued run stopped because its manifest is no longer
// valid gives its queue slot back: no node will take the run, and the slot with it.
func TestChangedQueuedRunFreesItsSlot(t *testing.T) {
	t.Parallel()
	for name, write := range map[string]func(*objectStore, Run) error{
		"complete": appendComplete,
		"finish":   appendFinished,
		"running":  func(s *objectStore, run Run) error { return s.SetRunning(context.Background(), run) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := startQueuedRun(t, h.peer, "changed", "deploys")
			claimed := h.claim()
			if len(claimed) != 1 {
				t.Fatalf("claimed %v, want the run", claimed)
			}
			run.token = claimed[0].resource.token
			h.rewriteRun(run.StartVersion, func(m *fsmv1.RunManifest) { m.Generation++ })
			if err := write(h.self, run); !errors.Is(err, ErrLeaseLost) {
				t.Errorf("the write returned %v, want a lost lease", err)
			}
			q, _, err := h.peer.getQueue(context.Background(), "deploys")
			if err != nil || len(q.GetJobs()) != 0 {
				t.Errorf("the roster keeps %v (err=%v)", q.GetJobs(), err)
			}
		})
	}
}

// TestChangedFinishedRunStaysFinished verifies a FINISH that landed is the run's outcome whatever the
// manifest's generation has become since: its writer is refused only over an unfinished run.
func TestChangedFinishedRunStaysFinished(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := startRun(t, h.self, "finished")
	h.next(putRun(run), func(req *http.Request, send sender) (*http.Response, error) {
		if _, err := send(req); err != nil {
			return nil, err
		}
		h.rewriteRun(run.StartVersion, func(m *fsmv1.RunManifest) { m.Generation++ })
		return reply(req, http.StatusPreconditionFailed, ""), nil
	})
	if err := appendFinished(h.self, run); err != nil {
		t.Errorf("the FINISH that landed returned %v", err)
	}
	if _, err := h.peer.readHistory(context.Background(), run.StartVersion); err != nil {
		t.Errorf("the run was not cleaned up: %v", err)
	}
}

// TestChangedRunFreesItsSlotWhenStopped verifies the slot is given back even if the run's context
// ends as its manifest is found invalid.
func TestChangedRunFreesItsSlotWhenStopped(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := startQueuedRun(t, h.peer, "changed", "deploys")
	claimed := h.claim()
	if len(claimed) != 1 {
		t.Fatalf("claimed %v, want the run", claimed)
	}
	run.token = claimed[0].resource.token
	h.rewriteRun(run.StartVersion, func(m *fsmv1.RunManifest) { m.Generation++ })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.next("GET fsm/queues/deploys", after(cancel))
	if err := h.self.SetRunning(ctx, run); !errors.Is(err, ErrLeaseLost) {
		t.Errorf("SetRunning returned %v, want a lost lease", err)
	}
	q, _, err := h.peer.getQueue(context.Background(), "deploys")
	if err != nil || len(q.GetJobs()) != 0 {
		t.Errorf("the roster keeps %v (err=%v)", q.GetJobs(), err)
	}
}

// TestMisnamedManifestIsAViolation verifies a claim pass that finds a manifest naming no run, or
// another, counts it and leaves it, and goes on to the runs it can take.
func TestMisnamedManifestIsAViolation(t *testing.T) {
	t.Parallel()
	for name, body := range map[string]func(*testing.T, *nodeHarness) []byte{
		"empty": func(*testing.T, *nodeHarness) []byte { return nil },
		"another run's": func(t *testing.T, h *nodeHarness) []byte {
			b, err := proto.Marshal(mustManifest(t, h.peer, h.unowned("other").StartVersion))
			if err != nil {
				t.Fatal(err)
			}
			return b
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run, want := h.unowned("misnamed"), body(t, h)
			key := "fsm/runs/" + run.StartVersion.String()
			h.replace(key, want)
			fine := h.unowned("fine")

			taken := false
			for _, c := range h.claim() {
				taken = taken || c.resource.version == fine.StartVersion
			}
			if !taken {
				t.Error("the pass did not claim the other run")
			}
			if counted := h.violations(violationLock); counted != 1 {
				t.Errorf("%d violations counted, want 1", counted)
			}
			if got := objects(t, h.s3)[key]; string(got) != string(want) {
				t.Errorf("the manifest was written over with %q", got)
			}
		})
	}
}

// TestMisnamedManifestStopsItsRun verifies a run whose manifest is found empty, or not to decode, stops, rather than run
// its transition again for each append that fails, and gives its queue slot back. Once the object is
// repaired the run is any node's.
func TestMisnamedManifestStopsItsRun(t *testing.T) {
	t.Parallel()
	for name, bad := range map[string]string{"empty": "", "undecodable": "\xff"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			h.self.cfg.HeartbeatPeriod = 20 * time.Millisecond
			run := startQueuedRun(t, h.peer, "emptied", "deploys")
			claimed := h.claim()
			if len(claimed) != 1 {
				t.Fatalf("claimed %v, want the run", claimed)
			}
			run.token = claimed[0].resource.token
			key := "fsm/runs/" + run.StartVersion.String()
			good := objects(t, h.s3)[key]
			h.replace(key, []byte(bad))

			if err := appendComplete(h.self, run); !errors.Is(err, ErrLeaseLost) {
				t.Errorf("the append returned %v, want a lost lease", err)
			}
			if counted := h.violations(violationOwnership); counted != 1 {
				t.Errorf("%d violations counted, want 1", counted)
			}
			q, _, err := h.peer.getQueue(context.Background(), "deploys")
			if err != nil || len(q.GetJobs()) != 0 {
				t.Errorf("the roster keeps %v (err=%v)", q.GetJobs(), err)
			}
			if body := objects(t, h.s3)[key]; string(body) != bad {
				t.Errorf("the manifest was written over with %q", body)
			}

			h.replace(key, good)
			eventually(t, 10*time.Second, func() bool {
				return ownerOf(mustManifest(t, h.peer, run.StartVersion)) == owner{}
			}, "the repaired run still names the node that gave it up")
		})
	}
}

// TestOneBadReadCostsNothing verifies an append outlasts one unusable answer to its read of the
// manifest: giving the run up would run a transition again that has succeeded.
func TestOneBadReadCostsNothing(t *testing.T) {
	t.Parallel()
	for name, write := range map[string]func(*objectStore, Run) error{
		"complete": appendComplete,
		"finish":   appendFinished,
		"running":  func(s *objectStore, run Run) error { return s.SetRunning(context.Background(), run) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := startRun(t, h.self, "misread")
			h.next(getRun(run), readsEmpty)
			if err := write(h.self, run); err != nil {
				t.Errorf("the write returned %v", err)
			}
			if counted := h.violations(violationOwnership); counted != 0 {
				t.Errorf("%d violations counted for one bad answer", counted)
			}
		})
	}
}

// TestMissingManifestStopsTheRun verifies a run whose manifest is gone stops at its next write. That
// write is all that finds it gone, since a node renews its registration and not its runs: taken for a
// storage failure, a run would go on to its next transitions, and retry a failing one for good.
func TestMissingManifestStopsTheRun(t *testing.T) {
	t.Parallel()
	for name, result := range map[string]error{
		"a transition that completes": nil,
		"a transition that fails":     errors.New("not yet"),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			m, _ := newObjectBackendWith(t, quietLeases).newManager(map[string]int{"deploys": 1})
			s := m.store.(*objectStore)

			var executions atomic.Int32
			start, _, err := m.Register[orderReq, orderResp]("vanishing").
				Start("first", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
					executions.Add(1)
					if err := s.deleteObject(ctx, s.manifestKey(req.Run().StartVersion)); err != nil {
						t.Errorf("failed to delete the manifest: %v", err)
					}
					return nil, result
				}).
				To("second", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
					executions.Add(1)
					return nil, nil
				}).
				End("done").
				Build(ctx)
			if err != nil {
				t.Fatal(err)
			}
			version, err := start(ctx, "gone", NewRequest(&orderReq{}, &orderResp{}), WithQueue("deploys"))
			if err != nil {
				t.Fatal(err)
			}
			m.claimPass(ctx, s)

			eventually(t, 5*time.Second, func() bool { return executions.Load() > 0 && slot(s, version) == leaseFree }, "the run never stopped")
			if got := executions.Load(); got != 1 {
				t.Errorf("%d transitions executed, want the first, once", got)
			}
			if q, _, err := s.getQueue(ctx, "deploys"); err != nil || len(q.GetJobs()) != 0 {
				t.Errorf("the roster keeps %v (err=%v)", q.GetJobs(), err)
			}
		})
	}
}
