package fsm

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"
	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
	"google.golang.org/protobuf/proto"
)

// ownersWrites is every write an owner makes to its run's manifest.
var ownersWrites = map[string]func(*objectStore, Run) error{
	"start of execution": func(s *objectStore, run Run) error { return s.SetRunning(context.Background(), run) },
	"transition":         appendComplete,
	"finish":             appendFinished,
	"release": func(s *objectStore, run Run) error {
		s.releaseLease(context.Background(), acquisitionFor(run), 0)
		return ErrLeaseLost // it has nobody to tell
	},
}

// TestKnownManifestIsNoFence: a peer takes the run over between two writes of an owner that has yet to
// notice, and so still goes by the manifest it knows. The write is refused, whichever it is, the owner
// learns that it lost the run, and the peer's manifest is as the peer left it.
func TestKnownManifestIsNoFence(t *testing.T) {
	t.Parallel()
	for name, write := range ownersWrites {
		for etags, contentETags := range map[string]bool{"the body's MD5": true, "an etag for every write": false} {
			t.Run(name+"/"+etags, func(t *testing.T) {
				t.Parallel()
				h := newBareHarness(t)
				h.s3.ContentETags = contentETags
				h.peer, h.self = h.store("peer", time.Minute), h.open(nil)
				run := startRun(t, h.self, "taken")

				h.rewriteRun(run.StartVersion, func(m *fsmv1.RunManifest) {
					m.OwnerNode, m.OwnerEpoch, m.LeaseEpoch = "peer", nodeOwner(h.peer).epoch, m.LeaseEpoch+1
				})
				taken := mustManifest(t, h.peer, run.StartVersion)
				if !owns(h.self, run.StartVersion) {
					t.Fatal("the first owner has noticed, so this tests nothing")
				}

				var err error
				sent := h.sentBy(func() { err = write(h.self, run) })
				if !errors.Is(err, ErrLeaseLost) {
					t.Errorf("the write returned %v, want ErrLeaseLost", err)
				}
				// One write more than an owner that read first would send: the manifest's, which is refused.
				if got := count(sent, putRun(run)); got != 1 || count(sent, getRun(run)) != 1 {
					t.Errorf("sent %q, want one manifest write, refused, and one read", sent)
				}
				if left := mustManifest(t, h.peer, run.StartVersion); !proto.Equal(left, taken) {
					t.Errorf("the peer's manifest became %v", left)
				}
				if owns(h.self, run.StartVersion) {
					t.Error("the first owner kept its lease")
				}
			})
		}
	}
}

// TestKnownManifestDecidesNothing: what an owner knows is only ever written over. When it says that there
// is nothing to write, or that the write has no place, storage is asked, for the manifest may have
// changed. Here the run has been finished under another event since.
func TestKnownManifestDecidesNothing(t *testing.T) {
	t.Parallel()
	s := newLeaseHarness(t).store("node-a", time.Minute)
	run := startRun(t, s, "settled")
	if err := s.SetRunning(context.Background(), run); err != nil {
		t.Fatal(err)
	}
	finishElsewhere(t, s, run.StartVersion)
	// The manifest it knows is RUNNING already, and asks for no write.
	if err := s.SetRunning(context.Background(), run); !errors.Is(err, errRunSettled) {
		t.Errorf("SetRunning = %v, want errRunSettled", err)
	}
}

// holdManifestPut parks the next write of the run's manifest at the server, and has its sender give up.
func holdManifestPut(t *testing.T, h *nodeHarness, run Run) *fake.Held {
	t.Helper()
	var parked atomic.Bool
	return h.s3.Hold(func(r *http.Request) bool {
		if r.Method != http.MethodPut || !strings.HasSuffix(r.URL.Path, h.self.manifestKey(run.StartVersion)) || !parked.CompareAndSwap(false, true) {
			return false
		}
		// Storage refuses a write whose sender left halfway through it.
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("reading the write: %v", err)
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		return true
	})
}

// TestKnownManifestIsForgottenUnanswered: a transition's manifest write is given up on, and is still on
// its way when the transition is recorded again. The second attempt reads the manifest first. If the
// late write lands after it, it is refused, though an ETag is a hash of the body; if it lands before, the
// second attempt finds its event recorded and writes nothing.
func TestKnownManifestIsForgottenUnanswered(t *testing.T) {
	t.Parallel()
	for name, lateFirst := range map[string]bool{"the late write last": false, "the late write first": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			// Over the network, so that the sender can leave and its request go on.
			s := h.store("owner", time.Minute)
			h.self = s
			run := startRun(t, s, "late")
			run.pending = &pendingAppend{}
			held := holdManifestPut(t, h, run)

			complete := func(ctx context.Context) error {
				_, err := s.Append(ctx, run, &fsmv1.StateEvent{
					Type: fsmv1.EventType_EVENT_TYPE_COMPLETE, Id: run.ID, ResourceType: run.TypeName, Action: run.Action, State: "created",
				})
				return err
			}
			ctx, giveUp := context.WithCancel(context.Background())
			defer giveUp()
			first := make(chan error, 1)
			go func() { first <- complete(ctx) }()
			within(t, held.Arrived(), 5*time.Second, "the write to reach storage")
			giveUp()
			if err := within(t, first, 5*time.Second, "the sender to give up"); err == nil || errors.Is(err, ErrLeaseLost) {
				t.Fatalf("the unanswered write returned %v, want an error that is no answer", err)
			}
			if manifest, _ := acquisitionFor(run).takeManifest(); manifest != nil {
				t.Error("the manifest is still known after a write that was not answered")
			}

			puts := h.s3.Puts()
			land := func() {
				held.Release()
				eventually(t, 5*time.Second, func() bool { return h.s3.Puts() > puts }, "the late write was never applied")
			}
			if lateFirst {
				land()
				puts = h.s3.Puts()
			}
			if err := complete(context.Background()); err != nil {
				t.Fatalf("the second attempt: %v", err)
			}
			if got, want := h.s3.Puts()-puts, map[bool]int{false: 2, true: 1}[lateFirst]; got != want {
				t.Errorf("the second attempt made %d writes, want %d: its event, and the manifest unless it is recorded", got, want)
			}
			recorded := mustManifest(t, h.peer, run.StartVersion)
			if !lateFirst {
				puts = h.s3.Puts()
				land()
			}
			if left := mustManifest(t, h.peer, run.StartVersion); !proto.Equal(left, recorded) || left.GetEventCount() != 2 {
				t.Errorf("the manifest is %v, want the one the second attempt left", left)
			}
			if err := appendFinished(s, run); err != nil {
				t.Errorf("the FINISH after it: %v", err)
			}
		})
	}
}

// TestCancelAndSignalLeaveTheManifest: neither a cancel nor a signal writes the manifest, so the next
// write of the run's owner is not refused for one that came since the last.
func TestCancelAndSignalLeaveTheManifest(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := startRun(t, h.self, "told")
	if err := h.self.SetRunning(context.Background(), run); err != nil {
		t.Fatal(err)
	}
	if _, err := h.peer.requestCancel(context.Background(), run.StartVersion, errors.New("stop")); err != nil {
		t.Fatal(err)
	}
	recordTestSignal(t, h.peer, run, "advance")

	var err error
	sent := h.sentBy(func() { err = appendComplete(h.self, run) })
	if err != nil {
		t.Fatal(err)
	}
	if got := countRequests(sent); got != (requests{puts: 2}) {
		t.Errorf("COMPLETE sent %q, want its event and the manifest", sent)
	}
	cancels, err := h.self.pendingCancellations(context.Background())
	if err != nil || len(cancels) != 1 {
		t.Errorf("the sweep finds %v, %v, want the cancel", cancels, err)
	}
}

// TestKnownLockIsNoAuthority: a finished run deletes its lock without reading it, as long as it is the
// one it took. Any other is read, and dealt with by what it says.
func TestKnownLockIsNoAuthority(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for name, tc := range map[string]struct {
		// becomes is what the lock's key holds by the time of the delete.
		becomes func(h *nodeHarness, run Run) []byte
		reads   int
		gone    bool
		failed  int64
	}{
		"its own": {gone: true},
		"a successor's": {becomes: func(h *nodeHarness, run Run) []byte {
			return mustLockBody(h.t, Run{StartVersion: ulid.Make()})
		}, reads: 1},
		"its own, with another parent": {becomes: func(h *nodeHarness, run Run) []byte {
			return mustLockBody(h.t, Run{StartVersion: run.StartVersion, Parent: ulid.Make()})
		}, reads: 1, gone: true},
		"no lock at all": {becomes: func(*nodeHarness, Run) []byte { return []byte("no lock") }, reads: 1, failed: 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := startRun(t, h.self, "locked")
			lock := h.self.lockKey(run)
			if tc.becomes != nil {
				h.replace(lock, tc.becomes(h, run))
			}
			var err error
			sent := h.sentBy(func() { err = appendFinished(h.self, run) })
			if err != nil {
				t.Fatal(err)
			}
			if got := count(sent, "GET "+lock); got != tc.reads {
				t.Errorf("the lock was read %d times, want %d", got, tc.reads)
			}
			if _, _, err := h.peer.getObject(ctx, lock); errors.Is(err, ErrFsmNotFound) != tc.gone {
				t.Errorf("the lock is gone: %t, want %t", !tc.gone, tc.gone)
			}
			if tc.failed != 0 {
				if got := counterValue(t, collect(t, h.reader), "fsm.run.cleanup.failures", attrCleanupStep, cleanupLock); got != tc.failed {
					t.Errorf("counted %d failed deletes, want %d", got, tc.failed)
				}
			}
		})
	}
}

func mustLockBody(t *testing.T, run Run) []byte {
	t.Helper()
	body, err := lockBody(run)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

// TestHistoryDuringTheArchivePass: History and RunResult answer the same of a finished run before,
// between any two requests of the pass that archives it, and after, and so when the whole pass comes
// between two requests of theirs.
func TestHistoryDuringTheArchivePass(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	finished := func(t *testing.T, h *leaseHarness) (Run, *objectStore, *formatWire, *fsmv1.HistoryEvent, []byte) {
		t.Helper()
		s, wire := h.wiredStore("node-a")
		run := startChild(t, s, "read", ulid.Make())
		run.fsmErr = RunErr{Err: halt(Abort(errors.New("boom"))), State: "created"}
		event := finishEvent(run, "done")
		event.Response = []byte("last")
		if _, err := s.Append(ctx, run, event); err != nil {
			t.Fatal(err)
		}
		ageRun(t, s, run.StartVersion, pastRetention)
		history, err := s.History(ctx, run.StartVersion)
		if err != nil {
			t.Fatal(err)
		}
		return run, s, wire, history, event.Response
	}
	check := func(t *testing.T, s *objectStore, run Run, when string, want *fsmv1.HistoryEvent, response []byte) {
		t.Helper()
		if got, err := s.History(ctx, run.StartVersion); err != nil || !proto.Equal(got, want) {
			t.Errorf("%s: History = %v, %v, want %v", when, got, err, want)
		}
		if got, err := s.RunResult(ctx, run.StartVersion); err != nil || !sameResponse(got, response) {
			t.Errorf("%s: RunResult = %q, %v, want %q", when, got, err, response)
		}
	}

	t.Run("a read between two requests of the pass", func(t *testing.T) {
		t.Parallel()
		h := newLeaseHarness(t)
		run, s, wire, want, response := finished(t, h)
		peer := h.store("node-b", time.Minute)
		between := 0
		wire.each(func(name string) {
			between++
			check(t, peer, run, "before "+name, want, response)
		})
		result, err := visit(s, markerOf(t, peer, run.StartVersion))
		wire.each(nil)
		if result != archiveCompacted || between < 10 {
			t.Fatalf("the pass made %q of the run (%v) in %d requests", result, err, between)
		}
		check(t, peer, run, "after the pass", want, response)
	})

	t.Run("the pass between two requests of a read", func(t *testing.T) {
		t.Parallel()
		for before := 1; before <= 3; before++ {
			h := newLeaseHarness(t)
			run, s, wire, want, response := finished(t, h)
			peer := h.store("node-b", time.Minute)
			n := 0
			wire.each(func(string) {
				if n++; n != before {
					return
				}
				if result, err := visit(peer, markerOf(t, peer, run.StartVersion)); result != archiveCompacted {
					t.Errorf("the pass made %q of the run (%v)", result, err)
				}
			})
			got, err := s.History(ctx, run.StartVersion)
			wire.each(nil)
			if err != nil || !proto.Equal(got, want) {
				t.Errorf("archived before request %d: History = %v, %v, want %v", before, got, err, want)
			}
			if n < before {
				t.Errorf("History sent %d requests, so the pass never ran", n)
			}
			check(t, peer, run, "after the pass", want, response)
		}
	})
}

// TestHealthyFinishWritesNoHistory: only a manifest that contradicts the run has its finisher write the
// record, and the FINISH's cleanup then sends nothing for it.
func TestHealthyFinishWritesNoHistory(t *testing.T) {
	t.Parallel()
	for _, queue := range []string{"", "deploys"} {
		h := newNodeHarness(t)
		run := Run{ID: "healthy", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq", Queue: queue, Parent: ulid.Make()}
		if err := appendStarted(h.self, &run); err != nil {
			t.Fatal(err)
		}
		sent := h.sentBy(func() { finishRun(t, h.self, run) })
		for _, request := range sent {
			if strings.Contains(request, "/history/") {
				t.Errorf("queue %q: the finisher sent %s", queue, request)
			}
		}
	}
}

// TestKnownManifestAnswersNothing: casKnown, which every write of an owner goes through, answers a
// mutation that would not write from what is stored and never from what the owner knew.
func TestKnownManifestAnswersNothing(t *testing.T) {
	t.Parallel()
	refused := errors.New("refused")
	for name, answer := range map[string]error{"no change": errManifestNoChange, "a refusal": refused} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := startRun(t, h.self, "asked")
			known := mustManifest(t, h.peer, run.StartVersion).GetEventCount()
			h.rewriteRun(run.StartVersion, func(m *fsmv1.RunManifest) { m.EventCount = known + 10 })

			var met []int32
			// It is against the manifest the owner knew, and has nothing against the one that is stored.
			updated, err := h.self.casKnown(context.Background(), acquisitionFor(run), func(m *fsmv1.RunManifest) error {
				met = append(met, m.GetEventCount())
				if m.GetEventCount() == known {
					return answer
				}
				m.EventCount++
				return nil
			})
			if err != nil || updated.GetEventCount() != known+11 {
				t.Errorf("casKnown = %v, %v, want the stored manifest changed", updated, err)
			}
			if want := []int32{known, known + 10}; !slices.Equal(met, want) {
				t.Errorf("the mutation met event counts %v, want %v", met, want)
			}
		})
	}
}

// TestFencedOwnerWritesUntilARunIsClaimed: a fence is on the node's record and changes no manifest, so
// the write of an owner that has yet to notice lands until a peer claims the run, as it does when the
// owner reads the manifest first.
func TestFencedOwnerWritesUntilARunIsClaimed(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := startRun(t, h.self, "fenced")
	h.rewriteNode("self", func(n *fsmv1.NodeLiveness) { n.Fenced = true })
	if err := appendComplete(h.self, run); err != nil {
		t.Errorf("the write before the claim: %v", err)
	}
	claimed, err := h.peer.claimRuns(context.Background(), []fsmKey{deployKey})
	if err != nil || len(claimed) != 1 {
		t.Fatalf("the peer claimed %d runs, %v, want 1", len(claimed), err)
	}
	if got := claimed[0].resource.completedTransitions; !slices.Equal(got, []string{"created"}) {
		t.Errorf("the peer resumes after %q, want the transition that landed", got)
	}
	if err := appendComplete(h.self, run); !errors.Is(err, ErrLeaseLost) {
		t.Errorf("the write after the claim: %v, want ErrLeaseLost", err)
	}
}

// TestManifestChangedByHandAndBack: a manifest is replaced by other bytes and then by its own again,
// between two writes of its owner. Where an ETag is a hash of the body the owner's next one goes through on
// the first try, and where it is not it is refused and goes through once the owner has read. Either is
// right: the owner's write was worked out from the very bytes it replaces.
func TestManifestChangedByHandAndBack(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		contentETags bool
		want         requests
	}{
		"the body's MD5":          {true, requests{puts: 2}},
		"an etag for every write": {false, requests{puts: 3, gets: 1}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newBareHarness(t)
			h.s3.ContentETags = tc.contentETags
			h.peer, h.self = h.store("peer", time.Minute), h.open(nil)
			run := startRun(t, h.self, "edited")
			key := h.self.manifestKey(run.StartVersion)
			own, _, err := h.peer.getObject(context.Background(), key)
			if err != nil {
				t.Fatal(err)
			}
			before := mustManifest(t, h.peer, run.StartVersion)
			h.spoil(key)
			h.replace(key, own)

			sent := h.sentBy(func() { err = appendComplete(h.self, run) })
			if err != nil {
				t.Fatal(err)
			}
			if got := countRequests(sent); got != tc.want {
				t.Errorf("COMPLETE sent %+v, want %+v: %q", got, tc.want, sent)
			}
			after := mustManifest(t, h.peer, run.StartVersion)
			before.Status, before.EventCount = fsmv1.RunState_RUN_STATE_RUNNING, before.EventCount+1
			before.CompletedStates = []string{"created"}
			before.LatestEventKey, before.UpdatedAt = after.LatestEventKey, after.UpdatedAt
			if !proto.Equal(after, before) {
				t.Errorf("the manifest is %v, want %v", after, before)
			}
		})
	}
}

// TestManifestGoneBetweenWrites: a manifest deleted by hand is not there to be written over, and its
// owner stops the run, as it does when it reads first.
func TestManifestGoneBetweenWrites(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := startRun(t, h.self, "gone")
	h.remove(h.self.manifestKey(run.StartVersion))
	if err := appendComplete(h.self, run); !errors.Is(err, errRunSettled) {
		t.Errorf("COMPLETE = %v, want errRunSettled", err)
	}
	if !objectGone(t, h.peer, h.self.manifestKey(run.StartVersion)) {
		t.Error("the manifest was written again")
	}
}

// TestNewLeaseKnowsNothingOfTheLast: a run given back, changed by a peer and claimed here again is
// written from what the claim found, and a late write of the first lease is refused.
func TestNewLeaseKnowsNothingOfTheLast(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	first := startRun(t, h.self, "again")
	h.self.releaseLease(context.Background(), acquisitionFor(first), 0)
	h.rewriteRun(first.StartVersion, func(m *fsmv1.RunManifest) { m.EventCount = 7 })
	claimed, err := h.self.claimRuns(context.Background(), []fsmKey{deployKey})
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claimed %d runs, %v, want 1", len(claimed), err)
	}
	second := first
	second.token = claimed[0].resource.token
	if err := appendComplete(h.self, first); !errors.Is(err, ErrLeaseLost) {
		t.Errorf("the first lease's write = %v, want ErrLeaseLost", err)
	}
	if err := appendComplete(h.self, second); err != nil {
		t.Errorf("the second lease's write: %v", err)
	}
	if got := mustManifest(t, h.peer, first.StartVersion).GetEventCount(); got != 8 {
		t.Errorf("%d events are counted, want 8", got)
	}
}

// TestSettleAndStartUnderOneLease: a cancel that settles a run and the run's start go by one
// acquisition, and by one remembered manifest. Whichever writes first, the other is told.
func TestSettleAndStartUnderOneLease(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	t.Run("the start first", func(t *testing.T) {
		t.Parallel()
		h := newNodeHarness(t)
		run := startRun(t, h.self, "both")
		h.next(putRun(run), after(func() {
			if err := h.self.SetRunning(ctx, run); err != nil {
				t.Errorf("the start: %v", err)
			}
		}))
		settle := run
		settle.unstarted = true
		if err := appendFinished(h.self, settle); !errors.Is(err, errRunStarted) {
			t.Errorf("the settle = %v, want errRunStarted", err)
		}
		if got := mustManifest(t, h.peer, run.StartVersion).GetStatus(); got != fsmv1.RunState_RUN_STATE_RUNNING {
			t.Errorf("the run is %s", got)
		}
	})
	t.Run("the settle first", func(t *testing.T) {
		t.Parallel()
		h := newNodeHarness(t)
		run := startRun(t, h.self, "both")
		h.next(putRun(run), after(func() {
			settle := run
			settle.unstarted = true
			if err := appendFinished(h.self, settle); err != nil {
				t.Errorf("the settle: %v", err)
			}
		}))
		if err := h.self.SetRunning(ctx, run); !errors.Is(err, errRunSettled) && !errors.Is(err, ErrLeaseLost) {
			t.Errorf("the start = %v, want a refusal", err)
		}
		if got := mustManifest(t, h.peer, run.StartVersion).GetStatus(); got != fsmv1.RunState_RUN_STATE_COMPLETE {
			t.Errorf("the run is %s", got)
		}
	})
}
