package fsm

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
	"google.golang.org/protobuf/proto"
)

// loseAndReclaim takes s's lease on the run away and has s claim the run again, as happens when a
// peer takes a run over and then hands it back: the heartbeat finds the lease lost and drops it,
// and a later claim pass acquires the run afresh. It returns the run as the new claim dispatches it.
func loseAndReclaim(t *testing.T, s *objectStore, run Run) Run {
	t.Helper()
	ctx := context.Background()

	peerTakesOver(t, s, run.StartVersion)
	s.extendLeases(ctx)
	if owns(s, run.StartVersion) {
		t.Fatal("expected the heartbeat to drop a lease a peer took over")
	}
	peerHandsBack(t, s, run.StartVersion)

	claimed, err := s.claimRuns(ctx, []fsmKey{{typeName: run.TypeName, action: run.Action}})
	if err != nil || len(claimed) != 1 {
		t.Fatalf("expected the node to claim the run again, got %v (err=%v)", claimed, err)
	}
	run.reservation = claimed[0].resource.reservation
	return run
}

// peerTakesOver rewrites the manifest as a peer's claim would.
func peerTakesOver(t *testing.T, s *objectStore, version ulid.ULID) {
	t.Helper()
	_, err := s.casManifest(context.Background(), version, func(m *fsmv1.RunManifest) error {
		m.OwnerNode = "peer"
		m.LeaseEpoch++
		return nil
	})
	if err != nil {
		t.Fatalf("failed to take the run over: %v", err)
	}
}

// peerHandsBack rewrites the manifest as a peer's release would.
func peerHandsBack(t *testing.T, s *objectStore, version ulid.ULID) {
	t.Helper()
	_, err := s.casManifest(context.Background(), version, func(m *fsmv1.RunManifest) error {
		m.OwnerNode = ""
		m.LeaseExpiry = 0
		return nil
	})
	if err != nil {
		t.Fatalf("failed to hand the run back: %v", err)
	}
}

// TestStaleHolderIsFencedFromSuccessorsLease verifies a lease is found by the reservation that
// acquired it, not by run version: a holder that lost its lease stays fenced after this node
// claims the same run again, and its refused write leaves the new lease alone. Object backend
// only: BoltDB has no leases.
func TestStaleHolderIsFencedFromSuccessorsLease(t *testing.T) {
	t.Parallel()
	h := newLeaseHarness(t)
	s := h.store("node-a", 10*time.Second)
	ctx := context.Background()

	stale := startRun(t, s, "identity-1")
	successor := loseAndReclaim(t, s, stale)

	puts := h.s3.Puts()
	_, err := s.Append(ctx, stale, completeEvent(stale))
	if !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("expected the stale holder fenced, got %v: it wrote under its successor's lease", err)
	}
	if got := h.s3.Puts() - puts; got != 0 {
		t.Fatalf("expected the fenced append to write nothing, got %d puts", got)
	}
	// The stale holder's goroutine returning takes nothing of its successor's either.
	s.endExecution(stale.reservation)
	if got := mustManifest(t, s, stale.StartVersion).GetEventCount(); got != 1 {
		t.Fatalf("expected the manifest untouched by the stale holder, got %d events", got)
	}
	if _, held := s.ownedEpoch(successor.reservation); !held {
		t.Fatal("the stale holder's refused write dropped its successor's lease")
	}
	if _, err := s.Append(ctx, successor, completeEvent(successor)); err != nil {
		t.Fatalf("expected the successor to append freely, got %v", err)
	}
}

func completeEvent(run Run) *fsmv1.StateEvent {
	return &fsmv1.StateEvent{
		Type:         fsmv1.EventType_EVENT_TYPE_COMPLETE,
		Id:           run.ID,
		ResourceType: run.TypeName,
		Action:       run.Action,
		State:        "created",
	}
}

// countingFSM registers a one-transition FSM whose first execution reports on entered and then
// waits for unblock, ignoring its context as a finalizer or a slow handler does. It counts every
// execution and the most that were ever inside the transition at once.
func countingFSM(t *testing.T, m *Manager, action string, entered chan<- struct{}, unblock <-chan struct{}) (start Start[orderReq, orderResp], resume Resume, entries, peak *atomic.Int32) {
	t.Helper()

	var inside atomic.Int32
	entries, peak = new(atomic.Int32), new(atomic.Int32)
	start, resume, err := m.Register[orderReq, orderResp](action).
		Start("work", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			now := inside.Add(1)
			defer inside.Add(-1)
			for seen := peak.Load(); now > seen && !peak.CompareAndSwap(seen, now); seen = peak.Load() {
			}
			if entries.Add(1) == 1 {
				entered <- struct{}{}
				<-unblock
			}
			return nil, nil
		}).
		End("done").
		Build(context.Background())
	if err != nil {
		t.Fatalf("failed to build %s FSM: %v", action, err)
	}
	return start, resume, entries, peak
}

// TestResumeDoesNotRedispatchExecutingRun verifies a run registered as executing is not
// dispatched a second time in the same process.
func TestResumeDoesNotRedispatchExecutingRun(t *testing.T) {
	t.Parallel()
	runBackends(t, testResumeDoesNotRedispatchExecutingRun)
}

func testResumeDoesNotRedispatchExecutingRun(t *testing.T, b *backend) {
	t.Parallel()
	ctx := context.Background()
	m, _ := b.newManager(nil)

	entered, unblock := make(chan struct{}, 1), make(chan struct{})
	start, resume, entries, _ := countingFSM(t, m, "redispatch", entered, unblock)

	version, err := start(ctx, "redispatch-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	within(t, entered, 5*time.Second, "the run's first execution")

	if err := resume(ctx); err != nil {
		t.Fatalf("resume: %v", err)
	}
	// A second dispatch does not block, so it would finish the run under the first.
	waitCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	if err := m.Wait(waitCtx, version); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected the run still executing once, got %v after %d executions", err, entries.Load())
	}

	// The refused dispatch left the first one's handle in place, so a cancel still reaches it.
	if err := m.Cancel(ctx, version, "stop"); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	close(unblock)
	if _, canceled := errors.AsType[*CancelError](m.Wait(ctx, version)); !canceled {
		t.Fatal("expected the cancel to reach the run's first and only execution")
	}
	if got := entries.Load(); got != 1 {
		t.Fatalf("expected one execution, got %d", got)
	}
	eventually(t, 5*time.Second, func() bool {
		_, executing := m.executing(version)
		return !executing
	}, "the run stayed registered after its goroutine returned")
}

// TestUnwindingRunIsNotClaimed verifies a run this node lost is not claimed here again while the
// goroutine of its dispatch has yet to return, although its manifest is claimable: the claim pass
// writes nothing for it, and the pass after the goroutine returns claims and executes it. Object
// backend only: BoltDB dispatches a run again only through Resume, covered above.
func TestUnwindingRunIsNotClaimed(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	b := newObjectBackendWith(t, func(cfg *ObjectStorageConfig) {
		// The test drives the heartbeat and the claim pass itself.
		cfg.HeartbeatPeriod = time.Hour
		cfg.ClaimInterval = time.Hour
	})
	m, _ := b.newManager(nil)
	s := m.store.(*objectStore)

	entered, unblock := make(chan struct{}, 1), make(chan struct{})
	start, _, entries, peak := countingFSM(t, m, "reclaim", entered, unblock)

	version, err := start(ctx, "reclaim-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	within(t, entered, 5*time.Second, "the run's first execution")

	peerTakesOver(t, s, version)
	s.extendLeases(ctx)
	m.cancelUnleased(s)
	peerHandsBack(t, s, version)
	released := mustManifest(t, s, version)

	m.claimPass(ctx, s)
	if got := mustManifest(t, s, version); !proto.Equal(got, released) {
		t.Fatalf("the claim pass wrote the manifest of a run whose goroutine had not returned: owner %q at epoch %d", got.GetOwnerNode(), got.GetLeaseEpoch())
	}

	close(unblock)
	eventually(t, 5*time.Second, func() bool {
		claimed, err := s.claimRuns(ctx, m.registeredKeys())
		if err != nil || len(claimed) == 0 {
			return false
		}
		m.resumeClaimed(ctx, claimed)
		return true
	}, "the run was never claimed after its goroutine returned")
	if err := m.Wait(ctx, version); err != nil {
		t.Fatalf("wait: %v", err)
	}
	if got := peak.Load(); got != 1 {
		t.Fatalf("expected one execution at a time, saw %d at once", got)
	}
	if got := entries.Load(); got != 2 {
		t.Fatalf("expected the run executed again after its first goroutine returned, got %d executions", got)
	}
}

// TestDeferredSlotHasTwoHolds verifies when a relinquished run may be claimed here again: not
// while its goroutine has yet to return, not while whoever relinquished it still holds it back,
// and at once when both are gone — whichever goes last. A clear from an earlier acquisition of the
// same run frees nothing. The manifest release fails throughout, so the manifest still names this
// node and only the slot keeps a claim pass from taking the run.
func TestDeferredSlotHasTwoHolds(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		first, last func(*objectStore, *reservation)
	}{
		{"goroutine returns last", (*objectStore).clearDeferral, (*objectStore).endExecution},
		{"retry hold cleared last", (*objectStore).endExecution, (*objectStore).clearDeferral},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newLeaseHarness(t)
			s := h.store("node-a", 10*time.Second)
			ctx := context.Background()

			run := startRun(t, s, "holds-1")
			if err := s.SetRunning(ctx, run); err != nil {
				t.Fatalf("SetRunning: %v", err)
			}
			epoch := mustManifest(t, s, run.StartVersion).GetLeaseEpoch()

			h.s3.SetFailPut(s.manifestKey(run.StartVersion))
			if _, relinquished := s.relinquish(ctx, run.reservation); !relinquished {
				t.Fatal("expected the run's holder to relinquish it")
			}
			h.s3.SetFailPut("")
			if owner := mustManifest(t, s, run.StartVersion).GetOwnerNode(); owner != "node-a" {
				t.Fatalf("expected the failed release to leave the manifest naming this node, got %q", owner)
			}

			unclaimed := func(when string) {
				t.Helper()
				puts := h.s3.Puts()
				if claimed, err := s.claimRuns(ctx, []fsmKey{deployKey}); err != nil || len(claimed) != 0 {
					t.Fatalf("%s: expected no claim, got %v (err=%v)", when, claimed, err)
				}
				if got := h.s3.Puts() - puts; got != 0 {
					t.Fatalf("%s: expected the claim pass to write nothing, got %d puts", when, got)
				}
			}
			unclaimed("with both holds")
			tc.first(s, run.reservation)
			unclaimed("with one hold left")
			tc.last(s, run.reservation)

			claimed, err := s.claimRuns(ctx, []fsmKey{deployKey})
			if err != nil || len(claimed) != 1 {
				t.Fatalf("expected the run claimed once both holds were gone, got %v (err=%v)", claimed, err)
			}
			if got := mustManifest(t, s, run.StartVersion).GetLeaseEpoch(); got != epoch+1 {
				t.Fatalf("expected the claim at epoch %d, got %d", epoch+1, got)
			}

			// The later acquisition fails to resume; the earlier one's clear and exit arrive late.
			if err := s.ForgetRun(heldRun(s, run)); err != nil {
				t.Fatalf("ForgetRun: %v", err)
			}
			s.clearDeferral(run.reservation)
			s.endExecution(run.reservation)
			unclaimed("after a clear from an earlier acquisition")
		})
	}
}

// TestRelinquishLeavesTerminalManifest verifies a release that meets a finished run writes
// nothing and hands the terminal manifest back, where a live run's release hands back none.
func TestRelinquishLeavesTerminalManifest(t *testing.T) {
	t.Parallel()
	h := newLeaseHarness(t)
	s := h.store("node-a", 10*time.Second)
	ctx := context.Background()

	live := startRun(t, s, "terminal-live")
	if terminal, relinquished := s.relinquish(ctx, live.reservation); terminal != nil || !relinquished {
		t.Fatalf("expected a live run released with no manifest handed back, got %v (relinquished=%t)", terminal, relinquished)
	}

	run := startRun(t, s, "terminal-1")
	if _, err := s.casManifest(ctx, run.StartVersion, func(m *fsmv1.RunManifest) error {
		m.Status = fsmv1.RunState_RUN_STATE_COMPLETE
		return nil
	}); err != nil {
		t.Fatalf("failed to finish the run under its holder: %v", err)
	}

	puts := h.s3.Puts()
	terminal, relinquished := s.relinquish(ctx, run.reservation)
	if !relinquished || !manifestTerminal(terminal) {
		t.Fatalf("expected the terminal manifest handed back, got %v (relinquished=%t)", terminal, relinquished)
	}
	if got := h.s3.Puts() - puts; got != 0 {
		t.Fatalf("expected a finished run's release to write nothing, got %d puts", got)
	}
	if owner := mustManifest(t, s, run.StartVersion).GetOwnerNode(); owner != "node-a" {
		t.Fatalf("expected the finished run's owner left as it was, got %q", owner)
	}
}

// TestForgetRunLeavesNoGapForAClaim verifies a failed resume moves its lease slot from held to
// deferred in one step: a claim pass running while the manifest release is still in flight finds
// the slot taken, so the run this node cannot decode is not claimed straight back. Object backend
// only: BoltDB has no claim to defer.
func TestForgetRunLeavesNoGapForAClaim(t *testing.T) {
	t.Parallel()
	h := newLeaseHarness(t)
	s := h.store("node-a", 10*time.Second)
	ctx := context.Background()

	run := startRun(t, s, "one-step-1")
	epoch := mustManifest(t, s, run.StartVersion).GetLeaseEpoch()

	var claimed []claimedRun
	h.s3.SetPrePut(func(key string) {
		if key != s.manifestKey(run.StartVersion) {
			return
		}
		// The release's manifest write is about to land; the manifest still names this node.
		h.s3.SetPrePut(nil)
		claimed, _ = s.claimRuns(ctx, []fsmKey{deployKey})
	})
	defer h.s3.SetPrePut(nil)

	if err := s.ForgetRun(run); err != nil {
		t.Fatalf("ForgetRun: %v", err)
	}
	if len(claimed) != 0 {
		t.Fatal("a claim pass took the run between the lease being dropped and the slot deferred")
	}
	manifest := mustManifest(t, s, run.StartVersion)
	if manifest.GetLeaseEpoch() != epoch || manifest.GetOwnerNode() != "" {
		t.Fatalf("expected the run released at epoch %d, got owner %q at epoch %d", epoch, manifest.GetOwnerNode(), manifest.GetLeaseEpoch())
	}
	if again, err := s.claimRuns(ctx, []fsmKey{deployKey}); err != nil || len(again) != 0 {
		t.Fatalf("expected the slot deferred after the release, got %v (err=%v)", again, err)
	}
}

// TestQueueReleaseSparesSuccessorsAdmission verifies a queue entry is released by run version and
// the reservation it was admitted under: a release arriving after this node acquired the run again
// leaves the entry, which is the later acquisition's admission, so the queue's capacity holds.
// Object backend only: BoltDB's queue is a per-process count with no entries to match.
func TestQueueReleaseSparesSuccessorsAdmission(t *testing.T) {
	t.Parallel()
	h := newLeaseHarness(t)
	s := h.queueStore("node-a", 10*time.Second, map[string]int{"deploys": 1})
	ctx := context.Background()

	run := startQueuedRun(t, s, "queued-1", "deploys")
	first, won := s.claimEntry(ctx, deployKey, scanOne(t, s))
	if !won {
		t.Fatal("expected the node to claim the queued run")
	}
	stale := first.resource.reservation

	// The lease is lost and the run acquired again before the first acquisition's release runs.
	s.dropLease(stale)
	if _, won := s.claimEntry(ctx, deployKey, scanOne(t, s)); !won {
		t.Fatal("expected the node to claim the queued run again")
	}

	if err := s.releaseQueued(ctx, "deploys", stale); err != nil {
		t.Fatalf("releaseQueued: %v", err)
	}
	q, _, err := s.getQueue(ctx, "deploys")
	if err != nil {
		t.Fatalf("getQueue: %v", err)
	}
	if findJob(q, run.StartVersion) == nil {
		t.Fatal("a stale release removed the admission of the acquisition that holds the run now")
	}
	mustAdmit(t, s, "deploys", ulid.Make(), false)

	// The acquisition that holds the run releases its own entry.
	current, _ := s.heldReservation(run.StartVersion)
	s.releaseLease(ctx, current)
	mustAdmit(t, s, "deploys", ulid.Make(), true)
}

// TestRelinquishHoldsSlotThroughQueueRelease verifies the run's slot stays taken until its queue
// entry's release has returned, so a claim pass cannot admit the run under an entry the release is
// about to remove; and that an entry whose release failed is left to lapse, not refreshed by the
// heartbeat.
func TestRelinquishHoldsSlotThroughQueueRelease(t *testing.T) {
	t.Parallel()
	h := newLeaseHarness(t)
	s := h.queueStore("node-a", 10*time.Second, map[string]int{"deploys": 1})
	ctx := context.Background()

	run := startQueuedRun(t, s, "queued-held", "deploys")
	claimed, won := s.claimEntry(ctx, deployKey, scanOne(t, s))
	if !won {
		t.Fatal("expected the node to claim the queued run")
	}
	entry := scanOne(t, s)

	readmitted := false
	h.s3.SetPrePut(func(key string) {
		if key != s.queueKey("deploys") {
			return
		}
		// The roster release is about to land; the manifest is already unowned.
		h.s3.SetPrePut(nil)
		entry.manifest = mustManifest(t, s, run.StartVersion)
		_, readmitted = s.claimEntry(ctx, deployKey, entry)
	})
	defer h.s3.SetPrePut(nil)

	s.releaseLease(ctx, claimed.resource.reservation)
	if readmitted {
		t.Fatal("a claim pass admitted the run while its queue entry's release was in flight")
	}
	q, _, err := s.getQueue(ctx, "deploys")
	if err != nil {
		t.Fatalf("getQueue: %v", err)
	}
	if findJob(q, run.StartVersion) != nil {
		t.Fatal("expected the relinquish to remove the run's queue entry")
	}

	// A release that fails leaves the entry to the roster timeout.
	again, won := s.claimEntry(ctx, deployKey, scanOne(t, s))
	if !won {
		t.Fatal("expected the node to claim the released run again")
	}
	before := queueHeartbeat(t, s, "deploys", run.StartVersion)
	h.s3.SetFailPut(s.queueKey("deploys"))
	s.relinquish(ctx, again.resource.reservation)
	h.s3.SetFailPut("")
	time.Sleep(2 * time.Millisecond)
	s.heartbeatQueues(ctx)
	if got := queueHeartbeat(t, s, "deploys", run.StartVersion); got != before {
		t.Fatal("the heartbeat refreshed the queue entry of a run this node gave up")
	}
}

// queueHeartbeat is the heartbeat stamp on the run's entry in the queue's roster.
func queueHeartbeat(t *testing.T, s *objectStore, queue string, version ulid.ULID) int64 {
	t.Helper()
	q, _, err := s.getQueue(context.Background(), queue)
	if err != nil {
		t.Fatalf("getQueue: %v", err)
	}
	job := findJob(q, version)
	if job == nil {
		t.Fatalf("expected a roster entry for %s", version)
	}
	return job.GetHeartbeat()
}
