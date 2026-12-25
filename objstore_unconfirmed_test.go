package fsm

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"
	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/oklog/ulid/v2"
	"google.golang.org/protobuf/proto"
)

// manifestReads acts on one store's reads of run manifests, counted from arm. At each read it
// calls at with the read's number, first is 1, and answers the read 403 when at says to refuse
// it: a client error, so the SDK's retryer does not send it again and the store sees one failed
// GET. Reads at make themselves pass through uncounted.
type manifestReads struct {
	armed  atomic.Bool
	inside atomic.Bool
	n      atomic.Int32
	at     func(n int) (refuse bool)
}

func (r *manifestReads) arm(at func(n int) (refuse bool)) {
	r.at = at
	r.n.Store(0)
	r.armed.Store(true)
}

func (r *manifestReads) do(req *http.Request) (*http.Response, error) {
	isRead := req.Method == http.MethodGet && strings.Contains(req.URL.Path, "/runs/")
	if !isRead || !r.armed.Load() || !r.inside.CompareAndSwap(false, true) {
		return http.DefaultClient.Do(req)
	}
	refuse := r.at(int(r.n.Add(1)))
	r.inside.Store(false)
	if !refuse {
		return http.DefaultClient.Do(req)
	}
	return forbidden(req), nil
}

// forbidden answers req with a 403 in the client: storage never sees it.
func forbidden(req *http.Request) *http.Response {
	return &http.Response{
		Status:     "403 Forbidden",
		StatusCode: http.StatusForbidden,
		Header:     http.Header{},
		Body:       http.NoBody,
		Request:    req,
	}
}

// faultyStore is a store whose manifest reads go through reads.
func (h *leaseHarness) faultyStore(nodeID string, bus EventBus, queues map[string]int, reads *manifestReads) *objectStore {
	h.t.Helper()

	client := s3.New(h.s3.Client().Options(), func(o *s3.Options) {
		o.HTTPClient = smithyhttp.ClientDoFunc(reads.do)
	})
	store, err := newObjectStore(context.Background(), slog.Default(), testInstruments(h.t), &ObjectStorageConfig{
		Bucket:       h.s3.Bucket(),
		Client:       client,
		LeaseTimeout: 10 * time.Second,
	}, nodeID, bus, queues, defaultDrainTimeout)
	if err != nil {
		h.t.Fatalf("failed to create object store: %v", err)
	}
	h.t.Cleanup(func() { store.Close() })
	return store
}

// forgetManifest has the run's next write read the manifest first, as one does that comes after a write
// storage did not answer.
func forgetManifest(run Run) { acquisitionFor(run).takeManifest() }

// slot is the state of version's lease slot on s.
func slot(s *objectStore, version ulid.ULID) leaseState {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	return s.leases[version].state
}

// executingRun starts a run on s, records it started and takes its slot for the run's
// goroutine: the state a finisher appends its FINISH from.
func executingRun(t *testing.T, s *objectStore, id string) Run {
	t.Helper()
	run := startRun(t, s, id)
	if err := s.SetRunning(context.Background(), run); err != nil {
		t.Fatalf("SetRunning: %v", err)
	}
	if !s.beginExecution(run.token) {
		t.Fatal("failed to take the slot for the execution")
	}
	return run
}

// TestUnconfirmedFinishRelinquishes verifies a FINISH whose manifest write fails gives the run
// back: the append reports the lease lost, the slot is not claimable here while the goroutine
// unwinds and the retry is paced, and the manifest is unowned, so a peer claims it at once.
func TestUnconfirmedFinishRelinquishes(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := context.Background()
	a := h.store("node-a", 10*time.Second)
	b := h.store("node-b", 10*time.Second)

	run := executingRun(t, a, "unconfirmed-1")
	failManifestPut(h.s3)
	err := finishWith(a, run, Abort(errors.New("not recorded")))
	h.s3.SetPrePut(nil)
	h.s3.SetFailPut("")
	if !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("the unconfirmed FINISH returned %v, want ErrLeaseLost", err)
	}

	if got := slot(a, run.StartVersion); got != leaseReleasingUnwinding {
		t.Errorf("slot is %v after the unconfirmed FINISH, want leaseReleasingUnwinding", got)
	}
	m := mustManifest(t, a, run.StartVersion)
	if manifestTerminal(m) || m.GetOwnerNode() != "" {
		t.Errorf("manifest is status %v owned by %q, want unowned and not terminal", m.GetStatus(), m.GetOwnerNode())
	}
	if _, state := a.localFinish(run.StartVersion); state != finishUnknown {
		t.Errorf("the failed attempt left a local finish in state %v", state)
	}

	// Not here: the goroutine has yet to return, and after it the retry timer holds the slot.
	if a.reserveClaim(run.StartVersion) != nil {
		t.Error("the node claimed the run back while its goroutine was unwinding")
	}
	a.endExecution(run.token)
	if got := slot(a, run.StartVersion); got != leaseReleasing {
		t.Errorf("slot is %v after the goroutine returned, want leaseReleasing", got)
	}
	if a.reserveClaim(run.StartVersion) != nil {
		t.Error("the node claimed the run back before its retry interval passed")
	}

	claimed, err := b.claimRuns(ctx, []fsmKey{deployKey})
	if err != nil || len(claimed) != 1 {
		t.Fatalf("expected the peer to claim the relinquished run at once, got %v (err=%v)", claimed, err)
	}
}

// committedFinish drives a FINISH on s whose manifest CAS lands and loses its response, and
// calls at for each manifest read from the confirming re-read on, numbered from 1. It returns
// the cause the FINISH carried and the append's error.
func committedFinish(h *leaseHarness, s *objectStore, reads *manifestReads, run Run, at func(n int) (refuse bool)) (cause, err error) {
	cause = Abort(errors.New("the original outcome"))
	// The event, the resource entry, the marker and the manifest CAS all land and lose their
	// responses. The run's owner knows its manifest and reads none before the CAS, so every read comes
	// after the commit.
	h.s3.LostPuts = 4
	reads.arm(at)
	err = finishWith(s, run, cause)
	reads.armed.Store(false)
	return cause, err
}

// checkWon asserts everything a FINISH that committed does once it knows it won, however it
// came to know: the typed outcome for a local waiter, done, history from its own event, and the
// lock gone.
func checkWon(t *testing.T, s *objectStore, bus *fake.Bus, run Run, cause error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := s.WaitRun(ctx, run.StartVersion); !errors.Is(err, cause) {
		t.Errorf("WaitRun = %v, want the original error by identity", err)
	}
	var dones int
	for _, e := range bus.Published() {
		if e.Subject == doneSubject(run.StartVersion) {
			dones++
		}
	}
	if dones != 1 {
		t.Errorf("done was published %d times, want once", dones)
	}
	he, err := s.readHistory(ctx, run.StartVersion)
	if err != nil {
		t.Fatalf("history: %v", err)
	}
	if got := he.GetLastEvent().GetError(); got != cause.Error() {
		t.Errorf("history's last event carries %q, want %q", got, cause.Error())
	}
	if _, _, err := s.getObject(ctx, s.lockKey(run)); !errors.Is(err, ErrFsmNotFound) {
		t.Errorf("lock after the finish: %v", err)
	}
}

// TestUnconfirmedFinishFindsItCommitted verifies a FINISH whose CAS landed, but whose response
// was lost and whose confirming read failed, still completes as the winner: the release that
// follows meets the terminal manifest, writes nothing to it and hands it back.
func TestUnconfirmedFinishFindsItCommitted(t *testing.T) {
	h := newLeaseHarness(t)
	bus := fake.NewBus()
	reads := &manifestReads{}
	s := h.faultyStore("worker", bus, nil, reads)
	observer := h.store("observer", 10*time.Second)

	run := executingRun(t, s, "committed-1")
	var committed *fsmv1.RunManifest
	cause, err := committedFinish(h, s, reads, run, func(n int) bool {
		if n != 1 {
			return false
		}
		committed = mustManifest(t, observer, run.StartVersion)
		return true
	})
	if err != nil {
		t.Fatalf("the committed FINISH returned %v", err)
	}
	if committed == nil || !manifestTerminal(committed) {
		t.Fatalf("the confirming read was not refused after the commit: %v", committed)
	}

	checkWon(t, s, bus, run, cause)
	if !proto.Equal(committed, mustManifest(t, observer, run.StartVersion)) {
		t.Error("the release changed the terminal manifest")
	}
	// The winner arms no retry: the slot waits only for the goroutine.
	if got := slot(s, run.StartVersion); got != leaseUnwinding {
		t.Errorf("slot is %v, want leaseUnwinding", got)
	}
	s.endExecution(run.token)
	if got := slot(s, run.StartVersion); got != leaseFree {
		t.Errorf("slot is %v after the goroutine returned, want leaseFree", got)
	}
}

// executingQueuedRun is executingRun for a run admitted to queue.
func executingQueuedRun(t *testing.T, s *objectStore, id, queue string) Run {
	t.Helper()
	run := startQueuedRun(t, s, id, queue)
	claimed, won := s.claimEntry(context.Background(), deployKey, scanOne(t, s), verdicts{})
	if !won {
		t.Fatal("expected the queued run claimed")
	}
	run.token = claimed.resource.token
	if err := s.SetRunning(context.Background(), run); err != nil {
		t.Fatalf("SetRunning: %v", err)
	}
	if !s.beginExecution(run.token) {
		t.Fatal("failed to take the slot for the execution")
	}
	return run
}

// parkRosterPuts parks every PUT of queue's roster until the hold is released, and counts them.
func parkRosterPuts(h *leaseHarness, s *objectStore, queue string) (held *fake.Held, puts *atomic.Int32) {
	puts = &atomic.Int32{}
	held = h.s3.Hold(func(r *http.Request) bool {
		if r.Method != http.MethodPut || !strings.HasSuffix(r.URL.Path, s.queueKey(queue)) {
			return false
		}
		puts.Add(1)
		return true
	})
	return held, puts
}

// checkRosterFreed asserts version's entry left queue's roster, in one write.
func checkRosterFreed(t *testing.T, s *objectStore, queue string, version ulid.ULID, puts *atomic.Int32) {
	t.Helper()
	q, _, err := s.getQueue(context.Background(), queue)
	if err != nil {
		t.Fatalf("getQueue: %v", err)
	}
	if findJob(q, version) != nil {
		t.Errorf("the run kept its roster entry: %+v", q.GetJobs())
	}
	if got := puts.Load(); got != 1 {
		t.Errorf("the roster was written %d times, want once", got)
	}
}

// TestReconciledFinishCompletesBeforeRoster verifies a FINISH that learns it won from the
// reconciling read releases its waiters before it frees its queue slot, as one confirmed by its
// CAS does. The roster write is the cleanup's, after the lock and the history record, and the
// only one: the release that did the reading leaves the roster alone.
func TestReconciledFinishCompletesBeforeRoster(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := context.Background()
	bus := fake.NewBus()
	reads := &manifestReads{}
	s := h.faultyStore("worker", bus, map[string]int{"deploys": 1}, reads)
	run := executingQueuedRun(t, s, "reconciled-queued-1", "deploys")

	type result struct{ cause, err error }
	finished := make(chan result, 1)
	held, puts := parkRosterPuts(h, s, "deploys")
	go func() {
		cause, err := committedFinish(h, s, reads, run, func(n int) bool { return n == 1 })
		finished <- result{cause, err}
	}()
	within(t, held.Arrived(), 5*time.Second, "the roster write")

	if !published(bus, doneSubject(run.StartVersion)) {
		t.Error("done was not published before the roster write")
	}
	// Shorter than leaseReleaseTimeout, which would let a release that blocks the waiter end.
	waitCtx, cancel := context.WithTimeout(ctx, leaseReleaseTimeout/5)
	defer cancel()
	waited := s.WaitRun(waitCtx, run.StartVersion)
	if _, err := s.readHistory(ctx, run.StartVersion); err != nil {
		t.Errorf("the roster write came before the cleanup wrote history: %v", err)
	}

	held.Release()
	got := within(t, finished, 5*time.Second, "the FINISH")
	if got.err != nil {
		t.Fatalf("the committed FINISH returned %v", got.err)
	}
	if !errors.Is(waited, got.cause) {
		t.Errorf("a waiter got %v with the roster write in flight, want the original error by identity", waited)
	}
	checkRosterFreed(t, s, "deploys", run.StartVersion, puts)
	if got := slot(s, run.StartVersion); got != leaseUnwinding {
		t.Errorf("slot is %v, want leaseUnwinding", got)
	}
}

// TestDecidedFinishFreesRoster verifies a FINISH that did not win frees the queue slot its lease
// held, in one write, and that no waiter in its process is kept for that write: the attempt's
// verdict is in once it knows it lost, gave the run back or found no manifest.
func TestDecidedFinishFreesRoster(t *testing.T) {
	const queue = "deploys"
	winner := Abort(errors.New("the winner's outcome"))
	// lost settles the run through a and hands back a second store that holds its lease.
	lost := func(t *testing.T, a *objectStore, run Run) (*objectStore, Run) {
		twin, loser := sameNodeStore(t, a, nil, run.StartVersion)
		if err := finishWith(a, run, winner); err != nil {
			t.Fatalf("the winning FINISH: %v", err)
		}
		mustAdmit(t, twin, queue, run.StartVersion, true)
		return twin, loser
	}
	for _, tc := range []struct {
		name string
		// arrange returns the store and run whose FINISH will not win.
		arrange func(t *testing.T, h *leaseHarness, a *objectStore, reads *manifestReads, run Run) (*objectStore, Run)
		want    error
		waited  error // what a waiter gets meanwhile, for a run that will not finish again
	}{
		{
			name: "a loser told by its CAS",
			arrange: func(t *testing.T, _ *leaseHarness, a *objectStore, _ *manifestReads, run Run) (*objectStore, Run) {
				return lost(t, a, run)
			},
			want:   errRunSettled,
			waited: winner,
		},
		{
			name: "a loser told by the reconciling read",
			arrange: func(t *testing.T, _ *leaseHarness, a *objectStore, reads *manifestReads, run Run) (*objectStore, Run) {
				twin, loser := lost(t, a, run)
				reads.arm(func(n int) bool { return n == 1 })
				return twin, loser
			},
			want:   errRunSettled,
			waited: winner,
		},
		{
			name: "a run given back",
			arrange: func(_ *testing.T, h *leaseHarness, a *objectStore, _ *manifestReads, run Run) (*objectStore, Run) {
				failManifestPut(h.s3)
				return a, run
			},
			want: ErrLeaseLost,
		},
		{
			name: "a run with no manifest",
			arrange: func(t *testing.T, _ *leaseHarness, a *objectStore, _ *manifestReads, run Run) (*objectStore, Run) {
				if err := a.deleteObject(context.Background(), a.manifestKey(run.StartVersion)); err != nil {
					t.Fatalf("failed to delete the manifest: %v", err)
				}
				return a, run
			},
			want:   errRunSettled,
			waited: ErrFsmNotFound,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newLeaseHarness(t)
			reads := &manifestReads{}
			a := h.faultyStore("worker", nil, map[string]int{queue: 1}, reads)
			s, run := tc.arrange(t, h, a, reads, executingQueuedRun(t, a, "decided-1", queue))

			finished := make(chan error, 1)
			held, puts := parkRosterPuts(h, s, queue)
			go func() { finished <- finishWith(s, run, Abort(errors.New("not the outcome"))) }()
			within(t, held.Arrived(), 5*time.Second, "the roster write")

			if _, state := s.localFinish(run.StartVersion); state != finishUnknown {
				t.Errorf("with the roster write in flight the attempt's finish is in state %v, want finishUnknown", state)
			}
			if tc.waited != nil {
				ctx, cancel := context.WithTimeout(context.Background(), leaseReleaseTimeout/5)
				defer cancel()
				if err := s.WaitRun(ctx, run.StartVersion); err == nil || !strings.Contains(err.Error(), tc.waited.Error()) {
					t.Errorf("a waiter got %v with the roster write in flight, want %q", err, tc.waited)
				}
			}

			held.Release()
			if err := within(t, finished, 5*time.Second, "the FINISH"); !errors.Is(err, tc.want) {
				t.Fatalf("the FINISH returned %v, want %v", err, tc.want)
			}
			checkRosterFreed(t, s, queue, run.StartVersion, puts)
		})
	}
}

// TestReconciledFinishSurvivesFailedHistory verifies a FINISH that learns it won from the
// reconciling read is finished for its finisher as one confirmed by its CAS is: a history record
// it then cannot write is not an error for the finisher's retry to run the finalizers on.
func TestReconciledFinishSurvivesFailedHistory(t *testing.T) {
	h := newLeaseHarness(t)
	reads := &manifestReads{}
	s := h.faultyStore("worker", fake.NewBus(), nil, reads)

	run := executingRun(t, s, "reconciled-1")
	historyWrites, restore := failHistoryWrites(h.s3)
	defer restore()

	var refused bool
	cause, err := committedFinish(h, s, reads, run, func(n int) bool {
		refused = refused || n == 1
		return n == 1
	})
	if err != nil {
		t.Errorf("the committed FINISH returned %v", err)
	}
	if !refused {
		t.Fatal("the confirming read was not refused, so nothing was reconciled")
	}
	if got := historyWrites.Load(); got != 1 {
		t.Errorf("the history record was attempted %d times, want 1", got)
	}
	switch finish, state := s.localFinish(run.StartVersion); {
	case state != finishDone:
		t.Errorf("the attempt left a local finish in state %v, want finishDone", state)
	case !errors.Is(finish.Err, cause):
		t.Errorf("the local finish holds %v, want the original error by identity", finish.Err)
	}
}

// TestUnconfirmedFinishGivesUp verifies a FINISH that committed and can read nothing afterwards
// gives up: the append reports the lease lost and the attempt leaves no local finish behind, so
// a waiter that comes later is answered from the manifest, with the halt's kind and message
// and not the original error.
func TestUnconfirmedFinishGivesUp(t *testing.T) {
	h := newLeaseHarness(t)
	bus := fake.NewBus()
	reads := &manifestReads{}
	s := h.faultyStore("worker", bus, nil, reads)

	run := executingRun(t, s, "gave-up-1")
	cause, err := committedFinish(h, s, reads, run, func(int) bool { return true })
	if !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("the FINISH that could read nothing returned %v, want ErrLeaseLost", err)
	}

	if _, state := s.localFinish(run.StartVersion); state != finishUnknown {
		t.Errorf("the attempt that gave up left a local finish in state %v", state)
	}
	if got := slot(s, run.StartVersion); got != leaseReleasingUnwinding {
		t.Errorf("slot is %v, want leaseReleasingUnwinding: a give-up still paces its retry", got)
	}
	if published(bus, doneSubject(run.StartVersion)) {
		t.Error("the attempt that gave up published done")
	}
	if m := mustManifest(t, s, run.StartVersion); !manifestTerminal(m) {
		t.Fatalf("manifest is %v, want terminal by this node's event", m.GetStatus())
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	switch err := s.WaitRun(ctx, run.StartVersion); {
	case errors.Is(err, cause):
		t.Error("a late waiter got the original error, which the attempt that gave up no longer holds")
	case !isA[*AbortError](err) || err.Error() != cause.Error():
		t.Errorf("a late waiter got %v, want an abort carrying %q", err, cause.Error())
	}
}

// TestRegistrationLostBeforeFinishConfirmed verifies a registration lost, and the run's lease with
// it, between a FINISH's commit and its confirmation, does not cost the FINISH its
// cleanup: the winner is known by its event key, not by the slot.
func TestRegistrationLostBeforeFinishConfirmed(t *testing.T) {
	for _, tc := range []struct {
		name string
		// refuse fails the confirming read, after the registration is lost.
		refuse bool
	}{
		{name: "the CAS re-reads", refuse: false},
		{name: "the re-read fails", refuse: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newLeaseHarness(t)
			ctx := context.Background()
			bus := fake.NewBus()
			reads := &manifestReads{}
			queues := map[string]int{"deploys": 1}
			s := h.faultyStore("worker", bus, queues, reads)
			observer := h.store("observer", 10*time.Second)

			queued := startQueuedRun(t, s, "heartbeat-1", "deploys")
			claimed, won := s.claimEntry(ctx, deployKey, scanOne(t, s), verdicts{})
			if !won {
				t.Fatal("expected the queued run claimed")
			}
			run := queued
			run.token = claimed.resource.token
			if err := s.SetRunning(ctx, run); err != nil {
				t.Fatalf("SetRunning: %v", err)
			}
			if !s.beginExecution(run.token) {
				t.Fatal("failed to take the slot for the execution")
			}

			var (
				committed *fsmv1.RunManifest
				during    leaseState
			)
			cause, err := committedFinish(h, s, reads, run, func(n int) bool {
				if n != 1 {
					return false
				}
				loseRegistration(s)
				during = slot(s, run.StartVersion)
				committed = mustManifest(t, observer, run.StartVersion)
				return tc.refuse
			})
			if err != nil {
				t.Fatalf("the committed FINISH returned %v", err)
			}
			if during != leaseUnwinding {
				t.Fatalf("slot was %v after the registration was lost, want leaseUnwinding", during)
			}

			checkWon(t, s, bus, run, cause)
			if !proto.Equal(committed, mustManifest(t, observer, run.StartVersion)) {
				t.Error("the terminal manifest changed after the commit")
			}
			q, _, err := s.getQueue(ctx, "deploys")
			if err != nil {
				t.Fatalf("getQueue: %v", err)
			}
			if findJob(q, run.StartVersion) != nil {
				t.Errorf("the finished run kept its roster entry: %+v", q.GetJobs())
			}
			// Never a releasing state: the lease was already gone, so nothing was released
			// and no retry is paced.
			if got := slot(s, run.StartVersion); got != leaseUnwinding {
				t.Errorf("slot is %v, want leaseUnwinding", got)
			}
			s.endExecution(run.token)
			if got := slot(s, run.StartVersion); got != leaseFree {
				t.Errorf("slot is %v after the goroutine returned, want leaseFree", got)
			}
		})
	}
}

// TestFailedSettleKeepsExecutionsLease verifies a settle whose FINISH fails before its CAS
// decides anything leaves the lease alone. The run it meant to settle may have begun executing
// under it, on the same acquisition, and that execution must not lose its lease to a failure
// that was never its own.
func TestFailedSettleKeepsExecutionsLease(t *testing.T) {
	for _, tc := range []struct {
		name string
		// fail arms the failure of the settle's FINISH, once the execution has begun.
		fail func(h *leaseHarness, s *objectStore, reads *manifestReads, run Run)
	}{
		{
			name: "the event PUT fails",
			fail: func(h *leaseHarness, s *objectStore, reads *manifestReads, run Run) {
				var failed atomic.Bool
				h.s3.SetPrePut(func(key string) {
					if strings.Contains(key, "events/") && failed.CompareAndSwap(false, true) {
						h.s3.SetFailPut(key)
					}
				})
			},
		},
		{
			name: "the manifest PUT fails",
			fail: func(h *leaseHarness, s *objectStore, reads *manifestReads, run Run) {
				failManifestPut(h.s3)
			},
		},
		{
			name: "the manifest GET fails",
			fail: func(h *leaseHarness, s *objectStore, reads *manifestReads, run Run) {
				forgetManifest(run)
				reads.arm(func(n int) bool { return n == 1 })
			},
		},
	} {
		for _, executing := range []bool{true, false} {
			name := tc.name + ", no execution"
			if executing {
				name = tc.name + ", execution begun"
			}
			t.Run(name, func(t *testing.T) {
				h := newLeaseHarness(t)
				ctx := context.Background()
				reads := &manifestReads{}
				s := h.faultyStore("worker", nil, nil, reads)

				run := startRun(t, s, "settle-1")
				epoch := mustManifest(t, s, run.StartVersion).GetLeaseEpoch()
				// cancelOwnedRun reads the manifest, finds it PENDING and builds its settle;
				// the runner fires in the window before the settle's FINISH reaches storage.
				want := leaseHeld
				reads.arm(func(n int) bool {
					reads.armed.Store(false)
					if executing {
						want = leaseExecuting
						if !s.beginExecution(run.token) {
							t.Error("failed to take the slot for the execution")
						}
					}
					tc.fail(h, s, reads, run)
					return false
				})

				err := s.cancelOwnedRun(ctx, run.token, &CancelError{Reason: "raced"})
				h.s3.SetPrePut(nil)
				h.s3.SetFailPut("")
				reads.armed.Store(false)
				if err == nil || errors.Is(err, ErrLeaseLost) {
					t.Fatalf("the failed settle returned %v, want its storage error", err)
				}

				if got := slot(s, run.StartVersion); got != want {
					t.Fatalf("slot is %v after the failed settle, want %v", got, want)
				}
				m := mustManifest(t, s, run.StartVersion)
				if m.GetOwnerNode() != "worker" || m.GetLeaseEpoch() != epoch || manifestTerminal(m) {
					t.Errorf("manifest is owned by %q at epoch %d, status %v; want this node at epoch %d, not terminal",
						m.GetOwnerNode(), m.GetLeaseEpoch(), m.GetStatus(), epoch)
				}
				if !executing {
					return
				}
				if err := s.SetRunning(ctx, run); err != nil {
					t.Errorf("the execution could not record its start: %v", err)
				}
				if err := appendComplete(s, run); err != nil {
					t.Errorf("the execution's next append: %v", err)
				}
			})
		}
	}
}

// TestUnserializableFinishIsNotRetriedInPlace verifies a FINISH that does not serialize, from
// the run's own goroutine, gives the run back on the failed-resume interval and reports the
// lease lost, so the finisher is not run again; a settle with the same event keeps its lease.
func TestUnserializableFinishIsNotRetriedInPlace(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := context.Background()
	s := h.store("worker", 10*time.Second)
	// A FINISH retry would come within 15 ms; a failed resume's is 100 s away.
	s.cfg.HeartbeatPeriod = 10 * time.Millisecond

	garbled := func(run Run) *fsmv1.StateEvent {
		event := finishEvent(run, "done")
		event.Error = "bad \xff bytes"
		return event
	}

	run := executingRun(t, s, "garbled-1")
	puts := h.s3.Puts()
	if _, err := s.Append(ctx, run, garbled(run)); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("the unserializable FINISH returned %v, want ErrLeaseLost", err)
	}
	// One PUT, the manifest's release: no event object.
	if got := h.s3.Puts() - puts; got != 1 {
		t.Errorf("the unserializable FINISH made %d PUTs, want the release alone", got)
	}
	if m := mustManifest(t, s, run.StartVersion); m.GetOwnerNode() != "" || manifestTerminal(m) {
		t.Errorf("manifest is status %v owned by %q, want unowned and not terminal", m.GetStatus(), m.GetOwnerNode())
	}
	s.endExecution(run.token)
	time.Sleep(100 * time.Millisecond)
	if got := slot(s, run.StartVersion); got != leaseReleasing {
		t.Errorf("slot is %v long after the FINISH retry interval, want leaseReleasing on the failed-resume one", got)
	}

	settle := startRun(t, s, "garbled-2")
	settle.unstarted = true
	if _, err := s.Append(ctx, settle, garbled(settle)); err == nil || errors.Is(err, ErrLeaseLost) {
		t.Fatalf("the unserializable settle returned %v, want the marshal error", err)
	}
	if got := slot(s, settle.StartVersion); got != leaseHeld {
		t.Errorf("slot is %v after the unserializable settle, want leaseHeld", got)
	}
}

// TestFinishRetryInterval verifies the hold after an unconfirmed FINISH is one heartbeat period
// randomized by half either way, whatever the period: a long one is not cut to nothing.
func TestFinishRetryInterval(t *testing.T) {
	for _, period := range []time.Duration{10 * time.Millisecond, 10 * time.Second, time.Hour} {
		s := &objectStore{cfg: &ObjectStorageConfig{HeartbeatPeriod: period}}
		for range 200 {
			if got := s.finishRetryInterval(); got < period/2 || got > 3*period/2 {
				t.Fatalf("finishRetryInterval with a %v heartbeat = %v, want within %v and %v", period, got, period/2, 3*period/2)
			}
		}
	}
}

// TestRosterReleaseOutlivingItsCall covers a release request that lands after its call has given up
// and the node has claimed the run again. It removes the entry it was sent for: the claim made
// while that entry stood was refused rather than let use it, and one made after has its own.
func TestRosterReleaseOutlivingItsCall(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := context.Background()
	a := h.queueStore("node-a", 10*time.Second, map[string]int{"deploys": 1})

	run := startQueuedRun(t, a, "outlived-1", "deploys")
	entry := scanOne(t, a)
	claimed, won := a.claimEntry(ctx, deployKey, entry, verdicts{})
	if !won {
		t.Fatal("expected node-a to claim the queued run")
	}

	// The roster PUT of the release is parked in storage past its caller's patience. Its body has
	// arrived whole before it parks: storage refuses a write whose caller left halfway through.
	held := h.s3.Hold(func(r *http.Request) bool {
		if r.Method != http.MethodPut || !strings.HasSuffix(r.URL.Path, a.queueKey("deploys")) {
			return false
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("reading the roster release: %v", err)
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		return true
	})
	releaseCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		a.releaseLease(releaseCtx, acquisitionOf(claimed.resource.token), 0)
	}()
	within(t, held.Arrived(), 5*time.Second, "the roster release to reach storage")
	cancel()
	within(t, returned, 5*time.Second, "the release call to return")
	if got := slot(a, run.StartVersion); got != leaseFree {
		t.Fatalf("slot is %v after the release call returned, want leaseFree", got)
	}

	if _, won := a.claimEntry(ctx, deployKey, entry, verdicts{}); won {
		t.Fatal("node-a claimed the run on the admission being released")
	}
	held.Release()

	var again claimedRun
	eventually(t, 5*time.Second, func() bool {
		again, won = a.claimEntry(ctx, deployKey, entry, verdicts{})
		return won
	}, "the run was never claimed again after its late release landed")
	q, _, err := a.getQueue(ctx, "deploys")
	if err != nil {
		t.Fatalf("getQueue: %v", err)
	}
	if id := a.admissionOf(acquisitionOf(again.resource.token)); len(q.GetJobs()) != 1 || findAdmission(q, id) == nil {
		t.Errorf("the roster is %v, want the new admission alone", q.GetJobs())
	}
}

// TestUnconfirmedFinishUnderEndedContext verifies a FINISH appended under a context that has
// ended, as a shutdown or an operator's cancel leaves the run's, still gives the run back when
// storage fails it: an append does not inherit its caller's cancellation (record), so the
// release that follows the failure reaches storage and the manifest is left unowned, not owned
// behind a slot nothing will release.
func TestUnconfirmedFinishUnderEndedContext(t *testing.T) {
	for _, tc := range []struct {
		name  string
		ended func() (context.Context, context.CancelFunc)
	}{
		{name: "canceled", ended: func() (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			return ctx, cancel
		}},
		{name: "past its deadline", ended: func() (context.Context, context.CancelFunc) {
			return context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newLeaseHarness(t)
			s := h.store("worker", 10*time.Second)
			ctx, cancel := tc.ended()
			defer cancel()

			run := executingRun(t, s, "ended-1")
			failManifestPut(h.s3)
			_, err := s.Append(ctx, run, finishEvent(run, "done"))
			h.s3.SetPrePut(nil)
			h.s3.SetFailPut("")
			if !errors.Is(err, ErrLeaseLost) {
				t.Fatalf("the unconfirmed FINISH returned %v, want ErrLeaseLost", err)
			}
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("the FINISH failed on its caller's context, not on storage: %v", err)
			}
			if m := mustManifest(t, s, run.StartVersion); m.GetOwnerNode() != "" || manifestTerminal(m) {
				t.Errorf("manifest is status %v owned by %q, want unowned and not terminal", m.GetStatus(), m.GetOwnerNode())
			}
			if got := slot(s, run.StartVersion); got != leaseReleasingUnwinding {
				t.Errorf("slot is %v, want leaseReleasingUnwinding", got)
			}
		})
	}
}
