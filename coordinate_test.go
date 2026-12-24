package fsm

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"
	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
)

func TestWithJitter(t *testing.T) {
	const d = time.Second
	for range 100 {
		j := withJitter(d)
		if j < 3*d/4 || j >= 5*d/4 {
			t.Fatalf("expected jitter within [0.75d, 1.25d), got %s", j)
		}
	}

	// Durations too small to jitter pass through instead of panicking rand.N.
	for _, d := range []time.Duration{0, 1} {
		if got := withJitter(d); got != d {
			t.Fatalf("expected %d passed through, got %s", d, got)
		}
	}
}

// stubCoordinator is a leaseCoordinator with a fixed set of held leases.
type stubCoordinator struct {
	held map[ulid.ULID]bool
}

func (s *stubCoordinator) heartbeatQueues(context.Context) {}

func (s *stubCoordinator) leasesLost() <-chan struct{} { return nil }

func (s *stubCoordinator) claimRuns(context.Context, []fsmKey) ([]claimedRun, error) {
	return nil, nil
}

func (s *stubCoordinator) holds(token fenceable) bool { return s.held[token.fence().RunVersion] }

func (s *stubCoordinator) coordinationIntervals() (time.Duration, time.Duration) {
	return time.Hour, time.Hour
}

func (s *stubCoordinator) pendingCancellations(context.Context) (map[fenceable]error, error) {
	return nil, nil
}

func (s *stubCoordinator) cancelOwnedRun(context.Context, fenceable, error) error { return nil }

type stubFence FencingToken

func (f *stubFence) fence() FencingToken { return FencingToken(*f) }

type leaseCheck func(fenceable) bool

func (check leaseCheck) holds(token fenceable) bool { return check(token) }

// wakeCoordinator counts claim passes. It embeds stubCoordinator — whose intervals are an hour,
// so the periodic scan never fires and only the pending wakeup drives a pass — and inherits any
// methods the interface later grows, overriding only claimRuns to count.
type wakeCoordinator struct {
	stubCoordinator

	claimCount atomic.Int32
}

func (w *wakeCoordinator) claimRuns(context.Context, []fsmKey) ([]claimedRun, error) {
	w.claimCount.Add(1)
	return nil, nil
}

func (w *wakeCoordinator) claims() int { return int(w.claimCount.Load()) }

// runWakeLoop starts a coordinate loop over a wakeCoordinator (hour-long cadence, so only the
// pending wakeup can drive a claim pass) and waits until it has subscribed to the pending
// subject. It returns the bus and coordinator for driving and asserting the wake.
func runWakeLoop(t *testing.T) (*fake.Bus, *wakeCoordinator) {
	t.Helper()

	bus := fake.NewBus()
	lc := &wakeCoordinator{}
	m := &Manager{
		logger:  slog.Default(),
		bus:     bus,
		done:    make(chan struct{}),
		fsms:    map[fsmKey]*fsm{},
		running: map[ulid.ULID]runHandle{},
	}

	loopDone := make(chan struct{})
	go func() { defer close(loopDone); m.coordinate(lc) }()
	t.Cleanup(func() { close(m.done); <-loopDone })

	eventually(t, 2*time.Second, func() bool {
		return bus.SubscriberCount(subjectPending) >= 1
	}, "coordinate never subscribed to the pending subject")
	return bus, lc
}

func publishPending(bus *fake.Bus) {
	bus.Publish(subjectPending, &fsmv1.RunEvent{Kind: fsmv1.RunEventKind_RUN_EVENT_KIND_PENDING})
}

// TestClaimWakeSurvivesPendingStream covers the wakeArmed guard, which the single-event consumer
// test cannot: a continuous stream of pending events faster than claimWakeDelay must not starve
// the claim pass. With the guard the first event arms the wake and it fires on schedule; without
// it, each event would reset the timer and the pass would never run.
func TestClaimWakeSurvivesPendingStream(t *testing.T) {
	bus, lc := runWakeLoop(t)

	stop, streamDone := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(streamDone)
		ticker := time.NewTicker(claimWakeDelay / 3)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				publishPending(bus)
			}
		}
	}()
	defer func() { close(stop); <-streamDone }()

	eventually(t, 2*time.Second, func() bool { return lc.claims() >= 1 },
		"a continuous pending stream starved the claim pass — the wake never fired")
}

// TestClaimWakeRearmsAfterFiring covers the wakeArmed reset: after a wake fires, a later pending
// event must arm a fresh one. A guard left stuck would wake exactly once and ignore every
// subsequent event.
func TestClaimWakeRearmsAfterFiring(t *testing.T) {
	bus, lc := runWakeLoop(t)

	publishPending(bus)
	eventually(t, 2*time.Second, func() bool { return lc.claims() >= 1 }, "the first pending event never woke a claim pass")

	// After the first wake has fired, a fresh event must wake another pass.
	time.Sleep(claimWakeDelay + 150*time.Millisecond)
	publishPending(bus)
	eventually(t, 2*time.Second, func() bool { return lc.claims() >= 2 }, "a pending event after the first wake never re-armed it")
}

// TestCancelUnleased verifies the sweep's selectivity: exactly the executing runs whose lease
// is gone are canceled, with cause ErrLeaseLost.
func TestCancelUnleased(t *testing.T) {
	m := &Manager{
		logger:  slog.Default(),
		running: map[ulid.ULID]runHandle{},
	}

	leased, unleased := ulid.Make(), ulid.Make()
	leasedCtx, leasedCancel := context.WithCancelCause(context.Background())
	unleasedCtx, unleasedCancel := context.WithCancelCause(context.Background())
	defer leasedCancel(nil)
	defer unleasedCancel(nil)
	m.running[leased] = runHandle{token: &stubFence{RunVersion: leased}, stop: leasedCancel}
	m.running[unleased] = runHandle{token: &stubFence{RunVersion: unleased}, stop: unleasedCancel}

	m.cancelUnleased(leaseCheck(func(token fenceable) bool { return token.fence().RunVersion == leased }))

	if err := leasedCtx.Err(); err != nil {
		t.Fatalf("expected the leased run left running, got %v", err)
	}
	if unleasedCtx.Err() == nil {
		t.Fatal("expected the unleased run canceled")
	}
	if cause := context.Cause(unleasedCtx); !errors.Is(cause, ErrLeaseLost) {
		t.Fatalf("expected cancellation cause ErrLeaseLost, got %v", cause)
	}
}

// cancelStub is a minimal cancelSweeper: a fixed set of pending cancellations, a record of every
// run driven through cancelOwnedRun, and an optional set whose cancellation fails — enough to
// assert the sweep's routing and its resilience without an object store.
type cancelStub struct {
	pending      map[fenceable]error
	failOn       map[ulid.ULID]bool
	ownedCancels []fenceable
}

func (c *cancelStub) pendingCancellations(context.Context) (map[fenceable]error, error) {
	return c.pending, nil
}

func (c *cancelStub) cancelOwnedRun(_ context.Context, token fenceable, _ error) error {
	version := token.fence().RunVersion
	c.ownedCancels = append(c.ownedCancels, token)
	if c.failOn[version] {
		return errors.New("cancel owned run failed")
	}
	return nil
}

// TestSweepCancellationsRoutesByExecution verifies driveCancel's split (the cancel counterpart
// to TestCancelUnleased): an executing run is stopped via its local context with the cause,
// while a run this node owns but is not executing is driven to terminal via cancelOwnedRun. The
// integration tests cover each path end to end; this asserts the routing in isolation.
func TestSweepCancellationsRoutesByExecution(t *testing.T) {
	executing, queued := ulid.Make(), ulid.Make()
	execCtx, execCancel := context.WithCancelCause(context.Background())
	defer execCancel(nil)

	m := &Manager{
		logger:  slog.Default(),
		running: map[ulid.ULID]runHandle{executing: {cancel: execCancel}},
	}
	queuedToken := &stubFence{RunVersion: queued}
	stub := &cancelStub{pending: map[fenceable]error{
		&stubFence{RunVersion: executing}: errors.New("stop executing"),
		queuedToken:                       errors.New("stop queued"),
	}}

	m.sweepCancellations(context.Background(), stub)

	if execCtx.Err() == nil {
		t.Fatal("expected the executing run's context canceled")
	}
	if cause := context.Cause(execCtx); cause == nil || cause.Error() != "stop executing" {
		t.Fatalf("expected the executing run canceled with its cause, got %v", cause)
	}
	if len(stub.ownedCancels) != 1 || stub.ownedCancels[0] != queuedToken {
		t.Fatalf("expected only the non-executing run driven via cancelOwnedRun, got %v", stub.ownedCancels)
	}
}

// TestSweepCancellationsContinuesPastFailure verifies the sweep attempts every pending cancel even
// when one cancelOwnedRun fails — one wedged run must not strand the cancellation of the rest. The
// cancelSweeper seam lets this be asserted directly, without an object store.
func TestSweepCancellationsContinuesPastFailure(t *testing.T) {
	first, second := ulid.Make(), ulid.Make()
	m := &Manager{
		logger:  slog.Default(),
		running: map[ulid.ULID]runHandle{}, // neither is executing → both go through cancelOwnedRun
	}
	stub := &cancelStub{
		pending: map[fenceable]error{
			&stubFence{RunVersion: first}:  errors.New("stop first"),
			&stubFence{RunVersion: second}: errors.New("stop second"),
		},
		failOn: map[ulid.ULID]bool{first: true, second: true},
	}

	m.sweepCancellations(context.Background(), stub)

	if len(stub.ownedCancels) != 2 {
		t.Fatalf("expected every owned cancel attempted despite failures, got %v", stub.ownedCancels)
	}
}

// TestClaimPassContinuesPastFailedDispatch is the claim-loop twin of
// TestResumeContinuesPastFailedRun: a run whose dispatch fails must not stop the periodic
// claim pass from completing the runs claimed after it.
func TestClaimPassContinuesPastFailedDispatch(t *testing.T) {
	nodes := 0
	b := newObjectBackendWith(t, func(cfg *ObjectStorageConfig) {
		nodes++
		cfg.LeaseTimeout = 150 * time.Millisecond
		cfg.HeartbeatPeriod = 50 * time.Millisecond
		cfg.ClaimInterval = 75 * time.Millisecond
		if nodes == 1 {
			cfg.LeaseTimeout, cfg.HeartbeatPeriod = 2*time.Hour, time.Hour
			cfg.ClaimInterval = time.Hour
		}
	})
	ctx := context.Background()

	m1, _ := b.newManager(nil)
	var (
		entered = make(chan struct{}, 2)
		block   = make(chan struct{})
	)
	defer close(block)
	start := blockingFSM(t, m1, "cpoison", entered, block)

	// cpoison-1 sorts before cpoison-2 in the lock listing, so the poisoned run is dispatched
	// first on the pass that claims both, and the healthy one only completes if that pass
	// keeps going. (Later passes skip the poisoned run: the failed resume defers it.)
	v1, err := start(ctx, "cpoison-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("failed to start FSM: %v", err)
	}
	<-entered
	v2, err := start(ctx, "cpoison-2", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("failed to start FSM: %v", err)
	}
	<-entered

	store := m1.store.(*objectStore)
	if _, err := store.casManifest(ctx, v1, func(m *fsmv1.RunManifest) error {
		m.Resource = []byte("corrupt")
		return nil
	}); err != nil {
		t.Fatalf("failed to corrupt resource: %v", err)
	}

	expireRecord(t, store)

	// No explicit Resume: only m2's claim loop can complete the healthy run.
	m2, _ := b.newManager(nil)
	completingFSM(t, m2, "cpoison")

	waitCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := m2.Wait(waitCtx, v2); err != nil {
		t.Fatalf("healthy run behind the poisoned one completed with error: %v", err)
	}
}

// TestCoordinateStopsPromptly pins that shutdown does not wait out heartbeat or claim ticks:
// the coordinate goroutine exits as soon as done closes.
func TestCoordinateStopsPromptly(t *testing.T) {
	b := newObjectBackendWith(t, func(cfg *ObjectStorageConfig) {
		cfg.LeaseTimeout = time.Second
		cfg.HeartbeatPeriod = 20 * time.Millisecond
		cfg.ClaimInterval = 20 * time.Millisecond
	})
	m, stop := b.newManager(nil)
	completingFSM(t, m, "tick")
	time.Sleep(100 * time.Millisecond) // let a few heartbeat and claim ticks run

	begun := time.Now()
	stop()
	if elapsed := time.Since(begun); elapsed > 2*time.Second {
		t.Fatalf("shutdown with an active coordinate loop took %s", elapsed)
	}
}

func TestLeaseLossStopsCapturedExecution(t *testing.T) {
	version := ulid.Make()
	old := &stubFence{RunVersion: version, LeaseEpoch: 1}
	next := &stubFence{RunVersion: version, LeaseEpoch: 2}
	first, stopFirst := context.WithCancelCause(t.Context())
	defer stopFirst(nil)
	second, stopSecond := context.WithCancelCause(t.Context())
	defer stopSecond(nil)
	m := &Manager{logger: slog.Default(), running: map[ulid.ULID]runHandle{
		version: {token: old, stop: stopFirst},
	}}
	m.cancelUnleased(leaseCheck(func(token fenceable) bool {
		// The old execution exits and a successor registers during the check.
		m.mu.Lock()
		m.running[version] = runHandle{token: next, stop: stopSecond}
		m.mu.Unlock()
		return token == next
	}))
	if !errors.Is(context.Cause(first), ErrLeaseLost) || second.Err() != nil {
		t.Fatalf("old cause=%v successor cause=%v", context.Cause(first), context.Cause(second))
	}
}
