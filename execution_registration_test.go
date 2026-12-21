package fsm

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/oklog/ulid/v2"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/protobuf/proto"
)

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
	// The duplicate resume read the executing run again; its row still says it is running, so
	// nothing takes it for a run that never started.
	if bolt, ok := m.store.(*boltStore); ok {
		row, err := runRow(bolt.memDB.Txn(false), version)
		if err != nil {
			t.Fatalf("row: %v", err)
		}
		if row.State != fsmv1.RunState_RUN_STATE_RUNNING {
			t.Fatalf("expected the executing run's row still RUNNING after a second resume, got %s", row.State)
		}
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
		m.claimPass(ctx, s)
		return entries.Load() == 2
	}, "the run was never claimed and executed after its goroutine returned")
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

// TestLeaseLostBeforeStartIsNotClaimed verifies the slot is the goroutine's from before the run
// registers: a lease lost while the run's start is being recorded is not claimed here, and the
// claim pass writes nothing, until the refused goroutine has returned. The loss is staged inside
// the start's own conditional PUT, before it reaches storage. Object backend only.
func TestLeaseLostBeforeStartIsNotClaimed(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	var (
		m       *Manager
		version ulid.ULID
		started = make(chan struct{})
		staged  atomic.Bool
	)
	loseLease := func() {
		<-started
		s := m.store.(*objectStore)
		peerTakesOver(t, s, version)
		s.extendLeases(ctx)
		peerHandsBack(t, s, version)
		released := mustManifest(t, s, version)

		m.claimPass(ctx, s)
		if got := mustManifest(t, s, version); !proto.Equal(got, released) {
			t.Errorf("the claim pass wrote the manifest of a run whose goroutine had not returned: owner %q at epoch %d", got.GetOwnerNode(), got.GetLeaseEpoch())
		}
	}
	b := newObjectBackendWith(t, func(cfg *ObjectStorageConfig) {
		cfg.HeartbeatPeriod = time.Hour
		cfg.ClaimInterval = time.Hour
		cfg.Client = s3.New(cfg.Client.Options(), func(o *s3.Options) {
			o.HTTPClient = smithyhttp.ClientDoFunc(func(req *http.Request) (*http.Response, error) {
				if req.Method == http.MethodPut && req.Header.Get("If-Match") != "" && staged.CompareAndSwap(false, true) {
					loseLease()
				}
				return http.DefaultClient.Do(req)
			})
		})
	})
	m, _ = b.newManager(nil)

	unblock := make(chan struct{})
	close(unblock)
	start, _, entries, _ := countingFSM(t, m, "prestart", make(chan struct{}, 1), unblock)

	var err error
	version, err = start(ctx, "prestart-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	close(started)

	eventually(t, 5*time.Second, func() bool {
		m.claimPass(ctx, m.store.(*objectStore))
		return entries.Load() == 1
	}, "the run was never claimed and executed after its refused goroutine returned")
	if err := m.Wait(ctx, version); err != nil {
		t.Fatalf("wait: %v", err)
	}
}

// TestDeferredSlotHasTwoHolds verifies when a released run may be claimed here again: not while
// its goroutine has yet to return, not while the release's retry timer still holds it back, and at
// once when both are gone, whichever goes last. A clear or an exit from an earlier acquisition of
// the same run frees nothing. The manifest release fails throughout, so the manifest still names
// this node and only the slot keeps a claim pass from taking the run.
func TestDeferredSlotHasTwoHolds(t *testing.T) {
	t.Parallel()
	retryCleared := func(s *objectStore, token fenceable) { s.advance(acquisitionOf(token), releaseEnded) }
	for _, tc := range []struct {
		name        string
		first, last func(*objectStore, fenceable)
	}{
		{"goroutine returns last", retryCleared, (*objectStore).endExecution},
		{"retry hold cleared last", (*objectStore).endExecution, retryCleared},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newLeaseHarness(t)
			s := h.store("node-a", 10*time.Second)
			ctx := context.Background()

			run := startRun(t, s, "holds-1")
			if !s.beginExecution(run.token) {
				t.Fatal("expected the held run to begin executing")
			}
			epoch := mustManifest(t, s, run.StartVersion).GetLeaseEpoch()

			h.s3.SetFailPut(s.manifestKey(run.StartVersion))
			s.releaseLease(ctx, acquisitionFor(run), time.Hour)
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
			tc.first(s, run.token)
			unclaimed("with one hold left")
			tc.last(s, run.token)

			claimed, err := s.claimRuns(ctx, []fsmKey{deployKey})
			if err != nil || len(claimed) != 1 {
				t.Fatalf("expected the run claimed once both holds were gone, got %v (err=%v)", claimed, err)
			}
			if got := mustManifest(t, s, run.StartVersion).GetLeaseEpoch(); got != epoch+1 {
				t.Fatalf("expected the claim at epoch %d, got %d", epoch+1, got)
			}

			// The later acquisition is executing; the earlier one's exit and clear arrive late.
			successor := acquisitionOf(claimed[0].resource.token)
			if !s.beginExecution(successor) {
				t.Fatal("expected the successor to begin executing")
			}
			s.advance(successor, leaseLost)
			s.endExecution(run.token)
			s.advance(acquisitionFor(run), releaseEnded)
			unclaimed("after an exit from an earlier acquisition")
		})
	}
}

// slotFree reports whether the store's lease table has no slot for the run.
func slotFree(s *objectStore, version ulid.ULID) bool {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	_, taken := s.leases[version]
	return !taken
}

// TestRefusedDispatchGivesBackItsClaim verifies what follows a dispatch that register refuses on
// the object backend, which the slot should have made impossible: the executing run's handle is
// left in place, and the refused claim is released and its slot unmarked instead of being held
// with nobody running it. The test breaks the invariant by clearing the executing run's hold.
func TestRefusedDispatchGivesBackItsClaim(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	b := newObjectBackendWith(t, func(cfg *ObjectStorageConfig) {
		cfg.HeartbeatPeriod = time.Hour
		cfg.ClaimInterval = time.Hour
	})
	m, _ := b.newManager(nil)
	s := m.store.(*objectStore)

	entered, unblock := make(chan struct{}, 1), make(chan struct{})
	start, _, entries, _ := countingFSM(t, m, "refused", entered, unblock)
	version, err := start(ctx, "refused-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	within(t, entered, 5*time.Second, "the run's first execution")
	first, _ := m.executing(version)

	peerTakesOver(t, s, version)
	s.extendLeases(ctx)
	peerHandsBack(t, s, version)
	s.endExecution(first.token)

	claimed, err := s.claimRuns(ctx, m.registeredKeys())
	if err != nil || len(claimed) != 1 {
		t.Fatalf("expected the freed slot to admit a claim, got %v (err=%v)", claimed, err)
	}
	refused := acquisitionOf(claimed[0].resource.token)
	m.claimPass(ctx, claimedRuns(claimed))

	eventually(t, 5*time.Second, func() bool {
		return mustManifest(t, s, version).GetOwnerNode() == ""
	}, "the refused claim was left holding the run's lease")
	if now, _ := m.executing(version); now.token != first.token {
		t.Fatal("the refused dispatch replaced or removed the executing run's handle")
	}
	// The release's retry timer is the slot's only remaining hold.
	eventually(t, 5*time.Second, func() bool {
		s.advance(refused, releaseEnded)
		return slotFree(s, version)
	}, "the refused dispatch left its slot marked executing")

	close(unblock)
	eventually(t, 5*time.Second, func() bool {
		_, executing := m.executing(version)
		return !executing
	}, "the first execution never returned")
	if got := entries.Load(); got != 1 {
		t.Fatalf("expected the refused dispatch not to execute, got %d executions", got)
	}
}

// claimedRuns is a claim pass's result, handed to the Manager to dispatch.
type claimedRuns []claimedRun

func (c claimedRuns) claimRuns(context.Context, []fsmKey) ([]claimedRun, error) { return c, nil }

// TestRegistrationSurvivesTransitionPanic verifies a run stays registered across a transition
// that panics, which the retry interceptor recovers and retries, and that its registration and
// its slot are both gone once it has finished.
func TestRegistrationSurvivesTransitionPanic(t *testing.T) {
	t.Parallel()
	runBackends(t, testRegistrationSurvivesTransitionPanic)
}

func testRegistrationSurvivesTransitionPanic(t *testing.T, b *backend) {
	t.Parallel()
	ctx := context.Background()
	m, _ := b.newManager(nil)

	var (
		attempts   atomic.Int32
		registered atomic.Bool
	)
	start, _, err := m.Register[orderReq, orderResp]("panics").
		Start("work", func(_ context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			if attempts.Add(1) == 1 {
				panic("first attempt")
			}
			_, ok := m.executing(req.Run().StartVersion)
			registered.Store(ok)
			return nil, nil
		}).
		End("done").
		Build(ctx)
	if err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}

	version, err := start(ctx, "panics-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	if err := m.Wait(ctx, version); err != nil {
		t.Fatalf("wait: %v", err)
	}
	if !registered.Load() {
		t.Fatal("expected the run still registered on the attempt after its panic")
	}
	eventually(t, 5*time.Second, func() bool {
		_, executing := m.executing(version)
		return !executing
	}, "the run stayed registered after its goroutine returned")
	s, leased := m.store.(*objectStore)
	if !leased {
		return
	}
	eventually(t, 5*time.Second, func() bool { return slotFree(s, version) },
		"the run's slot was still held after its goroutine returned")
}

// TestSlotHeldThroughFinish verifies the registration and the slot outlive the run's final
// write: while the finished run's cleanup is still deleting its resource lock, the run is
// registered and its slot refuses a claim. Object backend only.
func TestSlotHeldThroughFinish(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	var (
		m       *Manager
		version ulid.ULID
		started = make(chan struct{})
		checked atomic.Bool
	)
	duringCleanup := func() {
		<-started
		s := m.store.(*objectStore)
		if !manifestTerminal(mustManifest(t, s, version)) {
			t.Error("expected the lock deleted only after the manifest is terminal")
		}
		if _, executing := m.executing(version); !executing {
			t.Error("expected the run registered while its cleanup is in flight")
		}
		if r := s.reserveClaim(version); r != nil {
			s.advance(r, claimAbandoned)
			t.Error("expected the slot to refuse a claim while the run's goroutine has not returned")
		}
	}
	b := newObjectBackendWith(t, func(cfg *ObjectStorageConfig) {
		cfg.Client = s3.New(cfg.Client.Options(), func(o *s3.Options) {
			o.HTTPClient = smithyhttp.ClientDoFunc(func(req *http.Request) (*http.Response, error) {
				if req.Method == http.MethodDelete && checked.CompareAndSwap(false, true) {
					duringCleanup()
				}
				return http.DefaultClient.Do(req)
			})
		})
	})
	m, _ = b.newManager(nil)

	unblock := make(chan struct{})
	close(unblock)
	start, _, _, _ := countingFSM(t, m, "finishing", make(chan struct{}, 1), unblock)

	var err error
	version, err = start(ctx, "finishing-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	close(started)
	if err := m.Wait(ctx, version); err != nil {
		t.Fatalf("wait: %v", err)
	}
	s := m.store.(*objectStore)
	eventually(t, 5*time.Second, func() bool { return checked.Load() && slotFree(s, version) },
		"the finished run's slot was never freed")
}

// parkingTracer hands the first span it starts for one FSM an End that reports on parked and then
// waits for release; every other span is a no-op.
type parkingTracer struct {
	noop.Tracer
	suffix  string
	armed   atomic.Bool
	parked  chan struct{}
	release chan struct{}
	once    sync.Once
}

// newParkingTracer parks the span of the FSM registered under action, and releases it when the
// test ends if the test has not.
func newParkingTracer(t *testing.T, action string) *parkingTracer {
	p := &parkingTracer{suffix: "." + action, parked: make(chan struct{}), release: make(chan struct{})}
	p.armed.Store(true)
	t.Cleanup(p.resume)
	return p
}

func (p *parkingTracer) resume() { p.once.Do(func() { close(p.release) }) }

func (p *parkingTracer) Start(ctx context.Context, name string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	ctx, span := p.Tracer.Start(ctx, name, opts...)
	if !strings.HasSuffix(name, p.suffix) || !p.armed.CompareAndSwap(true, false) {
		return ctx, span
	}
	return ctx, parkingSpan{Span: span, tracer: p}
}

type parkingSpan struct {
	trace.Span
	tracer *parkingTracer
}

func (s parkingSpan) End(...trace.SpanEndOption) {
	close(s.tracer.parked)
	<-s.tracer.release
}

// TestRegisteredThroughSpanEnd verifies the registration is the goroutine's until everything
// else it does on its way out is done: while a finished run's span is still ending, the run is
// registered, and it is not once the span has ended.
func TestRegisteredThroughSpanEnd(t *testing.T) {
	t.Parallel()
	runBackends(t, testRegisteredThroughSpanEnd)
}

func testRegisteredThroughSpanEnd(t *testing.T, b *backend) {
	t.Parallel()
	ctx := context.Background()
	m, _ := b.newManager(nil)
	tracer := newParkingTracer(t, "ending")
	m.tracer = tracer

	unblock := make(chan struct{})
	close(unblock)
	start, _, _, _ := countingFSM(t, m, "ending", make(chan struct{}, 1), unblock)

	version, err := start(ctx, "ending-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	if err := m.Wait(ctx, version); err != nil {
		t.Fatalf("wait: %v", err)
	}
	within(t, tracer.parked, 5*time.Second, "the run's span to end")
	if _, executing := m.executing(version); !executing {
		t.Fatal("expected the run registered while its span is ending")
	}

	tracer.resume()
	eventually(t, 5*time.Second, func() bool {
		_, executing := m.executing(version)
		return !executing
	}, "the run stayed registered after its goroutine returned")
}

// TestUnwindingRunIsNotClaimedThroughSpanEnd verifies the slot is the goroutine's until
// everything else it does on its way out is done: a run this node lost, whose goroutine has left
// its transitions and is ending its span, is registered and not claimable, and the claim pass
// writes nothing for it; the pass after the span has ended claims and executes it. Object
// backend only.
func TestUnwindingRunIsNotClaimedThroughSpanEnd(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	b := newObjectBackendWith(t, func(cfg *ObjectStorageConfig) {
		// The test drives the heartbeat and the claim pass itself.
		cfg.HeartbeatPeriod = time.Hour
		cfg.ClaimInterval = time.Hour
	})
	m, _ := b.newManager(nil)
	s := m.store.(*objectStore)
	tracer := newParkingTracer(t, "unwinding")
	m.tracer = tracer

	entered, unblock := make(chan struct{}, 1), make(chan struct{})
	start, _, entries, peak := countingFSM(t, m, "unwinding", entered, unblock)

	version, err := start(ctx, "unwinding-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	within(t, entered, 5*time.Second, "the run's first execution")

	peerTakesOver(t, s, version)
	s.extendLeases(ctx)
	m.cancelUnleased(s)
	peerHandsBack(t, s, version)
	released := mustManifest(t, s, version)

	close(unblock)
	within(t, tracer.parked, 5*time.Second, "the lost run's span to end")
	if _, executing := m.executing(version); !executing {
		t.Fatal("expected the run registered while its span is ending")
	}
	if slotFree(s, version) {
		t.Fatal("expected the slot held while the run's span is ending")
	}
	m.claimPass(ctx, s)
	if got := mustManifest(t, s, version); !proto.Equal(got, released) {
		t.Fatalf("the claim pass wrote the manifest of a run whose goroutine had not returned: owner %q at epoch %d", got.GetOwnerNode(), got.GetLeaseEpoch())
	}

	tracer.resume()
	eventually(t, 5*time.Second, func() bool {
		m.claimPass(ctx, s)
		return entries.Load() == 2
	}, "the run was never claimed and executed after its goroutine returned")
	if err := m.Wait(ctx, version); err != nil {
		t.Fatalf("wait: %v", err)
	}
	if got := peak.Load(); got != 1 {
		t.Fatalf("expected one execution at a time, saw %d at once", got)
	}
}

// TestLeaseStateTransitions pins the slot's whole transition table: every state and event pair
// either moves as listed here or changes nothing.
func TestLeaseStateTransitions(t *testing.T) {
	t.Parallel()
	type step struct {
		from leaseState
		ev   leaseEvent
	}
	moves := map[step]leaseState{
		{leaseFree, slotReserved}:                 leaseClaiming,
		{leaseClaiming, leaseInstalled}:           leaseHeld,
		{leaseClaiming, claimAbandoned}:           leaseFree,
		{leaseHeld, executionBegun}:               leaseExecuting,
		{leaseHeld, releaseBegun}:                 leaseReleasing,
		{leaseHeld, leaseLost}:                    leaseFree,
		{leaseExecuting, executionEnded}:          leaseHeld,
		{leaseExecuting, releaseBegun}:            leaseReleasingUnwinding,
		{leaseExecuting, leaseLost}:               leaseUnwinding,
		{leaseUnwinding, executionEnded}:          leaseFree,
		{leaseReleasing, releaseEnded}:            leaseFree,
		{leaseReleasingUnwinding, executionEnded}: leaseReleasing,
		{leaseReleasingUnwinding, releaseEnded}:   leaseUnwinding,
	}
	for from := leaseFree; from <= leaseReleasingUnwinding; from++ {
		for ev := slotReserved; ev <= releaseEnded; ev++ {
			want, moved := moves[step{from, ev}]
			if !moved {
				want = from
			}
			if got, ok := from.on(ev); got != want || ok != moved {
				t.Errorf("state %d on event %d: got %d (moved=%v), want %d (moved=%v)", from, ev, got, ok, want, moved)
			}
		}
	}
}

// TestRefusedReservationAllocatesNothing verifies refusing a run whose slot is taken costs no
// allocation: a claim pass asks it of every run this node already owns. Not parallel, as
// AllocsPerRun requires.
func TestRefusedReservationAllocatesNothing(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.store("node-a", 10*time.Second)
	run := startRun(t, s, "refused-1")

	allocs := testing.AllocsPerRun(1000, func() {
		if s.reserveClaim(run.StartVersion) != nil {
			t.Fatal("expected the owned run's reservation refused")
		}
	})
	if allocs != 0 {
		t.Fatalf("expected a refused reservation to allocate nothing, got %v allocations", allocs)
	}
}
