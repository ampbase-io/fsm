package fsm

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oklog/ulid/v2"
	"go.opentelemetry.io/otel/trace"
)

// severingTracer starts the span of a transition in a context that does not derive from the one it was given.
type severingTracer struct {
	trace.Tracer
	state string
}

func (s severingTracer) Start(ctx context.Context, name string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	ctx, span := s.Tracer.Start(ctx, name, opts...)
	if !strings.HasSuffix(name, "."+s.state) {
		return ctx, span
	}
	return trace.ContextWithSpan(context.Background(), span), span
}

// hands is an interceptor that calls next under what of makes of its context.
func hands(of func(context.Context) context.Context) TransitionInterceptorFunc {
	return passes(func(ctx context.Context) (context.Context, func()) { return of(ctx), func() {} })
}

func foreign(context.Context) context.Context { return context.Background() }

// severed are the places where a caller's code can put a context between a run and its handler.
var severed = map[string]struct {
	tracer bool
	own    []TransitionInterceptorFunc
	every  []TransitionInterceptorFunc
}{
	"WithInterceptors": {own: []TransitionInterceptorFunc{hands(foreign)}},
	"InterceptAll":     {every: []TransitionInterceptorFunc{hands(foreign)}},
	"WithoutCancel":    {own: []TransitionInterceptorFunc{hands(context.WithoutCancel)}},
	"the tracer":       {tracer: true},
}

// severedFSM registers an FSM of one step, which runs under what is put in place says.
func severedFSM(t *testing.T, m *Manager, place string, step Transition[orderReq, orderResp]) Start[orderReq, orderResp] {
	t.Helper()
	at := severed[place]
	if at.tracer {
		m.tracer = severingTracer{Tracer: m.tracer, state: "work"}
	}
	start, _, err := m.Register[orderReq, orderResp]("severed").
		Start("work", step, WithInterceptors[orderReq, orderResp](at.own...)).
		End("done", InterceptAll[orderReq, orderResp](at.every...)).
		Build(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return start
}

// TestSeveredContextEndsWithTheRun: a handler hears of a cancel, a shutdown and a lost lease, with the cause,
// whatever context it was handed.
func TestSeveredContextEndsWithTheRun(t *testing.T) { runBackends(t, testSeveredContextEndsWithTheRun) }

func testSeveredContextEndsWithTheRun(t *testing.T, b *backend) {
	object := b.name == "object" // each case has a backend of its own
	for how, tc := range map[string]struct {
		end   func(m *Manager, stop func(), run Run) error
		cause error
	}{
		"cancel": {end: func(m *Manager, _ func(), run Run) error {
			return m.Cancel(context.Background(), run.StartVersion, "operator")
		}},
		"shutdown": {cause: ErrShutdown, end: func(_ *Manager, stop func(), _ Run) error { go stop(); return nil }},
		"lost lease": {cause: ErrLeaseLost, end: func(m *Manager, _ func(), _ Run) error {
			loseRegistration(m.store.(*objectStore))
			return nil
		}},
	} {
		if tc.cause == ErrLeaseLost && !object {
			continue // there is no lease to lose
		}
		for place := range severed {
			t.Run(how+"/"+place, func(t *testing.T) {
				b := newBoltBackend(t)
				if object {
					b = newObjectBackend(t)
				}
				m, stop := b.newManager(nil)
				release := make(chan struct{})
				t.Cleanup(func() { close(release) }) // before the cleanup that waits for the handler
				entered := make(chan context.Context, 1)
				run := mustStart(t, context.Background(), severedFSM(t, m, place,
					func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
						entered <- ctx
						select {
						case <-ctx.Done():
						case <-release:
						}
						return nil, ctx.Err()
					}))
				ctx := within(t, entered, 5*time.Second, "the handler")
				if err := tc.end(m, stop, run); err != nil {
					t.Fatal(err)
				}
				select {
				case <-ctx.Done():
				case <-time.After(2 * time.Second):
					t.Fatal("the handler's context goes on")
				}
				if tc.cause != nil {
					if got := context.Cause(ctx); got != tc.cause {
						t.Errorf("the handler's context ended with %v, want %v", got, tc.cause)
					}
					return
				}
				mustCancelError(t, context.Cause(ctx), "operator", "the cause")
				mustCancelError(t, waitFor(m, run.StartVersion), "operator", "Wait")
			})
		}
	}
}

// TestTakeoverMeetsASeveredContext: no peer executes a run in a queue's only slot while the handler that had it
// has yet to be told that its lease is lost, on one processor and on several.
func TestTakeoverMeetsASeveredContext(t *testing.T) {
	for _, procs := range []int{1, max(2, runtime.GOMAXPROCS(0))} {
		for place := range severed {
			t.Run(fmt.Sprintf("%s/processors=%d", place, min(procs, 2)), func(t *testing.T) {
				before := runtime.GOMAXPROCS(procs)
				t.Cleanup(func() { runtime.GOMAXPROCS(before) })
				b := newObjectBackendWith(t, func(cfg *ObjectStorageConfig) {
					cfg.LeaseTimeout = 1500 * time.Millisecond
					cfg.ClaimInterval = 25 * time.Millisecond
				})
				b.configureManager = func(cfg *Config) { cfg.DrainTimeout = 100 * time.Millisecond }
				queues := map[string]int{"jobs": 1}
				owner, _ := b.newManager(queues)
				peer, _ := b.newManager(queues)
				release := make(chan struct{})
				t.Cleanup(func() { close(release) }) // before the cleanups that wait for the handlers
				waits := func(entered chan context.Context) Transition[orderReq, orderResp] {
					return func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
						entered <- ctx
						select {
						case <-ctx.Done():
						case <-release:
						}
						return nil, ctx.Err()
					}
				}
				first, second := make(chan context.Context, 2), make(chan context.Context, 2)
				start := severedFSM(t, owner, place, waits(first))
				if _, err := start(context.Background(), "order-1", NewRequest(&orderReq{}, &orderResp{}), WithQueue("jobs")); err != nil {
					t.Fatal(err)
				}
				handler := within(t, first, 5*time.Second, "the first handler")
				driveRenewal(owner.store.(*objectStore)) // its registration lapses, unrenewed
				severedFSM(t, peer, place, waits(second))
				within(t, second, 10*time.Second, "the peer's handler")
				select {
				case <-handler.Done(): // Err would have it told
				default:
					t.Error("the peer executes the run while the first handler has yet to be told")
				}
			})
		}
	}
}

// TestCanceledRunBeginsNoInterceptor: the outermost one begins no more than those further in.
func TestCanceledRunBeginsNoInterceptor(t *testing.T) {
	step, cancel := canceledRun(context.Background())
	cancel()
	if _, err := intercepted(step, noStep, func(TransitionFunc) TransitionFunc {
		return func(context.Context, AnyRequest) (AnyResponse, error) {
			t.Error("the interceptor began")
			return nil, nil
		}
	}); err != context.Canceled {
		t.Errorf("err = %v", err)
	}
}

// intercepted is the chain that a transition of the interceptors every and own, outermost first, runs in, from
// the gate inwards, called under step.
func intercepted(step context.Context, body Transition[orderReq, orderResp], every ...TransitionInterceptorFunc) (AnyResponse, error) {
	req := NewRequest(&orderReq{}, &orderResp{})
	req.withLogger(slog.New(slog.DiscardHandler))
	return newTransition("work", body, TransitionConfig[orderReq, orderResp]{interceptors: callers(every)}).impl(step, req)
}

// TestNextBeginsNothingAfterTheEnd: once the run, what an initializer returned or what an interceptor hands on
// has ended, whoever learns it first, next begins neither the handler nor an interceptor further in.
func TestNextBeginsNothingAfterTheEnd(t *testing.T) {
	oneP(t)
	reason := errors.New("its own reason")
	// Each gives the step's context, what the interceptor hands on, and what ends either.
	for how, tc := range map[string]struct {
		make func() (step context.Context, given func(context.Context) context.Context, end func())
		err  error
	}{
		"the run's cancel, a foreign context": {err: context.Canceled, make: func() (context.Context, func(context.Context) context.Context, func()) {
			step, cancel := canceledRun(context.Background())
			return step, foreign, cancel
		}},
		"the run's cancel, a deadline": {err: context.Canceled, make: func() (context.Context, func(context.Context) context.Context, func()) {
			step, cancel := canceledRun(context.Background())
			return step, func(ctx context.Context) context.Context {
				ctx, stop := context.WithTimeout(ctx, time.Hour)
				t.Cleanup(stop)
				return ctx
			}, cancel
		}},
		"an initializer's own end, a foreign context": {err: context.Canceled, make: func() (context.Context, func(context.Context) context.Context, func()) {
			returned, end := context.WithCancel(context.Background())
			return rejoin(context.Background(), returned), foreign, end
		}},
		"an initializer's deadline, a foreign context": {err: context.DeadlineExceeded, make: func() (context.Context, func(context.Context) context.Context, func()) {
			returned := dueNow()
			return rejoin(context.Background(), returned), foreign, returned.pass
		}},
		"the given one's cancel": {err: context.Canceled, make: func() (context.Context, func(context.Context) context.Context, func()) {
			given, end := context.WithCancelCause(context.Background())
			return context.Background(), func(context.Context) context.Context { return given }, func() { end(reason) }
		}},
		"the given one's deadline": {err: context.DeadlineExceeded, make: func() (context.Context, func(context.Context) context.Context, func()) {
			given := dueNow()
			return context.Background(), func(context.Context) context.Context { return given }, given.pass
		}},
	} {
		const times = 50
		began, wrong := 0, 0
		for range times {
			step, given, end := tc.make()
			ends := hands(func(ctx context.Context) context.Context {
				ctx = given(ctx)
				end()
				return ctx
			})
			further := hands(func(ctx context.Context) context.Context { began++; return ctx })
			_, err := intercepted(step, func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
				began++
				return nil, nil
			}, ends, further)
			if err != tc.err {
				wrong++
			}
		}
		if began != 0 || wrong != 0 {
			t.Errorf("%s: %d began in %d times, and %d answers were not %v", how, began, times, wrong, tc.err)
		}
	}
}

// dueContext ends when pass says that its deadline has passed: no timer of its own tells it.
type dueContext struct {
	context.Context
	deadline time.Time
	done     chan struct{}
}

func dueNow() dueContext {
	return dueContext{context.Background(), time.Now().Add(200 * time.Microsecond), make(chan struct{})}
}

// pass waits for the deadline without leaving the processor, and ends the context. Call it once. Whoever waits on
// Done is told then. On one processor neither they nor a timer come before what the caller does next.
func (c dueContext) pass() {
	for time.Now().Before(c.deadline) {
	}
	close(c.done)
}

func (c dueContext) Deadline() (time.Time, bool) { return c.deadline, true }

func (c dueContext) Done() <-chan struct{} { return c.done }

func (c dueContext) Err() error {
	select {
	case <-c.done:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

// TestNextWaitsUntilTheEndIsTold: a deadline that an interceptor set is told to those derived from it one after
// another, and no handler begins under one that is yet to be told. It takes two processors, and many tries.
func TestNextWaitsUntilTheEndIsTold(t *testing.T) {
	before := runtime.GOMAXPROCS(max(2, runtime.GOMAXPROCS(0)))
	t.Cleanup(func() { runtime.GOMAXPROCS(before) })
	began := 0
	const times = 1500
	for range times {
		var outer context.Context
		var stops []context.CancelFunc
		sets := hands(func(ctx context.Context) context.Context {
			ctx, stop := context.WithTimeout(ctx, 200*time.Microsecond)
			outer, stops = ctx, append(stops, stop)
			return ctx
		})
		derives := hands(func(ctx context.Context) context.Context {
			var first context.Context
			for i := range 100 {
				child, stop := context.WithCancel(ctx)
				stops = append(stops, stop)
				if i == 0 {
					first = child
				}
			}
			<-outer.Done()
			return first
		})
		_, _ = intercepted(context.Background(), func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			began++
			return nil, nil
		}, sets, derives)
		for _, stop := range stops {
			stop()
		}
	}
	if began != 0 {
		t.Errorf("the handler began %d of %d times after the deadline", began, times)
	}
}

// TestFurtherInterceptorHearsTheEnd: an interceptor inside one that severs the context is told as well.
func TestFurtherInterceptorHearsTheEnd(t *testing.T) {
	oneP(t)
	step, cancel := canceledRun(context.Background())
	var inner context.Context
	_, _ = intercepted(step, func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
		cancel()
		mustCancelError(t, context.Cause(inner), "operator", "the inner interceptor's context")
		return nil, nil
	}, hands(foreign), hands(func(ctx context.Context) context.Context { inner = ctx; return ctx }))
}

// TestHandedContextKeepsItsOwn: what an interceptor does to a context on purpose reaches the handler: values,
// a deadline with its cause, a cancel, all for what the handler derives as well. What the library put there stays.
func TestHandedContextKeepsItsOwn(t *testing.T) {
	late := errors.New("too late")
	spanOf := func(id byte) trace.SpanContext {
		return trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{id}, SpanID: trace.SpanID{id}})
	}
	step, stop := context.WithCancel(withRestart(withRetry(trace.ContextWithSpanContext(context.Background(), spanOf(1)), 3), true))
	defer stop()
	handler := func(check func(ctx context.Context)) Transition[orderReq, orderResp] {
		return func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			check(ctx)
			return nil, nil
		}
	}
	run := func(check func(ctx context.Context), with ...TransitionInterceptorFunc) {
		t.Helper()
		ran := false
		if _, err := intercepted(step, handler(func(ctx context.Context) { ran = true; check(ctx) }), with...); err != nil || !ran {
			t.Errorf("ran %v, err %v", ran, err)
		}
	}

	for name, of := range map[string]func(context.Context) context.Context{"foreign": foreign, "WithoutCancel": context.WithoutCancel} {
		run(func(ctx context.Context) {
			if RetryFromContext(ctx) != 3 || !IsRestartFromContext(ctx) || !trace.SpanContextFromContext(ctx).Equal(spanOf(1)) {
				t.Errorf("%s: retries %d, restart %v, span %v", name, RetryFromContext(ctx), IsRestartFromContext(ctx), trace.SpanContextFromContext(ctx))
			}
		}, hands(of))
	}

	var passed context.Context
	run(func(ctx context.Context) {
		if ctx != passed {
			t.Error("a context with one more value was not passed on as it is")
		}
	}, hands(func(ctx context.Context) context.Context {
		passed = context.WithValue(ctx, initializerKey{}, "its own")
		return passed
	}))

	began := 0
	for range 100 { // of two timers for one instant either may be first
		_, err := intercepted(step, handler(func(ctx context.Context) {
			began++
			child, stop := context.WithCancel(ctx)
			defer stop()
			<-ctx.Done()
			if ctx.Err() != context.DeadlineExceeded || context.Cause(ctx) != late {
				t.Errorf("past the deadline: err %v, cause %v, want its own", ctx.Err(), context.Cause(ctx))
			}
			<-child.Done()
			if child.Err() != context.DeadlineExceeded || context.Cause(child) != late {
				t.Errorf("past the deadline a derived context has err %v, cause %v", child.Err(), context.Cause(child))
			}
		}), passes(func(ctx context.Context) (context.Context, func()) {
			return context.WithTimeoutCause(ctx, 500*time.Microsecond, late)
		}))
		if err != nil && err != context.DeadlineExceeded {
			t.Errorf("a step that did not begin: %v", err)
		}
	}
	if began == 0 {
		t.Error("no step began before its deadline")
	}

	var end context.CancelCauseFunc
	run(func(ctx context.Context) {
		child, stop := context.WithCancel(ctx)
		defer stop()
		end(late)
		select {
		case <-child.Done():
		default:
			t.Error("the interceptor's cancel returned, and a derived context goes on")
		}
		if context.Cause(child) != late {
			t.Errorf("after the interceptor's cancel: cause %v", context.Cause(child))
		}
	}, passes(func(ctx context.Context) (context.Context, func()) {
		ctx, end = context.WithCancelCause(ctx)
		return ctx, func() { end(nil) }
	}))

	run(func(ctx context.Context) {
		<-ctx.Done()
		if ctx.Err() != context.DeadlineExceeded || context.Cause(ctx) != context.DeadlineExceeded {
			t.Errorf("past a deadline of no cause: err %v, cause %v", ctx.Err(), context.Cause(ctx))
		}
	}, passes(func(ctx context.Context) (context.Context, func()) { return context.WithTimeout(ctx, time.Millisecond) }))
}

// TestNextCalledTwice: each call of next has a context of its own, and one that returns ends no other's.
func TestNextCalledTwice(t *testing.T) {
	step, cancel := canceledRun(context.Background())
	first, second := make(chan context.Context, 1), make(chan struct{})
	var calls atomic.Int32
	firstReturned := make(chan struct{})
	_, err := intercepted(step, func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
		if calls.Add(1) == 1 {
			first <- ctx
			<-second // both are at work
			return nil, nil
		}
		close(second)
		<-firstReturned
		if ctx.Err() != nil {
			t.Errorf("the second call's context ended with the first: %v", ctx.Err())
		}
		cancel()
		if ctx.Err() == nil {
			t.Error("the second call's context goes on after the cancel")
		}
		return nil, nil
	}, func(next TransitionFunc) TransitionFunc {
		return func(_ context.Context, req AnyRequest) (AnyResponse, error) {
			go func() {
				defer close(firstReturned)
				_, _ = next(context.Background(), req)
			}()
			ended := <-first
			resp, err := next(context.Background(), req)
			if ended.Err() == nil {
				t.Error("the first call's context goes on after its return")
			}
			return resp, err
		}
	})
	if err != nil {
		t.Error(err)
	}
}

// TestLateNext: an interceptor calls next after it returned, while the run is at later attempts and iterations.
// The call runs under the run's end like any other. For the race detector.
func TestLateNext(t *testing.T) {
	m, _ := newBoltBackend(t).newManager(nil)
	var attempts atomic.Int32
	var wg sync.WaitGroup
	late := make(chan context.Context, 1)
	start, _, err := m.Register[orderReq, orderResp]("late").
		Start("work", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			<-ctx.Done()
			select {
			case late <- ctx:
			default:
			}
			return nil, ctx.Err()
		}, WithInterceptors[orderReq, orderResp](func(next TransitionFunc) TransitionFunc {
			return func(_ context.Context, req AnyRequest) (AnyResponse, error) {
				if n := attempts.Add(1); n < 3 {
					wg.Go(func() {
						for range 200 {
							runtime.Gosched()
						}
						_, _ = next(context.Background(), req)
					})
					return nil, fmt.Errorf("attempt %d", n)
				}
				return next(context.Background(), req)
			}
		})).End("done").Build(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	run := mustStart(t, context.Background(), start)
	eventually(t, 5*time.Second, func() bool { return attempts.Load() == 3 }, "the third attempt")
	if err := m.Cancel(context.Background(), run.StartVersion, "operator"); err != nil {
		t.Fatal(err)
	}
	mustCancelError(t, context.Cause(within(t, late, 5*time.Second, "a call to hear")), "operator", "its cause")
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	within(t, done, 5*time.Second, "the late calls")
	mustCancelError(t, waitFor(m, run.StartVersion), "operator", "Wait")
}

// TestEachAttemptHasAStep: a tracer's context is let go with its attempt, and the next attempt is not held to it.
func TestEachAttemptHasAStep(t *testing.T) {
	m, _ := newBoltBackend(t).newManager(nil)
	m.tracer = severingTracer{Tracer: m.tracer, state: "work"}
	var tries atomic.Int32
	start, _, err := m.Register[orderReq, orderResp]("again").
		Start("work", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			if n := tries.Add(1); n < 3 {
				return nil, fmt.Errorf("attempt %d", n)
			}
			return nil, nil
		}, WithInterceptors[orderReq, orderResp](hands(foreign))).End("done").Build(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	run := mustStart(t, context.Background(), start)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := m.Wait(ctx, run.StartVersion); err != nil || tries.Load() != 3 {
		t.Errorf("%d attempts, Wait = %v", tries.Load(), err)
	}
}

// registeredContext counts who is registered with it to hear of its end.
type registeredContext struct {
	context.Context
	n *atomic.Int32
}

func (c registeredContext) AfterFunc(f func()) (stop func() bool) {
	c.n.Add(1)
	unregister := context.AfterFunc(c.Context, func() {
		c.n.Add(-1)
		f()
	})
	return func() bool {
		if !unregister() {
			return false
		}
		c.n.Add(-1)
		return true
	}
}

func (registeredContext) Value(any) any { return nil }

// TestNextLeavesNothingBehind: a run may make many calls of next, and an interceptor may hand each the same
// context, or call it when it has returned.
func TestNextLeavesNothingBehind(t *testing.T) {
	for _, late := range []bool{false, true} {
		t.Run(fmt.Sprintf("late=%t", late), func(t *testing.T) {
			lives, stop := context.WithCancel(context.Background())
			defer stop()
			var registered atomic.Int32
			run, stopRun := context.WithCancel(context.Background())
			defer stopRun()
			step := valuesOf{run, context.Background()} // which the context package follows with a goroutine for each
			before := runtime.NumGoroutine()
			var last atomic.Pointer[context.Context]
			var wg sync.WaitGroup
			shares := func(next TransitionFunc) TransitionFunc {
				return func(_ context.Context, req AnyRequest) (AnyResponse, error) {
					call := func() (AnyResponse, error) { return next(registeredContext{lives, &registered}, req) }
					if !late {
						return call()
					}
					wg.Go(func() { _, _ = call() })
					return nil, nil
				}
			}
			for range 10_000 {
				if _, err := intercepted(step, func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
					last.Store(&ctx)
					return nil, nil
				}, shares); err != nil {
					t.Fatal(err)
				}
			}
			wg.Wait()
			if n := registered.Load(); n != 0 {
				t.Errorf("%d calls are registered with the context they were handed", n)
			}
			if (*last.Load()).Err() == nil {
				t.Error("the last call's context goes on after its return")
			}
			// While the run goes on: what followed it for a call has ended with that.
			eventually(t, 5*time.Second, func() bool { return runtime.NumGoroutine() <= before+2 }, "goroutines were left behind")
		})
	}
}

// onProcessors runs test on one processor and on several.
func onProcessors(t *testing.T, test func(t *testing.T)) {
	for name, n := range map[string]int{"one processor": 1, "several": max(2, runtime.GOMAXPROCS(0))} {
		t.Run(name, func(t *testing.T) {
			before := runtime.GOMAXPROCS(n)
			t.Cleanup(func() { runtime.GOMAXPROCS(before) })
			test(t)
		})
	}
}

// TestCanceledRunBeginsNoHandler: the run is canceled where a caller's code has its context, that code hands on
// one that does not end with the run, and the last handler does not begin: the run reports the cancel.
func TestCanceledRunBeginsNoHandler(t *testing.T) {
	onProcessors(t, func(t *testing.T) { runBackends(t, testCanceledRunBeginsNoHandler) })
}

func testCanceledRunBeginsNoHandler(t *testing.T, b *backend) {
	const times = 10
	m, _ := b.newManager(nil)
	cancels := func(version ulid.ULID) {
		if err := m.Cancel(context.Background(), version, "operator"); err != nil {
			t.Error(err)
		}
	}
	cancelsThenHands := func(of func(context.Context) context.Context) TransitionInterceptorFunc {
		return func(next TransitionFunc) TransitionFunc {
			return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
				given := of(ctx)
				cancels(req.Run().StartVersion)
				return next(given, req)
			}
		}
	}
	severing := &cancelingTracer{Tracer: m.tracer, cancel: cancels}
	m.tracer = severing
	began := map[string]*atomic.Int32{}
	starts := map[string]Start[orderReq, orderResp]{}
	for name, with := range map[string][]TransitionInterceptorFunc{
		"foreign":        {cancelsThenHands(foreign)},
		"withoutCancel":  {cancelsThenHands(context.WithoutCancel)},
		"derivedOfNone":  {hands(foreign), cancelsThenHands(func(ctx context.Context) context.Context { return context.WithValue(ctx, initializerKey{}, 1) })},
		"tracer":         nil,
		"tracerAndInner": {hands(func(ctx context.Context) context.Context { return ctx })},
	} {
		n := &atomic.Int32{}
		began[name] = n
		start, _, err := m.Register[orderReq, orderResp](name).
			Start("work", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
				n.Add(1)
				return nil, nil
			}, WithInterceptors[orderReq, orderResp](with...)).End("done").Build(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		starts[name] = start
	}
	for name, start := range starts {
		severing.on.Store(strings.HasPrefix(name, "tracer"))
		for i := range times {
			version, err := start(context.Background(), fmt.Sprintf("%s-%d", name, i), NewRequest(&orderReq{}, &orderResp{}))
			if err != nil {
				t.Fatal(err)
			}
			mustCancelError(t, waitFor(m, version), "operator", name+": Wait")
		}
		if n := began[name].Load(); n != 0 {
			t.Errorf("%s: the handler began %d of %d times after the cancel", name, n, times)
		}
	}
}

// cancelingTracer cancels the run as it starts the span of its step, and returns a context of its own.
type cancelingTracer struct {
	trace.Tracer
	on     atomic.Bool
	cancel func(ulid.ULID)
}

func (c *cancelingTracer) Start(ctx context.Context, name string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	spanCtx, span := c.Tracer.Start(ctx, name, opts...)
	if !c.on.Load() || !strings.HasSuffix(name, ".work") {
		return spanCtx, span
	}
	cfg := trace.NewSpanStartConfig(opts...)
	for _, attr := range cfg.Attributes() {
		if strings.HasSuffix(string(attr.Key), ".version") {
			c.cancel(ulid.MustParse(attr.Value.AsString()))
		}
	}
	return trace.ContextWithSpan(context.Background(), span), span
}

// TestNoHandlerBeginsAfterItsDeadline: the deadline that an interceptor or a tracer set has passed. The handler
// does not begin, on whichever timer that is heard, nor under a context derived from it.
func TestNoHandlerBeginsAfterItsDeadline(t *testing.T) {
	onProcessors(t, func(t *testing.T) {
		m, _ := newBoltBackend(t).newManager(nil)
		expires := func(ctx context.Context) (context.Context, func()) {
			ctx, stop := context.WithTimeout(ctx, 200*time.Microsecond)
			<-ctx.Done()
			return ctx, stop
		}
		detached := func(ctx context.Context) (context.Context, func()) { return expires(context.WithoutCancel(ctx)) }
		due := func(context.Context) (context.Context, func()) {
			c := dueNow()
			c.pass()
			return c, func() {}
		}
		for name, of := range map[string]func(context.Context) (context.Context, func()){"derived": expires, "detached": detached, "a type of its own": due} {
			const times = 200
			began := 0
			body := func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
				began++
				return nil, nil
			}
			for range times {
				_, _ = intercepted(context.Background(), body, passes(of))
				_, _ = intercepted(context.Background(), body, passes(of), hands(func(ctx context.Context) context.Context {
					ctx, stop := context.WithCancel(ctx)
					t.Cleanup(stop)
					return ctx
				}))

				step := newTransition("work", body, TransitionConfig[orderReq, orderResp]{
					interceptors: []TransitionInterceptorFunc{retry(expiringTracer{m.tracer, of}, m.instruments, new(noAppends))},
				})
				req := NewRequest(&orderReq{}, &orderResp{})
				req.withLogger(slog.New(slog.DiscardHandler))
				run, stop := context.WithTimeout(context.Background(), 2*time.Millisecond) // which ends the retries
				_, _ = step.impl(run, req)
				stop()
			}
			if began != 0 {
				t.Errorf("%s: %d handlers began in %d times after the deadline", name, began, times)
			}
		}
	})
}

// expiringTracer starts a span under what of makes of its context.
type expiringTracer struct {
	trace.Tracer
	of func(context.Context) (context.Context, func())
}

func (e expiringTracer) Start(ctx context.Context, name string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	ctx, span := e.Tracer.Start(ctx, name, opts...)
	ctx, _ = e.of(ctx)
	return ctx, span
}

// TestDerivedContextIsToldInTheCancel: a handler under a context that an interceptor derived as one does, and
// whatever the handler derived from it, has been told when the cancel returns. On one processor what a goroutine
// has to tell has not been.
func TestDerivedContextIsToldInTheCancel(t *testing.T) {
	oneP(t)
	for name, of := range map[string]func(context.Context) (context.Context, func()){
		"values": func(ctx context.Context) (context.Context, func()) {
			return context.WithValue(ctx, initializerKey{}, 1), func() {}
		},
		"cancel":  func(ctx context.Context) (context.Context, func()) { return context.WithCancel(ctx) },
		"timeout": func(ctx context.Context) (context.Context, func()) { return context.WithTimeout(ctx, time.Hour) },
	} {
		step, cancel := canceledRun(context.Background())
		if _, err := intercepted(step, func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			child, stop := context.WithCancel(ctx)
			defer stop()
			cancel()
			for what, ctx := range map[string]context.Context{"a derived context": child, "the handler's context": ctx} {
				select {
				case <-ctx.Done():
				default:
					t.Errorf("%s: Done of %s is open once the cancel returned", name, what)
				}
				mustCancelError(t, context.Cause(ctx), "operator", name+": the cause of "+what)
			}
			return nil, nil
		}, passes(of)); err != nil {
			t.Error(err)
		}
	}
}

// TestSeveredContextSaysSoItself: asked for Err or its cause, a context that does not derive from the step's
// knows of the cancel at once, and so does the next interceptor's or a predicate's begin. Done follows.
func TestSeveredContextSaysSoItself(t *testing.T) {
	oneP(t)
	for name, of := range map[string]func(context.Context) context.Context{"foreign": foreign, "WithoutCancel": context.WithoutCancel} {
		step, cancel := canceledRun(context.Background())
		if _, err := intercepted(step, func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			child, stop := context.WithCancel(ctx)
			defer stop()
			cancel()
			within(t, child.Done(), 5*time.Second, name+": a derived context to be told with nobody asking")
			mustCancelError(t, context.Cause(child), "operator", name+": the cause of a derived context")
			return nil, nil
		}, hands(of)); err != nil {
			t.Error(err)
		}
		step, cancel = canceledRun(context.Background())
		if _, err := intercepted(step, func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			cancel()
			if ctx.Err() != context.Canceled {
				t.Errorf("%s: Err = %v once the cancel returned", name, ctx.Err())
			}
			return nil, nil
		}, hands(of)); err != nil {
			t.Error(err)
		}
	}
}

// TestSeveredContextSaysHowItEnded: the error of what ended it, be that a context of the interceptor's own type
// or the step under an initializer's deadline.
func TestSeveredContextSaysHowItEnded(t *testing.T) {
	oneP(t)
	for range 50 {
		given := dueNow()
		_, _ = intercepted(context.Background(), func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			given.pass()
			if ctx.Err() != context.DeadlineExceeded {
				t.Errorf("a type of its own, past its deadline: err %v", ctx.Err())
			}
			return nil, nil
		}, hands(func(context.Context) context.Context { return given }))

		returned := dueNow()
		_, _ = intercepted(rejoin(context.Background(), returned), func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			returned.pass()
			if ctx.Err() != context.DeadlineExceeded {
				t.Errorf("past an initializer's deadline: err %v", ctx.Err())
			}
			return nil, nil
		}, hands(context.WithoutCancel))
	}
}

// slowContext runs asked whenever it is asked anything.
type slowContext struct {
	context.Context
	asked func()
}

func (c slowContext) Done() <-chan struct{}       { c.asked(); return c.Context.Done() }
func (c slowContext) Err() error                  { c.asked(); return c.Context.Err() }
func (c slowContext) Value(key any) any           { c.asked(); return c.Context.Value(key) }
func (c slowContext) Deadline() (time.Time, bool) { c.asked(); return c.Context.Deadline() }

// TestNextAsksTheRunLast: the run is canceled while the context an interceptor hands on is being asked, at each
// time that it is, and nothing begins.
func TestNextAsksTheRunLast(t *testing.T) {
	oneP(t)
	for at := int32(1); ; at++ {
		step, cancel := canceledRun(context.Background())
		var asked atomic.Int32
		var canceled atomic.Bool
		began := false
		further := func(next TransitionFunc) TransitionFunc {
			return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
				began = !canceled.Load()
				if !began {
					t.Errorf("canceled as the given context was asked for the %d. time, and an interceptor began", at)
				}
				return nil, nil
			}
		}
		_, _ = intercepted(step, noStep, hands(func(context.Context) context.Context {
			return slowContext{context.Background(), func() {
				if asked.Add(1) == at {
					canceled.Store(true)
					cancel()
				}
			}}
		}), further)
		if began { // it was asked less often than that
			return
		}
	}
}

// TestHandedContextIsRecognized: a context derived from the interceptor's own is known for that, whoever's request
// goes with it, and one that is not leads to the step again for an interceptor further in.
func TestHandedContextIsRecognized(t *testing.T) {
	ownRequest := func(of func(context.Context) context.Context) TransitionInterceptorFunc {
		return func(next TransitionFunc) TransitionFunc {
			return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
				return next(of(ctx), MockRequest(NewRequest(&orderReq{}, &orderResp{}), req.Log(), req.Run()))
			}
		}
	}
	body := func(check func(ctx context.Context)) Transition[orderReq, orderResp] {
		return func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			check(ctx)
			return nil, nil
		}
	}
	step, cancel := canceledRun(context.Background())
	var kept context.Context
	_, _ = intercepted(step, body(func(ctx context.Context) { kept = ctx }),
		ownRequest(func(ctx context.Context) context.Context { return context.WithValue(ctx, initializerKey{}, 1) }))
	if kept.Err() != nil {
		t.Errorf("a context with one more value ended when next returned: %v", kept.Err())
	}

	sc := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{1}})
	_, _ = intercepted(trace.ContextWithSpanContext(step, sc), body(func(ctx context.Context) {
		if trace.SpanContextFromContext(ctx).IsValid() {
			t.Error("the span that an interceptor took out is back")
		}
	}), passes(func(ctx context.Context) (context.Context, func()) {
		return context.WithTimeout(trace.ContextWithSpanContext(ctx, trace.SpanContext{}), time.Hour)
	}))

	_, _ = intercepted(step, body(func(ctx context.Context) {
		cancel()
		mustCancelError(t, context.Cause(ctx), "operator", "inside two that sever")
	}), hands(foreign), ownRequest(context.WithoutCancel))
}

// TestInnerInterceptorKeepsItsContext: an interceptor that hands on its own context, whatever one further out did
// to that, has it live when next has returned: only what an interceptor changed itself ends then.
func TestInnerInterceptorKeepsItsContext(t *testing.T) {
	for name, outer := range map[string]TransitionInterceptorFunc{
		"timeout":       passes(func(ctx context.Context) (context.Context, func()) { return context.WithTimeout(ctx, time.Hour) }),
		"WithoutCancel": hands(context.WithoutCancel),
		"foreign":       hands(foreign),
	} {
		var handlers context.Context
		if _, err := intercepted(context.Background(), func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			handlers = ctx
			return nil, nil
		}, outer, func(next TransitionFunc) TransitionFunc {
			return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
				resp, err := next(context.WithValue(ctx, initializerKey{}, 1), req)
				if ctx.Err() != nil || handlers.Err() != nil {
					t.Errorf("%s outside: once next returned its own context has err %v, and the handler's %v", name, ctx.Err(), handlers.Err())
				}
				return resp, err
			}
		}); err != nil {
			t.Error(err)
		}
	}
}

// TestDerivedOfSeveredSaysTheSame: what is derived from a severed context says Canceled of any end but its own, as
// the context package has it, whichever is told first.
func TestDerivedOfSeveredSaysTheSame(t *testing.T) {
	onProcessors(t, func(t *testing.T) {
		said := map[error]int{}
		for range 300 {
			returned, stop := context.WithTimeout(context.Background(), 200*time.Microsecond)
			_, _ = intercepted(rejoin(context.Background(), returned), func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
				<-returned.Done()
				said[ctx.Err()]++
				return nil, nil
			}, hands(context.WithoutCancel), passes(func(ctx context.Context) (context.Context, func()) { return context.WithCancel(ctx) }))
			stop()
		}
		if said[context.Canceled] == 0 || len(said) != 1 {
			t.Errorf("it said %v", said)
		}
	})
}

// TestStuckOuterContext: the same with an interceptor further in, whichever of the two contexts is told first.
func TestStuckOuterContext(t *testing.T) {
	for range 200 {
		var stuck atomic.Bool
		release := make(chan struct{})
		step, cancel := canceledRun(context.Background())
		entered, heard := make(chan struct{}), make(chan struct{})
		go func() {
			_, _ = intercepted(step, func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
				stuck.Store(true)
				close(entered)
				<-ctx.Done()
				close(heard)
				return nil, nil
			}, hands(func(context.Context) context.Context {
				return stuckContext{Context: context.Background(), stuck: &stuck, release: release}
			}), hands(context.WithoutCancel))
		}()
		within(t, entered, 5*time.Second, "the handler")
		cancel()
		select {
		case <-heard:
			close(release)
		case <-time.After(5 * time.Second):
			close(release)
			t.Fatal("the handler did not hear of the run's end")
		}
	}
}

// TestRunStartedInAHandler: a run started with the context of another run's handler, which has interceptors of its
// own, is a run like any other: its steps' contexts live until it ends.
func TestRunStartedInAHandler(t *testing.T) { runBackends(t, testRunStartedInAHandler) }

func testRunStartedInAHandler(t *testing.T, b *backend) {
	m, _ := b.newManager(nil)
	steps := make(chan context.Context, 1)
	child, _, err := m.Register[orderReq, orderResp]("child").
		Start("first", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			steps <- ctx
			return nil, nil
		}).
		To("work", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			if ctx := <-steps; ctx.Err() != nil {
				t.Errorf("the context of the run's first step ended with that: %v", ctx.Err())
			}
			return nil, nil
		}).End("done").Build(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	parent, _, err := m.Register[orderReq, orderResp]("parent").
		Start("work", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			version, err := child(ctx, "child-1", NewRequest(&orderReq{}, &orderResp{}))
			if err != nil {
				return nil, Abort(err)
			}
			return nil, m.Wait(ctx, version)
		}, WithInterceptors[orderReq, orderResp](hands(func(ctx context.Context) context.Context { return ctx }))).
		End("done").Build(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := waitFor(m, mustStart(t, context.Background(), parent).StartVersion); err != nil {
		t.Error(err)
	}
}

// TestInitializerReturnsAnotherStep: an initializer returns the context of another run's step, and the steps'
// contexts of its own run live until that ends.
func TestInitializerReturnsAnotherStep(t *testing.T) {
	m, _ := newBoltBackend(t).newManager(nil)
	other := withStep(context.Background())
	var first context.Context
	start, _, err := m.Register[orderReq, orderResp]("borrows").
		Start("first", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			first = ctx
			return nil, nil
		}, WithInitializers(func(context.Context, *Request[orderReq, orderResp]) context.Context { return other })).
		To("work", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			if first.Err() != nil {
				t.Errorf("the context of the run's first step ended with that: %v", first.Err())
			}
			return nil, nil
		}).End("done").Build(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := waitFor(m, mustStart(t, context.Background(), start).StartVersion); err != nil {
		t.Error(err)
	}
}

// TestSeveredRunOfASlowCaller: a handler under a severed context hears of its run's end though the context that
// the run was started with answers nothing.
func TestSeveredRunOfASlowCaller(t *testing.T) {
	m, _ := newBoltBackend(t).newManager(nil)
	var stuck atomic.Bool
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	entered := make(chan context.Context, 1)
	start := severedFSM(t, m, "WithInterceptors", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
		entered <- ctx
		select {
		case <-ctx.Done():
		case <-release:
		}
		return nil, ctx.Err()
	})
	version, err := start(stuckContext{Context: context.Background(), stuck: &stuck, release: release}, "order-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatal(err)
	}
	ctx := within(t, entered, 5*time.Second, "the handler")
	stuck.Store(true)
	handle, _ := m.executing(version)
	handle.stop(ErrLeaseLost)
	within(t, ctx.Done(), 5*time.Second, "the run's end")
}

// TestNestedInterceptorsAskOnce: what a handler's Err costs grows with the number of interceptors that each set a
// deadline, and does not double with each.
func TestNestedInterceptorsAskOnce(t *testing.T) {
	const nested = 12
	var asked atomic.Int32
	step := countedStep{context.Background(), &asked}
	timeouts := slices.Repeat([]TransitionInterceptorFunc{passes(func(ctx context.Context) (context.Context, func()) {
		return context.WithTimeout(ctx, time.Hour)
	})}, nested)
	if _, err := intercepted(step, func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
		asked.Store(0)
		_ = ctx.Err()
		if n := asked.Load(); n > 4*nested {
			t.Errorf("inside %d interceptors Err asked the step %d times", nested, n)
		}
		return nil, nil
	}, timeouts...); err != nil {
		t.Error(err)
	}
}

// countedStep counts how often it is asked whether it has ended.
type countedStep struct {
	context.Context
	asked *atomic.Int32
}

func (c countedStep) Value(key any) any {
	if key == (followKey{}) {
		c.asked.Add(1)
	}
	return c.Context.Value(key)
}

// TestStuckHandedContext: a handler hears of its run's end though the context it was handed answers nothing.
func TestStuckHandedContext(t *testing.T) {
	var stuck atomic.Bool
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	step, cancel := canceledRun(context.Background())
	entered, heard := make(chan struct{}), make(chan error, 1)
	go func() {
		_, _ = intercepted(step, func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			stuck.Store(true)
			close(entered)
			<-ctx.Done()
			heard <- ctx.Err()
			return nil, nil
		}, hands(func(context.Context) context.Context {
			return stuckContext{Context: context.Background(), stuck: &stuck, release: release}
		}))
	}()
	within(t, entered, 5*time.Second, "the handler")
	cancel()
	if err := within(t, heard, 5*time.Second, "the run's end"); err != context.Canceled {
		t.Errorf("Err = %v", err)
	}
}

// TestTracerSeversNoPredicateOrFinalizer: a repeat predicate and a finalizer hear of a stop under a transition's
// span whose tracer returned a context of its own, and a finalizer still of no operator's cancel.
func TestTracerSeversNoPredicateOrFinalizer(t *testing.T) {
	runBackends(t, testTracerSeversNoPredicateOrFinalizer)
}

func testTracerSeversNoPredicateOrFinalizer(t *testing.T, b *backend) {
	waits := func(entered chan context.Context, ctx context.Context) {
		entered <- ctx
		select {
		case <-ctx.Done():
		case <-time.After(3 * time.Second):
		}
	}
	for _, state := range []string{"work", "done"} {
		t.Run(state, func(t *testing.T) {
			b := map[string]func(*testing.T) *backend{"bolt": newBoltBackend, "object": newObjectBackend}[b.name](t)
			m, stop := b.newManager(nil)
			m.tracer = severingTracer{Tracer: m.tracer, state: state}
			entered := make(chan context.Context, 1)
			start, _, err := m.Register[orderReq, orderResp]("traced").
				Start("first", noStep).
				To("work", noStep, RepeatWhile(func(ctx context.Context, _ *Request[orderReq, orderResp]) (Repeat, error) {
					if state == "work" {
						waits(entered, ctx)
					}
					return RepeatDone(), ctx.Err()
				})).
				End("done", WithFinalizers(func(ctx context.Context, _ *Request[orderReq, orderResp], _ RunErr) {
					if state == "done" {
						waits(entered, ctx)
					}
				})).Build(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			run := mustStart(t, context.Background(), start)
			ctx := within(t, entered, 5*time.Second, "the "+state)
			if state == "done" {
				if err := m.Cancel(context.Background(), run.StartVersion, "operator"); err != nil {
					t.Fatal(err)
				}
				if ctx.Err() != nil {
					t.Errorf("an operator's cancel ended the finalizer's context: %v", context.Cause(ctx))
				}
			}
			go stop()
			select {
			case <-ctx.Done():
			case <-time.After(2 * time.Second):
			}
			if got := context.Cause(ctx); got != ErrShutdown {
				t.Errorf("its context ended with %v, want %v", got, ErrShutdown)
			}
		})
	}
}

// TestInterceptorsAreMadeOnce: an interceptor is built as the FSM is, and not for each call.
func TestInterceptorsAreMadeOnce(t *testing.T) {
	made := 0
	step := newTransition("work", noOp[orderReq, orderResp], TransitionConfig[orderReq, orderResp]{
		interceptors: callers(slices.Repeat([]TransitionInterceptorFunc{func(next TransitionFunc) TransitionFunc {
			made++
			return next
		}}, 2)),
	})
	for range 3 {
		if _, err := step.impl(context.Background(), NewRequest(&orderReq{}, &orderResp{})); err != nil {
			t.Fatal(err)
		}
	}
	if made != 2 {
		t.Errorf("2 interceptors were made %d times", made)
	}
}

// valuesOf is a context with the values of another: its end is the one it was made of, and it hides that.
type valuesOf struct {
	context.Context
	values context.Context
}

func (c valuesOf) Value(key any) any { return c.values.Value(key) }

// TestHandedContextHidesTheStep: an interceptor hands on a context that ends as its own does and says nothing of
// it, or makes a request of its own. An initializer's end, which is found by asking, is found all the same.
func TestHandedContextHidesTheStep(t *testing.T) {
	oneP(t)
	for name, i := range map[string]TransitionInterceptorFunc{
		"values of another": hands(func(ctx context.Context) context.Context { return valuesOf{ctx, context.Background()} }),
		"another request": func(next TransitionFunc) TransitionFunc {
			return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
				own := MockRequest(NewRequest(&orderReq{}, &orderResp{}), req.Log(), req.Run())
				return next(context.WithoutCancel(ctx), own)
			}
		},
	} {
		step, cancel := canceledRun(context.Background())
		if _, err := intercepted(step, func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			cancel()
			mustCancelError(t, context.Cause(ctx), "operator", name+": the handler's context")
			return nil, nil
		}, i); err != nil {
			t.Errorf("%s: %v", name, err)
		}

		returned, end := context.WithCancel(context.Background())
		_, err := intercepted(rejoin(context.Background(), returned), func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			t.Errorf("%s: the handler began after the initializer's end", name)
			return nil, nil
		}, hands(func(ctx context.Context) context.Context { end(); return ctx }), i)
		if err != context.Canceled {
			t.Errorf("%s: err %v", name, err)
		}
	}
}
