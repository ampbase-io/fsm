package fsm

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
	"go.opentelemetry.io/otel/trace"
)

type initializerKey struct{}

// replaceContext is an initializer that returns a context with a value of its own and nothing of the
// run's: not its end, nor what the library put in it.
func replaceContext(context.Context, *Request[orderReq, orderResp]) context.Context {
	return context.WithValue(context.Background(), initializerKey{}, "its own")
}

// replacedFSM is an FSM of one step, whose context the initializer replaced.
func replacedFSM(t *testing.T, m *Manager, step func(context.Context) error) (Start[orderReq, orderResp], Resume) {
	t.Helper()
	start, resume, err := m.Register[orderReq, orderResp]("replaced").
		Start("work", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			return nil, step(ctx)
		}, WithInitializers(replaceContext)).
		End("done").
		Build(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return start, resume
}

func mustStart(t *testing.T, ctx context.Context, start Start[orderReq, orderResp]) Run {
	t.Helper()
	version, err := start(ctx, "order-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatal(err)
	}
	return Run{StartVersion: version}
}

// TestReplacedContextIsCanceled: an operator's cancel reaches a handler whose context an initializer
// replaced, with its cause, and is the run's outcome.
func TestReplacedContextIsCanceled(t *testing.T) { runBackends(t, testReplacedContextIsCanceled) }

func testReplacedContextIsCanceled(t *testing.T, b *backend) {
	m, _ := b.newManager(nil)
	entered, cause, seen := make(chan struct{}), make(chan error, 1), make(chan any, 1)
	start, _ := replacedFSM(t, m, func(ctx context.Context) error {
		close(entered)
		seen <- ctx.Value(initializerKey{})
		select {
		case <-ctx.Done():
			cause <- context.Cause(ctx)
			return ctx.Err()
		case <-time.After(2 * time.Second):
			cause <- nil
			return nil
		}
	})
	run := mustStart(t, context.Background(), start)
	within(t, entered, 5*time.Second, "the handler")
	if err := m.Cancel(context.Background(), run.StartVersion, "operator"); err != nil {
		t.Fatal(err)
	}
	mustCancelError(t, within(t, cause, 5*time.Second, "the handler's end"), "operator", "the cause")
	mustCancelError(t, waitFor(m, run.StartVersion), "operator", "Wait")
	if got := <-seen; got != "its own" {
		t.Errorf("the handler finds %v, want the initializer's value", got)
	}
}

// TestReplacedContextEndsWithTheRun: a shutdown, and a lease that is lost, end it as they do any other. The
// failing step is not tried again, and the waiting one is told why.
func TestReplacedContextEndsWithTheRun(t *testing.T) {
	runBackends(t, testReplacedContextEndsWithTheRun)
}

func testReplacedContextEndsWithTheRun(t *testing.T, b *backend) {
	object := b.name == "object" // each case has a backend of its own
	shutdown := func(_ *Manager, stop func()) { stop() }
	for name, tc := range map[string]struct {
		waits bool // the step waits for its context's end; else it fails at once, each time
		end   func(m *Manager, stop func())
		cause error
	}{
		"shutdown, waiting":   {true, shutdown, ErrShutdown},
		"shutdown, retrying":  {false, shutdown, nil},
		"lost lease, waiting": {true, func(m *Manager, _ func()) { loseRegistration(m.store.(*objectStore)) }, ErrLeaseLost},
	} {
		if tc.cause == ErrLeaseLost && !object {
			continue // there is no lease to lose
		}
		t.Run(name, func(t *testing.T) {
			b := newBoltBackend(t)
			if object {
				b = newObjectBackend(t)
			}
			m, stop := b.newManager(nil)
			var tries atomic.Int32
			entered, cause := make(chan struct{}, 1), make(chan error, 1)
			start, _ := replacedFSM(t, m, func(ctx context.Context) error {
				tries.Add(1)
				select {
				case entered <- struct{}{}:
				default:
				}
				if !tc.waits {
					return errors.New("no")
				}
				select {
				case <-ctx.Done():
					cause <- context.Cause(ctx)
				case <-time.After(3 * time.Second):
					cause <- nil
				}
				return ctx.Err()
			})
			mustStart(t, context.Background(), start)
			within(t, entered, 5*time.Second, "the step")

			began := time.Now()
			tc.end(m, stop)
			if took := time.Since(began); took > 2*time.Second {
				t.Errorf("it took %s", took)
			}
			if tc.waits {
				if got := within(t, cause, 5*time.Second, "the step's end"); !errors.Is(got, tc.cause) {
					t.Errorf("the step's context ended with %v, want %v", got, tc.cause)
				}
				return
			}
			after := tries.Load()
			time.Sleep(time.Second)
			if n := tries.Load(); n != after {
				t.Errorf("the step was tried %d times more", n-after)
			}
		})
	}
}

// TestCancelIsTheRunsOwn: a run canceled already gives no step a context still live, and one canceled as a step
// succeeds is canceled, whatever that step's context says: an initializer's may have ended before, for a reason
// of its own.
func TestCancelIsTheRunsOwn(t *testing.T) {
	own, cancel := context.WithCancelCause(context.Background())
	cancel(&CancelError{Reason: "operator"})
	mustCancelError(t, context.Cause(rejoin(own, context.Background())), "operator", "the replaced context")

	req := NewRequest(&orderReq{}, &orderResp{})
	req.withLogger(slog.New(slog.DiscardHandler))
	succeeds := newTransition("work", noOp, TransitionConfig[orderReq, orderResp]{})
	if step := execute(context.Background(), own, context.Background(), req, succeeds, 0, false); step != stepNext {
		t.Errorf("the run's next step is %v, want its finisher", step)
	}
	mustCancelError(t, req.Run().fsmErr.Err, "operator", "the run's outcome")
}

// TestReplacedContextKeepsTheRuns: what the library put in the context is there for the handler, on a run
// resumed after failed attempts: that it is resumed, its retries, and the span it runs in.
func TestReplacedContextKeepsTheRuns(t *testing.T) { runBackends(t, testReplacedContextKeepsTheRuns) }

func testReplacedContextKeepsTheRuns(t *testing.T, b *backend) {
	m1, stop := b.newManager(nil)
	failed := make(chan struct{}, 8)
	start, _ := replacedFSM(t, m1, func(ctx context.Context) error {
		failed <- struct{}{}
		// Another message each time, so that each is recorded.
		return errors.New("attempt " + time.Now().String())
	})
	mustStart(t, context.Background(), start)
	for range 3 {
		within(t, failed, 5*time.Second, "an attempt")
	}
	stop()

	m2, _ := b.newManager(nil)
	type found struct {
		retries uint64
		restart bool
	}
	got := make(chan found, 1)
	_, resume := replacedFSM(t, m2, func(ctx context.Context) error {
		got <- found{RetryFromContext(ctx), IsRestartFromContext(ctx)}
		return nil
	})
	if err := resume(context.Background()); err != nil {
		t.Fatal(err)
	}
	if f := within(t, got, 5*time.Second, "the resumed step"); f.retries == 0 || !f.restart {
		t.Errorf("the resumed step finds %+v, want its retries and that it is resumed", f)
	}
}

// TestReplacedContextKeepsTheSpan: a step's span is in its run's trace, unless the initializer started a
// span of its own.
func TestReplacedContextKeepsTheSpan(t *testing.T) {
	spanContext := func(id byte) trace.SpanContext {
		return trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{id}, SpanID: trace.SpanID{id}})
	}
	runs, own := spanContext(1), spanContext(2)
	for name, tc := range map[string]struct {
		returns context.Context
		want    trace.SpanContext
	}{
		"no span":        {context.Background(), runs},
		"one of its own": {trace.ContextWithSpanContext(context.Background(), own), own},
	} {
		ctx := rejoin(trace.ContextWithSpanContext(context.Background(), runs), tc.returns)
		if got := trace.SpanContextFromContext(ctx); !got.Equal(tc.want) {
			t.Errorf("%s: span %v, want %v", name, got, tc.want)
		}
	}
}

// TestStopWaitsForNoContextOfAnInitializer: ending a run whose initializer returned a context of its own type
// calls that type only beside the stop. It holds up neither the stop, nor the handler's hearing of it.
func TestStopWaitsForNoContextOfAnInitializer(t *testing.T) {
	m, _ := newBoltBackend(t).newManager(nil)
	var stuck atomic.Bool
	release := make(chan struct{})
	entered := make(chan context.Context, 1)
	other, cancel := context.WithCancel(context.Background())
	defer cancel()
	start, _, err := m.Register[orderReq, orderResp]("initialized").
		Start("work", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			entered <- ctx
			<-ctx.Done()
			return nil, ctx.Err()
		}, WithInitializers(func(ctx context.Context, _ *Request[orderReq, orderResp]) context.Context {
			return stuckContext{Context: other, stuck: &stuck, release: release}
		})).End("done").Build(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	version, err := start(context.Background(), "order-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatal(err)
	}
	step := within(t, entered, 5*time.Second, "the handler")
	handle, _ := m.executing(version)
	t.Cleanup(func() { close(release) })
	stuck.Store(true)
	stopped := make(chan struct{})
	go func() {
		handle.stop(ErrShutdown)
		close(stopped)
	}()
	within(t, stopped, 5*time.Second, "the stop")
	within(t, step.Done(), 5*time.Second, "the handler's context")
}

// oneP has the test run on one processor, so a goroutine that something starts does not run before the test
// waits: what a call left to one has not happened when it returns.
func oneP(t *testing.T) { processors(t, 1) }

// processors has the test run on n, whatever it was started with.
func processors(t *testing.T, n int) {
	before := runtime.GOMAXPROCS(n)
	t.Cleanup(func() { runtime.GOMAXPROCS(before) })
}

// canceledRun is a run's own context and the one it goes on with after an initializer that returned returned.
func canceledRun(returned context.Context) (ctx context.Context, cancel func()) {
	own, end := context.WithCancelCause(context.Background())
	return rejoin(own, returned), func() { end(&CancelError{Reason: "operator"}) }
}

// TestReplacedContextEndsInTheCancel: when a cancel returns, the context a step runs under has ended, whatever
// asks it and however, and so have those derived from it.
func TestReplacedContextEndsInTheCancel(t *testing.T) {
	oneP(t)
	other, stop := context.WithTimeout(context.Background(), time.Hour)
	defer stop()
	for name, returned := range map[string]context.Context{
		"a context that never ends":      context.Background(),
		"one with an end of its own":     other,
		"one of another type altogether": stuckContext{Context: other, stuck: &atomic.Bool{}},
	} {
		ctx, cancel := canceledRun(returned)
		child, stopChild := context.WithCancel(ctx)
		defer stopChild()
		timed, stopTimed := context.WithTimeout(context.WithValue(ctx, initializerKey{}, 1), time.Minute)
		defer stopTimed()
		cancel()
		for what, ctx := range map[string]context.Context{"it": ctx, "a child": child, "a child with a deadline": timed} {
			select {
			case <-ctx.Done():
			default:
				t.Errorf("%s: Done of %s is open once the cancel returned", name, what)
			}
			if ctx.Err() != context.Canceled {
				t.Errorf("%s: Err of %s = %v", name, what, ctx.Err())
			}
			mustCancelError(t, context.Cause(ctx), "operator", name+": the cause of "+what)
		}
	}
}

// TestStepsHearOfACancelAtOnce has each reader of the step's context decide right after a cancel returned.
func TestStepsHearOfACancelAtOnce(t *testing.T) {
	oneP(t)
	newRequest := func() *Request[orderReq, orderResp] {
		req := NewRequest(&orderReq{}, &orderResp{})
		req.withLogger(slog.New(slog.DiscardHandler))
		return req
	}
	t.Run("a repeat predicate is not asked", func(t *testing.T) {
		ctx, cancel := canceledRun(context.Background())
		repeats := repeater(func(context.Context, *Request[orderReq, orderResp]) (Repeat, error) {
			t.Error("the predicate was asked")
			return RepeatDone(), nil
		})(nil)
		cancel()
		if _, err := repeats(ctx, newRequest()); !errors.Is(err, context.Canceled) {
			t.Errorf("err = %v", err)
		}
	})
	t.Run("a failed attempt is the last, and no error of the run's", func(t *testing.T) {
		m, _ := newBoltBackend(t).newManager(nil)
		ctx, cancel := canceledRun(context.Background())
		var appended noAppends
		_, err := retry(m.tracer, m.instruments, &appended)(func(context.Context, AnyRequest) (AnyResponse, error) {
			cancel()
			return nil, errors.New("cut short")
		})(ctx, newRequest())
		mustCancelError(t, err, "operator", "the retries' end")
		if appended != 0 {
			t.Errorf("%d errors were recorded", appended)
		}
	})
	t.Run("a refused record leaves the cancel the outcome", func(t *testing.T) {
		ctx, cancel := canceledRun(context.Background())
		cancel()
		mustCancelError(t, haltOnRefusal(ctx, Run{}, errors.New("refused")), "operator", "the halt")
	})
	t.Run("a finalizer has a context that has ended with its run", func(t *testing.T) {
		runCtx, stop := context.WithCancelCause(context.Background())
		ctx, cancel := context.WithCancel(runCtx)
		finalizers, release := finalizerContext(rejoin(ctx, context.WithValue(context.Background(), initializerKey{}, "its own")), runCtx)
		defer release()
		cancel()
		if finalizers.Err() != nil || finalizers.Value(initializerKey{}) != "its own" {
			t.Errorf("after an operator's cancel: err %v, value %v", finalizers.Err(), finalizers.Value(initializerKey{}))
		}
		stop(ErrLeaseLost)
		if finalizers.Err() == nil || context.Cause(finalizers) != ErrLeaseLost {
			t.Errorf("after the stop: err %v, cause %v", finalizers.Err(), context.Cause(finalizers))
		}
	})
}

// noAppends counts the events it is given.
type noAppends int

func (n *noAppends) Append(context.Context, Run, *fsmv1.StateEvent) (ulid.ULID, error) {
	*n++
	return ulid.ULID{}, nil
}

// TestReturnedContextKeepsItsOwn: a run goes on with what the initializer returned: its values and none that it
// dropped, its deadline, and an end of its own, which a step hears of as it asks.
func TestReturnedContextKeepsItsOwn(t *testing.T) {
	oneP(t)
	type callers struct{}
	own := context.WithValue(context.Background(), callers{}, "the caller's")

	if got := rejoin(own, context.Background()).Value(callers{}); got != nil {
		t.Errorf("it finds %v, which the initializer dropped", got)
	}
	if got := rejoin(own, context.WithValue(own, callers{}, nil)).Value(callers{}); got != nil {
		t.Errorf("it finds %v, which the initializer cleared", got)
	}

	reason := errors.New("its own reason")
	returned, end := context.WithCancelCause(own)
	ctx := rejoin(own, returned)
	end(reason)
	if ctx.Err() == nil || context.Cause(ctx) != reason {
		t.Errorf("after its own end: err %v, cause %v", ctx.Err(), context.Cause(ctx))
	}
	within(t, ctx.Done(), time.Second, "Done after its own end")

	returned, end = context.WithCancelCause(own)
	ctx = rejoin(own, returned)
	end(reason)
	within(t, ctx.Done(), time.Second, "Done with nobody asking Err")

	timed, stop := context.WithTimeout(own, 20*time.Millisecond)
	defer stop()
	ctx = rejoin(own, timed)
	if want, _ := timed.Deadline(); !func() bool { got, ok := ctx.Deadline(); return ok && got.Equal(want) }() {
		t.Error("the deadline is gone")
	}
	within(t, ctx.Done(), time.Second, "the deadline")

	// Which of two timers for one instant fires first is not said, so many times over.
	wrong := 0
	for range 300 {
		timed, stop := context.WithTimeout(own, 100*time.Microsecond)
		ctx := rejoin(own, timed)
		for ctx.Err() == nil {
			runtime.Gosched()
		}
		if ctx.Err() != context.DeadlineExceeded {
			wrong++
		}
		stop()
	}
	if wrong != 0 {
		t.Errorf("%d of 300 contexts past their deadline say they were canceled", wrong)
	}
}

// earlyContext ends as if its deadline had passed, when it has not. That is not what context.Context says of
// DeadlineExceeded, and is the point: a caller's type may do it.
type earlyContext struct {
	context.Context
	deadline time.Time
}

func early(ctx context.Context) earlyContext { return earlyContext{ctx, time.Now().Add(time.Hour)} }

func (c earlyContext) Deadline() (time.Time, bool) { return c.deadline, true }
func (c earlyContext) Err() error {
	if c.Context.Err() != nil {
		return context.DeadlineExceeded
	}
	return nil
}

// TestReturnedContextEndsForItsOwnReason: one that had ended when the initializer returned it gives no step a
// context that is live, one that ends before its deadline ends the step's, and one that ended with its run
// does not say otherwise.
func TestReturnedContextEndsForItsOwnReason(t *testing.T) {
	oneP(t)
	reason := errors.New("its own reason")
	returned, end := context.WithCancelCause(context.Background())
	end(reason)
	ctx := rejoin(context.Background(), returned)
	child, stop := context.WithCancel(ctx)
	defer stop()
	if child.Err() == nil || context.Cause(child) != reason {
		t.Errorf("ended before: err %v, cause %v", child.Err(), context.Cause(child))
	}

	returned, expire := context.WithCancelCause(context.Background())
	ctx = rejoin(context.Background(), early(returned))
	expire(reason)
	within(t, ctx.Done(), time.Second, "the end before the deadline")

	own, cancel := context.WithCancelCause(context.Background())
	cancel(&CancelError{Reason: "operator"})
	mustCancelError(t, endedWith(own, returned), "operator", "the cause of both")
	if got := endedWith(context.Background(), returned); got != reason {
		t.Errorf("the cause of one = %v", got)
	}
}

// TestNoStepBeginsAfterTheEnd: once the run or the context an initializer returned has ended, whoever learns it
// first, no handler begins, no predicate is asked and no attempt is made again, under the step's context or one
// that an interceptor derived from it, before that end or after. Err says how it ended wherever it is asked.
func TestNoStepBeginsAfterTheEnd(t *testing.T) {
	oneP(t)
	reason := errors.New("its own reason")
	// Each makes the context a step runs under and what ends it, which returns once that is so for all to see.
	ends := map[string]struct {
		make func() (ctx context.Context, end func())
		err  error
	}{
		"the run's cancel": {err: context.Canceled, make: func() (context.Context, func()) {
			return canceledRun(context.Background())
		}},
		"the returned context's cancel": {err: context.Canceled, make: func() (context.Context, func()) {
			returned, end := context.WithCancelCause(context.Background())
			return rejoin(context.Background(), returned), func() { end(reason) }
		}},
		"its deadline": {err: context.DeadlineExceeded, make: func() (context.Context, func()) {
			returned, stop := context.WithTimeout(context.Background(), 100*time.Microsecond)
			return rejoin(context.Background(), returned), func() { <-returned.Done(); stop() }
		}},
		"an end before its deadline": {err: context.Canceled, make: func() (context.Context, func()) {
			returned, end := context.WithCancel(context.Background())
			return rejoin(context.Background(), early(returned)), end
		}},
		"the end of an earlier initializer's": {err: context.Canceled, make: func() (context.Context, func()) {
			returned, end := context.WithCancel(context.Background())
			second, stop := context.WithCancel(rejoin(context.Background(), returned))
			t.Cleanup(stop)
			return rejoin(context.Background(), second), end
		}},
	}
	type derive func(context.Context) (context.Context, context.CancelFunc)
	cancelable := derive(context.WithCancel)
	itself := derive(func(ctx context.Context) (context.Context, context.CancelFunc) { return ctx, func() {} })

	began := 0
	begins := func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
		began++
		return nil, nil
	}
	steps := map[string]TransitionFunc{
		"a handler": newTransition("work", begins, TransitionConfig[orderReq, orderResp]{}).impl,
		"a predicate": repeater(func(context.Context, *Request[orderReq, orderResp]) (Repeat, error) {
			began++
			return RepeatDone(), nil
		})(nil),
	}
	m, _ := newBoltBackend(t).newManager(nil)
	req := NewRequest(&orderReq{}, &orderResp{})
	req.withLogger(slog.New(slog.DiscardHandler))

	const times = 50
	for how, tc := range ends {
		for when, d := range map[string]struct{ before, after derive }{
			"itself":         {itself, itself},
			"derived before": {cancelable, itself},
			"derived after":  {itself, cancelable},
		} {
			for what, step := range steps {
				began = 0
				wrong := 0
				for range times {
					ctx, end := tc.make()
					ctx, stopBefore := d.before(ctx)
					end()
					ctx, stopAfter := d.after(ctx)
					if _, err := step(ctx, req); err != tc.err {
						wrong++
					}
					stopAfter()
					stopBefore()
				}
				if began != 0 || wrong != 0 {
					t.Errorf("%s, %s: %s began %d of %d times, and %d answers were not %v", how, when, what, began, times, wrong, tc.err)
				}
			}
		}

		var appended noAppends
		tries := 0
		for range times {
			ctx, end := tc.make()
			_, _ = retry(m.tracer, m.instruments, &appended)(func(context.Context, AnyRequest) (AnyResponse, error) {
				tries++
				end()
				return nil, errors.New("cut short")
			})(ctx, req)
		}
		if tries != times || appended != 0 {
			t.Errorf("%s: %d attempts of %d, %d errors recorded", how, tries, times, appended)
		}
	}
}

// TestNoStepBeginsWhileTheEndIsTold: a context that has ended tells those derived from it one after another. A
// step under one that is yet to be told does not begin. Nothing of a test's runs between the two, which are one call
// of the context package's, so this holds the lock that the call needs to tell the derived one.
func TestNoStepBeginsWhileTheEndIsTold(t *testing.T) {
	returned, stop := context.WithTimeout(context.Background(), time.Millisecond)
	defer stop()
	ctx := rejoin(context.Background(), returned)
	derived, stopDerived := context.WithCancel(ctx)
	defer stopDerived()
	derived.Done() // made under the lock at the first call
	field := reflect.ValueOf(derived).Elem().FieldByName("mu")
	if !field.IsValid() || field.Type() != reflect.TypeFor[sync.Mutex]() {
		t.Fatalf("%T has no mutex mu any more: this test needs another way to hold it", derived)
	}
	untold := (*sync.Mutex)(field.Addr().UnsafePointer())
	untold.Lock()
	<-ctx.Done() // closed before the first of those derived is told

	began, over := false, make(chan struct{})
	step := newTransition("work", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
		began = true
		return nil, nil
	}, TransitionConfig[orderReq, orderResp]{}).impl
	go func() {
		defer close(over)
		_, _ = step(derived, NewRequest(&orderReq{}, &orderResp{}))
	}()
	for waits := false; !waits; {
		select {
		case <-over:
			waits = true
		case <-time.After(time.Millisecond):
			waits = waitsForCause("TestNoStepBeginsWhileTheEndIsTold")
		}
	}
	untold.Unlock()
	<-over
	if began {
		t.Error("the handler began after the deadline")
	}
}

// waitsForCause says whether a goroutine that test started is in context.Cause, which waits while an end is told.
func waitsForCause(test string) bool {
	stacks := make([]byte, 1<<20)
	stacks = stacks[:runtime.Stack(stacks, true)]
	return slices.ContainsFunc(strings.Split(string(stacks), "\n\n"), func(stack string) bool {
		return strings.Contains(stack, "context.Cause(") && strings.Contains(stack, test+".func")
	})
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

// TestNoStepBeginsBeforeTheTimer: the returned context's deadline has passed, and the timer that a step's context
// has for it has yet to fire. A step waits for that. The timer cannot be first here, nor the goroutine that waits on
// the returned context's Done: the one processor there is does not leave this goroutine for either.
func TestNoStepBeginsBeforeTheTimer(t *testing.T) {
	oneP(t)
	began := 0
	step := newTransition("work", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
		began++
		return nil, nil
	}, TransitionConfig[orderReq, orderResp]{}).impl
	req := NewRequest(&orderReq{}, &orderResp{})
	const times = 50
	for range times {
		own, stop := context.WithCancel(context.Background())
		returned := dueNow()
		ctx := rejoin(own, returned)
		returned.pass()
		if _, err := step(ctx, req); err != nil && err != context.DeadlineExceeded {
			t.Errorf("past the deadline: err %v", err)
		}
		stop()
	}
	if began != 0 {
		t.Errorf("the handler began %d of %d times with the timer yet to fire", began, times)
	}
}

// TestStuckReturnedContext: a handler gets to wait for its run's end though the context an initializer returned
// answers nothing, nobody asks that once the run has ended, and the finalizers begin without it.
func TestStuckReturnedContext(t *testing.T) {
	var stuck atomic.Bool
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	ctx, cancel := canceledRun(stuckContext{Context: context.Background(), stuck: &stuck, release: release})
	stuck.Store(true)
	heard := make(chan struct{})
	go func() {
		<-ctx.Done()
		close(heard)
	}()
	time.Sleep(20 * time.Millisecond) // for Done to be asked before the end
	finalizers, stop := finalizerContext(ctx, context.Background())
	defer stop()
	asked := make(chan error, 1)
	go func() { asked <- endOf(finalizers) }() // the run's own cancel has yet to come
	if err := within(t, asked, 5*time.Second, "a finalizer to begin"); err != nil {
		t.Errorf("a finalizer's context has ended with %v", err)
	}
	cancel()
	within(t, heard, 5*time.Second, "the run's end")
	go func() { asked <- ctx.Err() }()
	if err := within(t, asked, 5*time.Second, "Err once the run has ended"); err == nil {
		t.Error("Err is nil once the run has ended")
	}
}

// countedContext counts how often it is asked whether it has ended: by a test, and once it has by the goroutine
// that tells who waits.
type countedContext struct {
	context.Context
	asked *atomic.Int32
}

func (c countedContext) Value(key any) any {
	if key == (followKey{}) {
		c.asked.Add(1)
	}
	return c.Context.Value(key)
}

// TestEachInitializerIsAskedOnce: a check goes through what each initializer returned once, however many there
// are, and an end of the first one's is found through all.
func TestEachInitializerIsAskedOnce(t *testing.T) {
	first, end := context.WithCancel(context.Background())
	var asked atomic.Int32
	ctx := rejoin(context.Background(), countedContext{first, &asked})
	for range 11 {
		ctx = rejoin(context.Background(), context.WithValue(ctx, initializerKey{}, 1))
	}
	for what, ask := range map[string]func() error{
		"Err":   func() error { return ctx.Err() },
		"endOf": func() error { return endOf(ctx) },
	} {
		asked.Store(0)
		if err := ask(); err != nil || asked.Load() != 1 {
			t.Errorf("%s = %v, and asked the first of 12 %d times, want once", what, err, asked.Load())
		}
	}
	end()
	if err := endOf(ctx); err != context.Canceled {
		t.Errorf("after the first one's end: %v", err)
	}
}

// TestWaitersHearAMomentLater: what is waiting already when the returned context ends hears of it with nobody
// asking, and how it ended.
func TestWaitersHearAMomentLater(t *testing.T) {
	for range 100 {
		returned, stop := context.WithTimeout(context.Background(), 100*time.Microsecond)
		child, stopChild := context.WithCancel(rejoin(context.Background(), returned))
		within(t, child.Done(), time.Second, "the deadline")
		if child.Err() != context.DeadlineExceeded {
			t.Fatalf("a derived context ended with %v", child.Err())
		}
		stopChild()
		stop()
	}
}

// TestEndedRunHoldsNoReturnedContext: an initializer may return a context that outlives every run.
func TestEndedRunHoldsNoReturnedContext(t *testing.T) {
	released := make(chan string, 1)
	ctx, cancel := canceledRun(hookedContext{&foreignContext{
		Context: context.Background(), done: make(chan struct{}),
		called: func(what string) {
			if what != "Done" {
				released <- what
			}
		},
	}})
	cancel()
	within(t, ctx.Done(), time.Second, "the run's end")
	within(t, released, time.Second, "the returned context to be let go")
}
