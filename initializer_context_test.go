package fsm

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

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

// TestCancelTheReplacedContextHasYetToHearOf: a run's context ends before one that an initializer returned
// does. One canceled already gives no step a context still live, and one canceled as a step succeeds is
// canceled, whatever that step's context says.
func TestCancelTheReplacedContextHasYetToHearOf(t *testing.T) {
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
