package fsm

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type pausedRunning147 struct {
	Store
	committed chan struct{}
}

func (s *pausedRunning147) SetRunning(ctx context.Context, run Run) error {
	err := s.Store.SetRunning(ctx, run)
	close(s.committed)
	<-ctx.Done()
	return err
}
func TestReview147StoppedDuringBegin(t *testing.T) {
	h := newDrainHarness(t, newBoltBackend(t))
	s := &pausedRunning147{h.store, make(chan struct{})}
	h.store = s
	var called atomic.Bool
	ctx := context.Background()
	start, _, err := h.Register[orderReq, orderResp]("late").Start("work", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) { return nil, nil }, WithInitializers(func(ctx context.Context, _ *Request[orderReq, orderResp]) context.Context {
		called.Store(true)
		t.Logf("initializer cause %v", context.Cause(ctx))
		return ctx
	})).End("done").Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := start(ctx, "order-1", NewRequest(&orderReq{}, &orderResp{}), WithQueue("jobs")); err != nil {
		t.Fatal(err)
	}
	within(t, s.committed, time.Second, "SetRunning")
	h.stop()
	if called.Load() {
		t.Error("initializer began after shutdown stopped this run")
	}
}

func TestReview147SkippedSpan(t *testing.T) {
	h := newDrainHarness(t, newBoltBackend(t))
	rec := tracetest.NewSpanRecorder()
	h.tracer = sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)).Tracer("fsm")
	ctx := context.Background()
	entered := make(chan struct{})
	start, _, err := h.Register[orderReq, orderResp]("pending").Start("work", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
		close(entered)
		<-ctx.Done()
		return nil, ctx.Err()
	}).End("done").Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i, id := range []string{"order-1", "order-2"} {
		if _, err := start(ctx, id, NewRequest(&orderReq{}, &orderResp{}), WithQueue("jobs")); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			within(t, entered, time.Second, "first handler")
		}
	}
	h.stop()
	for _, s := range rec.Started() {
		t.Log("started", s.Name())
	}
	for _, s := range rec.Ended() {
		t.Log("ended", s.Name())
	}
	if len(rec.Started()) != len(rec.Ended()) {
		t.Error("span left open")
	}
}

func TestReview147Fallback(t *testing.T) {
	h := newDrainHarness(t, newBoltBackend(t))
	h.begin(func(ctx context.Context) error {
		<-ctx.Done()
		time.Sleep(5 * testDrainTimeout)
		return ctx.Err()
	}, noFinalizer, WithQueue("missing"))
	h.stop()
	if _, _, lines := h.reports(); len(lines) != 0 {
		t.Errorf("no slot held, got %v", lines)
	}
}
