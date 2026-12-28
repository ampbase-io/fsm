package fsm

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace/noop"
)

// BenchmarkInterceptedStep is what a transition costs beside its handler and its record, by what one interceptor
// does with the context.
func BenchmarkInterceptedStep(b *testing.B) {
	m := &Manager{store: recordsAll{}, tracer: noop.NewTracerProvider().Tracer(""), logger: slog.New(slog.DiscardHandler)}
	var err error
	if m.instruments, err = newInstruments(metricnoop.NewMeterProvider().Meter("fsm")); err != nil {
		b.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		with TransitionInterceptorFunc
	}{
		{"none", nil},
		{"untouched", passes(func(ctx context.Context) (context.Context, func()) { return ctx, func() {} })},
		{"values", passes(func(ctx context.Context) (context.Context, func()) {
			return context.WithValue(ctx, benchKey{}, 1), func() {}
		})},
		{"timeout", passes(func(ctx context.Context) (context.Context, func()) {
			ctx, cancel := context.WithTimeout(ctx, time.Hour)
			return ctx, cancel
		})},
		{"foreign", passes(func(context.Context) (context.Context, func()) { return context.Background(), func() {} })},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var every []TransitionInterceptorFunc
			if tc.with != nil {
				every = append(every, tc.with)
			}
			step := &fsmTransition[orderReq, orderResp]{transitionStep[orderReq, orderResp]{m: m, f: &fsm{wCodec: &jsonCodec{}}}}
			t := step.build(declaration[orderReq, orderResp]{name: "work", body: noOp[orderReq, orderResp]}, every)
			run, stop := context.WithCancel(context.Background())
			defer stop()
			req := NewRequest(&orderReq{}, &orderResp{})
			req.withLogger(m.logger)
			b.ReportAllocs()
			for b.Loop() {
				if _, err := t.impl(run, req); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkInterceptedRuns is the same with many runs at once, each with one interceptor that adds a value: they have
// nothing in common that one would wait for.
func BenchmarkInterceptedRuns(b *testing.B) {
	m := &Manager{store: recordsAll{}, tracer: noop.NewTracerProvider().Tracer(""), logger: slog.New(slog.DiscardHandler)}
	var err error
	if m.instruments, err = newInstruments(metricnoop.NewMeterProvider().Meter("fsm")); err != nil {
		b.Fatal(err)
	}
	step := &fsmTransition[orderReq, orderResp]{transitionStep[orderReq, orderResp]{m: m, f: &fsm{wCodec: &jsonCodec{}}}}
	t := step.build(declaration[orderReq, orderResp]{name: "work", body: noOp[orderReq, orderResp]}, []TransitionInterceptorFunc{
		passes(func(ctx context.Context) (context.Context, func()) {
			return context.WithValue(ctx, benchKey{}, 1), func() {}
		}),
	})
	for _, runs := range []int{1, 8, 64, 512} {
		b.Run(fmt.Sprint(runs), func(b *testing.B) {
			var wg sync.WaitGroup
			for i := range runs {
				steps := b.N / runs
				if i == 0 {
					steps += b.N % runs
				}
				wg.Go(func() {
					run, stop := context.WithCancel(context.Background())
					defer stop()
					req := NewRequest(&orderReq{}, &orderResp{})
					req.withLogger(m.logger)
					for range steps {
						if _, err := t.impl(run, req); err != nil {
							b.Error(err)
						}
					}
				})
			}
			wg.Wait()
		})
	}
}

type benchKey struct{}

// passes is an interceptor that hands on what with makes of its context.
func passes(with func(context.Context) (context.Context, func())) TransitionInterceptorFunc {
	return func(next TransitionFunc) TransitionFunc {
		return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
			ctx, done := with(ctx)
			defer done()
			return next(ctx, req)
		}
	}
}

// recordsAll is a store that takes every event at once.
type recordsAll struct{ Store }

func (recordsAll) Append(context.Context, Run, *fsmv1.StateEvent) (ulid.ULID, error) {
	return ulid.ULID{}, nil
}
