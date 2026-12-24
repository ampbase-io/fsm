package fsm

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oklog/ulid/v2"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// spanCounter is a tracer that counts the spans it starts and those that end.
type spanCounter struct {
	noop.Tracer
	started, ended atomic.Int32
}

func (c *spanCounter) Start(ctx context.Context, _ string, _ ...trace.SpanStartOption) (context.Context, trace.Span) {
	c.started.Add(1)
	span := &countedSpan{end: sync.OnceFunc(func() { c.ended.Add(1) })}
	return trace.ContextWithSpan(ctx, span), span
}

type countedSpan struct {
	noop.Span
	end func()
}

func (s *countedSpan) End(...trace.SpanEndOption) { s.end() }

// beginning puts a step of the test's before the store records that a run started.
type beginning struct{ before func(Run) error }

func (b *beginning) setRunning(ctx context.Context, run Run, record func(context.Context, Run) error) error {
	if b.before == nil {
		return record(ctx, run)
	}
	if err := b.before(run); err != nil {
		return err
	}
	return record(context.WithoutCancel(ctx), run) // the write was answered before the stop could end it
}

type beginningBolt struct {
	*boltStore
	*beginning
}

func (s beginningBolt) SetRunning(ctx context.Context, run Run) error {
	return s.setRunning(ctx, run, s.boltStore.SetRunning)
}

type beginningObject struct {
	*objectStore
	*beginning
}

func (s beginningObject) SetRunning(ctx context.Context, run Run) error {
	return s.setRunning(ctx, run, s.objectStore.SetRunning)
}

// exitHarness is a manager whose runs are told apart by what of them begins, and whether they were stopped
// by then.
type exitHarness struct {
	*Manager
	*beginning
	t     *testing.T
	stop  func()
	spans *spanCounter
	start Start[orderReq, orderResp]

	// initialized and handled are called as an initializer and a handler begin.
	initialized, handled func(ctx context.Context, n int)

	inits, handlers, late atomic.Int32
}

func newExitHarness(t *testing.T, b *backend) *exitHarness {
	h := &exitHarness{t: t, beginning: &beginning{}, spans: &spanCounter{}}
	h.Manager, h.stop = b.newManager(map[string]int{"jobs": 1})
	h.tracer = h.spans
	switch s := h.store.(type) {
	case *boltStore:
		h.store = beginningBolt{s, h.beginning}
	case *objectStore:
		h.store = beginningObject{s, h.beginning}
	}
	begins := func(ctx context.Context) {
		if context.Cause(ctx) != nil {
			h.late.Add(1)
		}
	}
	initializer := func(ctx context.Context, _ *Request[orderReq, orderResp]) context.Context {
		begins(ctx)
		if n := int(h.inits.Add(1)); h.initialized != nil {
			h.initialized(ctx, n)
		}
		return ctx
	}
	start, _, err := h.Register[orderReq, orderResp]("exits").
		Start("work", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			begins(ctx)
			if n := int(h.handlers.Add(1)); h.handled != nil {
				h.handled(ctx, n)
			}
			return nil, ctx.Err()
		}, WithInitializers(initializer, initializer)).
		End("done", WithFinalizers(func(ctx context.Context, _ *Request[orderReq, orderResp], _ RunErr) { begins(ctx) })).
		Build(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	h.start = start
	return h
}

func (h *exitHarness) begin(id string, opts ...StartOptionsFn) Run {
	h.t.Helper()
	version, err := h.start(context.Background(), id, NewRequest(&orderReq{}, &orderResp{}), opts...)
	if err != nil {
		h.t.Errorf("start %s: %v", id, err)
	}
	return Run{StartVersion: version}
}

// settled returns once no run is registered.
func (h *exitHarness) settled() {
	eventually(h.t, 5*time.Second, func() bool {
		h.mu.RLock()
		defer h.mu.RUnlock()
		return len(h.running) == 0
	}, "a run did not return")
}

// shutDown is h.stop on a goroutine of its own, for a caller that Shutdown waits for. It returns once every
// run registered has been stopped.
func (h *exitHarness) shutDown(ctx context.Context) {
	go h.stop()
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		h.t.Error("the shutdown did not stop the run")
	}
}

// TestEveryExitOfARun walks the ways a run's goroutine ends early. Whichever it takes, the spans it started
// have ended, the run is registered no more, Shutdown does not wait out its timeout, and nothing of the
// run's began once it had been stopped.
func TestEveryExitOfARun(t *testing.T) { runBackends(t, testEveryExitOfARun) }

func testEveryExitOfARun(t *testing.T, b *backend) {
	untilStopped := func(h *exitHarness) (entered chan struct{}) {
		entered = make(chan struct{}, 4)
		h.handled = func(ctx context.Context, _ int) { entered <- struct{}{}; <-ctx.Done() }
		return entered
	}
	onStop := func(h *exitHarness, run Run) {
		handle, ok := h.executing(run.StartVersion)
		if !ok {
			h.t.Error("the run is not registered")
			return
		}
		handle.stop(ErrShutdown)
	}
	for name, tc := range map[string]struct {
		only            string // the one backend that has this exit
		drive           func(t *testing.T, h *exitHarness)
		inits, handlers int32
	}{
		"finished": {"", func(t *testing.T, h *exitHarness) {
			if err := waitFor(h.Manager, h.begin("a").StartVersion); err != nil {
				t.Error(err)
			}
		}, 2, 1},
		"executing at the shutdown": {"", func(t *testing.T, h *exitHarness) {
			entered := untilStopped(h)
			h.begin("a", WithQueue("jobs"))
			within(t, entered, 5*time.Second, "the handler")
		}, 2, 1},
		"waiting for its queue at the shutdown": {"", func(t *testing.T, h *exitHarness) {
			entered := untilStopped(h)
			h.begin("a", WithQueue("jobs"))
			h.begin("b", WithQueue("jobs"))
			within(t, entered, 5*time.Second, "the handler")
		}, 2, 1},
		"sent to a queue that has stopped": {"bolt", func(t *testing.T, h *exitHarness) {
			entered := make(chan struct{})
			h.handled = func(ctx context.Context, _ int) {
				close(entered)
				<-ctx.Done()
				time.Sleep(50 * time.Millisecond) // the queue has seen the shutdown
				h.begin("b", WithQueue("jobs"))
			}
			h.begin("a")
			within(t, entered, 5*time.Second, "the handler")
		}, 2, 1},
		"delayed at the shutdown": {"", func(t *testing.T, h *exitHarness) {
			h.begin("a", WithDelayedStart(time.Now().Add(time.Hour)))
		}, 0, 0},
		"its time comes after the shutdown": {"", func(t *testing.T, h *exitHarness) {
			h.begin("a", WithDelayedStart(time.Now().Add(20*time.Millisecond)))
		}, 0, 0},
		"after a run the shutdown stops": {"", func(t *testing.T, h *exitHarness) {
			entered := untilStopped(h)
			first := h.begin("a")
			within(t, entered, 5*time.Second, "the handler")
			h.begin("b", WithRunAfter(first.StartVersion))
		}, 2, 1},
		"registered already": {"", func(t *testing.T, h *exitHarness) {
			entered, release := make(chan struct{}), make(chan struct{})
			h.handled = func(context.Context, int) { close(entered); <-release }
			version := h.begin("a").StartVersion
			within(t, entered, 5*time.Second, "the handler")
			handle, _ := h.executing(version)
			req := NewRequest(&orderReq{}, &orderResp{})
			req.run = Run{ID: "a", StartVersion: version, Action: "exits", TypeName: "orderReq", token: handle.token}
			run(context.Background(), req, h.Manager, defaultRunner(), &runInstance{})
			time.Sleep(20 * time.Millisecond)
			close(release)
			if err := waitFor(h.Manager, version); err != nil {
				t.Error(err)
			}
		}, 2, 1},
		"registered once Shutdown has looked": {"bolt", func(t *testing.T, h *exitHarness) {
			late := runnerFn(func(_ context.Context, _ *slog.Logger, fn func()) {
				<-h.done
				time.Sleep(50 * time.Millisecond)
				fn()
			})
			req := NewRequest(&orderReq{}, &orderResp{})
			req.run = Run{ID: "a", StartVersion: ulid.Make(), Action: "exits", TypeName: "orderReq"}
			run(context.Background(), req, h.Manager, late, &runInstance{initializers: []InitializerFunc{
				func(ctx context.Context, _ AnyRequest) context.Context { h.inits.Add(1); return ctx },
			}})
		}, 0, 0},
		"its lease lost before the dispatch": {"object", func(t *testing.T, h *exitHarness) {
			h.begin("a", WithDelayedStart(time.Now().Add(100*time.Millisecond)))
			loseRegistration(h.store.(beginningObject).objectStore)
			time.Sleep(200 * time.Millisecond)
		}, 0, 0},
		"refused as it begins": {"", func(t *testing.T, h *exitHarness) {
			reached := make(chan struct{})
			h.beginning.before = func(Run) error { close(reached); return ErrLeaseLost }
			h.begin("a")
			within(t, reached, 5*time.Second, "the write")
		}, 0, 0},
		"stopped as it is recorded started": {"", func(t *testing.T, h *exitHarness) {
			reached := make(chan struct{})
			h.beginning.before = func(run Run) error { onStop(h, run); close(reached); return nil }
			h.begin("a")
			within(t, reached, 5*time.Second, "the write")
			h.settled()
		}, 0, 0},
		"stopped in its first initializer": {"", func(t *testing.T, h *exitHarness) {
			reached := make(chan struct{})
			h.initialized = func(ctx context.Context, _ int) { h.shutDown(ctx); close(reached) }
			h.begin("a")
			within(t, reached, 5*time.Second, "the initializer")
		}, 1, 0},
		"stopped in its last initializer": {"", func(t *testing.T, h *exitHarness) {
			reached := make(chan struct{})
			h.initialized = func(ctx context.Context, n int) {
				if n == 2 {
					h.shutDown(ctx)
					close(reached)
				}
			}
			h.begin("a")
			within(t, reached, 5*time.Second, "the initializer")
		}, 2, 0},
	} {
		if tc.only != "" && tc.only != b.name {
			continue
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fresh := newBoltBackend(t)
			if b.name == "object" {
				fresh = newObjectBackend(t)
			}
			h := newExitHarness(t, fresh)
			tc.drive(t, h)

			began := time.Now()
			h.stop()
			if took := time.Since(began); took > 3*time.Second {
				t.Errorf("Shutdown took %s", took)
			}
			if started, ended := h.spans.started.Load(), h.spans.ended.Load(); started != ended || started == 0 {
				t.Errorf("%d spans started and %d ended", started, ended)
			}
			if inits, handlers := h.inits.Load(), h.handlers.Load(); inits != tc.inits || handlers != tc.handlers {
				t.Errorf("%d initializers and %d handlers began, want %d and %d", inits, handlers, tc.inits, tc.handlers)
			}
			if n := h.late.Load(); n != 0 {
				t.Errorf("%d began in a run that had been stopped", n)
			}
			h.mu.RLock()
			defer h.mu.RUnlock()
			if len(h.running) != 0 {
				t.Errorf("%d runs are still registered", len(h.running))
			}
		})
	}
}
