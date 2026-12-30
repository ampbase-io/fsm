package fsm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oklog/ulid/v2"
	"go.opentelemetry.io/otel/trace"
)

// heldLog is a log that takes no line with text in it until it is released.
type heldLog struct {
	text    []byte
	reached func()
	release chan struct{}
}

func (l heldLog) Write(p []byte) (int, error) {
	if bytes.Contains(p, l.text) {
		l.reached()
		<-l.release
	}
	return len(p), nil
}

// fakeCoordinator is what stopUnleased asks of a backend: here every lease is lost, once lost says so.
type fakeCoordinator struct {
	leaseCoordinator
	lost chan struct{}
}

func (c fakeCoordinator) leasesLost() <-chan struct{} { return c.lost }
func (fakeCoordinator) holds(fenceable) bool          { return false }

// watch runs m's lease-loss watcher over c and returns what atExit found at the instant it returned, by when
// it can stop nothing more.
func watch(m *Manager, c fakeCoordinator, atExit func() int) <-chan int {
	found := make(chan int, 1)
	go func() {
		m.stopUnleased(c)
		found <- atExit()
	}()
	return found
}

// TestShutdownStopsRunsAsItEndsTheWatchers: when the lease-loss watcher returns, every registered run has been
// stopped, however many there are and whatever Shutdown does besides: here its log takes nothing.
func TestShutdownStopsRunsAsItEndsTheWatchers(t *testing.T) {
	runBackends(t, testShutdownStopsRunsAsItEndsTheWatchers)
}

func testShutdownStopsRunsAsItEndsTheWatchers(t *testing.T, b *backend) {
	reached, release := make(chan struct{}), make(chan struct{})
	b.configureManager = func(cfg *Config) {
		cfg.Logger = slog.New(slog.NewTextHandler(heldLog{
			text: []byte("shutting down fsm"), reached: sync.OnceFunc(func() { close(reached) }), release: release,
		}, nil))
	}
	m, stop := b.newManager(nil)
	const runs = 20
	entered := make(chan context.Context, runs)
	start, _, err := m.Register[orderReq, orderResp]("many").
		Start("work", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			entered <- ctx
			<-ctx.Done()
			return nil, ctx.Err()
		}).End("done").Build(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for i := range runs {
		if _, err := start(context.Background(), fmt.Sprint("order-", i), NewRequest(&orderReq{}, &orderResp{})); err != nil {
			t.Fatal(err)
		}
	}
	var steps []context.Context
	for range runs {
		steps = append(steps, within(t, entered, 5*time.Second, "a handler"))
	}

	gone := watch(m, fakeCoordinator{}, func() (running int) {
		for _, step := range steps {
			if !errors.Is(context.Cause(step), ErrShutdown) {
				running++
			}
		}
		return running
	})
	go stop()
	t.Cleanup(func() { close(release) }) // before the cleanup that waits for the shutdown
	if running := within(t, gone, 5*time.Second, "the watcher's return"); running != 0 {
		t.Errorf("%d of %d runs had yet to be stopped when their watcher was gone", running, runs)
	}
	within(t, reached, 5*time.Second, "the log")
}

// TestWatcherOutlastsTheLastStop holds a shutdown up in the first run it stops. Until it has stopped the last,
// a lease that is lost stops a run as at any other time.
func TestWatcherOutlastsTheLastStop(t *testing.T) {
	m, stop := newBoltBackend(t).newManager(nil)
	const runs = 3
	held, release := make(chan struct{}), make(chan struct{})
	hold, free := sync.OnceFunc(func() { close(held) }), sync.OnceFunc(func() { close(release) })
	lost := make(chan struct{}, runs)
	var shut atomic.Int32
	for range runs {
		m.register(ulid.Make(), runHandle{stop: func(cause error) {
			if errors.Is(cause, ErrLeaseLost) {
				lost <- struct{}{}
				return
			}
			hold()
			<-release
			shut.Add(1)
		}})
	}
	c := fakeCoordinator{lost: make(chan struct{}, 1)}
	gone := watch(m, c, func() int { return int(shut.Load()) })
	go stop()
	t.Cleanup(free)
	within(t, held, 5*time.Second, "the first stop")
	c.lost <- struct{}{}
	for range runs {
		within(t, lost, 5*time.Second, "a run whose lease was lost during the shutdown to be stopped")
	}
	free()
	if stopped := within(t, gone, 5*time.Second, "the watcher's return"); stopped != runs {
		t.Errorf("the shutdown had stopped %d of %d runs when their watcher was gone", stopped, runs)
	}
}

// foreignTracer starts its first span in a context of its own type, as a tracer may.
type foreignTracer struct {
	trace.Tracer
	first sync.Once
	ctx   *foreignContext
	hooks bool // the context has an AfterFunc
}

func (f *foreignTracer) Start(ctx context.Context, name string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	ctx, span := f.Tracer.Start(ctx, name, opts...)
	f.first.Do(func() {
		f.ctx.Context = ctx
		ctx = f.ctx
		if f.hooks {
			ctx = hookedContext{f.ctx}
		}
	})
	return ctx, span
}

// foreignContext can end, as far as anyone can tell, which is when its test closes done, and none does. It tells
// called of each use a cancellation makes of it.
type foreignContext struct {
	context.Context
	done   chan struct{}
	called func(what string)
}

func (c *foreignContext) Done() <-chan struct{} {
	c.called("Done")
	return c.done
}

func (c *foreignContext) Err() error {
	select {
	case <-c.done:
		return context.Canceled
	default:
		return nil
	}
}

// hookedContext is a foreignContext that the context package registers with, and not the other way round. It does
// not end, so nothing registered is ever run.
type hookedContext struct{ *foreignContext }

func (c hookedContext) AfterFunc(func()) (stop func() bool) {
	return func() bool {
		c.called("the stop function")
		return true
	}
}

// TestStopRunsNoTracerCode: whatever ends a run does not go through the context its tracer returned, which is
// somebody else's code: it may wait, for the manager's lock too.
//
// Each end is made here and has returned before the calls are read. Go wakes the handler first and goes to the
// context's parent after, so a run that has returned does not say that its end is over: the lease is not lost to
// the watcher, which makes the same call in a goroutine of its own.
func TestStopRunsNoTracerCode(t *testing.T) {
	for name, end := range map[string]func(h *drainHarness, version ulid.ULID){
		"shutdown":        func(h *drainHarness, _ ulid.ULID) { h.stop() },
		"lost lease":      func(h *drainHarness, _ ulid.ULID) { h.cancelUnleased(fakeCoordinator{}) },
		"operator cancel": func(h *drainHarness, version ulid.ULID) { h.cancelRunning(version, &CancelError{}) },
	} {
		for _, hooks := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/AfterFunc=%t", name, hooks), func(t *testing.T) {
				h := newDrainHarness(t, newObjectBackend(t))
				var armed atomic.Bool
				var mu sync.Mutex
				var calls []string
				h.tracer = &foreignTracer{Tracer: h.tracer, hooks: hooks, ctx: &foreignContext{
					done: make(chan struct{}),
					called: func(what string) {
						if !armed.Load() {
							return
						}
						if !h.unlocked() {
							what += ", under the manager's lock,"
						}
						mu.Lock()
						defer mu.Unlock()
						calls = append(calls, what)
					},
				}}
				version := h.begin(func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }, noFinalizer)
				armed.Store(true)
				end(h, version)
				eventually(t, 5*time.Second, func() bool { _, busy := h.executing(version); return !busy }, "the run did not return")
				mu.Lock()
				defer mu.Unlock()
				for _, what := range calls {
					t.Errorf("ending the run called %s of the tracer's context", what)
				}
			})
		}
	}
}

// unlocked reports whether nobody holds the manager's lock for writing.
func (h *drainHarness) unlocked() bool {
	if !h.Manager.mu.TryRLock() {
		return false
	}
	h.Manager.mu.RUnlock()
	return true
}

// stuckContext is a caller's own context type, whose methods wait once stuck is set, and then answer as they
// should. context.Context asks no more of them than the answer.
type stuckContext struct {
	context.Context
	stuck   *atomic.Bool
	release chan struct{}
}

func (c stuckContext) wait() {
	if c.stuck.Load() {
		<-c.release
	}
}
func (c stuckContext) Done() <-chan struct{} { c.wait(); return c.Context.Done() }
func (c stuckContext) Err() error            { c.wait(); return c.Context.Err() }
func (c stuckContext) Value(key any) any     { c.wait(); return c.Context.Value(key) }

// TestStopWaitsForNoContextOfAHandler: contexts that handlers derive from a run's, through types of their own,
// do not hold up its stop nor that of another run. The context package's own code sees to that.
func TestStopWaitsForNoContextOfAHandler(t *testing.T) {
	m, stop := newBoltBackend(t).newManager(nil)
	var stuck atomic.Bool
	release := make(chan struct{})
	const runs = 3
	entered := make(chan context.Context, runs)
	start, _, err := m.Register[orderReq, orderResp]("deriving").
		Start("work", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			own := stuckContext{Context: ctx, stuck: &stuck, release: release}
			child, cancel := context.WithCancel(own)
			defer cancel()
			context.AfterFunc(own, func() { <-release })
			timed, cancel := context.WithTimeout(own, time.Hour)
			defer cancel()
			entered <- child
			<-child.Done()
			<-timed.Done()
			return nil, child.Err()
		}).End("done").Build(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var steps []context.Context
	for i := range runs {
		if _, err := start(context.Background(), fmt.Sprint("order-", i), NewRequest(&orderReq{}, &orderResp{})); err != nil {
			t.Fatal(err)
		}
		steps = append(steps, within(t, entered, 5*time.Second, "a handler"))
	}
	stuck.Store(true)
	go stop()
	t.Cleanup(func() { close(release) })
	for _, step := range steps {
		within(t, step.Done(), 5*time.Second, "a run to be stopped")
	}
}

// TestRegistrationHoldsNoRunUp: an FSM being registered runs the caller's code, which may take as long as it
// likes, and a run is stopped meanwhile, by a lost lease as by a shutdown.
func TestRegistrationHoldsNoRunUp(t *testing.T) {
	for name, end := range map[string]func(m *Manager, stop func()){
		"lost lease": func(m *Manager, _ func()) { loseRegistration(m.store.(*objectStore)) },
		"shutdown":   func(_ *Manager, stop func()) { go stop() },
	} {
		t.Run(name, func(t *testing.T) {
			m, stop := newObjectBackend(t).newManager(nil)
			entered := make(chan context.Context, 1)
			start, _, err := m.Register[orderReq, orderResp]("running").
				Start("work", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
					entered <- ctx
					<-ctx.Done()
					return nil, ctx.Err()
				}).End("done").Build(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := start(context.Background(), "order-1", NewRequest(&orderReq{}, &orderResp{})); err != nil {
				t.Fatal(err)
			}
			step := within(t, entered, 5*time.Second, "the handler")

			building, release, registered := make(chan struct{}), make(chan struct{}), make(chan struct{})
			go func() {
				defer close(registered)
				m.Register[orderReq, orderResp]("registering").Start("work", noStep).
					End("done", InterceptAll[orderReq, orderResp](func(next TransitionFunc) TransitionFunc {
						close(building)
						<-release
						return next
					}))
			}()
			within(t, building, 5*time.Second, "the registration")
			end(m, stop)
			select {
			case <-step.Done():
			case <-time.After(2 * time.Second):
				t.Error("the run waits for the registration to be stopped")
			}
			close(release)
			within(t, registered, 5*time.Second, "the registration's end")
		})
	}
}

func noStep(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
	return nil, nil
}

// TestShutdownAgain: a Shutdown after the first, or beside it, does not panic, and returns once the first has,
// however short its own timeout: not while a handler the first waits for is still running.
func TestShutdownAgain(t *testing.T) {
	runBackends(t, testShutdownAgain)
}

func testShutdownAgain(t *testing.T, b *backend) {
	// newManager would shut the manager down once more as it cleans up.
	open := func(t *testing.T) *Manager {
		m, err := New(b.config(nil))
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	shutdown := func(t *testing.T, m *Manager, timeout time.Duration) {
		defer func() {
			if p := recover(); p != nil {
				t.Errorf("Shutdown panicked: %v", p)
			}
		}()
		m.Shutdown(timeout)
	}

	t.Run("after the first", func(t *testing.T) {
		m := open(t)
		shutdown(t, m, 5*time.Second)
		shutdown(t, m, 5*time.Second)
	})

	t.Run("at the same time", func(t *testing.T) {
		m := open(t)
		entered, release := make(chan struct{}), make(chan struct{})
		var returned atomic.Bool
		start, _, err := m.Register[orderReq, orderResp]("held").
			Start("work", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
				close(entered)
				<-ctx.Done()
				<-release
				returned.Store(true)
				return nil, ctx.Err()
			}).End("done").Build(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := start(context.Background(), "order-1", NewRequest(&orderReq{}, &orderResp{})); err != nil {
			t.Fatal(err)
		}
		within(t, entered, 5*time.Second, "the handler")

		var calls sync.WaitGroup
		call := func(timeout time.Duration) {
			calls.Go(func() {
				shutdown(t, m, timeout)
				if !returned.Load() {
					t.Errorf("Shutdown(%s) returned before the handler had", timeout)
				}
			})
		}
		call(30 * time.Second)
		call(30 * time.Second)
		within(t, m.done, 5*time.Second, "a shutdown to begin")
		call(0)
		time.Sleep(50 * time.Millisecond) // for a call that does not wait to return
		close(release)
		calls.Wait()
	})
}
