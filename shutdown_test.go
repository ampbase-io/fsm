package fsm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"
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

// TestShutdownStopsRunsAsItEndsTheWatchers: what looks after a run, the lease-loss watcher first, ends with
// m.done. So by then Shutdown has stopped every run, however many there are and whatever it does besides:
// here its log takes nothing.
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

	go stop()
	t.Cleanup(func() { close(release) }) // before the cleanup that waits for the shutdown
	within(t, m.done, 5*time.Second, "the watchers' end")
	m.mu.RLock() // as a watcher that had looked just before would
	running := 0
	for _, step := range steps {
		if !errors.Is(context.Cause(step), ErrShutdown) {
			running++
		}
	}
	m.mu.RUnlock()
	if running != 0 {
		t.Errorf("%d of %d runs had yet to be stopped with their watchers gone", running, runs)
	}
	within(t, reached, 5*time.Second, "the log")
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

// TestSecondShutdownLeavesTheManagerUnlocked: it panics, as it always has, and a caller that recovers has not
// locked up the first, which is waiting for its runs.
func TestSecondShutdownLeavesTheManagerUnlocked(t *testing.T) {
	m, stop := newBoltBackend(t).newManager(nil)
	stop()
	func() {
		defer func() {
			if recover() == nil {
				t.Error("the second Shutdown did not panic")
			}
		}()
		m.Shutdown(time.Second)
	}()
	if !m.mu.TryLock() {
		t.Fatal("the manager is locked")
	}
	m.mu.Unlock()
}
