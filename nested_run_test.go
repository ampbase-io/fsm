package fsm

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/oklog/ulid/v2"
)

// inherited is what a handler finds in its context of the run it is in.
type inherited struct {
	retries uint64
	restart bool
}

// TestNestedRunHasItsOwnRetries verifies a run that is started with the context of another run begins at no
// retries and not as a restart, wherever in that run it is started and however it comes to execute. Its retry
// policy, which goes by RetryFromContext, runs its body. The other run is a resumed one that has retried, so
// that its initializers have a count to hand on too.
func TestNestedRunHasItsOwnRetries(t *testing.T) {
	runBackends(t, func(t *testing.T, b *backend) {
		var (
			mu   sync.Mutex
			saw  = map[string]inherited{}
			init = map[string]uint64{} // the retries that each child's initializer finds
			runs = map[string]ulid.ULID{}
		)
		bounded := WithInterceptors[orderReq, orderResp](func(next TransitionFunc) TransitionFunc {
			return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
				if RetryFromContext(ctx) >= 2 {
					return nil, Abort(errors.New("out of attempts"))
				}
				return next(ctx, req)
			}
		})
		build := func(m *Manager, resumed bool, reached chan<- struct{}) (Start[orderReq, orderResp], Resume) {
			child, _, err := m.Register[orderReq, orderResp]("child").
				Start("work", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
					mu.Lock()
					defer mu.Unlock()
					saw[req.Run().ID] = inherited{RetryFromContext(ctx), IsRestartFromContext(ctx)}
					return nil, nil
				}, bounded, WithInitializers(func(ctx context.Context, req *Request[orderReq, orderResp]) context.Context {
					mu.Lock()
					defer mu.Unlock()
					init[req.Run().ID] = RetryFromContext(ctx)
					return ctx
				})).End("done").Build(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			// startAll starts a child in each way there is.
			startAll := func(ctx context.Context, from string, parent ulid.ULID) {
				if !resumed {
					return
				}
				started := func(id string, version ulid.ULID, err error) {
					if err != nil {
						t.Errorf("start %s: %v", id, err)
						return
					}
					mu.Lock()
					defer mu.Unlock()
					runs[id] = version
				}
				if got := RetryFromContext(ctx); got == 0 && from != "finalizer" {
					t.Errorf("the %s has no retries to hand on", from)
				}
				for how, opts := range map[string][]StartOptionsFn{
					"at once": nil,
					"queued":  {WithQueue("jobs")},
					"delayed": {WithDelayedStart(time.Now().Add(50 * time.Millisecond))},
					"after":   {WithRunAfter(parent)},
				} {
					id := from + ", " + how
					version, err := child(ctx, id, NewRequest(&orderReq{}, &orderResp{}), opts...)
					started(id, version, err)
				}
				id := from + ", opaque"
				version, err := m.startOpaque(ctx, "orderReq", "child", id, []byte("{}"))
				started(id, version, err)
			}
			start, resume, err := m.Register[orderReq, orderResp]("parent").
				Start("work", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
					if n := RetryFromContext(ctx); !resumed && n < 3 {
						return nil, fmt.Errorf("attempt %d", n)
					}
					if !resumed {
						close(reached)
						<-ctx.Done()
						return nil, ctx.Err()
					}
					startAll(ctx, "handler", req.Run().StartVersion)
					return nil, nil
				}, WithInitializers(func(ctx context.Context, req *Request[orderReq, orderResp]) context.Context {
					startAll(ctx, "initializer", req.Run().StartVersion)
					return ctx
				}), WithInterceptors[orderReq, orderResp](func(next TransitionFunc) TransitionFunc {
					return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
						startAll(ctx, "interceptor", req.Run().StartVersion)
						return next(ctx, req)
					}
				})).
				End("done", WithFinalizers(func(ctx context.Context, req *Request[orderReq, orderResp], _ RunErr) {
					startAll(ctx, "finalizer", req.Run().StartVersion)
				})).Build(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			return start, resume
		}

		queues := map[string]int{"jobs": 4}
		before, stop := b.newManager(queues)
		reached := make(chan struct{})
		start, _ := build(before, false, reached)
		parent, err := start(context.Background(), "parent-1", NewRequest(&orderReq{}, &orderResp{}))
		if err != nil {
			t.Fatal(err)
		}
		within(t, reached, 10*time.Second, "the attempt after three failed ones")
		stop()

		after, _ := b.newManager(queues)
		_, resume := build(after, true, nil)
		if err := resume(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := waitFor(after, parent); err != nil {
			t.Fatalf("the parent: %v", err)
		}
		mu.Lock()
		children := maps.Clone(runs)
		mu.Unlock()
		if len(children) != 4*5 {
			t.Errorf("%d children started, want 20", len(children))
		}
		for id, version := range children {
			if err := waitFor(after, version); err != nil {
				t.Errorf("%s: Wait = %v", id, err)
				continue
			}
			mu.Lock()
			got, ran := saw[id]
			first, began := init[id]
			mu.Unlock()
			if !began || !ran {
				t.Errorf("%s: finished, and its initializer ran: %v, its handler: %v", id, began, ran)
				continue
			}
			if first != 0 {
				t.Errorf("%s: its initializer found %d retries, want 0", id, first)
			}
			if got.retries != 0 {
				t.Errorf("%s: began at retry %d, want 0", id, got.retries)
			}
			// What no claim had a hand in is no restart. The object backend claims a queued run and an opaque one.
			claimed := strings.HasSuffix(id, ", queued") || strings.HasSuffix(id, ", opaque")
			if got.restart != (claimed && b.name == "object") {
				t.Errorf("%s: began as a restart: %v", id, got.restart)
			}
		}
	})
}

// TestResumeGoesByTheRecordedRetries verifies a run that is resumed or claimed goes on at the retries its record
// has, whatever the context of the Resume says of another run, and however the run was started. The record has one
// more than the index of the last attempt whose error was not that of the one before it.
func TestResumeGoesByTheRecordedRetries(t *testing.T) {
	for name, tc := range map[string]struct {
		opts []StartOptionsFn
		same bool // the three attempts fail with one error
		want uint64
	}{
		"at once":                 {want: 3},
		"queued":                  {opts: []StartOptionsFn{WithQueue("jobs")}, want: 3},
		"delayed":                 {opts: []StartOptionsFn{WithDelayedStart(time.Now())}, want: 3},
		"at once, with one error": {same: true, want: 1},
	} {
		t.Run(name, func(t *testing.T) {
			runBackends(t, func(t *testing.T, b *backend) {
				reached, went := make(chan struct{}), make(chan inherited, 1)
				build := func(m *Manager, resumed bool) (Start[orderReq, orderResp], Resume) {
					start, resume, err := m.Register[orderReq, orderResp]("retried").
						Start("work", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
							n := RetryFromContext(ctx)
							switch {
							case resumed:
								went <- inherited{n, IsRestartFromContext(ctx)}
								return nil, nil
							case n < 3 && tc.same:
								return nil, errors.New("the same")
							case n < 3:
								return nil, fmt.Errorf("attempt %d", n)
							}
							close(reached)
							<-ctx.Done()
							return nil, ctx.Err()
						}).End("done").Build(context.Background())
					if err != nil {
						t.Fatal(err)
					}
					return start, resume
				}
				queues := map[string]int{"jobs": 1}
				before, stop := b.newManager(queues)
				start, _ := build(before, false)
				// As from a step of a run that has retried for long.
				if _, err := start(asRun(context.Background(), true, 99), "order-1", NewRequest(&orderReq{}, &orderResp{}), tc.opts...); err != nil {
					t.Fatal(err)
				}
				within(t, reached, 10*time.Second, "the attempt after three failed ones")
				stop()

				after, _ := b.newManager(queues)
				_, resume := build(after, true)
				if err := resume(asRun(context.Background(), false, 99)); err != nil {
					t.Fatal(err)
				}
				if got, want := within(t, went, 10*time.Second, "the resumed run"), (inherited{tc.want, true}); got != want {
					t.Errorf("resumed at %+v, want %+v", got, want)
				}
			})
		})
	}
}
