package fsm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
)

// TestRetriesAreTheTransitionsOwn verifies what RetryFromContext answers in a run that goes on after a crash:
// the retry index at the step it is in, so what the record has at the step the run crashed in, and zero at
// the first attempt at any other, each iteration of a repeated transition and the finalizers included. A new
// Manager resumes the run, which on the object backend is another node that takes it over.
//
// In the first life one step fails three times, and the run crashes in one step, the same or a later one.
func TestRetriesAreTheTransitionsOwn(t *testing.T) {
	for name, tc := range map[string]struct {
		fails   string // three times, before it succeeds or, if it is the one the run crashes in, blocks
		aborts  string // instead of succeeding
		crashes string
		cancel  bool     // recorded as it crashes
		after   []string // each step's first attempt, and the retries it finds
	}{
		"in the transition that failed": {
			fails: "first", crashes: "first",
			after: []string{"initializer 3", "first 3", "second 0", "repeated 1 0", "repeated 2 0", "last 0", "finalizer 0"},
		},
		"in the transition after it": {
			fails: "first", crashes: "second",
			after: []string{"initializer 0", "second 0", "repeated 1 0", "repeated 2 0", "last 0", "finalizer 0"},
		},
		"in the iteration that failed": {
			fails: "repeated 1", crashes: "repeated 1",
			after: []string{"initializer 3", "repeated 1 3", "repeated 2 0", "last 0", "finalizer 0"},
		},
		"in the iteration after it": {
			fails: "repeated 1", crashes: "repeated 2",
			after: []string{"initializer 0", "repeated 2 0", "last 0", "finalizer 0"},
		},
		"in the transition after a repeated one": {
			fails: "repeated 2", crashes: "last",
			after: []string{"initializer 0", "last 0", "finalizer 0"},
		},
		"in the finalizers of a run that halted": {
			fails: "second", aborts: "second", crashes: "finalizer",
			after: []string{"initializer 0", "finalizer 0"},
		},
		"in the finalizers, whose FINISH failed": {
			fails: "finalizer", crashes: "finalizer",
			after: []string{"initializer 3", "finalizer 3"},
		},
		"in the finalizers of a run that halted, whose FINISH failed": {
			aborts: "second", fails: "finalizer", crashes: "finalizer",
			after: []string{"initializer 3", "finalizer 3"},
		},
		"in the transition that failed, then canceled": {
			fails: "first", crashes: "first", cancel: true,
			after: []string{"initializer 3", "finalizer 0"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			runBackends(t, func(t *testing.T, b *backend) {
				var (
					mu      sync.Mutex
					found   []string
					resumed bool
				)
				crashing := make(chan struct{})
				crash := sync.OnceFunc(func() { close(crashing) })
				// step is what the named step does at an attempt.
				step := func(ctx context.Context, name string) error {
					n := RetryFromContext(ctx)
					switch {
					case resumed:
						mu.Lock()
						defer mu.Unlock()
						found = append(found, fmt.Sprintf("%s %d", name, n))
						return nil
					case name == tc.fails && n < 3:
						return fmt.Errorf("attempt %d", n)
					case name == tc.crashes:
						crash()
						<-ctx.Done()
						return ctx.Err()
					case name == tc.aborts:
						return Abort(errors.New("no more"))
					}
					return nil
				}
				body := func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
					name := req.Run().CurrentState
					if name == "repeated" {
						name = fmt.Sprintf("repeated %d", req.Run().Iteration+1)
					}
					return nil, step(ctx, name)
				}
				build := func(m *Manager) (Start[orderReq, orderResp], Resume) {
					start, resume, err := m.Register[orderReq, orderResp]("retries").
						Start("first", body, WithInitializers(func(ctx context.Context, _ *Request[orderReq, orderResp]) context.Context {
							if resumed {
								step(ctx, "initializer")
							}
							return ctx
						})).
						To("second", body).
						To("repeated", body, RepeatWhile(fewerThan(2))).
						To("last", body).
						End("done", WithFinalizers(func(ctx context.Context, _ *Request[orderReq, orderResp], _ RunErr) {
							step(ctx, "finalizer")
						})).Build(context.Background())
					if err != nil {
						t.Fatal(err)
					}
					return start, resume
				}

				before, stop := b.newManager(nil)
				refused := 0
				faultAppends(before).set(func(event *fsmv1.StateEvent) error {
					if event.GetType() != fsmv1.EventType_EVENT_TYPE_FINISH {
						return nil
					}
					refused++ // the crash comes first
					return fmt.Errorf("refused %d", refused)
				}, nil)
				start, _ := build(before)
				version, err := start(context.Background(), "order-1", NewRequest(&orderReq{}, &orderResp{}))
				if err != nil {
					t.Fatal(err)
				}
				within(t, crashing, 10*time.Second, tc.crashes)
				if tc.cancel {
					stopCanceled(t, b, before, stop, version)
				} else {
					stop()
				}

				resumed = true
				after, _ := b.newManager(nil)
				_, resume := build(after)
				if err := resume(context.Background()); err != nil {
					t.Fatal(err)
				}
				switch err := waitFor(after, version); {
				case tc.cancel:
					mustCancelError(t, err, "operator", "Wait")
				case (err != nil) != (tc.aborts != ""):
					t.Errorf("Wait = %v", err)
				}
				mu.Lock()
				defer mu.Unlock()
				if !slices.Equal(found, tc.after) {
					t.Errorf("after the crash found %q, want %q", found, tc.after)
				}
			})
		})
	}
}

// TestPolicyOfTheNextTransitionStartsAfresh verifies a retry policy that goes by RetryFromContext runs the body
// of a transition that comes after one the run was resumed in past the policy's bound.
func TestPolicyOfTheNextTransitionStartsAfresh(t *testing.T) {
	runBackends(t, func(t *testing.T, b *backend) {
		bounded := WithInterceptors[orderReq, orderResp](func(next TransitionFunc) TransitionFunc {
			return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
				if RetryFromContext(ctx) >= 2 {
					return nil, Abort(errors.New("out of attempts"))
				}
				return next(ctx, req)
			}
		})
		resumed, ran, reached := false, false, make(chan struct{})
		build := func(m *Manager) (Start[orderReq, orderResp], Resume) {
			start, resume, err := m.Register[orderReq, orderResp]("policy").
				Start("first", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
					switch n := RetryFromContext(ctx); {
					case resumed:
						return nil, nil
					case n < 3:
						return nil, fmt.Errorf("attempt %d", n)
					}
					close(reached)
					<-ctx.Done()
					return nil, ctx.Err()
				}).
				To("second", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
					ran = true
					return nil, nil
				}, bounded).End("done").Build(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			return start, resume
		}
		before, stop := b.newManager(nil)
		start, _ := build(before)
		version, err := start(context.Background(), "order-1", NewRequest(&orderReq{}, &orderResp{}))
		if err != nil {
			t.Fatal(err)
		}
		within(t, reached, 10*time.Second, "the attempt after three failed ones")
		stop()

		resumed = true
		after, _ := b.newManager(nil)
		_, resume := build(after)
		if err := resume(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := waitFor(after, version); err != nil {
			t.Errorf("Wait = %v, want the second transition within its policy", err)
		}
		if !ran {
			t.Error("the second transition did not run")
		}
	})
}

// TestRetriesOfACanceledRunsFinisher verifies the retries of a finisher are its own after the crash of a run
// that was sent to it by a cancel it found recorded: nothing in the run's record says that it left its transition.
func TestRetriesOfACanceledRunsFinisher(t *testing.T) {
	runBackends(t, testRetriesOfACanceledRunsFinisher)
}

func testRetriesOfACanceledRunsFinisher(t *testing.T, b *backend) {
	life, found := 1, make(chan uint64, 1)
	entered, failed := make(chan struct{}), make(chan struct{})
	build := func(m *Manager) (Start[orderReq, orderResp], Resume) {
		start, resume, err := m.Register[orderReq, orderResp]("canceled-finisher").
			Start("first", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
				close(entered)
				<-ctx.Done()
				return nil, ctx.Err()
			}).
			End("done", WithFinalizers(func(ctx context.Context, _ *Request[orderReq, orderResp], _ RunErr) {
				switch n := RetryFromContext(ctx); {
				case life == 3:
					found <- n
				case n == 3:
					close(failed)
					<-ctx.Done()
				}
			})).Build(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		return start, resume
	}
	first, stop := b.newManager(nil)
	start, _ := build(first)
	version, err := start(context.Background(), "order-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatal(err)
	}
	within(t, entered, 5*time.Second, "the transition")
	stopCanceled(t, b, first, stop, version)

	life = 2
	second, stop := b.newManager(nil)
	refused := 0
	faultAppends(second).set(func(event *fsmv1.StateEvent) error {
		if event.GetType() != fsmv1.EventType_EVENT_TYPE_FINISH {
			return nil
		}
		refused++
		return fmt.Errorf("refused %d", refused)
	}, nil)
	_, resume := build(second)
	if err := resume(context.Background()); err != nil {
		t.Fatal(err)
	}
	within(t, failed, 10*time.Second, "three failed attempts at the finish")
	stop()

	life = 3
	third, _ := b.newManager(nil)
	_, resume = build(third)
	if err := resume(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := within(t, found, 10*time.Second, "the finalizers"); got != 3 {
		t.Errorf("the finalizers found %d retries, want the 3 of their own", got)
	}
	mustCancelError(t, waitFor(third, version), "operator", "Wait")
}

// stopCanceled stops m with a cancel recorded of a run that it executes, and leaves that to the next dispatch to
// apply. On the object backend another node records it once m has stopped, since m's sweep would apply it. BoltDB
// has one process, which records it before it stops.
func stopCanceled(t *testing.T, b *backend, m *Manager, stop func(), version ulid.ULID) {
	t.Helper()
	if b.name == "bolt" {
		if _, err := m.store.requestCancel(context.Background(), version, &CancelError{Reason: "operator"}); err != nil {
			t.Fatal(err)
		}
		stop()
		return
	}
	stop()
	canceler, stopCanceler := b.newManager(nil)
	defer stopCanceler()
	if err := canceler.Cancel(context.Background(), version, "operator"); err != nil {
		t.Fatal(err)
	}
}
