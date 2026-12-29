package fsm

import (
	"context"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestHandlersAnswerAtOnce(t *testing.T) {
	var ready sync.WaitGroup
	ready.Add(2)
	_, err := intercepted(context.Background(), func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
		ready.Done()
		ready.Wait()
		return NewResponse(&orderResp{}), nil
	}, func(next TransitionFunc) TransitionFunc {
		return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
			var wg sync.WaitGroup
			for range 2 {
				wg.Go(func() {
					if _, err := next(ctx, req); err != nil {
						t.Error(err)
					}
				})
			}
			wg.Wait()
			return nil, nil
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

// TestReturnedResponseStands: two handlers of one attempt answer and return in either order. W is the response that
// the chain returns, for the run and in the request of an interceptor further out, and Msg is as the last call of
// next to return left it.
func TestReturnedResponseStands(t *testing.T) {
	type R = Request[orderReq, orderResp]
	msgs := []*orderReq{{Name: "first"}, {Name: "second"}}
	answers := []*Response[orderResp]{NewResponse(&orderResp{Status: "first"}), NewResponse(&orderResp{Status: "second"})}
	own := NewResponse(&orderResp{Status: "the interceptor's"})
	for name, returned := range map[string]*Response[orderResp]{
		"the first": answers[0], "the second": answers[1], "another": own, "none": nil,
	} {
		for _, order := range [][]int{{0, 1}, {1, 0}} {
			t.Run(fmt.Sprintf("%s/%v", name, order), func(t *testing.T) {
				last := order[1]
				want := returned
				if want == nil {
					want = answers[last] // as the request has it
				}
				check := func(whose string, req *R) {
					t.Helper()
					if req.W.Msg != want.Msg || req.Msg != msgs[last] {
						t.Errorf("%s has %v and %v, want %v and %v", whose, req.W.Msg, req.Msg, want.Msg, msgs[last])
					}
				}
				entered, goOn := make(chan struct{}, 2), []chan struct{}{make(chan struct{}), make(chan struct{})}
				var calls atomic.Int32
				step := newTransition("work", func(_ context.Context, req *R) (*Response[orderResp], error) {
					n := calls.Add(1) - 1
					entered <- struct{}{}
					<-goOn[n]
					req.Msg = msgs[n]
					return answers[n], nil
				}, TransitionConfig[orderReq, orderResp]{interceptors: callers([]TransitionInterceptorFunc{
					func(next TransitionFunc) TransitionFunc {
						return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
							resp, err := next(ctx, req)
							check("an interceptor further out", req.(*R))
							return resp, err
						}
					},
					func(next TransitionFunc) TransitionFunc {
						return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
							done := []chan struct{}{make(chan struct{}), make(chan struct{})}
							for n := range 2 {
								go func() {
									defer close(done[n])
									_, _ = next(ctx, req)
								}()
								<-entered
							}
							for _, n := range order {
								close(goOn[n])
								<-done[n]
							}
							if returned == nil {
								return nil, nil
							}
							return returned, nil
						}
					},
				})})
				req := NewRequest(&orderReq{}, &orderResp{})
				if _, err := step.impl(context.Background(), req); err != nil {
					t.Fatal(err)
				}
				check("the run", req)
			})
		}
	}
}

// TestHandlersReplaceMsgAtOnce: which of their messages stands is not defined, but it is one of them, and they do
// not race.
func TestHandlersReplaceMsgAtOnce(t *testing.T) {
	for range 50 {
		const callers = 8
		msgs := make([]*orderReq, callers)
		for i := range msgs {
			msgs[i] = &orderReq{}
		}
		var calls atomic.Int32
		var ready sync.WaitGroup
		ready.Add(callers)
		step := newTransition("work", func(_ context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			ready.Done()
			ready.Wait()
			req.Msg = msgs[calls.Add(1)-1]
			return NewResponse(&orderResp{}), nil
		}, TransitionConfig[orderReq, orderResp]{interceptors: callersOf(func(next TransitionFunc) TransitionFunc {
			return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
				var wg sync.WaitGroup
				for range callers {
					wg.Go(func() { _, _ = next(ctx, req) })
				}
				wg.Wait()
				return nil, nil
			}
		})})
		req := NewRequest(&orderReq{}, &orderResp{})
		if _, err := step.impl(context.Background(), req); err != nil {
			t.Fatal(err)
		}
		if !slices.Contains(msgs, req.Msg) {
			t.Fatal("the run has a message that no handler set")
		}
	}
}

// TestRequestIsReadWhileNextRuns: a goroutine of an interceptor's reports on the request while the handler runs, and
// that leaves the request as it is. For the race detector.
func TestRequestIsReadWhileNextRuns(t *testing.T) {
	stop, done, reads := make(chan struct{}), make(chan struct{}), make(chan struct{}, 1)
	_, err := intercepted(context.Background(), func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
		<-reads
		return nil, nil
	}, func(next TransitionFunc) TransitionFunc {
		return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
			go func() {
				defer close(done)
				for {
					_, _ = req.Any(), req.(*Request[orderReq, orderResp]).W
					select {
					case <-stop:
						return
					case reads <- struct{}{}:
					default:
					}
				}
			}()
			resp, err := next(ctx, req)
			close(stop)
			<-done
			return resp, err
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

func callersOf(interceptors ...TransitionInterceptorFunc) []TransitionInterceptorFunc {
	return callers(interceptors)
}

// TestNextTransitionGetsTheReturnedResponse: an interceptor returns a response of its own. The next transition has
// that one, and has it again once the run is resumed by another manager, from the record.
func TestNextTransitionGetsTheReturnedResponse(t *testing.T) {
	runBackends(t, func(t *testing.T, b *backend) {
		found, blocks := make(chan string, 1), true
		open := func(m *Manager) (Start[orderReq, orderResp], Resume) {
			start, resume, err := m.Register[orderReq, orderResp]("returned").
				Start("first", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
					return NewResponse(&orderResp{Status: "the handler's"}), nil
				}, WithInterceptors[orderReq, orderResp](func(next TransitionFunc) TransitionFunc {
					return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
						if _, err := next(ctx, req); err != nil {
							return nil, err
						}
						return NewResponse(&orderResp{Status: "the interceptor's"}), nil
					}
				})).
				To("second", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
					found <- req.W.Msg.Status
					if blocks {
						<-ctx.Done()
						return nil, ctx.Err()
					}
					return nil, nil
				}).End("done").Build(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			return start, resume
		}
		m, stop := b.newManager(nil)
		start, _ := open(m)
		version, err := start(context.Background(), "order-1", NewRequest(&orderReq{}, &orderResp{}))
		if err != nil {
			t.Fatal(err)
		}
		if got := within(t, found, 5*time.Second, "the second transition"); got != "the interceptor's" {
			t.Errorf("before the restart it has %s", got)
		}
		stop()

		blocks = false
		m, _ = b.newManager(nil)
		_, resume := open(m)
		if err := resume(context.Background()); err != nil {
			t.Fatal(err)
		}
		if got := within(t, found, 20*time.Second, "the second transition, resumed"); got != "the interceptor's" {
			t.Errorf("after the restart it has %s", got)
		}
		if err := waitFor(m, version); err != nil {
			t.Fatal(err)
		}
	})
}

// living counts the values given to it that are not collected yet.
type living struct{ count atomic.Int64 }

func track[T any](l *living, p *T) {
	l.count.Add(1)
	runtime.AddCleanup(p, func(l *living) { l.count.Add(-1) }, l)
}

// left collects until at most want of them live, and says how many do.
func (l *living) left(want int64) int64 {
	for range 200 {
		runtime.GC()
		if l.count.Load() <= want {
			break
		}
		time.Sleep(time.Millisecond)
	}
	return l.count.Load()
}

// TestPollingHoldsNoCalls: an interceptor calls next 5000 times in one attempt. While it still runs, no message,
// context or response of a call that has returned is held, but for what the request has of the last.
func TestPollingHoldsNoCalls(t *testing.T) {
	const polls = 5000
	for _, whose := range []string{"the given request", "its own request"} {
		for _, answers := range []string{"one response", "new responses"} {
			t.Run(whose+"/"+answers, func(t *testing.T) {
				var msgs, marks, resps living
				shared := NewResponse(&orderResp{})
				if _, err := intercepted(context.Background(), func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
					req.Msg = &orderReq{Name: "polled"}
					track(&msgs, req.Msg)
					track(&marks, markOf(ctx))
					if answers == "one response" {
						return shared, nil
					}
					resp := NewResponse(&orderResp{Status: "polled"})
					track(&resps, resp.Msg)
					return resp, nil
				}, func(next TransitionFunc) TransitionFunc {
					return func(ctx context.Context, req AnyRequest) (resp AnyResponse, err error) {
						if whose == "its own request" {
							req = MockRequest(NewRequest(&orderReq{}, &orderResp{}), req.Log(), req.Run())
						}
						for range polls {
							of, done := context.WithTimeout(ctx, time.Hour)
							resp, err = next(of, req)
							done()
							if err != nil {
								return nil, err
							}
						}
						// The last message and response are the request's.
						for what, l := range map[string]*living{"messages": &msgs, "contexts": &marks, "responses": &resps} {
							if left := l.left(1); left > 1 {
								t.Errorf("%d %s of %d calls are held", left, what, polls)
							}
						}
						runtime.KeepAlive(req)
						return resp, nil
					}
				}); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

// TestAttemptsAreLetGo: a run is tried 1000 times under one context, and holds nothing of the attempts that have
// returned. An interceptor that keeps the context of one holds that one alone.
func TestAttemptsAreLetGo(t *testing.T) {
	const tries = 1000
	var attempts, marks living
	var kept context.Context
	step := newTransition("work", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
		return nil, errOdd
	}, TransitionConfig[orderReq, orderResp]{interceptors: callersOf(func(next TransitionFunc) TransitionFunc {
		return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
			track(&attempts, req.issuedFor())
			track(&marks, markOf(ctx))
			if kept == nil {
				kept = ctx
			}
			return next(ctx, req)
		}
	})})
	run, stop := context.WithCancel(context.Background())
	defer stop()
	req := NewRequest(&orderReq{}, &orderResp{})
	for range tries {
		if _, err := step.impl(run, req); err != errOdd {
			t.Fatal(err)
		}
	}
	for what, l := range map[string]*living{"attempts": &attempts, "marks": &marks} {
		if left := l.left(1); left != 1 {
			t.Errorf("%d %s of %d are held, want the one that is kept", left, what, tries)
		}
	}
	runtime.KeepAlive(kept)
	runtime.KeepAlive(req)
}
