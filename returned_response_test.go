package fsm

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// TestNextTransitionGetsTheReturnedResponse: what the interceptors of a transition return is recorded, and the next
// transition gets that and not what the handler answered. It gets the same once the run is resumed by another
// manager, from the record.
func TestNextTransitionGetsTheReturnedResponse(t *testing.T) {
	type next = func() (AnyResponse, error)
	var tries atomic.Int32
	rejectsOnce := func(next next) (AnyResponse, error) {
		if _, err := next(); err != nil {
			return nil, err
		}
		if tries.Add(1) == 1 {
			return nil, errors.New("rejected")
		}
		return nil, nil
	}
	for _, tc := range []struct {
		name, want  string
		interceptor func(next) (AnyResponse, error)
		opts        []Option[orderReq, orderResp]
	}{
		{name: "the handler's", want: "the handler's", interceptor: func(next next) (AnyResponse, error) { return next() }},
		{name: "its own", want: "the interceptor's", interceptor: func(next next) (AnyResponse, error) {
			_, err := next()
			return NewResponse(&orderResp{Status: "the interceptor's"}), err
		}},
		{name: "one with no message", want: "", interceptor: func(next next) (AnyResponse, error) {
			_, err := next()
			return NewResponse[orderResp](nil), err
		}},
		{name: "none", want: "the first transition's", interceptor: func(next next) (AnyResponse, error) {
			_, err := next()
			return nil, err
		}},
		{name: "an error, and none when retried", want: "the first transition's", interceptor: rejectsOnce},
		{name: "an error, and the repetition is over", want: "the first transition's", interceptor: rejectsOnce,
			opts: []Option[orderReq, orderResp]{RepeatWhile(func(context.Context, *Request[orderReq, orderResp]) (Repeat, error) {
				if tries.Load() == 0 {
					return RepeatAgain(), nil
				}
				return RepeatDone(), nil
			})}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runBackends(t, func(t *testing.T, b *backend) {
				tries.Store(0)
				found, blocks := make(chan string, 1), true
				open := func(m *Manager) (Start[orderReq, orderResp], Resume) {
					start, resume, err := m.Register[orderReq, orderResp]("returned").
						Start("first", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
							return NewResponse(&orderResp{Status: "the first transition's"}), nil
						}).
						To("second", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
							return NewResponse(&orderResp{Status: "the handler's"}), nil
						}, append(tc.opts, WithInterceptors[orderReq, orderResp](func(next TransitionFunc) TransitionFunc {
							return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
								return tc.interceptor(func() (AnyResponse, error) { return next(ctx, req) })
							}
						}))...).
						To("third", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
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
				if got := within(t, found, 10*time.Second, "the third transition"); got != tc.want {
					t.Errorf("before the restart it has %s, want %s", got, tc.want)
				}
				stop()

				blocks = false
				m, _ = b.newManager(nil)
				_, resume := open(m)
				if err := resume(context.Background()); err != nil {
					t.Fatal(err)
				}
				if got := within(t, found, 20*time.Second, "the third transition, resumed"); got != tc.want {
					t.Errorf("after the restart it has %s, want %s", got, tc.want)
				}
				if err := waitFor(m, version); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

// TestWThatAHandlerSetStays: a handler puts a W into the request itself and returns none. That is not recorded, and
// it is in the request for the next transition as it always was, an earlier attempt's answer or not.
func TestWThatAHandlerSetStays(t *testing.T) {
	own := &orderResp{}
	step := newTransition("work", func(_ context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
		req.W.Msg = own
		return nil, nil
	}, TransitionConfig[orderReq, orderResp]{interceptors: []TransitionInterceptorFunc{func(next TransitionFunc) TransitionFunc {
		return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
			resp, err := next(ctx, req)
			if req.(*Request[orderReq, orderResp]).W.Msg != own {
				t.Error("the interceptor does not find it")
			}
			return resp, err
		}
	}}})
	req := NewRequest(&orderReq{}, &orderResp{})
	if _, err := step.impl(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if req.W.Msg != own {
		t.Error("it is gone")
	}
}

// TestHaltedTransitionLeavesItsW: a transition that failed for good leaves W as its handler answered, for the
// finalizers, though the interceptor returned none.
func TestHaltedTransitionLeavesItsW(t *testing.T) {
	answer, boom := &orderResp{}, errors.New("boom")
	step := newTransition("work", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
		return NewResponse(answer), nil
	}, TransitionConfig[orderReq, orderResp]{interceptors: []TransitionInterceptorFunc{func(next TransitionFunc) TransitionFunc {
		return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
			_, _ = next(ctx, req)
			return nil, boom
		}
	}}})
	req := NewRequest(&orderReq{}, &orderResp{})
	if _, err := step.impl(context.Background(), req); err != boom {
		t.Fatal(err)
	}
	if req.W.Msg != answer {
		t.Error("it is gone")
	}
}
