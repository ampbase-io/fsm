package fsm

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// givesRequest is an interceptor that calls next with what of makes of its request, and its own context.
func givesRequest(of func(AnyRequest) AnyRequest) TransitionInterceptorFunc {
	return func(next TransitionFunc) TransitionFunc {
		return func(ctx context.Context, req AnyRequest) (AnyResponse, error) { return next(ctx, of(req)) }
	}
}

// What an interceptor can make of the request and of the context that it gives next.
var (
	givenRequests = map[string]func(AnyRequest) AnyRequest{
		"kept": func(req AnyRequest) AnyRequest { return req },
		"MockRequest": func(req AnyRequest) AnyRequest {
			return MockRequest(NewRequest(&orderReq{}, &orderResp{}), req.Log(), req.Run())
		},
		"NewRequest": func(AnyRequest) AnyRequest { return NewRequest(&orderReq{}, &orderResp{}) },
	}
	givenContexts = map[string]func(context.Context) (context.Context, func()){
		"kept":          func(ctx context.Context) (context.Context, func()) { return ctx, func() {} },
		"derived":       func(ctx context.Context) (context.Context, func()) { return context.WithTimeout(ctx, time.Hour) },
		"WithoutCancel": func(ctx context.Context) (context.Context, func()) { return context.WithoutCancel(ctx), func() {} },
		"Background":    func(context.Context) (context.Context, func()) { return context.Background(), func() {} },
		"valueless": func(ctx context.Context) (context.Context, func()) {
			return valuesOf{ctx, context.Background()}, func() {}
		},
	}
)

// both is an interceptor that changes the request and the context in one call of next.
func both(request func(AnyRequest) AnyRequest, ctx func(context.Context) (context.Context, func())) TransitionInterceptorFunc {
	return func(next TransitionFunc) TransitionFunc {
		return func(own context.Context, req AnyRequest) (AnyResponse, error) {
			given, done := ctx(own)
			defer done()
			return next(given, request(req))
		}
	}
}

// ways are the ways to share the two changes among interceptors.
var ways = map[string]func(func(AnyRequest) AnyRequest, func(context.Context) (context.Context, func())) []TransitionInterceptorFunc{
	"one": func(r func(AnyRequest) AnyRequest, c func(context.Context) (context.Context, func())) []TransitionInterceptorFunc {
		return []TransitionInterceptorFunc{both(r, c)}
	},
	"request, then context": func(r func(AnyRequest) AnyRequest, c func(context.Context) (context.Context, func())) []TransitionInterceptorFunc {
		return []TransitionInterceptorFunc{givesRequest(r), passes(c)}
	},
	"context, then request": func(r func(AnyRequest) AnyRequest, c func(context.Context) (context.Context, func())) []TransitionInterceptorFunc {
		return []TransitionInterceptorFunc{passes(c), givesRequest(r)}
	},
	"nested twice": func(r func(AnyRequest) AnyRequest, c func(context.Context) (context.Context, func())) []TransitionInterceptorFunc {
		return []TransitionInterceptorFunc{givesRequest(r), passes(c), givesRequest(r), passes(c)}
	},
}

// nextCall says what to expect of what interceptors make of the request and of the context.
type nextCall struct {
	// named is whether next is told which attempt it is called for: not if one call replaces the request and gives
	// a context without the attempt's values.
	named bool

	// causeless is whether the handler may be told of the end and not of its cause: under a context of a type that
	// hides what it is made of, if that is one that another interceptor changed before.
	causeless bool
}

// eachCall runs test for each way to change the request and the context.
func eachCall(t *testing.T, test func(t *testing.T, call nextCall, with ...TransitionInterceptorFunc)) {
	for way, share := range ways {
		for r, request := range givenRequests {
			for c, ctx := range givenContexts {
				named := way != "one" || r == "kept" || (c != "Background" && c != "valueless")
				call := nextCall{named: named, causeless: way == "nested twice" && c == "valueless"}
				t.Run(fmt.Sprintf("%s/%s/%s", way, r, c), func(t *testing.T) { test(t, call, share(request, ctx)...) })
			}
		}
	}
}

// namesNoAttempt reports whether err is what next says to a call that is for no attempt it could be.
func namesNoAttempt(err error) bool {
	return errors.Is(err, errNoAttempt) || errors.Is(err, errOtherTransition)
}

// mustHalt fails the test unless err halts the run for such a call, and is not taken for a cancel.
func mustHalt(t *testing.T, err error) {
	t.Helper()
	if _, halts := errors.AsType[*UnrecoverableError](err); !halts || errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want one that halts the run and is no cancel", err)
	}
}

// onGoroutines runs test with a call that is made at once, and with one made from another goroutine.
func onGoroutines(t *testing.T, test func(t *testing.T, call func(func()))) {
	t.Run("same goroutine", func(t *testing.T) { test(t, func(f func()) { f() }) })
	t.Run("another", func(t *testing.T) {
		test(t, func(f func()) {
			done := make(chan struct{})
			go func() { defer close(done); f() }()
			<-done
		})
	})
}

// from is an interceptor that makes its call of next by call.
func from(call func(func())) TransitionInterceptorFunc {
	return func(next TransitionFunc) TransitionFunc {
		return func(ctx context.Context, req AnyRequest) (resp AnyResponse, err error) {
			call(func() { resp, err = next(ctx, req) })
			return resp, err
		}
	}
}

// TestHandlerHearsOfItsAttemptsEnd: whatever interceptors make of the request and of the context, a handler that
// begins hears of its run's cancel, and one whose run is canceled before does not begin.
func TestHandlerHearsOfItsAttemptsEnd(t *testing.T) {
	eachCall(t, func(t *testing.T, expect nextCall, with ...TransitionInterceptorFunc) {
		named := expect.named
		onGoroutines(t, func(t *testing.T, call func(func())) {
			with := append([]TransitionInterceptorFunc{from(call)}, with...)
			step, cancel := canceledRun(context.Background())
			began := false
			_, err := intercepted(step, func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
				began = true
				cancel()
				within(t, ctx.Done(), 5*time.Second, "the handler to hear")
				if !expect.causeless {
					mustCancelError(t, context.Cause(ctx), "operator", "the cause")
				}
				return nil, nil
			}, with...)
			if !named {
				mustHalt(t, err)
			}
			if began != named {
				t.Errorf("the handler began: %v, want %v (err=%v)", began, named, err)
			}

			step, cancel = canceledRun(context.Background())
			first := func(next TransitionFunc) TransitionFunc {
				return func(ctx context.Context, req AnyRequest) (AnyResponse, error) { cancel(); return next(ctx, req) }
			}
			last := append(append([]TransitionInterceptorFunc{}, with[:len(with)-1]...), func(next TransitionFunc) TransitionFunc {
				inner := with[len(with)-1](next)
				return func(ctx context.Context, req AnyRequest) (AnyResponse, error) { cancel(); return inner(ctx, req) }
			})
			for _, chain := range [][]TransitionInterceptorFunc{append([]TransitionInterceptorFunc{first}, with...), last} {
				_, err = intercepted(step, func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
					t.Error("the handler began after the cancel")
					return nil, nil
				}, chain...)
				if err != context.Canceled {
					t.Errorf("err = %v after the cancel, however next was called", err)
				}
			}
		})
	})
}

// TestLateNextBeginsNothing: next is called once its attempt has returned, with each request and context that can be
// made of that attempt's: while the run is at a later attempt, and while a later run has the same request. It
// begins nothing, neither for its own attempt nor for the other.
func TestLateNextBeginsNothing(t *testing.T) {
	late := func(t *testing.T, laterRun, named bool, request func(AnyRequest) AnyRequest, ctx func(context.Context) (context.Context, func()), call func(func())) {
		var saved func() error
		ran := 0
		step := newTransition("work", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			ran++
			return nil, nil
		}, TransitionConfig[orderReq, orderResp]{interceptors: callers([]TransitionInterceptorFunc{func(next TransitionFunc) TransitionFunc {
			return func(own context.Context, req AnyRequest) (AnyResponse, error) {
				if saved == nil {
					given, done := ctx(own)
					t.Cleanup(done)
					saved = func() error { _, err := next(given, request(req)); return err }
					return nil, nil
				}
				call(func() {
					switch err := saved(); {
					case !named && !namesNoAttempt(err):
						t.Errorf("the late next that names no attempt = %v", err)
					case !named:
					case !errors.Is(err, context.Canceled):
						t.Errorf("the late next = %v", err)
					}
				})
				if ran != 0 {
					t.Error("the late next ran the handler")
				}
				return next(own, req)
			}
		}})})
		req := NewRequest(&orderReq{}, &orderResp{})
		req.withLogger(slog.New(slog.DiscardHandler))
		run, cancel := canceledRun(context.Background())
		if _, err := step.impl(run, req); err != nil {
			t.Fatal(err)
		}
		if laterRun {
			cancel()
			run, _ = canceledRun(context.Background())
		}
		if _, err := step.impl(run, req); err != nil || ran != 1 {
			t.Errorf("the attempt that is not late: %v, and the handler ran %d times", err, ran)
		}
	}
	for _, laterRun := range []bool{false, true} {
		for r, request := range givenRequests {
			for c, ctx := range givenContexts {
				t.Run(fmt.Sprintf("later run=%t/%s/%s", laterRun, r, c), func(t *testing.T) {
					onGoroutines(t, func(t *testing.T, call func(func())) {
						late(t, laterRun, r == "kept" || (c != "Background" && c != "valueless"), request, ctx, call)
					})
				})
			}
		}
	}
}

// TestAttemptReturnsWhileNextAsks: an interceptor gives up on a call of next as that asks the context it was given,
// at each time that it does. The handler does not begin once the attempt has returned.
func TestAttemptReturnsWhileNextAsks(t *testing.T) {
	for at := int32(1); ; at++ {
		var asked atomic.Int32
		var returned atomic.Bool
		asks, goOn, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
		began := make(chan bool, 1)
		_, _ = intercepted(context.Background(), func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			began <- returned.Load()
			return nil, nil
		}, func(next TransitionFunc) TransitionFunc {
			return func(_ context.Context, req AnyRequest) (AnyResponse, error) {
				go func() {
					defer close(done)
					_, _ = next(slowContext{context.Background(), func() {
						if asked.Add(1) == at {
							close(asks)
							<-goOn
						}
					}}, req)
				}()
				select {
				case <-asks:
				case <-done:
				}
				return nil, nil
			}
		})
		returned.Store(true)
		close(goOn)
		<-done
		select {
		case late := <-began:
			if !late {
				return // it was asked less often than that before the handler began
			}
			t.Errorf("the attempt returned as the given context was asked for the %d. time, and the handler began", at)
		default:
		}
	}
}

// TestRequestOfAnEarlierTransition: a request that an interceptor kept from an earlier transition is one of an
// attempt that is over, like any other. The run is not halted for it.
func TestRequestOfAnEarlierTransition(t *testing.T) {
	m, _ := newBoltBackend(t).newManager(nil)
	var first AnyRequest
	kept := false
	tries := make(chan struct{}, 10)
	start, _, err := m.Register[orderReq, orderResp]("keeps-one").
		Start("first", noStep).To("work", noStep).
		End("done", InterceptAll[orderReq, orderResp](func(next TransitionFunc) TransitionFunc {
			return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
				if first == nil {
					first = req
					return next(ctx, req)
				}
				kept = true
				_, err := next(ctx, first)
				if !errors.Is(err, errAttemptOver) {
					t.Errorf("next = %v", err)
				}
				tries <- struct{}{}
				return nil, err
			}
		}, func(next TransitionFunc) TransitionFunc {
			return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
				if kept {
					t.Error("an interceptor further in began with it")
				}
				return next(ctx, req)
			}
		})).Build(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	run := mustStart(t, context.Background(), start)
	within(t, tries, 5*time.Second, "an attempt")
	within(t, tries, 5*time.Second, "another")
	if err := m.Cancel(context.Background(), run.StartVersion, "operator"); err != nil {
		t.Fatal(err)
	}
	mustCancelError(t, waitFor(m, run.StartVersion), "operator", "Wait")
}

// TestLateNextIsNotTheOthers: a late call is given what belongs to the attempt that runs now, or the next of
// another transition what belongs to this one.
func TestLateNextIsNotTheOthers(t *testing.T) {
	var saved AnyRequest
	var savedNext TransitionFunc
	body := func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
		t.Error("the handler began")
		return nil, nil
	}
	calls := func(call func(ctx context.Context, req AnyRequest, next TransitionFunc) error) error {
		_, err := intercepted(context.Background(), body, func(next TransitionFunc) TransitionFunc {
			return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
				return nil, call(ctx, req, next)
			}
		})
		return err
	}
	_ = calls(func(_ context.Context, req AnyRequest, next TransitionFunc) error {
		saved, savedNext = req, next
		return nil
	})
	if err := calls(func(ctx context.Context, _ AnyRequest, next TransitionFunc) error {
		_, err := next(ctx, saved) // an attempt's request kept for the next one
		return err
	}); !errors.Is(err, errOtherTransition) && !errors.Is(err, errAttemptOver) {
		t.Errorf("err = %v", err)
	}
	mustHalt(t, calls(func(ctx context.Context, req AnyRequest, _ TransitionFunc) error {
		_, err := savedNext(ctx, req)
		return err
	}))
}

// wrappedRequest is an interceptor's own type around a request.
type wrappedRequest struct{ AnyRequest }

// TestWrappedRequest: an interceptor wraps the request for one further in, which takes it out again.
func TestWrappedRequest(t *testing.T) {
	unwraps := both(func(req AnyRequest) AnyRequest { return req.(wrappedRequest).AnyRequest }, givenContexts["Background"])
	for name, tc := range map[string]struct {
		of    func(AnyRequest) AnyRequest
		named bool
	}{
		"its own request": {givenRequests["kept"], true},
		"another":         {givenRequests["MockRequest"], false}, // which only the context said, and that is gone too
	} {
		began := false
		_, err := intercepted(context.Background(), func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			began = true
			return nil, nil
		}, givesRequest(func(req AnyRequest) AnyRequest { return wrappedRequest{tc.of(req)} }), unwraps)
		if began != tc.named {
			t.Errorf("%s: the handler began: %v (err=%v)", name, began, err)
		}
		if !tc.named {
			mustHalt(t, err)
		}
	}
	for name, req := range map[string]AnyRequest{"nil": nil, "a nil request": (*Request[orderReq, orderResp])(nil)} {
		if _, err := intercepted(context.Background(), noStep, givesRequest(func(AnyRequest) AnyRequest { return req })); name == "nil" && err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

// TestRequestKeepsWhatAnAttemptLeft: each attempt has a request of its own, and what the handler and interceptors
// did to it is in the run's: for the next transition, and for the caller of Start. One an interceptor made gets
// the handler's response as it always has.
func TestRequestKeepsWhatAnAttemptLeft(t *testing.T) {
	runBackends(t, func(t *testing.T, b *backend) {
		m, _ := b.newManager(nil)
		type R = Request[orderReq, orderResp]
		first, second, replaced := &orderReq{}, &orderReq{}, &orderReq{}
		left, answer, inner := &orderResp{}, &orderResp{}, &orderResp{}
		start, _, err := m.Register[orderReq, orderResp]("keeps").
			Start("first", func(_ context.Context, req *R) (*Response[orderResp], error) {
				if req.Msg != first {
					t.Error("the first transition has another message than Start")
				}
				req.Msg = second
				return NewResponse(left), nil
			}).
			To("work", func(_ context.Context, req *R) (*Response[orderResp], error) {
				if req.Msg != second || req.W.Msg != left {
					t.Error("the second transition does not find what the first one left")
				}
				return NewResponse(answer), nil
			}).
			To("replaced", func(_ context.Context, req *R) (*Response[orderResp], error) {
				if req.Msg != replaced {
					t.Error("the handler does not have the interceptor's message")
				}
				return NewResponse(inner), nil
			}, WithInterceptors[orderReq, orderResp](func(next TransitionFunc) TransitionFunc {
				return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
					own := NewRequest(replaced, &orderResp{})
					resp, err := next(ctx, own)
					if own.W.Msg != inner {
						t.Error("the interceptor's own request does not have the response")
					}
					if req.(*R).Msg != second {
						t.Error("the request that was not handed on has changed")
					}
					return resp, err
				}
			})).
			End("done", InterceptAll[orderReq, orderResp](hands(func(ctx context.Context) context.Context { return ctx }))).
			Build(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		request := NewRequest(first, &orderResp{})
		version, err := start(context.Background(), "order-1", request)
		if err != nil {
			t.Fatal(err)
		}
		if err := waitFor(m, version); err != nil {
			t.Fatal(err)
		}
		if request.Msg != second || request.W.Msg != answer {
			t.Errorf("Start's request does not have what the run left in it")
		}
	})
}

// TestAbandonedHandlerLeavesTheRequestAlone: an interceptor gives up on a handler, which returns when the run is at
// its next attempt. For the race detector: it writes to no request but its own.
func TestAbandonedHandlerLeavesTheRequestAlone(t *testing.T) {
	m, _ := newBoltBackend(t).newManager(nil)
	var tries atomic.Int32
	goOn, returned := make(chan struct{}), make(chan struct{})
	want := &orderResp{}
	start, _, err := m.Register[orderReq, orderResp]("abandoned").
		Start("work", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			if tries.Add(1) == 1 {
				<-goOn
				return NewResponse(&orderResp{}), nil
			}
			return NewResponse(want), nil
		}, WithInterceptors[orderReq, orderResp](func(next TransitionFunc) TransitionFunc {
			return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
				if tries.Load() != 0 {
					close(goOn)
					return next(ctx, req)
				}
				began := make(chan struct{})
				go func() {
					defer close(returned)
					_, _ = next(ctx, req)
				}()
				go func() {
					for tries.Load() == 0 {
						time.Sleep(time.Millisecond)
					}
					close(began)
				}()
				<-began
				return nil, errors.New("gave up")
			}
		})).End("done").Build(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	request := NewRequest(&orderReq{}, &orderResp{})
	version, err := start(context.Background(), "order-1", request)
	if err != nil {
		t.Fatal(err)
	}
	if err := waitFor(m, version); err != nil {
		t.Fatal(err)
	}
	within(t, returned, 5*time.Second, "the abandoned handler")
	if request.W.Msg != want {
		t.Error("the request has the response of the attempt that was given up")
	}
}

// TestStaleAttemptIsTriedAgain: an attempt that gets what next said to a late call fails like any other, whether an
// earlier attempt's goroutine left it or the interceptor calls with a context or a request that it kept. The run is
// not halted for it, the error says what it is, and an operator's cancel is still the outcome.
func TestStaleAttemptIsTriedAgain(t *testing.T) {
	for _, keeps := range []string{"error", "context", "request"} {
		t.Run(keeps, func(t *testing.T) {
			runBackends(t, func(t *testing.T, b *backend) {
				m, _ := b.newManager(nil)
				var (
					tries atomic.Int32
					ctx1  context.Context
					req1  AnyRequest
					next1 TransitionFunc
				)
				ran, third := make(chan struct{}, 1), make(chan struct{})
				start, _, err := m.Register[orderReq, orderResp]("stale").
					Start("work", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
						ran <- struct{}{}
						return nil, nil
					}, WithInterceptors[orderReq, orderResp](func(next TransitionFunc) TransitionFunc {
						return func(ctx context.Context, req AnyRequest) (resp AnyResponse, err error) {
							n := tries.Add(1)
							if n == 1 {
								ctx1, req1, next1 = ctx, req, next
								return nil, errors.New("timed out")
							}
							switch {
							case keeps == "error" && n > 2:
								return next(ctx, req)
							case keeps == "context":
								resp, err = next1(ctx1, NewRequest(&orderReq{}, &orderResp{}))
							default:
								resp, err = next1(ctx1, req1)
							}
							if !errors.Is(err, errAttemptOver) {
								t.Errorf("next = %v", err)
							}
							if n == 3 {
								close(third)
							}
							return resp, err
						}
					})).End("done").Build(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				run := mustStart(t, context.Background(), start)
				if keeps == "error" {
					within(t, ran, 5*time.Second, "the handler")
					if err := waitFor(m, run.StartVersion); err != nil {
						t.Errorf("Wait = %v", err)
					}
					return
				}
				within(t, third, 5*time.Second, "the third attempt")
				if err := m.Cancel(context.Background(), run.StartVersion, "operator"); err != nil {
					t.Fatal(err)
				}
				mustCancelError(t, waitFor(m, run.StartVersion), "operator", "Wait")
				if len(ran) != 0 {
					t.Error("the handler ran for a stale call")
				}
			})
		})
	}
}

// TestCanceledRunIsNoMisuse: an interceptor calls next with neither its request nor its context's values once the
// run has ended. The run's end is the outcome: a cancel, and a stop halts nothing.
func TestCanceledRunIsNoMisuse(t *testing.T) {
	runBackends(t, func(t *testing.T, b *backend) {
		for _, shutdown := range []bool{false, true} {
			t.Run(fmt.Sprintf("shutdown=%t", shutdown), func(t *testing.T) {
				b := map[string]func(*testing.T) *backend{"bolt": newBoltBackend, "object": newObjectBackend}[b.name](t)
				m, stop := b.newManager(nil)
				entered := make(chan struct{}, 1)
				build := func(m *Manager, with ...TransitionInterceptorFunc) (Start[orderReq, orderResp], Resume) {
					start, resume, err := m.Register[orderReq, orderResp]("misused").
						Start("work", noStep, WithInterceptors[orderReq, orderResp](with...)).End("done").Build(context.Background())
					if err != nil {
						t.Fatal(err)
					}
					return start, resume
				}
				start, _ := build(m, func(next TransitionFunc) TransitionFunc {
					return func(ctx context.Context, _ AnyRequest) (AnyResponse, error) {
						entered <- struct{}{}
						<-ctx.Done()
						return next(context.Background(), NewRequest(&orderReq{}, &orderResp{}))
					}
				})
				run := mustStart(t, context.Background(), start)
				within(t, entered, 5*time.Second, "the interceptor")
				if !shutdown {
					if err := m.Cancel(context.Background(), run.StartVersion, "operator"); err != nil {
						t.Fatal(err)
					}
					mustCancelError(t, waitFor(m, run.StartVersion), "operator", "Wait")
					return
				}
				stop()
				m, _ = b.newManager(nil)
				_, resume := build(m)
				if err := resume(context.Background()); err != nil {
					t.Fatal(err)
				}
				if err := waitFor(m, run.StartVersion); err != nil {
					t.Errorf("the run that was stopped = %v once resumed", err)
				}
			})
		}
	})
}

// TestHedgedAnswerIsKept: an interceptor calls next twice with its request, and returns with one answer while the
// other handler runs. The next transition finds that answer.
func TestHedgedAnswerIsKept(t *testing.T) {
	m, _ := newBoltBackend(t).newManager(nil)
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	want := &orderResp{}
	var calls atomic.Int32
	start, _, err := m.Register[orderReq, orderResp]("hedged").
		Start("work", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			if calls.Add(1) == 1 {
				<-release
				return nil, nil
			}
			return NewResponse(want), nil
		}, WithInterceptors[orderReq, orderResp](func(next TransitionFunc) TransitionFunc {
			return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
				go func() { _, _ = next(ctx, req) }()
				for calls.Load() == 0 {
					time.Sleep(time.Millisecond)
				}
				return next(ctx, req)
			}
		})).
		To("next", func(_ context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			if req.W.Msg != want {
				t.Error("the next transition does not have the answer")
			}
			return nil, nil
		}).End("done").Build(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := waitFor(m, mustStart(t, context.Background(), start).StartVersion); err != nil {
		t.Error(err)
	}
}

// TestHedgeOfCopies: the same with a copy of the struct for each call, and the interceptor puts the answer into its
// own request.
func TestHedgeOfCopies(t *testing.T) {
	type R = Request[orderReq, orderResp]
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	msg, answer := &orderReq{}, &orderResp{}
	began := make(chan struct{})
	step := newTransition("work", func(_ context.Context, req *R) (*Response[orderResp], error) {
		close(began)
		<-release
		return nil, nil
	}, TransitionConfig[orderReq, orderResp]{interceptors: callers([]TransitionInterceptorFunc{func(next TransitionFunc) TransitionFunc {
		return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
			typed := req.(*R)
			own := *typed
			go func() { _, _ = next(ctx, &own) }()
			<-began
			typed.Msg, typed.W = msg, *NewResponse(answer)
			return nil, nil
		}
	}})})
	req := NewRequest(&orderReq{}, &orderResp{})
	if _, err := step.impl(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if req.Msg != msg || req.W.Msg != answer {
		t.Error("what the interceptor put into its request is gone")
	}
}

// TestCopiedRequest: an interceptor copies the struct, while another call of next has the same request. For the
// race detector.
func TestCopiedRequest(t *testing.T) {
	for range 100 {
		if _, err := intercepted(context.Background(), noStep, func(next TransitionFunc) TransitionFunc {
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
		}, givesRequest(func(req AnyRequest) AnyRequest {
			own := *req.(*Request[orderReq, orderResp])
			own.Msg = &orderReq{}
			return &own
		})); err != nil {
			t.Fatal(err)
		}
	}
}

// TestConcurrentCallsOfNext: an interceptor calls next several times at once in one attempt, with one request, and
// the handlers read and write all that a handler may of theirs, and answer. For the race detector: they have
// nothing in common that the library writes. Each finds the request as the interceptor gave it.
func TestConcurrentCallsOfNext(t *testing.T) {
	type R = Request[orderReq, orderResp]
	advance := NewSignal[orderReq]("advance")
	unwraps := givesRequest(func(req AnyRequest) AnyRequest {
		if w, ok := req.(wrappedRequest); ok {
			return w.AnyRequest
		}
		return req
	})
	wraps := func(of func(AnyRequest) AnyRequest) func(AnyRequest) AnyRequest {
		return func(req AnyRequest) AnyRequest { return wrappedRequest{of(req)} }
	}
	for name, of := range map[string]func(AnyRequest) AnyRequest{
		"its own":            givenRequests["kept"],
		"MockRequest":        givenRequests["MockRequest"],
		"NewRequest":         givenRequests["NewRequest"],
		"wrapped, its own":   wraps(givenRequests["kept"]),
		"wrapped, a new one": wraps(givenRequests["MockRequest"]),
		"nil":                func(AnyRequest) AnyRequest { return nil },
	} {
		for _, callers := range []int{2, 8} {
			t.Run(fmt.Sprintf("%s/%d", name, callers), func(t *testing.T) {
				msg, before := &orderReq{}, &orderResp{}
				var began, wrote sync.WaitGroup
				began.Add(callers)
				wrote.Add(callers)
				handler := func(ctx context.Context, req *R) (*Response[orderResp], error) {
					if req.Msg != msg || req.W.Msg != before {
						t.Error("a handler does not find the request as it was given")
					}
					began.Done()
					began.Wait()
					mine, answer := &orderReq{}, &orderResp{}
					req.Msg, req.W.Msg = mine, answer
					wrote.Done()
					wrote.Wait()
					if req.Msg != mine || req.W.Msg != answer {
						t.Error("a handler finds what another left")
					}
					_, _, _, _ = req.Run(), req.Log(), ctx.Err(), context.Cause(ctx)
					if req.mailbox() != nil {
						_ = advance.Take(req)
						select {
						case <-advance.Receive(req):
						default:
						}
					}
					_ = *req
					return NewResponse(&orderResp{}), nil
				}
				_, err := intercepted(context.Background(), handler, func(next TransitionFunc) TransitionFunc {
					return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
						MockSignals(req, advance)
						given := of(req)
						switch typed := given.(type) {
						case *R:
							typed.Msg, typed.W.Msg = msg, before
						case wrappedRequest:
							inner := typed.AnyRequest.(*R)
							inner.Msg, inner.W.Msg = msg, before
						}
						var wg sync.WaitGroup
						for range callers {
							wg.Go(func() {
								if _, err := next(ctx, given); (err != nil) != (given == nil) {
									t.Errorf("next = %v", err)
								}
							})
						}
						wg.Wait()
						return nil, nil
					}
				}, unwraps)
				if err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

// TestWhichAnswerStays: several handlers of one attempt answer, or fail, and return in either order. What stays, W
// and Msg alike, is what the call left whose response is returned, which is the one recorded; if none of theirs is,
// what the last call that did not fail left; and what the interceptor itself put there over both. That holds for
// the run and in the request of an interceptor further out.
func TestWhichAnswerStays(t *testing.T) {
	type R = Request[orderReq, orderResp]
	const first, second, neither = 0, 1, -1
	msgs := []*orderReq{{Name: "first"}, {Name: "second"}}
	answers := []*orderResp{{Status: "first"}, {Status: "second"}}
	own := &orderResp{Status: "the interceptor's"}
	for name, tc := range map[string]struct {
		returns, fails int
		sets           bool // the interceptor puts own into its request
		msg            *orderReq
		w              *orderResp
	}{
		"the first is returned":               {returns: first, fails: neither, msg: msgs[0], w: answers[0]},
		"the second is returned":              {returns: second, fails: neither, msg: msgs[1], w: answers[1]},
		"another response is returned":        {returns: neither, fails: neither, msg: msgs[1], w: answers[1]},
		"the second fails":                    {returns: first, fails: second, msg: msgs[0], w: answers[0]},
		"the second fails, another returned":  {returns: neither, fails: second, msg: msgs[0], w: answers[0]},
		"the first fails, another returned":   {returns: neither, fails: first, msg: msgs[1], w: answers[1]},
		"the interceptor has the last word":   {returns: second, fails: neither, sets: true, msg: msgs[1], w: own},
		"the interceptor's and the first one": {returns: first, fails: neither, sets: true, msg: msgs[0], w: own},
	} {
		for _, order := range [][]int{{first, second}, {second, first}} {
			t.Run(fmt.Sprintf("%s/%v", name, order), func(t *testing.T) {
				entered, goOn := make(chan struct{}, 2), []chan struct{}{make(chan struct{}), make(chan struct{})}
				var calls atomic.Int32
				check := func(whose string, req *R) {
					t.Helper()
					if req.Msg != tc.msg || req.W.Msg != tc.w {
						t.Errorf("%s has %v and %v, want %v and %v", whose, req.Msg, req.W.Msg, tc.msg, tc.w)
					}
				}
				step := newTransition("work", func(_ context.Context, req *R) (*Response[orderResp], error) {
					n := int(calls.Add(1)) - 1
					entered <- struct{}{}
					<-goOn[n]
					req.Msg = msgs[n]
					if n == tc.fails {
						return NewResponse(answers[n]), errOdd
					}
					return NewResponse(answers[n]), nil
				}, TransitionConfig[orderReq, orderResp]{interceptors: callers([]TransitionInterceptorFunc{
					func(next TransitionFunc) TransitionFunc {
						return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
							resp, err := next(ctx, req)
							check("the request of an interceptor further out", req.(*R))
							return resp, err
						}
					},
					func(next TransitionFunc) TransitionFunc {
						return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
							var got [2]AnyResponse
							var done [2]chan struct{}
							for n := range 2 {
								done[n] = make(chan struct{})
								go func() {
									defer close(done[n])
									got[n], _ = next(ctx, req)
								}()
								<-entered
							}
							for _, n := range order {
								close(goOn[n])
								<-done[n]
							}
							if tc.sets {
								req.(*R).W = *NewResponse(own)
							}
							if tc.returns == neither {
								return NewResponse(&orderResp{}), nil
							}
							return got[tc.returns], nil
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

// TestSequentialCallsOfNext: an interceptor calls next until it likes the answer. Each handler finds what the one
// before left, as it always has, and so does the next transition.
func TestSequentialCallsOfNext(t *testing.T) {
	type R = Request[orderReq, orderResp]
	var left []*orderResp
	step := newTransition("work", func(_ context.Context, req *R) (*Response[orderResp], error) {
		if n := len(left); n != 0 && req.W.Msg != left[n-1] {
			t.Errorf("call %d does not find the answer of the one before", n+1)
		}
		left = append(left, &orderResp{})
		return NewResponse(left[len(left)-1]), nil
	}, TransitionConfig[orderReq, orderResp]{interceptors: callers([]TransitionInterceptorFunc{func(next TransitionFunc) TransitionFunc {
		return func(ctx context.Context, req AnyRequest) (resp AnyResponse, err error) {
			for range 3 {
				resp, err = next(ctx, req)
				if req.(*R).W.Msg != left[len(left)-1] {
					t.Error("the interceptor does not find the answer in its request")
				}
			}
			return resp, err
		}
	}})})
	req := NewRequest(&orderReq{}, &orderResp{})
	if _, err := step.impl(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if req.W.Msg != left[2] {
		t.Error("the run does not go on with the last answer")
	}
}

// TestWhatCallsLeave: what is in the request after calls that one interceptor made in turn, or at once and returned
// in the order made, is Msg and W of one call and never a mix, whatever they returned.
func TestWhatCallsLeave(t *testing.T) {
	type R = Request[orderReq, orderResp]
	type call struct {
		msg    *orderReq // what the handler sets, if anything
		resp   *Response[orderResp]
		fails  bool
		panics bool
	}
	started, startedW := &orderReq{Name: "start"}, &orderResp{Status: "start"}
	m1, m2 := &orderReq{Name: "1"}, &orderReq{Name: "2"}
	r1, r2 := NewResponse(&orderResp{Status: "1"}), NewResponse(&orderResp{Status: "2"})
	other := NewResponse(&orderResp{Status: "merged"})
	for name, tc := range map[string]struct {
		calls   [2]call
		atOnce  bool
		returns *Response[orderResp]
		msg     *orderReq
		w       *orderResp
	}{
		"one response for both, the first failed": {calls: [2]call{{msg: m1, resp: r1, fails: true}, {msg: m2, resp: r1}}, returns: r1, msg: m2, w: r1.Msg},
		"one response for both":                   {calls: [2]call{{msg: m1, resp: r1}, {msg: m2, resp: r1}}, returns: r1, msg: m2, w: r1.Msg},
		"the last left Msg alone":                 {calls: [2]call{{msg: m1, resp: r1}, {resp: r2}}, atOnce: true, returns: other, msg: started, w: r2.Msg},
		"the last left Msg alone, in turn":        {calls: [2]call{{msg: m1, resp: r1}, {resp: r2}}, returns: other, msg: m1, w: r2.Msg},
		"the last has no answer, in turn":         {calls: [2]call{{msg: m1, resp: r1}, {msg: m2}}, returns: other, msg: m2, w: r1.Msg},
		"the last failed, the first set nothing":  {calls: [2]call{{resp: r1}, {msg: m2, resp: r2, fails: true}}, returns: other, msg: started, w: r1.Msg},
		"the last panicked":                       {calls: [2]call{{msg: m1, resp: r1}, {msg: m2, panics: true}}, returns: other, msg: m1, w: r1.Msg},
		"both failed":                             {calls: [2]call{{msg: m1, fails: true}, {msg: m2, fails: true}}, returns: other, msg: m2, w: startedW},
	} {
		t.Run(name, func(t *testing.T) {
			var calls atomic.Int32
			entered, goOn := make(chan struct{}, 2), []chan struct{}{make(chan struct{}), make(chan struct{})}
			step := newTransition("work", func(_ context.Context, req *R) (*Response[orderResp], error) {
				n := calls.Add(1) - 1
				entered <- struct{}{}
				<-goOn[n]
				c := tc.calls[n]
				if c.msg != nil {
					req.Msg = c.msg
				}
				if c.panics {
					panic("odd")
				}
				if c.fails {
					return c.resp, errOdd
				}
				return c.resp, nil
			}, TransitionConfig[orderReq, orderResp]{interceptors: callers([]TransitionInterceptorFunc{func(next TransitionFunc) TransitionFunc {
				return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
					var done [2]chan struct{}
					finish := func(n int) { close(goOn[n]); <-done[n] }
					for n := range 2 {
						done[n] = make(chan struct{})
						go func() {
							defer close(done[n])
							defer func() { _ = recover() }()
							_, _ = next(ctx, req)
						}()
						<-entered
						if !tc.atOnce {
							finish(n)
						}
					}
					if tc.atOnce {
						finish(0)
						finish(1)
					}
					return tc.returns, nil
				}
			}})})
			req := NewRequest(started, startedW)
			if _, err := step.impl(context.Background(), req); err != nil {
				t.Fatal(err)
			}
			if req.Msg != tc.msg || req.W.Msg != tc.w {
				t.Errorf("the run has %v and %v, want %v and %v", req.Msg, req.W.Msg, tc.msg, tc.w)
			}
		})
	}
}

// TestPollingKeepsNoResponses: an interceptor that calls next in a loop does not hold every response of the attempt.
func TestPollingKeepsNoResponses(t *testing.T) {
	const times = 200
	var freed atomic.Int32
	if _, err := intercepted(context.Background(), func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
		w := &orderResp{Status: "waiting"}
		runtime.AddCleanup(w, func(int) { freed.Add(1) }, 0)
		return NewResponse(w), nil
	}, func(next TransitionFunc) TransitionFunc {
		return func(ctx context.Context, req AnyRequest) (resp AnyResponse, err error) {
			for range times {
				if resp, err = next(ctx, req); err != nil {
					return nil, err
				}
			}
			for wait := time.Now().Add(10 * time.Second); freed.Load() < times/2 && time.Now().Before(wait); {
				runtime.GC()
				if resp, err = next(ctx, req); err != nil {
					return nil, err
				}
			}
			if freed.Load() < times/2 {
				t.Errorf("%d of %d responses let go while the attempt runs", freed.Load(), times)
			}
			return resp, nil
		}
	}); err != nil {
		t.Fatal(err)
	}
}

// TestRequestKeptAcrossAttempts: an interceptor has one request of its own for all attempts of a run, and a call of
// an attempt that it gave up on is still going at the next. For the race detector.
func TestRequestKeptAcrossAttempts(t *testing.T) {
	before, answer := &orderResp{}, &orderResp{}
	own := NewRequest(&orderReq{}, before)
	var tries atomic.Int32
	began, again, over := make(chan struct{}), make(chan struct{}), make(chan struct{})
	step := newTransition("work", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
		if tries.Load() == 1 {
			close(began)
			<-again
			return NewResponse(&orderResp{}), nil
		}
		close(again)
		<-over
		if own.W.Msg != before {
			t.Error("the call that was given up on answered in the request after its attempt")
		}
		return NewResponse(answer), nil
	}, TransitionConfig[orderReq, orderResp]{interceptors: callers([]TransitionInterceptorFunc{func(next TransitionFunc) TransitionFunc {
		return func(ctx context.Context, _ AnyRequest) (AnyResponse, error) {
			if tries.Add(1) == 1 {
				go func() {
					defer close(over)
					_, _ = next(ctx, own)
				}()
				<-began
				return nil, errOdd
			}
			return next(ctx, own)
		}
	}})})
	req := NewRequest(&orderReq{}, &orderResp{})
	if _, err := step.impl(context.Background(), req); !errors.Is(err, errOdd) {
		t.Fatal(err)
	}
	if _, err := step.impl(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if own.W.Msg != answer {
		t.Error("the answer of the attempt that succeeded is not in the interceptor's request")
	}
}

// TestCallsCountForOneAttempt: an attempt with fewer calls than the one before has its answer in a request that the
// interceptor kept.
func TestCallsCountForOneAttempt(t *testing.T) {
	own := NewRequest(&orderReq{}, &orderResp{})
	var last *orderResp
	step := newTransition("work", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
		last = &orderResp{}
		return NewResponse(last), nil
	}, TransitionConfig[orderReq, orderResp]{interceptors: callers([]TransitionInterceptorFunc{func(next TransitionFunc) TransitionFunc {
		calls := 3
		return func(ctx context.Context, _ AnyRequest) (resp AnyResponse, err error) {
			for range calls {
				resp, err = next(ctx, own)
			}
			calls--
			return resp, err
		}
	}})})
	req := NewRequest(&orderReq{}, &orderResp{})
	for try := range 3 {
		if _, err := step.impl(context.Background(), req); err != nil {
			t.Fatal(err)
		}
		if own.W.Msg != last {
			t.Errorf("attempt %d: the answer is not in the interceptor's request", try+1)
		}
	}
}

// TestAnswerReturnedWithAnError: an interceptor returns the response of one of its calls with an error, and one further
// out drops the error. The run goes on with what that call left.
func TestAnswerReturnedWithAnError(t *testing.T) {
	var answers []*orderResp
	step := newTransition("work", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
		answers = append(answers, &orderResp{})
		return NewResponse(answers[len(answers)-1]), nil
	}, TransitionConfig[orderReq, orderResp]{interceptors: callers([]TransitionInterceptorFunc{
		func(next TransitionFunc) TransitionFunc {
			return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
				resp, _ := next(ctx, req)
				return resp, nil
			}
		},
		func(next TransitionFunc) TransitionFunc {
			return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
				first, _ := next(ctx, req)
				_, _ = next(ctx, req)
				return first, errOdd
			}
		},
	})})
	req := NewRequest(&orderReq{}, &orderResp{})
	if _, err := step.impl(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if req.W.Msg != answers[0] {
		t.Error("the run does not go on with the answer returned")
	}
}

// TestCallsWithARequestOverlap: the same with calls that begin as others end. For the race detector.
func TestCallsWithARequestOverlap(t *testing.T) {
	for range 100 {
		if _, err := intercepted(context.Background(), func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			return NewResponse(&orderResp{}), nil
		}, func(next TransitionFunc) TransitionFunc {
			return func(ctx context.Context, _ AnyRequest) (AnyResponse, error) {
				own := NewRequest(&orderReq{}, &orderResp{})
				var wg sync.WaitGroup
				for range 8 {
					wg.Go(func() {
						if _, err := next(ctx, own); err != nil {
							t.Error(err)
						}
					})
				}
				wg.Wait()
				return nil, nil
			}
		}); err != nil {
			t.Fatal(err)
		}
	}
}

// TestAbandonedHandlerWritesOn: a handler that an interceptor gave up on goes on writing to its request, which
// nothing of the library reads any more. For the race detector.
func TestAbandonedHandlerWritesOn(t *testing.T) {
	for name, with := range map[string][]TransitionInterceptorFunc{
		"the attempt's request":   nil,
		"an interceptor's own":    {givesRequest(givenRequests["NewRequest"])},
		"and one that gave it on": {givesRequest(givenRequests["NewRequest"]), hands(foreign)},
	} {
		t.Run(name, func(t *testing.T) {
			began, stop, returned := make(chan struct{}), make(chan struct{}), make(chan struct{})
			_, err := intercepted(context.Background(), func(_ context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
				close(began)
				for {
					req.Msg, req.W.Msg = &orderReq{}, &orderResp{}
					select {
					case <-stop:
						return nil, nil
					default:
					}
				}
			}, append(with, func(next TransitionFunc) TransitionFunc {
				return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
					go func() {
						defer close(returned)
						_, _ = next(ctx, req)
					}()
					<-began
					return nil, errOdd
				}
			})...)
			if !errors.Is(err, errOdd) {
				t.Error(err)
			}
			time.Sleep(time.Millisecond)
			close(stop)
			<-returned
		})
	}
}

var errOdd = errors.New("given up")

// TestUnnamedNextHaltsTheRun: a call of next that names no attempt halts the run with an error that says so, and
// is not tried again.
func TestUnnamedNextHaltsTheRun(t *testing.T) {
	runBackends(t, func(t *testing.T, b *backend) {
		m, _ := b.newManager(nil)
		var tries atomic.Int32
		start, _, err := m.Register[orderReq, orderResp]("unnamed").
			Start("work", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
				t.Error("the handler began")
				return nil, nil
			}, WithInterceptors[orderReq, orderResp](func(next TransitionFunc) TransitionFunc {
				return func(context.Context, AnyRequest) (AnyResponse, error) {
					tries.Add(1)
					return next(context.Background(), NewRequest(&orderReq{}, &orderResp{}))
				}
			})).End("done").Build(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		err = waitFor(m, mustStart(t, context.Background(), start).StartVersion)
		if _, ok := errors.AsType[*UnrecoverableError](err); !ok || tries.Load() != 1 {
			t.Errorf("Wait = %v after %d attempts", err, tries.Load())
		}
	})
}
