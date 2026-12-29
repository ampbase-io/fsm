package fsm

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSplitReplacementAfterCancel(t *testing.T) {
	runBackends(t, func(t *testing.T, b *backend) {
		m, _ := b.newManager(nil)
		replace := func(next TransitionFunc) TransitionFunc {
			return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
				return next(ctx, NewRequest(&orderReq{}, &orderResp{}))
			}
		}
		ready := make(chan struct{}, 1)
		proceed := make(chan struct{})
		detach := func(next TransitionFunc) TransitionFunc {
			return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
				ready <- struct{}{}
				<-proceed
				return next(context.Background(), req)
			}
		}
		ran := make(chan struct{}, 1)
		start, _, err := m.Register[orderReq, orderResp]("split").Start("work", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			ran <- struct{}{}
			return nil, nil
		}, WithInterceptors[orderReq, orderResp](replace, detach)).End("done").Build(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		run := mustStart(t, context.Background(), start)
		within(t, ready, 5*time.Second, "inner interceptor")
		err = m.Cancel(context.Background(), run.StartVersion, "operator")
		close(proceed)
		if err != nil {
			t.Fatal(err)
		}
		outcome := waitFor(m, run.StartVersion)
		if len(ran) != 0 {
			t.Errorf("handler began after Cancel returned, Wait = %v", outcome)
		}
		mustCancelError(t, outcome, "operator", "Wait")
	})
}

func TestLateNextIsNotOfALaterRun(t *testing.T) {
	runBackends(t, func(t *testing.T, b *backend) {
		m, _ := b.newManager(nil)
		saved := make(chan func() error, 1)
		interceptor := func(next TransitionFunc) TransitionFunc {
			return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
				if req.Run().ID == "first" {
					saved <- func() error { _, err := next(context.WithoutCancel(ctx), req); return err }
					return nil, nil
				}
				if err := (<-saved)(); !errors.Is(err, context.Canceled) {
					t.Errorf("first run's late next = %v", err)
				}
				return nil, nil
			}
		}
		start, _, err := m.Register[orderReq, orderResp]("late").Start("work", func(_ context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			t.Errorf("first run's late next entered handler as %s", req.Run().ID)
			return nil, nil
		}, WithInterceptors[orderReq, orderResp](interceptor)).End("done").Build(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		request := NewRequest(&orderReq{}, &orderResp{})
		for _, id := range []string{"first", "second"} {
			v, err := start(context.Background(), id, request)
			if err != nil {
				t.Fatal(err)
			}
			if err := waitFor(m, v); err != nil {
				t.Fatal(err)
			}
			eventually(t, 5*time.Second, func() bool { _, ok := m.executing(v); return !ok }, "run to deregister")
		}
	})
}
