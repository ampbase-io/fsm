package fsm

import (
	"context"
	"errors"
	"runtime"
	"sync/atomic"
	"testing"
)

// Cancel completes inside the interceptor before the last handler is entered.
// A single P makes it easy to hit the gap before the AfterFunc goroutine runs.
func TestReview159CancelBeforeBody(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	runBackends(t, func(t *testing.T, b *backend) {
		m, _ := b.newManager(nil)
		ctx := context.Background()
		var calls atomic.Int32
		start, _, err := m.Register[orderReq, orderResp]("cancelBeforeBody").
			Start("work", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
				calls.Add(1)
				return nil, nil
			}, WithInitializers(replaceContext), WithInterceptors[orderReq, orderResp](func(next TransitionFunc) TransitionFunc {
				return func(step context.Context, req AnyRequest) (AnyResponse, error) {
					if err := m.Cancel(ctx, req.Run().StartVersion, "before body"); err != nil {
						t.Error(err)
					}
					return next(step, req)
				}
			})).End("done").Build(ctx)
		if err != nil {
			t.Fatal(err)
		}
		run := mustStart(t, ctx, start)
		outcome := waitFor(m, run.StartVersion)
		if _, ok := errors.AsType[*CancelError](outcome); !ok || calls.Load() != 0 {
			t.Errorf("Cancel returned before next: handler calls=%d, Wait=%v", calls.Load(), outcome)
		}
	})
}
