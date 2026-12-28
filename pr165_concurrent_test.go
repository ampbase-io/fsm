package fsm

import (
	"context"
	"sync"
	"testing"
)

func TestReview165ConcurrentAnswers(t *testing.T) {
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
