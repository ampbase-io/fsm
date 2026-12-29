package fsm

import (
	"context"
	"errors"
	"testing"
)

func TestSplitReplacementBeginsNothingAfterTheEnd(t *testing.T) {
	step, cancel := canceledRun(context.Background())
	defer cancel()
	replace := func(next TransitionFunc) TransitionFunc {
		return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
			own := MockRequest(NewRequest(&orderReq{}, &orderResp{}), req.Log(), req.Run())
			return next(ctx, own)
		}
	}
	detach := func(next TransitionFunc) TransitionFunc {
		return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
			cancel()
			return next(context.Background(), req)
		}
	}
	_, err := intercepted(step, func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
		t.Error("handler began after cancellation")
		return nil, nil
	}, replace, detach)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("next = %v, want context.Canceled", err)
	}
}
