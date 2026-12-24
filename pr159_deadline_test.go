package fsm

import (
	"context"
	"testing"
	"time"
)

// The initializer's deadline has already fired before the body is offered.
// The second timer for the same deadline may not have fired yet.
func TestReview159DeadlineBeforeBody(t *testing.T) {
	calls := 0
	step := newTransition("work", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
		calls++
		return nil, nil
	}, TransitionConfig[orderReq, orderResp]{})
	req := NewRequest(&orderReq{}, &orderResp{})
	const attempts = 500
	for range attempts {
		own, stop := context.WithCancel(context.Background())
		returned, end := context.WithTimeout(own, 250*time.Microsecond)
		ctx := rejoin(own, returned)
		<-returned.Done()
		if returned.Err() != context.DeadlineExceeded {
			t.Fatal(returned.Err())
		}
		_, _ = step.impl(ctx, req)
		end()
		stop()
	}
	if calls != 0 {
		t.Errorf("handler started %d/%d times after the initializer deadline had fired", calls, attempts)
	}
}
