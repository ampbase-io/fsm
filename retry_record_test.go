package fsm

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/oklog/ulid/v2"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
)

// refusingAppender answers every ERROR append with err, and counts them.
type refusingAppender struct {
	err     error
	appends atomic.Int32
}

func (a *refusingAppender) Append(_ context.Context, _ Run, event *fsmv1.StateEvent) (ulid.ULID, error) {
	if event.GetType() == fsmv1.EventType_EVENT_TYPE_ERROR {
		a.appends.Add(1)
	}
	return ulid.ULID{}, a.err
}

// TestRetryStopsWhenErrorAppendIsRefused verifies a failed attempt whose ERROR event the store
// refuses, because the run was taken over or has finished, ends the retries there: the body
// does not run again, and the stop does not wait out the backoff. An append that merely failed
// is not a refusal, and the transition retries as before.
func TestRetryStopsWhenErrorAppendIsRefused(t *testing.T) {
	for _, tc := range []struct {
		name      string
		appendErr error
		wantCalls int32
		wantErr   error
	}{
		{name: "the run has finished", appendErr: fmt.Errorf("append: %w", errRunSettled), wantCalls: 1, wantErr: errRunSettled},
		{name: "the lease is lost", appendErr: fmt.Errorf("append: %w", ErrLeaseLost), wantCalls: 1, wantErr: ErrLeaseLost},
		{name: "storage failed", appendErr: errors.New("storage unavailable"), wantCalls: 2},
		{name: "storage canceled", appendErr: context.Canceled, wantCalls: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := &refusingAppender{err: tc.appendErr}
				req := NewRequest(&orderReq{}, &orderResp{})
				req.withLogger(slog.New(slog.DiscardHandler))

				var calls atomic.Int32
				body := TransitionFunc(func(context.Context, AnyRequest) (AnyResponse, error) {
					if calls.Add(1) == 1 {
						return nil, errors.New("try again")
					}
					return nil, nil
				})
				tracer := tracenoop.NewTracerProvider().Tracer("fsm")

				began := time.Now()
				_, err := retry(tracer, testInstruments(t), store)(body)(context.Background(), req)

				if got := calls.Load(); got != tc.wantCalls {
					t.Errorf("the body ran %d times, want %d", got, tc.wantCalls)
				}
				if !errors.Is(err, tc.wantErr) {
					t.Errorf("retry returned %v, want %v", err, tc.wantErr)
				}
				if got := store.appends.Load(); got != 1 {
					t.Errorf("%d ERROR events were appended, want 1", got)
				}
				// The bubble's clock moves only while every goroutine sleeps, so any wait at all
				// is a backoff waited out.
				if waited := time.Since(began); tc.wantErr != nil && waited != 0 {
					t.Errorf("the stop waited %v of backoff", waited)
				}
			})
		})
	}
}
