package fsm

import (
	"context"
	"math"
	"slices"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
)

func TestReview143LostThenRefused(t *testing.T) {
	runBackends(t, func(t *testing.T, b *backend) {
		m, _ := b.newManager(nil)
		if _, ok := m.store.(*objectStore); !ok {
			t.Skip("object storage only")
		}
		faults := faultAppends(m)
		lost := false
		faults.set(func(e *fsmv1.StateEvent) error {
			if lost && eventName(e) == "COMPLETE first" {
				return &statusError{code: 413}
			}
			return nil
		}, func(e *fsmv1.StateEvent) error {
			if eventName(e) == "COMPLETE first" {
				lost = true
				return errStorageDown
			}
			return nil
		})
		ran := &steps{}
		start, _, recorded := stagedFSM(t, m, ran)
		version := startStaged(t, start)
		if err := waitFor(m, version); err != nil {
			t.Errorf("committed COMPLETE should allow progress, got %v", err)
		}
		s := m.store.(*faultyObject)
		result, err := s.RunResult(context.Background(), version)
		if err != nil {
			t.Fatal(err)
		}
		history, err := responseFromHistory(s.History(context.Background(), version))
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(result, history) {
			t.Errorf("manifest response %q differs from history %q", result, history)
		}
		events := within(t, recorded, time.Second, "finalizer")
		if !slices.Equal(events, allEvents) {
			t.Errorf("recorded %q, executed %q, want %q", events, ran.all(), allEvents)
		}
	})
}

type review143Response struct{ Value float64 }

func TestReview143EncodingFailure(t *testing.T) {
	runBackends(t, func(t *testing.T, b *backend) {
		m, _ := b.newManager(nil)
		faultAppends(m)
		recorded := make(chan []string, 1)
		ctx := context.Background()
		start, _, err := m.Register[orderReq, review143Response]("encoding").
			Start("first", func(context.Context, *Request[orderReq, review143Response]) (*Response[review143Response], error) {
				return NewResponse(&review143Response{Value: math.NaN()}), nil
			}).
			End("done", WithFinalizers(func(_ context.Context, req *Request[orderReq, review143Response], _ RunErr) {
				recorded <- eventsOf(t, m, req.Run())
			})).Build(ctx)
		if err != nil {
			t.Fatal(err)
		}
		version, err := start(ctx, "order-1", NewRequest(&orderReq{}, &review143Response{}))
		if err != nil {
			t.Fatal(err)
		}
		err = waitFor(m, version)
		got := within(t, recorded, time.Second, "finalizer")
		if !slices.Equal(got, []string{"START first", "CANCEL first"}) {
			t.Errorf("finalizer saw %q, wait returned %v", got, err)
		}
	})
}
