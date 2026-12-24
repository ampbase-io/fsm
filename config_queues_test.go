package fsm

import (
	"context"
	"errors"
	"testing"
	"time"
)

// TestManagerKeepsTheQueuesItWasGiven verifies the queues are fixed when New returns. A caller that
// changes its map afterwards neither takes a queue away from the manager, nor gives it one it has
// no runner for, nor changes a limit.
func TestManagerKeepsTheQueuesItWasGiven(t *testing.T) {
	runBackends(t, testManagerKeepsTheQueuesItWasGiven)
}

func testManagerKeepsTheQueuesItWasGiven(t *testing.T, b *backend) {
	ctx := context.Background()
	queues := map[string]int{"given": 1, "raised": 1}
	m, _ := b.newManager(queues)
	delete(queues, "given")
	queues["raised"] = 2
	queues["late"] = 1

	build := func(action, queue string) (Start[orderReq, orderResp], <-chan execution, error) {
		entered := make(chan execution, 2)
		start, _, err := m.Register[orderReq, orderResp](action).
			Start("created", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
				e := execution{run: req.Run(), release: make(chan struct{})}
				entered <- e
				select {
				case <-e.release:
					return nil, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}).
			End("done", RunsExclusively[orderReq, orderResp](queue)).
			Build(ctx)
		return start, entered, err
	}

	if _, _, err := build("late", "late"); !errors.Is(err, errQueueConflict) {
		t.Errorf("a queue added after New: Build = %v, want errQueueConflict", err)
	}

	for _, queue := range []string{"given", "raised"} {
		start, entered, err := build(queue, queue)
		if err != nil {
			t.Fatalf("a queue the manager was given: Build = %v", err)
		}
		for _, id := range []string{"1", "2"} {
			if _, err := start(ctx, id, NewRequest(&orderReq{}, &orderResp{})); err != nil {
				t.Fatalf("failed to start on %s: %v", queue, err)
			}
		}
		first := within(t, entered, 10*time.Second, "the first run on "+queue)
		if !noSignal(entered) {
			t.Fatalf("a second run began beside the first on %s, whose limit is 1", queue)
		}
		close(first.release)
		second := within(t, entered, 10*time.Second, "the second run on "+queue)
		close(second.release)
		if err := m.Wait(ctx, second.run.StartVersion); err != nil {
			t.Fatalf("wait: %v", err)
		}
	}
}
