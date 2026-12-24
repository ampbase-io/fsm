package fsm

import (
	"context"
	"testing"
	"time"
)

func TestReview148ReplacedContext(t *testing.T) {
	b := newObjectBackendWith(t, func(c *ObjectStorageConfig) {
		c.LeaseTimeout = 1500 * time.Millisecond
		c.ClaimInterval = 25 * time.Millisecond
	})
	b.configureManager = func(c *Config) { c.DrainTimeout = 100 * time.Millisecond }
	q := map[string]int{"jobs": 1}
	owner, _ := b.newManager(q)
	peer, _ := b.newManager(q)
	release := make(chan struct{})
	defer close(release)
	ctx := context.Background()
	build := func(m *Manager, entered chan context.Context) Start[orderReq, orderResp] {
		start, _, err := m.Register[orderReq, orderResp]("work148").Start("work", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			entered <- ctx
			select {
			case <-ctx.Done():
			case <-release:
			}
			return nil, ctx.Err()
		}, WithInitializers(func(context.Context, *Request[orderReq, orderResp]) context.Context { return context.Background() })).End("done").Build(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return start
	}
	first, second := make(chan context.Context, 2), make(chan context.Context, 2)
	start := build(owner, first)
	if _, err := start(ctx, "a", NewRequest(&orderReq{}, &orderResp{}), WithQueue("jobs")); err != nil {
		t.Fatal(err)
	}
	old := within(t, first, 4*time.Second, "first handler")
	driveRenewal(owner.store.(*objectStore))
	build(peer, second)
	select {
	case <-old.Done():
		return
	case <-second:
		if old.Err() == nil {
			s := peer.store.(*objectStore)
			roster, _, err := s.getQueue(ctx, "jobs")
			t.Fatalf("peer started while first handler was still waiting for cancellation, roster=%v err=%v", roster, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("neither cancellation nor takeover")
	}
}
