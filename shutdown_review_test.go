package fsm

import (
	"bytes"
	"context"
	"log/slog"
	"testing"
	"time"
)

type shutdownLog148 struct{ entered, release chan struct{} }

func (l shutdownLog148) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte("msg=\"shutting down fsm\"")) {
		close(l.entered)
		<-l.release
	}
	return len(p), nil
}

func TestReview148ShutdownBeforeCancel(t *testing.T) {
	const drain = 100 * time.Millisecond
	b := newObjectBackendWith(t, func(c *ObjectStorageConfig) {
		c.LeaseTimeout = 1500 * time.Millisecond
		c.ClaimInterval = 25 * time.Millisecond
	})
	log := shutdownLog148{make(chan struct{}), make(chan struct{})}
	b.configureManager = func(c *Config) { c.DrainTimeout = drain; c.Logger = slog.New(slog.NewTextHandler(log, nil)) }
	q := map[string]int{"jobs": 1}
	owner, stop := b.newManager(q)
	b.configureManager = func(c *Config) { c.DrainTimeout = drain }
	peer, _ := b.newManager(q)
	ctx := context.Background()
	build := func(m *Manager, entered chan context.Context) Start[orderReq, orderResp] {
		start, _, err := m.Register[orderReq, orderResp]("work148").Start("work", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			entered <- ctx
			<-ctx.Done()
			return nil, ctx.Err()
		}).End("done").Build(ctx)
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
	var old context.Context
	select {
	case old = <-first:
	case <-time.After(4 * time.Second):
		t.Fatal("first handler never entered")
	}
	// Model loss of renewal responses. The real local lapse timer is still active.
	driveRenewal(owner.store.(*objectStore))
	defer close(log.release)
	go stop()
	within(t, log.entered, time.Second, "shutdown log")
	build(peer, second)
	select {
	case <-old.Done():
		return
	case <-second:
		if old.Err() == nil {
			s := peer.store.(*objectStore)
			roster, _, err := s.getQueue(ctx, "jobs")
			t.Fatalf("two handlers active before first cancellation, roster=%v err=%v", roster, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("neither cancellation nor takeover")
	}
}
