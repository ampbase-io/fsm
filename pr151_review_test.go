package fsm

import (
	"context"
	"github.com/ampbase-io/fsm/fsmtest/fake"
	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestReview151FirstClaim(t *testing.T) {
	b := newObjectBackendWith(t, quietLeases)
	ctx := context.Background()
	var calls atomic.Int32
	build := func(m *Manager) (Start[orderReq, orderResp], Resume) {
		start, resume, err := m.Register[orderReq, orderResp]("queue").Start("work", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			calls.Add(1)
			return nil, nil
		}).End("done").Build(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return start, resume
	}
	submit, stop := b.newManager(nil)
	start, _ := build(submit)
	v, err := start(ctx, "order-1", NewRequest(&orderReq{}, &orderResp{}), WithQueue("jobs"))
	if err != nil {
		t.Fatal(err)
	}
	stop()
	canceler, stopCancel := b.newManager(nil)
	s := canceler.store.(*objectStore)
	loseRegistration(s) // can record intent, cannot claim to settle
	if err := canceler.Cancel(ctx, v, "original"); err != nil {
		t.Fatal(err)
	}
	body, _, err := s.getObject(ctx, s.cancelKey(v))
	if err != nil || string(body) != "original" {
		t.Fatalf("sentinel=%q err=%v", body, err)
	}
	stopCancel()
	taker, _ := b.newManager(map[string]int{"jobs": 1})
	_, resume := build(taker)
	if err := resume(ctx); err != nil {
		t.Fatal(err)
	}
	outcome := waitFor(taker, v)
	if calls.Load() != 0 {
		t.Errorf("handler calls=%d", calls.Load())
	}
	mustCancelError(t, outcome, "original", "Wait")
}

func TestReview151SecondCause(t *testing.T) {
	var wire *formatWire
	bucket := fake.NewS3(t)
	b := newObjectBackendWith(t, func(cfg *ObjectStorageConfig) {
		quietLeases(cfg)
		wire = newFormatWire(bucket)
		cfg.Bucket, cfg.Client = bucket.Bucket(), wire.client()
	})
	owner, stop := b.newManager(nil)
	reached := make(chan struct{})
	signal := sync.OnceFunc(func() { close(reached) })
	faultAppends(owner).set(func(event *fsmv1.StateEvent) error {
		if eventName(event) == "COMPLETE first" {
			signal()
			return errStorageDown
		}
		return nil
	}, nil)
	start, _, _ := stagedFSM(t, owner, &steps{})
	v := startStaged(t, start)
	within(t, reached, 5*time.Second, "first")
	canceler, _ := b.newManager(nil)
	ctx := context.Background()
	if err := canceler.Cancel(ctx, v, "original"); err != nil {
		t.Fatal(err)
	}
	stop()
	taker, _ := b.newManager(nil)
	read := "GET " + taker.store.(*objectStore).cancelKey(v)
	for n := range 100 {
		wire.on(read, n+1, answers(http.StatusForbidden, ""))
	}
	faultAppends(taker)
	_, resume, _ := stagedFSM(t, taker, &steps{})
	if err := resume(ctx); err != nil {
		t.Fatal(err)
	}
	eventually(t, 5*time.Second, func() bool { return count(wire.requests(), read) > 0 }, "cancel read")
	if err := taker.Cancel(ctx, v, "second"); err != nil {
		t.Fatal(err)
	}
	mustCancelError(t, waitFor(taker, v), "original", "Wait")
}
