package fsm

import (
	"context"
	"testing"
	"time"
)

func TestSplitReplacementIsNotRunByTwoNodes(t *testing.T) {
	register := func(m *Manager, work Transition[orderReq, orderResp]) Start[orderReq, orderResp] {
		replace := func(next TransitionFunc) TransitionFunc {
			return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
				return next(ctx, NewRequest(&orderReq{}, &orderResp{}))
			}
		}
		start, _, err := m.Register[orderReq, orderResp]("split").Start("work", work, WithInterceptors[orderReq, orderResp](replace, hands(foreign))).End("done").Build(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		return start
	}
	b := newObjectBackendWith(t, func(cfg *ObjectStorageConfig) {
		cfg.LeaseTimeout = 1500 * time.Millisecond
		cfg.ClaimInterval = 25 * time.Millisecond
	})
	b.configureManager = func(cfg *Config) { cfg.DrainTimeout = 100 * time.Millisecond }
	queues := map[string]int{"jobs": 1}
	owner, _ := b.newManager(queues)
	peer, _ := b.newManager(queues)
	release := make(chan struct{})
	t.Cleanup(func() { close(release) }) // before the cleanups that wait for the handlers
	waits := func(entered chan context.Context) Transition[orderReq, orderResp] {
		return func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			entered <- ctx
			select {
			case <-ctx.Done():
			case <-release:
			}
			return nil, ctx.Err()
		}
	}
	first, second := make(chan context.Context, 2), make(chan context.Context, 2)
	start := register(owner, waits(first))
	if _, err := start(context.Background(), "order-1", NewRequest(&orderReq{}, &orderResp{}), WithQueue("jobs")); err != nil {
		t.Fatal(err)
	}
	handler := within(t, first, 5*time.Second, "the first handler")
	driveRenewal(owner.store.(*objectStore)) // its registration lapses, unrenewed
	register(peer, waits(second))
	within(t, second, 10*time.Second, "the peer's handler")
	select {
	case <-handler.Done(): // Err would have it told
	default:
		t.Error("the peer executes the run while the first handler has yet to be told")
	}
}
