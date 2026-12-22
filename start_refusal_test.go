package fsm

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"
	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"connectrpc.com/connect"
	"github.com/oklog/ulid/v2"
)

// startPath is one way a caller has of starting a run.
type startPath struct {
	name  string
	start func(t *testing.T, m *Manager, start Start[orderReq, orderResp], id string) error
	rpc   bool
}

func startPaths() []startPath {
	inGo := func(opts ...StartOptionsFn) func(*testing.T, *Manager, Start[orderReq, orderResp], string) error {
		return func(_ *testing.T, _ *Manager, start Start[orderReq, orderResp], id string) error {
			_, err := start(context.Background(), id, NewRequest(&orderReq{}, &orderResp{}), opts...)
			return err
		}
	}
	overRPC := func(opts *fsmv1.StartOptions) func(*testing.T, *Manager, Start[orderReq, orderResp], string) error {
		return func(t *testing.T, m *Manager, _ Start[orderReq, orderResp], id string) error {
			req := startReq(t, "refusable", id, "x")
			req.Msg.Options = opts
			_, err := (&adminServer{m: m}).Start(context.Background(), req)
			return err
		}
	}
	later := time.Now().Add(time.Hour)
	return []startPath{
		{name: "go", start: inGo()},
		{name: "go delayed", start: inGo(WithDelayedStart(later))},
		{name: "go queued", start: inGo(WithQueue("deploys"))},
		{name: "go exclusive", start: inGo(WithExclusiveQueue("deploys"))},
		{name: "rpc", start: overRPC(nil), rpc: true},
		{name: "rpc delayed", start: overRPC(&fsmv1.StartOptions{DelayUntil: later.UnixMilli()}), rpc: true},
		{name: "rpc queued", start: overRPC(&fsmv1.StartOptions{Queue: "deploys"}), rpc: true},
	}
}

// TestStartNeedsARegistration verifies every way of starting a run is refused alike by a node with no
// registration, and leaves nothing in storage: whether the run would have been this node's makes no
// difference.
func TestStartNeedsARegistration(t *testing.T) {
	t.Parallel()
	for _, state := range []struct {
		name string
		// heartbeat is an hour where the test alone decides when the node registers again.
		heartbeat time.Duration
		enter     func(t *testing.T, m *Manager, cfg Config, stop func())
		want      error
	}{
		{name: "unregistered", heartbeat: time.Hour, want: ErrNodeUnregistered, enter: func(_ *testing.T, m *Manager, _ Config, _ func()) {
			m.store.(*objectStore).loseRegistration()
		}},
		{name: "superseded", heartbeat: 20 * time.Millisecond, want: ErrNodeSuperseded, enter: func(t *testing.T, m *Manager, cfg Config, _ func()) {
			successor := *cfg.ObjectStorage
			successor.HeartbeatPeriod = time.Hour
			cfg.ObjectStorage = &successor
			other, err := New(cfg)
			if err != nil {
				t.Fatalf("failed to start the successor: %v", err)
			}
			t.Cleanup(func() { other.Shutdown(5 * time.Second) })
			eventually(t, 5*time.Second, func() bool { return m.store.(*objectStore).refusal() != nil }, "the node never stood down")
		}},
		{name: "shut down", heartbeat: time.Hour, want: ErrShutdown, enter: func(_ *testing.T, _ *Manager, _ Config, stop func()) {
			stop()
		}},
	} {
		for _, path := range startPaths() {
			t.Run(state.name+"/"+path.name, func(t *testing.T) {
				t.Parallel()
				s3 := fake.NewS3(t)
				cfg := Config{
					NodeID: "self", Logger: slog.New(slog.DiscardHandler),
					Queues: map[string]int{"deploys": 1},
					ObjectStorage: &ObjectStorageConfig{
						Bucket: s3.Bucket(), Client: s3.Client(),
						LeaseTimeout: 2 * time.Hour, HeartbeatPeriod: state.heartbeat, ClaimInterval: time.Hour,
					},
				}
				m, err := New(cfg)
				if err != nil {
					t.Fatal(err)
				}
				stop := sync.OnceFunc(func() { m.Shutdown(time.Second) })
				t.Cleanup(stop)
				release := make(chan struct{})
				close(release)
				start := blockingFSM(t, m, "refusable", make(chan struct{}, 8), release)

				state.enter(t, m, cfg, stop)
				before := slices.Sorted(maps.Keys(objects(t, s3)))
				err = path.start(t, m, start, "refused")
				if !errors.Is(err, state.want) {
					t.Errorf("got %v, want %v", err, state.want)
				}
				if path.rpc && connect.CodeOf(err) != connect.CodeUnavailable {
					t.Errorf("the RPC answered %v, want unavailable", connect.CodeOf(err))
				}
				if after := slices.Sorted(maps.Keys(objects(t, s3))); !slices.Equal(before, after) {
					t.Errorf("a refused start left %v, want %v", after, before)
				}

				if state.want != ErrNodeUnregistered {
					return
				}
				m.store.(*objectStore).maintain(context.Background())
				if err := path.start(t, m, start, "refused"); err != nil {
					t.Errorf("the same start once registered again: %v", err)
				}
			})
		}
	}
}

// TestAdmittedStartOutlivesItsRegistration verifies a START let in is not failed by a registration
// lost during its writes: the run is recorded, and the node takes it once it has registered again.
func TestAdmittedStartOutlivesItsRegistration(t *testing.T) {
	t.Parallel()
	run := Run{ID: "crossed", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
	for _, unowned := range []bool{false, true} {
		for name, request := range map[string]string{
			"its first write": "PUT fsm/locks/orderReq/crossed/deploy",
			"its last write":  putRun(run),
		} {
			t.Run(fmt.Sprintf("%s, unowned=%v", name, unowned), func(t *testing.T) {
				t.Parallel()
				h := newNodeHarness(t)
				run := run
				h.next(request, func(req *http.Request, send sender) (*http.Response, error) {
					h.self.loseRegistration()
					return send(req)
				})
				start := &startRecord{Resource: []byte("{}"), Transitions: []string{"created", "done"}, Unowned: unowned}
				if err := appendStartedWith(h.self, &run, start); err != nil {
					t.Fatalf("the START failed: %v", err)
				}
				h.self.maintain(context.Background())
				if claimed := h.claim(); len(claimed) != 1 || claimed[0].resource.version != run.StartVersion {
					t.Errorf("claimed %v, want the run", claimed)
				}
			})
		}
	}
}

// TestAppendAfterRetirementIsALostLease verifies a run's own append to a store that has retired stops
// the run as a lost lease does, where a START is told only why it was refused: retried in place, the
// run would never get past it.
func TestAppendAfterRetirementIsALostLease(t *testing.T) {
	t.Parallel()
	for _, why := range []error{ErrNodeSuperseded, ErrShutdown} {
		h := newNodeHarness(t)
		run := startRun(t, h.self, "held")
		h.self.retire(why)
		sent := h.sentBy(func() {
			event := &fsmv1.StateEvent{
				Type: fsmv1.EventType_EVENT_TYPE_COMPLETE, Id: run.ID, ResourceType: run.TypeName, Action: run.Action, State: "created",
			}
			if _, err := h.self.Append(context.Background(), run, event); !errors.Is(err, ErrLeaseLost) || !errors.Is(err, why) {
				t.Errorf("the append returned %v, want a lost lease and %v", err, why)
			}
		})
		if len(sent) != 0 {
			t.Errorf("the refused append sent %q", sent)
		}
		other := Run{ID: "other", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
		if err := appendStarted(h.self, &other); !errors.Is(err, why) || errors.Is(err, ErrLeaseLost) {
			t.Errorf("a START returned %v, want %v alone", err, why)
		}
	}
}
