package fsm

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/ampbase-io/fsm/fsmtest/fake"

	"github.com/oklog/ulid/v2"
)

// TestTakeoverAppliesTheCancel verifies a cancel that its owner stopped before reading is applied by the
// node that takes the run over, before another transition runs, and that asking for it costs one GET, sent
// only for a run with a transition left. TestCancelBeforeTheRunBegins has the ways to a first execution.
func TestTakeoverAppliesTheCancel(t *testing.T) {
	for name, tc := range map[string]struct {
		unrecorded string // the event the owner stops before recording, or none if it loses the run before it starts
		delayed    int64  // how many owners that run has had
		cancel     bool
		fails      int      // how many reads of the cancel storage refuses
		ran        []string // by the node that takes the run over
		canceled   bool
		reads      int // -1 for any number, with a second cancel, for another reason, sent to the new owner
	}{
		"in the first transition":           {unrecorded: "COMPLETE first", cancel: true, ran: []string{"finalizer"}, canceled: true, reads: 1},
		"between two iterations":            {unrecorded: "COMPLETE stage 2", cancel: true, ran: []string{"finalizer"}, canceled: true, reads: 1},
		"in the last transition":            {unrecorded: "COMPLETE last", cancel: true, ran: []string{"finalizer"}, canceled: true, reads: 1},
		"storage fails the read at first":   {unrecorded: "COMPLETE last", cancel: true, fails: 2, ran: []string{"finalizer"}, canceled: true, reads: 3},
		"too late, no transition left":      {unrecorded: "FINISH done", cancel: true, ran: []string{"finalizer"}},
		"not canceled, transitions left":    {unrecorded: "COMPLETE stage 2", ran: []string{"stage 2", "last", "finalizer"}, reads: 1},
		"before it started":                 {delayed: 1, cancel: true, ran: []string{"finalizer"}, canceled: true, reads: 1},
		"not canceled, never owned":         {delayed: 0, ran: []string{"first", "stage 1", "stage 2", "last", "finalizer"}, reads: 1},
		"never owned":                       {delayed: 0, cancel: true, ran: []string{"finalizer"}, canceled: true, reads: 1},
		"canceled again, the read refused":  {unrecorded: "COMPLETE last", cancel: true, fails: 20, ran: []string{"finalizer"}, canceled: true, reads: -1},
		"not canceled, no transitions left": {unrecorded: "FINISH done", ran: []string{"finalizer"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			bucket := fake.NewS3(t)
			node := func(id string) (*Manager, *formatWire, func()) {
				wire := newFormatWire(bucket)
				cfg := &ObjectStorageConfig{Bucket: bucket.Bucket(), Client: wire.client(), WaitPollInterval: time.Millisecond, WaitPollMaxInterval: 10 * time.Millisecond}
				quietLeases(cfg) // no node sweeps for cancels meanwhile
				m, err := New(Config{ObjectStorage: cfg, NodeID: id})
				if err != nil {
					t.Fatal(err)
				}
				stop := sync.OnceFunc(func() { m.Shutdown(5 * time.Second) })
				t.Cleanup(stop)
				return m, wire, stop
			}

			owner, wire, stop := node("node-1")
			reached := make(chan struct{})
			stops := sync.OnceFunc(func() { close(reached) })
			faultAppends(owner).set(func(event *fsmv1.StateEvent) error {
				if eventName(event) != tc.unrecorded {
					return nil
				}
				stops()
				return errStorageDown
			}, nil)
			start, _, _ := stagedFSM(t, owner, &steps{})
			var opts []StartOptionsFn
			if tc.unrecorded == "" {
				stops()
				opts = append(opts, WithDelayedStart(time.Now().Add(700*time.Millisecond)))
			}
			version, err := start(context.Background(), "order-1", NewRequest(&orderReq{}, &orderResp{}), opts...)
			if err != nil {
				t.Fatal(err)
			}
			within(t, reached, 5*time.Second, tc.unrecorded)
			if tc.cancel {
				canceler, _, _ := node("node-2")
				if err := canceler.Cancel(context.Background(), version, "operator"); err != nil {
					t.Fatalf("Cancel = %v", err)
				}
			}
			if tc.unrecorded == "" {
				store := owner.store.(*faultyObject).objectStore
				if _, err := store.casManifest(context.Background(), version, func(m *fsmv1.RunManifest) error {
					m.OwnerNode, m.OwnerEpoch, m.LeaseEpoch = "", 0, tc.delayed
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			} else {
				stop()
			}
			read := "GET " + owner.store.(*faultyObject).cancelKey(version)

			taker, wire, _ := node("node-3")
			for n := range tc.fails {
				wire.on(read, n+1, answers(http.StatusForbidden, ""))
			}
			faultAppends(taker)
			ran := &steps{}
			_, resume, _ := stagedFSM(t, taker, ran)
			if err := resume(context.Background()); err != nil {
				t.Fatal(err)
			}
			if tc.reads < 0 {
				eventually(t, 5*time.Second, func() bool { return count(wire.requests(), read) > 0 }, "the cancel is not read")
				if err := taker.Cancel(context.Background(), version, "another"); err != nil {
					t.Fatalf("Cancel = %v", err)
				}
			}
			err = waitFor(taker, version)
			if tc.canceled {
				mustCancelError(t, err, "operator", "Wait")
			} else if err != nil {
				t.Errorf("Wait = %v, want the run's own outcome", err)
			}
			if got := ran.all(); !slices.Equal(got, tc.ran) {
				t.Errorf("ran %q after the takeover, want %q", got, tc.ran)
			}
			if n := count(wire.requests(), read); tc.reads >= 0 && n != tc.reads {
				t.Errorf("the cancel was read %d times, want %d", n, tc.reads)
			}
		})
	}
}

// TestStopWhileTheCancelIsUnread verifies what ends a dispatch held because storage does not say whether its
// run was canceled. A cancel that reaches it sends the run to its finisher without entering the transition, as
// a cancel that was read does. A shutdown or a lost lease is no cancel: nothing is recorded, and the run
// goes on with its next owner.
func TestStopWhileTheCancelIsUnread(t *testing.T) {
	for name, cause := range map[string]error{"canceled": nil, "shut down": ErrShutdown, "lease lost": ErrLeaseLost} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var wire *formatWire // the last node's
			bucket := fake.NewS3(t)
			b := newObjectBackendWith(t, func(cfg *ObjectStorageConfig) {
				quietLeases(cfg)
				wire = newFormatWire(bucket)
				cfg.Bucket, cfg.Client = bucket.Bucket(), wire.client()
			})
			owner, stop := b.newManager(nil)
			t.Cleanup(stop)
			unrecorded := make(chan struct{})
			reached := sync.OnceFunc(func() { close(unrecorded) })
			faultAppends(owner).set(func(event *fsmv1.StateEvent) error {
				if eventName(event) != "COMPLETE first" {
					return nil
				}
				reached()
				return errStorageDown
			}, nil)
			start, _, _ := stagedFSM(t, owner, &steps{})
			version := startStaged(t, start)
			within(t, unrecorded, 5*time.Second, "COMPLETE first")
			stop()

			taker, stop := b.newManager(nil)
			t.Cleanup(stop)
			taking, read := wire, "GET "+taker.store.(*objectStore).cancelKey(version)
			for n := range 1000 {
				taking.on(read, n+1, answers(http.StatusForbidden, ""))
			}
			faultAppends(taker)
			ran := &steps{}
			_, resume, _ := stagedFSM(t, taker, ran)
			if err := resume(context.Background()); err != nil {
				t.Fatal(err)
			}
			eventually(t, 5*time.Second, func() bool { return count(taking.requests(), read) > 0 }, "the cancel is not read")

			reader, stopReader := b.newManager(nil)
			t.Cleanup(stopReader)
			faultAppends(reader)
			run := Run{ID: "order-1", Action: "record-end", TypeName: "orderReq", StartVersion: version}
			before := eventsOf(t, reader, run)

			if cause == nil {
				if err := taker.Cancel(context.Background(), version, "operator"); err != nil {
					t.Fatalf("Cancel = %v", err)
				}
				mustCancelError(t, waitFor(taker, version), "operator", "Wait")
				if got, want := ran.all(), []string{"finalizer"}; !slices.Equal(got, want) {
					t.Errorf("ran %q, want %q", got, want)
				}
				if got, want := eventsOf(t, reader, run), append(before, "FINISH done"); !slices.Equal(got, want) {
					t.Errorf("recorded %q, want %q", got, want)
				}
				return
			}

			handle, _ := taker.executing(version)
			handle.stop(cause)
			eventually(t, 5*time.Second, func() bool {
				_, executing := taker.executing(version)
				return !executing
			}, "the stopped run to return")
			if got := ran.all(); len(got) != 0 {
				t.Errorf("a stopped run ran %q", got)
			}
			if got := eventsOf(t, reader, run); !slices.Equal(got, before) {
				t.Errorf("a stopped run recorded %q, want still %q", got, before)
			}
			stop()
			next, stopNext := b.newManager(nil)
			t.Cleanup(stopNext)
			faultAppends(next)
			_, resume, _ = stagedFSM(t, next, &steps{})
			if err := resume(context.Background()); err != nil {
				t.Fatal(err)
			}
			if err := waitFor(next, version); err != nil {
				t.Errorf("Wait = %v, want the run's own outcome from its next owner", err)
			}
		})
	}
}

// TestCancelMeetsARemovedTransition verifies a run whose next transition the definition no longer has keeps the
// operator's reason when a cancel ends it there. The cancel comes from an initializer, so after the dispatch
// has asked for a recorded one and before the transition.
func TestCancelMeetsARemovedTransition(t *testing.T) {
	runBackends(t, func(t *testing.T, b *backend) {
		entered, finalized := make(chan struct{}, 1), make(chan RunErr, 1)
		wait := func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			entered <- struct{}{}
			<-ctx.Done()
			return nil, ctx.Err()
		}
		finalizer := WithFinalizers(func(_ context.Context, _ *Request[orderReq, orderResp], err RunErr) { finalized <- err })

		before, stop := b.newManager(nil)
		t.Cleanup(stop)
		start, _, err := before.Register[orderReq, orderResp]("reshaped").
			Start("first", noOp[orderReq, orderResp]).To("removed", wait).End("done", finalizer).Build(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		version := startStaged(t, start)
		within(t, entered, 5*time.Second, "the transition to be removed")
		stop()

		after, stop := b.newManager(nil)
		t.Cleanup(stop)
		cancel := func(ctx context.Context, req *Request[orderReq, orderResp]) context.Context {
			if err := after.Cancel(context.Background(), req.Run().StartVersion, "operator"); err != nil {
				t.Errorf("Cancel = %v", err)
			}
			return ctx
		}
		_, resume, err := after.Register[orderReq, orderResp]("reshaped").
			Start("first", noOp[orderReq, orderResp], WithInitializers(cancel)).End("done", finalizer).Build(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if err := resume(context.Background()); err != nil {
			t.Fatal(err)
		}
		mustCancelError(t, within(t, finalized, 5*time.Second, "the finalizers").Err, "operator", "the finalizers")
		mustCancelError(t, waitFor(after, version), "operator", "Wait")
	})
}

// TestCancelAfterTheStandInIsTooLate verifies a cancel that lands once the stand-in for a removed transition is
// through is not recorded in place of its COMPLETE, and one that ended it is. The stand-in runs a no-op, so it
// returns nothing or its context's error: no halt of its own, and no lost lease, which only an append reports.
func TestCancelAfterTheStandInIsTooLate(t *testing.T) {
	runBackends(t, func(t *testing.T, b *backend) {
		for name, want := range map[string]string{"through": "COMPLETE removed", "ended": "CANCEL removed"} {
			t.Run(name, func(t *testing.T) {
				m, stop := b.newManager(nil)
				t.Cleanup(stop) // a BoltDB file has one process at a time
				run := Run{ID: name, Action: "deploy", TypeName: "orderReq", StartVersion: ulid.Make(), CurrentState: "removed"}
				started := &startRecord{Resource: []byte("{}"), Transitions: []string{"removed", "done"}}
				if _, err := m.store.Start(context.Background(), run, &fsmv1.StateEvent{
					Type: fsmv1.EventType_EVENT_TYPE_START, Id: run.ID, ResourceType: run.TypeName, Action: run.Action,
				}, started); err != nil {
					t.Fatal(err)
				}
				run.token = started.token
				ctx, cancel := context.WithCancelCause(context.Background())
				defer cancel(nil)
				standIn := func(context.Context, AnyRequest) (AnyResponse, error) {
					cancel(&CancelError{Reason: "operator"})
					if name == "ended" {
						return nil, ctx.Err()
					}
					return nil, nil
				}
				faults := faultAppends(m)
				req := NewRequest(&orderReq{}, &orderResp{})
				req.run = run
				req.withLogger(slog.New(slog.DiscardHandler))
				_, err := canceller(m.store, m.instruments, &jsonCodec{})(cancelReason(standIn))(ctx, req)
				if faults.times(want) != 1 {
					t.Errorf("recorded %q, want %q", faults.asked, want)
				}
				if name == "ended" {
					mustCancelError(t, err, "operator", "the stand-in")
				} else if err != nil {
					t.Errorf("the stand-in returned %v", err)
				}
			})
		}
	})
}

// TestHaltOutlivesTheCancel verifies a handler that halts the run after a cancel has reached it ends the run with
// its own halt, not with the cancel's.
func TestHaltOutlivesTheCancel(t *testing.T) {
	runBackends(t, func(t *testing.T, b *backend) {
		m, _ := b.newManager(nil)
		entered, own := make(chan struct{}), errors.New("half done")
		start, _, err := m.Register[orderReq, orderResp]("halts").
			Start("work", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
				close(entered)
				<-ctx.Done()
				return nil, Abort(own)
			}).End("done").Build(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		version := startStaged(t, start)
		within(t, entered, 5*time.Second, "the handler")
		if err := m.Cancel(context.Background(), version, "operator"); err != nil {
			t.Fatal(err)
		}
		if err := waitFor(m, version); !isA[*AbortError](err) {
			t.Errorf("Wait = %v, want the handler's own halt", err)
		}
	})
}
