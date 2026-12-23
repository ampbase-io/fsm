package fsm

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"
	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/oklog/ulid/v2"
)

// busStore is a store on the harness's bucket publishing to bus.
func (h *leaseHarness) busStore(nodeID string, bus EventBus) *objectStore {
	h.t.Helper()

	store, err := newObjectStore(context.Background(), slog.Default(), testInstruments(h.t), &ObjectStorageConfig{
		Bucket: h.s3.Bucket(),
		Client: h.s3.Client(),
	}, nodeID, bus, nil, defaultDrainTimeout)
	if err != nil {
		h.t.Fatalf("failed to create object store: %v", err)
	}
	h.t.Cleanup(func() { store.Close() })
	return store
}

// holdHistoryWrite stops the next history PUT on its way in, closing inWindow when it arrives and
// holding it until release is called. Defer release: a held PUT wedges the fake's shutdown.
func (h *leaseHarness) holdHistoryWrite() (inWindow <-chan struct{}, release func()) {
	arrived, held := make(chan struct{}), make(chan struct{})
	h.s3.SetPrePut(func(key string) {
		if !strings.Contains(key, "/history/") {
			return
		}
		h.s3.SetPrePut(nil)
		close(arrived)
		<-held
	})
	return arrived, sync.OnceFunc(func() { close(held) })
}

func published(bus *fake.Bus, subject string) bool {
	for _, e := range bus.Published() {
		if e.Subject == subject {
			return true
		}
	}
	return false
}

// TestDonePublishedAtManifestFlip holds a finish between its manifest flip and its history write:
// done is already published, a waiter in the finishing process already has the typed outcome, and
// the result and history are readable, all while the lock is still held.
func TestDonePublishedAtManifestFlip(t *testing.T) {
	h := newLeaseHarness(t)
	bus := fake.NewBus()
	s := h.busStore("node-a", bus)
	ctx := context.Background()

	run := startRun(t, s, "flip")
	if err := appendComplete(s, run); err != nil {
		t.Fatalf("failed to append complete event: %v", err)
	}
	boom := errors.New("boom")
	run.fsmErr = RunErr{Err: boom, State: "exploding"}

	inWindow, release := h.holdHistoryWrite()
	defer release()
	finished := make(chan error, 1)
	go func() {
		_, err := s.Append(ctx, run, finishEvent(run, "exploding"))
		finished <- err
	}()
	<-inWindow

	if !published(bus, doneSubject(run.StartVersion)) {
		t.Fatal("expected done published before the finish cleanup")
	}
	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := s.WaitRun(waitCtx, run.StartVersion); err != boom {
		t.Fatalf("expected a local waiter released with the run's own error before the cleanup, got %v", err)
	}
	if _, err := s.RunResult(ctx, run.StartVersion); err != nil {
		t.Fatalf("expected the result readable before the history write, got %v", err)
	}
	history, err := s.History(ctx, run.StartVersion)
	if err != nil {
		t.Fatalf("expected history answered from the terminal manifest, got %v", err)
	}
	if got := history.GetLastEvent().GetType(); got != fsmv1.EventType_EVENT_TYPE_FINISH {
		t.Fatalf("expected the FINISH event in the early record, got %v", got)
	}

	release()
	if err := <-finished; err != nil {
		t.Fatalf("failed to finish run: %v", err)
	}
	if _, err := s.readHistory(ctx, run.StartVersion); err != nil {
		t.Fatalf("expected the history object once the finish returned, got %v", err)
	}
}

// TestStartReapsFinishedRunsLock leaves a finished run's lock behind, as a crash between its
// manifest flip and its lock delete does, and starts the resource again.
func TestStartReapsFinishedRunsLock(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.store("node-a", 10*time.Second)

	first := startRun(t, s, "restart")
	lockKey := runLockKey(s, first)
	h.s3.SetFailDelete(lockKey)
	finishRun(t, s, first)
	h.s3.SetFailDelete("")
	if hold, err := s.lockOwner(context.Background(), lockKey); err != nil || hold.version != first.StartVersion {
		t.Fatalf("expected the finished run's lock left behind, got owner %s, err %v", hold.version, err)
	}

	second := startRun(t, s, "restart")
	if hold, err := s.lockOwner(context.Background(), lockKey); err != nil || hold.version != second.StartVersion {
		t.Fatalf("expected the lock taken by the new run, got owner %s, err %v", hold.version, err)
	}
}

// startOnDone is a bus that runs a function inside the first done publish, which is to say
// between a finish's manifest flip and its cleanup.
type startOnDone struct {
	EventBus

	once sync.Once
	fn   func()
}

func (b *startOnDone) Publish(subject string, e *fsmv1.RunEvent) {
	if e.GetKind() == fsmv1.RunEventKind_RUN_EVENT_KIND_DONE {
		b.once.Do(b.fn)
	}
	b.EventBus.Publish(subject, e)
}

// TestFinishLeavesSuccessorsLock starts a resource again in the window a released waiter has:
// after the first run's manifest flip, before its cleanup is done. The successor reaps the first
// run's lock and takes the key, and the first run's own cleanup must leave it alone: by the owner it
// reads if the successor is there by then, and by the delete's condition if it comes after the read.
func TestFinishLeavesSuccessorsLock(t *testing.T) {
	for _, tc := range []struct {
		name string
		// finisher is a store that calls takeover, once, as its run's cleanup gets to the point.
		finisher func(h *leaseHarness, takeover func()) *objectStore
	}{
		{"taken over before the cleanup reads the lock", func(h *leaseHarness, takeover func()) *objectStore {
			return h.busStore("node-a", &startOnDone{EventBus: fake.NewBus(), fn: takeover})
		}},
		{"taken over between the read and the delete", func(h *leaseHarness, takeover func()) *objectStore {
			s, wire := h.wiredStore("node-a")
			wire.on("DELETE "+s.lockKey(Run{ID: "handover", Action: "deploy", TypeName: "orderReq"}), 1, after(takeover))
			return s
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newLeaseHarness(t)
			b := h.store("node-b", 10*time.Second)

			var second Run
			a := tc.finisher(h, func() { second = startRun(t, b, "handover") })
			first := startRun(t, a, "handover")
			lockKey := runLockKey(a, first)
			finishRun(t, a, first)
			if second.StartVersion == (ulid.ULID{}) {
				t.Fatal("no successor took the resource over, so this tests nothing")
			}

			hold, err := a.lockOwner(context.Background(), lockKey)
			if err != nil {
				t.Fatalf("expected the successor's lock to survive the first run's cleanup, got %v", err)
			}
			if hold.version != second.StartVersion {
				t.Fatalf("expected the lock held by the successor %s, got %s", second.StartVersion, hold.version)
			}
		})
	}
}

// TestDeleteUnchangedLeavesReplacedObject pins the condition under releaseLock: an object
// replaced since its ETag was read is not deleted.
func TestDeleteUnchangedLeavesReplacedObject(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.store("node-a", 10*time.Second)
	ctx := context.Background()
	key := s.key("locks", "replaced")

	if err := s.putIfAbsent(ctx, key, []byte("first")); err != nil {
		t.Fatalf("failed to write object: %v", err)
	}
	_, stale, err := s.getObject(ctx, key)
	if err != nil {
		t.Fatalf("failed to read object: %v", err)
	}
	if err := s.deleteObject(ctx, key); err != nil {
		t.Fatalf("failed to delete object: %v", err)
	}
	if err := s.putIfAbsent(ctx, key, []byte("second")); err != nil {
		t.Fatalf("failed to replace object: %v", err)
	}

	if err := s.deleteUnchanged(ctx, key, stale); err != nil {
		t.Fatalf("expected a replaced object to be left without error, got %v", err)
	}
	body, current, err := s.getObject(ctx, key)
	if err != nil || string(body) != "second" {
		t.Fatalf("expected the replacement to survive, got %q, err %v", body, err)
	}

	if err := s.deleteUnchanged(ctx, key, current); err != nil {
		t.Fatalf("failed to delete the unchanged object: %v", err)
	}
	if _, _, err := s.getObject(ctx, key); !errors.Is(err, ErrFsmNotFound) {
		t.Fatalf("expected the unchanged object deleted, got %v", err)
	}
}

// afterRefusedPut runs a function once, after the first PUT the bucket refuses with a 412 and
// before the client sees that answer.
type afterRefusedPut struct {
	next http.RoundTripper

	once sync.Once
	fn   func()
}

func (a *afterRefusedPut) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := a.next.RoundTrip(req)
	if err == nil && req.Method == http.MethodPut && resp.StatusCode == http.StatusPreconditionFailed {
		a.once.Do(a.fn)
	}
	return resp, err
}

// TestStartRetriesLockFreedUnderIt has the lock's holder delete it between a start's refused
// create and its read of the holder, as a finishing run does: the start takes the freed key.
func TestStartRetriesLockFreedUnderIt(t *testing.T) {
	h := newLeaseHarness(t)
	holder := h.store("node-a", 10*time.Second)
	ctx := context.Background()

	run := Run{ID: "freed", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
	lockKey := runLockKey(holder, run)
	putLock(t, holder, lockKey, ulid.Make())

	client := s3.New(h.s3.Client().Options(), func(o *s3.Options) {
		o.HTTPClient = &http.Client{Transport: &afterRefusedPut{next: http.DefaultTransport, fn: func() {
			if err := holder.deleteObject(ctx, lockKey); err != nil {
				t.Errorf("failed to free the lock: %v", err)
			}
		}}}
	})
	starter := h.storeWith("node-b", 10*time.Second, client)

	if err := appendStarted(starter, &run); err != nil {
		t.Fatalf("expected the start to take the freed lock, got %v", err)
	}
	if hold, err := starter.lockOwner(ctx, lockKey); err != nil || hold.version != run.StartVersion {
		t.Fatalf("expected the lock held by the new run, got owner %s, err %v", hold.version, err)
	}
}

func TestFailedFinishAttempts(t *testing.T) {
	s := newLeaseHarness(t).store("worker", time.Minute)
	version := ulid.Make()
	first := s.beginFinish(version)
	second := s.beginFinish(version)
	s.settleFinish(version, first)
	if _, state := s.localFinish(version); state != finishInFlight {
		t.Fatal("first failure removed the second attempt")
	}
	s.settleFinish(version, second)
	if _, state := s.localFinish(version); state != finishUnknown {
		t.Fatal("last failure left waiters expecting a local outcome")
	}
}

func TestFinishCleanupAfterEviction(t *testing.T) {
	s := newLeaseHarness(t).store("worker", time.Minute)
	version := ulid.Make()
	winner := s.beginFinish(version)
	loser := s.beginFinish(version)
	s.completeFinish(winner, RunErr{})
	s.settleFinish(version, winner)

	// Evict the only settled entry before the losing attempt's defer runs.
	s.finishMu.Lock()
	s.evictSettledFinish()
	s.finishMu.Unlock()
	replacement := s.beginFinish(version)
	s.settleFinish(version, loser)
	if _, state := s.localFinish(version); state != finishInFlight {
		t.Fatal("delayed cleanup removed the replacement finish")
	}
	s.settleFinish(version, replacement)
	if _, state := s.localFinish(version); state != finishUnknown {
		t.Fatal("replacement cleanup left a finish registered")
	}
}

// TestFinishRecordsAResponseItsCompleteLost verifies a run whose last COMPLETE never reached the
// manifest, which the run goes on past, still answers with that transition's response: the FINISH
// puts it there.
func TestFinishRecordsAResponseItsCompleteLost(t *testing.T) {
	ctx := context.Background()
	for name, last := range map[string]error{"succeeded": nil, "halted": Abort(errors.New("boom"))} {
		t.Run(name, func(t *testing.T) {
			s3 := fake.NewS3(t)
			cfg := &ObjectStorageConfig{Bucket: s3.Bucket(), Client: s3.Client(), WaitPollInterval: time.Millisecond, WaitPollMaxInterval: 10 * time.Millisecond}
			quietLeases(cfg)
			m, err := New(Config{ObjectStorage: cfg, NodeID: "node-1", Logger: slog.New(slog.DiscardHandler)})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { m.Shutdown(5 * time.Second) })
			s := m.store.(*objectStore)

			const want = `{"Status":"second"}`
			start, _, err := m.Register[orderReq, orderResp]("lost-complete").
				Start("one", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
					return NewResponse(&orderResp{Status: "first"}), nil
				}).
				To("two", func(_ context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
					s3.SetFailPut(s.manifestKey(req.Run().StartVersion))
					return NewResponse(&orderResp{Status: "second"}), nil
				}).
				To("three", func(_ context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
					if got := mustManifest(t, s, req.Run().StartVersion).GetLatestResponse(); string(got) != `{"Status":"first"}` {
						t.Errorf("the manifest's response = %q, want the COMPLETE to have failed", got)
					}
					s3.SetFailPut("")
					return nil, last
				}).
				End("done").
				Build(ctx)
			if err != nil {
				t.Fatal(err)
			}
			version, err := start(ctx, "lost-1", NewRequest(&orderReq{}, &orderResp{}))
			if err != nil {
				t.Fatal(err)
			}
			waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			if err := m.Wait(waitCtx, version); !errors.Is(err, last) {
				t.Fatalf("Wait = %v, want %v", err, last)
			}
			if result, err := m.RunResult(ctx, version); err != nil || string(result) != want {
				t.Errorf("RunResult = %q, %v; want %q", result, err, want)
			}
		})
	}
}
