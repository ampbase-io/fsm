package fsm

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"
	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
	"github.com/oklog/ulid/v2"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/protobuf/proto"
)

// sameNodeStore is a second store under s's node name that holds version's lease at the epoch
// the manifest records, as a second process started under one node name does. The fence cannot
// tell the two apart, so a FINISH from one makes the other's a loser: a FINISH that passes the
// fence and meets a manifest settled under another event.
func sameNodeStore(t *testing.T, s *objectStore, bus EventBus, version ulid.ULID) (*objectStore, Run) {
	t.Helper()

	twin, err := newObjectStore(context.Background(), slog.Default(), testInstruments(t), &ObjectStorageConfig{
		Bucket:       s.cfg.Bucket,
		Client:       s.client,
		LeaseTimeout: s.cfg.LeaseTimeout,
	}, s.node, bus, s.queues)
	if err != nil {
		t.Fatalf("failed to create the second store: %v", err)
	}
	t.Cleanup(func() { twin.Close() })

	m := mustManifest(t, s, version)
	token := twin.reserveClaim(version)
	if token == nil || !twin.installLease(token, m.GetLeaseEpoch(), admissionQueue(m)) {
		t.Fatal("failed to install the second store's lease")
	}
	run := runFromManifest(version, m)
	run.token = token
	return twin, run
}

// finishWith appends a FINISH for run halted by cause, or a successful one when cause is nil.
func finishWith(s *objectStore, run Run, cause error) error {
	run.fsmErr = RunErr{}
	if cause != nil {
		run.fsmErr = RunErr{Err: cause, State: "created"}
	}
	_, err := s.Append(context.Background(), run, finishEvent(run, "done"))
	return err
}

// TestFinishFencedBeforeSettled verifies a FINISH from a node whose run a peer took over and
// finished is refused as fenced, not as a loser: the fence is checked before the terminal state.
func TestFinishFencedBeforeSettled(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := context.Background()
	bus := fake.NewBus()
	a := h.busStore("node-a", bus)
	a.cfg.LeaseTimeout = 50 * time.Millisecond
	b := h.store("node-b", 10*time.Second)

	run := startRun(t, a, "fenced-1")
	if err := a.SetRunning(ctx, run); err != nil {
		t.Fatalf("SetRunning: %v", err)
	}
	// Expire a's lease: the manifest carries the expiry a stamped with its own timeout.
	_, err := a.casManifest(ctx, run.StartVersion, func(m *fsmv1.RunManifest) error {
		m.LeaseExpiry = time.Now().Add(-time.Second).UnixMilli()
		return nil
	})
	if err != nil {
		t.Fatalf("failed to expire the lease: %v", err)
	}
	claimed, err := b.claimRuns(ctx, []fsmKey{deployKey})
	if err != nil || len(claimed) != 1 {
		t.Fatalf("expected node-b to claim the expired run, got %v (err=%v)", claimed, err)
	}
	peer := run
	peer.token = claimed[0].resource.token
	winner := Abort(errors.New("the peer's outcome"))
	if err := finishWith(b, peer, winner); err != nil {
		t.Fatalf("the peer's FINISH: %v", err)
	}
	before := mustManifest(t, a, run.StartVersion)

	err = finishWith(a, run, Abort(errors.New("the first owner's outcome")))
	if !errors.Is(err, ErrLeaseLost) || errors.Is(err, errRunSettled) {
		t.Fatalf("the first owner's FINISH returned %v, want ErrLeaseLost", err)
	}
	if owns(a, run.StartVersion) {
		t.Error("the fenced FINISH kept its lease")
	}
	if published(bus, doneSubject(run.StartVersion)) {
		t.Error("the fenced FINISH published done")
	}
	if !proto.Equal(before, mustManifest(t, a, run.StartVersion)) {
		t.Error("the fenced FINISH changed the terminal manifest")
	}
	he, err := a.readHistory(ctx, run.StartVersion)
	if err != nil {
		t.Fatalf("history: %v", err)
	}
	if got := he.GetLastEvent().GetError(); got != winner.Error() {
		t.Errorf("history's last event carries %q, want the peer's %q", got, winner.Error())
	}
}

// TestLosingFinishEndsLease verifies a FINISH that passes the fence and meets a manifest another
// event settled gives up its lease and its queue admission, records nothing, and never becomes
// the outcome a waiter in its process gets.
func TestLosingFinishEndsLease(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := context.Background()
	queues := map[string]int{"deploys": 1}
	a := h.queueStore("worker", 10*time.Second, queues)

	queued := startQueuedRun(t, a, "loser-1", "deploys")
	claimed, won := a.claimEntry(ctx, deployKey, scanOne(t, a))
	if !won {
		t.Fatal("expected the queued run claimed")
	}
	version := queued.StartVersion
	winnerRun := queued
	winnerRun.token = claimed.resource.token
	if err := a.SetRunning(ctx, winnerRun); err != nil {
		t.Fatalf("SetRunning: %v", err)
	}

	bus := fake.NewBus()
	twin, loserRun := sameNodeStore(t, a, bus, version)

	winner := Abort(errors.New("the winner's outcome"))
	if err := finishWith(a, winnerRun, winner); err != nil {
		t.Fatalf("the winning FINISH: %v", err)
	}
	// The winner freed the node's roster entry. The second process admitted the run itself, as
	// its own claim did, so the entry it holds is its own to give back.
	mustAdmit(t, twin, "deploys", version, true)
	before := mustManifest(t, a, version)

	loser := Abort(errors.New("the loser's outcome"))
	if err := finishWith(twin, loserRun, loser); !errors.Is(err, errRunSettled) {
		t.Fatalf("the losing FINISH returned %v, want errRunSettled", err)
	}

	if owns(twin, version) {
		t.Error("the loser kept its lease")
	}
	q, _, err := twin.getQueue(ctx, "deploys")
	if err != nil {
		t.Fatalf("getQueue: %v", err)
	}
	if findJob(q, version) != nil {
		t.Errorf("the loser kept its roster entry: %+v", q.GetJobs())
	}
	if published(bus, doneSubject(version)) {
		t.Error("the loser published done")
	}
	if !proto.Equal(before, mustManifest(t, a, version)) {
		t.Error("the loser changed the terminal manifest")
	}
	he, err := twin.readHistory(ctx, version)
	if err != nil {
		t.Fatalf("history: %v", err)
	}
	if got := he.GetLastEvent().GetError(); got != winner.Error() {
		t.Errorf("history's last event carries %q, want the winner's %q", got, winner.Error())
	}

	puts := h.s3.Puts()
	twin.extendLeases(ctx)
	if got := h.s3.Puts() - puts; got != 0 {
		t.Errorf("a heartbeat pass after the losing FINISH made %d PUTs", got)
	}

	// The loser's process has no winning attempt of its own: a waiter there gets the outcome
	// the manifest records, of the winner's kind and never the loser's.
	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	switch err := twin.WaitRun(waitCtx, version); {
	case errors.Is(err, loser):
		t.Error("a waiter got the loser's outcome")
	case !isA[*AbortError](err) || err.Error() != winner.Error():
		t.Errorf("a waiter got %v, want an abort carrying %q", err, winner.Error())
	}
	// In the winner's process it is the original error.
	if err := a.WaitRun(waitCtx, version); !errors.Is(err, winner) {
		t.Errorf("a waiter in the winner's process got %v, want the original error", err)
	}
}

// TestFinishWithoutManifestEndsLease verifies a FINISH that finds no manifest gives up its lease
// and its queue admission at once, instead of leaving the lease for the next heartbeat to find
// and the roster entry to go stale.
func TestFinishWithoutManifestEndsLease(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := context.Background()
	s := h.queueStore("worker", 10*time.Second, map[string]int{"deploys": 1})

	run := startQueuedRun(t, s, "gone-1", "deploys")
	claimed, won := s.claimEntry(ctx, deployKey, scanOne(t, s))
	if !won {
		t.Fatal("expected the queued run claimed")
	}
	run.token = claimed.resource.token
	if err := s.deleteObject(ctx, s.manifestKey(run.StartVersion)); err != nil {
		t.Fatalf("failed to delete the manifest: %v", err)
	}
	if err := appendFinished(s, run); !errors.Is(err, errRunSettled) {
		t.Fatalf("FINISH without a manifest returned %v, want errRunSettled", err)
	}
	if owns(s, run.StartVersion) {
		t.Error("the lease of a run with no manifest is still held")
	}
	q, _, err := s.getQueue(ctx, "deploys")
	if err != nil {
		t.Fatalf("getQueue: %v", err)
	}
	if findJob(q, run.StartVersion) != nil {
		t.Errorf("the run with no manifest kept its roster entry: %+v", q.GetJobs())
	}
}

// executing reports whether the run's goroutine is still registered with the manager.
func executing(m *Manager, version ulid.ULID) bool {
	_, ok := m.executing(version)
	return ok
}

// awaitStopped waits for the goroutine that executes version to return. A run is not registered
// until some time after its start returns, so its absence alone may mean it has yet to begin:
// ran, which the run's own body raises, is what tells the two apart.
func awaitStopped(t *testing.T, m *Manager, version ulid.ULID, ran *atomic.Int32) {
	t.Helper()
	eventually(t, 5*time.Second, func() bool { return ran.Load() > 0 && !executing(m, version) },
		"the run did not execute and stop")
}

// runsObserved is how many runs the fsm.run.completed counter has counted, whatever their status.
func runsObserved(t *testing.T, metrics map[string]metricdata.Metrics) int64 {
	t.Helper()
	m, ok := metrics["fsm.run.completed"]
	if !ok {
		return 0
	}
	var total int64
	for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
		total += dp.Value
	}
	return total
}

// quietLeases keeps the heartbeat and the claim loop out of a test, so only the run's own
// goroutine can find its run finished.
func quietLeases(cfg *ObjectStorageConfig) {
	cfg.HeartbeatPeriod = time.Hour
	cfg.ClaimInterval = time.Hour
}

// TestLosingFinisherStops verifies a run whose FINISH loses to another's stops there: its
// finalizers are not run again, it observes no outcome, and a waiter gets the winner's.
func TestLosingFinisherStops(t *testing.T) {
	b := newObjectBackendWith(t, quietLeases)
	reader := metricsReader(b)
	m, _ := b.newManager(nil)
	s := m.store.(*objectStore)
	ctx := context.Background()

	var (
		winner    = Abort(errors.New("the winner's outcome"))
		finalized atomic.Int32
	)
	start, _, err := m.Register[orderReq, orderResp]("lose").
		Start("created", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			return nil, nil
		}).
		End("done", WithFinalizers(func(ctx context.Context, req *Request[orderReq, orderResp], _ RunErr) {
			if finalized.Add(1) != 1 {
				return
			}
			// A second process under this node's name finishes the run first.
			twin, run := sameNodeStore(t, s, nil, req.Run().StartVersion)
			if err := finishWith(twin, run, winner); err != nil {
				t.Errorf("the winning FINISH: %v", err)
			}
		})).
		Build(ctx)
	if err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}
	version, err := start(ctx, "lose-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("failed to start FSM: %v", err)
	}

	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := m.Wait(waitCtx, version); !isA[*AbortError](err) || err.Error() != winner.Error() {
		t.Fatalf("Wait = %v, want an abort carrying %q", err, winner.Error())
	}
	eventually(t, 5*time.Second, func() bool { return !executing(m, version) && !owns(s, version) },
		"the losing run's goroutine did not stop and give up its lease")

	// A retry of the finisher would come within its first backoff, 100 ms at most 150 ms.
	time.Sleep(400 * time.Millisecond)
	if got := finalized.Load(); got != 1 {
		t.Errorf("finalizers ran %d times, want once", got)
	}
	if got := runsObserved(t, collect(t, reader)); got != 0 {
		t.Errorf("the losing node observed %d run outcomes, want none: the outcome is the winner's to observe", got)
	}
}

// TestSettledRunStopsMidRun verifies a run that finds itself finished when it records a
// transition stops before the next one.
func TestSettledRunStopsMidRun(t *testing.T) {
	b := newObjectBackendWith(t, quietLeases)
	reader := metricsReader(b)
	m, _ := b.newManager(nil)
	s := m.store.(*objectStore)
	ctx := context.Background()

	var (
		winner    = Abort(errors.New("the winner's outcome"))
		created   atomic.Int32
		next      atomic.Int32
		finalized atomic.Int32
	)
	start, _, err := m.Register[orderReq, orderResp]("settled").
		Start("created", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			created.Add(1)
			twin, run := sameNodeStore(t, s, nil, req.Run().StartVersion)
			return nil, finishWith(twin, run, winner)
		}).
		To("next", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			next.Add(1)
			return nil, nil
		}).
		End("done", WithFinalizers(func(ctx context.Context, req *Request[orderReq, orderResp], _ RunErr) {
			finalized.Add(1)
		})).
		Build(ctx)
	if err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}
	version, err := start(ctx, "settled-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("failed to start FSM: %v", err)
	}

	awaitStopped(t, m, version, &created)
	if got := next.Load(); got != 0 {
		t.Errorf("the next transition ran %d times after the run was found finished", got)
	}
	if got := finalized.Load(); got != 0 {
		t.Errorf("finalizers ran %d times on the node that did not finish the run", got)
	}
	if got := runsObserved(t, collect(t, reader)); got != 0 {
		t.Errorf("the node observed %d run outcomes, want none", got)
	}
}

// TestRefusedErrorAppendStopsRetries verifies a transition whose failed attempt cannot record
// its ERROR event, because the run finished elsewhere or its lease is gone, is not attempted
// again: the run stops on this node as it does for any other refused write, with no finalizer,
// no further transition and no run outcome observed.
func TestRefusedErrorAppendStopsRetries(t *testing.T) {
	for _, tc := range []struct {
		name string
		// refuse arranges, from inside the body, for the run's next append to be refused.
		refuse func(t *testing.T, s *objectStore, run Run)
	}{
		{name: "the run finished elsewhere", refuse: func(t *testing.T, s *objectStore, run Run) {
			twin, twinRun := sameNodeStore(t, s, nil, run.StartVersion)
			if err := finishWith(twin, twinRun, Abort(errors.New("the winner's outcome"))); err != nil {
				t.Errorf("the other writer's FINISH: %v", err)
			}
		}},
		{name: "the lease is lost", refuse: func(t *testing.T, s *objectStore, run Run) {
			s.advance(run.token.(*acquisition), leaseLost)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newObjectBackendWith(t, quietLeases)
			reader := metricsReader(b)
			m, _ := b.newManager(nil)
			s := m.store.(*objectStore)
			ctx := context.Background()

			var attempts, next, finalized atomic.Int32
			start, _, err := m.Register[orderReq, orderResp]("refused").
				Start("created", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
					if attempts.Add(1) == 1 {
						tc.refuse(t, s, req.Run())
					}
					return nil, errors.New("try again")
				}).
				To("next", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
					next.Add(1)
					return nil, nil
				}).
				End("done", WithFinalizers(func(ctx context.Context, req *Request[orderReq, orderResp], _ RunErr) {
					finalized.Add(1)
				})).
				Build(ctx)
			if err != nil {
				t.Fatalf("failed to build FSM: %v", err)
			}
			version, err := start(ctx, "refused-1", NewRequest(&orderReq{}, &orderResp{}))
			if err != nil {
				t.Fatalf("failed to start FSM: %v", err)
			}

			awaitStopped(t, m, version, &attempts)
			if got := attempts.Load(); got != 1 {
				t.Errorf("the body ran %d times, want exactly 1", got)
			}
			if got := next.Load(); got != 0 {
				t.Errorf("the next transition ran %d times", got)
			}
			if got := finalized.Load(); got != 0 {
				t.Errorf("finalizers ran %d times on a node the run is not on", got)
			}
			if got := runsObserved(t, collect(t, reader)); got != 0 {
				t.Errorf("the node observed %d run outcomes, want none", got)
			}
		})
	}
}

// TestCancelDoesNotOverrideSettledRun verifies a run found finished while recording a failed
// attempt stops as finished even when an operator's cancel lands during that same append. Taken
// for the run's outcome, the cancel would have this node record a CANCEL and run the finalizers
// of a run another writer finished; a storage failure on the CANCEL is what would keep it from
// finding that out.
func TestCancelDoesNotOverrideSettledRun(t *testing.T) {
	ctx := context.Background()
	s3 := fake.NewS3(t)
	reader := sdkmetric.NewManualReader()
	cfg := &ObjectStorageConfig{Bucket: s3.Bucket(), Client: s3.Client()}
	quietLeases(cfg)
	m, err := New(Config{
		ObjectStorage: cfg,
		NodeID:        "node-1",
		MeterProvider: sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)),
	})
	if err != nil {
		t.Fatalf("failed to create the manager: %v", err)
	}
	t.Cleanup(func() { m.Shutdown(5 * time.Second) })
	s := m.store.(*objectStore)

	var (
		attempts, refused, finalized, later atomic.Int32
		isEvent                             = func(key string) bool { return strings.Contains(key, "/events/") }
	)
	// The next event the run records is its ERROR. While it is on its way in, the cancel reaches
	// the run's context and then the other writer finishes the run. The first event after that,
	// were there one, would be the CANCEL, and it fails.
	interfere := func(version ulid.ULID) {
		s3.SetPrePut(func(key string) {
			if !isEvent(key) {
				return
			}
			s3.SetPrePut(nil)
			if err := m.Cancel(ctx, version, "operator"); err != nil {
				t.Errorf("Cancel: %v", err)
			}
			twin, run := sameNodeStore(t, s, nil, version)
			if err := finishWith(twin, run, Abort(errors.New("the winner's outcome"))); err != nil {
				t.Errorf("the other writer's FINISH: %v", err)
			}
			refused.Add(1)
			s3.SetPrePut(func(key string) {
				if !isEvent(key) {
					return
				}
				if later.Add(1) == 1 {
					s3.SetFailPut(key)
				}
			})
		})
	}

	start, _, err := m.Register[orderReq, orderResp]("override").
		Start("created", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			if attempts.Add(1) == 1 {
				interfere(req.Run().StartVersion)
			}
			return nil, errors.New("try again")
		}).
		End("done", WithFinalizers(func(ctx context.Context, req *Request[orderReq, orderResp], _ RunErr) {
			finalized.Add(1)
		})).
		Build(ctx)
	if err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}
	version, err := start(ctx, "override-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("failed to start FSM: %v", err)
	}

	awaitStopped(t, m, version, &attempts)
	if got := refused.Load(); got != 1 {
		t.Fatalf("the run was canceled and finished under its ERROR event %d times, want 1", got)
	}
	if got := attempts.Load(); got != 1 {
		t.Errorf("the body ran %d times, want 1", got)
	}
	if got := finalized.Load(); got != 0 {
		t.Errorf("finalizers ran %d times on the node that did not finish the run", got)
	}
	if got := later.Load(); got != 0 {
		t.Errorf("the losing execution tried to record %d events after it was refused, want none", got)
	}
	if got := runsObserved(t, collect(t, reader)); got != 0 {
		t.Errorf("the node observed %d run outcomes, want none", got)
	}
	if got := recordedRunErr(mustManifest(t, s, version)); got.Err == nil || got.Err.Error() != "the winner's outcome" {
		t.Errorf("the run's outcome is %v, want the winner's", got.Err)
	}
}
