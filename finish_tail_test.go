package fsm

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"
	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/oklog/ulid/v2"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

// checkFinishedRunLogs asserts no captured line calls a run that finished here lost or stopped.
func checkFinishedRunLogs(t *testing.T, logs *logCapture) {
	t.Helper()
	for _, line := range logs.lines() {
		if strings.Contains(line, "lease lost") || strings.Contains(line, "run stopped") {
			t.Errorf("a finished run was logged as lost or stopped: %s", line)
		}
	}
}

// TestSweepBehindFinishKeepsOutcome verifies a heartbeat pass that meets a run between its FINISH
// and the return of its goroutine costs it nothing: the lease is gone because the run finished,
// so its outcome is still observed, once, and nothing is logged as lost.
func TestSweepBehindFinishKeepsOutcome(t *testing.T) {
	aborted := Abort(errors.New("stop here"))
	for _, tc := range []struct {
		name string
		body error
		// behind picks the request of the FINISH whose answer the pass comes in ahead of.
		behind func(req *http.Request, terminal bool) bool
	}{
		{name: "before the commit is confirmed", behind: func(_ *http.Request, terminal bool) bool { return terminal }},
		{name: "before the commit of a halted run is confirmed", body: aborted, behind: func(_ *http.Request, terminal bool) bool { return terminal }},
		{name: "during the cleanup", behind: func(req *http.Request, _ bool) bool { return strings.Contains(req.URL.Path, "/history/") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			bucket := fake.NewS3(t)
			reader := sdkmetric.NewManualReader()
			logs := &logCapture{}

			var (
				m      *Manager
				passes atomic.Int32
			)
			do := func(req *http.Request) (*http.Response, error) {
				manifest, err := putManifest(req)
				if err != nil {
					return nil, err
				}
				resp, err := http.DefaultClient.Do(req)
				if req.Method == http.MethodPut && tc.behind(req, manifestTerminal(manifest)) {
					passes.Add(1)
					s := m.store.(*objectStore)
					s.extendLeases(ctx)
					m.cancelUnleased(s)
				}
				return resp, err
			}
			cfg := &ObjectStorageConfig{
				Bucket: bucket.Bucket(),
				Client: s3.New(bucket.Client().Options(), func(o *s3.Options) {
					o.HTTPClient = smithyhttp.ClientDoFunc(do)
				}),
			}
			quietLeases(cfg)
			m, err := New(Config{
				ObjectStorage: cfg,
				NodeID:        "node-1",
				Logger:        slog.New(slog.NewTextHandler(logs, nil)),
				MeterProvider: sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)),
			})
			if err != nil {
				t.Fatalf("failed to create the manager: %v", err)
			}
			t.Cleanup(func() { m.Shutdown(5 * time.Second) })

			var ran atomic.Int32
			start, _, err := m.Register[orderReq, orderResp]("swept").
				Start("created", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
					ran.Add(1)
					return nil, tc.body
				}).
				End("done").
				Build(ctx)
			if err != nil {
				t.Fatalf("failed to build FSM: %v", err)
			}
			version, err := start(ctx, "swept-1", NewRequest(&orderReq{}, &orderResp{}))
			if err != nil {
				t.Fatalf("failed to start FSM: %v", err)
			}
			awaitStopped(t, m, version, &ran)

			if got := passes.Load(); got != 1 {
				t.Fatalf("%d heartbeat passes ran behind the FINISH, want 1", got)
			}
			if err := m.Wait(ctx, version); !errors.Is(err, tc.body) {
				t.Errorf("Wait = %v, want %v", err, tc.body)
			}
			if got := runsObserved(t, collect(t, reader)); got != 1 {
				t.Errorf("the run's outcome was observed %d times, want once", got)
			}
			checkFinishedRunLogs(t, logs)
		})
	}
}

// TestShutdownBehindFinishKeepsOutcome verifies the same of a shutdown, which either backend can
// meet there: the FINISH is recorded, so nothing resumes the run and no other node observes it.
func TestShutdownBehindFinishKeepsOutcome(t *testing.T) {
	runBackends(t, testShutdownBehindFinishKeepsOutcome)
}

func testShutdownBehindFinishKeepsOutcome(t *testing.T, b *backend) {
	ctx := context.Background()
	reader := sdkmetric.NewManualReader()
	logs := &logCapture{}
	b.configureManager = func(cfg *Config) {
		cfg.Logger = slog.New(slog.NewTextHandler(logs, nil))
		cfg.MeterProvider = sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	}
	m, stop := b.newManager(nil)
	// The finisher's own span ends after its FINISH is recorded and before the run loop goes on.
	tracer := newParkingTracer(t, "done")
	m.tracer = tracer

	start, _, err := m.Register[orderReq, orderResp]("closing").
		Start("created", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			return nil, nil
		}).
		End("done").
		Build(ctx)
	if err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}
	version, err := start(ctx, "closing-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("failed to start FSM: %v", err)
	}
	within(t, tracer.parked, 5*time.Second, "the finisher's span to end")
	if err := m.Wait(ctx, version); err != nil {
		t.Fatalf("Wait = %v, want the run finished", err)
	}

	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		stop()
	}()
	// Shutdown closes done once it has stopped every run.
	within(t, m.done, 5*time.Second, "the shutdown to stop the runs")
	tracer.resume()
	within(t, stopped, 10*time.Second, "the shutdown")

	if got := runsObserved(t, collect(t, reader)); got != 1 {
		t.Errorf("the run's outcome was observed %d times, want once", got)
	}
	checkFinishedRunLogs(t, logs)
}

// lostLeaseLines counts the warnings that a lease was lost.
func lostLeaseLines(logs *logCapture) int {
	warned := 0
	for _, line := range logs.lines() {
		if strings.Contains(line, "level=WARN") && strings.Contains(line, `msg="run lease lost"`) {
			warned++
		}
	}
	return warned
}

// TestLostLeaseIsLogged verifies the heartbeat that finds a peer holding an executing run's lease
// says so, once: the sweep that then stops the run cannot, and the passes after it find no lease.
// A lease this node gave up itself while the pass was under way is not a lost one.
func TestLostLeaseIsLogged(t *testing.T) {
	t.Run("taken by a peer", testLeaseTakenByPeer)
	for _, tc := range []struct {
		name string
		// giveUp ends s's lease on run.
		giveUp func(t *testing.T, h *leaseHarness, s *objectStore, run Run)
	}{
		{name: "given back by an unconfirmed FINISH", giveUp: func(t *testing.T, h *leaseHarness, s *objectStore, run Run) {
			if !s.beginExecution(run.token) {
				t.Error("failed to take the slot for the execution")
			}
			failManifestPut(h.s3)
			err := finishWith(s, run, nil)
			h.s3.SetPrePut(nil)
			h.s3.SetFailPut("")
			if !errors.Is(err, ErrLeaseLost) {
				t.Errorf("the unconfirmed FINISH returned %v, want ErrLeaseLost", err)
			}
		}},
		{name: "given back by a failed resume", giveUp: func(t *testing.T, _ *leaseHarness, s *objectStore, run Run) {
			if err := s.ForgetRun(run); err != nil {
				t.Errorf("ForgetRun: %v", err)
			}
		}},
		{name: "given back by a start that was not recorded", giveUp: func(t *testing.T, h *leaseHarness, s *objectStore, run Run) {
			failManifestPut(h.s3)
			err := s.SetRunning(context.Background(), run)
			h.s3.SetPrePut(nil)
			h.s3.SetFailPut("")
			if !errors.Is(err, ErrLeaseLost) {
				t.Errorf("SetRunning returned %v, want ErrLeaseLost", err)
			}
		}},
		{name: "released by a shutdown", giveUp: func(_ *testing.T, _ *leaseHarness, s *objectStore, _ Run) {
			s.releaseLeases(context.Background())
		}},
	} {
		t.Run(tc.name, func(t *testing.T) { testLeaseGivenUp(t, tc.giveUp) })
	}
}

func testLeaseGivenUp(t *testing.T, giveUp func(*testing.T, *leaseHarness, *objectStore, Run)) {
	h := newLeaseHarness(t)
	reads := &manifestReads{}
	s := h.faultyStore("worker", nil, nil, reads)
	logs := &logCapture{}
	s.logger = slog.New(slog.NewTextHandler(logs, nil))
	reader := sdkmetric.NewManualReader()
	instruments, err := newInstruments(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("fsm"))
	if err != nil {
		t.Fatalf("failed to create instruments: %v", err)
	}
	s.instruments = instruments

	run := startRun(t, s, "given-up-1")
	// The pass has listed the lease as held and is on its way to read the run's manifest.
	passes := 0
	reads.arm(func(n int) bool {
		if n == 1 {
			passes++
			giveUp(t, h, s, run)
		}
		return false
	})
	s.extendLeases(context.Background())
	reads.armed.Store(false)

	if passes != 1 {
		t.Fatalf("the lease was given up %d times during the pass, want once", passes)
	}
	if owner := mustManifest(t, s, run.StartVersion).GetOwnerNode(); owner != "" || owns(s, run.StartVersion) {
		t.Fatalf("the lease was not given up: the manifest names %q", owner)
	}
	if got := lostLeaseLines(logs); got != 0 {
		t.Errorf("a lease this node gave up was logged as lost %d times:\n%s", got, strings.Join(logs.lines(), "\n"))
	}
	if got := counterValue(t, collect(t, reader), "fsm.lease.renewals", attrLeaseResult, "lost"); got != 0 {
		t.Errorf("a lease this node gave up was counted as lost %d times", got)
	}
}

func testLeaseTakenByPeer(t *testing.T) {
	ctx := context.Background()
	b := newObjectBackendWith(t, quietLeases)
	logs := &logCapture{}
	b.configureManager = func(cfg *Config) { cfg.Logger = slog.New(slog.NewTextHandler(logs, nil)) }
	m, _ := b.newManager(nil)
	s := m.store.(*objectStore)

	entered, unblock := make(chan struct{}, 1), make(chan struct{})
	start := blockingFSM(t, m, "robbed", entered, unblock)
	version, err := start(ctx, "robbed-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("failed to start FSM: %v", err)
	}
	within(t, entered, 5*time.Second, "the run to execute")

	peerTakesOver(t, s, version)
	for range 2 {
		s.extendLeases(ctx)
		m.cancelUnleased(s)
	}
	eventually(t, 5*time.Second, func() bool { return !executing(m, version) }, "the run without a lease did not stop")

	if got := lostLeaseLines(logs); got != 1 {
		t.Errorf("the lost lease was logged %d times, want once:\n%s", got, strings.Join(logs.lines(), "\n"))
	}
}

// outrunFSM is an FSM whose finalizer has another writer finish the run first. finalized counts
// the finalizer's runs, and tracer holds the finisher once its own FINISH is answered.
type outrunFSM struct {
	start     Start[orderReq, orderResp]
	finalized atomic.Int32
	tracer    *parkingTracer
}

func newOutrunFSM(t *testing.T, m *Manager, finishFirst func(ctx context.Context, run Run)) *outrunFSM {
	t.Helper()
	f := &outrunFSM{tracer: newParkingTracer(t, "done")}
	m.tracer = f.tracer
	start, _, err := m.Register[orderReq, orderResp]("outrun").
		Start("created", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			return nil, nil
		}).
		End("done", WithFinalizers(func(ctx context.Context, req *Request[orderReq, orderResp], _ RunErr) {
			if f.finalized.Add(1) == 1 {
				finishFirst(ctx, req.Run())
			}
		})).
		Build(context.Background())
	if err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}
	f.start = start
	return f
}

// check drives a run to its end and asserts its execution counted for nothing: no outcome
// observed, no finalizer run again, and a waiter given the winner's outcome. behind runs while
// the finisher is held.
func (f *outrunFSM) check(t *testing.T, m *Manager, reader *sdkmetric.ManualReader, winner error, behind func()) {
	t.Helper()
	ctx := context.Background()

	version, err := f.start(ctx, "outrun-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("failed to start FSM: %v", err)
	}
	within(t, f.tracer.parked, 5*time.Second, "the finisher's span to end")
	behind()
	f.tracer.resume()
	// The parked finisher shows the run is registered, so its absence can only mean it returned.
	eventually(t, 5*time.Second, func() bool { return !executing(m, version) }, "the outrun run did not stop")

	if got := runsObserved(t, collect(t, reader)); got != 0 {
		t.Errorf("an execution whose FINISH did not settle the run observed %d outcomes, want none", got)
	}
	if got := f.finalized.Load(); got != 1 {
		t.Errorf("the finalizer ran %d times, want once", got)
	}
	if err := m.Wait(ctx, version); !isA[*AbortError](err) || err.Error() != winner.Error() {
		t.Errorf("Wait = %v, want an abort carrying %q", err, winner)
	}
}

// TestArchivedWinnerLeavesNoOutcome verifies a FINISH that finds a compact record, because the one
// that beat it has been archived already, is a loser as any other: a stop behind it or not, its
// execution observes no outcome.
func TestArchivedWinnerLeavesNoOutcome(t *testing.T) {
	for _, swept := range []bool{true, false} {
		t.Run(fmt.Sprintf("swept=%t", swept), func(t *testing.T) {
			b := newObjectBackendWith(t, quietLeases)
			reader := metricsReader(b)
			m, _ := b.newManager(nil)
			s := m.store.(*objectStore)
			winner := Abort(errors.New("the winner's outcome"))

			f := newOutrunFSM(t, m, func(ctx context.Context, run Run) {
				twin, other := sameNodeStore(t, s, nil, run.StartVersion)
				if err := finishWith(twin, other, winner); err != nil {
					t.Errorf("the winning FINISH: %v", err)
				}
				marker := twin.parseMarker(markerOf(t, twin, run.StartVersion))
				if result, err := twin.archiveRun(ctx, marker); err != nil || result != archiveCompacted {
					t.Errorf("archiving the run: %s, %v", result, err)
				}
			})
			f.check(t, m, reader, winner, func() {
				if swept {
					m.cancelUnleased(s)
				}
			})
		})
	}
}

// TestFinishedElsewhereLeavesNoOutcome verifies the same on both backends of a run its own store
// finished under the execution: the FINISH that follows records nothing, and says so.
func TestFinishedElsewhereLeavesNoOutcome(t *testing.T) {
	runBackends(t, testFinishedElsewhereLeavesNoOutcome)
}

func testFinishedElsewhereLeavesNoOutcome(t *testing.T, b *backend) {
	reader := metricsReader(b)
	m, _ := b.newManager(nil)
	winner := Abort(errors.New("the winner's outcome"))
	f := newOutrunFSM(t, m, func(ctx context.Context, run Run) {
		run.fsmErr = RunErr{Err: winner, State: "created"}
		if _, err := m.store.Append(ctx, run, finishEvent(run, "done")); err != nil {
			t.Errorf("the winning FINISH: %v", err)
		}
	})
	f.check(t, m, reader, winner, func() {})
}

// TestSettleOfArchivedRunIsNoFailure verifies a cancel that takes a run nobody started, and finds
// it finished and archived by the time it records the cancel, has nothing to do: that is no
// failure on the object backend, whose sweep would log it, and an unknown run on BoltDB, as for
// any other finished one.
func TestSettleOfArchivedRunIsNoFailure(t *testing.T) {
	ctx := context.Background()
	cause := &CancelError{Reason: "not needed"}

	t.Run("object", func(t *testing.T) {
		h := newLeaseHarness(t)
		reads := &manifestReads{}
		s := h.faultyStore("worker", nil, nil, reads)
		run := startRun(t, s, "settle-1")
		deleted := false
		reads.arm(func(n int) bool {
			// The first read finds the run pending; the second is its FINISH's.
			if n != 2 {
				return false
			}
			deleted = true
			if err := s.deleteObject(ctx, s.manifestKey(run.StartVersion)); err != nil {
				t.Errorf("failed to delete the manifest: %v", err)
			}
			return false
		})
		if err := s.cancelOwnedRun(ctx, run.token, cause); err != nil {
			t.Errorf("cancelOwnedRun = %v, want nil", err)
		}
		if !deleted {
			t.Error("the manifest was not deleted under the settle")
		}
		if got := slot(s, run.StartVersion); got != leaseFree {
			t.Errorf("slot is %v, want leaseFree", got)
		}
	})

	t.Run("bolt", func(t *testing.T) {
		m, _ := newBoltBackend(t).newManager(nil)
		s := m.store.(*boltStore)
		// A row waiting to start, for a run no ACTIVE entry names.
		run := Run{ID: "settle-1", StartVersion: ulid.Make(), Action: "outrun", TypeName: "orderReq", ResourceName: "orderReq"}
		txn := s.memDB.Txn(true)
		if err := txn.Insert(fsmTable, runSnapshot{Run: run, State: fsmv1.RunState_RUN_STATE_PENDING}); err != nil {
			t.Fatalf("failed to plant the row: %v", err)
		}
		txn.Commit()
		if err := m.Cancel(ctx, run.StartVersion, cause.Reason); !errors.Is(err, ErrFsmNotFound) {
			t.Errorf("Cancel = %v, want ErrFsmNotFound", err)
		}
	})
}
