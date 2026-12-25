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
	"google.golang.org/protobuf/proto"
)

// failHistoryWrites fails every history PUT until the returned restore is called, and counts
// them.
func failHistoryWrites(s3 *fake.S3) (attempts *atomic.Int32, restore func()) {
	attempts = &atomic.Int32{}
	s3.SetPrePut(func(key string) {
		if !strings.Contains(key, "/history/") {
			s3.SetFailPut("")
			return
		}
		attempts.Add(1)
		s3.SetFailPut(key)
	})
	return attempts, func() {
		s3.SetPrePut(nil)
		s3.SetFailPut("")
	}
}

// finishEvents counts the FINISH events stored for run.
func finishEvents(t *testing.T, s *objectStore, run Run) int {
	t.Helper()
	ctx := context.Background()

	keys, err := s.listKeys(ctx, s.eventPrefix(run.ID, run.Action, run.StartVersion))
	if err != nil {
		t.Fatalf("listing the run's events: %v", err)
	}
	finishes := 0
	for _, key := range keys {
		body, _, err := s.getObject(ctx, key)
		if err != nil {
			t.Fatalf("reading event %s: %v", key, err)
		}
		var event fsmv1.StateEvent
		if err := proto.Unmarshal(body, &event); err != nil {
			t.Fatalf("decoding event %s: %v", key, err)
		}
		if event.GetType() == fsmv1.EventType_EVENT_TYPE_FINISH {
			finishes++
		}
	}
	return finishes
}

// TestFailedCleanupDoesNotRepeatFinalizers verifies a run whose FINISH is committed is finished
// for its finisher too, whatever becomes of the cleanup after it: a history record that cannot be
// written is logged and counted, not returned to a retry that would run the finalizers again on
// a run that already has its outcome.
func TestFailedCleanupDoesNotRepeatFinalizers(t *testing.T) {
	halt := Abort(errors.New("stop here"))
	for _, tc := range []struct {
		name   string
		body   error
		status string
	}{
		{name: "a run that succeeded", status: "ok"},
		{name: "a run that halted", body: halt, status: "abort"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			s3 := fake.NewS3(t)
			reader := sdkmetric.NewManualReader()
			logs := &logCapture{}
			cfg := &ObjectStorageConfig{
				Bucket:              s3.Bucket(),
				Client:              s3.Client(),
				WaitPollInterval:    time.Millisecond,
				WaitPollMaxInterval: 10 * time.Millisecond,
			}
			// A heartbeat that sweeps the run between its FINISH and its last step stops it before
			// it observes its outcome, and one's PUT would clear the fault armed for the record.
			quietLeases(cfg)
			m, err := New(Config{
				ObjectStorage: cfg,
				NodeID:        "node-1",
				Logger:        slog.New(slog.NewTextHandler(logs, nil)),
				MeterProvider: sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader), sdkmetric.WithView(durationView)),
			})
			if err != nil {
				t.Fatalf("failed to create the manager: %v", err)
			}
			t.Cleanup(func() { m.Shutdown(5 * time.Second) })
			s := m.store.(*objectStore)

			var (
				finalized atomic.Int32
				run       atomic.Pointer[Run]
			)
			start, _, err := m.Register[orderReq, orderResp]("cleanup").
				Start("created", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
					r := req.Run()
					run.Store(&r)
					return NewResponse(&orderResp{Status: "ok"}), tc.body
				}).
				End("done", WithFinalizers(func(ctx context.Context, req *Request[orderReq, orderResp], _ RunErr) {
					finalized.Add(1)
				})).
				Build(ctx)
			if err != nil {
				t.Fatalf("failed to build FSM: %v", err)
			}

			historyWrites, restore := failHistoryWrites(s3)
			defer restore()
			version, err := start(ctx, "cleanup-1", NewRequest(&orderReq{}, &orderResp{}))
			if err != nil {
				t.Fatalf("failed to start FSM: %v", err)
			}

			waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			if err := m.Wait(waitCtx, version); !errors.Is(err, tc.body) {
				t.Fatalf("Wait = %v, want the run's outcome %v", err, tc.body)
			}
			eventually(t, 5*time.Second, func() bool { _, running := m.executing(version); return !running },
				"the finished run's goroutine did not return")
			// Long enough for the retry's first backoff, had the finisher been handed an error.
			time.Sleep(300 * time.Millisecond)

			if got := finalized.Load(); got != 1 {
				t.Errorf("finalizers ran %d times, want exactly 1", got)
			}
			if got := historyWrites.Load(); got != 1 {
				t.Errorf("the history record was attempted %d times, want 1", got)
			}
			if got := finishEvents(t, s, *run.Load()); got != 1 {
				t.Errorf("%d FINISH events are stored, want 1", got)
			}
			if tc.body == nil {
				const want = `{"Status":"ok"}`
				if result, err := m.RunResult(ctx, version); err != nil || string(result) != want {
					t.Errorf("RunResult = %q, %v; want %q", result, err, want)
				}
			}

			metrics := collect(t, reader)
			if got := counterValue(t, metrics, "fsm.run.cleanup.failures", attrCleanupStep, cleanupHistory); got != 1 {
				t.Errorf("fsm.run.cleanup.failures{history} = %d, want 1", got)
			}
			if got := counterValue(t, metrics, "fsm.run.completed", attrStatus, tc.status); got != 1 {
				t.Errorf("the run's outcome was observed %d times, want 1", got)
			}
			if !strings.Contains(strings.Join(logs.lines(), "\n"), "failed to write history record") {
				t.Error("the failed history write was not logged")
			}

			// The record is missing, and what reads it is not: History answers from the terminal
			// manifest until the archive loop's verify step writes the record.
			if _, err := s.readHistory(ctx, version); !errors.Is(err, ErrFsmNotFound) {
				t.Fatalf("readHistory = %v, want the record missing", err)
			}
			he, err := m.store.History(ctx, version)
			if err != nil || he.GetLastEvent().GetType() != fsmv1.EventType_EVENT_TYPE_FINISH {
				t.Fatalf("History = %v, %v; want the run's record from its manifest", he, err)
			}
			restore()
			if err := s.ensureHistory(ctx, version, mustManifest(t, s, version)); err != nil {
				t.Fatalf("the archive loop's history repair: %v", err)
			}
			if _, err := s.readHistory(ctx, version); err != nil {
				t.Errorf("the history record was not repaired: %v", err)
			}
		})
	}
}

// TestEveryFailedCleanupStepLeavesTheFinish verifies a FINISH succeeds with every step after its
// commit failing, that each failed step is counted under its own name, and that one failure does
// not skip the steps after it.
//
// A child's link is deleted only once its completion entry is written, so the two cannot fail in
// one run.
func TestEveryFailedCleanupStepLeavesTheFinish(t *testing.T) {
	for _, childStep := range []string{cleanupCompletionEntry, cleanupChildLink} {
		t.Run(childStep, func(t *testing.T) { testFailedCleanupSteps(t, childStep) })
	}
}

func testFailedCleanupSteps(t *testing.T, childStep string) {
	ctx := context.Background()
	s3 := fake.NewS3(t)
	reader := sdkmetric.NewManualReader()
	instruments, err := newInstruments(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("fsm"))
	if err != nil {
		t.Fatalf("failed to create instruments: %v", err)
	}
	const key = "worker"
	s, err := newObjectStore(ctx, slog.New(slog.DiscardHandler), instruments, &ObjectStorageConfig{
		Bucket:       s3.Bucket(),
		Client:       s3.ClientAs(key),
		LeaseTimeout: time.Minute,
	}, "node-a", nil, map[string]int{"q": 1}, defaultDrainTimeout)
	if err != nil {
		t.Fatalf("building the store: %v", err)
	}
	t.Cleanup(func() { s.Close() })

	run := startQueuedChild(t, s, "cleanup-all", "q", ulid.Make())
	claimed, won := s.claimEntry(ctx, deployKey, scanOne(t, s), verdicts{})
	if !won {
		t.Fatal("the queued run was not claimed")
	}
	run.token = claimed.resource.token
	if err := s.SetRunning(ctx, run); err != nil {
		t.Fatalf("SetRunning: %v", err)
	}

	// The lock, the sentinel and the link are deletes; the history record, the completion entry and
	// the roster are writes.
	completion := s.completionKey(run.Parent, run.StartVersion)
	s3.DenyDeletes(key, s.key("locks")+"/", s.key("cancel")+"/", s.key("children")+"/")
	s3.SetPrePut(func(key string) {
		if strings.Contains(key, "/history/") || key == s.queueKey("q") || key == completion && childStep == cleanupCompletionEntry {
			s3.SetFailPut(key)
			return
		}
		s3.SetFailPut("")
	})

	run.fsmErr = RunErr{Err: halt(&CancelError{}), State: "created"}
	if _, err := s.Append(ctx, run, finishEvent(run, "done")); err != nil {
		t.Fatalf("the FINISH committed and its append returned %v", err)
	}
	if m := mustManifest(t, s, run.StartVersion); !manifestTerminal(m) {
		t.Fatalf("the run's status is %v, want it finished", m.GetStatus())
	}
	metrics := collect(t, reader)
	for _, step := range []string{cleanupLock, cleanupCancelSentinel, cleanupHistory, childStep, cleanupQueueSlot} {
		if got := counterValue(t, metrics, "fsm.run.cleanup.failures", attrCleanupStep, step); got != 1 {
			t.Errorf("fsm.run.cleanup.failures{%s} = %d, want 1", step, got)
		}
	}
}
