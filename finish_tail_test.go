package fsm

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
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

// TestLostLeaseIsLogged verifies the heartbeat that finds a peer holding an executing run's lease
// says so, once: the sweep that then stops the run cannot, and the passes after it find no lease.
func TestLostLeaseIsLogged(t *testing.T) {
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

	warned := 0
	for _, line := range logs.lines() {
		if strings.Contains(line, "level=WARN") && strings.Contains(line, `msg="run lease lost"`) {
			warned++
		}
	}
	if warned != 1 {
		t.Errorf("the lost lease was logged %d times, want once:\n%s", warned, strings.Join(logs.lines(), "\n"))
	}
}
