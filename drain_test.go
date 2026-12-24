package fsm

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"
	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

// drainHarness is a manager with a short DrainTimeout, a queue of one, and its reports.
type drainHarness struct {
	*Manager
	t      *testing.T
	stop   func()
	reader *sdkmetric.ManualReader

	mu  sync.Mutex
	log bytes.Buffer
}

func (h *drainHarness) Write(p []byte) (int, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.log.Write(p)
}

const testDrainTimeout = 50 * time.Millisecond

func newDrainHarness(t *testing.T, b *backend) *drainHarness {
	h := &drainHarness{t: t, reader: sdkmetric.NewManualReader()}
	b.configureManager = func(cfg *Config) {
		cfg.DrainTimeout = testDrainTimeout
		cfg.Logger = slog.New(slog.NewTextHandler(h, nil))
		cfg.MeterProvider = sdkmetric.NewMeterProvider(sdkmetric.WithReader(h.reader))
	}
	h.Manager, h.stop = b.newManager(map[string]int{"jobs": 1})
	return h
}

// begin starts a run and returns once its body, a transition or a finalizer, is executing.
func (h *drainHarness) begin(body func(context.Context) error, finalizer func(context.Context), opts ...StartOptionsFn) ulid.ULID {
	h.t.Helper()
	ctx := context.Background()
	entered := make(chan struct{}, 8)
	start, _, err := h.Register[orderReq, orderResp]("drain").
		Start("work", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			entered <- struct{}{}
			return nil, body(ctx)
		}).
		End("done", WithFinalizers(func(ctx context.Context, _ *Request[orderReq, orderResp], _ RunErr) { finalizer(ctx) })).
		Build(ctx)
	if err != nil {
		h.t.Fatalf("failed to build the FSM: %v", err)
	}
	run, err := start(ctx, "drain-1", NewRequest(&orderReq{}, &orderResp{}), opts...)
	if err != nil {
		h.t.Fatalf("start: %v", err)
	}
	within(h.t, entered, 5*time.Second, "the run to execute")
	return run
}

// reports is the counter, the runs still out, and the Error lines.
func (h *drainHarness) reports() (overruns, overrunning int64, lines []string) {
	h.t.Helper()
	metrics := collect(h.t, h.reader)
	h.mu.Lock()
	defer h.mu.Unlock()
	for line := range strings.Lines(h.log.String()) {
		if strings.Contains(line, "has not returned since it was stopped") {
			lines = append(lines, line)
		}
	}
	return counterValue(h.t, metrics, "fsm.run.overruns", attrQueue, "jobs"),
		counterValue(h.t, metrics, "fsm.run.overrunning", attrQueue, "jobs"), lines
}

func noFinalizer(context.Context) {}

// TestOverrunIsReported: a queued run that ignores its stop is reported once, and counted as out until
// it returns.
func TestOverrunIsReported(t *testing.T) {
	for _, tc := range []struct {
		name, backend string
		stop          func(*drainHarness)
		cause         error
		inFinalizer   bool
	}{
		{"shutdown", "bolt", func(h *drainHarness) { h.stop() }, ErrShutdown, false},
		{"shutdown", "object", func(h *drainHarness) { h.stop() }, ErrShutdown, false},
		{"shutdown in a finalizer", "bolt", func(h *drainHarness) { h.stop() }, ErrShutdown, true},
		// No lease is lost on BoltDB.
		{"lost lease", "object", func(h *drainHarness) { loseRegistration(h.store.(*objectStore)) }, ErrLeaseLost, false},
	} {
		t.Run(tc.name+"/"+tc.backend, func(t *testing.T) {
			b := newBoltBackend(t)
			if tc.backend == "object" {
				b = newObjectBackend(t)
			}
			h := newDrainHarness(t, b)
			release := make(chan struct{})
			let := sync.OnceFunc(func() { close(release) })
			t.Cleanup(let)
			body, finalizer := func(context.Context) error { <-release; return nil }, noFinalizer
			finalizing := make(chan struct{})
			if tc.inFinalizer {
				body, finalizer = func(context.Context) error { return nil }, func(context.Context) { close(finalizing); <-release }
			}
			version := h.begin(body, finalizer, WithQueue("jobs"))
			if tc.inFinalizer {
				within(t, finalizing, 5*time.Second, "the finalizer")
			}

			stopped := make(chan struct{})
			go func() { defer close(stopped); tc.stop(h) }()
			eventually(t, 5*time.Second, func() bool { _, out, _ := h.reports(); return out == 1 }, "the run was not reported")

			// Once only, however long it takes.
			time.Sleep(3 * testDrainTimeout)
			overruns, out, lines := h.reports()
			if overruns != 1 || out != 1 || len(lines) != 1 {
				t.Fatalf("counted %d overruns, %d out, %d lines, want 1 of each", overruns, out, len(lines))
			}
			for _, want := range []string{"level=ERROR", "queue=jobs", version.String(), tc.cause.Error()} {
				if !strings.Contains(lines[0], want) {
					t.Errorf("the line does not say %q: %s", want, lines[0])
				}
			}

			let()
			within(t, stopped, 10*time.Second, "the stop")
			eventually(t, 5*time.Second, func() bool { n, out, _ := h.reports(); return out == 0 && n == 1 }, "the run still counts as out")
		})
	}
}

// TestNoOverrunIsReported: what is not a stopped run holding a slot is never reported, however long it
// takes: DrainTimeout is over several times in each case.
func TestNoOverrunIsReported(t *testing.T) { runBackends(t, testNoOverrunIsReported) }

func testNoOverrunIsReported(t *testing.T, b *backend) {
	object := b.name == "object" // each case has a backend of its own
	const long = 5 * testDrainTimeout
	untilStopped := func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
	ignoresStop := func(ctx context.Context) error { <-ctx.Done(); time.Sleep(long); return nil }
	finish := func(*drainHarness, ulid.ULID) {}
	shutdown := func(h *drainHarness, _ ulid.ULID) { h.stop() }
	for name, tc := range map[string]struct {
		body      func(context.Context) error
		finalizer func(context.Context)
		opts      []StartOptionsFn
		act       func(*drainHarness, ulid.ULID)
	}{
		"returns at once":    {untilStopped, noFinalizer, []StartOptionsFn{WithQueue("jobs")}, shutdown},
		"finishes unstopped": {func(context.Context) error { time.Sleep(long); return nil }, noFinalizer, []StartOptionsFn{WithQueue("jobs")}, finish},
		"canceled, long finalizer": {untilStopped, func(context.Context) { time.Sleep(long) }, []StartOptionsFn{WithQueue("jobs")},
			func(h *drainHarness, version ulid.ULID) {
				if err := h.Cancel(context.Background(), version, "test"); err != nil {
					h.t.Errorf("cancel: %v", err)
				}
			}},
		"no queue":        {ignoresStop, noFinalizer, nil, shutdown},
		"skips its queue": {ignoresStop, noFinalizer, []StartOptionsFn{WithQueue("jobs"), WithDelayedStart(time.Now())}, shutdown},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBoltBackend(t)
			if object {
				b = newObjectBackend(t)
			}
			h := newDrainHarness(t, b)
			version := h.begin(tc.body, tc.finalizer, tc.opts...)
			tc.act(h, version)
			eventually(t, 10*time.Second, func() bool { _, out := h.executing(version); return !out }, "the run did not return")
			if overruns, out, lines := h.reports(); overruns != 0 || out != 0 || len(lines) != 0 {
				t.Errorf("counted %d overruns, %d out, lines %q, want none", overruns, out, lines)
			}
		})
	}
}

func TestNegativeDrainTimeoutIsRefused(t *testing.T) {
	runBackends(t, func(t *testing.T, b *backend) {
		cfg := b.config(nil)
		cfg.DrainTimeout = -time.Second
		if m, err := New(cfg); err == nil {
			m.Shutdown(time.Second)
			t.Error("New took a negative DrainTimeout")
		}
	})
}

func TestDrainTimeoutDefault(t *testing.T) {
	runBackends(t, func(t *testing.T, b *backend) {
		if m, _ := b.newManager(nil); m.drainTimeout != 10*time.Second {
			t.Errorf("DrainTimeout defaults to %s, want 10s", m.drainTimeout)
		}
	})
}

// TestFinishedRunIsNoOverrun: a run's own FINISH ends its lease, so the sweep stops it like one that lost
// its lease. Storage that holds up its cleanup then does not make it an overrun.
func TestFinishedRunIsNoOverrun(t *testing.T) {
	lease := newLeaseHarness(t)
	inCleanup, release := lease.holdHistoryWrite()
	defer release()
	h := newDrainHarness(t, &backend{name: "object", t: t, config: func(queues map[string]int) Config {
		return Config{
			ObjectStorage: &ObjectStorageConfig{Bucket: lease.s3.Bucket(), Client: lease.s3.Client()},
			NodeID:        "node-1",
			Queues:        queues,
		}
	}})
	version := h.begin(func(context.Context) error { return nil }, noFinalizer, WithQueue("jobs"))
	within(t, inCleanup, 5*time.Second, "the cleanup")

	h.cancelUnleased(h.store.(fencer))
	time.Sleep(5 * testDrainTimeout)
	if _, executing := h.executing(version); !executing {
		t.Fatal("the run returned, so nothing was held up")
	}
	if overruns, out, lines := h.reports(); overruns != 0 || out != 0 || len(lines) != 0 {
		t.Errorf("counted %d overruns, %d out, lines %q, want none", overruns, out, lines)
	}
}

// TestStalledRecordIsNoOverrun: a stopped run whose handler has returned, and whose COMPLETE storage does
// not answer, gives the write up in recordGrace at most, and is not taken for one that ignores its stop.
// A DrainTimeout shorter than that does count it.
func TestStalledRecordIsNoOverrun(t *testing.T) {
	for name, tc := range map[string]struct {
		drain time.Duration
		stop  func(*drainHarness)
		want  int64
	}{
		"lost lease":                       {recordGrace / 2, func(h *drainHarness) { loseRegistration(h.store.(*faultyObject).objectStore) }, 0},
		"shutdown":                         {3 * recordGrace, func(h *drainHarness) { h.stop() }, 0},
		"shutdown, a shorter DrainTimeout": {recordGrace / 4, func(h *drainHarness) { h.stop() }, 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			bucket := fake.NewS3(t)
			h := newDrainHarness(t, &backend{name: "object", t: t, config: func(queues map[string]int) Config {
				return Config{NodeID: "node-1", Queues: queues, ObjectStorage: &ObjectStorageConfig{
					Bucket: bucket.Bucket(), Client: bucket.Client(), LeaseTimeout: time.Minute, ClaimInterval: 50 * time.Millisecond,
				}}
			}})
			h.drainTimeout = tc.drain
			held := make(chan *fake.Held, 1)
			faultAppends(h.Manager).set(func(event *fsmv1.StateEvent) error {
				if event.GetType() == fsmv1.EventType_EVENT_TYPE_COMPLETE {
					held <- bucket.Hold(func(r *http.Request) bool {
						return r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/events/")
					})
				}
				return nil
			}, nil)
			version := h.begin(func(context.Context) error { return nil }, noFinalizer, WithQueue("jobs"))
			parked := within(t, held, 5*time.Second, "the COMPLETE")
			t.Cleanup(parked.Release)
			within(t, parked.Arrived(), 5*time.Second, "the request")

			tc.stop(h)
			eventually(t, 5*time.Second, func() bool { _, busy := h.executing(version); return !busy }, "the run did not return")
			if overruns, _, lines := h.reports(); overruns != tc.want || int64(len(lines)) != tc.want {
				t.Errorf("counted %d overruns in %d lines, want %d", overruns, len(lines), tc.want)
			}
		})
	}
}

// TestChildDoesNotSettleItsParentsDrain: a child is started with its parent's context, and its own
// finalizers returning says nothing about the parent, which is reported.
func TestChildDoesNotSettleItsParentsDrain(t *testing.T) { runBackends(t, testChildDrain) }

func testChildDrain(t *testing.T, b *backend) {
	h := newDrainHarness(t, b)
	child, _ := completingStart(t, h.Manager, "child")
	release, finished := make(chan struct{}), make(chan struct{})
	let := sync.OnceFunc(func() { close(release) })
	t.Cleanup(let)
	h.begin(func(ctx context.Context) error {
		version, err := child(ctx, "child-1", NewRequest(&orderReq{}, &orderResp{}))
		if err == nil {
			err = h.Wait(ctx, version)
		}
		if err != nil {
			t.Errorf("child: %v", err)
		}
		close(finished)
		<-release
		return nil
	}, noFinalizer, WithQueue("jobs"))
	within(t, finished, 5*time.Second, "the child")

	stopped := make(chan struct{})
	go func() { defer close(stopped); h.stop() }()
	eventually(t, 5*time.Second, func() bool { _, out, _ := h.reports(); return out == 1 }, "the parent was not reported")
	let()
	within(t, stopped, 10*time.Second, "the shutdown")
}
