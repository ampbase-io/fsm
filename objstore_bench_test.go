package fsm

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/oklog/ulid/v2"
)

// benchBucketEnv names the real bucket the object storage benchmarks run against, reached through
// the AWS SDK's default configuration (AWS_ENDPOINT_URL_S3, AWS_REGION, credentials). Unset skips
// them: a fake answers in microseconds, so it measures none of what these report.
const benchBucketEnv = "FSM_BENCH_BUCKET"

// benchIdleEnv overrides how long TestObjectStoreIdleVolume holds its runs, as a Go duration.
const benchIdleEnv = "FSM_BENCH_IDLE"

// benchArchivedRuns is how many runs of each kind TestObjectStoreArchiveVolume archives.
const benchArchivedRuns = 5

// benchIdleRuns is how many runs TestObjectStoreIdleVolume holds in a transition at once.
const benchIdleRuns = 4

// requests is a count of wire requests, by what each costs on object storage.
type requests struct{ puts, gets, lists, deletes int64 }

func (r requests) plus(o requests) requests {
	return requests{r.puts + o.puts, r.gets + o.gets, r.lists + o.lists, r.deletes + o.deletes}
}

func (r requests) minus(o requests) requests {
	return requests{r.puts - o.puts, r.gets - o.gets, r.lists - o.lists, r.deletes - o.deletes}
}

func (r requests) writes() int64 { return r.puts + r.deletes }

// requestCounter counts every request an S3 client sends, the SDK's resent attempts included.
type requestCounter struct {
	next http.RoundTripper

	mu   sync.Mutex
	sent requests
}

func (c *requestCounter) RoundTrip(req *http.Request) (*http.Response, error) {
	c.count(req)
	return c.next.RoundTrip(req)
}

func (c *requestCounter) count(req *http.Request) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case req.Method == http.MethodPut:
		c.sent.puts++
	case req.Method == http.MethodDelete:
		c.sent.deletes++
	case req.URL.Query().Has("list-type"):
		c.sent.lists++
	default:
		c.sent.gets++
	}
}

func (c *requestCounter) total() requests {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sent
}

// openBenchBucket returns a config for the bucket under measurement, under a prefix of this
// benchmark's own, and the counter its client sends every request through.
func openBenchBucket(b testing.TB) (*ObjectStorageConfig, *requestCounter) {
	b.Helper()

	bucket := os.Getenv(benchBucketEnv)
	if bucket == "" {
		b.Skipf("%s is not set", benchBucketEnv)
	}

	counter := &requestCounter{next: awshttp.NewBuildableClient().GetTransport()}
	awsCfg, err := awsconfig.LoadDefaultConfig(context.Background(),
		awsconfig.WithDefaultRegion("auto"),
		awsconfig.WithHTTPClient(&http.Client{Transport: counter}),
	)
	if err != nil {
		b.Fatalf("failed to load AWS config: %v", err)
	}

	return &ObjectStorageConfig{
		Bucket:          bucket,
		Client:          s3.NewFromConfig(awsCfg, func(o *s3.Options) { o.UsePathStyle = true }),
		Prefix:          "fsm-bench/" + ulid.Make().String() + "/",
		ArchiveDisabled: true,
	}, counter
}

func newBenchStore(b testing.TB, cfg *ObjectStorageConfig, bus EventBus) *objectStore {
	b.Helper()

	store, err := newObjectStore(context.Background(), slog.New(slog.DiscardHandler), testInstruments(b), cfg, "bench", bus, nil, defaultDrainTimeout)
	if err != nil {
		b.Fatalf("failed to create object store: %v", err)
	}
	sweepBenchPrefix(b, store)
	b.Cleanup(func() { store.Close() })
	return store
}

// sweepBenchPrefix deletes everything the benchmark wrote once it ends.
func sweepBenchPrefix(b testing.TB, store *objectStore) {
	b.Cleanup(func() {
		if err := store.deletePrefix(context.Background(), store.key()+"/"); err != nil {
			b.Errorf("failed to delete benchmark objects: %v", err)
		}
	})
}

// TestBucketHonorsConditionalDelete checks the real bucket for what releaseLock rests on: a DELETE
// conditioned on a replaced object's ETag is refused and leaves the replacement.
func TestBucketHonorsConditionalDelete(t *testing.T) {
	cfg, _ := openBenchBucket(t)
	store := newBenchStore(t, cfg, nil)
	ctx := context.Background()
	key := store.key("locks", "replaced")

	if err := store.putIfAbsent(ctx, key, []byte("first")); err != nil {
		t.Fatalf("failed to write object: %v", err)
	}
	_, stale, err := store.getObject(ctx, key)
	if err != nil {
		t.Fatalf("failed to read object: %v", err)
	}
	if err := store.deleteObject(ctx, key); err != nil {
		t.Fatalf("failed to delete object: %v", err)
	}
	if err := store.putIfAbsent(ctx, key, []byte("second")); err != nil {
		t.Fatalf("failed to replace object: %v", err)
	}

	if err := store.deleteUnchanged(ctx, key, stale); err != nil {
		t.Fatalf("expected a refused delete to be no error, got %v", err)
	}
	if body, _, err := store.getObject(ctx, key); err != nil || string(body) != "second" {
		t.Fatalf("the bucket deleted a replaced object under a stale If-Match: body %q, err %v", body, err)
	}
}

func benchRun() Run {
	return Run{ID: ulid.Make().String(), StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
}

func milliseconds(d time.Duration) float64 {
	return float64(d) / float64(time.Millisecond)
}

// reportLatency reports the median and 95th percentile of took, in milliseconds.
func reportLatency(b *testing.B, name string, took []time.Duration) {
	slices.Sort(took)
	b.ReportMetric(milliseconds(took[len(took)/2]), name+"-p50-ms")
	b.ReportMetric(milliseconds(took[len(took)*95/100]), name+"-p95-ms")
}

// phase is one store operation of a run's life, measured across a benchmark's iterations.
type phase struct {
	name string

	op func(*Run) error

	took []time.Duration
	sent requests
}

func (p *phase) measure(counter *requestCounter, run *Run) error {
	before, begin := counter.total(), time.Now()
	err := p.op(run)
	p.took = append(p.took, time.Since(begin))
	p.sent = p.sent.plus(counter.total().minus(before))
	return err
}

func (p *phase) report(b *testing.B) {
	reportLatency(b, p.name, p.took)
	n := float64(len(p.took))
	b.ReportMetric(float64(p.sent.puts)/n, p.name+"-puts/op")
	b.ReportMetric(float64(p.sent.gets)/n, p.name+"-gets/op")
	b.ReportMetric(float64(p.sent.lists)/n, p.name+"-lists/op")
	b.ReportMetric(float64(p.sent.deletes)/n, p.name+"-deletes/op")
}

// BenchmarkObjectStoreRun times each store operation of an unqueued run's life against a real
// bucket, with the requests each sends. No coordinate loop runs, so no heartbeat contends.
func BenchmarkObjectStoreRun(b *testing.B) {
	cfg, counter := openBenchBucket(b)
	store := newBenchStore(b, cfg, nil)
	ctx := context.Background()

	phases := []*phase{
		{name: "start", op: func(run *Run) error { return appendStarted(store, run) }},
		{name: "set-running", op: func(run *Run) error { return store.SetRunning(ctx, *run) }},
		{name: "transition", op: func(run *Run) error { return appendComplete(store, *run) }},
		{name: "finish", op: func(run *Run) error { return appendFinished(store, *run) }},
	}

	b.ResetTimer()
	var whole []time.Duration
	for range b.N {
		run, begin := benchRun(), time.Now()
		for _, p := range phases {
			if err := p.measure(counter, &run); err != nil {
				b.Fatalf("%s: %v", p.name, err)
			}
		}
		whole = append(whole, time.Since(begin))
	}
	for _, p := range phases {
		p.report(b)
	}
	reportLatency(b, "start-to-finish", whole)
}

// BenchmarkObjectStoreQueuedRun times the FINISH of a queued run, which returns once the run's slot in
// its queue is free for the next, with the requests it sends.
func BenchmarkObjectStoreQueuedRun(b *testing.B) {
	cfg, counter := openBenchBucket(b)
	store, err := newObjectStore(context.Background(), slog.New(slog.DiscardHandler), testInstruments(b), cfg, "bench", nil, map[string]int{"bench": 1}, defaultDrainTimeout)
	if err != nil {
		b.Fatalf("failed to create object store: %v", err)
	}
	sweepBenchPrefix(b, store)
	b.Cleanup(func() { store.Close() })
	ctx := context.Background()

	finish := &phase{name: "finish-to-slot-free", op: func(run *Run) error { return appendFinished(store, *run) }}
	b.ResetTimer()
	for range b.N {
		run := benchRun()
		run.Queue = "bench"
		if err := appendStartedWith(store, &run, &startRecord{Resource: []byte("{}"), Transitions: []string{"created", "done"}, Unowned: true}); err != nil {
			b.Fatalf("start: %v", err)
		}
		claimed, err := store.claimRuns(ctx, []fsmKey{deployKey})
		if err != nil || len(claimed) != 1 {
			b.Fatalf("claimed %d runs: %v", len(claimed), err)
		}
		run.token = claimed[0].resource.token
		if err := store.SetRunning(ctx, run); err != nil {
			b.Fatalf("set running: %v", err)
		}
		if err := appendComplete(store, run); err != nil {
			b.Fatalf("transition: %v", err)
		}
		if err := finish.measure(counter, &run); err != nil {
			b.Fatalf("finish: %v", err)
		}
	}
	finish.report(b)
}

// BenchmarkObjectStoreFinishVisible times a finish as a waiter sees it: from the FINISH append
// beginning to a WaitRun, woken by the bus, returning.
func BenchmarkObjectStoreFinishVisible(b *testing.B) {
	cfg, _ := openBenchBucket(b)
	store := newBenchStore(b, cfg, fake.NewBus())
	ctx := context.Background()

	var took []time.Duration
	b.ResetTimer()
	for range b.N {
		run := benchRun()
		if err := appendStarted(store, &run); err != nil {
			b.Fatalf("start: %v", err)
		}
		waited := make(chan error, 1)
		go func() { waited <- store.WaitRun(ctx, run.StartVersion) }()
		// The transition also gives the waiter time to subscribe and read the manifest once.
		if err := appendComplete(store, run); err != nil {
			b.Fatalf("transition: %v", err)
		}

		begin := time.Now()
		finished := make(chan error, 1)
		go func() { finished <- appendFinished(store, run) }()
		if err := <-waited; err != nil {
			b.Fatalf("wait: %v", err)
		}
		took = append(took, time.Since(begin))
		if err := <-finished; err != nil {
			b.Fatalf("finish: %v", err)
		}
	}
	reportLatency(b, "finish-visible", took)
}

func benchIdle(b testing.TB) time.Duration {
	b.Helper()

	v := os.Getenv(benchIdleEnv)
	if v == "" {
		return time.Minute
	}
	hold, err := time.ParseDuration(v)
	if err != nil {
		b.Fatalf("%s: %v", benchIdleEnv, err)
	}
	return hold
}

// TestObjectStoreIdleVolume holds benchIdleRuns runs in a transition on one node at the default
// timings and logs what the node sends while nothing happens: writes per run-minute (the
// heartbeat), and the GETs and LISTs of its claim and sweep passes per node-minute. It is a test
// and not a benchmark because it measures a rate over one fixed hold, which b.N would only repeat.
func TestObjectStoreIdleVolume(t *testing.T) {
	cfg, counter := openBenchBucket(t)
	hold := benchIdle(t)
	ctx := context.Background()

	m, err := New(Config{ObjectStorage: cfg, NodeID: "bench", Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatalf("failed to create manager: %v", err)
	}
	sweepBenchPrefix(t, m.store.(*objectStore))
	t.Cleanup(func() { m.Shutdown(5 * time.Second) })

	entered := make(chan struct{}, benchIdleRuns)
	release := make(chan struct{})
	start, _, err := m.Register[orderReq, orderResp]("idle").
		Start("held", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			entered <- struct{}{}
			<-release
			return NewResponse(&orderResp{Status: "ok"}), nil
		}).
		End("done").
		Build(ctx)
	if err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}

	versions := make([]ulid.ULID, benchIdleRuns)
	for i := range versions {
		versions[i], err = start(ctx, ulid.Make().String(), NewRequest(&orderReq{Name: "idle"}, &orderResp{}))
		if err != nil {
			t.Fatalf("failed to start run: %v", err)
		}
	}
	for range versions {
		<-entered
	}

	before := counter.total()
	time.Sleep(hold)
	sent := counter.total().minus(before)

	close(release)
	for _, version := range versions {
		if err := m.Wait(ctx, version); err != nil {
			t.Fatalf("run failed: %v", err)
		}
	}

	t.Logf("idle over %s with %d runs: %.2f writes/run-min, %.2f gets/node-min, %.2f lists/node-min",
		hold, benchIdleRuns,
		float64(sent.writes())/(hold.Minutes()*benchIdleRuns),
		float64(sent.gets)/hold.Minutes(),
		float64(sent.lists)/hold.Minutes())
}

// TestObjectStoreArchiveVolume logs what an archive pass sends: one with nothing due, over runs that
// are retained, and one with a single run due, of one transition, with a parent and without. Each is
// the mean of benchArchivedRuns passes.
func TestObjectStoreArchiveVolume(t *testing.T) {
	cfg, counter := openBenchBucket(t)
	cfg.LeaseTimeout = time.Hour // no renewal of the node's registration among the requests counted
	store := newBenchStore(t, cfg, nil)

	finished := func(parent ulid.ULID) Run {
		t.Helper()
		run := benchRun()
		run.Parent = parent
		if err := appendStarted(store, &run); err != nil {
			t.Fatalf("start: %v", err)
		}
		finishRun(t, store, run)
		return run
	}
	for range benchArchivedRuns {
		finished(ulid.ULID{}) // retained, so no pass should read it
	}

	for _, tc := range []struct {
		name string
		due  func() Run
	}{
		{"nothing due", nil},
		{"a run", func() Run { return finished(ulid.ULID{}) }},
		{"a child", func() Run { return finished(ulid.Make()) }},
	} {
		var sent requests
		for range benchArchivedRuns {
			var run Run
			if tc.due != nil {
				run = tc.due()
				ageRun(t, store, run.StartVersion, pastRetention)
			}
			before := counter.total()
			store.runArchive(context.Background())
			sent = sent.plus(counter.total().minus(before))
			if tc.due != nil && !isArchived(t, store, run.StartVersion) {
				t.Fatalf("%s: the pass did not archive %s", tc.name, run.StartVersion)
			}
		}
		mean := func(n int64) float64 { return float64(n) / benchArchivedRuns }
		t.Logf("archive pass, %s: %.1f puts, %.1f gets, %.1f lists, %.1f deletes",
			tc.name, mean(sent.puts), mean(sent.gets), mean(sent.lists), mean(sent.deletes))
	}
}
