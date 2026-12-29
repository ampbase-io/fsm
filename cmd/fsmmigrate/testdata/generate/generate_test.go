package generate

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ampbase-io/fsm"
	"github.com/ampbase-io/fsm/fsmtest/fake"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/oklog/ulid/v2"
)

// library is the one version that may write a fixture.
const library = "v0.1.1"

var out = flag.String("out", "", "directory to write the fixtures that are not there yet to")

// fixture is a bucket and what is in it.
type fixture struct {
	// Library is the version and the module checksum of what wrote the objects.
	Library string `json:"library"`
	Sum     string `json:"sum"`

	// Taken is when the objects were read, in Unix milliseconds: leases are judged at a time.
	Taken int64 `json:"taken"`

	// Runs is the version of each run, by the name its scenario gives it.
	Runs map[string]string `json:"runs"`

	Objects map[string][]byte `json:"objects"`
}

func TestGenerate(t *testing.T) {
	if *out == "" {
		t.Skip("writes fixtures only when told where: -args -out ../format1")
	}
	sum := librarySum(t)
	for name, scenario := range map[string]func(*bucket){
		"finished":       finished,
		"archived":       archived,
		"unfinished":     unfinished,
		"owned":          owned,
		"start_stopped":  startStopped,
		"finish_stopped": finishStopped,
		"conflict":       conflict,
		"complete_lost":  completeLost,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(*out, name+".json")
			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
				t.Skipf("%s is there already, or cannot be looked for: %v", path, err)
			}
			b := &bucket{t: t, s3: fake.NewS3(t), runs: map[string]string{}}
			scenario(b)
			if b.dump == nil {
				t.Fatal("the scenario took no dump")
			}
			b.dump.Library, b.dump.Sum = library, sum
			body, err := json.MarshalIndent(b.dump, "", " ")
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, append(body, '\n'), 0o644); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// librarySum is the checksum go.sum holds the library to. The go command has verified it, unless the
// module was replaced, which go.mod would say.
func librarySum(t *testing.T) string {
	t.Helper()
	mod, err := os.ReadFile("go.mod")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(mod), "replace") || !strings.Contains(string(mod), "github.com/ampbase-io/fsm "+library+"\n") {
		t.Fatalf("go.mod does not require exactly %s", library)
	}
	sums, err := os.ReadFile("go.sum")
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.Lines(string(sums)) {
		if sum, ok := strings.CutPrefix(line, "github.com/ampbase-io/fsm "+library+" "); ok {
			return strings.TrimSpace(sum)
		}
	}
	t.Fatalf("go.sum has no checksum of %s", library)
	return ""
}

type (
	req struct {
		// Mode is what the run's second transition does: succeed, "halt", "block" until the run is
		// stopped, or "signal": wait for one.
		Mode string
	}
	resp struct{ Step string }
	note struct{ Text string }
)

var noteSignal = fsm.NewSignal[note]("note")

// bucket is one scenario's storage.
type bucket struct {
	t    *testing.T
	s3   *fake.S3
	dump *fixture

	mu   sync.Mutex
	runs map[string]string
}

func (b *bucket) named(name string, version ulid.ULID) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.runs[name] = version.String()
}

// node is a Manager with the scenarios' three FSMs. "job" takes two transitions, "loop" repeats one
// and stops for good in its third iteration, and "sole" is a job that runs exclusively on a queue.
type node struct {
	*fsm.Manager
	b *bucket

	job, loop, sole fsm.Start[req, resp]

	// entered receives a run as it blocks. finalizing is called by a job's finalizer.
	entered    chan ulid.ULID
	finalizing func(fsm.Run)
}

func (b *bucket) node(id string, configure ...func(*fsm.ObjectStorageConfig)) *node {
	b.t.Helper()
	cfg := &fsm.ObjectStorageConfig{
		Bucket: b.s3.Bucket(),
		Client: b.s3.Client(),
		// Nothing heartbeats, sweeps or expires unless a scenario says so.
		LeaseTimeout:        time.Hour,
		HeartbeatPeriod:     time.Hour,
		ClaimInterval:       10 * time.Millisecond,
		WaitPollInterval:    time.Millisecond,
		WaitPollMaxInterval: 5 * time.Millisecond,
		ArchiveDisabled:     true,
	}
	for _, c := range configure {
		c(cfg)
	}
	m, err := fsm.New(fsm.Config{ObjectStorage: cfg, NodeID: id, Queues: map[string]int{"line": 1, "sole": 1}})
	if err != nil {
		b.t.Fatal(err)
	}
	n := &node{Manager: m, b: b, entered: make(chan ulid.ULID, 16), finalizing: func(fsm.Run) {}}

	first := func(context.Context, *fsm.Request[req, resp]) (*fsm.Response[resp], error) {
		return fsm.NewResponse(&resp{Step: "first"}), nil
	}
	again := func(_ context.Context, r *fsm.Request[req, resp]) (fsm.Repeat, error) {
		if r.Msg.Mode == "" && r.Run().Iteration == 3 {
			return fsm.RepeatDone(), nil
		}
		return fsm.RepeatAgain(), nil
	}
	each := func(ctx context.Context, r *fsm.Request[req, resp]) (*fsm.Response[resp], error) {
		if r.Run().Iteration == 2 {
			return n.second(ctx, r)
		}
		return nil, nil
	}
	final := fsm.WithFinalizers(func(_ context.Context, r *fsm.Request[req, resp], _ fsm.RunErr) { n.finalizing(r.Run()) })

	if n.job, _, err = m.Register[req, resp]("job").Start("first", first).To("second", n.second).
		End("done", final, fsm.WithSignals[req, resp](noteSignal)).Build(b.t.Context()); err != nil {
		b.t.Fatal(err)
	}
	if n.loop, _, err = m.Register[req, resp]("loop").Start("first", first).To("each", each, fsm.RepeatWhile(again)).
		End("done").Build(b.t.Context()); err != nil {
		b.t.Fatal(err)
	}
	if n.sole, _, err = m.Register[req, resp]("sole").Start("first", first).To("second", n.second).
		End("done", fsm.RunsExclusively[req, resp]("sole")).Build(b.t.Context()); err != nil {
		b.t.Fatal(err)
	}
	return n
}

func (n *node) second(ctx context.Context, r *fsm.Request[req, resp]) (*fsm.Response[resp], error) {
	switch r.Msg.Mode {
	case "halt":
		return nil, fsm.Abort(errors.New("halted on purpose"))
	case "block":
		n.entered <- r.Run().StartVersion
		<-ctx.Done()
		return nil, ctx.Err()
	case "signal":
		<-noteSignal.Receive(r)
	}
	return fsm.NewResponse(&resp{Step: "second"}), nil
}

func (n *node) start(name string, start fsm.Start[req, resp], id, mode string, opts ...fsm.StartOptionsFn) ulid.ULID {
	n.b.t.Helper()
	version, err := start(n.b.t.Context(), id, fsm.NewRequest(&req{Mode: mode}, &resp{}), opts...)
	if err != nil {
		n.b.t.Fatalf("start %s: %v", name, err)
	}
	n.b.named(name, version)
	return version
}

// wait waits for the run's outcome, whichever it is.
func (n *node) wait(version ulid.ULID) {
	n.b.t.Helper()
	ctx, cancel := context.WithTimeout(n.b.t.Context(), 10*time.Second)
	defer cancel()
	if err := n.Wait(ctx, version); ctx.Err() != nil {
		n.b.t.Fatalf("%s did not finish: %v", version, err)
	}
}

func (n *node) blocks(version ulid.ULID) {
	n.b.t.Helper()
	select {
	case got := <-n.entered:
		if got != version {
			n.b.t.Fatalf("%s blocked, want %s", got, version)
		}
	case <-time.After(10 * time.Second):
		n.b.t.Fatalf("%s did not block", version)
	}
}

func (n *node) stop() { n.Shutdown(5 * time.Second) }

func (n *node) note(version ulid.ULID) {
	n.b.t.Helper()
	if _, err := noteSignal.Send(n.b.t.Context(), n.Manager, version, &note{Text: "hello"}); err != nil {
		n.b.t.Fatal(err)
	}
}

func (n *node) cancel(version ulid.ULID) {
	n.b.t.Helper()
	if err := n.Cancel(n.b.t.Context(), version, "operator"); err != nil {
		n.b.t.Fatal(err)
	}
}

// keys is every key under prefix.
func (b *bucket) keys(prefix string) []string {
	b.t.Helper()
	var keys []string
	pages := s3.NewListObjectsV2Paginator(b.s3.Client(), &s3.ListObjectsV2Input{Bucket: aws.String(b.s3.Bucket()), Prefix: &prefix})
	for pages.HasMorePages() {
		page, err := pages.NextPage(context.Background())
		if err != nil {
			b.t.Fatal(err)
		}
		for _, object := range page.Contents {
			keys = append(keys, aws.ToString(object.Key))
		}
	}
	return keys
}

// take reads the whole bucket, as it is now.
func (b *bucket) take() {
	b.t.Helper()
	objects := map[string][]byte{}
	for _, key := range b.keys("") {
		got, err := b.s3.Client().GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(b.s3.Bucket()), Key: &key})
		if err != nil {
			b.t.Fatal(err)
		}
		body, err := io.ReadAll(got.Body)
		if err != nil {
			b.t.Fatal(err)
		}
		objects[key] = body
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.dump = &fixture{Taken: time.Now().UnixMilli(), Runs: b.runs, Objects: objects}
}

// finished is runs that ended every way there is, none archived.
func finished(b *bucket) {
	// It sweeps, which is what finds a signal.
	n := b.node("node-1", func(cfg *fsm.ObjectStorageConfig) { cfg.HeartbeatPeriod = 20 * time.Millisecond })
	parent := n.start("parent", n.job, "parent", "")
	n.wait(parent)
	n.wait(n.start("child", n.job, "child", "", fsm.WithParent(parent)))
	n.wait(n.start("halted", n.job, "halted", "halt"))
	n.wait(n.start("loop", n.loop, "loop", ""))
	n.wait(n.start("queued", n.job, "queued", "", fsm.WithQueue("line")))
	n.wait(n.start("sole", n.sole, "sole", ""))
	n.wait(n.start("escaped", n.job, "a/b ü%2F..", ""))

	pending := n.start("canceled", n.job, "canceled", "", fsm.WithDelayedStart(time.Now().Add(time.Hour)))
	n.cancel(pending)
	n.wait(pending)

	signaled := n.start("signaled", n.job, "signaled", "signal")
	n.note(signaled)
	n.wait(signaled)
	n.stop()
	b.take()
}

// archived is runs whose manifests the archive pass deleted, and an unfinished child whose link went
// with its parent's.
func archived(b *bucket) {
	n := b.node("node-1", func(cfg *fsm.ObjectStorageConfig) {
		cfg.ArchiveDisabled = false
		cfg.ArchiveRetention = time.Nanosecond
		cfg.ArchiveInterval = 20 * time.Millisecond
	})
	parent := n.start("parent", n.job, "parent", "block")
	n.blocks(parent)
	orphan := n.start("orphan", n.job, "orphan", "block", fsm.WithParent(parent))
	n.blocks(orphan)
	gone := []ulid.ULID{
		n.start("child", n.job, "child", "", fsm.WithParent(parent)),
		n.start("halted", n.job, "halted", "halt"),
		n.start("queued", n.job, "queued", "", fsm.WithQueue("line")),
		n.start("escaped", n.job, "a/b ü%2F..", ""),
		n.start("escaped_child", n.job, "escaped child", "", fsm.WithParent(parent)),
	}
	b.until("the finished runs to be archived", func() bool { return b.absent("fsm/runs/", gone...) })
	n.stop()

	// The parent is canceled by a node that sweeps, then archived with the link of its child.
	n = b.node("node-2", func(cfg *fsm.ObjectStorageConfig) {
		cfg.HeartbeatPeriod = 20 * time.Millisecond
		cfg.ArchiveDisabled = false
		cfg.ArchiveRetention = time.Nanosecond
		cfg.ArchiveInterval = 20 * time.Millisecond
	})
	n.cancel(parent)
	b.until("the parent to be archived", func() bool { return b.absent("fsm/runs/", parent) })
	n.stop()
	b.take()
}

func (b *bucket) absent(prefix string, versions ...ulid.ULID) bool {
	left := strings.Join(b.keys(prefix), "\n")
	for _, version := range versions {
		if strings.Contains(left, version.String()) {
			return false
		}
	}
	return true
}

func (b *bucket) until(what string, done func() bool) {
	b.t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !done(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			b.t.Fatalf("waited too long for %s", what)
		}
	}
}

// startUnfinished starts a run in every state short of finished.
func startUnfinished(n *node) {
	parent := n.start("running", n.job, "running", "block")
	n.blocks(parent)
	n.blocks(n.start("child", n.job, "child", "block", fsm.WithParent(parent)))
	n.blocks(n.start("loop", n.loop, "loop", "block"))
	n.blocks(n.start("queued", n.job, "queued", "block", fsm.WithQueue("line")))
	n.start("queued_behind", n.job, "queued", "block", fsm.WithQueue("line"))
	n.blocks(n.start("sole", n.sole, "sole", "block"))
	n.start("sole_behind", n.sole, "sole-2", "block")
	n.start("delayed", n.job, "delayed", "", fsm.WithDelayedStart(time.Now().Add(time.Hour)))
	n.start("after", n.job, "after", "", fsm.WithRunAfter(parent))

	// Neither is applied: the node sweeps once an hour.
	canceled := n.start("canceled", n.job, "canceled", "block")
	n.blocks(canceled)
	other := n.b.node("node-other")
	other.cancel(canceled)
	signaled := n.start("signaled", n.job, "signaled", "block")
	n.blocks(signaled)
	other.note(signaled)
	other.stop()
}

// unfinished is a fleet that was shut down: every run unowned, every slot given back.
func unfinished(b *bucket) {
	n := b.node("node-1")
	startUnfinished(n)
	n.stop()
	b.take()
}

// owned is the same with the worker still there.
func owned(b *bucket) {
	n := b.node("node-1")
	startUnfinished(n)
	b.take()
	n.stop()
}

// startStopped is four STARTs that stopped after their lock, their event, their index marker and
// their link.
func startStopped(b *bucket) {
	held := b.s3.Hold(func(r *http.Request) bool {
		at := func(prefix string) bool { return strings.Contains(r.URL.Path, prefix) }
		return r.Method == http.MethodPut &&
			(at("/events/lock/") || at("/index/req/event/") || at("/runs/") || at("/children/"+stoppedParent.String()+"/"))
	})
	n := b.node("node-1")
	b.named("parent", stoppedParent)
	var starts sync.WaitGroup
	for id, opts := range map[string][]fsm.StartOptionsFn{
		"lock": nil, "event": nil, "index": {fsm.WithParent(stoppedParent)}, "link": {fsm.WithParent(otherParent)},
	} {
		starts.Go(func() {
			// Only once let go, when the dump has been taken.
			if version, err := n.job(b.t.Context(), id, fsm.NewRequest(&req{}, &resp{}), opts...); err == nil {
				n.wait(version)
			}
		})
	}
	for range 4 {
		select {
		case <-held.Arrived():
		case <-time.After(10 * time.Second):
			b.t.Error("a start did not get as far as it should")
		}
	}
	b.take()
	for _, id := range []string{"lock", "event", "index", "link"} {
		b.dump.Runs[id] = string(b.dump.Objects["fsm/locks/req/"+id+"/job"])
	}
	held.Release()
	starts.Wait()
	n.stop()
}

// Two parents nothing else is known of, so that the links under one can be parked and under the other
// not. Their time is in 2020.
var stoppedParent, otherParent = ulid.MustParse("01E5VRJ4G000000000000000A1"), ulid.MustParse("01E5VRJ4G000000000000000A2")

// finishStopped is FINISHes that stopped before the flip, before the lock's delete, before the history
// record, and before the queue slot was given back.
func finishStopped(b *bucket) {
	var mu sync.Mutex
	stops := map[string]string{} // method and part of the path, by run version
	held := b.s3.Hold(func(r *http.Request) bool {
		mu.Lock()
		defer mu.Unlock()
		for version, stop := range stops {
			method, prefix, _ := strings.Cut(stop, " ")
			if r.Method == method && strings.Contains(r.URL.Path, prefix) && (strings.Contains(r.URL.Path, version) || prefix != "/runs/" && prefix != "/fsm/history/") {
				return true
			}
		}
		return false
	})
	// The one claim pass is the queued run's own start's: any other would reap the lock left behind.
	n := b.node("node-1", func(cfg *fsm.ObjectStorageConfig) { cfg.ClaimInterval = time.Hour })
	n.finalizing = func(run fsm.Run) {
		stop := map[string]string{
			"flip": "PUT /runs/", "lock": "DELETE /locks/req/lock/", "history": "PUT /fsm/history/", "slot": "PUT /queues/line",
		}[run.ID]
		if stop == "" {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		stops[run.StartVersion.String()] = stop
	}
	for _, id := range []string{"slot", "flip", "history", "lock"} {
		var opts []fsm.StartOptionsFn
		if id == "slot" {
			opts = append(opts, fsm.WithQueue("line"))
		}
		n.start(id, n.job, id, "", opts...)
		select {
		case <-held.Arrived():
		case <-time.After(10 * time.Second):
			b.t.Fatalf("the finish of %s did not get as far as it should", id)
		}
	}
	b.take()
	held.Release()
	n.stop()
}

// conflict is two unfinished runs on one resource: the first lost its lock, as a reaped one does, and
// the second was started over it.
func conflict(b *bucket) {
	n := b.node("node-1")
	n.blocks(n.start("lockless", n.job, "contended", "block"))
	for _, key := range b.keys("fsm/locks/") {
		if _, err := b.s3.Client().DeleteObject(b.t.Context(), &s3.DeleteObjectInput{Bucket: aws.String(b.s3.Bucket()), Key: &key}); err != nil {
			b.t.Fatal(err)
		}
	}
	n.blocks(n.start("holder", n.job, "contended", "block"))
	n.stop()
	b.take()
}

// completeLost is a run whose last COMPLETE storage refused: v0.1.1 logs that and goes on, so the run
// succeeds with a response its FINISH has and its manifest does not.
func completeLost(b *bucket) {
	var mu sync.Mutex
	refused := "" // the event refused, however often it is sent
	client := b.s3.Client()
	options := client.Options()
	options.HTTPClient = doer(func(r *http.Request) (*http.Response, error) {
		mu.Lock()
		defer mu.Unlock()
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/events/lost/") {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				return nil, err
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
			if refused == "" && bytes.Contains(body, []byte(`{"Step":"second"}`)) {
				refused = r.URL.Path
			}
			if r.URL.Path == refused {
				return &http.Response{StatusCode: http.StatusServiceUnavailable, Header: http.Header{}, Body: http.NoBody, Request: r}, nil
			}
		}
		return http.DefaultClient.Do(r)
	})
	n := b.node("node-1", func(cfg *fsm.ObjectStorageConfig) { cfg.Client = s3.New(options) })
	lost := n.start("lost", n.job, "lost", "")
	n.wait(lost)
	n.stop()
	if refused == "" {
		b.t.Fatal("no COMPLETE was refused")
	}
	b.take()
}

type doer func(*http.Request) (*http.Response, error)

func (f doer) Do(r *http.Request) (*http.Response, error) { return f(r) }
