package fsm

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/oklog/ulid/v2"
)

// refusePuts refuses every PUT whose key contains one of the armed prefixes, standing in for a
// process that died before those writes.
type refusePuts struct {
	next http.RoundTripper

	match atomic.Pointer[[]string]
}

func (r *refusePuts) refuse(prefixes ...string) { r.match.Store(&prefixes) }

func (r *refusePuts) allow() { r.match.Store(nil) }

func (r *refusePuts) refuses(path string) bool {
	match := r.match.Load()
	if match == nil {
		return false
	}
	for _, prefix := range *match {
		if strings.Contains(path, prefix) {
			return true
		}
	}
	return false
}

func (r *refusePuts) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method != http.MethodPut || !r.refuses(req.URL.Path) {
		return r.next.RoundTrip(req)
	}
	// A client error, so the SDK's retryer does not stretch the test.
	return &http.Response{StatusCode: http.StatusForbidden, Body: http.NoBody, Header: http.Header{}, Request: req}, nil
}

func (h *leaseHarness) storeOver(nodeID string, leaseTimeout time.Duration, transport http.RoundTripper) *objectStore {
	h.t.Helper()
	client := s3.New(h.s3.Client().Options(), func(o *s3.Options) {
		o.HTTPClient = &http.Client{Transport: transport}
	})
	return h.storeWith(nodeID, leaseTimeout, client)
}

// TestStartCrashLeavesNoRun kills a START at each write after the lock. Whatever subset of the
// event, index marker and parent link landed, there is no manifest, so no run: scans resolve
// nothing, the parent sees no child, the lock is reaped once no START can still be writing, and
// the resource starts again.
func TestStartCrashLeavesNoRun(t *testing.T) {
	for _, died := range []string{"/events/", "/index/", "/children/", "/runs/"} {
		t.Run(strings.Trim(died, "/"), func(t *testing.T) {
			h := newLeaseHarness(t)
			transport := &refusePuts{next: http.DefaultTransport}
			s := h.storeOver("node-a", 50*time.Millisecond, transport)
			ctx := context.Background()

			parent := ulid.Make()
			old := testULID(t, uint64(time.Now().Add(-time.Minute).UnixMilli()))
			run := Run{ID: "crashed", StartVersion: old, Action: "deploy", TypeName: "orderReq", Parent: parent}

			transport.refuse(died)
			if err := appendStarted(s, run); err == nil {
				t.Fatal("expected the start to fail")
			}
			transport.allow()

			if _, _, err := s.getManifest(ctx, run.StartVersion); !errors.Is(err, ErrFsmNotFound) {
				t.Fatalf("expected no manifest for a start that did not finish, got %v", err)
			}
			children, err := s.ActiveChildren(ctx, parent)
			if err != nil || len(children) != 0 {
				t.Fatalf("expected the parent to see no child, got %v, err %v", children, err)
			}
			entries, err := s.scanLocks(ctx, s.lockPrefix("orderReq"))
			if err != nil || len(entries) != 0 {
				t.Fatalf("expected the scan to resolve no run, got %v, err %v", entries, err)
			}
			if !objectGone(t, s, runLockKey(s, run)) {
				t.Fatal("expected the orphaned lock reaped")
			}

			startRun(t, s, "crashed")
		})
	}
}

// TestStartRetryAdoptsItsWrites retries a START that died before its manifest, under the same
// version: the writes that landed are accepted and the run starts.
func TestStartRetryAdoptsItsWrites(t *testing.T) {
	h := newLeaseHarness(t)
	transport := &refusePuts{next: http.DefaultTransport}
	s := h.storeOver("node-a", 10*time.Second, transport)

	run := Run{ID: "retried", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq", Parent: ulid.Make()}
	transport.refuse("/runs/")
	if err := appendStarted(s, run); err == nil {
		t.Fatal("expected the start to fail")
	}
	transport.allow()

	if err := appendStarted(s, run); err != nil {
		t.Fatalf("expected the retried start to succeed, got %v", err)
	}
	if !owns(s, run.StartVersion) {
		t.Fatal("expected the retried start to hold the run's lease")
	}

	// Each attempt mints its own event key, so the failed attempt's START event is still in the
	// prefix. The manifest names the attempt that committed, and that is the only one a reader
	// follows: an orphan event is read by nothing.
	ctx := context.Background()
	events, err := s.listRunEvents(ctx, run.ID, run.Action, run.StartVersion)
	if err != nil {
		t.Fatalf("listing the run's events: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("expected both attempts' START events in the prefix, got %d", len(events))
	}

	manifest, _, err := s.getManifest(ctx, run.StartVersion)
	if err != nil {
		t.Fatalf("reading the manifest: %v", err)
	}
	if count := manifest.GetEventCount(); count != 1 {
		t.Fatalf("expected the committed attempt to count one event, got %d", count)
	}
	committed := string(manifest.GetLatestEventKey())
	if committed == "" {
		t.Fatal("expected the manifest to name the event the committed attempt wrote")
	}
	if _, _, err := s.getObject(ctx, committed); err != nil {
		t.Fatalf("expected the named event readable, got %v", err)
	}
	if !strings.Contains(committed, run.StartVersion.String()) {
		t.Fatalf("expected the named event to belong to this run, got %q", committed)
	}
}

// meetPuts holds each PUT of a START's event, index marker and parent link until all three are
// in flight at once. Writes sent one after another never meet, and the wait gives up.
type meetPuts struct {
	next http.RoundTripper

	arrived sync.WaitGroup
	met     chan struct{}
	gaveUp  atomic.Bool

	// seen counts each inert key once: the SDK may re-send one, and a retransmission must neither
	// satisfy the barrier nor drive it past zero.
	mu   sync.Mutex
	seen map[string]bool

	// outstanding is the number of inert PUTs sent whose response has not been returned yet.
	outstanding atomic.Int64

	// resend names an inert key to answer with a 500 once, so the SDK's retryer sends it again and
	// the barrier meets the same key twice.
	resend string
	resent atomic.Bool

	// manifestEarly records a manifest PUT sent while an inert write was still outstanding.
	manifestEarly atomic.Bool
}

// first reports whether this is the first sighting of an inert key.
func (m *meetPuts) first(key string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.seen[key] {
		return false
	}
	m.seen[key] = true
	return true
}

func newMeetPuts(next http.RoundTripper) *meetPuts {
	m := &meetPuts{next: next, met: make(chan struct{}), seen: map[string]bool{}}
	m.arrived.Add(3)
	go func() {
		m.arrived.Wait()
		close(m.met)
	}()
	return m
}

func (m *meetPuts) RoundTrip(req *http.Request) (*http.Response, error) {
	switch {
	case req.Method != http.MethodPut:
	case inertStartWrite(req.URL.Path):
		m.outstanding.Add(1)
		defer m.outstanding.Add(-1)
		if m.first(req.URL.Path) {
			m.arrived.Done()
		}
		m.await()
		if m.resend != "" && strings.Contains(req.URL.Path, m.resend) && m.resent.CompareAndSwap(false, true) {
			return &http.Response{StatusCode: http.StatusInternalServerError, Body: http.NoBody, Header: http.Header{}, Request: req}, nil
		}
	case strings.Contains(req.URL.Path, "/runs/"):
		m.noteManifest()
	}
	return m.next.RoundTrip(req)
}

func (m *meetPuts) await() {
	select {
	case <-m.met:
	case <-time.After(2 * time.Second):
		m.gaveUp.Store(true)
	}
}

// noteManifest records a manifest PUT that started before the inert writes had met, or while any
// of them was still outstanding: the manifest commits the run, so nothing it depends on may still
// be in flight beside it.
func (m *meetPuts) noteManifest() {
	if m.outstanding.Load() > 0 {
		m.manifestEarly.Store(true)
		return
	}
	select {
	case <-m.met:
	default:
		m.manifestEarly.Store(true)
	}
}

func inertStartWrite(path string) bool {
	for _, prefix := range []string{"/events/", "/index/", "/children/"} {
		if strings.Contains(path, prefix) {
			return true
		}
	}
	return false
}

// TestStartWritesInertObjectsTogether verifies the START event, index marker and parent link are
// in flight at once, and that the manifest is written only after all three.
func TestStartWritesInertObjectsTogether(t *testing.T) {
	h := newLeaseHarness(t)
	transport := newMeetPuts(http.DefaultTransport)
	s := h.storeOver("node-a", 10*time.Second, transport)

	run := Run{ID: "together", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq", Parent: ulid.Make()}
	if err := appendStarted(s, run); err != nil {
		t.Fatalf("failed to start run: %v", err)
	}
	if transport.gaveUp.Load() {
		t.Fatal("expected the event, index marker and parent link written concurrently")
	}
	if transport.manifestEarly.Load() {
		t.Fatal("expected the manifest written only after the other three")
	}
}

// TestFailedStartDoesNotShadowTheLastOutcome fails a start's event write while its index marker
// lands. The marker names a run that never existed, and a caller resolving an id by its newest run
// would otherwise follow it and be told there is no outcome, when the resource has one.
func TestFailedStartDoesNotShadowTheLastOutcome(t *testing.T) {
	for _, archived := range []bool{false, true} {
		name := map[bool]string{false: "completed", true: "archived"}[archived]
		t.Run(name, func(t *testing.T) {
			h := newLeaseHarness(t)
			transport := &refusePuts{next: http.DefaultTransport}
			s := h.storeOver("node-a", 10*time.Second, transport)
			ctx := context.Background()

			done := startRun(t, s, "shadowed")
			finishRun(t, s, done)
			if archived {
				// Archiving keeps a run's history record and index marker and drops its manifest.
				if err := s.deleteObject(ctx, s.manifestKey(done.StartVersion)); err != nil {
					t.Fatalf("archiving the finished run: %v", err)
				}
			}

			failed := Run{ID: "shadowed", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
			events := "/events/"
			transport.refuse(events)
			if err := appendStarted(s, failed); err == nil {
				t.Fatal("expected the start to fail")
			}
			transport.allow()

			if _, _, err := s.getManifest(ctx, failed.StartVersion); !errors.Is(err, ErrFsmNotFound) {
				t.Fatalf("expected no manifest for the failed start, got %v", err)
			}

			runs, err := s.Runs(ctx, "orderReq", "shadowed")
			switch {
			case err != nil:
				t.Fatalf("listing the resource's runs: %v", err)
			case len(runs) != 1:
				t.Fatalf("expected only the run that happened, got %v", runs)
			case runs[0] != done.StartVersion:
				t.Fatalf("expected %s, got %s", done.StartVersion, runs[0])
			}
		})
	}
}

// TestChildrenExcludesAStartThatNeverCommitted lands a child's parent link and nothing after it.
// Children listed the link itself, so a parent could be told about a child that never existed,
// while ActiveChildren — which reads manifests — never was.
func TestChildrenExcludesAStartThatNeverCommitted(t *testing.T) {
	h := newLeaseHarness(t)
	transport := &refusePuts{next: http.DefaultTransport}
	s := h.storeOver("node-a", 10*time.Second, transport)
	ctx := context.Background()
	parent := ulid.Make()

	failed := Run{ID: "phantom", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq", Parent: parent}
	events := "/events/"
	transport.refuse(events)
	if err := appendStarted(s, failed); err == nil {
		t.Fatal("expected the start to fail")
	}
	transport.allow()

	switch children, err := s.Children(ctx, parent); {
	case err != nil:
		t.Fatalf("listing children: %v", err)
	case len(children) != 0:
		t.Fatalf("expected no child for a start that never committed, got %v", children)
	}

	// A child that did commit is listed, and goes on being listed once archived.
	real := Run{ID: "child", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq", Parent: parent}
	if err := appendStarted(s, real); err != nil {
		t.Fatalf("starting the child: %v", err)
	}
	finishRun(t, s, real)
	if err := s.deleteObject(ctx, s.manifestKey(real.StartVersion)); err != nil {
		t.Fatalf("archiving the child: %v", err)
	}

	switch children, err := s.Children(ctx, parent); {
	case err != nil:
		t.Fatalf("listing children: %v", err)
	case len(children) != 1 || children[0] != real.StartVersion:
		t.Fatalf("expected the archived child still listed, got %v", children)
	}
}

// TestRunsPropagatesAnUnreadableManifest pins that resolving the listing cannot turn a storage
// failure into an absence: a query that cannot read a run must say so, not report the run gone.
func TestRunsPropagatesAnUnreadableManifest(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.store("node-a", 10*time.Second)

	run := startRun(t, s, "unreadable")
	h.s3.SetFailGet(s.manifestKey(run.StartVersion))

	if _, err := s.Runs(context.Background(), "orderReq", "unreadable"); err == nil {
		t.Fatal("an unreadable manifest was reported as a run that is gone")
	}
}

// inertWrites are a START's writes between the lock and the manifest, in the order the RFC lists
// them. A crash among them leaves an arbitrary subset rather than a prefix, so every subset is
// exercised.
var inertWrites = []string{"/events/", "/index/", "/children/"}

// failedSubset names the writes a mask refuses, for a subtest name.
func failedSubset(mask int) string {
	failed := []string{}
	for i, write := range inertWrites {
		if mask&(1<<i) != 0 {
			failed = append(failed, strings.Trim(write, "/"))
		}
	}
	if len(failed) == 0 {
		return "none"
	}
	return strings.Join(failed, "+")
}

// TestStartLeavesNoRunWhateverSubsetLands refuses every subset of a START's inert writes. The
// manifest commits the run, so unless all three land there is no run — and no public query may
// report one from the markers that did land, which outlive the start that wrote them.
func TestStartLeavesNoRunWhateverSubsetLands(t *testing.T) {
	for mask := range 1 << len(inertWrites) {
		t.Run(failedSubset(mask), func(t *testing.T) {
			h := newLeaseHarness(t)
			transport := &refusePuts{next: http.DefaultTransport}
			s := h.storeOver("node-a", 50*time.Millisecond, transport)
			ctx := context.Background()

			parent := ulid.Make()
			old := testULID(t, uint64(time.Now().Add(-time.Minute).UnixMilli()))
			run := Run{ID: "subset", StartVersion: old, Action: "deploy", TypeName: "orderReq", Parent: parent}

			refused := []string{}
			for i, write := range inertWrites {
				if mask&(1<<i) != 0 {
					refused = append(refused, write)
				}
			}
			transport.refuse(refused...)
			err := appendStarted(s, run)
			transport.allow()

			if mask == 0 {
				if err != nil {
					t.Fatalf("expected the start to succeed with every write landing, got %v", err)
				}
				switch runs, listErr := s.Runs(ctx, "orderReq", "subset"); {
				case listErr != nil:
					t.Fatalf("listing the resource's runs: %v", listErr)
				case len(runs) != 1 || runs[0] != run.StartVersion:
					t.Fatalf("expected the committed run listed, got %v", runs)
				}
				return
			}

			if err == nil {
				t.Fatal("expected the start to fail")
			}
			if _, _, err := s.getManifest(ctx, run.StartVersion); !errors.Is(err, ErrFsmNotFound) {
				t.Fatalf("expected no manifest, got %v", err)
			}

			runs, err := s.Runs(ctx, "orderReq", "subset")
			if err != nil || len(runs) != 0 {
				t.Fatalf("expected no run listed for the resource, got %v, err %v", runs, err)
			}
			children, err := s.Children(ctx, parent)
			if err != nil || len(children) != 0 {
				t.Fatalf("expected the parent to list no child, got %v, err %v", children, err)
			}
			active, err := s.ActiveChildren(ctx, parent)
			if err != nil || len(active) != 0 {
				t.Fatalf("expected the parent to see no active child, got %v, err %v", active, err)
			}
			entries, err := s.scanLocks(ctx, s.lockPrefix("orderReq"))
			if err != nil || len(entries) != 0 {
				t.Fatalf("expected the scan to resolve no run, got %v, err %v", entries, err)
			}
			if !objectGone(t, s, runLockKey(s, run)) {
				t.Fatal("expected the orphaned lock reaped")
			}

			startRun(t, s, "subset")
		})
	}
}

// TestStartBarrierCountsEachWriteOnce re-sends one of a START's inert writes, as the SDK's retryer
// does when a write lands and its answer fails. The barrier must count the key once: a
// retransmission that satisfied it would let two writes pass for three, and one that drove it past
// zero would panic the run.
func TestStartBarrierCountsEachWriteOnce(t *testing.T) {
	h := newLeaseHarness(t)
	transport := newMeetPuts(http.DefaultTransport)
	transport.resend = "/index/"
	s := h.storeOver("node-a", 10*time.Second, transport)

	run := Run{ID: "resent", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq", Parent: ulid.Make()}
	if err := appendStarted(s, run); err != nil {
		t.Fatalf("failed to start run: %v", err)
	}
	switch {
	case transport.gaveUp.Load():
		t.Fatal("expected the three inert writes to meet despite the re-send")
	case transport.manifestEarly.Load():
		t.Fatal("expected the manifest written only after the other three")
	}
}
