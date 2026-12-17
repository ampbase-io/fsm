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

// refusePuts refuses every PUT whose key contains match, standing in for a process that died
// before that write.
type refusePuts struct {
	next http.RoundTripper

	match atomic.Pointer[string]
}

func (r *refusePuts) RoundTrip(req *http.Request) (*http.Response, error) {
	match := r.match.Load()
	if match == nil || req.Method != http.MethodPut || !strings.Contains(req.URL.Path, *match) {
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

			transport.match.Store(&died)
			if err := appendStarted(s, run); err == nil {
				t.Fatal("expected the start to fail")
			}
			transport.match.Store(nil)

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
	manifests := "/runs/"
	transport.match.Store(&manifests)
	if err := appendStarted(s, run); err == nil {
		t.Fatal("expected the start to fail")
	}
	transport.match.Store(nil)

	if err := appendStarted(s, run); err != nil {
		t.Fatalf("expected the retried start to succeed, got %v", err)
	}
	if !owns(s, run.StartVersion) {
		t.Fatal("expected the retried start to hold the run's lease")
	}
}

// meetPuts holds each PUT of a START's event, index marker and parent link until all three are
// in flight at once. Writes sent one after another never meet, and the wait gives up.
type meetPuts struct {
	next http.RoundTripper

	arrived sync.WaitGroup
	met     chan struct{}
	gaveUp  atomic.Bool

	// manifestEarly records a manifest PUT sent before the three had met.
	manifestEarly atomic.Bool
}

func newMeetPuts(next http.RoundTripper) *meetPuts {
	m := &meetPuts{next: next, met: make(chan struct{})}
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
		m.arrived.Done()
		m.await()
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

func (m *meetPuts) noteManifest() {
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
