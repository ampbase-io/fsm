package fsm

import (
	"context"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// headerWatch records every request the backend sends and the ones that reached storage without
// the leader-routing header, whatever helper issued them.
type headerWatch struct {
	next http.RoundTripper

	mu      sync.Mutex
	methods map[string]int
	lists   int
	bare    []string
}

func (w *headerWatch) RoundTrip(req *http.Request) (*http.Response, error) {
	w.mu.Lock()
	w.methods[req.Method]++
	if req.URL.Query().Has("list-type") {
		w.lists++
	}
	if req.Header.Get("X-Tigris-Consistent") != "true" {
		w.bare = append(w.bare, req.Method+" "+req.URL.Path)
	}
	w.mu.Unlock()
	return w.next.RoundTrip(req)
}

func (w *headerWatch) saw(method string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.methods[method]
}

func (w *headerWatch) listed() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.lists
}

func (w *headerWatch) unrouted() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.bare)
}

// TestEveryRequestIsLeaderRouted pins the header on every request shape the backend issues, not
// only on reads. Across regions a conditional write that misses it is decided against the writing
// region's own view, and two nodes in two regions both win one compare-and-swap — a divergence no
// retry or re-read recovers from, and one the in-process fake cannot reproduce. All this test can
// do is hold the header on, at every site.
func TestEveryRequestIsLeaderRouted(t *testing.T) {
	h := newLeaseHarness(t)
	watch := &headerWatch{next: http.DefaultTransport, methods: map[string]int{}}
	client := s3.New(h.s3.Client().Options(), func(o *s3.Options) {
		o.HTTPClient = &http.Client{Transport: watch}
	})
	s := h.storeWith("node-a", 10*time.Second, client)

	ctx := context.Background()
	run := startRun(t, s, "routed-1")
	if err := appendComplete(s, run); err != nil {
		t.Fatalf("failed to append the complete event: %v", err)
	}
	if err := appendFinished(s, run); err != nil {
		t.Fatalf("failed to append the finish event: %v", err)
	}
	if _, _, err := s.getManifest(ctx, run.StartVersion); err != nil {
		t.Fatalf("failed to read the manifest: %v", err)
	}
	if _, err := s.listRunEvents(ctx, run.ID, run.Action, run.StartVersion); err != nil {
		t.Fatalf("failed to list the run's events: %v", err)
	}
	if err := s.deleteObject(ctx, s.lockKey(run)); err != nil {
		t.Fatalf("failed to delete the lock: %v", err)
	}

	for _, method := range []string{http.MethodPut, http.MethodGet, http.MethodDelete} {
		if watch.saw(method) == 0 {
			t.Fatalf("no %s reached storage, so the test proves nothing about it", method)
		}
	}
	if watch.listed() == 0 {
		t.Fatal("no listing reached storage, so the test proves nothing about the paginator")
	}
	if bare := watch.unrouted(); len(bare) > 0 {
		t.Fatalf("%d of %d requests were not leader-routed: %v", len(bare), watch.saw(http.MethodPut)+watch.saw(http.MethodGet)+watch.saw(http.MethodDelete), bare)
	}
}
