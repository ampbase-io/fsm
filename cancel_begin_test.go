package fsm

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"
	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
)

// TestCancelWhileTheRunBegins has an operator's cancel reach a run while the write that records it started
// is on its way. The write is not the transition's: ended by the cancel, it is taken for one storage
// failed, and the run is handed back, for a claim pass to find up to an interval later. The run begins, and
// ends canceled with its finalizers run. Object backend only: a BoltDB write cannot be interrupted.
func TestCancelWhileTheRunBegins(t *testing.T) {
	bucket := fake.NewS3(t)
	cfg := &ObjectStorageConfig{Bucket: bucket.Bucket(), Client: bucket.Client()}
	quietLeases(cfg) // no pass comes back for a run handed back
	m, err := New(Config{ObjectStorage: cfg, NodeID: "node-1"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { m.Shutdown(5 * time.Second) })

	finalized := make(chan error, 1)
	start, _, err := m.Register[orderReq, orderResp]("begin").
		Start("work", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}).
		End("done", WithFinalizers(func(_ context.Context, _ *Request[orderReq, orderResp], runErr RunErr) { finalized <- runErr.Err })).
		Build(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	// The first read of the manifest is SetRunning's: the START that made it holds the lease.
	held := bucket.Hold(func(r *http.Request) bool {
		return r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/runs/")
	})
	t.Cleanup(held.Release)
	version, err := start(context.Background(), "order-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatal(err)
	}
	within(t, held.Arrived(), 5*time.Second, "the read of the run's start")
	if !m.cancelRunning(version, &CancelError{Reason: "operator"}) {
		t.Fatal("the run is not registered")
	}
	held.Release()

	mustCancelError(t, within(t, finalized, 5*time.Second, "the finalizer"), "operator", "the finalizer")
	mustCancelError(t, waitFor(m, version), "operator", "Wait")
	manifest := mustManifest(t, m.store.(*objectStore), version)
	if manifest.GetHaltKind() != fsmv1.HaltKind_HALT_KIND_CANCELED {
		t.Errorf("the run ended %s", manifest.GetHaltKind())
	}
}
