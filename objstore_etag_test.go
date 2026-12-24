package fsm

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

// TestLateAdmissionMeetsADrainedQueue covers an admission its node gave up on, which storage applies
// only after another node has run the same run to its end. The queue is by then as empty as it was when
// the admission was sent, and the late one has to be refused all the same: a finished run would
// otherwise hold a slot until its entry is stale.
//
// Where an ETag names one write, that takes nothing. Where it is the body's MD5, as on Tigris and S3,
// it takes a roster that never holds the same bytes twice, which is what its revision is for
// (docs/notes/etag-aba-audit.md).
func TestLateAdmissionMeetsADrainedQueue(t *testing.T) {
	for _, tc := range []struct {
		name         string
		contentETags bool
	}{
		{name: "an etag for every write"},
		{name: "the body's MD5", contentETags: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newLeaseHarness(t)
			h.s3.ContentETags = tc.contentETags
			ctx, queues := context.Background(), map[string]int{"deploys": 1}
			gone := h.queueStore("node-gone", 30*time.Second, queues)
			peer := h.queueStore("node-peer", 30*time.Second, queues)

			claimAndFinish := func(run Run) {
				t.Helper()
				claimed, err := peer.claimRuns(ctx, []fsmKey{deployKey})
				if err != nil || len(claimed) != 1 {
					t.Fatalf("the peer claimed %d runs, want %s: %v", len(claimed), run.ID, err)
				}
				run.token = claimed[0].resource.token
				finishRun(t, peer, run)
			}
			claimAndFinish(startQueuedRun(t, peer, "first", "deploys")) // leaves the roster empty

			run := startQueuedRun(t, peer, "late", "deploys")
			held := h.s3.Hold(func(r *http.Request) bool {
				if r.Method != http.MethodPut || !strings.HasSuffix(r.URL.Path, gone.queueKey("deploys")) {
					return false
				}
				// Storage refuses a write whose caller left halfway through it.
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Errorf("reading the admission: %v", err)
				}
				r.Body = io.NopCloser(bytes.NewReader(body))
				return strings.Contains(string(body), "node-gone")
			})
			claimCtx, giveUp := context.WithCancel(ctx)
			defer giveUp()
			returned := make(chan int, 1)
			go func() {
				claimed, _ := gone.claimRuns(claimCtx, []fsmKey{deployKey})
				returned <- len(claimed)
			}()
			within(t, held.Arrived(), 5*time.Second, "the admission to reach storage")
			giveUp()
			if n := within(t, returned, 5*time.Second, "the claim to give up"); n != 0 {
				t.Fatalf("the claim that gave up claimed %d runs", n)
			}

			claimAndFinish(run)
			before := h.s3.Puts()
			held.Release()
			eventually(t, 5*time.Second, func() bool { return h.s3.Puts() > before }, "the late admission was never applied")

			roster, _, err := peer.getQueue(ctx, "deploys")
			if err != nil {
				t.Fatalf("getQueue: %v", err)
			}
			if findJob(roster, run.StartVersion) != nil {
				t.Error("the finished run is on the roster")
			}
			startQueuedRun(t, peer, "next", "deploys")
			claimed, err := peer.claimRuns(ctx, []fsmKey{deployKey})
			if err != nil {
				t.Fatalf("claimRuns: %v", err)
			}
			if len(claimed) == 0 {
				t.Error("the next run on the queue is kept waiting")
			}
		})
	}
}
