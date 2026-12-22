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
// only after another node has run the same run to its end. The roster is by then what it was when the
// admission was sent: a queue nobody is on.
//
// Where an ETag names one write, the late one is refused. Where it is the body's MD5, as on Tigris
// and S3, it is not, and a finished run takes a slot that nobody gives back. The entry goes once it is
// stale, a lease timeout after it was sent. The second case records that exposure, and is not what the
// queue should do: whoever closes it turns stranded to false (docs/notes/etag-aba-audit.md).
func TestLateAdmissionMeetsADrainedQueue(t *testing.T) {
	for _, tc := range []struct {
		name         string
		contentETags bool
		stranded     bool
	}{
		{name: "an etag for every write"},
		{name: "the body's MD5", contentETags: true, stranded: true},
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
			if stranded := findJob(roster, run.StartVersion) != nil; stranded != tc.stranded {
				t.Errorf("the finished run is on the roster: %t, want %t", stranded, tc.stranded)
			}
			startQueuedRun(t, peer, "next", "deploys")
			claimed, err := peer.claimRuns(ctx, []fsmKey{deployKey})
			if err != nil {
				t.Fatalf("claimRuns: %v", err)
			}
			if blocked := len(claimed) == 0; blocked != tc.stranded {
				t.Errorf("the next run on the queue is kept waiting: %t, want %t", blocked, tc.stranded)
			}
		})
	}
}
