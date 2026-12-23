package fsm

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
	"github.com/oklog/ulid/v2"
)

func TestReview111ClaimParentAfterLostAnswer(t *testing.T) {
	for _, status := range []int{unanswered, http.StatusInternalServerError} {
		for _, change := range []bool{false, true} {
			t.Run(fmt.Sprintf("status=%d/change=%t", status, change), func(t *testing.T) {
				h := newNodeHarness(t)
				run := startWaiting(t, h.peer, Run{Parent: ulid.Make()}, true)
				foreign := ulid.Make()
				landed := false
				h.next(putRun(run), func(req *http.Request, send sender) (*http.Response, error) {
					resp, err := losesAnswer(status)(req, send)
					landed = true
					if change {
						h.rewriteRun(run.StartVersion, func(m *fsmv1.RunManifest) { m.Parent = versionBytes(foreign) })
					}
					return resp, err
				})
				claimed := h.claim()
				if !landed {
					t.Fatal("claim not attempted")
				}
				if !change {
					if len(claimed) != 1 {
						t.Fatal("valid claim was lost")
					}
					return
				}
				if len(claimed) == 0 {
					return
				}
				r := claimed[0].resource
				if err := run.Parent.UnmarshalText(r.active.GetOptions().GetParent()); err != nil {
					t.Fatal(err)
				}
				run.token = r.token
				if !h.self.beginExecution(run.token) {
					t.Fatal("contradictory claim returned but dispatch refused")
				}
				defer h.self.endExecution(run.token)
				if err := h.self.SetRunning(context.Background(), run); err != nil {
					t.Fatal(err)
				}
				finishRun(t, h.self, run)
				children, err := h.peer.Children(context.Background(), foreign)
				if err != nil {
					t.Fatal(err)
				}
				t.Errorf("resumed despite lock disagreement; foreign parent now lists %v, run=%s", children, run.StartVersion)
			})
		}
	}
}
