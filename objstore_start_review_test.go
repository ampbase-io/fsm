package fsm

import (
	"context"
	"errors"
	"net/http"
	"testing"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
)

func TestReview125CommittedMismatch(t *testing.T) {
	for _, change := range []bool{false, true} {
		h := newNodeHarness(t)
		run := deployRun("committed")
		run.Parent = ulid.Make()
		h.next(putRun(run), func(req *http.Request, send sender) (*http.Response, error) {
			if _, err := send(req); err != nil {
				return nil, err
			}
			h.takenByPeer(run, "finished")
			if change {
				h.rewriteRun(run.StartVersion, func(m *fsmv1.RunManifest) { m.Parent = nil })
			}
			return reply(req, unanswered, ""), nil
		})
		err := startOutcome(h.self, &run, true)
		if _, readErr := h.peer.History(context.Background(), run.StartVersion); readErr != nil {
			t.Fatal(readErr)
		}
		if !change && err != nil {
			t.Fatal(err)
		}
		if err == nil {
			continue
		}
		if _, ok := errors.AsType[*StartUnknownError](err); ok {
			continue
		}
		retry := deployRun(run.ID)
		retry.Parent = run.Parent
		if again := startOutcome(h.peer, &retry, true); again != nil {
			t.Fatalf("retry: %v", again)
		}
		t.Errorf("first run finished, Start returned ordinary failure %v and retry committed %s", err, retry.StartVersion)
	}
}
