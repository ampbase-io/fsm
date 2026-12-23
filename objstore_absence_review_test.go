package fsm

import (
	"context"
	"errors"
	"net/http"
	"testing"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
	"github.com/oklog/ulid/v2"
)

func TestReview116UnknownLock(t *testing.T) {
	for name, body := range map[string]string{"control": "read", "bare404": "", "bucket": "<Error><Code>NoSuchBucket</Code></Error>"} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			s, wire := newLeaseHarness(t).wiredStore("node-a")
			run := startChild(t, s, "lost", ulid.Make())
			finishRun(t, s, run)
			v := run.StartVersion
			ageRun(t, s, v, pastRetention)
			loseFinish(t, s, run)
			b, err := lockBody(run)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.putIfAbsent(ctx, s.lockKey(run), b); err != nil {
				t.Fatal(err)
			}
			setManifest(t, s, v, func(m *fsmv1.RunManifest) { m.Parent = nil })
			marker := markerOf(t, s, v)
			if name != "control" {
				req := "GET " + s.lockKey(run)
				wire.mu.Lock()
				n := wire.sends[req]
				wire.mu.Unlock()
				wire.on(req, n+1, answers(http.StatusNotFound, body))
			}
			result, err := visit(s, marker)
			if err == nil || isArchived(t, s, v) || objectGone(t, s, marker) {
				he, readErr := s.History(ctx, v)
				t.Errorf("result %s err %v marker gone %v history err %v reconstructed %t parent %q want %s", result, err, objectGone(t, s, marker), readErr, he.GetOrigin() == fsmv1.HistoryOrigin_HISTORY_ORIGIN_MANIFEST, he.GetActiveEvent().GetOptions().GetParent(), run.Parent)
			}
		})
	}
}

func TestReview116HistoryOnStorage404(t *testing.T) {
	for name, body := range map[string]string{"bare404": "", "bucket": "<Error><Code>NoSuchBucket</Code></Error>"} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			s, wire := newLeaseHarness(t).wiredStore("node-a")
			run := startRun(t, s, "present")
			finishRun(t, s, run)
			v := run.StartVersion
			deleteHistory(t, s, v)
			key := string(mustManifest(t, s, v).GetEndEventKey())
			wire.on("GET "+key, 1, answers(http.StatusNotFound, body))
			_, err := s.History(ctx, v)
			if err == nil || errors.Is(err, ErrFsmNotFound) || errors.Is(err, ErrHistoryUnavailable) {
				t.Errorf("expected storage error for a known terminal run, got %v", err)
			}
			if _, err := s.History(ctx, v); err != nil {
				t.Fatalf("control read failed: %v", err)
			}
		})
	}
}
