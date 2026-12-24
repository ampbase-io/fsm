package fsm

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
	"github.com/oklog/ulid/v2"
)

// The 404s a bucket gave when asked (docs/notes/bucket-answers.md), and one that names no code, which
// something between this node and storage can answer.
const (
	noSuchKeyBody    = "<Error><Code>NoSuchKey</Code></Error>"
	noSuchBucketBody = "<Error><Code>NoSuchBucket</Code></Error>"
)

// otherNotFound is the 404s that say nothing of the key asked about.
var otherNotFound = map[string]string{"no such bucket": noSuchBucketBody, "a bare 404": ""}

// TestConditionalWriteOnMissingKey verifies that only NoSuchKey tells a conditional write or delete
// that its object is gone. Any other 404 is storage that failed: the object may be there as it was.
func TestConditionalWriteOnMissingKey(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	h := newNodeHarness(t)
	key := h.self.key("locks", "held")
	if err := h.self.putIfAbsent(ctx, key, []byte("held")); err != nil {
		t.Fatalf("failed to write the object: %v", err)
	}
	_, etag, err := h.self.getObject(ctx, key)
	if err != nil {
		t.Fatalf("failed to read the object: %v", err)
	}
	update := func() error { return h.self.putIfMatch(ctx, key, []byte("new"), etag) }
	replace := func() error {
		_, err := h.self.replace(ctx, key, &fsmv1.NodeEpoch{Last: 1}, etag)
		return err
	}
	remove := func() error { return h.self.deleteUnchanged(ctx, key, etag) }

	for _, tc := range []struct {
		name, request string
		send          func() error
		gone          error
	}{
		{"update", "PUT " + key, update, errEtagMismatch},
		{"replace", "PUT " + key, replace, errEtagMismatch},
		{"delete", "DELETE " + key, remove, nil},
	} {
		h.next(tc.request, answers(http.StatusNotFound, noSuchKeyBody))
		if err := tc.send(); !errors.Is(err, tc.gone) {
			t.Errorf("%s of a missing key: %v, want %v", tc.name, err, tc.gone)
		}
		for name, body := range otherNotFound {
			h.next(tc.request, answers(http.StatusNotFound, body))
			err := tc.send()
			if err == nil || errors.Is(err, errEtagMismatch) || errors.Is(err, ErrFsmNotFound) || !isNotFound(err) {
				t.Errorf("%s answered %s: %v, want the storage error", tc.name, name, err)
			}
		}
	}
	if body, _, err := h.self.getObject(ctx, key); err != nil || string(body) != "held" {
		t.Errorf("the object is %q (%v), want it as it was", body, err)
	}
}

// TestLockNotDeletedByOtherNotFound verifies what each caller of the lock's conditional delete does
// when the answer does not say the lock is gone: none goes on as if it were.
func TestLockNotDeletedByOtherNotFound(t *testing.T) {
	t.Parallel()
	for name, body := range otherNotFound {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			t.Run("finish", func(t *testing.T) {
				h := newNodeHarness(t)
				run := startRun(t, h.self, "finish")
				lock := h.self.lockKey(run)
				h.next("DELETE "+lock, answers(http.StatusNotFound, body))
				finishRun(t, h.self, run) // the run is over whatever becomes of its cleanup
				if got := counterValue(t, collect(t, h.reader), "fsm.run.cleanup.failures", attrCleanupStep, cleanupLock); got != 1 {
					t.Errorf("%d failed lock deletes are counted, want 1", got)
				}
				if objectGone(t, h.self, lock) {
					t.Fatal("the lock is gone, want it left")
				}
				if _, err := h.self.claimRuns(context.Background(), []fsmKey{deployKey}); err != nil {
					t.Fatalf("failed to claim: %v", err)
				}
				if !objectGone(t, h.self, lock) {
					t.Error("the next claim scan left the finished run's lock")
				}
			})

			t.Run("start over a finished run's lock", func(t *testing.T) {
				h := newNodeHarness(t)
				first := startRun(t, h.self, "start")
				lock := h.self.lockKey(first)
				h.next("DELETE "+lock, answers(http.StatusNotFound, body))
				finishRun(t, h.self, first)

				h.next("DELETE "+lock, answers(http.StatusNotFound, body))
				second := Run{ID: "start", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
				err := appendStarted(h.self, &second)
				if err == nil || !strings.Contains(err.Error(), "failed to delete orphaned lock") {
					t.Errorf("START = %v, want the failed delete", err)
				}
				if !objectGone(t, h.self, h.self.manifestKey(second.StartVersion)) {
					t.Error("the refused START left a run")
				}
				third := Run{ID: "start", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
				if err := appendStarted(h.self, &third); err != nil {
					t.Errorf("a START once storage answers: %v", err)
				}
			})
		})
	}
}

// TestUpdateAnsweredOtherNotFoundIsNotReadAgain verifies a manifest write that storage failed is
// reported as that, and not taken for a write another one beat: nothing is read or sent again.
func TestUpdateAnsweredOtherNotFoundIsNotReadAgain(t *testing.T) {
	t.Parallel()
	for name, body := range otherNotFound {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := startRun(t, h.self, "update")
			h.next(putRun(run), answers(http.StatusNotFound, body))
			before := len(h.wire.all())
			_, err := h.self.casManifest(context.Background(), run.StartVersion, func(m *fsmv1.RunManifest) error {
				m.RetryCount++
				return nil
			})
			if err == nil || !isNotFound(err) {
				t.Errorf("the update: %v, want the storage error", err)
			}
			if sent, want := h.wire.all()[before:], []string{getRun(run), putRun(run)}; !slices.Equal(sent, want) {
				t.Errorf("it sent %q, want %q", sent, want)
			}
		})
	}
}
