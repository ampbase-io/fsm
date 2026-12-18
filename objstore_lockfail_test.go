package fsm

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
)

// TestTakeLockPropagatesAnUnreadableManifest pins that a lock holder whose manifest cannot be read
// is not reported as a live run. Answering a 500 with AlreadyRunning tells a caller its start was
// refused because the resource is busy, when nothing at all is known about the holder — and a
// caller that trusts it mistakes a failed start for successful deduplication.
func TestTakeLockPropagatesAnUnreadableManifest(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.store("node-a", time.Minute)
	held := startRun(t, s, "held")

	h.s3.SetFailGet(s.manifestKey(held.StartVersion))

	second := Run{ID: "held", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
	versionBytes, err := second.StartVersion.MarshalText()
	if err != nil {
		t.Fatalf("marshaling the run version: %v", err)
	}

	err = s.takeLock(context.Background(), s.lockKey(second), second.StartVersion, versionBytes)
	var already *AlreadyRunningError
	switch {
	case errors.As(err, &already):
		t.Fatalf("an unreadable manifest was reported as a live run: %v", err)
	case err == nil:
		t.Fatal("an unreadable manifest let the lock be taken")
	}
}

// TestDeleteUnchangedRefusesAnEmptyEtag pins that the conditional delete cannot degrade into an
// unconditional one. Storage may read an empty If-Match as "any", which would delete whichever
// run holds the key rather than the one the caller read.
func TestDeleteUnchangedRefusesAnEmptyEtag(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.store("node-a", time.Minute)
	held := startRun(t, s, "held")
	key := s.lockKey(held)

	if err := s.deleteUnchanged(context.Background(), key, ""); err == nil {
		t.Fatal("an empty etag was sent as a condition")
	}
	if _, _, err := s.lockOwner(context.Background(), key); err != nil {
		t.Fatalf("the lock was deleted without a condition: %v", err)
	}
}

// TestFinishFreesTheQueueSlotWhenHistoryFails pins that a run's queue slot is given back even when
// its history record cannot be written. The run is over either way, and a slot held back by a
// failed history write blocks the next run on a capacity-one queue until the roster entry goes
// stale. The failure is still reported to the caller.
func TestFinishFreesTheQueueSlotWhenHistoryFails(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := context.Background()

	s, err := newObjectStore(ctx, slog.Default(), testInstruments(t), &ObjectStorageConfig{
		Bucket:       h.s3.Bucket(),
		Client:       h.s3.Client(),
		LeaseTimeout: time.Minute,
	}, "node-a", nil, map[string]int{"q": 1})
	if err != nil {
		t.Fatalf("building the store: %v", err)
	}
	t.Cleanup(func() { s.Close() })

	run := startRun(t, s, "queued")
	switch admitted, err := s.admitQueued(ctx, "q", run.StartVersion); {
	case err != nil:
		t.Fatalf("admitting the run: %v", err)
	case !admitted:
		t.Fatal("the run was not admitted to its queue")
	}

	date := ulid.Time(run.StartVersion.Time()).Format(time.DateOnly)
	h.s3.SetFailPut(s.historyKey(date, run.StartVersion))

	manifest := &fsmv1.RunManifest{Queue: "q"}
	finish := &fsmv1.StateEvent{Type: fsmv1.EventType_EVENT_TYPE_FINISH, Id: run.ID}
	if err := s.cleanUpFinished(ctx, run, manifest, finish); err == nil {
		t.Fatal("a failed history write was not reported")
	}

	q, _, err := s.getQueue(ctx, "q")
	if err != nil {
		t.Fatalf("reading the roster: %v", err)
	}
	if findJob(q, run.StartVersion) != nil {
		t.Fatal("the finished run still holds its queue slot after a failed history write")
	}
}
