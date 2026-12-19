package fsm

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"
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

	before := h.s3.Deletes()
	if err := s.deleteUnchanged(context.Background(), key, ""); err == nil {
		t.Fatal("an empty etag was sent as a condition")
	}
	if sent := h.s3.Deletes() - before; sent != 0 {
		t.Fatalf("expected no DELETE for an empty etag, got %d", sent)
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

	bus := &rosterOnPending{EventBus: fake.NewBus()}
	s, err := newObjectStore(ctx, slog.Default(), testInstruments(t), &ObjectStorageConfig{
		Bucket:       h.s3.Bucket(),
		Client:       h.s3.Client(),
		LeaseTimeout: time.Minute,
	}, "node-a", bus, map[string]int{"q": 1})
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

	bus.read = func() int {
		q, _, err := s.getQueue(ctx, "q")
		if err != nil {
			t.Errorf("reading the roster at the publish: %v", err)
		}
		return len(q.GetJobs())
	}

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

	// The slot is free to the next run now, not once the roster entry goes stale.
	switch admitted, err := s.admitQueued(ctx, "q", ulid.Make()); {
	case err != nil:
		t.Fatalf("admitting the waiting run: %v", err)
	case !admitted:
		t.Fatal("the waiting run was refused a slot the finished run no longer holds")
	}

	switch {
	case !bus.seen:
		t.Fatal("no pending notification followed the release")
	case bus.jobs != 0:
		t.Fatalf("pending was published while the roster still held %d job(s)", bus.jobs)
	}
}

// TestStaleReleaseLeavesTheSuccessorsLock holds a finishing run's release between the read of its
// own lock and the DELETE that read authorizes, and lets the successor take the key in that
// window. The conditional delete must be refused: the successor keeps the lock, and a third start
// is told the successor holds the resource.
func TestStaleReleaseLeavesTheSuccessorsLock(t *testing.T) {
	h := newLeaseHarness(t)
	a := h.store("node-a", 10*time.Second)
	b := h.store("node-b", 10*time.Second)
	c := h.store("node-c", 10*time.Second)
	ctx := context.Background()

	first := startRun(t, a, "handoff")
	lockKey := runLockKey(a, first)

	var second Run
	h.s3.SetPreDelete(func(key string) {
		if key != lockKey {
			return
		}
		// The successor's own reap of this lock is a DELETE too, so the hook stands down before
		// starting it.
		h.s3.SetPreDelete(nil)
		second = startRun(t, b, "handoff")
	})
	finishRun(t, a, first)

	owner, _, err := c.lockOwner(ctx, lockKey)
	switch {
	case err != nil:
		t.Fatalf("expected the successor's lock to survive the stale release, got %v", err)
	case owner != second.StartVersion:
		t.Fatalf("expected the lock held by the successor %s, got %s", second.StartVersion, owner)
	}

	third := Run{ID: "handoff", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
	var running *AlreadyRunningError
	switch err := appendStarted(c, third); {
	case !errors.As(err, &running):
		t.Fatalf("expected a third start refused as already running, got %v", err)
	case running.Version != second.StartVersion:
		t.Fatalf("expected the refusal to name the successor %s, got %s", second.StartVersion, running.Version)
	}
}

// TestStaleEtagCannotRemoveTheSuccessorsLock replays a release whose DELETE landed while its
// answer was lost. The retry carries the etag of an object that is gone, and the key now holds the
// successor's lock, which the condition must protect.
func TestStaleEtagCannotRemoveTheSuccessorsLock(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.store("node-a", 10*time.Second)
	ctx := context.Background()
	key := s.key("locks", "lost-answer")

	first, second := ulid.Make(), ulid.Make()
	putLock(t, s, key, first)
	_, stale, err := s.getObject(ctx, key)
	if err != nil {
		t.Fatalf("failed to read the lock: %v", err)
	}

	h.s3.LostDeletes = 1
	if err := s.deleteUnchanged(ctx, key, stale); err != nil {
		t.Fatalf("expected a delete whose answer was lost to be tolerated, got %v", err)
	}
	if !objectGone(t, s, key) {
		t.Fatal("expected the lost delete to have landed")
	}

	putLock(t, s, key, second)
	if err := s.deleteUnchanged(ctx, key, stale); err != nil {
		t.Fatalf("expected the replayed delete to be tolerated, got %v", err)
	}
	if owner, _, err := s.lockOwner(ctx, key); err != nil || owner != second {
		t.Fatalf("expected the successor's lock intact, got owner %s, err %v", owner, err)
	}
}

// TestStartRetriesALockDeleteRefusedByAConflict refuses the reap of a finished run's lock with a
// 409, as a concurrent conditional write on the key does. The start must try again rather than
// fail: the key is no more this run's than the caller thought, but it is not yet taken either.
func TestStartRetriesALockDeleteRefusedByAConflict(t *testing.T) {
	h := newLeaseHarness(t)
	a := h.store("node-a", 10*time.Second)
	b := h.store("node-b", 10*time.Second)
	ctx := context.Background()

	first := startRun(t, a, "conflicted")
	lockKey := runLockKey(a, first)
	finishRun(t, a, first)
	putLock(t, a, lockKey, first.StartVersion)

	h.s3.DeleteConflicts = 1
	second := Run{ID: "conflicted", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
	if err := appendStarted(b, second); err != nil {
		t.Fatalf("expected the start to take the lock after a refused reap, got %v", err)
	}
	if owner, _, err := b.lockOwner(ctx, lockKey); err != nil || owner != second.StartVersion {
		t.Fatalf("expected the lock held by the new run, got owner %s, err %v", owner, err)
	}
}

// rosterOnPending reports the queue roster as it stood when pending was first published, so a test
// can require that the notification followed the durable slot removal it announces.
type rosterOnPending struct {
	EventBus

	mu   sync.Mutex
	read func() int
	jobs int
	seen bool
}

// Publish records the roster only while read is armed: a queued start publishes pending as well,
// before there is a roster to read.
func (b *rosterOnPending) Publish(subject string, e *fsmv1.RunEvent) {
	b.mu.Lock()
	read := b.read
	b.mu.Unlock()

	if read != nil && e.GetKind() == fsmv1.RunEventKind_RUN_EVENT_KIND_PENDING {
		jobs := read()
		b.mu.Lock()
		// The first armed publish is the one under test: a later, correct one must not cover for
		// an early announcement of a slot that is still held.
		if !b.seen {
			b.jobs, b.seen = jobs, true
		}
		b.mu.Unlock()
	}
	b.EventBus.Publish(subject, e)
}
