package fsm

import (
	"context"
	"errors"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
)

// TestOperatorClearsALock: the README's steps for a finished run whose lock contradicts its manifest.
// The lock blocks the resource until it is deleted. The history then still keeps the run from being
// archived as its manifest has it; without one, nothing does.
func TestOperatorClearsALock(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for name, recorded := range map[string]bool{"with a history": true, "with none": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newLeaseHarness(t).store("node-a", time.Minute)
			run := startChild(t, s, "blocked", ulid.Make())
			finishRun(t, s, run)
			ageRun(t, s, run.StartVersion, pastRetention)
			body, err := lockBody(run)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.putIfAbsent(ctx, s.lockKey(run), body); err != nil {
				t.Fatal(err)
			}
			setManifest(t, s, run.StartVersion, func(m *fsmv1.RunManifest) { m.Parent = nil })
			if !recorded {
				deleteHistory(t, s, run.StartVersion)
			}

			next := Run{ID: run.ID, StartVersion: ulid.Make(), Action: run.Action, TypeName: run.TypeName}
			if err := appendStarted(s, &next); !errors.Is(err, errLockMismatch) {
				t.Fatalf("START = %v, want errLockMismatch", err)
			}
			s.runArchive(ctx)
			if isArchived(t, s, run.StartVersion) {
				t.Fatal("the run was archived over its lock")
			}

			if err := s.releaseLock(ctx, s.lockKey(run), run.StartVersion); err != nil {
				t.Fatal(err)
			}
			if err := appendStarted(s, &next); err != nil {
				t.Errorf("START = %v once the lock is gone", err)
			}
			s.runArchive(ctx)
			if archived := isArchived(t, s, run.StartVersion); archived == recorded {
				t.Errorf("archived = %t, with a history = %t", archived, recorded)
			}
		})
	}
}

// TestOperatorClearsACancelEvent: the README's step for a run whose manifest is right and which a stray
// CANCEL event keeps from being rebuilt.
func TestOperatorClearsACancelEvent(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := newLeaseHarness(t).store("node-a", time.Minute)
	run := startRun(t, s, "healthy")
	finishRun(t, s, run)
	loseFinish(t, s, run)
	ageRun(t, s, run.StartVersion, pastRetention)
	stray := &fsmv1.StateEvent{Type: fsmv1.EventType_EVENT_TYPE_CANCEL, Id: run.ID, ResourceType: run.TypeName, Action: run.Action, State: "created"}
	RunErr{Err: halt(Abort(errors.New("boom"))), State: "created"}.stamp(stray)
	version := ulid.Make()
	if err := s.appendEvent(ctx, run.ID, run.Action, run.StartVersion, version, stray); err != nil {
		t.Fatal(err)
	}

	s.runArchive(ctx)
	if isArchived(t, s, run.StartVersion) {
		t.Fatal("the run was archived over the event")
	}
	if err := s.deleteObject(ctx, s.eventKey(run.ID, run.Action, run.StartVersion, version)); err != nil {
		t.Fatal(err)
	}
	s.runArchive(ctx)
	if he, err := s.readHistory(ctx, run.StartVersion); err != nil || he.GetOrigin() != fsmv1.HistoryOrigin_HISTORY_ORIGIN_MANIFEST || !isArchived(t, s, run.StartVersion) {
		t.Errorf("history = %v, %v; want it rebuilt and the run archived", he, err)
	}
}
