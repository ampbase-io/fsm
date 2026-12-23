package fsm

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
	"google.golang.org/protobuf/proto"
)

// startedAs is every change to a manifest that a run's lock contradicts: what its START was given,
// as far as the lock's key or its body records it.
var startedAs = map[string]struct {
	queue     string
	orphan    bool // the run has no parent
	exclusive bool
	change    func(*fsmv1.RunManifest)
}{
	"another parent":  {change: func(m *fsmv1.RunManifest) { m.Parent = versionBytes(ulid.Make()) }},
	"no parent":       {change: func(m *fsmv1.RunManifest) { m.Parent = nil }},
	"a parent":        {orphan: true, change: func(m *fsmv1.RunManifest) { m.Parent = versionBytes(ulid.Make()) }},
	"a broken parent": {change: func(m *fsmv1.RunManifest) { m.Parent = []byte("not a version") }},
	"another id":      {change: func(m *fsmv1.RunManifest) { m.ResourceId = "other" }},
	"another type":    {change: func(m *fsmv1.RunManifest) { m.ResourceType = "other" }},
	"another action":  {change: func(m *fsmv1.RunManifest) { m.Action = "other" }},
	"no queue":        {queue: "jobs", change: func(m *fsmv1.RunManifest) { m.Queue = "" }},
	"a queue":         {change: func(m *fsmv1.RunManifest) { m.Queue = "jobs" }},
	"exclusive":       {queue: "jobs", change: func(m *fsmv1.RunManifest) { m.Exclusive = true }},
	"not exclusive":   {queue: "jobs", exclusive: true, change: func(m *fsmv1.RunManifest) { m.Exclusive = false }},
}

// startWaiting starts a run that waits for a claim, or that s holds and has yet to dispatch.
func startWaiting(t *testing.T, s *objectStore, run Run, unowned bool) Run {
	t.Helper()
	run.ID, run.StartVersion, run.Action, run.TypeName = "waiting", ulid.Make(), deployKey.action, deployKey.typeName
	if err := appendStartedWith(s, &run, &startRecord{Resource: []byte("{}"), Transitions: []string{"created", "done"}, Unowned: unowned}); err != nil {
		t.Fatal(err)
	}
	return run
}

// assertUntouched fails unless a run is as unfinished as its START left it, with nothing recorded of
// it for good.
func assertUntouched(t *testing.T, s *objectStore, run Run) {
	t.Helper()
	if m := mustManifest(t, s, run.StartVersion); !unstarted(m) {
		t.Errorf("the run is in state %s", m.GetStatus())
	}
	for _, prefix := range []string{"runs-by-resource", "runs-by-parent", "archive-due", "history"} {
		if keys := listed(t, s, s.key(prefix)+"/"); len(keys) != 0 {
			t.Errorf("recorded %q", keys)
		}
	}
	if events := listed(t, s, s.key("events")+"/"); len(events) != 1 {
		t.Errorf("events %q, want the START alone", events)
	}
	if objectGone(t, s, s.lockKey(run)) {
		t.Error("the run's lock is gone")
	}
}

// TestCancelHoldsTheManifestToTheLock: a cancel that settles a run records what the run was for good,
// from the manifest alone, so one the run's lock contradicts is left as it is and reported.
func TestCancelHoldsTheManifestToTheLock(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for name, tc := range startedAs {
		for way, unowned := range map[string]bool{"held here": false, "held by nobody": true} {
			t.Run(name+"/"+way, func(t *testing.T) {
				t.Parallel()
				s, _, reader := newLeaseHarness(t).countedStore("node-a")
				run := Run{Queue: tc.queue, Exclusive: tc.exclusive}
				if !tc.orphan {
					run.Parent = ulid.Make()
				}
				run = startWaiting(t, s, run, unowned)
				setManifest(t, s, run.StartVersion, tc.change)

				var err error
				if unowned {
					err = s.cancelPending(ctx, run.StartVersion, errors.New("stop"))
				} else {
					err = s.cancelOwnedRun(ctx, run.token, errors.New("stop"))
				}
				if !errors.Is(err, errLockMismatch) {
					t.Errorf("the cancel answered %v, want errLockMismatch", err)
				}
				assertUntouched(t, s, run)
				if got := lockViolations(t, reader); got != 1 {
					t.Errorf("counted %d violations, want 1", got)
				}
				if m := mustManifest(t, s, run.StartVersion); unowned && m.GetOwnerNode() != "" {
					t.Error("the lease taken to settle the run was kept")
				}
			})
		}
	}
}

// TestCancelOfARunWithNoLock: a START that stalled until its lock was reaped leaves a run no claim
// finds, so a cancel has to be able to end it, whether or not another run has the resource by then.
// What it is settled as is held to the START event and the parent's link instead.
func TestCancelOfARunWithNoLock(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	unlink := func(s *objectStore, run Run) error {
		return s.deleteObject(ctx, s.childKey(run.Parent, run.StartVersion))
	}
	for name, tc := range map[string]struct {
		taken   bool
		change  func(*fsmv1.RunManifest)
		damage  func(*objectStore, Run) error
		settled bool
	}{
		"gone":           {settled: true},
		"taken":          {taken: true, settled: true},
		"another id":     {change: startedAs["another id"].change},
		"another type":   {change: startedAs["another type"].change},
		"another action": {change: startedAs["another action"].change},
		"another parent": {change: startedAs["another parent"].change},
		"broken parent":  {change: startedAs["a broken parent"].change},
		"no link":        {damage: unlink},
		"no start event": {change: func(m *fsmv1.RunManifest) { m.StartEventKey = []byte("fsm/events/none") }},
		"another event": {damage: func(s *objectStore, run Run) error {
			body, err := proto.Marshal(&fsmv1.StateEvent{Type: fsmv1.EventType_EVENT_TYPE_COMPLETE, Id: run.ID, ResourceType: run.TypeName, Action: run.Action, RunVersion: versionBytes(run.StartVersion)})
			if err != nil {
				return err
			}
			key := string(mustManifest(t, s, run.StartVersion).GetStartEventKey())
			if err := s.deleteObject(ctx, key); err != nil {
				return err
			}
			return s.putIfAbsent(ctx, key, body)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newLeaseHarness(t).store("node-a", time.Minute)
			run := startWaiting(t, s, Run{Parent: ulid.Make()}, true)
			if err := s.deleteObject(ctx, s.lockKey(run)); err != nil {
				t.Fatal(err)
			}
			if tc.taken {
				putLock(t, s, s.lockKey(run), ulid.Make())
			}
			// A bad lock of another action's is no concern of this run.
			if err := s.putIfAbsent(ctx, s.lockResourcePrefix(run.TypeName, run.ID)+"another", []byte("no lock")); err != nil {
				t.Fatal(err)
			}
			if tc.change != nil {
				setManifest(t, s, run.StartVersion, tc.change)
			}
			if tc.damage != nil {
				if err := tc.damage(s, run); err != nil {
					t.Fatal(err)
				}
			}

			err := s.cancelPending(ctx, run.StartVersion, errors.New("stop"))
			if settled := manifestTerminal(mustManifest(t, s, run.StartVersion)); settled != tc.settled {
				t.Errorf("settled = %t (%v), want %t", settled, err, tc.settled)
			}
			if tc.settled && err != nil || !tc.settled && (err == nil || errors.Is(err, ErrFsmNotFound)) {
				t.Errorf("the cancel answered %v", err)
			}
			if tc.taken && objectGone(t, s, s.lockKey(run)) {
				t.Error("the other run's lock is gone")
			}
		})
	}
}

// TestCancelNeedsItsLockReadable: a lock nobody can read, under the run's own key or under one that
// names its version, may contradict the manifest, so the run is not settled.
func TestCancelNeedsItsLockReadable(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for name, tc := range map[string]struct {
		queue     string
		exclusive bool
		change    func(*fsmv1.RunManifest)
	}{
		"its key":                {change: func(*fsmv1.RunManifest) {}},
		"its version":            {queue: "jobs", change: func(*fsmv1.RunManifest) {}},
		"its version, unqueued":  {queue: "jobs", change: startedAs["no queue"].change},
		"its key, queued":        {change: startedAs["a queue"].change},
		"its key, stacked":       {queue: "jobs", exclusive: true, change: startedAs["not exclusive"].change},
		"its version, exclusive": {queue: "jobs", change: startedAs["exclusive"].change},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newLeaseHarness(t).store("node-a", time.Minute)
			run := startWaiting(t, s, Run{Queue: tc.queue, Exclusive: tc.exclusive}, false)
			if err := s.deleteObject(ctx, s.lockKey(run)); err != nil {
				t.Fatal(err)
			}
			if err := s.putIfAbsent(ctx, s.lockKey(run), []byte("no lock")); err != nil {
				t.Fatal(err)
			}
			setManifest(t, s, run.StartVersion, tc.change)
			if err := s.cancelOwnedRun(ctx, run.token, errors.New("stop")); !errors.Is(err, errLockMalformed) {
				t.Errorf("the cancel answered %v, want errLockMalformed", err)
			}
			assertUntouched(t, s, run)
		})
	}
}

// TestCancelMeetsAFinish: a run that finished between the cancel's reads of its manifest and of its
// lock has given the lock back, which is no contradiction. A lock storage did not answer for is none
// either: the run is left for the next sweep.
func TestCancelMeetsAFinish(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("finished", func(t *testing.T) {
		t.Parallel()
		s, wire, reader := newLeaseHarness(t).countedStore("node-a")
		run := startWaiting(t, s, Run{}, false)
		wire.on("GET "+s.lockKey(run), 1, func(req *http.Request, deliver sender) (*http.Response, error) {
			finishRun(t, s, run)
			return deliver(req)
		})
		if err := s.cancelOwnedRun(ctx, run.token, errors.New("stop")); unusableRecord(err) {
			t.Errorf("the cancel answered %v", err)
		}
		if got := mustManifest(t, s, run.StartVersion).GetError(); got != "" {
			t.Errorf("the run ended with %q", got)
		}
		if got := lockViolations(t, reader); got != 0 {
			t.Errorf("counted %d violations, want none", got)
		}
	})

	t.Run("unanswered", func(t *testing.T) {
		t.Parallel()
		s, wire, reader := newLeaseHarness(t).countedStore("node-a")
		run := startWaiting(t, s, Run{}, false)
		wire.on("GET "+s.lockKey(run), 1, answers(http.StatusForbidden, ""))
		if err := s.cancelOwnedRun(ctx, run.token, errors.New("stop")); err == nil || unusableRecord(err) {
			t.Errorf("the cancel answered %v, want storage's error", err)
		}
		if got := lockViolations(t, reader); got != 0 {
			t.Errorf("counted %d violations, want none", got)
		}
		assertUntouched(t, s, run)
		if err := s.cancelOwnedRun(ctx, run.token, errors.New("stop")); err != nil || !manifestTerminal(mustManifest(t, s, run.StartVersion)) {
			t.Errorf("the next sweep did not settle the run: %v", err)
		}
	})
}

// TestClaimHoldsTheManifestToTheLock: a run is resumed as its manifest says, so none is claimed whose
// lock contradicts it, whether the scan reads it so or it comes to say so before the claim's write.
func TestClaimHoldsTheManifestToTheLock(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for name, tc := range startedAs {
		for when, late := range map[string]bool{"at the scan": false, "at the claim": true} {
			t.Run(name+"/"+when, func(t *testing.T) {
				t.Parallel()
				s, _, reader := newLeaseHarness(t).countedStore("node-a")
				run := Run{Queue: tc.queue, Exclusive: tc.exclusive}
				if !tc.orphan {
					run.Parent = ulid.Make()
				}
				run = startWaiting(t, s, run, true)

				if late {
					entries, err := s.scanLocks(ctx, s.lockPrefix(run.TypeName))
					if err != nil || len(entries) != 1 {
						t.Fatalf("scan = %v, %v", entries, err)
					}
					setManifest(t, s, run.StartVersion, tc.change)
					if _, won := s.claimEntry(ctx, deployKey, entries[0], verdicts{}); won {
						t.Error("the run was claimed")
					}
				} else {
					setManifest(t, s, run.StartVersion, tc.change)
					claimed, err := s.claimRuns(ctx, []fsmKey{deployKey})
					if err != nil || len(claimed) != 0 {
						t.Errorf("claimed %d runs, %v, want none", len(claimed), err)
					}
					if got := lockViolations(t, reader); got != 1 {
						t.Errorf("counted %d violations, want 1", got)
					}
				}
				assertUntouched(t, s, run)
				if owner := mustManifest(t, s, run.StartVersion).GetOwnerNode(); owner != "" {
					t.Errorf("the run is owned by %s", owner)
				}
			})
		}
	}
}

// TestArchiveAsksALockThatIsLeft: a finisher that crashed before its cleanup left no history and the
// run's lock, which is then all that contradicts a manifest that lost its parent or a queue option. A
// lock nobody can read may do so too, and keeps the run.
func TestArchiveAsksALockThatIsLeft(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for name, tc := range map[string]struct {
		queue  string
		change func(*fsmv1.RunManifest)
		broken bool // the run's own lock is unreadable
		shared bool // an unreadable lock is under the key of a run that does not stack
		want   archiveResult
	}{
		"agrees":                        {want: archiveCompacted},
		"no parent":                     {change: startedAs["no parent"].change, want: archiveFailed},
		"no queue":                      {queue: "jobs", change: startedAs["no queue"].change, want: archiveFailed},
		"exclusive":                     {queue: "jobs", change: startedAs["exclusive"].change, want: archiveFailed},
		"unreadable":                    {broken: true, want: archiveFailed},
		"unreadable, under its version": {queue: "jobs", broken: true, want: archiveFailed},
		"unreadable, under its version, no queue": {queue: "jobs", broken: true, change: startedAs["no queue"].change, want: archiveFailed},
		"behind an unreadable one, with no queue": {queue: "jobs", shared: true, change: startedAs["no queue"].change, want: archiveFailed},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newLeaseHarness(t).store("node-a", time.Minute)
			run := startWaiting(t, s, Run{Queue: tc.queue, Parent: ulid.Make()}, false)
			finishRun(t, s, run)
			ageRun(t, s, run.StartVersion, pastRetention)
			if err := s.deleteObject(ctx, s.historyKey(historyDate(run.StartVersion), run.StartVersion)); err != nil {
				t.Fatal(err)
			}
			body, err := lockBody(run)
			if err != nil {
				t.Fatal(err)
			}
			if tc.broken {
				body = []byte("no lock")
			}
			if err := s.putIfAbsent(ctx, s.lockKey(run), body); err != nil {
				t.Fatal(err)
			}
			if tc.shared {
				if err := s.putIfAbsent(ctx, s.lockKey(Run{ID: run.ID, TypeName: run.TypeName, Action: run.Action}), []byte("no lock")); err != nil {
					t.Fatal(err)
				}
			}
			if tc.change != nil {
				setManifest(t, s, run.StartVersion, tc.change)
			}

			marker := markerOf(t, s, run.StartVersion)
			result, err := visit(s, marker)
			if result != tc.want || (tc.want == archiveFailed) != errors.Is(err, errRecordMismatch) {
				t.Errorf("the pass made %q of the run (%v), want %q", result, err, tc.want)
			}
			if tc.want == archiveFailed {
				assertWhole(t, s, run, marker, 3)
			}
		})
	}
}

// TestFinishKeepsTheRunsOwnQueue: the FINISH event carries neither queue option, so a manifest that
// changed one while the run was executing is contradicted by its history alone.
func TestFinishKeepsTheRunsOwnQueue(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]func(*fsmv1.RunManifest){
		"queue":     func(m *fsmv1.RunManifest) { m.Queue = "other" },
		"exclusive": func(m *fsmv1.RunManifest) { m.Exclusive = true },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newLeaseHarness(t).store("node-a", time.Minute)
			run := startWaiting(t, s, Run{Queue: "jobs"}, false)
			setManifest(t, s, run.StartVersion, change)
			finishRun(t, s, run)
			ageRun(t, s, run.StartVersion, pastRetention)
			assertWhole(t, s, run, markerOf(t, s, run.StartVersion), 3)
			history, err := s.readHistory(context.Background(), run.StartVersion)
			if err != nil {
				t.Fatal(err)
			}
			if o := history.GetActiveEvent().GetOptions(); o.GetQueue() != "jobs" || o.GetExclusive() {
				t.Errorf("history says queue %q, exclusive %t", o.GetQueue(), o.GetExclusive())
			}
		})
	}
}
