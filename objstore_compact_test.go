package fsm

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"connectrpc.com/connect"
	"github.com/oklog/ulid/v2"
	"google.golang.org/protobuf/proto"
)

// compactRun replaces a finished run's manifest with its compact record, as the archive pass does,
// and does nothing else the pass would.
func compactRun(t *testing.T, s *objectStore, version ulid.ULID) {
	t.Helper()
	m, etag, err := s.getManifest(context.Background(), version)
	if err != nil {
		t.Fatalf("read manifest to compact: %v", err)
	}
	if !manifestTerminal(m) {
		t.Fatalf("run %s is %s, not finished", version, m.GetStatus())
	}
	body, err := proto.Marshal(compactRecord(m))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.putIfMatch(context.Background(), s.manifestKey(version), body, etag); err != nil {
		t.Fatalf("write compact record: %v", err)
	}
}

func deleteHistory(t *testing.T, s *objectStore, version ulid.ULID) {
	t.Helper()
	date := ulid.Time(version.Time()).Format(time.DateOnly)
	if err := s.deleteObject(context.Background(), s.historyKey(date, version)); err != nil {
		t.Fatal(err)
	}
}

// archivedRun finishes a child run on s and archives it: events gone, compact record in place.
func archivedRun(t *testing.T, s *objectStore, parent ulid.ULID, outcome RunErr) Run {
	t.Helper()
	ctx := context.Background()
	run := Run{ID: "archived", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq", Parent: parent}
	if err := appendStarted(s, &run); err != nil {
		t.Fatal(err)
	}
	run.fsmErr = outcome
	event := finishEvent(run, "done")
	if outcome.Err == nil {
		event.Response = []byte("result")
	}
	if _, err := s.Append(ctx, run, event); err != nil {
		t.Fatal(err)
	}
	if err := s.deletePrefix(ctx, s.eventPrefix(run.ID, run.Action, run.StartVersion)); err != nil {
		t.Fatal(err)
	}
	compactRun(t, s, run.StartVersion)
	return run
}

// TestCompactRecord_Readers: a peer answers for an archived run from its compact record and its
// history, and once the operator's lifecycle rule has expired the history, from the record alone:
// the outcome for good, the result and the detail as not found, and nothing as an internal error.
func TestCompactRecord_Readers(t *testing.T) {
	ctx := context.Background()
	halt := RunErr{Err: halt(Abort(errors.New("boom"))), State: "exploding"}

	for _, tc := range []struct {
		name    string
		outcome RunErr
		expired bool
		result  string
	}{
		{name: "succeeded", result: "result"},
		{name: "succeeded, history expired", expired: true},
		{name: "halted", outcome: halt},
		{name: "halted, history expired", outcome: halt, expired: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newLeaseHarness(t)
			s, peer := h.store("node-a", 10*time.Second), h.store("node-b", 10*time.Second)
			parent := startRun(t, s, "parent")
			version := archivedRun(t, s, parent.StartVersion, tc.outcome).StartVersion
			if tc.expired {
				deleteHistory(t, s, version)
			}

			err := peer.WaitRun(ctx, version)
			if got, want := outcomeKind(err), outcomeKind(tc.outcome.Err); got != want || (err == nil) != (tc.outcome.Err == nil) {
				t.Errorf("WaitRun: %v, want %v", err, tc.outcome.Err)
			}

			result, err := peer.RunResult(ctx, version)
			if errors.Is(err, ErrFsmNotFound) != tc.expired || (err != nil && !tc.expired) || string(result) != tc.result {
				t.Errorf("RunResult: %q, %v, want %q, or not found once the history has expired", result, err, tc.result)
			}

			history, err := peer.History(ctx, version)
			switch {
			case tc.expired:
				if !errors.Is(err, ErrFsmNotFound) || history != nil {
					t.Fatalf("History: %v, %v, want not found", history, err)
				}
				// Not the FINISH event the record names: archival deleted that, by design.
				if !strings.Contains(err.Error(), "history event not found") {
					t.Errorf("History: %v, want it to say the history is what is missing", err)
				}
			case err != nil || history.GetLastEvent().GetErrorState() != tc.outcome.State:
				t.Errorf("History: %v, %v", history, err)
			}

			admin := &adminServer{m: &Manager{store: peer, logger: peer.logger}}
			resp, err := admin.Wait(ctx, connect.NewRequest(&fsmv1.WaitRequest{Version: version.String()}))
			if err != nil {
				t.Fatalf("RPC Wait: %v", err)
			}
			if got := resp.Msg; string(got.GetResult()) != tc.result ||
				got.GetHaltKind() != outcomeKind(tc.outcome.Err) || got.GetErrorState() != tc.outcome.State {
				t.Errorf("RPC Wait: %v, want result %q and %v in %q", got, tc.result, tc.outcome.Err, tc.outcome.State)
			}

			if _, err := peer.requestCancel(ctx, version, errors.New("late")); !errors.Is(err, ErrFsmNotFound) {
				t.Errorf("cancel: %v, want not found", err)
			}
			if _, err := peer.liveRun(ctx, version); !errors.Is(err, ErrFsmNotFound) {
				t.Errorf("liveRun: %v, want not found", err)
			}
			if _, err := claimVersion(ctx, peer, version, verdicts{}); !errors.Is(err, errClaimLost) {
				t.Errorf("claim: %v, want it refused", err)
			}
			children, err := peer.ActiveChildren(ctx, parent.StartVersion)
			if err != nil || len(children) != 0 {
				t.Errorf("ActiveChildren: %v, %v, want none", children, err)
			}
		})
	}
}

// TestCompactRecord_FreesALeftoverLock: the finisher's lock delete failed and the run has since been
// archived. A start takes the lock at once, and a claim scan reaps one, whichever key it is under.
func TestCompactRecord_FreesALeftoverLock(t *testing.T) {
	ctx := context.Background()
	h := newLeaseHarness(t)
	s := h.store("node-a", 10*time.Second)
	run := archivedRun(t, s, ulid.ULID{}, RunErr{})

	putLock(t, s, runLockKey(s, run), run.StartVersion)
	next := startRun(t, s, run.ID)
	if hold, err := s.lockOwner(ctx, runLockKey(s, next)); err != nil || hold.version != next.StartVersion {
		t.Fatalf("lock is held by %s, %v, want the new run %s", hold.version, err, next.StartVersion)
	}

	queued := Run{ID: "queued", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq", Queue: "jobs"}
	if err := appendStarted(s, &queued); err != nil {
		t.Fatal(err)
	}
	finishRun(t, s, queued)
	key := runLockKey(s, queued)
	compactRun(t, s, queued.StartVersion)
	if got := s.lockKey(lockedRun(queued.StartVersion, mustManifest(t, s, queued.StartVersion))); got != key {
		t.Fatalf("the compact record names lock %s, want %s", got, key)
	}
	putLock(t, s, key, queued.StartVersion)
	if _, err := s.scanLocks(ctx, s.locksPrefix()); err != nil {
		t.Fatal(err)
	}
	if !objectGone(t, s, key) {
		t.Error("the scan left the archived run's lock")
	}
}

// TestCompactRecord_IsNotReaped: a later archive pass leaves a compact record as it is, however old.
func TestCompactRecord_IsNotReaped(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.store("node-a", 10*time.Second)
	run := archivedRun(t, s, ulid.ULID{}, RunErr{})
	ageRun(t, s, run.StartVersion, pastRetention)

	s.runArchive(context.Background())
	if m := mustManifest(t, s, run.StartVersion); !manifestArchived(m) {
		t.Fatalf("manifest is %s, want the compact record", m.GetStatus())
	}
}

// TestCompactRecord_RefusesLateWrites: an execution that stalled past its run's archival is told the
// run is settled, on every write it can still send, and changes nothing.
func TestCompactRecord_RefusesLateWrites(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name  string
		write func(*objectStore, Run) error
	}{
		{"SetRunning", func(s *objectStore, run Run) error { return s.SetRunning(ctx, run) }},
		{"COMPLETE", appendComplete},
		{"FINISH", appendFinished},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newLeaseHarness(t)
			s, peer := h.store("node-a", 10*time.Second), h.store("node-b", 10*time.Second)
			run := startRun(t, s, "stalled")
			finishElsewhere(t, peer, run.StartVersion)
			compactRun(t, peer, run.StartVersion)

			if err := tc.write(s, run); !errors.Is(err, errRunSettled) {
				t.Fatalf("got %v, want errRunSettled", err)
			}
			if m := mustManifest(t, s, run.StartVersion); !manifestArchived(m) {
				t.Errorf("manifest is %s, want the compact record", m.GetStatus())
			}
		})
	}
}

// finishElsewhere flips a run's manifest terminal under another finisher's event.
func finishElsewhere(t *testing.T, s *objectStore, version ulid.ULID) {
	t.Helper()
	if _, err := s.casManifest(context.Background(), version, func(m *fsmv1.RunManifest) error {
		m.Status = fsmv1.RunState_RUN_STATE_COMPLETE
		m.EndEventKey = []byte("another finisher's event")
		m.CompletionStamp = time.Now().Unix()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestCompactRecord_IsNoWinToConfirm: a FINISH's CAS lands, its answer is lost, and the run is
// archived before the finisher reads the manifest again, whether the CAS's own retry reads it or
// the reconcile after a refused read. The compact record names this very FINISH, but the finisher
// does not take it for a win: its cleanup would write history from a record without the run's
// resource and transitions.
func TestCompactRecord_IsNoWinToConfirm(t *testing.T) {
	for _, tc := range []struct {
		name string
		// archiveAt is the manifest read the archival comes before; each one between the flip's
		// own and it is refused.
		archiveAt int
	}{
		{"read by the CAS", 2},
		{"read by the reconcile", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newLeaseHarness(t)
			reads := &manifestReads{}
			s, peer := h.faultyStore("node-a", nil, nil, reads), h.store("node-b", 10*time.Second)
			run := startRun(t, s, "confirmed-late")
			archived := false

			reads.arm(func(n int) bool {
				switch {
				case n == 1:
					h.s3.ErroredPuts = 1 // the flip, whose event is already written
				case n == tc.archiveAt:
					compactRun(t, peer, run.StartVersion)
					archived = true
				}
				return n > 1 && n < tc.archiveAt
			})
			err := appendFinished(s, run)
			reads.armed.Store(false)

			if !archived {
				t.Fatal("the run was never archived: the fault did not land")
			}
			if !errors.Is(err, errRunSettled) {
				t.Errorf("FINISH: %v, want errRunSettled", err)
			}
			if _, err := s.readHistory(context.Background(), run.StartVersion); !errors.Is(err, ErrFsmNotFound) {
				t.Errorf("history: %v, want none written from the compact record", err)
			}
			if err := s.WaitRun(context.Background(), run.StartVersion); err != nil {
				t.Errorf("WaitRun: %v, want the recorded success", err)
			}
		})
	}
}

// TestCompactRecord_IsACommittedStart: a START that finds its run archived has succeeded, whichever
// key the run's lock has. It takes no lease, gives back the lock it took again, and leaves the record.
func TestCompactRecord_IsACommittedStart(t *testing.T) {
	t.Parallel()
	for name, queue := range map[string]string{"unqueued": "", "queued": "jobs"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newLeaseHarness(t)
			s := h.store("node-a", 10*time.Second)
			run := Run{ID: "again", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq", Queue: queue}
			first := run
			if err := appendStarted(s, &first); err != nil {
				t.Fatal(err)
			}
			finishElsewhere(t, s, run.StartVersion)
			if err := s.releaseLock(context.Background(), s.lockKey(run), run.StartVersion); err != nil {
				t.Fatal(err)
			}
			compactRun(t, s, run.StartVersion)
			record := mustManifest(t, s, run.StartVersion)

			peer, again := h.store("node-b", 10*time.Second), run
			if err := appendStarted(peer, &again); err != nil {
				t.Errorf("the run exists, and its START returned %v", err)
			}
			if peer.beginExecution(again.token) {
				t.Error("the START may execute an archived run")
			}
			if !objectGone(t, s, s.lockKey(run)) {
				t.Error("the START left its lock behind")
			}
			if m := mustManifest(t, s, run.StartVersion); !proto.Equal(m, record) {
				t.Errorf("the compact record became %v, want %v", m, record)
			}
		})
	}
}

// TestCompactRecord_IsNotAdmittedAgain: a node that holds a run in its own eyes only, and finds the
// run's roster entry gone, does not put it back once the run has been archived elsewhere.
func TestCompactRecord_IsNotAdmittedAgain(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := h.admitted("stalled")
	finishElsewhere(t, h.peer, run.StartVersion)
	compactRun(t, h.peer, run.StartVersion)
	h.rewriteRoster(evict)

	h.self.heartbeatQueues(context.Background())
	if jobs := h.roster(); len(jobs) != 0 {
		t.Errorf("the roster has %v, want no entry of an archived run", jobs)
	}
	if m := mustManifest(t, h.peer, run.StartVersion); !manifestArchived(m) {
		t.Errorf("manifest is %s, want the compact record", m.GetStatus())
	}
}
