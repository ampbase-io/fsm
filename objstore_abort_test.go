package fsm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"connectrpc.com/connect"
	"github.com/oklog/ulid/v2"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// oldRun is a run whose version is old enough for its START to be given up.
func oldRun(t *testing.T, id string) Run {
	t.Helper()
	return Run{ID: id, StartVersion: testULID(t, uint64(time.Now().Add(-time.Hour).UnixMilli())), Action: "deploy", TypeName: "orderReq"}
}

// abandon leaves what a START of run leaves when it stops just before it commits.
func (h *nodeHarness) abandon(run Run) {
	h.t.Helper()
	ctx := context.Background()
	body, err := lockBody(run)
	if err != nil {
		h.t.Fatal(err)
	}
	for key, body := range map[string][]byte{
		h.peer.lockKey(run): body,
		h.peer.eventKey(run.ID, run.Action, run.StartVersion, ulid.Make()): []byte("{}"),
	} {
		if err := h.peer.putIfAbsent(ctx, key, body); err != nil {
			h.t.Fatalf("failed to leave %s: %v", key, err)
		}
	}
	if err := h.peer.linkParent(ctx, run.Parent, run.StartVersion); err != nil {
		h.t.Fatalf("failed to leave the link: %v", err)
	}
}

// abortRecordOf is what a reader of run's lock stores under its version.
func abortRecordOf(run Run) *fsmv1.RunManifest {
	return &fsmv1.RunManifest{
		Status:       fsmv1.RunState_RUN_STATE_ABORTED,
		ResourceType: run.TypeName, ResourceId: run.ID, Action: run.Action,
		RunVersion: versionBytes(run.StartVersion), Parent: optionalVersionBytes(run.Parent),
		Generation: storageGeneration, CompletionStamp: 1700000000,
		AbortCause: fsmv1.StartAbortCause_START_ABORT_CAUSE_READER, Error: "gave up",
	}
}

// exclusionOf is what a migration stores under the version of a START that left no record of a run.
func exclusionOf(run Run) *fsmv1.RunManifest {
	record := abortRecordOf(run)
	record.AbortCause, record.CompletionStamp = fsmv1.StartAbortCause_START_ABORT_CAUSE_EXCLUDED, 0
	return record
}

// becomeAborted puts the abort record of a run's version where its manifest was.
func (h *nodeHarness) becomeAborted(run Run) {
	h.t.Helper()
	h.replace(h.peer.manifestKey(run.StartVersion), objectOf(h.t, abortRecordOf(run)))
}

func (h *nodeHarness) storeRecord(run Run, record *fsmv1.RunManifest) {
	h.t.Helper()
	seed(h.t, h.s3, h.peer.manifestKey(run.StartVersion), objectOf(h.t, record))
}

func objectOf(t *testing.T, record *fsmv1.RunManifest) []byte {
	t.Helper()
	body, err := proto.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

// abortOf is the abort record stored under run's version.
func (h *nodeHarness) abortOf(run Run) *fsmv1.RunManifest {
	h.t.Helper()
	_, _, err := h.peer.getManifest(context.Background(), run.StartVersion)
	aborted, ok := errors.AsType[*startAborted](err)
	if !ok {
		h.t.Fatalf("the version holds %v, want an abort record", err)
	}
	return aborted.record
}

// markers is every archive marker there is.
func (h *nodeHarness) markers() []string {
	h.t.Helper()
	return listed(h.t, h.peer, h.peer.archiveDuePrefix())
}

func unownedStart() *startRecord {
	return &startRecord{Resource: []byte("{}"), Transitions: []string{"created", "done"}, Unowned: true}
}

// TestClaimTakesOnlyRunnableStates verifies a claim takes a run that is pending or running and
// nothing else, whatever number stands for its state, met on the scan and met on the conflict of the
// claim's own write. No state costs the pass another run.
func TestClaimTakesOnlyRunnableStates(t *testing.T) {
	t.Parallel()
	states := []fsmv1.RunState{-1, 99}
	for state := range fsmv1.RunState_name {
		states = append(states, fsmv1.RunState(state))
	}
	for _, state := range states {
		for _, met := range []string{"scan", "conflict"} {
			t.Run(fmt.Sprintf("%s/%s", state, met), func(t *testing.T) {
				t.Parallel()
				h := newNodeHarness(t)
				run := h.unowned("subject")
				h.unowned("bystander")
				set := func() {
					if state == fsmv1.RunState_RUN_STATE_ABORTED {
						h.becomeAborted(run)
						return
					}
					setManifest(t, h.peer, run.StartVersion, func(m *fsmv1.RunManifest) { m.Status = state })
				}
				if met == "scan" {
					set()
				} else {
					h.next(putRun(run), after(set))
				}

				var got []string
				for _, claimed := range h.claim() {
					got = append(got, claimed.resource.active.GetResourceId())
				}
				slices.Sort(got)
				want := []string{"bystander"}
				if state == fsmv1.RunState_RUN_STATE_PENDING || state == fsmv1.RunState_RUN_STATE_RUNNING {
					want = append(want, "subject")
				}
				if !slices.Equal(got, want) {
					t.Errorf("claimed %q, want %q", got, want)
				}
				if owns(h.self, run.StartVersion) != (len(want) == 2) {
					t.Errorf("holds a lease on the run: %t", owns(h.self, run.StartVersion))
				}
				_, named := fsmv1.RunState_name[int32(state)]
				if unknown := !named || state == fsmv1.RunState_RUN_STATE_UNSPECIFIED; met == "scan" && (h.violations(violationLock) == 1) != unknown {
					t.Errorf("%d violations reported", h.violations(violationLock))
				}
			})
		}
	}
	// The last gate, asked of a manifest however it was read.
	h := newNodeHarness(t)
	for _, state := range states {
		m := &fsmv1.RunManifest{Status: state, Generation: storageGeneration}
		want := state == fsmv1.RunState_RUN_STATE_PENDING || state == fsmv1.RunState_RUN_STATE_RUNNING
		if err := h.self.claimable(ulid.Make(), m, h.self.currentRegistration(), verdicts{}); (err == nil) != want {
			t.Errorf("claimable in state %s = %v", state, err)
		}
	}
}

// TestAbortedStartIsNoRun asks everything that reads a run's version about one with an abort record, a
// migration's exclusion included, under a lock that is still there. A queued run's lock names its version, and the record does not
// say it was queued.
func TestAbortedStartIsNoRun(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		queue          string
		record         func(Run) *fsmv1.RunManifest
		verdict, other error
		markers        int
	}{
		{"", abortRecordOf, ErrStartAborted, ErrStartExcluded, 1},
		{"deploys", abortRecordOf, ErrStartAborted, ErrStartExcluded, 1},
		{"", exclusionOf, ErrStartExcluded, ErrStartAborted, 0},
		{"deploys", exclusionOf, ErrStartExcluded, ErrStartAborted, 0},
	} {
		queue := tc.queue
		t.Run(fmt.Sprintf("queue=%s,%v", queue, tc.verdict), func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			ctx := context.Background()
			run := oldRun(t, "aborted")
			run.Parent, run.Queue = ulid.Make(), queue
			h.abandon(run)
			h.storeRecord(run, tc.record(run))

			sent := h.sentBy(func() {
				for _, q := range queries(h.self, run) {
					got, err := q.call(ctx)
					// LatestRun answers the zero version for none.
					if got = slices.DeleteFunc(got, func(v ulid.ULID) bool { return v == ulid.ULID{} }); err != nil || len(got) != 0 {
						t.Errorf("%s = %v, %v; want nothing", q.name, got, err)
					}
				}
				waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()
				if err := h.self.WaitRun(waitCtx, run.StartVersion); !errors.Is(err, tc.verdict) || errors.Is(err, tc.other) || errors.Is(err, ErrFsmNotFound) {
					t.Errorf("WaitRun = %v, want %v alone", err, tc.verdict)
				}
				for name, ask := range map[string]func() error{
					"cancel":          func() error { _, err := h.self.requestCancel(ctx, run.StartVersion, errors.New("stop")); return err },
					"signal":          func() error { _, err := h.self.liveRun(ctx, run.StartVersion); return err },
					"History":         func() error { _, err := h.self.History(ctx, run.StartVersion); return err },
					"RunResult":       func() error { _, err := h.self.RunResult(ctx, run.StartVersion); return err },
					"recordedOutcome": func() error { _, err := h.self.recordedOutcome(ctx, run.StartVersion); return err },
				} {
					if err := ask(); !errors.Is(err, ErrFsmNotFound) || errors.Is(err, tc.verdict) {
						t.Errorf("%s = %v, want ErrFsmNotFound alone", name, err)
					}
				}
				if _, err := h.self.casManifest(ctx, run.StartVersion, func(*fsmv1.RunManifest) error { return nil }); !errors.Is(err, tc.verdict) {
					t.Errorf("a manifest write = %v, want it refused", err)
				}
			})
			if n := countRequests(sent); n.puts != 0 || n.deletes != 0 {
				t.Errorf("the readers sent %q", sent)
			}

			if claimed := h.claim(); len(claimed) != 0 {
				t.Errorf("claimed %v", claimed)
			}
			if !objectGone(t, h.peer, h.peer.lockKey(run)) {
				t.Error("the scan left the lock of an aborted start")
			}
			if got := len(h.markers()); got != tc.markers {
				t.Errorf("%d markers, want %d", got, tc.markers)
			}
			if h.violations(violationOwnership)+h.violations(violationLock) != 0 {
				t.Error("an abort record is reported as a violation")
			}
		})
	}
}

// TestStartOverItsAbortRecord verifies a START that finds its version aborted reports that, and holds
// nothing, whether or not the run would have been this node's: an unowned one takes any manifest it
// finds for its success.
func TestStartOverItsAbortRecord(t *testing.T) {
	t.Parallel()
	for name, start := range map[string]*startRecord{
		"owned":   {Resource: []byte("{}"), Transitions: []string{"created", "done"}},
		"unowned": unownedStart(),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := oldRun(t, "aborted")
			h.storeRecord(run, abortRecordOf(run))
			before := objectAt(t, h.s3, h.peer.manifestKey(run.StartVersion))

			err := appendStartedWith(h.self, &run, start)
			if !errors.Is(err, ErrStartAborted) || !strings.Contains(err.Error(), "gave up") {
				t.Errorf("Start = %v, want ErrStartAborted and why", err)
			}
			if start.token != nil || owns(h.self, run.StartVersion) {
				t.Error("the aborted START left a lease")
			}
			if !slices.Equal(before, objectAt(t, h.s3, h.peer.manifestKey(run.StartVersion))) {
				t.Error("the abort record was written over")
			}
		})
	}
}

// aborters is the two that abort an overdue START: a claim scan, and a START its lock is in the way
// of, which then has the resource.
func aborters() map[string]func(h *nodeHarness, s *objectStore, over Run) error {
	return map[string]func(h *nodeHarness, s *objectStore, over Run) error{
		"scan": func(_ *nodeHarness, s *objectStore, over Run) error {
			_, err := s.claimRuns(context.Background(), []fsmKey{deployKey})
			return err
		},
		"start": func(_ *nodeHarness, s *objectStore, over Run) error {
			next := Run{ID: over.ID, StartVersion: ulid.Make(), Action: over.Action, TypeName: over.TypeName}
			return appendStartedWith(s, &next, unownedStart())
		},
	}
}

// TestAbortOfAnAbandonedStart verifies what an abort stores and what it costs.
func TestAbortOfAnAbandonedStart(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := oldRun(t, "abandoned")
	run.Parent = ulid.Make()
	h.abandon(run)

	before := time.Now().Unix()
	sent := h.sentBy(func() { h.claim() })
	if n := countRequests(sent); n.gets != 2 || n.puts != 2 || n.deletes != 1 {
		t.Errorf("the scan sent %q, want 2 GET, 2 PUT and 1 DELETE", sent)
	}

	got := h.abortOf(run)
	if stamp := got.GetCompletionStamp(); stamp < before || stamp > time.Now().Unix() {
		t.Errorf("aborted at %d, want now", stamp)
	}
	want := abortRecordOf(run)
	want.CompletionStamp, want.Error = got.GetCompletionStamp(), got.GetError()
	if !proto.Equal(got, want) || got.GetError() == "" {
		t.Errorf("the record is %v, want %v and an error", got, want)
	}
	if got, want := h.markers(), []string{h.peer.archiveDueKey(want.CompletionStamp, run.StartVersion)}; !slices.Equal(got, want) {
		t.Errorf("the markers are %q, want %q", got, want)
	}
	if n := countRequests(h.sentBy(func() { h.claim() })); n.puts != 0 || n.deletes != 0 {
		t.Error("the next scan wrote something")
	}
}

// TestStoppedAbortIsFinished stops an abort at each of its writes, unsent or unanswered, and has
// another node finish it a second later by its own clock. There is one marker, at the time in the
// record, and the lock never goes before it.
func TestStoppedAbortIsFinished(t *testing.T) {
	t.Parallel()
	for step, write := range map[string]func(s *objectStore, run Run) string{
		"record": func(s *objectStore, run Run) string { return "PUT " + s.manifestKey(run.StartVersion) },
		"marker": func(s *objectStore, _ Run) string { return "PUT " + s.archiveDuePrefix() },
		"lock":   func(s *objectStore, run Run) string { return "DELETE " + s.lockKey(run) },
	} {
		for how, abort := range aborters() {
			for next, finish := range aborters() {
				t.Run(fmt.Sprintf("%s/%s then %s", step, how, next), func(t *testing.T) {
					t.Parallel()
					h := newNodeHarness(t)
					run := oldRun(t, "abandoned")
					h.abandon(run)

					h.wire.refuse(write(h.self, run))
					err := abort(h, h.self, run)
					if how == "start" && err == nil {
						t.Error("the START took the resource over an abort that failed")
					}
					if objectGone(t, h.peer, h.peer.lockKey(run)) {
						t.Fatal("the lock went before the abort was finished")
					}
					if (len(h.markers()) == 1) != (step == "lock") {
						t.Fatalf("the markers are %q", h.markers())
					}
					h.wire.allow()

					time.Sleep(1100 * time.Millisecond)
					if err := finish(h, h.peer, run); err != nil {
						t.Fatalf("finishing the abort: %v", err)
					}
					if got, want := h.markers(), []string{h.peer.archiveDueKey(h.abortOf(run).GetCompletionStamp(), run.StartVersion)}; !slices.Equal(got, want) {
						t.Errorf("the markers are %q, want %q", got, want)
					}
					hold, err := h.peer.lockOwner(context.Background(), h.peer.lockKey(run))
					if freed := errors.Is(err, ErrFsmNotFound); freed != (next == "scan") || hold.version == run.StartVersion {
						t.Errorf("the lock is held by %s (%v)", hold.version, err)
					}
				})
			}
		}
	}
}

// TestAbortIsUnfinishedOverAnother404 answers the delete of an aborted version's lock with a 404 that is
// not about the lock. The lock may be there, and is: a START in its way does not take the resource for
// free, and the next to read the lock finishes the abort.
func TestAbortIsUnfinishedOverAnother404(t *testing.T) {
	t.Parallel()
	for name, body := range otherNotFound {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			ctx := context.Background()
			run := oldRun(t, "abandoned")
			h.abandon(run)
			hold, err := h.self.lockOwner(ctx, h.self.lockKey(run))
			if err != nil {
				t.Fatal(err)
			}

			h.next("DELETE "+hold.key, answers(http.StatusNotFound, body))
			if _, err := h.self.settleHolder(ctx, hold); !errors.Is(err, errAbortUnfinished) {
				t.Errorf("settling = %v, want errAbortUnfinished", err)
			}
			if objectGone(t, h.peer, hold.key) {
				t.Fatal("the lock went")
			}
			if _, err := h.self.settleHolder(ctx, hold); err != nil || !objectGone(t, h.peer, hold.key) {
				t.Errorf("settling again = %v, want the lock gone", err)
			}
		})
	}
}

// TestUnansweredAbortWrites loses the answer of each write of an abort once it has landed. The abort
// is still finished, by this pass or the next, with one marker.
func TestUnansweredAbortWrites(t *testing.T) {
	t.Parallel()
	for _, status := range []int{http.StatusInternalServerError, unanswered} {
		for _, step := range []string{"record", "marker", "lock"} {
			t.Run(fmt.Sprintf("%s/%d", step, status), func(t *testing.T) {
				t.Parallel()
				h := newNodeHarness(t)
				run := oldRun(t, "abandoned")
				h.abandon(run)
				lost := losesAnswer(status)
				switch step {
				case "record":
					h.next(putRun(run), lost)
				case "marker":
					// Its key has the time in it, so it is reached from the record's write.
					h.next(putRun(run), after(func() {
						for s := range int64(3) {
							h.next("PUT "+h.self.archiveDueKey(time.Now().Unix()-1+s, run.StartVersion), lost)
						}
					}))
				case "lock":
					h.next("DELETE "+h.self.lockKey(run), lost)
				}
				h.claim()
				h.claim()
				if got, want := h.markers(), []string{h.peer.archiveDueKey(h.abortOf(run).GetCompletionStamp(), run.StartVersion)}; !slices.Equal(got, want) {
					t.Errorf("the markers are %q, want %q", got, want)
				}
				if !objectGone(t, h.peer, h.peer.lockKey(run)) {
					t.Error("the lock is still there")
				}
			})
		}
	}
}

// TestAbortersAtOnce has a peer abort the START, a second later, while this node's own record is on
// its way. The one refused goes by what is stored.
func TestAbortersAtOnce(t *testing.T) {
	t.Parallel()
	for how, abort := range aborters() {
		t.Run(how, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := oldRun(t, "abandoned")
			h.abandon(run)
			h.next(putRun(run), after(func() {
				time.Sleep(1100 * time.Millisecond)
				// Up to its marker, so that both finish it.
				hold, err := h.peer.lockOwner(context.Background(), h.peer.lockKey(run))
				if err != nil {
					t.Errorf("failed to read the lock: %v", err)
				}
				if _, err := h.peer.abortStart(context.Background(), hold); !errors.Is(err, ErrStartAborted) {
					t.Errorf("the peer's abort: %v", err)
				}
			}))
			if err := abort(h, h.self, run); err != nil {
				t.Fatalf("abort: %v", err)
			}
			if got, want := h.markers(), []string{h.peer.archiveDueKey(h.abortOf(run).GetCompletionStamp(), run.StartVersion)}; !slices.Equal(got, want) {
				t.Errorf("the markers are %q, want %q", got, want)
			}
		})
	}
}

// TestStalledStartCannotCommit holds a START's last write while its version is aborted and another
// START takes the resource. There is one run, and the first START is told that it has none.
func TestStalledStartCannotCommit(t *testing.T) {
	t.Parallel()
	for name, start := range map[string]*startRecord{
		"owned":   {Resource: []byte("{}"), Transitions: []string{"created", "done"}},
		"unowned": unownedStart(),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := oldRun(t, "contended")
			second := Run{ID: run.ID, StartVersion: ulid.Make(), Action: run.Action, TypeName: run.TypeName}
			h.next(putRun(run), after(func() {
				if err := appendStartedWith(h.peer, &second, unownedStart()); err != nil {
					t.Errorf("the second START: %v", err)
				}
			}))

			if err := appendStartedWith(h.self, &run, start); !errors.Is(err, ErrStartAborted) {
				t.Errorf("the stalled START = %v, want ErrStartAborted", err)
			}
			if runs, err := h.peer.Runs(context.Background(), run.TypeName, run.ID, 0); err != nil || !slices.Equal(runs, []ulid.ULID{second.StartVersion}) {
				t.Errorf("the runs are %v (%v), want the second alone", runs, err)
			}
			if owns(h.self, run.StartVersion) {
				t.Error("the stalled START holds a lease")
			}
		})
	}
}

// TestStartThatCommitsFirstKeepsItsRun has the abandoned-looking START commit while its abort is on
// its way: the record is refused, and the run and its lock stay.
func TestStartThatCommitsFirstKeepsItsRun(t *testing.T) {
	t.Parallel()
	for how, abort := range aborters() {
		t.Run(how, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := oldRun(t, "slow")
			h.abandon(run)
			h.next(putRun(run), after(func() {
				if err := appendStartedWith(h.peer, &run, unownedStart()); err != nil {
					t.Errorf("the slow START: %v", err)
				}
			}))

			err := abort(h, h.self, run)
			if how == "start" {
				if running, ok := errors.AsType[*AlreadyRunningError](err); !ok || running.Version != run.StartVersion {
					t.Errorf("a START over it = %v, want it named as running", err)
				}
			} else if err != nil || !owns(h.self, run.StartVersion) {
				t.Errorf("the scan did not claim the run it found: %v", err)
			}
			if hold, err := h.peer.lockOwner(context.Background(), h.peer.lockKey(run)); err != nil || hold.version != run.StartVersion {
				t.Errorf("the lock is held by %s (%v)", hold.version, err)
			}
			if len(h.markers()) != 0 {
				t.Errorf("the markers are %q", h.markers())
			}
		})
	}
}

// TestContradictoryLockAbortsNothing covers a lock that disagrees with itself or with the record it
// leads to. Aborting on one could use up another run's version, so it is reported and left, writes
// nothing, fails the queries that meet it, and costs the scan no other run.
func TestContradictoryLockAbortsNothing(t *testing.T) {
	t.Parallel()
	stacked := func(run Run) Run { run.Queue = "deploys"; return run }
	record := func(change func(*fsmv1.RunManifest)) func(*nodeHarness, Run) string {
		return func(h *nodeHarness, run Run) string {
			h.abandon(run)
			m := abortRecordOf(run)
			change(m)
			h.storeRecord(run, m)
			return h.peer.lockKey(run)
		}
	}
	for _, tc := range []struct {
		name string
		set  func(h *nodeHarness, run Run) string
	}{
		{"the key names another version", func(h *nodeHarness, run Run) string {
			key := h.peer.lockKey(stacked(Run{ID: run.ID, StartVersion: ulid.Make(), Action: run.Action, TypeName: run.TypeName}))
			putLock(h.t, h.peer, key, run.StartVersion)
			return key
		}},
		{"the key names no version", func(h *nodeHarness, run Run) string {
			key := h.peer.lockKey(run) + "/not-a-version"
			putLock(h.t, h.peer, key, run.StartVersion)
			return key
		}},
		{"a record of another id", record(func(m *fsmv1.RunManifest) { m.ResourceId = "other" })},
		{"a record of another type", record(func(m *fsmv1.RunManifest) { m.ResourceType = "other" })},
		{"a record of another action", record(func(m *fsmv1.RunManifest) { m.Action = "other" })},
		{"a record of another parent", record(func(m *fsmv1.RunManifest) { m.Parent = versionBytes(ulid.Make()) })},
		{"a record of another generation", record(func(m *fsmv1.RunManifest) { m.Generation-- })},
		{"a record without a cause", record(func(m *fsmv1.RunManifest) { m.AbortCause = 0 })},
		{"a record of an unknown cause", record(func(m *fsmv1.RunManifest) { m.AbortCause = 4 })},
		{"a record of a parent that is none", record(func(m *fsmv1.RunManifest) { m.Parent = []byte("x") })},
		{"a record that names no marker", record(func(m *fsmv1.RunManifest) { m.CompletionStamp = 0 })},
		{"an exclusion that names a marker", record(func(m *fsmv1.RunManifest) { m.AbortCause = fsmv1.StartAbortCause_START_ABORT_CAUSE_EXCLUDED })},
		{"a record that names a start event", record(func(m *fsmv1.RunManifest) { m.StartEventKey = []byte("event") })},
		{"a record that names an owner", record(func(m *fsmv1.RunManifest) { m.OwnerNode, m.OwnerEpoch, m.LeaseEpoch = "self", 1, 1 })},
		{"a record of a pending run", record(func(m *fsmv1.RunManifest) { m.Status = fsmv1.RunState_RUN_STATE_PENDING })},
		{"a record of a running run", record(func(m *fsmv1.RunManifest) { m.Status = fsmv1.RunState_RUN_STATE_RUNNING })},
		{"a record of a finished run", record(func(m *fsmv1.RunManifest) { m.Status = fsmv1.RunState_RUN_STATE_COMPLETE })},
		{"a record of an archived run", record(func(m *fsmv1.RunManifest) { m.Status = fsmv1.RunState_RUN_STATE_ARCHIVED })},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			ctx := context.Background()
			run := oldRun(t, "contradictory")
			key := tc.set(h, run)
			h.unowned("bystander")

			var claimed []claimedRun
			sent := h.sentBy(func() { claimed = h.claim() })
			if len(claimed) != 1 {
				t.Errorf("claimed %d runs, want the bystander", len(claimed))
			}
			if slices.ContainsFunc(sent, func(r string) bool {
				return !strings.HasPrefix(r, "GET ") && strings.Contains(r, run.StartVersion.String()) || r == "DELETE "+key
			}) {
				t.Errorf("the scan wrote: %q", sent)
			}
			if n := h.violations(violationLock); n != 1 {
				t.Errorf("%d violations counted, want 1", n)
			}
			if _, err := h.self.ActiveRuns(ctx, run.TypeName, run.ID); err == nil {
				t.Error("ActiveRuns answered over it")
			}
			if _, err := h.self.Runs(ctx, run.TypeName, run.ID, 0); err == nil {
				t.Error("Runs answered over it")
			}
			if strings.HasPrefix(tc.name, "a record") {
				next := Run{ID: run.ID, StartVersion: ulid.Make(), Action: run.Action, TypeName: run.TypeName}
				err := appendStarted(h.self, &next)
				if _, running := errors.AsType[*AlreadyRunningError](err); err == nil || running {
					t.Errorf("a START over it = %v, want an error that names no run", err)
				}
			}
			if objectGone(t, h.peer, key) || len(h.markers()) != 0 {
				t.Error("the lock went, or a marker was written")
			}
		})
	}
}

// TestRecentStartIsNotAborted verifies the holder of a lock that may still commit is left alone, and
// a START over it told that it is running.
func TestRecentStartIsNotAborted(t *testing.T) {
	t.Parallel()
	for how, abort := range aborters() {
		t.Run(how, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := Run{ID: "recent", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
			h.abandon(run)
			err := abort(h, h.self, run)
			if running, ok := errors.AsType[*AlreadyRunningError](err); (how == "start") != (ok && running.Version == run.StartVersion) {
				t.Errorf("%s = %v", how, err)
			}
			if !objectGone(t, h.peer, h.peer.manifestKey(run.StartVersion)) || objectGone(t, h.peer, h.peer.lockKey(run)) {
				t.Error("a START that may still commit was aborted")
			}
		})
	}
}

// TestArchivePassCollectsAnAbort stops the pass at each delete it makes for an aborted START, then
// lets the next one finish. The record stays, and so does the link of the parent's other child.
func TestArchivePassCollectsAnAbort(t *testing.T) {
	t.Parallel()
	for step, refused := range map[string]func(s *objectStore, run Run) string{
		"events": func(s *objectStore, run Run) string {
			return "DELETE " + s.eventPrefix(run.ID, run.Action, run.StartVersion)
		},
		"link":   func(s *objectStore, run Run) string { return "DELETE " + s.childPrefix(run.Parent) },
		"marker": func(s *objectStore, _ Run) string { return "DELETE " + s.archiveDuePrefix() },
	} {
		t.Run(step, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			ctx := context.Background()
			run := oldRun(t, "abandoned")
			run.Parent = ulid.Make()
			h.abandon(run)
			sibling := startChild(t, h.peer, "sibling", run.Parent)
			h.storeRecord(run, abortRecordOf(run))
			h.claim()
			marker := h.peer.archiveDueKey(abortRecordOf(run).GetCompletionStamp(), run.StartVersion)

			h.wire.refuse(refused(h.self, run))
			if got, err := visit(h.self, marker); got != archiveFailed || err == nil {
				t.Errorf("the stopped pass made %q of the marker (%v)", got, err)
			}
			if objectGone(t, h.peer, marker) {
				t.Fatal("the marker went before what it stands for")
			}
			h.wire.allow()
			if got, err := visit(h.self, marker); got != archiveAborted || err != nil {
				t.Errorf("the pass made %q of the marker (%v), want %q", got, err, archiveAborted)
			}

			if left := listed(t, h.peer, h.peer.eventPrefix(run.ID, run.Action, run.StartVersion)); len(left) != 0 {
				t.Errorf("events are left: %q", left)
			}
			if got := listed(t, h.peer, h.peer.childPrefix(run.Parent)); !slices.Equal(got, []string{h.peer.childKey(run.Parent, sibling.StartVersion)}) {
				t.Errorf("the links are %q, want the sibling's", got)
			}
			if len(h.markers()) != 0 {
				t.Errorf("the markers are %q", h.markers())
			}
			waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			if err := h.self.WaitRun(waitCtx, run.StartVersion); !errors.Is(err, ErrStartAborted) {
				t.Errorf("WaitRun = %v once collected, want ErrStartAborted", err)
			}
		})
	}
}

// TestSurplusMarkerOfAnAbort verifies a marker at another time than the record's is dropped, and
// takes nothing with it.
func TestSurplusMarkerOfAnAbort(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := oldRun(t, "abandoned")
	h.abandon(run)
	h.storeRecord(run, abortRecordOf(run))
	surplus := h.peer.archiveDueKey(abortRecordOf(run).GetCompletionStamp()+1, run.StartVersion)
	seed(t, h.s3, surplus, nil)

	if got, err := visit(h.self, surplus); got != archiveRedundant || err != nil {
		t.Errorf("the pass made %q of the marker (%v), want %q", got, err, archiveRedundant)
	}
	if !objectGone(t, h.peer, surplus) {
		t.Error("the surplus marker is still there")
	}
	if len(listed(t, h.peer, h.peer.eventPrefix(run.ID, run.Action, run.StartVersion))) == 0 {
		t.Error("the surplus marker took the events with it")
	}
}

// TestOwnerStopsAtAnAbortRecord verifies a node whose run's manifest has become an abort record, or
// one in a state it does not know, gives the run up: told of a storage error, it would do the
// transition's work again each time.
func TestOwnerStopsAtAnAbortRecord(t *testing.T) {
	t.Parallel()
	for name, become := range map[string]func(*nodeHarness, Run){
		"aborted": (*nodeHarness).becomeAborted,
		"unknown state": func(h *nodeHarness, run Run) {
			setManifest(h.t, h.peer, run.StartVersion, func(m *fsmv1.RunManifest) { m.Status = 99 })
		},
	} {
		for op, do := range map[string]func(*objectStore, Run) error{
			"complete": appendComplete,
			"finish":   appendFinished,
			"begin":    func(s *objectStore, run Run) error { return s.SetRunning(context.Background(), run) },
		} {
			t.Run(name+"/"+op, func(t *testing.T) {
				t.Parallel()
				h := newNodeHarness(t)
				run := startRun(t, h.self, "owned")
				become(h, run)
				before := objectAt(t, h.s3, h.peer.manifestKey(run.StartVersion))
				if err := do(h.self, run); !errors.Is(err, ErrLeaseLost) {
					t.Errorf("%s = %v, want ErrLeaseLost", op, err)
				}
				if owns(h.self, run.StartVersion) {
					t.Error("the node still holds the run")
				}
				if !slices.Equal(before, objectAt(t, h.s3, h.peer.manifestKey(run.StartVersion))) {
					t.Error("the record was written over")
				}
			})
		}
	}
}

// TestAbortRecordHoldsNothingElse sets each field of a manifest, by descriptor, on an abort record: any
// that abortRecord does not write is a run's, and a record with one is neither. A field added later is
// refused until abortRecord writes it.
func TestAbortRecordHoldsNothingElse(t *testing.T) {
	t.Parallel()
	hold := lockHold{typeName: "deploy", id: "id", action: "action", version: ulid.Make(), parent: ulid.Make()}
	record := func() *fsmv1.RunManifest {
		return abortRecord(hold, fsmv1.StartAbortCause_START_ABORT_CAUSE_READER, "gave up")
	}
	if err := checkStatus(record()); !errors.Is(err, ErrStartAborted) {
		t.Fatalf("an abort record = %v", err)
	}

	written := 0
	fields := record().ProtoReflect().Descriptor().Fields()
	for i := range fields.Len() {
		field, m := fields.Get(i), record()
		if m.ProtoReflect().Has(field) {
			written++
			continue
		}
		changeField(m.ProtoReflect(), field)
		if err := checkStatus(m); !errors.Is(err, errManifestUnusable) {
			t.Errorf("with %s it is %v, want errManifestUnusable", field.Name(), err)
		}
	}
	if written != 10 {
		t.Errorf("an abort record has %d fields, want the 10 its schema names", written)
	}

	m := record()
	m.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 1000, protowire.VarintType), 1))
	if err := checkStatus(m); !errors.Is(err, errManifestUnusable) {
		t.Errorf("with a field this version does not know it is %v, want errManifestUnusable", err)
	}
}

// TestRefusedEndOverAnAbortRecord verifies the two reads that settle a refused end of a transition do not
// take an abort record for storage that failed: the end would be appended again for as long as the node
// lives. The event is not recorded, and the append that takes its place is told the run is lost.
func TestRefusedEndOverAnAbortRecord(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	ctx := context.Background()
	run := startRun(t, h.self, "owned")
	h.replace(h.peer.manifestKey(run.StartVersion), objectOf(t, abortRecordOf(run)))
	refused := ulid.Make()

	run.pending = &pendingAppend{version: refused}
	if recorded, err := h.self.recorded(ctx, run, endEvent(run, fsmv1.EventType_EVENT_TYPE_COMPLETE)); recorded || err != nil {
		t.Errorf("recorded = %t, %v; want that it is not", recorded, err)
	}
	run.pending = &pendingAppend{replaces: refused}
	if _, err := h.self.Append(ctx, run, cancelEvent(run, halt(errors.New("refused")))); classifyAppend(err) != appendFenced {
		t.Errorf("the append in its place = %v, want the lease lost", err)
	}
	if owns(h.self, run.StartVersion) {
		t.Error("the node still holds the run")
	}
}

// TestReleaseOverAnAbortRecord verifies a lease given back over an abort record is given back: nobody
// owns such a version, so there is nothing to send again.
func TestReleaseOverAnAbortRecord(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := startRun(t, h.self, "owned")
	h.replace(h.peer.manifestKey(run.StartVersion), objectOf(t, abortRecordOf(run)))
	h.self.releaseLease(context.Background(), acquisitionFor(run), 0)
	if got := slot(h.self, run.StartVersion); got != leaseFree {
		t.Errorf("slot is %v, want it free", got)
	}
}

// TestAbortedStartOverRPC verifies both calls that report an aborted START give it a code of its own:
// a client asks again for ever on the one an unknown error gets from Wait.
func TestAbortedStartOverRPC(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := oldRun(t, "aborted")
	h.storeRecord(run, abortRecordOf(run))
	m := h.manager("rpc", func(cfg *ObjectStorageConfig) {})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := (&adminServer{m: m}).Wait(ctx, connect.NewRequest(&fsmv1.WaitRequest{Version: run.StartVersion.String()}))
	if connect.CodeOf(err) != connect.CodeAborted {
		t.Errorf("Wait = %v, want aborted", err)
	}
	if err := startError(&startAborted{record: abortRecordOf(run)}); connect.CodeOf(err) != connect.CodeAborted {
		t.Errorf("Start = %v, want aborted", err)
	}

	var logs strings.Builder
	ran := false
	runAfter(m, run.StartVersion, m.done).Run(context.Background(), slog.New(slog.NewTextHandler(&logs, nil)), make(chan struct{}), func() { ran = true })
	if !ran || strings.Contains(logs.String(), "level=ERROR") {
		t.Errorf("a run set to follow the aborted one started: %t; it logged %s", ran, logs.String())
	}
}

// TestUndecodableRecordCostsOnlyItsRuns puts bytes that do not parse in each record a claim pass
// reads. The runs that depend on it are left, and every other is claimed.
func TestUndecodableRecordCostsOnlyItsRuns(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		run func(t *testing.T, h *nodeHarness) (run Run, record string)
	}{
		"manifest": {func(_ *testing.T, h *nodeHarness) (Run, string) {
			run := h.unowned("subject")
			return run, h.peer.manifestKey(run.StartVersion)
		}},
		"lock": {func(_ *testing.T, h *nodeHarness) (Run, string) {
			run := h.unowned("subject")
			return run, h.peer.lockKey(run)
		}},
		"registration": {func(t *testing.T, h *nodeHarness) (Run, string) {
			return startRun(t, h.peer, "subject"), h.peer.nodeKey("peer")
		}},
		"roster": {func(t *testing.T, h *nodeHarness) (Run, string) {
			return startQueuedRun(t, h.peer, "subject", "deploys"), h.peer.queueKey("deploys")
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run, record := tc.run(t, h)
			h.unowned("bystander")
			garbage := []byte("\xff\xff\xff")
			if name == "roster" {
				seed(t, h.s3, record, garbage)
			} else {
				h.replace(record, garbage)
			}

			claimed, err := h.self.claimRuns(context.Background(), []fsmKey{deployKey})
			if err != nil || len(claimed) != 1 || claimed[0].resource.active.GetResourceId() != "bystander" {
				t.Errorf("claimed %v (%v), want the bystander alone", claimed, err)
			}
			if owns(h.self, run.StartVersion) {
				t.Error("the run was claimed")
			}
			if !slices.Equal(objectAt(t, h.s3, record), garbage) {
				t.Error("the record was written over")
			}
		})
	}
}

// TestArchivePassLeavesAnUnusableAbort meets a due marker over an abort record it cannot go by. The
// marker, the record and what the START left all stay, and it is counted for an operator.
func TestArchivePassLeavesAnUnusableAbort(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]func(*fsmv1.RunManifest){
		"another generation":   func(m *fsmv1.RunManifest) { m.Generation++ },
		"a parent that is not": func(m *fsmv1.RunManifest) { m.Parent = []byte("x") },
		"an unknown cause":     func(m *fsmv1.RunManifest) { m.AbortCause = 99 },
		"a start event":        func(m *fsmv1.RunManifest) { m.StartEventKey = []byte("event") },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := oldRun(t, "unusable")
			h.abandon(run)
			record := abortRecordOf(run)
			change(record)
			h.storeRecord(run, record)
			marker := h.peer.archiveDueKey(record.GetCompletionStamp(), run.StartVersion)
			seed(t, h.s3, marker, nil)
			before := objects(t, h.s3)

			if got, err := visit(h.self, marker); got != archiveUnknown || err == nil {
				t.Errorf("the pass made %q of it (%v), want unknown and an error", got, err)
			}
			if n := h.violations(violationOwnership); n != 1 {
				t.Errorf("%d violations counted, want 1", n)
			}
			if after := objects(t, h.s3); !maps.EqualFunc(before, after, bytes.Equal) {
				t.Errorf("the pass left %d objects of %d", len(after), len(before))
			}
		})
	}
}

// TestArchivePassKeepsWhatAnExcludedVersionLeft: an exclusion has no marker. Under one all the same, the
// pass deletes nothing: the events are all there is of a run that may have been.
func TestArchivePassKeepsWhatAnExcludedVersionLeft(t *testing.T) {
	t.Parallel()
	for _, stamp := range []int64{0, 1700000000} {
		h := newNodeHarness(t)
		run := oldRun(t, "excluded")
		h.abandon(run)
		h.storeRecord(run, exclusionOf(run))
		marker := h.peer.archiveDueKey(stamp, run.StartVersion)
		seed(t, h.s3, marker, nil)
		before := objects(t, h.s3)
		if got, err := visit(h.self, marker); got != archiveUnknown || err == nil {
			t.Errorf("the pass made %q of a marker at %d (%v), want unknown and an error", got, stamp, err)
		}
		if after := objects(t, h.s3); !maps.EqualFunc(before, after, bytes.Equal) {
			t.Errorf("the pass left %d objects of %d", len(after), len(before))
		}
	}
}

// TestStartOverAnExclusion: no START shares its version with one, but one that did must neither mark the
// version, which has no marker, nor delete what may be all there is of a run. A scan frees the lock.
func TestStartOverAnExclusion(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := childRun("excluded")
	h.storeRecord(run, exclusionOf(run))
	if err := startOutcome(h.self, &run, false); !errors.Is(err, ErrStartExcluded) || errors.Is(err, ErrStartAborted) {
		t.Errorf("the START = %v, want ErrStartExcluded alone", err)
	}
	h.claim()
	if left := h.leftOf(run); len(h.markers()) != 0 || h.lockHeld(run) || len(left) != 2 {
		t.Errorf("markers %q, and left %q; want no marker, and the event and the link", h.markers(), left)
	}
}

// TestAbortWritesOnlyCheckedKeys holds what an abort writes to the keys a START checks the length of.
func TestAbortWritesOnlyCheckedKeys(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := oldRun(t, "abandoned")
	run.Parent = ulid.Make()
	h.abandon(run)
	longest := map[string]int{}
	prefix := func(key string) string { return strings.SplitN(key, "/", 3)[1] }
	for _, key := range h.self.runKeys(run) {
		longest[prefix(key)] = max(longest[prefix(key)], len(key))
	}
	sent := len(h.wire.all())
	h.claim()
	puts := 0
	for _, request := range h.wire.all()[sent:] {
		key, put := strings.CutPrefix(request, "PUT ")
		if !put || !strings.Contains(key, run.StartVersion.String()) {
			continue
		}
		puts++
		if len(key) > longest[prefix(key)] {
			t.Errorf("the abort wrote %s, longer than any key START checks under its prefix", key)
		}
	}
	if puts != 2 {
		t.Errorf("the abort wrote %d objects, want its record and its marker", puts)
	}
}

// TestAbortKeysReadBack: for every name START accepts, stacked or not, each key an abort goes by is
// read back as the one its builder writes: the lock the abort is made from, and its marker. The
// archive pass then finds everything the START left by what the record says.
func TestAbortKeysReadBack(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	var runs []Run
	for i, id := range oddNames {
		for j, action := range oddNames {
			for _, queue := range []string{"", "jobs"} {
				run := Run{
					ID: id, Action: action, TypeName: oddNames[(i+j)%len(oddNames)], Queue: queue, Parent: ulid.Make(),
					StartVersion: ulid.MustNew(ulid.Timestamp(time.Now().Add(-time.Hour)), ulid.DefaultEntropy()),
				}
				h.abandon(run)
				runs = append(runs, run)
			}
		}
	}
	for _, run := range runs {
		key := h.self.lockKey(run)
		hold, err := h.self.parseLockKey(key)
		if err != nil {
			t.Errorf("%s was refused: %v", key, err)
			continue
		}
		read := Run{TypeName: hold.typeName, ID: hold.id, Action: hold.action, Queue: run.Queue}
		if hold.suffix != "" {
			read.StartVersion = ulid.MustParse(hold.suffix)
		}
		if got := h.self.lockKey(read); got != key {
			t.Errorf("%s reads back as %s", key, got)
		}
	}

	if _, err := h.self.scanLocks(context.Background(), h.self.locksPrefix()); err != nil {
		t.Fatal(err)
	}
	if left := listed(t, h.self, h.self.locksPrefix()); len(left) != 0 {
		t.Errorf("%d locks left, want every start aborted: %q", len(left), left)
	}
	markers := h.markers()
	if len(markers) != len(runs) {
		t.Errorf("%d markers for %d aborted starts", len(markers), len(runs))
	}
	for _, marker := range markers {
		if got, err := visit(h.self, marker); got != archiveAborted {
			t.Errorf("the pass made %q of %s, %v", got, marker, err)
		}
	}
	for _, prefix := range []string{"events", "children", "archive-due"} {
		if left := listed(t, h.self, h.self.key(prefix)+"/"); len(left) != 0 {
			t.Errorf("%d objects left of the aborted starts: %q", len(left), left)
		}
	}
}
