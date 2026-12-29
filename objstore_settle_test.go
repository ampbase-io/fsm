package fsm

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
	"github.com/ampbase-io/fsm/gen/fsm/v1/fsmv1connect"

	"connectrpc.com/connect"
	"github.com/oklog/ulid/v2"
	"google.golang.org/protobuf/proto"
)

const confirmed = fsmv1.SettleConfirmation_SETTLE_CONFIRMATION_FINALIZERS_WILL_NOT_RUN

func settleRequest(run Run) SettleRequest {
	return SettleRequest{Version: run.StartVersion, TypeName: run.TypeName, ID: run.ID, Action: run.Action, Reason: "nobody can take it", Confirmation: confirmed}
}

// stranded is a run that has begun and that no claim takes, with a cancel that does not reach it.
func (h *nodeHarness) stranded(id string) Run {
	h.t.Helper()
	run := h.unowned(id)
	h.rewriteRun(run.StartVersion, func(m *fsmv1.RunManifest) {
		m.Status, m.OwnerNode = fsmv1.RunState_RUN_STATE_RUNNING, "gone"
	})
	plantSentinel(h.t, h.peer, run.StartVersion, "stop")
	return run
}

// changes is what of the requests writes or deletes something other than a node's record.
func changes(requests []string) []string {
	return slices.DeleteFunc(requests, func(r string) bool {
		return aboutNodes(r) || strings.HasPrefix(r, "GET ") || strings.HasPrefix(r, "LIST ")
	})
}

// outcomeOf holds a finished run's outcome to what every reader says of it, and returns it.
func outcomeOf(t *testing.T, s *objectStore, run Run) (RunErr, *fsmv1.HistoryEvent) {
	t.Helper()
	ctx := context.Background()
	recorded, err := s.recordedOutcome(ctx, run.StartVersion)
	if err != nil {
		t.Fatalf("recordedOutcome: %v", err)
	}
	history, err := s.History(ctx, run.StartVersion)
	if err != nil {
		t.Fatalf("History: %v", err)
	}
	if told := recordedRunErr(history.GetLastEvent()); fmt.Sprint(told) != fmt.Sprint(recorded) {
		t.Errorf("history tells %v and the manifest %v", told, recorded)
	}
	return recorded, history
}

// TestWhoMaySettle covers every state of a run's manifest, its ownership and its lock. A run that is refused is
// left without a write.
func TestWhoMaySettle(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	type change = func(*nodeHarness, Run)
	set := func(f func(*fsmv1.RunManifest)) change {
		return func(h *nodeHarness, run Run) { h.rewriteRun(run.StartVersion, f) }
	}
	other := func(record func(*fsmv1.NodeLiveness)) change {
		return func(h *nodeHarness, run Run) {
			h.ownedBy(run.StartVersion, owner{"other", h.node("other").live.GetEpoch()})
			h.rewriteNode("other", record)
		}
	}
	lockOver := func(body Run) change {
		return func(h *nodeHarness, run Run) {
			b, err := lockBody(body)
			if err != nil {
				h.t.Fatal(err)
			}
			if body.StartVersion == (ulid.ULID{}) {
				b = []byte("\xff")
			}
			h.replace(h.self.lockKey(run), b)
		}
	}
	noLock := func(h *nodeHarness, run Run) { h.remove(h.self.lockKey(run)) }

	const refused, settled, gone = "refused", "settled", "gone"
	for _, tc := range []struct {
		name, want string
		state      change
	}{
		{"unowned", settled, func(*nodeHarness, Run) {}},
		{"never started", settled, set(func(m *fsmv1.RunManifest) { m.Status = fsmv1.RunState_RUN_STATE_PENDING })},
		{"finished", gone, func(h *nodeHarness, run Run) {
			claimed, err := claimVersion(ctx, h.peer, run.StartVersion, verdicts{})
			if err != nil {
				h.t.Fatal(err)
			}
			run.token = claimed.token
			finishRun(h.t, h.peer, run)
		}},
		{"archived", gone, set(func(m *fsmv1.RunManifest) {
			proto.Merge(m, &fsmv1.RunManifest{Status: fsmv1.RunState_RUN_STATE_ARCHIVED})
		})},
		{"aborted", gone, func(h *nodeHarness, run Run) {
			body, err := proto.Marshal(abortRecord(lockHold{typeName: run.TypeName, id: run.ID, action: run.Action, version: run.StartVersion}, fsmv1.StartAbortCause_START_ABORT_CAUSE_READER, "late"))
			if err != nil {
				h.t.Fatal(err)
			}
			h.replace("fsm/runs/"+run.StartVersion.String(), body)
		}},
		{"no manifest", gone, func(h *nodeHarness, run Run) { h.remove("fsm/runs/" + run.StartVersion.String()) }},
		{"an unusable manifest", refused, func(h *nodeHarness, run Run) { h.spoil("fsm/runs/" + run.StartVersion.String()) }},
		{"not canceled", refused, func(h *nodeHarness, run Run) { h.remove("fsm/cancel/" + run.StartVersion.String()) }},

		{"an owner without an epoch", settled, set(func(m *fsmv1.RunManifest) { m.OwnerNode = "other" })},
		{"an epoch without an owner", settled, set(func(m *fsmv1.RunManifest) { m.OwnerEpoch = 3 })},
		{"a negative owner epoch", settled, set(func(m *fsmv1.RunManifest) { m.OwnerNode, m.OwnerEpoch = "other", -1 })},
		{"a negative lease epoch", settled, set(func(m *fsmv1.RunManifest) { m.LeaseEpoch = -1 })},
		{"a lease epoch past the last", settled, set(func(m *fsmv1.RunManifest) { m.LeaseEpoch = math.MaxInt64 })},
		{"the last lease epoch", settled, set(func(m *fsmv1.RunManifest) { m.LeaseEpoch = maxLeaseEpoch })},
		{"the last lease epoch and a live owner", refused, func(h *nodeHarness, run Run) {
			other(func(*fsmv1.NodeLiveness) {})(h, run)
			h.rewriteRun(run.StartVersion, func(m *fsmv1.RunManifest) { m.LeaseEpoch = maxLeaseEpoch })
		}},
		{"another generation", settled, set(func(m *fsmv1.RunManifest) { m.Generation-- })},
		{"this registration, with no slot", settled, func(h *nodeHarness, run Run) { h.ownedBy(run.StartVersion, nodeOwner(h.self)) }},
		{"an earlier registration of this node", settled, func(h *nodeHarness, run Run) { h.ownedBy(run.StartVersion, owner{"self", h.epoch() - 1}) }},
		{"a later registration of this node", refused, func(h *nodeHarness, run Run) { h.ownedBy(run.StartVersion, owner{"self", h.epoch() + 1}) }},
		{"held here", refused, func(h *nodeHarness, run Run) {
			if _, err := claimVersion(ctx, h.self, run.StartVersion, verdicts{}); err != nil {
				h.t.Fatal(err)
			}
		}},
		{"a live node", refused, other(func(*fsmv1.NodeLiveness) {})},
		{"a fenced node", settled, other(func(l *fsmv1.NodeLiveness) { l.Fenced = true })},
		{"a node whose lease ran out", settled, other(func(l *fsmv1.NodeLiveness) { l.Expiry = 1 })},
		{"a node registered again since", settled, other(func(l *fsmv1.NodeLiveness) { l.Epoch++ })},
		{"a node whose record is of an earlier epoch", refused, other(func(l *fsmv1.NodeLiveness) { l.Epoch--; l.Fenced = true })},
		{"a node with no record", refused, func(h *nodeHarness, run Run) { h.ownedBy(run.StartVersion, owner{"ghost", 1}) }},
		{"a node whose record cannot be read", refused, func(h *nodeHarness, run Run) {
			other(func(*fsmv1.NodeLiveness) {})(h, run)
			h.down("GET fsm/nodes/other")
		}},

		{"no lock", settled, noLock},
		{"another run's lock", settled, func(h *nodeHarness, run Run) {
			lockOver(Run{StartVersion: ulid.Make()})(h, run)
		}},
		{"no lock and no start event", refused, func(h *nodeHarness, run Run) {
			noLock(h, run)
			h.remove(string(mustManifest(h.t, h.peer, run.StartVersion).GetStartEventKey()))
		}},
		{"a lock that names another parent", refused, func(h *nodeHarness, run Run) {
			lockOver(Run{StartVersion: run.StartVersion, Parent: ulid.Make()})(h, run)
		}},
		{"an unusable lock", refused, lockOver(Run{})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			h.store("other", time.Minute)
			run := h.stranded("subject")
			h.rewriteRun(run.StartVersion, func(m *fsmv1.RunManifest) { m.OwnerNode = "" })
			tc.state(h, run)

			var err error
			sent := changes(h.sentBy(func() { _, err = h.self.settleRun(ctx, settleRequest(run)) }))
			got := settled
			switch {
			case errors.Is(err, ErrSettleRefused):
				got = refused
			case errors.Is(err, ErrFsmNotFound):
				got = gone
			case err != nil:
				t.Fatalf("settle: %v", err)
			}
			if got != tc.want {
				t.Fatalf("the run is %s (%v), want %s", got, err, tc.want)
			}
			if got != settled {
				if len(sent) != 0 {
					t.Errorf("a run that was not settled got %q", sent)
				}
				return
			}
			outcome, history := outcomeOf(t, h.peer, run)
			if cancel, ok := errors.AsType[*CancelError](outcome.Err); !ok || cancel.Reason != "stop" || outcome.State != "created" {
				t.Errorf("the outcome is %v, want the cancel that stands, in the state the run had come to", outcome)
			}
			if state := history.GetLastEvent().GetState(); state != settledState {
				t.Errorf("the FINISH is in state %q", state)
			}
			if hold, err := h.peer.lockOwner(ctx, h.self.lockKey(run)); err == nil && hold.version == run.StartVersion {
				t.Error("the run kept its lock")
			}
			if tc.name == "another run's lock" && objectGone(t, h.peer, h.self.lockKey(run)) {
				t.Error("the lock of another run was deleted")
			}

			ageRun(t, h.peer, run.StartVersion, pastRetention)
			h.peer.runArchive(ctx)
			if !isArchived(t, h.peer, run.StartVersion) {
				t.Error("the settled run was not archived")
			}
			if after, _ := outcomeOf(t, h.peer, run); fmt.Sprint(after) != fmt.Sprint(outcome) {
				t.Errorf("archived, its outcome is %v, and was %v", after, outcome)
			}
		})
	}
}

// TestSettleOfAChangedRun: whatever becomes of the run between the manifest that settle read and its write
// stands, and what a settle began leaves the run as another would have it.
func TestSettleOfAChangedRun(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		do   func(h *nodeHarness, run Run) error // done by a peer, or by the owner that was fenced
		want error
	}{
		{"claimed", func(h *nodeHarness, run Run) error {
			_, err := claimVersion(ctx, h.peer, run.StartVersion, verdicts{})
			return err
		}, ErrSettleRefused},
		{"went on", func(h *nodeHarness, run Run) error { return appendComplete(h.peer, run) }, ErrSettleRefused},
		{"finished", func(h *nodeHarness, run Run) error { return appendFinished(h.peer, run) }, ErrFsmNotFound},
		{"settled by another", func(h *nodeHarness, run Run) error {
			_, err := h.store("second", time.Minute).settleRun(ctx, settleRequest(run))
			return err
		}, ErrFsmNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := h.unowned("subject")
			if tc.name != "claimed" {
				// peer executes the run, was fenced, and has yet to notice.
				claimed, err := claimVersion(ctx, h.peer, run.StartVersion, verdicts{})
				if err != nil {
					t.Fatal(err)
				}
				run.token = claimed.token
				if err := h.peer.SetRunning(ctx, run); err != nil {
					t.Fatal(err)
				}
				h.rewriteNode("peer", func(l *fsmv1.NodeLiveness) { l.Fenced = true })
			}
			plantSentinel(t, h.peer, run.StartVersion, "stop")

			var before *fsmv1.RunManifest
			h.next(putRun(run), after(func() {
				if err := tc.do(h, run); err != nil {
					t.Errorf("the other write: %v", err)
				}
				before = mustManifest(t, h.peer, run.StartVersion)
			}))
			if _, err := h.self.settleRun(ctx, settleRequest(run)); !errors.Is(err, tc.want) {
				t.Errorf("settle: %v, want %v", err, tc.want)
			}
			if left := mustManifest(t, h.peer, run.StartVersion); !proto.Equal(left, before) {
				t.Errorf("settle wrote over the change: %v, want %v", left, before)
			}
			if tc.want == ErrFsmNotFound {
				outcomeOf(t, h.peer, run)
			}
		})
	}
}

// TestRefusedSettleLeavesAHealthyRun: a settle refused at its write has written a FINISH event, a resource entry and a
// marker. The run that goes on under its owner is found once, finishes and is archived as if there had been no
// settle, and the pass clears all three away. Only if its own FINISH event and its history are both lost does
// the stray one, which tells another end, keep it for an operator, as any owner's that lost the run would.
func TestRefusedSettleLeavesAHealthyRun(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for name, lost := range map[string]bool{"finishes": false, "and loses its own finish": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := h.unowned("subject")
			plantSentinel(t, h.peer, run.StartVersion, "stop")
			h.next(putRun(run), after(func() {
				claimed, err := claimVersion(ctx, h.peer, run.StartVersion, verdicts{})
				if err != nil {
					t.Error(err)
					return
				}
				run.token = claimed.token
			}))
			if _, err := h.self.settleRun(ctx, settleRequest(run)); !errors.Is(err, ErrSettleRefused) {
				t.Fatalf("settle: %v, want it refused", err)
			}
			list := func(prefix string) []string {
				t.Helper()
				keys, err := h.peer.listKeys(ctx, prefix)
				if err != nil {
					t.Fatal(err)
				}
				return keys
			}
			events, markers := h.peer.eventPrefix(run.ID, run.Action, run.StartVersion), h.peer.archiveDuePrefix()
			var stray string
			for _, key := range list(events) {
				if key != string(mustManifest(t, h.peer, run.StartVersion).GetStartEventKey()) {
					stray = key
				}
			}
			if stray == "" || len(list(markers)) != 1 || len(list("fsm/runs-by-resource/")) != 1 {
				t.Fatalf("the refused settle left event %q, markers %q and entries %q", stray, list(markers), list("fsm/runs-by-resource/"))
			}
			answers := func() string {
				t.Helper()
				runs, err := h.peer.Runs(ctx, run.TypeName, run.ID, 0)
				if err != nil {
					t.Fatal(err)
				}
				result, err := h.peer.RunResult(ctx, run.StartVersion)
				if err != nil {
					t.Fatal(err)
				}
				outcome, history := outcomeOf(t, h.peer, run)
				last := history.GetLastEvent()
				return fmt.Sprintf("%v %q %v %q %q", runs, result, outcome, last.GetState(), last.GetResponse())
			}

			// The settle's marker falls due first, and is met while the run is live and once it has finished.
			h.remove(list(markers)[0])
			if err := h.peer.putIdempotent(ctx, h.peer.archiveDueKey(time.Now().Add(-2*pastRetention).Unix(), run.StartVersion), nil); err != nil {
				t.Fatal(err)
			}
			h.peer.runArchive(ctx)
			if runs, err := h.peer.Runs(ctx, run.TypeName, run.ID, 0); err != nil || len(runs) != 1 || len(list(markers)) != 1 {
				t.Errorf("live, the run is listed as %v, %v, with markers %q", runs, err, list(markers))
			}
			for _, end := range []*fsmv1.StateEvent{
				{Type: fsmv1.EventType_EVENT_TYPE_COMPLETE, State: "created"},
				{Type: fsmv1.EventType_EVENT_TYPE_FINISH, State: "done"},
			} {
				end.Id, end.ResourceType, end.Action, end.Response = run.ID, run.TypeName, run.Action, []byte("made")
				if _, err := h.peer.Append(ctx, run, end); err != nil {
					t.Fatalf("the owner's %s: %v", end.GetType(), err)
				}
			}
			before := answers()
			if want := fmt.Sprintf("%v %q %v %q %q", []ulid.ULID{run.StartVersion}, "made", RunErr{}, "done", "made"); before != want {
				t.Errorf("finished, the run answers %s, want %s", before, want)
			}
			ageRun(t, h.peer, run.StartVersion, pastRetention)

			if lost {
				h.remove(string(mustManifest(t, h.peer, run.StartVersion).GetEndEventKey()))
				deleteHistory(t, h.peer, run.StartVersion)
				h.peer.runArchive(ctx)
				if isArchived(t, h.peer, run.StartVersion) {
					t.Fatal("the run was archived over an event that tells another end")
				}
				if result, err := h.peer.RunResult(ctx, run.StartVersion); err != nil || string(result) != "made" {
					t.Errorf("kept, the run's result is %q, %v", result, err)
				}
				h.remove(stray) // the operator
			}
			h.peer.runArchive(ctx)
			if !isArchived(t, h.peer, run.StartVersion) {
				t.Fatal("the run was not archived")
			}
			if after := answers(); after != before {
				t.Errorf("archived, the run answers %s, and did %s", after, before)
			}
			if left := slices.Concat(list(events), list(markers)); len(left) != 0 {
				t.Errorf("the pass left %q", left)
			}
		})
	}
}

// TestSettleRacesACancel: of a settle and the cancel that ends a run before it begins, the one whose write lands
// first wins. A settle that comes second is told that the run is not there to settle, and the cancel that it had its
// way: the run ends canceled for the same reason either way.
func TestSettleRacesACancel(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	settle := func(s *objectStore, run Run) error {
		_, err := s.settleRun(ctx, settleRequest(run))
		return err
	}
	cancel := func(s *objectStore, run Run) error {
		return s.cancelPending(ctx, run.StartVersion, &CancelError{Reason: "stop"})
	}
	for _, tc := range []struct {
		name          string
		first, second func(*objectStore, Run) error
		told          error // what the second is
		state         string
	}{
		{"the cancel first", cancel, settle, ErrFsmNotFound, cancelBeforeExecState},
		{"the settle first", settle, cancel, nil, settledState},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := h.unowned("subject")
			plantSentinel(t, h.peer, run.StartVersion, "stop")

			var ended *fsmv1.RunManifest
			h.next(putRun(run), after(func() {
				if err := tc.first(h.peer, run); err != nil {
					t.Errorf("the first: %v", err)
				}
				ended = mustManifest(t, h.peer, run.StartVersion)
			}))
			if err := tc.second(h.self, run); !errors.Is(err, tc.told) {
				t.Errorf("the second: %v, want %v", err, tc.told)
			}
			if ended == nil {
				t.Fatal("the second sent no write to race")
			}
			if left := mustManifest(t, h.peer, run.StartVersion); !proto.Equal(left, ended) {
				t.Errorf("the second wrote over the first: %v, want %v", left, ended)
			}
			outcome, history := outcomeOf(t, h.peer, run)
			if cancel, ok := errors.AsType[*CancelError](outcome.Err); !ok || cancel.Reason != "stop" {
				t.Errorf("the outcome is %v, want the cancel", outcome)
			}
			if state := history.GetLastEvent().GetState(); state != tc.state {
				t.Errorf("the FINISH is in state %q, want the first one's %q", state, tc.state)
			}
			if owns(h.self, run.StartVersion) || owns(h.peer, run.StartVersion) {
				t.Error("a lease on the run is left")
			}
		})
	}
}

// TestSettledRunRefusesItsOwner: a process that was fenced and still executes the run can record nothing more of
// it. It is told that the run has finished, so it neither tries again nor runs finalizers.
func TestSettledRunRefusesItsOwner(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for name, write := range map[string]func(*objectStore, Run) error{"transition": appendComplete, "finish": appendFinished} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := startRun(t, h.peer, "subject")
			plantSentinel(t, h.peer, run.StartVersion, "stop")
			h.rewriteNode("peer", func(l *fsmv1.NodeLiveness) { l.Fenced = true })
			if _, err := h.self.settleRun(ctx, settleRequest(run)); err != nil {
				t.Fatalf("settle: %v", err)
			}
			settled := mustManifest(t, h.self, run.StartVersion)
			if err := write(h.peer, run); !errors.Is(err, errRunSettled) {
				t.Errorf("the owner's %s: %v, want errRunSettled", name, err)
			}
			if left := mustManifest(t, h.self, run.StartVersion); !proto.Equal(left, settled) {
				t.Error("the owner changed the run")
			}
			if owns(h.peer, run.StartVersion) {
				t.Error("the owner still holds the run")
			}
			if claimed := h.claim(); len(claimed) != 0 {
				t.Errorf("claimed %v", claimed)
			}
		})
	}
}

// TestUnansweredSettle: a flip that storage did not answer is what the manifest says it is.
func TestUnansweredSettle(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, tc := range []struct {
		name          string
		fault         func(*http.Request, sender) (*http.Response, error)
		unread, ended bool
		told          bool
	}{
		{name: "landed", fault: losesAnswer(unanswered), ended: true, told: true},
		{name: "landed and sent again", fault: losesAnswer(http.StatusInternalServerError), ended: true, told: true},
		{name: "lost", fault: answers(unanswered, "")},
		{name: "landed and cannot be read", fault: losesAnswer(unanswered), unread: true, ended: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := h.stranded("subject")
			var up func()
			h.next(putRun(run), func(req *http.Request, send sender) (*http.Response, error) {
				if tc.unread {
					up = h.down(getRun(run))
				}
				return tc.fault(req, send)
			})
			_, err := h.self.settleRun(ctx, settleRequest(run))
			if up != nil {
				up()
			}
			if (err == nil) != tc.told || errors.Is(err, ErrSettleRefused) || errors.Is(err, ErrFsmNotFound) {
				t.Errorf("settle: %v", err)
			}
			if ended := manifestTerminal(mustManifest(t, h.peer, run.StartVersion)); ended != tc.ended {
				t.Errorf("finished = %t, want %t", ended, tc.ended)
			}

			_, err = h.self.settleRun(ctx, settleRequest(run))
			if tc.ended != errors.Is(err, ErrFsmNotFound) || !tc.ended && err != nil {
				t.Errorf("asked again: %v", err)
			}
			outcomeOf(t, h.peer, run)
		})
	}
}

// TestSettleWithNoETag: a manifest that was read without its ETag is read again, and one that has none then either is
// not written: the run is left as it was, and settled by the next to be asked.
func TestSettleWithNoETag(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	h := newNodeHarness(t)
	run := h.stranded("subject")
	for n := range 2 {
		h.nth(getRun(run), n+1, withoutETag)
	}
	var err error
	sent := h.sentBy(func() { _, err = h.self.settleRun(ctx, settleRequest(run)) })
	if !errors.Is(err, errNoETag) || count(sent, putRun(run)) != 0 {
		t.Errorf("settle: %v, having sent %q; want errNoETag and no write of the manifest", err, sent)
	}
	if manifestTerminal(mustManifest(t, h.peer, run.StartVersion)) {
		t.Error("the run was finished")
	}
	if _, err := h.self.settleRun(ctx, settleRequest(run)); err != nil {
		t.Errorf("asked again: %v", err)
	}
}

// TestSettleThatStops: the process ends before any one of its writes and all after it. The run is then as it was,
// and settled by the next to be asked, or finished; and a peer's scan and archive pass leave the same bucket.
func TestSettleThatStops(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	left := func(t *testing.T, stopAt int) (writes int, keys []string) {
		h := newNodeHarness(t)
		parent := ulid.Make()
		run := startChild(t, h.peer, "subject", parent)
		h.rewriteRun(run.StartVersion, func(m *fsmv1.RunManifest) { m.OwnerEpoch = 0 })
		plantSentinel(t, h.peer, run.StartVersion, "stop")

		var n atomic.Int32
		h.wire.each(func(name string) {
			if len(changes([]string{name})) != 0 && int(n.Add(1)) >= stopAt {
				h.wire.mu.Lock()
				h.wire.refused = []string{""}
				h.wire.mu.Unlock()
			}
		})
		_, err := h.self.settleRun(ctx, settleRequest(run))
		h.wire.each(nil)
		finished := manifestTerminal(mustManifest(t, h.peer, run.StartVersion))
		if err == nil && !finished {
			t.Error("settle said that it ended the run")
		}
		if !finished {
			if _, err := h.store("second", time.Minute).settleRun(ctx, settleRequest(run)); err != nil {
				t.Errorf("settled again: %v", err)
			}
		}

		third := h.store("third", time.Minute)
		if claimed, err := third.claimRuns(ctx, []fsmKey{deployKey}); err != nil || len(claimed) != 0 {
			t.Errorf("claimed %v, %v", claimed, err)
		}
		ageRun(t, third, run.StartVersion, pastRetention)
		third.runArchive(ctx)
		if !isArchived(t, third, run.StartVersion) {
			t.Error("the run was not archived")
		}
		outcomeOf(t, third, run)
		all, err := third.listKeys(ctx, "fsm/")
		if err != nil {
			t.Fatal(err)
		}
		for _, key := range all {
			if aboutNodes(key) || strings.HasPrefix(key, "fsm/archive-due/") {
				continue // each settle's marker is at its own second, and a later pass drops the redundant one
			}
			keys = append(keys, strings.NewReplacer(run.StartVersion.String(), "<run>", invertVersion(run.StartVersion).String(), "<inverted>", parent.String(), "<parent>").Replace(key))
		}
		return int(n.Load()), keys
	}
	writes, want := left(t, math.MaxInt)
	if writes < 8 {
		t.Fatalf("settle sent %d writes, and a child's has 8", writes)
	}
	for stopAt := 1; stopAt <= writes; stopAt++ {
		t.Run(fmt.Sprint(stopAt), func(t *testing.T) {
			t.Parallel()
			if _, got := left(t, stopAt); !slices.Equal(got, want) {
				t.Errorf("the bucket holds %q, want %q", got, want)
			}
		})
	}
}

// TestSettledRunKeepsWhatItRecorded: the response a run had recorded, and the halt of one that had halted, are
// its result. The signals it did not consume are listed.
func TestSettledRunKeepsWhatItRecorded(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	h := newNodeHarness(t)
	run := h.stranded("halted")
	h.rewriteRun(run.StartVersion, func(m *fsmv1.RunManifest) {
		m.LatestResponse, m.CompletedStates = []byte{}, []string{"created"}
		m.Error, m.HaltKind, m.ErrorState = "boom", fsmv1.HaltKind_HALT_KIND_ABORT, "created"
	})
	signal := ulid.Make().String()
	if err := h.peer.recordSignal(ctx, run, &fsmv1.Signal{Id: signal, Name: "go"}); err != nil {
		t.Fatal(err)
	}

	state, err := h.self.settleRun(ctx, settleRequest(run))
	if err != nil || state != "created" {
		t.Fatalf("settle: %q, %v", state, err)
	}
	outcome, history := outcomeOf(t, h.peer, run)
	if !isA[*AbortError](outcome.Err) || outcome.Err.Error() != "boom" {
		t.Errorf("the outcome is %v, want the halt it had recorded", outcome)
	}
	if got := history.GetLastEvent().GetDiscardedSignals(); !slices.Equal(got, []string{signal}) {
		t.Errorf("discarded signals %q, want %q", got, signal)
	}
	for _, archived := range []bool{false, true} {
		if archived {
			ageRun(t, h.peer, run.StartVersion, pastRetention)
			h.peer.runArchive(ctx)
		}
		if got := isArchived(t, h.peer, run.StartVersion); got != archived {
			t.Errorf("archived = %t, want %t", got, archived)
		}
		if result, err := h.peer.RunResult(ctx, run.StartVersion); err != nil || !sameResponse(result, []byte{}) {
			t.Errorf("archived = %t: result %v, %v; want the empty response", archived, result, err)
		}
	}
}

// TestSettleLeavesARunningRun: a run that a live node executes ends by its cancel, with its finalizers, whatever
// an operator asks of another node or of its own.
func TestSettleLeavesARunningRun(t *testing.T) {
	b := newObjectBackendWith(t, func(cfg *ObjectStorageConfig) { cfg.HeartbeatPeriod = 50 * time.Millisecond })
	m1, _ := b.newManager(nil)
	m2, _ := b.newManager(nil)
	ctx := context.Background()
	entered, ignored := make(chan struct{}), make(chan struct{})
	var finalized atomic.Bool
	start, _, err := m1.Register[orderReq, orderResp]("busy").
		Start("work", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			close(entered)
			<-ctx.Done()
			<-ignored
			return nil, ctx.Err()
		}).
		End("done", WithFinalizers(func(context.Context, *Request[orderReq, orderResp], RunErr) { finalized.Store(true) })).
		Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	version, err := start(ctx, "busy-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatal(err)
	}
	within(t, entered, 10*time.Second, "the handler")
	if err := m2.Cancel(ctx, version, "stop"); err != nil {
		t.Fatal(err)
	}
	req := settleRequest(Run{StartVersion: version, TypeName: "orderReq", ID: "busy-1", Action: "busy"})
	for name, m := range map[string]*Manager{"its own node": m1, "a peer": m2} {
		if _, err := m.Settle(ctx, req); !errors.Is(err, ErrSettleRefused) {
			t.Errorf("settle asked of %s: %v, want it refused", name, err)
		}
	}
	close(ignored)
	if err := m1.Wait(ctx, version); !isA[*CancelError](err) || !finalized.Load() {
		t.Errorf("the run ended with %v, finalized = %t", err, finalized.Load())
	}
}

// TestSettleOverRPC: what a client is asked for and told, on the service of its own.
func TestSettleOverRPC(t *testing.T) { runBackends(t, testSettleOverRPC) }

func testSettleOverRPC(t *testing.T, b *backend) {
	m, stop := b.newManager(nil)
	ctx := context.Background()
	mux := http.NewServeMux()
	mux.Handle(m.ServiceHandler())
	if _, pattern := mux.Handler(&http.Request{Method: http.MethodPost, URL: &url.URL{Path: fsmv1connect.FSMOperatorServiceSettleProcedure}}); pattern != "" {
		t.Errorf("ServiceHandler serves the operator's service under %q", pattern)
	}

	version := ulid.Make()
	settle := func(change func(*fsmv1.SettleRequest)) (*connect.Response[fsmv1.SettleResponse], error) {
		msg := &fsmv1.SettleRequest{Version: version.String(), TypeName: "orderReq", Id: "stuck", Action: "deploy", Reason: "why", Confirmation: confirmed}
		change(msg)
		return (&adminServer{m: m}).Settle(ctx, connect.NewRequest(msg))
	}
	asIs := func(*fsmv1.SettleRequest) {}
	for name, change := range map[string]func(*fsmv1.SettleRequest){
		"no version":      func(r *fsmv1.SettleRequest) { r.Version = "" },
		"no type":         func(r *fsmv1.SettleRequest) { r.TypeName = "" },
		"no id":           func(r *fsmv1.SettleRequest) { r.Id = "" },
		"no reason":       func(r *fsmv1.SettleRequest) { r.Reason = "" },
		"no confirmation": func(r *fsmv1.SettleRequest) { r.Confirmation = 0 },
	} {
		if _, err := settle(change); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("%s: %v", name, err)
		}
	}

	s, ok := m.store.(*objectStore)
	if !ok {
		if _, err := settle(asIs); connect.CodeOf(err) != connect.CodeUnimplemented {
			t.Errorf("on this backend: %v", err)
		}
		socket := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", filepath.Join(b.config(nil).DBPath, "fsm.sock"))
		}}}
		// A service that is not there is unimplemented too, so this asks for another answer.
		_, err := fsmv1connect.NewFSMOperatorServiceClient(socket, "http://fsm").Settle(ctx, connect.NewRequest(&fsmv1.SettleRequest{}))
		if connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("over the admin socket: %v", err)
		}
		return
	}
	if _, err := settle(asIs); connect.CodeOf(err) != connect.CodeNotFound {
		t.Errorf("no such run: %v", err)
	}
	run := Run{ID: "stuck", StartVersion: version, Action: "deploy", TypeName: "orderReq"}
	if err := appendStartedWith(s, &run, &startRecord{Resource: []byte("{}"), Transitions: []string{"created", "done"}, Unowned: true}); err != nil {
		t.Fatal(err)
	}
	setManifest(t, s, version, func(m *fsmv1.RunManifest) { m.OwnerNode = "gone" })
	for name, change := range map[string]func(*fsmv1.SettleRequest){
		"another type":   func(r *fsmv1.SettleRequest) { r.TypeName = "other" },
		"another id":     func(r *fsmv1.SettleRequest) { r.Id = "other" },
		"another action": func(r *fsmv1.SettleRequest) { r.Action = "other" },
	} {
		if _, err := settle(change); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := settle(asIs); connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "cancel it") {
		t.Errorf("not canceled: %v", err)
	}
	if err := m.Cancel(ctx, version, "stop"); err != nil {
		t.Fatal(err)
	}
	resp, err := settle(asIs)
	if err != nil || resp.Msg.GetState() != "created" {
		t.Fatalf("settle: %v, %v", resp, err)
	}
	if err := m.Wait(ctx, version); !isA[*CancelError](err) || err.Error() != "stop" {
		t.Errorf("Wait: %v, want the cancel", err)
	}
	stop()
	if _, err := settle(asIs); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Errorf("shut down: %v", err)
	}
}
