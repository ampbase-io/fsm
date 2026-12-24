package fsm

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/protobuf/proto"
)

const (
	getRoster = "GET fsm/queues/deploys"
	putRoster = "PUT fsm/queues/deploys"
)

// admitted is a queued run self has claimed and is executing, admitted to the deploys queue.
func (h *nodeHarness) admitted(id string) Run {
	h.t.Helper()
	run := startQueuedRun(h.t, h.peer, id, "deploys")
	for _, c := range h.claim() {
		if c.resource.version == run.StartVersion {
			run.token = c.resource.token
		}
	}
	if run.token == nil || !h.self.beginExecution(run.token) {
		h.t.Fatalf("%s was not claimed", id)
	}
	return run
}

func (h *nodeHarness) roster() []*fsmv1.QueueJob {
	h.t.Helper()
	q, _, err := h.peer.getQueue(context.Background(), "deploys")
	if err != nil {
		h.t.Fatalf("failed to read the roster: %v", err)
	}
	return q.GetJobs()
}

// rewriteRoster changes the roster as peers would.
func (h *nodeHarness) rewriteRoster(change func(*fsmv1.QueueFile)) {
	h.t.Helper()
	written, err := h.peer.casQueue(context.Background(), "deploys", func(q *fsmv1.QueueFile) error {
		change(q)
		return nil
	})
	if err != nil || written == nil {
		h.t.Errorf("failed to rewrite the roster: %v (err=%v)", written, err)
	}
}

// evict takes every entry off the roster, as a peer that found them stale would.
func evict(q *fsmv1.QueueFile) { q.Jobs = nil }

// replaceEntry puts another admission of the same run, by the same node, in the place of the one there.
func (h *nodeHarness) replaceEntry(version ulid.ULID, id []byte) func(*fsmv1.QueueFile) {
	return func(q *fsmv1.QueueFile) {
		q.Jobs = []*fsmv1.QueueJob{{RunVersion: versionBytes(version), OwnerNode: "self", OwnerEpoch: h.node("self").live.GetEpoch(), Admission: id}}
	}
}

// TestLateRosterWriteLeavesTheSuccessor holds a release, a claim's compensation and a shutdown at their roster write while the entry is replaced by another admission of the same run under the
// same node name. None touches the new one.
func TestLateRosterWriteLeavesTheSuccessor(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		do   func(h *nodeHarness, successor func(ulid.ULID)) ulid.ULID
	}{
		{name: "release", do: func(h *nodeHarness, successor func(ulid.ULID)) ulid.ULID {
			run := h.admitted("late")
			h.next(putRoster, after(func() { successor(run.StartVersion) }))
			h.self.releaseLease(ctx, acquisitionFor(run), 0)
			return run.StartVersion
		}},
		{name: "compensation", do: func(h *nodeHarness, successor func(ulid.ULID)) ulid.ULID {
			run := startQueuedRun(h.t, h.peer, "late", "deploys")
			h.nth(putRoster, 2, after(func() { successor(run.StartVersion) }))
			// The peer takes the run first, so the claim gives its admission back.
			h.next(putRun(run), after(func() { h.ownedBy(run.StartVersion, nodeOwner(h.peer)) }))
			if claimed := h.claim(); len(claimed) != 0 {
				h.t.Errorf("claimed %v", claimed)
			}
			return run.StartVersion
		}},
		{name: "shutdown", do: func(h *nodeHarness, successor func(ulid.ULID)) ulid.ULID {
			run := h.admitted("late")
			h.self.endExecution(run.token)
			h.next(putRoster, after(func() { successor(run.StartVersion) }))
			h.self.Close()
			return run.StartVersion
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			next := versionBytes(ulid.Make())
			var written []*fsmv1.QueueJob
			tc.do(h, func(version ulid.ULID) {
				h.rewriteRoster(h.replaceEntry(version, next))
				written = h.roster()
			})
			jobs := h.roster()
			if len(written) != 1 || len(jobs) != 1 || string(jobs[0].GetAdmission()) != string(next) || !proto.Equal(jobs[0], written[0]) {
				t.Errorf("the roster is %v, want the successor's entry untouched: %v", jobs, written)
			}
		})
	}
}

// TestUnansweredAdmission verifies an admission whose answer was lost is given back when the claim
// goes no further, and used when the client finds it by sending again.
func TestUnansweredAdmission(t *testing.T) {
	t.Parallel()
	t.Run("the claim ends", func(t *testing.T) {
		t.Parallel()
		h := newNodeHarness(t)
		startQueuedRun(t, h.peer, "queued", "deploys")
		h.next(putRoster, losesAnswer(unanswered))
		if claimed := h.claim(); len(claimed) != 0 {
			t.Fatalf("claimed %v on an admission nobody confirmed", claimed)
		}
		if jobs := h.roster(); len(jobs) != 0 {
			t.Errorf("the roster keeps %v", jobs)
		}
	})
	t.Run("sent again", func(t *testing.T) {
		t.Parallel()
		h := newNodeHarness(t)
		startQueuedRun(t, h.peer, "queued", "deploys")
		h.next(putRoster, losesAnswer(http.StatusInternalServerError))
		if claimed := h.claim(); len(claimed) != 1 {
			t.Fatalf("claimed %v, want the run", claimed)
		}
		if jobs := h.roster(); len(jobs) != 1 {
			t.Errorf("the roster is %v, want one entry", jobs)
		}
	})
}

// TestLateAdmissionCannotLand has storage apply an admission after its node gave up on it, under
// ETags of both kinds: one for every write, and the body's MD5, which comes back with the body.
// Whatever became of the roster in between, no entry nobody holds appears on it.
func TestLateAdmissionCannotLand(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	// claimFails has self claim run, and give up on an admission that storage has yet to apply.
	claimFails := func(h *nodeHarness, late *func() int) Run {
		run := startQueuedRun(h.t, h.peer, "late", "deploys")
		h.next(putRoster, keeps(late))
		if claimed := h.claim(); len(claimed) != 0 {
			h.t.Fatalf("claimed %v on an admission nobody confirmed", claimed)
		}
		return run
	}
	peerRuns := func(h *nodeHarness, run Run) {
		h.t.Helper()
		claimed, err := h.peer.claimRuns(ctx, []fsmKey{deployKey})
		if err != nil || len(claimed) != 1 {
			h.t.Fatalf("the peer claimed %v: %v", claimed, err)
		}
		run.token = claimed[0].resource.token
		finishRun(h.t, h.peer, run)
	}
	for _, tc := range []struct {
		name string
		do   func(h *nodeHarness, late *func() int)
	}{
		{name: "no roster yet", do: func(h *nodeHarness, late *func() int) { claimFails(h, late) }},
		{name: "a drained roster", do: func(h *nodeHarness, late *func() int) {
			h.rewriteRoster(evict)
			claimFails(h, late)
		}},
		{name: "run by a peer meanwhile", do: func(h *nodeHarness, late *func() int) {
			h.rewriteRoster(evict)
			peerRuns(h, claimFails(h, late))
		}},
	} {
		for _, content := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/content=%t", tc.name, content), func(t *testing.T) {
				t.Parallel()
				h := newBareHarness(t)
				h.s3.ContentETags = content
				h.peer = h.queueStore("peer", time.Minute, map[string]int{"deploys": 4})
				h.self = h.open(nil)
				var late func() int
				tc.do(h, &late)
				if late == nil {
					t.Fatal("no admission was kept back")
				}
				if jobs := h.roster(); len(jobs) != 0 {
					t.Fatalf("the roster is %v before the late admission", jobs)
				}
				if status, jobs := late(), h.roster(); status != http.StatusPreconditionFailed || len(jobs) != 0 {
					t.Errorf("the late admission was answered %d and left %v, want it refused", status, jobs)
				}
			})
		}
	}
}

// TestRosterNeverRepeats verifies a run that comes and goes does not bring the roster back to the
// bytes it had.
func TestRosterNeverRepeats(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	seen := map[string]bool{}
	for i := range 3 {
		run := h.admitted(fmt.Sprintf("run-%d", i))
		if err := appendFinished(h.self, run); err != nil {
			t.Fatal(err)
		}
		h.self.endExecution(run.token)
		body, _, err := h.peer.getObject(context.Background(), h.peer.queueKey("deploys"))
		if err != nil {
			t.Fatal(err)
		}
		if seen[string(body)] {
			t.Fatalf("round %d: the drained roster is %x again", i, body)
		}
		seen[string(body)] = true
	}
}

// TestFinishedRunLeavesItsQueueOnce verifies a run's goroutine does not ask for what its FINISH
// has given back.
func TestFinishedRunLeavesItsQueueOnce(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := h.admitted("finished")
	sent := h.sentBy(func() {
		if err := appendFinished(h.self, run); err != nil {
			t.Error(err)
		}
		h.self.endExecution(run.token)
	})
	sent = slices.DeleteFunc(sent, func(name string) bool { return name != getRoster && name != putRoster })
	if want := []string{getRoster, putRoster}; !slices.Equal(sent, want) {
		t.Errorf("the run's end sent %q to the roster, want %q", sent, want)
	}
}

// TestLostLeaseLeavesItsQueue verifies a run whose lease this node lost keeps its queue slot until
// the run's goroutine has returned, and not longer: the node claims it again at once.
func TestLostLeaseLeavesItsQueue(t *testing.T) {
	t.Parallel()
	t.Run("executing", func(t *testing.T) {
		t.Parallel()
		h := newNodeHarness(t)
		run := h.admitted("lost")
		loseRegistration(h.self)
		if jobs := h.roster(); len(jobs) != 1 {
			t.Fatalf("the roster is %v while the run may still execute", jobs)
		}
		h.self.endExecution(run.token)
		if jobs := h.roster(); len(jobs) != 0 {
			t.Errorf("the roster is %v after the run returned", jobs)
		}
	})
	t.Run("never dispatched", func(t *testing.T) {
		t.Parallel()
		h := newNodeHarness(t)
		startQueuedRun(t, h.peer, "lost", "deploys")
		claimed := h.claim()
		if len(claimed) != 1 {
			t.Fatalf("claimed %v, want the run", claimed)
		}
		loseNode(t, h.self)
		if h.self.beginExecution(claimed[0].resource.token) {
			t.Fatal("a lost lease began an execution")
		}
		if jobs := h.roster(); len(jobs) != 0 {
			t.Errorf("the roster is %v after the dispatch was refused", jobs)
		}
	})
	t.Run("held", func(t *testing.T) {
		t.Parallel()
		h := newNodeHarness(t)
		run := h.admitted("held")
		if h.self.beginExecution(run.token) {
			t.Fatal("one lease began two executions")
		}
		h.self.endExecution(run.token)
		if jobs := h.roster(); len(jobs) != 1 {
			t.Errorf("the roster is %v, want the held run's entry", jobs)
		}
	})
}

// TestStoppedPassClaimsNoMore verifies a claim pass whose context has ended leaves the entries it
// has yet to come to, instead of asking about each on a context of its own.
func TestStoppedPassClaimsNoMore(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	for _, id := range []string{"a", "b", "c"} {
		startQueuedRun(t, h.peer, id, "deploys")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.next(getRoster, after(cancel))
	sent := h.sentBy(func() {
		if _, err := h.self.claimRuns(ctx, []fsmKey{deployKey}); err != nil {
			t.Errorf("claiming: %v", err)
		}
	})
	rosters := 0
	for _, name := range sent {
		if name == getRoster {
			rosters++
		}
	}
	if rosters > 2 {
		t.Errorf("the stopped pass read the roster %d times: %q", rosters, sent)
	}
}

// TestUnusableRosterSaysNothing verifies an answer that is no roster, an empty one included, is a
// failure of storage: the claim ends there, and nothing is written.
func TestUnusableRosterSaysNothing(t *testing.T) {
	t.Parallel()
	for name, answer := range map[string]func(*http.Request, sender) (*http.Response, error){
		"empty":   answers(http.StatusOK, ""),
		"garbage": answers(http.StatusOK, "<html>"),
		"refused": answers(unanswered, ""),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := startQueuedRun(t, h.peer, "waiting", "deploys")
			h.next(getRoster, answer)
			sent := h.sentBy(func() {
				if claimed := h.claim(); len(claimed) != 0 {
					t.Errorf("claimed %v", claimed)
				}
			})
			if i := slices.Index(sent, getRoster); i < 0 || i != len(sent)-1 {
				t.Errorf("the claim sent %q, want nothing after the roster", sent)
			}
			if slot(h.self, run.StartVersion) != leaseFree {
				t.Error("the run's slot is taken")
			}
		})
	}
}

// TestDepthIsWhatWasRead verifies the depth a roster read showed is reported when the write that follows
// is not answered.
func TestDepthIsWhatWasRead(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	h.admitted("one")
	h.admitted("two")
	startQueuedRun(t, h.peer, "three", "deploys")
	h.next(putRoster, answers(unanswered, ""))
	h.claim()
	gauge, ok := collect(t, h.reader)["fsm.queue.depth"].Data.(metricdata.Gauge[int64])
	if !ok || len(gauge.DataPoints) != 1 || gauge.DataPoints[0].Value != 2 {
		t.Errorf("the depth is %+v, want the 2 entries read", gauge.DataPoints)
	}
}
