package fsm

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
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
	_, err := h.peer.casQueue(context.Background(), "deploys", func(q *fsmv1.QueueFile) error {
		change(q)
		return nil
	})
	if err != nil {
		h.t.Errorf("failed to rewrite the roster: %v", err)
	}
}

// evict takes every entry off the roster, as a peer that found them stale would.
func evict(q *fsmv1.QueueFile) { q.Jobs = nil }

// fill gives the queue's only slot to another run.
func fill(q *fsmv1.QueueFile) {
	replaceEntry(ulid.Make(), versionBytes(ulid.Make()))(q)
	q.Capacity = 1
}

// replaceEntry puts another admission of the same run, by the same node, in the place of the one there.
func replaceEntry(version ulid.ULID, id []byte) func(*fsmv1.QueueFile) {
	return func(q *fsmv1.QueueFile) {
		q.Jobs = []*fsmv1.QueueJob{{RunVersion: versionBytes(version), OwnerNode: "self", Heartbeat: time.Now().UnixMilli(), Admission: id}}
	}
}

// queueMetrics is the three admission metrics of the deploys queue.
type queueMetrics struct{ unadmitted, lost, refused int64 }

func (h *nodeHarness) queueMetrics() queueMetrics {
	h.t.Helper()
	metrics := collect(h.t, h.reader)
	got := queueMetrics{
		lost:    counterValue(h.t, metrics, "fsm.queue.admissions.lost", attrQueue, "deploys"),
		refused: counterValue(h.t, metrics, "fsm.queue.readmissions.refused", attrQueue, "deploys"),
	}
	if gauge, ok := metrics["fsm.queue.unadmitted"].Data.(metricdata.Gauge[int64]); ok {
		for _, dp := range gauge.DataPoints {
			if hasAttr(dp.Attributes, attrQueue, "deploys") {
				got.unadmitted = dp.Value
			}
		}
	}
	return got
}

// TestLateRosterWriteLeavesTheSuccessor holds a release, a claim's compensation, a heartbeat and a
// shutdown at their roster write while the entry is replaced by another admission of the same run under the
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
		{name: "heartbeat", do: func(h *nodeHarness, successor func(ulid.ULID)) ulid.ULID {
			run := h.admitted("late")
			h.next(putRoster, after(func() { successor(run.StartVersion) }))
			h.self.heartbeatQueues(ctx)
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
				h.rewriteRoster(replaceEntry(version, next))
				written = h.roster()
			})
			jobs := h.roster()
			if len(written) != 1 || len(jobs) != 1 || string(jobs[0].GetAdmission()) != string(next) || jobs[0].GetHeartbeat() != written[0].GetHeartbeat() {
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
		// The run is not admitted again in the heartbeat that finds its entry missing.
		{name: "a re-admission", do: func(h *nodeHarness, late *func() int) {
			run := h.admitted("late")
			h.rewriteRoster(evict)
			h.nth(putRoster, 2, keeps(late))
			h.self.heartbeatQueues(ctx)
			h.next(getRun(run), answers(unanswered, ""))
			h.self.heartbeatQueues(ctx)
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

// TestHeartbeatKeepsAdmission verifies a heartbeat goes by the admission's identity and not by the
// time it last wrote: one whose answer was lost costs the next nothing, and an entry this node was
// late to renew is still its own while nobody has reclaimed it.
func TestHeartbeatKeepsAdmission(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for name, disturb := range map[string]func(*nodeHarness){
		"its answer lost": func(h *nodeHarness) {
			h.next(putRoster, losesAnswer(unanswered))
			h.self.heartbeatQueues(ctx)
		},
		"late": func(h *nodeHarness) { h.rewriteRoster(func(q *fsmv1.QueueFile) { q.Jobs[0].Heartbeat = 1 }) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := h.admitted("kept")
			id := h.self.admissionOf(acquisitionFor(run))
			disturb(h)
			before := h.roster()[0].GetHeartbeat()
			time.Sleep(2 * time.Millisecond)
			if sent := h.sentBy(func() { h.self.heartbeatQueues(ctx) }); !slices.Equal(sent, []string{getRoster, putRoster}) {
				t.Errorf("the heartbeat sent %q", sent)
			}
			jobs := h.roster()
			if len(jobs) != 1 || string(jobs[0].GetAdmission()) != string(id) || jobs[0].GetHeartbeat() <= before {
				t.Errorf("the roster is %v, want the admission renewed", jobs)
			}
			if got := h.queueMetrics(); got != (queueMetrics{}) {
				t.Errorf("counted %+v", got)
			}
		})
	}
}

// TestLostAdmissionIsAskedForAgain verifies an executing run whose entry is gone goes on, over
// capacity while its queue is full and admitted anew once there is room, and that each is counted.
func TestLostAdmissionIsAskedForAgain(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	h := newNodeHarness(t)
	run := h.admitted("evicted")
	first := h.self.admissionOf(acquisitionFor(run))
	h.rewriteRoster(fill)

	for tick := range 2 {
		h.self.heartbeatQueues(ctx)
		if jobs := h.roster(); len(jobs) != 1 || findJob(&fsmv1.QueueFile{Jobs: jobs}, run.StartVersion) != nil {
			t.Fatalf("the roster of one is %v", jobs)
		}
		if got, want := h.queueMetrics(), (queueMetrics{unadmitted: 1, lost: 1, refused: int64(tick + 1)}); got != want {
			t.Errorf("tick %d: counted %+v, want %+v", tick, got, want)
		}
		if slot(h.self, run.StartVersion) != leaseExecuting {
			t.Fatal("the run was stopped for its admission")
		}
	}

	h.rewriteRoster(evict)
	sent := h.sentBy(func() { h.self.heartbeatQueues(ctx) })
	if want := []string{getRoster, getRoster, getRun(run), putRoster, getSelf}; !slices.Equal(sent, want) {
		t.Errorf("admitting the run again sent %q, want %q", sent, want)
	}
	id := h.self.admissionOf(acquisitionFor(run))
	if jobs := h.roster(); len(jobs) != 1 || string(jobs[0].GetAdmission()) != string(id) || string(id) == string(first) {
		t.Errorf("the roster is %v, want a new admission of the run", jobs)
	}
	if got, want := h.queueMetrics(), (queueMetrics{lost: 1, refused: 2}); got != want {
		t.Errorf("counted %+v, want %+v", got, want)
	}
}

// TestUnadmittedGaugeEnds verifies the gauge does not keep the last count of a queue this node has
// no run of any more.
func TestUnadmittedGaugeEnds(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	h := newNodeHarness(t)
	run := h.admitted("evicted")
	h.rewriteRoster(fill)
	h.self.heartbeatQueues(ctx)
	if got := h.queueMetrics().unadmitted; got != 1 {
		t.Fatalf("the gauge says %d, want 1", got)
	}
	if err := appendFinished(h.self, run); err != nil {
		t.Fatal(err)
	}
	h.self.heartbeatQueues(ctx)
	if got := h.queueMetrics().unadmitted; got != 0 {
		t.Errorf("the gauge says %d with no run left", got)
	}
}

// TestLostRosterIsLostAdmissions verifies a node that cannot seed a roster does not take its
// absence for an admission.
func TestLostRosterIsLostAdmissions(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := h.admitted("orphaned")
	delete(h.self.queues, "deploys")
	h.remove("fsm/queues/deploys")
	h.self.heartbeatQueues(context.Background())
	if h.self.admissionOf(acquisitionFor(run)) != nil || h.queueMetrics().unadmitted != 1 {
		t.Errorf("the run counts as admitted: %+v", h.queueMetrics())
	}
}

// TestReadmissionMeetsFinish crosses a re-admission with the run's FINISH in each order there is,
// its goroutine returning at once or only after the re-admission is over. Once both are done the
// finished run has no slot.
func TestReadmissionMeetsFinish(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		// cross arranges for finish to run during the heartbeat that admits the run again.
		cross func(h *nodeHarness, run Run, finish func())
	}{
		// The heartbeat reads and writes the roster once to renew, and the re-admission does again.
		{name: "finished before the roster is read", cross: func(h *nodeHarness, _ Run, finish func()) {
			h.nth(getRoster, 2, after(finish))
		}},
		{name: "finished before the manifest is read", cross: func(h *nodeHarness, run Run, finish func()) {
			h.next(getRun(run), after(finish))
		}},
		{name: "finished once the entry is on the roster", cross: func(h *nodeHarness, _ Run, finish func()) {
			h.nth(putRoster, 2, func(req *http.Request, send sender) (*http.Response, error) {
				resp, err := send(req)
				finish()
				return resp, err
			})
		}},
		// FINISH finds no entry, and writes the roster so that the write is refused.
		{name: "finished between the read and the write", cross: func(h *nodeHarness, _ Run, finish func()) {
			h.nth(putRoster, 2, after(finish))
		}},
		{name: "finished between the read and an unanswered write", cross: func(h *nodeHarness, _ Run, finish func()) {
			h.nth(putRoster, 2, func(req *http.Request, send sender) (*http.Response, error) {
				finish()
				return losesAnswer(unanswered)(req, send)
			})
		}},
	} {
		for _, returned := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/returned=%t", tc.name, returned), func(t *testing.T) {
				t.Parallel()
				h := newNodeHarness(t)
				run := h.admitted("finishing")
				h.rewriteRoster(evict)
				finished := false
				tc.cross(h, run, func() {
					finished = true
					if err := appendFinished(h.self, run); err != nil {
						t.Errorf("FINISH: %v", err)
					}
					if returned {
						h.self.endExecution(run.token)
					}
				})
				h.self.heartbeatQueues(ctx)
				if !finished {
					t.Fatal("the run never finished")
				}
				if !returned {
					h.self.endExecution(run.token)
				}
				if jobs := h.roster(); len(jobs) != 0 {
					t.Errorf("the finished run keeps a slot: %v", jobs)
				}
			})
		}
	}
}

// TestReadmissionMeetsLostLease loses the node's registration while a run it is executing is being
// admitted again. The run may still be executing, so the entry stands until its goroutine returns,
// and goes then: neither is another run let in beside it, nor the slot left to go stale.
func TestReadmissionMeetsLostLease(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		cross func(lose func()) func(*http.Request, sender) (*http.Response, error)
	}{
		{name: "before the write lands", cross: after},
		{name: "once it has landed", cross: func(lose func()) func(*http.Request, sender) (*http.Response, error) {
			return func(req *http.Request, send sender) (*http.Response, error) {
				resp, err := send(req)
				lose()
				return resp, err
			}
		}},
		{name: "its answer lost as well", cross: func(lose func()) func(*http.Request, sender) (*http.Response, error) {
			return func(req *http.Request, send sender) (*http.Response, error) {
				lose()
				return losesAnswer(unanswered)(req, send)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := h.admitted("lost")
			h.rewriteRoster(evict)
			h.nth(putRoster, 2, tc.cross(func() { loseRegistration(h.self) }))

			h.self.heartbeatQueues(context.Background())
			if got := slot(h.self, run.StartVersion); got != leaseUnwinding {
				t.Fatalf("the slot is %v, want it unwinding", got)
			}
			if jobs := h.roster(); len(jobs) != 1 {
				t.Errorf("the roster has %v while the run may still be executing, want its entry", jobs)
			}
			h.self.endExecution(run.token)
			if jobs := h.roster(); len(jobs) != 0 {
				t.Errorf("the run's goroutine returned, and it keeps a slot: %v", jobs)
			}
		})
	}
}

// TestReadmissionAfterAFailedRemoval has a run's goroutine fail to give back the entry a
// re-admission has just added: the re-admission, which knows by then that nobody holds it, does.
func TestReadmissionAfterAFailedRemoval(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := h.admitted("lost")
	h.rewriteRoster(evict)
	h.nth(putRoster, 2, func(req *http.Request, send sender) (*http.Response, error) {
		resp, err := send(req)
		loseRegistration(h.self)
		h.next(getRoster, answers(unanswered, ""))
		h.self.endExecution(run.token)
		if jobs := h.roster(); len(jobs) != 1 {
			t.Errorf("the roster is %v, want the entry whose removal failed", jobs)
		}
		return resp, err
	})
	h.self.heartbeatQueues(context.Background())
	if jobs := h.roster(); len(jobs) != 0 {
		t.Errorf("a run nobody holds keeps a slot: %v", jobs)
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

// TestStaleHolderLeavesTheRoster verifies a node whose run was taken, and admitted elsewhere, does
// not take the entry back.
func TestStaleHolderLeavesTheRoster(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := h.admitted("taken")
	declareDead(t, h.self)
	h.rewriteRoster(evict)
	entry := scanOne(t, h.peer)
	taker := h.queueStore("taker", time.Minute, map[string]int{"deploys": 4})
	if _, won := taker.claimEntry(context.Background(), deployKey, entry, verdicts{}); !won {
		t.Fatal("the taker did not claim the run")
	}
	before := h.roster()

	// It has yet to renew, so it still counts the run as its own.
	if !owns(h.self, run.StartVersion) {
		t.Fatal("the first holder already knows")
	}
	h.self.heartbeatQueues(context.Background())
	after := h.roster()
	if len(after) != 1 || string(after[0].GetAdmission()) != string(before[0].GetAdmission()) || after[0].GetHeartbeat() != before[0].GetHeartbeat() {
		t.Errorf("the roster went from %v to %v", before, after)
	}
}

// TestReadmissionAsksTheManifest verifies a run is admitted again only on a manifest that names
// this node's lease on it: not one a successor has taken, nor one storage did not give.
func TestReadmissionAsksTheManifest(t *testing.T) {
	t.Parallel()
	for name, disturb := range map[string]func(*nodeHarness, Run){
		"taken": func(h *nodeHarness, run Run) { h.ownedBy(run.StartVersion, nodeOwner(h.peer)) },
		// By a FINISH of this node's own, whose answer it does not have yet.
		"finished": func(h *nodeHarness, run Run) {
			h.rewriteRun(run.StartVersion, func(m *fsmv1.RunManifest) { m.Status = fsmv1.RunState_RUN_STATE_COMPLETE })
		},
		"unreadable": func(h *nodeHarness, run Run) { h.spoil("fsm/runs/" + run.StartVersion.String()) },
		"unanswered": func(h *nodeHarness, run Run) { h.next(getRun(run), answers(unanswered, "")) },
		"invalid": func(h *nodeHarness, run Run) {
			h.rewriteRun(run.StartVersion, func(m *fsmv1.RunManifest) { m.Generation++ })
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := h.admitted("doubtful")
			h.rewriteRoster(evict)
			disturb(h, run)
			sent := h.sentBy(func() { h.self.heartbeatQueues(context.Background()) })
			// The one write is the renewal's, which found the entry gone.
			want := []string{getRoster, putRoster, getRoster, getRun(run)}
			if name == "taken" {
				// Whoever took the run has fenced this node, if the protocol was kept.
				want = append(want, getSelf)
			}
			if !slices.Equal(sent, want) || len(h.roster()) != 0 {
				t.Errorf("the run was admitted again: %q, %v", sent, h.roster())
			}
			if counted := h.violations(violationOwnership) == 1; counted != (name == "invalid") {
				t.Errorf("violation counted=%v", counted)
			}
		})
	}
}

// TestReadmissionMeetsATakeover has a peer fence this node and take the run while the node, which has
// yet to learn of it, admits it again: at each request the re-admission sends, and whether or not the
// peer has finished the run by the next. No entry of this node's comes back.
func TestReadmissionMeetsATakeover(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, at := range []string{"roster read", "manifest read", "roster write"} {
		for _, finished := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/finished=%t", at, finished), func(t *testing.T) {
				t.Parallel()
				h := newNodeHarness(t)
				run := h.admitted("taken")
				h.rewriteRoster(evict)
				taker := h.queueStore("taker", time.Minute, map[string]int{"deploys": 4})
				taken := false
				take := after(func() {
					taken = true
					declareDead(t, h.self)
					claimed, err := taker.claimRuns(ctx, []fsmKey{deployKey})
					if err != nil || len(claimed) != 1 {
						t.Errorf("the taker claimed %v (err=%v)", claimed, err)
						return
					}
					if finished {
						other := run
						other.token = claimed[0].resource.token
						finishRun(t, taker, other)
					}
				})
				switch at {
				case "roster read":
					h.nth(getRoster, 2, take)
				case "manifest read":
					h.next(getRun(run), take)
				case "roster write":
					h.nth(putRoster, 2, take)
				}
				h.self.heartbeatQueues(ctx)
				if !taken {
					t.Fatal("the run was not taken")
				}
				jobs := h.roster()
				if finished && len(jobs) != 0 {
					t.Errorf("the finished run has a slot: %v", jobs)
				}
				if !finished && (len(jobs) != 1 || jobs[0].GetOwnerNode() != "taker") {
					t.Errorf("the roster is %v, want the taker's entry alone", jobs)
				}
			})
		}
	}
}

// takeUnseen are the two ways a run is taken with no change to the roster, each between a
// re-admission's read of the manifest and its write: nothing refuses that write. settle ends the run
// afterwards.
var takeUnseen = map[string]func(h *nodeHarness, run Run) (take, settle func()){
	// A cancel settles a run that has not started, and takes no slot for it.
	"canceled": func(h *nodeHarness, run Run) (take, settle func()) {
		take = func() {
			declareDead(h.t, h.self)
			if err := h.peer.cancelPending(context.Background(), run.StartVersion, errors.New("stop")); err != nil {
				h.t.Errorf("the cancel: %v", err)
			}
		}
		return take, func() {}
	},
	// A peer admitted before the re-admission read the roster, and slow to claim, whose entry that
	// reclaims as stale. Its FINISH writes the roster, and would have the write refused if it came first.
	"claimed": func(h *nodeHarness, run Run) (take, settle func()) {
		ctx := context.Background()
		mustAdmit(h.t, h.peer, "deploys", run.StartVersion, true)
		token := tokenOf(h.peer, run.StartVersion)
		h.rewriteRoster(func(q *fsmv1.QueueFile) { q.Jobs[0].Heartbeat = 1 })
		take = func() {
			declareDead(h.t, h.self)
			if _, err := h.peer.claimReserved(ctx, token, "deploys", anyStatus, verdicts{}); err != nil {
				h.t.Errorf("the claim: %v", err)
			}
		}
		return take, func() {
			taken := run
			taken.token = token
			finishRun(h.t, h.peer, taken)
		}
	},
}

// TestReadmissionGivesBackWhatAPeerTook verifies the entry of a run taken like that is given back in the
// same heartbeat, its write's answer lost or not.
func TestReadmissionGivesBackWhatAPeerTook(t *testing.T) {
	t.Parallel()
	for name, prepare := range takeUnseen {
		for _, answered := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/answered=%t", name, answered), func(t *testing.T) {
				t.Parallel()
				h := newNodeHarness(t)
				run := h.admitted("taken")
				h.rewriteRoster(evict)
				take, settle := prepare(h, run)
				landed := false
				h.nth(putRoster, 2, func(req *http.Request, send sender) (*http.Response, error) {
					take()
					resp, err := send(req)
					landed = len(h.roster()) == 1
					if !answered {
						return reply(req, unanswered, ""), nil
					}
					return resp, err
				})
				h.self.heartbeatQueues(context.Background())
				settle()
				if !landed {
					t.Fatal("the write was refused, and this test is of one that is not")
				}
				if !manifestTerminal(mustManifest(t, h.peer, run.StartVersion)) {
					t.Fatal("the run was not settled")
				}
				if jobs := h.roster(); len(jobs) != 0 {
					t.Errorf("a finished run has a slot: %v", jobs)
				}
				if h.self.holds(run.token) {
					t.Error("the node found it was fenced, and holds the run")
				}
			})
		}
	}
}

// TestReadmissionOfASupersededNode verifies the check knows a node registered again under a later
// epoch, fenced or not, for one whose runs peers may take.
func TestReadmissionOfASupersededNode(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	h.admitted("held")
	h.rewriteRoster(evict)
	h.next(getSelf, after(func() {
		h.rewriteNode("self", func(live *fsmv1.NodeLiveness) { live.Epoch++ })
	}))
	h.self.heartbeatQueues(context.Background())
	if jobs := h.roster(); len(jobs) != 0 {
		t.Errorf("the roster is %v, want the entry given back", jobs)
	}
}

// TestWrongEntryIsBounded verifies what becomes of an entry the check does not give back, because the
// node's record could not be read or was fenced only afterwards: it goes once this node has learned
// that its lease is lost and the run has returned, or, if the node dies first, once stale.
func TestWrongEntryIsBounded(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for name, prepare := range takeUnseen {
		for _, checked := range []bool{false, true} {
			for _, dies := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/checked=%t/dies=%t", name, checked, dies), func(t *testing.T) {
					t.Parallel()
					h := newNodeHarness(t)
					run := h.admitted("taken")
					h.rewriteRoster(func(q *fsmv1.QueueFile) { q.Jobs, q.Capacity = nil, 1 })
					take, settle := prepare(h, run)
					if checked {
						h.self.heartbeatQueues(ctx)
						take()
					} else {
						h.nth(putRoster, 2, after(func() {
							take()
							h.next(getSelf, answers(unanswered, ""))
						}))
						h.self.heartbeatQueues(ctx)
					}
					settle()
					if !manifestTerminal(mustManifest(t, h.peer, run.StartVersion)) {
						t.Fatal("the run was not settled")
					}
					if jobs := h.roster(); len(jobs) != 1 {
						t.Fatalf("the roster is %v, and this test expects the entry it bounds", jobs)
					}

					if !dies {
						h.self.maintain(ctx)
						h.self.endExecution(run.token)
						if jobs := h.roster(); len(jobs) != 0 {
							t.Errorf("the node knows its lease is lost, and the roster is %v", jobs)
						}
						return
					}
					h.rewriteRoster(func(q *fsmv1.QueueFile) { q.Jobs[0].Heartbeat = 1 })
					startQueuedRun(t, h.peer, "waiting", "deploys")
					taker := h.queueStore("taker", time.Minute, map[string]int{"deploys": 1})
					if claimed, err := taker.claimRuns(ctx, []fsmKey{deployKey}); err != nil || len(claimed) != 1 {
						t.Errorf("claimed %v (err=%v) beside a stale entry, want the waiting run", claimed, err)
					}
				})
			}
		}
	}
}

// TestRosterReadIsNotLostWithTheWrite verifies what a heartbeat read on the roster is reported when
// the write that follows is not answered, once, and that the identity stays to be settled.
func TestRosterReadIsNotLostWithTheWrite(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("an admission gone", func(t *testing.T) {
		t.Parallel()
		h := newNodeHarness(t)
		run := h.admitted("evicted")
		h.rewriteRoster(fill)
		for tick := 1; tick <= 2; tick++ {
			h.next(putRoster, answers(unanswered, ""))
			h.self.heartbeatQueues(ctx)
			if got, want := h.queueMetrics(), (queueMetrics{unadmitted: 1, lost: 1}); got != want {
				t.Errorf("tick %d: counted %+v, want %+v", tick, got, want)
			}
			if h.self.admissionOf(acquisitionFor(run)) == nil {
				t.Errorf("tick %d: the identity is forgotten with no write to refuse a late one", tick)
			}
		}
		h.self.heartbeatQueues(ctx)
		if got, want := h.queueMetrics(), (queueMetrics{unadmitted: 1, lost: 1, refused: 1}); got != want {
			t.Errorf("counted %+v once storage answers, want %+v", got, want)
		}
		if h.self.admissionOf(acquisitionFor(run)) != nil {
			t.Error("the identity is still recorded once a write has settled it")
		}
	})

	t.Run("an admission there", func(t *testing.T) {
		t.Parallel()
		h := newNodeHarness(t)
		h.admitted("evicted")
		h.rewriteRoster(evict)
		h.nth(putRoster, 2, losesAnswer(unanswered))
		h.self.heartbeatQueues(ctx)
		h.next(putRoster, answers(unanswered, ""))
		h.self.heartbeatQueues(ctx)
		if got, want := h.queueMetrics(), (queueMetrics{lost: 1}); got != want {
			t.Errorf("counted %+v, want %+v", got, want)
		}
	})

	t.Run("a queue full", func(t *testing.T) {
		t.Parallel()
		h := newNodeHarness(t)
		h.admitted("evicted")
		h.rewriteRoster(func(q *fsmv1.QueueFile) {
			fill(q)
			q.Capacity = 0
		})
		// The entry goes stale between the renewal and the re-admission, whose reclaim then fails.
		h.nth(getRoster, 2, after(func() {
			h.rewriteRoster(func(q *fsmv1.QueueFile) { q.Jobs[0].Heartbeat = 1 })
			h.next(putRoster, answers(unanswered, ""))
		}))
		h.self.heartbeatQueues(ctx)
		if got, want := h.queueMetrics(), (queueMetrics{unadmitted: 1, lost: 1, refused: 1}); got != want {
			t.Errorf("counted %+v, want %+v", got, want)
		}
	})

	t.Run("the depth", func(t *testing.T) {
		t.Parallel()
		h := newNodeHarness(t)
		h.admitted("held")
		h.rewriteRoster(func(q *fsmv1.QueueFile) {
			q.Jobs = append(q.Jobs, &fsmv1.QueueJob{RunVersion: versionBytes(ulid.Make()), Heartbeat: time.Now().UnixMilli()})
		})
		h.next(putRoster, answers(unanswered, ""))
		h.self.heartbeatQueues(ctx)
		gauge, ok := collect(t, h.reader)["fsm.queue.depth"].Data.(metricdata.Gauge[int64])
		if !ok || len(gauge.DataPoints) != 1 || gauge.DataPoints[0].Value != 2 {
			t.Errorf("the depth is %+v, want the 2 entries read", gauge.DataPoints)
		}
	})
}

// TestReadmissionStopsWithTheLease verifies no entry is sent for a lease lost since the roster was
// read: whoever ended it found no identity to give back.
func TestReadmissionStopsWithTheLease(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := h.admitted("lost")
	h.rewriteRoster(evict)
	h.next(getRun(run), after(func() { loseRegistration(h.self) }))
	sent := h.sentBy(func() { h.self.heartbeatQueues(context.Background()) })
	if want := []string{getRoster, putRoster, getRoster, getRun(run)}; !slices.Equal(sent, want) {
		t.Errorf("sent %q, want %q", sent, want)
	}
}

// TestUnconfirmedAdmissionIsNone verifies a run counts as admitted once its entry has been seen, not
// when one was asked for: until then it executes beyond the queue's capacity as far as anyone knows.
// The admission it lost is counted once however often it fails to get another.
func TestUnconfirmedAdmissionIsNone(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		request string
		fault   func(*http.Request, sender) (*http.Response, error)
		landed  bool
	}{
		{name: "the roster is not read", request: getRoster, fault: answers(unanswered, "")},
		{name: "the write does not land", request: putRoster, fault: answers(unanswered, "")},
		{name: "the write lands unanswered", request: putRoster, fault: losesAnswer(unanswered), landed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := h.admitted("evicted")
			h.rewriteRoster(evict)
			unadmitted := queueMetrics{unadmitted: 1, lost: 1}
			for tick := 1; tick <= 2; tick++ {
				h.nth(tc.request, 2, tc.fault)
				h.self.heartbeatQueues(ctx)
				if got := h.queueMetrics(); got != unadmitted {
					t.Fatalf("tick %d: counted %+v, want %+v", tick, got, unadmitted)
				}
				if recorded := h.self.admissionOf(acquisitionFor(run)) != nil; recorded != (tc.request == putRoster) {
					t.Errorf("an identity is recorded: %t, for a failed %s", recorded, tc.request)
				}
				if tc.landed {
					break
				}
			}

			h.self.heartbeatQueues(ctx)
			if got, want := h.queueMetrics(), (queueMetrics{lost: 1}); got != want || len(h.roster()) != 1 {
				t.Errorf("counted %+v over %v, want %+v and the run's entry", got, h.roster(), want)
			}
		})
	}
}

// TestRefusedReadmissionLeavesNoIdentity verifies a re-admission whose write lost the last slot to
// another run has nothing to look for at the next heartbeat, and asks again there.
func TestRefusedReadmissionLeavesNoIdentity(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	h := newNodeHarness(t)
	run := h.admitted("evicted")
	h.rewriteRoster(evict)
	h.nth(putRoster, 2, after(func() { h.rewriteRoster(fill) }))
	h.self.heartbeatQueues(ctx)
	if h.self.admissionOf(acquisitionFor(run)) != nil {
		t.Error("the refused admission is still recorded")
	}
	sent := h.sentBy(func() { h.self.heartbeatQueues(ctx) })
	if want := []string{getRoster, getRoster}; !slices.Equal(sent, want) {
		t.Errorf("the next heartbeat sent %q, want %q", sent, want)
	}
	if got, want := h.queueMetrics(), (queueMetrics{unadmitted: 1, lost: 1, refused: 2}); got != want {
		t.Errorf("counted %+v, want %+v", got, want)
	}
}

// TestReclaimSparesOnlyTheHeldAdmission verifies a stale entry of a run this node holds is spared if
// it is the one the lease was admitted by, and not for naming the run.
func TestReclaimSparesOnlyTheHeldAdmission(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := h.admitted("held")
	q := &fsmv1.QueueFile{Jobs: []*fsmv1.QueueJob{
		{RunVersion: versionBytes(run.StartVersion), Admission: h.self.admissionOf(acquisitionFor(run)), Heartbeat: 1},
		{RunVersion: versionBytes(run.StartVersion), Admission: versionBytes(ulid.Make()), Heartbeat: 1},
		{RunVersion: versionBytes(run.StartVersion), Heartbeat: 1},
		{RunVersion: []byte("no version"), Heartbeat: 1},
	}}
	if !h.self.reclaimStaleJobs(q) || len(q.GetJobs()) != 1 || findAdmission(q, h.self.admissionOf(acquisitionFor(run))) == nil {
		t.Errorf("kept %v, want the held admission alone", q.GetJobs())
	}

	h.self.dropAdmission(acquisitionFor(run), h.self.admissionOf(acquisitionFor(run)))
	unnamed := &fsmv1.QueueFile{Jobs: []*fsmv1.QueueJob{{RunVersion: versionBytes(run.StartVersion), Heartbeat: 1}}}
	if !h.self.reclaimStaleJobs(unnamed) {
		t.Error("an entry with no identity was spared for a run with no admission")
	}
}

// TestLostLeaseLeavesItsQueue verifies a run whose lease this node lost keeps its queue slot until
// the run's goroutine has returned, and not longer: the node claims it again at once.
func TestLostLeaseLeavesItsQueue(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	t.Run("executing", func(t *testing.T) {
		t.Parallel()
		h := newNodeHarness(t)
		run := h.admitted("lost")
		loseNode(t, h.self)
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
		h.self.heartbeatQueues(ctx)
	})
}

// TestClaimSparesHeldAdmissions verifies a claim that finds this node's own entries late, as one
// late in a long pass does, does not reclaim them for the run it is claiming.
func TestClaimSparesHeldAdmissions(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := h.admitted("held")
	h.rewriteRoster(func(q *fsmv1.QueueFile) { q.Capacity, q.Jobs[0].Heartbeat = 1, 1 })
	startQueuedRun(t, h.peer, "waiting", "deploys")
	if claimed := h.claim(); len(claimed) != 0 {
		t.Errorf("claimed %v over the queue's capacity", claimed)
	}
	if jobs := h.roster(); len(jobs) != 1 || string(jobs[0].GetAdmission()) != string(h.self.admissionOf(acquisitionFor(run))) {
		t.Errorf("the roster is %v, want the held run's entry", jobs)
	}
}

// TestFullQueueIsAskedOnce verifies a queue that refused one run is not asked about the others.
func TestFullQueueIsAskedOnce(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	h.admitted("evicted-1")
	h.admitted("evicted-2")
	h.rewriteRoster(fill)
	sent := h.sentBy(func() { h.self.heartbeatQueues(context.Background()) })
	if want := []string{getRoster, putRoster, getRoster}; !slices.Equal(sent, want) {
		t.Errorf("the heartbeat sent %q, want one renewal and one run asked about", sent)
	}
	if got, want := h.queueMetrics(), (queueMetrics{unadmitted: 2, lost: 2, refused: 1}); got != want {
		t.Errorf("counted %+v, want %+v", got, want)
	}
}

// TestReadmissionWaitsForRenewals verifies every queue is renewed before a run of any is admitted
// again.
func TestReadmissionWaitsForRenewals(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := newNodeHarness(t)
	s.self.queues = map[string]int{"deploys": 4, "builds": 1}
	run := s.admitted("evicted")
	other := startQueuedRun(t, s.peer, "other", "builds")
	s.claim()
	s.rewriteRoster(evict)
	if tokenOf(s.self, other.StartVersion) == nil {
		t.Fatal("the other queue's run was not claimed")
	}
	const getBuilds, putBuilds = "GET fsm/queues/builds", "PUT fsm/queues/builds"
	// Map order decides which queue is first, so a few ticks see both.
	for range 12 {
		s.rewriteRoster(evict)
		sent := s.sentBy(func() { s.self.heartbeatQueues(ctx) })
		read, renewed := slices.Index(sent, getRun(run)), slices.Index(sent, putBuilds)
		if read < 0 || renewed < 0 || read < renewed || !slices.Contains(sent, getBuilds) {
			t.Fatalf("the heartbeat sent %q, want builds renewed before the run is read", sent)
		}
	}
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
// failure of storage: no admission is taken for lost on it and nothing is written.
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
			run := h.admitted("kept")
			id := h.self.admissionOf(acquisitionFor(run))
			h.next(getRoster, answer)
			sent := h.sentBy(func() { h.self.heartbeatQueues(context.Background()) })
			if !slices.Equal(sent, []string{getRoster}) {
				t.Errorf("the heartbeat sent %q", sent)
			}
			if string(h.self.admissionOf(acquisitionFor(run))) != string(id) || h.queueMetrics() != (queueMetrics{}) {
				t.Errorf("the admission was taken for lost: %+v", h.queueMetrics())
			}
		})
	}
}
