package fsm

import (
	"context"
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

// replace puts another admission of the same run, by the same node, in the place of the one there.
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

// TestLateRosterWriteLeavesTheSuccessor holds a release, a claim's compensation and a heartbeat at
// their roster write while the entry is replaced by another admission of the same run under the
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
	h.rewriteRoster(func(q *fsmv1.QueueFile) {
		replaceEntry(ulid.Make(), versionBytes(ulid.Make()))(q)
		q.Capacity = 1
	})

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
	if want := []string{getRoster, getRun(run), getRoster, putRoster}; !slices.Equal(sent, want) {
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
	h.rewriteRoster(func(q *fsmv1.QueueFile) { evict(q); q.Capacity = 0 })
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

// TestReadmissionMeetsFinish crosses a re-admission with the run's FINISH in each order there is.
// The finished run never keeps a slot.
func TestReadmissionMeetsFinish(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		// cross arranges for finish to run during the heartbeat that admits the run again.
		cross func(h *nodeHarness, run Run, finish func())
	}{
		// The heartbeat reads the roster once to renew, and the re-admission reads it again.
		{name: "finished before the roster is read", cross: func(h *nodeHarness, _ Run, finish func()) {
			h.nth(getRoster, 2, after(finish))
		}},
		{name: "finished before the manifest is read", cross: func(h *nodeHarness, run Run, finish func()) {
			h.next(getRun(run), after(finish))
		}},
		{name: "finished once the entry is on the roster", cross: func(h *nodeHarness, _ Run, finish func()) {
			h.next(putRoster, func(req *http.Request, send sender) (*http.Response, error) {
				resp, err := send(req)
				finish()
				return resp, err
			})
		}},
		// FINISH finds no entry and writes nothing, so the write lands on the roster it read.
		{name: "finished between the read and the write", cross: func(h *nodeHarness, _ Run, finish func()) {
			h.next(putRoster, after(finish))
		}},
		{name: "finished between the read and an unanswered write", cross: func(h *nodeHarness, _ Run, finish func()) {
			h.next(putRoster, func(req *http.Request, send sender) (*http.Response, error) {
				finish()
				return losesAnswer(unanswered)(req, send)
			})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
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
			})
			h.self.heartbeatQueues(ctx)
			if !finished {
				t.Fatal("the run never finished")
			}
			if jobs := h.roster(); len(jobs) != 0 {
				t.Errorf("the finished run keeps a slot: %v", jobs)
			}
		})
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
		"taken":      func(h *nodeHarness, run Run) { h.ownedBy(run.StartVersion, nodeOwner(h.peer)) },
		"unreadable": func(h *nodeHarness, run Run) { h.spoil("fsm/runs/" + run.StartVersion.String()) },
		"unanswered": func(h *nodeHarness, run Run) { h.next(getRun(run), answers(unanswered, "")) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := h.admitted("doubtful")
			h.rewriteRoster(evict)
			disturb(h, run)
			sent := h.sentBy(func() { h.self.heartbeatQueues(context.Background()) })
			if slices.Contains(sent, putRoster) || len(h.roster()) != 0 {
				t.Errorf("the run was admitted again: %q, %v", sent, h.roster())
			}
		})
	}
}
