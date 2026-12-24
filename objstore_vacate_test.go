package fsm

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
)

// A queue entry stands for as long as its owner's registration does, and that long only: these tests
// are of who may take one off its roster, and when. Expiries are written to the records, so that none
// of them waits for a clock; the drain time of every entry is defaultDrainTimeout.

const (
	draining = -defaultDrainTimeout / 2                    // an expiry whose entries' drain time is not over
	drained  = -defaultDrainTimeout - 100*time.Millisecond // and one whose is
)

// queued opens a store of node id that holds one executing run of the deploys queue, named after it.
func (h *nodeHarness) queued(id string) (*objectStore, Run) {
	h.t.Helper()
	s := h.queueStore(id, time.Minute, map[string]int{"deploys": 4})
	driveRenewal(s)
	run := startQueuedRun(h.t, s, id+"'s", "deploys")
	claimed, err := s.claimRuns(context.Background(), []fsmKey{deployKey})
	if err != nil || len(claimed) != 1 {
		h.t.Fatalf("%s claimed %v (err=%v), want its run", id, claimed, err)
	}
	run.token = claimed[0].resource.token
	if !s.beginExecution(run.token) {
		h.t.Fatalf("%s did not begin its run", id)
	}
	return s, run
}

func (h *nodeHarness) capacity(n int32) {
	h.t.Helper()
	h.rewriteRoster(func(q *fsmv1.QueueFile) { q.Capacity = n })
}

// entries is the nodes on the roster, in order of name.
func (h *nodeHarness) entries() []string {
	h.t.Helper()
	var nodes []string
	for _, job := range h.roster() {
		nodes = append(nodes, job.GetOwnerNode())
	}
	slices.Sort(nodes)
	return nodes
}

func (h *nodeHarness) wantEntries(when string, want ...string) {
	h.t.Helper()
	if got := h.entries(); !slices.Equal(got, want) {
		h.t.Errorf("%s the roster has entries of %q, want %q", when, got, want)
	}
}

// expires sets the expiry of node id's record to by from now, a past one being negative.
func (h *nodeHarness) expires(id string, by time.Duration) {
	h.t.Helper()
	h.rewriteNode(id, func(live *fsmv1.NodeLiveness) { live.Expiry = time.Now().Add(by).UnixMilli() })
}

// aboutQueues is what of sent concerns a roster or a node's record.
func aboutQueues(sent []string) []string {
	return slices.DeleteFunc(slices.Clone(sent), func(name string) bool {
		return !strings.Contains(name, "/queues/") && !strings.Contains(name, "/nodes/")
	})
}

func TestVacated(t *testing.T) {
	t.Parallel()
	const expiry, drain = 1_000_000, 10_000
	for name, tc := range map[string]struct {
		death *fsmv1.NodeLiveness
		now   int64
		want  bool
	}{
		"no verdict":                      {now: expiry * 2},
		"an earlier epoch":                {death: &fsmv1.NodeLiveness{Epoch: 6, Expiry: expiry, Fenced: true}, now: expiry * 2},
		"not fenced":                      {death: &fsmv1.NodeLiveness{Epoch: 7, Expiry: expiry}, now: expiry * 2},
		"fenced, before the expiry":       {death: &fsmv1.NodeLiveness{Epoch: 7, Expiry: expiry, Fenced: true}, now: expiry - 1},
		"fenced, at the drain time's end": {death: &fsmv1.NodeLiveness{Epoch: 7, Expiry: expiry, Fenced: true}, now: expiry + drain},
		"fenced, past it":                 {death: &fsmv1.NodeLiveness{Epoch: 7, Expiry: expiry, Fenced: true}, now: expiry + drain + 1, want: true},
		"closed":                          {death: &fsmv1.NodeLiveness{Epoch: 7, Fenced: true}, now: expiry, want: true},
		"a later epoch":                   {death: &fsmv1.NodeLiveness{Epoch: 8, Expiry: expiry}, now: 0, want: true},
	} {
		job := &fsmv1.QueueJob{OwnerNode: "node", OwnerEpoch: 7, Drain: drain}
		if got := vacated(job, tc.death, time.UnixMilli(tc.now)); got != tc.want {
			t.Errorf("%s: vacated=%v, want %v", name, got, tc.want)
		}
	}
}

// TestSlotOfAnotherNode has a node ask for a slot where another's entry is in the way, filling the queue
// or standing for the very run, in every state that node's record can be in. The entry goes only over a
// death that has had its drain time. A third node's entry, of a live registration, never does.
func TestSlotOfAnotherNode(t *testing.T) {
	t.Parallel()
	const getOther = "GET fsm/nodes/other"
	for name, tc := range map[string]struct {
		disturb   func(h *nodeHarness)
		goes      bool
		violation string
	}{
		"alive":             {disturb: func(*nodeHarness) {}},
		"expired, draining": {disturb: func(h *nodeHarness) { h.expires("other", draining) }},
		"expired, drained":  {disturb: func(h *nodeHarness) { h.expires("other", drained) }, goes: true},
		"fenced early":      {disturb: func(h *nodeHarness) { h.rewriteNode("other", func(l *fsmv1.NodeLiveness) { l.Fenced = true }) }},
		"closed": {disturb: func(h *nodeHarness) {
			h.rewriteNode("other", func(l *fsmv1.NodeLiveness) { l.Fenced, l.Expiry = true, 0 })
		}, goes: true},
		"registered again":    {disturb: func(h *nodeHarness) { h.rewriteNode("other", func(l *fsmv1.NodeLiveness) { l.Epoch++ }) }, goes: true},
		"at an earlier epoch": {disturb: func(h *nodeHarness) { h.rewriteNode("other", func(l *fsmv1.NodeLiveness) { l.Epoch-- }) }, violation: violationLiveness},
		"missing":             {disturb: func(h *nodeHarness) { h.remove("fsm/nodes/other") }, violation: violationLiveness},
		"unusable":            {disturb: func(h *nodeHarness) { h.spoil("fsm/nodes/other") }, violation: violationLiveness},
		"unanswered": {disturb: func(h *nodeHarness) {
			h.expires("other", drained)
			h.down(getOther)
		}},
		"named without an epoch": {disturb: func(h *nodeHarness) {
			h.expires("other", drained)
			h.rewriteRoster(func(q *fsmv1.QueueFile) {
				for _, job := range q.GetJobs() {
					if job.GetOwnerNode() == "other" {
						job.OwnerEpoch = 0
					}
				}
			})
		}, violation: violationOwnership},
	} {
		for _, full := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/full=%t", name, full), func(t *testing.T) {
				t.Parallel()
				h := newNodeHarness(t)
				h.queued("other")
				h.queued("third")
				if full {
					h.capacity(2)
					startQueuedRun(t, h.peer, "a-waiting", "deploys")
					startQueuedRun(t, h.peer, "b-waiting", "deploys")
				}
				tc.disturb(h)
				h.claim()

				want := []string{"other", "third"}
				if tc.goes {
					want = []string{"self", "third"}
				}
				h.wantEntries("after the claim", want...)
				if tc.violation != "" && h.violations(tc.violation) == 0 {
					t.Errorf("no %s violation was counted", tc.violation)
				}
				if tc.violation == "" && h.violations(violationLiveness)+h.violations(violationOwnership) != 0 {
					t.Error("a violation was counted")
				}
			})
		}
	}
}

// TestQueueRequests pins what judging owners costs a claim pass, and that none of it is sent while a
// roster is being changed: the roster is always read again between the record and the write.
func TestQueueRequests(t *testing.T) {
	t.Parallel()
	const getOther, putOther = "GET fsm/nodes/other", "PUT fsm/nodes/other"
	for name, tc := range map[string]struct {
		disturb func(h *nodeHarness)
		waiting []string
		want    []string
	}{
		"room": {disturb: func(*nodeHarness) {}, waiting: []string{"a"}, want: []string{getRoster, putRoster}},
		"full, three waiting": {
			disturb: func(h *nodeHarness) { h.capacity(1) },
			waiting: []string{"a", "b", "c"},
			want:    []string{getRoster, getOther, getRoster, getRoster},
		},
		"full, the owner dead": {
			disturb: func(h *nodeHarness) { h.capacity(1); h.expires("other", drained) },
			waiting: []string{"a"},
			// The dead node's own run is asked about afterwards, and the queue is full again.
			want: []string{getRoster, getOther, putOther, getRoster, putRoster, getRoster},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			h.queued("other")
			tc.disturb(h)
			for _, id := range tc.waiting {
				startQueuedRun(t, h.peer, id, "deploys")
			}
			if name == "room" {
				// Its own record is read for its run's manifest, which this case is not about.
				h.rewriteRun(tokenVersion(t, h, "other"), func(m *fsmv1.RunManifest) { m.Status = fsmv1.RunState_RUN_STATE_COMPLETE })
			}
			if got := aboutQueues(h.sentBy(func() { h.claim() })); !slices.Equal(got, tc.want) {
				t.Errorf("the pass sent %q, want %q", got, tc.want)
			}
		})
	}
}

// tokenVersion is the version of the run node id has on the roster.
func tokenVersion(t *testing.T, h *nodeHarness, id string) ulid.ULID {
	t.Helper()
	for _, job := range h.roster() {
		if job.GetOwnerNode() == id {
			return ulid.MustParse(string(job.GetRunVersion()))
		}
	}
	t.Fatalf("%s has no entry", id)
	return ulid.ULID{}
}

// TestIdleHeartbeatAsksNoQueue verifies a node that executes a queued run sends nothing about its queue
// from one heartbeat to the next.
func TestIdleHeartbeatAsksNoQueue(t *testing.T) {
	t.Parallel()
	h := newBareHarness(t)
	const heartbeat = 20 * time.Millisecond
	cfg := h.wire.config()
	cfg.LeaseTimeout, cfg.HeartbeatPeriod, cfg.ClaimInterval = time.Minute, heartbeat, 10*time.Millisecond
	m, err := New(Config{ObjectStorage: cfg, NodeID: "self", Queues: map[string]int{"deploys": 1}, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { m.Shutdown(5 * time.Second) })
	entered, block := make(chan struct{}, 1), make(chan struct{})
	defer close(block)
	start := blockingFSM(t, m, "idle", entered, block)
	if _, err := start(context.Background(), "idle-1", NewRequest(&orderReq{}, &orderResp{}), WithQueue("deploys")); err != nil {
		t.Fatalf("start: %v", err)
	}
	within(t, entered, 5*time.Second, "the run to execute")

	const renewal = "PUT fsm/nodes/self"
	renewals := func(sent []string) (n int) {
		for _, name := range sent {
			if name == renewal {
				n++
			}
		}
		return n
	}
	from := len(h.wire.all())
	eventually(t, 5*time.Second, func() bool { return renewals(h.wire.all()[from:]) >= 10 }, "ten heartbeats")
	for _, name := range h.wire.all()[from:] {
		if strings.Contains(name, "/queues/") {
			t.Fatalf("an idle node sent %s", name)
		}
	}
}

// TestOwnEntries verifies what a node makes of entries that name it: one of an earlier registration goes
// with no request about it, and one of this registration, or of a later process, never goes at a claim.
func TestOwnEntries(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		epoch func(own int64) int64
		goes  bool
		bad   bool
	}{
		"of an earlier registration": {epoch: func(own int64) int64 { return own - 1 }, goes: true},
		"of this registration":       {epoch: func(own int64) int64 { return own }},
		"of a later process":         {epoch: func(own int64) int64 { return own + 1 }},
		"of none":                    {epoch: func(int64) int64 { return 0 }, bad: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			h.admitted("entered")
			h.rewriteRoster(func(q *fsmv1.QueueFile) { q.Capacity, q.Jobs[0].OwnerEpoch = 1, tc.epoch(h.epoch()) })
			startQueuedRun(t, h.peer, "waiting", "deploys")
			sent := aboutQueues(h.sentBy(func() {
				if claimed := h.claim(); (len(claimed) == 1) != tc.goes {
					t.Errorf("claimed %v, want the entry gone: %v", claimed, tc.goes)
				}
			}))
			if slices.ContainsFunc(sent, func(name string) bool { return strings.Contains(name, "/nodes/") }) {
				t.Errorf("the claim asked for a record: %q", sent)
			}
			if reported := h.violations(violationOwnership) != 0; reported != tc.bad {
				t.Errorf("violation reported=%v, want %v", reported, tc.bad)
			}
		})
	}
}

// TestCrashedNodeFreesItsSlotsByRegistering verifies the next process of a node id gives the last one's
// slots away at once: it left no handler behind.
func TestCrashedNodeFreesItsSlotsByRegistering(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	h.admitted("crashed")
	h.capacity(1)
	h.self = h.open(nil)
	startQueuedRun(t, h.peer, "waiting", "deploys")
	claimed, err := h.peer.claimRuns(context.Background(), []fsmKey{deployKey})
	if err != nil || len(claimed) != 1 {
		t.Errorf("a peer claimed %v (err=%v), want one run in the crashed node's slot", claimed, err)
	}
	h.wantEntries("after the claim", "peer")
}

// TestRegistrationWaitsForQueuedRuns is rule 1: a later epoch gives a node's slots away at once, so a node
// whose queued run is still returning puts its next registration off, whatever became of its record,
// until the run has returned or its drain time is over.
func TestRegistrationWaitsForQueuedRuns(t *testing.T) {
	t.Parallel()
	// endedAt moves the end of the lapsed registration, whose record expired a tenth of a lease later.
	endedAt := func(h *nodeHarness, run Run, by time.Duration) {
		h.self.leaseMu.Lock()
		defer h.self.leaseMu.Unlock()
		run.token.(*acquisition).registration.until = time.Now().Add(by - h.self.cfg.skewAllowance())
	}
	for name, tc := range map[string]struct {
		then  func(h *nodeHarness, run Run)
		waits bool
	}{
		"still returning": {then: func(*nodeHarness, Run) {}, waits: true},
		"record expired":  {then: func(h *nodeHarness, _ Run) { h.expires("self", draining) }, waits: true},
		"record fenced": {then: func(h *nodeHarness, _ Run) {
			h.rewriteNode("self", func(l *fsmv1.NodeLiveness) { l.Fenced = true })
		}, waits: true},
		"record deleted": {then: func(h *nodeHarness, _ Run) { h.remove("fsm/nodes/self") }, waits: true},
		"within the drain time": {then: func(h *nodeHarness, run Run) {
			endedAt(h, run, draining)
			h.expires("self", draining)
		}, waits: true},
		"drain time over": {then: func(h *nodeHarness, run Run) {
			endedAt(h, run, drained)
			h.expires("self", drained)
		}},
		"returned": {then: func(h *nodeHarness, run Run) { h.self.endExecution(run.token) }},
		"slot given back": {then: func(h *nodeHarness, run Run) {
			if err := h.self.releaseQueued(context.Background(), "deploys", acquisitionFor(run)); err != nil {
				h.t.Error(err)
			}
			h.expires("self", draining)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := h.admitted("stopping")
			h.capacity(1)
			h.self.endRegistration(context.Background(), h.self.currentRegistration(), errNodeDead)
			tc.then(h, run)
			h.self.maintain(context.Background())
			if registered := h.self.currentRegistration() != nil; registered == tc.waits {
				t.Fatalf("registered again=%v, want %v", registered, !tc.waits)
			}
			if !tc.waits {
				return
			}
			startQueuedRun(t, h.peer, "waiting", "deploys")
			if claimed, err := h.peer.claimRuns(context.Background(), []fsmKey{deployKey}); err != nil || len(claimed) != 0 {
				t.Errorf("a peer claimed %v (err=%v) while the run was still returning", claimed, err)
			}
		})
	}
}

// TestWaitingNodeRestoresItsRecord: while a queued run keeps a node from registering, a record found
// missing or below its epoch is written again, or a process that ended meanwhile would leave a node no
// peer can fence, and runs no peer can take.
func TestWaitingNodeRestoresItsRecord(t *testing.T) {
	t.Parallel()
	const node = "fsm/nodes/self"
	for name, lose := range map[string]func(h *nodeHarness){
		"missing": func(h *nodeHarness) { h.remove(node) },
		"at an earlier epoch": func(h *nodeHarness) {
			h.rewriteNode("self", func(l *fsmv1.NodeLiveness) { l.Epoch = 1 })
		},
		"missing, the write unanswered": func(h *nodeHarness) {
			h.remove(node)
			h.nth("PUT "+node, 2, losesAnswer(unanswered)) // the first is the renewal, refused
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			h.self = h.open(nil) // for there to be an epoch before its own
			run := h.admitted("stopping")
			h.capacity(1)
			epoch := h.epoch()
			lose(h)
			h.self.maintain(context.Background())
			if h.self.currentRegistration() != nil {
				t.Fatal("the node registered over its returning run")
			}
			record, err := h.peer.readNode(context.Background(), "self")
			if err != nil || record.live.GetEpoch() != epoch {
				t.Fatalf("the record is %v (err=%v), want epoch %d", record.live, err, epoch)
			}

			// The process ends here, and a peer takes the run in its time.
			h.expires("self", drained)
			claimed, err := h.peer.claimRuns(context.Background(), []fsmKey{deployKey})
			if err != nil || len(claimed) != 1 || acquisitionOf(claimed[0].resource.token).version != run.StartVersion {
				t.Errorf("the peer claimed %v (err=%v), want the run", claimed, err)
			}
		})
	}
}

// TestLastRunToReturnWakesTheRegistration: a node waiting for its runs refuses every start, so it does
// not leave the next attempt to a heartbeat once the last of them is back.
func TestLastRunToReturnWakesTheRegistration(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	woken := func() bool { return len(h.self.renewSoon) != 0 }
	h.self.endExecution(h.admitted("before").token)
	if woken() {
		t.Error("a run that returned under a standing registration woke the renewal")
	}
	first, last := h.admitted("first"), h.admitted("last")
	loseRegistration(h.self)
	h.self.endExecution(first.token)
	if woken() {
		t.Error("the renewal was woken with a run still returning")
	}
	h.self.endExecution(last.token)
	if !woken() {
		t.Error("the last run to return did not wake the renewal")
	}
}

// givesSlotBack is every path on which a node gives a run's queue slot back. refuse has storage answer no
// removal from then on.
var givesSlotBack = map[string]func(h *nodeHarness, refuse func()){
	"a claim that lost its run": func(h *nodeHarness, refuse func()) {
		run := startQueuedRun(h.t, h.peer, "given up", "deploys")
		h.next(putRun(run), after(func() {
			h.ownedBy(run.StartVersion, nodeOwner(h.peer))
			refuse()
		}))
		if claimed := h.claim(); len(claimed) != 0 {
			h.t.Errorf("claimed %v", claimed)
		}
	},
	"an admission nobody confirmed": func(h *nodeHarness, refuse func()) {
		startQueuedRun(h.t, h.peer, "given up", "deploys")
		h.next(putRoster, func(req *http.Request, send sender) (*http.Response, error) {
			refuse()
			return losesAnswer(unanswered)(req, send)
		})
		if claimed := h.claim(); len(claimed) != 0 {
			h.t.Errorf("claimed %v", claimed)
		}
	},
	"a lease lost alone": func(h *nodeHarness, refuse func()) {
		run := h.admitted("given up")
		h.self.endFenced(context.Background(), acquisitionFor(run), ErrLeaseLost)
		h.wantEntries("while the run is returning", "self")
		refuse()
		h.self.endExecution(run.token)
	},
	"a release": func(h *nodeHarness, refuse func()) {
		run := h.admitted("given up")
		h.self.endExecution(run.token)
		refuse()
		h.self.releaseLease(context.Background(), acquisitionFor(run), 0)
	},
	"a FINISH another beat": func(h *nodeHarness, refuse func()) {
		run := h.admitted("given up")
		finishElsewhere(h.t, h.peer, run.StartVersion)
		refuse()
		if err := appendFinished(h.self, run); !errors.Is(err, errRunSettled) {
			h.t.Errorf("the FINISH: %v", err)
		}
	},
	"a FINISH": func(h *nodeHarness, refuse func()) {
		run := h.admitted("given up")
		refuse()
		if err := appendFinished(h.self, run); err != nil {
			h.t.Errorf("the FINISH: %v", err)
		}
	},
}

// openRetrying is self with a heartbeat short enough to watch a retry, which it paces.
func (h *nodeHarness) openRetrying() {
	h.t.Helper()
	h.self = h.open(func(cfg *ObjectStorageConfig) { cfg.HeartbeatPeriod = 10 * time.Millisecond })
	driveRenewal(h.self)
}

// TestFailedRemovalIsSentAgain is rule 2: a live node's entry is nobody else's to remove, so a removal
// storage did not answer is sent until it is. The node never asks for the queue again, and a peer's run
// waits for the slot.
func TestFailedRemovalIsSentAgain(t *testing.T) {
	t.Parallel()
	for name, giveBack := range givesSlotBack {
		for _, request := range []string{getRoster, putRoster} {
			t.Run(name+"/"+request, func(t *testing.T) {
				t.Parallel()
				h := newNodeHarness(t)
				h.openRetrying()
				var restore func()
				giveBack(h, func() { restore = h.down(request) })
				if restore == nil {
					t.Fatal("the slot was not given back")
				}
				h.capacity(1)
				h.wantEntries("with storage out of reach", "self")
				startQueuedRun(t, h.peer, "waiting", "deploys")
				if claimed, err := h.peer.claimRuns(context.Background(), []fsmKey{deployKey}); err != nil || len(claimed) != 0 {
					t.Fatalf("a peer claimed %v (err=%v) over a live node's entry", claimed, err)
				}

				restore()
				eventually(t, 5*time.Second, func() bool { return len(h.roster()) == 0 }, "the entry stayed once storage answered")
				if claimed, err := h.peer.claimRuns(context.Background(), []fsmKey{deployKey}); err != nil || len(claimed) != 1 {
					t.Errorf("a peer claimed %v (err=%v), want one run", claimed, err)
				}
			})
		}
	}
}

// TestRemovalEndsWithTheRegistration verifies the retry stops once peers can tell for themselves that the
// entry is over.
func TestRemovalEndsWithTheRegistration(t *testing.T) {
	t.Parallel()
	for name, end := range map[string]func(*objectStore){
		"lost":   loseRegistration,
		"closed": func(s *objectStore) { s.Close() },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			h.openRetrying()
			run := h.admitted("finished")
			h.down(putRoster)
			if err := appendFinished(h.self, run); err != nil {
				t.Fatal(err)
			}
			h.self.endExecution(run.token)
			count := func() (n int) {
				for _, sent := range h.wire.all() {
					if sent == putRoster {
						n++
					}
				}
				return n
			}
			before := count()
			eventually(t, 5*time.Second, func() bool { return count() > before+1 }, "the removal was not sent again")
			end(h.self)
			time.Sleep(50 * time.Millisecond) // for one in flight
			ended := count()
			time.Sleep(300 * time.Millisecond)
			if again := count(); again != ended {
				t.Errorf("%d removals sent after the registration ended", again-ended)
			}
		})
	}
}

// TestShutdownAndTheSlots verifies Close frees the slots of runs that have returned, at once even if
// storage did not take the removal, and leaves one whose handler is still running its drain time.
func TestShutdownAndTheSlots(t *testing.T) {
	t.Parallel()
	peerClaims := func(h *nodeHarness, when string, want int) {
		h.t.Helper()
		if claimed, err := h.peer.claimRuns(context.Background(), []fsmKey{deployKey}); err != nil || len(claimed) != want {
			h.t.Errorf("%s a peer claimed %v (err=%v), want %d", when, claimed, err, want)
		}
	}
	for _, refused := range []bool{false, true} {
		t.Run(fmt.Sprintf("returned/refused=%t", refused), func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := h.admitted("stopped")
			h.capacity(1)
			h.self.endExecution(run.token)
			if refused {
				h.down(putRoster)
			}
			h.self.Close()
			if left := len(h.roster()); (left == 1) != refused {
				t.Errorf("Close left %d entries", left)
			}
			peerClaims(h, "after Close", 1)
			h.wantEntries("after the claim", "peer")
		})
	}
	// A peer that found the node dead has fenced it with the expiry it had.
	for _, lost := range []bool{false, true} {
		t.Run(fmt.Sprintf("returned, fenced by a peer, refused, known=%t", lost), func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := h.admitted("stopped")
			h.capacity(1)
			h.down(putRoster)
			h.expires("self", draining)
			h.peer.judge(context.Background(), owner{node: "self", epoch: h.self.currentRegistration().epoch}, verdicts{})
			if lost {
				h.self.endRegistration(context.Background(), h.self.currentRegistration(), errNodeDead)
			}
			h.self.endExecution(run.token)
			peerClaims(h, "before Close", 0)
			h.self.Close()
			if len(h.roster()) != 1 {
				t.Fatal("the entry went")
			}
			peerClaims(h, "after Close", 1)
			h.wantEntries("after the claim", "peer")
		})
	}
	t.Run("still running", func(t *testing.T) {
		t.Parallel()
		h := newNodeHarness(t)
		h.admitted("stuck")
		h.capacity(1)
		h.self.Close()
		peerClaims(h, "within the lease", 0)
		h.expires("self", draining)
		peerClaims(h, "within the drain time", 0)
		h.expires("self", drained)
		peerClaims(h, "past the drain time", 1)
		h.wantEntries("at the end", "peer")
	})
}

// TestTakeoverOfAQueuedRun has a peer take a queued run at capacity 1 while its first node, cut off, comes
// back: that node registers again only when its handler has returned or had its time, and the queue never
// has two entries.
func TestTakeoverOfAQueuedRun(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, returns := range []bool{true, false} {
		t.Run(fmt.Sprintf("returns=%t", returns), func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := h.admitted("taken")
			h.capacity(1)
			reg := h.self.currentRegistration()
			h.self.endRegistration(ctx, reg, errNodeDead)
			h.expires("self", draining)
			taken := func() bool {
				t.Helper()
				claimed, err := h.peer.claimRuns(ctx, []fsmKey{deployKey})
				if err != nil {
					t.Errorf("the peer's claim: %v", err)
				}
				return len(claimed) == 1
			}
			if taken() {
				t.Fatal("the run was taken while its first handler had time left")
			}
			h.self.maintain(ctx)
			if h.self.currentRegistration() != nil {
				t.Fatal("the node registered again meanwhile")
			}

			if returns {
				h.self.endExecution(run.token)
			} else {
				h.self.leaseMu.Lock()
				reg.until = time.Now().Add(drained - h.self.cfg.skewAllowance())
				h.self.leaseMu.Unlock()
			}
			h.self.maintain(ctx)
			if h.self.currentRegistration() == nil {
				t.Fatal("the node did not register again")
			}
			if !taken() {
				t.Error("the peer did not take the run")
			}
			h.wantEntries("after the takeover", "peer")
			// The first handler returns at last, and takes nothing that is not its own.
			h.self.endExecution(run.token)
			h.wantEntries("once the first handler returned", "peer")
		})
	}
}

// TestTakeoverWithAnUnansweredWrite takes a dead node's queued run at capacity 1 with each write of the
// takeover unanswered in turn, landed or not, and with the old node's own removal crossing it. The run is
// taken within a few passes, and the queue has its one entry.
func TestTakeoverWithAnUnansweredWrite(t *testing.T) {
	t.Parallel()
	const putOther = "PUT fsm/nodes/other"
	for _, landed := range []bool{true, false} {
		fault := answers(unanswered, "")
		if landed {
			fault = losesAnswer(unanswered)
		}
		for name, place := range map[string]func(h *nodeHarness, other *objectStore, run Run){
			"the fence":     func(h *nodeHarness, _ *objectStore, _ Run) { h.next(putOther, fault) },
			"the admission": func(h *nodeHarness, _ *objectStore, _ Run) { h.next(putRoster, fault) },
			"the claim":     func(h *nodeHarness, _ *objectStore, run Run) { h.next(putRun(run), fault) },
			"the admission, crossed by a removal": func(h *nodeHarness, other *objectStore, run Run) {
				h.next(putRoster, func(req *http.Request, send sender) (*http.Response, error) {
					loseRegistration(other)
					other.endExecution(run.token)
					return fault(req, send)
				})
			},
		} {
			t.Run(fmt.Sprintf("%s/landed=%t", name, landed), func(t *testing.T) {
				t.Parallel()
				h := newNodeHarness(t)
				h.openRetrying()
				other, run := h.queued("other")
				h.capacity(1)
				h.expires("other", drained)
				place(h, other, run)
				eventually(t, 5*time.Second, func() bool {
					taken := len(h.claim()) == 1
					if n := len(h.roster()); n > 1 {
						t.Errorf("the queue of one has %d entries", n)
					}
					return taken
				}, "the run was never taken")
				h.wantEntries("after the takeover", "self")
			})
		}
	}
}

// TestStuckHandlerKeepsItsSlot: a run whose lease alone is lost, and whose handler never returns, keeps
// its slot for as long as its node is registered. The overrun gauge is what shows it.
func TestStuckHandlerKeepsItsSlot(t *testing.T) {
	t.Parallel()
	b := newObjectBackend(t)
	h := newDrainHarness(t, b)
	release := make(chan struct{})
	version := h.begin(func(context.Context) error { <-release; return nil }, noFinalizer, WithQueue("jobs"))
	s := h.store.(*objectStore)
	s.endFenced(context.Background(), tokenOf(s, version), ErrLeaseLost)
	h.cancelUnleased(s)
	eventually(t, 5*time.Second, func() bool { _, out, _ := h.reports(); return out == 1 }, "the stuck run was not reported")

	peer, _ := b.newManager(map[string]int{"jobs": 1})
	waiting := ulid.Make()
	mustAdmit(t, peer.store.(*objectStore), "jobs", waiting, false)
	if _, out, _ := h.reports(); out != 1 {
		t.Errorf("%d runs out, want the stuck one", out)
	}
	close(release)
	eventually(t, 5*time.Second, func() bool {
		admitted, err := tryAdmit(context.Background(), peer.store.(*objectStore), "jobs", waiting)
		return err == nil && admitted
	}, "the slot was not freed once the handler returned")
}
