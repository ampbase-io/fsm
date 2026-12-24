package fsm

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/oklog/ulid/v2"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
)

// registrationEnds are the two ways a registration ends on the node's record, and what the node says
// when it is asked for work afterwards.
var registrationEnds = map[string]struct {
	end     func(h *nodeHarness)
	refusal error
}{
	"fenced":     {end: func(h *nodeHarness) { declareDead(h.t, h.self) }, refusal: ErrNodeUnregistered},
	"superseded": {end: func(h *nodeHarness) { h.open(nil) }, refusal: ErrNodeSuperseded},
}

// taken has a peer take run from self, whose registration has ended.
func (h *nodeHarness) taken(run Run) Run {
	h.t.Helper()
	claimed, err := h.peer.claimRuns(context.Background(), []fsmKey{deployKey})
	if err != nil {
		h.t.Errorf("the peer's claim: %v", err)
	}
	for _, c := range claimed {
		if c.resource.version == run.StartVersion {
			run.token = c.resource.token
			return run
		}
	}
	h.t.Errorf("the peer did not take %s", run.ID)
	return run
}

// started is the run a START of self's is about to make.
func started(id string) Run {
	return Run{ID: id, StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
}

// observations are the places, the renewal apart, where a node meets something that says its
// registration is over. Each runs from a node that holds run and has not noticed.
var observations = map[string]struct {
	observe func(h *nodeHarness, run Run, end func())

	// laterOnly is for one that tells of a successor process alone.
	laterOnly bool

	// reads is for one that asks the node's record itself. The others have the renewal do so.
	reads bool
}{
	"a transition's append": {observe: func(h *nodeHarness, run Run, end func()) {
		end()
		h.taken(run)
		if err := appendComplete(h.self, run); !errors.Is(err, ErrLeaseLost) {
			h.t.Errorf("the append: %v", err)
		}
	}},
	"a finish": {observe: func(h *nodeHarness, run Run, end func()) {
		end()
		h.taken(run)
		if err := appendFinished(h.self, run); !errors.Is(err, ErrLeaseLost) {
			h.t.Errorf("the FINISH: %v", err)
		}
	}},
	"a run's start": {observe: func(h *nodeHarness, run Run, end func()) {
		end()
		h.taken(run)
		if err := h.self.SetRunning(context.Background(), run); !errors.Is(err, ErrLeaseLost) {
			h.t.Errorf("SetRunning: %v", err)
		}
	}},
	"a release": {observe: func(h *nodeHarness, run Run, end func()) {
		end()
		h.taken(run)
		if err := h.self.ForgetRun(run); err != nil {
			h.t.Errorf("ForgetRun: %v", err)
		}
	}},
	"a release, its run finished": {observe: func(h *nodeHarness, run Run, end func()) {
		end()
		finishRun(h.t, h.peer, h.taken(run))
		if err := h.self.ForgetRun(run); err != nil {
			h.t.Errorf("ForgetRun: %v", err)
		}
	}},
	"a sweep's cancel, its run finished": {observe: func(h *nodeHarness, run Run, end func()) {
		end()
		finishRun(h.t, h.peer, h.taken(run))
		if err := h.self.cancelOwnedRun(context.Background(), run.token, errors.New("stop")); err != nil {
			h.t.Errorf("the cancel: %v", err)
		}
	}},
	"a sweep's cancel, its run going on": {observe: func(h *nodeHarness, run Run, end func()) {
		end()
		if err := h.peer.SetRunning(context.Background(), h.taken(run)); err != nil {
			h.t.Errorf("the peer's start of it: %v", err)
		}
		if err := h.self.cancelOwnedRun(context.Background(), run.token, errors.New("stop")); err != nil {
			h.t.Errorf("the cancel: %v", err)
		}
	}},
	"an unconfirmed settle, its run finished": {observe: func(h *nodeHarness, _ Run, end func()) {
		pending := startRun(h.t, h.self, "pending")
		h.next(putRun(pending), func(req *http.Request, _ sender) (*http.Response, error) {
			end()
			finishRun(h.t, h.peer, h.taken(pending))
			return reply(req, unanswered, ""), nil
		})
		if err := h.self.cancelOwnedRun(context.Background(), pending.token, errors.New("stop")); err != nil && !errors.Is(err, errRunSettled) {
			h.t.Errorf("the cancel: %v", err)
		}
	}},
	"an unanswered START, its run taken": {observe: func(h *nodeHarness, _ Run, end func()) {
		unansweredStart(h, end, false)
	}},
	"an unanswered START, its run finished": {observe: func(h *nodeHarness, _ Run, end func()) {
		unansweredStart(h, end, true)
	}},
	"a readmission's roster": {observe: func(h *nodeHarness, _ Run, end func()) {
		queued := h.admitted("queued")
		h.rewriteRoster(evict)
		end()
		h.taken(queued)
		h.self.heartbeatQueues(context.Background())
	}},
	"a readmission's manifest": {observe: func(h *nodeHarness, _ Run, end func()) {
		queued := h.admitted("queued")
		h.rewriteRoster(evict)
		end()
		h.taken(queued)
		h.rewriteRoster(evict)
		h.self.heartbeatQueues(context.Background())
	}},
	"a readmission's manifest, its run finished": {observe: func(h *nodeHarness, _ Run, end func()) {
		queued := h.admitted("queued")
		h.rewriteRoster(evict)
		end()
		finishRun(h.t, h.peer, h.taken(queued))
		h.self.heartbeatQueues(context.Background())
	}},
	"a readmission's check": {reads: true, observe: func(h *nodeHarness, _ Run, end func()) {
		h.admitted("queued")
		h.rewriteRoster(evict)
		h.next(getSelf, after(end))
		h.self.heartbeatQueues(context.Background())
	}},
	"a scan": {laterOnly: true, observe: func(h *nodeHarness, _ Run, end func()) {
		run := h.unowned("successor's")
		end()
		h.ownedBy(run.StartVersion, owner{node: "self", epoch: h.node("self").live.GetEpoch()})
		h.claim()
	}},
	"a claim's write": {laterOnly: true, observe: func(h *nodeHarness, _ Run, end func()) {
		run := h.unowned("successor's")
		h.next(putRun(run), after(func() {
			end()
			h.ownedBy(run.StartVersion, owner{node: "self", epoch: h.node("self").live.GetEpoch()})
		}))
		h.claim()
	}},
	"a cancel": {laterOnly: true, observe: func(h *nodeHarness, _ Run, end func()) {
		run := h.unowned("successor's")
		end()
		h.ownedBy(run.StartVersion, owner{node: "self", epoch: h.node("self").live.GetEpoch()})
		if err := h.self.cancelPending(context.Background(), run.StartVersion, errors.New("stop")); err != nil {
			h.t.Errorf("the cancel: %v", err)
		}
	}},
}

func unansweredStart(h *nodeHarness, end func(), finished bool) {
	run := started("crossed")
	h.next(putRun(run), func(req *http.Request, send sender) (*http.Response, error) {
		if _, err := send(req); err != nil {
			h.t.Errorf("the create: %v", err)
		}
		end()
		if taken := h.taken(run); finished {
			finishRun(h.t, h.peer, taken)
		}
		return reply(req, http.StatusInternalServerError, ""), nil
	})
	if err := appendStarted(h.self, &run); err != nil {
		h.t.Errorf("a START whose run exists: %v", err)
	}
}

// TestObservedLossEndsTheRegistration verifies that whatever tells this node that its registration is
// over ends it, for every use of it: the leases held, and whatever would begin under it. What only
// suggests so has the renewal judge at once, and waits for nothing. A fenced node registers again,
// and a superseded one never does.
func TestObservedLossEndsTheRegistration(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for where, observation := range observations {
		for how, ending := range registrationEnds {
			if observation.laterOnly && how != "superseded" {
				continue
			}
			t.Run(where+"/"+how, func(t *testing.T) {
				t.Parallel()
				h := newNodeHarness(t)
				run := startRun(t, h.self, "observed")
				held := startRun(t, h.self, "held")
				claimed := startRun(t, h.self, "claimed")
				if !h.self.beginExecution(run.token) || !h.self.beginExecution(held.token) {
					t.Fatal("failed to begin the runs")
				}
				before := h.self.currentRegistration()
				ended, up, atEnd := false, func() {}, 0
				asks := func(sent []string) int {
					return len(slices.DeleteFunc(slices.Clone(sent), func(name string) bool { return name != getSelf }))
				}
				sent := h.sentBy(func() {
					observation.observe(h, run, func() {
						ended = true
						atEnd = asks(h.sentBy(func() { ending.end(h) }))
						// Kept between registrations, for what follows to be asked of it there.
						up = h.down(getCounter)
					})
				})
				if !ended {
					t.Fatal("the registration was not ended")
				}
				if len(h.self.renewSoon) != 1 {
					t.Fatal("the renewal was not asked to run")
				}
				if !observation.reads {
					if asks(sent) != atEnd {
						t.Errorf("the operation waited for the node's record: %q", sent)
					}
					h.self.maintain(ctx)
				}

				if h.self.currentRegistration() != nil {
					t.Fatal("the node counts on a registration it found to be over")
				}
				if got := h.self.refusal(); !errors.Is(got, ending.refusal) {
					t.Errorf("the node refuses work with %v, want %v", got, ending.refusal)
				}
				select {
				case <-h.self.leasesLost():
				default:
					t.Error("the Manager was not told to stop the runs")
				}
				if slot(h.self, held.StartVersion) != leaseUnwinding {
					t.Errorf("the other run's slot is %v", slot(h.self, held.StartVersion))
				}
				for what, err := range map[string]error{
					"a transition's append": appendComplete(h.self, held),
					"a run's start":         h.self.SetRunning(ctx, claimed),
				} {
					if !errors.Is(err, ErrLeaseLost) {
						t.Errorf("%s under it: %v, want ErrLeaseLost", what, err)
					}
				}
				if h.self.beginExecution(claimed.token) {
					t.Error("a run claimed under it was dispatched")
				}

				fresh := h.unowned("fresh")
				if runs, err := h.self.claimRuns(ctx, []fsmKey{deployKey}); len(runs) != 0 || !errors.Is(err, ending.refusal) {
					t.Errorf("claimed %v (err=%v)", runs, err)
				}
				if err := h.self.cancelPending(ctx, fresh.StartVersion, errors.New("stop")); !errors.Is(err, ending.refusal) {
					t.Errorf("a cancel: %v, want %v", err, ending.refusal)
				}
				refused := started("refused")
				if err := appendStarted(h.self, &refused); !errors.Is(err, ending.refusal) {
					t.Errorf("a START: %v, want %v", err, ending.refusal)
				}
				queued := started("queued")
				if err := appendStartedWith(h.self, &queued, &startRecord{Resource: []byte("{}"), Transitions: []string{"created", "done"}, Unowned: true}); !errors.Is(err, ending.refusal) {
					t.Errorf("an unowned START: %v, want %v", err, ending.refusal)
				}
				if m := mustManifest(t, h.peer, fresh.StartVersion); m.GetOwnerNode() != "" {
					t.Errorf("the fresh run is owned by %v", ownerOf(m))
				}

				up()
				h.self.maintain(ctx)
				if h.self.currentRegistration() == before {
					t.Error("the old registration is back")
				}
				if registered := h.self.refusal() == nil; registered != (how == "fenced") {
					t.Errorf("registered again=%v (refusal %v)", registered, h.self.refusal())
				}
				if n := h.violations(violationLiveness); n != 0 {
					t.Errorf("%d violations counted", n)
				}
			})
		}
	}
}

// TestLossObservedMidOperation has another caller find the registration over while an operation under
// it has its manifest write in flight. The write may land; nothing comes of it here.
func TestLossObservedMidOperation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for how, ending := range registrationEnds {
		for what, op := range map[string]func(h *nodeHarness, run Run, lose func()){
			"claim": func(h *nodeHarness, _ Run, lose func()) {
				run := h.unowned("crossed")
				h.next(putRun(run), after(lose))
				if claimed := h.claim(); len(claimed) != 0 || slot(h.self, run.StartVersion) != leaseFree {
					h.t.Errorf("claimed %v, slot %v", claimed, slot(h.self, run.StartVersion))
				}
			},
			"start": func(h *nodeHarness, _ Run, lose func()) {
				run := started("crossed")
				h.next(putRun(run), after(lose))
				if err := appendStarted(h.self, &run); err != nil {
					h.t.Errorf("a START whose run exists: %v", err)
				}
				if h.self.beginExecution(run.token) {
					h.t.Error("the run was dispatched")
				}
			},
			"run's start": func(h *nodeHarness, run Run, lose func()) {
				h.next(putRun(run), after(lose))
				if err := h.self.SetRunning(ctx, run); !errors.Is(err, ErrLeaseLost) {
					h.t.Errorf("SetRunning: %v, want ErrLeaseLost", err)
				}
			},
			"cancel": func(h *nodeHarness, _ Run, lose func()) {
				run := h.unowned("crossed")
				h.next(putRun(run), after(lose))
				if err := h.self.cancelPending(ctx, run.StartVersion, errors.New("stop")); !errors.Is(err, ending.refusal) {
					h.t.Errorf("the cancel: %v, want %v", err, ending.refusal)
				}
				if manifestTerminal(mustManifest(h.t, h.peer, run.StartVersion)) {
					h.t.Error("the run was settled")
				}
			},
			"readmission": func(h *nodeHarness, _ Run, lose func()) {
				one, two := h.admitted("one"), h.admitted("two")
				h.rewriteRoster(evict)
				h.nth(putRoster, 2, after(lose))
				sent := h.sentBy(func() { h.self.heartbeatQueues(ctx) })
				if slices.Contains(sent, getRun(one)) == slices.Contains(sent, getRun(two)) {
					h.t.Errorf("sent %q, want one run's re-admission and none for the other", sent)
				}
			},
		} {
			t.Run(what+"/"+how, func(t *testing.T) {
				t.Parallel()
				h := newNodeHarness(t)
				run := startRun(t, h.self, "held")
				reg, lost := h.self.currentRegistration(), false
				op(h, run, func() {
					ending.end(h)
					lost = h.self.checkRegistration(ctx, reg)
				})
				if !lost || h.self.currentRegistration() != nil {
					t.Error("the registration was not lost meanwhile")
				}
			})
		}
	}
}

// TestEndedMeanwhileLeavesTheEntry verifies a re-admission that loses the registration to another's
// doing, while it reads the node's record, leaves its entry to the run still executing.
func TestEndedMeanwhileLeavesTheEntry(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := h.admitted("executing")
	h.rewriteRoster(evict)
	h.next(getSelf, after(func() { loseRegistration(h.self) }))
	h.self.heartbeatQueues(context.Background())
	if jobs := h.roster(); len(jobs) != 1 {
		t.Fatalf("the roster is %v, want the executing run's entry", jobs)
	}
	h.self.endExecution(run.token)
	if jobs := h.roster(); len(jobs) != 0 {
		t.Errorf("the roster is %v once the run has returned", jobs)
	}
}

// TestLateNewsSparesTheSuccessor verifies that what a node learns of an earlier registration, in an
// answer that comes once it has registered again, ends nothing of the later one.
func TestLateNewsSparesTheSuccessor(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, late := range []string{"read before", "read after", "judged before"} {
		t.Run(late, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			old := h.self.currentRegistration()
			var run Run
			again := func() {
				loseNode(t, h.self)
				run = startRun(t, h.self, "successor's")
			}
			switch late {
			case "read before":
				h.next(getSelf, func(req *http.Request, send sender) (*http.Response, error) {
					declareDead(t, h.self)
					resp, err := send(req)
					h.self.maintain(ctx)
					run = startRun(t, h.self, "successor's")
					return resp, err
				})
				h.self.checkRegistration(ctx, old)
			case "read after":
				h.next(getSelf, after(again))
				h.self.checkRegistration(ctx, old)
			case "judged before":
				again()
				h.self.endRegistration(ctx, old, ErrNodeSuperseded)
			}
			if now := h.self.currentRegistration(); now == nil || now == old || h.self.refusal() != nil {
				t.Errorf("the registration is %v (refusal %v), want the later one", now, h.self.refusal())
			}
			if !h.self.holds(run.token) {
				t.Error("the later registration's lease is lost")
			}
			if n := h.violations(violationLiveness); n != 0 {
				t.Errorf("%d violations counted", n)
			}
		})
	}
}

// TestFencedNodeRegistersAtOnce verifies a node that finds itself fenced between renewals does not
// refuse work until the next one is due.
func TestFencedNodeRegistersAtOnce(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	h.self = h.open(func(cfg *ObjectStorageConfig) { cfg.HeartbeatPeriod = time.Hour - 1 })
	run := startRun(t, h.self, "taken")
	epoch := h.epoch()
	declareDead(t, h.self)
	h.taken(run)
	if err := appendComplete(h.self, run); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("the append: %v", err)
	}
	eventually(t, 5*time.Second, func() bool {
		reg := h.self.currentRegistration()
		return reg != nil && reg.epoch > epoch
	}, "the node did not register again")
}

// TestMisreadRecordEndsNothing verifies one read of the node's record that yields none has the renewal
// judge, and ends nothing by itself.
func TestMisreadRecordEndsNothing(t *testing.T) {
	t.Parallel()
	for name, answer := range map[string]func(*http.Request, sender) (*http.Response, error){
		"unanswered": answers(unanswered, ""),
		"garbage":    answers(http.StatusOK, "\xff not a record"),
		"missing":    answers(http.StatusNotFound, "<Error><Code>NoSuchKey</Code></Error>"),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := h.admitted("executing")
			before := h.self.currentRegistration()
			h.rewriteRoster(evict)
			h.next(getSelf, answer)
			h.self.heartbeatQueues(context.Background())
			if len(h.self.renewSoon) != 1 {
				t.Error("the renewal was not asked to judge")
			}
			h.self.maintain(context.Background())
			if h.self.currentRegistration() != before || !h.self.holds(run.token) || len(h.roster()) != 1 {
				t.Errorf("the node gave its run up: %v", h.roster())
			}
			if n := h.violations(violationLiveness); n != 0 {
				t.Errorf("%d violations counted", n)
			}
		})
	}
}

// TestRefusalAloneEndsOneLease verifies a manifest that names another owner costs the node that run,
// and its registration only if its record agrees.
func TestRefusalAloneEndsOneLease(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		fault func(h *nodeHarness)
		ends  bool
	}{
		"the record stands":     {fault: func(*nodeHarness) {}},
		"the record unanswered": {fault: func(h *nodeHarness) { h.down(getSelf) }},
		"the record missing":    {fault: func(h *nodeHarness) { h.remove("fsm/nodes/self") }, ends: true},
		"the record unusable":   {fault: func(h *nodeHarness) { h.spoil("fsm/nodes/self") }, ends: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run, other := startRun(t, h.self, "taken"), startRun(t, h.self, "other")
			before := h.self.currentRegistration()
			h.ownedBy(run.StartVersion, nodeOwner(h.peer))
			tc.fault(h)
			if err := appendComplete(h.self, run); !errors.Is(err, ErrLeaseLost) {
				t.Errorf("the append: %v", err)
			}
			if h.self.holds(run.token) {
				t.Error("the refused run is still held")
			}
			if h.self.currentRegistration() != before || !h.self.holds(other.token) {
				t.Error("the node gave everything up on a manifest's word")
			}
			if len(h.self.renewSoon) != 1 {
				t.Error("the renewal was not asked to judge")
			}
			h.self.maintain(context.Background())
			if ended := h.self.currentRegistration() != before; ended != tc.ends || h.self.holds(other.token) == tc.ends {
				t.Errorf("after a renewal the registration ended=%v, the other run held=%v", ended, h.self.holds(other.token))
			}
		})
	}
	t.Run("an owner nobody writes", func(t *testing.T) {
		t.Parallel()
		h := newNodeHarness(t)
		run := startRun(t, h.self, "invalid")
		h.rewriteRun(run.StartVersion, func(m *fsmv1.RunManifest) { m.Generation++ })
		sent := h.sentBy(func() {
			if err := appendComplete(h.self, run); !errors.Is(err, ErrLeaseLost) {
				t.Errorf("the append: %v", err)
			}
		})
		if len(h.self.renewSoon) != 0 {
			t.Errorf("the renewal was asked to judge: %q", sent)
		}
	})
}

// TestOwnRunsAskForNoRenewal verifies a node's own runs, begun, finished, given back and canceled,
// cost it no renewal beyond the periodic one.
func TestOwnRunsAskForNoRenewal(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	h := newNodeHarness(t)
	finishRun(t, h.self, h.admitted("finished"))
	if err := h.self.ForgetRun(startRun(t, h.self, "released")); err != nil {
		t.Errorf("ForgetRun: %v", err)
	}
	canceled := startRun(t, h.self, "canceled")
	if err := h.self.cancelOwnedRun(ctx, canceled.token, errors.New("stop")); err != nil {
		t.Errorf("the cancel: %v", err)
	}
	h.claim()
	h.self.heartbeatQueues(ctx)
	if len(h.self.renewSoon) != 0 {
		t.Error("a renewal was asked for")
	}
}
