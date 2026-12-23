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
	"a readmission's check": {observe: func(h *nodeHarness, _ Run, end func()) {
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
		if err := h.self.cancelPending(context.Background(), run.StartVersion, errors.New("stop")); !errors.Is(err, ErrNodeSuperseded) {
			h.t.Errorf("the cancel: %v, want ErrNodeSuperseded", err)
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

// TestObservedLossEndsTheRegistration verifies that whoever finds out this node's registration is
// over ends it, for every use of it: the leases held, and whatever would begin under it. A fenced
// node registers again at its next renewal, and a superseded one never does.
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
				ended := false
				observation.observe(h, run, func() {
					ended = true
					ending.end(h)
				})
				if !ended {
					t.Fatal("the registration was not ended")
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
	eventually(t, 5*time.Second, func() bool { return h.self.refusal() == nil }, "the node did not register again")
	if got := h.epoch(); got <= epoch {
		t.Errorf("registered at epoch %d after %d", got, epoch)
	}
}

// TestHungCheckHoldsNothingUp verifies the read of this node's record waits for a release to have
// ended: the run's queue slot is free, and its waiters answered, though storage never answers it.
func TestHungCheckHoldsNothingUp(t *testing.T) {
	t.Parallel()
	for _, op := range []string{"a failed resume", "an unconfirmed finish"} {
		t.Run(op, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := h.admitted("taken")
			declareDead(t, h.self)
			// Taken with no slot of its own, so the entry left is this node's.
			h.rewriteRun(run.StartVersion, func(m *fsmv1.RunManifest) {
				o := nodeOwner(h.peer)
				m.OwnerNode, m.OwnerEpoch = o.node, o.epoch
				m.LeaseEpoch++
			})
			hung := make(chan int, 1)
			h.next(getSelf, func(req *http.Request, send sender) (*http.Response, error) {
				hung <- len(h.roster())
				return neverAnswers(req, send)
			})
			go func() {
				if op == "a failed resume" {
					h.self.ForgetRun(run)
					return
				}
				h.next(getRun(run), answers(unanswered, ""))
				appendFinished(h.self, run)
			}()
			select {
			case left := <-hung:
				if left != 0 {
					t.Errorf("%d entries on the roster while the check hangs", left)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the node's record was not asked")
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
		"the record misread":    {fault: func(h *nodeHarness) { h.next(getSelf, answers(http.StatusOK, "\xff not a record")) }},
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
				t.Error("the node gave everything up on one read")
			}
			if asked := len(h.self.renewSoon) == 1; asked != (name != "the record stands") {
				t.Errorf("the renewal was asked to judge=%v", asked)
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
		if slices.Contains(sent, getSelf) {
			t.Errorf("the node's record was asked: %q", sent)
		}
	})
}
