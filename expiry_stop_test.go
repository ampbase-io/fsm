package fsm

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
)

// TestUnrenewedNodeStopsItsRuns verifies a node storage no longer answers stops its runs before a
// peer can have them: a renewal that fails says nothing about the registration, so nothing else
// would stop them for as long as storage is out of reach. The run records nothing, the peer runs it
// to its end, and the node takes runs again once a renewal is answered.
func TestUnrenewedNodeStopsItsRuns(t *testing.T) {
	t.Parallel()
	h := newBareHarness(t)
	ctx := context.Background()
	self := h.manager("self", func(cfg *ObjectStorageConfig) {
		cfg.Client = h.wire.client()
		cfg.LeaseTimeout, cfg.HeartbeatPeriod, cfg.ClaimInterval = 2*time.Second, 100*time.Millisecond, time.Hour
	})
	s := self.store.(*objectStore)
	registered := s.currentRegistration().epoch

	var here, attempts, together, finalized atomic.Int32
	entered, causes := make(chan struct{}, 1), make(chan error, 1)
	release := make(chan struct{})
	defer sync.OnceFunc(func() { close(release) })()
	start, _, err := self.Register[orderReq, orderResp]("deploy").
		Start("work", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			here.Add(1)
			defer here.Add(-1)
			if attempts.Add(1) > 1 {
				return nil, nil
			}
			entered <- struct{}{}
			select {
			case <-ctx.Done():
				causes <- context.Cause(ctx)
			case <-release:
			}
			return nil, ctx.Err()
		}).
		End("done", WithFinalizers(func(context.Context, *Request[orderReq, orderResp], RunErr) { finalized.Add(1) })).
		Build(ctx)
	if err != nil {
		t.Fatalf("failed to build the FSM: %v", err)
	}
	version, err := start(ctx, "cut-off", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	within(t, entered, 5*time.Second, "the run to execute")
	up := h.down(putSelf)

	peer := h.manager("peer", func(cfg *ObjectStorageConfig) { cfg.ClaimInterval = 10 * time.Millisecond })
	if _, _, err := peer.Register[orderReq, orderResp]("deploy").
		Start("work", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			together.Add(here.Load())
			return nil, nil
		}).
		End("done").
		Build(ctx); err != nil {
		t.Fatalf("failed to build the peer's FSM: %v", err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := peer.Wait(waitCtx, version); err != nil {
		t.Fatalf("the peer did not finish the run: %v", err)
	}
	if together.Load() != 0 {
		t.Error("the peer ran the transition while the node cut off from storage was still in it")
	}
	select {
	case cause := <-causes:
		if !errors.Is(cause, ErrLeaseLost) {
			t.Errorf("the run was stopped by %v, want a lost lease", cause)
		}
	default:
		t.Error("the run was not stopped")
	}
	if finalized.Load() != 0 {
		t.Error("the node that lost the run ran its finalizers")
	}
	if _, err := start(ctx, "refused", NewRequest(&orderReq{}, &orderResp{})); !errors.Is(err, ErrNodeUnregistered) {
		t.Errorf("a start on the node cut off returned %v, want ErrNodeUnregistered", err)
	}

	up()
	eventually(t, 5*time.Second, func() bool { return s.refusal() == nil }, "the node never registered again")
	if got := s.currentRegistration().epoch; got <= registered {
		t.Errorf("registered again at %d, want an epoch after %d", got, registered)
	}
	again, err := start(ctx, "again", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("a start on the node back in touch: %v", err)
	}
	if err := self.Wait(waitCtx, again); err != nil {
		t.Errorf("the run started there ended with %v", err)
	}
}

// TestRegistrationIsCountedOnFromTheLastAnswer covers what moves the moment a node stops counting on
// its registration: a renewal storage acknowledged, from when it was sent, and nothing else.
func TestRegistrationIsCountedOnFromTheLastAnswer(t *testing.T) {
	t.Parallel()
	const slow = 100 * time.Millisecond
	for _, tc := range []struct {
		name  string
		fault func(h *nodeHarness)
		moves bool
	}{
		{name: "answered", fault: func(*nodeHarness) {}, moves: true},
		{name: "answered late", fault: func(h *nodeHarness) {
			h.next(putSelf, after(func() { time.Sleep(slow) }))
		}, moves: true},
		{name: "answer lost", fault: func(h *nodeHarness) { h.next(putSelf, losesAnswer(unanswered)) }},
		{name: "failed", fault: func(h *nodeHarness) { h.down(putSelf) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			reg := h.self.currentRegistration()
			before := reg.until
			tc.fault(h)
			sent := time.Now()
			h.self.maintain(context.Background())

			if now := h.self.currentRegistration(); now != reg {
				t.Fatalf("the registration is %v, want the same one", now)
			}
			if !tc.moves {
				if !reg.until.Equal(before) {
					t.Error("a renewal nobody acknowledged is counted on")
				}
				return
			}
			// A minute's lease, less its tenth.
			if after := reg.until.Sub(sent); after < 54*time.Second || after > 54*time.Second+slow/2 {
				t.Errorf("counted on for %v from the sending of the renewal, want 54s", after)
			}
			if left := time.UnixMilli(h.node("self").live.GetExpiry()).Sub(reg.until.Round(0)); left < 5900*time.Millisecond {
				t.Errorf("counted on until %v before peers may fence it, want 6s", left)
			}
		})
	}
}

// TestLateRenewalDoesNotReinstate verifies a renewal that lands once the registration has lapsed
// gives nothing back: its leases have ended and their runs were stopped. The node registers at a new
// epoch once they have returned, and may claim them again under it.
func TestLateRenewalDoesNotReinstate(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := startRun(t, h.self, "lapsed")
	if !h.self.beginExecution(run.token) {
		t.Fatal("failed to begin the run")
	}
	before := h.self.currentRegistration()
	h.next(putSelf, after(func() {
		h.self.extendRegistration(time.Now())
		eventually(t, 5*time.Second, func() bool { return h.self.currentRegistration() == nil }, "the registration never lapsed")
	}))
	h.self.maintain(context.Background())

	if now := h.self.currentRegistration(); now != nil {
		t.Fatalf("the registration is %v with the run's goroutine still running, want none", now)
	}
	if got := slot(h.self, run.StartVersion); got != leaseUnwinding {
		t.Errorf("the run's slot is %v, want its goroutine's until it returns", got)
	}
	h.self.endExecution(run.token)
	h.self.maintain(context.Background())

	now := h.self.currentRegistration()
	if now == nil || now.epoch <= before.epoch {
		t.Fatalf("the registration is %v after %v, want a later one", now, before)
	}
	if got := h.node("self").live; got.GetEpoch() != now.epoch || got.GetFenced() {
		t.Errorf("the record is %v, want epoch %d", got, now.epoch)
	}
	if len(h.claim()) != 1 {
		t.Error("the run was not claimed again once its goroutine had returned")
	}
	for result, want := range map[string]int64{"lost": 1, "extended": 0} {
		if got := counterValue(t, collect(t, h.reader), "fsm.lease.renewals", attrLeaseResult, result); got != want {
			t.Errorf("%d renewals counted %s, want %d", got, result, want)
		}
	}
}

// TestRenewalPastTheDeadlineEndsTheRegistration verifies a renewal answered after the registration's
// time, but before its timer has ended it, comes to what it does once the timer has: the registration
// is over, nothing is counted extended, and the node registers again in the same tick.
func TestRenewalPastTheDeadlineEndsTheRegistration(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	reg := h.self.currentRegistration()
	h.next(putSelf, after(func() {
		h.self.leaseMu.Lock()
		defer h.self.leaseMu.Unlock()
		reg.lapse.Stop() // It has yet to run.
		reg.until = time.Now()
	}))
	h.self.maintain(context.Background())

	next := h.self.currentRegistration()
	if next == nil || next.epoch <= reg.epoch {
		t.Fatalf("the registration is %v after %v, want a later one", next, reg)
	}
	for result, want := range map[string]int64{"lost": 1, "extended": 0} {
		if got := counterValue(t, collect(t, h.reader), "fsm.lease.renewals", attrLeaseResult, result); got != want {
			t.Errorf("%d renewals counted %s, want %d", got, result, want)
		}
	}
	h.self.lapse(reg)
	if h.self.currentRegistration() != next {
		t.Error("the timer, run late, ended the registration that followed")
	}
}

// TestLapseEndsOnlyItsOwn verifies a timer that fires as its registration is renewed, or once
// another has followed, ends nothing.
func TestLapseEndsOnlyItsOwn(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	first := h.self.currentRegistration()
	h.self.lapse(first)
	if h.self.currentRegistration() != first {
		t.Error("a registration still counted on was ended")
	}

	loseNode(t, h.self)
	second := h.self.currentRegistration()
	first.until = time.Now()
	h.self.lapse(first)
	if h.self.currentRegistration() != second {
		t.Error("an earlier registration's timer ended the one that followed")
	}
}

// TestFoundRegistrationKeepsItsExpiry verifies a node that takes up a registration it was not told
// had landed counts on it for what the record has left, and registers again if that is nothing: a
// peer reads the same expiry.
func TestFoundRegistrationKeepsItsExpiry(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		left  time.Duration
		taken bool
	}{
		"half left":            {left: 30 * time.Second, taken: true},
		"less than its margin": {left: 5 * time.Second},
		"a clock set back":     {left: time.Hour, taken: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			h.rewriteNode("self", func(l *fsmv1.NodeLiveness) {
				l.Epoch, l.Expiry = l.GetEpoch()+1, time.Now().Add(tc.left).UnixMilli()
			})
			landed := h.node("self").live.GetEpoch()
			loseRegistration(h.self)
			h.self.maintain(context.Background())

			reg := h.self.currentRegistration()
			if reg == nil || (reg.epoch == landed) != tc.taken {
				t.Fatalf("registered as %v after %d landed, want it taken up=%v", reg, landed, tc.taken)
			}
			if most := min(tc.left, time.Minute) - 6*time.Second; tc.taken && time.Until(reg.until) > most {
				t.Errorf("counted on for %v, want at most %v", time.Until(reg.until), most)
			}
		})
	}
}

// TestHeartbeatFitsTheLease verifies a lease set alone is renewed well within itself.
func TestHeartbeatFitsTheLease(t *testing.T) {
	for _, tc := range []struct{ lease, heartbeat, want time.Duration }{
		{want: 10 * time.Second},
		{lease: 9 * time.Second, want: 3 * time.Second},
		{lease: time.Minute, want: 10 * time.Second},
		{lease: 9 * time.Second, heartbeat: 4 * time.Second, want: 4 * time.Second},
	} {
		cfg := &ObjectStorageConfig{LeaseTimeout: tc.lease, HeartbeatPeriod: tc.heartbeat}
		if got := cfg.heartbeatPeriod(); got != tc.want {
			t.Errorf("a lease of %v and a heartbeat of %v give %v, want %v", tc.lease, tc.heartbeat, got, tc.want)
		}
	}
}

// TestLateHeartbeatIsWarnedOf verifies a configuration under which every renewal comes too late says
// so once, when the store opens.
func TestLateHeartbeatIsWarnedOf(t *testing.T) {
	t.Parallel()
	for heartbeat, warned := range map[time.Duration]int{0: 0, 53 * time.Second: 0, 54 * time.Second: 1, time.Hour: 1} {
		var logged bytes.Buffer
		s := &objectStore{
			cfg:    &ObjectStorageConfig{LeaseTimeout: time.Minute, HeartbeatPeriod: heartbeat},
			logger: slog.New(slog.NewTextHandler(&logged, nil)),
		}
		s.warnLateHeartbeat(context.Background())
		if got := strings.Count(logged.String(), "HeartbeatPeriod is too long"); got != warned {
			t.Errorf("a heartbeat of %v is warned of %d times, want %d", heartbeat, got, warned)
		}
	}
}

// TestRegistrationWaitsForTheRunsItStopped verifies a node whose registration lapsed does not publish
// the next one while a run it stopped is still returning and its record still keeps peers off: they
// take a later epoch for the death of the last, and would run the transition beside it.
func TestRegistrationWaitsForTheRunsItStopped(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		then  func(t *testing.T, h *nodeHarness, run Run)
		waits bool
	}{
		"still returning": {then: func(*testing.T, *nodeHarness, Run) {}, waits: true},
		"returned":        {then: func(_ *testing.T, h *nodeHarness, run Run) { h.self.endExecution(run.token) }},
		"record expired":  {then: func(t *testing.T, h *nodeHarness, _ Run) { expireRecord(t, h.self) }},
		"record fenced": {then: func(_ *testing.T, h *nodeHarness, _ Run) {
			h.rewriteNode("self", func(l *fsmv1.NodeLiveness) { l.Fenced = true })
		}},
		"wall clock set back": {then: func(_ *testing.T, h *nodeHarness, run Run) {
			h.rewriteNode("self", func(l *fsmv1.NodeLiveness) { l.Expiry = time.Now().Add(time.Hour).UnixMilli() })
			h.self.leaseMu.Lock()
			defer h.self.leaseMu.Unlock()
			run.token.(*acquisition).registration.until = time.Now().Add(-time.Minute)
		}},
		"run of an earlier registration": {then: func(t *testing.T, h *nodeHarness, _ Run) {
			h.rewriteNode("self", func(l *fsmv1.NodeLiveness) { l.Fenced = true })
			h.self.maintain(context.Background())
			h.self.extendRegistration(time.Now())
			eventually(t, 5*time.Second, func() bool { return h.self.currentRegistration() == nil }, "the second registration never lapsed")
		}},
		// Peers never take a missing record for a death, so nothing else would free the node's runs.
		"record deleted": {then: func(t *testing.T, h *nodeHarness, _ Run) {
			if err := h.self.deleteObject(context.Background(), h.self.nodeKey("self")); err != nil {
				t.Fatalf("failed to delete the record: %v", err)
			}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			ctx := context.Background()
			run := startRun(t, h.self, "stopping")
			if !h.self.beginExecution(run.token) {
				t.Fatal("failed to begin the run")
			}
			h.self.extendRegistration(time.Now())
			eventually(t, 5*time.Second, func() bool { return h.self.currentRegistration() == nil }, "the registration never lapsed")

			tc.then(t, h, run)
			h.self.maintain(ctx)
			if registered := h.self.currentRegistration() != nil; registered == tc.waits {
				t.Fatalf("registered again=%v, want %v", registered, !tc.waits)
			}
			if !tc.waits {
				return
			}
			if claimed, err := h.peer.claimRuns(ctx, []fsmKey{deployKey}); err != nil || len(claimed) != 0 {
				t.Errorf("a peer claimed %v (err=%v) while the run was still returning", claimed, err)
			}
		})
	}
}
