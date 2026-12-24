package fsm

import (
	"context"
	"errors"
	"maps"
	"math/rand/v2"
	"time"
)

// leaseCoordinator is everything one heartbeat-and-claim pass drives. Only the coordinate loop
// consumes it; each helper takes the narrow role it uses. BoltDB does not implement it, so the
// Manager runs no coordination loop for BoltDB.
type leaseCoordinator interface {
	runClaimer    // claimPass
	fencer        // cancelUnleased
	cancelSweeper // sweepCancellations
	// heartbeatQueues refreshes the roster entries of the admitted runs this node holds. The
	// node's own liveness is not the loop's to renew, since a claim pass can hold it up.
	heartbeatQueues(ctx context.Context)
	// leasesLost signals that this node lost its registration and every lease with it; the
	// caller sweeps for executing runs left without a lease.
	leasesLost() <-chan struct{}
	// coordinationIntervals returns the heartbeat and claim cadence for the coordinate loop.
	coordinationIntervals() (heartbeatEvery, claimEvery time.Duration)
}

// runClaimer is a backend that distributes runs through the claim loop. Asserting it both drives
// resumption (claimRuns) and witnesses "this backend executes via cluster claiming" at the
// execution-placement sites (an unowned Start the loop picks up, rather than local execution).
type runClaimer interface {
	// claimRuns claims every eligible run of the given FSMs, each paired with the key of the
	// FSM that will resume it. Even on error, every returned run is owned and must
	// be dispatched or left for shutdown to release.
	claimRuns(ctx context.Context, keys []fsmKey) ([]claimedRun, error)
}

// fencer is a backend that fences runs by lease epoch.
type fencer interface {
	holds(token fenceable) bool
}

// executionHolder is a backend whose lease slot outlives the lease while the run's goroutine is
// live, so the run is not claimed again here until that goroutine has returned.
type executionHolder interface {
	// beginExecution marks the held lease as executing, and reports false for a lease this node
	// no longer holds or one already marked.
	beginExecution(token fenceable) bool
	// endExecution records that the goroutine has returned.
	endExecution(token fenceable)
}

// cancelSweeper is the coordinate loop's cancel-sweep view: find the cancels covering runs this
// node owns and drive each owned-but-idle run to a terminal canceled state.
type cancelSweeper interface {
	// pendingCancellations returns the cancel sentinels covering runs this node owns — keyed by
	// acquisition, valued by cause — from one keys-only listing of the cancel prefix
	// intersected with the owned set.
	pendingCancellations(ctx context.Context) (map[fenceable]error, error)
	// cancelOwnedRun drives an owned-but-not-executing run to a terminal canceled state.
	cancelOwnedRun(ctx context.Context, token fenceable, cause error) error
}

// claimWakeDelay is the small, jittered pause before an idle worker scans on a pending-event
// wakeup. It spreads the woken herd across a short window; it is deliberately absolute rather
// than a fraction of the claim interval, since it exists to stagger a single broadcast, not to
// track the periodic cadence — and the claim CAS makes any residual overlap safe.
const claimWakeDelay = 50 * time.Millisecond

// claimedRun pairs a claimed resource with the key of the FSM that will resume it.
type claimedRun struct {
	key fsmKey

	resource *activeResource
}

// resumable returns the runs of f this node should resume. A lease-coordinated backend hands out
// only runs this node can claim, so a restarting node cannot hijack runs whose owner is live; on
// any other backend every active run is local by definition, so Active is the whole answer.
func (m *Manager) resumable(ctx context.Context, f *fsm) ([]*activeResource, error) {
	claimer, ok := m.store.(runClaimer)
	if !ok {
		return m.store.Active(ctx, f.key())
	}

	claimed, err := claimer.claimRuns(ctx, []fsmKey{f.key()})
	resources := make([]*activeResource, 0, len(claimed))
	for _, c := range claimed {
		resources = append(resources, c.resource)
	}
	return resources, err
}

// stopUnleased stops this node's runs as soon as it loses its registration, apart from the
// coordination loop: a claim pass there would hold the stop up while a peer runs them too. It returns only
// once a shutdown has stopped every run, and not as one begins.
func (m *Manager) stopUnleased(lc leaseCoordinator) {
	for {
		select {
		case <-m.runsStopped:
			return
		case <-lc.leasesLost():
			m.cancelUnleased(lc)
		}
	}
}

// coordinate is the lease-coordinated backend's background loop: it heartbeats queue admissions,
// cancels local runs whose lease was lost, and periodically claims eligible runs for every
// registered FSM — the claim pass is the object backend's primary work-distribution
// mechanism, not merely failover. A fsm.run.pending event pulls a claim pass forward so an
// idle worker claims immediately instead of on the next periodic tick, which remains the
// correctness floor. It exits when the manager shuts down.
func (m *Manager) coordinate(lc leaseCoordinator) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		<-m.done
		cancel()
	}()

	heartbeatEvery, claimEvery := lc.coordinationIntervals()
	heartbeat := time.NewTicker(heartbeatEvery)
	defer heartbeat.Stop()
	claim := time.NewTimer(withJitter(claimEvery))
	defer claim.Stop()

	// wake pulls a claim pass forward on a pending event; it stays stopped until then. The
	// jittered claimWakeDelay spreads the woken herd — the claim CAS makes a stampede safe,
	// just wasteful — while the periodic claim stays the floor a dropped event falls back to.
	wake := stoppedTimer()
	defer wake.Stop()
	wakeArmed := false

	pending, unsubscribePending := subscribeWakeup(m.bus, subjectPending, m.logger)
	defer unsubscribePending()

	// A cancel is a broadcast: every worker hears it and sweeps, and its owned-intersection —
	// not the subject — decides which node reacts. The heartbeat sweep is the correctness floor;
	// this event just pulls it forward. No jitter: the sweep touches only runs this node owns,
	// so there is no CAS herd to stagger.
	canceled, unsubscribeCancel := subscribeWakeup(m.bus, subjectCancel, m.logger)
	defer unsubscribeCancel()

	// A signal is a broadcast like a cancel; the executing node's sweep delivers it.
	signaled, unsubscribeSignal := subscribeWakeup(m.bus, subjectSignal, m.logger)
	defer unsubscribeSignal()

	// runClaim scans for claimable runs unless the manager is shutting down, in which case it
	// reports false so the loop returns without starting a pass it won't wait out.
	runClaim := func() bool {
		select {
		case <-m.done:
			return false
		default:
		}
		m.claimPass(ctx, lc)
		return true
	}

	// armWake pulls the next scan forward, unless one is already armed. The periodic claim timer
	// is left untouched; a redundant scan shortly after is harmless. Both the bus pending event
	// and the local opaque-Start nudge route through it.
	armWake := func() {
		if wakeArmed {
			return
		}
		wakeArmed = true
		wake.Reset(withJitter(claimWakeDelay))
	}

	for {
		select {
		case <-m.done:
			return
		case <-heartbeat.C:
			lc.heartbeatQueues(ctx)
			m.cancelUnleased(lc)
			m.sweepCancellations(ctx, lc)
			m.sweepSignals(ctx)
		case <-claim.C:
			if !runClaim() {
				return
			}
			claim.Reset(withJitter(claimEvery))
		case <-wake.C:
			wakeArmed = false
			if !runClaim() {
				return
			}
		case <-pending:
			armWake()
		case <-m.claimNudge:
			// A local opaque Start persisted an unowned run; claim it without waiting for the
			// periodic tick or a bus round trip.
			armWake()
		case <-canceled:
			m.sweepCancellations(ctx, lc)
		case <-signaled:
			m.sweepSignals(ctx)
		}
	}
}

// sweepCancellations reacts to the cancel sentinels covering this node's runs, driving each to
// cancellation. It is the owner-side of subject-addressed cancel, run on every heartbeat as the
// floor and pulled forward by a cancel broadcast. A run mid-execution is stopped by canceling
// its local context — the run loop then records CANCEL and FINISH with the cause. A run this
// node owns but has not begun executing (pending, delayed, queued) has no context to cancel, so
// it is driven to a terminal canceled manifest directly, or its waiters would poll to their
// deadline.
func (m *Manager) sweepCancellations(ctx context.Context, sweeper cancelSweeper) {
	cancels, err := sweeper.pendingCancellations(ctx)
	if err != nil {
		m.logger.ErrorContext(ctx, "cancel sweep failed", "error", err)
		return
	}
	for token, cause := range cancels {
		version := token.fence().RunVersion
		if m.cancelRunning(version, cause) {
			continue
		}
		if err := sweeper.cancelOwnedRun(ctx, token, cause); err != nil {
			m.logger.ErrorContext(ctx, "failed to cancel owned run", "error", err, versionAttr(version))
		}
	}
}

// stoppedTimer returns a timer that will not fire until Reset, with its channel drained.
func stoppedTimer() *time.Timer {
	t := time.NewTimer(0)
	if !t.Stop() {
		<-t.C
	}
	return t
}

// cancelUnleased enforces the invariant that an executing run holds its lease: any locally
// running run whose lease is gone — fenced in Append, lost with the node's registration, released — is
// canceled with ErrLeaseLost. Runs not yet executing are covered by the same ownership check
// at execute-start; fencing remains the correctness backstop either way, cancellation is a
// latency courtesy. A run in its finish tail, whose own FINISH ended its lease and whose
// goroutine has yet to return, is canceled too, for the sweep cannot tell it from a lost one:
// the run loop can, and disregards a stop once the FINISH is recorded (execute). For the same
// reason a lost lease is logged where the loss is found, never here.
func (m *Manager) cancelUnleased(f fencer) {
	m.mu.RLock()
	running := maps.Clone(m.running)
	m.mu.RUnlock()
	for _, handle := range running {
		if f.holds(handle.token) {
			continue
		}
		handle.stop(ErrLeaseLost)
	}
}

// claimPass claims and dispatches eligible runs across every registered FSM.
func (m *Manager) claimPass(ctx context.Context, claimer runClaimer) {
	claimed, err := claimer.claimRuns(ctx, m.registeredKeys())
	switch {
	case err == nil:
	case mayNotClaim(err):
		m.logger.DebugContext(ctx, "claim pass skipped", "error", err)
	default:
		m.logger.ErrorContext(ctx, "claim pass failed", "error", err)
	}

	for _, c := range claimed {
		logger := m.logger.With(versionAttr(c.resource.version))
		f, ok := m.registeredFSM(c.key)
		if !ok {
			// Registration is append-only, so this cannot happen; a miss would strand a lease.
			logger.ErrorContext(ctx, "claimed a run for an unregistered FSM", "action", c.key.action)
			continue
		}
		// Close releases undispatched claims after the coordinator exits.
		// This check is not atomic with registration in run.
		select {
		case <-m.done:
			return
		default:
		}
		logger.InfoContext(ctx, "claimed run")
		if err := f.resumeOne(ctx, c.resource); err != nil {
			logger.ErrorContext(ctx, "failed to resume claimed run", "error", err)
		}
	}
}

// mayNotClaim reports a store that takes no run for now or for good. Why was logged once, when it
// happened, and every pass until then finds the same.
func mayNotClaim(err error) bool {
	return errors.Is(err, ErrNodeUnregistered) || errors.Is(err, ErrNodeSuperseded) || errors.Is(err, ErrShutdown)
}

// withJitter spreads periodic work across nodes: d scaled uniformly into [0.75d, 1.25d).
func withJitter(d time.Duration) time.Duration {
	return spread(d, d/4)
}

// spread returns a duration drawn uniformly from [d-by, d+by), and d itself when by is not
// positive.
func spread(d, by time.Duration) time.Duration {
	if by <= 0 {
		return d
	}
	return d - by + rand.N(2*by)
}
