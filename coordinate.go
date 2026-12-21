package fsm

import (
	"context"
	"maps"
	"math/rand/v2"
	"time"

	"github.com/oklog/ulid/v2"
)

// leaseCoordinator is everything one heartbeat-and-claim pass drives. Only the coordinate loop
// consumes it; each helper takes the narrow role it uses. BoltDB does not implement it, so the
// Manager runs no coordination loop for BoltDB.
type leaseCoordinator interface {
	runClaimer    // claimPass
	fencer        // cancelUnleased
	cancelSweeper // sweepCancellations
	// extendLeases performs one heartbeat pass over every held lease, dropping any found
	// lost; the caller sweeps for executing runs left without a lease.
	extendLeases(ctx context.Context)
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
	// ownedEpoch reports the epoch this node holds the lease at under the given reservation, and
	// whether it still holds it — the fencing token surfaced to handlers.
	ownedEpoch(r *reservation) (int64, bool)
}

// claimReleaser is a backend whose dispatches each carry a claim, which outlives neither a
// refusal nor the run's goroutine.
type claimReleaser interface {
	// releaseClaim hands back the claim of a dispatch refused before it executed, or the lease
	// would be extended with nothing running the run.
	releaseClaim(run Run)
	// endRun tells the backend the run's goroutine has returned. Until then the backend claims
	// the run for no other dispatch on this node, even after the lease is lost.
	endRun(run Run)
}

// cancelSweeper is the coordinate loop's cancel-sweep view: find the cancels covering runs this
// node owns and drive each owned-but-idle run to a terminal canceled state.
type cancelSweeper interface {
	// pendingCancellations returns the cancel sentinels covering runs this node owns — keyed by
	// run version, valued by cause — from one keys-only listing of the cancel prefix
	// intersected with the owned set.
	pendingCancellations(ctx context.Context) (map[ulid.ULID]error, error)
	// cancelOwnedRun drives an owned-but-not-executing run to a terminal canceled state.
	cancelOwnedRun(ctx context.Context, version ulid.ULID, cause error) error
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

// coordinate is the lease-coordinated backend's background loop: it heartbeats owned leases,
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
			lc.extendLeases(ctx)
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
	for version, cause := range cancels {
		if m.cancelRunning(version, cause) {
			continue
		}
		if err := sweeper.cancelOwnedRun(ctx, version, cause); err != nil {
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
// running run whose lease is gone — fenced in Append, stolen at heartbeat, released — is
// canceled with ErrLeaseLost. Runs not yet executing are covered by the same ownership check
// at execute-start; fencing remains the correctness backstop either way, cancellation is a
// latency courtesy. A run in its finish tail (lease already dropped, goroutine not yet
// deregistered) may be swept benignly: its durable writes are done, and Append is
// cancellation-immune regardless.
func (m *Manager) cancelUnleased(f fencer) {
	for version, run := range m.runningHandles() {
		if _, owned := f.ownedEpoch(run.reservation); owned {
			continue
		}
		m.logger.Warn("run lease lost", versionAttr(version))
		run.stop(ErrLeaseLost)
	}
}

func (m *Manager) runningHandles() map[ulid.ULID]runHandle {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return maps.Clone(m.running)
}

// claimPass claims and dispatches eligible runs across every registered FSM.
func (m *Manager) claimPass(ctx context.Context, claimer runClaimer) {
	claimed, err := claimer.claimRuns(ctx, m.registeredKeys())
	if err != nil {
		m.logger.ErrorContext(ctx, "claim pass failed", "error", err)
	}
	m.resumeClaimed(ctx, claimed)
}

// resumeClaimed dispatches the runs a claim pass won.
func (m *Manager) resumeClaimed(ctx context.Context, claimed []claimedRun) {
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

// withJitter spreads periodic work across nodes: d scaled uniformly into [0.75d, 1.25d).
func withJitter(d time.Duration) time.Duration {
	if d < 2 {
		return d
	}
	return 3*d/4 + rand.N(d/2)
}
