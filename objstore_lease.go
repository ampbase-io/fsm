package fsm

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
)

// leaseReleaseTimeout bounds the best-effort lease releases done outside a caller's context
// (shutdown, failed resume).
const leaseReleaseTimeout = 5 * time.Second

// errClaimLost reports that a competitor claimed the run first; the loser simply moves on.
var errClaimLost = errors.New("run claimed by another node")

// leaseState is this node's relationship to a run's lease.
type leaseState int

const (
	leaseClaiming leaseState = iota // START or claim in flight
	leaseHeld                       // lease held at epoch; extended by the heartbeat
	leaseDeferred                   // given up; reserved until both of its holds are gone
)

type lease struct {
	state leaseState

	// reservation is the slot's holder from the claim until the slot is freed, so every later
	// operation acts on the acquisition it began under and never on a successor's.
	reservation *reservation

	epoch int64

	// executing and retrying are what keep a deferred slot from being claimed here, and it comes
	// free when both are gone. executing is set from the moment the run's goroutine begins (on
	// the held lease, which carries it into the deferral) until that goroutine has returned.
	// retrying is set by whoever gave the lease up, until its release has returned and any retry
	// interval it asked for has passed.
	executing bool
	retrying  bool

	// queue is the admission queue the run occupies a slot in, or "" for a run not gated by a
	// queue's cluster-wide capacity. It lets the heartbeat refresh (heartbeatQueues) and the
	// release paths find the run's queue roster after the fact.
	queue string

	// deletedSignals are consumed signals whose markers this node has deleted, so the manifest
	// need not keep their IDs: the next COMPLETE drops them from consumed_signals. They go with
	// the lease, since only the lease holder writes the manifest.
	deletedSignals []string
}

// checkFence returns ErrLeaseLost unless the manifest still records this node as owner at the
// epoch it claimed with. The epoch is the fencing token: a stale owner whose lease was taken
// over fails this check on every manifest CAS, no matter what its local clock believes.
func (s *objectStore) checkFence(m *fsmv1.RunManifest, epoch int64) error {
	if m.GetOwnerNode() != s.node || m.GetLeaseEpoch() != epoch {
		return ErrLeaseLost
	}
	return nil
}

// ownedByQueue groups the run versions this node holds admitted-queue leases on by queue name, for
// the piggybacked queue-roster heartbeat.
func (s *objectStore) ownedByQueue() map[string][]ulid.ULID {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	byQueue := map[string][]ulid.ULID{}
	for version, l := range s.leases {
		if l.state != leaseHeld || l.queue == "" {
			continue
		}
		byQueue[l.queue] = append(byQueue[l.queue], version)
	}
	return byQueue
}

// noteDeletedSignals records consumed signals whose markers this node deleted, for the next
// COMPLETE to prune from the manifest. A run whose lease is gone has nothing to prune.
func (s *objectStore) noteDeletedSignals(r *reservation, ids []string) {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	l, ok := s.held(r)
	if !ok {
		return
	}
	l.deletedSignals = append(l.deletedSignals, ids...)
	s.leases[r.version] = l
}

// deletedSignals returns the consumed signals whose markers this node has deleted.
func (s *objectStore) deletedSignals(r *reservation) []string {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	l, _ := s.held(r)
	return slices.Clone(l.deletedSignals)
}

// forgetDeletedSignals drops ids from the run's deleted signals once the manifest no longer keeps
// them.
func (s *objectStore) forgetDeletedSignals(r *reservation, ids []string) {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	l, ok := s.held(r)
	if !ok {
		return
	}
	l.deletedSignals = withoutIDs(l.deletedSignals, ids)
	s.leases[r.version] = l
}

// held returns the lease r holds. The caller holds leaseMu. A nil r holds nothing: a run that
// carries no reservation was never acquired by this process.
func (s *objectStore) held(r *reservation) (lease, bool) {
	if r == nil {
		return lease{}, false
	}
	l := s.leases[r.version]
	if l.reservation != r || l.state != leaseHeld {
		return lease{}, false
	}
	return l, true
}

func (s *objectStore) ownedEpoch(r *reservation) (int64, bool) {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	l, ok := s.held(r)
	return l.epoch, ok
}

// heldReservation resolves a version to the reservation holding its lease now, for the sweeps
// that are addressed by version; everything they then do is by that reservation.
func (s *objectStore) heldReservation(version ulid.ULID) (*reservation, bool) {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	l := s.leases[version]
	if l.state != leaseHeld {
		return nil, false
	}
	return l.reservation, true
}

// dropLease ends r's lease without a release: it was lost, or its run is over. The slot is freed
// unless the run's goroutine is still executing under it.
func (s *objectStore) dropLease(r *reservation) {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	l, ok := s.held(r)
	if !ok {
		return
	}
	s.deferSlot(r, lease{executing: l.executing})
}

// deferSlot leaves r's slot deferred under the holds given, or free when there are none. The
// caller holds leaseMu.
func (s *objectStore) deferSlot(r *reservation, holds lease) {
	if !holds.executing && !holds.retrying {
		delete(s.leases, r.version)
		return
	}
	s.leases[r.version] = lease{state: leaseDeferred, reservation: r, executing: holds.executing, retrying: holds.retrying}
}

// beginExecution marks r's lease as having the run's goroutine executing under it, and returns
// its epoch. From here until endExecution the slot is never empty, so no claim on this node takes
// the run while that goroutine has yet to return, whatever becomes of the lease.
func (s *objectStore) beginExecution(r *reservation) (int64, bool) {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	l, ok := s.held(r)
	if !ok {
		return 0, false
	}
	l.executing = true
	s.leases[r.version] = l
	return l.epoch, true
}

// endExecution records that the goroutine executing under r has returned.
func (s *objectStore) endExecution(r *reservation) {
	if r == nil {
		return
	}
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	l := s.leases[r.version]
	if l.reservation != r {
		return
	}
	l.executing = false
	if l.state != leaseDeferred {
		s.leases[r.version] = l
		return
	}
	s.deferSlot(r, l)
}

// snapshotOwned returns the held leases and their epochs; mid-claim entries are excluded.
func (s *objectStore) snapshotOwned() map[*reservation]int64 {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	owned := make(map[*reservation]int64, len(s.leases))
	for _, l := range s.leases {
		if l.state != leaseHeld {
			continue
		}
		owned[l.reservation] = l.epoch
	}
	return owned
}

func (s *objectStore) coordinationIntervals() (heartbeatEvery, claimEvery time.Duration) {
	return s.cfg.heartbeatPeriod(), s.cfg.claimInterval()
}

// forEachOwned runs fn over a snapshot of the owned leases, scanFanout at a time — the sem's
// buffer is the bound on in-flight object storage operations. Both the heartbeat and release
// passes go through it: serially, a node owning many runs could outrun the heartbeat interval
// and expire the very leases it was extending.
func (s *objectStore) forEachOwned(fn func(r *reservation, epoch int64)) {
	var (
		sem = make(chan struct{}, scanFanout)
		wg  sync.WaitGroup
	)
	for r, epoch := range s.snapshotOwned() {
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			fn(r, epoch)
		}()
	}
	wg.Wait()
}

// extendLeases performs one heartbeat pass: every held lease has its expiry pushed out under
// the fence, and a lease found lost (stolen, or its run's manifest gone) is dropped from the
// local set — the coordinate loop's sweep then cancels the run it belonged to. Transient
// storage errors keep the lease and retry next tick; liveness only degrades to the lease
// timeout.
func (s *objectStore) extendLeases(ctx context.Context) {
	s.forEachOwned(func(r *reservation, epoch int64) {
		_, err := s.casManifest(ctx, r.version, func(m *fsmv1.RunManifest) error {
			if err := s.checkFence(m, epoch); err != nil {
				return err
			}
			m.LeaseExpiry = time.Now().Add(s.cfg.leaseTimeout()).UnixMilli()
			return nil
		})
		switch {
		case err == nil:
			s.instruments.leaseRenewal(ctx, "extended")
		case errors.Is(err, ErrLeaseLost), errors.Is(err, ErrFsmNotFound):
			s.instruments.leaseRenewal(ctx, "lost")
			s.dropLease(r)
		case errors.Is(err, context.Canceled):
			// Shutdown mid-pass; Close releases the leases.
		default:
			s.logger.ErrorContext(ctx, "failed to extend lease", "error", err, versionAttr(r.version))
		}
	})

	// Refresh this node's queue-roster entries after lost leases have been dropped above, so a
	// slot this node is losing is not re-warmed; entries past the timeout are reclaimed here too.
	s.heartbeatQueues(ctx)
}

// claimable reports the manifest-side claim conditions: the run is non-terminal and either
// unowned, left over from a previous incarnation of this node (the epoch bump fences the
// zombie), or past its lease expiry. Expiry uses the local clock as a liveness heuristic
// only; correctness rests on the epoch CAS. Takeover is immediate at expiry — no grace
// period; the epoch fences the stale owner (see the RFC's no-grace-period trade-off note).
func (s *objectStore) claimable(m *fsmv1.RunManifest, now time.Time) bool {
	if manifestTerminal(m) {
		return false
	}
	switch {
	case m.GetOwnerNode() == "":
		return true
	case m.GetOwnerNode() == s.node:
		return true
	default:
		return now.UnixMilli() > m.GetLeaseExpiry()
	}
}

// A reservation's address identifies one acquisition of a run's lease slot, from the claim or
// START that made it until the slot is freed, even if a later acquisition takes the same version.
// It is process-local: the run carries it, and nothing durable records it.
type reservation struct {
	version ulid.ULID
}

func (s *objectStore) reserveClaim(version ulid.ULID) *reservation {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	if _, ok := s.leases[version]; ok {
		return nil
	}
	r := &reservation{version: version}
	s.leases[version] = lease{state: leaseClaiming, reservation: r}
	return r
}

// reserved reports whether the slot is still r's, in any state.
func (s *objectStore) reserved(r *reservation) bool {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	return s.leases[r.version].reservation == r
}

// claiming reports whether l is r's claim still in flight.
func (l lease) claiming(r *reservation) bool {
	return l.reservation == r && l.state == leaseClaiming
}

// abandonClaim frees a claim that did not become a lease; an installed one is left alone.
func (s *objectStore) abandonClaim(r *reservation) {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	if s.leases[r.version].claiming(r) {
		delete(s.leases, r.version)
	}
}

func (s *objectStore) installLease(r *reservation, leaseEpoch int64, queue string) bool {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	if !s.leases[r.version].claiming(r) {
		return false
	}
	s.leases[r.version] = lease{state: leaseHeld, reservation: r, epoch: leaseEpoch, queue: queue}
	return true
}

// claimManifest reserves the run against same-store competitors then takes ownership via manifest
// CAS — the non-queued claim path. A queued run reserves and claims through claimQueued, which
// interposes queue admission between the reservation and the manifest CAS.
func (s *objectStore) claimManifest(ctx context.Context, version ulid.ULID) (*reservation, *fsmv1.RunManifest, error) {
	return s.claimUnqueued(ctx, version, s.claimable)
}

// claimUnqueued reserves the run and claims it without queue admission, returning the reservation
// the lease is held under.
func (s *objectStore) claimUnqueued(ctx context.Context, version ulid.ULID, may func(*fsmv1.RunManifest, time.Time) bool) (*reservation, *fsmv1.RunManifest, error) {
	r := s.reserveClaim(version)
	if r == nil {
		return nil, nil, errClaimLost
	}
	defer s.abandonClaim(r)
	manifest, err := s.claimReserved(ctx, r, "", may)
	return r, manifest, err
}

// claimPending is claimManifest for a run no node has started, the only run a cancel may settle: a
// run that has started belongs to whichever node takes it over, which applies the cancel through
// its context and runs its finalizers, so a manifest past PENDING is refused with errClaimLost.
func (s *objectStore) claimPending(ctx context.Context, version ulid.ULID) (*reservation, error) {
	r, _, err := s.claimUnqueued(ctx, version, s.unstarted)
	return r, err
}

// unstarted reports whether a claimable manifest records a run no node has started.
func (s *objectStore) unstarted(m *fsmv1.RunManifest, now time.Time) bool {
	return m.GetStatus() == fsmv1.RunState_RUN_STATE_PENDING && s.claimable(m, now)
}

// Recheck both the local reservation and the durable claim condition on each CAS attempt.
func (s *objectStore) claimReserved(ctx context.Context, r *reservation, queue string, may func(*fsmv1.RunManifest, time.Time) bool) (*fsmv1.RunManifest, error) {
	manifest, err := s.casManifest(ctx, r.version, func(m *fsmv1.RunManifest) error {
		if !s.reserved(r) || !may(m, time.Now()) {
			return errClaimLost
		}
		m.OwnerNode = s.node
		m.LeaseExpiry = time.Now().Add(s.cfg.leaseTimeout()).UnixMilli()
		m.LeaseEpoch++
		return nil
	})
	if err == nil && !s.installLease(r, manifest.GetLeaseEpoch(), queue) {
		err = errClaimLost
	}
	switch {
	case errors.Is(err, errClaimLost):
		s.instruments.leaseRenewal(ctx, "claim_lost")
		return nil, err
	case err != nil:
		return nil, err
	}
	s.instruments.leaseRenewal(ctx, "claimed")
	return manifest, nil
}

// claimRuns claims every eligible run of the given FSMs and returns them paired with the FSM
// that will resume each. This is the object backend's work-acquisition path: pending,
// released, and expired-lease runs are all obtained here, whether through the periodic claim
// pass or a caller-invoked Resume. One lock scan per distinct resource type serves every
// action registered on it; failures on individual runs are logged and skipped so one bad
// manifest cannot block the rest.
func (s *objectStore) claimRuns(ctx context.Context, keys []fsmKey) ([]claimedRun, error) {
	registered := keySet(keys)

	var claimed []claimedRun
	for _, typeName := range resourceTypes(keys) {
		runs, err := s.claimLocks(ctx, typeName, registered)
		if err != nil {
			return claimed, err
		}
		claimed = append(claimed, runs...)
	}
	return claimed, nil
}

// claimLocks claims every run under one resource type's lock prefix whose action this node runs.
func (s *objectStore) claimLocks(ctx context.Context, typeName string, registered map[fsmKey]struct{}) ([]claimedRun, error) {
	entries, err := s.scanLocks(ctx, s.lockPrefix(typeName))
	if err != nil {
		return nil, err
	}

	// At most one claim per lock, so the scan bounds the result exactly.
	claimed := make([]claimedRun, 0, len(entries))
	for _, e := range entries {
		key := fsmKey{typeName: typeName, action: e.action}
		if _, ok := registered[key]; !ok {
			continue
		}
		if run, won := s.claimEntry(ctx, key, e); won {
			claimed = append(claimed, run)
		}
	}
	return claimed, nil
}

// resourceTypes returns the distinct resource types among keys, one lock prefix to scan each.
// Sorted, so scan order is deterministic across passes and nodes.
func resourceTypes(keys []fsmKey) []string {
	types := make([]string, 0, len(keys))
	for _, k := range keys {
		types = append(types, k.typeName)
	}
	slices.Sort(types)
	return slices.Compact(types)
}

func keySet(keys []fsmKey) map[fsmKey]struct{} {
	set := make(map[fsmKey]struct{}, len(keys))
	for _, k := range keys {
		set[k] = struct{}{}
	}
	return set
}

// claimEntry attempts to claim one scanned run for key, reporting whether it was won. A run
// this store already holds, is mid-claim on, or is deferring after a failed resume falls out
// at reserveClaim, which checks atomically; the claimable pre-filter just avoids pointless CAS
// attempts. Lost races and individual failures are skipped so one bad manifest cannot block
// the rest of the pass.
func (s *objectStore) claimEntry(ctx context.Context, key fsmKey, e lockEntry) (claimedRun, bool) {
	if !s.claimable(e.manifest, time.Now()) {
		return claimedRun{}, false
	}

	if queue := admissionQueue(e.manifest); queue != "" {
		return s.claimQueued(ctx, key, e, queue)
	}

	r, manifest, err := s.claimManifest(ctx, e.version)
	switch {
	case errors.Is(err, errClaimLost), errors.Is(err, ErrFsmNotFound):
		return claimedRun{}, false
	case err != nil:
		s.logger.ErrorContext(ctx, "failed to claim run", "error", err, versionAttr(e.version))
		return claimedRun{}, false
	}

	return claimedRun{key: key, resource: claimedResource(r, manifest)}, true
}

// claimedResource is the run a claim hands to the Manager, carrying the reservation it was
// claimed under.
func claimedResource(r *reservation, manifest *fsmv1.RunManifest) *activeResource {
	resource := manifestResource(r.version, manifest)
	resource.reservation = r
	return resource
}

// deferLease gives up r's lease and keeps its slot, in one step: the slot is never empty between
// the two, so no claim on this node takes the run while its release is still in flight. It returns
// the lease given up. The slot is held for the caller until clearDeferral.
func (s *objectStore) deferLease(r *reservation) (lease, bool) {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	l, ok := s.held(r)
	if !ok {
		return lease{}, false
	}
	s.deferSlot(r, lease{executing: l.executing, retrying: true})
	return l, true
}

// deferClaim takes an empty slot as deferred for r and reports whether it did. A slot with a
// holder is left alone: a later acquisition fails the same way and defers then.
func (s *objectStore) deferClaim(r *reservation) bool {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	if _, taken := s.leases[r.version]; taken {
		return false
	}
	s.deferSlot(r, lease{retrying: true})
	return true
}

// clearDeferral ends the hold whoever gave r's lease up has on its slot, leaving any other
// holder's slot alone.
func (s *objectStore) clearDeferral(r *reservation) {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	l := s.leases[r.version]
	if l.reservation != r || l.state != leaseDeferred {
		return
	}
	l.retrying = false
	s.deferSlot(r, l)
}

// retryLater clears r's deferral after the resume retry interval. Jittered so peers that heard
// the same wakeup do not retry in lockstep. The timer's clear touches only the map, so one
// outliving Close is harmless.
func (s *objectStore) retryLater(r *reservation) {
	time.AfterFunc(withJitter(s.cfg.resumeRetryInterval()), func() { s.clearDeferral(r) })
}

// claimQueued claims a queued run only if its queue admits it under the cluster-wide capacity
// limit. It reserves the run locally first — so a run already held or mid-claim here is skipped
// before the roster is touched, even though claimable() returns true for owner==self — then
// CAS-admits it into the queue roster, then claims the manifest lease, releasing the admitted slot
// if that manifest claim loses the race (per the RFC's "Interaction with run manifests"). A full
// queue leaves the run pending for a later pass, when a finishing run frees a slot.
func (s *objectStore) claimQueued(ctx context.Context, key fsmKey, e lockEntry, queue string) (claimedRun, bool) {
	r := s.reserveClaim(e.version)
	if r == nil {
		return claimedRun{}, false
	}

	// Keep the slot reserved through compensation so a local successor cannot
	// be admitted while the old roster release is in flight.
	defer s.abandonClaim(r)
	switch admitted, err := s.admitQueued(ctx, queue, e.version); {
	case err != nil:
		s.logger.ErrorContext(ctx, "failed to admit queued run", "error", err, versionAttr(e.version), "queue", queue)
		return claimedRun{}, false
	case !admitted:
		return claimedRun{}, false
	}

	manifest, err := s.claimReserved(ctx, r, queue, s.claimable)
	if err == nil {
		return claimedRun{key: key, resource: claimedResource(r, manifest)}, true
	}
	// Shutdown can cancel the claim, so release the slot on a fresh context.
	releaseCtx, cancel := context.WithTimeout(context.Background(), leaseReleaseTimeout)
	defer cancel()
	s.releaseQueued(releaseCtx, queue, r)
	if !errors.Is(err, errClaimLost) && !errors.Is(err, ErrFsmNotFound) {
		s.logger.ErrorContext(ctx, "failed to claim queued run", "error", err, versionAttr(e.version))
	}
	return claimedRun{}, false
}

// relinquish gives the run back so that any node may claim it: the lease is given up and its
// slot kept (deferLease), ownership is cleared under the fence, and the queue slot is freed. The
// epoch is left unchanged; a concurrent claimant's new lease fails the fence check and is left
// intact. Best-effort: an unreleased manifest waits out its expiry and an unreleased queue slot
// its roster heartbeat. The slot is left deferred for the caller to clear, and relinquished is
// false when r held no lease to give back. A terminal manifest has no owner to clear: it is left
// as it is and returned, for the caller to tell a finished run from a released one.
func (s *objectStore) relinquish(ctx context.Context, r *reservation) (terminal *fsmv1.RunManifest, relinquished bool) {
	held, ok := s.deferLease(r)
	if !ok {
		return nil, false
	}
	manifest, err := s.casManifest(ctx, r.version, func(m *fsmv1.RunManifest) error {
		if err := s.checkFence(m, held.epoch); err != nil {
			return err
		}
		if manifestTerminal(m) {
			return errManifestNoChange
		}
		m.OwnerNode = ""
		m.LeaseExpiry = 0
		return nil
	})
	if err != nil && !errors.Is(err, ErrLeaseLost) && !errors.Is(err, ErrFsmNotFound) {
		s.logger.ErrorContext(ctx, "failed to release lease", "error", err, versionAttr(r.version))
	}
	if !manifestTerminal(manifest) {
		manifest = nil
	}

	// Free the queue slot alongside the lease so a peer re-admits immediately rather than waiting
	// out the roster heartbeat timeout.
	if held.queue == "" {
		return manifest, true
	}
	if err := s.releaseQueued(ctx, held.queue, r); err != nil {
		s.logger.ErrorContext(ctx, "failed to release queue slot", "error", err, versionAttr(r.version), "queue", held.queue)
	}
	return manifest, true
}

// releaseLease relinquishes the run and frees its slot at once, so this node may claim it again
// on its next pass.
func (s *objectStore) releaseLease(ctx context.Context, r *reservation) {
	s.relinquish(ctx, r)
	s.clearDeferral(r)
}

func (s *objectStore) releaseLeases(ctx context.Context) {
	s.forEachOwned(func(r *reservation, _ int64) {
		s.releaseLease(ctx, r)
	})
}
