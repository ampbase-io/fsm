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

// leaseState is this node's relationship to a run's lease. Every state but leaseFree keeps the
// run's slot, so reserveClaim refuses the run here without a write.
type leaseState int

const (
	leaseFree               leaseState = iota // no slot: the run is claimable here
	leaseClaiming                             // START or claim in flight
	leaseHeld                                 // lease held at epoch, no goroutine running the run
	leaseExecuting                            // lease held at epoch, the run's goroutine running
	leaseUnwinding                            // not held; the run's goroutine has yet to return
	leaseReleasing                            // not held; a release in flight, or its retry timer
	leaseReleasingUnwinding                   // not held; both of those still to finish
)

// held reports whether the lease is this node's: extended by the heartbeat, and what a
// fenced write is checked against.
func (st leaseState) held() bool {
	return st == leaseHeld || st == leaseExecuting
}

// leaseEvent is something that happens to a slot.
type leaseEvent int

const (
	slotReserved   leaseEvent = iota // a START or claim begins
	claimAbandoned                   // the START or claim ended without installing a lease
	leaseInstalled                   // the START or claim won the lease
	executionBegun                   // the run's goroutine takes the slot, before it registers
	executionEnded                   // the run's goroutine returns, after it deregisters
	leaseLost                        // the lease went without a release: lost, fenced or finished
	releaseBegun                     // a release starts
	releaseEnded                     // the release is done, or its retry timer fired
)

// on returns the state ev moves st to, and false for an event st has no use for: a cleanup
// that arrives after its phase has passed changes nothing. It is the only place a slot's state
// is decided.
func (st leaseState) on(ev leaseEvent) (leaseState, bool) {
	switch st {
	case leaseFree:
		if ev == slotReserved {
			return leaseClaiming, true
		}
	case leaseClaiming:
		switch ev {
		case leaseInstalled:
			return leaseHeld, true
		case claimAbandoned:
			return leaseFree, true
		}
	case leaseHeld:
		switch ev {
		case executionBegun:
			return leaseExecuting, true
		case releaseBegun:
			return leaseReleasing, true
		case leaseLost:
			return leaseFree, true
		}
	case leaseExecuting:
		switch ev {
		case executionEnded:
			return leaseHeld, true
		case releaseBegun:
			return leaseReleasingUnwinding, true
		case leaseLost:
			return leaseUnwinding, true
		}
	case leaseUnwinding:
		if ev == executionEnded {
			return leaseFree, true
		}
	case leaseReleasing:
		if ev == releaseEnded {
			return leaseFree, true
		}
	case leaseReleasingUnwinding:
		switch ev {
		case executionEnded:
			return leaseReleasing, true
		case releaseEnded:
			return leaseUnwinding, true
		}
	}
	return st, false
}

// An acquisition starts as a reservation. Installation sets leaseEpoch and
// queue once, before publishing the token to the dispatcher or heartbeat.
type acquisition struct {
	version    ulid.ULID
	leaseEpoch int64
	queue      string
}

func (a *acquisition) fence() FencingToken {
	return FencingToken{RunVersion: a.version, LeaseEpoch: a.leaseEpoch}
}

func acquisitionOf(f fenceable) *acquisition {
	token, _ := f.(*acquisition)
	return token
}

type lease struct {
	state leaseState
	token *acquisition

	// deletedSignals are consumed signals whose markers this node has deleted, so the manifest
	// need not keep their IDs: the next COMPLETE drops them from consumed_signals. They go with
	// the lease, since only the lease holder writes the manifest: advance drops them when the
	// lease is no longer held.
	deletedSignals []string
}

// advance applies ev to the slot token owns and reports whether it did: every change to a slot's
// state goes through here. An event from another acquisition, or one the slot's state has no use
// for, changes nothing.
func (s *objectStore) advance(token *acquisition, ev leaseEvent) bool {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	return s.advanceLocked(token, ev)
}

func (s *objectStore) advanceLocked(token *acquisition, ev leaseEvent) bool {
	l := s.leases[token.version]
	if l.state != leaseFree && l.token != token {
		return false
	}
	next, ok := l.state.on(ev)
	if !ok {
		return false
	}
	if next == leaseFree {
		delete(s.leases, token.version)
		return true
	}
	l.state, l.token = next, token
	if !next.held() {
		l.deletedSignals = nil
	}
	s.leases[token.version] = l
	return true
}

// checkFence returns ErrLeaseLost unless the manifest still records this node as owner at the
// epoch it claimed with. The epoch is the fencing token: a stale owner whose lease was taken
// over fails this check on every manifest CAS, no matter what its local clock believes.
//
// An archived run's compact record has no owner to check, and no caller's write belongs on it: the
// run finished, and that is the answer.
func (s *objectStore) checkFence(m *fsmv1.RunManifest, leaseEpoch int64) error {
	if manifestArchived(m) {
		return errRunSettled
	}
	if m.GetOwnerNode() != s.node || m.GetLeaseEpoch() != leaseEpoch {
		return ErrLeaseLost
	}
	return nil
}

func (l lease) holds(token *acquisition) bool {
	return l.state.held() && l.token == token
}

func (s *objectStore) holds(f fenceable) bool {
	token := acquisitionOf(f)
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	return token != nil && s.leases[token.version].holds(token)
}

func acquisitionFor(run Run) *acquisition {
	token := acquisitionOf(run.token)
	if token == nil || token.version != run.StartVersion {
		return nil
	}
	return token
}

// ownedByQueue groups the acquisitions this node holds admitted-queue leases on by queue name, for
// the piggybacked queue-roster heartbeat.
func (s *objectStore) ownedByQueue() map[string][]*acquisition {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	byQueue := map[string][]*acquisition{}
	for _, l := range s.leases {
		if !l.state.held() || l.token.queue == "" {
			continue
		}
		byQueue[l.token.queue] = append(byQueue[l.token.queue], l.token)
	}
	return byQueue
}

// noteDeletedSignals records consumed signals whose markers this node deleted, for the next
// COMPLETE to prune from the manifest. A run whose lease is gone has nothing to prune.
func (s *objectStore) noteDeletedSignals(token *acquisition, ids []string) {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	l := s.leases[token.version]
	if !l.holds(token) {
		return
	}
	l.deletedSignals = append(l.deletedSignals, ids...)
	s.leases[token.version] = l
}

// deletedSignals returns the consumed signals whose markers this node has deleted.
func (s *objectStore) deletedSignals(token *acquisition) []string {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	l := s.leases[token.version]
	if !l.holds(token) {
		return nil
	}
	return slices.Clone(l.deletedSignals)
}

// forgetDeletedSignals drops ids from the run's deleted signals once the manifest no longer keeps
// them.
func (s *objectStore) forgetDeletedSignals(token *acquisition, ids []string) {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	l := s.leases[token.version]
	if !l.holds(token) {
		return
	}
	l.deletedSignals = withoutIDs(l.deletedSignals, ids)
	s.leases[token.version] = l
}

// beginExecution takes the slot for the run's goroutine, and refuses a lease this node does not
// hold or whose run a goroutine is already executing.
func (s *objectStore) beginExecution(f fenceable) bool {
	token := acquisitionOf(f)
	return token != nil && s.advance(token, executionBegun)
}

// endExecution gives the goroutine's hold back. A lease still held stays held: the goroutine of
// a run stopped at shutdown returns before Close releases it.
func (s *objectStore) endExecution(f fenceable) {
	token := acquisitionOf(f)
	if token == nil {
		return
	}
	s.advance(token, executionEnded)
}

func (s *objectStore) snapshotOwned() map[ulid.ULID]*acquisition {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	owned := make(map[ulid.ULID]*acquisition, len(s.leases))
	for version, l := range s.leases {
		if l.state.held() {
			owned[version] = l.token
		}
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
func (s *objectStore) forEachOwned(fn func(token *acquisition)) {
	var (
		sem = make(chan struct{}, scanFanout)
		wg  sync.WaitGroup
	)
	for _, token := range s.snapshotOwned() {
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			fn(token)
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
	s.forEachOwned(func(token *acquisition) {
		version := token.version
		_, err := s.casManifest(ctx, version, func(m *fsmv1.RunManifest) error {
			if manifestTerminal(m) {
				return errRunSettled
			}
			if !s.holds(token) {
				return ErrLeaseLost
			}
			if err := s.checkFence(m, token.leaseEpoch); err != nil {
				return err
			}
			m.LeaseExpiry = time.Now().Add(s.cfg.leaseTimeout()).UnixMilli()
			return nil
		})
		switch {
		case err == nil:
			s.instruments.leaseRenewal(ctx, "extended")
		case errors.Is(err, errRunSettled):
			s.advance(token, leaseLost)
		case errors.Is(err, ErrLeaseLost), errors.Is(err, ErrFsmNotFound):
			// The lease was lost only if this ends it: one this node gave up, or found lost in an
			// append, while the pass was under way has ended already.
			if s.advance(token, leaseLost) {
				s.instruments.leaseRenewal(ctx, "lost")
				s.logger.WarnContext(ctx, "run lease lost", "error", err, versionAttr(version))
			}
		case errors.Is(err, context.Canceled):
			// Shutdown mid-pass; Close releases the leases.
		default:
			s.logger.ErrorContext(ctx, "failed to extend lease", "error", err, versionAttr(version))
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

func (s *objectStore) reserveClaim(version ulid.ULID) *acquisition {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	// Asked of the table before the token is allocated: a pass refuses every run this node
	// already has a slot for.
	if _, free := s.leases[version].state.on(slotReserved); !free {
		return nil
	}
	r := &acquisition{version: version}
	s.advanceLocked(r, slotReserved)
	return r
}

func (s *objectStore) reserved(r *acquisition) bool {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	l := s.leases[r.version]
	return l.state == leaseClaiming && l.token == r
}

func (s *objectStore) installLease(r *acquisition, leaseEpoch int64, queue string) bool {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	if !s.advanceLocked(r, leaseInstalled) {
		return false
	}
	r.leaseEpoch, r.queue = leaseEpoch, queue
	return true
}

// claimManifest reserves the run against same-store competitors then takes ownership via manifest
// CAS — the non-queued claim path. A queued run reserves and claims through claimQueued, which
// interposes queue admission between the reservation and the manifest CAS.
func (s *objectStore) claimManifest(ctx context.Context, version ulid.ULID) (*activeResource, error) {
	r := s.reserveClaim(version)
	if r == nil {
		return nil, errClaimLost
	}
	defer s.advance(r, claimAbandoned)
	m, err := s.claimReserved(ctx, r, "", s.claimable)
	if err != nil {
		return nil, err
	}
	resource := manifestResource(version, m)
	resource.token = r
	return resource, nil
}

// claimPending is claimManifest for a run no node has started, the only run a cancel may settle: a
// run that has started belongs to whichever node takes it over, which applies the cancel through
// its context and runs its finalizers, so a manifest past PENDING is refused with errClaimLost.
func (s *objectStore) claimPending(ctx context.Context, version ulid.ULID) (*acquisition, error) {
	r := s.reserveClaim(version)
	if r == nil {
		return nil, errClaimLost
	}
	defer s.advance(r, claimAbandoned)
	if _, err := s.claimReserved(ctx, r, "", s.unstarted); err != nil {
		return nil, err
	}
	return r, nil
}

// unstarted reports whether a claimable manifest records a run no node has started.
func (s *objectStore) unstarted(m *fsmv1.RunManifest, now time.Time) bool {
	return m.GetStatus() == fsmv1.RunState_RUN_STATE_PENDING && s.claimable(m, now)
}

// Recheck both the local reservation and the durable claim condition on each CAS attempt.
func (s *objectStore) claimReserved(ctx context.Context, r *acquisition, queue string, may func(*fsmv1.RunManifest, time.Time) bool) (*fsmv1.RunManifest, error) {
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
//
// A type whose scan storage failed ends the pass, which holds up this node's heartbeat and the
// dispatch of what it has claimed: storage that fails slowly must not do so once per type. The next
// pass begins with the type after it, so one that fails every time starves no other.
func (s *objectStore) claimRuns(ctx context.Context, keys []fsmKey) ([]claimedRun, error) {
	registered := keySet(keys)

	var claimed []claimedRun
	types := resourceTypes(keys)
	for _, typeName := range startAfter(types, s.failedScan.Load()) {
		runs, err := s.claimLocks(ctx, typeName, registered)
		if err != nil {
			// A Resume of one FSM is not a pass, and must not move where the next one begins.
			if len(types) > 1 {
				s.failedScan.Store(&typeName)
			}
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

// startAfter is the sorted types, beginning with the one after last and coming round to it at the end.
func startAfter(types []string, last *string) []string {
	if last == nil {
		return types
	}
	i, found := slices.BinarySearch(types, *last)
	if found {
		i++
	}
	return slices.Concat(types[i:], types[:i])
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

	resource, err := s.claimManifest(ctx, e.version)
	switch {
	case errors.Is(err, errClaimLost), errors.Is(err, ErrFsmNotFound):
		return claimedRun{}, false
	case err != nil:
		s.logger.ErrorContext(ctx, "failed to claim run", "error", err, versionAttr(e.version))
		return claimedRun{}, false
	}

	return claimedRun{key: key, resource: resource}, true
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
	defer s.advance(r, claimAbandoned)
	switch admitted, err := s.admitQueued(ctx, queue, e.version); {
	case err != nil:
		s.logger.ErrorContext(ctx, "failed to admit queued run", "error", err, versionAttr(e.version), "queue", queue)
		return claimedRun{}, false
	case !admitted:
		return claimedRun{}, false
	}

	manifest, err := s.claimReserved(ctx, r, queue, s.claimable)
	if err == nil {
		resource := manifestResource(e.version, manifest)
		resource.token = r
		return claimedRun{key: key, resource: resource}, true
	}
	if !s.reserved(r) {
		return claimedRun{}, false
	}
	// Shutdown can cancel the claim, so release the slot on a fresh context.
	releaseCtx, cancel := context.WithTimeout(context.Background(), leaseReleaseTimeout)
	defer cancel()
	s.releaseQueued(releaseCtx, queue, e.version)
	if !errors.Is(err, errClaimLost) && !errors.Is(err, ErrFsmNotFound) {
		s.logger.ErrorContext(ctx, "failed to claim queued run", "error", err, versionAttr(e.version))
	}
	return claimedRun{}, false
}

// Keep the local slot through both releases so a successor cannot reuse
// a roster admission while this operation can still remove it.
func (s *objectStore) beginRelease(token *acquisition) bool {
	return s.advance(token, releaseBegun)
}

// releaseLease gives token's lease back: the manifest first, then the queue admission, then the
// slot, which stays taken for retryAfter so this node does not claim the run again at once.
func (s *objectStore) releaseLease(ctx context.Context, token *acquisition, retryAfter time.Duration) {
	settled, began := s.releaseManifest(ctx, token)
	if !began {
		return
	}
	s.endRelease(ctx, token, settled, retryAfter)
}

// releaseManifest begins token's release and clears the manifest's owner under the fence. It
// reports whether the release was this call's to begin, and hands back the manifest when the run
// turned out to be finished: nothing is written to it then. The caller of a release that began
// ends it, with endRelease unless the queue admission is someone else's to free.
func (s *objectStore) releaseManifest(ctx context.Context, token *acquisition) (settled *fsmv1.RunManifest, began bool) {
	if !s.beginRelease(token) {
		return nil, false
	}

	manifest, err := s.casManifest(ctx, token.version, func(m *fsmv1.RunManifest) error {
		if manifestTerminal(m) {
			return errManifestNoChange
		}
		if err := s.checkFence(m, token.leaseEpoch); err != nil {
			return err
		}
		m.OwnerNode = ""
		m.LeaseExpiry = 0
		return nil
	})
	if err != nil && !errors.Is(err, ErrLeaseLost) && !errors.Is(err, ErrFsmNotFound) {
		s.logger.ErrorContext(ctx, "failed to release lease", "error", err, versionAttr(token.version))
	}
	if !manifestTerminal(manifest) {
		return nil, true
	}
	return manifest, true
}

// endRelease ends a release that releaseManifest began: the captured queue admission is freed
// before the slot, so a local retry cannot reuse it, and the slot is kept for retryAfter. A
// settled run is claimable by nobody, so there is no retry to pace.
func (s *objectStore) endRelease(ctx context.Context, token *acquisition, settled *fsmv1.RunManifest, retryAfter time.Duration) {
	if token.queue != "" {
		if err := s.releaseQueued(ctx, token.queue, token.version); err != nil {
			s.logger.ErrorContext(ctx, "failed to release queue slot", "error", err, versionAttr(token.version), "queue", token.queue)
		}
	}
	if settled == nil && retryAfter > 0 {
		time.AfterFunc(retryAfter, func() { s.advance(token, releaseEnded) })
		return
	}
	s.advance(token, releaseEnded)
}

// finishRetryInterval is how long a node leaves a run whose FINISH it could not confirm before
// claiming it again: one heartbeat period, randomized by half either way. Shorter than a failed
// resume's, because the failure is storage's and passes, and long enough to be a new attempt
// rather than the same blip casManifest already retried through. Peers are not held back at all.
func (s *objectStore) finishRetryInterval() time.Duration {
	period := s.cfg.heartbeatPeriod()
	return spread(period, period/2)
}

// endSettled ends the lease on a run this node has no more to do for, one that another FINISH
// settled or whose manifest is gone, and frees the queue admission that went with it. There is
// nothing to release on the manifest and no retry to pace: such a run is claimable by nobody.
// A winner frees the same roster entry at its own cleanup, so only the caller that ended the
// lease pays for the request.
func (s *objectStore) endSettled(ctx context.Context, token *acquisition) {
	if !s.advance(token, leaseLost) || token.queue == "" {
		return
	}
	if err := s.releaseQueued(ctx, token.queue, token.version); err != nil {
		s.logger.ErrorContext(ctx, "failed to release queue slot", "error", err, versionAttr(token.version), "queue", token.queue)
	}
}

func (s *objectStore) releaseLeases(ctx context.Context) {
	s.forEachOwned(func(token *acquisition) {
		s.releaseLease(ctx, token, 0)
	})
}
