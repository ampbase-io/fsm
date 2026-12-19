package fsm

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
	"google.golang.org/protobuf/proto"
)

// leaseReleaseTimeout bounds the best-effort lease releases done outside a caller's context
// (shutdown, failed resume).
const leaseReleaseTimeout = 5 * time.Second

// errClaimLost reports that a competitor claimed the run first; the loser simply moves on.
var errClaimLost = errors.New("run claimed by another node")

// leaseState is this node's relationship to a run's lease.
type leaseState int

const (
	leaseClaiming leaseState = iota // claim CAS in flight; reserved against same-store claimers
	leaseExecuting
	leaseUnwinding
	leaseHeld     // lease held at epoch; extended by the heartbeat
	leaseDeferred // released after a failed resume; reserved until the retry timer clears it
)

// acquisition travels with the run, including through a runner wait.
type acquisition struct {
	registration, epoch int64
	epochOnly           bool
}

type reservation struct {
	registration int64
	slot         *admission
}

type lease struct {
	acquisition
	op        *reservation
	execution *execution

	state leaseState

	// queue is the admission queue the run occupies a slot in, or "" for a run not gated by a
	// queue's cluster-wide capacity. It lets the heartbeat refresh (heartbeatQueues) and the
	// release paths find the run's queue roster after the fact.
	queue string
	slot  *admission

	// deletedSignals are consumed signals whose markers this node has deleted, so the manifest
	// need not keep their IDs: the next COMPLETE drops them from consumed_signals. They go with
	// the lease, since only the lease holder writes the manifest.
	deletedSignals []string
}

// checkFence returns ErrLeaseLost unless the manifest still records this node as owner at the
// epoch it claimed with. The epoch is the fencing token: a stale owner whose lease was taken
// over fails this check on every manifest CAS, no matter what its local clock believes.
func (s *objectStore) checkFence(m *fsmv1.RunManifest, epoch acquisition) error {
	if m.GetOwnerNode() != s.node || m.GetLeaseEpoch() != epoch.epoch || m.OwnerEpoch != epoch.registration || epochHeld(m) != epoch.epochOnly {
		return ErrLeaseLost
	}
	return nil
}

// Every CAS retry must still have local authority as well as a matching
// manifest. A release uses checkFence alone because it already retired the slot.
func (s *objectStore) checkAuthority(v ulid.ULID, m *fsmv1.RunManifest, a acquisition) error {
	if !s.owns(v, a) {
		return ErrLeaseLost
	}
	return s.checkFence(m, a)
}

func (l lease) owned() bool { return l.state == leaseHeld || l.state == leaseExecuting }

func (s *objectStore) install(v ulid.ULID, op *reservation, epoch int64, queue string) (acquisition, error) {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	l := s.leases[v]
	if op == nil || l.op != op || l.state != leaseClaiming || op.registration != s.registration {
		return acquisition{}, ErrLeaseLost
	}
	a := acquisition{registration: op.registration, epoch: epoch, epochOnly: s.epochOnly}
	s.leases[v] = lease{state: leaseHeld, acquisition: a, queue: queue, slot: op.slot}
	return a, nil
}

func (s *objectStore) abandon(v ulid.ULID, op *reservation) {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	if l := s.leases[v]; op != nil && l.op == op {
		delete(s.leases, v)
	}
}

// ownedByQueue groups the run versions this node holds admitted-queue leases on by queue name, for
// the piggybacked queue-roster heartbeat.
func (s *objectStore) ownedByQueue() map[string]map[ulid.ULID]*admission {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	byQueue := map[string]map[ulid.ULID]*admission{}
	for version, l := range s.leases {
		if !l.owned() || l.queue == "" {
			continue
		}
		if byQueue[l.queue] == nil {
			byQueue[l.queue] = map[ulid.ULID]*admission{}
		}
		byQueue[l.queue][version] = l.slot
	}
	return byQueue
}

// noteDeletedSignals records consumed signals whose markers this node deleted, for the next
// COMPLETE to prune from the manifest. A run whose lease is gone has nothing to prune.
func (s *objectStore) noteDeletedSignals(version ulid.ULID, a acquisition, ids []string) {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	l := s.leases[version]
	if !l.owned() || l.acquisition != a {
		return
	}
	l.deletedSignals = append(l.deletedSignals, ids...)
	s.leases[version] = l
}

// deletedSignals returns the consumed signals whose markers this node has deleted.
func (s *objectStore) deletedSignals(version ulid.ULID, a acquisition) []string {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	l := s.leases[version]
	if !l.owned() || l.acquisition != a {
		return nil
	}
	return slices.Clone(l.deletedSignals)
}

// forgetDeletedSignals drops ids from the run's deleted signals once the manifest no longer keeps
// them.
func (s *objectStore) forgetDeletedSignals(version ulid.ULID, a acquisition, ids []string) {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	l := s.leases[version]
	if !l.owned() || l.acquisition != a {
		return
	}
	l.deletedSignals = withoutIDs(l.deletedSignals, ids)
	s.leases[version] = l
}

func (s *objectStore) ownedEpoch(version ulid.ULID) (int64, bool) {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	l, ok := s.leases[version]
	if !ok || !l.owned() {
		return 0, false
	}
	return l.epoch, true
}

func (s *objectStore) owns(v ulid.ULID, a acquisition) bool {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	l := s.leases[v]
	return l.owned() && l.acquisition == a
}

// retire revokes authority immediately but pins a running execution until it returns.
func (s *objectStore) retire(v ulid.ULID, a acquisition, deferRetry bool) (lease, bool) {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	l := s.leases[v]
	if !l.owned() || l.acquisition != a {
		return lease{}, false
	}
	switch {
	case l.state == leaseExecuting:
		s.leases[v] = lease{state: leaseUnwinding, execution: l.execution}
	case deferRetry:
		op := &reservation{registration: a.registration}
		s.leases[v] = lease{state: leaseDeferred, op: op}
		time.AfterFunc(withJitter(s.cfg.resumeRetryInterval()), func() { s.abandon(v, op) })
	default:
		delete(s.leases, v)
	}
	return l, true
}

// snapshotOwned returns the held leases and their epochs; mid-claim entries are excluded.
func (s *objectStore) snapshotOwned() map[ulid.ULID]acquisition {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	owned := make(map[ulid.ULID]acquisition, len(s.leases))
	for version, l := range s.leases {
		if !l.owned() {
			continue
		}
		owned[version] = l.acquisition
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
func (s *objectStore) forEachOwned(legacyOnly bool, fn func(version ulid.ULID, epoch acquisition)) {
	var (
		sem = make(chan struct{}, scanFanout)
		wg  sync.WaitGroup
	)
	for version, epoch := range s.snapshotOwned() {
		if legacyOnly && epoch.epochOnly {
			continue
		}
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			fn(version, epoch)
		}()
	}
	wg.Wait()
}

// extendLeases performs one heartbeat pass: every legacy lease has its expiry pushed out under
// the fence, and a lease found lost (stolen, or its run's manifest gone) is dropped from the
// local set — the coordinate loop's sweep then cancels the run it belonged to. Transient
// storage errors keep the lease and retry next tick; liveness only degrades to the lease
// timeout.
func (s *objectStore) extendLeases(ctx context.Context) {
	if !s.enter() {
		return
	}
	defer s.operations.Done()
	s.forEachOwned(true, func(version ulid.ULID, epoch acquisition) {
		_, err := s.casManifest(ctx, version, func(m *fsmv1.RunManifest) error {
			if err := s.checkAuthority(version, m, epoch); err != nil {
				return err
			}
			if manifestTerminal(m) {
				return ErrLeaseLost
			}
			m.LeaseExpiry = s.nextExpiry()
			return nil
		})
		switch {
		case err == nil:
			s.instruments.leaseRenewal(ctx, "extended")
		case errors.Is(err, ErrLeaseLost), errors.Is(err, ErrFsmNotFound):
			s.instruments.leaseRenewal(ctx, "lost")
			s.retire(version, epoch, false)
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

// claimable is the legacy expiry rule, including for an earlier process with the same id.
func (s *objectStore) claimable(m *fsmv1.RunManifest, now time.Time) bool {
	return !manifestTerminal(m) && !epochHeld(m) && (m.OwnerNode == "" || now.UnixMilli() > m.LeaseExpiry)
}

// reserveClaim serializes same-store claimers on a run: only one goroutine may be mid-claim,
// and a run already held or mid-claim is never re-claimed. Without it, a caller-invoked
// Resume racing the claim tick could claim the run twice (the winner's lease is recorded only
// after its CAS returns), dispatching it twice.
func (s *objectStore) reserveClaim(version ulid.ULID) *reservation {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	if _, ok := s.leases[version]; ok || s.registration == 0 || s.closing {
		return nil
	}
	op := &reservation{registration: s.registration}
	s.leases[version] = lease{state: leaseClaiming, op: op}
	return op
}

// claimManifest reserves the run against same-store competitors then takes ownership via manifest
// CAS — the non-queued claim path. A queued run reserves and claims through claimQueued, which
// interposes queue admission between the reservation and the manifest CAS.
func (s *objectStore) claimManifest(ctx context.Context, version ulid.ULID) (*fsmv1.RunManifest, error) {
	op := s.reserveClaim(version)
	if op == nil {
		return nil, errClaimLost
	}
	return s.claimIf(ctx, op, version, "", nil, false)
}

// claimPending is claimManifest for a run no node has started, the only run a cancel may settle: a
// run that has started belongs to whichever node takes it over, which applies the cancel through
// its context and runs its finalizers, so a manifest past PENDING is refused with errClaimLost.
func (s *objectStore) claimPending(ctx context.Context, version ulid.ULID) (*fsmv1.RunManifest, error) {
	op := s.reserveClaim(version)
	if op == nil {
		return nil, errClaimLost
	}
	return s.claimIf(ctx, op, version, "", nil, true)
}

// A death verdict belongs only to the observed ownership. A CAS retry
// cannot transfer it to another format, incarnation or acquisition.
func (s *objectStore) claimIf(ctx context.Context, op *reservation, version ulid.ULID, queue string, observed *fsmv1.RunManifest, pending bool) (*fsmv1.RunManifest, error) {
	var attempted *fsmv1.RunManifest
	reconciled := errors.New("claim already committed")
	manifest, err := s.casManifest(ctx, version, func(m *fsmv1.RunManifest) error {
		if manifestTerminal(m) || pending && m.Status != fsmv1.RunState_RUN_STATE_PENDING || s.currentEpoch() != op.registration {
			return errClaimLost
		}
		if attempted != nil && proto.Equal(m, attempted) {
			return reconciled
		}
		if observed == nil {
			if !s.mayTake(ctx, m, op.registration) {
				return errClaimLost
			}
			observed = proto.Clone(m).(*fsmv1.RunManifest)
		}
		if m.OwnerNode != observed.OwnerNode || manifestToken(m) != manifestToken(observed) {
			return errClaimLost
		}
		if !epochHeld(m) && !s.claimable(m, time.Now()) {
			return errClaimLost
		}
		m.OwnerNode = s.node
		m.OwnerEpoch = op.registration
		m.LeaseExpiry = s.acquisitionExpiry()
		m.LeaseEpoch++
		attempted = m
		return nil
	})
	if errors.Is(err, reconciled) {
		manifest, err = attempted, nil
	}
	if err != nil {
		if errors.Is(err, errClaimLost) {
			s.instruments.leaseRenewal(ctx, "claim_lost")
		}
		s.abandon(version, op)
		return nil, err
	}
	s.instruments.leaseRenewal(ctx, "claimed")
	if _, err := s.install(version, op, manifest.GetLeaseEpoch(), queue); err != nil {
		return nil, err
	}
	return manifest, nil
}

// claimRuns claims every eligible run of the given FSMs and returns them paired with the FSM
// that will resume each. This is the object backend's work-acquisition path: pending,
// released, and expired-lease runs are all obtained here, whether through the periodic claim
// pass or a caller-invoked Resume. One lock scan per distinct resource type serves every
// action registered on it; failures on individual runs are logged and skipped so one bad
// manifest cannot block the rest.
func (s *objectStore) claimRuns(ctx context.Context, keys []fsmKey) ([]claimedRun, error) {
	if !s.enter() {
		return nil, ErrShutdown
	}
	defer s.operations.Done()
	registered := keySet(keys)

	var claimed []claimedRun
	for _, typeName := range resourceTypes(keys) {
		runs, err := s.claimLocks(ctx, typeName, registered)
		if err != nil {
			if len(claimed) == 0 {
				return nil, err
			}
			return claimed, &partialClaimError{cause: err}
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

// claimEntry reserves before judging liveness or touching a queue.
func (s *objectStore) claimEntry(ctx context.Context, key fsmKey, e lockEntry) (claimedRun, bool) {
	op := s.reserveClaim(e.version)
	if op == nil {
		return claimedRun{}, false
	}
	defer s.abandon(e.version, op)
	if !s.mayTake(ctx, e.manifest, op.registration) {
		return claimedRun{}, false
	}
	if queue := admissionQueue(e.manifest); queue != "" {
		return s.claimQueued(ctx, key, e, queue, op)
	}
	manifest, err := s.claimIf(ctx, op, e.version, "", e.manifest, false)
	switch {
	case errors.Is(err, errClaimLost), errors.Is(err, ErrFsmNotFound):
		return claimedRun{}, false
	case err != nil:
		s.logger.ErrorContext(ctx, "failed to claim run", "error", err, versionAttr(e.version))
		return claimedRun{}, false
	}

	return claimedRun{key: key, resource: manifestResource(e.version, manifest)}, true
}

// claimQueued compensates an admission when the manifest race is lost.
func (s *objectStore) claimQueued(ctx context.Context, key fsmKey, e lockEntry, queue string, op *reservation) (claimedRun, bool) {
	op.slot = &admission{registration: op.registration}
	switch admitted, err := s.admit(ctx, queue, e.version, op.slot); {
	case err != nil:
		s.abandon(e.version, op)
		s.logger.ErrorContext(ctx, "failed to admit queued run", "error", err, versionAttr(e.version), "queue", queue)
		return claimedRun{}, false
	case !admitted:
		s.abandon(e.version, op)
		return claimedRun{}, false
	}

	manifest, err := s.claimIf(ctx, op, e.version, queue, e.manifest, false)
	if err != nil {
		// Release on a fresh context: a claim canceled by shutdown leaves ctx canceled, and the
		// compensating release must still land or the admitted slot leaks until its heartbeat goes
		// stale (this run was never tracked as held, so Close's lease sweep won't free it).
		releaseCtx, cancel := context.WithTimeout(context.Background(), leaseReleaseTimeout)
		s.releaseAdmission(releaseCtx, queue, e.version, op.slot)
		cancel()
		if !errors.Is(err, errClaimLost) && !errors.Is(err, ErrFsmNotFound) {
			s.logger.ErrorContext(ctx, "failed to claim queued run", "error", err, versionAttr(e.version))
		}
		return claimedRun{}, false
	}

	return claimedRun{key: key, resource: manifestResource(e.version, manifest)}, true
}

// releaseLease clears this node's ownership under the fence so peers can claim the run
// immediately. The epoch is left unchanged; a concurrent claimant's new lease fails the fence
// check and is left intact. Best-effort: an unreleased lease just waits out its expiry.
func (s *objectStore) releaseLease(ctx context.Context, version ulid.ULID, epoch acquisition) {
	l, ok := s.retire(version, epoch, false)
	if ok {
		s.releaseRetired(ctx, version, l)
	}
}

func (s *objectStore) releaseRetired(ctx context.Context, version ulid.ULID, l lease) {
	epoch, queue := l.acquisition, l.queue
	_, err := s.casManifest(ctx, version, func(m *fsmv1.RunManifest) error {
		if err := s.checkFence(m, epoch); err != nil {
			return err
		}
		if manifestTerminal(m) {
			return ErrLeaseLost
		}
		m.OwnerNode = ""
		m.OwnerEpoch = 0
		m.LeaseExpiry = 0
		return nil
	})
	if err != nil && !errors.Is(err, ErrLeaseLost) && !errors.Is(err, ErrFsmNotFound) {
		s.logger.ErrorContext(ctx, "failed to release lease", "error", err, versionAttr(version))
	}

	// Free the queue slot alongside the lease so a peer re-admits immediately rather than waiting
	// out the roster heartbeat timeout — the graceful-shutdown (Close) and failed-resume
	// (ForgetRun) paths, where the released job's heartbeat is otherwise still fresh.
	if queue != "" {
		if rerr := s.releaseAdmission(ctx, queue, version, l.slot); rerr != nil {
			s.logger.ErrorContext(ctx, "failed to release queue slot", "error", rerr, versionAttr(version), "queue", queue)
		}
	}
}

func (s *objectStore) releaseLeases(ctx context.Context) {
	s.forEachOwned(false, func(version ulid.ULID, epoch acquisition) {
		if !epoch.epochOnly {
			s.releaseLease(ctx, version, epoch)
			return
		}
		// The single shutdown fence releases these manifests together. Roster
		// accounting still requires individual conditional releases.
		if l, ok := s.retire(version, epoch, false); ok && l.slot != nil {
			if err := s.releaseAdmission(ctx, l.queue, version, l.slot); err != nil {
				s.logger.ErrorContext(ctx, "failed to release queue admission", "error", err, versionAttr(version))
			}
		}
	})
}

func manifestToken(m *fsmv1.RunManifest) acquisition {
	return acquisition{registration: m.OwnerEpoch, epoch: m.LeaseEpoch, epochOnly: epochHeld(m)}
}

type execution struct{ version ulid.ULID }

// dispatch commits both registrations together, after any queue or delay wait.
// Always acquire the manager lock first. No callbacks or I/O under either lock.
func (m *Manager) dispatch(run Run, x *execution, h runHandle) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s, ok := m.store.(*objectStore); ok {
		s.leaseMu.Lock()
		defer s.leaseMu.Unlock()
		l := s.leases[x.version]
		if _, busy := m.running[x.version]; s.closing || busy || l.state != leaseHeld || l.acquisition != run.token {
			return false
		}
		l.state = leaseExecuting
		l.execution = x
		s.leases[x.version] = l
	}
	m.running[x.version] = h
	return true
}

func (m *Manager) endExecution(run Run, x *execution) {
	if h, ok := m.executing(x.version); !ok || h.execution != x {
		return
	}
	s, object := m.store.(*objectStore)
	if object && s.enter() {
		defer s.operations.Done()
		ctx, cancel := context.WithTimeout(context.Background(), leaseReleaseTimeout)
		defer cancel()
		s.releaseLease(ctx, x.version, run.token)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.running[x.version].execution != x {
		return
	}
	if object {
		s.leaseMu.Lock()
		defer s.leaseMu.Unlock()
		if l := s.leases[x.version]; l.execution == x {
			if l.state == leaseExecuting {
				// Shutdown owns the final release once admission has closed.
				l.state = leaseHeld
				l.execution = nil
				s.leases[x.version] = l
			} else {
				delete(s.leases, x.version)
			}
		}
	}
	delete(m.running, x.version)
}

// acquisitionExpiry applies only to new ownership. Existing ownership
// is interpreted using the manifest, independently of the writer setting.
func (s *objectStore) acquisitionExpiry() int64 {
	if s.epochOnly {
		return leaseUnderEpoch
	}
	return s.nextExpiry()
}
