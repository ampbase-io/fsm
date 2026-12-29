package fsm

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"math"
	"slices"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/cenkalti/backoff/v4"
	"github.com/oklog/ulid/v2"
)

// leaseReleaseTimeout bounds the best-effort lease releases done outside a caller's context
// (shutdown, failed resume).
const leaseReleaseTimeout = 5 * time.Second

// errClaimLost reports that a competitor claimed the run first; the loser simply moves on.
var errClaimLost = errors.New("run claimed by another node")

// errOwnerUnjudged is a claim that met an owner its pass has no verdict on: the verdict costs
// requests, which a manifest mutation does not send.
type errOwnerUnjudged struct{ owner owner }

func (e *errOwnerUnjudged) Error() string {
	return fmt.Sprintf("no verdict on node %s at epoch %d", e.owner.node, e.owner.epoch)
}

// errOwnershipInvalid is a manifest whose ownership no part of the protocol writes.
type errOwnershipInvalid struct {
	run    Run
	reason string
}

func (e *errOwnershipInvalid) Error() string { return e.reason }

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

// held reports whether the lease is this node's: what a fenced write is checked against.
func (st leaseState) held() bool {
	return st == leaseHeld || st == leaseExecuting
}

// running reports whether the run's goroutine has yet to return.
func (st leaseState) running() bool {
	return st == leaseExecuting || st == leaseUnwinding || st == leaseReleasingUnwinding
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

// An acquisition starts as a reservation, under the node's registration at that moment: the one
// its manifest write names, whatever has become of it by then. Installation sets leaseEpoch and
// queue once, before publishing the token to the dispatcher or heartbeat.
type acquisition struct {
	version      ulid.ULID
	registration *registration
	leaseEpoch   int64
	queue        string

	// admission is the identity of the run's entry on its queue's roster, or nil when it has none
	// and no write that would add one can still land. It is recorded before that write is sent
	// (leaseMu).
	admission []byte

	knownObjects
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
	if next == leaseFree || next == leaseUnwinding {
		token.retire()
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

// checkFence returns ErrLeaseLost unless the manifest still records token's acquisition: this
// node, the registration it was made under, and its lease epoch. A stale owner whose run was taken
// over fails this check on every manifest CAS, no matter what its local clock believes. So does one
// whose manifest is no longer valid, of another storage generation say: its owner may not write over
// it any more than a claim may, and gives the run up. No node takes it until an operator repairs it.
// A finished run is not asked: no owner writes over one, and what it records of its end stands.
//
// An archived run's compact record has no owner to check, and no caller's write belongs on it: the
// run finished, and that is the answer.
func (s *objectStore) checkFence(m *fsmv1.RunManifest, token *acquisition) error {
	if manifestArchived(m) {
		return errRunSettled
	}
	if !manifestTerminal(m) {
		if err := checkOwnership(token.version, m); err != nil {
			return fmt.Errorf("%w: %w", ErrLeaseLost, err)
		}
	}
	if ownerOf(m) != s.ownerUnder(token) || m.GetLeaseEpoch() != token.leaseEpoch {
		s.heedOwner(m, token)
		return ErrLeaseLost
	}
	return nil
}

// heedOwner has the renewal run now if the manifest of a run token took names another owner. Only the
// end of the registration lets anyone take the run, and it ends for every run of this node's, not for
// this one alone. A manifest is evidence of that and no more: the renewal asks the node's record, and
// nothing here waits for it. An owner nobody writes says nothing, and an archived record names none.
func (s *objectStore) heedOwner(m *fsmv1.RunManifest, token *acquisition) {
	if manifestArchived(m) || invalidOwnership(m) != "" || ownerOf(m) == s.ownerUnder(token) {
		return
	}
	signal(s.renewSoon)
}

// ownerUnder is the owner a manifest names for a run token acquired.
func (s *objectStore) ownerUnder(token *acquisition) owner {
	return owner{node: s.node, epoch: token.registration.epoch}
}

func ownerOf(m *fsmv1.RunManifest) owner {
	return owner{node: m.GetOwnerNode(), epoch: m.GetOwnerEpoch()}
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

// byQueue groups the acquisitions that went through a queue's admission by queue name: one roster
// write serves all of a queue's.
func byQueue(tokens iter.Seq[*acquisition]) map[string][]*acquisition {
	grouped := map[string][]*acquisition{}
	for token := range tokens {
		if token.queue == "" {
			continue
		}
		grouped[token.queue] = append(grouped[token.queue], token)
	}
	return grouped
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
	if token == nil {
		return false
	}
	if s.advance(token, executionBegun) {
		return true
	}
	s.leaveLost(token)
	return false
}

// endExecution gives the goroutine's hold back. A lease still held stays held: the goroutine of
// a run stopped at shutdown returns before Close releases it. One that was lost has kept its queue
// slot until now, while the run could still be executing.
func (s *objectStore) endExecution(f fenceable) {
	token := acquisitionOf(f)
	if token == nil {
		return
	}
	s.advance(token, executionEnded)
	// After the event, not before: a lease lost in between would be taken for one still held.
	s.leaveLost(token)
	if epoch := token.registration.epoch; s.currentRegistration() == nil && !s.returning(epoch) && !s.draining(epoch) {
		// The last run a new registration waited for.
		signal(s.renewSoon)
	}
}

// leaveLost gives back the queue admission of a lease that ended with nobody to release it. While
// the node's registration stands nobody else may.
func (s *objectStore) leaveLost(token *acquisition) {
	if token.queue == "" || s.admissionOf(token) == nil || s.holds(token) || s.begin() != nil {
		return
	}
	defer s.end()
	s.leaveUnclaimed(token.queue, token)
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

// endFenced ends the lease of a run whose manifest refused this node's write with err. Its queue slot
// is the next owner's, except that a run no node can take has none: this node gives it back.
func (s *objectStore) endFenced(ctx context.Context, token *acquisition, err error) {
	if _, invalid := errors.AsType[*errOwnershipInvalid](err); invalid {
		s.endSettled(ctx, token)
		return
	}
	s.advance(token, leaseLost)
}

// maxLeaseEpoch is the last a claim may write, so that no claim raises one past what can be stored.
const maxLeaseEpoch = math.MaxInt64 - 1

// invalidOwnership says what is wrong with a manifest's ownership, or nothing. The owner's two
// fields are one value, and a run of another generation is not this store's to read.
func invalidOwnership(m *fsmv1.RunManifest) string {
	switch o := ownerOf(m); {
	case m.GetGeneration() != storageGeneration:
		return fmt.Sprintf("manifest is of storage generation %d", m.GetGeneration())
	case o.epoch < 0:
		return fmt.Sprintf("owner epoch %d", o.epoch)
	case o.node != "" && o.epoch == 0:
		return fmt.Sprintf("owner %s without an epoch", o.node)
	case o.node == "" && o.epoch != 0:
		return fmt.Sprintf("owner epoch %d without a node", o.epoch)
	case m.GetLeaseEpoch() < 0 || m.GetLeaseEpoch() > maxLeaseEpoch:
		return fmt.Sprintf("lease epoch %d", m.GetLeaseEpoch())
	}
	return ""
}

// checkOwnership is an *errOwnershipInvalid if the manifest's ownership is not one the protocol
// writes. Whoever meets one leaves the manifest as it is.
func checkOwnership(version ulid.ULID, m *fsmv1.RunManifest) error {
	reason := invalidOwnership(m)
	if reason == "" {
		return nil
	}
	return &errOwnershipInvalid{run: lockedRun(version, m), reason: reason}
}

// claimable reports whether reg may take the run its manifest records, as an error when not: a run
// that is unowned, that reg itself owns with no slot here (reserveClaim's to refuse), or whose
// owner is dead. It sends no request, so it can be asked on every attempt of the claim's CAS: a
// foreign owner has to be in seen, and one that is not is errOwnerUnjudged. Takeover is immediate
// at a death — no grace period; the epochs fence the stale owner (see the RFC's no-grace-period
// trade-off note).
func (s *objectStore) claimable(version ulid.ULID, m *fsmv1.RunManifest, reg *registration, seen verdicts) error {
	if !runnable(m) {
		return errClaimLost
	}
	if err := checkOwnership(version, m); err != nil {
		return err
	}
	if m.GetLeaseEpoch() == maxLeaseEpoch {
		return &errOwnershipInvalid{run: lockedRun(version, m), reason: fmt.Sprintf("lease epoch %d is the last there is", maxLeaseEpoch)}
	}
	return s.ownerOver(ownerOf(m), reg, seen)
}

// ownerOver is claimable's answer to whether anyone alive owns a run, going by the owner its manifest
// names, which is a valid one.
func (s *objectStore) ownerOver(o owner, reg *registration, seen verdicts) error {
	switch {
	case o == owner{}:
		return nil
	case o.node == s.node && o.epoch > reg.epoch:
		// Another process has this node id now, if the node's record says so too.
		signal(s.renewSoon)
		return errClaimLost
	case o.node == s.node:
		// An earlier epoch is dead by this registration's existence.
		return nil
	}
	switch death, judged := seen[o]; {
	case !judged:
		return &errOwnerUnjudged{owner: o}
	case death == nil:
		return errClaimLost
	}
	return nil
}

// mayTake asks claimable of a scanned manifest, judging its owner if the pass has yet to.
func (s *objectStore) mayTake(ctx context.Context, version ulid.ULID, m *fsmv1.RunManifest, seen verdicts) bool {
	reg := s.currentRegistration()
	if reg == nil {
		return false
	}
	err := s.claimable(version, m, reg, seen)
	if unjudged, ok := errors.AsType[*errOwnerUnjudged](err); ok {
		s.judge(ctx, unjudged.owner, seen)
		err = s.claimable(version, m, reg, seen)
	}
	s.reportOwnership(ctx, err)
	return err == nil
}

// reportOwnership reports a run left alone because of what its manifest says of its owner.
func (s *objectStore) reportOwnership(ctx context.Context, err error) {
	if invalid, ok := errors.AsType[*errOwnershipInvalid](err); ok {
		s.violation(ctx, violationOwnership, "run has an invalid owner, leaving it", "reason", invalid.reason, runAttr(invalid.run))
	}
}

// reportUnusableManifest reports what is stored under a run's version and is no record of it.
func (s *objectStore) reportUnusableManifest(ctx context.Context, err error, where ...any) {
	s.violation(ctx, violationOwnership, "manifest is not a usable record of its run, leaving it", append([]any{"error", err}, where...)...)
}

// errSlotTaken refuses a run this node already claims, holds or has yet to let go of.
var errSlotTaken = errors.New("run is already claimed here")

// reserve takes the run's slot for a START or a claim, before it writes anything, and pins the
// registration it proceeds under. The error is errSlotTaken, or why this node takes no run.
func (s *objectStore) reserve(version ulid.ULID) (*acquisition, error) {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	if err := s.refusalLocked(); err != nil {
		return nil, err
	}
	// Asked of the table before the token is allocated: a pass refuses every run this node
	// already has a slot for.
	if _, free := s.leases[version].state.on(slotReserved); !free {
		return nil, errSlotTaken
	}
	r := &acquisition{version: version, registration: s.registration}
	s.advanceLocked(r, slotReserved)
	return r, nil
}

// reserveClaim is reserve for a claim, which passes a refused run over whatever the reason.
func (s *objectStore) reserveClaim(version ulid.ULID) *acquisition {
	r, err := s.reserve(version)
	if err != nil {
		return nil
	}
	return r
}

func (s *objectStore) reserved(r *acquisition) bool {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	l := s.leases[r.version]
	return l.state == leaseClaiming && l.token == r
}

// hasSlot reports whether token still has its run's slot, claiming it or holding the lease. The
// caller holds leaseMu.
func (s *objectStore) hasSlot(token *acquisition) bool {
	l := s.leases[token.version]
	return l.token == token && (l.state == leaseClaiming || l.state.held())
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
func (s *objectStore) claimManifest(ctx context.Context, e lockEntry, seen verdicts) (*activeResource, error) {
	r := s.reserveClaim(e.version)
	if r == nil {
		return nil, errClaimLost
	}
	defer s.advance(r, claimAbandoned)
	r.knowLock(e.key, e.etag)
	m, err := s.claimReserved(ctx, r, "", s.underLock(ctx, e), seen)
	if err != nil {
		return nil, err
	}
	resource := manifestResource(e.version, m)
	resource.token = r
	return resource, nil
}

// claimPending is claimManifest for a run no node has started, the only run a cancel may settle: a
// run that has started belongs to whichever node takes it over, which applies the cancel through
// its context and runs its finalizers, so a manifest past PENDING is refused with errClaimLost.
func (s *objectStore) claimPending(ctx context.Context, version ulid.ULID) (*acquisition, error) {
	r, err := s.reserve(version)
	switch {
	case errors.Is(err, errSlotTaken):
		return nil, errClaimLost
	case err != nil:
		return nil, err
	}
	defer s.advance(r, claimAbandoned)
	if _, err := s.claimReserved(ctx, r, "", unstarted, verdicts{}); err != nil {
		return nil, err
	}
	return r, nil
}

// unstarted reports whether the manifest records a run no node has started.
func unstarted(m *fsmv1.RunManifest) bool {
	return m.GetStatus() == fsmv1.RunState_RUN_STATE_PENDING
}

// runnable is the states a claim may take a run in. Any other is refused, one this version does not
// know included.
func runnable(m *fsmv1.RunManifest) bool {
	return m.GetStatus() == fsmv1.RunState_RUN_STATE_PENDING || m.GetStatus() == fsmv1.RunState_RUN_STATE_RUNNING
}

// underLock reports whether a manifest is still the one the scan held to the run's lock: the claim
// reads it again, and what it reads is what the run is resumed from. One that is not is reported.
func (s *objectStore) underLock(ctx context.Context, e lockEntry) func(*fsmv1.RunManifest) bool {
	return func(m *fsmv1.RunManifest) bool {
		err := s.checkLock(e.lockHold, m)
		if err != nil {
			s.reportUnusableLock(ctx, e.key, err)
		}
		return err == nil
	}
}

// claimReserved takes the run for r and installs the lease. The local reservation and the durable
// claim condition are asked on each CAS attempt, against the manifest that attempt read, so an
// owner that changed meanwhile is judged in its turn.
//
// An attempt that is refused may be refused by its own write, sent again by the client after an
// answer that was lost. The claim has the run then, and stops: one more write would be a second claim
// over the first, and if that went unanswered in its turn it could land after the first was adopted.
func (s *objectStore) claimReserved(ctx context.Context, r *acquisition, queue string, may func(*fsmv1.RunManifest) bool, seen verdicts) (*fsmv1.RunManifest, error) {
	var (
		sent    int64 // the lease epoch of the last write sent, if any
		refused bool  // that write landed, and the run is not to be taken as the manifest is now
	)
	claim := func() (*fsmv1.RunManifest, error) {
		return s.casKnown(ctx, r, func(m *fsmv1.RunManifest) error {
			if !s.reserved(r) {
				return errClaimLost
			}
			if sent != 0 && s.claimedAt(m, r, sent) {
				if refused = !may(m); refused {
					return errClaimLost
				}
				return errManifestNoChange
			}
			// Before the owner is judged: that reads its record and can end it, for a run this
			// claim would not take.
			if !may(m) {
				return errClaimLost
			}
			if err := s.claimable(r.version, m, r.registration, seen); err != nil {
				return err
			}
			m.OwnerNode, m.OwnerEpoch = s.node, r.registration.epoch
			m.LeaseEpoch++
			sent = m.LeaseEpoch
			return nil
		})
	}

	manifest, err := claim()
	for {
		// Every round judges an owner the pass has no verdict on, so this ends.
		unjudged, ok := errors.AsType[*errOwnerUnjudged](err)
		if !ok {
			break
		}
		s.judge(ctx, unjudged.owner, seen)
		if seen[unjudged.owner] == nil {
			err = errClaimLost
			break
		}
		manifest, err = claim()
	}

	switch _, invalid := errors.AsType[*errOwnershipInvalid](err); {
	case invalid:
		err = errClaimLost
	case err == nil:
		if !s.installLease(r, manifest.GetLeaseEpoch(), queue) {
			err = errClaimLost
		}
	case refused:
		if s.installLease(r, sent, queue) {
			ctx, cancel := context.WithTimeout(context.Background(), leaseReleaseTimeout)
			defer cancel()
			s.undoClaim(ctx, r)
		}
	case sent != 0 && !errors.Is(err, errClaimLost) && !errors.Is(err, ErrFsmNotFound):
		manifest, err = s.resolveClaim(r, sent, queue, may, err)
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

// claimedAt reports whether the manifest is what r's claim wrote at leaseEpoch. r has the run's slot,
// so nothing else here can have written its registration as the owner at that epoch.
func (s *objectStore) claimedAt(m *fsmv1.RunManifest, r *acquisition, leaseEpoch int64) bool {
	return !manifestTerminal(m) && invalidOwnership(m) == "" && ownerOf(m) == s.ownerUnder(r) && m.GetLeaseEpoch() == leaseEpoch
}

// resolveClaim settles a claim whose last write, at leaseEpoch, storage did not answer. The manifest
// says whether it landed. If it does not say so, or cannot be read, the write may have landed or may
// yet, and would name a live node that is not running the run: nobody else could take it. That holds
// for a manifest that names this registration at a lower epoch too, which a lease this node has lost
// track of leaves: taken at that epoch, the run would lose its lease to the write still on its way.
// So the claim is installed as though it landed and given back (clearOwner), as is one that landed on
// a manifest that may no longer be taken.
func (s *objectStore) resolveClaim(r *acquisition, leaseEpoch int64, queue string, may func(*fsmv1.RunManifest) bool, cause error) (*fsmv1.RunManifest, error) {
	// A shutdown may be what cut the answer off.
	ctx, cancel := context.WithTimeout(context.Background(), leaseReleaseTimeout)
	defer cancel()

	manifest, _, err := s.getManifest(ctx, r.version)
	switch {
	case err == nil && manifestTerminal(manifest), errors.Is(err, ErrFsmNotFound):
		return nil, cause
	case !s.installLease(r, leaseEpoch, queue):
		return nil, errClaimLost
	case err == nil && s.claimedAt(manifest, r, leaseEpoch) && may(manifest):
		return manifest, nil
	}
	s.undoClaim(ctx, r)
	return nil, cause
}

// undoClaim gives back a claim installed only for that.
func (s *objectStore) undoClaim(ctx context.Context, r *acquisition) {
	rel := s.releaseManifest(ctx, r)
	if !rel.began {
		return
	}
	// The manifest may have taken all the time there was.
	ctx, cancel := context.WithTimeout(context.Background(), leaseReleaseTimeout)
	defer cancel()
	s.endRelease(ctx, r, rel, 0)
}

// claimRuns claims every eligible run of the given FSMs and returns them paired with the FSM
// that will resume each. This is the object backend's work-acquisition path: pending,
// released, and dead nodes' runs are all obtained here, whether through the periodic claim
// pass or a caller-invoked Resume. One lock scan per distinct resource type serves every
// action registered on it; failures on individual runs are logged and skipped so one bad
// manifest cannot block the rest.
//
// A type whose scan storage failed ends the pass, which holds up the coordination loop's heartbeat and
// the dispatch of what the pass has claimed: storage that fails slowly must not do so once per type.
// The next pass begins with the type after it, so one that fails every time starves no other.
func (s *objectStore) claimRuns(ctx context.Context, keys []fsmKey) ([]claimedRun, error) {
	if err := s.begin(); err != nil {
		return nil, err
	}
	defer s.end()
	if err := s.refusal(); err != nil {
		return nil, err
	}
	registered, seen := keySet(keys), verdicts{}

	var claimed []claimedRun
	types := resourceTypes(keys)
	for _, typeName := range startAfter(types, s.failedScan.Load()) {
		runs, err := s.claimLocks(ctx, typeName, registered, seen)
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
func (s *objectStore) claimLocks(ctx context.Context, typeName string, registered map[fsmKey]struct{}, seen verdicts) ([]claimedRun, error) {
	entries, err := s.scanLocks(ctx, s.lockPrefix(typeName))
	if err != nil {
		return nil, err
	}

	// At most one claim per lock, so the scan bounds the result exactly.
	claimed := make([]claimedRun, 0, len(entries))
	for _, e := range entries {
		if ctx.Err() != nil {
			// What was won is still returned, for the Manager to run or give back.
			break
		}
		key := fsmKey{typeName: typeName, action: e.action}
		if _, ok := registered[key]; !ok {
			continue
		}
		if run, won := s.claimEntry(ctx, key, e, seen); won {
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
// at reserveClaim, which checks atomically; asking the scanned manifest first (mayTake) just avoids
// pointless CAS attempts. Lost races and individual failures are skipped so one bad manifest cannot block
// the rest of the pass.
func (s *objectStore) claimEntry(ctx context.Context, key fsmKey, e lockEntry, seen verdicts) (claimedRun, bool) {
	if !s.mayTake(ctx, e.version, e.manifest, seen) {
		return claimedRun{}, false
	}

	if queue := admissionQueue(e.manifest); queue != "" {
		return s.claimQueued(ctx, key, e, queue, seen)
	}

	resource, err := s.claimManifest(ctx, e, seen)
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
// before the roster is touched, even though its manifest names this very registration — then
// CAS-admits it into the queue roster, then claims the manifest lease, releasing the admitted slot
// if that manifest claim loses the race (per the RFC's "Interaction with run manifests"). A full
// queue leaves the run pending for a later pass, when a finishing run frees a slot.
func (s *objectStore) claimQueued(ctx context.Context, key fsmKey, e lockEntry, queue string, seen verdicts) (claimedRun, bool) {
	r := s.reserveClaim(e.version)
	if r == nil {
		return claimedRun{}, false
	}

	// Keep the slot reserved through compensation so a local successor does not
	// ask for an admission the entry being released would refuse it.
	defer s.advance(r, claimAbandoned)
	r.knowLock(e.key, e.etag)
	switch verdict, err := s.admitQueued(ctx, queue, r, seen); {
	case errors.Is(err, ErrLeaseLost):
		return claimedRun{}, false // the slot went with the node's registration, and no entry was added
	case err != nil:
		s.logger.ErrorContext(ctx, "failed to admit queued run", "error", err, versionAttr(e.version), "queue", queue)
		s.leaveUnclaimed(queue, r)
		return claimedRun{}, false
	case verdict != admissionGranted:
		return claimedRun{}, false
	}

	manifest, err := s.claimReserved(ctx, r, queue, s.underLock(ctx, e), seen)
	if err == nil {
		resource := manifestResource(e.version, manifest)
		resource.token = r
		return claimedRun{key: key, resource: resource}, true
	}
	s.leaveUnclaimed(queue, r)
	if !errors.Is(err, errClaimLost) && !errors.Is(err, ErrFsmNotFound) {
		s.logger.ErrorContext(ctx, "failed to claim queued run", "error", err, versionAttr(e.version))
	}
	return claimedRun{}, false
}

// leaveUnclaimed gives back the admission of an acquisition that does not hold its run: a claim that
// did not take it, or may have been admitted without knowing it, or a lease that was lost. It has a context of its own: a shutdown can be what ended the claim.
func (s *objectStore) leaveUnclaimed(queue string, r *acquisition) {
	ctx, cancel := context.WithTimeout(context.Background(), leaseReleaseTimeout)
	defer cancel()
	if err := s.releaseQueued(ctx, queue, r); err != nil {
		s.logger.ErrorContext(ctx, "failed to release queue slot", "error", err, versionAttr(r.version), "queue", queue)
	}
}

// Keep the local slot through both releases, so a successor does not ask for an admission the old
// entry would refuse it.
func (s *objectStore) beginRelease(token *acquisition) bool {
	return s.advance(token, releaseBegun)
}

// release is what giving a run's manifest back came to.
type release struct {
	began       bool               // the release was this call's to begin, and is its to end
	settled     *fsmv1.RunManifest // the manifest, when the run turned out to be finished
	unconfirmed bool               // storage failed, and the manifest may still name this node
}

// releaseLease gives token's lease back: the manifest first, then the queue admission, then the
// slot, which stays taken for retryAfter so this node does not claim the run again at once.
func (s *objectStore) releaseLease(ctx context.Context, token *acquisition, retryAfter time.Duration) {
	rel := s.releaseManifest(ctx, token)
	if !rel.began {
		return
	}
	s.endRelease(ctx, token, rel, retryAfter)
}

// releaseManifest begins token's release and clears the manifest's owner under the fence. The
// caller of a release that began ends it, with endRelease unless the queue admission is someone
// else's to free.
func (s *objectStore) releaseManifest(ctx context.Context, token *acquisition) release {
	if !s.beginRelease(token) {
		return release{}
	}
	return s.clearOwner(ctx, token)
}

// clearOwner makes the run unowned if token still owns it, or may yet. Nothing is written to a
// finished one. The lease epoch stays: the next claim raises it, and it is what refuses this owner
// from then on.
func (s *objectStore) clearOwner(ctx context.Context, token *acquisition) release {
	manifest, err := s.casKnown(ctx, token, func(m *fsmv1.RunManifest) error {
		if manifestTerminal(m) {
			return errManifestNoChange
		}
		if err := checkOwnership(token.version, m); err != nil {
			return fmt.Errorf("%w: %w", ErrLeaseLost, err)
		}
		// Token has the run's slot, so a lower lease epoch under its registration is an earlier
		// write of its own claim, or of an acquisition that has ended.
		ours := ownerOf(m) == s.ownerUnder(token) && m.GetLeaseEpoch() <= token.leaseEpoch
		// A manifest one lease epoch short is the one token's claim was written over, and the
		// owner it names is dead or none, or it could not have been. The write may still be on its
		// way. Raising the epoch in its place leaves it an ETag that no longer matches.
		pending := m.GetLeaseEpoch() == token.leaseEpoch-1
		if !ours && !pending {
			// A claim given back that never landed is refused so too, with the node alive.
			s.heedOwner(m, token)
			return ErrLeaseLost
		}
		if pending {
			m.LeaseEpoch = token.leaseEpoch
		}
		m.OwnerNode, m.OwnerEpoch = "", 0
		return nil
	})
	rel := release{began: true}
	switch {
	case errors.Is(err, ErrLeaseLost), errors.Is(err, ErrFsmNotFound), errors.Is(err, ErrStartAborted):
	case err != nil:
		s.logger.ErrorContext(ctx, "failed to release lease, trying again later", "error", err, versionAttr(token.version))
		rel.unconfirmed = true
	case manifestTerminal(manifest):
		rel.settled = manifest
		s.heedOwner(manifest, token)
	}
	return rel
}

// endRelease ends a release that releaseManifest began: the captured queue admission is freed
// before the slot, so it does not refuse a local retry, and the slot is kept for retryAfter. A
// settled run is claimable by nobody, so there is no retry to pace.
func (s *objectStore) endRelease(ctx context.Context, token *acquisition, rel release, retryAfter time.Duration) {
	if token.queue != "" {
		if err := s.releaseQueued(ctx, token.queue, token); err != nil {
			s.logger.ErrorContext(ctx, "failed to release queue slot", "error", err, versionAttr(token.version), "queue", token.queue)
		}
	}
	s.freeSlot(token, rel, time.Now().Add(retryAfter), s.releasePace())
}

// releasePace spaces the attempts at a release storage does not answer, from a heartbeat period up
// to the lease timeout. They do not run out: until one is answered the run is stranded.
func (s *objectStore) releasePace() backoff.BackOff {
	period := s.cfg.heartbeatPeriod()
	return expBackoff(period, max(period, s.cfg.leaseTimeout()))
}

// freeSlot ends the slot of a release at until, once the manifest is known not to name this node.
// While it may, the run has a live owner that is not running it, which no peer can take it from and
// which this node claims again only if it runs that FSM, so the release is sent until it is
// answered, on a timer and not in a loop: Close waits for a store operation, not for the pauses
// between them.
func (s *objectStore) freeSlot(token *acquisition, rel release, until time.Time, pace backoff.BackOff) {
	free := func() { s.advance(token, releaseEnded) }
	switch wait := time.Until(until); {
	case rel.unconfirmed:
		time.AfterFunc(pace.NextBackOff(), func() { s.resendRelease(token, until, pace) })
	case rel.settled == nil && wait > 0:
		time.AfterFunc(wait, free)
	default:
		free()
	}
}

// resendRelease sends an unanswered release again. One whose registration has ended since needs no
// release: the manifest names a dead owner, or will once this node is fenced. The queue admission
// went before the first attempt (endRelease).
func (s *objectStore) resendRelease(token *acquisition, until time.Time, pace backoff.BackOff) {
	if s.begin() != nil {
		return
	}
	defer s.end()
	if s.currentRegistration() != token.registration {
		s.advance(token, releaseEnded)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), leaseReleaseTimeout)
	defer cancel()
	s.freeSlot(token, s.clearOwner(ctx, token), until, pace)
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
	if err := s.releaseQueued(ctx, token.queue, token); err != nil {
		s.logger.ErrorContext(ctx, "failed to release queue slot", "error", err, versionAttr(token.version), "queue", token.queue)
	}
}
