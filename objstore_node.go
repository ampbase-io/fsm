package fsm

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/cenkalti/backoff/v4"
	"google.golang.org/protobuf/proto"
)

// A node leases one object, nodes/<node_id>, rather than each of its runs. A run's manifest names
// the node and the epoch it was registered at, and the run may be taken once that registration is
// dead: fenced on its object by whoever takes the run, or replaced by a later one. See
// docs/rfc-addendum-node-liveness.md.

var (
	// errNodeDead reports that this node's registration is over and another may follow.
	errNodeDead = errors.New("node registration lost")

	// errNodeLapsed reports that this node's registration was not renewed for as long as the node may
	// count on it. It is no word of the record, and another registration may follow.
	errNodeLapsed = errors.New("node registration not renewed in time")

	// errRunsReturning puts off the next registration while runs of the last one are still returning.
	errRunsReturning = errors.New("runs of the last registration are still returning")

	// errRecordUnusable is a node record or epoch counter storage answered with that says nothing:
	// it does not parse, or names no epoch. It authorizes nothing and is never written over.
	errRecordUnusable = errors.New("unusable record")

	// errCounterLost refuses a registration that has nothing to put its epoch above.
	errCounterLost = errors.New("the epoch counter is missing from a prefix nodes have registered under")

	errEpochsExhausted = errors.New("node epochs are exhausted")
)

// maxNodeAttempts bounds the read-and-write-again loops on a node's record.
const maxNodeAttempts = 5

// registration is one successful registration of this process. An acquisition points at the one it
// was made under, and the store at the current one.
type registration struct {
	epoch int64

	// until is when the node may no longer count on it, and lapse the timer that ends it then
	// (leaseMu). Each renewal storage acknowledges moves both.
	until time.Time
	lapse *time.Timer
}

// nodeRecord is a node's liveness object and the ETag to replace it under. The zero value is no
// object, which a write then has to create.
type nodeRecord struct {
	live *fsmv1.NodeLiveness
	etag string
}

// owner is a registration as a manifest names it.
type owner struct {
	node  string
	epoch int64
}

func cloneLiveness(live *fsmv1.NodeLiveness) *fsmv1.NodeLiveness {
	return proto.Clone(live).(*fsmv1.NodeLiveness)
}

func (s *objectStore) nodesPrefix() string { return s.key("nodes") + "/" }

func (s *objectStore) nodeKey(node string) string { return s.key("nodes", escapeSegment(node)) }

func (s *objectStore) counterKey() string { return s.key("nodes-epoch") }

// nodeTimeout bounds one registration, retries included.
func (s *objectStore) nodeTimeout() time.Duration {
	return max(leaseReleaseTimeout, s.cfg.leaseTimeout())
}

func (s *objectStore) readNode(ctx context.Context, node string) (nodeRecord, error) {
	key := s.nodeKey(node)
	body, etag, err := s.getObject(ctx, key)
	if err != nil {
		return nodeRecord{}, err
	}
	live := &fsmv1.NodeLiveness{}
	if err := proto.Unmarshal(body, live); err != nil {
		return nodeRecord{}, fmt.Errorf("%w %s: %w", errRecordUnusable, key, err)
	}
	if live.GetEpoch() < 1 {
		return nodeRecord{}, fmt.Errorf("%w %s: epoch %d", errRecordUnusable, key, live.GetEpoch())
	}
	return nodeRecord{live: live, etag: etag}, nil
}

// writeNode replaces the record etag was read from, or creates the first one.
func (s *objectStore) writeNode(ctx context.Context, node string, live *fsmv1.NodeLiveness, etag string) (nodeRecord, error) {
	etag, err := s.replace(ctx, s.nodeKey(node), live, etag)
	if err != nil {
		return nodeRecord{}, err
	}
	return nodeRecord{live: live, etag: etag}, nil
}

// replace writes message over the object etag was read from, or creates it when etag is empty,
// and returns the new ETag. errEtagMismatch is a write another one beat, whichever form it took.
func (s *objectStore) replace(ctx context.Context, key string, message proto.Message, etag string) (string, error) {
	body, err := proto.Marshal(message)
	if err != nil {
		return "", fmt.Errorf("marshal %s: %w", key, err)
	}
	condition, refused := ifMatch(etag), isUpdateRefused
	if etag == "" {
		condition, refused = ifAbsent, isPreconditionFailed
	}
	written, err := s.putConditional(ctx, key, body, condition)
	switch {
	case refused(err):
		return "", errEtagMismatch
	case err != nil:
		return "", fmt.Errorf("put object %s: %w", key, err)
	}
	return written, nil
}

// readCounter returns the highest epoch issued, with the ETag to raise it under.
func (s *objectStore) readCounter(ctx context.Context) (int64, string, error) {
	key := s.counterKey()
	body, etag, err := s.getObject(ctx, key)
	if err != nil {
		return 0, "", err
	}
	var counter fsmv1.NodeEpoch
	if err := proto.Unmarshal(body, &counter); err != nil {
		return 0, "", fmt.Errorf("%w %s: %w", errRecordUnusable, key, err)
	}
	if counter.GetLast() < 1 {
		return 0, "", fmt.Errorf("%w %s: epoch %d", errRecordUnusable, key, counter.GetLast())
	}
	return counter.GetLast(), etag, nil
}

// counterReport reports what is wrong with the counter once, however many attempts one
// registration makes at it.
func (s *objectStore) counterReport(ctx context.Context, floor int64) func(msg string, attrs ...any) {
	reported := false
	return func(msg string, attrs ...any) {
		if reported {
			return
		}
		reported = true
		s.violation(ctx, violationCounter, msg, append(attrs, "node_epoch", floor)...)
	}
}

// issueEpoch takes the next epoch, above floor and above every one issued. An epoch belongs to the
// caller only once its write is acknowledged: one whose answer was lost is abandoned with the
// attempt, since another node may hold it.
func (s *objectStore) issueEpoch(ctx context.Context, floor int64) (int64, error) {
	var issued int64
	report := s.counterReport(ctx, floor)
	op := func() error {
		last, etag, err := s.readCounter(ctx)
		switch {
		case errors.Is(err, ErrFsmNotFound):
			if err := s.counterNeverWritten(ctx, floor, report); err != nil {
				return err
			}
		case err != nil:
			return backoff.Permanent(err)
		case last < floor:
			report("epoch counter is behind a node's own record", "last", last)
		}

		highest := max(last, floor)
		if highest == math.MaxInt64 {
			return backoff.Permanent(errEpochsExhausted)
		}
		switch _, err := s.replace(ctx, s.counterKey(), &fsmv1.NodeEpoch{Last: highest + 1}, etag); {
		case errors.Is(err, errEtagMismatch):
			s.instruments.casRetry(ctx, "epoch")
			return err
		case err != nil:
			return backoff.Permanent(err)
		}
		issued = highest + 1
		return nil
	}
	// Bounded by ctx and not by attempts: a fleet starting at once contends here, and each round
	// has a winner.
	err := backoff.Retry(op, backoff.WithContext(expBackoff(10*time.Millisecond, time.Second), ctx))
	return issued, err
}

// counterNeverWritten accepts a missing counter where nothing contradicts it. A node whose own
// record survives has its floor. One with neither can tell a new prefix from a lost counter only
// by whether anyone registered, because the counter is written before any record. It returns a
// plain error to have the counter read again: a peer may have created both since.
func (s *objectStore) counterNeverWritten(ctx context.Context, floor int64, report func(string, ...any)) error {
	if floor > 0 {
		report("epoch counter is missing")
		return nil
	}
	first, err := s.firstKey(ctx, s.nodesPrefix())
	switch {
	case err != nil:
		return backoff.Permanent(err)
	case first == "":
		return nil
	}
	switch _, _, err := s.readCounter(ctx); {
	case errors.Is(err, ErrFsmNotFound):
		report("epoch counter is missing", "registered", first)
		return backoff.Permanent(errCounterLost)
	case err != nil:
		return backoff.Permanent(err)
	}
	return errEtagMismatch
}

// register gives the node a registration at an epoch above every one its id has held. The epoch is
// issued before the record is written, so no manifest names one no record ever had.
func (s *objectStore) register(ctx context.Context) error {
	op := func() error {
		record, until, err := s.attemptRegistration(ctx)
		switch {
		case errors.Is(err, ErrNodeSuperseded), errors.Is(err, errRecordUnusable),
			errors.Is(err, errCounterLost), errors.Is(err, errEpochsExhausted), errors.Is(err, errRunsReturning):
			return backoff.Permanent(err)
		case err != nil:
			return err
		}
		s.liveness = record
		return s.beginRegistration(record.live.GetEpoch(), until)
	}
	if err := backoff.Retry(op, retryBackoff(ctx, maxNodeAttempts)); err != nil {
		s.reportUnusable(ctx, err)
		return fmt.Errorf("register node %s: %w", s.node, err)
	}
	s.logger.InfoContext(ctx, "node registered", "epoch", s.liveness.live.GetEpoch())
	return nil
}

// attemptRegistration makes one attempt. A write that did not succeed settles nothing, whether it
// was refused or unanswered: the next attempt reads the record, and finds its own there if the
// write landed. It returns until when the registration can be counted on.
func (s *objectStore) attemptRegistration(ctx context.Context) (nodeRecord, time.Time, error) {
	held := s.liveness.live.GetEpoch()
	found, err := s.readNode(ctx, s.node)
	if err != nil && !errors.Is(err, ErrFsmNotFound) {
		return nodeRecord{}, time.Time{}, err
	}
	mine := s.wroteRecord(found.live)
	left := s.leaseLeft(found.live)
	switch epoch := found.live.GetEpoch(); {
	case epoch > held && mine && !found.live.GetFenced() && left > 0:
		return found, time.Now().Add(left), nil
	case epoch > held && held > 0 && !mine:
		return nodeRecord{}, time.Time{}, ErrNodeSuperseded
	case s.draining(held):
		// Whatever the record says: a later epoch gives those runs' queue slots away at once.
		return nodeRecord{}, time.Time{}, s.awaitRuns(ctx, found)
	case epoch == held && mine && !found.live.GetFenced() && !expired(found.live) && s.returning(epoch):
		// Peers leave those runs alone until the record expires, but take a later epoch for the death
		// of this one at once.
		return nodeRecord{}, time.Time{}, errRunsReturning
	}

	epoch, err := s.issueEpoch(ctx, max(held, found.live.GetEpoch()))
	if err != nil {
		return nodeRecord{}, time.Time{}, err
	}
	sent := time.Now()
	record, err := s.writeNode(ctx, s.node, &fsmv1.NodeLiveness{
		Epoch:      epoch,
		Expiry:     s.expiryFrom(sent),
		Registrant: s.registrant,
	}, found.etag)
	return record, s.reliableUntil(sent), err
}

// awaitRuns puts a registration off, and first restores a record found missing, or below the epoch this
// node last held: with none to fence, a process that ended while it waits would leave its runs to nobody.
func (s *objectStore) awaitRuns(ctx context.Context, found nodeRecord) error {
	if found.live.GetEpoch() >= s.liveness.live.GetEpoch() {
		return errRunsReturning
	}
	record, err := s.writeNode(ctx, s.node, s.liveness.live, found.etag)
	if err != nil {
		return err
	}
	s.liveness = record
	return errRunsReturning
}

func (s *objectStore) wroteRecord(live *fsmv1.NodeLiveness) bool {
	return string(live.GetRegistrant()) == string(s.registrant)
}

// expiryFrom is the expiry a write to the node's record made at sent gives it, for its peers' clocks.
func (s *objectStore) expiryFrom(sent time.Time) int64 {
	return sent.Add(s.cfg.leaseTimeout()).UnixMilli()
}

// reliableUntil is when this node stops counting on such a write once it is acknowledged. It runs
// from before the write was sent, as the expiry does, and on this process's monotonic clock, which
// no correction of the wall clock moves.
func (s *objectStore) reliableUntil(sent time.Time) time.Time {
	return sent.Add(s.cfg.leaseTimeout() - s.cfg.skewAllowance())
}

// leaseLeft is how long this node can count on a record it wrote and was not told of. When it sent
// that is not known, so the wall clock says, and never more than a write made now would have.
func (s *objectStore) leaseLeft(live *fsmv1.NodeLiveness) time.Duration {
	left := min(time.Until(time.UnixMilli(live.GetExpiry())), s.cfg.leaseTimeout())
	return left - s.cfg.skewAllowance()
}

func expired(live *fsmv1.NodeLiveness) bool {
	return time.Now().UnixMilli() > live.GetExpiry()
}

// beginRegistration makes epoch the current registration, unless the store has retired meanwhile.
func (s *objectStore) beginRegistration(epoch int64, until time.Time) error {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	if s.retired != nil {
		return backoff.Permanent(s.retired)
	}
	reg := &registration{epoch: epoch, until: until}
	reg.lapse = time.AfterFunc(time.Until(until), func() { s.lapse(reg) })
	s.registration = reg
	return nil
}

// extendRegistration counts on the current registration until then, and reports whether it does. One
// that has lapsed stays so, though the renewal landed: its leases are gone. So does one past its time
// that its timer has yet to end: which of the two gets the lock first must not decide it.
func (s *objectStore) extendRegistration(until time.Time) bool {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	if s.registration == nil || !time.Now().Before(s.registration.until) {
		return false
	}
	s.registration.until = until
	s.registration.lapse.Reset(time.Until(until))
	return true
}

// lapse ends reg once it has gone unrenewed for as long as the node may count on it. A renewal that
// fails says nothing about the record, so with storage out of reach nothing else would stop the
// node's runs, and a peer whose clock says the record has expired may fence it and run them too.
func (s *objectStore) lapse(reg *registration) {
	s.endRegistration(context.Background(), reg, errNodeLapsed)
}

// returning reports whether a run begun under the registration at epoch, which has ended, is still
// returning. One a lease past the registration's end no longer counts, whatever the wall clock says of
// the record: no renewal was sent after that end.
func (s *objectStore) returning(epoch int64) bool {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	for _, l := range s.leases {
		reg := l.token.registration
		if l.state.running() && reg.epoch == epoch && time.Since(reg.until) < s.cfg.leaseTimeout() {
			return true
		}
	}
	return false
}

// draining reports whether a run admitted to a queue under the registration at epoch, which has ended,
// is still returning and has time left to: until its drain time is over, counted from the expiry of the
// last renewal storage acknowledged. A peer that fenced the node gives the slot away no sooner.
func (s *objectStore) draining(epoch int64) bool {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	for _, l := range s.leases {
		if !l.state.running() || l.token.admission == nil || l.token.registration.epoch != epoch {
			continue
		}
		expiry := l.token.registration.until.Add(s.cfg.skewAllowance())
		if time.Since(expiry) < s.drainTimeout {
			return true
		}
	}
	return false
}

func (s *objectStore) currentRegistration() *registration {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	return s.registration
}

// loseRegistration ends the registration and everything held or being claimed under it, in one
// step, and returns the leases it ended. Nothing begun under it can install a lease or start an
// execution afterwards: both are events on a slot this has taken away. A goroutine still running
// a run keeps its slot until it returns. The Manager is told, to stop those. The caller holds leaseMu.
func (s *objectStore) loseRegistration() []*acquisition {
	if s.registration != nil {
		s.registration.lapse.Stop()
	}
	s.registration = nil
	var ended []*acquisition
	for _, l := range s.leases {
		if s.advanceLocked(l.token, leaseLost) {
			ended = append(ended, l.token)
			continue
		}
		s.advanceLocked(l.token, claimAbandoned)
	}
	signal(s.lost)
	return ended
}

// retire is loseRegistration with no other to follow, and why. The first reason stands.
func (s *objectStore) retire(why error) []*acquisition {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	return s.retireLocked(why)
}

func (s *objectStore) retireLocked(why error) []*acquisition {
	if s.retired == nil {
		s.retired = why
	}
	return s.loseRegistration()
}

// endRegistration is what this node does on learning that its registration reg is over, whoever
// learned it: why is errNodeDead or errNodeLapsed, after which the renewal registers again, or
// ErrNodeSuperseded, after which the node stands down for good. One that has ended already is left
// alone, and so is its successor: the news may be late, and a lapse that of one renewed since. A nil reg is the node between registrations.
func (s *objectStore) endRegistration(ctx context.Context, reg *registration, why error) {
	leases, ended := s.invalidate(reg, why)
	if !ended {
		return
	}
	s.instruments.leaseRenewal(ctx, "lost")
	if errors.Is(why, ErrNodeSuperseded) {
		s.logger.ErrorContext(ctx, "another process registered this node id, standing down for good", "error", why, "leases", len(leases))
		return
	}
	s.logger.WarnContext(ctx, "node registration lost, stopping its runs", "error", why, "epoch", reg.epoch, "leases", len(leases))
}

func (s *objectStore) invalidate(reg *registration, why error) (leases []*acquisition, ended bool) {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	switch {
	case s.registration != reg:
		return nil, false
	case errors.Is(why, errNodeLapsed) && time.Now().Before(reg.until):
		// Renewed as the timer fired.
		return nil, false
	case errors.Is(why, ErrNodeSuperseded):
		return s.retireLocked(ErrNodeSuperseded), true
	}
	return s.loseRegistration(), true
}

// signal leaves word on a channel with room for one, for a receiver that needs no count.
func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// registrationOver reports whether err is an answer, one that came too late included, rather than
// storage's failure to give one.
func registrationOver(err error) bool {
	return errors.Is(err, errNodeDead) || errors.Is(err, errNodeLapsed) || errors.Is(err, ErrNodeSuperseded)
}

// refusal is why the store takes no new run: it retired, or is between registrations.
func (s *objectStore) refusal() error {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	return s.refusalLocked()
}

func (s *objectStore) refusalLocked() error {
	switch {
	case s.retired != nil:
		return s.retired
	case s.registration == nil:
		return ErrNodeUnregistered
	}
	return nil
}

func (s *objectStore) leasesLost() <-chan struct{} { return s.lost }

// startRenewing renews the registration every heartbeat period, and when asked to (renewSoon), apart from the coordination loop:
// a claim pass can outlast the lease.
func (s *objectStore) startRenewing() {
	ctx, cancel := context.WithCancel(context.Background())
	stop, done := make(chan struct{}), make(chan struct{})
	ticker := time.NewTicker(s.cfg.heartbeatPeriod())
	go func() {
		defer close(done)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				s.maintain(ctx)
			case <-s.renewSoon:
				s.maintain(ctx)
			}
		}
	}()

	// A renewal in flight is let finish, so that its answer is known, until the caller's ctx ends.
	s.stopRenewing = func(caller context.Context) {
		defer cancel()
		close(stop)
		select {
		case <-done:
		case <-caller.Done():
			cancel()
			<-done
		}
	}
}

// maintain is one tick: renew the registration, or replace one that was lost, unless that has to wait
// for its runs.
func (s *objectStore) maintain(ctx context.Context) {
	if reg := s.currentRegistration(); reg != nil {
		err := s.renewOnce(ctx)
		switch {
		case s.currentRegistration() == nil:
			// It was found to be over meanwhile, whatever the answer. Registering again reads the record.
		case err == nil:
			s.instruments.leaseRenewal(ctx, "extended")
			return
		case !registrationOver(err):
			// Storage failed, which says nothing about the registration. The next tick tries again, and
			// the registration lapses if none is answered in time.
			s.logger.ErrorContext(ctx, "failed to renew node liveness", "error", err)
			return
		}
		s.endRegistration(ctx, reg, err)
	}
	if !errors.Is(s.refusal(), ErrNodeUnregistered) {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, s.nodeTimeout())
	defer cancel()
	switch err := s.register(ctx); {
	case errors.Is(err, ErrNodeSuperseded):
		s.endRegistration(ctx, nil, err)
	case errors.Is(err, errRunsReturning):
		s.logger.DebugContext(ctx, "node not registered yet", "reason", err)
	case err != nil && !errors.Is(err, ErrShutdown):
		s.logger.ErrorContext(ctx, "failed to register node", "error", err)
	}
}

// warnLateHeartbeat says so when no renewal can be in time. It is not refused: a test may want a
// node that stops defending its runs.
func (s *objectStore) warnLateHeartbeat(ctx context.Context) {
	heartbeat, most := s.cfg.heartbeatPeriod(), s.cfg.leaseTimeout()-s.cfg.skewAllowance()
	if heartbeat < most {
		return
	}
	s.logger.WarnContext(ctx, "HeartbeatPeriod is too long for LeaseTimeout, this node will stop its runs before each renewal", "heartbeat_period", heartbeat, "lease_timeout", s.cfg.leaseTimeout())
}

// renewOnce bounds a tick's renewal, retries included, to a part of the lease: a request that hangs
// is given up for the next tick's while the record has yet to expire.
func (s *objectStore) renewOnce(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, s.renewalTimeout())
	defer cancel()
	return s.renew(ctx)
}

func (s *objectStore) renewalTimeout() time.Duration {
	return min(s.cfg.heartbeatPeriod(), s.cfg.leaseTimeout()/2)
}

// renew extends the registration. It reports errNodeDead or ErrNodeSuperseded when the record no
// longer is this registration's, errNodeLapsed when the answer came too late to count on, and any
// other error when storage did not say.
func (s *objectStore) renew(ctx context.Context) error {
	sent := time.Now()
	expiry := s.expiryFrom(sent)
	op := func() error {
		live := cloneLiveness(s.liveness.live)
		live.Expiry = expiry
		record, err := s.writeNode(ctx, s.node, live, s.liveness.etag)
		switch {
		case err == nil:
			s.liveness = record
			return nil
		case !errors.Is(err, errEtagMismatch):
			return backoff.Permanent(err)
		}

		found, err := s.readNode(ctx, s.node)
		if err != nil {
			return backoff.Permanent(s.lostRecord(ctx, err))
		}
		if err := s.superseded(ctx, s.liveness.live.GetEpoch(), found.live); err != nil {
			return backoff.Permanent(err)
		}
		s.liveness = found
		if found.live.GetExpiry() < expiry {
			// An earlier renewal, whose answer was lost. It is not this one's extension.
			return errEtagMismatch
		}
		return nil
	}
	if err := backoff.Retry(op, retryBackoff(ctx, maxNodeAttempts)); err != nil {
		return err
	}
	if !s.extendRegistration(s.reliableUntil(sent)) {
		return errNodeLapsed
	}
	return nil
}

// lostRecord classifies a failure to read the node's own record once a renewal was refused.
func (s *objectStore) lostRecord(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, ErrFsmNotFound):
		s.violation(ctx, violationLiveness, "this node's liveness record is missing", "epoch", s.liveness.live.GetEpoch())
	case errors.Is(err, errRecordUnusable):
		s.reportUnusable(ctx, err)
	default:
		return err
	}
	return fmt.Errorf("%w: %w", errNodeDead, err)
}

// superseded compares the record found with the registration held at epoch held: nil when it is still
// that one's.
func (s *objectStore) superseded(ctx context.Context, held int64, found *fsmv1.NodeLiveness) error {
	switch epoch := found.GetEpoch(); {
	case epoch > held && !s.wroteRecord(found):
		return fmt.Errorf("%w: epoch %d, held %d", ErrNodeSuperseded, epoch, held)
	case epoch != held, !s.wroteRecord(found):
		s.violation(ctx, violationLiveness, "this node's liveness record was rewritten", "epoch", held, "found_epoch", epoch)
		return fmt.Errorf("%w: record rewritten at epoch %d", errNodeDead, epoch)
	case found.GetFenced():
		return fmt.Errorf("%w: fenced", errNodeDead)
	}
	return nil
}

// fence establishes whether o is dead, starting from its record as known, or by reading it, and
// returns the record that says so, or nil. It is dead once fenced at its epoch or registered again at a
// later one. An unfenced record is fenced here when due allows, which may change the copy it is given,
// and only that write landing makes the node dead. A missing, unusable or earlier record is an error
// and never a death.
func (s *objectStore) fence(ctx context.Context, o owner, known nodeRecord, due func(*fsmv1.NodeLiveness) bool) (death *fsmv1.NodeLiveness, err error) {
	op := func() error {
		record := known
		known = nodeRecord{}
		if record.live == nil {
			read, err := s.readNode(ctx, o.node)
			if err != nil {
				return backoff.Permanent(err)
			}
			record = read
		}

		switch epoch := record.live.GetEpoch(); {
		case epoch < o.epoch:
			return backoff.Permanent(fmt.Errorf("%w: node %s is at epoch %d, below %d", errRecordUnusable, o.node, epoch, o.epoch))
		case epoch > o.epoch, record.live.GetFenced():
			death = record.live
			return nil
		}

		live := cloneLiveness(record.live)
		if !due(live) {
			return nil
		}
		live.Fenced = true
		// Refused or unanswered, the record says what became of it.
		if _, err := s.writeNode(ctx, o.node, live, record.etag); err != nil {
			return err
		}
		death = live
		return nil
	}
	err = backoff.Retry(op, retryBackoff(ctx, maxNodeAttempts))
	return death, err
}

// verdicts are the owners one claim pass has judged, each with the record that is its death. A death is
// for good; a node found alive, or that could not be judged, has nil and is left alone for the pass.
type verdicts map[owner]*fsmv1.NodeLiveness

// judge decides o for the pass, reading its liveness once however many runs it owns.
func (s *objectStore) judge(ctx context.Context, o owner, seen verdicts) {
	if _, judged := seen[o]; judged {
		return
	}
	attrs := []any{"owner_node", o.node, "owner_epoch", o.epoch}
	if o.node == "" || o.epoch < 1 {
		// Of a queue entry: a manifest's owner is held to checkOwnership first.
		seen[o] = nil
		s.violation(ctx, violationOwnership, "queue entry names no registration, leaving it", attrs...)
		return
	}
	death, err := s.fence(ctx, o, nodeRecord{}, expired)
	seen[o] = death
	attrs = append(attrs, "error", err)
	switch {
	case err == nil:
	case errors.Is(err, ErrFsmNotFound), errors.Is(err, errRecordUnusable):
		s.violation(ctx, violationLiveness, "cannot establish a node's death, leaving its runs", attrs...)
	case !errors.Is(err, context.Canceled):
		s.logger.ErrorContext(ctx, "failed to judge a run's owner", attrs...)
	}
}

// fenceSelf ends this node's registration on its record, so peers take its runs at once, and
// reports whether that is established. No run is left here, so the record has expired as well: a queue
// entry this node could not remove has nothing to wait for.
func (s *objectStore) fenceSelf(ctx context.Context) bool {
	self := owner{node: s.node, epoch: s.liveness.live.GetEpoch()}
	death, err := s.fence(ctx, self, s.liveness, func(live *fsmv1.NodeLiveness) bool {
		live.Expiry = 0
		return true
	})
	if err != nil {
		s.logger.ErrorContext(ctx, "failed to fence this node, its runs wait out its lease", "error", err)
	}
	if death.GetEpoch() == self.epoch && death.GetExpiry() != 0 {
		s.clearExpiry(ctx, self)
	}
	return death != nil
}

// clearExpiry has the record of this node's registration, which a peer fenced with the expiry it had, say
// what fenceSelf's own does. It is only for the entries left on a roster: the registration is over.
func (s *objectStore) clearExpiry(ctx context.Context, self owner) {
	op := func() error {
		record, err := s.readNode(ctx, self.node)
		if err != nil {
			return backoff.Permanent(err)
		}
		if record.live.GetEpoch() != self.epoch || record.live.GetExpiry() == 0 {
			return nil // a later registration frees them itself
		}
		live := cloneLiveness(record.live)
		live.Expiry = 0
		_, err = s.writeNode(ctx, self.node, live, record.etag)
		return err
	}
	if err := backoff.Retry(op, retryBackoff(ctx, maxNodeAttempts)); err != nil {
		s.logger.WarnContext(ctx, "failed to clear this node's expiry, queue entries it left wait out its drain time", "error", err)
	}
}

// begin counts a storage operation that can write a run's state, and refuses one once the store
// has retired: Close waits for the ones begun before it fences the node.
func (s *objectStore) begin() error {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	return s.beginLocked(s.retired)
}

// beginStart is begin for a START, which needs a registration as well, whether or not the run will
// be this node's: a queued run and one started over the RPC are recorded unowned, and are refused
// alike. It is asked once, before the first write. A START let in goes on if the registration is
// lost meanwhile, since any node can take the run it records.
func (s *objectStore) beginStart() error {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	return s.beginLocked(s.refusalLocked())
}

func (s *objectStore) beginLocked(refusal error) error {
	if refusal != nil {
		return refusal
	}
	s.operations++
	return nil
}

func (s *objectStore) end() {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	s.operations--
	s.settled.Broadcast()
}

// quiet waits for the operations in flight and reports whether nothing of this store's is still at
// work: a goroutine that ignored its context would go on executing a run a peer had taken. That is
// asked and not waited for, since the Manager has given them their time.
func (s *objectStore) quiet(ctx context.Context) bool {
	defer context.AfterFunc(ctx, func() {
		s.leaseMu.Lock()
		defer s.leaseMu.Unlock()
		s.settled.Broadcast()
	})()

	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	for s.operations > 0 && ctx.Err() == nil {
		s.settled.Wait()
	}
	if s.operations > 0 {
		return false
	}
	for _, l := range s.leases {
		if l.state.running() {
			return false
		}
	}
	return true
}

// handOver gives every run this node holds to its peers, in one write. Nothing is announced unless
// that write is known to have landed: peers would find the node alive.
func (s *objectStore) handOver(ctx context.Context) {
	held := s.retire(ErrShutdown)
	s.stopRenewing(ctx)
	if !s.quiet(ctx) {
		s.logger.WarnContext(ctx, "work still in flight at shutdown, leaving this node's runs until its lease expires", "leases", len(held))
		return
	}

	s.leaveQueues(ctx, held)
	if !s.fenceSelf(ctx) || len(held) == 0 || !busIsLive(s.bus) {
		return
	}
	// One wakeup does for all of them: a peer that hears it scans.
	s.publishControl(subjectPending, fsmv1.RunEventKind_RUN_EVENT_KIND_PENDING, held[0].version, "")
}

// violation reports a record no part of the protocol writes: logged, counted and otherwise left
// alone, for an operator to repair.
func (s *objectStore) violation(ctx context.Context, kind, msg string, attrs ...any) {
	s.instruments.violation(ctx, kind)
	s.logger.ErrorContext(ctx, msg, append([]any{"violation", kind}, attrs...)...)
}

func (s *objectStore) reportUnusable(ctx context.Context, err error) {
	if errors.Is(err, errRecordUnusable) {
		s.violation(ctx, violationLiveness, "node record or epoch counter is unusable", "error", err)
	}
}
