package fsm

import (
	"errors"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
	"github.com/oklog/ulid/v2"
)

// Rules in the form Vergo takes: a function RuleXxx over plain values that is true for every input.
// Nothing here imports it. TestRules (rules_driver_test.go) looks for an input that breaks one.

func aLeaseState(n uint8) leaseState { return leaseState(n % 7) }

func aLeaseEvent(n uint8) leaseEvent { return leaseEvent(n % 8) }

// A run's goroutine holds its slot until it returns, whatever becomes of the lease.
func RuleLeaseSlotOutlivesTheGoroutine(state, event uint8) bool {
	st, ev := aLeaseState(state), aLeaseEvent(event)
	next, _ := st.on(ev)
	return !st.running() || ev == executionEnded || next.running()
}

// A lease is held only after it was installed: no other event gives one back.
func RuleLeaseOnlyFromInstall(state, event uint8) bool {
	st, ev := aLeaseState(state), aLeaseEvent(event)
	next, _ := st.on(ev)
	return st.held() || ev == leaseInstalled || !next.held()
}

// Execution begins only under a held lease.
func RuleLeaseExecutesOnlyHeld(state, event uint8) bool {
	st, ev := aLeaseState(state), aLeaseEvent(event)
	next, _ := st.on(ev)
	return st.running() || !next.running() || st.held()
}

// An event a state has no use for changes nothing.
func RuleLeaseRefusalChangesNothing(state, event uint8) bool {
	st := aLeaseState(state)
	next, ok := st.on(aLeaseEvent(event))
	return ok || next == st
}

// A claim is made only of a manifest that is still valid once the claim raised its lease epoch.
func RuleClaimLeavesAValidEpoch(leaseEpoch, ownerEpoch int64, ownerNode string, status int32) bool {
	s := &objectStore{node: "here", renewSoon: make(chan struct{}, 1)}
	m := &fsmv1.RunManifest{
		Status: fsmv1.RunState(status), Generation: storageGeneration,
		LeaseEpoch: leaseEpoch, OwnerNode: ownerNode, OwnerEpoch: ownerEpoch,
	}
	if s.claimable(ulid.ULID{}, m, &registration{epoch: 1}, verdicts{}) != nil {
		return true
	}
	m.LeaseEpoch++
	m.OwnerNode, m.OwnerEpoch = "here", 1
	return invalidOwnership(m) == ""
}

// An owner is a node and an epoch, or neither.
func RuleOwnershipIsBothOrNeither(node string, epoch, leaseEpoch int64) bool {
	m := &fsmv1.RunManifest{Generation: storageGeneration, OwnerNode: node, OwnerEpoch: epoch, LeaseEpoch: leaseEpoch}
	return invalidOwnership(m) != "" || (node == "") == (epoch == 0)
}

// A fenced owner's entry stands until its expiry and its drain time are both over. The bounds are those
// of what a node writes: a time in milliseconds that is no further off than the year 292278.
func RuleVacatedWaitsForTheDrain(jobEpoch, deathEpoch, expiry, drain, now int64, fenced bool) bool {
	if drain < 0 || expiry < 0 || expiry > math.MaxInt64/4 || drain > math.MaxInt64/4 || now < 0 || now > math.MaxInt64/2 {
		return true
	}
	job := &fsmv1.QueueJob{OwnerEpoch: jobEpoch, Drain: drain}
	death := &fsmv1.NodeLiveness{Epoch: deathEpoch, Expiry: expiry, Fenced: fenced}
	if !vacated(job, death, time.UnixMilli(now)) || deathEpoch > jobEpoch {
		return true
	}
	return fenced && now > expiry && now-expiry > drain
}

// The same with no bounds on what is stored.
func RuleVacatedWaitsForTheDrainUnbounded(jobEpoch, expiry, drain int64) bool {
	job := &fsmv1.QueueJob{OwnerEpoch: jobEpoch, Drain: drain}
	death := &fsmv1.NodeLiveness{Epoch: jobEpoch, Expiry: expiry, Fenced: true}
	const now = 1_800_000_000_000
	return drain < 0 || expiry <= now || !vacated(job, death, time.UnixMilli(now))
}

// A version is read back only as it is written.
func RuleCanonicalVersionIsItsOwnSpelling(s string) bool {
	v, err := canonicalVersion(s)
	return err != nil || v.String() == s
}

// A segment is read back as what was escaped, and holds no separator.
func RuleSegmentRoundTrips(value string) bool {
	segment := escapeSegment(value)
	got, err := canonicalSegment(segment)
	return err == nil && got == value && !strings.Contains(segment, "/")
}

// A lock's key names the run it was built for.
func RuleLockKeyRoundTrips(typeName, id, action, queue string, exclusive bool, version [16]byte) bool {
	s := &objectStore{cfg: &ObjectStorageConfig{}}
	run := Run{TypeName: typeName, ID: id, Action: action, Queue: queue, Exclusive: exclusive, StartVersion: ulid.ULID(version)}
	hold, err := s.parseLockKey(s.lockKey(run))
	if err != nil || hold.typeName != typeName || hold.id != id || hold.action != action {
		return false
	}
	return run.stacks() == (hold.suffix == run.StartVersion.String()) && run.stacks() == (hold.suffix != "")
}

// The only key taken for a marker is the one the library writes for that marker.
func RuleMarkerIsItsOwnSpelling(stamp int64, version [16]byte, pad uint8, lower bool) bool {
	s := &objectStore{cfg: &ObjectStorageConfig{}}
	if stamp < 0 {
		return true
	}
	key := strings.TrimPrefix(s.archiveDueKey(stamp, ulid.ULID(version)), s.archiveDuePrefix())
	if lower {
		key = strings.ToLower(key)
	}
	key = s.archiveDuePrefix() + strings.Repeat("0", int(pad%4)) + key
	m := s.parseMarker(key)
	return m.malformed != nil || s.archiveDueKey(m.stamp, m.version) == key
}

// An event's key is under its own run's prefix, and under that of no run of another version.
func RuleEventIsUnderItsOwnRunOnly(id, action, otherID, otherAction string, version, other, event [16]byte) bool {
	mine := eventPrefix(id, action, versionBytes(ulid.ULID(version)))
	theirs := eventPrefix(otherID, otherAction, versionBytes(ulid.ULID(other)))
	key := append(append([]byte{}, theirs...), versionBytes(ulid.ULID(event))...)
	return isEventUnder(theirs, key) && (version == other || !isEventUnder(mine, key))
}

// A heartbeat period is above zero, which a ticker needs, for every lease timeout.
func RuleHeartbeatPeriodIsPositive(lease, period int64) bool {
	c := &ObjectStorageConfig{LeaseTimeout: time.Duration(lease), HeartbeatPeriod: time.Duration(period)}
	return c.heartbeatPeriod() > 0
}

// A run's outcome reads back from its event as it was stamped: message, kind and state. A handoff is
// recorded as one and read as an error (outcome_test.go), so it is left out.
func RuleOutcomeRoundTrips(which uint8, message, state string) bool {
	if !utf8.ValidString(message) || message == "" {
		return true
	}
	cause := errors.New(message)
	var err error
	switch which % 6 {
	case 0:
		err = &CancelError{Reason: message}
	case 1:
		err = Abort(cause)
	case 2:
		err = NewUnrecoverableSystemError(cause)
	case 3:
		err = NewUnrecoverableUserError(cause)
	case 4:
		err = &UnrecordableError{err: cause}
	case 5:
		err = cause
	}
	var event fsmv1.StateEvent
	RunErr{Err: err, State: state}.stamp(&event)
	m := &fsmv1.RunManifest{}
	recordOutcome(m, &event)
	got := recordedRunErr(m)
	return got.State == state && outcomeKind(got.Err) == outcomeKind(err) && errorText(got.Err) == errorText(err)
}

// A halt whose message is text of any kind can be stored.
func RuleErrorTextIsText(message string) bool {
	return utf8.ValidString(errorText(errors.New(message)))
}

// An archived run keeps its lock's key and its outcome, and is terminal.
func RuleCompactKeepsLockAndOutcome(typeName, id, action, queue, message string, exclusive bool, kind int32, version [16]byte) bool {
	s := &objectStore{cfg: &ObjectStorageConfig{}}
	v := ulid.ULID(version)
	m := &fsmv1.RunManifest{
		Status: fsmv1.RunState_RUN_STATE_COMPLETE, ResourceType: typeName, ResourceId: id, Action: action, Queue: queue,
		Exclusive: exclusive, Error: message, HaltKind: fsmv1.HaltKind(kind), RunVersion: versionBytes(v),
	}
	c := compactRecord(m)
	return manifestTerminal(c) && !runnable(c) && s.lockKey(lockedRun(v, c)) == s.lockKey(lockedRun(v, m)) &&
		c.GetError() == message && c.GetHaltKind() == m.GetHaltKind()
}

// What a run goes on with is one of its transitions, and never one before the last it completed.
func RuleResumeGoesForward(count, done, repeated uint8) bool {
	names := []string{"a", "b", "c", "d", "e"}[:count%6]
	completed := names[:int(done)%(len(names)+1)]
	var iterations map[string]uint32
	if len(completed) > 0 && repeated%2 == 1 {
		iterations = map[string]uint32{completed[len(completed)-1]: 1}
	}
	i := resumeAt(names, completed, iterations)
	return i <= len(names) && i >= len(completed)-1 && (iterations != nil || i == len(completed))
}

// The same for any record: a state that was completed need not be one of those listed.
func RuleResumeIndexIsUsable(transitions []string, last string, repeated bool) bool {
	iterations := map[string]uint32{}
	if repeated {
		iterations[last] = 1
	}
	i := resumeAt(transitions, []string{last}, iterations)
	return i >= 0 && i <= len(transitions)
}

// What a codec or a store says inside an unrecordable outcome is no word of the run loop.
func RuleUnrecordableSaysNothing(which uint8, message string) bool {
	causes := []error{ErrLeaseLost, errRunSettled, errReplacedRecorded, errAppendUnanswered, &AbortError{}, &CancelError{Reason: message}, errors.New(message)}
	err := &UnrecordableError{err: causes[int(which)%len(causes)]}
	return classifyAppend(err) == appendUnanswered && outcomeKind(err) == fsmv1.HaltKind_HALT_KIND_UNRECORDABLE
}
