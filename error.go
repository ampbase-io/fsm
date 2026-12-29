package fsm

import (
	"errors"
	"fmt"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
)

var (
	ErrFsmNotFound = errors.New("FSM not found")

	// ErrLeaseLost signals that this node no longer owns a run's lease. The run halts locally
	// without recording FINISH; the new owner drives it to completion.
	ErrLeaseLost = errors.New("run lease lost")

	// ErrRunRecordCorrupt is in what Resume returns for a run on BoltDB whose recorded events do not tell where it
	// is: one does not decode, or they are not in the order they were recorded in, as an earlier version could
	// leave them when the clock had been set back. What such a record hides may be a transition that has
	// completed, so the run is not executed. The other runs were resumed. This one holds its resource, and those
	// that wait for it wait, until Cancel ends it, which leaves its finalizers out and
	// keeps no response. One that was canceled before ends as it is resumed.
	//
	// v0.1.x and v0.2.0-alpha.0 could leave such a record with no clock set back, of a run that they did not finish:
	// they did not record a cancel of a run that was executing, and went on when the end of a transition was not
	// recorded. If a later transition or the finalizers had then failed, nothing says what the run was at.
	//
	// On object storage it is of a run whose manifest says that it completed a transition it does not have. The
	// run is given back there. A node that claims it once it is canceled runs its finalizers and ends it.
	ErrRunRecordCorrupt = errors.New("run's record is corrupt")

	// ErrShutdown is the cancel cause of a run stopped because its Manager is shutting down. The
	// run records nothing and resumes where it left off on the next start or claim.
	ErrShutdown = errors.New("manager shutting down")

	// ErrHistoryUnavailable reports a finished run whose history cannot be read yet: neither its
	// history record nor the event the record is written from exists. The archive pass rebuilds the
	// record from what is left once the run is past ArchiveRetention. The run is known, and Wait and
	// RunResult answer for it meanwhile.
	ErrHistoryUnavailable = errors.New("history unavailable")

	// ErrStorageFormat reports that New refused an object storage prefix: it is on a storage format
	// this version does not run, part way through a migration, or holds objects and no format record.
	// Trying again finds the same, where an error from New that is not this one may be storage that
	// was unreachable.
	ErrStorageFormat = errors.New("unsupported storage format")

	// ErrNodeSuperseded reports that another process has registered this Manager's NodeID in the
	// object storage backend. This one has stopped its runs and takes no more: it has to be
	// restarted, under an id no other process uses.
	ErrNodeSuperseded = errors.New("node superseded by another process with its id")

	// ErrNodeUnregistered refuses every Start, queued or not, in Go or over the RPC, while this node
	// has no registration in the object storage backend: a peer declared it dead, and it is
	// registering again. A later Start can succeed.
	ErrNodeUnregistered = errors.New("node is not registered")

	// ErrStartAborted reports a run version that has no run and never will: its Start failed or stopped
	// before it made the run, and the version was given up. From a Start it means that trying again is safe;
	// a new Start has a version of its own. From Wait it means there is nothing to wait for.
	ErrStartAborted = errors.New("start aborted")

	// ErrIDTooLong reports that a Start was refused because the object storage backend could never
	// finish the run: a key it would come to write, built from the bucket prefix and the run's type,
	// id, action or queue, would be longer than storage allows. Nothing was written, and trying again
	// with the same id is refused again.
	ErrIDTooLong = errors.New("resource id is too long")

	// errFSMNotRegistered reports that no FSM matches the (type, action) an opaque Start named.
	errFSMNotRegistered = errors.New("no FSM registered")

	// errQueueConflict reports that a Start's queue options contradict the FSM's declaration
	// (RunsExclusively).
	errQueueConflict = errors.New("start options conflict with the FSM's declared queue")

	// errAmbiguousAction reports that an opaque Start named an action without a type and more
	// than one registered FSM shares that action.
	errAmbiguousAction = errors.New("ambiguous action: specify a type")

	// errInvalidResource reports that an opaque Start payload did not decode against the FSM's
	// request codec.
	errInvalidResource = errors.New("invalid resource payload")
)

// AlreadyRunningError reports that a Start found an unfinished run of the same type, id and
// action. Version is whichever run that is — not necessarily one the caller started, nor a child
// of the parent it named with WithParent. Two cases never report it: a finished run, whose id
// can be started again, and a queued Start, since queued runs of one id stack. So "start this
// unless it was already started" cannot rest on this error alone; Runs lists an id's finished
// runs too, for as long as the backend retains them.
type AlreadyRunningError struct {
	Version ulid.ULID
}

func (e *AlreadyRunningError) Error() string {
	return fmt.Sprintf("FSM already running, version = %s", e.Version.String())
}

// CancelError is the cancel cause of a run stopped by Manager.Cancel. The run halts, records the
// reason, and runs its finalizers.
type CancelError struct {
	Reason string
}

func (e *CancelError) Error() string {
	return e.Reason
}

// haltError wraps the underlying error returned from a transition and signals the FSM to halt
// execution. Every RunErr.Err a backend records or rebuilds is one, which is how the admin Wait
// tells a run's outcome from a poll failure; a producer that records a bare error breaks that.
type haltError struct {
	err error
}

func (e *haltError) Error() string {
	return e.err.Error()
}

func (e *haltError) Unwrap() error {
	return e.err
}

func halt(err error) error {
	if err == nil {
		return nil
	}
	return &haltError{err: err}
}

// AbortError signals that the transition should not be retried and FSM aborted.
type AbortError struct {
	err error
}

func (e *AbortError) Error() string {
	return e.err.Error()
}

func (e *AbortError) Unwrap() error {
	return e.err
}

// Abort wraps the given err in a *AbortError.
func Abort(err error) error {
	if err == nil {
		return nil
	}
	return &AbortError{err: err}
}

// UnrecordableError is the outcome of a run whose transition ended in a way that cannot be recorded: a
// response larger than storage takes, say, or one its codec cannot encode. Running the transition again would end the same way, so the
// run halts in it instead: its response is not recorded, and its finalizers run. The transition's own
// work is done. A handler that returns the one another run ended with halts its own run, as with an
// AbortError.
//
// It does not unwrap: its cause is a codec's or a storage client's error, which may be or hold one that
// means something to the run loop.
type UnrecordableError struct {
	err error
}

func (e *UnrecordableError) Error() string {
	return e.err.Error()
}

type HandoffError struct {
	NewFSM ulid.ULID
}

func (e *HandoffError) Error() string {
	return fmt.Sprintf("FSM handoff to %s", e.NewFSM.String())
}

// Handoff wraps the given err in a *HandoffError.
func Handoff(version ulid.ULID) error {
	if (ulid.ULID{}).Compare(version) == 0 {
		return nil
	}
	return &HandoffError{
		NewFSM: version,
	}
}

type UnexpectedStateError struct {
	CurrentState  string
	ExpectedState string
}

func (e *UnexpectedStateError) Error() string {
	return fmt.Sprintf("invalid state, start_state = %s, current_state = %s", e.ExpectedState, e.CurrentState)
}

type ErrorKind string

func (k ErrorKind) String() string {
	return string(k)
}

const (
	ErrorKindSystem = "system"
	ErrorKindUser   = "user"
)

type UnrecoverableError struct {
	error error
	Kind  ErrorKind
}

func NewUnrecoverableSystemError(err error) *UnrecoverableError {
	return &UnrecoverableError{error: err, Kind: ErrorKindSystem}
}

func NewUnrecoverableUserError(err error) *UnrecoverableError {
	return &UnrecoverableError{error: err, Kind: ErrorKindUser}
}

func (e *UnrecoverableError) Error() string {
	return e.error.Error()
}

func (e *UnrecoverableError) Unwrap() error {
	return e.error
}

// isA reports whether err is, or wraps, a T.
func isA[T error](err error) bool {
	_, ok := errors.AsType[T](err)
	return ok
}

// isHalt reports whether err is a run's recorded halt rather than a transport or storage error.
func isHalt(err error) bool { return isA[*haltError](err) }

// outcomeKind classifies a run's recorded error into the kind recorded beside it, so the typed
// error is rebuilt the same on every node; nil — no halt — is unspecified.
func outcomeKind(err error) fsmv1.HaltKind {
	switch ue, unrecoverable := errors.AsType[*UnrecoverableError](err); {
	case err == nil:
		return fsmv1.HaltKind_HALT_KIND_UNSPECIFIED
	case isA[*CancelError](err):
		return fsmv1.HaltKind_HALT_KIND_CANCELED
	case isA[*AbortError](err):
		return fsmv1.HaltKind_HALT_KIND_ABORT
	case unrecoverable && ue.Kind == ErrorKindUser:
		return fsmv1.HaltKind_HALT_KIND_UNRECOVERABLE_USER
	case unrecoverable:
		return fsmv1.HaltKind_HALT_KIND_UNRECOVERABLE_SYSTEM
	case isA[*HandoffError](err):
		return fsmv1.HaltKind_HALT_KIND_HANDOFF
	case isA[*UnrecordableError](err):
		return fsmv1.HaltKind_HALT_KIND_UNRECORDABLE
	default:
		return fsmv1.HaltKind_HALT_KIND_ERROR
	}
}

// haltsRun reports whether a transition error of this kind ends the run rather than being
// retried: the kinds a handler halts with on purpose, and an unrecordable outcome, which a handler can
// only have from another run it waited for, and which stays that run's.
func haltsRun(kind fsmv1.HaltKind) bool {
	switch kind {
	case fsmv1.HaltKind_HALT_KIND_ABORT,
		fsmv1.HaltKind_HALT_KIND_UNRECOVERABLE_SYSTEM,
		fsmv1.HaltKind_HALT_KIND_UNRECOVERABLE_USER,
		fsmv1.HaltKind_HALT_KIND_HANDOFF,
		fsmv1.HaltKind_HALT_KIND_UNRECORDABLE:
		return true
	default:
		return false
	}
}

// outcomeError rebuilds a recorded run error from its kind and message, halt-wrapped as the run
// loop records it. A kind this version does not know — including the unspecified kind of a
// record written before kinds were recorded — is the message alone.
func outcomeError(kind fsmv1.HaltKind, msg string) error {
	switch kind {
	case fsmv1.HaltKind_HALT_KIND_CANCELED:
		return halt(&CancelError{Reason: msg})
	case fsmv1.HaltKind_HALT_KIND_ABORT:
		return halt(Abort(errors.New(msg)))
	case fsmv1.HaltKind_HALT_KIND_UNRECOVERABLE_SYSTEM:
		return halt(NewUnrecoverableSystemError(errors.New(msg)))
	case fsmv1.HaltKind_HALT_KIND_UNRECOVERABLE_USER:
		return halt(NewUnrecoverableUserError(errors.New(msg)))
	case fsmv1.HaltKind_HALT_KIND_UNRECORDABLE:
		return halt(&UnrecordableError{err: errors.New(msg)})
	default:
		return halt(errors.New(msg))
	}
}

// StartUnknownError reports a Start whose run may or may not exist: the write that creates it was
// sent, and storage would not say what became of it. Starting again may do the work twice. Wait on
// Version tells: ErrStartAborted is no run and never will be one, and ErrFsmNotFound is none yet,
// until a claim pass or another Start of the resource settles it, two lease timeouts on.
type StartUnknownError struct {
	Version ulid.ULID

	Err error
}

func (e *StartUnknownError) Error() string {
	return fmt.Sprintf("FSM may have started, version = %s: %v", e.Version, e.Err)
}

func (e *StartUnknownError) Unwrap() error { return e.Err }
