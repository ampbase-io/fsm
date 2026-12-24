package fsm

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/aws/smithy-go"
	"github.com/cenkalti/backoff/v4"
	"github.com/oklog/ulid/v2"
	"go.etcd.io/bbolt"
	"google.golang.org/protobuf/proto"
)

// endRecorder is what recording how a transition ended needs of a backend.
type endRecorder interface {
	appender
	ForgetRun(run Run) error

	// recorded reports whether an attempt to append the event is in the run's record (run.pending),
	// whatever that attempt was answered.
	recorded(ctx context.Context, run Run, event *fsmv1.StateEvent) (bool, error)
}

var (
	// errEventRefused reports an event the backend will never take, for what is in it.
	errEventRefused = errors.New("storage refuses the event")

	// errStoreReadOnly reports a store that takes no write at all in this process any more.
	errStoreReadOnly = errors.New("store takes no writes")

	// errReplacedRecorded refuses an event whose place in the record is taken: the one it was to replace
	// is recorded after all (pendingAppend.replaces).
	errReplacedRecorded = errors.New("the event to replace is recorded")

	// errAppendUnanswered is an append that is to be tried again. What the store said is not wrapped with
	// it: at most it is in the message.
	errAppendUnanswered = errors.New("append unanswered")

	// errGivenUp reports a run that stops here with nothing recorded of how its transition ended, and so
	// with no outcome (giveUp).
	errGivenUp = errors.New("run given up")
)

// pendingAppend is one event on its way into a run's record, across every Append it takes. A backend
// notes the version it is about to write the event under, so a later attempt finds what an earlier one
// wrote and had no answer for.
type pendingAppend struct {
	version ulid.ULID

	// replaces is the version of the event this one takes the place of. A write of that one may still be
	// on its way, so a backend where that can happen records only one of the two.
	replaces ulid.ULID
}

// recordGrace is how long a write of the record may go on after a shutdown has stopped its run.
const recordGrace = time.Second

// appendEnd is what an Append of a transition's end came to.
type appendEnd int

const (
	appendUnanswered appendEnd = iota // the event may or may not be recorded: append it again
	appendRecorded                    // the event is recorded
	appendFenced                      // the run is not this node's any more
	appendSettled                     // the run finished without this event
	appendRefused                     // the backend refuses this event, and always will
	appendReadOnly                    // the backend takes no event any more
	appendReplaced                    // the event this one was to replace is recorded
)

// classifyAppend is the one place an error of Append is told apart for the end of a transition. What it
// does not know is storage that failed, which passes. A refusal that names no fault of the event counts
// as that, credentials included: an operator can put it right, and the run need not end for it.
func classifyAppend(err error) appendEnd {
	switch {
	case err == nil:
		return appendRecorded
	case errors.Is(err, errAppendUnanswered):
		return appendUnanswered
	case errors.Is(err, ErrLeaseLost):
		return appendFenced
	case errors.Is(err, errRunSettled):
		return appendSettled
	case errors.Is(err, errReplacedRecorded):
		return appendReplaced
	case errors.Is(err, bbolt.ErrDatabaseReadOnly), errors.Is(err, bbolt.ErrDatabaseNotOpen), errors.Is(err, bbolt.ErrInvalidMapping):
		return appendReadOnly
	case eventRefused(err):
		return appendRefused
	}
	return appendUnanswered
}

// eventRefused reports an error that is about the event itself, so another one may be taken.
func eventRefused(err error) bool {
	if op, ok := errors.AsType[*smithy.OperationError](err); ok && op.OperationName == "GetObject" {
		return false // an append reads the manifest too, and what that is answered is not about the event
	}
	for _, refusal := range []error{
		proto.Error, // it does not marshal
		errInvalidEventType,
		errObjectWriteTooLarge,
		bbolt.ErrKeyRequired,
		bbolt.ErrKeyTooLarge,
		bbolt.ErrValueTooLarge,
	} {
		if errors.Is(err, refusal) {
			return true
		}
	}
	if api, ok := errors.AsType[smithy.APIError](err); ok {
		switch api.ErrorCode() {
		case "EntityTooLarge", "KeyTooLongError":
			return true
		}
	}
	return hasHTTPStatus(err, http.StatusRequestEntityTooLarge) || hasHTTPStatus(err, http.StatusRequestURITooLong)
}

// recordEnd records how the current transition ended, and returns nil only once that is recorded: until
// then the transition is not over, and nothing that comes after it may start. An append that storage
// did not take is sent again for as long as the run is this node's to execute. The transition's body is
// not run again for it.
//
// An operator's cancel does not end the attempts: the transition did end, and the record of the cancel
// has to come after it, through the same storage. A shutdown or a lost lease does, and whoever resumes
// the run executes the transition again.
//
// A refusal is the answer to one attempt, and says nothing of an earlier one that had none. So it stands
// only once the record has been read and the event is not in it.
func recordEnd(ctx context.Context, store endRecorder, instruments *instruments, req AnyRequest, event *fsmv1.StateEvent, pending *pendingAppend) error {
	logger, run := req.Log(), req.Run()
	run.pending = pending

	untilStopped, release := finalizerContext(ctx, req.runContext())
	defer release()
	writes, endWrites := writeContext(untilStopped)
	defer endWrites()

	// What the store answers stays out of backoff's sight, which would take a PermanentError anywhere in it
	// for an order to stop.
	var err error
	retries := 0
	backoff.RetryNotify(
		func() error {
			_, err = store.Append(writes, run, event)
			if classifyAppend(err) == appendRefused {
				err = confirmRefusal(writes, store, run, event, err)
			}
			if classifyAppend(err) == appendUnanswered {
				return errAppendUnanswered
			}
			return nil
		},
		backoff.WithContext(expBackoff(100*time.Millisecond, 5*time.Second), untilStopped),
		func(_ error, next time.Duration) {
			retries++
			instruments.recordRetry(ctx, run)
			if retries == 1 {
				logger.WarnContext(ctx, "failed to record the transition, holding the run until it is recorded", "error", err, "event", event.GetType())
				return
			}
			logger.DebugContext(ctx, "still failing to record the transition", "error", err, "retries", retries, "next", next)
		},
	)

	switch classifyAppend(err) {
	case appendRecorded:
		if retries > 0 {
			logger.InfoContext(ctx, "transition recorded", "retries", retries)
		}
		return nil
	case appendFenced:
		// A fenced append means the run must halt here even though the transition itself
		// succeeded; swallowing it would keep executing without a durable record.
		logger.WarnContext(ctx, "append fenced, halting run", "error", err)
		return err
	case appendSettled:
		// The run finished under this execution: there is no next transition to run.
		logger.InfoContext(ctx, "run already finished, halting", "error", err)
		return err
	case appendReplaced:
		logger.InfoContext(ctx, "the refused transition is recorded after all")
		return err
	case appendRefused:
		logger.ErrorContext(ctx, "storage refuses to record the transition", "error", err, "event", event.GetType())
		return fmt.Errorf("%w: %w", errEventRefused, err)
	case appendReadOnly:
		return fmt.Errorf("%w: %w", errStoreReadOnly, err)
	}
	logger.WarnContext(ctx, "run stopped before its transition was recorded", "error", err, "retries", retries)
	return err
}

// writeContext is what a write of the record runs under: runCtx, which ends when the run is stopped, so a
// stalled request holds up neither a shutdown nor a run whose lease is gone. A shutdown leaves the write
// recordGrace more: a handler that finishes as the node drains has done its work, and unrecorded it would
// be done again.
func writeContext(runCtx context.Context) (context.Context, func()) {
	writes, cancel := context.WithCancelCause(context.WithoutCancel(runCtx))
	unlink := context.AfterFunc(runCtx, func() {
		cause := context.Cause(runCtx)
		if errors.Is(cause, ErrShutdown) {
			select {
			case <-time.After(recordGrace):
			case <-writes.Done():
			}
		}
		cancel(cause)
	})
	return writes, func() {
		unlink()
		cancel(nil)
	}
}

// confirmRefusal returns nil if the refused event is recorded all the same, the refusal if it is not, and
// errAppendUnanswered if the store could not say. Why it could not is no answer about the event, whatever
// it looks like.
func confirmRefusal(ctx context.Context, store endRecorder, run Run, event *fsmv1.StateEvent, refusal error) error {
	switch recorded, err := store.recorded(ctx, run, event); {
	case err != nil:
		return fmt.Errorf("%w: read whether an event refused with %q is recorded: %v", errAppendUnanswered, refusal, err)
	case recorded:
		return nil
	}
	return refusal
}

// haltOnRefusal is what a run halts with when how its transition ended cannot be recorded. An
// operator's cancel that has reached it by then stays its outcome: Cancel has answered its caller.
func haltOnRefusal(ctx context.Context, run Run, refusal error) error {
	if cancel, canceled := errors.AsType[*CancelError](context.Cause(ctx)); canceled {
		return halt(cancel)
	}
	return halt(&UnrecordableError{err: fmt.Errorf("transition %s cannot be recorded: %w", run.CurrentState, refusal)})
}

// giveUp stops a run here when not even its halt can be recorded, and leaves it to a later resume. On a
// lease-coordinated backend its lease is given back, as after a failed resume: a live node that is not
// executing the run must not go on owning it. BoltDB has nothing to give back, and to forget the run
// there would tell its waiters, a run that starts after it among them, that there is none.
func giveUp(ctx context.Context, store endRecorder, req AnyRequest, cause error) error {
	logger := req.Log()
	logger.ErrorContext(ctx, "nothing can be recorded, giving the run up to be resumed later", "error", cause)
	if _, leased := store.(executionHolder); leased {
		if err := store.ForgetRun(req.Run()); err != nil {
			logger.ErrorContext(ctx, "failed to give the run back", "error", err)
		}
	}
	return fmt.Errorf("%w: %w", errGivenUp, cause)
}

// appendFailureLevel is the level a backend logs a failed append at: a caller that appends the event
// again reports the failure itself, once.
func appendFailureLevel(run Run) slog.Level {
	if run.pending != nil {
		return slog.LevelDebug
	}
	return slog.LevelError
}
