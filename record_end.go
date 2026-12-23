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
}

var (
	// errEventRefused reports an event the backend will never take, for what is in it.
	errEventRefused = errors.New("storage refuses the event")

	// errStoreReadOnly reports a store that takes no write at all in this process any more.
	errStoreReadOnly = errors.New("store takes no writes")

	// errGivenUp reports a run that stops here with nothing recorded of how its transition ended, and so
	// with no outcome (giveUp).
	errGivenUp = errors.New("run given up")
)

// pendingAppend is one event on its way into a run's record, across every Append it takes. A backend
// notes the version it is about to write the event under, so a later attempt finds what an earlier one
// wrote and had no answer for.
type pendingAppend struct {
	version ulid.ULID
}

// appendEnd is what an Append of a transition's end came to.
type appendEnd int

const (
	appendUnanswered appendEnd = iota // the event may or may not be recorded: append it again
	appendRecorded                    // the event is recorded
	appendFenced                      // the run is not this node's any more
	appendSettled                     // the run finished without this event
	appendRefused                     // the backend refuses this event, and always will
	appendReadOnly                    // the backend takes no event any more
)

// classifyAppend is the one place an error of Append is told apart for the end of a transition. What it
// does not know is storage that failed, which passes. A refusal that names no fault of the event counts
// as that, credentials included: an operator can put it right, and the run need not end for it.
func classifyAppend(err error) appendEnd {
	switch {
	case err == nil:
		return appendRecorded
	case errors.Is(err, ErrLeaseLost):
		return appendFenced
	case errors.Is(err, errRunSettled):
		return appendSettled
	case errors.Is(err, bbolt.ErrDatabaseReadOnly), errors.Is(err, bbolt.ErrDatabaseNotOpen), errors.Is(err, bbolt.ErrInvalidMapping):
		return appendReadOnly
	case eventRefused(err):
		return appendRefused
	}
	return appendUnanswered
}

// eventRefused reports an error that is about the event itself, so another one may be taken.
func eventRefused(err error) bool {
	for _, refusal := range []error{
		proto.Error, // it does not marshal
		errInvalidEventType,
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
func recordEnd(ctx context.Context, store endRecorder, instruments *instruments, req AnyRequest, event *fsmv1.StateEvent) error {
	logger, run := req.Log(), req.Run()
	run.pending = &pendingAppend{}

	untilStopped, release := finalizerContext(ctx, req.runContext())
	defer release()

	retries := 0
	err := backoff.RetryNotify(
		func() error {
			_, err := store.Append(ctx, run, event)
			if classifyAppend(err) != appendUnanswered {
				return backoff.Permanent(err)
			}
			return err
		},
		backoff.WithContext(expBackoff(100*time.Millisecond, 5*time.Second), untilStopped),
		func(err error, next time.Duration) {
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
	case appendRefused:
		logger.ErrorContext(ctx, "storage refuses to record the transition", "error", err, "event", event.GetType())
		return fmt.Errorf("%w: %w", errEventRefused, err)
	case appendReadOnly:
		return fmt.Errorf("%w: %w", errStoreReadOnly, err)
	}
	logger.WarnContext(ctx, "run stopped before its transition was recorded", "error", err, "retries", retries)
	return err
}

// haltOnRefusal is what a run halts with when storage refuses to record how its transition ended. An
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
