package fsm

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/cenkalti/backoff/v4"
	"github.com/oklog/ulid/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
)

func (m *Manager) finisher[R, W any](finalizers []FinalizerFunc) func(context.Context, *Request[R, W]) (*Response[W], error) {
	return func(ctx context.Context, req *Request[R, W]) (*Response[W], error) {
		logger := req.Log()
		run := req.Run()

		req.draining().setFinalized(false) // a retried FINISH calls them again
		for idx, f := range finalizers {
			logger.DebugContext(ctx, "calling finalizer", "finalizer", idx)
			f(ctx, req, run.fsmErr)
		}
		req.draining().setFinalized(true)

		// Carry the run's response — the last a transition supplied, marshaled once by the
		// canceller — into the terminal record, so that History, RunResult and the RPC Wait reply
		// have it without a codec here or a re-read of transition events. A halted run's is there
		// too: an earlier transition may have recorded why a later one halted the run. Finalizers
		// run for their side effects and do not reshape it.
		event := finishEvent(run, run.CurrentState)
		event.Response = req.response
		event.DiscardedSignals = m.discardedSignals(ctx, run, req.mailbox())

		if _, err := m.store.Append(ctx, run, event); err != nil {
			logger.ErrorContext(ctx, "failed to append complete event", "error", err)
			return nil, err
		}
		return nil, nil
	}
}

// finishOrGiveUp is the finisher's outermost interceptor. A finisher that failed for good, other than because the
// run is stopped or another's, has recorded no FINISH, and nothing comes after it: the run is given up, to be
// resumed later, and not left to a node that is done with it.
func finishOrGiveUp(store endRecorder) TransitionInterceptorFunc {
	return func(next TransitionFunc) TransitionFunc {
		return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
			resp, err := next(ctx, req)
			switch {
			case err == nil, errors.Is(err, ErrLeaseLost), errors.Is(err, errRunSettled), req.runContext().Err() != nil:
				return resp, err
			}
			return resp, giveUp(ctx, store, req, err)
		}
	}
}

// finishEvent builds a run's terminal FINISH event, recorded in the given state. It is the one
// shape completion is driven through: the run loop's finisher for a normal end, and a
// pre-execution cancel (cancelOwnedRun) for a run terminated before it ran.
//
// A halted run carries its error onto the FINISH event so the terminal record preserves it: once
// the archive loop reaps the manifest, the history record is the only outcome source, and
// historyOutcome reads the error off this event (the manifest's error is gone). Without it, a
// failed run would report success after archival.
func finishEvent(run Run, state string) *fsmv1.StateEvent {
	event := &fsmv1.StateEvent{
		Type:         fsmv1.EventType_EVENT_TYPE_FINISH,
		Id:           run.ID,
		ResourceType: run.TypeName,
		Action:       run.Action,
		State:        state,
	}
	run.fsmErr.stamp(event)
	return event
}

// appender records a run's transition events — everything after START — and is all a transition
// interceptor needs of a backend. START goes through Store.Start, which carries the start record.
type appender interface {
	Append(ctx context.Context, run Run, event *fsmv1.StateEvent) (ulid.ULID, error)
}

// marshalResponse encodes a response a transition supplied. The encoding is never nil: nil is a
// transition that supplied none, and a codec may encode an empty response that way.
func marshalResponse(codec Codec, resp AnyResponse) ([]byte, error) {
	b, err := codec.Marshal(resp.Any())
	if err != nil {
		return nil, err
	}
	if b == nil {
		return []byte{}, nil
	}
	return b, nil
}

// canceller records how a transition ended, a COMPLETE or a CANCEL, and does not return until it has or
// the run is no longer this node's to execute (recordEnd). It is the outermost interceptor, outside
// retry, so appending the event again never runs the body again.
func canceller(store endRecorder, instruments *instruments, codec Codec) TransitionInterceptorFunc {
	return TransitionInterceptorFunc(func(next TransitionFunc) TransitionFunc {
		return TransitionFunc(func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
			var (
				logger = req.Log()
				run    = req.Run()
				event  = endEvent(run, fsmv1.EventType_EVENT_TYPE_COMPLETE)
			)

			resp, err := next(ctx, req)
			switch haltErr, halted := errors.AsType[*haltError](err); {
			case halted:
				logger.InfoContext(ctx, "transition returned cancelable error, completing run", "error", haltErr.err)
				event = cancelEvent(run, haltErr)
			case errors.Is(err, errRepeatDone):
				// The predicate ended the repetition. The COMPLETE, with no iterations completed,
				// records the transition finished, so resume and ListActive move past it, and
				// consumes any signal the predicate received.
				event.ConsumedSignals = req.mailbox().received()
			case errors.Is(err, ErrLeaseLost), errors.Is(err, errRunSettled), err != nil && req.runContext().Err() != nil:
				// The run stops here, and is another execution's to go on with.
				return resp, err
			case err != nil:
				// The retries ended with no halt: the handler ended them (backoff.Permanent), or a
				// deadline of the caller's own did. The run ends in this transition all the same.
				logger.InfoContext(ctx, "transition failed for good, completing run", "error", err)
				err = halt(err)
				event = cancelEvent(run, err)
			default:
				logger.DebugContext(ctx, "transition completed successfully")
				event.IterationsCompleted = run.iterationsCompleted()
				event.ConsumedSignals = req.mailbox().received()
				if resp != nil && resp.Any() != nil {
					b, encodeErr := marshalResponse(codec, resp)
					if encodeErr != nil {
						logger.ErrorContext(ctx, "failed to marshal response", "error", encodeErr)
						err = haltOnRefusal(ctx, run, fmt.Errorf("encode the response: %w", encodeErr))
						event = cancelEvent(run, err)
						break
					}
					event.Response = b
				}
			}

			// The transition is over once this is recorded, and not before: the run loop starts
			// whatever comes next as soon as this returns.
			pending := &pendingAppend{}
			recordErr := recordEnd(ctx, store, instruments, req, event, pending)
			if errors.Is(recordErr, errEventRefused) {
				// Left there, the run would come back to the same transition and the same refusal each
				// time it was resumed. So it halts, and that is recorded in place of what cannot be:
				// without the response, and consuming no signal, as for any halt.
				haltErr := haltOnRefusal(ctx, run, recordErr)
				replacement := cancelEvent(run, haltErr)
				recordErr = recordEnd(ctx, store, instruments, req, replacement, &pendingAppend{replaces: pending.version})
				if errors.Is(recordErr, errReplacedRecorded) {
					// A write of the refused event landed in the meantime. This finds it, and finishes
					// what that write would have.
					recordErr = recordEnd(ctx, store, instruments, req, event, pending)
				} else {
					event, err = replacement, haltErr
				}
			}
			if errors.Is(recordErr, errEventRefused) || errors.Is(recordErr, errStoreReadOnly) {
				recordErr = giveUp(ctx, store, req, recordErr)
			}
			if recordErr != nil {
				return resp, recordErr
			}
			// Kept for the finisher, which holds no codec, to put on the FINISH.
			if event.Response != nil {
				req.setResponse(event.Response)
			}
			req.mailbox().consume(event.GetConsumedSignals())

			return resp, err
		})
	})
}

// endEvent is an event of the run's current transition.
func endEvent(run Run, kind fsmv1.EventType) *fsmv1.StateEvent {
	return &fsmv1.StateEvent{
		Type:         kind,
		Id:           run.ID,
		ResourceType: run.TypeName,
		Action:       run.Action,
		State:        run.CurrentState,
	}
}

// cancelEvent records that the current transition halted the run with err.
func cancelEvent(run Run, err error) *fsmv1.StateEvent {
	event := endEvent(run, fsmv1.EventType_EVENT_TYPE_CANCEL)
	RunErr{Err: err, State: run.CurrentState}.stamp(event)
	return event
}

func retry(tracer trace.Tracer, instruments *instruments, store appender) TransitionInterceptorFunc {
	return TransitionInterceptorFunc(func(next TransitionFunc) TransitionFunc {
		return TransitionFunc(func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
			logger := req.Log()
			run := req.Run()

			// The transition's duration counts from its first attempt across every retry.
			transitionStart := time.Now()
			observe := func(status string) {
				instruments.observeTransition(ctx, run, status, transitionStart)
			}

			boff := backoff.WithContext(&backoff.ExponentialBackOff{
				InitialInterval:     100 * time.Millisecond,
				RandomizationFactor: backoff.DefaultRandomizationFactor,
				Multiplier:          backoff.DefaultMultiplier,
				MaxInterval:         5 * time.Second,
				MaxElapsedTime:      0,
				Clock:               backoff.SystemClock,
			}, ctx)
			boff.Reset()

			transitionCtx, transitionSpan := newTransitionSpan(ctx, tracer, run)

			var (
				retryCount = RetryFromContext(ctx)
				lastErr    error // of the attempt before, nil if there was none here
				resp       AnyResponse

				// repeats reports an attempt that failed as the one before it did, going by what the
				// errors say, since that is all an ERROR event would record.
				repeats = func(err error) bool { return lastErr != nil && lastErr.Error() == err.Error() }

				// attempt runs the transition once. Its error is permanent when the retries end
				// with it.
				attempt = func() (err error) {
					defer func() {
						if r := recover(); r != nil {
							observe("panic")
							transitionSpan.SetAttributes(semconv.ExceptionStacktrace(string(debug.Stack())))
							err = fmt.Errorf("FSM %s.%s transition %s panic", run.ResourceName, run.Action, run.CurrentState)
							logger.ErrorContext(transitionCtx, "recovered", "error", err, "stack", string(debug.Stack()))
						}
					}()
					resp, err = next(withRetry(transitionCtx, retryCount), req)
					if err == nil {
						observe("ok")
						return nil
					}
					if errors.Is(err, errRepeatDone) {
						return backoff.Permanent(err)
					}

					switch kind := outcomeKind(err); {
					case haltsRun(kind):
						transitionSpan.SetAttributes(outcomeAttrs(kind)...)
						status, _ := runStatus(kind)
						observe(status)
						logger.ErrorContext(transitionCtx, "transition halted the run", "error", err, "kind", kind)
						return backoff.Permanent(halt(err))
					case errors.Is(err, ErrLeaseLost):
						// Retrying a fenced write can never succeed; the run halts and the new
						// owner drives it to completion.
						observe("lease_lost")
						logger.WarnContext(transitionCtx, "run lease lost, halting", "error", err)
						return backoff.Permanent(err)
					case errors.Is(err, errRunSettled):
						// The run has its outcome, and it is not this attempt's: another try
						// would only run the body again to be refused again.
						logger.InfoContext(transitionCtx, "run already finished, halting", "error", err)
						return backoff.Permanent(err)
					case ctx.Err() != nil:
						// Classified below, once, together with a cancel that lands in the sleep
						// between attempts.
						return backoff.Permanent(err)
					default:
						observe("error")
						logger.WarnContext(transitionCtx, "transition failed, retrying", "error", err)
						return err
					}
				}
				// recordError records a failed attempt's error when it differs from the last one
				// recorded, and reports whether the run is still this execution's to retry: an
				// append refused because the run was taken over or has finished is not.
				recordError = func(err error) error {
					if repeats(err) {
						return nil
					}
					logger.DebugContext(transitionCtx, "recording transition error")
					_, appendErr := store.Append(ctx, run, &fsmv1.StateEvent{
						Type:         fsmv1.EventType_EVENT_TYPE_ERROR,
						Id:           run.ID,
						ResourceType: run.TypeName,
						Action:       run.Action,
						State:        run.CurrentState,
						Error:        errorText(err),
						RetryCount:   retryCount,
					})
					switch {
					case errors.Is(appendErr, ErrLeaseLost):
						logger.WarnContext(transitionCtx, "run lease lost, halting", "error", appendErr)
						return appendErr
					case errors.Is(appendErr, errRunSettled):
						logger.InfoContext(transitionCtx, "run already finished, halting", "error", appendErr)
						return appendErr
					case appendErr != nil:
						logger.WarnContext(transitionCtx, "failed to record transition error", "error", appendErr)
					}
					return nil
				}
			)
			err := backoff.RetryNotify(
				// The error is recorded here, not in the notifier: the notifier cannot stop the
				// retries, and it runs before a sleep a stopped run should not wait out.
				func() error {
					err := attempt()
					if _, permanent := errors.AsType[*backoff.PermanentError](err); err == nil || permanent {
						return err
					}
					if stop := recordError(err); stop != nil {
						return backoff.Permanent(stop)
					}
					return err
				},
				boff,
				func(err error, _ time.Duration) {
					switch {
					case !repeats(err), retryCount%10 == 0:
						transitionSpan.SetAttributes(attribute.Int("fsm.retry_count", int(retryCount)))
						transitionSpan.SetStatus(codes.Error, err.Error())
						transitionSpan.End()

						lastErr = err

						transitionCtx, transitionSpan = newTransitionSpan(ctx, tracer, run)
					default:
						logger.DebugContext(transitionCtx, "retrying without recording error")
					}
					retryCount++
					logger = req.Log().With("retry_count", retryCount)
				},
			)

			if endedByContext(ctx, err) {
				observe("canceled")
				logger.InfoContext(transitionCtx, "transition canceled", "error", context.Cause(ctx))
				err = haltOnCancel(ctx, err)
			}

			transitionSpan.SetAttributes(attribute.Int("fsm.retry_count", int(retryCount)))
			transitionSpan.End()

			return resp, err
		})
	})
}

// recordRetries makes of the recorded retries what event does: count is the retry index a resumed run goes on at in
// the transition named of, an iteration of a repeated one, or the finisher. The next step has none. An ERROR has
// the index of the attempt that it is of, and that never falls within a step: one with a lower index is out of
// order, and leaves the count. The end of a step ends the count of that step, and of no other.
func recordRetries(count *uint64, of *string, event *fsmv1.StateEvent) {
	same := *of == event.GetState()
	switch event.GetType() {
	case fsmv1.EventType_EVENT_TYPE_ERROR:
		if next := event.GetRetryCount() + 1; !same || next > *count {
			*count, *of = next, event.GetState()
		}
	case fsmv1.EventType_EVENT_TYPE_COMPLETE, fsmv1.EventType_EVENT_TYPE_CANCEL:
		if same {
			*count, *of = 0, ""
		}
	}
}

// endedByContext reports whether the transition's context, not an attempt, ended the retries:
// err is then a bare error no attempt classified — RetryNotify's own ctx.Err() from its sleep,
// or the last attempt's — rather than a halt an attempt recorded. Such an end is the
// transition's outcome when an operator canceled it. A refused append is an answer whatever the
// context did meanwhile, and passes through unrecorded: a run whose lease is lost is another
// node's to cancel, and one that has finished has an outcome no cancel can replace. Taken for a
// cancel, either would have this node run finalizers for a run that is not its own.
func endedByContext(ctx context.Context, err error) bool {
	if succeeded(err) || ctx.Err() == nil {
		return false
	}
	return !isHalt(err) && !errors.Is(err, ErrLeaseLost) && !errors.Is(err, errRunSettled)
}

// haltOnCancel turns err into a halt carrying the operator's reason when ctx was ended by
// Manager.Cancel, so the run records it and finishes. A shutdown or a lost lease passes through:
// the run stops without a record and its next owner resumes it.
func haltOnCancel(ctx context.Context, err error) error {
	cerr, ok := errors.AsType[*CancelError](context.Cause(ctx))
	if !ok {
		return err
	}
	return halt(cerr)
}

// cancelReason does for a transition without retry what retry does at its end: a cancel that ended it is
// recorded with the operator's reason.
func cancelReason(next TransitionFunc) TransitionFunc {
	return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
		resp, err := next(ctx, req)
		if endedByContext(ctx, err) {
			err = haltOnCancel(ctx, err)
		}
		return resp, err
	}
}

func newTransitionSpan(ctx context.Context, tracer trace.Tracer, run Run) (context.Context, trace.Span) {
	attrs := []attribute.KeyValue{
		attribute.String("fsm.action", run.Action),
		attribute.String("fsm.state", run.CurrentState),
		attribute.String("fsm.type", run.ResourceName),
		attribute.String(fmt.Sprintf("%s.id", run.ResourceName), run.ID),
		attribute.String(fmt.Sprintf("%s.version", run.ResourceName), run.StartVersion.String()),
	}
	if run.iterated {
		attrs = append(attrs, attribute.Int("fsm.iteration", run.Iteration))
	}
	return tracer.Start(ctx, fmt.Sprintf("%s.%s", run.ResourceName, run.CurrentState), trace.WithSpanKind(trace.SpanKindInternal), trace.WithAttributes(attrs...))
}
