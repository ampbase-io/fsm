package fsm

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"sync/atomic"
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

			transitionCtx, transitionSpan, release := newTransitionSpan(ctx, tracer, run)
			defer func() { release() }()

			var (
				retryCount = RetryFromContext(ctx)
				lastErr    = errors.New("initial error")
				resp       AnyResponse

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
					if lastErr.Error() == err.Error() {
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
					case lastErr.Error() != err.Error(), retryCount%10 == 0:
						transitionSpan.SetAttributes(attribute.Int("fsm.retry_count", int(retryCount)))
						transitionSpan.SetStatus(codes.Error, err.Error())
						transitionSpan.End()

						lastErr = err

						release()
						transitionCtx, transitionSpan, release = newTransitionSpan(ctx, tracer, run)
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

// attempt is one try at a transition, as the caller's interceptors see it. Each call of next is for one: the
// request says which, or the context if the request is an interceptor's own. An interceptor may replace either, so
// next is given both with the attempt on them again (heldToAttempt), and no two interceptors lose it between them.
type attempt struct {
	// ctx is the context of the step, which what an interceptor gives next is held to (holdTo).
	ctx context.Context

	// at is the transition's own, so next of one is not called for another.
	at *callerChain

	// over is set once the attempt has returned. Later calls of next begin nothing.
	over atomic.Bool

	// mu guards Msg and W of a request as copies of it are made and taken back: an interceptor may call next with
	// one several times at once.
	mu sync.Mutex
}

// end has later calls of next begin nothing, and those still going leave nothing.
func (a *attempt) end() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.over.Store(true)
}

// callerChain is what the calls of next of one transition have in common.
type callerChain struct{ _ byte }

func newAttempt(ctx context.Context, at *callerChain) *attempt {
	a := &attempt{at: at}
	a.ctx = context.WithValue(ctx, stepKey{}, &stepMark{of: a, done: ctx.Done()})
	return a
}

// callers is the chain's place for the caller's interceptors: they run in an attempt of their own, with a request
// of its own.
func callers(interceptors []TransitionInterceptorFunc) []TransitionInterceptorFunc {
	if len(interceptors) == 0 {
		return nil
	}
	at := &callerChain{}
	chain := []TransitionInterceptorFunc{func(next TransitionFunc) TransitionFunc {
		return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
			if err := endOf(ctx); err != nil {
				return nil, err
			}
			a := newAttempt(ctx, at)
			issued := req.issue(a)
			defer a.end()
			resp, err := next(a.ctx, issued)
			req.takeBack(issued, resp)
			return resp, a.misused(err)
		}
	}}
	for _, interceptor := range interceptors {
		chain = append(chain, func(next TransitionFunc) TransitionFunc { return interceptor(at.heldToAttempt(next)) })
	}
	return chain
}

// heldToAttempt runs next for the attempt that it is called for: under the context an interceptor gave it, held to
// the step's (holdTo), and with a request that is the attempt's. It runs nothing if either context has ended or the
// attempt has returned.
func (at *callerChain) heldToAttempt(next TransitionFunc) TransitionFunc {
	return func(given context.Context, req AnyRequest) (AnyResponse, error) {
		a, err := at.attemptOf(given, req)
		if err != nil {
			return nil, err
		}
		ctx, release := holdTo(a.ctx, given)
		defer release()
		// Asked last: the run may have ended while the given context was, whose code may take its time.
		if err := endOf(ctx); err != nil {
			return nil, err
		}
		if a.over.Load() {
			return nil, errAttemptOver
		}
		// One wrapped in an interceptor's own type is given on as it is, for one further in to take out again.
		if req == nil || req.itself() != req {
			return next(ctx, req)
		}
		issued := req.issue(a)
		resp, err := next(ctx, issued)
		req.takeBack(issued, resp)
		return resp, err
	}
}

var (
	errNoAttempt = errors.New("an interceptor called next with a request of its own and a context that has none of the values of its own context: the library cannot tell which run that is for")

	errOtherTransition = errors.New("an interceptor called next with the request or the context of another transition")

	// errAttemptOver is a cancellation to whoever calls late. An attempt may return it because the interceptor kept
	// a request or a context, or because a goroutine of an earlier attempt left it the error: it fails like any other.
	errAttemptOver = fmt.Errorf("next was called for an attempt that has returned: %w", context.Canceled)
)

// misused is err as the outcome of the attempt, if that is what next said to a call that is for no attempt of the
// transition. Tried again the interceptor would do the same, so it halts the run, unless that has ended: then the
// end is the outcome, as for any other step.
func (a *attempt) misused(err error) error {
	if !errors.Is(err, errNoAttempt) && !errors.Is(err, errOtherTransition) {
		return err
	}
	if ended := endOf(a.ctx); ended != nil {
		return ended
	}
	return NewUnrecoverableSystemError(err)
}

// isOver is errAttemptOver once the attempt that the request was issued for has returned.
func isOver(req AnyRequest) error {
	if req == nil {
		return nil
	}
	if a := req.issuedFor(); a != nil && a.over.Load() {
		return errAttemptOver
	}
	return nil
}

// attemptOf is the attempt that next is called for: the one the request was issued for, or that of the context if
// the request is an interceptor's own. A call that names none, or one of another transition, runs nothing (misused).
func (at *callerChain) attemptOf(given context.Context, req AnyRequest) (*attempt, error) {
	var a *attempt
	if req != nil {
		a = req.issuedFor()
	}
	if mark := markOf(given); a == nil && mark != nil {
		a = mark.of
	}
	switch {
	case a == nil:
		return nil, errNoAttempt
	case a.over.Load():
		return nil, errAttemptOver
	case a.at != at:
		return nil, errOtherTransition
	}
	return a, nil
}

// newTransitionSpan starts the span of an attempt at the transition. The tracer may have returned a context of
// its own making, which release lets go.
func newTransitionSpan(ctx context.Context, tracer trace.Tracer, run Run) (spanCtx context.Context, span trace.Span, release func()) {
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
	spanCtx, span = tracer.Start(ctx, fmt.Sprintf("%s.%s", run.ResourceName, run.CurrentState), trace.WithSpanKind(trace.SpanKindInternal), trace.WithAttributes(attrs...))
	spanCtx, release = holdTo(ctx, spanCtx)
	return spanCtx, span, release
}
