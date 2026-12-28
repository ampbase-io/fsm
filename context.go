package fsm

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel/trace"
)

type contextKey string

func (c contextKey) String() string {
	return string(c)
}

var (
	retryContextKey     = contextKey("retry")
	isRestartContextKey = contextKey("is-restart")
)

func withRetry(ctx context.Context, count uint64) context.Context {
	return context.WithValue(ctx, retryContextKey, count)
}

// RetryFromContext is the retry index of the attempt ctx is of, at the step the run is in: a transition, one
// iteration of a repeated one, or the finalizers. It is zero at a step's first attempt, and one higher after each
// that fails. It is not a count of all failures once a run has been resumed: the step the run was in goes on one
// past the last attempt recorded, as its initializers find too, and an attempt that fails with the same error as
// the one before it is not recorded.
//
// The index is that of the run whose context ctx is: a run that is started from another run's handler, finalizer,
// initializer or interceptor begins at zero.
func RetryFromContext(ctx context.Context) uint64 {
	v := ctx.Value(retryContextKey)
	if v == nil {
		return 0
	}
	return v.(uint64)
}

func withRestart(ctx context.Context, restart bool) context.Context {
	return context.WithValue(ctx, isRestartContextKey, restart)
}

func IsRestartFromContext(ctx context.Context) bool {
	v := ctx.Value(isRestartContextKey)
	if v == nil {
		return false
	}
	return v.(bool)
}

// asRun is ctx with what the library puts in a run's context as this run has it. ctx is a caller's, who may be a
// step of another run, a finalizer or an initializer: that run's retries and restart are not this one's. The rest
// of its values stay, its span too, which this run's is a child of or linked to (run). A value that the library
// gives a run to read back goes here, where every run begins.
func asRun(ctx context.Context, restart bool, retries uint64) context.Context {
	return withRestart(withRetry(ctx, retries), restart)
}

// joined ends as its Context does, in the same call and with the same cause, and has the values of another
// context, which it does not end with.
type joined struct {
	context.Context
	values context.Context
}

// ending has an end and no values, so what it answers for a key is about that end.
var ending, _ = context.WithCancel(context.Background())

// Value answers from Context only what the context package asks to find what a context ends with: context.Cause
// does, and so does a context derived from this one, to end in the same call.
func (c joined) Value(key any) any {
	switch {
	case key == followKey{}:
		return nil // the end of the context whose values these are is not this one's
	case ending.Value(key) != nil:
		return c.Context.Value(key)
	}
	return c.values.Value(key)
}

// returnedContext is what an initializer returned, as the run goes on with it (rejoin). Err and endOf have it
// follow the returned one first. Done does not: the returned one may be of a type that answers late, and a
// handler has to get to wait for its run's end.
type returnedContext struct {
	joined
	follow func() // ends it if the returned context has ended
}

func (c returnedContext) Err() error {
	c.follow()
	return c.Context.Err()
}

func (c returnedContext) Value(key any) any {
	if key == (followKey{}) {
		c.follow()
	}
	return c.joined.Value(key)
}

// followKey is the key that endOf asks for. It has no value.
type followKey struct{}

// endOf is ctx.Err for whoever is about to begin something under ctx. A context that an interceptor derived from
// a step's hears of the end of what an initializer returned a moment later; this has the step's follow first,
// which ends those derived from it too.
//
// Err is asked only once Done is closed. It follows too, and with several initializers, each asking the one
// before it, the asking would double with each.
func endOf(ctx context.Context) error {
	ctx.Value(followKey{})
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		return nil
	}
}

// endedWith is why a run's step ends once returned has. That may be since own did, whose cause it may not have,
// and which may have yet to tell its other children.
func endedWith(own, returned context.Context) error {
	if own.Err() != nil {
		return context.Cause(own)
	}
	return context.Cause(returned)
}

// timerSkew bounds the wait for a timer that is due, should the clock have been set in between.
const timerSkew = time.Second

// rejoin is the context an initializer returned, as the run goes on with it: with its values, deadline
// and cancellation, and with the run's own end, retries, restart and span, though it may not derive from
// the run's context own. A run whose context does not end with it could be neither canceled nor stopped.
// A span the initializer started stays.
//
// It is a child of own and follows the returned context, and not the other way round: a cancel or a stop of the
// run has ended it, and all derived from it, by the time that returns. An end of the returned context's own is
// known to whoever asks this one for Err, or endOf. Who waits on Done, or asks a derived context, hears of it a
// moment later. It holds nothing once own has ended.
func rejoin(own, returned context.Context) context.Context {
	ends, cancel := context.WithCancelCause(own)
	stopTimer := func() {}
	deadline, timed := returned.Deadline()
	if timed {
		ends, stopTimer = context.WithDeadline(ends, deadline)
	}
	// Once told returns, ends has told all that is derived from it: Cause waits for a cancel under way.
	told := func() { _ = context.Cause(ends) }
	follow := func() {
		if ends.Err() != nil {
			told()
			return
		}
		err := endOf(returned)
		if err == nil {
			return
		}
		if timed && errors.Is(err, context.DeadlineExceeded) && time.Until(deadline) <= 0 {
			// The deadline is this one's too, and its timer is due, which ends it as a deadline does. Of two
			// timers for one instant either may be first.
			select {
			case <-ends.Done():
				told()
				return
			case <-time.After(timerSkew):
			}
		}
		cancel(endedWith(own, returned))
		told() // another may have been first
	}
	follow() // it may have ended already, and AfterFunc does not wait
	unlink := context.AfterFunc(returned, follow)
	context.AfterFunc(ends, func() {
		unlink()
		stopTimer()
	})

	var ctx context.Context = returnedContext{joined{ends, returned}, follow}
	ctx = withRetry(ctx, RetryFromContext(own))
	ctx = withRestart(ctx, IsRestartFromContext(own))
	if !trace.SpanContextFromContext(ctx).IsValid() {
		ctx = trace.ContextWithSpan(ctx, trace.SpanFromContext(own))
	}
	return ctx
}
