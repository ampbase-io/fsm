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
	if ending.Value(key) != nil {
		return c.Context.Value(key)
	}
	return c.values.Value(key)
}

// returnedContext is what an initializer returned, as the run goes on with it (rejoin).
type returnedContext struct {
	joined
	follow func() // ends it if the returned context has ended
}

// Err follows first, so a step is not begun under a context that the initializer's own code has ended.
func (c returnedContext) Err() error {
	if err := c.Context.Err(); err != nil {
		return err
	}
	c.follow()
	return c.Context.Err()
}

// endedWith is why a run's step ends once returned has. That may be since own did, whose cause it may not have,
// and which may have yet to tell its other children.
func endedWith(own, returned context.Context) error {
	if own.Err() != nil {
		return context.Cause(own)
	}
	return context.Cause(returned)
}

// rejoin is the context an initializer returned, as the run goes on with it: with its values, deadline
// and cancellation, and with the run's own end, retries, restart and span, though it may not derive from
// the run's context own. A run whose context does not end with it could be neither canceled nor stopped.
// A span the initializer started stays.
//
// It is a child of own and follows the returned context, and not the other way round: a cancel or a stop of the
// run has ended it by the time that returns, and no step is begun, repeated or tried again under it. It hears a
// moment later of an end of the returned context's own, unless asked for Err. It holds nothing once own has ended.
func rejoin(own, returned context.Context) context.Context {
	ends, cancel := context.WithCancelCause(own)
	stopTimer := func() {}
	deadline, timed := returned.Deadline()
	if timed {
		ends, stopTimer = context.WithDeadline(ends, deadline)
	}
	follow := func() {
		err := returned.Err()
		if err == nil || (timed && errors.Is(err, context.DeadlineExceeded) && time.Until(deadline) <= 0) {
			return // the deadline is this one's too, and ends it as one
		}
		cancel(endedWith(own, returned))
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
