package fsm

import (
	"context"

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

// rejoin is the context an initializer returned, as the run goes on with it: with its values, deadline
// and cancellation, and with the run's own end, retries, restart and span, though it may not derive from
// the run's context own. A run whose context does not end with it could be neither canceled nor stopped.
// A span the initializer started stays. It holds nothing once own has ended.
func rejoin(own, returned context.Context) context.Context {
	ctx, cancel := context.WithCancelCause(returned)
	end := func() { cancel(context.Cause(own)) }
	context.AfterFunc(own, end)
	if own.Err() != nil {
		end() // before anything starts under it: AfterFunc does not wait
	}
	ctx = withRetry(ctx, RetryFromContext(own))
	ctx = withRestart(ctx, IsRestartFromContext(own))
	if !trace.SpanContextFromContext(ctx).IsValid() {
		ctx = trace.ContextWithSpan(ctx, trace.SpanFromContext(own))
	}
	return ctx
}
