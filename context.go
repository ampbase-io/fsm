package fsm

import "context"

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

// RetryFromContext is the retry index of the attempt ctx is of: zero for a run's first at a transition, or at an
// iteration of one that repeats, and one higher after each that fails. It is not a count of all the run's failures.
//
// Once a run has been resumed, every transition left to it begins at the index its record had when it was resumed,
// and not only the one that was interrupted. That is the index of the last failed attempt that was recorded, not of
// the one after it, or zero if none was. An attempt that fails with the same error as the one before it is not
// recorded. So a resumed run may see again an index that it had already reached.
//
// The index is that of the run whose context ctx is: a run that is started from another run's handler, finalizer,
// initializer or interceptor begins at zero. An initializer that returns a context which does not derive from the
// one it was given replaces the index too, with what that context has.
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
