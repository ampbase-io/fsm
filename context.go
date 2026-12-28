package fsm

import (
	"context"
	"errors"
	"sync/atomic"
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

// RetryFromContext is the retry index of the attempt ctx is of: zero for a run's first at a transition, and one
// higher after each that fails. It is not a count of all failures once a run has been resumed: each transition left
// to it then begins at the index recorded last, that of an attempt that failed, and one that fails with the same
// error as the attempt before it is not recorded.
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
	case key == followKey{}, key == stepKey{}:
		return nil // the end and the step of the context whose values these are are not this one's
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

// callersValues is what a run is started with, which may be the context of another run's step. What the library
// asks a context of its own for ends here: that other run answers for itself, and a caller's type may answer late.
type callersValues struct{ context.Context }

func (c callersValues) Value(key any) any {
	switch key {
	case followKey{}, stepKey{}:
		return nil
	}
	return c.Context.Value(key)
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
	return toldEnd(ctx)
}

// toldEnd is ctx.Err if ctx has ended by what it has been told.
func toldEnd(ctx context.Context) error {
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

	return withRunsOwn(returnedContext{joined{ends, returned}, follow}, own)
}

// withRunsOwn is ctx, which a caller's code made, with what the library put in the run's context own: its
// retries and restart, and its span unless ctx has one.
func withRunsOwn(ctx, own context.Context) context.Context {
	ctx = withRetry(ctx, RetryFromContext(own))
	ctx = withRestart(ctx, IsRestartFromContext(own))
	if !trace.SpanContextFromContext(ctx).IsValid() {
		ctx = trace.ContextWithSpan(ctx, trace.SpanFromContext(own))
	}
	return ctx
}

// stepKey is the key under which a stepMark is found.
type stepKey struct{}

// stepMark marks the context of a step, and what is held to it (holdTo). All that is made of either with its values
// carries the mark of the nearest.
type stepMark struct {
	step *context.Context

	// done is Done of the context that the mark is on: what has another ends otherwise.
	done <-chan struct{}

	// settle is that of a heldContext, and nil on the step's own.
	settle func()
}

// withStep is ctx as the context of a step: what a caller's code makes of it is held to it (holdTo).
func withStep(ctx context.Context) context.Context {
	mark := &stepMark{step: new(context.Context), done: ctx.Done()}
	ctx = context.WithValue(ctx, stepKey{}, mark)
	*mark.step = ctx
	return ctx
}

// markOf is the mark that ctx carries, or nil.
func markOf(ctx context.Context) *stepMark {
	mark, _ := ctx.Value(stepKey{}).(*stepMark)
	return mark
}

// heldContext is what a caller's code made of a step's context, as what is further in runs under it (holdTo). It
// is a child of what it was given. Err and endOf have it settled first, whether it is over.
type heldContext struct {
	context.Context
	settle func()
	mark   *stepMark // nil if the step has none

	// because is the Err of what ended this one, if the context package did not: it would say Canceled.
	because *atomic.Pointer[error]
}

func (c heldContext) Err() error {
	c.settle()
	err := c.Context.Err()
	if because := c.because.Load(); because != nil && err == context.Canceled {
		return *because
	}
	return err
}

func (c heldContext) Value(key any) any {
	switch key {
	case followKey{}:
		c.settle()
		return nil
	case stepKey{}:
		return c.mark
	}
	return c.Context.Value(key)
}

// holdTo is what a caller's code made of the step's context, given, as the step goes on under it: it ends with the
// step too, whatever that code did. It is given itself if that is the step's, or one held to it already, with no
// more than values added. Release lets it go, and ends it.
//
// It is a child of given and follows the step, and what comes of rejoin is the other way round. Most of what is
// given here derives from the step's and has that end already, in the same call, with all that the context package
// tells of it. Only one that does not hears of the step's end from a goroutine, a moment later, unless it is asked
// for Err, or by endOf. Which of the two it is cannot be seen before the step ends.
func holdTo(step, given context.Context) (ctx context.Context, release func()) {
	of, outer := markOf(step), markOf(given)
	known := of != nil && outer != nil && outer.step == of.step // given has the step's values
	switch {
	case known && given.Done() == outer.done, of == nil && given.Done() == step.Done():
		return given, func() {}
	}
	ends, cancel := context.WithCancelCause(given)
	because := &atomic.Pointer[error]{}
	askGiven := func() error { return endOf(given) }
	nested := known && outer.settle != nil
	if nested {
		askGiven = func() error {
			outer.settle()
			return toldEnd(given) // which endOf would have outer follow once more, doubling with each hold
		}
	}
	// tell ends this one if by has ended, with err. Cause waits until by has told all that derive from it: if this
	// one is not among them it is told here.
	tell := func(by context.Context, err error) {
		if err == nil || ends.Err() != nil {
			return
		}
		if cause := context.Cause(by); ends.Err() == nil {
			if !nested { // else it says what it would if outer had told it first
				because.CompareAndSwap(nil, &err)
			}
			cancel(cause)
		}
	}
	// The given one may be of a type that takes its time to answer. So nobody asks it, nor one further out, before
	// the step, or once this has ended, and the step is asked again after it.
	settle := func() {
		tell(step, endOf(step))
		if ends.Err() == nil {
			tell(given, askGiven())
			tell(step, endOf(step))
		}
		_ = context.Cause(ends) // and until this one has told all that derive from it
	}
	unfollow := context.AfterFunc(step, settle)
	var mark *stepMark
	if of != nil {
		mark = &stepMark{step: of.step, done: ends.Done(), settle: settle}
	}
	ctx = heldContext{ends, settle, mark, because}
	if !known {
		ctx = withRunsOwn(ctx, step)
	}
	return ctx, func() {
		unfollow()
		cancel(nil)
	}
}
