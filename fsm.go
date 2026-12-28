package fsm

//go:generate rm -rf gen
//go:generate go run github.com/bufbuild/buf/cmd/buf@v1.28.1 generate

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"
	"weak"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/benbjohnson/immutable"
	"github.com/cenkalti/backoff/v4"
	"github.com/oklog/ulid/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

type Request[R, W any] struct {
	Msg *R
	W   Response[W]

	// base is the Manager's logger; logger is base with the run's attributes, rebuilt from
	// base on every transition rather than derived from the previous transition's logger (slog's
	// With appends, so the attributes would accumulate).
	base, logger *slog.Logger
	run          Run

	// response is the last transition's marshaled W, stashed by the canceller (which already
	// holds the codec) so the finisher can record it in the terminal record without a codec of
	// its own.
	response []byte

	// signals delivers the run's signals; nil for a run whose FSM accepts none.
	signals *mailbox

	// stops ends when the run is stopped short of an outcome, by a shutdown or a lost lease, and not
	// on an operator's cancel, which is all a transition's own context can say once it has come.
	stops context.Context

	// drained is what the report of a run late to return knows of this one; nil if no run loop drives it.
	drained *drain

	// lent says what this copy was made for (issue), and is nil on the request a run is started with and on those
	// that interceptors make. It never changes.
	lent *lent[R, W]

	// calls is what calls of next that were made with this request left in it (takeBack), and nil before the first.
	calls *callsLeft[R, W]
}

func (r *Request[_, _]) Any() any {
	if r == nil {
		return nil
	}
	return r.Msg
}

// Log returns the run's logger, carrying the run's and the current transition's attributes.
func (r *Request[_, _]) Log() *slog.Logger {
	return r.logger
}

func (r *Request[_, _]) Run() Run {
	return r.run
}

type fenceable interface {
	fence() FencingToken
}

// FencingToken is a run identity paired with the lease epoch its executing node holds. The epoch
// increments on every lease takeover, so successive owners of the same run are strictly ordered.
type FencingToken struct {
	RunVersion ulid.ULID

	LeaseEpoch int64
}

// FencingToken returns the run's version and current lease epoch as a Chubby-style fencing
// token: a handler hands it to an external system so writes from a superseded owner are rejected
// after a takeover. The epoch is zero under a single-process backend — there is no lease to fence.
func (r *Request[_, _]) FencingToken() FencingToken {
	if r.run.token == nil {
		return FencingToken{RunVersion: r.run.StartVersion}
	}
	return r.run.token.fence()
}

func (r *Request[_, _]) withLogger(base *slog.Logger) {
	r.base = base
	r.logger = base.With(runAttr(r.run))
}

func (r *Request[_, _]) withTransition(t *transition, version ulid.ULID, iteration int) {
	r.run.TransitionVersion = version
	r.run.CurrentState = t.name
	r.run.iterated = t.repeats
	r.run.Iteration = iteration
	r.logger = r.base.With(runAttr(r.run))
}

// runAttr groups a run's identity under fsm, keyed like the run's span and metric attributes, so
// the three signals share one vocabulary. The transition keys are present once the run is in one.
func runAttr(run Run) slog.Attr {
	attrs := []any{
		"action", run.Action,
		"type", run.TypeName,
		"alias", run.ResourceName,
		"id", run.ID,
		"version", run.StartVersion.String(),
	}
	if run.CurrentState != "" {
		attrs = append(attrs, "state", run.CurrentState, "transition_version", run.TransitionVersion.String())
	}
	if run.iterated {
		attrs = append(attrs, "iteration", run.Iteration)
	}
	return slog.Group("fsm", attrs...)
}

// versionAttr is runAttr for a site that knows a run only by its version.
func versionAttr(version ulid.ULID) slog.Attr {
	return slog.Group("fsm", "version", version.String())
}

func (r *Request[_, _]) withError(err RunErr) {
	r.run.fsmErr = err
}

func (r *Request[_, _]) setResponse(b []byte) {
	r.response = b
}

func (r *Request[_, _]) mailbox() *mailbox { return r.signals }

func (r *Request[_, _]) withMailbox(mb *mailbox) { r.signals = mb }

// runContext ends when the run is stopped. A request that no run loop drives has none that does.
func (r *Request[_, _]) runContext() context.Context {
	if r.stops == nil {
		return context.Background()
	}
	return r.stops
}

func (r *Request[_, _]) withRunContext(runCtx context.Context) { r.stops = runCtx }

// issuedFor is the attempt that the request was issued for, or nil.
func (r *Request[_, _]) issuedFor() *attempt {
	if r == nil || r.lent == nil {
		return nil
	}
	return r.lent.to
}

// lent is what is known of a copy of a request.
type lent[R, W any] struct {
	to *attempt

	// call is which call of next of the attempt the copy is for, the first being 1, and 0 for the attempt itself.
	call int
}

// callsLeft is what the calls of next that one attempt made with one request left in their copies of it.
type callsLeft[R, W any] struct {
	of   *attempt
	with *Request[R, W]

	// rank is that of the call whose Msg and W the request got last, and msg and w are those.
	rank int
	msg  *R
	w    *W

	answered []answeredCall[R, W]
}

// answeredCall is a call that returned resp. It does not keep the response: an interceptor may call next in a loop.
type answeredCall[R, W any] struct {
	resp weak.Pointer[Response[W]]
	rank int
	msg  *R
	w    Response[W]
}

// callsOf returns what is noted of a's calls of next with r. The caller holds a.mu.
func (r *Request[R, W]) callsOf(a *attempt) *callsLeft[R, W] {
	if r.calls == nil || r.calls.of != a || r.calls.with != r {
		r.calls = &callsLeft[R, W]{of: a, with: r}
	}
	return r.calls
}

// issue returns a copy of r for one call of next, or for the whole attempt a. Nobody else has it, so handlers that
// run at once in one attempt have no field in common. What Msg and W point to is not copied.
func (r *Request[R, W]) issue(a *attempt, call int) AnyRequest {
	a.mu.Lock()
	defer a.mu.Unlock()
	return &Request[R, W]{
		Msg: r.Msg, W: r.W, base: r.base, logger: r.logger, run: r.run,
		response: r.response, signals: r.signals, stops: r.stops, drained: r.drained,
		lent: &lent[R, W]{to: a, call: call},
	}
}

// takeBack puts Msg and W of issued into r, its copy for a call of next that returned resp and err, or for the
// attempt, which ends with that. Once it has, nothing more is taken.
//
// Of several calls with r, the one made last has the word, whichever returns last, and one that failed has it only
// if all did. When r's own holder then returns the response of one of them, it is that one's (choose).
func (r *Request[R, W]) takeBack(issued AnyRequest, resp AnyResponse, err error) {
	copied := issued.(*Request[R, W])
	a := copied.lent.to
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.over.Load() {
		return
	}
	a.over.Store(copied.lent.call == 0)
	copied.choose(a, resp)
	rank := copied.lent.call
	if err == nil {
		rank += rankSucceeded
	}

	calls := r.callsOf(a)
	if answer, ok := resp.(*Response[W]); ok && answer != nil {
		calls.answered = slices.DeleteFunc(calls.answered, func(c answeredCall[R, W]) bool { return c.resp.Value() == nil })
		calls.answered = append(calls.answered, answeredCall[R, W]{resp: weak.Make(answer), rank: rank, msg: copied.Msg, w: copied.W})
	}
	if rank < calls.rank {
		return
	}
	r.Msg, r.W = copied.Msg, copied.W
	calls.rank, calls.msg, calls.w = rank, r.Msg, r.W.Msg
}

// rankSucceeded puts every call of next that did not fail above all that did.
const rankSucceeded = 1 << 30

// choose has r hold what the call of next left that returned resp, the last one if several did, except where an
// interceptor has put something else since. The caller holds a.mu.
func (r *Request[R, W]) choose(a *attempt, resp AnyResponse) {
	answer, ok := resp.(*Response[W])
	if !ok || answer == nil {
		return
	}
	calls := r.callsOf(a)
	var chosen *answeredCall[R, W]
	for i, c := range calls.answered {
		if c.resp.Value() == answer && (chosen == nil || c.rank > chosen.rank) {
			chosen = &calls.answered[i]
		}
	}
	if chosen == nil {
		return
	}
	if r.Msg == calls.msg {
		r.Msg = chosen.msg
	}
	if r.W.Msg == calls.w {
		r.W = chosen.w
	}
}

// itself is r also when an interceptor's own type embeds it, which issue would lose.
func (r *Request[_, _]) itself() AnyRequest {
	if r == nil {
		return nil
	}
	return r
}

func (r *Request[_, _]) draining() *drain { return r.drained }

func (r *Request[_, _]) withDrain(d *drain) { r.drained = d }

// NewRequest creates a new request to be used for starting a FSM.
func NewRequest[R, W any](msg *R, w *W) *Request[R, W] {
	return &Request[R, W]{
		Msg: msg,
		W:   *NewResponse[W](w),
	}
}

type AnyRequest interface {
	Any() any

	Log() *slog.Logger

	Run() Run

	withLogger(*slog.Logger)

	withTransition(*transition, ulid.ULID, int)

	withError(RunErr)

	setResponse([]byte)

	mailbox() *mailbox

	withMailbox(*mailbox)

	runContext() context.Context

	withRunContext(context.Context)

	issuedFor() *attempt

	issue(a *attempt, call int) AnyRequest

	takeBack(issued AnyRequest, resp AnyResponse, err error)

	itself() AnyRequest

	draining() *drain

	withDrain(*drain)
}

// MockRequest takes an fsm request and customizes it with logger and run
// objects provided by the caller.
// Note: this should probably be deprecated once better test helpers for
// executing a transition are introduced
func MockRequest[R, W any](req *Request[R, W], logger *slog.Logger, run Run) *Request[R, W] {
	return &Request[R, W]{
		Msg:    req.Msg,
		W:      req.W,
		base:   logger,
		logger: logger.With(runAttr(run)),
		run:    run,
	}
}

type Response[W any] struct {
	Msg *W
}

func (r *Response[_]) Any() any {
	if r == nil {
		return nil
	}
	return r.Msg
}

func (r *Response[_]) internalOnly() {}

func NewResponse[W any](msg *W) *Response[W] {
	return &Response[W]{
		Msg: msg,
	}
}

type AnyResponse interface {
	Any() any

	internalOnly()
}

type RunErr struct {
	Err error

	State string
}

// stamp writes the run error onto an event — message, kind and state — so every record a
// backend keeps rebuilds the same typed halt. A nil error stamps nothing: an empty triple is
// success.
func (e RunErr) stamp(event *fsmv1.StateEvent) {
	if e.Err == nil {
		return
	}
	event.Error = errorText(e.Err)
	event.HaltKind = outcomeKind(e.Err)
	event.ErrorState = e.State
}

// errorText is err's message as an event carries it. A proto3 string must be valid UTF-8, and an
// event holding one that is not fails to marshal: the halt would go unrecorded and the run's
// FINISH could never be written. The bytes that are not valid become U+FFFD; the error a waiter
// in this process gets is still the original.
func errorText(err error) string {
	return strings.ToValidUTF8(err.Error(), "\uFFFD")
}

// outcomeRecord is the error triple a stamped StateEvent and the RunManifest both carry.
type outcomeRecord interface {
	GetError() string
	GetHaltKind() fsmv1.HaltKind
	GetErrorState() string
}

// halted reports whether the record holds a halt at all: any of the triple. The kind and state
// count as well as the message, since a cancel with no reason records an empty message.
func halted(r outcomeRecord) bool {
	switch {
	case r.GetHaltKind() != fsmv1.HaltKind_HALT_KIND_UNSPECIFIED,
		r.GetError() != "",
		r.GetErrorState() != "":
		return true
	}
	return false
}

// recordedRunErr is the one reader of a record's outcome, for both backends and every read
// path: no halt is success, anything else the typed halt rebuilt from its kind.
func recordedRunErr(r outcomeRecord) RunErr {
	if !halted(r) {
		return RunErr{}
	}
	return RunErr{Err: outcomeError(r.GetHaltKind(), r.GetError()), State: r.GetErrorState()}
}

// Run contains the information associated with an active FSM.
type Run struct {
	token fenceable

	StartVersion ulid.ULID

	TransitionVersion ulid.ULID

	ID string

	Action string

	CurrentState string

	// Iteration is the index of the running iteration of a RepeatWhile transition, from zero. It
	// is zero in a transition that does not repeat.
	Iteration int

	ResourceName string

	TypeName string

	Queue string

	// Exclusive is a queued run that holds its resource's lock rather than stacking behind one,
	// so only one run of its type, id and action is live at a time (WithExclusiveQueue).
	Exclusive bool

	Parent ulid.ULID

	// fsmErr is the error and originating state that caused the FSM to stop executing transitions.
	fsmErr RunErr

	// iterated is set while the run is in a RepeatWhile transition, so its COMPLETE counts the
	// iteration.
	iterated bool

	// unstarted is set on a run a settle finishes without executing it, so its FINISH is refused
	// once the run has started.
	unstarted bool

	// pending is set on a run whose event may take several Appends to record, and is shared by them.
	// Its caller reports what fails, so the backend does not.
	pending *pendingAppend

	// ends is how many ends of transitions, iterations included, were recorded when this dispatch was
	// made. It goes on from there, so it is stale once there are more (boltStore.SetRunning).
	ends int
}

// stacks reports whether the run's key carries its version, so it shares its resource with the
// runs stacked behind it: a queued run does, unless it holds the resource's lock exclusively. An
// unqueued run never does — its key is the resource's, which is what makes it exclusive — so
// Exclusive says nothing without a queue.
func (r Run) stacks() bool { return r.Queue != "" && !r.Exclusive }

// iterationsCompleted is the count the COMPLETE of the run's current iteration records: its index
// plus one in a RepeatWhile transition, zero in any other.
func (r Run) iterationsCompleted() uint32 {
	if !r.iterated {
		return 0
	}
	return uint32(r.Iteration) + 1
}

type fsm struct {
	action string

	typeName, alias string

	rCodec, wCodec Codec

	startState, endState string

	initializers []InitializerFunc

	transitions *immutable.List[string]

	// transitions is used to lookup a transition by key in order to execute it.
	registeredTransitions map[transitionKey]*transition

	// resumeOne dispatches a single persisted resource through the typed resume path. It is
	// registered at End() so the claim loop can resume runs of this FSM without knowing its
	// R/W types.
	resumeOne func(context.Context, *activeResource) error

	// decodeResource validates opaque request bytes against the R codec. The RPC ingress runs it
	// so a malformed submission fails at Start instead of persisting a run the claim loop can
	// never resume. Registered at End().
	decodeResource func([]byte) error

	// startFromBytes decodes opaque request bytes and runs the typed embedded start. The
	// single-process backend uses it, where no claim loop exists to execute a persisted run.
	// Registered at End().
	startFromBytes func(context.Context, string, []byte, ...StartOptionsFn) (ulid.ULID, error)

	// signals are the signals the FSM's runs accept, by name. Set at End().
	signals map[string]AnySignal

	// exclusiveQueue names the queue every run of the FSM waits on while holding its resource;
	// empty for an FSM whose starts choose their own queueing. Set at End() (RunsExclusively).
	exclusiveQueue string
}

// startEvent builds the START event for a run of f with the given id.
func (f *fsm) startEvent(id string) *fsmv1.StateEvent {
	return &fsmv1.StateEvent{
		Type:         fsmv1.EventType_EVENT_TYPE_START,
		Id:           id,
		ResourceType: f.typeName,
		Action:       f.action,
		State:        f.startState,
	}
}

func (f *fsm) transitionSlice() []string {
	names := make([]string, 0, f.transitions.Len())
	itr := f.transitions.Iterator()
	for !itr.Done() {
		_, value := itr.Next()
		names = append(names, value)
	}
	return names
}

type transitionKey struct {
	action string

	typeName string

	name string
}

// transitionKey identifies f's transition of this name in its registered transitions.
func (f *fsm) transitionKey(name string) transitionKey {
	return transitionKey{action: f.action, typeName: f.typeName, name: name}
}

type transition struct {
	name string

	impl TransitionFunc

	// repeats is set for a RepeatWhile transition: the run loop iterates it until its gate
	// answers RepeatDone.
	repeats bool

	// finishes is set for the finisher, always the last transition, on a fresh start and on a
	// resume alike: once it returns without error the run's FINISH is recorded.
	finishes bool
}

type TransitionFunc func(context.Context, AnyRequest) (AnyResponse, error)

// Attributable is an interface that can be implemented by a request to include additional Span
// attributes.
type Attributable interface {
	Attributes() []attribute.KeyValue
}

func newTransition[R, W any](name string, transitionFn func(context.Context, *Request[R, W]) (*Response[W], error), cfg TransitionConfig[R, W]) *transition {
	// Wrap the strongly-typed implementation so we can apply interceptors.
	untyped := TransitionFunc(func(ctx context.Context, request AnyRequest) (AnyResponse, error) {
		if err := endOf(ctx); err != nil {
			return nil, err
		}
		// After ctx, which may be of a caller's type that takes its time to answer.
		if err := isOver(request); err != nil {
			return nil, err
		}
		typed, ok := request.(*Request[R, W])
		if !ok {
			return nil, fmt.Errorf("unexpected handler request type %T", request)
		}
		res, err := transitionFn(ctx, typed)
		if res != nil {
			typed.W = *res
		}
		return res, err
	})

	if interceptors := cfg.interceptors; interceptors != nil {
		for i := len(interceptors) - 1; i >= 0; i-- {
			interceptor := interceptors[i]
			untyped = interceptor(untyped)
		}
	}

	return &transition{
		name:    name,
		impl:    untyped,
		repeats: cfg.repeat != nil,
	}
}

type InitializerFunc func(context.Context, AnyRequest) context.Context

func newInitializer[R, W any](initFn func(context.Context, *Request[R, W]) context.Context) InitializerFunc {
	return InitializerFunc(func(ctx context.Context, request AnyRequest) context.Context {
		typed, ok := request.(*Request[R, W])
		if !ok {
			return ctx
		}
		return initFn(ctx, typed)
	})
}

type FinalizerFunc func(context.Context, AnyRequest, RunErr)

func newFinalizer[R, W any](finalFn func(context.Context, *Request[R, W], RunErr)) FinalizerFunc {
	return FinalizerFunc(func(ctx context.Context, request AnyRequest, err RunErr) {
		typedReq, ok := request.(*Request[R, W])
		if !ok {
			return
		}
		finalFn(ctx, typedReq, err)
	})
}

// runSnapshot is a run with the state and error a backend has recorded for it.
type runSnapshot struct {
	Run

	State fsmv1.RunState

	Error RunErr

	// holders is how many dispatches go by this row on BoltDB: the run's own start and each Resume that was handed
	// the run. Only a Resume that fails gives its hold up, and the last one takes the row with it (ForgetRun).
	holders int
}

// nodeIdentified is a backend with a node identity; one without is single-process and has no
// owner to record on a run span.
type nodeIdentified interface {
	nodeID() string
}

// key identifies this FSM by the resource type and action its runs are recorded under.
func (f *fsm) key() fsmKey {
	return fsmKey{typeName: f.typeName, action: f.action}
}

// resume drives every resumable run of f through resumeOne. Which runs are resumable is
// backend-defined: a lease-coordinated backend hands out only runs this node claimed. Every
// run is dispatched even when another fails — the claims are already this node's, and an
// undispatched claimed run would stay this live node's but never execute.
func (m *Manager) resume(ctx context.Context, f *fsm) error {
	resources, errs := m.resumable(ctx, f)
	for _, resource := range resources {
		errs = errors.Join(errs, f.resumeOne(ctx, resource))
	}
	return errs
}

// resumeOne rebuilds the typed request from a persisted resource and dispatches run() with
// restart semantics, honoring the run's recorded queue, delay, and dependency options.
func (m *Manager) resumeOne[R, W any](f *fsm) func(ctx context.Context, resource *activeResource) error {
	return func(ctx context.Context, resource *activeResource) error {
		clearRun := func(run Run) {
			if err := m.store.ForgetRun(run); err != nil {
				m.logger.ErrorContext(ctx, "failed to update fsm state store", "error", err)
			}
		}

		// Restore the run options from the persisted event; the queue and parent must reflect
		// this resource, not whatever the most recent Start call left on f.
		var startOpt startOptions
		if delayUntil := resource.active.GetOptions().GetDelayUntil(); delayUntil > 0 {
			startOpt.until = time.UnixMilli(delayUntil)
		}

		if runAfter := resource.active.GetOptions().GetRunAfter(); runAfter != nil {
			if err := startOpt.runAfter.UnmarshalText(runAfter); err != nil {
				m.logger.ErrorContext(ctx, "failed to unmarshal run_after", "error", err)
			}
		}

		startOpt.queue = resource.active.GetOptions().GetQueue()
		startOpt.exclusive = resource.active.GetOptions().GetExclusive()

		if parentBytes := resource.active.GetOptions().GetParent(); parentBytes != nil {
			if err := startOpt.parent.UnmarshalText(parentBytes); err != nil {
				m.logger.ErrorContext(ctx, "failed to unmarshal parent", "error", err)
			}
		}

		r := Run{
			ID:           resource.active.GetResourceId(),
			StartVersion: resource.version,
			token:        resource.token,
			Action:       f.action,
			ResourceName: f.alias,
			TypeName:     f.typeName,
			Queue:        startOpt.queue,
			Exclusive:    startOpt.exclusive,
			Parent:       startOpt.parent,
			fsmErr:       resource.fsmError,
			ends:         len(resource.completedTransitions),
		}

		var req R
		if err := f.rCodec.Unmarshal(resource.active.Resource, &req); err != nil {
			m.logger.ErrorContext(ctx, "failed to unmarshal resource, unable to resume", "error", err)
			clearRun(r)
			return err
		}

		var w W
		if resource.response != nil {
			if err := f.wCodec.Unmarshal(resource.response, &w); err != nil {
				m.logger.ErrorContext(ctx, "failed to unmarshal response, unable to resume", "error", err, "response_bytes", string(resource.response))
				clearRun(r)
				return err
			}
		}
		m.logger.DebugContext(ctx, "pruning completed transitions", "completed", resource.completedTransitions)

		remainingTransitions := m.remaining[R, W](ctx, f, resource)

		ctx = asRun(ctx, true, resource.retryCount)

		ctx = (propagation.TraceContext{}).Extract(ctx, propagation.MapCarrier(resource.active.TraceContext))

		runner, _ := runnerFromOpts(&startOpt, m) // a run that is resumed or claimed has waited, whatever its runner

		request := NewRequest(&req, &w)
		request.run = r
		// The finisher records the run's response from the request, not from W: a run resumed
		// past its last transition has no canceller left to stash it.
		request.setResponse(resource.response)

		run(ctx, request, m, runner, &runInstance{
			initializers:    f.initializers,
			transitions:     remainingTransitions,
			iterations:      resource.iterations,
			signals:         f.signals,
			consumedSignals: resource.consumedSignals,
			admitted:        m.takesSlot(&startOpt),
		})
		return nil
	}
}

// remaining is what a resumed run has left to execute: its recorded transitions from resumeAt
// on, each as this definition registers it.
func (m *Manager) remaining[R, W any](ctx context.Context, f *fsm, resource *activeResource) *immutable.List[*transition] {
	recorded := resource.active.Transitions
	remaining := immutable.NewList[*transition]()
	for _, name := range recorded[resumeAt(recorded, resource.completedTransitions, resource.iterations):] {
		t, ok := f.registeredTransitions[f.transitionKey(name)]
		if !ok {
			m.logger.WarnContext(ctx, "transition did not exist", slog.Group("fsm", "version", resource.version.String(), "state", name))
			t = m.missing[R, W](f, name)
		}
		remaining = remaining.Append(t)
	}
	return remaining
}

// missing stands in for a recorded transition this definition no longer has: it runs nothing
// and records the transition complete.
func (m *Manager) missing[R, W any](f *fsm, name string) *transition {
	return newTransition(name, noOp, TransitionConfig[R, W]{
		interceptors: []TransitionInterceptorFunc{canceller(m.store, m.instruments, f.wCodec)},
	})
}

type StartOptionsFn func(*startOptions)

type startOptions struct {
	until time.Time

	runAfter ulid.ULID

	queue string

	exclusive bool

	// queueSet records that a queue option was applied, so a start that said nothing about
	// queueing can be told from one that asked for none. Not persisted.
	queueSet bool

	parent ulid.ULID
}

// asksExclusively reports whether the start asked for exactly what a declaration of the named
// queue means: that queue, held exclusively. It is the only explicit form resolveStart accepts.
func (o startOptions) asksExclusively(queue string) bool {
	return o.queue == queue && o.exclusive
}

// WithDelayedStart will delay the start of the FSM until the provided time.
func WithDelayedStart(until time.Time) StartOptionsFn {
	return func(opts *startOptions) {
		opts.until = until
	}
}

// WithRunAfter will delay the start of the FSM until the FSM with the version has completed.
func WithRunAfter(version ulid.ULID) StartOptionsFn {
	return func(opts *startOptions) {
		opts.runAfter = version
	}
}

// WithQueue will attempt to run the FSM if there is capacity in the queue, otherwise it will queue
// the FSM to be run until capacity is available. A run that also has WithDelayedStart or WithRunAfter
// neither waits for the queue's capacity nor counts against it.
func WithQueue(queue string) StartOptionsFn {
	return func(opts *startOptions) {
		opts.queue = queue
		opts.exclusive = false
		opts.queueSet = true
	}
}

// WithExclusiveQueue queues the FSM as WithQueue does, and holds the resource's lock from Start
// until the run finishes, so an unqueued or exclusive start of the same resource is refused with
// an *AlreadyRunningError. A plain WithQueue start still stacks beside it, so every start of a
// resource that must run alone has to use this option.
func WithExclusiveQueue(queue string) StartOptionsFn {
	return func(opts *startOptions) {
		opts.queue = queue
		opts.exclusive = true
		opts.queueSet = true
	}
}

// WithParent records the run as a child of parent, so Children and ActiveChildren list it. It is
// an index entry and nothing more. The child's lifetime is its own: canceling or finishing the
// parent does not reach it. And its id is not scoped to the parent: two parents that start a
// child under one id contend for the same resource, and the second gets an AlreadyRunningError
// naming the first's run. A parent that adopts the run such an error names should give its
// children ids no other parent can produce — its own run version in the id does.
func WithParent(parent ulid.ULID) StartOptionsFn {
	return func(opts *startOptions) {
		opts.parent = parent
	}
}

// declareExclusive records the queue every run of f waits on while holding its resource. It
// refuses a queue the Manager has no capacity for: under the object backend no node would admit
// such a run, and its resource lock — taken at Start — would block the id until that queue was
// configured.
func (m *Manager) declareExclusive(f *fsm, queue string) error {
	if queue == "" {
		return nil
	}
	if _, ok := m.queues[queue]; !ok {
		return fmt.Errorf("%w: queue %s is not configured on this manager", errQueueConflict, queue)
	}
	f.exclusiveQueue = queue
	return nil
}

// resolveStart applies a start's options and reconciles them with the FSM's declaration: a start
// that says nothing about queueing adopts it, one that asks for exactly it is accepted, and
// anything else is refused rather than silently overridden. Options other than the queue's pass
// through untouched.
func (f *fsm) resolveStart(opts []StartOptionsFn) (startOptions, error) {
	var startOpt startOptions
	for _, opt := range opts {
		opt(&startOpt)
	}
	if f.exclusiveQueue == "" {
		return startOpt, nil
	}
	if !startOpt.queueSet {
		startOpt.queue, startOpt.exclusive = f.exclusiveQueue, true
		return startOpt, nil
	}
	if !startOpt.asksExclusively(f.exclusiveQueue) {
		return startOptions{}, fmt.Errorf("%w: %s/%s runs exclusively on %s", errQueueConflict, f.typeName, f.action, f.exclusiveQueue)
	}
	return startOpt, nil
}

// start attempts to start the FSM using the provided id and request. The id is used to uniquely
// identify the FSM associated with the req type along with the action used to register it.
func (m *Manager) start[R, W any](f *fsm) func(ctx context.Context, id string, request *Request[R, W], opts ...StartOptionsFn) (ulid.ULID, error) {
	return func(ctx context.Context, id string, request *Request[R, W], opts ...StartOptionsFn) (ulid.ULID, error) {
		startOpt, err := f.resolveStart(opts)
		if err != nil {
			return ulid.ULID{}, err
		}

		logger := m.logger.With(slog.Group("fsm", "action", f.action, "type", f.typeName, "alias", f.alias, "id", id))

		resource, err := f.rCodec.Marshal(request.Msg)
		if err != nil {
			logger.ErrorContext(ctx, "failed to marshal request", "error", err)
			return ulid.ULID{}, fmt.Errorf("failed to marshal request: %w", err)
		}

		runVersion := ulid.Make()

		// On the object backend a queued run is admission-controlled cluster-wide, so it is
		// persisted unowned and the claim loop admits and executes it — exactly the RPC ingress
		// path. Executing it locally here would bypass the shared capacity limit (this node would
		// admit up to `size` of its own). Delayed/run-after runs are not admission-controlled and
		// keep executing locally (matching runnerFromOpts precedence).
		if _, ok := m.store.(runClaimer); ok && admissionControlled(&startOpt) {
			if _, err := m.persistStart(ctx, f, id, runVersion, resource, &startOpt, true); err != nil {
				logger.ErrorContext(ctx, "failed to append start event", "error", err)
				return ulid.ULID{}, err
			}
			m.nudgeClaim()
			return runVersion, nil
		}

		ctx = asRun(ctx, false, 0)

		r, atOnce := runnerFromOpts(&startOpt, m)

		transitions := immutable.NewList[*transition]()
		iter := f.transitions.Iterator()
		for !iter.Done() {
			_, value := iter.Next()
			transitions = transitions.Append(f.registeredTransitions[f.transitionKey(value)])
		}

		startedRun, err := m.persistStart(ctx, f, id, runVersion, resource, &startOpt, false)
		if err != nil {
			logger.ErrorContext(ctx, "failed to append start event", "error", err)
			return ulid.ULID{}, err
		}
		request.run = startedRun
		// A caller may start another run with the same request, which holds the last one's response.
		request.setResponse(nil)

		run(ctx, request, m, r, &runInstance{
			initializers: f.initializers,
			transitions:  transitions,
			signals:      f.signals,
			admitted:     m.takesSlot(&startOpt),
			atOnce:       atOnce,
		})

		return runVersion, nil
	}
}

// persistStart writes a run's START event through the store and returns the Run it recorded. It
// is the single home for the START persistence contract: the embedded start (leased to this node)
// and the opaque ingress start (unowned, for the claim loop) share it, differing only in whether
// the START is persisted unowned. Non-generic — persistence never touches R/W.
func (m *Manager) persistStart(ctx context.Context, f *fsm, id string, runVersion ulid.ULID, resource []byte, startOpt *startOptions, unowned bool) (Run, error) {
	run := Run{
		ID:           id,
		StartVersion: runVersion,
		Action:       f.action,
		ResourceName: f.alias,
		TypeName:     f.typeName,
		Queue:        startOpt.queue,
		Exclusive:    startOpt.exclusive,
		Parent:       startOpt.parent,
	}
	start := &startRecord{
		Resource:    resource,
		Transitions: f.transitionSlice(),
		DelayUntil:  startOpt.until,
		RunAfter:    startOpt.runAfter,
		Unowned:     unowned,
	}
	if _, err := m.store.Start(ctx, run, f.startEvent(id), start); err != nil {
		return Run{}, err
	}
	run.token = start.token
	return run, nil
}

// startFromBytes decodes an opaque request payload into the FSM's R type and runs the typed
// embedded start. It is the single-process backend's opaque entry point: with no claim loop to
// execute a persisted run, the accepting node runs it directly. Registered at End() so the RPC
// ingress can start a run without knowing R/W.
func (m *Manager) startFromBytes[R, W any](f *fsm) func(context.Context, string, []byte, ...StartOptionsFn) (ulid.ULID, error) {
	return func(ctx context.Context, id string, resource []byte, opts ...StartOptionsFn) (ulid.ULID, error) {
		var r R
		if err := f.rCodec.Unmarshal(resource, &r); err != nil {
			return ulid.ULID{}, invalidResource(f, err)
		}
		var w W
		return m.start[R, W](f)(ctx, id, NewRequest(&r, &w), opts...)
	}
}

// decodeResourceFn returns a validator that decodes opaque request bytes into R, reporting a
// codec error as errInvalidResource, without executing the run.
func decodeResourceFn[R any](f *fsm) func([]byte) error {
	return func(b []byte) error {
		var r R
		if err := f.rCodec.Unmarshal(b, &r); err != nil {
			return invalidResource(f, err)
		}
		return nil
	}
}

// invalidResource wraps a request-codec decode failure as errInvalidResource, naming the FSM the
// payload was rejected for.
func invalidResource(f *fsm, err error) error {
	return fmt.Errorf("%w for %s/%s: %w", errInvalidResource, f.typeName, f.action, err)
}

type runInstance struct {
	initializers []InitializerFunc

	transitions *immutable.List[*transition]

	// iterations is where each repeated transition resumes: the number of its iterations already
	// completed. Nil on a fresh start.
	iterations map[string]uint32

	// signals are the signals the run's FSM accepts, and consumedSignals the IDs its transitions
	// have already consumed, where the backend keeps them.
	signals         map[string]AnySignal
	consumedSignals []string

	// admitted is whether the run executes in a slot of its queue (admissionControlled).
	admitted bool

	// atOnce is whether the Start that made the run dispatches it, through a runner that waits for nothing (runnerFromOpts).
	atOnce bool
}

func run(ctx context.Context, request AnyRequest, m *Manager, r runner, ri *runInstance) {
	// We create a new context that is not cancelable so that we can control the lifecycle of the FSM
	// separately from the context that is passed in.
	ctx = context.WithoutCancel(ctx)

	var (
		run        = request.Run()
		runVersion = run.StartVersion
		action     = run.Action
		alias      = run.ResourceName
		typeName   = run.TypeName
		parent     = run.Parent
	)

	// Only a backend with a node identity attributes the run to an owner node; bolt has neither a
	// node identity nor leases, so it is labeled the single-process backend with no owner.
	backend := "bolt"
	startAttrs := []attribute.KeyValue{
		attribute.String("fsm.action", action),
		attribute.String("fsm.alias", alias),
		attribute.String("fsm.type", typeName),
		attribute.String("fsm.version", runVersion.String()),
		attribute.Int("fsm.sdk_version", 2),
	}
	if node, ok := m.store.(nodeIdentified); ok {
		backend = "object"
		startAttrs = append(startAttrs, attribute.String("fsm.owner_node", node.nodeID()))
	}
	startAttrs = append(startAttrs, attribute.String("fsm.storage_backend", backend))
	if attr, ok := request.Any().(Attributable); ok {
		startAttrs = append(startAttrs, attr.Attributes()...)
	}

	startOpts := []trace.SpanStartOption{
		trace.WithSpanKind(trace.SpanKindInternal),
		trace.WithAttributes(startAttrs...),
	}

	// If the FSM does not have a parent, we create a new root span and connect to the caller's span
	// with the link.
	if parent.Compare(ulid.ULID{}) == 0 {
		startOpts = append(startOpts,
			trace.WithNewRoot(),
			trace.WithLinks(trace.LinkFromContext(ctx)),
		)
	}

	ctx, span := m.tracer.Start(ctx, fmt.Sprintf("%s.%s", alias, action), startOpts...)
	// The tracer may have returned a context of its own type. Ending a context calls its parent's methods, and
	// what ends a run must not wait for somebody else's code.
	ctx = callersValues{context.WithoutCancel(ctx)}

	logger := m.logger.With(runAttr(run))

	began := false // set by runFn, which has returned by the time Run has
	reachable := make(chan struct{})
	reached := sync.OnceFunc(func() { close(reachable) })
	runFn := func() {
		if !m.beginExecution(run) {
			logger.WarnContext(ctx, "run lease lost before dispatch")
			return
		}
		// The slot, and before it the registration, are the last two things this goroutine gives
		// up: everything else it does on its way out, the span's End included, happens while a
		// second dispatch of the run is still refused.
		defer m.endExecution(run)
		began = true

		// What stops the run and what halts its transitions are different events: runCtx ends on
		// a shutdown or a lost lease, ctx additionally on an operator's cancel.
		runCtx, stop := context.WithCancelCause(ctx)
		request.withRunContext(runCtx)
		ctx, cancel := context.WithCancelCause(runCtx)

		mb := newMailbox(ri.signals, ri.consumedSignals, logger)
		request.withMailbox(mb)

		// The mailbox closes while its handle is still registered. A signal or a sweep that finds
		// the handle then is a no-op on the closed mailbox, as a cancel is on the stopped context.
		cleanup := func() {
			stop(nil)
			mb.close()
			span.End()
		}
		if !m.register(runVersion, runHandle{token: run.token, cancel: cancel, stop: stop, mailbox: mb}) {
			m.refuseDispatch(ctx, logger, run)
			cleanup()
			return
		}
		reached()
		defer m.deregister(runVersion)
		defer cleanup()
		if closed(m.done) {
			// Shutdown stops the runs it finds registered after it has closed done, and may have looked
			// before this one was. Nothing of it has begun, and it is left for the next resume or claim.
			logger.InfoContext(ctx, "shutting down, not starting the run")
			return
		}
		// Always this run's own: the request may have carried another run before.
		d := &drain{}
		request.withDrain(d)
		if ri.admitted {
			defer m.watchDrain(runCtx, logger, run, d)()
		}

		m.loadSignals(ctx, runVersion, mb)
		// Under runCtx: a cancel must not cut the write off, which would hand the run back to be claimed again
		// instead of ending it here.
		if err := m.beginRun(runCtx, request); err != nil {
			stop(err)
			return
		}
		if !ri.atOnce {
			m.applyRecordedCancel(ctx, request, ri.transitions)
		}

		logger.InfoContext(ctx, "starting fsm")

		// The run's duration counts from its submission, so a queued or delayed wait is included.
		runStart := ulid.Time(runVersion.Time())

		request.withLogger(m.logger)
		own := ctx
		for _, init := range ri.initializers {
			// As execute asks before each transition: nothing of the run's begins once it has been stopped.
			if stopped(runCtx, logger) {
				return
			}
			ctx = rejoin(own, init(ctx, request))
		}

		finalizerCtx, release := finalizerContext(ctx, runCtx)
		defer release()

		for i := range ri.transitions.Len() {
			t := ri.transitions.Get(i)
			if !t.finishes && request.Run().fsmErr.Err != nil {
				// A halted run goes straight to its finisher.
				continue
			}
			transitionCtx := ctx
			if t.finishes {
				transitionCtx = finalizerCtx
			}
			last := i+1 < ri.transitions.Len() && ri.transitions.Get(i+1).finishes
			if !iterate(runCtx, own, transitionCtx, request, t, int(ri.iterations[t.name]), last) {
				return
			}
		}

		// The run's outcome is observed once, by the node that finishes it.
		kind := outcomeKind(request.Run().fsmErr.Err)
		m.instruments.observeRun(ctx, run, kind, runStart)
		if kind != fsmv1.HaltKind_HALT_KIND_UNSPECIFIED {
			span.SetAttributes(outcomeAttrs(kind)...)
		}
	}

	m.wg.Add(1)
	ack := make(chan struct{})
	go func() {
		defer m.wg.Done()
		r.Run(ctx, logger, ack, runFn)
		reached() // whatever became of the run, nobody waits for it past this
		if !began {
			// The runner gave the run up, or its lease was gone. runFn ends the span of any other, before it
			// gives the run's slot up.
			span.End()
		}
		// A finished queued run on the object backend frees a roster slot; wake the local claim
		// loop so the next pending run is admitted at once instead of on the periodic pass. This
		// is the no-bus path — a live bus additionally gets the subjectPending publish from the
		// store's finish cleanup.
		if _, ok := m.store.(runClaimer); ok && run.Queue != "" {
			m.nudgeClaim()
		}
	}()

	<-ack
	if ri.atOnce {
		// The caller of Start is told the version next, and a cancel it sends here has to find the run.
		<-reachable
	}
}

// beginRun settles whether the run may execute on this node and records that it has. A
// lease-coordinated backend answers from the lease it already holds, which a delayed or queued
// dispatch can have lost while it waited; either backend refuses a run it has already settled,
// canceled while it waited for a runner. It runs before any side effects, so a refusal stops the
// run rather than surfacing as a fenced write part-way through a transition. Only a refusal stops
// it: a stopped run records nothing, so stopping on a failure to record the start would leave the
// run to nobody. A backend that cannot tell whether the run is its to execute refuses it as well
// (errRunUnverified), since the run may be one that already finished.
func (m *Manager) beginRun(ctx context.Context, request AnyRequest) error {
	run := request.Run()

	if run.token != nil {
		trace.SpanFromContext(ctx).SetAttributes(attribute.Int64("fsm.lease_epoch", run.token.fence().LeaseEpoch))
	}

	switch err := m.store.SetRunning(ctx, run); {
	case errors.Is(err, ErrLeaseLost), errors.Is(err, errRunSettled):
		return err
	case errors.Is(err, errDispatchStale):
		m.logger.WarnContext(ctx, "run went on since this dispatch was made, leaving it to a later resume", runAttr(run))
		return err
	case errors.Is(err, errRunUnverified):
		m.logger.ErrorContext(ctx, "refusing a run that could not be verified as active", "error", err, runAttr(run))
		return err
	case err != nil:
		m.logger.ErrorContext(ctx, "failed to record run started", "error", err, runAttr(run))
	}
	return nil
}

// errCancelUnread has applyRecordedCancel's backoff try again. It carries nothing of what the store said.
var errCancelUnread = errors.New("recorded cancel unread")

// applyRecordedCancel halts a run that was canceled before this execution, so that it goes straight to
// its finisher. A run with no transition left is past canceling, and is not asked about, and neither
// is one its Start dispatches at once (runInstance.atOnce): a cancel recorded before that dispatch reaches the
// run as one recorded just after does, by the sweep or the bus. Every other run has waited or moved. The read
// follows the registration, so a cancel sent here is read or finds the run there.
//
// Storage that fails has not said there is no cancel: it is asked until it answers, or ctx ends. That is a
// cancel that reached this execution meanwhile, or a stop, which the first transition then finds. ctx is the
// run's own, and no initializer has run: the end of a context that one returned is not the run's.
func (m *Manager) applyRecordedCancel(ctx context.Context, request AnyRequest, left *immutable.List[*transition]) {
	if left.Len() == 0 || left.Get(0).finishes || request.Run().fsmErr.Err != nil {
		return
	}
	run := request.Run()
	var canceled *CancelError
	backoff.Retry(func() (err error) {
		if canceled, err = m.store.recordedCancel(ctx, run); err != nil {
			m.logger.WarnContext(ctx, "failed to read whether the run was canceled, holding it until that is known", "error", err, runAttr(run))
			return errCancelUnread
		}
		return nil
	}, backoff.WithContext(expBackoff(100*time.Millisecond, 5*time.Second), ctx))
	if canceled == nil {
		canceled, _ = errors.AsType[*CancelError](context.Cause(ctx))
	}
	if canceled == nil {
		return
	}
	m.logger.InfoContext(ctx, "run was canceled before it went on here", "reason", canceled.Reason, runAttr(run))
	request.withError(RunErr{Err: halt(canceled), State: left.Get(0).name})
}

// iterate runs a transition's iterations from first until the run moves on, and reports whether
// it does: false when the run stopped. last says that only the finisher comes after t.
func iterate(runCtx, own, ctx context.Context, req AnyRequest, t *transition, first int, last bool) bool {
	for iteration := first; ; iteration++ {
		switch execute(runCtx, own, ctx, req, t, iteration, last) {
		case stepStop:
			return false
		case stepNext:
			return true
		}
	}
}

// execute runs one iteration of a transition (the only one unless it repeats) under ctx and
// reports what the run does next; a halt it records on req. runCtx ends when the run is stopped
// short of an outcome, and own on an operator's cancel too, where ctx may have ended for a reason of an
// initializer's.
func execute(runCtx, own, ctx context.Context, req AnyRequest, t *transition, iteration int, last bool) step {
	req.withTransition(t, ulid.Make(), iteration)
	logger := req.Log()

	if stopped(runCtx, logger) {
		return stepStop
	}

	logger.DebugContext(ctx, "running transition")
	_, err := t.impl(ctx, req)

	if t.finishes && err == nil {
		// A nil from the finisher means this execution's FINISH is the run's outcome: a store
		// answers any other FINISH with an error (appendFinish, boltStore.record). A stop that
		// arrived behind it, from a sweep that found the lease the FINISH ended or from a
		// shutdown, has nothing left to stop.
		return stepNext
	}

	if stopped(runCtx, logger) {
		return stepStop
	}

	// Once its last transition is recorded, a run leaves nothing to cancel. A resume would find that in the
	// record and finish the run, and so does this execution, though the cancel reached the transition's
	// handler: one that did not stop it is too late. One that did is in err.
	over := last && succeeded(err) && !(err == nil && t.repeats)
	if cancel, canceled := errors.AsType[*CancelError](context.Cause(own)); canceled && succeeded(err) && !over {
		// The handler finished its work after the cancel landed. The cancel is still the run's
		// outcome: Cancel has already answered its caller.
		err = halt(cancel)
	}

	switch {
	case errors.Is(err, ErrLeaseLost):
		// Halt without finalizers or FINISH: this node may no longer write to the run, and the
		// new owner runs them at its own finish.
		logger.WarnContext(ctx, "run lease lost, halting")
		return stepStop
	case errors.Is(err, errRunSettled):
		// Another FINISH is the run's outcome, and its writer observed it and cleaned up.
		logger.InfoContext(ctx, "run already finished, halting")
		return stepStop
	case errors.Is(err, errGivenUp):
		// Whoever resumes the run executes this transition again.
		return stepStop
	case errors.Is(err, errRepeatDone):
		return stepNext
	case err == nil && t.repeats:
		return stepAgain
	case err == nil:
		return stepNext
	}

	// The first halt is the run's outcome: a finisher failing after one does not replace it.
	if req.Run().fsmErr.Err != nil {
		return stepNext
	}

	req.withError(RunErr{Err: err, State: t.name})
	return stepNext
}

// succeeded reports whether a transition ended without error: it returned none, or its gate
// answered RepeatDone.
func succeeded(err error) bool {
	return err == nil || errors.Is(err, errRepeatDone)
}

// step is what the run does after one execution of a transition.
type step int

const (
	stepNext  step = iota // on to the next transition
	stepAgain             // the transition's next iteration
	stepStop              // stop without an outcome: a shutdown, a lost lease or a run given up
)

// stopped reports whether the run was ended short of an outcome by a shutdown or a lost lease.
// Nothing more may be recorded; the run resumes where it left off.
func stopped(runCtx context.Context, logger *slog.Logger) bool {
	cause := context.Cause(runCtx)
	if cause == nil {
		return false
	}
	logger.InfoContext(runCtx, "run stopped", "error", cause)
	return true
}

// finalizerContext returns a context carrying ctx's values that ends only when the run is
// stopped, so finalizers outlive the operator's cancel that halted the transitions.
func finalizerContext(ctx, runCtx context.Context) (context.Context, func()) {
	ends, cancel := context.WithCancel(runCtx)
	return joined{ends, ctx}, cancel
}

func noOp[R, W any](ctx context.Context, req *Request[R, W]) (*Response[W], error) {
	return nil, nil
}
