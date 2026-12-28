package fsm

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"

	"github.com/benbjohnson/immutable"
	"github.com/iancoleman/strcase"
	"github.com/oklog/ulid/v2"
	"google.golang.org/protobuf/proto"
)

type fsmStart[R, W any] struct {
	transitionStep[R, W]
}

type fsmTransition[R, W any] struct {
	transitionStep[R, W]
}

type fsmEnd[R, W any] struct {
	transitionStep[R, W]
}

type transitionStep[R, W any] struct {
	m *Manager

	f *fsm

	cfg *TransitionConfig[R, W]

	// pending is every transition declared with Start or To, in order. End builds them, once the
	// interceptors every transition runs inside are known.
	pending []declaration[R, W]

	buildError error
}

// declares reports whether f already has a transition of this name.
func (f *fsm) declares(name string) bool {
	return slices.Contains(f.transitionSlice(), name)
}

// declaration is a Start or To transition as declared.
type declaration[R, W any] struct {
	name string
	body Transition[R, W]
	cfg  TransitionConfig[R, W]
}

type nameable interface {
	Name() string
}

// Register creates a new FSM for the R/W request and response types and returns a builder to
// configure it, e.g. m.Register[CreateReq, CreateResp]("create").
func (m *Manager) Register[R, W any](action string) *fsmStart[R, W] {
	var (
		r     R
		w     W
		name  = getType(r)
		alias = strcase.ToSnake(name)
	)

	if nameable, ok := NewRequest(&r, &w).Any().(nameable); ok {
		alias = nameable.Name()
	}

	fs := &fsmStart[R, W]{
		m: m,
		f: &fsm{
			action:                action,
			typeName:              name,
			alias:                 alias,
			transitions:           immutable.NewList[string](),
			registeredTransitions: map[transitionKey]*transition{},
		},
		cfg: &TransitionConfig[R, W]{
			initializers: []Initializer[R, W]{},
			interceptors: []TransitionInterceptorFunc{},
		},
	}

	// Probed through the pointer, as the codecs use the types: a generated protobuf message
	// implements proto.Message on *T, so R registered as the value would otherwise fall through
	// to JSON, and a Codec with pointer receivers would go unseen.
	rc, err := determineCodec(m.logger, &r)
	if err != nil {
		fs.buildError = fmt.Errorf("unable to determine codec for Request type: %w", err)
	}
	fs.f.rCodec = rc

	wc, err := determineCodec(m.logger, &w)
	if err != nil {
		fs.buildError = errors.Join(fs.buildError, fmt.Errorf("unable to determine codec for Response type: %w", err))
	}
	fs.f.wCodec = wc

	return fs
}

func getType(myvar any) string {
	t := reflect.TypeOf(myvar)
	for t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	return t.Name()
}

type TransitionConfig[R, W any] struct {
	// initializers can only be configured when calling Start.
	initializers []Initializer[R, W]

	// interceptors can be configured when calling Start or To.
	interceptors []TransitionInterceptorFunc

	// finalizers can only be configured when calling End.
	finalizers []Finalizer[R, W]

	// repeat is the RepeatWhile predicate, configured when calling To.
	repeat func(context.Context, *Request[R, W]) (Repeat, error)

	// every is the interceptors configured when calling End for every transition but the
	// finisher.
	every []TransitionInterceptorFunc

	// signals are the signals the FSM's runs accept, configured when calling End.
	signals []AnySignal

	// exclusiveQueue names the queue every run of the FSM waits on while holding its resource,
	// set by RunsExclusively when calling End.
	exclusiveQueue string
}

type Option[R, W any] interface {
	apply(*TransitionConfig[R, W]) *TransitionConfig[R, W]
}

type StartOption[R, W any] interface {
	Option[R, W]
	applyStart(*TransitionConfig[R, W]) *TransitionConfig[R, W]
}

type EndOption[R, W any] interface {
	applyEnd(*TransitionConfig[R, W]) *TransitionConfig[R, W]
}

type initializerOption[R, W any] []Initializer[R, W]

func (o initializerOption[R, W]) apply(cfg *TransitionConfig[R, W]) *TransitionConfig[R, W] {
	cfg.initializers = append(cfg.initializers, o...)
	return cfg
}

func (o initializerOption[R, W]) applyStart(cfg *TransitionConfig[R, W]) *TransitionConfig[R, W] {
	return o.apply(cfg)
}

// Initializer can be used to modify the context.Context provided to transitions as well as modify
// the Request before the transition is executed.
//
// The context it returns is what the transitions run under. It may add values, a deadline or a
// cancellation of its own. It cannot take the run's away: whatever it returns also ends, with its cause,
// when the run is canceled or stopped, and has the run's retry count, restart and span, unless it carries
// a span of its own. Values a caller put in the context it was given are kept only if it derives from that.
// Its deadline ends it with the cause context.DeadlineExceeded, also if it was given another. If it ends in
// another way, Err is context.Canceled in a transition, whatever it was, and context.Cause says why.
//
// Once it has ended by itself no transition or repeat predicate begins, and Err of a transition's context says
// so. Its Done, its cause and the contexts a handler derives from it follow a moment later. A cancel or a stop of
// the run is known to all of them when it returns.
//
// A finalizer's context has the returned one's values and neither its deadline nor its cancellation.
type Initializer[R, W any] func(context.Context, *Request[R, W]) context.Context

// WithInitializers adds the provided initializers to the list of initializers to be executed before
// the first transition is executed.
func WithInitializers[R, W any](i ...Initializer[R, W]) StartOption[R, W] {
	return initializerOption[R, W](i)
}

// TransitionInterceptorFunc wraps what comes after it in a transition, next: the interceptors further in, and the
// handler.
//
// It may give next another context than its own, with more values, a deadline or a cancellation. One that derives
// from its own works as any derived context does. It cannot take the run's end away with one that does not, or
// with context.WithoutCancel: once the run is canceled or stopped, or that context has ended, next returns the
// error and runs nothing, and what runs already hears of it, with the cause. A handler under a context that does
// not derive from the interceptor's own hears of the run's end from Err at once, and from Done and the contexts
// it derived a moment later.
//
// A context that ends otherwise than the interceptor's own does also ends when next returns.
//
// next is called for the attempt that the interceptor was called for. It goes by the request, which is that
// attempt's alone, or by the values of the context if the interceptor makes a request of its own. Replace one of
// the two, or both in different interceptors. For a call that replaces the request and also gives a context
// without the values of the interceptor's own, next runs nothing, since nobody can tell which run it is for, and
// returns an error that halts the run. A request that an interceptor makes and wraps in a type of its own says
// nothing of the attempt either: give it on with the values of the context.
//
// Once the attempt has returned, a later call of next runs nothing and returns an error that is context.Canceled.
// So do not keep a context or a request for a later attempt: next refuses it each time, and the run goes on trying.
//
// Each call of next gives what is further in a request of its own, a copy of the one it is given. As next returns,
// what was changed in the copy's Msg and W is put into that one, and as the attempt returns, into the run's, where
// the next transition finds it. Key what you keep for a run by Run().StartVersion, and not by the request.
//
// An interceptor may call next several times in one attempt, at once too, and with one request:
//
//   - Of the request, the handlers have their own Msg and W fields, and not what these point to. A handler that may
//     run beside another sets req.Msg to a new value, and does not write through it.
//   - Leave a request that you gave to next alone until every call with it has returned. That goes for the request
//     inside a wrapper of your own too, for each interceptor that takes it out.
//   - The request you called next with has the Msg and W of the last call made that did not fail, or if all did, of
//     the last. If you return the response of another one, which is then recorded, the run goes on with the Msg and
//     W of that one. What you put into the request after the calls stands over both.
//   - The run goes on with nothing from a request of your own. What the calls left is in that one: put into the one
//     you were given what the run needs.
//   - A request wrapped in a type of your own is not copied: the calls that count are those that an interceptor
//     further in makes with the request it takes out, and what they returned to that one.
//   - A call that is still running as the attempt returns leaves nothing in the run's Msg and W fields. Signals are
//     the attempt's: one that any of the handlers received is consumed with it.
//
// A request of your own may not be given to next by two runs at once.
type TransitionInterceptorFunc func(TransitionFunc) TransitionFunc

type interceptorOption[R, W any] []TransitionInterceptorFunc

func (o interceptorOption[R, W]) apply(cfg *TransitionConfig[R, W]) *TransitionConfig[R, W] {
	cfg.interceptors = append(cfg.interceptors, o...)
	return cfg
}

func (o interceptorOption[R, W]) applyStart(cfg *TransitionConfig[R, W]) *TransitionConfig[R, W] {
	return o.apply(cfg)
}

// WithInterceptors adds the provided TransitionInterceptorFunc to the list of interceptors to
// be executed with the transition and should take care to call the next function in the chain.
func WithInterceptors[R, W any](i ...TransitionInterceptorFunc) StartOption[R, W] {
	return interceptorOption[R, W](i)
}

type everyOption[R, W any] []TransitionInterceptorFunc

func (o everyOption[R, W]) applyEnd(cfg *TransitionConfig[R, W]) *TransitionConfig[R, W] {
	cfg.every = append(cfg.every, o...)
	return cfg
}

// InterceptAll adds interceptors to every transition declared with Start or To, passed once to
// End instead of to each. They run as WithInterceptors do, once per attempt inside the retry,
// and outside the transition's own interceptors. The finisher is not intercepted.
func InterceptAll[R, W any](i ...TransitionInterceptorFunc) EndOption[R, W] {
	return everyOption[R, W](i)
}

type finalizerOption[R, W any] []Finalizer[R, W]

func (o finalizerOption[R, W]) applyEnd(cfg *TransitionConfig[R, W]) *TransitionConfig[R, W] {
	cfg.finalizers = append(cfg.finalizers, o...)
	return cfg
}

// Finalizer runs once the FSM has finished its transitions, with the error and state that halted
// it, if any. Its context carries the values initializers put on the transitions' context but
// none of their cancellation — neither a deadline nor a cancel func reaches it — and it outlives
// an operator's Cancel, so it can do the work the halt calls for. It has no deadline of its own:
// the run's lease is held until FINISH, which is recorded only after the finalizers return, so a
// finalizer may wait as long as that work takes. The context ends only when the run is stopped
// short of finishing: on a shutdown, with cause ErrShutdown, or under the object storage backend
// on a lost lease, with cause ErrLeaseLost. A finalizer runs again if the run is resumed before
// its FINISH is recorded.
type Finalizer[R, W any] func(context.Context, *Request[R, W], RunErr)

type exclusiveOption[R, W any] string

func (o exclusiveOption[R, W]) applyEnd(cfg *TransitionConfig[R, W]) *TransitionConfig[R, W] {
	cfg.exclusiveQueue = string(o)
	return cfg
}

// RunsExclusively declares that every run of the FSM waits for the named queue's capacity and
// holds its resource, as WithExclusiveQueue does for one start, so no start path can launch a
// second run of an id. A start that passes the matching option is accepted; one naming a different
// queue, or queueing without exclusivity, is refused. Build fails unless the Manager has capacity
// configured for that queue.
func RunsExclusively[R, W any](queue string) EndOption[R, W] {
	return exclusiveOption[R, W](queue)
}

// WithFinalizers adds the provided Finalizers to the list of finalizers to be executed when the FSM
// has completed.
func WithFinalizers[R, W any](f ...Finalizer[R, W]) EndOption[R, W] {
	return finalizerOption[R, W](f)
}

type Transition[R, W any] func(context.Context, *Request[R, W]) (*Response[W], error)

// Starts sets the initial state of the FSM and applies any options to the transition.
func (s *fsmStart[R, W]) Start(name string, transition Transition[R, W], startOpts ...StartOption[R, W]) *fsmTransition[R, W] {
	s.f.startState = name

	opts := make([]Option[R, W], 0, len(startOpts))
	for _, o := range startOpts {
		opts = append(opts, o)
	}

	return (&fsmTransition[R, W]{s.transitionStep}).To(name, transition, opts...)
}

// To sets the next state of the FSM and applies any options to the transition.
func (s *fsmTransition[R, W]) To(name string, transition Transition[R, W], opts ...Option[R, W]) *fsmTransition[R, W] {
	if s.f.declares(name) {
		s.m.logger.Error("transition already registered", "transition", name)
		s.buildError = errors.Join(s.buildError, fmt.Errorf("transition %s already registered", name))
		return &fsmTransition[R, W]{s.transitionStep}
	}

	s.cfg.interceptors = nil
	s.cfg.repeat = nil
	for _, o := range opts {
		o.apply(s.cfg)
	}

	s.f.initializers = make([]InitializerFunc, 0, len(s.cfg.initializers))
	for _, i := range s.cfg.initializers {
		s.f.initializers = append(s.f.initializers, newInitializer(i))
	}

	s.pending = append(s.pending, declaration[R, W]{name: name, body: transition, cfg: *s.cfg})
	s.f.transitions = s.f.transitions.Append(name)

	return &fsmTransition[R, W]{s.transitionStep}
}

// build makes a declared transition, its interceptors outermost first: record the outcome,
// retry, the signal attempt reset, a repeated transition's gate, the interceptors every
// transition runs inside, and its own. The gate sits inside retry and outside the caller's
// interceptors, so they run only for an iteration that runs; the reset sits outside the gate, so
// a signal the predicate receives belongs to the attempt, not to the one after.
func (s *fsmTransition[R, W]) build(d declaration[R, W], every []TransitionInterceptorFunc) *transition {
	d.cfg.interceptors = slices.Concat(
		[]TransitionInterceptorFunc{
			canceller(s.m.store, s.m.instruments, s.f.wCodec),
			retry(s.m.tracer, s.m.instruments, s.m.store),
		},
		signalAttempts(s.f.signals),
		repeatGate(d.cfg.repeat),
		callers(slices.Concat(every, d.cfg.interceptors)),
	)
	return newTransition(d.name, d.body, d.cfg)
}

// signalAttempts is the chain's place for putting a run's received signals back on offer at the
// start of every attempt, so a retry receives what a failed attempt read: none for an FSM that
// accepts no signals.
func signalAttempts(accepted map[string]AnySignal) []TransitionInterceptorFunc {
	if len(accepted) == 0 {
		return nil
	}
	return []TransitionInterceptorFunc{func(next TransitionFunc) TransitionFunc {
		return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
			req.mailbox().beginAttempt()
			return next(ctx, req)
		}
	}}
}

// repeatGate is a repeated transition's gate as its place in the chain: none for a transition
// that does not repeat.
func repeatGate[R, W any](predicate func(context.Context, *Request[R, W]) (Repeat, error)) []TransitionInterceptorFunc {
	if predicate == nil {
		return nil
	}
	return []TransitionInterceptorFunc{repeater(predicate)}
}

// End sets the final state of the FSM and applies any options as a global option for the FSM.
// One registration at a time, so concurrent End calls cannot both pass the duplicate check; the claim loop
// reads the registry concurrently.
func (s *fsmTransition[R, W]) End(name string, opts ...EndOption[R, W]) *fsmEnd[R, W] {
	fk := s.f.key()

	s.m.registering.Lock()
	defer s.m.registering.Unlock()

	if _, ok := s.m.registeredFSM(fk); ok {
		s.m.logger.Error("fsm already registered", "fsm", s.f.typeName)
		s.buildError = errors.Join(s.buildError, fmt.Errorf("fsm %s:%s already registered", s.f.typeName, s.f.action))
		return &fsmEnd[R, W]{s.transitionStep}
	}

	if s.f.declares(name) {
		s.m.logger.Error("transition already registered", "transition", name)
		s.buildError = errors.Join(s.buildError, fmt.Errorf("transition %s already registered", name))
		return &fsmEnd[R, W]{s.transitionStep}
	}

	cfg := TransitionConfig[R, W]{
		interceptors: []TransitionInterceptorFunc{
			retry(s.m.tracer, s.m.instruments, s.m.store),
		},
	}
	for _, opt := range opts {
		opt.applyEnd(&cfg)
	}

	accepted, err := acceptedSignals(cfg.signals)
	if err != nil {
		s.m.logger.Error("invalid signal declaration", "fsm", s.f.typeName, "error", err)
		s.buildError = errors.Join(s.buildError, err)
		return &fsmEnd[R, W]{s.transitionStep}
	}
	s.f.signals = accepted

	if err := s.m.declareExclusive(s.f, cfg.exclusiveQueue); err != nil {
		s.m.logger.Error("invalid exclusive queue", "fsm", s.f.typeName, "error", err)
		s.buildError = errors.Join(s.buildError, err)
		return &fsmEnd[R, W]{s.transitionStep}
	}

	for _, d := range s.pending {
		s.f.registeredTransitions[s.f.transitionKey(d.name)] = s.build(d, cfg.every)
	}

	finalizers := make([]FinalizerFunc, 0, len(cfg.finalizers))
	for _, f := range cfg.finalizers {
		finalizers = append(finalizers, newFinalizer(f))
	}

	end := newTransition(name, s.m.finisher[R, W](finalizers), cfg)
	end.finishes = true
	s.f.registeredTransitions[s.f.transitionKey(name)] = end
	s.f.transitions = s.f.transitions.Append(name)
	s.f.endState = name
	s.f.resumeOne = s.m.resumeOne[R, W](s.f)
	s.f.decodeResource = decodeResourceFn[R](s.f)
	s.f.startFromBytes = s.m.startFromBytes[R, W](s.f)

	s.m.mu.Lock()
	s.m.fsms[fk] = s.f
	s.m.mu.Unlock()

	return &fsmEnd[R, W]{s.transitionStep}
}

type Start[R, W any] func(ctx context.Context, id string, req *Request[R, W], opts ...StartOptionsFn) (ulid.ULID, error)

// Resume starts every interrupted run of the FSM this node may take. On the object storage
// backend a run this node failed to resume before is skipped until its retry interval has
// passed, and that is not an error.
type Resume func(context.Context) error

// Build returns a function that can be used to run the FSM as well as resume any previously
// started runs.
func (s *fsmEnd[R, W]) Build(ctx context.Context) (Start[R, W], Resume, error) {
	if s.buildError != nil {
		return nil, nil, s.buildError
	}

	wrappedResume := func(ctx context.Context) error {
		if err := s.m.resume(ctx, s.f); err != nil {
			return fmt.Errorf("failed to resume active FSMs: %w", err)
		}
		return nil
	}

	return s.m.start[R, W](s.f), wrappedResume, nil
}

func determineCodec(logger *slog.Logger, req any) (Codec, error) {
	if codec, ok := req.(Codec); ok {
		logger.Debug("using provided codec")
		return codec, nil
	}

	if _, ok := req.(proto.Message); ok {
		logger.Debug("using proto codec")
		return &protoBinaryCodec{}, nil
	}

	codec := &jsonCodec{}
	b, err := codec.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("no codec provided and could not use json codec for %T: %w", req, err)
	}

	var req2 any
	if err := codec.Unmarshal(b, &req2); err != nil {
		return nil, fmt.Errorf("no codec provided and could not use json codec for %T: %w", req, err)
	}
	logger.Debug("using json codec")

	return &jsonCodec{}, nil
}
