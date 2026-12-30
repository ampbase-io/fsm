package fsm

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
	"github.com/ampbase-io/fsm/gen/fsm/v1/fsmv1connect"

	"connectrpc.com/connect"
	"github.com/oklog/ulid/v2"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
)

// The instrumentation scope the tracer and meter share.
const (
	instrumentationName    = "fsm"
	instrumentationVersion = "0.1.0"
)

// Store is the persistence contract the Manager requires of a storage backend. Narrower views a
// single call site needs are declared at that site instead.
type Store interface {
	appender
	io.Closer

	// Start records a run's START event with its start record — the resource, transitions, and
	// scheduling every later append reads back. Start and Append are the two entry points to a
	// backend's single mutation path; the run's queue and parent travel on the Run itself.
	Start(ctx context.Context, run Run, event *fsmv1.StateEvent, start *startRecord) (ulid.ULID, error)
	// Active returns every incomplete run recorded under the FSM's type and action, for resume.
	// A lease-coordinated backend additionally implements runClaimer, which the Manager prefers
	// for resume because it hands out only the runs this node may take.
	Active(ctx context.Context, key fsmKey) ([]*activeResource, error)
	History(ctx context.Context, runVersion ulid.ULID) (*fsmv1.HistoryEvent, error)
	Children(ctx context.Context, parent ulid.ULID) ([]ulid.ULID, error)
	// Runs returns the versions of runs recorded for the resource, oldest first, including
	// completed runs. Backends differ in retention: BoltDB serves runs whose events have not
	// yet been archived, while the object storage backend records finished runs durably. A newest
	// above zero limits the answer to that many of the newest; zero is all.
	Runs(ctx context.Context, resourceType, resourceID string, newest int) ([]ulid.ULID, error)
	// LatestRun returns the version of the resource's newest finished run, or zero when none is
	// recorded. It is for a resource with nothing active, and may name a run that is.
	LatestRun(ctx context.Context, resourceType, resourceID string) (ulid.ULID, error)

	// Run-state queries. The BoltDB backend answers from its private in-memory index; the
	// object storage backend answers from object storage (locks/, runs-by-resource/, children/,
	// runs-by-parent/, and run manifests), so the answers hold across nodes sharing a bucket.

	// ActiveRuns returns the incomplete runs recorded for the resource. One in state
	// RUN_STATE_UNSPECIFIED is a start that holds the resource and has not created its run.
	ActiveRuns(ctx context.Context, resourceType, resourceID string) (ActiveSet, error)
	// ActiveChildren returns the incomplete runs started from the given parent.
	ActiveChildren(ctx context.Context, parent ulid.ULID) ([]Run, error)
	// WaitRun blocks until the run reaches a terminal state or ctx ends, returning the run's
	// recorded error (nil on success), or ErrFsmNotFound for a run the backend does not know.
	WaitRun(ctx context.Context, runVersion ulid.ULID) error
	// RunResult returns the last marshaled W response a finished run recorded, whether it succeeded
	// or halted, nil when it recorded none, or ErrFsmNotFound for a run the backend has no record
	// of. Safe to read the moment WaitRun returns: the object backend answers from the
	// terminal manifest, the BoltDB backend from the record written at FINISH.
	RunResult(ctx context.Context, runVersion ulid.ULID) ([]byte, error)
	// recordedOutcome returns a finished run's outcome as its record has it, with the state it
	// halted in, for as long as WaitRun can answer for the run.
	recordedOutcome(ctx context.Context, runVersion ulid.ULID) (RunErr, error)
	// ListActive returns every incomplete run the backend knows about.
	ListActive(ctx context.Context) ([]runSnapshot, error)

	// Run-state notes from the executor.

	// SetRunning records that the run has begun executing transitions on this node, moving it
	// out of PENDING before the first transition rather than after it. It is also where the
	// backend refuses a run this node may no longer execute, so an error stops the run.
	SetRunning(ctx context.Context, run Run) error
	// ForgetRun discards local run state after a failed resume so waiters consult the backend.
	ForgetRun(run Run) error

	// recorded reports whether an attempt to append the event is in the run's record, whatever that
	// attempt was answered.
	recorded(ctx context.Context, run Run, event *fsmv1.StateEvent) (bool, error)
	// requestCancel records a cancel durably, the first one of a run standing, and returns the one that
	// stands, which is the only one to act on, or none if the run finished before that one could be read. On
	// a backend with several nodes it broadcasts it. BoltDB settles a run that never started instead. It
	// never drives a started run. Reports ErrFsmNotFound for a terminal or unknown run.
	requestCancel(ctx context.Context, version ulid.ULID, cause error) (*CancelError, error)
	// recordedCancel returns the cancel recorded for the run, nil if there is none.
	recordedCancel(ctx context.Context, run Run) (*CancelError, error)
	// cancelPending settles a run waiting to start — behind a full queue, or a delay — with the
	// given cause, so its waiters resolve and its resource frees rather than the cancel waiting
	// for a run to begin that may never get a slot. Settling and starting are mutually
	// exclusive: a backend takes the run here through the same claim SetRunning refuses a run
	// without, so a cancel racing a dispatch has exactly one winner. A run it does not take is
	// left alone — an executing run's cancel has already reached its context.
	cancelPending(ctx context.Context, version ulid.ULID, cause error) error

	signalStore
}

type Manager struct {
	logger *slog.Logger

	tracer trace.Tracer

	instruments *instruments

	// orderedIDs mints every signal ID this node accepts; see signalid.go for
	// why ulid.Make is not enough.
	orderedIDs *orderedIDs

	wg sync.WaitGroup

	store Store

	// bus is the subscribe half of the event transport; the coordinate loop subscribes to it
	// for claim wakeup. The manager only ever subscribes — the object store owns publishing.
	// Defaults to a no-op bus when none is injected.
	bus EventSubscriber

	fsms map[fsmKey]*fsm

	// queues is Config.Queues as given: the only record of which queue names exist that both
	// backends have, so it is what a RunsExclusively declaration is validated against.
	queues map[string]int

	// runners are the in-process queue runners, built from queues and BoltDB-only: the object
	// backend enforces capacity cluster-wide in the claim loop and starts none, so this is empty
	// there and cannot stand in for queues.
	runners map[string]*queuedRunner

	drainTimeout time.Duration

	// done is closed when a shutdown begins, and runsStopped once it has stopped every run.
	done        chan struct{}
	runsStopped chan struct{}

	// shutdownOnce has one Shutdown stop the runs and close the store, and any other wait for it.
	shutdownOnce sync.Once

	// claimNudge pulls a claim pass forward after an opaque Start persists an unowned run, so the
	// accepting node participates in claiming it promptly even with no bus injected — the
	// same-process counterpart of the bus pending event. Buffered and coalescing; nil-safe to
	// signal because only the lease-coordinated coordinate loop drains it.
	claimNudge chan struct{}

	// registering is held for the whole of an FSM's registration, which runs the caller's code; mu is not.
	registering sync.Mutex

	// mu guards what follows, and fsms. A lost lease and a shutdown need it, so nothing that can wait holds it.
	mu      sync.RWMutex
	running map[ulid.ULID]runHandle
}

// runHandle is the two ways an executing run can be ended.
type runHandle struct {
	token fenceable

	// cancel halts the run's transitions on an operator's cancel; its finalizers still run.
	cancel context.CancelCauseFunc

	// stop ends the run short of an outcome — a shutdown or a lost lease — recording nothing, so
	// it resumes where it left off.
	stop context.CancelCauseFunc

	// mailbox delivers the run's signals; nil for a run whose FSM accepts none.
	mailbox *mailbox
}

type fsmKey struct {
	typeName string

	action string
}

type Config struct {
	// Logger receives the library's logs. Run start and stop, claims and shutdown are Info;
	// per-transition and per-wait lines are Debug. Defaults to slog.Default().
	Logger *slog.Logger

	// DBPath is the directory to use for persisting FSM state with the BoltDB backend.
	// Exactly one of DBPath or ObjectStorage must be set.
	DBPath string

	// ObjectStorage configures the S3-compatible object storage backend. Exactly one of DBPath
	// or ObjectStorage must be set.
	ObjectStorage *ObjectStorageConfig

	// AdminSocketPath is the unix socket path for the admin service. Defaults to
	// "<DBPath>/fsm.sock" for the BoltDB backend; with the object storage backend the admin
	// service is only started when this is set.
	AdminSocketPath string

	// Queues defines which queues are available for FSMs to use. The key is the queue name and the
	// value is its capacity: how many of its runs are admitted at once. With DBPath a run keeps its
	// place until its handlers have returned, so that is also how many execute. With object storage
	// the capacity is cluster-wide, a handler that takes longer than DrainTimeout to return can outlast
	// its run's place, and the value only sets the stored capacity when the queue is first used:
	// changing it later has no effect. The README's "Queues and exclusivity" has the cases. A run
	// with a delay or a run-after skips its queue. New copies the map: a later change to it has no
	// effect on either backend.
	// With object storage New refuses a name whose object key, with the prefix, would be longer than the
	// 1,024 bytes S3 allows.
	Queues map[string]int

	// DrainTimeout is how long a queued run may take to return once it is stopped, by a shutdown or
	// a lost lease, before it is reported: at Error, and in fsm.run.overruns and
	// fsm.run.overrunning. Nothing else happens to the run. On the object storage backend it is also
	// how long a dead node's queue slots are kept past the expiry of its lease, for its runs to have
	// returned: a run that takes longer can execute beside the next one admitted. The dead node's own
	// queued runs wait as long, even when the queue has room: no other node takes one while its entry
	// stands. So allow a takeover of a queued run LeaseTimeout, the dead node's DrainTimeout and a
	// claim pass (ClaimInterval and a quarter, plus what the pass takes), and longer if the queue is
	// full. A run with no queue does not wait for DrainTimeout, and neither does any run once a process
	// has started under the dead node's NodeID. Defaults to 10 seconds.
	DrainTimeout time.Duration

	// NodeID uniquely identifies this node in the object storage backend's run leases, for
	// fencing and observability. It is an identity, never a network address; no component
	// needs a routable address for any other. No two live processes may share one: the later to
	// start takes it over, and the earlier stops its runs for good (ErrNodeSuperseded). New refuses
	// one whose record's key storage would not take. Defaults to "<hostname>-<ulid>". Ignored for BoltDB.
	NodeID string

	// EventBus is an optional low-latency transport for run-lifecycle events: it accelerates
	// cross-node Wait, wakes idle workers when a run becomes claimable, and carries cancel
	// signals. It is a best-effort accelerator over the durable event log — a down or absent
	// bus only degrades latency to the polling floors. The default is a no-op bus; the library
	// never imports a broker. Applies to the object storage backend.
	EventBus EventBus

	// MeterProvider supplies the Meter the library's metrics are recorded through. Defaults to
	// the OpenTelemetry global provider, which records nothing until an SDK is installed.
	MeterProvider metric.MeterProvider
}

// meterProvider returns the configured provider, or the global one.
func (cfg Config) meterProvider() metric.MeterProvider {
	if cfg.MeterProvider != nil {
		return cfg.MeterProvider
	}
	return otel.GetMeterProvider()
}

// New creates a new FSM manager to register and run FSMs.
func New(cfg Config) (*Manager, error) {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	// The Manager and the store read the queues from their own goroutines for as long as they run, so
	// they get a map the caller cannot change under them.
	cfg.Queues = maps.Clone(cfg.Queues)

	if cfg.DBPath == "" && cfg.ObjectStorage == nil {
		return nil, errors.New("a storage backend is required: set DBPath (BoltDB) or ObjectStorage")
	}
	if cfg.DBPath != "" && cfg.ObjectStorage != nil {
		return nil, errors.New("DBPath and ObjectStorage are mutually exclusive; set exactly one")
	}
	if cfg.DrainTimeout < 0 {
		return nil, fmt.Errorf("DrainTimeout must not be negative, got %s", cfg.DrainTimeout)
	}
	cfg.DrainTimeout = cmp.Or(cfg.DrainTimeout, defaultDrainTimeout)

	tracer := otel.GetTracerProvider().Tracer(instrumentationName,
		trace.WithInstrumentationVersion(instrumentationVersion),
		trace.WithSchemaURL(semconv.SchemaURL),
	)
	instruments, err := newInstruments(cfg.meterProvider().Meter(instrumentationName,
		metric.WithInstrumentationVersion(instrumentationVersion),
		metric.WithSchemaURL(semconv.SchemaURL),
	))
	if err != nil {
		return nil, fmt.Errorf("failed to create metric instruments: %w", err)
	}

	store, err := openStore(cfg, tracer, instruments, cfg.Logger.With("sys", "fsm-store"))
	if err != nil {
		return nil, err
	}

	done := make(chan struct{})

	man := &Manager{
		logger:       cfg.Logger.With("sys", "fsm"),
		tracer:       tracer,
		instruments:  instruments,
		orderedIDs:   newOrderedIDs(ulid.Now),
		store:        store,
		bus:          busOrNoop(cfg.EventBus),
		fsms:         map[fsmKey]*fsm{},
		runners:      make(map[string]*queuedRunner, len(cfg.Queues)),
		queues:       cfg.Queues,
		drainTimeout: cfg.DrainTimeout,
		done:         done,
		runsStopped:  make(chan struct{}),
		claimNudge:   make(chan struct{}, 1),
		running:      map[ulid.ULID]runHandle{},
	}

	// A store that coordinates run ownership via leases runs the background coordinate loop and
	// distributes work through it; one that does not is single-process. This is the only place the
	// backend's nature is decided — per-run sites assert the narrow capability views instead.
	lc, distributed := store.(leaseCoordinator)

	// The in-process queuedRunner enforces a queue's limit per process — correct for BoltDB, where
	// one process is the whole cluster. The object backend enforces queues cluster-wide through the
	// claim loop's admission (objstore_queue.go) and never routes through these runners, so it
	// starts none (they would otherwise be idle goroutines).
	if !distributed {
		for name, size := range cfg.Queues {
			q := &queuedRunner{
				name:   name,
				size:   size,
				quit:   done,
				queue:  make(chan queueItem),
				queued: make([]queueItem, 0, size),
			}
			man.runners[name] = q
			go q.run(cfg.Logger.With("queue", name, "size", size))
		}
	}

	socket := cfg.AdminSocketPath
	if socket == "" && cfg.DBPath != "" {
		socket = filepath.Join(cfg.DBPath, "fsm.sock")
	}
	switch {
	case socket == "":
		man.logger.Info("no admin socket path configured, admin service disabled")
	default:
		if err := man.serveAdmin(socket); err != nil {
			// The store was constructed above and has already started its background loop(s)
			// (the object archive loop, bolt's archive loop); close it so a failed New leaks none.
			store.Close()
			return nil, err
		}
	}

	// Started after the last fallible step, so a failed New leaks no coordination goroutine.
	if distributed {
		man.wg.Go(func() { man.coordinate(lc) })
		man.wg.Go(func() { man.stopUnleased(lc) })
	}

	return man, nil
}

// openStore constructs the storage backend selected by the config. Exactly one of DBPath or
// ObjectStorage is set; the caller validates that.
func openStore(cfg Config, tracer trace.Tracer, instruments *instruments, logger *slog.Logger) (Store, error) {
	if cfg.ObjectStorage != nil {
		return newObjectStore(context.Background(), logger, instruments, cfg.ObjectStorage, cfg.NodeID, cfg.EventBus, cfg.Queues, cfg.DrainTimeout)
	}
	if err := os.MkdirAll(cfg.DBPath, 0o700); err != nil {
		return nil, fmt.Errorf("failed to setup DB path: %w", err)
	}
	return newStore(logger, tracer, cfg.DBPath)
}

// serveAdmin starts the admin RPC service on the given unix socket and tears it down when the
// manager shuts down.
// ServiceHandler returns the manager's Connect-RPC service — Start, Wait, Cancel, Signal, Runs,
// History and the admin listings — as the path and handler to mount on a server, for a process
// that does not embed a Manager to reach this one over a listener of the caller's choosing. It is
// the handler the admin unix socket serves.
//
// fsm does no authentication: whoever can reach the handler can start, cancel and signal runs, so a
// network listener must guard it. Wait holds its request open until the run finishes, so the
// server's write and idle timeouts must allow for that.
func (m *Manager) ServiceHandler(opts ...connect.HandlerOption) (string, http.Handler) {
	return fsmv1connect.NewFSMServiceHandler(&adminServer{m: m}, opts...)
}

func (m *Manager) serveAdmin(socket string) error {
	mux := http.NewServeMux()
	mux.Handle(m.ServiceHandler())
	mux.Handle(fsmv1connect.NewFSMOperatorServiceHandler(&adminServer{m: m}))
	server := &http.Server{Handler: h2c.NewHandler(mux, &http2.Server{})}

	os.Remove(socket)
	listener, err := net.Listen("unix", socket)
	if err != nil {
		return fmt.Errorf("failed to listen on unix socket %s, %w", socket, err)
	}

	go server.Serve(listener)
	go func() {
		defer os.Remove(socket)
		<-m.done
		if err := listener.Close(); err != nil {
			m.logger.Error("failed to close unix listener", "error", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
		defer cancel()
		if err := server.Shutdown(ctx); err != nil {
			m.logger.Error("failed to shutdown http server", "error", err)
		}
	}()
	return nil
}

// stopRuns stops every registered run and returns them. Until the last is stopped stopUnleased goes on, so
// one whose lease is lost meanwhile is stopped for that as at any other time. No lock is held over the stops.
func (m *Manager) stopRuns() map[ulid.ULID]runHandle {
	running := m.endStarts()
	for _, run := range running {
		run.stop(ErrShutdown)
	}
	close(m.runsStopped)
	return running
}

// endStarts closes done and then returns the registered runs, in that order: a run that registers meanwhile is
// among them, or finds done closed and stops itself (run). It comes before any run is stopped, since a slot that
// one gives back must not go to the next in its queue.
func (m *Manager) endStarts() map[ulid.ULID]runHandle {
	m.mu.Lock()
	defer m.mu.Unlock()
	close(m.done)
	return maps.Clone(m.running)
}

// Shutdown stops every run this Manager is executing and blocks until they have all stopped. A
// stopped run's context — its finalizers' included — ends with cause ErrShutdown; the run
// records nothing and resumes where it left off on the next start or claim. A run that has not
// stopped once timeout is over is left running, and Shutdown returns without it.
//
// It may be called again, or by several goroutines at once. The first call does all of it, with its
// own timeout: any other returns when that one has, whatever timeout it was given, and at once if it
// already had.
func (m *Manager) Shutdown(timeout time.Duration) {
	m.shutdownOnce.Do(func() { m.shutdown(timeout) })
}

func (m *Manager) shutdown(timeout time.Duration) {
	m.logger.Info("shutting down", "shutdown_timeout", timeout)

	running := m.stopRuns()
	for id := range running {
		m.logger.Info("shutting down fsm", versionAttr(id))
	}

	wait := make(chan struct{})
	go func() {
		defer close(wait)
		m.wg.Wait()
	}()

	select {
	case <-wait:
		m.logger.Info("all FSMs have shutdown")
	case <-time.After(timeout):
		m.logger.Warn("timed out waiting for FSMs to shutdown")
	}

	if err := m.store.Close(); err != nil {
		m.logger.Error("failed to close store", "error", err)
	}

	m.logger.Info("shutdown complete")
}

type ActiveKey struct {
	Action  string
	Version ulid.ULID
}

type ActiveSet map[ActiveKey]fsmv1.RunState

// Active returns a map of active runs for the given id. The map keys are the run type and the
// values are the run version which can be used to wait for the run to complete.
//
// On the object storage backend a state of RUN_STATE_UNSPECIFIED is a start under way, or one that
// failed part way. It holds the resource, so another start is refused, but there is no run to wait
// for and there may never be: until there is, Wait and RunResult on its version return
// ErrFsmNotFound at once, as for any version not known.
func (m *Manager) Active(ctx context.Context, id string) (ActiveSet, error) {
	active := ActiveSet{}
	for _, typeName := range m.registeredTypes() {
		typeActive, err := m.store.ActiveRuns(ctx, typeName, id)
		if err != nil {
			return nil, err
		}
		maps.Copy(active, typeActive)
	}
	return active, nil
}

// registeredFSMs returns a snapshot of the registered FSMs; the claim loop and queries read
// the registry concurrently with registration.
func (m *Manager) registeredFSMs() []*fsm {
	m.mu.RLock()
	defer m.mu.RUnlock()

	fsms := make([]*fsm, 0, len(m.fsms))
	for _, f := range m.fsms {
		fsms = append(fsms, f)
	}
	return fsms
}

// registeredKeys returns a snapshot of the registered FSM keys.
func (m *Manager) registeredKeys() []fsmKey {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return slices.Collect(maps.Keys(m.fsms))
}

// registeredFSM resolves a key to its registered FSM, so a claim can carry only the key.
func (m *Manager) registeredFSM(key fsmKey) (*fsm, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	f, ok := m.fsms[key]
	return f, ok
}

// registeredTypes returns the distinct resource type names registered with this manager. A
// type's runs are the same regardless of which action registered it.
func (m *Manager) registeredTypes() []string {
	seen := map[string]struct{}{}
	var types []string
	for _, f := range m.registeredFSMs() {
		if _, ok := seen[f.typeName]; ok {
			continue
		}
		seen[f.typeName] = struct{}{}
		types = append(types, f.typeName)
	}
	return types
}

// Children returns a list of FSMs that are associated with the given parent.
func (m *Manager) Children(ctx context.Context, parent ulid.ULID) ([]ulid.ULID, error) {
	return m.store.Children(ctx, parent)
}

// Runs returns the versions of all runs recorded for the given resource id across the FSM
// types registered with this manager, oldest first, including completed runs. Details for a
// version can be fetched with History, or waited on with Wait. Retention follows the backend:
// BoltDB serves runs whose events have not yet been archived, while the object storage backend
// records finished runs durably. A start that failed before it created its run is not one.
//
// WithNewest limits the answer.
func (m *Manager) Runs(ctx context.Context, id string, opts ...RunsOptionsFn) ([]ulid.ULID, error) {
	var opt runsOptions
	for _, fn := range opts {
		fn(&opt)
	}
	if opt.limited && opt.newest < 1 {
		return nil, fmt.Errorf("cannot list the newest %d runs: want at least 1", opt.newest)
	}

	// Each type's newest n hold every run that is among the newest n of all.
	var runs []ulid.ULID
	for _, typeName := range m.registeredTypes() {
		typeRuns, err := m.store.Runs(ctx, typeName, id, opt.newest)
		if err != nil {
			return nil, err
		}
		runs = append(runs, typeRuns...)
	}
	// The BoltDB backend keys events by id alone and returns every run regardless of type, so
	// several types repeat runs.
	return newestVersions(runs, opt.newest), nil
}

// RunsOptionsFn is an option of Manager.Runs.
type RunsOptionsFn func(*runsOptions)

type runsOptions struct {
	newest int

	// limited records that WithNewest was applied, so a limit of zero can be told from none.
	limited bool
}

// WithNewest limits Runs to the n newest runs, by when they were started, still oldest first. An n
// below one is an error, zero included: leave the option out for every run. In the RPC's request
// zero does mean every run.
//
// An unfinished run counts like any other, so one older than the n newest is left out: Active lists
// those. Fewer than n versions are all there are; to learn whether n are, ask for one more. The
// object storage backend reads no more of the finished runs than it has to. BoltDB reads them all.
func WithNewest(n int) RunsOptionsFn {
	return func(o *runsOptions) { o.newest, o.limited = n, true }
}

// newestVersions is versions without repeats, oldest first, and only the newest of them when newest
// is above zero.
func newestVersions(versions []ulid.ULID, newest int) []ulid.ULID {
	versions = distinctVersions(versions)
	if newest < 1 || len(versions) <= newest {
		return versions
	}
	return versions[len(versions)-newest:]
}

// distinctVersions sorts versions oldest first and drops repeats.
func distinctVersions(versions []ulid.ULID) []ulid.ULID {
	slices.SortFunc(versions, ulid.ULID.Compare)
	return slices.Compact(versions)
}

// ActiveChildren returns a list of FSMs that were started from the given parent and are still
// active.
func (m *Manager) ActiveChildren(ctx context.Context, parent ulid.ULID) ([]Run, error) {
	children, err := m.store.ActiveChildren(ctx, parent)
	if err != nil {
		return nil, err
	}

	// Manifests don't record the resource alias, so the object backend returns runs without
	// one; restore it from the registered FSM.
	m.mu.RLock()
	for i, child := range children {
		f, ok := m.fsms[fsmKey{typeName: child.TypeName, action: child.Action}]
		if !ok {
			continue
		}
		children[i].ResourceName = f.alias
	}
	m.mu.RUnlock()

	return children, nil
}

// Cancel sends a cancel signal to the FSM should it exist. It does not block until the FSM has
// completed, so callers should use Wait to ensure the FSM has stopped, if needed.
//
// The running transition's context ends with a *CancelError carrying cause; the run halts,
// skips its remaining transitions, and runs its finalizers on a context the cancel does not end.
//
// Under a lease-coordinated backend the cancel is subject-addressed: it is recorded durably and
// broadcast, and whichever node owns the run reacts — the run need not be executing on this
// node, or anywhere yet. The local context is canceled too for immediate effect when this node
// is the owner. A single-process backend records it on the run and cancels the local run directly.
//
// A run that has not started anywhere is settled here instead: it records the cause, frees its
// resource and releases its waiters without running, since nothing else would apply the cancel
// until it begins — and a run queued behind a full queue may never begin. Its finalizers do not
// run; nothing has happened that needs finalizing.
//
// A nil error means the request is taken, not that the run will end canceled. The cancel takes effect when
// it reaches the run: at once in the process that runs it, else at the owner's next heartbeat or the bus
// event. A run that finishes before then keeps its own outcome. So does one whose last transition returns
// success, even if the cancel reached it while it executed: its work is done and the cancel is too late,
// whether the run goes on or is resumed after a crash. A cancel
// recorded while the run waits — for a slot, a time, another run or a node to claim it — or before a node
// resumes it or takes it over is applied there, if a transition is left. A run started with nothing to wait for
// can be named by a listing, or by a start of the same id elsewhere, before its Start has returned: a cancel
// recorded then is one that arrives just after its handler began, and the owner's next heartbeat or the bus
// event applies it. Read the outcome from Wait.
//
// A run has one cancel, the first: a later call returns nil too, and the outcome carries the first one's
// cause. On a lease-coordinated backend that call reads the cause, and if storage does not answer the
// read it is tried again until ctx ends: give ctx a deadline. The error then says that the run was canceled
// before; that cancel stands.
func (m *Manager) Cancel(ctx context.Context, version ulid.ULID, cause string) error {
	// Record durably first — while the run is still active — so that whoever executes the run applies it,
	// another node or this one after a restart; then cancel locally for immediacy if we hold it.
	standing, err := m.store.requestCancel(ctx, version, &CancelError{Reason: cause})
	if err != nil || standing == nil {
		return err
	}
	if !m.cancelRunning(version, standing) {
		// The cancel is already durable, and applied when the run is next dispatched or swept, so
		// settling a run nobody has started is an accelerator here, not the caller's to retry.
		m.settlePending(ctx, version, standing)
	}
	return nil
}

// settlePending settles a run that has not started, logging a failure the caller has no use for.
func (m *Manager) settlePending(ctx context.Context, version ulid.ULID, cause error) {
	// One that is not found has started, or has finished meanwhile.
	if err := m.store.cancelPending(ctx, version, cause); err != nil && !errors.Is(err, ErrFsmNotFound) {
		m.logger.ErrorContext(ctx, "failed to settle a run canceled before it started", "error", err, versionAttr(version))
	}
}

// SettleRequest is a run to settle and what whoever settles it says of it. Every field is required, but for
// the Action of an FSM registered under an empty one.
type SettleRequest struct {
	Version ulid.ULID

	// TypeName, ID and Action are the run's own, as a guard against a version that is another run's.
	TypeName, ID, Action string

	// Reason is the operator's, for the log. The run's outcome carries its cancel's.
	Reason string

	Confirmation fsmv1.SettleConfirmation
}

// errInvalidSettle reports a SettleRequest that lacks something, or names another run than its version does.
var errInvalidSettle = errors.New("invalid settle request")

func (r SettleRequest) check() error {
	switch {
	case r.Version == (ulid.ULID{}), r.TypeName == "", r.ID == "":
		return fmt.Errorf("%w: it has to name the run's version, type and id", errInvalidSettle)
	case r.Reason == "":
		return fmt.Errorf("%w: it has to give a reason", errInvalidSettle)
	case r.Confirmation != fsmv1.SettleConfirmation_SETTLE_CONFIRMATION_FINALIZERS_WILL_NOT_RUN:
		return fmt.Errorf("%w: it has to confirm that settle runs no finalizers", errInvalidSettle)
	}
	return nil
}

// settler is a backend on which a run can be out of a cancel's reach for good.
type settler interface {
	settleRun(ctx context.Context, req SettleRequest) (state string, err error)
}

// Settle ends an unfinished run that a cancel does not reach, and returns the transition it had come to. It is
// an operator's tool for a run that no node can take: one whose manifest names no valid owner, or that has lost
// its lock, or that no worker can resume. The object storage backend alone has it; on BoltDB the error is
// errors.ErrUnsupported.
//
// Settle runs none of the run's finalizers. An earlier owner may have run some or all of them: they run before the
// run's end is recorded, and one that died in between left nothing that says so. Look at what is there, and at
// whose it is by now, before cleaning up by hand, beginning with what the returned transition does.
//
// Cancel the run first, and give that time to reach it: a run that a node executes, or can take, then ends with
// its finalizers. The run gets that cancel's outcome, unless it had halted already, and Reason is only logged. A
// run that was not canceled is refused, and so is one whose owner is alive: if its handler ignores the cancel,
// stop that node. A refusal is an ErrSettleRefused and leaves the run as it was. A run that has finished is
// ErrFsmNotFound. After any other error ask again: the run may have been ended.
func (m *Manager) Settle(ctx context.Context, req SettleRequest) (state string, err error) {
	if err := req.check(); err != nil {
		return "", err
	}
	store, ok := m.store.(settler)
	if !ok {
		return "", fmt.Errorf("settle a run of this storage backend: %w", errors.ErrUnsupported)
	}
	state, err = store.settleRun(ctx, req)
	if err != nil {
		m.logger.WarnContext(ctx, "run not settled", "error", err, "reason", req.Reason, versionAttr(req.Version))
	}
	return state, err
}

// cancelRunning halts the run's transitions with an operator's cause, reporting whether this
// Manager is executing the run.
func (m *Manager) cancelRunning(version ulid.ULID, cause error) bool {
	run, ok := m.executing(version)
	if !ok {
		return false
	}
	run.cancel(cause)
	return true
}

// beginExecution has a lease-coordinated backend hold the run's slot until its goroutine
// returns, and reports false for a run whose lease this node no longer holds. The slot is taken
// before the run registers and freed after it deregisters, so it is never free while its run is
// registered: on such a backend the claim is what refuses a second dispatch, and register never
// does.
func (m *Manager) beginExecution(run Run) bool {
	h, ok := m.store.(executionHolder)
	return !ok || h.beginExecution(run.token)
}

func (m *Manager) endExecution(run Run) {
	if h, ok := m.store.(executionHolder); ok {
		h.endExecution(run.token)
	}
}

// refuseDispatch accounts for a run register refused. On BoltDB that is Resume handing out a run
// that is executing. On a lease-coordinated backend the slot should have refused the claim, so
// the claim is given back as a failed resume's is rather than left held with nobody running it.
func (m *Manager) refuseDispatch(ctx context.Context, logger *slog.Logger, run Run) {
	if _, leased := m.store.(executionHolder); !leased {
		logger.WarnContext(ctx, "run is still executing here, not dispatching it again")
		return
	}
	logger.ErrorContext(ctx, "claimed a run that is still executing here")
	if err := m.store.ForgetRun(run); err != nil {
		logger.ErrorContext(ctx, "failed to give back the claim", "error", err)
	}
}

// register records the run as executing here and reports whether it did: a run whose earlier
// dispatch has not returned is refused, so there is one goroutine per run per process and the
// entry a goroutine removes as it returns is always its own. BoltDB's only guard: its Resume
// hands out every incomplete run, executing or not.
func (m *Manager) register(version ulid.ULID, handle runHandle) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, busy := m.running[version]; busy {
		return false
	}
	m.running[version] = handle
	return true
}

func (m *Manager) deregister(version ulid.ULID) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.running, version)
}

func (m *Manager) executing(version ulid.ULID) (runHandle, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	run, ok := m.running[version]
	return run, ok
}

// Wait blocks until the run with the given version completes.
func (m *Manager) Wait(ctx context.Context, version ulid.ULID) error {
	logger := m.logger.With(versionAttr(version))

	logger.DebugContext(ctx, "waiting for FSM to finish")
	defer logger.DebugContext(ctx, "done waiting for FSM to finish")
	return m.store.WaitRun(ctx, version)
}

// WaitByID blocks until the run with the given ID completes: the oldest active run of the id under
// any registered type or, when none is active, the most recently started one.
func (m *Manager) WaitByID(ctx context.Context, id string) error {
	logger := m.logger.With(slog.Group("fsm", "id", id))

	logger.DebugContext(ctx, "waiting for FSM to finish")
	defer logger.DebugContext(ctx, "done waiting for FSM to finish")

	// Resolve the id to its run version. On a miss the version stays zero and WaitRun reports
	// it via the store (completed) or as not found.
	version, err := m.resolveRun(ctx, id)
	if err != nil {
		return err
	}
	if version.Compare(ulid.ULID{}) != 0 {
		logger = m.logger.With(slog.Group("fsm", "id", id, "version", version.String()))
	}
	return m.store.WaitRun(ctx, version)
}

// resolveRun resolves an id to its run version: the oldest active run of any registered type, or
// the newest finished one of any when nothing is active. Every type is asked for its active runs
// before any is asked for a finished one, so an old run of one type does not hide a live run of
// another. Composed here so both backends resolve by one rule.
func (m *Manager) resolveRun(ctx context.Context, id string) (ulid.ULID, error) {
	types := m.registeredTypes()

	var oldest ulid.ULID
	for _, typeName := range types {
		active, err := m.store.ActiveRuns(ctx, typeName, id)
		if err != nil {
			return ulid.ULID{}, err
		}
		for key, state := range active {
			// A start that has not created its run: there is nothing to wait for yet, or ever.
			if state == fsmv1.RunState_RUN_STATE_UNSPECIFIED {
				continue
			}
			if oldest == (ulid.ULID{}) || key.Version.Compare(oldest) < 0 {
				oldest = key.Version
			}
		}
	}
	if oldest != (ulid.ULID{}) {
		return oldest, nil
	}

	var newest ulid.ULID
	for _, typeName := range types {
		latest, err := m.store.LatestRun(ctx, typeName, id)
		if err != nil {
			return ulid.ULID{}, err
		}
		if latest.Compare(newest) > 0 {
			newest = latest
		}
	}
	return newest, nil
}

// History returns the archived terminal record for a completed run.
func (m *Manager) History(ctx context.Context, version ulid.ULID) (*fsmv1.HistoryEvent, error) {
	return m.store.History(ctx, version)
}

// RunResult returns the marshaled W response of a finished run, or nil when the run recorded none
// (an error before any transition produced a result). It is the last response a transition
// supplied, whether the run then succeeded or halted; one returned together with the error that
// halts the run is not recorded. It is ErrFsmNotFound for a run that never existed, or whose history
// has expired: neither can say what the run recorded. Wait says which way the run ended. The bytes are opaque — a client
// decodes them with the same response codec the FSM was registered with.
func (m *Manager) RunResult(ctx context.Context, version ulid.ULID) ([]byte, error) {
	return m.store.RunResult(ctx, version)
}

// startOpaque durably submits a run from an already-serialized request payload and returns its
// version once persisted (persist-then-ack). The client holds only the proto contract, not the
// Go R/W types, so this path never touches the typed request. On a lease-coordinated backend the
// run is persisted unowned and the claim loop executes it — the ingress/execution split; on a
// single-process backend, which has no claim loop, the accepting node runs it directly.
func (m *Manager) startOpaque(ctx context.Context, typeName, action, id string, resource []byte, opts ...StartOptionsFn) (ulid.ULID, error) {
	f, err := m.lookupFSM(typeName, action)
	if err != nil {
		return ulid.ULID{}, err
	}

	if _, ok := m.store.(runClaimer); !ok {
		return f.startFromBytes(ctx, id, resource, opts...)
	}

	// Validate the payload against the request codec so a malformed submission fails here rather
	// than persisting a run every claim pass will choke on.
	if err := f.decodeResource(resource); err != nil {
		return ulid.ULID{}, err
	}

	startOpt, err := f.resolveStart(opts)
	if err != nil {
		return ulid.ULID{}, err
	}

	runVersion := ulid.Make()
	if _, err := m.persistStart(ctx, f, id, runVersion, resource, &startOpt, true); err != nil {
		return ulid.ULID{}, err
	}

	m.nudgeClaim()
	return runVersion, nil
}

// lookupFSM resolves the FSM an opaque Start names. A type disambiguates when the same action is
// registered under more than one; omitting it is allowed only when the action is unique.
func (m *Manager) lookupFSM(typeName, action string) (*fsm, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if typeName != "" {
		f, ok := m.fsms[fsmKey{typeName: typeName, action: action}]
		if !ok {
			return nil, fmt.Errorf("%w: %s/%s", errFSMNotRegistered, typeName, action)
		}
		return f, nil
	}

	var found *fsm
	for key, f := range m.fsms {
		if key.action != action {
			continue
		}
		if found != nil {
			return nil, fmt.Errorf("%w: %q", errAmbiguousAction, action)
		}
		found = f
	}
	if found == nil {
		return nil, fmt.Errorf("%w: action %q", errFSMNotRegistered, action)
	}
	return found, nil
}

// nudgeClaim pulls a claim pass forward on the coordinate loop without waiting for the periodic
// tick or a bus wakeup. Non-blocking and coalescing, matching the pending-event wakeup.
func (m *Manager) nudgeClaim() {
	select {
	case m.claimNudge <- struct{}{}:
	default:
	}
}
