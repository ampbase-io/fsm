# fsm

A persistent finite state machine library. FSMs are registered against a `Manager`, execute a
series of named transitions, and persist their progress so interrupted runs can be resumed after a
restart.

Requires Go 1.27+ (the builder API uses generic methods).

## Usage

```go
m, err := fsm.New(fsm.Config{DBPath: "/var/lib/myapp/fsm"})
if err != nil {
    // ...
}

type CreateReq struct{ Name string }
type CreateResp struct{ ID string }

start, resume, err := m.Register[CreateReq, CreateResp]("create").
    Start("created", func(ctx context.Context, req *fsm.Request[CreateReq, CreateResp]) (*fsm.Response[CreateResp], error) {
        return fsm.NewResponse(&CreateResp{ID: req.Msg.Name}), nil
    }).
    To("verified", func(ctx context.Context, req *fsm.Request[CreateReq, CreateResp]) (*fsm.Response[CreateResp], error) {
        // req.W.Msg holds the previous transition's response.
        return nil, nil
    }).
    End("done").
    Build(ctx)
if err != nil {
    // ...
}

// Resume any runs that were interrupted before completing.
if err := resume(ctx); err != nil {
    // ...
}

version, err := start(ctx, "resource-id", fsm.NewRequest(&CreateReq{Name: "widget"}, &CreateResp{}))
if err != nil {
    // ...
}

// Block until the run completes.
if err := m.Wait(ctx, version); err != nil {
    // ...
}
```

`Wait` returns the run's recorded error, nil on success, or `fsm.ErrFsmNotFound` for a version
the backend does not know.

Request/response types are persisted with a protobuf codec when they implement `proto.Message`,
with a custom codec when they implement `fsm.Codec`, and with JSON otherwise.

## Interceptors

An interceptor wraps a transition's handler: it sees the request before and the response and
error after. `fsm.WithInterceptors` attaches interceptors to one transition, and
`fsm.InterceptAll`, passed to `End`, attaches them to every transition declared with `Start` or
`To`:

```go
Start("reserve", reserve).
To("create_flag", createFlag, fsm.WithInterceptors[Req, Resp](timing)).
End("done", fsm.InterceptAll[Req, Resp](audit)).
```

- **They run once per attempt.** Both kinds run inside the retry, so a retried transition calls
  them again, and a retryable error reaches them before it is retried. An error an interceptor
  returns is retried like the handler's.
- **The response they return is the transition's.** It is recorded, and the next transition finds it in
  `req.W`, whatever the handler answered. If they return none, `req.W` stays as it was.
- **FSM-wide interceptors run outside a transition's own.** In the example, `audit` sees
  `create_flag`'s request before `timing` does.
- **Pass on what you were given.** Call `next` with the request you got and a context derived from the one
  you got: values, a deadline or a cancellation are fine, `context.WithoutCancel` and
  `context.Background()` are not. Make one call at a time, and return only once it has returned. The library does not
  check this, and does not mend it as it does for an initializer. Otherwise the handler may not hear of a
  cancel, a shutdown or a lost lease: it can go on while another node executes the same run, and a queue
  can have more runs executing than its capacity.
- **The finisher runs none of them,** and neither does a `RepeatDone`.

## Repeating a transition

`fsm.RepeatWhile` makes a transition run once per iteration its predicate allows, so a run whose
length depends on its request keeps one fixed definition:

```go
To("stage", stage, fsm.RepeatWhile(func(ctx context.Context, req *fsm.Request[RolloutReq, Verdict]) (fsm.Repeat, error) {
    if req.Run().Iteration < len(req.Msg.Stages) {
        return fsm.RepeatAgain(), nil
    }
    return fsm.RepeatDone(), nil
}))
```

- **The predicate decides before every iteration, including the first.** It sees the index about
  to run in `req.Run().Iteration`; answering `RepeatDone` at zero runs no iteration. The zero
  `fsm.Repeat` is no decision and halts the run as an unrecoverable system error.
- **Only the count is recorded.** Each iteration is its own COMPLETE event carrying
  `iterations_completed`, its index plus one. A
  resumed run re-asks the predicate at the index after the last completed iteration, so the
  answer must follow from the request and the index alone.
- **Its errors are the transition's.** `fsm.Abort` and the unrecoverable errors halt the run in
  the repeated transition; any other error is retried under the transition's backoff, and the
  predicate is asked again before every retry.
- **Each iteration is a transition to everything around it.** It runs under a fresh transition
  version, through the transition's interceptors, with its own span. A `RepeatDone` reaches
  none of those interceptors; it records the transition finished, as a COMPLETE with zero
  iterations completed, so a resumed run does not re-enter it.

## What runs again

Transitions run at least once. A transition is over once its result is recorded, and nothing after it
starts before that: not the next transition, the next iteration, or the finalizers. While storage does
not take the record, the run waits and tries again without running the handler again. So a run that is
resumed, after a crash, a shutdown or a lost lease, executes at most the one transition that was in
progress a second time (in a `RepeatWhile`, that one iteration), and its handler should be safe to
repeat. On the object backend the node that lost the run may still be inside the handler then.

The wait has no limit of its own. On the object backend it ends when the node loses the run, or shuts
down, a request that storage has yet to answer included: a shutdown leaves that a second to land; BoltDB has no lease, so with a disk that keeps refusing writes it lasts until the process shuts
down. The first failure is logged as a warning, and `fsm.transition.record.retries` counts each.

A result that cannot be recorded for what it is, a response larger than storage takes or one its codec
cannot encode, say, ends the run: it
halts in that transition with a `*fsm.UnrecordableError`, its finalizers run, and `Wait` returns the
error on every node. The handler's work is done by then and is not repeated. The refused response is
not recorded, so `RunResult` answers with the one before it, and the signals the handler received are
not consumed: the FINISH lists them as discarded. Finalizers on the node that ran the handler still see
the refused response in `req.W`; if the run is resumed before it finishes, they see the recorded one. If
the run was canceled meanwhile, its outcome is the cancel.

If storage refuses the record of that failure too, the run is given up without an outcome, and whoever
resumes it runs the handler again into the same refusal. A cancel ends that if storage takes the run's
FINISH. Otherwise it needs an operator, to
have storage take the record.

A BoltDB file that takes no more writes at all, closed, read-only or no longer mapped, can record neither
result nor error. The run then stops without an outcome, `Cancel` returns an error and `Wait` goes on
waiting, until the process restarts and resumes it.

## Cancellation

A transition's context ends for one of three reasons, and `context.Cause(ctx)` names which:

| Cause | Meaning | What the handler should do |
|---|---|---|
| `*fsm.CancelError` | `Manager.Cancel` was called; `Reason` carries its cause. | Stop. The run halts, skips its remaining transitions, and runs its finalizers. |
| `fsm.ErrShutdown` | This `Manager` is shutting down. | Return promptly and record nothing; the run resumes on the next start or claim. |
| `fsm.ErrLeaseLost` | This node no longer owns the run (object storage backend only). | Return promptly and record nothing; another node may already be running it. A node that storage has not answered for nine tenths of `LeaseTimeout` stops all of its runs this way. |

```go
<-ctx.Done()
if cancel, ok := errors.AsType[*fsm.CancelError](context.Cause(ctx)); ok {
    // An operator stopped the run: cancel.Reason says why.
}
return nil, ctx.Err()
```

A handler that returned success before the cancel reached it has finished: its result is recorded
first, however long storage takes to answer, and then the run halts and its finalizers run. A handler that
returns success although the cancel reached it is treated the same.

**The last transition is different: if its handler returns success, any cancel is too late**, and the run
finishes with its own outcome, also when the cancel arrived while the handler was executing. A handler
that is to be stopped by a cancel must return an error when its context ends. A repeated last transition
is over when its predicate returns `RepeatDone`; until then a cancel still ends the run between iterations.

**`Cancel` returning nil means the request is taken, not that the run will end canceled.** A cancel
takes effect when it reaches the run. On BoltDB that is at once. On the object backend it is at once in
the process that runs it, and from any other node at the owner's next heartbeat, or sooner with an
`EventBus`. A run that finishes before then finishes with its own outcome, and one that has completed its
last transition is past canceling, whether it goes on or is resumed after a crash. A cancel recorded
while the run waits (for a slot, a delay, another run or a node to claim it), or before a node resumes it or
takes it over, is applied there before another transition runs. A run started with nothing to wait for begins
at once: a cancel that another node records before `Start` has returned reaches the running handler, as one
recorded just after does. After an error the cancel may not have been taken: call `Cancel` again. Read the
outcome from `Wait`.

**A run has one cancel, the first.** The outcome carries its cause on every node, whatever later calls give.
On the object backend a later `Cancel` has to read that cause. While storage does not answer the read, it is
tried again until the call's context ends, so give it a deadline. The error then says that the run was
canceled before; that cancel stands.

Those three are every cause the library sets. A later version may add one — always an exported
value, never an anonymous error — so treat a cause you do not recognize as a reason to stop, not
as an operator's intent. A context an initializer returned can also end for reasons of its own, and ends for
these whether or not it derives from the one the initializer was given.

A run's outcome is typed on every node. `Wait` returns the same `*fsm.CancelError`,
`*fsm.AbortError`, `*fsm.UnrecoverableError` or `*fsm.UnrecordableError` whether the run finished in this process, on
another node, or before its record was archived, so `errors.AsType[*fsm.CancelError](err)` is
the way to ask "was that a cancel?" — never the message text. An outcome arrives wrapped, so match it
with `errors.Is` or `errors.As`, not `==`; an error of your own can be matched only in the process that
ran the run, since its message is all that is recorded. The FINISH event `History`
returns carries the same classification as `halt_kind`, with `error_state` naming the
transition the run halted in.

A run that has not started anywhere — waiting on a queue with no free slot, or on a delay — is
settled by `Cancel` where it stands: its cause is recorded, its resource is freed, and its waiters
get the same `*fsm.CancelError` an admitted run's would, so `Wait` and `History` cannot tell the two
apart. It never executes a transition, and its finalizers do not run: nothing has happened that
needs finalizing. A cancel that races the run starting resolves to exactly one of the two — the run
either starts and is canceled through its context, or is settled and never starts.

Only a run that has never started is settled this way. One that has — taken over from a node that
lost its lease, or resumed after a restart and waiting for a slot again — keeps the cancel until it
is executed, and then runs its finalizers and no transition. After a restart BoltDB does not know a run
until `Resume` has found it, and `Cancel` reports `ErrFsmNotFound` until then. BoltDB knows a run has started only from
what it recorded, so a run that crashed partway through its first transition, before recording
anything, resumes as never started, and a cancel before it runs again settles it. One that was canceled
before that crash is known to have started, and keeps that cancel.

Finalizers run on a context that an operator's cancel does not end, so they can do the work the
cancel calls for — start a compensating run and wait on it, say. It carries the values
initializers put on the transitions' context but none of their cancellation, and no deadline:
the run's lease is held until its finalizers return, so that wait may take minutes. The context
still ends on `ErrShutdown` and `ErrLeaseLost`, and a finalizer runs again if the run is resumed
before it finished.

## Signals

A signal is a named, typed message sent to a running run, read by whichever transition asks for
that name. Declare each signal once, accept it on the FSM, send it from any node, and receive it
in a transition:

```go
var Advance = fsm.NewSignal[Command]("advance")

End("done", fsm.WithSignals[Req, Resp](Advance))

id, err := Advance.Send(ctx, m, version, &Command{Reason: "looks good"})

// in a transition
select {
case adv := <-Advance.Receive(req): // adv.ID, adv.SentAt, adv.Msg (*Command)
case <-ctx.Done():
}
```

- **Delivered at least once.** A signal is consumed when the transition that received it records
  its COMPLETE. A retry, a restart or a takeover before then receives it again with the same ID,
  so a handler that must act once dedupes on the ID.
- **Only a receive consumes.** A transition that never reads a name consumes none of its signals
  by completing; they wait for a transition that reads them, and are discarded when the run
  finishes. The FINISH event, as `History` returns it, lists their IDs (`discarded_signals`),
  best effort, so a consumer can record the drop.
- **Ordered by ID, best effort.** Signals accepted close together on different nodes can arrive
  out of ID order, so dedupe on the set of applied IDs, never on the highest one.
- **Refused at the door.** A finished or unknown run refuses with `ErrFsmNotFound`. A name the
  FSM did not accept, or a payload that does not decode, refuses with an error (`InvalidArgument`
  over the `Signal` RPC). The sending `Manager` must have the run's FSM registered to check them.
  A signal never ends a run; that is what `Cancel` is for.

`Send` takes a `SignalSender`, which the `Manager` is through its `SendSignal`, so a handler that
sends can be tested with a fake. A transition body that receives can be tested with `MockSignals`:

```go
req := fsm.MockRequest(fsm.NewRequest(&Req{}, &Resp{}), logger, fsm.Run{})
sigs := fsm.MockSignals(req, Advance)
defer sigs.Close()
sigs.Deliver(Advance, &Command{Reason: "looks good"})
resp, err := observe(ctx, req)
consumed := sigs.Received() // what the transition's COMPLETE would consume
```

On the object storage backend a signal sent on one node reaches the run's owner within one
heartbeat, sooner with an event bus. [docs/rfc-addendum-signals.md](docs/rfc-addendum-signals.md)
has the design.

## Serving the control API

A process that does not embed a `Manager` starts, waits on, cancels and signals runs through the
Connect-RPC service in `gen/fsm/v1/fsmv1connect`. The manager serves it on its admin unix socket
(`Config.AdminSocketPath`). To serve it on a listener of your own, mount `ServiceHandler`:

```go
path, handler := m.ServiceHandler(connect.WithInterceptors(auth))
mux := http.NewServeMux()
mux.Handle(path, handler)
```

- **fsm does no authentication.** Whoever reaches the handler can start, cancel and signal runs,
  so guard a network listener, with an interceptor or in front of it.
- **`Wait` holds its request open until the run finishes.** Give the server write and idle
  timeouts long enough for your longest run, or have clients retry `Wait`.
- **An operator's `Settle` is not in it.** It is `FSMOperatorService`, which only the admin unix socket serves. See
  *Settling a run that a cancel does not reach*.

## Storage backends

State is persisted through a `Store` interface with two implementations, selected by `Config`
(exactly one must be set):

- **BoltDB** (`DBPath`): local on-disk persistence, the default choice for single-node
  deployments.
- **Object storage** (`ObjectStorage`): S3-compatible persistence (e.g.
  [Tigris](https://www.tigrisdata.com)) with no local disk dependency, using conditional writes
  for coordination. See `docs/rfc-object-storage-backend.md` for the design; cluster
  coordination (leases, distributed cancel, brokered queues) arrives in later phases.

```go
m, err := fsm.New(fsm.Config{
    ObjectStorage: &fsm.ObjectStorageConfig{
        Bucket:   "my-fsm-state",
        Endpoint: "https://fly.storage.tigris.dev",
        Region:   "auto",
    },
})
```

A consumer that already operates an S3 client — with its own credentials, retryer, timeouts or
middleware — passes it as `ObjectStorageConfig.Client` and the library uses it as is; `Endpoint`
and `Region` are then the client's. The client must address the bucket path-style.

Use a bucket without versioning, which on Tigris means one created without snapshots or Object Lock:
a versioned bucket keeps the old bytes at every overwrite and delete, so its storage never shrinks.
A cluster that spans regions also needs a Multi-region or Single-region bucket. `cmd/storageprobe`
checks both.

**Moving from v0.1.x.** v0.2.0 stores format 2, and nothing converts a v0.1.x prefix to it. The move is
a drain: stop new starts on the v0.1.x fleet, let its runs finish, confirm with
`fsmmigrate inventory -drained` that none is left, stop the fleet, and start v0.2.0 on a new, empty
prefix that no v0.1.x process can write to. The old prefix is kept, read-only, for its history. The
steps and what is given up are in [docs/notes/row-11-migration.md](docs/notes/row-11-migration.md).
A service can ask for itself, with its own S3 client, what is left under the old prefix: `format1.Left`.

`New` reads the prefix's format record before it starts, and gives an empty prefix one. It returns
an error matching `fsm.ErrStorageFormat` for a prefix on another storage format, one being
converted, and one that holds objects and no record; trying again finds the same. Any other error
from the check means storage failed, did not answer or gave an answer that cannot be used, and may
pass. The record is the object `format` under the prefix, written once: no S3 lifecycle rule may
expire it. v0.1.x does not read the record, and neither does v0.2.0-alpha.0, so nothing stops
either running on a newer version's prefix: never let one share it.

Each `Manager` registers its `Config.NodeID` under the prefix and renews that one record for all of
its runs; peers take them once the record has expired and they have fenced it, or at once after a
clean `Shutdown`. **No two live processes may share a `NodeID`** — leave it empty for one of the
process's own. If two do, the later to start takes the id over: the earlier stops its runs, and
from then on refuses starts with `fsm.ErrNodeSuperseded` until it is restarted under another id. A
`Start` returns `fsm.ErrNodeUnregistered` in the moments a node declared dead takes to register
again; it is safe to retry. Both refuse every start alike, queued ones and those over the RPC
included, before anything is written. The RPC answers them, and a start on a `Manager` that has shut
down, with `unavailable`, and another worker can take the same request. A cancel or a signal is
refused alike on a `Manager` that has shut down or lost its id. The records are the objects
under `nodes/` and `nodes-epoch`, and no S3 lifecycle rule may expire them: with `nodes-epoch` gone,
a node whose own record is not there does not start. `fsm.object_storage.violations` counts objects
no version of the library writes, which it leaves alone for an operator. A run whose manifest is
one is stopped with `fsm.ErrLeaseLost` by the node executing it, and no
node takes it until the object is repaired: until then it stays active, waits on it do not end, a
cancel is not applied, and a run that holds its id goes on holding it. An operator can settle such a run (*Settling a
run that a cancel does not reach*).

An id's finished runs, and a parent's finished children, are listed from the objects under
`runs-by-resource/` and `runs-by-parent/`. The library never deletes them, and no S3 lifecycle rule
may expire them. The same goes for `runs/`, where an archived run leaves a compact record of how it
ended and an aborted start a record that it was, and for `archive-due/` and `events/`, which the archive pass empties itself: at least one node
must run it (`ArchiveDisabled` unset). A rule on `history/` must keep objects for longer than
`ArchiveRetention`.

`Start` refuses a run any of whose keys would exceed S3's 1,024 bytes, over its
whole life and with the configured prefix counted, with `fsm.ErrIDTooLong`; trying again with the
same id is refused again.

A process that stops in the middle of a `Start` can leave its resource locked by a run that was never
made. Once such a start is two lease timeouts old, the next claim pass, or the next `Start` of that
resource, aborts it: it records under `runs/` that the version has no run and never will, and frees
the resource. If the first `Start` was only slow and goes on, it returns `fsm.ErrStartAborted`. A
`Start` whose storage failed aborts its own version in the same way, and frees the resource at once.
`Wait` returns the same error for that version, no query lists it, and `Cancel`, `SendSignal`,
`History` and `RunResult` answer `fsm.ErrFsmNotFound`.

On the object backend a `Start` that fails says whether it is safe to start again:

| `Start` returns | Over the RPC | The run | Start again? |
|---|---|---|---|
| no error | the version | exists, even if another node has taken it over since | |
| `fsm.ErrStartAborted` | `aborted` | does not exist and never will | yes |
| `*fsm.AlreadyRunningError` | `already_exists`, with the version | another run has the id | once that one has finished |
| `*fsm.StartUnknownError` | `unknown`, with the version | may exist: storage did not say | not before `Wait` on the version answers: `fsm.ErrStartAborted` means there is no run |
| any other error | | does not exist and never will | yes, when the cause is one that passes. If it says the resource may stay locked, a `Start` can meet `AlreadyRunningError` for this run until two lease timeouts have gone by |

An RPC client that joins the run an `already_exists` names can find that its `Start` never made it. `Wait`
then answers `not_found` while there is no run yet, and `aborted` once there never will be one. Start again
on either: a start that may still commit refuses the new one with `already_exists`. After `unknown`, only
`aborted` says so.

Storage that does not answer holds a `Start` for one lease timeout at most while it writes, and then
for about 30 seconds while it settles what became of the writes.

A run whose persisted request no longer decodes with the registered definition cannot be
resumed. The node that fails it releases the run and leaves it for ten lease timeouts (five
minutes at the default) before trying again, while peers try on their own schedules; a restart
with a fixed definition retries at once.

### Event bus on a shared NATS hub

The library names its subjects `fsm.run.*`. On a hub whose grants are subject-scoped, give the
NATS adapter the tenant's prefix and every subject travels under it — `org.acme.fsm.run.pending`
— in both directions, so one tenant's managers never hear another's signals:

```go
bus := natsbus.New(nc, logger, natsbus.WithSubjectPrefix("org.acme"))
```

## Parent and child runs

`fsm.WithParent(version)` records a run as a child of another, so `Children` and
`ActiveChildren` list it. That is all it does:

- **Lifetimes are independent.** Canceling or finishing the parent does not reach the child. A
  parent that must not finish over a live child cancels it and waits for it.
- **Ids are not scoped to the parent.** A run's lock is its type, id and action. Two parents that
  start a child under one id contend for the same resource, and the second gets an
  `AlreadyRunningError` naming the first parent's run. A parent that adopts the run that error
  names should put its own run version in its children's ids.
- **"Start this child unless I already did" needs more than that error.** Transitions and
  finalizers run at least once, so a parent re-enters the code that starts its children.
  `AlreadyRunningError` covers only a child still running: a finished child's id can be started
  again, and a plain queued start stacks. Check `Runs(id)` before starting, without a limit:
  `WithNewest(n)` can leave out the run you are looking for.

## Queues and exclusivity

`Config.Queues` gives a queue a cluster-wide capacity, and `fsm.WithQueue(name)` starts a run
under it: the run is persisted immediately and the claim loop admits it when the queue has room.

**Capacity limits how many runs are admitted at once, and that limit is exact. A queue is not a
mutex.** What it says of handlers executing depends on the backend.

On the object storage backend an admitted run's place is its node's to give back, and goes to another run
without that only once the node is dead and `DrainTimeout` has passed, or once a process under the same
`NodeID` has started. No more handlers than the capacity execute at once as long as each returns within
`DrainTimeout` of its context ending, under the conditions given below for the clocks and `NodeID`. A run can execute
beside the one admitted in its place when its handler takes longer than that, or its process was paused.

So use a queue to limit load, not to protect data, and return on `ctx.Done()`. For one run at a time
on a resource, use `WithExclusiveQueue` (below). That does not stop a replaced node's handler either,
so pass `req.FencingToken()` to whatever the handler writes to and have it refuse a token with a lower
`LeaseEpoch` for the same run. The token orders the executors of one run, not two different runs.

On BoltDB, which one process owns, a run keeps its place until its handlers have returned, so capacity
does limit how many execute.

- **A delay or a run-after skips the queue,** on both backends. A run started with `WithQueue` and
  also `WithDelayedStart` or `WithRunAfter` executes when its time comes or that run finishes, without
  waiting for the queue's capacity or counting against it.
- **On object storage the stored capacity is the one that counts.** `Config.Queues` sets it when the
  queue is first used. Changing the setting later does not change it.
- **A queue missing from `Config.Queues`** limits nothing on BoltDB, which logs a warning. On object
  storage its runs wait until a node that has it configured has first used it.

A run started with no queue holds its resource — its type, id and action — so a second start
while it is live gets an `*AlreadyRunningError` naming it. Queued runs stack behind one another
instead, so several runs of one id can be live at once.

`fsm.WithExclusiveQueue(name)` is both: the run waits for the queue's capacity and holds its
resource for its whole life.

```go
version, err := start(ctx, orgID, req, fsm.WithExclusiveQueue("tofu"))
```

- **Held from Start, not from admission.** A run still waiting for capacity already refuses a
  second start of its id.
- **Refused the same way as an unqueued run.** A second start that also takes the resource's lock
  — an unqueued start, or another exclusive one — gets an `*AlreadyRunningError` naming the live
  run, and over the RPC an `AlreadyExists` carrying its version.
- **Every start of the resource must use it,** or declare it on the FSM instead (below). A plain
  `WithQueue` start of the same id stacks beside an exclusive run, because its lock is keyed by
  run version, so a call site left on `WithQueue` silently runs a second time.
- **A run that is never admitted holds the resource** until the queue has capacity — or until
  `Cancel` settles it, which frees the id at once without the run ever executing.
- **Released when the run finishes,** so the id is free again.
- **Other ids are unaffected.** Exclusivity is per resource; the queue's capacity still governs
  how many run at once across the fleet.
- **The last option wins.** `WithQueue` after `WithExclusiveQueue` leaves the run queued and not
  exclusive, as passing the plain option alone would. An empty queue name starts the run on the
  default runner, where it holds its resource as any unqueued run does.

**A queued run has to return when it is stopped.** A shutdown and a lost lease end its context, and one
that has not returned `Config.DrainTimeout` later (10 seconds by default) is reported: an Error line, once,
with the run, its queue and what stopped it; `fsm.run.overruns`, which counts such runs; and
`fsm.run.overrunning`, how many of them have still not returned. Alert on the last. The report changes
nothing: the run is not ended, and neither is the process. An operator's cancel does not start the clock, since finalizers go on after one. A process that
exits before `DrainTimeout` is over reports nothing, so give `Shutdown` more than that to see it. `Shutdown`
returns once every handler has, or its timeout is over; a run still waiting for its queue, its delay or another run is left for the next start. A run
with no queue, or whose delay or run-after lets it skip its queue, is not reported, and nor is one whose
finalizers have returned. The write that records a finished transition ends with the run's context, a
second later on a shutdown, so storage that does not answer makes such a run late only under a shorter
`DrainTimeout` than that. One held in the write that records a failed attempt is reported.

**On the object storage backend, no more than the queue's capacity of handlers execute at once as long as
each returns within `DrainTimeout` of its context ending**, and nodes' clocks agree to within a tenth of
`LeaseTimeout`. A paused or suspended process can still exceed it, and so can two live processes under one
`NodeID`, a `Manager` opened again under its id while a handler of the last one is still running included.

- A crashed node's slots are given to others `DrainTimeout` after its lease has expired, or as soon as a
  process under the same `NodeID` starts.
- The runs that were in those slots wait as long before another node takes them, even when the queue has
  room. So allow the takeover of a queued run `LeaseTimeout`, the crashed node's `DrainTimeout` and a claim
  pass, which begins at most a quarter over `ClaimInterval` after the last one: about a minute at the
  defaults (30, 10 and 15 seconds), and longer when the queue is full. A run with no queue does not wait
  for `DrainTimeout`.
- A handler that lost its lease and never returns keeps its slot for as long as its node runs. Only
  `fsm.run.overrunning` shows it, and restarting the process frees it.
- A node that lost its registration takes no new work until its stopped queued runs have returned, or their
  `DrainTimeout` is over.

To hold the resource however a run is started, declare it on the FSM instead of at each call site:

```go
End("done", fsm.RunsExclusively[Req, Resp]("tofu"))
```

- **Every start path honours it,** including the `Start` RPC, whatever options the caller sends.
- **A start that says nothing about queueing adopts it.** One passing the matching
  `WithExclusiveQueue` is accepted too, so existing call sites keep working.
- **A contradicting start is refused,** not silently overridden: a plain `WithQueue`, a different
  queue, or `WithQueue("")`. Over the RPC that is `InvalidArgument`.
- **`Build` fails unless the queue is configured** in `Config.Queues`. On the object backend no
  node would admit a run on an unknown queue, and its lock, taken at Start, would hold the id
  until the queue was configured.
- **Runs started earlier keep the options they were started with.** A plain queued run still
  waiting for admission when its definition becomes exclusive is admitted as it was started:
  stacking, with no resource lock.

## Observability

### Logging

The library logs through `log/slog`. Pass a `*slog.Logger` as `Config.Logger`; the default is
`slog.Default()`. Handlers get a logger through `req.Log()`, carrying the run's attributes. Every
log call that has a context passes it to the handler, so a handler that reads trace context —
an OpenTelemetry slog bridge, say — attaches each line to the run's span.

```go
m, err := fsm.New(fsm.Config{
    DBPath: "/var/lib/myapp/fsm",
    Logger: slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo})),
})
```

Levels: a run's start and stop, a claim, and shutdown are Info; each transition, each wait, and
each queued dispatch are Debug; a retry is Warn; a halt or a storage failure is Error.

A run's identity is one `fsm` group, keyed like its span and metric attributes so the three
signals share a vocabulary: `fsm.action`, `fsm.type`, `fsm.alias`, `fsm.id`, `fsm.version`, and
on a transition's lines `fsm.state` and `fsm.transition_version`, and `fsm.iteration` in a
repeated one. The JSON handler nests them
under `"fsm"`; the text handler dots them. Outside the group: `sys` (`fsm` or `fsm-store`),
`retry_count` on a retry's lines, and per-line keys such as `error`, `queue` and `key`.

### Metrics

Metrics are OpenTelemetry instruments. Pass a `metric.MeterProvider` as `Config.MeterProvider`;
the default is the OTel global provider, which records nothing until an SDK is installed. Traces
come from the global tracer provider.

| Instrument | Kind | Attributes |
|---|---|---|
| `fsm.run.completed` | counter | `fsm.action`, `fsm.resource`, `fsm.status` (`ok`, `canceled`, `abort`, `unrecoverable`, `unrecordable`, `fsm_handoff_error`, `error`), `fsm.error.kind` |
| `fsm.run.duration` (s) | histogram | same |
| `fsm.transition.completed` | counter | `fsm.action`, `fsm.state`, `fsm.resource`, `fsm.status` |
| `fsm.transition.duration` (s) | histogram | same |
| `fsm.run.overruns` | counter | `fsm.action`, `fsm.queue` |
| `fsm.run.overrunning` | up-down counter | `fsm.action`, `fsm.queue` |
| `fsm.transition.record.retries` | counter | `fsm.action`, `fsm.state`, `fsm.resource` |
| `fsm.object_storage.operation.duration` (s) | histogram | `fsm.storage.op`, `fsm.storage.outcome` |
| `fsm.object_storage.cas.retries` | counter | `fsm.cas.kind` |
| `fsm.object_storage.violations` | counter | `fsm.violation` (`ownership`, `lock`, `resource_entry`, `key`, `run_record`, `node_liveness`, `epoch_counter`) |
| `fsm.lease.renewals` | counter | `fsm.lease.result` (`extended`, `lost`: the node's registration; `claimed`, `claim_lost`: a run) |
| `fsm.queue.depth` | gauge | `fsm.queue` |
| `fsm.queue.commits` | counter | `fsm.queue` |
| `fsm.archive.markers` | counter | `fsm.archive.result` (`compacted`, `aborted`, `redundant`, `live`, `contended`, `missing`, `unknown`, `failed`) |
| `fsm.archive.oldest_due` (s) | gauge | |
| `fsm.archive.reconstructed` | counter | |
| `fsm.run.cleanup.failures` | counter | `fsm.cleanup.step` (`lock`, `cancel_sentinel`, `history`, `completion_entry`, `child_link`, `queue_slot`) |

A run is recorded once, when its finisher returns, by the node that finishes it. Its duration
runs from submission through its finalizers, whether it succeeded or halted. A run resumed after a
crash is counted by the node that resumes it, not the one that stopped.

On the object backend a run is finished once its manifest says so. What follows — deleting its
lock and cancel sentinel, writing its history record, freeing its queue slot — cannot fail the
run: a step that fails is logged, counted in `fsm.run.cleanup.failures`, and repaired later by the
same passes that repair a crash at that point.

The object backend's archive pass counts every marker of a finished run or an aborted start that is
past `ArchiveRetention` by what it made of it. `compacted` is a run archived; `aborted` a start whose
leftovers were deleted; `redundant` a marker that was no longer needed. The rest stay and are visited again: `live` and `contended` settle by
themselves, and `missing`, `unknown` and `failed` are logged as errors. `fsm.archive.oldest_due` is how long the
oldest marker has been due; one that keeps growing means the pass is behind, or cannot process it. A pass
that ends before it reaches the oldest marker leaves the gauge as it was.

A finished run that lost both its history record and its FINISH event answers `History` with
`fsm.ErrHistoryUnavailable` (`FailedPrecondition` over the RPC); `Wait` and `RunResult` still answer.
Once the run is past `ArchiveRetention` the pass rebuilds the record from the manifest, gives it
the origin `HISTORY_ORIGIN_MANIFEST`, and counts it in `fsm.archive.reconstructed`. How the run ended, and its response,
are exact in it; the list of signals the run left unread is lost. Nothing in the library loses an
event early, so a count here points at a lifecycle rule or a delete from outside.

`fsm.object_storage.violations` counts objects that break the storage protocol, each time one is
met, and any count above zero needs an operator. `lock` is a resource lock that does not lead to its
own run: its key or body does not parse, or the run's manifest does not decode or records another
type, id, action, version, parent or queueing than the lock does. The library writes no such lock. The claim pass logs it at Error,
leaves it and claims the other runs; a `Start` on that resource, and a query that reads the lock,
fail with an error until it is corrected. `ownership` is a manifest whose owner is invalid, or that
the node running its run, or the archive pass, finds unusable, or that the archive pass finds to be of
another storage generation. `node_liveness` and `epoch_counter` are a record under
`nodes/` and `nodes-epoch`.
`resource_entry` is a finished run's entry under its resource whose key does not parse, or that
names a run another entry already names. A query that reads it logs it at Error, leaves it and
fails: `Runs` of that id, with or without a limit, and `WaitByID`.
`key` is a cancel sentinel, a signal marker, or a child's link or completion entry whose key is not one
the library writes, such as a version in lower case. It is logged at Error and left. A sentinel or a
signal is passed over; `Children` and `ActiveChildren` of that parent fail.
`run_record` is a finished run whose own records contradict each other, such as a history record that is
not of the FINISH its manifest names. Each archive pass that visits the run counts it and logs it at
Error once, and keeps the run and its marker, so `fsm.archive.oldest_due` goes on growing.

**Settling a run that a cancel does not reach.** On object storage no node takes a run whose manifest names an invalid
owner, or one that has begun and lost its lock, and nobody can resume one whose FSM is registered nowhere. A cancel
of it is recorded and never applied. `Manager.Settle`, or `Settle` on the admin unix socket, ends such a run where it
stands.

**`Settle` runs none of the run's finalizers, and an earlier owner may have run some or all of them.** They run before
the run's end is recorded, so an owner that died in between left nothing that says so. Before cleaning up by hand, look
at what is there: what the run had already released, or a compensation it had already started, is not to be done again,
and a resource may be another's by now. Begin with what the state in the answer does.

1. Cancel the run. Its cause becomes the run's outcome, unless the run had halted already: then that halt stands.
2. Wait two claim intervals, and longer if the run may be waiting for a slot of its queue. A run that a node can take
   ends by itself, with its finalizers.
3. Settle it, naming its version, type, id and action. The reason goes to the worker's log.

```
curl --unix-socket /var/lib/myapp/fsm.sock http://fsm/fsm.v1.FSMOperatorService/Settle \
  -H 'Content-Type: application/json' -d '{"version": "01…", "typeName": "orderReq", "id": "order-1", "action": "deploy",
    "reason": "…", "confirmation": "SETTLE_CONFIRMATION_FINALIZERS_WILL_NOT_RUN"}'
```

A run that is refused is left as it was, and the answer says why. If a live node owns it, and its handler ignores the
cancel, stop that node. If its lock contradicts its manifest, see below. A run that has finished is not found. After an
internal error ask again: the run may have been ended. `History` of a settled run ends in the state `settled`.

**Clearing a contradictory `lock`.** The Error line gives the lock's key and what disagrees; the lock's
body and `runs/<version>` are protobuf (`fsmv1.ResourceLock`, `fsmv1.RunManifest`). Copy both before
changing anything: the lock may be the only record of what the manifest lost.

First make sure whose lock it is. Its key is `locks/<type>/<id>/<action>`, with the version after it for a
queued run that is not exclusive. If the type, id or action differ from those in the manifest of the run
the body names, or the body does not parse, the lock may be that of another run, still live, on the key's
own resource. Then read the manifest of every version under `events/<id>/<action>/`, and leave the lock
if any of them is not finished. A version whose record is `ABORTED` never was a run. What follows is for a lock whose key and body name one run.

- *The run is finished* (`status` is `COMPLETE` or `ARCHIVED`), and the lock was left by a finisher that
  crashed. Its resource is blocked until the lock goes. If `history/<date>/<version>` exists, delete the
  lock, on the ETag you read: the resource is free, and the archive pass still holds the manifest to the
  history. If there is no history, deleting the lock lets the pass archive the run as its manifest has it,
  for good, so do that only if the manifest is right or the loss is acceptable.
- *The run is not finished.* No node will run it or cancel it. Leave the lock: without it another run can
  start on the resource beside this one. The library has no tool that repairs a manifest.

**Clearing a `run_record` over a cancel event.** A run that lost both its history and its FINISH event is
rebuilt only if every CANCEL event left under `events/<id>/<action>/<version>/` records the outcome its
manifest does. One that does not may be a stray of a node that lost the run as it halted, or the truth
that the manifest lost, and nothing in the bucket tells which: look at the application's own logs or at
what the run did. If the manifest is right, copy the disagreeing event and delete it, and the next pass
archives the run. If the event is right, leave the run: `Wait` and `RunResult` answer from a wrong
manifest, and archiving it would make that permanent. A run left so costs a few requests a pass.

A transition can run for hours, so the duration histograms carry explicit bucket advice up to
4 h for an SDK with no View. The recommended configuration is a base-2 exponential histogram,
which fits any range at a fixed cost; the library's own tests run under this View:

```go
provider := sdkmetric.NewMeterProvider(
    sdkmetric.WithReader(exporter),
    sdkmetric.WithView(sdkmetric.NewView(
        sdkmetric.Instrument{Name: "fsm.*.duration"},
        sdkmetric.Stream{Aggregation: sdkmetric.AggregationBase2ExponentialHistogram{MaxSize: 160, MaxScale: 20}},
    )),
)
m, err := fsm.New(fsm.Config{DBPath: "/var/lib/myapp/fsm", MeterProvider: provider})
```

## Testing

The `fsmtest` package runs a scenario against both backends without external services: a temp
BoltDB and an in-memory S3. Managers from one `Backend` share storage, so a restart is a stopped
manager followed by a new one over the same state:

```go
func TestDeployResumes(t *testing.T) {
    fsmtest.RunBackends(t, func(t *testing.T, b *fsmtest.Backend) {
        m1, stop1 := b.NewManager(nil)
        // register, start a run, let it block in its first transition ...
        stop1()
        m2, _ := b.NewManager(nil)
        // register again, Resume, Wait ...
    })
}
```

A takeover needs the object backend, a lease the owner cannot defend, and optionally a bus so
the peer claims on the event rather than the next scan:

```go
b := fsmtest.NewObjectBackend(t,
    fsmtest.WithBus(fake.NewBus()),
    fsmtest.WithObjectConfig(fsmtest.AsymmetricTimings(400*time.Millisecond)),
)
```

The fakes live in `fsmtest/fake` and do not import `fsm`: a test that builds its own `Config`
takes `fake.NewS3(t).Client()` for `ObjectStorageConfig.Client` and `fake.NewBus()` for
`EventBus`. The S3 fake injects faults — `Conflicts`, `LostPuts`, `ErroredPuts`, `SetPrePut`,
`SetFailDelete` — and counts `Puts()` and reads, for tests of the conditional-write paths.

`fake.NewS3` answers every request `New` makes as the library needs. Some other S3 test servers leave
`KeyCount` out of an empty `ListObjectsV2` answer, and `New` then fails with `unusable answer: it does not
say both how many keys it holds and whether there are more`. The refusal is deliberate: `New` initializes a
prefix only on proof that it is empty, and the SDK reads any 200, an empty body included, as a page with no
keys. Such a server has to send both `KeyCount` (`0` when there are none) and `IsTruncated`.
