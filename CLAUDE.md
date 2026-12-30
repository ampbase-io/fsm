# fsm

A library for durable, resumable finite-state-machine workflows. Two storage backends sit
behind one `Store` interface: **BoltDB** (embedded, single-process) and **object storage**
(S3-compatible, multi-node). fsm is being evolved into a distributed orchestrator; the object
backend's distributed-execution design is the active work.

## Design docs (authoritative — read before changing the object backend, leases, or the bus)
- `docs/rfc-object-storage-backend.md` — the object backend: manifests, `locks/`,
  `events/`, leases. `docs/rfc-object-storage-commit-and-discovery-reference.md` supersedes it where
  the two differ: `runs-by-resource/` and `runs-by-parent/` replace its `index/`.
- `docs/rfc-object-storage-addendum-distributed-execution.md` — RPC ingress, the EventBus, and
  subject-addressed cancel.
- `docs/rfc-addendum-signals.md` — signals: typed handles, at-least-once delivery consumed at
  COMPLETE, the `signals/` markers, and the sender-never-writes-the-manifest rule.
- `docs/spec/` — the TLA+ model of START, claims, fencing, FINISH and the archive pass on the object
  backend, of queue admission (`queue.tla`), of a run's progress (`resume.tla`) and of its row on BoltDB
  (`boltrow.tla`), checked by `docs/spec/check.sh` (needs Java). Each action names the function it is of: compare a
  change to one of those with it. A raised `storageGeneration` fails `TestSpecIsOfThisGeneration` until the model has
  been looked at and says the same.
  A pull request that changes a file in `docs/spec/watched.txt` moves the README's "Last compared with" commit,
  or says `Model: unaffected — <why>` in its description, in a paragraph of its own; the `fresh` check
  (docs/spec/fresh) fails otherwise. It is a gate: whatever it cannot tell is a failure, so a new way for it to pass
  needs a test that nothing passes that way unchecked.

## Hard constraints
- **Object storage is the only required dependency.** No broker/queue/DB in `go.mod`. The
  `EventBus` is an injected interface with a no-op default — never import a pub/sub client. RPC
  uses `connectrpc.com/connect` (already a dep).
- **Worker-owns-all topology.** Only worker processes embed the `Manager` and hold bucket
  credentials; the request tier is a thin Connect client. Submission durability lives in the
  ingress — the RPC `Start` persists then acks, synchronously.
- **Manifests are keyed by run version alone** (`runs/<run_version>`). Id/tuple lookups go
  through `locks/` (active) and `runs-by-resource/` (finished). Don't re-key. Whether a run's key carries its
  version is `Run.stacks()` (fsm.go) — queued and not exclusive — and both backends' key builders
  ask it: `objectStore.lockKey` and bolt's `activeKey`. Don't re-derive that rule at a call site.
  A start's queueing is resolved once, in `fsm.resolveStart`, against the FSM's `RunsExclusively`
  declaration; both start paths (`Manager.start`, `startOpaque`) call it, so no ingress can
  bypass it. Resume never consults the declaration — a run keeps the options it was started with.
- **A run is owned through its node's registration, never through a lease of its own**
  (docs/rfc-addendum-node-liveness.md; objstore_node.go). `nodes/<id>` holds the one expiry, and a
  manifest names `(owner_node, owner_epoch)`: both set or both zero. A node is dead only once its
  record is fenced at that epoch or carries a later one, and an expired record is not a death until
  the claimant's own fencing write lands. A missing, unusable or earlier record, and any ownership
  the validity table (`invalidOwnership`, `claimable`) does not name, is a violation: reported,
  counted, claimed by nobody, never written over — its own node included: every write to an
  unfinished manifest asks `checkOwnership`, and a holder that meets one loses the lease and gives
  back its queue slot (`endFenced`), since no node will take the run. An operator's settle alone writes over one, to end
  the run (objstore_settle.go). A manifest that does not name
  its run is unusable to every reader (`getManifest`), and the claim pass counts it (`resolveLock`):
  an owner's write reads it again a few times (`casOwned`) before it gives the run up.
  Epochs come from `nodes-epoch` alone, whose write must be acknowledged. Neither may be deleted or
  expired.
- **The object-storage event log is the source of truth.** The bus is an accelerator: publish
  only after the durable write, never block a transition, tolerate dropped events. `owner_node`
  is a node identity, never a routable address — there is no worker-to-worker RPC in the design.
- **A prefix belongs to one storage format, and a version from before the format record never
  shares one with a later version.** The `format` record says which layout a prefix is on; `New`
  refuses any other (`ErrStorageFormat`). v0.1.x and v0.2.0-alpha.0 do not read it, so nothing
  stops them running over a newer prefix: point a newer version only at a prefix no older worker
  can write to. No lifecycle rule may expire the record: a prefix that lost it is refused.
  **A change to what the object backend
  stores raises `storageGeneration` (objstore_format.go) in the same pull request, to the next unused development
  generation** — a key, a manifest field's meaning, an event a reader must not ignore. It is 2 now: format 2 as
  released, and no other layout is ever given that number. Development generations count from 1001 and are never
  reused: 1001 to 1020 are spent, and **the next is 1021**. Assign generations in merge order, never reusing a
  generation previously assigned to a different storage layout, including unmerged branches. There is no conversion
  between development generations, nor from one to 2: a refused development bucket is emptied.
- **Logging is `log/slog` via `Config.Logger`; metrics are OpenTelemetry via
  `Config.MeterProvider`** (the global provider by default). Never import a logging framework or a
  metrics registry. Per-transition and per-wait lines are Debug; a run's start and stop, claims
  and shutdown are Info. A run's identity is one `fsm` slog group (`runAttr`, fsm.go), keyed like
  its span and metric attributes; derive a per-transition logger from the run's base logger
  (`Request.base`), never from the previous transition's — slog's `With` appends, so the group
  would repeat. Pass the ctx to the log call wherever one is in scope.

## Architecture map
- `manager.go` — the `Store` interface, declared with the `Manager` that consumes it (interfaces
  live with their consumer, never beside an implementation). **`Start` and `Append` are the two
  entry points to the single mutation path** all run state flows through (`Start` carries the
  START record; `Append` records every later event); run-state queries (`ActiveRuns`, `WaitRun`,
  `Runs`, …) are backend-typed. `Active` (every incomplete run of one FSM) is on `Store` and
  implemented by both backends; the Manager resumes through it unless the backend is a
  `runClaimer`, whose claim loop hands out only the runs this node may take. `SetRunning` and
  `cancelPending` are the two sides of one arbiter, also on `Store`: a run waiting for a runner is
  either started or settled by a cancel, never both, so each backend decides between them with the
  same claim — the memdb row on BoltDB, the manifest lease on the object backend. The run loop asks
  once, through `beginRun` (fsm.go): the one place a run is refused before its first side effect,
  and the loop's only store *write*. It must stay between the `m.running` registration (so a cancel
  arriving in that window reaches the run's context instead of being lost) and the first
  transition. It runs under the run's own context (`runCtx`), which a cancel does not end: a start cut off by one
  hands the run back to be claimed again. A run is then asked for a recorded cancel
  (`applyRecordedCancel`; on BoltDB, from the `requested_halt` of its ACTIVE entry, which only a run that
  has started is given: `requestCancel` settles any other, again if its FINISH was not recorded), once per dispatch and only with a transition left: a read that fails is no
  answer. One with none left is past canceling, and the finisher never asks. **The lease epoch does not say whether
  a run can have been canceled before**: every run that waited or moved is asked about, at its first epoch too. Only the
  dispatch by the Start that made the run, with nothing to wait for, skips the read (`runInstance.atOnce`, said by
  `runnerFromOpts` with the runner it picks and carried, never derived again: a Start waits for such a run to be
  registered, so it must not be said of a runner that waits): a cancel recorded in that window is one that arrives just after
  the handler began, and the sweep or the bus applies it. That Start returns once the run is registered, so that a
  cancel sent on its own node finds it. **A run has one reason, its first cancel's**:
  `requestCancel` returns the cancel that stands, read from the sentinel (or the ACTIVE entry) if another wrote it, and every use of a
  reason is of that one. Unread, it is no reason: never put the caller's own in its place. That registration is `Manager.register`, which refuses a run whose earlier dispatch
  has not returned — one goroutine per run per process, on both backends — so the entry a goroutine
  removes as it returns (`deregister`) is always its own. It is BoltDB's only guard. On the object
  backend the lease slot refuses such a run at claim time (`executionHolder`, coordinate.go): the
  goroutine takes its held lease's slot before it registers (`beginExecution`) and gives it back
  after it deregisters (`endExecution`), and a lease lost or released in between leaves the slot
  taken, so `reserveClaim` refuses the run without a write and `register` never refuses there.
  A slot's whole state is one `leaseState` — the unheld ones are `leaseUnwinding` (the goroutine
  has yet to return), `leaseReleasing` (a release in flight or its retry timer) and both — and
  every change to it is an event through `leaseState.on` (`advance`, objstore_lease.go): never
  assign a state or add a flag beside it. It stops the run only on a refusal (`ErrLeaseLost`, `errRunSettled`, and `errRunUnverified`
  when BoltDB cannot read the ACTIVE entry that would say whose the run is): a stopped run records nothing, so
  the object `SetRunning` hands back a run whose start it failed to write instead of leaving it to
  a lease nobody runs. **A settle takes only a run that never started** — manifest status PENDING
  (which only ever moves forward), or on BoltDB a row `Active` seeded from a record with no
  progress and no `requested_halt` (`resumedState`) — because a started run's cancel must reach its context so its
  finalizers run. A backend may also
  satisfy narrow capability views, each declared at its own call site: `appender`
  (interceptor.go), `runClaimer`, `fencer`, `cancelSweeper` (coordinate.go),
  `nodeIdentified` (fsm.go). BoltDB implements none of the lease-shaped ones, so it
  is excluded structurally rather than by a nil check.
- `store.go` — the BoltDB implementation. `boltStore` is memdb-backed and private; the object
  impl is `objectStore`. A dispatch can be stale — a Resume's scan outlived the run — so `SetRunning`
  and FINISH both ask whether the run is still the one its ACTIVE entry names (`activeIn`), read
  under the index writer: `SetRunning` refuses any other run, and one that has recorded an event since the
  read the dispatch was made from (`Run.progress`, `errDispatchStale`: a count of the events but for signals, so it moves with
  whatever a dispatch carries), and a FINISH from one writes nothing
  and drops only an incomplete row. A missing row is never the evidence. **A row stands while its run's ACTIVE entry
  does**: a settled run's is COMPLETE before its FINISH is recorded, and without it the dispatch that waits would
  execute a canceled run. So START evicts only the rows of finished runs, `Active` seeds only a run that has none, and
  `ForgetRun` drops a row only with the last dispatch that goes by it (`runSnapshot.holders`), and never a settled run's. An id may hold the key separator, so `Runs` asks
  the event, not the key, whose run it is when the key has more parts than its form (`eventRun`), and
  holds either answer to `isEventUnder`, the one rule for what a run's event key is.
  `Active` holds the index writer across its scan,
  so it cannot seed a row for a run that finished meanwhile.
  A slice bbolt hands out is valid only inside its transaction: `bytes.Clone` one that leaves it. The
  archive loop spans two databases, so it deletes a run's records only after the history transaction
  that holds the run has committed (`runArchive`); a run it could not write stays whole. So does one
  whose ARCHIVE entry, FINISH event or record is another run's (`archivedRun`, `checkHistory`,
  `errRecordMismatch`): what is deleted is what the run's own entry names, no record is written over,
  and `History` and `RunResult` answer the error. Read a record only through `recordedHistory`.
  An id or action may hold the key separator, so another run's events can sort among a run's own and share its
  prefix: walk a run's events only through `runEvents`, which yields the prefix and one event version, nothing longer.
  **A run's events are read in key order, so each is minted after the last one there** (`mintEvent`, in the
  transaction that writes it), whatever the clock says: a new kind of event is minted there too. `resumeAt` answers a
  position in the run's transitions or the one past them, whatever the record says, since its callers index by it.
- `objstore_store.go` / `objstore_lease.go` / `objstore_cancel.go` / `objstore.go` — the object
  backend: Append + queries + WaitRun; leases and `lease_epoch` fencing (a run that failed to
  resume keeps a `leaseReleasing` slot, which `reserveClaim` refuses until a timer clears it —
  no second map; a release storage did not answer keeps the slot too and is sent again, since the
  run names a live node that is not running it); cancel sentinels, and `cancelPending`, which claims a never-started run's lease
  without queue admission so it can settle it; the S3 client, key helpers, and conditional writes.
  A FINISH has four ends, all decided in `appendFinish`: fenced, winner, loser, and unconfirmed
  (storage failed, so the manifest may or may not have been flipped). **The winner is known only
  by the manifest naming its event key, never by the slot** — the node's
  registration, and every lease with it, may be lost meanwhile. An unconfirmed FINISH is reconciled against the manifest
  (`reconcileFinish`) and re-enters as winner or loser; otherwise **only the run's own goroutine
  gives the lease back** (`releaseManifest`, which hands back a terminal manifest it meets, then
  `endRelease`, held for `finishRetryInterval`) and reports `ErrLeaseLost` so `retry` does not
  re-run the finalizers in place. A reconciled winner skips `endRelease`: its queue slot is
  `cleanUpFinished`'s to free, after its waiters are released. **No roster write comes between a
  FINISH's verdict and its waiters**: any other attempt calls `decided` before it frees its slot. A settle (`run.unstarted`) only reads: the lease it holds may by then belong to an
  execution that began under it. A FINISH that does not serialize is given back on the
  failed-resume interval (`unrecordable`).
  Once a FINISH commits, nothing after it returns an error to the finisher, whose retry would run
  the finalizers again: a failed step of `cleanUpFinished` is logged, counted
  (`fsm.run.cleanup.failures`) and left to what repairs a crash there.
  An archived run's compact record (`manifestArchived`, status `ARCHIVED`) is a manifest with only
  the run's identity, `queue` and `exclusive` (they decide its lock key), outcome, end event key,
  completion stamp and `generation`. The archive pass writes it (`compactRecord`), and it is kept for good: it is
  terminal, `checkFence` answers it `errRunSettled` before looking for an owner, it is nobody's win to
  confirm (`reconcileFinish`), and what it leaves out is in history or nowhere.
- `objstore_known.go` — what an acquisition knows of its run's manifest and lock (`knownObjects`), which spares
  the owner the read before a write. **It is only ever written over**: `casKnown` takes from it a write and
  never an answer, so whatever the mutator says but "write" is asked of storage again. It is taken before the write is sent and
  known again only once storage acknowledged it. The body is kept with its ETag, so a match says the bytes are
  those the write was worked out from. It goes with the acquisition: a claim starts with none, and an acquisition whose lease is over (`retire`, in
  `advanceLocked`) knows no manifest again, since a caller may keep its `Run`. A conditional write or delete with no ETag to
  go by sends nothing (`errNoETag`), in `putConditional` and `deleteMatching`. The lock's delete
  (`releaseKnownLock`) reads the lock once it is refused.
- `objstore_archive.go` — the archive pass. It never lists `runs/`: FINISH writes an empty marker,
  `archive-due/<stamp>/<version>`, beside its event and before the flip, and the CAS records the
  same `completion_stamp`, so a finished run names its marker. The stamp is taken once per FINISH,
  outside the CAS's retries. **What replaces a thing is durable before the thing is deleted**:
  history before the events, the completion entry before the link, the compact record before the
  marker, which goes last and is what brings the next pass back. A marker is deleted only over a run
  that is archived, or finished under another stamp whose marker is there; over anything else (`archiveResult`), a run of
  another storage generation included, it is kept and counted. **Nothing of a run is deleted until its history record is shown to be its own**: a
  record whose active event is not the manifest's (`checkHistoryOf`) or whose FINISH is not the event
  (`checkRecordedFinish`), field for field, or an event that is not the manifest's (`checkFinishOf`), is
  `errRecordMismatch`, which
  leaves the run whole, is counted (`violationRecord`) and is never written over, nor served by `History` or `RunResult`. Read a
  record only through these. A missing record is written from the manifest and the FINISH event it names;
  only when storage answers `NoSuchKey` for that event (`ErrFsmNotFound` from `getObject`, which no other 404 is, for any key) is it
  built from the manifest alone, with the origin `HISTORY_ORIGIN_MANIFEST` (`reconstructHistory`), and it never replaces
  a record. Until the pass gets there `History` answers `ErrHistoryUnavailable`, never not-found. The
  manifest is held first to the run's resource entry (`checkResourceEntry`) and to every FINISH and CANCEL event left of the run (`checkLeftEvents`): one that tells another
  end is never discounted, though it may be a fenced owner's stray, so a healthy run can wait for an operator. A manifest field is either copied by `compactRecord` or listed as dropped in its test: a new one
  takes a decision. Field 27, format 1's `completed_at`, is reserved: a format 1
  archive loop must find nothing due.
  **No permanent record is made from a manifest alone where another record can contradict it**: a
  parent is held to the run's lock, if it is still there (`checkLockLeft`), and to the link or entry under
  it before a lost history is rebuilt (`checkParent`), and the finisher records the run's own parent and queue options in
  history, never the manifest's (`checkRunParent`). A manifest that lost its parent, of a run whose lock
  went and whose history was never written, has nothing to contradict it. A test changes every field the archive keeps, by
  descriptor, so a new manifest field is checked or listed there as not kept.
  A pass reports `fsm.archive.oldest_due` only if it reached the oldest marker or ended its round.
  **Archiving a run must not change what `RunResult` or `History` answers for it.** That
  rests on every FINISH carrying the run's last response: history keeps it, the compact record does not.
- `objstore_start.go` — a START's three writes and its outcome. The lock; the event and the parent's
  link **together**, both returned before anything else is sent; the manifest, which commits. They
  have one lease timeout in all (`writeStart`), and each request that settles a failure has time of
  its own. Any failure ends in `settleStart`: **committed is what the key says, never who owns the
  run**, so a run claimed or finished since is a START that succeeded, with no lease; a START that
  failed creates an abort record at once, and that record's acknowledgement is what lets it say the
  run will never exist; `StartUnknownError` is only for one that sent its manifest's create
  (`committing`), and for each of those whose read-back is neither its manifest nor its abort record: one
  that contradicts it may be its own run's, damaged. `loose` says a write of it may exist or come to: set by a lock's create that was not
  answered or a lock that cannot be read, and never by a refusal that names another run, which leaves
  no record. An aborted starter writes the marker, deletes its event and link, then its lock; without
  the marker it keeps the lock.
- `objstore_settle.go` — an operator's settle of a run that no cancel reaches (`Manager.Settle`): a FINISH that runs no
  finalizers. **It takes no lease**: one CAS from the manifest its conditions were asked of, compared whole, to finished,
  so that stopping part way leaves no run a worker may take up. It refuses a run that was not canceled first, whose
  outcome it then is, one whose owner is not known to be dead (`ownerOver`, the claim's own rule), and one that
  its lock or START contradicts. It sets `generation` and never the owner or `lease_epoch`. No code of the library calls it, and it
  is a service of its own (`FSMOperatorService`), which `ServiceHandler` must not serve.
- `objstore_abort.go` — a START that never commits. **A version is used once**: its manifest or an
  abort record (`RUN_STATE_ABORTED`) is created at `runs/<version>`, both conditionally, so one of
  them holds the key for good. `getManifest` is where a record is told from a manifest: it answers
  one as `*startAborted` (`ErrStartAborted`), and a state or an abort cause it does not know, a run with an abort cause
  or an abort with any field an abort is not written with (`onlyAbort`) as `errManifestUnusable`, so no caller takes either for a run. `getRun` is `getManifest` for whoever
  asks after a run, and answers `ErrFsmNotFound`; only `Start` and `Wait` report the abort itself.
  `settleHolder` resolves the run under a lock for its two readers that write, the claim scan and a
  START the lock is in the way of: past two lease timeouts with nothing under the version it aborts,
  **record, then marker, then the lock**, and whoever meets a lock over a record does the last two
  again. The marker is at the record's `completion_stamp`, never at the clock, so there is one.
  `lockHolder` tells it whose lock it is, over an abort record by the resource and parent the record names. A
  record this version cannot go by (`checkAbort`: another generation, no marker, a parent that is
  none) is `errManifestUnusable` to every reader. Age is why an abort is tried and never the verdict: a refused create goes by what is stored.
  An abort that fails is logged by the scan and returned to the START. The archive pass deletes the
  START's events and link (`archiveAbort`); the record stays. `claimable` names the states a claim
  takes a run in (`runnable`): never write that as the states it does not.
- `objstore_queue.go` — queue rosters. **An entry belongs to one admission**, an identity recorded
  on the acquisition before the write that adds it, and only for one that has its slot
  (`recordAdmission`). Admit and release go by it, so a late one never touches a successor's entry, the
  same node's included. **Every write raises the roster's `revision`**, since an ETag may be a hash of
  the body: a drained queue must not come back to the ETag an abandoned admission was sent under. And
  **whoever gives an admission up writes the roster even with no entry to change**, which has a write
  still on its way refused; only then is the identity forgotten.
  **An entry stands for as long as its owner's registration does**, `(owner_node, owner_epoch)`; there is no
  roster heartbeat. `vacated` alone says when another node may drop one: at a later epoch at once, at a fence
  once `drain` (the owner's `DrainTimeout`) is over past the record's expiry, never otherwise. Three
  rules it rests on. A node with an admitted run still returning puts its next registration off
  (`draining`, objstore_node.go). While a registration stands only its own node removes its entries, so **every
  path that gives a slot back goes through `releaseQueued`**, which sends an unanswered removal again
  (`leaveLater`) until it is answered or the registration ends. And a roster's mutator sends no request: `admit`
  returns the owners it needs judged, and only a full queue or an entry for the run itself asks. The
  verdict is the pass's (`verdicts`), and is the record itself, for its expiry. A lost lease keeps its entry
  until the run's goroutine returns (`leaveLost`), however long that is.
- `objstore_node.go` — the node's registration: `register`, the timer that ends one gone unrenewed
  (`lapse`: at `registration.until`, a tenth of the lease before peers may fence it, on the monotonic
  clock from the sending of the last acknowledged renewal; the next registration then waits, tick by
  tick, while a run is still returning and the record still keeps peers off, or for one admitted to a
  queue until its drain time is over whatever the record says (a missing one is restored meanwhile,
  `awaitRuns`), `errRunsReturning`, and the last run to return wakes it: a
  later epoch is a death, so peers would take the run, or its slot, at once), the renewal goroutine (`maintain`,
  apart from the coordination loop, which a claim pass can hold up), `fence`/`judge` for a peer's
  death, and `handOver` at Close. `registration` and `retired` live under `leaseMu` with the slots:
  `reserve` pins the current registration on the acquisition, and `loseRegistration` ends it and
  every claiming or held slot in one critical section, so a slot never outlives it and
  `installLease` needs no epoch check. It then signals `leasesLost`, whose own Manager goroutine
  (`stopUnleased`) stops the runs. **A registration ends for the whole node, through `endRegistration`,
  never for one run alone**: it takes the registration the news is about, so late news leaves a
  successor alone, and it tells a fenced node, which registers again, from a superseded one, which
  retires. A lapse is ended there too (`errNodeLapsed`), and refused if the registration was renewed
  as its timer fired. A renewal answered once `until` has passed extends nothing (`extendRegistration`), whether or not
  the timer has ended the registration yet. Apart from that only the node's own record says that a registration is over. A manifest
  that names another holder of this node's run (`heedOwner`), or a later epoch of this node, is
  evidence: it wakes the renewal (`renewSoon`), which asks the record, and nothing waits for that. In a test that
  calls `maintain`, the renewal goroutine must be stopped (`driveRenewal`). **A write storage did not answer is settled by reading the
  record**: `(epoch, registrant)` says whether it is this process's. A claim's mutator sends no
  request (`errOwnerUnjudged` asks its caller to), and a pass reads each foreign owner once
  (`verdicts`). A claim that gives up on an unanswered write changes the manifest (`clearOwner`), so
  the write cannot land later and name a live node that is not running the run. **A claim takes the
  run only at the lease epoch of the last write it sent** (`claimedAt`): an attempt refused by its own
  earlier write stops there, and a manifest at any other epoch is given back, since a write still on
  its way would raise the epoch above the lease's. Every store entry
  point that can write run state, a cancel's sentinel and a signal's marker included, is bracketed by `begin`/`end`: Close refuses new ones, waits for
  those in flight, and fences the node, with expiry 0, only if no run's goroutine is left (`quiet`); otherwise its
  runs wait out the lease. A new such entry point needs the bracket. A START's is `beginStart`, which
  also refuses it with no registration, owned or not: the one place that rule is asked of a start,
  so no start path checks it for itself. **A START that finds its run's manifest there has succeeded,
  whoever has the run by then** (`startCommitted`): what it may have lost is the lease, and with it the
  dispatch here, never the answer.
- `objstore_format.go` — the storage format check, `openFormat`: `newObjectStore` calls it once,
  before the first goroutine and any other write, so a refused store leaves nothing behind (keep
  anything that writes or spawns after it). One GET when there is a record; an empty prefix is
  given one by a conditional create, and a listing page with no key is not empty while it says
  there are more, or unless it proves itself a page of this listing (`usablePage`): the SDK reads
  any 200 as an empty one. Any object refuses a prefix with no record, `storageprobe`'s leftovers and a
  console's folder marker included: never skip a key by name. A create that did not succeed settles nothing — the record,
  read again, says who won — and neither does a listing with objects in it, which may be a peer's
  record. Only a permanent refusal wraps `ErrStorageFormat`; storage that failed, did not answer
  within the check's deadline, or answered with what is no listing or no record does not. `testdata/format1.json` is what v0.1.0 wrote:
  never regenerate it with a later build.
- `objstore_discovery.go` — how a run is found by resource and a child by parent. Not finished: by
  its lock, or its link under `children/`. Finished: by its permanent entry, `runs-by-resource/`
  (version inverted, so the newest lists first) or `runs-by-parent/`. **The entry always exists
  before the lock or link it takes over from goes.** So `commitFinish` writes the resource entry
  beside the event and awaits both before the flip (a failure is an unconfirmed FINISH), and
  `completeChild` writes the completion entry after the flip and only then deletes the link, in
  `cleanUpFinished` and again in the archive pass, before the marker goes.
  **A listed key is the library's only if it reads back as itself**: parse its segments with
  `canonicalVersion` and `canonicalSegment`, never `ulid.Parse*` alone, which takes lower case. Any
  other key is left, and reported (`reportMalformedKey`, or as an unusable lock or entry).
  A link belongs to the child: archiving a parent leaves it. START writes no entry, and refuses a
  run with any key storage would not take (`checkKeysFit`), most of which only its FINISH or its
  cleanup would meet: **`runKeys` is every key a run writes over its life, so a change that adds one
  adds it there** (a test holds the list to a run's own writes).
  **A query lists locks or links first and entries second, sends no write, and returns every
  storage error**: a listed key that does not parse, an object that contradicts the one that led to
  it, a page that is not a whole answer (`listPages`, `usablePage`). A lock or link with no manifest
  is a START that has not made its run, and not a run; `ActiveRuns` alone reports the lock, in
  `RUN_STATE_UNSPECIFIED`. One over an abort record is nothing at all. `lockOwner` reads a lock whole:
  the holder is the one its body names, and a key that names another is a violation. A limit on `Runs` (`WithNewest`) reads the newest entries off the
  listing's order, so `newestEntries` refuses keys that are out of it and two entries of one run
  (`errEntryUnusable`, reported as a violation), over the whole of each page it reads; it reads every lock whatever
  the limit, and an unfinished run older than the newest *n* is left out. Queries read locks through `readLocks`. `scanLocks` is the claim pass's:
  it skips a lock it cannot read and deletes terminal and stale ones, so never build a query on it.
  **`checkLock` alone decides whether a lock is that of the run it names**, by its key (type, id,
  action, whether the run stacks) and its body (the parent): go from a lock to a manifest only through
  `lockHolder`, which asks it. **A run rebuilt from its manifest has been held to its lock first**:
  the claim asks again in its CAS (`underLock`), and a settle reads the lock (`checkOwnLock`, found by `lockOf`). A lock
  goes only once its version is finished or aborted, so a run with none had it deleted by hand: only a cancel
  can end it, or an operator's settle once it has started, and what else its START wrote is asked instead (`checkUnlocked`). The queue's name is the one lock option neither key nor body holds. A lock or manifest unusable for good (`unusableRecord`: undecodable,
  malformed, or of another run) is an error to a query and to a START, and costs a claim scan that
  lock alone; it is reported (`fsm.object_storage.violations`) and never deleted. A manifest is unusable in
  one way, `errManifestUnusable`, for the scan and for its owner alike. A manifest storage
  failed to read is none of these, and fails the scan of its resource type: that ends the pass,
  because a pass holds up the coordination loop, and the next one begins with the type after it (`failedScan`).
- `coordinate.go` — the lease-coordinated background loop (`leaseCoordinator`): heartbeat
  (sweep for lost leases and cancels), jittered claim pass, event-driven wakeups.
  The sweep (`cancelUnleased`) stops a run whose own FINISH ended its lease too, being unable to
  tell it from a lost one; `execute` disregards any stop once the finisher (`transition.finishes`)
  returned without error, or the run's outcome would never be observed. So **a FINISH append
  returns nil only when that FINISH is the run's outcome**, on both backends: any other end is an
  error, `errRunSettled` when the run finished without it — a manifest already archived and a
  stale BoltDB dispatch included.
- `eventbus.go` — `EventPublisher`/`EventSubscriber`/`EventBus`, the protobuf `fsmv1.RunEvent`
  payload, run-addressed subjects, no-op default.
- `manager.go` / `fsm.go` / `builder.go` / `runner.go` / `interceptor.go` — the `Manager` API,
  run lifecycle, the fluent FSM builder, runners (queue/delay/run-after; each returns only once the run's
  goroutine has, which is what `Shutdown` waits for, and gives up on a run that has yet to begin when `m.done` closes;
  `Shutdown` closes that first, then stops every registered run, holding no lock, and closes `m.runsStopped`, which is
  what ends the lease-loss watcher (`stopUnleased`): never end it on `m.done`. What ends a run runs no caller's code: a
  context derived from one that a caller returned starts behind `context.WithoutCancel`), and transition
  interceptors (retry, cancel, finish). `Start`/`To` only record declarations; `End` builds every
  chain in one place (`build`): canceller, retry, the repeat gate, `InterceptAll`'s interceptors,
  the transition's own. **What an interceptor gives `next` is its contract, not the library's to enforce**
  (`TransitionInterceptorFunc`): #165 held a handler to its run whatever an interceptor passed on, and cost far more than
  the defect. Do not build it again without the owner's word. **A context given to Start or Resume may be that of
  another run's step**: `asRun`
  (context.go) replaces what the library put in it for that run (retries, restart), where every run begins, so a new such
  value goes there. **A retry count is of the step a run is in** (a transition, an iteration of a repeated one, the
  finisher) and no other: `recordRetries` alone says what an event makes of the recorded one, with the step's name, on
  both backends, and the run loop gives it to the step of that name and none to the rest (`runInstance.retried`, `iterate`).
  Never work out from the run's position whose it is: a recorded cancel moves a run to its finisher without an event. An initializer may return a context that does not derive from the run's: `rejoin`
  (context.go) gives it the run's end and the values the library reads back, so a new one goes there. The context
  that comes of it, and a finalizer's, is a child of the run's with the values of another (`joined`): nothing a step
  decides by may follow the run through a goroutine, or a step begins after `Cancel` has returned. **A run's finisher is not one of its steps**
  (`runInstance.finisher`): `remaining` (fsm.go) resolves the steps its START recorded against the definition it is
  resumed under, the last recorded name is the End's and is never looked up, and what runs last is always the
  current definition's End. So a run comes to the end of its steps only into a finisher, whatever was renamed or
  removed, and the loop goes past the finisher only on its nil: one that failed for good gives the run up
  (`finishOrGiveUp`). Nothing else may finish a run: a step whose name is an End now is one that is gone. A run's outcome is persisted as the `error` /
  `halt_kind` / `error_state` triple on the CANCEL and FINISH events and the manifest, through
  one writer and one reader: `RunErr.stamp` puts it on an event (`recordOutcome` projects the
  event onto the manifest), `recordedRunErr` rebuilds the typed halt from either (fsm.go), with
  `outcomeKind` / `outcomeError` (error.go) as the classification. Every write and read goes
  through those, so `Wait` is typed cross-node. An error's message reaches an event or an RPC
  response only through `errorText` (`stamp`, retry's ERROR event, the Wait and ListActive replies
  in admin.go): a string that is not valid UTF-8 does not marshal.
  A run's response is the last one a transition supplied, and `W` in memory is that too
  (`keepReturned`): the COMPLETE event's `response` carries
  presence (`optional bytes`), as does the manifest's `latest_response`, so a response that
  marshals to no bytes replaces an earlier one and a transition that supplies none leaves it
  standing. The finisher puts it on every FINISH, a halted run's included, and the FINISH CAS copies
  it to the manifest, so `RunResult` and `History` answer the same before and after archival; a
  response returned together with the halting error is not recorded. Nil means none supplied: `marshalResponse` is the one place a response is encoded and
  never returns nil. Test a response for nil, never for length, and in a test never with
  `bytes.Equal` alone (`sameResponse`).
  **A transition is over once its COMPLETE (or CANCEL) is recorded**: the canceller, outermost and so
  outside retry, returns only when `recordEnd` (record_end.go) says so, and appends the event again
  until then without running the body again. `classifyAppend` is the one place that decides which
  errors are tried again; one it does not know is. The attempts end with the run's own context
  (`runContext`: shutdown, lost lease), never on an operator's cancel. An event that is refused for
  what is in it halts the run: a CANCEL with an `UnrecordableError`, or the operator's cancel if one is
  pending, is recorded in its place (`haltOnRefusal`), with no response, signals or iteration; a response
  that does not encode takes the same way. **A refusal answers one attempt only**: it stands once the
  store says the event is not `recorded`, and the CANCEL carries the version it `replaces`, which the
  manifest CAS refuses to follow (`errReplacedRecorded`). Every error the canceller is given is recorded
  as a CANCEL, except when the run stops here. **What a store or a codec answers is data**: only
  `classifyAppend` reads it, backoff never sees it (`errAppendUnanswered`), and `UnrecordableError` does
  not unwrap. The writes end with the run's context too (`writeContext`), a shutdown leaving them
  `recordGrace`, so an event with a `pendingAppend` brings its own context to the store. A read that
  failed refuses nothing, whatever its error looks like (`confirmRefusal`, `eventRefused`). **A cancel is
  too late once the last transition succeeded**, even one its handler saw and ignored: the record holds the
  COMPLETE and no cancel, so this execution ends as a resume from it would (`execute`'s `last`). Decide it
  on nothing that is only in memory. Only a
  store that takes no write, or that refuses the halt too, has the run given up (`giveUp`,
  `errGivenUp`), which `execute` takes for a stop, not a halt: its lease goes back, and on BoltDB its row
  stays, by which its waiters know it.
  The attempts share a `pendingAppend` on the `Run`: it carries the event's version, by which either
  backend finds what an unanswered attempt recorded, so an append that is tried again must go through it.
  An append that finds the run finished under another event (`errRunSettled`) stops the run like a
  lost lease does, in `retry`, `canceller` and `execute`: no retry, no outcome, no run metric. On
  the object backend the losing FINISH also gives up its lease and roster entry (`endSettled`,
  objstore_lease.go).
- `drain.go` — `watchDrain`: a run in a queue's slot (`runInstance.admitted`) that has not returned
  `Config.DrainTimeout` after `runCtx` ended is reported once. It follows `runCtx`, never `ctx`: an operator's
  cancel ends only the latter, and finalizers go on after one. A run whose finalizers have returned
  (`setFinalized`) is not reported: its own FINISH ends its lease, so the sweep stops it like any other. It only reports.
  Its state is on the run's request, not in a context: an initializer may return another one, so read nothing
  of the run's own back out of the context after them.
- `repeat.go` — `RepeatWhile`: a repeated transition's predicate is a gate inside retry and
  outside the caller's interceptors; the run loop iterates it (`iterate`), each
  iteration's COMPLETE carries `iterations_completed`, a RepeatDone records a COMPLETE with zero
  (which drops the count), and resume starts at `resumeAt` with the count folded from those events (the
  manifest's `iterations` on the object backend).
- `signal.go` / `mailbox.go` / `objstore_signal.go` / `store_signal.go` — signals.
  `Manager.SendSignal` is the one send path (`Signal.Send` through `SignalSender`, and the RPC).
  A run whose FSM accepts signals gets a `mailbox` routing to one typed `outlet[T]` goroutine per
  name, which owns that name's state and offers its head on an unbuffered channel in a plain
  `select` (no reflect, no lock), so only a completed receive counts. `Signal.Take` reads the same
  state through an op instead, so a body that must not wait (a failed attempt's last read) sees
  every held signal rather than only one already on offer. The canceller records those
  IDs on COMPLETE (`consumed_signals`), and an interceptor inside retry, outside the repeat gate,
  puts them back on offer each attempt. `MockSignals` is the seam for a body under test. The object sender writes the SIGNAL event and
  a `signals/<version>/<id>` marker, never the manifest; the owner finds markers on the heartbeat
  sweep or the `fsm.run.signal` broadcast.
- `admin.go` — the Connect-RPC service (control API and admin listings). `Manager.ServiceHandler`
  returns it as a path and handler for a consumer's own listener; the admin unix socket serves the
  same one. Proto sources in `proto/fsm/v1/`; generated code in `gen/`. **A client is told the library's
  own words, or what is about its own input, and never the text of another error**, which may be storage's:
  send the sentinel and not what wraps it, and log the rest (`internalError`). A run's `UnrecordableError`
  has storage's answer in it too (`outcomeText`). An embedding caller gets every error whole. A test
  fails each handler with storage's words behind each known error: a new handler goes in its table.
- `metrics.go` — the OTel `instruments`, built once in `New` from the Meter and threaded like
  the tracer (`Manager`, `retry`, `objectStore`); attribute keys and bucket advice live there.
- `cmd/fsmmigrate` — `inventory`, which reads a v0.1.x prefix and sends no write. It says whether the store is drained, which
  is what the move to format 2 rests on (docs/notes/row-11-migration.md; `-drained` makes it the exit status): whatever it
  cannot read counts as left to run. `format1.Left` is that answer for a service with its own S3 client, and may be removed once
  nobody moves from v0.1.x: the command and it are both `internal/inventory`, so there is one rule. A prefix with nothing
  under it is drained to `Left` and an error to the command. It also reports what would stop a conversion in place, which is not built. It decodes with `fsm.format1.v1`, v0.1.1's protos word
  for word: never edit them. Its fixtures (`testdata/format1`) were written by the released v0.1.1 through the nested module
  `testdata/generate`: add one under a new name, never regenerate or edit one. A finding nobody has listed as harmless
  (`reportedOnly`) stops the conversion.
- `fsmtest/fake` — the in-memory S3 (`fake.S3`, which answers as Tigris was recorded to, ETags that
  repeat with the body included, with fault hooks and counters; paginated
  listings and `PageSize`; `DenyDeletes`/`Confine`/`Revoke`/`ClientAs` for what one access key may do;
  `Hold` to park a request in flight, authorized as it arrived; `SetLifecycle`) and EventBus
  (`fake.Bus`); a leaf package that never imports `fsm`. `fsmtest` — the consumer-facing harness
  over it: `Backend`, `RunBackends`, `NewObjectBackend` options, `AsymmetricTimings`,
  `Eventually`.

## Build, test, verify
- **Toolchain: Go 1.27** — the builder API uses generic methods, which need it. Plain `go`.
- Verify with, in the root **and** in `eventbus/nats` (a nested module):
  - `go build ./...`
  - `go vet ./...` — works since Go 1.27.1 (1.27rc1's type-checker rejected generic methods);
    its `slog` analyzer is what makes the loose `"key", value` log form safe.
  - `go test -race ./...` — **always `-race`**; it has caught real concurrency bugs repeatedly.
  - `$(go env GOROOT)/bin/gofmt -l .` — the toolchain's gofmt, not the one on `PATH` (an older
    gofmt false-positives on generic methods).
  - `go mod tidy && git diff --exit-code go.mod go.sum` — CI's tidiness gate, in both modules.
- **Object-backend latency and write volume** are measured against a real bucket, never the fake:
  `FSM_BENCH_BUCKET=<bucket> go test -run ObjectStoreIdleVolume -v -bench ObjectStore -benchtime 50x .`
  with the AWS SDK's environment (`AWS_ENDPOINT_URL_S3`, credentials) set, from a machine in the
  bucket's region rather than a laptop (`objstore_bench_test.go`; skipped when the bucket is
  unset). The idle test holds its runs for a minute. A change to the object backend's request pattern reports before and
  after from it.
- **What the provider answers** (listing fields, the status of a conditional write on a missing key,
  `NoSuchKey`) is asked of a real bucket by `TestBucketAnswers` (`objstore_answers_test.go`, skipped
  unless `FSM_ANSWERS_BUCKET` is set) and recorded in `docs/notes/bucket-answers.md` and
  `testdata/answers-tigris.json`. `TestFakeAnswersLikeTigris` holds the fake to that file on every run.
  Before relying on an answer only the fake has given, add the question to `interview` and record it
  (`FSM_ANSWERS_RECORD=1`); never edit the file by hand to suit the fake. Of the 404s only
  `NoSuchKey` says an object is not there (`isNoSuchKey`, objstore.go): any other, a missing bucket's
  included, is an error to a read, a conditional write and a conditional delete alike.
- **Proto:** regenerate with `go run github.com/bufbuild/buf/cmd/buf@v1.28.1 generate`.
- **Storage prerequisite:** the backend assumes conditional writes are exclusive and reads
  linearizable **across every region a node runs in**. That is a property of the bucket's location
  type, not of the library. A cluster spanning regions needs a Tigris **Multi-region or
  Single-region** bucket, both measured exclusive from two regions; **Global** (the default that
  `fly storage create` gives) and **Dual-region** promise strong consistency only within a region,
  and two regions each win the same CAS. `cmd/storageprobe` is the check — one process per region
  against one bucket, the side with no `FSM_PROBE_PEER` serving. It approves a bucket only when
  **both** hold: the location type is eligible, and every leader-routed check passed. They are
  separate requirements on purpose — a Global bucket passes the measurements and is still not a
  bucket to deploy across regions, because what it did under one load is not what it promises
  under the next. A location the probe does not know is `INCONCLUSIVE`, never a pass: extend
  `multiRegions` or `singleRegions` (checks.go) only from what the provider documents. A bucket
  with versioning, on Tigris one with snapshots enabled, is `NOT-CONFIGURED` in every mode
  (`checkVersioning`): storage there never shrinks. Run it before deploying across regions and whenever the bucket's type changes. `FSM_PROBE_MODE` is `verify`
  (leader-routed only, the deployment gate), `compare` (both routing modes, routed decides the
  exit status) or `control` (same, labelling the unrouted runs as controls). A check that does not
  pass reports one of **three failing verdicts, none of which approves a bucket** — `FAIL` (the
  provider does not do it), `NOT-CONFIGURED` (it can, and this bucket is not set up so),
  `INCONCLUSIVE` (the probe could not tell); keep them apart wherever a result surfaces (`findings`
  and `verdict.meaning`, checks.go). A request nobody answered (`answer.unanswered`) is silence,
  never a fault. A success without what a success of its kind holds (no ETag, a listing that does
  not say whether it is whole, a lifecycle configuration with no rule) is a wrong answer
  (`unusable`, main.go): the SDK reads an unreadable body as an empty document and reports no
  error, so a new operation must check for what it needs, and an acknowledged delete, which holds
  nothing to check, is read back (`readsAbsent`). Any other answer that is not what the check needed is one, so classify it with
  `findings.missed` and not by hand. Silence never erases a fault already proven: judge what was
  answered before it (`judgeCounter`, `listing.owed`). A counter may be ahead of what was
  acknowledged only by as many values as there were writes nobody answered (`answer.Unseen`),
  under aborts too. Every S3 client is built by `newClient`,
  which never retries: the SDK's own retry of a conditional write is refused by its first attempt,
  and that 412 is not the provider's fault. What a check does after a write whose answer was lost must allow for its having
  landed; a peer that stops answering ends the run in an `INCONCLUSIVE` refusal (`peer.reach`), and so
  does a `SIGINT` or `SIGTERM` (`interruptible`). Every way a run ends goes through `cleanUp` once
  it may have written: an object left under the store's prefix makes the prefix look in use, so
  name every key through `d.key` or `controlKey`, which record it. Every run checks LIST from both regions: list-after-create and
  -delete, byte order and `max-keys=1`, and pagination under concurrent creates and deletes.
  `FSM_PROBE_PROTECTIONS=require` adds what storage format 2 needs of the bucket's settings, and
  is off by default because today's format deletes under `runs/`: a worker key
  (`FSM_PROBE_WORKER_*`) refused single, conditional and multi-object deletes under each
  permanent prefix and a conditional delete of each permanent key, a revoked key
  (`FSM_PROBE_REVOKED_*`) refused everything, and no expiring lifecycle rule reaching a prefix
  only the library may delete from. Both machines need the keys. **A worker key is Allow-only and holds no bucket role**: on Tigris
  a `Deny` was measured not to override a bucket role, so a deny-based policy reads as correct and
  protects nothing, and only the probe's refusals are evidence. A key change takes about 20
  seconds to take effect; a run started sooner fails every check. **A protection that was skipped,
  not sent or not answered withholds the format 2 approval** exactly as one that failed does:
  every check in `protections()` (protections.go) must record a pass from both sides (`unproven`),
  so add a new one to that list and nowhere else. What is permanent is fixed in code
  (`permanentPrefixes`, `permanentKeys`, main.go, from the reference's object layout, and held
  equal to `fake.PermanentPrefixes`/`PermanentKeys` by a test); `FSM_PROBE_PERMANENT_PREFIXES`
  may add a prefix and is refused at startup if it drops one. A request that asks what a key is
  allowed goes **inside `FSM_PROBE_KEY_PREFIX`** (`controlKey`), where a correctly scoped key
  works, because outside it a working key is refused too and reads as revoked or denied. The
  probe never writes under a permanent prefix and its deletes there name a key that does not
  exist. At `format` and `nodes-epoch`, which hold real records, it sends **only a conditional
  delete under an ETag no object carries**, and only from a side where this run's conditional-delete
  check passed and a rehearsal of that request on the probe's own object was refused on its ETag
  (`unsafeToSend`); otherwise it sends nothing and the check is `INCONCLUSIVE`. Never send a plain
  or multi-object delete at those two keys, so that those forms are refused there is inferred from
  the policy, not measured. **An approval is of the bucket the run was pointed at, with those keys and
  that key prefix**: it does not carry to another bucket, and a change to the bucket's location
  type, keys or lifecycle rules voids it. Every run writes a JSON report (`FSM_PROBE_REPORT`, or a
  file named for its result; report.go), approved or not, and one that cannot be written fails the
  run; keep the report of the run an activation rests on. **Build the probe with `go build` from a
  clean commit on both machines**: the report records the commit from the build info, and
  `go run`, an uncommitted change or two different builds refuse the approval as `INCONCLUSIVE`,
  as do two sides naming different buckets, key prefixes, permanent prefixes or keys, and a far side
  answered by more than one process (`tenure`, instance.go: every answer carries its process's
  random id). Credentials are retrieved once per process and pinned (`storeFrom`), so what is
  fingerprinted is what signs; build no client on the default chain. Every way out
  of `drive` is through `conclude`, so a run that began always leaves a report, and `conclude`
  stores it before printing anything that reads as an approval (`d.say`, never `fmt`). Only
  `approves_format_2: true` permits activation; a deployment approval says so in its result, its
  file name and `approves_deployment`, and there is deliberately no unscoped `approved` field. A
  report names keys by role and a fingerprint of the id (`identifyKey`), never the id, and nothing
  derived from a secret (`redactor`). Each side cleans every answer whole at one place, `store.do`
  (`cleanAnswer`), because the other side cannot redact a credential it does not hold; a setting
  that holds one is refused at the start (`exposed`), and an identity field that arrives redacted
  withholds approval (`identity.hidden`); a new
  field goes in the reference's schema table, which a test holds to the struct. Its own tests run
  it against `fake.S3` and bend what storage answers; they prove the harness, never the bucket.
- **Resource locks are deleted conditionally** (`releaseLock`, `reapTerminalLock`, through
  `deleteUnchanged`), which deviates from the RFC's unconditional DELETE and fixes a race the
  unconditional form loses. It holds only once every worker against the bucket runs a version
  that does it: an older worker still deletes unconditionally and can remove a lock a newer one
  just took, so a fleet upgrade is a coordinated cutover. `deleteUnchanged` protects a key only
  while its content identifies its holder — an etag hashes content, and a key rewritten with the
  same bytes is deletable under the old etag — so never reach for it on a key whose body can
  repeat, such as an empty marker or a fixed sentinel.
- **Every request carries the leader-routing option** (`leaderRouted`, objstore.go), writes
  included — a new request helper, such as a conditional delete, must pass it too. It is not a
  substitute for the bucket type above, and a fleet sharing a bucket must be wholly on a version
  that sets it before anything relies on cross-region coordination.
- CI (`.github/workflows/`) runs the same: a `go` job (tidy + gofmt + build + vet + `-race`) for
  the root and for `eventbus/nats`, `buf`, CodeQL.

## Testing conventions
- New behavior tests run against **both backends**: `func TestX(t){ runBackends(t, testX) }`. The
  object backend uses the in-process `fake.S3`; timing tests set lease/poll intervals via
  `newObjectBackendWith` / `newObjectBackendWithBus`.
- **The cycle rule:** `fsmtest` imports `fsm`, so in-package tests may import only
  `fsmtest/fake`. The `backend` type, `asymmetricTimings` and `eventually` therefore exist
  twice — once in-package (`backend_test.go`, `lease_test.go`, `eventbus_test.go`) and once
  exported in `fsmtest`; keep the two in step.
- `TestBoltSequences` (store_sequence_test.go) draws sequences of calls on a BoltDB store and holds every answer to a small
  model, `expected`. The model says what is promised of a run: when it and the store differ, find out which is wrong, and
  never copy the store's rule into it. A new call of the store, or a new thing kept of a run, belongs in it. A report has
  the seed (`-sequence.seed`).
- Object-backend managers take the fake's client (`Client: s3.Client()`, static credentials), so
  nothing calls `t.Setenv` except the one test of the `Endpoint`-built client.
- **The regression corpus** (`internal/corpus`) holds this repository's past defects, each as the
  smallest edit that puts it back and the tests that must then fail:
  `go test ./internal/corpus -reintroduce`. A plain `go test ./...` checks only that every edit still
  applies, and the runner itself. A change that moves an edit's text updates the row, and never deletes it.
  A witness is named down to the subtest, runs alone, and says what only the defect makes it say; a new row
  has one for each way the defect shows and each backend, and a line in the `roster`.
- **Prove a test catches its bug**: temporarily revert the fix with the editor and confirm the
  test fails — never `git checkout <file>`, which discards all uncommitted work in that file.

## Code style
- Follow Dave Cheney's Go guidance: guard clauses / keep-to-the-left, no `if/else` pyramids,
  extract named helpers, initialize once, no derivable or redundant state.
- Retry with `github.com/cenkalti/backoff/v4` — don't hand-roll retry loops.
- The generic plumbing on `Manager` (`Register`, `start`, `finisher`, `resumeOne`) uses Go 1.27
  generic methods; new R/W helpers follow. A helper whose receiver-shaped argument is an
  interface must stay a plain function — interfaces can't carry generic methods.
- A new proto field that says which of several kinds or states something is, is an enum with an
  `UNSPECIFIED` zero, never a bool.

## Pull requests
- **This repository is public, and a project that uses fsm may be private.** Put nothing of a private
  consumer's in a file, a commit message, a PR title or description, or a comment: no name, path,
  function, alert or config name, or other internals. Say "a consumer".
- Branch off `main` (or stack on a parent PR's branch); PRs are squash-merged. Run the full
  verify loop before opening. Keep PRs scoped — stacked PRs are fine for a large slice.
- Fill in `.github/pull_request_template.md`. GitHub prefills it only in the web form: a PR opened through
  the API starts empty, so copy the headings.
