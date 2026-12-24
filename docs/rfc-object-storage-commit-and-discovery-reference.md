# Object Storage Commit and Discovery Model: Reference

The full specification behind the [RFC](rfc-object-storage-commit-and-discovery.md): every
table, case, test and cost figure. Read the RFC first; come here for the detail of a section.

|               |                                                                                   |
|---------------|-----------------------------------------------------------------------------------|
|**Created**    |2026-12-19                                                                         |
|**Revision**   |8. Format 2 is built in place, after v0.1.0; see *Changes in revision 8*|
|**Status**     |Draft, for review. Rows 1 to 5b and 7 to 9 are merged; see *Implementation Plan*   |
|**Owner**      |JP                                                                                 |
|**Parent**     |[Object Storage Backend](rfc-object-storage-backend.md), [Distributed Execution](rfc-object-storage-addendum-distributed-execution.md), [Node Liveness](rfc-addendum-node-liveness.md)|
|**Target**     |ampbase-io/fsm v2                                                                  |
|**Baseline**   |`main` at `3c1197d`. Open pull requests are not baseline|

This document follows the HashiCorp RFC template: Overview, Background, Proposal, Abandoned
Ideas, then the implementation sections, grouped under **correctness**, **scalability** and
**UX**.

## Changes in revision 8

JP directed on 2026-12-22 that v0.1.0 is released first and format 2 is then built in place, where
revision 7 built it as a second implementation of `Store` that only tests could reach. Row 4's
design note, `docs/notes/row-4-format-record.md` (#91), worked out what follows. Nothing in the
model, the layouts or the migration's conversion changes.

| Change | Section |
|---|---|
| Format 2 is built in the existing object store on `main`; format 1 lives on `release/v0.1` | *Implementation Plan* |
| A development generation until the release, so a bucket written part way through never passes as format 2 | *The storage format record* |
| The start-up table reads the record a second time after a listing that is not empty. Followed literally, revision 7's table refused a correct store that a peer had just initialized | *The storage format record* |
| The listing does not set `max-keys=1`, follows pages that hold no key, and must prove what it is | *The storage format record* |
| Initialization is safe only when no format 1 process can write to the prefix, an empty one included | *The storage format record* |
| A check that keeps v0.1 off a prefix with a format record is deferred to the cutover's design. Revision 7 had abandoned the idea | *Abandoned Ideas* |
| Rows 1 to 5b and 7 to 9 are recorded as merged, as of 2026-12-24 | *Implementation Plan* |
| Generations are numbered by JP's rule, and the numbers in use are listed | *The storage format record* |
| `main` has no rule for a format 1 lock. Row 11 must convert or remove every one, and its runbook covers one that lands after activation | *Ownership*, *Quiescence* |
| `lease_expiry` is gone from the schema, so the migration needs its own definition of format 1 | *Ownership*, *Implementation Plan* |
| What JP decided on 2026-12-22 and 23 | *Decisions* |
| Cross-region LIST is no longer listed as unmeasured, which contradicted *What storage must provide* | *Open* |

**Not covered by this revision.** Two passages are behind what has been decided. Each is updated by the
pull request that changes the code:

| Passage | Updated by |
|---|---|
| *Lifecycle* and the cost tables: FINISH writes the history record | the pull request that trims a run's requests, not started |
| The RFC's risks: queue capacity limits admissions, not running work | #148 |

## Changes in revision 7

Revision 6 was reviewed by the node-liveness workstream at `442b76a`. Each finding was checked
against this document and the code on `main`, and all are accepted. Nothing in the model, the
offline migration or the layouts of the permanent records changes.

| Finding | Change | Section |
|---|---|---|
| A finished run's manifest keeps format 1 ownership fields, and verification refuses them | Conversion clears ownership on every manifest, terminal included | *Conversion*, *Verification* |
| A delayed release can remove a successor's queue admission, because the roster matches version and node name | Each admission carries a durable identity, checked on every roster CAS. A new plan row, 5b | *Object layouts*, *Queues*, *Implementation Plan* |
| A resumed verification accepted `generation` as proof of a correct fencing token | Verification compares every token with an independent source inventory, and blocks activation without one | *Procedure*, *Verification* |
| A format 1 lock create that lands after activation has no decoding rule | A narrow legacy-lock rule, failing closed on anything else | *Ownership*, *Quiescence* |
| Conversion incremented `lease_epoch`, against the resolved decision to preserve it | Conversion never changes the token; every acquisition increments it | *Conversion*, *Cases* |
| A child link written late, after its abort was collected, has no repairer | Named as an accepted orphan, with a late FINISH event | *Lifecycle* |
| The queue table read as a limit on concurrent execution | Capacity bounds admissions. Execution is a soft limit, stated | *Queues* |
| Experimental liveness records had no validation or recovery rule | Source validation and high-water evidence | *Conversion*, *Verification* |
| Invariant E overclaimed | Restated as five separate guarantees | *Invariants* |

The owner's review of this revision asked for four corrections, all made here: compact records
built from history are exempt from the token comparison, since they have no token; verification
also runs from the inventory to the destination, so a source run that is missing blocks
activation; a heartbeat never creates an admission for a run another admission already holds; and
invariant E no longer bounds how long two processes can overlap. A second round added two more:
the recovery point and inventory are retaken after any change to the source, with a source check
before the first write; and re-admission requires a non-terminal manifest and a still-current
local acquisition. Administrative `release` no
longer increments `lease_epoch`, which the acquisition-only rule contradicted. The seven
proposals this revision made are accepted (see *Decisions, Decided on 2026-12-21*).
## Overview

The object backend writes a run's index marker and parent link *before* the manifest that commits
the run. A START that fails after those writes leaves markers for a run that never existed, and
every reader must choose between trusting them (wrong) and reading a manifest or history record
per listed entry (correct, and linear in history length). The same ordering leaves a lock whose
reaping is decided by elapsed time, which cannot prove the starter stopped.

This RFC defines **storage format 2**. What v0.1.x runs is format 1, and where this document compares
with `main` it means `main` as it was then, before row 4. Format 2 is:

1. **`runs/<version>` is decided once and stays occupied.** A START's conditional create commits
   the run; a conditional create of an *abort record* at the same key is the only way to give up
   on one; archival compacts a finished manifest in place.
2. **The lock is the discovery record of an active run; a permanent index entry is the discovery
   record of a finished one**, written at FINISH before the terminal flip and keyed newest-first.
3. **A child's link is its active record; a completion entry, written after the child's terminal
   flip, is its permanent one.**
4. **The terminal manifest and the FINISH event it names decide a run's outcome.**
5. **Archive work is listed in the order it falls due**, and nothing a recovery needs is deleted
   by a timer.
6. **A run is owned by a node epoch**, as the node-liveness addendum specifies, with that as the
   only ownership representation.

**Formats change offline.** A bucket moves from format 1 to format 2 with every process stopped,
by one maintenance tool run by one executor, in place, and is verified in full before it is
activated. No binary runs both formats. A migrated run obeys the same storage contract as a run
created under format 2. The maintenance window is as long as that takes.

A format 2 START writes one object fewer than `main` and a FINISH two more, with no added round
trip, and an idle run writes nothing at all.

## Background

### What prompted this

| Change | State | What it exposed |
|---|---|---|
| #55, #57, #60 | merged | A create can land and report failure; a waiter can restart a resource before cleanup; conditional writes need leader routing |
| #56, #61, #62, #63 | merged | Measured costs; a gate for the storage prerequisite |
| #65 dispatch claims after a failed scan | merged | Every run a claim pass acquires is dispatched unless shutdown has begun |
| #66 refuse terminal dispatch, reconcile committed event retries | merged | A terminal manifest refuses new events; only the FINISH whose event it names completes |
| #58 node liveness addendum | merged (document, approved) | Per-run heartbeats restate one fact per node |
| #64 node liveness implementation | closed, not merged | Built for a mixed-format rollout this RFC removes. #104 replaced it |
| #59 write a START's inert objects together | **open**, held | Its read repair costs one or two GETs per listed version. Its concurrent writes and tests are reused |
| #54 held lock, START window | closed, not merged | "Lock without manifest" has two meanings |

### Format 1 (v0.1.x)

| Prefix | Key | Written | Deleted | Existence proves |
|---|---|---|---|---|
| `runs/` | `<version>` | START (last write), every later event, claim, heartbeat | archive, after retention | START committed |
| `events/` | `<id>/<action>/<version>/<event>` | before each manifest CAS | archive; operator lifecycle backstop | A write was attempted |
| `locks/` | `<type>/<id>/<action>[/<version>]`, body the version as text | START (first write) | FINISH cleanup, any reader of a terminal holder, stale-age reap; all conditional | A START reached its first write |
| `index/` | `<type>/<id>/<action>/<version>` | START, before the manifest | operator lifecycle | **A START was attempted** |
| `children/` | `<parent>/<child>` | child START, before the manifest | the parent's archive | **A child START was attempted** |
| `history/` | `<date>/<version>` | FINISH, last; repaired by archive | operator lifecycle | FINISH committed |
| `queues/` | `<name>` | claim, FINISH, heartbeat | never | — |
| `cancel/`, `signals/` | `<version>[/<id>]` | sender | FINISH or consumption, archive | A request is pending |

A START writes, in order: lock, START event, index marker, parent link, manifest. Ownership is a
per-run lease: `owner_node`, `lease_epoch`, and a `lease_expiry` the owner CAS-extends on every
manifest it holds, every heartbeat period. The archive's deletes are unconditional.

### Costs on `main`

`cPUT` is a conditional PUT, `cDEL` a conditional DELETE, RT a sequential round trip.

| Operation | Requests | RT |
|---|---|---|
| START | 4 cPUT; a child adds the link | 4, or 5 |
| Transition | 1 cPUT, 1 GET, 1 cPUT | 3 |
| FINISH | 3 cPUT, 1 cDEL, 2 GET | 6; waiters released after 3 |
| Idle run | 6 writes a minute, measured | |
| Claim pass | 1 LIST per registered type per thousand locks, 2 GET per lock object | every node, every interval |
| `Runs(id)` | LIST of every marker; lists phantoms | |
| `ActiveChildren` | 1 GET per child ever started | |
| Archive pass | 1 GET per manifest in the bucket | every node, every ten minutes |

Measured p50 from the bucket's region (#59's re-measurement, `main` column): START 124 ms,
transition 75 ms, FINISH 148 ms on Single-region; 437, 245 and 464 ms on Multi-region. A write is
therefore near 30 ms and 110 ms, a read near 15–20 ms. Those per-request figures are derived, and
LIST latency is unmeasured.

### Defects

1. A failed START shadows the last real outcome in `WaitByID`.
2. `Runs(id)` and `Children` report starts that never happened.
3. Validating on read is linear in history.
4. A reaped lock can be committed over: two runs on one exclusive resource, one undiscoverable. A
   bucket that has run `main` may already hold such a pair.
5. A failed START blocks its resource for the stale age.
6. An archived version can be created again.
7. A failed FINISH strands its run under a lease nothing is executing.
8. A losing finisher can write history from its own event.
9. A late queue release can remove this node's own re-admission of the same run.
10. A lifecycle rule can delete the FINISH event a missing history record is rebuilt from.
11. Idle runs cost a write each per heartbeat.

Defects 6 and 8–10 are from reading the code, not from a reproduction.

### Lessons from the two references

**A versioned configuration store** (immutable versions, one reference moved by a conditional
write). The reference move is the only commit; a pointer with two meanings is split; derived
records are written from the commit and repaired from it; an entry leaves the tail only once its
copy is confirmed.

**Continuity** (Git storage over object storage). Lay data out for the access pattern; publish by
a conditional write; every other representation is rebuildable; "always correct when degraded,
always fast when healthy". Its single write-ahead log does not transfer: no fsm query needs an
order the version does not give.

Both systems version their layout and convert it deliberately.

## Proposal

### Goals and limits

One commit point per mutation. One meaning per record. No per-run GET for a finished run. Latest
run at bounded cost. Active discovery, idle cost and background work that scale with activity,
not with history. Every derived record with a named repairer. Object storage as the only
dependency. One production storage protocol.

What cannot be had together, and is not attempted:

- A record written before a commit cannot prove it, and one written after can be missing.
- Excluding a version forever, and listing a resource's runs forever, cost permanent storage.
- A START cannot always learn its own outcome. A retry of one it could not resolve can run the
  work twice; only an idempotency key would prevent that, and that is a separate proposal.
- A parent's owner cannot atomically stop a stale owner from adding a child.
- A new binary cannot stop an old one. Only credentials can.

### The storage format record

One object, `format`, under the configured prefix:

```protobuf
message StorageFormat {
  int32 generation = 1;   // 2 at the release; a development generation until then
  State state      = 2;   // MIGRATING or ACTIVE
  string migration = 3;   // identifies the migration that wrote MIGRATING
}
```

A worker reads it **once, at start-up**. Formats do not change while workers run, so nothing is
gained by reading it again.

**The generation.** A binary runs exactly one, *g* below. The release's is 2. Until then it is a
development generation, counted from 1001: every pull request that changes what is stored takes the
next unused number. A build therefore refuses a bucket whose layout is not its own, the released
format's included. There is no conversion between development generations and none from one to 2: a
development bucket is emptied.

JP's rule for the numbers, 2026-12-22:

> "Assign generations in merge order, never reusing a generation previously assigned to a different
> storage layout, including unmerged branches."

| Generation | Layout |
|---|---|
| 1001 | #92, the format record |
| 1002 | #96, committed discovery |
| 1008 | #104, node-epoch ownership |
| 1013 | #110, admission identity |
| 1014 | #111, archive |
| 1015 | #116, history reconstruction. **What `main` runs** |
| 1016 | #124, permanent occupation. In review |
| 1017 | #148, queue entries tied to their node's registration. In review |
| 1018 | the next unused |

The numbers left out were given to layouts that changed in review, before they merged. None of them is
used again.

| What a starting worker finds | It |
|---|---|
| no record, and the prefix is empty | creates the record at *g* / `ACTIVE` with `If-None-Match`, then starts |
| no record, and the prefix holds any object | reads the record again and follows this table; if there is still none, does not start. The message names the first object and what it may be |
| *g* / `MIGRATING` | does not start |
| *g* / `ACTIVE` | starts |
| any other generation or state | does not start |
| an answer for the record that is an error, is empty or does not parse | does not start; an ordinary error, which the supervisor may retry |
| a listing that fails or cannot be used | does not start; the same |

- **Permanent refusals are one exported error**, `ErrStorageFormat`: the three rows that found
  another format, a migration, or objects with no record. The rest may pass.
- **"Empty" is a complete listing of the prefix**, made only after the GET answered not-found. A
  worker never creates the record over a prefix that holds anything, a leftover of
  `storageprobe`'s or a console's folder marker included.
  - A page with no key that says there are more is followed. S3 allows one over a versioned prefix
    that was emptied. Tigris was not seen to send one (*Answered*).
  - The page size is storage's own.
  - Every page must count its keys, say whether there are more, and hold only keys of this prefix.
    The client reads any 200, an unrelated document included, as a page with no key.
- **Why the second read.** A peer may initialize the prefix between this worker's GET and its
  listing, which then returns the peer's record. A worker writes its record before anything else,
  so the second read finds it.
- **Concurrent initialization.** One create wins; the refused worker reads the record again and
  follows the table.
- **Lost create response.** The worker reads the record again. *g* / `ACTIVE` is success whoever
  wrote it.
- **The check has a deadline**, the longer of the lease timeout and the lease-release timeout: 30
  seconds at the defaults. `New` takes no context that could end it.
- The record is written only by conditional create and conditional replace, and worker
  credentials cannot delete it. No lifecycle rule may expire it: a prefix that lost it is refused.

**Initialization needs a stopped format 1 fleet, on an empty prefix too.** The create proves there
was no record, not that the prefix was still empty, and a format 1 START can land after it. An
idle format 1 fleet writes nothing, so its prefix looks empty. Nothing in the library can check
this; the operator ensures that no format 1 process can write to the prefix.

**v0.1.x and later versions never share a prefix**, at the same time or in turn, other than
through the migration. A later version refuses a v0.1.x store that holds data. v0.1.0 does not read
the record, and neither does v0.2.0-alpha.0, tagged on `main` before row 4. A check for v0.1
is deferred (#102, closed unmerged). Until there is one, only the operator's procedure and separate
keys keep a v0.1 worker off a later version's prefix.

The record identifies the protocol and an interrupted migration. It is not a coordination object,
and it cannot stop a binary that predates it.

### Object layouts (format 2)

| Prefix | Key | Written | Deleted |
|---|---|---|---|
| `format` | — | initialization, or migration | never |
| `runs/` | `<version>` | START commit, or abort | **never** |
| `runs-by-resource/` | `<type>/<id>/<~version>/<action>` | FINISH, before the flip, created if absent | **never** |
| `runs-by-parent/` | `<parent>/<child>` | the child's cleanup, after its flip, created if absent | **never** |
| `locks/` | as today; **the body is a message** naming the version and its parent, if any | START | after its key is read terminal, aborted or excluded |
| `children/` | `<parent>/<child>` | child START, before the commit | after the completion entry is durable; or with its abort |
| `archive-due/` | `<stamp>/<version>` | FINISH, before the flip; an abort | the archive pass |
| `nodes/<node_id>`, `nodes-epoch` | as the liveness addendum | registration, renewal, fence | never |
| `queues/` | as today; **each admission entry carries an admission identity** (see *Queues*), and every write raises the roster's `revision`, so its ETag never returns | admission, heartbeat, release | — |
| `events/`, `history/`, `cancel/`, `signals/` | unchanged | unchanged | `events/` only by the archive pass |

`<~version>` is the version with all 128 bits inverted, written as a ULID: an ascending listing
returns the greatest version first. `<stamp>` is ten digits of Unix seconds from the finisher's
clock when the attempt begins; the terminal CAS writes the same value as the manifest's
completion time, so **a terminal manifest names its own marker**. That time is stored under a
**new field number**. Format 1's `completed_at` is never written, like `lease_expiry`: format 1's
archive lists `runs/` without reading any lock and skips a terminal manifest whose `completed_at`
is zero, so a stray format 1 binary finds nothing to collect. The new field is
`completion_stamp`, 34. `index/` does not exist in format 2.

Shapes of `runs/<version>`:

- **Manifest.** Carries `generation = 2`, written by every format 2 START and by the migration.
- **Compact record.** Identity, parent, the outcome triple, the end event key, the completion
  time, and `generation`, `queue` and `exclusive` (decided on 2026-12-22). Status is the existing
  `ARCHIVED`.
- **Abort record.** Identity and parent from the lock, a stamped error, and a cause: *by its
  starter*, *by a scan*, or *excluded at migration*.

### Ownership

The node-liveness addendum's protocol, with one representation. Three identities stay distinct:
`owner_epoch` is a node incarnation; `lease_epoch` is the per-run fencing token, incremented by
every acquisition and by nothing else, the migration included, and never reset; a reservation identity is
process-local; an admission identity is durable and names one admission to a queue (see
*Queues*).

| `owner_node` | `owner_epoch` | State | A claim pass |
|---|---|---|---|
| empty | zero | unowned | may claim |
| set | non-zero | owned by that node epoch | may claim only if that epoch is dead, or it is the claimant's own current epoch with no local slot |
| set | zero | **protocol violation** | never claims |
| empty | non-zero | **protocol violation** | never claims |
| any, with `generation` not 2 | | **protocol violation** | never claims |

A violation is logged at Error with the run's identity, counted in a metric, and skipped; other
runs are unaffected. The run stays as it is until an operator reconciles it (see *Administrative
operations*). Nothing in the claim path repairs or reinterprets it.

No run is heartbeated. A node renews one liveness object per period. `lease_expiry` is never
written: #104 removed it from the manifest and reserved its number, 23, and its name. #111 did
the same with `completed_at`, 27. The migration therefore needs a definition of its own for the
format 1 manifest.

**A format 1 binary cannot read a format 2 lock.** Format 1 parses a lock body as a bare version
and treats anything else as an unreadable lock, which its claim scan logs and skips and its START
refuses. That stops a format 1 binary's scan-driven claims, its lock reaping and its STARTs over
a held id. **It is not a complete defence.** Format 1 also acts on a run addressed by version
without reading any lock: its cancel of a never-started run claims the manifest directly. So
credential isolation remains mandatory, and the unreadable lock only narrows what a mistake can
do.

**`main` has no rule for a format 1 lock.** Row 5 (#104) landed without the one below. A format 1
lock's body is a bare textual ULID, which `main` reads as a malformed lock: a claim scan logs it at
Error, counts it and skips it; a START over it and a query that reads it fail; nothing deletes it. It
blocks its resource until an operator removes it. So **it is a requirement on row 11 that every format 1
lock is converted or removed before activation**, as *Conversion* lays out, and that verification finds
none.

**That does not cover a lock that lands later.** A format 2 reader can still meet one, one way only: a
lock create that the old fleet sent before it stopped and that lands after activation (see
*Quiescence*). **The runbook covers it, and no rule is built** (JP, 2026-12-23): an operator finds the
lock and removes it.

- **How it shows.** `fsm.object_storage.violations` counts it as `fsm.violation` = `lock`, on every
  claim pass of its type and at every START over it. Each time "resource lock is unusable, leaving it"
  is logged at Error with the lock's key. The resource's STARTs fail with "malformed resource lock",
  and not with `AlreadyRunningError`, which names a run that holds the resource.
- **What the operator checks** before deleting it: its body is a bare textual ULID, and
  `runs/<that version>` holds no run that is still to finish. The key may be empty, or hold an abort,
  exclusion, terminal or compact record: a repeat of a lock create can land after conversion has
  filled the key. A manifest that is not terminal is an integrity violation, and the lock stays.
- **How it is deleted:** conditionally, under the ETag the operator read it at, so that a lock a new
  START has taken since is not removed.

The rule accepted on 2026-12-21, kept here as the design that was not built:

- **Recognition.** The lock decoder accepts a format 2 message, or a body that is exactly one
  textual ULID. The second is a *legacy lock*: it names that version, with no parent. Any other
  body is an unreadable lock: logged at Error with its key, counted, skipped by the scan, and a
  START over it is refused. Nothing guesses at malformed data.
- **A legacy lock authorizes nothing.** It is never rewritten into a format 2 body, never claimed
  through, and never grounds for executing a run under format 1 rules. It is only resolved.
- **Resolution** reads `runs/<version>` and applies the permanent-occupation rules that every
  lock is under. An empty key: the ordinary abort, with no wait beyond the stale age, since the
  version's own time is from before the stop. An abort, exclusion, terminal or compact record:
  the marker is ensured where the rules require one, then the lock is deleted. A non-terminal
  manifest: an integrity violation, reported, and the lock is left. No path produces that,
  because conversion gives every non-terminal manifest its format 2 lock, so a late create at its
  key is refused.
- **Every removal is conditional on the ETag the reader observed.** A resolution that completes
  late cannot delete a lock a format 2 START has taken at the same key since: that lock's body
  names another version.
### Lifecycle

**START.** (1) cPUT the lock. (2) cPUT the START event, and the parent link, together.
(3) cPUT `runs/<version>`, owned under the starter's captured epoch: **the commit.**

**Abort.** A claim scan, or a START refused by a lock, that finds a holder with an empty key and a
version older than the stale age, does three things in order: creates the abort record; creates
its due marker; deletes the lock under the ETag it read.

- **The record commits the abort; the marker is derived.** An aborter that stops between them
  leaves the lock in place. Any later reader of a lock whose key holds an abort record creates
  the marker if it is absent and only then deletes the lock. So the lock is the abort's repair
  record, and it is never released ahead of the marker.
- If the create is refused, the aborter reads the key and acts on what is there.
- Per #65 an error is logged and the scan moves on. **Queries never write.** Age is the reason to
  try, never the verdict.

**FINISH.**

1. Take the stamp. cPUT the FINISH event, the `runs-by-resource` entry and the due marker,
   together.
2. CAS the manifest terminal, naming the event, `completion_stamp` the stamp. **The commit.**
3. Establish the winner, publish done.
4. Cleanup: release the lock; write history from the winning event; for a child, write the
   completion entry and then delete the link; delete a cancel sentinel; free the queue slot.

**Archive.** A pass walks `archive-due/` in key order up to the retention cutoff and reads each
named key once:

| The key holds | The pass |
|---|---|
| a terminal manifest whose `completion_stamp` equals the stamp | ensures history; for a child, ensures the completion entry and deletes the link; deletes the run's events, signals and cancel sentinel; CASes the manifest to its compact record; deletes the marker |
| a terminal manifest with another `completion_stamp` | deletes the marker: redundant |
| a compact record | deletes the marker |
| an abort record | deletes the version's events and its link, then the marker |
| a manifest that is not terminal | leaves the marker: a finisher may be about to rely on it |
| **nothing** | leaves the marker and reports an integrity violation. No format 2 path produces this |

| Record | Missing or surplus when | Repaired by |
|---|---|---|
| lock of a finished run | finisher stopped after the flip | any claim scan or start that reads it |
| lock of an abandoned START | starter stopped before the commit | abort, then delete |
| an abort's due marker | aborter stopped after the record | the next reader of that lock, before it deletes the lock |
| history, completion entry, a finished child's link | finisher stopped after the flip | the run's archive pass |
| redundant due marker | a FINISH attempt that did not win | the pass that reaches it |
| events and link of an aborted START | — | the aborting starter; else the abort's archive pass |

**Accepted orphans**, collected only by an offline sweep. Each is a write that its sender had
already been answered for, or had given up on, and that lands after the pass that would have
collected it:

- an event written by a starter that stalled past its own abort's collection, and whose process then
  stopped. One that goes on finds the abort record, deletes what it wrote and writes the marker again;
- **a parent link** written by such a starter. The abort's pass has deleted the link and its due
  marker, so nothing schedules a second collection. The link names a child whose key holds an
  abort record, which every read path already reads as not a child (see *Reads*);
- **a FINISH event** that lands after its run's archive pass compacted the manifest. No record
  names it, and history was written from the winning event before the events were deleted.

The offline sweep lists `events/` and `children/` and removes what names an abort, exclusion or
compact record. A late due marker and a late resource entry are not orphans: the pass that
reaches a redundant marker deletes it, and an entry is a create-if-absent of a record the run is
entitled to. Nothing else is left without a repairer: a starter that cannot delete its own
pre-commit objects has marked its abort first, so the abort's pass collects them, and one that could
not store or mark the abort keeps its lock (below), which brings a scan to do both.

### Reads

Query paths return every unexpected storage error. The claim scan may log and skip.

| A lock, on a query path | Answer |
|---|---|
| gone after the listing | Skip: its run finished and is in the index read next, or was abandoned |
| holds a different version now | Resolve what it holds |
| lock GET or manifest GET fails | **Error** |
| key empty | An unresolved START: not a run. `ActiveRuns` reports it held, state unknown |
| abort record | Not a run |
| terminal or compact record | A finished run |
| live manifest | An active run |

| Query | Procedure | Requests |
|---|---|---|
| `ActiveRuns(type, id)` | List the id's locks, resolve each | 1 LIST, 2L GET |
| `Runs(id)` | Per registered type: locks **first**, then the id's entries. Union by version, oldest first | per type: 1 LIST, 2L GET, ⌈H/1000⌉ LIST |
| `Runs(id)` with a limit *n* | Per type: locks first, then the newest *n* entries. Merge across types, drop duplicate versions, keep the newest *n* overall, return them oldest first. Active runs are included | per type: 1 LIST, 2L GET, ⌈n/1000⌉ LIST |
| `WaitByID` | Per type: the oldest active run. Only if a type has none: its newest entry. Locks are listed once, not again for the fallback. Then `WaitRun` | per type: 1 LIST, 2L GET, at most 1 LIST; then 1 GET |
| `ActiveChildren(parent)` | List `children/<parent>/`, resolve each link | ⌈K/1000⌉ LIST, K GET |
| `Children(parent)` | Links **first**, then `runs-by-parent/<parent>/`. Union | plus ⌈C/1000⌉ LIST |
| `Wait(version)` | GET the key | **1 GET, always** |

`L` is lock objects under the id, `H` its finished runs, `K` links remaining under a parent, `C`
all its children. The limit is a backward-compatible option: without it `Runs` behaves as today.
BoltDB implements the same contract from its own tables.

### Invariants

| | Statement | Rests on |
|---|---|---|
| **C** | A run exists iff a START's create of `runs/<version>` succeeded; at most one create ever succeeds for a version | Create exclusivity; P |
| **P** | A key under `runs/`, `runs-by-resource/` or `runs-by-parent/` is never emptied | No protocol path deletes; worker credentials cannot |
| **A** | Terminal is absorbing | Every mutation refuses a terminal manifest (#66) |
| **O** | A run's outcome is the terminal manifest's triple and the FINISH event it names | The winner rule |
| **K** | A committed, non-terminal run holds its lock, and the lock names it | A lock is deleted only after its key is read terminal, aborted or excluded, by its starter too |
| **S** | A resource entry names a committed run; a completion entry names a child that finished | Written by a process that read that state |
| **T**, **G** | A terminal or compact record has its resource entry; a terminal manifest has the marker it names | Written and acknowledged before the flip |
| **R** | A terminal manifest's FINISH event exists until its history record does | Events are deleted only by the archive pass, after history |
| **D**, **D′** | Every committed run is named by a lock or a resource entry; every committed child by a link or a completion entry | K, T; the link precedes the commit and is deleted after the entry |
| **E** | Execution is fenced at the manifest and single within a process; it is not exclusive across processes. The five statements below | The liveness addendum's scoping and guard rules; the ownership table; row 2 of the plan |
| **F** | A node holds a lease on a non-terminal run only while a goroutine executes it or a recovery is scheduled | *FINISH outcome and recovery* |

They hold for a bucket created in format 2, and for a migrated bucket once its verification has
passed. *Differences that remain* lists the two places a migrated run carries less information.

**Invariant E, stated separately.** A node can keep executing between the moment it is durably
fenced and the moment it finds out, and a manifest write can commit before a takeover changes
that manifest's owner. So E is five guarantees, and no more:

1. Once a node incarnation's invalidation is detected locally, no operation from it installs
   ownership or dispatches a run.
2. Every manifest mutation checks its captured owner tuple and the run's `lease_epoch` on each
   CAS attempt, not once before the loop.
3. A takeover that succeeded refuses every later manifest mutation from the previous owner.
4. At most one execution of a run is registered in a process, through final persistence, panic
   recovery and unwind.
5. Two processes can overlap on one run. A node cut off from storage stops its runs before its
   registration expires (liveness addendum, *Unrenewed registrations*), so what is left is a clock
   further ahead than the allowance, a handler that does not return when its context ends, which
   has no bound, and a suspended machine. Nothing it writes to the run is accepted. What a transition does outside the
   bucket needs idempotence, or the fencing token checked by the external system.
### Retention classes

| Promise | Record | Collected | If lost |
|---|---|---|---|
| **Durable execution outcome** | the manifest's triple, then the compact record | never | — |
| **Discoverable history** | `runs-by-resource/`, `runs-by-parent/` | never | — |
| **Detailed response and history** | `history/` | the operator's lifecycle rule | `History` and `RunResult` answer not-found; `Wait` and `Runs` are unaffected |
| **Audit trail** | START and transition events | the run's archive pass | not rebuilt |
| **Recovery material** | the winning FINISH event; the full manifest | the run's archive pass, **after** history is durable | see *History reconstruction* |
| **Bookkeeping** | due markers; events of losing attempts and aborted STARTs | the archive pass | storage only |

No lifecycle rule may cover `events/`, `archive-due/` or the permanent prefixes.

### START outcomes

| Property | Provided? |
|---|---|
| Mutual exclusion: one run on an exclusive resource at a time | Yes, by the lock |
| Same-version exclusion: a version commits or aborts once, forever | Yes, by P |
| Submission idempotency: one caller intent runs once | **No** |

| Outcome | Established by |
|---|---|
| Committed | The key holds this START's manifest |
| Aborted | The key holds an abort record |
| Not started | No manifest create was handed to the client, and no abort record is known to be stored |
| Unknown | A create was sent, and the key could not be read, was read empty, or holds a record that contradicts this START |

- **Before its first write can be there.** A START refused by another run's lock, or before it sent
  anything, returns that and leaves no record.
- **After any other failure** the starter settles its version at once, whether or not it had sent the
  create. A create that was refused: read the key. Anything else: attempt the abort record, and read
  the key if that was not acknowledged.
  - **Its abort was acknowledged, or the key holds an abort record of this START:** Aborted. It writes
    the marker, deletes its event and link, then releases its lock. Without the marker it **keeps the
    lock**, whose next reader writes it. An event or link it cannot delete is left to the abort's pass.
  - **The key holds its manifest:** Committed. It installs the lease if the manifest names the epoch it
    captured and that is still current, and nothing if the run is otherwise owned, or terminal.
  - **Neither, and a create was sent:** Unknown, and it **leaves the lock**. A record there that
    contradicts this START, another resource's or another parent's, proves nothing: it may be this
    START's own, damaged since. It is reported as a violation.
  - **Neither, and none was sent:** Not started. The caller gets what failed. The lock may be there, and
    the id is then held until a scan aborts the version at the stale age; the error says so.
- **Reconciling Unknown.** The error carries the version. `Wait(version)` answering not-found
  means unresolved, not abandoned. The lock still stands, so a scan of its type settles it within
  the stale age plus a scan interval when storage is reachable. Otherwise the caller waits, or
  starts again and accepts that the work may run twice.

### FINISH outcome and recovery

#66 supplies the storage half: a terminal manifest refuses new events, every retry checks the
fence, and the FINISH whose event the manifest names completes after a lost response. Identity is
the FINISH event key. This adds:

| The finisher observes | It is | It does |
|---|---|---|
| fence check fails | superseded | reports `ErrLeaseLost`. The fence check precedes the terminal check |
| its CAS succeeded, or the manifest names **its** event | the winner | publishes done, runs cleanup with its event |
| the manifest names **another** event | a loser | publishes nothing, writes no history, releases only its own lease slot and queue entry |
| cannot read | unconfirmed | relinquishes. A release that meets a terminal manifest re-enters this table |

**Local outcome precedence.** A waiter on this node is answered by the winning local FINISH's
original typed outcome; by the outcome reconstructed from the manifest only when no local
operation holds the winning event key; never by a loser's own.

**Relinquishing** uses the existing failed-resume path:

| Operation | Authority checked by | If it fails |
|---|---|---|
| lease slot: owned → deferred | one step under the lease table's lock | cannot fail |
| manifest release | the fence, inside the CAS | the manifest still names this node's current epoch; it re-claims by the own-epoch rule |
| queue entry | the admission's identity. On format 1, where the entry has none, version and node name, protected only inside one process by the deferred slot | the roster's heartbeat timeout |
| redispatch here | refused while the run's goroutine is registered as running, or a retry hold stands | the first pass after both are gone |

Finalizers may run again on the next claimant, as may the transition that halted the run on an
error. Completed transitions do not.

### History reconstruction

History is written from the manifest and the FINISH event it names. If that event is
**definitively absent** (a consistent read answers not-found), the pass writes history from the
manifest alone, marked *reconstructed*. Any other read failure propagates and is retried next
pass. History is created only if absent, so a reconstruction never replaces a record written from
the event.

| History field | From | Fidelity |
|---|---|---|
| start version, action, resource id, resource, transitions | manifest | exact |
| start and end event keys | manifest | exact |
| options: queue, exclusive, parent, delay, run-after | manifest | exact |
| trace context | manifest | exact |
| FINISH: id, type, action, run version | manifest | exact |
| FINISH: error, halt kind, error state | manifest's outcome triple | exact |
| FINISH: response | manifest's latest response | exact |
| FINISH: state | manifest's `final_state` | exact |
| FINISH: retry count, iterations, consumed signals | — | unset, as on every FINISH |
| FINISH: discarded signals | — | **unavailable** |

Until the pass runs, `History` returns a distinct *history unavailable* error, `RunResult` answers
from the manifest and `Wait` is unaffected.

### Administrative operations

Two operations exist only for states the protocol cannot leave by itself. They are a separate
capability: their own credential, explicit confirmation, one named version each, and an audit
line naming the operator's reason. Neither is ever invoked by the migration or by a worker.

| Operation | For | Does | The operator asserts |
|---|---|---|---|
| **release** | a manifest in a protocol-violation ownership state | sets `generation`, clears the owner. `lease_epoch` is left alone: only an acquisition increments it | no process is executing that run. One that is, is refused at its next manifest mutation, which checks the owner tuple it captured; the next claimant acquires at a higher token |
| **settle** | a run that cannot be reached to cancel | records a FINISH with a cancellation outcome through the winner rule | the run's finalizers **will not run**; external state they would have released is cleaned up by hand |

## Migration

### Scope

One coordinated, offline, in-place maintenance operation moves a bucket from format 1 to format
2. Bucket, prefix, keys and versions are kept wherever their meaning is unchanged. Out of scope:
zero-downtime upgrades, mixed-format fleets, rolling upgrades across formats, downgrade or
reverse migration, two namespaces, online preparation, and any binary that runs both formats.

Three programs exist, and none overlaps another:

| Program | Runs |
|---|---|
| a v0.1.x binary | format 1, until the maintenance window |
| the migration tool | offline, once. It reads format 1 and writes format 2. It executes no run |
| the upgraded binary | format 2 only |

The tool has three modes. `inspect` is read-only and may run against a live fleet; it reports
the format, counts, an estimate of the window, and any conflict visible. `apply` converts.
`verify` is read-only and checks a destination.

### Procedure

| # | Step | Notes |
|---|---|---|
| 0 | **At least an hour ahead:** set `ArchiveRetention` on the format 1 fleet above the age of the oldest retained terminal manifest plus the time until the window ends; `inspect` reports that age. In practice, a value longer than the bucket has existed. Remove any lifecycle rule on `events/` | Configuration only. The archive compares a run's completion time with now minus retention, so a value that merely exceeds the wait still collects runs already older than it. `inspect` confirms no retained manifest is eligible. From then on the fleet issues no archive deletes (see *Quiescence*) |
| 1 | `inspect` | Resolve conflicts while the fleet can still do so (see *Ownership conflicts*) |
| 2 | Stop ingress, then every worker and background process | A clean shutdown releases its leases |
| 3 | Revoke every credential the fleet used. Issue the migration credential. Wait the settle interval | *Quiescence* |
| 4 | Establish a recovery point and verify it is readable. Choose the migration identifier; `verify` records the **source inventory** under it and stores it with the recovery point | The only way back, and the only independent evidence of the source's fencing tokens and node epochs (see *Verification*). Both describe the source as it stood when they were taken, so both are taken again after any change to it (step 6) |
| 5 | `apply` validates the source, read-only | Stops on any fatal finding. Nothing has been written |
| 6 | Resolve what step 5 reported; repeat step 5 until clean. **If anything in the source was changed** to resolve it, an administrative `settle` above all, repeat step 4 as well: a fresh recovery point and a fresh inventory, under the same identifier, replacing the earlier ones | A `settle` turns a non-terminal run terminal and adds its FINISH event. An inventory from before it would have verification reject a correct conversion, after the point of no return; a recovery point from before it would restore the conflict |
| 7 | `verify` confirms the source still matches the inventory, record for record. Then `apply` creates `2 / MIGRATING` with the migration identifier chosen at step 4 | The source check is read-only and is the last thing before the first write; a difference sends the operator back to step 4. Conditional create. **The point of no return for format 1** |
| 8 | `apply` converts | *Conversion* |
| 9 | Issue format 2 worker credentials, Allow-only and with no bucket role; set bucket protections and lifecycle exclusions; `storageprobe` approves the deployment bucket itself under `FSM_PROBE_PROTECTIONS=require`, one process in each of two regions, and its report is kept with the recovery point. An approval of another bucket, or of this one before its keys, key prefix, lifecycle rules or location type changed, does not carry over | Before verification, so verification covers the bucket workers will meet |
| 10 | `verify` | Read-only, independent of the conversion |
| 11 | The operator acknowledges the reported limitations by count | |
| 12 | `apply` replaces the record with `2 / ACTIVE` under `If-Match` | The activation |
| 13 | **Revoke the migration credential** | Before any worker starts |
| 14 | Start one upgraded worker | |
| 15 | Confirm it registers, admits and claims a migrated run, resumes it, and that `Runs` and `Children` answer | |
| 16 | Start the remaining workers, then ingress | |

Step 9 is the one place the order differs from the obvious: protections are set after conversion
because the migration credential must delete under prefixes worker credentials may not, and
before verification so that the probe's result is part of what is verified.

### Single executor

`apply` is run by one executor. That is enforced operationally, not by a lease:

- One migration credential exists, held by one operator, used by one process.
- `MIGRATING` records the migration's identifier. A second `apply` finds it and stops.
- **Resuming** an interrupted `apply` is explicit: the operator names the identifier, and
  confirms that the earlier process has exited and that the settle interval has passed since it
  did. The resumed run re-enumerates; there is no journal.
- **Lost activation response.** The executor reads the record. `ACTIVE` with its identifier is
  success. `MIGRATING` means the replace did not land and is sent again.
- **A paused executor cannot act after activation.** Its credential is revoked at step 13, before
  any worker starts, so nothing it sends afterwards is authorized. A request it had already sent
  is covered by the same rule as any other late request, below.

No administrative operation and no second tool invocation runs while `MIGRATING` stands.

### Quiescence

No bound on how long the provider may take to complete a request it has accepted was found
documented. So the settle interval is a margin, never a proof, and each kind of late request is
handled on its own terms.

| Stops | What it establishes |
|---|---|
| ingress stopped | no new submissions |
| processes exited | no new requests, and no SDK retries, from them |
| client timeouts | nothing: the process is gone, and a timed-out request may still complete |
| credentials revoked | no *new* request from a forgotten process is authorized |
| settle interval | probably, requests already accepted have finished |

What a format 1 request can do if it completes late, at any time, including after activation:

| Late request | Outcome | Why |
|---|---|---|
| **manifest create** (a START's last write) | refused | Every version that reached a START's second write has a START event. Conversion fills the key of every such version, with an exclusion record if nothing else belongs there, **before** it deletes any lock |
| manifest CAS (transition, FINISH, heartbeat, release, claim) | refused | Conversion rewrites every non-terminal manifest, so no earlier ETag matches |
| lock delete (release, reap) | refused | They are conditional, and conversion rewrites every lock it keeps |
| lock create (a START's first write) | lands. **On `main`: blocks its resource** | A legacy lock over an empty key. By the rule in *Ownership*, a format 2 scan or START recognizes it and aborts the version, conditionally. That rule is not built: `main` reports the lock as malformed and leaves it, and an operator removes it by row 11's runbook. Its process is gone, so nothing follows it |
| event, index marker, history create | lands; harmless | Inert, unread, or what an archive pass would have written |
| parent link create | lands; harmless | A link whose child key is empty, aborted or excluded reads as not a child. It is an accepted orphan (see *Lifecycle*) |
| queue roster CAS | lands or is refused; harmless | An admission for a node that no longer exists, carrying no admission identity, matches no format 2 holder and lapses by the roster's own timeout |
| cancel or signal create | lands; correct | A pending request, applied by the run's next owner |
| **archive delete** of a manifest, a link, an event or a signal marker | **lands. Not preventable** | The delete is unconditional and was authorized when sent |

The last row is the residual risk. Two things bound it:

- **Step 0.** With retention above the age of every retained run, the fleet issues no archive
  delete from then until it stops. A harmful late delete must then have been accepted before step 0 and still be
  outstanding at activation: an hour or more, not the settle interval. The owner has accepted
  that residual risk with a quiet period of about an hour.
- **Detection.** A vacated manifest key leaves a due marker over nothing, which the archive pass
  reports as an integrity violation instead of discarding. A deleted link of a live child is not
  detected at run time; `verify` finds it.

If a request outstanding for that long cannot be ruled out, the in-place migration is not safe
for that bucket, and the alternative is a fresh prefix for format 2.

### Conversion

`apply` reads authoritative records and writes only by conditional create, conditional replace,
conditional delete of a lock, or idempotent delete of a record whose key can never be live again. Its order is fixed by one rule: **fill every key before releasing any lock.**

1. List `history/`, `runs/`, `events/`, `locks/` and `children/`.
2. For each retained terminal manifest, create its entries and marker. **A manifest takes
   precedence over a history record for the same version**; the two normally coexist until
   archive.
3. For each history record whose version has no manifest, create its compact record and entries.
4. For each version named by an event, a lock or a link whose key is still empty, create an
   exclusion record.
5. Rewrite each non-terminal manifest.
6. Reconcile locks, then links, then rosters.

| Format 1 | Format 2 | Transformation |
|---|---|---|
| **history record with no manifest** (an archived run) | the same record, plus a compact record, a resource entry and, for a child, a completion entry | GET the record; create each. No due marker: format 1 already collected its events |
| **history record whose manifest is retained** | unchanged | Not read. The manifest is the source, below |
| **terminal manifest**, retained | the same manifest, unowned, plus its resource entry, its completion entry if a child, and its due marker | One CAS sets `generation`, moves the completion time to the new field, clearing the old one, **and clears `owner_node`, `lease_expiry` and any experimental `owner_epoch`**: format 1's FINISH drops its local lease and leaves all three in the manifest. `lease_epoch` and the outcome are untouched. The marker is stamped with the completion time. A zero `completed_at` is set, with the marker, to the migration's time, so its retention counts from the migration. Compaction is left to the archive pass |
| **non-terminal manifest** (pending, running, delayed, queued) | the same manifest, unowned | One CAS: set `generation`, clear `owner_node`, `lease_expiry` and any experimental `owner_epoch`. **`lease_epoch` is preserved**: the rewrite already changes the ETag, which is what refuses a late format 1 CAS, and the first format 2 acquisition increments the token. A never-owned submission stays at zero. A manifest already carrying `generation` is left alone. Status, transitions, retries, responses, parent, signals and options are untouched |
| **a version with an event, lock or link and an empty key** | an exclusion record | Created only when no history record exists for the version. Cause *excluded at migration*: the record says a START left objects and no run record, **and that whether it ran is not known**. It is not listed by `Runs`; `Wait` returns a distinct error |
| **lock**, key holds a non-terminal manifest | the same key, format 2 body | Replace under its ETag, adding the parent from the manifest |
| **lock**, key holds anything else | — | Delete **under the ETag observed**, after step 4. A migration delete that completes late, after activation, must not remove a lock a new START has taken at that key; the new lock's body differs, so the delete is refused |
| **non-terminal manifest with no lock** | a lock | Conditional create. A stacked run at its version-qualified key |
| **two non-terminal manifests on one exclusive key** | — | **None. Fatal at step 5** |
| **link**, child non-terminal | unchanged; created if missing | From the child's manifest, whatever the parent's state |
| **link**, child finished or excluded | — | Delete, after the child's completion entry exists. Unconditional is safe here: that child version can never be live again, so a late delete removes nothing that matters |
| **queue roster** | the same object | CAS: keep `capacity`, drop every admission. No format 1 admission has an identity, and none survives |
| **cancel sentinel, signal marker, consumed-signal list** | unchanged | — |
| **`index/` marker** | none | Never read. Removed afterwards by a lifecycle rule |
| **liveness objects and the epoch counter** from an experimental deployment | kept, validated, and every surviving incarnation fenced | Epochs only grow, so keeping them prevents reuse. See *Experimental registrations*, below. No converted manifest names an epoch |
| events, history | unchanged | — |

**Fencing tokens.** `lease_epoch` is the value an external system may have been given as a
fencing token, so it never moves backwards and never repeats. The conversion does not change it
on any manifest. Source validation (step 5) is fatal on a negative token and on one at the
maximum value, which no acquisition could increment; a format 2 claim that meets a token at the
maximum refuses the run as a protocol violation. It refuses one short of the maximum too, before it
writes: the token it would take is one that no owner's write accepts.

**Experimental registrations.** A bucket that ran the liveness experiment holds `nodes/` records
and `nodes-epoch`. Source validation is fatal, before step 7, on: a `nodes/` record with no
counter; a counter below any epoch a `nodes/` record or a manifest's `owner_epoch` holds; a record
or counter of an unknown version; an epoch at the maximum value. Conversion then fences every
surviving incarnation with a conditional write, while the fleet is stopped, so no process from the
experiment can renew into format 2. A recovery point is a consistent old snapshot and can hold
both a lower counter and older node records, which no check inside the bucket can see; the source
inventory (see *Verification*) records the counter and every node's epoch so that a restore, or a
resumed migration, is held to the high-water marks. Without that evidence the migration stops for
an explicit repair by an operator.
**Child relationships come from the child.** A manifest or a history record names its own parent,
so the relationship is rebuilt from it regardless of whether the parent was archived, and
regardless of whether a link survived.

**The compact record built from a history record:**

| Compact field | From | Fidelity |
|---|---|---|
| version, action, resource id | the record's run fields | exact |
| resource type | its FINISH event | exact |
| parent | its options | exact |
| error, halt kind, error state | its FINISH event | exact as recorded. A record written before halt kinds existed has none, and its outcome is classified from the error alone, as it is today |
| end event key | the record | exact |
| completion time | the end event key's embedded time | approximate: when the FINISH attempt began |

**Differences that remain** between a migrated run and one created under format 2:

- A run excluded at migration may once have run, if its history had already expired. The record
  says so and does not call it aborted.
- A run whose history record expired before the migration has no surviving identity. It is not
  listed and `Wait` answers not-found, exactly as on format 1.
- A compact record built from history carries an approximate completion time.

Nothing else differs. In particular no read path distinguishes migrated runs.

### Queues

The roster records admissions, not intent. A queued run's durable record is its manifest and its
lock, so emptying admissions loses nothing, and verification checks that every queued
non-terminal manifest has its lock.

**Format 1 gives no ordering guarantee and neither does this.** A claim pass visits registered
types in sorted order and, within a type, locks in key order, which is by resource id and
action, not by age. Between nodes, admission is whichever roster CAS lands first. That is
unchanged.

| Case | Destination guarantee |
|---|---|
| a run that was executing, and a newer pending run, one free slot | Either may be admitted first. A run that had progressed gets no priority; its completed transitions are durable and it resumes when admitted |
| several upgraded workers claiming at once | The roster CAS admits at most `capacity` admissions |
| a cancel pending for a run that never started | Settled without admission, by the existing arbiter |
| a cancel pending for a run that had started | Applied when it is next claimed, which needs admission; until then it holds its lock |
| a queued run whose run-after dependency has finished | Evaluated at claim from the manifest, as today |
| a worker stops between admission and the manifest claim | The admission lapses by the roster's heartbeat timeout |
| capacity configured, and no worker registers the type | The run stays pending under its lock |
| a node id reused across the cutover | No old admission survives to be mistaken for its own |
| delayed and run-after runs outside a queue | No admission; claimed when unowned and due |
| a stale release, compensation or heartbeat meeting a successor's admission of the same run | Refused: each matches the admission's identity, on every CAS attempt. Version and node name are not an identity: a successor under the same node name shares both |
| a heartbeat that committed and whose response was lost | The next renewal succeeds: it matches the identity, not the timestamp it last wrote |
| a live owner whose admission was reclaimed while it was paused | It keeps the run, which its manifest ownership decides. It does not put its entry back over `capacity`, and it is counted as executing unadmitted (below) |
| a heartbeat that finds its entry gone while the run's FINISH is committing | Creates nothing that outlives the FINISH (re-admission rule 1, below) |
| a stale holder's heartbeat arriving after a successor admitted the same run | Creates nothing. The successor's entry is untouched; the stale holder revalidates the run and finds it is superseded |

**#148, in review, supersedes what this section says of the roster's heartbeat and of re-admission**:
an entry then lasts as long as its owner's node registration (*Decided on 2026-12-22 and 23*).

**Admission identity.** Format 1's roster entry holds a run version and a node name, and the
reservation that #68 and #71 match on is a pointer in one process. Neither survives a retry
across a replacement: a release stalls, a successor admits the same version under the same node
name, the release's next CAS attempt finds both fields equal and removes the successor's entry.
Format 2 gives each admission an identity minted when the entry is added and stored in it. The
holder captures it with the acquisition and presents it on admission compensation, release and
heartbeat; each of those re-reads the roster on every CAS attempt and acts only on an entry
carrying that identity. The entry's exact shape is the liveness workstream's to define (plan row
5b), reviewed with the lock message and the manifest's ownership fields before row 6. Roster
heartbeats stay independent of node renewal.

**Capacity bounds admissions, not execution.** A paused worker keeps its manifest ownership
while a peer reclaims its stale roster entry and admits another run; both then execute. The same
follows for a worker cut off from storage or whose claim pass outlasts the lease timeout, for a run
whose lease is lost and whose handler has yet to return, and for a peer with a shorter lease timeout
or a clock that runs ahead, since staleness is judged by the reader's. Format
1's refresh puts a missing entry back without looking at `capacity`. Format 2 does not. A
heartbeat renews an entry carrying its own identity and does nothing else to the roster. When
that identity is gone, **the heartbeat creates nothing**; the holder goes back through the
ordinary admission path, under three rules:

1. **It first revalidates the run, and all three conditions must hold.** Its local acquisition
   is still current: the slot is held by the acquisition the heartbeat started from, not
   released, deferred or replaced. The manifest is **not terminal**. And the manifest's owner
   tuple and `lease_epoch` are the ones it captured. A holder that has been superseded, or whose
   run has finished, stops there. All three are checked inside the roster CAS, on every attempt and
   after the roster is read, and the new identity is recorded on the acquisition before the CAS is
   sent. The order has most takeovers refused: a peer adds its own admission to the roster before
   it claims a queued run. Two change no roster between the read and the CAS: a cancel, which claims
   a run that has not started without a slot, and a claim whose own admission was meanwhile
   reclaimed as stale. So **once the entry may be on the roster, the holder reads its own node
   record, and if it was fenced gives the entry back and ends its registration** (E.1), as whoever takes or cancels its run has to do
   first. A holder fenced only after that read, or that could not read its record, is a holder that
   has lost its lease and does not know yet: its entry goes when it has learned so and the run has
   returned, or once stale.
   FINISH gives up the local acquisition at the flip, before its cleanup releases the roster
   entry, so a re-admission racing a FINISH either is refused inside its CAS or lands first and
   is removed by that release. It cannot recreate a finished run's admission.
2. **It never adds, replaces or re-attributes an entry for a run that already has one.** An entry
   for that run version under any other identity belongs to a successor's admission, and a stale
   holder must not turn its lost heartbeat into a fresh admission beside or over it. Format 1's
   refresh, which re-attributes another node's entry to itself, has no format 2 equivalent.
3. **It is a new admission, with a new identity, subject to `capacity`.** If the queue is full
   the run keeps executing unadmitted until a slot frees or the run ends.

**Unadmitted execution is measured.** Required, per queue: a gauge of runs this node is executing
with no admission it has seen on the roster (an attempt that failed or was not answered is none), a counter of admissions found gone at heartbeat, and a counter of
re-admissions refused for capacity. Without them the soft limit
cannot be seen to be exceeded. What a roster read shows is recorded whether or not the write that
follows it succeeds. A durable identity stops stale roster mutations; it cannot stop the original workflow
from running. Queue capacity is therefore a soft limit on concurrent execution, as it is today,
and that is the documented guarantee. A hard limit would need the owner to stop at its next
transition boundary on losing admission, which is a protocol this RFC does not adopt.

### Verification

Step 10. Read-only, through code that shares nothing with the conversion and takes none of its
counts. The fleet is stopped, so every check is exact. Each record is checked in both directions.

| From | Check |
|---|---|
| every `runs/` record | **every manifest and compact record:** `generation` set; format 1's `completed_at` and `lease_expiry` zero. **every manifest:** `lease_epoch` equal to the source inventory's value for that version. **terminal manifest:** unowned (`owner_node` empty, `owner_epoch` zero); its resource entry, its completion entry if a child, the marker it names. **non-terminal manifest:** unowned, named by exactly one lock at its expected key, with its link if it has a parent. **compact record:** its resource entry, its completion entry if a child; **no token is compared**, because a compact record carries none and the history-only run it was built from had no manifest to inventory one from. **abort or exclusion record:** no entry, and no history record for that version |
| every lock | a format 2 body; its key holds a non-terminal manifest for that resource and action; no other lock on an exclusive key |
| every resource entry | its key holds a terminal or compact record with that type, id, action and version |
| every completion entry | the child's record is terminal or compact and names that parent |
| every link | the child's manifest is non-terminal and names that parent |
| every due marker | its key holds a terminal manifest with that stamp |
| every history record | its key holds a terminal manifest, or a compact record, with the same identity and outcome; a compact record exists only where no manifest did |
| **every source inventory entry** | **manifest entry:** the destination holds a manifest at that version, in the same terminal or non-terminal class, with that `lease_epoch`. **history-only entry:** the destination holds a compact record at that version. A source run with nothing at its key is fatal, however well the surviving records validate |
| every version named under `events/` | its key is occupied |
| every roster | capacity present, no admission |
| every pending cancel and signal marker | its key is occupied |
| liveness objects, if any | parse; the counter is at least every epoch they hold and at least the source inventory's counter; no node's epoch is below its inventory value; every surviving incarnation is fenced |
| the bucket | worker credentials are refused a delete under each permanent prefix and `format`; no lifecycle rule covers a protected prefix; the format 1 credentials are refused |

**The source inventory.** Verification needs the source's fencing tokens and node epochs, and
it may not take them from the conversion: a defective converter that set `generation` and reset
a token to zero would otherwise vouch for itself. So the inventory is produced by the
verification code, not the conversion's, at step 4, from the stopped source: for every manifest
its version, whether it is terminal, and its `lease_epoch`; for every history record with no
manifest its version alone, since an archived run has no token left to record; and the epoch
counter and each node's epoch where they exist. It
carries the migration identifier, which is therefore chosen at step 4 and recorded by step 7,
and it is stored with the recovery point, outside the machine that runs `apply`.

**The inventory must describe the source that is converted.** Between step 4 and step 7 the
operator may still change the source: step 6 resolves conflicts, and an administrative `settle`
changes a run's class from non-terminal to terminal. An inventory taken before that would call a
correct conversion wrong, and the error would surface at step 10, when format 1 can no longer be
restarted. So any change to the source after step 4 voids the recovery point and the inventory
together, and both are taken again. This is enforced and not left to the runbook: immediately
before step 7, `verify` compares the stopped source with the inventory, every manifest's version,
class and token, every history-only version, the counter and each node's epoch, and `apply` does
not create `MIGRATING` unless that comparison is clean.

`verify` requires an inventory whose identifier matches the `MIGRATING` record. On a resume from
another machine it reads the retained inventory, or rebuilds one from the verified recovery
point with the same code. With neither, the historical floor cannot be established and that is a
fatal finding: `generation` is not evidence of anything about a token. The comparison runs both ways. From the destination: every manifest's token must equal its
inventory value, and a negative, exhausted or lower value is fatal; compact records are exempt,
as the table says. From the inventory: every entry must be found at the destination, so a run
the conversion lost or skipped blocks activation even when everything that survived is correct.

| Class | Examples | Effect |
|---|---|---|
| **Fatal** | two non-terminal manifests on one exclusive key; a history record contradicting an abort or exclusion record; an unparseable authoritative record; a failed or undetermined protection check; **a manifest's fencing token or a node epoch that differs from the source inventory; a source inventory entry with no destination record; no inventory that can be established** | No activation. The operator resolves it |
| **Repairable** | any missing lock, link, entry, marker or compact record | **No activation.** `apply` is resumed, then `verify` runs again in full |
| **Unrecoverable history** | versions excluded at migration | Reported; acknowledged by count |
| **Accepted orphans** | events of excluded versions; `index/` | Reported |
| **Outstanding cleanup** | retained terminal manifests awaiting compaction | Reported |

### Ownership conflicts

Two non-terminal runs on one exclusive resource are what defect 4 leaves behind. The tool never
chooses between them. `inspect` and step 5 report, for each: both versions, the resource, the
lock's current holder, each run's owner, `lease_epoch`, status, last recorded transition, and its
creation and update times.

Resolution, in order of preference:

1. **While the fleet runs**, cancel one through the ordinary API. A cancel is applied by the
   node that owns the run, found by version and not through the lock, so it reaches a lockless
   run whose owner is alive, and that run's finalizers execute. Then wait for it to finish.
2. **If the unwanted run has no live owner**, nothing will ever claim it, because claims go
   through locks. Only then, with the fleet stopped and before step 7, use the administrative
   **settle**, under its own authorization and with its stated cost.

### Recovery boundaries

| Stage | Recovery |
|---|---|
| Before step 7 | Nothing has been written. Restore the format 1 credentials and `ArchiveRetention`, restart format 1 |
| From step 7 to step 12 | Keep every worker stopped. Resume `apply`, or restore the recovery point |
| After step 12, before any upgraded worker | Restore the recovery point, if a return is required |
| After an upgraded worker has run | **Forward only.** Restoring the recovery point discards committed progress and repeats external side effects. It is disaster recovery, not rollback |

**The first incompatible mutation is step 7.** The format 1 binary does not read the record, so
the boundary is a rule of the runbook, placed there because the conversion writes that follow
cannot be undone by deleting anything: cleared ownership, emptied admissions, deleted links and
locks, rewritten manifests. There is no abandon, downgrade or reverse migration.

**Abort criteria**, all before step 7: a fatal finding that cannot be resolved; the recovery
point not verified; the source differing from the inventory; an unexpired lease found; step 0 not in effect for the planned period, or a retained manifest
still eligible for archive under the configured retention.

**A format 1 binary started after activation.** With its credentials revoked it cannot
authenticate. Given format 2 credentials by mistake, as a deployment rolled back by reflex would
be, it cannot read any format 2 lock, so its claim scan takes nothing and it reaps nothing, and
it cannot delete under the permanent prefixes. Its archive loop, which reads no lock, finds no
manifest with a completion time it recognises and so deletes no events, links or signals. It can
still act on a run addressed by version,
such as cancelling one that never started, and it can start a run on an id nothing holds. That run
is executed once, by that binary, under format 1 rules; format 2 workers see a manifest without
`generation`, refuse to claim it and report it. It finishes without a resource entry. That
residue is reported, not prevented.

### Node liveness under this transition

Format 2 is the liveness addendum's steady state from its first write.

| Addendum section | Status |
|---|---|
| Objects, Epochs, Registration and renewal, Renewal against fencing | Retained unchanged |
| Death, Read consistency, Lost detection | Retained unchanged |
| Operations are scoped to an epoch; One execution per run per process; One process per node id | Retained unchanged. Independent prerequisites: they close a defect that exists today |
| Graceful shutdown, Distributed cancel, No garbage collection, the gravestone procedure | Retained unchanged |
| The global epoch counter | Retained. It bounds a node id's epoch if its liveness object is lost, and the gravestone procedure depends on it |
| Claiming and takeover | Simplified to three rules: unowned; dead node epoch; own current epoch with no local slot |
| Which rule governs a run; the reserved far-future expiry | **Superseded.** One representation, validated by the ownership table. No sentinel |
| Rollout, deployment ordering, unsupported combinations, the rollback preflight | **Superseded** by this migration |
| Mixed-version regression tests | Superseded |
| Queue rosters by node liveness | A separate phase: #148, in review. Until it merges, roster heartbeats continue |

Ownership requirements this migration places on that workstream: the ownership validity table;
the message-shaped lock body; `generation` on the manifest; an acquisition that increments `lease_epoch`
from whatever value it finds, and a conversion that does not; a durable admission identity on the
roster entry, checked on every roster CAS (plan row 5b); the ownership-specific conversion rules
and fixtures for the shared migration suite. #64, which implemented the mixed-format design, was
closed unmerged. #104 and #110 built this one and updated the addendum. The conversion rules and
fixtures are still owed, with row 11.

## Abandoned Ideas

- **A rolling, mixed-format migration.** Four releases, eight ordered properties, dual writes, a
  reader setting and several guards, to avoid a maintenance window that is acceptable.
- **Online preparation.** It puts concurrent-snapshot reasoning back into an offline design: a
  run archived between two listings is missed, and an entry prepared from a history record can
  outlive it. It may return as an optimization if a measured window demands one. It is not
  designed here.
- **A transitional release that runs format 1 and writes or follows the format record.** The fleet
  is stopped by the operator, so nothing needs it. One part of the idea is deferred
  and not abandoned: a v0.1 release that refuses to start when a record exists (#102, closed unmerged). Two
  incompatible lines are in use at once for as long as format 2 takes to build, and a deployment
  rolled back by reflex is otherwise stopped by credentials alone. The cutover's design decides.
- **Building format 2 as a second `Store` implementation until activation** (revision 7). `main`
  would have stayed releasable for format 1, at the price of two object stores and a switch at the
  end. The v0.1 line does the same with one.
- **Reading the format record on every renewal.** One request per node per period, to detect a
  transition that is prohibited while workers run.
- **`abandon`.** Deleting the record does not undo a conversion.
- **Leaving archived versions' keys empty, with a history fallback in `Wait`.** A resource entry
  then outlives the only record of its run, and the key stays open to a late create.
- **Treating an owner with a zero epoch as unowned.** It authorizes execution without
  establishing that the previous owner is dead.
- **A far-future `lease_expiry` on format 2 manifests**, to keep a stray format 1 binary from
  claiming them. The unreadable lock body covers the scan, reaping and START with no legacy
  field written. Neither covers operations addressed by version; only credentials do.
- **A migration lease or journal.** One operator-held credential, revoked before workers start,
  does the same with nothing to build.
- **Inferring the format from the objects present.**
- **Trusting markers; validating on read (#59); an entry right after the START commit, or after
  the flip; a per-resource record; segments; a write-ahead log; deleting the manifest at
  archival; collecting abort records; expiring entries or events by lifecycle; a completion entry
  before the flip.** Each is wrong, linear, vacates a key a create arbitrates, or adds a second
  authority.
- **Other archive work lists.** A shared cursor has unbounded stragglers. A rolling scan of
  `runs/` cannot bound its lag. A daily marker bucket re-reads half a day's manifests every pass.

## Correctness

### What storage must provide

| Property | Status |
|---|---|
| Conditional create and update are exclusive; reads observe acknowledged writes, across regions | **Measured** on eligible bucket types |
| A conditional delete is refused once the bytes differ | **Measured** (#63) |
| A LIST, and each page, observes every acknowledged create and delete; a continuation skips no surviving key; byte order; `max-keys=1` | **Measured from one region**, 2026-12-20, by hand: 50 of 50 creates and 50 of 50 deletes reflected in the next listing; byte order; pages of 7 under concurrent creates and deletes returned every untouched key exactly once in 5 of 5 trials. **Measured across regions**, 2026-12-21, by `storageprobe` from two regions on a Single-region bucket: every LIST check passed in both directions, pagination included, over 28 steady keys under concurrent creates and deletes (see *Storage verification*). One bucket, since destroyed |
| An access key can be denied deletes under a prefix | **Measured**, with a caveat on how: an Allow-only key with no bucket role is refused; a `Deny` is not to be relied on. By hand on a Single-region bucket, 2026-12-20, and by `storageprobe` from two regions, 2026-12-21. The probe automates part of it: with a worker key it sends a single, a conditional and a multi-object delete of a key that does not exist under each permanent prefix, after a write and delete beside them and a listing under each as controls; and at `format` and `nodes-epoch` one conditional delete under an ETag no object carries, only where the same run has shown such a delete removes nothing. It does not send a plain or multi-object delete at those two keys, delete an existing object, or try a conditional create or replace on a protected key; those remain by hand. An explicit deny of `DeleteObject` over a broad allow refused single, conditional and multi-object deletes under each permanent prefix and on `format`, including a delete of a key that did not exist; deletes elsewhere and conditional creates and replaces on protected keys succeeded. **On 2026-12-21 a `Deny` did not hold against a bucket role:** a key with the bucket's `Editor` role and a policy denying `DeleteObject` under the permanent prefixes deleted an object under `runs/`. The 2026-12-20 test did not record how its key held its allow. With no bucket role and an Allow-only policy (`ListBucket`, `GetObject`, `PutObject` bucket-wide; `DeleteObject` only on the prefixes a worker may empty) every protection check passed from both regions, 40 of 40 checks in all, and granting that key delete under `runs/` turned the run to `NOT-CONFIGURED` from both sides with exit status 1 |
| An access key can be denied an **unconditional overwrite** of a protected key | **Not provided by that policy.** The same key replaced a protected object with an empty body, and copied another object over one. P therefore rests on no code path sending an unconditional write there, not on the credential |
| A revoked key authorizes no new request | **Measured**, 2026-12-20, by hand: a deleted key was refused within seconds and did not work again in the following 40 requests. One trial, one region. `storageprobe` now sends reads, listings, writes and deletes with a key it is told was revoked, from both regions and inside the store's key prefix, where a key that still worked would be allowed, and passed from both regions on 2026-12-21 with a key that had been created, shown to work and then deleted. It cannot tell a revoked key from one that never existed, and does not measure how long revocation takes; in that run a change to a key took about 20 seconds to take effect, and a run started sooner failed every check |
| An overwritten record can be recovered | **Measured** on a snapshots-enabled bucket with object lock on and no retention set: conditional creates, replaces and deletes behave as on a plain bucket; an unconditional overwrite still succeeds and the earlier version reads back; a worker key is refused a delete of a version. Every rewrite keeps a version: one create and 20 rewrites left 21 |
| A bound on server-side completion of an accepted request | **Not documented.** Nothing is proved from it |

### Cases

| Case | Invariant, prerequisite or accepted limitation |
|---|---|
| A late format 1 manifest create after its lock was removed | **C, K.** The key was filled before the lock was deleted; the create is refused |
| A late migration lock delete completing after activation | **K.** Conditional on the ETag the tool observed; a lock taken since has a different body |
| A late format 1 archive delete completing after activation | **Accepted limitation**, bounded by step 0's quiet period of about an hour and reported by the archive pass |
| A migration resumer continuing after another executor activated | **Prerequisite:** single executor; its credential is revoked before any worker starts |
| `apply` interrupted after each destructive step: exclusion records, manifest rewrites, lock rewrites and deletes, link deletes, roster rewrites | The record reads `MIGRATING`. A resume re-enumerates; creates are refused harmlessly; a manifest already carrying `generation` is skipped; every delete follows the record that justifies it |
| A lost response to the activation | Re-read by identifier |
| A worker started against partially converted records | The format record refuses it |
| An old binary with accidentally retained credentials | **Prerequisite:** revocation, which is mandatory. With format 2 credentials its scan is blind to every lock, but version-addressed operations still reach manifests |
| A stray format 1 binary's archive loop | It skips every format 2 terminal and compact record: the completion time it reads is zero. Without that it would delete the links of children still running under a finished parent, which no policy protects |
| A historical run with no index marker | Unaffected: `index/` is never read. The history record is the source |
| An archived run whose history expires after migration | **P.** Its compact record and entries remain; `Wait` answers the outcome |
| A child whose parent was archived | **D′.** The completion entry is built from the child's own record |
| An owner with a zero epoch | **E.** Protocol violation: never claimed, reported, released only by an operator |
| A fencing token through repeated migration attempts | Never changed by conversion, so a retry cannot advance it; every acquisition increments it; verification compares it with the source inventory |
| A run finished by the real format 1 path, then converted | Its manifest still names its last owner and a `lease_expiry`. Conversion clears both; verification would refuse it otherwise |
| Verification resumed on another machine, the local report gone | The retained inventory, or one rebuilt from the recovery point. Neither: fatal |
| A conflict settled at step 6, after the first inventory | The recovery point and inventory are taken again; the source check before step 7 refuses a stale one. Verification then expects the settled run terminal |
| A heartbeat that finds its roster entry gone while the run's FINISH is committing | No admission is created for a finished run: the manifest is terminal, or the local acquisition is gone by the time the roster CAS runs |
| A source run missing from the destination, every surviving record valid | Fatal: verification walks the inventory as well as the destination |
| An archived run with only a history record | A compact record with no token; nothing to compare, and its inventory entry requires only that the record exists |
| A format 1 lock create landing after activation | By the rule in *Ownership*, a legacy lock: recognized narrowly, the version aborted, the lock deleted under its observed ETag. Malformed bodies fail closed. **Not built:** `main` treats this one as malformed too, and row 11's runbook has an operator remove it |
| A delayed release, compensation or heartbeat after the same node re-admitted the run | Refused by admission identity; the successor stays admitted and renewable |
| A paused owner whose roster entry was reclaimed | **Accepted limitation:** both runs execute. Capacity is a soft limit on execution |
| A parent link or FINISH event landing after its collection | **Accepted orphan**, removed by the offline sweep |
| A recovery point older than the liveness records' high-water marks | Held to the inventory's counter and epochs, or stopped for repair |
| A previously admitted queued run competing after restart | Either may win; capacity holds; no ordering was promised |
| A pending cancel racing the first upgraded claim | The existing arbiter: a never-started run is settled or started, never both; a started run is cancelled by its claimant |
| A missing exclusive lock | Recreated, conditionally |
| Two live runs on one exclusive lock | Fatal. Cancelled online, or settled by an operator |
| A failed protection check immediately before activation | Fatal class: no activation |
| A recovery point restored after upgraded execution | Disaster recovery, with discarded progress and repeated side effects |
| Two workers initializing an empty prefix | One conditional create wins |
| An aborter stopping between the abort record and its marker | The lock stays; the next reader writes the marker, then deletes the lock |
| A starter that cannot store its abort, or mark it | It keeps the lock; a scan does what is missing; the abort's pass collects |
| A starter that cannot delete its pre-commit objects | Its marker is written before; the abort's pass collects |
| A finisher stopping before, or after, its terminal CAS | Before: the run is live and a claimant finishes it. After: any reader reaps the lock and the marker brings the archive pass |
| FINISH against discovery; START against stale-lock reaping | Locks are read before the index and the entry precedes the flip; both contend for one key |
| Competing finishers | The manifest's event decides; local precedence |
| Unknown, then a retry after the first run finished | Both run. **Accepted**; documented |
| A parent cancelled while a stale owner adds a child | **Accepted**; documented |

### Remaining concerns

- LIST behaviour across regions, key-scoped delete denial and revocation have each been measured
  from two regions once, on 2026-12-21, against a Single-region bucket made for the purpose and
  since destroyed. That validates the probe and the location type. No bucket fsm is deployed on
  has been approved, and the probe's run against the one format 2 activates on is still owed: the
  two-region run validated the configuration it tested and approves no other bucket.
- A `Deny` in a worker key's policy protects nothing where the key also holds a bucket role. A
  policy written from AWS habit reads as correct and is not; only the probe's refusals are
  evidence (see *Storage verification*).
- A worker credential can still overwrite a protected key unconditionally. Whether a policy
  condition cannot require a precondition on writes: the provider's policy editor rejected the
  condition, and its documentation lists only address and date conditions. The liveness
  addendum's assumption that policy denies unconditional writes to `nodes/` and `nodes-epoch`
  therefore does not hold on this provider.
- Provider-side completion of accepted requests has no documented bound.
- Submission idempotency and atomic parent-child cancellation are not provided.
- Per-id history and total permanent records are unbounded (see *Long-term growth*).

## Scalability

### Request budgets

| | `main` | #59 | **Format 2** |
|---|---|---|---|
| START | 4 cPUT, 4 RT | 4 cPUT, 3 RT | **3 cPUT, 3 RT** |
| START of a child | 5 cPUT, 5 RT | 5 cPUT, 3 RT | **4 cPUT, 3 RT** |
| Transition | 2 cPUT, 1 GET | same | same |
| FINISH | 3 cPUT, 1 cDEL, 2 GET | same | **5 cPUT, 1 cDEL, 2 GET**; same RT |
| FINISH of a child | same | same | +1 cPUT, +1 DELETE |
| Idle run, per minute | 6 writes | 6 | **0** |
| Idle node, per minute | — | — | 6 writes |
| Whole run of one transition, writes | 9 | 9 | **10** |
| A run that waits an hour | 9 + 360 | same | **10** |
| `Wait(version)` | 1 or 2 GET | same | **1 GET** |
| `Runs`, 1,000 finished runs | 1 LIST | 1 LIST, ~2,000 GET | 2 LIST per type |
| `ActiveChildren`, 10,000 children, 100 unfinished | 10,000 GET | same | **1 LIST, 100 GET** |
| A parent with 10,000 children, its own cost | deletes 10,000 links at archive | same | **none** |

- **Heartbeats.** A node holding 1,000 waiting runs writes 6,000 manifests a minute on `main` and
  one liveness object six times a minute here.
- **Claim pass.** Per registered type: ⌈locks/1000⌉ LIST pages and 2 GET per lock object,
  including abandoned and finished-but-unreaped locks; plus one liveness GET per distinct foreign
  owner per pass.
- **Several registered types.** `Runs(id)` and `WaitByID` pay their per-type cost for each.

### Archive

Per archived run of one transition: 2 GET, 2 LIST and about 5 DELETE, 1 CAS, 1 DELETE of the
marker. **About 11 requests.** A child adds a create and a delete; a missing history record adds
a GET and a create; each further transition adds two DELETEs.

| Completed runs a day | Due per ten-minute pass | Manifests read per pass: `main` | **format 2** | Requests a day, one node: `main` | **format 2** |
|---|---|---|---|---|---|
| 10,000 | 69 | 70,000 | **69** | 10M | **0.11M** |
| 100,000 | 694 | 700,000 | **694** | 100M | **1.1M** |
| 1 million | 6,944 | 7M | **6,944** | 1.0B | **11M** |
| 10 million | 69,444 | 70M | **69,444** | 10B | **110M** |

**`completion_stamp`** is the winning attempt's start by its node's clock: an approximation of the
commit. Skew, a pause or a delayed request can put it arbitrarily earlier than the flip, so a run
can become eligible for collection early. That cannot compromise recovery, because the pass
ensures history before deleting anything.

**Archive progress.** A pass is bounded by its interval and by a count of candidates. Each node
keeps, in memory only, the key at which its last pass stopped; the next continues from there and
wraps at the cutoff. Every due marker is visited once per sweep; one that cannot be processed is
passed over and revisited; a block of *U* such markers costs later work *U* reads per sweep and
never stops it. A restart begins at the oldest marker, which repeats work and nothing else. Nodes
share no position; the manifest CAS arbitrates.

**Capacity.** One worker completes roughly 3 runs a second on Single-region and 1 on
Multi-region, from the derived per-request figures. Sized to **50% utilisation**, so that an
outage drains in the time it lasted:

| Completed runs a day | Arrival, runs a second | Workers at 50%: Single-region | Multi-region |
|---|---|---|---|
| 10,000 | 0.12 | 1 | 1 |
| 100,000 | 1.2 | 1 | 3 |
| 1 million | 11.6 | 8 | 24 |
| 10 million | 116 | 78 | 232 |

Past roughly a million runs a day on Multi-region, or five million on Single-region, the work
needs partitioning between nodes, which is not designed here.

**Metrics.** Oldest marker past the cutoff. Markers examined against runs compacted. Repairs
pending and failed, by kind. Redundant markers. Markers of live runs. Markers over an empty key.
Sweep duration and backlog. Histories reconstructed. Ownership protocol violations.

### Migration cost

Analytical; nothing was run. *N* is the number of runs with a surviving record, which the
operator's history lifecycle rule bounds. Assumptions: 2% of them are retained manifests, 0.05%
non-terminal, 20% children; 100 ms a LIST page.

| Work, per run | Requests |
|---|---|
| Conversion: GET history, create compact record, create resource entry, 0.2 completion entries | 3.2 |
| Conversion: retained and non-terminal runs, locks, links, rosters | about 0.1 |
| Verification: GET the record, GET its history | 2 |
| Listings: `history/`, `runs/`, `locks/` and `children/` for conversion; those, both index prefixes and `archive-due/` for verification | about 0.005 LIST pages |
| Listing `events/`, twice | **not bounded by *N***: it also holds events of starts that never committed, and step 0 removes its lifecycle rule |
| **Total** | **about 5.3** |

| Records | Requests | Conversion at 1,000 req/s | Verification | **Both** | Both at 5,000 req/s |
|---|---|---|---|---|---|
| 10,000 | 53,000 | 33 s | 20 s | **about 1 min** | 11 s |
| 100,000 | 530,000 | 5.5 min | 3.3 min | **about 9 min** | 2 min |
| 1 million | 5.3M | 55 min | 33 min | **about 1.5 h** | 18 min |
| 10 million | 53M | 9.2 h | 5.6 h | **about 15 h** | 3 h |
| 100 million | 530M | 3.8 days | 2.3 days | **about 6 days** | 1.2 days |

- These agree with the review's estimate of 3.2 requests per archived run before verification.
- **Service downtime** is that, plus the fixed steps: stopping and starting the fleet, the settle
  interval, credentials, the first-worker checks, and the recovery point. The recovery point is
  the unknown: a provider snapshot if one exists, otherwise a copy at one read and one write per
  object.
- An interrupted `apply` re-enumerates and re-sends its creates, so a resume can cost up to the
  conversion again. Verification always runs in full.
- The achievable request rate is not measured. `inspect` reports the key count under each
  prefix, *N*, and a window estimate that includes the recovery copy; the first timing run is
  against a copy of the real bucket.
- On a provider without snapshots the recovery copy, at one read and one write per object, is
  likely the largest part of the window.
- Storage added: one compact record and one empty entry per run, one empty entry per child, one
  marker per retained manifest. Nothing temporary.
- **When an optimization would be worth designing.** At the rate measured, when the window for
  the real bucket exceeds what the service can be down: at 1,000 requests a second, somewhere
  past ten million records. Below that the offline conversion is the whole design.

### Long-term growth

Permanent objects per run: one compact record of about 200 bytes, one empty resource entry, 0.2
empty completion entries.

| Completed runs a day | Permanent objects a year | Payload a year | After 3 years | GETs to enumerate `runs/` then |
|---|---|---|---|---|
| 10,000 | 8.0M | 0.7 GB | 24M | 11M |
| 100,000 | 80M | 7.3 GB | 241M | 110M |
| 1 million | 803M | 73 GB | 2.4B | 1.1B |
| 10 million | 8.0B | 730 GB | 24B | 11B |

Normal operation never enumerates. Only a future format migration, a rebuild of a lost index
prefix, and a caller asking for an id's whole history are proportional. Under the provider's
published list prices at the time of writing the payload is a few dollars a month at a million
runs a day. Per-object metadata charges are not published.

| Signal | Threshold | Then |
|---|---|---|
| permanent records | about 100 million | a full enumeration exceeds a day; plan compaction or sharding before the next format change |
| entries under one id | about 100,000 | use the limit on `Runs` |
| completed runs a day | 1–5 million | partition archive work |
| oldest due marker | growing across a day | add archive workers |

**Purging one resource's records** is offline only: stop the fleet, use a key issued for the
purge, delete the id's entries, its runs' compact records and histories, and its children's
entries under other parents, then revoke the key. A deleted compact record no longer excludes its
version, which is safe only because no process is running. Resource ids are embedded in permanent
keys, so they should not carry data that may have to be erased. No purge tool is built here.

## UX

| Surface | Today | Format 2 |
|---|---|---|
| `Runs(id)` | Can list a failed start | The runs that exist, oldest first, for good. An error, not a short list, when storage cannot be read. A limit returns the newest *n* |
| `WaitByID(id)` | Can resolve to a failed start; cost grows with history | A real run; cost independent of history |
| `Wait(version)` | Not-found once history expires | The outcome, for good |
| `Children`, `ActiveChildren` | Phantoms; a GET per child ever started; empty once the parent is archived | Exact; unaffected by the parent's archival |
| Cancelling or finishing a parent | No stated guarantee | A stale owner can still add a child afterwards |
| `Start` failing before its commit is sent | The id is held for the stale age | A distinct aborted-START error, and the id is free. If the abort could not be stored either, the storage error, which says how long the id may be held |
| `Start` aborted by another, having stalled | Cannot happen; it commits over a reaped lock | The same aborted-START error |
| `Start` that cannot be reconciled | An error with no version | Unknown, carrying the version; resolve with `Wait(version)` before retrying |
| `Wait(version)` on an aborted or excluded START | not-found | A distinct error for each |
| `History` before a missing record is rebuilt | a read error | *History unavailable* |
| A FINISH that lost to another | Can record its own outcome | The committed outcome, typed when the winner is local |
| A waiting run | Six writes a minute | None |
| A run with invalid ownership | Taken over on expiry | Left alone and reported until an operator releases it |
| Starting against a bucket in another format | Undefined | Refuses, naming the format found |
| Upgrading the format | Rolling | **A maintenance window**, sized by the bucket's history |

## Verification

### Regression tests, each with a negative control

The control is the rule reverted in the editor, the test shown failing, and the rule restored.

| Area | Test | Control |
|---|---|---|
| Format record | Each row of the start-up table. Two workers initialize an empty prefix: one record. A lost create response. A prefix holding one object is never initialized | Create without the emptiness check; create unconditionally |
| Late requests | A format 1 manifest create replayed after conversion, for a version whose lock was deleted: refused | Delete locks before writing exclusion records |
| | A format 1 CAS and a format 1 conditional lock delete replayed after conversion: refused | Skip the rewrite of an already-unowned manifest; keep the lock body |
| | An actual format 1 lock create delivered after activation: the scan and a START both recognize it, the version is aborted and the resource is usable again. A resolution delayed past a new START does not delete the new lock. A body that is neither shape is reported and left. **Not owed:** the rule is not built, and the runbook covers it | Decode strictly, so the legacy lock is unreadable; delete it unconditionally |
| Single executor | A second `apply` stops on `MIGRATING`. A resume requires the identifier. A lost activation response | Unconditional `MIGRATING` write; treat a lost response as failure |
| Interruption | `apply` killed after each destructive step, then resumed: one final state; every `lease_epoch` equal to its source value | Increment in the conversion CAS |
| Conversion | History record to compact record, field by field; a record with no halt kind; a child of an archived parent gets its completion entry | Build relationships from links |
| | A version with both a retained terminal manifest and a history record keeps its manifest and gets a due marker; no compact record is attempted | Convert every history record |
| | A version with only an event, only a lock, only a link: excluded, never called aborted. The same version with a history record: a compact record | Abort cause on exclusion; skip the history check |
| | Missing lock recreated; stacked run at its qualified key; two live runs fatal with nothing written | Recreate unconditionally |
| | Rosters keep capacity and lose admissions; a queued run is admitted afterwards | Keep entries |
| | A run finished through the real format 1 FINISH path, its manifest retained, converted and verified: unowned, token and outcome unchanged | Leave ownership on terminal manifests: verification fails |
| | Experimental registrations: a missing counter, a counter below a node's epoch, an unknown record version, an exhausted epoch are each fatal before step 7; a surviving incarnation cannot renew afterwards | Keep the records unread |
| | A pending cancel and a consumed signal survive: applied once, not redelivered | — |
| Verification | Each fatal and each repairable finding blocks activation, from a destination built by hand and not by the conversion | — |
| | Each check fails in its reverse direction: an entry with no record, a marker with no manifest, a link to a finished child | Check forward only |
| | A destination with one source manifest removed, and one with a history-only run's compact record removed, every other record valid: activation refused. A compact record built from history passes with no token in the inventory | Verify from the destination only; require a token for every inventory entry |
| | A run settled between the inventory and `apply`: `apply` refuses to create `MIGRATING` until the recovery point and inventory are retaken, and the conversion then verifies | Skip the source check before step 7; reuse the first inventory |
| | Conversion interrupted and resumed on another machine, with a `generation` 2 manifest whose token regressed injected: activation is refused with no local report; and refused when no inventory can be established | Accept `generation` as evidence of the token |
| Ownership | Each row of the validity table; a violation is never claimed and does not stop the pass; `release` leaves the token alone, a mutation by the released holder is refused, and the next claim increments | Read owner with zero epoch as unowned; check `lease_epoch` alone in a mutation |
| | The liveness addendum's tests, minus its mixed-version group | As there |
| Old binary | A format 1 archive pass over format 2 terminal and compact records deletes nothing | Write the old `completed_at` |
| | A format 1 store against a format 2 bucket claims nothing by scan, reaps nothing, and cannot start over a held id; a run it starts on a free id is reported and unclaimed. Its version-addressed cancel of a pending run is pinned as a known gap | Bare-version lock body |
| Queues | Each row of the queue table | As in the liveness workstream |
| | Release, admission compensation and heartbeat each delayed across a replacement of the admission, separately: the successor stays admitted and renewable. A heartbeat commits and its response is dropped: the next renewal succeeds | Match on version and node name; match the last written timestamp |
| | A paused owner whose entry was reclaimed in a full queue does not put it back; the run keeps executing, and the unadmitted gauge and both counters move | Re-add a missing job without reading `capacity` |
| | A heartbeat finds its entry gone and is held before its roster CAS while FINISH flips the manifest and releases the roster: the finished run has no entry afterwards. The same with the re-admission landing first: FINISH's release removes it | Revalidate the owner tuple only; check the local acquisition once, outside the CAS |
| | A stale holder's heartbeat after a successor admitted the same run: the roster is unchanged, the successor renews, the stale holder stops at revalidation | Let the heartbeat upsert; re-attribute the entry to the caller |
| START | Each outcome; an abort that is not stored or not marked keeps the lock; Unknown keeps its lock, over a contradictory record too | Release the lock regardless; take a contradictory record for proof that nothing was committed |
| Abort | An aborter stopped after the record: the next reader writes the marker, then deletes the lock | Delete the lock on sight |
| FINISH | Competing finishers; fence before terminal; typed outcome before and after the local winner; the relinquish contract row by row | As in *FINISH outcome and recovery* |
| Discovery | A run finishing between the two listings; a child whose flip was refused stays active; a link whose child key holds an abort record is not a child; query errors; queries write nothing | Index first; entry before the flip; log and skip |
| Bounded `Runs`; `WaitByID` | Newest *n* across two types with active runs, deduplicated, oldest first, on both backends; locks listed once | List the prefix; call `ActiveRuns` then `Runs` |
| Archive | No manifest past the cutoff is read; a live run's marker survives; a marker over an empty key is kept and reported; a block of unprocessable markers does not stop later work | Bucket by day; delete the marker; stop at the first failure |
| History | Event absent: reconstructed and flagged. Event read fails: the error propagates. A reconstruction never replaces a record | Reconstruct on any error; write unconditionally |

`fake.S3` must first page its listings, refuse deletes for a configured key and prefix, and hold
a request to release it later.

**A suite-wide guard for P.** Policy cannot refuse an unconditional write, so the fake does: for
every format 2 test it fails any unconditional PUT or COPY under the permanent prefixes, `nodes/`,
`nodes-epoch` and `format`. A new write helper that forgets its condition then fails the suite.

### Storage verification

**The worker key is Allow-only.** It holds no bucket role, and its policy allows `ListBucket`
and `GetObject` on the bucket, `PutObject` bucket-wide, and `DeleteObject` only on the prefixes a
worker may empty, so a delete under a permanent prefix is refused for want of an allow. A `Deny`
is not a protection on this provider: one was measured not to override a bucket role (see *What
storage must provide*). Activation requires the probe's approval of the deployment bucket under
`FSM_PROBE_PROTECTIONS=require` from two regions; a reviewed policy is not a substitute.

`cmd/storageprobe` gains, leader-routed and from both regions: list-after-create and
list-after-delete; a key created in the far region listed here; pagination under concurrent
creates and deletes; byte order and `max-keys=1`; a DELETE under each permanent prefix with a
worker key, which must be denied; a request with a revoked key, which must be refused; and the
lifecycle configuration. It reports three failing verdicts, none of which permits activation: the
provider cannot do it, the bucket is not configured so, or the probe could not tell.

As built: the LIST checks run on every invocation; the key and lifecycle checks run under
`FSM_PROBE_PROTECTIONS=require`, because format 1 deletes under `runs/` and a bucket set up for
it cannot pass them. The probe writes nothing under a permanent prefix, and its deletes there
name a key that does not exist, so a bucket that fails to refuse one loses nothing.

Run on 2026-12-21, one process in each of two regions (90 ms best round trip, 7 ms clock skew)
against one Single-region bucket: 32 of 32 checks passed over 10 rounds, and 40 of 40 with
protections required. Create and `If-Match` exclusivity were each 10 of 10 simultaneous pairs;
the counter acknowledged 24 of 24 increments and ended on 24. The same bucket as Global, from
one machine, passed its 32 measurements and was not approved, on location type alone. The
bucket was made for the run and has been destroyed.

The two permanent single keys, `format` and `nodes-epoch`, hold real records and have no absent
key to name. At each the probe sends one request with the worker key: a conditional delete under
an ETag no object carries, which a bucket that allows it answers by refusing the precondition.
Refused for who sent it passes; a precondition failure, a not-found, a conflict or a success is
the bucket not configured so; anything else is inconclusive. It is sent only from a side where,
in the same run, the leader-routed conditional-delete check passed and a rehearsal of the very
request on an object of the probe's own was refused on its ETag and left the object intact.
Without both, nothing is sent and the check is inconclusive. A plain or a multi-object delete is
never sent at those keys, so *Verification*'s "refused a delete under each permanent prefix and
`format`" is measured for all three forms under the prefixes and for the conditional form on the
two keys; that the other two forms are refused on the keys rests on the policy denying the action
whatever headers it arrives with, as the measurement by hand saw. The lifecycle check covers both
keys, with `events/` and `archive-due/`.

An approval for format 2 means every protection check recorded a pass from both regions. One that
was skipped, not sent or not answered — a side with no key, a control that did not hold, a check
that did not run — withholds it under one of the three verdicts. The permanent prefixes and keys
are fixed in the probe from the object layout above; configuration may add a prefix and is
refused if it leaves one out. Requests that ask what a key is allowed are sent inside the store's
key prefix, where a correctly scoped key works: outside it a working key is refused as well, and
would read as revoked. As controls, the worker key must write and delete beside the permanent
prefixes, list under each of them and read each permanent key before a refused delete counts.

#### What the probe leaves

The probe deletes every object it wrote before it reports, whether the run was approved, refused,
lost its peer or was told to end by `SIGINT` or `SIGTERM`. A delete that goes unanswered is sent
again, and an object that could not be deleted is named in the output and in the report's
`left_behind`. A probe that is killed, by a second signal, `SIGKILL` or the loss of its machine,
deletes nothing and leaves no report; neither does one stopped by a platform that allows less time
than the cleanup needs, though the objects under the store's prefix go first. A run told to end sends nothing more and
gives the requests already out two seconds to finish; a write that takes longer, or one whose
answer was lost, may land after the cleanup.

What it can leave is under `fsm-probe/<run id>/` at the root of the bucket and, with protections
required, under `fsm-probe/<run id>/` inside the store's key prefix. No store reads either. But a
worker creates the format record only in a prefix that holds nothing at all (the start-up table),
so one left object there makes a new store refuse to start. Once no probe is running, delete what
is under both, with the probe's own key: the worker key need not be allowed to.

#### The probe report

Every run writes one JSON report, approved or not, to `FSM_PROBE_REPORT` or, with none given, to
`storageprobe-<run id>.<result>.json` in the working directory, where the result is
`approved-format-2`, `approved-deployment-only` or `not-approved`. Every run that begins leaves
one: a run whose peer was never ready stops there, and its report is `NOT APPROVED`, refused as
`INCONCLUSIVE`, with the peer's side unidentified. A run whose peer stops answering part-way is
refused as `INCONCLUSIVE` too: the checks still to come are not run, and the report holds those
that were. So is a run told to end by `SIGINT` or `SIGTERM`. Settings the probe refuses, no bucket name, or
an AWS configuration that cannot be loaded end it before there is a run to describe, with no
report; so does killing the process. A run whose report cannot be written exits non-zero whatever
it found, and nothing that reads as an approval is printed until the report is stored. The report is the record an activation keeps: it names the bucket, the
keys by role and fingerprint, the prefix and the build, so an approval can be matched to the
bucket and the worker key it was given for. It approves that bucket as it was during the run, with
those keys and that prefix, and nothing else. The tests of the report run the probe against
`fake.S3`; they show what the probe records, never what a bucket does.

A report approves only when the probe on both sides was built with `go build` from one clean
commit. `go run` records no commit, and a checkout with uncommitted changes, an untracked file
included, records one that is not what ran; either leaves the result without a known origin, so
the run is refused as `INCONCLUSIVE`, as it is when the two sides are different builds, name
different buckets, key prefixes or permanent prefixes, sign with different keys in the same role,
or carry one region label. The checks still run and are reported in full. No access key id or secret is written: each side replaces every credential it holds
with `[redacted]` in whatever it prints, answers, writes or exits with, in every field, before it
leaves that side, since the other cannot recognise a credential it does not hold. A side refuses
to start when a variable it reads holds one of its credentials, naming the variable and not the
value, or when its endpoint carries a user or password. If a field of `sides` arrives redacted all
the same, the run is refused as `INCONCLUSIVE`, naming the field: what it said is gone, and two
redacted fields that read alike are no match. The probe can only recognise the credentials it was
given: any other secret put in a setting is written as it is.

What a side says of itself is asked once, and describes one process. Each process of the probe
mints a random instance id when it starts and puts it on every answer, and the driver compares
every answer from the far side to the first. If another process answers, because the peer was
restarted or replaced or because two machines share its address, the run is refused once as
`INCONCLUSIVE`, naming the step it was seen in; the checks still run and are reported, and
`replaced` records what took over, as that process describes itself. That is for the reader and
approves nothing, and a first process that answers again does not undo it. A peer built before
instance ids existed names no process, and its run is refused the same way. A request that got no
answer names no process and is judged as silence, not as a replacement.

Each side retrieves its credentials once, when it starts, and signs every request with those, so
the key a report fingerprints is the key that was used. They are pinned rather than watched for a
change because a watch would have to cover every request, and the SDK refreshes between requests
unseen. Credentials that expire during a run are not refreshed: its requests are refused, and it
is not approved. Start both processes with credentials that will outlast the run.

A key is identified by a fingerprint: the first 16 hex digits of the SHA-256 of its access key id,
taken from the credential the probe signs with. 64 bits is far more than it takes to tell apart
every key that will ever be issued, and short enough to compare by eye. Nothing is derived from a
secret. To check which worker key a report is about, recompute it from the id:

```sh
printf %s "$ACCESS_KEY_ID" | sha256sum | cut -c1-16
```

Schema `fsm.storageprobe.report/v1`. Verdicts are the printed strings: `PASS`, `FAIL`,
`NOT-CONFIGURED`, `INCONCLUSIVE`.

| Field | Meaning |
|---|---|
| `schema` | The report's shape. Removing or renaming a field changes it |
| `result` | `NOT APPROVED`; `APPROVED: cross-region deployment only, not storage format 2`; or `APPROVED: storage format 2` |
| `approves_format_2` | **The activation gate.** True only when `approves` is `storage format 2`. A script deciding on activation reads this and nothing else |
| `approves_deployment` | Whether the bucket may be deployed across regions, on today's format or on format 2: true when there is no refusal. It does not permit activation |
| `approves` | `nothing`; `cross-region deployment on today's storage format`; or `storage format 2`. Only the last permits activation, and only a run with `FSM_PROBE_PROTECTIONS=require` and no unproven protection can say it |
| `refusals` | Every reason the run is not approved, one line each, naming its verdict. Empty when approved |
| `does_not_establish` | What the report must not be read as showing, by what it approves |
| `run` | The run: `id`; `label`, the operator's `FSM_PROBE_LABEL`, one line of at most 200 bytes; `started` and `finished`, UTC, from the driver's clock; `mode`; `rounds`; `burst`; `lead_ms`; `abort_ms`; `protections`; `key_prefix`; `permanent_prefixes`; `run_prefix`, where the probe's own objects went |
| `sides` | The two sides, the driver first, each as it described itself: `identified`, false for a side that never did, whose region is then all that is known: its other text fields read `unknown`, and `modified`, `permanent_prefixes` and `keys` are null; `instance`, the process that said it; `region`; `bucket`; `endpoint`; `location_constraint`; `key_prefix`; `permanent_prefixes`; `revision`, `revision_time` and `modified` from the build, with `go` the toolchain; `keys`, by role (`probe`, `worker`, `revoked`), each with whether it was `given` and its fingerprint, `access_key_id_sha256_prefix` |
| `replaced` | Empty, or the first change of the far side's process, which is also a refusal: `region`; `during`, the check or step it was seen in; `instance_before` and `instance_after`, the latter empty for a process that names none; and `replaced_by`, the process that took over, in the shape of a side, with `identified` false if it never said |
| `location_type` | The eligibility check, in the shape of a check |
| `checks` | Every check in the order it ran. `name`; `kind`: `verification`, `protection`, `control` (an unrouted run, which decides nothing) or `eligibility`; `counted`, whether it decides the result; `verdict` and its `meaning`; `detail`; `findings`, each with a `class` of `broken`, `misconfigured` or `unanswered`, what it is `about` and its `text`; `notes`, for a check that does not sort its observations; `controls`; `measures` |
| `controls` | What a protection check established before trusting a refusal, each with a `name`, whether it `held` and what it `saw`. One that held is recorded too. The revocation check has none |
| `measures` | The numbers behind a check that injects a failure: for the counter, increments sent and acknowledged per side, the writes nobody answered, the highest acknowledged value, the final counter and the abort in milliseconds; for the ambiguous write, how many were interrupted, landed, were left untouched or finished first |
| `left_behind` | Each object the run wrote and could not delete. Empty when it left the bucket as it found it |
| `summary` | `counted` and `uncounted`, the checks by verdict; `unproven`, each protection with no recorded pass from a side, which are also refusals |

### Benchmark acceptance

Nothing is run for this RFC. On an eligible bucket from its region, format 2 against `main`:
START at 3 writes with p50 no worse than #59's measurement; FINISH p50 to the flip within 10%;
idle writes per run-minute at zero; `WaitByID` on one type with 10,000 finished runs at 2 LISTs
and 1 GET; an archive pass reading one manifest per run due; LIST latency; and a timed `apply`
and `verify` on a copy of the real bucket, which sets the window.

## Implementation Plan

Each row is one or more pull requests, reviewable alone, updating the documents they touch. As of
2026-12-24:

| Row | State |
|---|---|
| 1 | Merged: #73; #84, the probe's report; #87, on how a missing answer is reported; #100, follow-ups to it; #119, no approval for a location the probe does not know; #136, none for a versioned bucket. The two-region run against a real bucket was made on 2026-12-21 (*Storage verification*). |
| 2 | Merged: #71, the acquisition model, and #75, execution registration |
| 3 | Merged: #72, the design note; #80, #81, #83, #85, #86, #88 and #89 |
| 4 | Merged: #92, and #91, the design note |
| 5 | Merged: #104, without the legacy-lock rule (*Ownership*), and #121, which stops a node's runs before its registration expires unrenewed. The design note, #95, was closed unmerged: the code replaces it |
| 5b | Merged: #110 |
| 6 | In review: #124, the abort, and #125, the START outcomes. Design note: #122, open. The shared schema's review, #115, was closed unmerged: this RFC and the code record what it settled |
| 7 | Merged: #96. In review: #126, the order a claim pass scans types in. The design note, #93, was closed unmerged: the code replaces it |
| 8 | Merged: #105. The design note, #101, was closed unmerged: the code replaces it |
| 9 | Merged: #97, the BoltDB archive; #103, readers of a compact record; #117, a run's last response at its FINISH; #120, not-found for a result nothing records; #111, the archive pass; #116, history reconstruction. The design note, #94, was closed unmerged: the code replaces it |
| 10 to 12 | Not started |

#99, #106 and #133, all merged, only repair tests and belong to no row. Neither does #107, merged, by which
`New` copies the configured queues.

| # | Pull request | Kind | Depends on |
|---|---|---|---|
| 1 | `storageprobe` LIST, key-scoped delete denial (measured by hand; automated here), revocation and lifecycle checks; `fake.S3` pagination, denial and held requests | independent | — |
| 2 | Local execution identity: identified reservations, the running registration until return, owned → deferred in one step, queue release by identity as far as one process can check it. #71 and #75. The durable half of queue identity is row 5b | independent fix | — |
| 3 | FINISH outcome, local precedence and recovery. Design note first | independent fix | 2 |
| 4 | The format record and fresh-prefix initialization. After v0.1.0 is tagged | format 2 | — |
| 5 | Epoch-based ownership: the validity table, the lock body, `generation`. The legacy-lock rule was planned here and not built. Owned by the liveness workstream | format 2 | 2, 4 |
| 5b | Durable queue admission identity: the entry's shape, checked admission, compensation, release and heartbeat, no re-add over capacity. Owned by the liveness workstream | format 2 | 2, 4 |
| 6 | Permanent occupation: abort arbitration, START outcomes. Reuses #59's concurrent writes and tests. Starts after the shared schema of rows 4, 5 and 5b is reviewed together | format 2 | 4, 5, 5b |
| 7 | Committed discovery: resource entry at FINISH, child completion and link eviction, read paths, query error propagation | format 2 | 3, 4 |
| 8 | Bounded `Runs` on both backends | format 2 | 7 |
| 9 | Archive: stamped markers, compaction in place, history reconstruction, progress. Design note first | format 2 | 3, 4, 7 |
| 10 | Administrative `settle`. `release` is accepted but may be left out to reduce work; without it a run in an invalid ownership state stays reported and unclaimed until `settle` ends it | format 2 | 5, 9 |
| 11 | The migration tool, the source inventory and independent verification, the runbook. **Required: every format 1 lock converted or removed** before activation, a runbook step by which an operator finds and removes one that lands after it (*Ownership*), and the tool's own definition of the format 1 records. Its format 1 fixtures are `testdata/format1.json`, written by v0.1.0's store; there is no nested module. The liveness workstream supplies the ownership conversion rules and fixtures | migration | 4–10 |
| 12 | Release: the generation becomes 2, in a release that can run a migrated bucket. Approved jointly, after the storage, migration, recovery, correctness and performance checks pass | release | all above |

**Who defines the shared records.** This workstream owns the format record, permanent START
occupation, the discovery entries and queries, archive, administrative settlement, the migration
tool and the runbook. The liveness workstream proposes the lock message, the manifest's
`generation` and ownership fields, and the admission identity. The three are one schema and are
reviewed together before row 6.

**Two lines.** v0.1.0 is tagged at `8a8dac6`, after rows 1 to 3 apart from #84. `release/v0.1`
starts there, for fixes to format 1; work on v0.1.x has stopped, and no further release of it is
planned. `main` is tagged
v0.2.0-alpha.0 just after, so that a module update does not move a user of `main` to v0.1.x, and
from row 4 on it is format 2.

**How development stays safe without a compatibility path.** Format 2 is built in the existing
object store, one row at a time, and reached through `New` like any other version. What keeps it
from real data:

| Risk | What stops it |
|---|---|
| A build of `main` runs on a format 1 bucket | It finds objects and no record, and refuses |
| A build of `main` runs on another build's layout | The generation differs, and it refuses. This holds only if every pull request that changes what is stored takes a number no other layout has had |
| A bucket from before the release passes as format 2 | Its generation is a development one, which the release refuses |
| v0.1.x runs on a bucket of `main`'s | Nothing in code: the prefix must be one no older worker can write to. A check is deferred (#102, closed unmerged) |

What this costs, and is accepted:

- **No release can be cut from `main` for a user with format 1 data** until the migration tool
  exists. A fix such a user needs would mean taking `release/v0.1` up again.
- **A pre-release of `main` cannot be upgraded from.** Its buckets are thrown away.

No binary ever chooses a format at run time. Row 12 sets the generation to 2 and removes the
development warning; there is no constructor to switch and no second store to delete. The migration
tool reads format 1 with readers of its own, taken from v0.1. A production bucket meets format 2
only after rows 4–11 are complete.

**Made unnecessary.** The liveness plan's expand release, sentinel, mixed-format claim rules and
tests. A transitional runtime release. An intermediate optimization of the legacy model, which is
why #59 stays held.

**Documents this would supersede or change**, when approved, not now: the base RFC's key schema,
Run Leasing, START, FINISH, archive and lifecycle-backstop sections; the liveness addendum's
*Which rule governs a run*, *Rollout* and mixed-version tests; the distributed-execution
addendum's query resolution; `CLAUDE.md`'s architecture map and its upgrade notes; the README's
parent-and-child and deployment sections.

## Decisions

### Resolved

| | Decision |
|---|---|
| Migration | Offline, in place, one tool, one executor, shared with node liveness. No mixed-format operation, no online preparation, no abandon |
| Window | As long as a complete, independently verified conversion takes |
| Format | An explicit record, read at start-up; workers fail closed |
| Archived runs | Every history record becomes a compact record with its entries |
| Way back | The recovery point only. Forward only once an upgraded worker has run |
| Model | Manifest authority; permanent occupation; entry before the flip; newest-first keys; locks first |
| Children | Permanent, built from the child's own record; completion entry after the flip, then the link removed |
| Archive | Markers ordered by completion stamp; `completion_stamp` is approximate |
| Ownership | Node epochs only; invalid states are never claimed; the counter stays; `lease_epoch` preserved |
| Conflicting owners | Reported, never chosen. Cancelled online, else settled by an operator |
| Unreconstructable history | Excluded with its uncertainty recorded; never called aborted |
| Permanent-key protection | Fail closed; no override |
| Bounded `Runs`; offline purge; scale thresholds | Approved as specified |
| Unknown START; parent cancellation; FINISH; #59; names | As decided in earlier rounds |

### Decided on 2026-12-20

| | Decision |
|---|---|
| Late archive deletes | Accepted, with a quiet period of about an hour before the stop |
| Queue order after cutover | None is promised |
| Administrative `release` | Accepted; may be scoped out of the first delivery |
| Overwrite protection | **No object lock.** The suite-wide guard plus detection. Object lock was measured: it makes an overwrite recoverable but keeps a version for every rewrite, can only be enabled at bucket creation, and cannot be turned off. A periodic bucket snapshot is the fallback if recoverability is wanted later |
| Key revocation and LIST completeness | Probe both before implementation starts |

### Decided on 2026-12-21

| | Decision |
|---|---|
| Row 2 | #71 carries the acquisition model and #75 the execution registration (the liveness review's A4). The liveness workstream does not build a second one |
| Relinquishing | One step from owned to deferred, a checked release, and no redispatch here until the run's goroutine has returned and the retry hold has passed |
| Incomplete protection checks | Withhold approval, exactly as a failed one does |

### Accepted on 2026-12-21, from revision 7

| | Decision |
|---|---|
| `lease_epoch` | Preserved through conversion and through administrative `release`; incremented only by an acquisition |
| Queue guarantee | A durable admission identity as its own change (row 5b). Execution capacity is a soft limit |
| A live owner that lost its admission | Keeps executing. It may be admitted again only as a new admission, never from a heartbeat and never beside a successor's entry. Unadmitted execution is measured |
| Verification across a machine change | An independent source inventory, bound to the migration identifier and kept with the recovery point, checked in both directions; no activation without it |
| Late format 1 locks | The narrow legacy-lock rule; malformed data fails closed. **Replaced on 2026-12-23:** the rule is not built, and the runbook covers such a lock (below) |
| Shared records | Discovery owns the format record; liveness proposes the lock message, `generation`, the ownership fields and the admission identity; reviewed together before row 6 |
| Activation | Approved jointly |

### Decided on 2026-12-22

By JP, relayed by the lead, on the questions row 4's design note asked.

| | Decision |
|---|---|
| Releases | v0.1.0 first, from `main`; then format 2 in place on `main`. Row 4 starts before this amendment is written |
| Second read of the record after a listing that is not empty | Yes |
| Deadline on the start-up check | The longer of the lease timeout and the lease-release timeout |
| Development generation | From 1001, a new number for every change to what is stored; 2 reserved for the release. How they are numbered was decided later, below |
| `ErrStorageFormat` | Exported |
| A format record that is empty or does not parse | An ordinary error, never "no record". Decided after the others; it was a permanent refusal before |
| v0.1.x and the record | Deferred. No v0.1.1 is planned. #102, which refuses to start if a record exists and starts as before if the read fails, was closed unmerged on 2026-12-23. The design of the cutover (row 11) decides |
| A pre-release tag on `main` after v0.1.0 | Yes: v0.2.0-alpha.0 |

Left to row 11's runbook: the wording of the stopped-fleet requirement, the probe's approval of a
fresh bucket, how a mistaken record is removed, and the order of the probe and the first worker.

### Decided on 2026-12-22 and 23

By JP, relayed by the lead. None has a comment or review of JP's on GitHub; *Recorded in* is where the
decision is written down, or built.

| | Decision | Recorded in |
|---|---|---|
| Numbering generations | "Assign generations in merge order, never reusing a generation previously assigned to a different storage layout, including unmerged branches." | *The storage format record*; `CLAUDE.md`, with #124, in review |
| Schema of the abort record | `RunState` 5 and manifest field 35. It carries `generation` and the completion stamp | Built in #124, in review |
| The compact record | Keeps `generation`, `queue` and `exclusive` | Built in #111, merged |
| `completed_at` | Reserved, in row 9 | Built in #111, merged |
| Reconstructed history | Marked by `HistoryEvent` field 3, an enum: `HistoryOrigin origin` | Built in #116, merged |
| A proto field that names a state or a kind | An enum with an `UNSPECIFIED` zero, never a bool. Decided on 2026-12-23 | Here; first applied in #116, merged |
| Names for a START that failed | `ErrStartAborted` and `StartUnknownError`; `aborted` and `unknown` over the RPC | #122, open; built in #124 and #125, in review |
| A START whose manifest create fails | Aborts its version at once, and does not try the create again | #122; built in #125, in review |
| Which failed STARTs leave an abort record | Every one that fails after its first write was sent | #122; built in #125, in review |
| `Cancel` and `SendSignal` for an aborted version | `ErrFsmNotFound`. Only `Start` and `Wait` answer `ErrStartAborted` | #122; built in #124, in review |
| A halted run's `RunResult` | The last response it recorded, on both backends, before and after archival | Built in #117, merged |
| `RunResult` of a run nothing is recorded of | `ErrFsmNotFound` | Built in #120, merged |
| A node that cannot renew its registration | Stops its own runs once the registration goes unrenewed, a tenth of the lease timeout before it expires. A renewal that succeeds after that deadline extends nothing: the node registers again, at a new epoch. The stop was decided on 2026-12-22; the late renewal is from review of #121 | Built in #121, merged |
| A transition's COMPLETE | Retried until it is recorded, and nothing starts after the transition until then. A transition that fails for good without a halt is recorded as a CANCEL. Decided on 2026-12-23 | #143, in review |
| A cancel after the last transition | Too late, and the finisher reads no sentinel. "cancel on a fsm that's completed all transitions to me means 'too late'". Decided on 2026-12-23 | #143, in review |
| A cancel accepted while transitions are left | Survives a takeover: the next owner reads the sentinel once, when it dispatches the run. Decided on 2026-12-23 | #151, a draft |
| The same on BoltDB | A durable cancel marker on the ACTIVE entry. Decided on 2026-12-23 | Here; not started |
| Queue capacity | An entry is tied to its owner's node registration and the roster has no heartbeat (option F). `DrainTimeout` says how long a stopped run may take to return, and one that takes longer is reported. Decided on 2026-12-23 | #147 and #148, in review |
| Fewer requests for a run | FINISH stops writing the history record, which the archive pass writes, and the owner keeps the ETags of its manifest and lock in memory. Removing the FINISH event separately, and a single child link, were considered and dropped. Decided on 2026-12-23 | Here; one pull request after those in review, not started |
| The list of signals a run left unread | Stays best effort: a signal accepted as the run finishes may be missing from it | #127, open; the wording in #131, open |
| The same, when the listing itself fails | Documented, not changed: once the listing's own attempts have failed, the FINISH is recorded with an empty list and a warning | #131, open |
| A format 1 lock that lands after activation | The legacy-lock rule is not built. Row 11's runbook has an operator find and remove such a lock. "Runbook is good here and it's very unlikely for this to happen during the migration IMO." Decided on 2026-12-23 | Here; the step is owed by row 11 |
| v0.1.x | Work has stopped, and no v0.1.1 is planned. #98, #102, #108 and #114 were closed unmerged on 2026-12-23 | Row 4's design note, on `main` |

### Answered

- **A listing from Tigris carries `KeyCount` and `IsTruncated` on every page**, an empty prefix's
  included, and names a continuation token exactly when there is more. Measured on 2026-12-22 over 120
  listing pages a run, on one Single-region bucket (`docs/notes/bucket-answers.md`).

- **Tigris steps over delete markers in a listing.** 1,200 deleted keys in a row cost no page, and no
  page was short or empty while saying there was more. A create-if-absent over a deleted key succeeds.
  Measured on 2026-12-23 on one versioned Single-region bucket (the same note).
- **A snapshot-enabled bucket is not one to run fsm on.** On Tigris that is a versioned bucket: every
  overwrite and delete keeps the old bytes, and Tigris documents object expiration as not supported
  there. An idle node alone adds about 10,000 versions a day.

### Open

Nothing.
