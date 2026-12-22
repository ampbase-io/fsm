# Row 6: permanent START occupation

Design for row 6 of the plan in
[the commit and discovery reference](../rfc-object-storage-commit-and-discovery-reference.md).
A run version is used once: either a START commits it, or an *abort record* at `runs/<version>` says
that no START ever will. The record's fields were settled in the shared schema review (#115).

> **Before any migration is activated, row 11 must add the legacy-lock rule.** Row 6 does not build it.
> Without it, a late format 1 lock landing in a migrated bucket blocks its id for good (§9, 2).

The code will be a draft on top of the stack (#92, #96, #105, #104, #110, #111, #116). Function names
below are those of that stack. What is said to be measured was run on #110 at `8c4cb026`; the rest is
by reading.

## 1. What is wrong today

**A stalled START can commit after its lock was given away.** A claim scan deletes a lock that names
no manifest once the version is two lease timeouts old. Nothing stops the starter from creating the
manifest later. It then has a run with no lock, beside whichever run took the resource.

**A START that committed can say it failed.** `adoptRunManifest` uses the manifest's owner to decide
whether the START succeeded. The owner only says whose lease it is. Measured, with the manifest's
create landing and its answer lost:

| What happens before the starter reads back | Owned START | Unowned START (queued, RPC) |
|---|---|---|
| **The S3 client sends the create again and gets a 412** | | |
| nothing | success | success |
| a peer claims the run (owned: after fencing the starter) | **`ErrLeaseLost`** | success |
| a peer finishes the run | **`AlreadyRunningError`**, naming its own version | **`AlreadyRunningError`**, the same |
| **The create is not sent again** | | |
| any of the three | a plain storage error, without a version | the same |

`main` has the same code and by reading gives the same answers. The caller is told that a committed
run failed. If it starts again after the first run finished, the work is done twice.

**A START that failed before its manifest blocks its id** for two lease timeouts, and its caller is
not told whether a run exists.

## 2. The abort record

| Field | Value |
|---|---|
| `status` | `RUN_STATE_ABORTED` = 5, new |
| `resource_type`, `resource_id`, `action` | the starter's own, or from the lock's key |
| `run_version`, `parent` | the starter's own, or from the lock's body |
| `generation` | this build's |
| `completion_stamp` | the aborter's clock in Unix seconds. It names the record's marker, `archive-due/<stamp>/<version>` |
| `error` | why, for an operator |
| `abort_cause`, 35, new | by its starter, or by a reader of its lock. A third value, excluded at migration, is reserved for row 11 |

It has no owner, no `lease_epoch`, no request and no queue. It is created with `If-None-Match` and
never written again.

`RunState` is part of the RPC API, so clients can see the new value in its enum. No query returns it.

## 3. How a record at `runs/<version>` is read

Everything reads through `getManifest`, which will sort what it read before any caller sees it:

| Read | `getManifest` returns |
|---|---|
| names another run, or none | `errManifestMismatch`, as now, renamed for the wider use below |
| `ABORTED`, by a starter or a reader | `errStartAborted`, with the record |
| `ABORTED`, by any other cause | the same error as a misnamed manifest. An excluded version may have run, so it must never be reported as safe to start again. Row 11 adds its own answer with the first such record |
| `PENDING`, `RUNNING`, `COMPLETE`, `ARCHIVED` | the manifest |
| **any other status** | the same error as a misnamed manifest |

The misnamed manifest's error is reused because #104 already answers it in the two places where a new
error would do harm. A scan reports it as a violation, skips that lock and goes on, where any other
error stops every claim of the resource type. An owner's write reads it again a few times and then
gives the run up, where a plain storage error would run the transition again without end.

So a caller that does not know about aborts gets an error and not a live run. `errStartAborted` does
**not** match `ErrFsmNotFound`: code that takes "no manifest" for "a START in progress" must not take
an abort for one.

`claimable` checks separately that the status is `PENDING` or `RUNNING`. It is asked again on every
attempt of a claim's write, so it is the last gate.

| Caller | On an abort record |
|---|---|
| claim scan (`resolveLock`), START over a held lock (`takeLock`) | completes the abort (§4). Never claims |
| `ActiveRuns`, `Runs`, `ListActive`, `Active` | leaves it out. Writes nothing |
| `Children`, `ActiveChildren` | leaves it out |
| `Wait` | returns `ErrStartAborted` at once |
| `Cancel`, `SendSignal`, `History`, `RunResult` | as for a version with no run: `ErrFsmNotFound` |
| `WithRunAfter` | the dependent run starts, as it does today when the run it waits for is unknown |
| every manifest write (`casManifest`) | refused |
| archive pass | §4 |

### Which run a lock names

`readLock` compares a lock's key with the one rebuilt from the manifest. That needs `queue` and
`exclusive`, which an abort record does not have. So for an abort record, and before aborting anything:

- the **version** is the lock body's `run_version`. An unqualified key does not hold one;
- if the key has a version suffix, it must equal the body's;
- the record's type, id and action must equal the key's.

A lock that contradicts itself or its record is an error to a query. A scan reports it as a violation
and leaves it: aborting on it could occupy another run's version.

## 4. Aborting

Done by a claim scan, or by a START that finds the lock held, when the holder has no record and its
version is older than two lease timeouts, as today. Age is only the reason to try: the conditional
create decides.

| # | Write | A crash after it leaves | Repaired by |
|---|---|---|---|
| 1 | create the abort record at `runs/<version>` | record and lock, no marker | the next reader of the lock, from step 2 |
| 2 | create the marker at **the stored record's** `completion_stamp` | record, marker and lock | the next reader of the lock |
| 3 | delete the lock under the ETag that was read | nothing | |

- **Step 1 refused:** read the key. A manifest means the START committed, and the lock is its own. An
  abort record means another aborter won: go on from step 2 with its stamp and not one's own, so any
  number of aborters write one marker.
- **Step 1 failed or unanswered, or the key reads empty or unusable:** stop and leave the lock.
- **Step 2 or 3 failed:** the lock stays. A scan goes on to the next lock; a START returns the error.

**The archive pass**, once the marker is due: if the record's stamp is the marker's, delete the
version's events and, for a child, its link, then the marker. If it is another, delete only the
marker. The record stays for good.

## 5. The outcomes of a START

| Outcome | When | `Start` returns | Lock |
|---|---|---|---|
| **Committed** | the key holds this run's manifest, **whoever owns it and whatever its status** | the version, no error | the run's |
| **Aborted** | the key holds an abort record | `ErrStartAborted`, with the cause. Safe to start again | released; **kept** until the marker is written |
| **Not started** | another run holds the lock; or it failed before the manifest's create was sent, and the abort record could not be confirmed | `AlreadyRunningError`, or the cause. Safe to start again | another's, or kept |
| **Unknown** | **the manifest's create was sent**, and the key cannot be read, or reads empty or unusable | `*StartUnknownError`, with the version | kept |

**Committed is not the same as owned.** The lease is installed only when the manifest names the
registration this START captured, at its first lease epoch, that registration is still current, and
the run is not finished. Otherwise the START succeeds with no lease. Its dispatch here is then
refused, as for a START that loses its registration today, and the run belongs to whoever has it.

**The steps:**

1. Create the lock. If that fails, read it. A lock that names this version is this START's, and it goes
   on. One that names another run is answered as today, but if this START's own create was not answered
   it first creates an abort record: the late lock could land once the other run has released its own.
2. Create the event and, for a child, the link, **together** (from #59). Both must have returned,
   whatever the first one's result, before anything else is sent.
3. Create the manifest: the commit.

**Any other failure is settled the same way, in all three steps.** That includes a lock that reads as
absent or cannot be read, since its create may still land. The version is then occupied already, so
the next START to meet that lock clears it at once instead of waiting for it to grow old. A failure in
step 1 leaves no event or link, so a record whose marker is missing there costs nothing.

- *The manifest's create was refused (412):* read the key and answer from the table.
- *Anything else:* create an abort record. If that is acknowledged, Aborted: a create that is still on
  its way can no longer land. If not, read the key and answer from the table. Only step 3 can end in
  Unknown: before it, nothing was sent that could commit the run.

**An aborted starter** then does what §4 does, with its own deletes in the middle: the marker at the
stored record's stamp, its event and link, the lock. If the marker's write fails it stops there and
keeps the lock, which is what brings the next reader to write it. If a delete fails it still releases
the lock, since the marker brings the archive pass.

**A request that is never answered.** A START already runs on a context detached from the caller's
(`objectStore.record`), and nothing bounds it, so a hung create blocks `Start` for good. Row 6 bounds
steps 1 to 3 by one lease timeout together. What follows gets time of its own, `leaseReleaseTimeout`
for each of the read of the lock, the abort's create, the read that decides, and the cleanup: an abort
that hangs must not use up the read that would have found the run committed.

**Shutdown.** `Close` waits for STARTs in flight, but for `leaseReleaseTimeout` in all, which one that
is stuck can outlast. The node is then left to its lease and not fenced, as today for any write in
flight. If the process exits, the START has stopped between two writes, and a scan settles it (§4).

**Over the RPC.** From `Start`, Aborted is `aborted`, and Unknown is `unknown` with the version in a
detail, as `already_exists` carries it now. From `Wait`, an aborted version is `aborted` as well. It
has to be named there: `Wait` reports an error it does not know as `unavailable`, and a client would
ask for ever.

**BoltDB** commits a START in one transaction, so it has only Committed and Not started. Nothing
changes there.

## 6. Requests

| | Now | Row 6 |
|---|---|---|
| START that succeeds | 3 PUT (child: 4) | the same; a child's in 3 round trips and not 4 |
| Create refused, manifest is there | + 1 GET | the same |
| Any other failure | nothing more | + 1 PUT that settles it, or + 1 PUT and 1 GET |
| Aborted by its starter | | after that: 1 PUT, 1 DELETE (child: 2), then 1 GET and 1 DELETE for the lock |
| Lock create failed or unanswered | nothing more | + 1 GET |
| Scan over an abandoned lock | 2 GET, 1 DELETE | 2 GET, 2 PUT, 1 DELETE, once per abandoned START |
| Idle | | no change |

The code asserts these on the fake.

## 7. Acceptance criteria and their tests

The first five are JP's. The sixth and seventh are from the review of #115. Every test is shown to
fail first.

| # | Criterion | Test |
|---|---|---|
| 1 | Claims allow only `PENDING` and `RUNNING`; unknown states fail closed (an allow-list) | Every `RunState`, and two numbers that are none, met on the scan and on a conflict of the claim's own write. Only two are claimed |
| 2 | Aborted STARTs are invisible to discovery and never dispatched or adopted; abort records are recognized before ordinary manifest and lock validation, and are never executed or exposed as committed runs | One abort record against every caller in §3 |
| 3 | Abort cleanup is idempotent and uses the persisted `completion_stamp` | Stop after each of the three writes, and have a second aborter with another clock finish: one marker, at the first one's stamp. Two aborters at once |
| 4 | `RUN_STATE_ABORTED` = 5, abort cause at 35; the record keeps `generation` and `completion_stamp` | The stored record, by each cause |
| 5 | A claim pass does not claim an abort record; a queued run's abort record does not fail `Runs` or `ActiveRuns` | Each reproduced on the stack first |
| 6 | A committed START stays committed whoever owns it since; an abort record is recognized before an unowned START's success | The table of §1, all rows, owned and unowned. An abort record at the version, for an unowned START |
| 7 | A lock's version comes from its body, and its key's suffix is checked when there is one | Unqualified and qualified locks; a suffix that disagrees with the body; a record of another id. Nothing is written for a contradiction |

Also:

- **The stalled starter:** its create is held while a scan aborts it and a second START takes the
  resource. The first gets `ErrStartAborted`, and one run exists.
- **Each START write**, failed, unanswered and refused in turn, for the outcome, the lock and what is
  left over. This includes the abort's own create, unanswered and landing after the read.
- **A create that is never answered:** `Start` returns within its bound, with a settled outcome.
- **The lock's create is unanswered** and lands after the START has given up: the next START takes the
  id.
- **The same lock landing behind another run's**, after that run finished: the id is not blocked.
- **Storage down from step 1 on:** Not started, never Unknown.
- **The abort's create hangs** over a manifest that did land: Committed, not Unknown.
- **A record with an unknown status or cause** on the scan costs no other run its claim. Met by its
  owner,
  the transition does not run again.
- **The starter's marker fails:** the lock is kept, and the next scan finishes the abort.
- **The event is refused while the link is in flight:** nothing is deleted or released until it lands.
- **A step 2 write unanswered, landing after the cleanup:** its version holds an abort record.
- **`Wait` over the RPC** on an aborted version answers `aborted`; a record of another cause is an
  error.
- **The archive pass** over an abort record, stopped after each delete; a surplus marker.
- **#59's tests**: the crash at each write, the barrier, and any subset of the inert writes landing.

## 8. How it is split

- **6a: the record.** The two fields, §3, §4, the archive branch, a START that meets an abort record,
  and
  `ErrStartAborted` with its RPC code from `Start` and `Wait`. It changes what is stored, so it takes
  the next generation after row 9. After it, a stalled
  START can no longer commit over a lock that was given away.
- **6b: the outcomes.** The rest of §5: settling a failed create, abort by the starter, cleaning up, the
  bounds, the concurrent writes, and `StartUnknownError` with its RPC code. It stores nothing 6a did not
  define. Its first failing tests are
  the table of §1.

## 9. Where the reference left a choice

1. **A START that fails in step 1 or 2 writes an abort record too.** The reference has it delete its
   event
   and link and release its lock, with no record ("Not started"). But a write that was not answered can
   land after the delete. The offline sweep removes only what names an abort, exclusion or compact
   record, so nothing would ever collect it, and a late link would cost every `Children` of that parent
   a read for good. The same START may also have been aborted by a scan already, and releasing the lock
   would then strand a record without a marker. The price is two more writes and one permanent small
   record per failed START.
2. **The legacy lock** (a bare version as the body) is left to row 11. It can only come from a format 1
   create that lands in a migrated bucket. Nothing converts a bucket before then, so there is none to
   resolve, but **a migration must not be activated without it**: today such a body is a violation that
   no START can get past.
3. **`WithRunAfter` an aborted run** starts the dependent run. That is today's behaviour for a run that
   does not exist.

## 10. Decided

JP decided all four on 2026-12-22, as recommended:

1. The names are `ErrStartAborted` and `StartUnknownError`, and `aborted` and `unknown` over the RPC.
2. A START whose manifest create fails aborts its version at once and does not try the create again.
   The S3 client has already retried, and an aborted START is safe to repeat.
3. Every START that fails after its first write was sent writes an abort record (§9, 1). This goes
   beyond the reference: there is one path instead of two, and nothing is left that no pass can find.
4. `Cancel` and `SendSignal` return `ErrFsmNotFound` for an aborted version: to them there is no run to
   act on. Only `Start` and `Wait` return `ErrStartAborted`.

## 11. Not checked

- Nothing here is built. The design was reviewed three times locally; the fixes from the last pass were
  not reviewed again.
- Anything on a real bucket. Both conditional creates rest on `If-None-Match` being exclusive, which
  `cmd/storageprobe` checks.
- The archive branch against row 9's code as restacked. I read #116 at `9c978c07`.
