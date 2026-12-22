# Row 3 design note: FINISH outcome, local precedence and recovery

|              |                                                                                  |
|--------------|----------------------------------------------------------------------------------|
| **For**      | Row 3 of the [commit and discovery RFC](../rfc-object-storage-commit-and-discovery.md)'s implementation plan; reference section *FINISH outcome and recovery* |
| **Status**   | Design accepted by the owner on 2026-12-21; the code stage follows in its own pull requests. Written against `main` at `5fad496`, where row 2 is merged (#71, #75) with RFC revision 7 (#76) |
| **Read at**  | `main` at `5fad496` (#66 to #68, #71, #73, #75 to #77 merged). PR 64 at `a6a4cb5`, read-only |
| **Consumer** | `ampbase-io/ampbase` at `72266b2`, read-only                                     |

**Summary.** #66 and #67 already deliver three of the four finisher rows and most of local
precedence. What is missing is the fourth row: a FINISH that cannot be confirmed keeps its lease
and is retried in place without bound, finalizers included, and is never offered to a peer or
reconciled with what it may have committed (defect 7). Row 2 is merged: #71 (the
acquisition) and #75 (the lease state machine and the execution registration). §4 says what
row 3 builds from it.

| Decision | State |
|---|---|
| Does row 3 carry a slice of row 2? | **Ruled: no.** Row 2 is merged; row 3 builds on it |
| BoltDB waiters after a failed FINISH (§5) | **Ruled: no change in row 3.** ampbase does not use BoltDB |
| A later waiter gets the reconstructed outcome when the attempt could read nothing (§2) | **Accepted**, on the ground that no ampbase caller depends on a typed `Wait` error (§7). Test 16 pins it |
| No local claim until the goroutine has returned and the retry has passed (§3) | **Accepted by the owner**; merged as lease states (#75), in RFC revision 7 |
| First review, P1: the winner after the heartbeat has ended its lease | **Answered in §1**, tests 17 and 18 |
| First review, P2: the roster ETag does not refuse a late release | **Claim withdrawn, §3**, test 19 |
| Cross review, P1: a failed settle must not relinquish a live execution | **Answered in §1** (who may relinquish), test 20 |
| Cross review, P2: section 4 on the merged lease states | **Done, §4.** No new state or event |
| Second review, P1: a failed cancellation FINISH can relinquish an executing run | The same finding. **Answered in §1**, test 20 |
| Second review, P1: a resume into the finisher loses the response in History | **Reproduced on `main`. Answered in §3**; part of row 3. Tests 5 and 21 |
| Second review, P2: a FINISH that cannot be serialized bypasses recovery | **Reproduced on both backends. Answered in §1**, tests 22 and 23 |
| A correction of my own: the finisher is retried in place on `main` | **§1, Unconfirmed row.** Found while reproducing; an earlier revision said the opposite |
| How long the relinquishing node waits before it retries a FINISH | **Decided by the owner, 2026-12-21:** `finishRetryInterval`, one heartbeat period randomized ±50% (5 to 15 s at the defaults), not growing (§3) |
| Owner's review, P1: a failure after the commit can repeat the finalizers | **Reproduced on `main`. Answered in §1** (after a confirmed FINISH), test 24 |
| A FINISH that still cannot be marshalled after the sanitizing writer | **Decided by the owner, 2026-12-21:** the finisher relinquishes on `resumeRetryInterval` and returns `ErrLeaseLost` (§1) |
| The unrecorded-halt and compensation hazard (§7, last row) | **Decided by the owner: tracked as its own plan item, not part of row 3, and a blocker for production rollout** |

## 1. The finisher table against `main`

All four observations are made in one place, `objstore_store.go:appendFinish`: the local guard
(`holds(token)`), then the `casManifest` mutation, which checks the fence, then the terminal state.

| Row | Observed at | `main` does | Row 3 changes |
|---|---|---|---|
| **Superseded** | `holds(token)` is false, or `objstore_lease.go:checkFence` fails inside the CAS. The fence already precedes the terminal check | `advance(token, leaseLost)`, which changes only this acquisition's slot; returns `ErrLeaseLost`; `fsm.go:execute` stops the run with no outcome | The missing test for the order |
| **Winner** | The CAS succeeds, or the mutation finds `manifestTerminal(m)` with `EndEventKey` equal to its own key (`errManifestNoChange`, #66) | `advance(token, leaseLost)`, `completeFinish` (typed outcome), publish done, `cleanUpFinished` with its own event | Unchanged, plus one new way in: an unconfirmed attempt that re-enters the table. **The winner is known by its event key and never needs the slot** (below) |
| **Loser** | The mutation finds a terminal manifest naming another key: `errRunSettled` | Returns before `completeFinish`, the publish and `cleanUpFinished`, so nothing is published and no history is written. **The lease stays held.** `interceptor.go:retry` takes `errRunSettled` for a plain error and runs the finisher again, finalizers included, until the heartbeat meets the terminal manifest and stops the run | Its local verdict first, then `leaseLost` on its own slot and, if that changed it, its roster entry (§3, waiters before the roster). `retry` treats `errRunSettled` as permanent and `execute` as a stop, like `ErrLeaseLost`: no retry, no outcome, no metric. `interceptor.go:canceller` stops on it too, where today it logs and runs the next transition |
| **Unconfirmed** | Any other error from the event PUT or the CAS: a failed GET, a failed PUT whose re-read fails, exhausted CAS retries | Returns the error **holding the lease**, and the finisher is **retried in place**: `builder.go:End` wraps it in `interceptor.go:retry`, which retries a plain error without bound, 100 ms to 5 s apart. Each retry runs the finalizers again and appends a FINISH under a new event key. Measured on `5fad496` with the manifest PUT failing: seven finalizer runs in 3 s, lease held, goroutine live. The run is never offered to a peer, and an attempt whose CAS did commit is a loser to its own next retry. *An earlier revision said the finisher is not retried and the run sits idle under its lease. That was wrong; I had not run it* | **Reconcile, then relinquish** (steps below), then return `ErrLeaseLost` wrapping the cause, as `SetRunning` already does for a start it could not record; `retry` treats that as permanent, so the in-place retry ends. A reconciling read that meets a terminal manifest **re-enters this table**: its own key makes it the winner, another key the loser |

Three details the table relies on:

- `errRunStarted` (a settle refused because the run started) is **not** unconfirmed. The slot
  belongs to the executing goroutine; `objstore_cancel.go:cancelOwnedRun` keeps returning nil.
- `ErrFsmNotFound` at FINISH drops the slot at once and returns `errRunSettled` (#89). Only a
  finished run's manifest is ever deleted, so this FINISH is a loser whose winner was archived
  first. *An earlier revision kept it returning nil. That was wrong: the run loop reads a nil as
  this execution's own outcome (§3), and observed one.*
- #71 stopped the two writes to a terminal manifest that `442b76a` still made
  (`TestTerminalLeaseMetadata`): `extendLeases` returns `errRunSettled` and raises `leaseLost`,
  `releaseLease` returns `errManifestNoChange`. `releaseLease` returns nothing, so its caller
  cannot tell that it met a finished run; row 3 needs that (§4, R4).

**The winner does not hold the slot (first review, P1).** The heartbeat ends the lease of any run
whose manifest is terminal (`leaseLost`: executing → unwinding), so it can land between a
committed FINISH and its confirmation. #71's description says "a retry observing its own committed FINISH can still complete cleanup". That holds for
a retry inside `casManifest` (the SDK resends the PUT, gets 412, the manifest is re-read): the
mutation tests the key before `holds(token)`, and nothing after the CAS consults the slot. It does
not hold when that re-read fails: `casManifest` returns the GET error as permanent and
`appendFinish` returns it. That is the unconfirmed row. An earlier revision of this note made its
re-entry depend on the lease still being held, which the heartbeat defeats. Corrected:

| | |
|---|---|
| What identifies the winner | Only the manifest: `manifestTerminal(m)` and `m.EndEventKey` equal to this attempt's event key (one FINISH event version per attempt). Never the slot, `holds(token)` or the node name |
| Where it is observed | Inside the FINISH CAS (`errManifestNoChange`), or in the unconfirmed row's reconciling read, which runs **whether or not the slot is still this attempt's** |
| What the winner may do with no slot | `completeFinish` on the `*runFinish` that `beginFinish` gave it (the attempt holds it, not the lease table); publish done; `cleanUpFinished` with its own event: lock by `deleteUnchanged`, cancel sentinel, history, roster entry by version and node name |
| What it may not do | Write the manifest; change a slot that is not its token's (`advance` ignores an event from another acquisition); arm a retry |
| Why the roster release is safe then | A terminal run is not claimable, so no successor admission exists. A claim pass's transient admission of it is compensated by that pass |

**Who may relinquish (cross review, P1).** `appendFinish` has two kinds of caller on one
acquisition: the run's own goroutine (the finisher), and a settle of a run that never started
(`run.unstarted`: `cancelOwnedRun` from the cancel sweep, or under `cancelPending`). The sweep's
settle and the goroutine can overlap. Verified on `5fad496`:

1. A run is held by token T and waits for its runner (a delay, a runner queue, a claim not yet
   dispatched). Slot `leaseHeld`, manifest PENDING.
2. A cancel sentinel arrives. `sweepCancellations` finds no registered run (`cancelRunning`
   false) and calls `cancelOwnedRun(T)`: `holds(T)` is true, the manifest reads PENDING, and a
   settle FINISH is built on T.
3. The runner fires: `beginExecution(T)` (held → executing), `register`, then `SetRunning`.
4. The settle's `appendFinish` passes `holds(T)`, since executing is held, and fails before its
   CAS decides anything: the event PUT fails, or the manifest GET or PUT inside `casManifest`.
5. An earlier revision then raised `releaseBegun` for any caller: executing → releasing-unwinding.
   The live execution loses its lease mid-run and its manifest is handed to peers, for a failure
   that was never its own. Had the settle's CAS run, `errRunStarted` would have refused it.

`main` returns the settle's error and leaves the lease alone, which is right. The rule: **only
the run's own goroutine relinquishes on an unconfirmed FINISH; a settle never raises
`releaseBegun`.** Nothing is stranded by that. The sweep's settle leaves the lease with the
runner it was waiting for and the sentinel for the next sweep, and `cancelPending` already
releases the claim it took for the purpose (`releaseLease(ctx, token, 0)`, from `leaseHeld`).

| Caller | Slot when the FINISH fails | Recovery |
|---|---|---|
| Finisher | `leaseExecuting` | `releaseBegun` → `leaseReleasingUnwinding`; the release CAS is the reconciling read. Not finished, or unreadable: roster release, retry timer, `ErrLeaseLost`. Lost: roster release, no timer. Won: neither; the roster entry is left to `cleanUpFinished` (§3) |
| Finisher | `leaseUnwinding` (the heartbeat or a fence ended the lease) | A reconciling GET only |
| Settle | `leaseHeld` | A reconciling GET only. The error is returned and the slot is unchanged |
| Settle | `leaseExecuting` (the race above) | A reconciling GET only. The slot is unchanged and the execution continues |

Whatever the caller, the read decides: terminal with its own key is the winner, terminal with
another key the loser, not terminal leaves the row above as written, and a read that fails is a
give-up (test 16; a finisher still does its roster release and arms its retry). A give-up whose
FINISH had in fact committed leaves cleanup to the existing repairs: `acquireRunLock` reaps a
terminal run's lock, History answers from the terminal manifest, the roster entry lapses, waiters
poll for want of a done.

**Failures before `appendFinish` (second review, P2).** `objstore_store.go:record` marshals the
event before it dispatches on the type, so a FINISH that does not serialize never reaches
`appendFinish`. Reproduced on `5fad496` with a halt whose message is not valid UTF-8
(`Abort(errors.New("bad \xff bytes"))`): `proto.Marshal` fails with "string field contains
invalid UTF-8", the lease stays held, and, because of the in-place retry, the finisher and its
finalizers run again every 100 ms to 5 s without end. BoltDB fails the same way at
`store.go:record` and its waiters block. The CANCEL for that halt fails first, for the same
reason, and `canceller` logs it and goes on.

| | Disposition | Why |
|---|---|---|
| The cause that is reachable | **Sanitize at the one writer.** `fsm.go:RunErr.stamp` writes `strings.ToValidUTF8(e.Err.Error(), "\uFFFD")`; `retry`'s ERROR event, which writes `err.Error()` itself, uses the same helper | The message is the only consumer-controlled string on a CANCEL or FINISH that storage has not already accepted: id, type, action and state went through START, signal IDs through their own events, and the response is bytes. One writer, both backends, and the recorded halt of §7's hazard becomes recordable too. The typed outcome a local waiter gets is untouched; a reconstructed one differs only in the replaced bytes |
| Any other failure before the event PUT | **Not unconfirmed.** Nothing was written, so there is nothing to reconcile. The finisher relinquishes with `resumeRetryInterval` and returns `ErrLeaseLost`; a settle returns the error | It is deterministic, like a resume that cannot decode, and takes that path's interval: a retry in place, or at the short FINISH interval, fails identically each time and runs the finalizers each time. Ten lease timeouts per node, with an ERROR line, is the bound until a deploy fixes it |
| BoltDB | The sanitizing fix covers it. A residual marshal failure keeps today's in-place retry | It has no lease to give back; §5's ruling stands |

Not chosen: settling with a substituted error. It would hide a defect behind a made-up outcome,
and the sanitizing writer already removes the one reachable cause.

**After a confirmed FINISH (owner's review, P1).** The rule: **once a FINISH is confirmed, in its
CAS or by the reconciling read, nothing returns an error to the finisher.** The run has its
outcome, and an error would reach `interceptor.go:retry`, which answers one by running the
finalizers again. `main` breaks the rule in one place: `cleanUpFinished` returns the history
write's error. Reproduced on `5967a3a` with the history PUT failing: the finalizers ran twice, and
the run metric was never observed: the lease had ended at the flip, so the second attempt stopped
with `ErrLeaseLost`. Every
cleanup step that fails is logged and counted (`fsm.run.cleanup.failures`, by step), the steps
after it still run, and the repair is the one that already serves a crash at that point:

| Step | What repairs it | Until then |
|---|---|---|
| Lock | `acquireRunLock`, when a start meets a lock whose holder is terminal, and the lock scan behind the claim pass and `Active` (`reapTerminalLock`) | While the manifest exists nothing is blocked: a start reaps the lock and proceeds, provided its own delete works. **Once the archive loop has reaped the manifest, a start is refused** as already running until a lock scan removes the lock (below) |
| Cancel sentinel | Only the archive loop (`reapRun`), after `ArchiveRetention` (seven days by default) | Inert, but every heartbeat sweep lists it |
| History record | Only the archive loop: `ensureHistory` rebuilds it from the terminal manifest and the FINISH event before `reapRun` deletes anything. **Nothing rewrites it sooner** | `History` and `RunResult` answer from the terminal manifest. A reader of `history/` objects themselves does not see the run. If the FINISH event is gone too the record cannot be rebuilt, and `reapRun` skips the run on every pass rather than delete it |
| Roster entry | `reclaimStaleJobs`, on any node's next admission or heartbeat of that queue once the entry is a lease timeout old | The queue runs one short of its capacity, and no `pending` event wakes a peer |

**A lock that outlives its manifest.** An earlier revision said a leftover lock never blocks a start.
That holds only while the manifest exists. `reapRun` does not delete locks, and `takeLock` reads a
lock with no manifest as a holder still mid-start, so it answers `AlreadyRunningError` and leaves the
lock alone. No start or later archive pass clears it. Only `resolveLock`, in a lock scan, does, once
the run version is older than two lease timeouts, which any run past the default retention is.

| | |
|---|---|
| How a run gets there | The lock has to survive every scan from the FINISH to the reap, seven days by default: its deletes keep failing, or no worker has the resource type registered. One claim pass with a working delete removes it while the manifest is there |
| What removes it | Any lock scan that covers it: a claim pass on a node with the type registered, `Active`, `ActiveRuns`, `ListActive`. A refused start does not trigger one |
| How long a start is refused | At most until the node's own next claim pass: `claimInterval`, half a lease timeout, jittered ±25%, so 11 to 19 s at the defaults. Measured from a manager's creation: 12.6 to 18.6 s over 24 runs. A start needs its FSM registered, so the node it is made on scans that type itself. While the delete keeps failing the refusal has no end |
| Which runs | Those whose lock key is the resource's. A queued run that stacks has a key of its own and blocks nobody |
| Since when | It predates the pull request that made cleanup failures return nothing (#85): `main` at `8751cd1` only logged a failed lock delete too, and behaves the same |

Row 3 does not fix it.

BoltDB has no such step: its FINISH is one bolt transaction, and what follows the commit is an
in-memory commit that cannot fail.

## 2. Local outcome precedence

| Waiter's situation | Answer | Where |
|---|---|---|
| A local FINISH has been confirmed the winner | Its original `RunErr`, by identity | `objstore_store.go:WaitRun` → `localFinish` returns `finishDone` before any GET |
| Terminal manifest, a local attempt still in flight | Wait one poll for that attempt's verdict | `localFinish` returns `finishInFlight` |
| Terminal manifest, no local attempt holds the key | `recordedRunErr(manifest)` | `finishUnknown` |
| A local attempt lost | Never its own outcome | `completeFinish` is reached only on the winner path |

**The state** is `objectStore.finishes` (`runFinish{pending, err}` under `finishMu`, #67): per run,
the count of local attempts not yet decided and, once one wins, its typed outcome. It is not
derivable, because the manifest keeps only the triple. `error.go:outcomeError` rebuilds a library
error of the right kind from the message: the consumer's wrapped sentinel is gone, and a
`HandoffError` loses `NewFSM`. It is not redundant with the lease table, which forgets a run at
the flip, before a waiter can ask. BoltDB's equivalent is the memdb row (`runSnapshot.Error`,
written in the FINISH transaction).

Row 3 keeps this state as #67 left it and changes two things around it:

1. The unconfirmed attempt's re-entry runs **inside** `appendFinish`, before the deferred
   `settleFinish`. An attempt whose CAS landed and whose confirmation failed still ends as
   `finishDone` with its typed outcome when the reconciling read succeeds, slot or no slot (§1).
2. If nothing can be read, the attempt gives up and the entry is removed. A later waiter then gets
   the reconstructed outcome even though this process wrote the winning event. I read "no local
   operation holds the winning event key" as allowing that: the operation has ended. Keeping the
   outcome keyed by event key would close it, at the cost of a second per-run map; I do not
   propose it. **The ground for accepting this** is that no ampbase caller reads a typed error
   from `Wait` (§7, first row). A consumer that did would see the kind and message but not its
   own wrapped sentinel, in this one case. Test 16 pins the behaviour so a change to it is seen.

Eviction (`evictSettledFinish`, 4,096 entries), a restart and another node all fall back to the
manifest. That is today's contract and stays.

## 3. Relinquishing

"The existing failed-resume path" is `ForgetRun`, which since #71 is
`releaseLease(ctx, token, retryAfter)`. As built (#83) that is two halves, and the finisher's
unconfirmed FINISH calls them itself, because what it learns from the first decides the second:
`releaseManifest` raises `releaseBegun` and clears the owner, or hands back the terminal manifest it
meets; `endRelease` frees the roster entry and then the slot, with the retry timer unless the run
is finished.

| Operation | `main` at `5fad496` | Left for row 3 |
|---|---|---|
| Lease slot: owned → not claimable here | `advance(token, releaseBegun)`: held → releasing, executing → releasing-unwinding, in one critical section and before any release I/O. `releaseEnded` and `executionEnded` each end their own half, in either order (`leaseState.on`, `TestLeaseStateTransitions`) | Nothing |
| Manifest release | Terminal: no write. Otherwise the fence, then `owner_node` and `lease_expiry` cleared. A failed release leaves the manifest naming this node; `claimable` takes it back once the slot is free, and peers take it at `lease_expiry` | Hand the terminal manifest back to the caller |
| Queue entry | `releaseQueued` by version and node name, before `releaseEnded`. `refreshOwnedJobs` rechecks `holds(token)`, so a heartbeat does not put a released entry back | Nothing. Durable identity is plan row 5b |
| Redispatch here | `reserveClaim` refuses every state but `leaseFree`, so the run is not claimed here until its goroutine has returned and the release has ended. `Manager.beginExecution` precedes `register`; `register` refuses a second goroutine (BoltDB's only guard); a refused registration goes back through `ForgetRun` | Nothing |

**Waiters come before the roster (owner's code review of #83).** A waiter that meets a terminal
manifest holds for a local attempt still in flight (§2), so an attempt whose verdict is known must
not make a roster write first: a slow one would hold the waiter to its deadline. In #83 as first
written the whole release ran before the verdict, roster included, and a reconciled winner did
exactly that. The order now:

| End | Before the roster write | Who frees the roster entry |
|---|---|---|
| Winner, by its CAS or by the reconciling read | The typed outcome and done; then the lock, the sentinel and the history record, whether or not those succeed. A reconciled winner ends its release with `releaseEnded` alone | `cleanUpFinished`, once |
| Loser, by its CAS or by the reconciling read | Its local finish is settled (`decided`), so a waiter is answered from the manifest | The loser: `endSettled`, or `endRelease` |
| Given back, or given up | The same | `endRelease` |
| Manifest missing | The same, though `WaitRun` does not ask about local attempts there | `endSettled` |

`reconcileFinish` compares the event key and picks the end; the release code does not know who won.
The loser told by its CAS had this delay on `main` too, from #81.

**What protects a successor's admission (first review, P2).** An earlier revision said a release that lands
late is refused by the roster's ETag. That was wrong and is withdrawn. `admitQueued` treats a job
this node already owns as admitted and returns `errQueueNoChange`: the re-admission writes
nothing, the ETag does not move, and a release PUT still in flight after its caller's deadline
lands against it and removes the entry the new acquisition relies on. `removeOwnedJob` matches
version and node name, which both acquisitions share.

- **Protected, process-locally only:** the slot is in a releasing state from before the release I/O
  until `releaseQueued` returns, and `reserveClaim` refuses it. This process cannot admit
  the run again while its own release call is still running. A reconciled winner's slot leaves the
  releasing state before its roster write; a finished run is not claimable, so nothing admits it.
- **Not protected on today's format:** a release request that outlives its call, and a second
  process under the same node name. The new acquisition then holds the lease with no roster
  entry until its next `heartbeatQueues`, where `refreshOwnedJobs` re-adds a missing job; until
  then the queue can admit one run over capacity. Closing it needs a durable admission identity
  on the roster entry, which RFC revision 7 makes plan row 5b. Row 3 does not attempt it.

**When the slot comes free, and the retry interval.** After a finisher's unconfirmed FINISH the
slot is `leaseReleasingUnwinding`. A local claim needs both `executionEnded` (the goroutine
returns, right after `appendFinish`) and `releaseEnded` (the retry timer). The timer is therefore
what paces the local retry: without it this node would claim the run on its next pass, run the
finalizers and fail the same FINISH, for as long as the fault lasts. Peers are never held back.

The owner has decided the interval is shorter than the failed-resume one, and jittered. Proposed:
`finishRetryInterval`, **one heartbeat period, randomized ±50%** (5 to 15 s at the defaults), as
the first `NextBackOff` of `backoff.NewExponentialBackOff` with `WithInitialInterval(heartbeatPeriod)`
and `WithRandomizationFactor(0.5)`. A failed resume keeps `resumeRetryInterval`: that failure is
deterministic.

| What bounds it | |
|---|---|
| From below | `casManifest` already retries inside the call, 50 ms to 2 s (`retryBackoff`). The hold has to be several times that to be a new attempt and not the same blip |
| From above | The lease timeout, 30 s. A crashed owner costs its peers one lease timeout; a live one that failed a FINISH should cost about no more. The hold plus the wait for the next claim pass (`claimInterval`, half a lease timeout, or a wakeup) lands near that |
| Cost of each retry | One claim CAS, the finalizers again (§7) and one FINISH attempt, per run per interval. The count is not capped: a run nobody retries is stranded |
| Why it does not grow | Each retry is a new acquisition, so a growing series needs a per-run counter that outlives the slot: state beside the lease table, which I do not propose. Peers retry with no hold at all, so growth here would not bound the total either |

After a relinquish the next claimant resumes from the manifest: completed transitions are skipped
(`store.go:resumeAt`), the finisher runs, so **finalizers run again**. The halting transition
runs again only when its halt was never recorded (§8, item 5).

**What a relinquish costs a queued run.** It gives up its queue slot with its lease, and is admitted
again like any other run. If another run takes the slot first, a run whose only remaining work is
its finalizers and FINISH waits behind that whole run. This is as designed, since holding a slot
for a run nobody owns would stall the queue, and it is untested.

**The run metric in the give-up case.** When the FINISH did commit and the reconciling read fails
too, no node records the run metric: this node stops with `ErrLeaseLost`, and every other node
finds the run already terminal. A crash between the flip and the metric loses it the same way.

**The run metric behind a stop.** A different loss, in which the node does know it won. The FINISH
ends the lease before the run's goroutine returns, so a heartbeat pass in between finds an executing
run without a lease; `cancelUnleased` stops it, and `execute` took that stop over the recorded
FINISH and returned before the metric. A shutdown at the same point does it on BoltDB too. It
predates #81, #83 and #85. #89 has `execute` disregard a stop once the
finisher has returned without error, and logs a lost lease where the heartbeat finds it, so a
finished run is no longer logged as one.

That rests on one invariant: **a nil from the finisher means this execution's FINISH is the run's
outcome.** The stores keep it, not the run loop: `objstore_store.go:appendFinish` returns nil only
when the manifest names this event's key, and `store.go:record` only when its transaction archived
the run under this event. The owner's review of #89 found the object backend breaking it when the
manifest is missing, and BoltDB broke it for a stale FINISH; both return `errRunSettled` in #89.
Its cost is the same direction as the rest of the table: a winner that cannot learn it won, because
its manifest was archived before it could look, or because a bolt commit reported a failure and
took effect, is observed by nobody.

**The response across a resume (second review, P1).** Reproduced on `5fad496`, with an ordinary
takeover between the last COMPLETE and the FINISH: `RunResult` returns `{"Status":"ok"}` (from
the manifest's `latest_response`) and History's FINISH carries an empty response.
`fsm.go:resumeOne` decodes `resource.response` into `W` for the handlers and never calls
`request.setResponse`; `interceptor.go:finisher` copies `req.response` into the FINISH event.
Once the manifest is archived, `objstore_store.go:RunResult` and BoltDB's both answer from
History (`responseFromHistory`), so the result is then lost. The defect predates row 3, but a
relinquished FINISH always resumes straight into the finisher, so row 3 makes it routine and
**carries the fix**: `resumeOne` sets the request's response from the resumed bytes. It is shared
code; BoltDB has the same hole after a restart between those two events (`store.go` folds the
response at `resumedState`).

## 4. What row 3 builds on

Row 2 is merged: #71 (the acquisition) and #75 (the lease state machine and the execution
registration). A slot's whole state is one `leaseState`, and every change is an event through
`leaseState.on`, applied by `advance(token, event)`, which ignores an event from another
acquisition or one the state has no use for.

| | Row 3 needs | On `main` at `5fad496` | Row 3 adds |
|---|---|---|---|
| R1 | The execution's identity on the run; authority by it at each append | `Run.token` (a `fenceable`), `acquisitionFor(run)`; `holds(token)` before and inside each CAS; the epoch is `token.leaseEpoch` | |
| R2 | End only one's own lease | `advance(token, leaseLost)`: held → free, executing → unwinding | Raises it for the loser and for a missing manifest |
| R3 | Relinquish in one step, reporting whether this caller did it, and the queue | `advance(token, releaseBegun)` (`beginRelease`); `token.queue` | Raises it only from the finisher (§1) |
| R4 | A release that writes nothing to a terminal manifest, with the retry timer armed after both releases | `releaseLease(ctx, token, retryAfter)` | **The terminal manifest handed back** (it returns nothing at `5fad496`; `releaseManifest` in #83), and the reconciling GET for a caller that may not release |
| R5 | Queue release tied to the acquisition | Process-local only (§3) | Nothing. Durable identity is row 5b |
| R6 | One execution per run per process | `Manager.beginExecution` / `register` / `deregister` / `endExecution`; the view `executionHolder` | |
| R7 | No local claim until the goroutine has returned and the retry has passed | The states `leaseUnwinding`, `leaseReleasing`, `leaseReleasingUnwinding` | Passes `finishRetryInterval` as `retryAfter` |
| R8 | Heartbeat and release never write a terminal manifest | Yes (#71) | A slot assertion in test 14 |
| R9 | The loser's lease and roster entry; the unconfirmed row, its reconciliation and its caller rule; the lease when the manifest is missing at FINISH; the stop on `errRunSettled` in `retry`, `execute` and `canceller`; the response on resume; the sanitized message | No. All three paths return with the lease as it was | All of it |

The event each finisher row raises:

| Row | Event | Slot | Why |
|---|---|---|---|
| Superseded | `leaseLost` (on `main`) | executing → unwinding | Another node owns the run |
| Winner | `leaseLost` at the flip (on `main`) | executing → unwinding; held → free for a settle | The winner needs no slot (§1) |
| Loser | `leaseLost`. If it changed the slot, the roster release for `token.queue` | The same | "Finished" is one of `leaseLost`'s documented causes. Not `releaseBegun`: a terminal manifest has nothing to release and no retry to pace. A loser that passes the fence shares its token with the winner (`TestTerminalDispatch`), whose own roster release is idempotent with this one |
| Manifest missing | `leaseLost` | The same | Today the lease waits for the next heartbeat |
| Unconfirmed, finisher | `releaseBegun`, then `releaseEnded` on the timer | executing → releasing-unwinding → free once both have ended | §1, §3 |
| Unconfirmed, finisher, then found finished | `releaseBegun`, then `releaseEnded` with no timer: at once for the winner, after the roster release for a loser | executing → releasing-unwinding → unwinding | A finished run has no retry to pace (§3) |
| Unconfirmed, settle | None | Unchanged | §1 |

**Row 3 adds no state and no event.** Its one rule about the machine is who may raise
`releaseBegun` from `appendFinish`, and `run.unstarted` already tells the two callers apart.

Row 3 owns R9, the last column, and tests 1 to 6, 12, 13 and 15 to 24. Already on `main`: 7, 11,
14 and the local half of 9 (`TestStaleAcquisition`, `TestStaleLeaseCleanup`,
`TestTerminalLeaseMetadata`) and 10 (`execution_registration_test.go`). Row 3 adds what they
leave: test 8's "claims it again and finishes it", test 9's "lapses at the roster timeout", and
the slot assertion in 14.

## 5. BoltDB and the object backend

| | Both backends | Object backend only |
|---|---|---|
| Finisher table | A FINISH that is refused or not recorded stops the run with no outcome and no run metric (`fsm.go:execute`) | The four rows themselves. BoltDB has no fence and no competing writer: `store.go:record` is one transaction |
| Precedence | `Wait` in the finishing process returns the original error by identity | `finishes` and the in-flight state. BoltDB reads the memdb row |
| Relinquish | Registration refuses a second execution of one version. BoltDB needs it too: the resume function `End` returns walks `store.go:Active`, which lists runs that are executing | Slot, manifest release, queue entry, re-claim |
| Recovery | None added on BoltDB | Heartbeat drops a slot whose manifest is terminal |

One BoltDB behaviour is left as it is and should be a conscious choice: a FINISH whose bolt
transaction fails leaves the memdb row RUNNING, so waiters block until the process restarts and
resumes the run. `ForgetRun` would unblock them with not-found, which is a false answer for a run
that will be resumed. I propose no change; a bounded retry of the bolt FINISH would be a separate
small pull request.

## 6. Tests

`runBackends` where the table above says both; otherwise the lease harness on `fake.S3`. Each
control is the named rule reverted in the editor, the test seen failing, the rule restored.

| # | Test | Control |
|---|---|---|
| 1 | **Fence before terminal.** A peer takes the run over and finishes it. The first owner's FINISH returns `ErrLeaseLost`, not `errRunSettled`; it publishes nothing and the history record is the peer's | Check terminal before the fence in `appendFinish` |
| 2 | **Winner after a lost response.** Exists: `TestLostFinishResponse` | Drop the key-equality case |
| 3 | **Loser.** A FINISH that meets a manifest naming another event: no done published, history's last event is the winner's, the manifest is byte-equal, the loser's slot is not held, the roster has no entry for it, and a heartbeat pass makes no PUT | Return `errRunSettled` without dropping the slot |
| 4 | **Loser, through the Manager.** The run goroutine stops; one run metric is observed, the winner's; `Wait` returns the winner's outcome | Remove `errRunSettled` from the stop case in `execute` |
| 5 | **Unconfirmed, not committed.** The manifest PUT fails at FINISH. The append returns `ErrLeaseLost`; the slot is `leaseReleasingUnwinding`; the manifest is unowned and not terminal; a peer claims at once, runs the finalizers and finishes; a waiter on the first node gets the peer's outcome. The first node ran its finalizers once: no retry in place. The run's last response is in `RunResult` and in History's FINISH, before and after the manifest is archived | Return the error with the lease held; drop `setResponse` from `resumeOne` |
| 6 | **Unconfirmed, committed: re-entry.** The CAS lands, its response is lost and the confirming read fails. The release meets the terminal manifest: done is published, history is written from this event, `Wait` returns the original error by identity, and the manifest is byte-equal after the release | Clear the owner without the terminal check |
| 7 | **Owned → releasing in one step.** From inside the release CAS (`SetPrePut`), `reserveClaim` for the same version is refused | End the lease first and take the slot after |
| 8 | **Failed manifest release.** The manifest still names this node. No claim here until both `executionEnded` and `releaseEnded`; after both, this node claims it again at the next epoch and finishes it. An older acquisition's timer does not free a later one's slot | Free the slot on `executionEnded` alone |
| 9 | **Queue entry.** A relinquish removes the entry. With the roster release held, a local claim pass does not re-admit the run. A failed release lapses at the roster timeout | Free the slot before the roster release returns; let the heartbeat refresh a releasing slot |
| 10 | **Redispatch refused** (both backends). A transition blocks; a second dispatch of the version runs no body; `Cancel` still reaches the first; the registry is empty after the first returns. On the object backend, with the manifest made claimable under the running goroutine, a claim pass makes no PUT for the run until the goroutine returns, and claims it on the pass after | Register unconditionally; claim without regard to the registration |
| 11 | **Captured authority.** This node releases a run and claims it again while the first execution is still returning. The first execution's append returns `ErrLeaseLost` and writes no event object | Look the epoch up by version at append time |
| 12 | **Typed outcome before and after the local winner** (both backends for the first clause). `Wait` returns the original error by identity while the winner's cleanup is held and after it returns. With only a loser in flight, and with no local attempt, it returns the reconstructed outcome of the same kind, never the loser's | Call `completeFinish` on the loser path; skip the in-flight wait |
| 13 | **What repeats.** Across a relinquish, finalizers run once more, completed transitions do not, a transition whose halt was recorded does not, one whose halt was not recorded does | Pins the documented contract; no rule to revert |
| 14 | **Heartbeat on a terminal manifest** drops the slot and writes nothing | Remove the terminal check from `extendLeases` |
| 15 | **A mid-run append that meets a terminal manifest** stops the run before the next transition | Log and continue in `canceller` |
| 16 | **Give-up, then a late waiter.** As test 6, but the release cannot read the manifest either. The attempt returns `ErrLeaseLost` and its `finishes` entry is gone. The run is terminal by this node's event. A waiter that arrives afterwards gets `recordedRunErr(manifest)`: the same halt kind and message, **not** the original error by identity | Leave the entry pending, so the waiter polls for a verdict that never comes |
| 17 | **Heartbeat between the committed FINISH and its confirmation (P1), CAS retried.** The FINISH PUT commits and its response is lost. Before the re-read, the transport runs `extendLeases`, which meets the terminal manifest and ends the lease: the slot is `leaseUnwinding`, not free. The re-read succeeds. `Wait` returns the original error by identity, done is published once, history is written from this event, the lock and the roster entry are gone, the manifest is byte-equal | Test `holds(token)` before the event key in the FINISH mutation |
| 18 | **The same, confirmation failed (P1).** As 17, but the re-read fails, so the CAS returns an error with the lease already ended. The reconciling read succeeds. The same assertions, and the slot stays `leaseUnwinding`, never a releasing state, and is free once the goroutine returns | Reconcile only when `releaseBegun` was applied |
| 19 | **The roster limit (P2).** While a release call is running, a claim pass does not admit the run. Then the documented gap: a roster PUT held past its caller's deadline lands after this node has claimed the run again, whose admission wrote nothing; the entry is gone, the lease is still held, and the next `heartbeatQueues` restores the entry | Free the slot before `releaseQueued` returns (first half). The second half pins a limit, not a rule |
| 20 | **A failed settle does not relinquish a live execution (both reviews, P1).** Extends `TestCancelOwnedRunRefusedOnceTheRunStarts` with a failed event PUT. A held run with a cancel sentinel. From the settle's first storage request the test begins the run's execution (`beginExecution`, `SetRunning`), then fails the settle's FINISH before its CAS: once at the event PUT, once at the manifest GET. The settle returns its error; the slot is still `leaseExecuting`; the manifest still names this node at the same epoch; the execution's next append succeeds; no retry timer is pending. The same failure with no execution leaves the slot `leaseHeld` | Raise `releaseBegun` for every caller of `appendFinish` |
| 21 | **The response survives a resume into the finisher** (both backends). The last transition returns a response; the run is taken over (object) or the process restarted (BoltDB) before FINISH. `RunResult` and History's FINISH carry the response, before and after archival | Drop `setResponse` from `resumeOne` |
| 22 | **A halt whose message is not valid UTF-8 finishes** (both backends). `Wait` returns the original error by identity; the CANCEL and the FINISH are recorded with U+FFFD in place of the bad bytes; the finalizers ran once | Write `e.Err.Error()` unsanitized in `stamp` |
| 23 | **A FINISH that cannot be marshalled is not retried in place.** A FINISH event built with an invalid string and appended for an executing run returns `ErrLeaseLost`; no event object is written; the manifest is unowned; the slot is releasing on `resumeRetryInterval`, not the FINISH interval; a settle with the same event returns the error and keeps its lease | Return the marshal error as it is |
| 24 | **A failed cleanup does not repeat the finalizers (owner's review, P1).** The history PUT fails after the flip. The finalizers ran once, one FINISH event exists, `Wait` returns the run's outcome, one run metric is observed, and the failure is logged and counted. `ensureHistory` then writes the record. A second case fails all four cleanup steps in one FINISH | Return the history write's error from `cleanUpFinished` |

Tests 6, 9 and 16 to 20 need a request held or failed at an exact point. `SetPrePut`, `SetFailGet`,
`SetFailPut` and `LostPuts` cover them, with a wrapped HTTP transport where a GET has to fail
once, as `objstore_terminal_test.go` already does. **No new `fsmtest/fake` hook is expected**, with one doubt: test 19 needs a PUT applied after its
client has given up. If `SetPrePut` cannot hold one that long I will name the hook to the lead
before adding it.

Nothing here changes the request pattern of a successful FINISH. The failure paths add one CAS.
No bucket measurement is owed for the note; stage 2 will state the request counts from the fake.

## 7. Impact on the consumer

Survey of every non-test importer of fsm in ampbase (63 files outside `dev/`). I read the
decisive lines cited below myself. The rest is a delegated read: registrations, finalizers and
abort sites in full; some transition bodies only at their abort sites (the intelligence, apitoken
and sweep jobs, `stripe_event`, `delete_channel`, parts of `internal/rollout`).

**Setting.** ampbase runs the object backend only, in two Managers (worker,
`internal/jobs/manager.go`; console, `internal/console/rollout_manager.go`), pinned to an fsm of
2026-11-25. BoltDB is not used.

**What row 3 changes for a consumer.** Nothing repeats that could not repeat already: a worker
that dies between its finalizers and its FINISH is taken over today, and the claimant runs the
finalizers again. After a storage failure at FINISH while the process lives, `main` already
repeats them, in place, every 100 ms to 5 s for as long as the fault lasts (§1). Row 3 replaces
that with one run of the finalizers per retry interval, on whichever node claims the run.

| Question | Finding |
|---|---|
| Typed errors from `Wait` | **None depended on.** The house rule (`internal/jobs/halt.go:Halted`, `Await`) is that `Wait`'s error is never the outcome; the outcome is History's FINISH. The one reader of `Wait`'s error, `internal/rollout/transitions.go:awaitRollout`, uses nil and `ErrFsmNotFound` only. Local precedence changes nothing ampbase can see |
| `Wait` and `Active` during a relinquish | Unchanged. The manifest is not terminal and the lock stays, so `Wait` keeps waiting and `Active` keeps listing the run. `internal/pool/runpool.go` and `internal/configstore/deploy_run.go:Pending` rely on that |
| Finalizers that compensate | **Safe to repeat**, and written to be: `pool/provision.go:destroyOnFailure` ("a takeover re-runs this and finds the teardown live or starts it"), `tofu/tofurun.go:settleOnHalt` (returns unless the run record is open), `directory/create_org.go:undoCreate`, `directory/update_org.go:undoUpdate` (a takeover test exists), `configstore/deploy_run.go:restoreOnFailure` (conditional restore) |
| Finalizers that count | **Double count.** Seven give-up finalizers (`countProvisionGiveUp`, `countRefundGiveUp`, `countGiveUp`, `countWelcomeGiveUp`, `countInviteGiveUp`, `countPushGiveUp`, `countStripeEventGiveUp`) add one to a counter that feeds alert rules. Example: `countProvisionGiveUp`, `countRefundGiveUp` and `countStripeEventGiveUp` add to `ampbase.billing.run.gave_up` (`internal/directory/billing_gave_up.go`), read by rule `amp-billing-run-gave-up-prod` in `terraform/grafana/images/provisioning/alerting/rules.yaml` as `sum(increase(ampbase_billing_run_gave_up_total[1h])) > 0`, `for: 0m`. The rule fires on the first count, so a second count does not page again; it restarts the hour the alert stays up and doubles any total read from the counter. No state is corrupted |
| Finalizers that only log | `recordDeletion`, `recordTeardown`: a duplicate line |
| Halting transition, repeated | Reached only when the halt's CANCEL was not recorded (§8, item 5), so two storage failures in a row. Then: `internal/rollout/audit.go` appends a `ROLLOUT_GATE_FAILED` or `ROLLOUT_FAILED` audit row under a fresh `ulid.Make()` and publishes a webhook, so **the audit row is duplicated**; the webhook is already documented at-least-once. *Found by reading `audit.go` only; the rollout transitions that call it were read at their abort sites, not in full, and nothing was run* |
| Halting transition, repeated after its compensation ran | The same narrow case, and the more serious one. The finalizers ran on the first owner, then the transition runs again and may not halt the second time: `pool/provision.go` `control_apply` applying against an org whose teardown has started, `tofu/tofurun.go` `launch` creating a machine after `LAUNCH_FAILED` was recorded, `rollout` `reserve` proceeding on a record stamped FAILED. *A hypothesis from reading, not a finding: these three bodies were read around their abort sites only, I did not check whether each one guards against a record its own finalizer already closed, and nothing was run. It needs the owning code read in full before anyone acts on it* |

**Is anything unsafe to repeat?** No finalizer. The give-up counters over-count. The last row is
a real hazard, but it is not new with row 3 (a crash after the finalizers and before FINISH
produces it today when the CANCEL was lost) and row 3 does not widen the condition, only the
ways to reach its second half. fsm could close it: carry an unrecorded halt into the relinquish
by retrying the CANCEL append before FINISH. That is outside the reference's row 3 and I have not
designed it. **The owner has decided: it is tracked as its own plan item, outside row 3, and must
be resolved before production rollout.** Row 3 does not close it and does not depend on it. The
sanitized message (§1) removes one way a halt goes unrecorded; a CANCEL append that fails on
storage remains. What that item has to validate in ampbase, the consumer:

- `internal/pool/provision.go` `control_apply`, `internal/tofu/tofurun.go` `launch` and
  `internal/rollout` `reserve`, read in full: does each refuse to proceed on a record its own
  finalizer has already closed?
- One test per body that runs the transition again after its finalizer has run, as a takeover
  with the CANCEL lost would.
- `internal/rollout/audit.go`: whether a second `ROLLOUT_FAILED` row under a fresh `ulid.Make()`
  is acceptable, or the row needs a key derived from the run.
- The seven give-up counters: whether a repeated count is acceptable to the alert rules that
  read them.

One ampbase observation unrelated to row 3: `internal/jobs/client.go:Wait` reads History's last
event without checking that it is a FINISH, unlike `halt.go:finishOf`. It is correct while `Wait`
returns only for a terminal run, which row 3 keeps.

## 8. Where I read the RFC differently, or it is silent

| # | The text | My reading |
|---|---|---|
| 1 | "Relinquishing uses the existing failed-resume path" | The path exists; its guarantees do not (§3). #71 rebuilt it once and `ForgetRun` uses the result. A failed resume gains the same one-step deferral |
| 2 | (silent) how long the relinquishing node waits | Decided by the owner: shorter than the failed-resume interval (five minutes by default), and jittered. Proposal and bounds in §3: `finishRetryInterval`, one heartbeat period ±50%. Peers are not held back |
| 3 | A loser "releases only its own lease slot and queue entry" | With the fence passing, a loser and the winner hold the same `*acquisition` unless two processes share a node id. "Its own" is the slot held at its captured epoch. The roster cannot carry an identity without defining the admission shape, so identity here is process-local, with the gap §3 states |
| 4 | "cannot read → unconfirmed" | Every FINISH failure that is not one of the other three rows, including a failed event PUT. Not `errRunStarted` |
| 5 | "Finalizers may run again … as may the transition that halted the run on an error" | The halting transition repeats only when its halt was not recorded: the CANCEL append failed (`canceller` logs and continues), or the error was not a halt (a response that fails to marshal). A halt whose CANCEL committed is in `completed_states` and is skipped |
| 6 | Defect 8 | Closed by #66 as far as reading shows (§1). Test 3 pins it |
| 7 | Baseline `4a0a445`; "none is started" | Revision 7 now credits #71 and #75 with row 2. Row 3's part already on `main` (#66, #67) is still uncredited. Table below |
| 8 | Invariant A: "every mutation refuses a terminal manifest (#66)" | `extendLeases` and `releaseLease` did not at `442b76a`. #71 closed both (§1) |
| 9 | (silent) the run metric | "Observed once, by the node that finishes it" (`fsm.go:run`) is false today for a loser and for an unconfirmed finisher. Row 3 makes it at most once. No node observes a give-up whose FINISH had committed, a winner that cannot tell it won (§3), or a run whose node crashes between the flip and the metric. Until #89 a loser whose winner had been archived was observed as an outcome. A run stopped behind its own FINISH, by a heartbeat sweep or a shutdown, went unobserved as well until #89 (§3) |
| 10 | (silent) a start that cannot be recorded | Known gap, left alone by rows 2 and 3: when `SetRunning`'s write fails it releases the run with no retry-after hold, so once the goroutine returns this node may claim it again on its next pass with no back-off. `main` behaves the same |
| 11 | (silent) the retry interceptor around the finisher | The reference's unconfirmed row says the run is relinquished. `main` retries the finisher in place instead (§1). Row 3 follows the reference: every FINISH error the finisher returns is `ErrLeaseLost` or `errRunSettled`, both permanent to `retry`, so the in-place retry of a FINISH ends. A finalizer that panics is still retried in place, as today |

What `main` at `5fad496` has of the reference's rows 2 and 3 (item 7):

| PR | Reference row | Carries | Still to build |
|---|---|---|---|
| #66 | 3 | Fence before terminal in `appendFinish`; a terminal manifest refuses events; the winner is the event key in `EndEventKey`, so a lost FINISH response is reconciled; a loser publishes nothing and writes no history | The loser's slot and roster entry; the unconfirmed row; the stop on `errRunSettled`. All row 3's |
| #67 | 3 | Local outcome precedence: `finishes`, the typed outcome by identity, the wait for an attempt in flight | The re-entry before `settleFinish`; the give-up (test 16) |
| #68 | 2 | `reservation` identity for a claim or a START in flight; a START reserves its slot before it writes the manifest; a claim's compensation keeps its reservation | PRs 71 and 75 |
| #71 | 2, and row 3's invariant A | The acquisition on the run from reservation through release; authority by it at dispatch, append, heartbeat and release; the one-step release; no write to a terminal manifest from heartbeat or release | Durable admission identity: row 5b |
| #75 | 2 | The lease state machine (`leaseState.on`, `advance`); one goroutine per run per process; no local claim until the goroutine has returned and the release has ended | Nothing of row 2 |

## 9. Review findings, and what was verified

| Finding | Answer | Verified | Not verified |
|---|---|---|---|
| First review P1: the heartbeat ends the lease between a committed FINISH and its confirmation | §1; tests 17, 18 | By reading `extendLeases`, `casManifest` and `appendFinish` | Not run: needs the transport hook the tests will add |
| First review P2: the roster ETag | §3; test 19 | By reading `admitQueued` (`errQueueNoChange` for a job already owned) and `removeOwnedJob` | Not run. Whether `SetPrePut` can hold a PUT past its client's deadline |
| Cross and second review P1: a failed settle relinquishes a live execution | §1; test 20 | By reading `sweepCancellations`, `cancelOwnedRun`, `beginExecution`, `SetRunning`. The hazard is in this note's earlier design, not in `main` | Not run |
| Second review P1: the response in History | §3; tests 5, 21 | **By test on `5fad496`** (object backend, takeover inside a finalizer): `RunResult={"Status":"ok"}`, FINISH response empty | After archival, and BoltDB: by reading only |
| Second review P2: serialization | §1; tests 22, 23 | **By test on `5fad496`, both backends**: "string field contains invalid UTF-8", lease held, finisher retried, `Wait` blocked | The fix itself: no code written |
| Cross review P2 and documentation: merged lease states | §3, §4 | By reading `objstore_lease.go` at `5fad496`; no boolean hold, `freeSlot` or `clearLease` is named in this note | |
| Mine: the finisher is retried in place | §1, §7, §8 item 11 | **By test on `5fad496`**: seven finalizer runs in 3 s under a failing manifest PUT | The loser's retry loop: by reading; with a 100 ms heartbeat the run stopped after one finalizer run |
| Owner's review P1: a failure after the commit repeats the finalizers | §1; test 24 | **By test on `5967a3a`**: two finalizer runs with the history PUT failing, one with the fix | The queue-slot cost in §3; a real bucket |
| Mine: a lock that outlives its manifest refuses starts | §1, after a confirmed FINISH. Corrects "nothing is blocked" | **By test on `8751cd1` and on #85 at `f790fac`**, the same on both | A real bucket. Not fixed |
| Owner's code review: a refused ERROR append must stop the retries | #81. `retry` records the ERROR event inside the retried operation. An append refused with `errRunSettled` or `ErrLeaseLost` ends the retries before the back-off sleep; one that merely failed is logged and the retries go on | By test, in #81 | |
| Owner's code review: a cancel must not replace a settled run's outcome | #81. `endedByContext` lets `errRunSettled` through as it does `ErrLeaseLost`, so a cancel landing during the refused append does not have the loser run finalizers | By test, in #81 | |
| Owner's code review: an empty response is not an absent one | #80, merged. Refines §3's response fix: the COMPLETE event's `response` and the manifest's `latest_response` carry presence, and `marshalResponse` never returns nil, so a codec that encodes an empty response as nil still replaces the earlier one | By test on both backends, in #80 | The Wait RPC's `result` still has no presence |
| Owner's code review: History during archival | #86. The fallback to the terminal manifest (§1) can find nothing because the archive loop has just written the record and reaped the run, so `History` then reads the record once more. An unknown run costs three reads, not two | By test, in #86 | |
| Owner's code review: a reconciled winner held its waiters for a roster write | #83. §3, waiters before the roster: the release is split, and the winner's roster entry is `cleanUpFinished`'s | By test, in #83: `TestReconciledFinishCompletesBeforeRoster`, with the roster PUT parked | A real bucket |
| Mine, from checking its siblings: a loser held its waiters the same way | #83. A loser settles its local verdict before it frees its slot, as do a run given back and one with no manifest | By test, in #83: `TestDecidedFinishFreesRoster`. The loser told by its CAS had the delay on `main` | A real bucket. For a run given back, only that the attempt stayed in flight was shown, not a waiter held |
| Owner's code review of #89: a FINISH with no manifest reported an outcome | #89, merged. §1, the details under the table, and §3, the invariant. BoltDB's stale FINISH had the same fault, found from the review | By test, in #89: `TestArchivedWinnerLeavesNoOutcome`, `TestFinishedElsewhereLeavesNoOutcome` on both backends. Without a sweep both fail on `main` too | A real bucket |
| Mine: a stop behind the FINISH loses the run metric | #89, merged. §3, the run metric behind a stop | By test, in #89: `TestSweepBehindFinishKeepsOutcome`, and `TestShutdownBehindFinishKeepsOutcome` on both backends. Before the fix, on `8751cd1` and `009be7e` (the sweep) | A real bucket |
| Mine: a run whose manifest is gone mid-run keeps executing | **Not fixed; tracked by the lead.** Not row 3's. A non-FINISH append answers `ErrFsmNotFound`, which `interceptor.go:canceller` and `retry` log and carry on past, so the run goes on to its next transition until a heartbeat stops it or it reaches its FINISH | By reading | Not reproduced |
| Mine: a run resumed under a definition whose `End` name changed never gets a FINISH | **Not fixed; tracked by the lead.** Not row 3's. `fsm.go:remaining` puts a no-op stand-in (`missing`) in place of the recorded end state, and it is not a finisher: the goroutine returns, one outcome is observed, the run stays unfinished and `Wait` never resolves | By a throwaway test on both backends, on `3f35da8` with #89's last fix | What becomes of the run's lease and lock afterwards |

The reproductions were throwaway tests, run with `-race` and deleted, except where a row names the
pull request that has the test and for test 24, which is in #85; none is in this one. No verify loop was run, since nothing but this file changed.

Style: I found no conflict between fsm's `CLAUDE.md` and ampbase's `STYLE.md` that affects this
design. Stage 2 will report any it meets.
