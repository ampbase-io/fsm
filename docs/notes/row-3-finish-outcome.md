# Row 3 design note: FINISH outcome, local precedence and recovery

|              |                                                                                  |
|--------------|----------------------------------------------------------------------------------|
| **For**      | Row 3 of the [commit and discovery RFC](../rfc-object-storage-commit-and-discovery.md)'s implementation plan; reference section *FINISH outcome and recovery* |
| **Status**   | Design only. The owner requested changes on 2026-12-21 (P1, P2 below); this revision answers them. Order of work: PR 71 merges, then PR 75 on top of it, then row 3's code. RFC revision 7 (draft PR 76) accepts the relinquish rule of §3 and moves durable queue admission identity to a new format 2 row, 5b |
| **Read at**  | `main` at `442b76a` (#66, #67, #68 merged). PR 71 at `602fd2f`, PR 75 at `4403463` (draft, based on PR 71), PR 64 at `a6a4cb5`, all read-only |
| **Consumer** | `ampbase-io/ampbase` at `72266b2`, read-only                                     |

**Summary.** #66 and #67 already deliver three of the four finisher rows and most of local
precedence. What is missing is the fourth row: a FINISH that cannot be confirmed leaves its run
under a lease that this node heartbeats and nothing executes (defect 7). Row 2 is PR 71 (the
acquisition model, merging first) and PR 75 (execution registration) on top of it;
§4 says what each provides and what is left for row 3.

| Decision | State |
|---|---|
| Does row 3 carry a slice of row 2? | **Ruled: no.** Row 3 builds on row 2's pull requests (71, then 75) once merged and carries none of them |
| BoltDB waiters after a failed FINISH (§5) | **Ruled: no change in row 3.** ampbase does not use BoltDB |
| A later waiter gets the reconstructed outcome when the attempt could read nothing (§2) | **Accepted**, on the ground that no ampbase caller depends on a typed `Wait` error (§7). Test 16 pins it |
| Two holds on a deferred slot (§3) | **Accepted by the owner** |
| P1: the winner after the heartbeat has cleared its slot | **Answered in §1**, tests 17 and 18 |
| P2: the roster ETag does not refuse a late release | **Claim withdrawn, §3**, test 19 |
| How long the relinquishing node waits before it retries a FINISH (§8, item 2) | **Open, the owner's.** Until answered the note keeps the RFC's interval, `resumeRetryInterval` |
| A new plan row for the unrecorded-halt hazard (§7, last row) | **Open, the owner's.** Until answered it is out of row 3's scope |

## 1. The finisher table against `main`

All four observations are made in one place, `objstore_store.go:appendFinish`: the local guard
(`ownedEpoch`), then the `casManifest` mutation, which checks the fence, then the terminal state.

| Row | Observed at | `main` does | Row 3 changes |
|---|---|---|---|
| **Superseded** | `ownedEpoch` misses, or `objstore_lease.go:checkFence` fails inside the CAS. The fence already precedes the terminal check | `dropLease(version)`; returns `ErrLeaseLost`; `fsm.go:execute` stops the run with no outcome | PR 71 drops the slot only if it is this execution's own (`clearLease(token, leaseHeld)`). Row 3 adds the missing test for the order |
| **Winner** | The CAS succeeds, or the mutation finds `manifestTerminal(m)` with `EndEventKey` equal to its own key (`errManifestNoChange`, #66) | `dropLease`, `completeFinish` (typed outcome), publish done, `cleanUpFinished` with its own event | Unchanged, plus one new way in: an unconfirmed attempt that re-enters the table. **The winner is known by its event key and never needs the slot** (below) |
| **Loser** | The mutation finds a terminal manifest naming another key: `errRunSettled` | Returns before `completeFinish`, the publish and `cleanUpFinished`, so nothing is published and no history is written. **The lease slot stays held.** `fsm.go:execute` then records `errRunSettled` as the run's outcome and `fsm.go:run` observes a run metric for it | Drop its own slot and, if it took the slot out, its roster entry. `execute` treats `errRunSettled` as a stop, like `ErrLeaseLost`: no outcome, no metric. `interceptor.go:canceller` stops on it too, where today it logs and runs the next transition |
| **Unconfirmed** | Any other error from the event PUT or the CAS: a failed GET, a failed PUT whose re-read fails, exhausted CAS retries | Returns the error **holding the lease**. The finisher is not retried, the goroutine exits, `extendLeases` renews the lease for the life of the process, and `fsm.go:run` records the storage error as the outcome metric. Local waiters poll a manifest that never turns terminal | **Reconcile, then relinquish** (steps below), then return `ErrLeaseLost` wrapping the cause, as `SetRunning` already does for a start it could not record. A reconciling read that meets a terminal manifest **re-enters this table**: its own key makes it the winner, another key the loser |

Three details the table relies on:

- `errRunStarted` (a settle refused because the run started) is **not** unconfirmed. The slot
  belongs to the executing goroutine; `objstore_cancel.go:cancelOwnedRun` keeps returning nil.
- `ErrFsmNotFound` at FINISH keeps returning nil but drops the slot at once. Today the slot waits
  for the next `extendLeases`.
- Two paths on `main` still write to a terminal manifest when the fence passes:
  `objstore_lease.go:extendLeases` and `releaseLease`. **PR 71 closes both**, checked against its
  code and `TestTerminalLeaseMetadata`: the heartbeat returns `errRunSettled` and clears the slot,
  the release returns `errManifestNoChange`. `releaseLease` returns nothing, so its caller cannot
  tell that it met a finished run; row 3 needs that (§4, R4).

**The winner does not hold the slot (P1).** PR 71's heartbeat clears the slot of any run whose
manifest is terminal, so it can land between a committed FINISH and its confirmation. PR 71's
body says "a retry observing its own committed FINISH can still complete cleanup". That holds for
a retry inside `casManifest` (the SDK resends the PUT, gets 412, the manifest is re-read): the
mutation tests the key before `holds(token)`, and nothing after the CAS consults the slot. It does
not hold when that re-read fails: `casManifest` returns the GET error as permanent and
`appendFinish` returns it. That is the unconfirmed row. An earlier revision of this note made its
re-entry depend on taking the slot out first, which the heartbeat defeats. Corrected:

| | |
|---|---|
| What identifies the winner | Only the manifest: `manifestTerminal(m)` and `m.EndEventKey` equal to this attempt's event key (one FINISH event version per attempt). Never the slot, `holds(token)` or the node name |
| Where it is observed | Inside the FINISH CAS (`errManifestNoChange`), or in the unconfirmed row's reconciling read, which runs **whether or not the slot is still this attempt's** |
| What the winner may do with no slot | `completeFinish` on the `*runFinish` that `beginFinish` gave it (the attempt holds it, not the lease table); publish done; `cleanUpFinished` with its own event: lock by `deleteUnchanged`, cancel sentinel, history, roster entry by version and node name |
| What it may not do | Write the manifest; clear, defer or free a slot that is not its token's (`clearLease(token, state)` is a no-op then); arm a retry |
| Why the roster release is safe then | A terminal run is not claimable, so no successor admission exists. A claim pass's transient admission of it is compensated by that pass |

The unconfirmed row, as steps: (1) `beginRelease(token)`, remembering whether it took the slot
out; (2) one manifest read, as the release CAS when it did and a plain GET when it did not; (3)
terminal with its own key: winner. Terminal with another key: loser. Not terminal and the slot
was taken out: fenced release, roster release, retry-after hold. Not terminal and the slot was
already gone: superseded, nothing more. The read fails: give up (test 16), with the roster release
and the hold still done when the slot was taken out. A give-up whose FINISH had in fact committed
leaves cleanup to the existing repairs: `acquireRunLock` reaps a terminal run's lock, History
answers from the terminal manifest, the roster entry lapses, waiters poll for want of a done.

Defect 8 (a loser writing history from its own event) is not reproducible on `main` by reading:
the loser returns before `cleanUpFinished`, and `objstore_archive.go:ensureHistory` reads the event
the manifest names. Row 3 pins that with a test and changes nothing there.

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

"The existing failed-resume path" is `objstore_store.go:ForgetRun`: `releaseLease`, then
`deferClaim`. On `main` it does not meet the reference's table. PR 71 rebuilds it as
`releaseLease(ctx, token, retryAfter)`, which `ForgetRun` calls and the unconfirmed FINISH will.

| Operation | `main` | PR 71 | Left |
|---|---|---|---|
| Lease slot: owned → deferred | `dropLease` empties the slot, the CAS and the roster release run, and only then `deferClaim` fills an empty slot. A claim pass can take the run between them | `beginRelease(token)`: held → deferred in one critical section, before any release I/O. `clearLease(token, leaseDeferred)` matches token and phase, so an older timer cannot clear a newer deferral (`TestStaleLeaseCleanup`) | The second hold (below): PR 74 |
| Manifest release | `checkFence`, clear `owner_node` and `lease_expiry`. Clears the owner of a terminal manifest | Terminal: no write. Otherwise fence, then clear. A failed release leaves the manifest naming this node; `claimable` takes it back once the local slot is free, and peers take it at `lease_expiry` | Hand the terminal manifest back to the caller: row 3 |
| Queue entry | `releaseQueued` → `removeOwnedJob(version, node)` | The same call, by version and node name. The slot stays deferred until it returns, and `refreshOwnedJobs` rechecks `holds(token)` so a heartbeat does not put a released entry back | Durable identity: format 2, not row 3 (below) |
| Redispatch here | `fsm.go:run` overwrites `m.running[version]`; its deferred delete removes whatever handle is there | Not addressed (its follow-up A4). The handle carries the token and `cancelUnleased` stops the handle it captured | Register-if-absent, own-handle removal, refusal at claim time: PR 75 |

**What protects a successor's admission (P2).** An earlier revision said a release that lands
late is refused by the roster's ETag. That was wrong and is withdrawn. `admitQueued` treats a job
this node already owns as admitted and returns `errQueueNoChange`: the re-admission writes
nothing, the ETag does not move, and a release PUT still in flight after its caller's deadline
lands against it and removes the entry the new acquisition relies on. `removeOwnedJob` matches
version and node name, which both acquisitions share.

- **Protected, process-locally only:** the slot is deferred from before the release I/O until
  `releaseQueued` returns, and `reserveClaim` refuses a deferred slot. This process cannot admit
  the run again while its own release call is still running.
- **Not protected on today's format:** a release request that outlives its call, and a second
  process under the same node name. The new acquisition then holds the lease with no roster
  entry until its next `heartbeatQueues`, where `refreshOwnedJobs` re-adds a missing job; until
  then the queue can admit one run over capacity. Closing it needs a durable admission identity
  on the roster entry, which PR 71 names as format 2 work. Row 3 does not attempt it.

**When a deferred slot comes free.** PR 71 frees it on `retryAfter`'s timer alone. PR 75 adds
that a slot stays deferred while its run's goroutine is live (`executing`), cleared as it returns.
That is the right hold for "this process is still executing the run", and it gives the ordering
of test 9 for free: the unconfirmed FINISH relinquishes from inside the run goroutine, so the
goroutine cannot exit before both releases have returned. It is not a retry interval. The
goroutine exits right after `appendFinish` returns, so with exit as the only hold this node
claims the run again on its next claim pass (at once, by its own node name, when the manifest
release failed), runs the finalizers and fails the same FINISH, at the claim cadence for as long
as the fault lasts. `ForgetRun` from a failed resume has no goroutine at all and would not be
deferred. So row 3 needs **two holds on one slot, cleared when both are gone**: the registration
(row 2's), and a retry-after time set by the relinquisher (`resumeRetryInterval` today; its
length is the owner's open decision). "The next pass tries again" then means the first claim
pass after the later of the two. Peers are never held back by either. PR 75 has exactly these, as
`executing` and `releasing` (`TestDeferredSlotHasTwoHolds`), and RFC revision 7 adopts the rule.

After a relinquish the next claimant resumes from the manifest: completed transitions are skipped
(`store.go:resumeAt`), the finisher runs, so **finalizers run again**. The halting transition
runs again only when its halt was never recorded (§8, item 5).

## 4. What row 3 needs from row 2

Row 2 is two pull requests. **PR 71** (`fix/acquisition-identity`, the owner's) carries the
identity model and merges first. **PR 75** (`claude/execution-registration`, draft) is the
execution registration on top of it, the liveness review's "A4"; it replaces PR 74. Both columns
are from their diffs at the commits in the header. PR 64 is superseded by PR 71 and cannot be a
base (it predates #65 to #68).

| | Row 3 needs | PR 71 | PR 75 | Row 3 adds |
|---|---|---|---|---|
| R1 | The execution's identity on the run; authority by it at each append | `Run.token` and `runHandle.token`, typed `fenceable{ fence() FencingToken }`; the object store recovers its `*acquisition` with `acquisitionFor(run)` / `acquisitionOf`; `holds(token)` before and inside each CAS; the epoch is `token.leaseEpoch` | | |
| R2 | Drop only one's own slot | `clearLease(token, leaseHeld)` | `clearLease` goes through `freeSlot`, which leaves the slot deferred while `executing` | |
| R3 | Held → deferred in one step, reporting whether this caller did it, and the queue | `beginRelease(token) bool`; `token.queue` | | Keys the loser's roster release on the `bool` |
| R4 | The relinquish step, writing nothing to a terminal manifest, with a retry-after hold armed after both releases | `releaseLease(ctx, token, retryAfter)` | | **The terminal manifest handed back.** `releaseLease` returns nothing; row 3 changes that, and adds the read for a caller with no slot (§1) |
| R5 | Queue release tied to the acquisition | Process-local only: the slot is kept through the release (§3) | `releaseQueued` untouched, so a winner with no slot still releases its entry | Nothing. Durable identity is format 2, row 5b |
| R6 | One execution per run per process, at dispatch and at claim | No (follow-up A4) | `Manager.beginExecution` before `register`, `deregister`, `endExecution` last; the view `executionHolder{beginExecution, endExecution}`; a refused registration gives its claim back through `ForgetRun` | |
| R7 | Two holds on a deferred slot | One deferred state and a timer | `executing` and `releasing` on the slot, free when both are gone (`freeSlot`). `releasing` is a release in flight or its retry timer | Passes `retryAfter` to `releaseLease` after an unconfirmed FINISH |
| R8 | Heartbeat and release never write a terminal manifest | Yes | | A slot assertion in test 14 |
| R9 | The loser's slot and roster entry; the unconfirmed row and its reconciliation; the slot when the manifest is missing at FINISH; the stop on `errRunSettled` in `execute` and `canceller` | No. "General FINISH repair" is out of its scope; all three paths return holding the slot | No | All of it |

The slot in each finisher row, in PR 71's names:

| Row | Slot | Why |
|---|---|---|
| Superseded | `clearLease(token, leaseHeld)` | PR 71. Another node owns the run |
| Winner | Cleared at the flip, before cleanup, as PR 71 has it | The winner needs no slot (§1). An earlier revision kept it deferred through cleanup only so that a slot-gated roster release could find it; that is dropped. Under PR 75 the slot stays deferred until the goroutine returns regardless (`TestSlotHeldThroughFinish`) |
| Loser | `beginRelease(token)`. **Only if true**: roster release for `token.queue`, then `clearLease(token, leaseDeferred)`. If false, nothing | A loser that passes the fence shares its token with the winner (a settle and the run it raced, as in `TestTerminalDispatch`). Whichever takes the slot out owns the roster release |
| Unconfirmed | The steps in §1 | |

Row 3 owns R9, the additions in the last column, and tests 1 to 6, 12, 13 and 15 to 19. Of the
rest: PR 71 carries 7, 11 and 14 and the local half of 9 (`TestStaleAcquisition`,
`TestStaleLeaseCleanup`, `TestTerminalLeaseMetadata`); PR 75 carries 10 (`execution_registration_test.go`). Row 3 adds what they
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
| 5 | **Unconfirmed, not committed.** The manifest PUT fails at FINISH. The append returns `ErrLeaseLost`; the slot is deferred; the manifest is unowned and not terminal; a peer claims at once, runs the finalizers and finishes; a waiter on the first node gets the peer's outcome | Return the error with the lease held |
| 6 | **Unconfirmed, committed: re-entry.** The CAS lands, its response is lost and the confirming read fails. The release meets the terminal manifest: done is published, history is written from this event, `Wait` returns the original error by identity, and the manifest is byte-equal after the release | Clear the owner without the terminal check |
| 7 | **Owned → deferred in one step.** From inside the release CAS (`SetPrePut`), `reserveClaim` for the same version is refused | `dropLease`, then `deferClaim` |
| 8 | **Failed manifest release.** The manifest still names this node. No claim here while either hold stands (the goroutine registered, the retry-after time not reached); after both, this node claims it again at the next epoch and finishes it. An older deferral's clear does not clear a later one | Clear the deferral by version; clear it on goroutine exit alone |
| 9 | **Queue entry.** A relinquish removes the entry. With the roster release held, a local claim pass does not re-admit the run. A failed release lapses at the roster timeout | Free the slot before the roster release returns; let the heartbeat refresh a deferred slot |
| 10 | **Redispatch refused** (both backends). A transition blocks; a second dispatch of the version runs no body; `Cancel` still reaches the first; the registry is empty after the first returns. On the object backend, with the manifest made claimable under the running goroutine, a claim pass makes no PUT for the run until the goroutine returns, and claims it on the pass after | Register unconditionally; claim without regard to the registration |
| 11 | **Captured authority.** This node releases a run and claims it again while the first execution is still returning. The first execution's append returns `ErrLeaseLost` and writes no event object | Look the epoch up by version at append time |
| 12 | **Typed outcome before and after the local winner** (both backends for the first clause). `Wait` returns the original error by identity while the winner's cleanup is held and after it returns. With only a loser in flight, and with no local attempt, it returns the reconstructed outcome of the same kind, never the loser's | Call `completeFinish` on the loser path; skip the in-flight wait |
| 13 | **What repeats.** Across a relinquish, finalizers run once more, completed transitions do not, a transition whose halt was recorded does not, one whose halt was not recorded does | Pins the documented contract; no rule to revert |
| 14 | **Heartbeat on a terminal manifest** drops the slot and writes nothing | Remove the terminal check from `extendLeases` |
| 15 | **A mid-run append that meets a terminal manifest** stops the run before the next transition | Log and continue in `canceller` |
| 16 | **Give-up, then a late waiter.** As test 6, but the release cannot read the manifest either. The attempt returns `ErrLeaseLost` and its `finishes` entry is gone. The run is terminal by this node's event. A waiter that arrives afterwards gets `recordedRunErr(manifest)`: the same halt kind and message, **not** the original error by identity | Leave the entry pending, so the waiter polls for a verdict that never comes |
| 17 | **Heartbeat between the committed FINISH and its confirmation (P1), CAS retried.** The FINISH PUT commits and its response is lost. Before the re-read, the transport runs `extendLeases`, which meets the terminal manifest and ends the lease: the slot is no longer held (under PR 75 it is deferred with `executing`, not empty). The re-read succeeds. `Wait` returns the original error by identity, done is published once, history is written from this event, the lock and the roster entry are gone, the manifest is byte-equal | Test `holds(token)` before the event key in the FINISH mutation |
| 18 | **The same, confirmation failed (P1).** As 17, but the re-read fails, so the CAS returns an error with the lease already ended. The reconciling read succeeds. The same assertions, and the slot is not held and carries no `releasing` hold; it is free once the goroutine returns | Reconcile only when `beginRelease` returned true |
| 19 | **The roster limit (P2).** While a release call is running, a claim pass does not admit the run. Then the documented gap: a roster PUT held past its caller's deadline lands after this node has claimed the run again, whose admission wrote nothing; the entry is gone, the lease is still held, and the next `heartbeatQueues` restores the entry | Free the slot before `releaseQueued` returns (first half). The second half pins a limit, not a rule |

Tests 6, 9 and 16 to 19 need a request held or failed at an exact point. `SetPrePut`, `SetFailGet`,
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
finalizers again. Row 3 makes the same thing happen after a storage failure at FINISH while the
process lives, where today the run is stranded until the process exits.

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
designed it. Whether it becomes a plan row is the owner's open decision.

One ampbase observation unrelated to row 3: `internal/jobs/client.go:Wait` reads History's last
event without checking that it is a FINISH, unlike `halt.go:finishOf`. It is correct while `Wait`
returns only for a terminal run, which row 3 keeps.

## 8. Where I read the RFC differently, or it is silent

| # | The text | My reading |
|---|---|---|
| 1 | "Relinquishing uses the existing failed-resume path" | The path exists; its guarantees do not (§3). PR 71 rebuilds it once and `ForgetRun` uses the result. A failed resume gains the same one-step deferral |
| 2 | (silent) how long the relinquishing node waits | The failed-resume interval, `resumeRetryInterval`: ten lease timeouts, five minutes by default. It was sized for a run that cannot be decoded. Peers are not held back. A one-worker deployment waits five minutes to retry a FINISH that failed on a blip. The note keeps this interval; whether this case gets a shorter one is **open, the owner's decision**. Whatever its length, it has to be a hold of its own beside the registration (§3) |
| 3 | A loser "releases only its own lease slot and queue entry" | With the fence passing, a loser and the winner hold the same `*acquisition` unless two processes share a node id. "Its own" is the slot held at its captured epoch. The roster cannot carry an identity without defining the admission shape, so identity here is process-local, with the gap §3 states |
| 4 | "cannot read → unconfirmed" | Every FINISH failure that is not one of the other three rows, including a failed event PUT. Not `errRunStarted` |
| 5 | "Finalizers may run again … as may the transition that halted the run on an error" | The halting transition repeats only when its halt was not recorded: the CANCEL append failed (`canceller` logs and continues), or the error was not a halt (a response that fails to marshal). A halt whose CANCEL committed is in `completed_states` and is skipped |
| 6 | Defect 8 | Closed by #66 as far as reading shows (§1). Test 3 pins it |
| 7 | Baseline `4a0a445`; "none is started" | Not so for rows 2 and 3: three merged pull requests carry part of them and two open ones most of row 2. Table below |
| 8 | Invariant A: "every mutation refuses a terminal manifest (#66)" | `extendLeases` and `releaseLease` do not on `main`. PR 71 closes both (§1) |
| 9 | (silent) the run metric | "Observed once, by the node that finishes it" (`fsm.go:run`) is false today for a loser and for an unconfirmed finisher. Row 3 makes it true |
| 10 | (silent) a start that cannot be recorded | Known gap, left alone by rows 2 and 3: when `SetRunning`'s write fails it releases the run with no retry-after hold, so once the goroutine returns this node may claim it again on its next pass with no back-off. `main` behaves the same |

What is on `main` or in flight of the reference's rows 2 and 3 (item 7):

| PR | Reference row | Carries | Still to build |
|---|---|---|---|
| #66 | 3 | Fence before terminal in `appendFinish`; a terminal manifest refuses events; the winner is the event key in `EndEventKey`, so a lost FINISH response is reconciled; a loser publishes nothing and writes no history | The loser's slot and roster entry; the unconfirmed row; the stop on `errRunSettled`. All row 3's |
| #67 | 3 | Local outcome precedence: `finishes`, the typed outcome by identity, the wait for an attempt in flight | The re-entry before `settleFinish`; the give-up (test 16) |
| #68 | 2 | `reservation` identity for a claim or a START in flight; a START reserves its slot before it writes the manifest; a claim's compensation keeps its reservation | PRs 71 and 75 |
| #71, open | 2, and row 3's invariant A | The acquisition on the run from reservation through release; authority by it at dispatch, append, heartbeat and release; the one-step deferral; clears that match token and phase; no write to a terminal manifest from heartbeat or release | Registration (its follow-up A4): PR 75. Durable admission identity: format 2 |
| #75, draft, on #71 | 2 | One goroutine per run per process: register-if-absent, own-entry removal, refusal at claim time through the `executing` hold, the two holds on a deferred slot | Nothing of row 2. #74 is replaced by it |

Style: I found no conflict between fsm's `CLAUDE.md` and ampbase's `STYLE.md` that affects this
design. Stage 2 will report any it meets.
