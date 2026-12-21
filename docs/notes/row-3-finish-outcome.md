# Row 3 design note: FINISH outcome, local precedence and recovery

|              |                                                                                  |
|--------------|----------------------------------------------------------------------------------|
| **For**      | Row 3 of the [commit and discovery RFC](../rfc-object-storage-commit-and-discovery.md)'s implementation plan; reference section *FINISH outcome and recovery* |
| **Status**   | Design only. Accepted in substance by the lead on 2026-12-21, with two decisions open for the owner (below). No production code until row 2 has merged |
| **Read at**  | `main` at `442b76a` (#66, #67, #68 merged). PR 64 at `a6a4cb5`, read-only        |
| **Consumer** | `ampbase-io/ampbase` at `72266b2`, read-only                                     |

**Summary.** #66 and #67 already deliver three of the four finisher rows and most of local
precedence. What is missing is the fourth row: a FINISH that cannot be confirmed leaves its run
under a lease that this node heartbeats and nothing executes (defect 7). Closing it needs three
small pieces of row 2 that are not on `main`. Row 2 is now being built on `main` by its own
session; §4 lists exactly what row 3 needs from it.

| Decision | State |
|---|---|
| Does row 3 carry a slice of row 2? | **Ruled: no.** Row 3 builds on row 2's pull request once merged and carries none of it |
| BoltDB waiters after a failed FINISH (§5) | **Ruled: no change in row 3.** ampbase does not use BoltDB |
| A later waiter gets the reconstructed outcome when the attempt could read nothing (§2) | **Accepted**, on the ground that no ampbase caller depends on a typed `Wait` error (§7). Test 16 pins it |
| How long the relinquishing node waits before it retries a FINISH (§8, item 2) | **Open, the owner's.** Until answered the note keeps the RFC's interval, `resumeRetryInterval` |
| A new plan row for the unrecorded-halt hazard (§7, last row) | **Open, the owner's.** Until answered it is out of row 3's scope |

## 1. The finisher table against `main`

All four observations are made in one place, `objstore_store.go:appendFinish`: the local guard
(`ownedEpoch`), then the `casManifest` mutation, which checks the fence, then the terminal state.

| Row | Observed at | `main` does | Row 3 changes |
|---|---|---|---|
| **Superseded** | `ownedEpoch` misses, or `objstore_lease.go:checkFence` fails inside the CAS. The fence already precedes the terminal check | `dropLease(version)`; returns `ErrLeaseLost`; `fsm.go:execute` stops the run with no outcome | Drop the slot **only if it is this execution's own** (`dropLease(r)`, §4). No behaviour change otherwise. Adds the missing test for the order |
| **Winner** | The CAS succeeds, or the mutation finds `manifestTerminal(m)` with `EndEventKey` equal to its own key (`errManifestNoChange`, #66) | `dropLease`, `completeFinish` (typed outcome), publish done, `cleanUpFinished` with its own event | Unchanged, plus one new way in: an unconfirmed attempt that re-enters the table (below) |
| **Loser** | The mutation finds a terminal manifest naming another key: `errRunSettled` | Returns before `completeFinish`, the publish and `cleanUpFinished`, so nothing is published and no history is written. **The lease slot stays held.** `fsm.go:execute` then records `errRunSettled` as the run's outcome and `fsm.go:run` observes a run metric for it | Drop its own slot and, if it took the slot out, its roster entry. `execute` treats `errRunSettled` as a stop, like `ErrLeaseLost`: no outcome, no metric. `interceptor.go:canceller` stops on it too, where today it logs and runs the next transition |
| **Unconfirmed** | Any other error from the event PUT or the CAS: a failed GET, a failed PUT whose re-read fails, exhausted CAS retries | Returns the error **holding the lease**. The finisher is not retried, the goroutine exits, `extendLeases` renews the lease for the life of the process, and `fsm.go:run` records the storage error as the outcome metric. Local waiters poll a manifest that never turns terminal | **Relinquish** (§3), then return `ErrLeaseLost` wrapping the cause, as `SetRunning` already does for a start it could not record. The release CAS that meets a terminal manifest **re-enters this table**: its own key makes it the winner, another key the loser |

Three details the table relies on:

- `errRunStarted` (a settle refused because the run started) is **not** unconfirmed. The slot
  belongs to the executing goroutine; `objstore_cancel.go:cancelOwnedRun` keeps returning nil.
- `ErrFsmNotFound` at FINISH keeps returning nil but drops the slot at once. Today the slot waits
  for the next `extendLeases`.
- Two paths on `main` still write to a terminal manifest when the fence passes:
  `objstore_lease.go:extendLeases` (moves `lease_expiry`) and `releaseLease` (clears the owner).
  Both get the terminal check after the fence. `extendLeases` then drops the slot, which is the
  backstop for invariant F; `releaseLease` reports the manifest so its caller can re-enter.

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
   `finishDone` with its typed outcome when the release CAS can read the manifest.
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
`deferClaim`. On `main` it does not meet the reference's table. It becomes one helper,
`relinquish(ctx, r)`, that both `ForgetRun` and the unconfirmed FINISH call, where `r` is the
slot's `*reservation`. Row 2 builds the helper (§4, its planned names); the last column is what
row 3 relies on.

| Operation | `main` | Gap | Needed |
|---|---|---|---|
| Lease slot: owned → deferred | `releaseLease` calls `dropLease` (slot empty), runs the CAS and the roster release, and only then `deferClaim` fills an empty slot | Two steps. A claim pass can reserve the run between them, win its own manifest back and dispatch while the first goroutine is still returning | `deferLease(r)`, one critical section of `leaseMu`: a slot held by `r` becomes `leaseDeferred` and keeps `r`. The slot is cleared with `clearDeferral(r)`, so an older deferral cannot clear a newer one (`clearDeferral` clears by version today). When it is cleared is the paragraph below |
| Manifest release | `releaseLease`: `checkFence`, clear `owner_node` and `lease_expiry`. Errors are logged | None for a live run. Clears the owner of a terminal manifest | Add the terminal check after the fence and return the manifest. A failed release leaves the manifest naming this node; `claimable` already takes a run whose `owner_node` is this node once the local slot is free, and peers take it at `lease_expiry`, which the deferred slot no longer extends |
| Queue entry | `objstore_queue.go:releaseQueued` → `removeOwnedJob(version, node)` | Identity is the node name. A release still retrying its roster CAS removes this node's own later admission of the same run (defect 9) | Released only by the operation that took the slot out, and the slot stays occupied until that release returns, so this process cannot re-admit the run under it. A request that lands late is refused by the roster's ETag. A failed release lapses by `reclaimStaleJobs`: `heartbeatQueues` refreshes only held slots. **The roster entry's shape is not changed**; that is the liveness workstream's |
| Redispatch here | `fsm.go:run` overwrites `m.running[version]`; its deferred delete removes whatever handle is there | A second dispatch replaces the first's handle, and the first's exit then removes the second's: an execution no cancel or lease sweep can reach | `Manager.register` refuses a version already registered and removal takes out only its own handle. On the object backend the lead has ruled that such a run is refused **at claim time** too, so a refused dispatch is the rare case (BoltDB's resume walk, a race); it gives its claim back through `claimReleaser.releaseClaim` and does nothing on BoltDB |

**When a deferred slot comes free.** Row 2's ruling is that a slot stays deferred while its
run's goroutine is registered, most likely cleared by the goroutine's exit and not by a timer.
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
pass after the later of the two. Peers are never held back by either.

After a relinquish the next claimant resumes from the manifest: completed transitions are skipped
(`store.go:resumeAt`), the finisher runs, so **finalizers run again**. The halting transition
runs again only when its halt was never recorded (§8, item 5).

## 4. What row 3 needs from row 2

| | Need | `main` | PR 64 |
|---|---|---|---|
| N1 | An execution's authority is the identity it captured, not a lookup by version at append time | **Absent.** `appendMidRun`, `appendFinish` and `SetRunning` call `ownedEpoch(version)` per call. `fsm.go:beginRun` captures the epoch, but only for `FencingToken` | Present: `Run.token acquisition`, `owns`, `checkAuthority` |
| N2 | Reservations have identity | **Partly** (#68): `reservation` for a claim or START in flight. A deferred slot has none | Present: `lease.op`; the deferral timer calls `abandon(v, op)` |
| N3 | Owned → deferred in one step | **Absent** (§3, row 1) | Present: `retire(v, a, deferRetry)` |
| N4 | Running registration until return; remove only one's own; refuse a second | **Absent** (§3, row 4) | Present: `Manager.dispatch` and `endExecution`, and in the store `leaseExecuting` / `leaseUnwinding`, which pin the slot so the run is not even claimed |
| N5 | Queue release by identity | **Absent** on the roster. #68 keeps the reservation through a claim's compensation, the same technique §3 uses | Present: an `admission` receipt (the acknowledged heartbeat stamp and the registration epoch) |
| N6 | A START reserves its slot before it writes the manifest | Present (#68) | Present |
| N7 | Fence before terminal; a terminal manifest refuses events; the winner is the event key | Present (#66) | **Older.** Its `appendFinish` returns `errRunSettled` for every terminal manifest, so a lost FINISH response is not reconciled |
| N8 | Re-claim of this node's own manifest after a failed release | Present, by node name (`claimable`) | Replaced by the epoch rule |

PR 64 is based on `4ab2d3f`, before #65 to #68, and implements the mixed-format rollout the RFC
removes. It cannot be a base.

**Row 2's surface.** Row 2 is PR 74 (`claude/local-execution-identity`, read at `4a51593`),
accepted in design and not yet merged; row 3's stage 2 starts after it merges. The names below
are from its diff of `objstore_lease.go` and `objstore_store.go`. Its identity is the slot's
`*reservation`, kept through held and deferred and carried on the run. Every request this note
made of row 2 is in it. Source: **74** in PR 74, **R3** row 3 adds it.

| | Row 3 needs | In PR 74 | Source |
|---|---|---|---|
| R1 | The execution's own identity on the run; authority checked by it at each append | `Run.reservation`, `runHandle.reservation`; `held(r)` under `leaseMu`, `ownedEpoch(r)`; `heldReservation(version)` for the sweeps | 74 |
| R2 | Drop only one's own slot | `dropLease(r)`. It leaves the slot deferred while the goroutine executes | 74 |
| R3 | Held → deferred in one step, reporting whether this caller did it and which queue the slot was in | `deferLease(r) (lease, bool)`; the returned lease carries `queue`. `clearDeferral(r)` | 74 |
| R4 | The relinquish step: one-step deferral, fenced manifest release, nothing written to a terminal manifest, and a retry-after hold | `relinquish(ctx, r) (terminal *fsmv1.RunManifest, relinquished bool)`; `retryLater(r)`, called after it returns; `releaseLease(ctx, r)` = relinquish, then clear | 74 |
| R5 | Queue release tied to the slot | `releaseQueued(ctx, name, r)`, only while `reserved(r)` | 74 |
| R6 | One execution per run per process, at dispatch and at claim | `Manager.register` / `deregister` / `endRun`; `beginExecution(r)` in `SetRunning`, `endExecution(r)`; `claimReleaser{releaseClaim, endRun}` | 74 |
| R7 | Two holds on a deferred slot, free when both are gone (§3) | `lease.executing` and `lease.retrying`; `deferSlot` | 74 |
| R8 | Winner: held until the CAS verdict, then deferred through cleanup | `appendFinish`: `deferLease(r)`, and a deferred `clearDeferral(r)` when it returned true | 74 |
| R9 | Loser, unconfirmed, `ErrFsmNotFound` at FINISH, the re-entry, the terminal check in `extendLeases`, the stop on `errRunSettled` | As on `main`: all three FINISH paths return with the slot held | **R3** |

**Row 2 has FINISH keep its slot, deferred, through cleanup and clear it after. Is that what the
finisher table needs?** Yes for the winner, with three conditions. PR 74 implements the winner
row as written here; the other three rows are row 3's.

| Row | Slot | Why |
|---|---|---|
| Superseded | `dropLease(r)`, no deferral | Another node owns the run. Nothing here needs the slot |
| Winner | **Held until the verdict**, then `deferLease(r)`, cleanup, and the clear: `clearDeferral(r)` on a settle, which has no goroutine, or the goroutine's exit otherwise. The clear happens when cleanup fails too | Held, because an unconfirmed attempt must still be able to relinquish. Deferred, so `extendLeases` stops renewing a terminal manifest and `releaseQueued` still finds the slot `r`'s. No retry-after hold: a terminal run is never claimed |
| Loser | `deferLease(r)`. **Only if it returns true**: `releaseQueued`, then `clearDeferral(r)`. If false, nothing | A loser that passes the fence shares `r` with the winner (a settle and the run it raced, as in `TestTerminalDispatch`). Whichever of the two takes the slot out owns the roster release; the other must not clear a slot the first still needs |
| Unconfirmed | `relinquish(ctx, r)`, then `retryLater(r)`. If it returns a terminal manifest instead: re-enter as winner or loser with the slot already deferred, `clearDeferral(r)` after, no retry | §3 |

The three conditions: the deferral follows the CAS verdict and never precedes it; the winner's
cleanup tolerates `deferLease` returning false, because a loser got there first, and then leaves
the roster release and the clear to that loser; and `cleanUpFinished` releases the roster entry
through `releaseQueued(ctx, name, r)`, not by node name.

Row 3 then owns: the four rows in `appendFinish`, the re-entry, the terminal check in
`extendLeases`, the stop on `errRunSettled` in `execute` and `canceller`, and tests 1 to 6 and 12
to 16. Tests 7 to 11 pin row 2's behaviour and PR 74 carries them, except two parts that fall
to row 3: test 8's "claims it again at the next epoch and finishes it", and test 9's "lapses at
the roster timeout", which PR 74 asserts only as "the heartbeat does not refresh it".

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
| 9 | **Queue entry.** A relinquish removes the entry. With the roster release held, a local claim pass does not re-admit the run, and the roster never shows the run admitted by a pass the release then removes. A failed release lapses at the roster timeout | Free the slot before the roster release returns; let the heartbeat refresh a deferred slot |
| 10 | **Redispatch refused** (both backends). A transition blocks; a second dispatch of the version runs no body; `Cancel` still reaches the first; the registry is empty after the first returns. On the object backend, with the manifest made claimable under the running goroutine, a claim pass makes no PUT for the run until the goroutine returns, and claims it on the pass after | Register unconditionally; claim without regard to the registration |
| 11 | **Captured authority.** This node releases a run and claims it again while the first execution is still returning. The first execution's append returns `ErrLeaseLost` and writes no event object | Look the epoch up by version at append time |
| 12 | **Typed outcome before and after the local winner** (both backends for the first clause). `Wait` returns the original error by identity while the winner's cleanup is held and after it returns. With only a loser in flight, and with no local attempt, it returns the reconstructed outcome of the same kind, never the loser's | Call `completeFinish` on the loser path; skip the in-flight wait |
| 13 | **What repeats.** Across a relinquish, finalizers run once more, completed transitions do not, a transition whose halt was recorded does not, one whose halt was not recorded does | Pins the documented contract; no rule to revert |
| 14 | **Heartbeat on a terminal manifest** drops the slot and writes nothing | Remove the terminal check from `extendLeases` |
| 15 | **A mid-run append that meets a terminal manifest** stops the run before the next transition | Log and continue in `canceller` |
| 16 | **Give-up, then a late waiter.** As test 6, but the release cannot read the manifest either. The attempt returns `ErrLeaseLost` and its `finishes` entry is gone. The run is terminal by this node's event. A waiter that arrives afterwards gets `recordedRunErr(manifest)`: the same halt kind and message, **not** the original error by identity | Leave the entry pending, so the waiter polls for a verdict that never comes |

Tests 6 and 9 need a request held or failed at an exact point. `SetPrePut`, `SetFailGet`,
`SetFailPut` and `LostPuts` cover them, with a wrapped HTTP transport where a GET has to fail
once, as `objstore_terminal_test.go` already does. **No new `fsmtest/fake` hook is expected.** If
that turns out wrong I will name the hook to the lead before adding it.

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
| 1 | "Relinquishing uses the existing failed-resume path" | The path exists; its guarantees do not (§3). Row 2 rebuilds it once and `ForgetRun` uses the result. A failed resume gains the same one-step deferral |
| 2 | (silent) how long the relinquishing node waits | The failed-resume interval, `resumeRetryInterval`: ten lease timeouts, five minutes by default. It was sized for a run that cannot be decoded. Peers are not held back. A one-worker deployment waits five minutes to retry a FINISH that failed on a blip. The note keeps this interval; whether this case gets a shorter one is **open, the owner's decision**. Whatever its length, it has to be a hold of its own beside the registration (§3) |
| 3 | A loser "releases only its own lease slot and queue entry" | With the fence passing, a loser and the winner hold the same `*reservation` unless two processes share a node id. "Its own" is the slot held at its captured epoch. The roster cannot carry an identity without defining the admission shape, so identity here is process-local (§3, row 3) |
| 4 | "cannot read → unconfirmed" | Every FINISH failure that is not one of the other three rows, including a failed event PUT. Not `errRunStarted` |
| 5 | "Finalizers may run again … as may the transition that halted the run on an error" | The halting transition repeats only when its halt was not recorded: the CANCEL append failed (`canceller` logs and continues), or the error was not a halt (a response that fails to marshal). A halt whose CANCEL committed is in `completed_states` and is skipped |
| 6 | Defect 8 | Closed by #66 as far as reading shows (§1). Test 3 pins it |
| 7 | Baseline `4a0a445`; "none is started" | Not so for rows 2 and 3: three merged pull requests carry part of them. Table below |
| 8 | Invariant A: "every mutation refuses a terminal manifest (#66)" | `extendLeases` and `releaseLease` do not (§1). Row 3 closes both |
| 9 | (silent) the run metric | "Observed once, by the node that finishes it" (`fsm.go:run`) is false today for a loser and for an unconfirmed finisher. Row 3 makes it true |
| 10 | (silent) a start that cannot be recorded | Known gap, left alone by rows 2 and 3: when `SetRunning`'s write fails it releases the run with no retry-after hold, so once the goroutine returns this node may claim it again on its next pass with no back-off. `main` behaves the same |

What `main` already has of the reference's rows 2 and 3 (item 7):

| PR | Reference row | On `main` | Still to build |
|---|---|---|---|
| #66 | 3 | Fence before terminal in `appendFinish`; a terminal manifest refuses events; the winner is the event key in `EndEventKey`, so a lost FINISH response is reconciled; a loser publishes nothing and writes no history | The loser's slot and roster entry; the unconfirmed row; `extendLeases` and `releaseLease` on a terminal manifest; the stop on `errRunSettled` |
| #67 | 3 | Local outcome precedence: `finishes`, the typed outcome by identity, the wait for an attempt in flight | The re-entry before `settleFinish`; the give-up (test 16) |
| #68 | 2 | `reservation` identity for a claim or a START in flight; a START reserves its slot before it writes the manifest; a claim's compensation keeps its reservation | Identity through held and deferred and on the run; the one-step deferral; the registration; the queue release by identity. All row 2's |

Style: I found no conflict between fsm's `CLAUDE.md` and ampbase's `STYLE.md` that affects this
design. Stage 2 will report any it meets.
