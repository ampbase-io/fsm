# The broken rules, step by step

Each rule below is broken on purpose (`Broken` in the model), and TLC has to find the property named beside it
broken, **by exactly these steps**: `check.sh` compares them, and a rule that is found by any others fails. So
a model that comes to allow a shorter way, through something the code cannot do, is caught here.

A rule that was once broken names the pull request, and its steps are that defect's. The others are rules the
code states that no version merged to `main` is known to have broken, and their steps are what each one is
there to prevent.

The middle column is the Go function a step stands for. All but the broken step are as the code is now, unless
it says otherwise. TLC finds the shortest way, so steps that do not depend on each other may come in either
order: a START may wait as long as it likes before its first request, and a node may be fenced as early as its
peer likes.

## unconditional-delete: OneRunAtATime

**#57.** A finisher deletes its lock whatever it names by then, so it deletes its successor's, and a third run
starts beside the second. This is the lock handoff of the #57 review, step for step. The three STARTs may be of
any workers.

| Step | In the code | |
|---|---|---|
| `BeginStart n1 v1` | `appendStart` | three runs of the resource are started |
| `BeginStart n1 v2` | `appendStart` |  |
| `BeginStart n1 v3` | `appendStart` |  |
| `TakeLock v1` | `takeLock` | A has the lock |
| `Commit v1` | `writeStart` | A runs |
| `RecordFinish n1 v1` | `commitFinish`, its three PUTs | A finishes |
| `Flip n1 v1` | `commitFinish`, the CAS |  |
| `DecideReap v1` | `releaseLock`, the read | A reads that the lock is its own, and pauses |
| `Reap v1` | `takeLock`, `reapTerminalLock` | B finds the lock of a finished run and deletes it |
| `TakeLock v2` | `takeLock` | B has the lock |
| `ReapDecided v1` | `deleteUnchanged` without its `If-Match` | A's delete arrives, and removes B's lock |
| `Commit v2` | `writeStart` | B runs |
| `TakeLock v3` | `takeLock` | C finds no lock |
| `Commit v3` | `writeStart` | C runs beside B |

## reap-without-abort: OneRunAtATime

**#57, closed by #124.** The reader of an old lock whose START has no manifest deletes it, and writes nothing
that would stop the START. This is the *separate START follow-up* of the #57 review: the lock's ETag has not
changed, so the condition on the delete does not help.

| Step | In the code | |
|---|---|---|
| `BeginStart n1 v1` | `appendStart` | two runs of the resource are started |
| `BeginStart n1 v2` | `appendStart` |  |
| `TakeLock v1` | `takeLock` | the first has the lock, and stalls |
| `DecideReap v1` | `scanLocks`, before #124 | a reader sees an old lock and no manifest, and pauses |
| `Commit v1` | `writeStart` | the first START goes on, and its run exists |
| `ReapDecided v1` | `deleteUnchanged` | the reader deletes the lock, which is as it was read |
| `TakeLock v2` | `takeLock` | the second finds no lock |
| `Commit v2` | `writeStart` | it runs beside the first |

## unreserved-start: OwnerHoldsItsRun

**#68.** A START does not reserve its run's slot, so this node's own claim pass takes the run between the
landing of the manifest and its answer. The START then installs its lease over the claim's: the manifest is at
epoch 2, and the lease at 1.

| Step | In the code | |
|---|---|---|
| `BeginStart n1 v1` | `appendStart` | n1 reserves the run's slot and starts |
| `TakeLock v1` | `takeLock` | it creates the lock |
| `CommitUnanswered v1` | `writeStart` | the create is sent, and its answer is slow |
| `Land create v1` | storage | the manifest exists |
| `Claim n1 v1` | `claimReserved` | n1's own claim pass takes it, at epoch 2 |
| `CommitReturns v1` | `leaseStarted` | the answer arrives, and the lease of epoch 1 is installed |

## start-owner: StartToldTheTruth

**#104, #125.** A START that lost the answer to its commit reads the manifest back, finds that another node has
the run by then, and reports failure. The run exists.

| Step | In the code | |
|---|---|---|
| `BeginStart n1 v1` | `appendStart` | n1 reserves the run's slot and starts |
| `TakeLock v1` | `takeLock` | it creates the lock |
| `CommitUnanswered v1` | `writeStart` | the create is sent, and its answer is lost |
| `Fence n1` | `judge`, `fence` | n1's record has expired, and a peer that is judging it fences it. n1 has not noticed |
| `Land create v1` | storage | the run exists |
| `Claim n2 v1` | `claimReserved` | n2 takes the run of a dead owner |
| `Settle v1` | `occupyVersion`, `startCommitted` | n1 reads that n2 has the run, and says the START failed |

## second-claim: OwnerHoldsItsRun

**#104.** A claim is refused by its own first write, whose answer was lost, and writes a second over it. It
then goes by the first, and the second lands: the node's own late write fences it.

| Step | In the code | |
|---|---|---|
| `BeginStart n1 v1` | `appendStart` | n1 reserves the run's slot and starts |
| `TakeLock v1` | `takeLock` | it creates the lock |
| `Commit v1` | `writeStart`, `leaseStarted` | the manifest is created, and n1 holds the lease at epoch 1 |
| `Fence n1` | `judge`, `fence` | n1's record has expired, and a peer that is judging it fences it. n1 has not noticed |
| `ClaimUnanswered n2 v1` | `claimReserved`, `claim` | n2 claims at epoch 2, and the answer is lost |
| `Land claim v1` | storage | it lands |
| `ClaimAgain n2 v1` | `claim`, without its `claimedAt` | sent again and refused, n2 reads its own claim, and claims over it at epoch 3. Not answered either |
| `ResolveClaim n2 v1` | `resolveClaim`, before #104 | n2 reads the manifest at epoch 2, and holds the run at that |
| `Land claim v1` | storage | the second lands: epoch 3 |

## earlier-epoch: OwnerHoldsItsRun

**#104.** A node has lost track of a lease, claims the run again without an answer, and adopts the old lease's
epoch. Its claim then lands. A START that is unknown is what loses track of one.

| Step | In the code | |
|---|---|---|
| `BeginStart n1 v1` | `appendStart` | n1 reserves the run's slot and starts |
| `TakeLock v1` | `takeLock` | it creates the lock |
| `CommitUnanswered v1` | `writeStart` | the create is sent, and its answer is lost |
| `StopAsking v1` | `occupyVersion` | nor can it be read back: `StartUnknownError`, and the slot is free |
| `Land create v1` | storage | the run names n1, at epoch 1 |
| `ClaimUnanswered n1 v1` | `claimReserved` | n1's claim pass finds the run, and claims it at epoch 2. No answer |
| `ResolveClaim n1 v1` | `resolveClaim`, before #104 | n1 reads the manifest at epoch 1, and holds the run at that |
| `Land claim v1` | storage | the claim lands: epoch 2 |

## unguarded-claim: OwnerHoldsItsRun

**#104, in review.** A claim that is not answered and has not landed is dropped, with nothing done to stop it.
It lands, and the run names a live node that is not running it.

| Step | In the code | |
|---|---|---|
| `BeginStart n1 v1` | `appendStart` | n1 reserves the run's slot and starts |
| `TakeLock v1` | `takeLock` | it creates the lock |
| `Commit v1` | `writeStart`, `leaseStarted` | the manifest is created, and n1 holds the lease at epoch 1 |
| `Fence n1` | `judge`, `fence` | n1's record has expired, and a peer that is judging it fences it. n1 has not noticed |
| `ClaimUnanswered n2 v1` | `claimReserved` | n2's claim is not answered |
| `ResolveClaim n2 v1` | `resolveClaim`, as first written | n2 reads that it is not the owner, and drops the claim |
| `Land claim v1` | storage | it lands |

## unguarded-claim: OwnerHoldsAfterUnknownStart

The same, where the claim is the node's own and follows a START that is unknown. Such a START may leave a run
that names a live node and that nobody holds, at lease epoch 1. This run is at epoch 2, which a claim wrote.

| Step | In the code | |
|---|---|---|
| `BeginStart n1 v1` | `appendStart` | n1 reserves the run's slot and starts |
| `TakeLock v1` | `takeLock` | it creates the lock |
| `CommitUnanswered v1` | `writeStart` | the create is sent, and its answer is lost |
| `StopAsking v1` | `occupyVersion` | nor can it be read back: `StartUnknownError`, and the slot is free |
| `Land create v1` | storage | the run names n1, at epoch 1, and nobody holds it. This is allowed |
| `ClaimUnanswered n1 v1` | `claimReserved` | n1's claim pass finds the run, and claims it at epoch 2. No answer |
| `ResolveClaim n1 v1` | `resolveClaim`, as first written | n1 reads that the claim has not landed, and drops it |
| `Land claim v1` | storage | it lands: n1 owns the run at epoch 2, and nobody holds it |

## epoch-not-raised: NoLateWrite

`clearOwner` gives back a claim that may be on its way without raising the lease epoch in its place, so what it
writes is what the claim expects to find.

| Step | In the code | |
|---|---|---|
| `BeginStart n1 v1` | `appendStart` | n1 reserves the run's slot and starts |
| `TakeLock v1` | `takeLock` | it creates the lock |
| `Commit v1` | `writeStart`, `leaseStarted` | the manifest is created, and n1 holds the lease at epoch 1 |
| `Release n1 v1` | `releaseLease` | n1 could not resume the run, and gives it back |
| `ClearOwner n1 v1` | `clearOwner` | the run has no owner, at epoch 1 |
| `ClaimUnanswered n1 v1` | `claimReserved` | n1 claims it at epoch 2. No answer |
| `ResolveClaim n1 v1` | `resolveClaim` | it has not landed, so it is given back as though it had |
| `ClearOwner n1 v1` | `clearOwner`, without raising the epoch | the manifest is written as it was: no owner, epoch 1 |
| `Land claim v1` | storage | the claim still matches, and lands |

## epoch-not-raised: NoLateWriteOnceLost

The same, where the node has lost its registration since. What it decided stays decided.

| Step | In the code | |
|---|---|---|
| `BeginStart n1 v1` | `appendStart` | n1 reserves the run's slot and starts |
| `TakeLock v1` | `takeLock` | it creates the lock |
| `Commit v1` | `writeStart`, `leaseStarted` | the manifest is created, and n1 holds the lease at epoch 1 |
| `Release n1 v1` | `releaseLease` | n1 could not resume the run, and gives it back |
| `ClearOwner n1 v1` | `clearOwner` | the run has no owner, at epoch 1 |
| `ClaimUnanswered n1 v1` | `claimReserved` | n1 claims it at epoch 2. No answer |
| `ResolveClaim n1 v1` | `resolveClaim` | it has not landed, so it is given back as though it had |
| `ClearOwner n1 v1` | `clearOwner`, without raising the epoch | the manifest is written as it was: no owner, epoch 1 |
| `LoseRegistration n1` | `endRegistration` | n1's registration ends |
| `Land claim v1` | storage | the claim still matches, and lands |

## claim-without-death: OneLiveHolder

A claim does not ask whether the owner is dead.

| Step | In the code | |
|---|---|---|
| `BeginStart n1 v1` | `appendStart` | n1 reserves the run's slot and starts |
| `TakeLock v1` | `takeLock` | it creates the lock |
| `Commit v1` | `writeStart`, `leaseStarted` | the manifest is created, and n1 holds the lease at epoch 1 |
| `Claim n2 v1` | `claimable`, without its verdict | n2 takes the run of a live owner |

## claim-any-status: VersionsAreFinal

A claim takes an abort record. **This is a compound fault: no single edit of the code gives it.** Two guards
have to go. `checkStatus`, in `getManifest`, answers an abort record as `startAborted` and never as a run. It
is met twice before a claim is judged: in the scan, where `settleHolder` finishes the abort and offers no run
to claim, and in `casManifest`, which returns that error without calling the claim. Only without it does
`runnable` in `claimable` have an abort record to refuse. The control is of the rule that both keep: a version
that was aborted is never owned.

| Step | In the code | |
|---|---|---|
| `BeginStart n1 v1` | `appendStart` | n1 reserves the run's slot and starts |
| `TakeLock v1` | `takeLock` | it creates the lock |
| `AbortOverdue v1` | `abortStart` | the START has stalled, and a reader aborts it |
| `Claim n2 v1` | `claimReserved`, without `checkStatus` in `getManifest` and `runnable` in `claimable` | n2 reads the abort record as a run without an owner, and claims it |

## no-fence-check: FinishedByItsOwner

A FINISH does not compare the owner and the lease epoch.

| Step | In the code | |
|---|---|---|
| `BeginStart n1 v1` | `appendStart` | n1 reserves the run's slot and starts |
| `TakeLock v1` | `takeLock` | it creates the lock |
| `Commit v1` | `writeStart`, `leaseStarted` | the manifest is created, and n1 holds the lease at epoch 1 |
| `RecordFinish n1 v1` | `commitFinish`, its three PUTs | n1 finishes the run, and pauses |
| `Fence n1` | `judge`, `fence` | n1's record has expired, and a peer that is judging it fences it. n1 has not noticed |
| `Claim n2 v1` | `claimReserved` | n2 has the run, at epoch 2 |
| `Flip n1 v1` | `commitFinish`, without `checkFence` | n1 finishes the run that n2 has |

## blind-abort: VersionsAreFinal

An abort is not a conditional create.

| Step | In the code | |
|---|---|---|
| `BeginStart n1 v1` | `appendStart` | n1 reserves the run's slot and starts |
| `TakeLock v1` | `takeLock` | it creates the lock |
| `Commit v1` | `writeStart`, `leaseStarted` | the manifest is created, and n1 holds the lease at epoch 1 |
| `AbortOverdue v1` | `createAbort`, without its `If-None-Match` | a reader that found no manifest before the commit writes an abort record over the run |

## blind-renewal: EpochsAreFinal

A renewal is not conditional. (Without `superseded` alone the record would stay fenced: what is written again
is a copy of what was read.)

| Step | In the code | |
|---|---|---|
| `Fence n1` | `fence` | a peer fences n1 |
| `Renew n1` | `renew`, `writeNode`, without its `If-Match` | n1 writes the record it last knew, which is not fenced |

## reused-epoch: EpochsAreFinal

A node registers again at the epoch it was fenced at.

| Step | In the code | |
|---|---|---|
| `Fence n1` | `fence` | a peer fences n1 |
| `LoseRegistration n1` | `endRegistration` | n1 notices |
| `Register n1` | `attemptRegistration`, without `issueEpoch` | it registers at epoch 1 again |

## reused-live-epoch: EpochsAdvance

A node registers again at an epoch that nobody has fenced, so no record changes and `EpochsAreFinal` holds.

| Step | In the code | |
|---|---|---|
| `LoseRegistration n1` | `endRegistration` | n1's registration lapses |
| `Register n1` | `attemptRegistration`, without `issueEpoch` | it registers at epoch 1 again |

## flip-before-entry: FinishedRunHasEntry

A FINISH does not wait for the run's resource entry.

| Step | In the code | |
|---|---|---|
| `BeginStart n1 v1` | `appendStart` | n1 reserves the run's slot and starts |
| `TakeLock v1` | `takeLock` | it creates the lock |
| `Commit v1` | `writeStart`, `leaseStarted` | the manifest is created, and n1 holds the lease at epoch 1 |
| `RecordFinish n1 v1` | `commitFinish`, its three PUTs | the event and the marker are written, and the entry is not |
| `Flip n1 v1` | `commitFinish`, the CAS | the run is finished, and no query finds it |

## drop-live-marker: FinishedRunHasMarker

The archive pass drops the marker of a run that is not finished.

| Step | In the code | |
|---|---|---|
| `BeginStart n1 v1` | `appendStart` | n1 reserves the run's slot and starts |
| `TakeLock v1` | `takeLock` | it creates the lock |
| `Commit v1` | `writeStart`, `leaseStarted` | the manifest is created, and n1 holds the lease at epoch 1 |
| `RecordFinish n1 v1` | `commitFinish`, its three PUTs | the event, entry and marker are written |
| `DropMarker v1` | `archiveRun`, `dropMarker` | the pass finds the marker of a run that is live, and deletes it |
| `Flip n1 v1` | `commitFinish`, the CAS | the run is finished, and never archived |

## events-before-history: OutcomeIsKept

The archive pass deletes a run's events before its history exists.

| Step | In the code | |
|---|---|---|
| `BeginStart n1 v1` | `appendStart` | n1 reserves the run's slot and starts |
| `TakeLock v1` | `takeLock` | it creates the lock |
| `Commit v1` | `writeStart`, `leaseStarted` | the manifest is created, and n1 holds the lease at epoch 1 |
| `RecordFinish n1 v1` | `commitFinish`, its three PUTs | the event, entry and marker are written |
| `Flip n1 v1` | `commitFinish`, the CAS | the run is finished, and its history is not written yet |
| `DeleteEvents v1` | `compactRun`, without `ensureHistory` | the FINISH event is gone, and with it the outcome |

# Queue admission

Of `queue.tla`, which `queue.md` describes. The queue has one place, and two in `second-entry` and `heed-is-proof`.
Those that begin with `without` break no rule: they are what can happen when one of the assumptions is not so.

## over-capacity: RosterWithinLimit

`admit` does not ask whether the queue is full.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Submit v2` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `Reserve n1 v2` | `claimQueued`, `reserveClaim` | n1 has the slot of v2 |
| `Admit n1 v2` | `admit` | a second entry, on a queue of one |

## second-entry: OneEntryPerRun

`admit` does not ask whether the run has an entry already (`findJob`, `admissionOccupied`).

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `Reserve n2 v1` | `claimQueued`, `reserveClaim` | n2 has the slot of v1 |
| `Admit n2 v1` | `admit` | a second entry of the same run: both nodes go on to claim it |

## unadmitted-claim: ExecutingIsAdmitted

A claim pass claims a queued run it was not admitted for.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `Dispatch n1 v1` | `beginExecution`, `SetRunning` | n1 executes v1, which has no entry |

## unadmitted-claim: HandlersWithinLimit

The same, until it shows: two handlers run on a queue of one.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Submit v2` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `Dispatch n1 v1` | `beginExecution`, `SetRunning` | n1 executes v1 |
| `Reserve n1 v2` | `claimQueued`, `reserveClaim` | n1 has the slot of v2 |
| `ClaimQueued n1 v2` | `claimReserved` | n1 holds v2 |
| `Dispatch n1 v2` | `beginExecution`, `SetRunning` | a second handler, on a queue of one |

## exclusive-stacks: ExclusiveRunsAlone

`lockKey` gives an exclusive queued run a lock of its own, as if it stacked (`Run.stacks`).

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Submit v2` | `START`, whole | a second run of the resource, beside the first |

## claim-keeps-entry: NoStrandedEntry

**#110, found while it was written.** A claim that lost its run keeps the entry it was admitted with
(`leaveUnclaimed` left out), and gives up the slot that names it.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `CancelClaim n2 v1` | `claimPending` | n2 claims it to cancel it, with no admission |
| `ClaimLost n1 v1` | `claimReserved`, `errClaimLost` | the claim finds the run taken, and nobody gives its entry back |

## lost-lease-keeps-entry: NoStrandedEntry

**#110, found while it was written.** What ends a lease forgets its entry (`leaveLost` and `cleanUpFinished`'s
`releaseQueued` left out). The registration stands, so nobody else may remove it.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `Dispatch n1 v1` | `beginExecution`, `SetRunning` | n1 executes v1 |
| `Finish n1 v1` | `commitFinish` | the run is finished, and nobody gives its entry back |

## no-revision: NoStrandedEntry

**#110, in review.** The roster has no revision. Giving back an entry that is not there leaves the roster as
it was, byte for byte, so the write that adds the entry still finds the ETag it expects.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `AdmitUnanswered n1 v1` | `admit` | the roster write is sent, and its answer is lost |
| `Leave n1 v1` | `releaseQueued`, `leaveQueue` | the entry is not there, and the roster is written as it was |
| `LandRoster` | storage | the admission arrives. Its claim is over, and nobody gives the entry back |

## leave-writes-nothing: NoStrandedEntry

**#110, in review.** The other half of the same defect: `leaveQueue` finds no entry, and does not write the
roster.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `AdmitUnanswered n1 v1` | `admit` | the roster write is sent, and its answer is lost |
| `Leave n1 v1` | `releaseQueued`, `leaveQueue` | the entry is not there, and nothing is written |
| `LandRoster` | storage | the admission arrives. Its claim is over, and nobody gives the entry back |

## left-once: NoStrandedEntry

A removal that storage did not answer is not sent again (`leaveLater` left out).

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `Dispatch n1 v1` | `beginExecution`, `SetRunning` | n1 executes v1 |
| `Finish n1 v1` | `commitFinish` | the run is finished, and its handler has returned |
| `LeaveLostUnanswered n1 v1` | `releaseQueued` | the removal is sent, and never arrives. The entry stays |

## left-once: NoneIsStarved

The same, until it shows: a run waits for ever for the place of one that is finished.
The steps go round: what follows state 11 is repeated for ever.

| Step | In the code | |
|---|---|---|
| `Submit v2` | `START`, whole | the run is durable, and nobody owns it |
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Reserve n1 v2` | `claimQueued`, `reserveClaim` | n1 has the slot of v2 |
| `Admit n1 v2` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v2` | `claimReserved` | n1 holds v2 |
| `Dispatch n1 v2` | `beginExecution`, `SetRunning` | n1 executes v2 |
| `Finish n1 v2` | `commitFinish` | the run is finished, and its handler has returned |
| `LeaveLostUnanswered n1 v2` | `releaseQueued` | the removal is sent, and never arrives |
| `Refused n1 v1` | `admit` | n1 is refused: the place is taken |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `back to state 11` |  | State 1 is the empty bucket |

## leave-by-run: ExecutingIsAdmitted

`leaveQueue` removes the entries of a run, and not the one of an admission.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `Lose n1` | `loseRegistration` | the registration of n1 lapses, and the contexts of its runs end |
| `RegisterAgain n1` | `attemptRegistration` | n1 registers again |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `Dispatch n1 v1` | `beginExecution`, `SetRunning` | n1 executes v1 |
| `LeaveLost n1 v1` | `releaseQueued`, `leaveQueue` | the entry of the earlier registration is given back late, and takes the new one with it |

## left-while-executing: HandlersWithinLimit

**#110, in review.** A lease that is lost gives its entry back at once, and not when the handler returns
(`endExecution`).

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Submit v2` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `Dispatch n1 v1` | `beginExecution`, `SetRunning` | n1 executes v1 |
| `Regenerate v1` | an operator, or another build | the manifest is of another storage generation |
| `WriteRefused n1 v1` | `checkFence`, `endFenced` | a write of n1 is refused, and its lease ends. Its handler has yet to return |
| `Reserve n1 v2` | `claimQueued`, `reserveClaim` | n1 has the slot of v2 |
| `LeaveLost n1 v1` | `releaseQueued`, `leaveQueue` | its entry is given back all the same |
| `Admit n1 v2` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v2` | `claimReserved` | n1 holds v2 |
| `Dispatch n1 v2` | `beginExecution`, `SetRunning` | a second handler, on a queue of one |

## drops-live: LiveEntryIsKept

An admission drops the entries of other nodes without asking whether those are dead (`vacated`).

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `Reserve n2 v1` | `claimQueued`, `reserveClaim` | n2 has the slot of v1 |
| `Admit n2 v1` | `admit` | n2 drops the entry of n1, whose claim is next |

## never-vacated: NoneIsStarved

Nobody drops the entry of a registration that is over (`dropVacated` left out). That of a node that is
gone keeps its place for ever.
The steps go round: what follows state 8 is repeated for ever.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `Lose n1` | `loseRegistration` | the registration of n1 lapses, and the contexts of its runs end |
| `CloseNode n1` | `handOver`, `fenceSelf` | n1 writes that its registration is over and has nothing to wait for |
| `RegisterAgain n1` | `attemptRegistration` | n1 registers again |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Refused n1 v1` | `admit` | n1 is refused: the place is taken |
| `back to state 8` |  | State 1 is the empty bucket |

## no-drain: HandlersWithinLimit

A fenced node's entry is dropped at once, without the drain time (`vacated`). Its handler is still returning.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Submit v2` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `Dispatch n1 v1` | `beginExecution`, `SetRunning` | n1 executes v1 |
| `Reserve n2 v2` | `claimQueued`, `reserveClaim` | n2 has the slot of v2 |
| `Lose n1` | `loseRegistration` | the registration of n1 lapses, and the contexts of its runs end |
| `Expire n1 1` | time | the record of n1 expires |
| `FenceNode n1` | `judge`, `fence` | a peer fences n1 |
| `Admit n2 v2` | `admit` | n2 drops the entry of n1, and has the place |
| `ClaimQueued n2 v2` | `claimReserved` | n2 holds v2 |
| `Dispatch n2 v2` | `beginExecution`, `SetRunning` | a second handler, on a queue of one |

## registers-early: HandlersWithinLimit

**#148.** A node registers again while a queued run of its last registration is still returning, because its record
has expired or is fenced (`draining` left out). To its peers the later epoch is a death with nothing to wait for. The
corpus has it as R14.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Submit v2` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `Dispatch n1 v1` | `beginExecution`, `SetRunning` | n1 executes v1 |
| `Reserve n2 v2` | `claimQueued`, `reserveClaim` | n2 has the slot of v2 |
| `Lose n1` | `loseRegistration` | the registration of n1 lapses, and the contexts of its runs end |
| `Expire n1 1` | time | the record of n1 expires |
| `RegisterAgain n1` | `attemptRegistration` | n1 registers again, with the handler of v1 at work |
| `Admit n2 v2` | `admit` | n2 drops the entry of n1, and has the place |
| `ClaimQueued n2 v2` | `claimReserved` | n2 holds v2 |
| `Dispatch n2 v2` | `beginExecution`, `SetRunning` | a second handler, on a queue of one |

## closes-early: HandlersWithinLimit

A node that closes writes an expiry of 0 while a goroutine is still at work (`quiet` left out).

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Submit v2` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `Dispatch n1 v1` | `beginExecution`, `SetRunning` | n1 executes v1 |
| `Reserve n2 v2` | `claimQueued`, `reserveClaim` | n2 has the slot of v2 |
| `Lose n1` | `loseRegistration` | the registration of n1 lapses, and the contexts of its runs end |
| `CloseNode n1` | `handOver`, `fenceSelf` | n1 writes that its registration is over and has nothing to wait for |
| `Admit n2 v2` | `admit` | n2 drops the entry of n1, and has the place |
| `ClaimQueued n2 v2` | `claimReserved` | n2 holds v2 |
| `Dispatch n2 v2` | `beginExecution`, `SetRunning` | a second handler, on a queue of one |

## without-clocks: HandlersWithinLimit

No rule is broken. **The clock of a peer is further ahead than the margins allow**, and it takes a record for expired
that its node still renews.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Submit v2` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `Dispatch n1 v1` | `beginExecution`, `SetRunning` | n1 executes v1 |
| `Reserve n2 v2` | `claimQueued`, `reserveClaim` | n2 has the slot of v2 |
| `FenceNode n1` | `judge`, `fence` | a peer fences n1, whose record is good |
| `Admit n2 v2` | `admit` | n2 drops the entry of n1, and has the place |
| `ClaimQueued n2 v2` | `claimReserved` | n2 holds v2 |
| `Dispatch n2 v2` | `beginExecution`, `SetRunning` | a second handler, on a queue of one |

## without-no-pause: HandlersWithinLimit

No rule is broken. **The process of a node is paused** past its expiry and the drain time, and goes on.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Submit v2` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `Dispatch n1 v1` | `beginExecution`, `SetRunning` | n1 executes v1 |
| `Reserve n2 v2` | `claimQueued`, `reserveClaim` | n2 has the slot of v2 |
| `Expire n1 1` | time | the record of n1 expires, and n1 has not ended its registration |
| `Drain n1 1` | time | and the drain time after it is over |
| `FenceNode n1` | `judge`, `fence` | a peer fences n1 |
| `Admit n2 v2` | `admit` | n2 drops the entry of n1, and has the place |
| `ClaimQueued n2 v2` | `claimReserved` | n2 holds v2 |
| `Dispatch n2 v2` | `beginExecution`, `SetRunning` | a second handler, on a queue of one |

## without-prompt: HandlersWithinLimit

No rule is broken. **A handler takes longer to return than the drain time** (`Config.DrainTimeout`).

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Submit v2` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `Dispatch n1 v1` | `beginExecution`, `SetRunning` | n1 executes v1 |
| `Reserve n2 v2` | `claimQueued`, `reserveClaim` | n2 has the slot of v2 |
| `Lose n1` | `loseRegistration` | the registration of n1 lapses, and the contexts of its runs end |
| `Expire n1 1` | time | the record of n1 expires |
| `Drain n1 1` | time | and the drain time after it is over, with the handler still at work |
| `FenceNode n1` | `judge`, `fence` | a peer fences n1 |
| `Admit n2 v2` | `admit` | n2 drops the entry of n1, and has the place |
| `ClaimQueued n2 v2` | `claimReserved` | n2 holds v2 |
| `Dispatch n2 v2` | `beginExecution`, `SetRunning` | a second handler, on a queue of one |

## without-one-process: HandlersWithinLimit

No rule is broken. **Two live processes have one node id.** The registration of the second is a death of the first
with nothing to wait for.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Submit v2` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `Dispatch n1 v1` | `beginExecution`, `SetRunning` | n1 executes v1 |
| `Reserve n2 v2` | `claimQueued`, `reserveClaim` | n2 has the slot of v2 |
| `Supersede n1` | `attemptRegistration`, another process | another process registers the node id of n1 |
| `Admit n2 v2` | `admit` | n2 drops the entry of n1, and has the place |
| `ClaimQueued n2 v2` | `claimReserved` | n2 holds v2 |
| `Dispatch n2 v2` | `beginExecution`, `SetRunning` | a second handler, on a queue of one |

## without-no-edits: HandlersWithinLimit

No rule is broken. **Somebody edits the roster**, and removes the entry of a run that executes. Nothing puts it back.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Submit v2` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `Dispatch n1 v1` | `beginExecution`, `SetRunning` | n1 executes v1 |
| `Reserve n1 v2` | `claimQueued`, `reserveClaim` | n1 has the slot of v2 |
| `Edit n1 v1` | an operator | the entry is taken off the roster by hand |
| `Admit n1 v2` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v2` | `claimReserved` | n1 holds v2 |
| `Dispatch n1 v2` | `beginExecution`, `SetRunning` | a second handler, on a queue of one |

## superseded-returns: SupersededStaysDown

**#110, in review.** A node whose id another process has registered since takes that for a fencing, and
registers again (`ErrNodeSuperseded`, `retireLocked`). The two would take the id from each other for ever.

| Step | In the code | |
|---|---|---|
| `Lose n1` | `loseRegistration` | the registration of n1 lapses, and the contexts of its runs end |
| `Supersede n1` | `attemptRegistration`, another process | another process registers the node id of n1 |
| `RegisterOverOther n1` | `attemptRegistration` | n1 registers over it |

## heed-is-proof: LiveRegistrationIsKept

A manifest that names another owner is taken for proof that the registration is over (`heedOwner` only has the
renewal ask the record). A claim that never landed is given back with its node alive.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `ClaimQueuedUnanswered n1 v1` | `claimReserved` | the claim is sent, and its answer is lost |
| `ResolveQueued n1 v1` | `resolveClaim` | the claim is not there, so it is given back |
| `ClearFails n1 v1` | `clearOwner` | the manifest cannot be read, and is asked again later |
| `Leave n1 v1` | `releaseQueued`, `leaveQueue` | its entry is given back, and the release goes on |
| `Reserve n2 v1` | `claimQueued`, `reserveClaim` | n2 has the slot of v1 |
| `Admit n2 v1` | `admit` | the entry is on the roster |
| `ClaimQueued n2 v1` | `claimReserved` | n2 takes the run, which had no owner |
| `HeedOwner n1 v1` | `heedOwner` | the release of n1 finds another owner, and ends a registration that nobody has fenced |

## unfenced-dispatch: DispatchedByItsOwner

`SetRunning` does not ask whether the manifest still names the lease (`checkFence` left out). Clocks are not taken to
be right, or no peer could fence a node that goes on.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `FenceNode n1` | `judge`, `fence` | a peer fences n1 |
| `CancelClaim n2 v1` | `claimPending` | n2 claims it to cancel it, with no admission |
| `Dispatch n1 v1` | `beginExecution`, `SetRunning` | n1 executes the run of n2 |

## cancel-takes-started: StartedRunIsNotSettled

A cancel's claim takes a run that has started (`unstarted` left out), and settles it without its finalizers.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `Dispatch n1 v1` | `beginExecution`, `SetRunning` | n1 executes v1 |
| `Lose n1` | `loseRegistration` | the registration of n1 lapses, and the contexts of its runs end |
| `ExecutionReturns n1 v1` | `endExecution` | the handler returns |
| `CloseNode n1` | `handOver`, `fenceSelf` | n1 writes that its registration is over and has nothing to wait for |
| `CancelClaim n2 v1` | `claimPending` | n2 claims it to cancel it, with no admission |
| `SettleCancel n2 v1` | `cancelOwnedRun` | n2 settles it |

## generation-ignored: OtherGenerationIsLeft

**#110, in review.** An owner goes on writing over a manifest that is of another storage generation by then
(`checkOwnership` left out of `checkFence`).

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `Dispatch n1 v1` | `beginExecution`, `SetRunning` | n1 executes v1 |
| `Regenerate v1` | an operator, or another build | the manifest is of another storage generation |
| `Finish n1 v1` | `commitFinish` | n1 writes its FINISH over it |

# Resume after a crash

Of `resume.tla`, which `resume.md` describes. `Claim 2` begins execution 2, at lease epoch 2. The other steps name
their execution first, and then the transition and the index of its iteration. A run has the one or two
transitions that the steps name, and T1 is repeated only where a step says so.

## complete-without-if-match: RecordOnlyGrows

The COMPLETE is written without its `If-Match`. One that storage was slow with arrives after a takeover, and
puts the manifest back as its sender read it: the owner, the lease epoch and all.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Body 1 1 0` | `execute` | execution 1 runs T1 |
| `PutEvent 1 1 0` | `appendMidRun`, its PUT | its event is written |
| `RecordUnanswered 1 1 0` | `appendMidRun`, the CAS | the write is sent, and is slow |
| `Claim 2` | `claimReserved`, `resumeOne` | another node takes the run |
| `Land COMPLETE 1` | storage | the write arrives, and execution 1 owns the run again |

## unfenced-complete: RecordOnlyGrows

`appendMidRun` does not ask whose the run is (`checkFence` left out). A `412` has it read again, so the
`If-Match` alone does not refuse it.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Claim 2` | `claimReserved`, `resumeOne` | another node takes the run |
| `Body 1 1 0` | `execute` | execution 1 runs T1 |
| `PutEvent 1 1 0` | `appendMidRun`, its PUT | its event is written |
| `Record 1 1 0` | `appendMidRun`, the CAS | execution 1 records its COMPLETE all the same |

## unfenced-complete: RecordedOnce

The same, until both have recorded the transition.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Claim 2` | `claimReserved`, `resumeOne` | another node takes the run |
| `Body 1 1 0` | `execute` | execution 1 runs T1 |
| `PutEvent 1 1 0` | `appendMidRun`, its PUT | its event is written |
| `Record 1 1 0` | `appendMidRun`, the CAS | execution 1 records its COMPLETE all the same |
| `Body 2 1 0` | `execute` | execution 2 runs T1 |
| `PutEvent 2 1 0` | `appendMidRun`, its PUT | its event is written |
| `Record 2 1 0` | `appendMidRun`, the CAS | the manifest takes in a second COMPLETE of T1 |

## manifest-first: RecordedEventExists

The manifest is written before the event it names.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Body 1 1 0` | `execute` | execution 1 runs T1 |
| `PutEvent 1 1 0` | `appendMidRun`, its PUT | the event is still to write |
| `Record 1 1 0` | `appendMidRun`, the CAS | the manifest names an event that is not there, and a crash here leaves it so |

## resume-from-earlier-read: NoneRunAgain

A taker resumes from a manifest that it read before its claim, and not from the one its claim wrote.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Body 1 1 0` | `execute` | execution 1 runs T1 |
| `PutEvent 1 1 0` | `appendMidRun`, its PUT | its event is written |
| `Record 1 1 0` | `appendMidRun`, the CAS | T1 is recorded, after the taker read the manifest |
| `Claim 2` | `claimReserved`, `resumeOne` | the claim lands, and execution 2 goes by the earlier read |
| `Body 2 1 0` | `execute` | it runs T1 again, which is recorded |

## resume-past-iterations: NoneSkipped

`resumeAt` takes a repeated transition that recorded an iteration for one that is done.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Body 1 1 0` | `execute` | execution 1 runs the first iteration of T1, of two |
| `PutEvent 1 1 0` | `appendMidRun`, its PUT | its event is written |
| `Record 1 1 0` | `appendMidRun`, the CAS | the manifest counts one iteration |
| `Claim 2` | `claimReserved`, `resumeOne` | execution 2 begins |
| `Body 2 2 0` | `execute` | it runs T2, and the second iteration of T1 never ran |

## resume-past-iterations: FinishedAfterLast

The same of the last transition: the run finishes without it.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Body 1 1 0` | `execute` | execution 1 runs the first iteration of T1, of two |
| `PutEvent 1 1 0` | `appendMidRun`, its PUT | its event is written |
| `Record 1 1 0` | `appendMidRun`, the CAS | the manifest counts one iteration |
| `Claim 2` | `claimReserved`, `resumeOne` | execution 2 begins |
| `Finalize 2` | `finisher` | execution 2 runs the finalizers |
| `Finish 2` | `commitFinish` | the run has succeeded, and its second iteration never ran |

## append-tried-again: OncePerExecution

A COMPLETE that storage did not confirm is taken for a failure of the transition, so `retry` runs the body
again. This is what `canceller` goes on to avoid.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Body 1 1 0` | `execute` | execution 1 runs T1 |
| `PutEventFails 1 1 0` | `appendMidRun`, its PUT | storage fails |
| `Body 1 1 0` | `execute` | execution 1 runs T1 a second time, though it succeeded |

## refusal-ignored: RefusalStops

An append that is refused is logged as one that storage failed (`ErrLeaseLost` not told apart in `canceller`),
and the execution goes on.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Claim 2` | `claimReserved`, `resumeOne` | another node takes the run |
| `Body 1 1 0` | `execute` | execution 1 runs T1 |
| `PutEvent 1 1 0` | `appendMidRun`, its PUT | its event is written |
| `RecordRefused 1 1 0` | `checkFence`, `canceller` | execution 1 is refused |
| `Body 1 2 0` | `execute` | it runs T2, beside the owner |

## outcome-ignored: HaltIsFinal

A taker does not read the outcome the manifest has (`recordedRunErr` left out of `manifestResource`).

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Body 1 1 0` | `execute` | execution 1 runs T1, which halts the run |
| `PutEvent 1 1 0` | `appendMidRun`, its PUT | its CANCEL is written |
| `Record 1 1 0` | `appendMidRun`, the CAS | the manifest has the outcome |
| `Claim 2` | `claimReserved`, `resumeOne` | execution 2 begins |
| `Body 2 2 0` | `execute` | it runs T2 of a run that was aborted |

## outcome-ignored: OutcomeIsTheFinishers

The same when nothing is left to run: the taker finishes the run as one that succeeded, and the manifest says
that it failed.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Body 1 1 0` | `execute` | execution 1 runs T1 |
| `PutEvent 1 1 0` | `appendMidRun`, its PUT | its event is written |
| `Record 1 1 0` | `appendMidRun`, the CAS | the manifest has it |
| `Body 1 2 0` | `execute` | it runs T2, which halts the run |
| `PutEvent 1 2 0` | `appendMidRun`, its PUT | its CANCEL is written |
| `Record 1 2 0` | `appendMidRun`, the CAS | the manifest has the outcome |
| `Claim 2` | `claimReserved`, `resumeOne` | execution 2 begins |
| `Finalize 2` | `finisher` | execution 2 runs the finalizers |
| `Finish 2` | `commitFinish` | its FINISH has no error, and the manifest has one |

## wins-by-status: FinishedOnce

A FINISH that finds the run finished takes that for its own, and does not ask whose event the manifest names
(`end_event_key`).

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Body 1 1 0` | `execute` | execution 1 runs T1 |
| `PutEvent 1 1 0` | `appendMidRun`, its PUT | its event is written |
| `Record 1 1 0` | `appendMidRun`, the CAS | the manifest has it |
| `Claim 2` | `claimReserved`, `resumeOne` | execution 2 begins |
| `Finalize 1` | `finisher` | execution 1 runs the finalizers |
| `Finalize 2` | `finisher` | execution 2 runs the finalizers |
| `Finish 2` | `commitFinish` | its FINISH is the run's |
| `FinishRefused 1` | `commitFinish` | execution 1 finds the run finished, and reports that it won |

## unconfirmed-is-lost: WinnerIsTold

A FINISH that was not answered is taken for lost when the manifest does not name it, without giving the run
back (`reconcileFinish` without its release).

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Body 1 1 0` | `execute` | execution 1 runs T1 |
| `PutEvent 1 1 0` | `appendMidRun`, its PUT | its event is written |
| `Record 1 1 0` | `appendMidRun`, the CAS | the manifest has it |
| `Finalize 1` | `finisher` | execution 1 runs the finalizers |
| `FinishUnanswered 1` | `commitFinish` | the flip is sent, and its answer is lost |
| `Reconcile 1` | `reconcileFinish` | the manifest does not name it, and execution 1 reports that it lost |
| `Land FINISH 1` | storage | the flip arrives. Its FINISH is the outcome, and nobody cleans up after it |

## goes-on-unrecorded: EveryCompleteIsRecorded

**What the code did before #143.** `canceller` goes on when storage fails to record a COMPLETE. The run succeeds, and
its manifest has no COMPLETE of T1.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Body 1 1 0` | `execute` | execution 1 runs T1 |
| `PutEventFails 1 1 0` | `appendMidRun`, its PUT | storage fails |
| `Finalize 1` | `finisher` | execution 1 runs the finalizers |
| `Finish 1` | `commitFinish` | its FINISH is the run's |

## goes-on-unrecorded: FinalizersAwaitTheRecord

The same, one step on: the finalizers of an execution that succeeded are next, with nothing recorded of T1.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Body 1 1 0` | `execute` | execution 1 runs T1 |
| `PutEventFails 1 1 0` | `appendMidRun`, its PUT | storage fails, and the finalizers are next, with no COMPLETE of T1 |

## goes-on-unrecorded: OneRunAgain

The same: a taker runs two transitions again, and not only the one that was in progress.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Claim 2` | `claimReserved`, `resumeOne` | another node takes the run. Execution 1 does not know |
| `Body 1 1 0` | `execute` | execution 1 runs T1 |
| `PutEventFails 1 1 0` | `appendMidRun`, its PUT | storage fails, and execution 1 goes on without being refused |
| `Body 1 2 0` | `execute` | it runs T2 |
| `Body 2 1 0` | `execute` | execution 2 runs T1 again |
| `PutEvent 2 1 0` | `appendMidRun`, its PUT | its event is written |
| `Record 2 1 0` | `appendMidRun`, the CAS | the manifest has it |
| `Body 2 2 0` | `execute` | and T2 |

## records-again: RecordedOnce

An append that is sent again does not ask whether the manifest names its event already.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Body 1 1 0` | `execute` | execution 1 runs T1 |
| `PutEvent 1 1 0` | `appendMidRun`, its PUT | its event is written |
| `RecordUnanswered 1 1 0` | `appendMidRun`, the CAS | the write is sent, and its answer is lost |
| `Land COMPLETE 1` | storage | it arrives |
| `Record 1 1 0` | `appendMidRun`, the CAS | execution 1 sends it again, and the COMPLETE of T1 is taken in a second time |

## refusal-is-final: RecordedOnce

**#143 as it was at 340abf8,** and as a review of it found. A COMPLETE is taken in and its answer is
lost. Sent again, it is refused before the manifest is read, and a CANCEL is recorded in its place. The run ends there,
though its transition is recorded as done.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Body 1 1 0` | `execute` | execution 1 runs T1 |
| `PutEvent 1 1 0` | `appendMidRun`, its PUT | its event is written |
| `RecordUnanswered 1 1 0` | `appendMidRun`, the CAS | the write is sent, and its answer is lost |
| `Land COMPLETE 1` | storage | it arrives |
| `RetryIsRefused 1 1 0` | `recordEnd`, `haltOnRefusal` | the event is sent again and refused, and the run halts |
| `PutEvent 1 1 0` | `appendMidRun`, its PUT | the event of the CANCEL is written |
| `Record 1 1 0` | `appendMidRun`, the CAS | the CANCEL of T1 is taken in after its COMPLETE |

## asks-only-once: RecordedOnce

The manifest is read once, as the refusal arrives, and not by the write of the CANCEL.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Body 1 1 0` | `execute` | execution 1 runs T1 |
| `PutEvent 1 1 0` | `appendMidRun`, its PUT | its event is written |
| `RecordUnanswered 1 1 0` | `appendMidRun`, the CAS | the write is sent, and its answer is lost |
| `RetryIsRefused 1 1 0` | `recordEnd`, `haltOnRefusal` | the event is sent again and refused. The manifest does not have it yet |
| `PutEvent 1 1 0` | `appendMidRun`, its PUT | the event of the CANCEL is written |
| `Land COMPLETE 1` | storage | the COMPLETE arrives |
| `Record 1 1 0` | `appendMidRun`, the CAS | the CANCEL of T1 is taken in after it |

## stale-dispatch: NoneRunAgain

**On BoltDB, #143 as it was at bdc604e,** and as a review of it found. Two dispatches of a run are
queued. The first records T1 and gives up at T2, whose COMPLETE and CANCEL are both refused. The second then starts
from what the record said before T1.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Body 1 1 0` | `execute` | execution 1 runs T1 |
| `PutEvent 1 1 0` | `appendMidRun`, its PUT | its event is written |
| `Record 1 1 0` | `appendMidRun`, the CAS | the manifest has it |
| `Body 1 2 0` | `execute` | execution 1 runs T2 |
| `CancelInstead 1 2 0` | `haltOnRefusal` | its COMPLETE is refused |
| `GiveUp 1 2 0` | `giveUp` | its CANCEL is refused too, and execution 1 returns |
| `Claim 2` | `register`, `SetRunning` | the second dispatch starts from its snapshot |
| `Body 2 1 0` | `execute` | it runs T1 again |

## iterations-uncounted: NoneRunAgain

The same, where a dispatch is refused if a transition was recorded since its snapshot, and an iteration does not
count. T1 is repeated twice, and the snapshot is from after its first iteration.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `register`, `SetRunning` | execution 1 begins |
| `Body 1 1 0` | `iterate` | its first iteration of T1 |
| `PutEvent 1 1 0` | `appendMidRun`, its PUT | its event is written |
| `Record 1 1 0` | `appendMidRun`, the CAS | it is recorded, and the second dispatch has its snapshot from here |
| `Body 1 1 1` | `iterate` | the second iteration |
| `PutEvent 1 1 1` | `appendMidRun`, its PUT | its event is written |
| `Record 1 1 1` | `appendMidRun`, the CAS | it is recorded |
| `RepeatDone 1 1 2` | `repeater` | the predicate says that T1 is done |
| `PutEvent 1 1 2` | `appendMidRun`, its PUT | its event is written |
| `Record 1 1 2` | `appendMidRun`, the CAS | it is recorded |
| `Body 1 2 0` | `execute` | execution 1 runs T2 |
| `CancelInstead 1 2 0` | `haltOnRefusal` | its COMPLETE is refused |
| `GiveUp 1 2 0` | `giveUp` | its CANCEL is refused too, and execution 1 returns |
| `Claim 2` | `register`, `SetRunning` | the second dispatch starts from its snapshot |
| `Body 2 1 1` | `iterate` | it runs the second iteration again |

## cancel-unheard: AcceptedIsKept

**No rule is broken here: this is the contract.** `Cancel` returning nil says that the request is taken. It takes effect
when it reaches the execution. One accepted on another node may come too late for the owner's next sweep.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Body 1 1 0` | `execute` | execution 1 runs T1 |
| `PutEvent 1 1 0` | `appendMidRun`, its PUT | its event is written |
| `Record 1 1 0` | `appendMidRun`, the CAS | the manifest has it |
| `Cancel` | `requestCancel` | the sentinel is written, and `Cancel` returns nil |
| `Finalize 1` | `finisher` | execution 1 runs the finalizers for a run that succeeded |
| `Finish 1` | `commitFinish` | its FINISH is the run's |

## cancel-while-finishing: KeptWhenOnlyFinishing

**The contract too,** across a recovery, as a review of #143 found it. A run that has completed its last transition is
past canceling, and the owner after it does not ask.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Body 1 1 0` | `execute` | execution 1 runs T1 |
| `PutEvent 1 1 0` | `appendMidRun`, its PUT | its event is written |
| `Record 1 1 0` | `appendMidRun`, the CAS | the manifest has it |
| `Cancel` | `requestCancel` | the sentinel is written, and `Cancel` returns nil |
| `Claim 2` | `claimReserved`, `resumeOne` | the owner crashed, and execution 2 has only the finisher left |
| `Finalize 2` | `finisher` | execution 2 runs the finalizers for a run that succeeded |
| `Finish 2` | `commitFinish` | its FINISH is the run's |

## cancel-ignored: HeardIsKept

**The contract too.** The cancel ends the context of the last transition's handler, which returns success all the same.
That is recorded, and the record decides.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Body 1 1 0` | `execute` | execution 1 runs T1 |
| `PutEvent 1 1 0` | `appendMidRun`, its PUT | its event is written |
| `Cancel` | `requestCancel` | the sentinel is written, and `Cancel` returns nil |
| `Hear 1` | `sweepCancellations`, `cancelRunning` | the cancel ends the context of execution 1 |
| `Record 1 1 0` | `appendMidRun`, the CAS | the manifest has it |
| `Finalize 1` | `finisher` | execution 1 runs the finalizers for a run that succeeded |
| `Finish 1` | `commitFinish` | its FINISH is the run's |

## takes-over-unasked: KeptByTheNextOwner

**What the code did before #151 and #152.** The cancel is accepted while a transition is left, and the owner crashes. The
next one runs what is left before its first sweep.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Cancel` | `requestCancel` | the sentinel is written, and `Cancel` returns nil |
| `Claim 2` | `claimReserved`, `resumeOne` | the owner crashed, and execution 2 takes the run |
| `Body 2 1 0` | `execute` | execution 2 runs T1 |
| `PutEvent 2 1 0` | `appendMidRun`, its PUT | its event is written |
| `Record 2 1 0` | `appendMidRun`, the CAS | the manifest has it |
| `Finalize 2` | `finisher` | execution 2 runs the finalizers for a run that succeeded |
| `Finish 2` | `commitFinish` | its FINISH is the run's |

## unread-is-none: KeptByTheNextOwner

The next owner asks, and takes a read that failed for none.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Cancel` | `requestCancel` | the sentinel is written, and `Cancel` returns nil |
| `Claim 2` | `claimReserved`, `resumeOne` | the owner crashed, and execution 2 takes the run |
| `Ask 2` | `applyRecordedCancel` | storage does not answer, and execution 2 goes on |
| `Body 2 1 0` | `execute` | execution 2 runs T1 |
| `PutEvent 2 1 0` | `appendMidRun`, its PUT | its event is written |
| `Record 2 1 0` | `appendMidRun`, the CAS | the manifest has it |
| `Finalize 2` | `finisher` | execution 2 runs the finalizers for a run that succeeded |
| `Finish 2` | `commitFinish` | its FINISH is the run's |

## cancel-after-the-end: RecordDecides

**#143 as it was at cfb9a17.** A cancel that the last handler ignored is the outcome of the execution that ran it. The
record says that the transition succeeded, and an owner after it would finish the run as succeeded.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Body 1 1 0` | `execute` | execution 1 runs T1 |
| `PutEvent 1 1 0` | `appendMidRun`, its PUT | its event is written |
| `Cancel` | `requestCancel` | the sentinel is written, and `Cancel` returns nil |
| `Hear 1` | `sweepCancellations`, `cancelRunning` | the cancel ends the context of execution 1 |
| `Record 1 1 0` | `appendMidRun`, the CAS | the manifest has it |
| `Finalize 1` | `finisher` | execution 1 runs the finalizers for a run that was canceled |
| `Finish 1` | `commitFinish` | its FINISH is the run's |

## orphan-event: OneEventEach

**No rule is broken here: this is what the code does.** The event is written before the manifest is asked
whose the run is. An owner that lost the run leaves an event that no manifest took in.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Claim 2` | `claimReserved`, `resumeOne` | another node takes the run |
| `Body 1 1 0` | `execute` | execution 1 runs T1 |
| `PutEvent 1 1 0` | `appendMidRun`, its PUT | the first COMPLETE of T1. Its write of the manifest will be refused |
| `Body 2 1 0` | `execute` | execution 2 runs T1 |
| `PutEvent 2 1 0` | `appendMidRun`, its PUT | the second |

## loser-wins: NoLoserWins

**No rule is broken here: this is what the code does.** Storage answers neither the FINISH nor the release that would
have refused it.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Body 1 1 0` | `execute` | execution 1 runs T1 |
| `PutEvent 1 1 0` | `appendMidRun`, its PUT | its event is written |
| `Record 1 1 0` | `appendMidRun`, the CAS | the manifest has it |
| `Finalize 1` | `finisher` | execution 1 runs the finalizers |
| `FinishUnanswered 1` | `commitFinish` | the flip is sent, and its answer is lost |
| `ReleaseUnanswered 1` | `clearOwner`, `reconcileFinish` | the release fails. Execution 1 is told that it lost, and the release is to be sent again |
| `Land FINISH 1` | storage | the flip arrives first. Its FINISH is the outcome |

## renamed-end: ReturnsForAReason

**No rule is broken here: this is what the code does.** The `End` was renamed, so the definition has no finisher by
the name that the run has.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins, and stops before it has done anything |
| `Claim 2` | `claimReserved`, `resumeOne` | another build takes the run, whose definition lacks the finisher |
| `Body 2 1 0` | `execute` | execution 2 runs T1 |
| `PutEvent 2 1 0` | `appendMidRun`, its PUT | its event is written |
| `Record 2 1 0` | `appendMidRun`, the CAS | the manifest has it |
| `Skip 2 2` | `missing` | the stand-in for the finisher runs nothing |
| `PutEvent 2 2 0` | `appendMidRun`, its PUT | the event says that the finisher is done |
| `Record 2 2 0` | `appendMidRun`, the CAS | the manifest has it too. Nothing is left, and execution 2 returns: no finalizers, and no FINISH |

## renamed-end: WholeDefinitionEndsIt

**No rule is broken here: this is what the code does.** The same, and then the build that started the run comes back.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins, and stops before it has done anything |
| `Claim 2` | `claimReserved`, `resumeOne` | another build takes the run, whose definition lacks the finisher |
| `Body 2 1 0` | `execute` | execution 2 runs T1 |
| `PutEvent 2 1 0` | `appendMidRun`, its PUT | its event is written |
| `Record 2 1 0` | `appendMidRun`, the CAS | the manifest has it |
| `Skip 2 2` | `missing` | the stand-in for the finisher runs nothing |
| `PutEvent 2 2 0` | `appendMidRun`, its PUT | the event says that the finisher is done |
| `Record 2 2 0` | `appendMidRun`, the CAS | the manifest has it too, and execution 2 returns |
| `Claim 3` | `claimReserved`, `resumeOne` | the old build takes the run. `resumeAt` is past the end, and execution 3 returns at once |

## renamed-end-halted: ReturnsForAReason

**No rule is broken here: this is what the code does.** A run that has halted goes straight to its finisher, and what
stands in for it is skipped as a transition would be.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins, and stops before it has done anything |
| `Claim 2` | `claimReserved`, `resumeOne` | another build takes the run, whose definition lacks the finisher |
| `Body 2 1 0` | `execute` | execution 2 runs T1, which halts the run |
| `PutEvent 2 1 0` | `appendMidRun`, its PUT | its CANCEL is written |
| `Record 2 1 0` | `appendMidRun`, the CAS | the manifest has the outcome. The rest is skipped, and execution 2 returns: no finalizers, and no FINISH |

## other-finalizers: FinalizersOfItsStart

**No rule is broken here: this is what `current` gives**, and `none` without the finalizers.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins, and stops before it has done anything |
| `Claim 2` | `claimReserved`, `resumeOne` | another build takes the run, whose definition lacks the finisher |
| `Body 2 1 0` | `execute` | execution 2 runs T1 |
| `PutEvent 2 1 0` | `appendMidRun`, its PUT | its event is written |
| `Record 2 1 0` | `appendMidRun`, the CAS | the manifest has it |
| `Finalize 2` | `finisher` | execution 2 runs the finalizers of its own definition |
| `Finish 2` | `commitFinish` | its FINISH is the run's |

## refused-for-ever: IsFinished

**No rule is broken here: this is what `refuse` gives**, if no build with the finisher comes. Nothing happens after the
last step.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Body 1 1 0` | `execute` | execution 1 runs T1 |
| `Claim 2` | `claimReserved`, `resumeOne` | another build takes the run, whose definition lacks the finisher |
| `HandBack 2` | nothing yet | execution 2 has no finisher for the run, and gives it back |
| `PutEvent 1 1 0` | `appendMidRun`, its PUT | its event is written |
| `RecordRefused 1 1 0` | `checkFence`, `canceller` | execution 1 is refused, and stops |

## recorded-finisher-is-done: FixedReturnsForAReason

A fix that changes what is done with a missing finisher, and still goes by the record alone (`remaining`). Execution 2
is of a build without the fix, and execution 3 of one with it.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins, and stops before it has done anything |
| `Claim 2` | `claimReserved`, `resumeOne` | another build takes the run, whose definition lacks the finisher |
| `Body 2 1 0` | `execute` | execution 2 runs T1 |
| `PutEvent 2 1 0` | `appendMidRun`, its PUT | its event is written |
| `Record 2 1 0` | `appendMidRun`, the CAS | the manifest has it |
| `Skip 2 2` | `missing` | the stand-in for the finisher runs nothing |
| `PutEvent 2 2 0` | `appendMidRun`, its PUT | the event says that the finisher is done |
| `Record 2 2 0` | `appendMidRun`, the CAS | the manifest has it too, and execution 2 returns |
| `Claim 3` | `claimReserved`, `resumeOne` | the fixed build takes the run, finds nothing left, and returns |

## stand-in-is-not-seen: RecordDecides

A fix that ends the run, where `last` (`run`, in `fsm.go`) does not know what stands in for the finisher as one. The
cancel is taken for the outcome, though the record says that the last transition succeeded.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins, and stops before it has done anything |
| `Claim 2` | `claimReserved`, `resumeOne` | another build takes the run, whose definition lacks the finisher |
| `Ask 2` | `applyRecordedCancel` | no cancel is recorded |
| `Body 2 1 0` | `execute` | execution 2 runs T1 |
| `PutEvent 2 1 0` | `appendMidRun`, its PUT | its event is written |
| `Cancel` | `requestCancel` | the sentinel is written, and `Cancel` returns nil |
| `Hear 2` | `sweepCancellations`, `cancelRunning` | the cancel ends the context of execution 2 |
| `Record 2 1 0` | `appendMidRun`, the CAS | the manifest has it |
| `Finalize 2` | `finisher` | execution 2 runs the finalizers for a run that was canceled |
| `Finish 2` | `commitFinish` | its FINISH is the run's |

# A run's row on BoltDB

Of `boltrow.tla`, which `boltrow.md` describes. The steps name the run, and then the dispatch: 1 is that of the run's own
`Start`, and 2 that of a Resume.

## dispatch-is-never-stale: NoneRunAgain

**R39 of the corpus.** `SetRunning` does not ask what was recorded since the dispatch was made (`endsRecorded`).

| Step | In the code | |
|---|---|---|
| `Start 1` | `record` | run 1 is started, and its dispatch waits for its turn |
| `Scan 1 2` | `Active` | a Resume reads the record of run 1, for dispatch 2 |
| `Register 1 1` | `register` | the turn of dispatch 1 has come |
| `SetRunning 1 1` | `SetRunning` | dispatch 1 executes run 1 |
| `Complete 1 1` | `canceller`, `record` | a transition ends, and is recorded |
| `GiveUp 1 1` | `giveUp` | storage refuses what is recorded next, and dispatch 1 gives the run up |
| `Dispatch 1 2` | `resumeOne` | dispatch 2 waits for its turn |
| `Register 1 2` | `register` | the turn of dispatch 2 has come |
| `SetRunning 1 2` | `SetRunning` | dispatch 2 executes, though a transition was recorded since it read the record |
| `Ask 1 2` | `applyRecordedCancel` | no cancel is recorded |
| `Complete 1 2` | `canceller`, `record` | it runs that transition again |

## attempts-uncounted: StaleRunsNothing

**What the code did when this was written.** `SetRunning` counts the ends of transitions, and not the attempts that failed.

| Step | In the code | |
|---|---|---|
| `Start 1` | `record` | run 1 is started, and its dispatch waits for its turn |
| `Scan 1 2` | `Active` | a Resume reads the record of run 1, for dispatch 2 |
| `Register 1 1` | `register` | the turn of dispatch 1 has come |
| `SetRunning 1 1` | `SetRunning` | dispatch 1 executes run 1 |
| `Fail 1 1` | `retry`, `record` | an attempt fails, and is recorded |
| `GiveUp 1 1` | `giveUp` | storage refuses what is recorded next, and dispatch 1 gives the run up |
| `Dispatch 1 2` | `resumeOne` | dispatch 2 waits for its turn |
| `Register 1 2` | `register` | the turn of dispatch 2 has come |
| `SetRunning 1 2` | `SetRunning` | dispatch 2 executes from a record without the failed attempt |

## settled-row-is-not-asked: SettledRunsNothing

`SetRunning` does not ask whether the row is of a settled run.

| Step | In the code | |
|---|---|---|
| `Start 1` | `record` | run 1 is started, and its dispatch waits for its turn |
| `CancelWaitingFails 1` | `takePending`, `settle` | a cancel takes the run by its row, and its FINISH fails |
| `Register 1 1` | `register` | the turn of dispatch 1 has come |
| `SetRunning 1 1` | `SetRunning` | the canceled run executes |

## entry-is-not-asked: SettledRunsNothing

`SetRunning` goes by the row alone, and does not ask whether the entry still names the run (`activeIn`).

| Step | In the code | |
|---|---|---|
| `Start 1` | `record` | run 1 is started, and its dispatch waits for its turn |
| `CancelWaiting 1` | `takePending`, `settle` | the run waits to start, so a cancel settles it |
| `Register 1 1` | `register` | the turn of dispatch 1 has come |
| `Start 2` | `record` | the next run of the resource starts, and drops the row of the first |
| `SetRunning 1 1` | `SetRunning` | the first has no row, and executes though it is finished |

## evicts-an-unfinished-row: SettledRunsNothing

**R53 of the corpus.** A START drops the row of a settled run whose FINISH is not recorded.

| Step | In the code | |
|---|---|---|
| `Start 1` | `record` | run 1 is started, and its dispatch waits for its turn |
| `CancelWaitingFails 1` | `takePending`, `settle` | a cancel takes the run by its row, and its FINISH fails |
| `Register 1 1` | `register` | the turn of dispatch 1 has come |
| `Start 2` | `record` | a run of the same id and another action starts, and drops the row of the first |
| `SetRunning 1 1` | `SetRunning` | nothing says any more that the first was canceled, and it executes |

## row-is-seeded-again: SettledRunsNothing

`Active` writes a row of its own over the one that is there.

| Step | In the code | |
|---|---|---|
| `Start 1` | `record` | run 1 is started, and its dispatch waits for its turn |
| `CancelWaitingFails 1` | `takePending`, `settle` | a cancel takes the run by its row, and its FINISH fails |
| `Scan 1 2` | `Active` | a Resume finds the entry, and has the run waiting to start again |
| `Register 1 1` | `register` | the turn of dispatch 1 has come |
| `SetRunning 1 1` | `SetRunning` | the canceled run executes |

## row-is-seeded-again: StartedIsNotSettled

The same, of a run that executes and has recorded nothing yet.

| Step | In the code | |
|---|---|---|
| `Start 1` | `record` | run 1 is started, and its dispatch waits for its turn |
| `Register 1 1` | `register` | the turn of dispatch 1 has come |
| `SetRunning 1 1` | `SetRunning` | dispatch 1 executes run 1 |
| `Scan 1 2` | `Active` | a Resume finds the entry, and has the run waiting to start again |
| `CancelWaiting 1` | `takePending`, `settle` | a cancel settles a run whose handler is at work |

## forget-drops-the-row: WaitingHasItsRow

**R54 of the corpus.** `ForgetRun` drops the row though another dispatch goes by it.

| Step | In the code | |
|---|---|---|
| `Start 1` | `record` | run 1 is started, and its dispatch waits for its turn |
| `Scan 1 2` | `Active` | a Resume reads the record of run 1, for dispatch 2 |
| `Forget 1 2` | `ForgetRun` | it cannot decode the run, and drops the row. The first dispatch still waits, and no cancel finds the run |

## settle-takes-a-started-run: StartedIsNotSettled

`takePending` does not ask whether the run is waiting.

| Step | In the code | |
|---|---|---|
| `Start 1` | `record` | run 1 is started, and its dispatch waits for its turn |
| `Register 1 1` | `register` | the turn of dispatch 1 has come |
| `SetRunning 1 1` | `SetRunning` | dispatch 1 executes run 1 |
| `CancelWaiting 1` | `takePending`, `settle` | a cancel settles a run whose handler is at work |

## does-not-ask: AcceptedIsKept

**What the code did before #152.** A run that is resumed is not asked for a cancel that was recorded.

| Step | In the code | |
|---|---|---|
| `Start 1` | `record` | run 1 is started, and its dispatch waits for its turn |
| `Register 1 1` | `register` | the turn of dispatch 1 has come |
| `SetRunning 1 1` | `SetRunning` | dispatch 1 executes run 1 |
| `CancelStarted 1` | `requestCancel` | the cancel is recorded on the entry, and accepted |
| `Restart` |  | the process stops, and starts again |
| `Scan 1 2` | `Active` | a Resume reads the record of run 1, for dispatch 2 |
| `Dispatch 1 2` | `resumeOne` | dispatch 2 waits for its turn |
| `Register 1 2` | `register` | the turn of dispatch 2 has come |
| `SetRunning 1 2` | `SetRunning` | dispatch 2 has the run |
| `Ask 1 2` | `applyRecordedCancel` | it does not find the cancel, and goes on with the run |

## two-at-once: OneAtATime

`register` does not refuse a run that executes here.

| Step | In the code | |
|---|---|---|
| `Start 1` | `record` | run 1 is started, and its dispatch waits for its turn |
| `Scan 1 2` | `Active` | a Resume reads the record of run 1, for dispatch 2 |
| `Register 1 1` | `register` | the turn of dispatch 1 has come |
| `SetRunning 1 1` | `SetRunning` | dispatch 1 executes run 1 |
| `Dispatch 1 2` | `resumeOne` | dispatch 2 waits for its turn |
| `Register 1 2` | `register` | its turn comes while dispatch 1 executes |
| `SetRunning 1 2` | `SetRunning` | dispatch 2 executes the run too |

## at-once-is-not-asked: AcceptedIsKeptAtOnce

**No rule is broken here: this is what the code does.** The run's own `Start` dispatched it at once, and does not ask.

| Step | In the code | |
|---|---|---|
| `Start 1` | `record` | run 1 is started, and its dispatch waits for its turn |
| `Scan 1 2` | `Active` | a Resume reads the record of run 1, for dispatch 2 |
| `Dispatch 1 2` | `resumeOne` | dispatch 2 waits for its turn |
| `Register 1 2` | `register` | the turn of dispatch 2 has come |
| `SetRunning 1 2` | `SetRunning` | dispatch 2 executes run 1 |
| `CancelStarted 1` | `requestCancel` | the cancel is recorded on the entry, and reaches dispatch 2 |
| `Ask 1 2` | `applyRecordedCancel` | dispatch 2 goes to its finalizers |
| `GiveUp 1 2` | `giveUp` | storage refuses what it records, and it gives the run up |
| `Register 1 1` | `register` | the turn of dispatch 1 has come |
| `SetRunning 1 1` | `SetRunning` | dispatch 1 executes the canceled run, and does not ask |
