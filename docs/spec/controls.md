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

Of `queue.tla`, which `queue.md` describes. The queue has one place, and two in
`second-entry` and `heed-is-proof`.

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

## unadmitted-claim: ExecutingWithinLimit

The same, until it shows: two runs execute on a queue of one.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Submit v2` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `Dispatch n1 v1` | `beginExecution`, `SetRunning` | n1 executes v1 |
| `Reserve n1 v2` | `claimQueued`, `reserveClaim` | n1 has the slot of v2 |
| `ClaimQueued n1 v2` | `claimReserved` | n1 holds v2 |
| `Dispatch n1 v2` | `beginExecution`, `SetRunning` | a second run executes |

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

**#110, found while it was written.** What ends a lease or a claim forgets its entry (`leaveLost` left out).
The same omission keeps the place of a run whose manifest became one of another generation, which no next
owner frees.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `Lose n1` | `loseRegistration` | the registration of n1 lapses, and the claim with it. Nobody gives its entry back |

## no-revision: NoStrandedEntry

**#110, in review.** The roster has no revision. Giving back an entry that is not there leaves the roster as
it was, byte for byte, so the write that adds the entry still finds the ETag it expects.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `AdmitUnanswered n1 v1` | `admit` | the roster write is sent, and its answer is lost |
| `Leave n1 v1` | `leaveQueue` | the entry is not there, and the roster is written as it was |
| `LandRoster` | storage | the admission arrives. Its claim is over, and nobody gives the entry back |

## leave-writes-nothing: NoStrandedEntry

**#110, in review.** The other half of the same defect: `leaveQueue` finds no entry, and does not write the
roster.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `AdmitUnanswered n1 v1` | `admit` | the roster write is sent, and its answer is lost |
| `Leave n1 v1` | `leaveQueue` | the entry is not there, and nothing is written |
| `LandRoster` | storage | the admission arrives. Its claim is over, and nobody gives the entry back |

## heartbeat-writes-nothing: NoStrandedEntry

A heartbeat that finds the entry of a run gone forgets its identity and does not write the roster
(`renewAdmissions` marks it `changed`). The re-admission it was of may still be on its way.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `Reclaim n2 n1 v1` | `reclaimStaleJobs` | the entry of n1 is late, and is dropped |
| `NoticeGone n1 v1` | `renewAdmissions` | n1 finds its entry gone |
| `Ask n1 v1` | `readmit`, `stillOurs` | n1 reads the roster, and then a manifest that names it |
| `Readmit n1 v1` | `admit` | the write that adds its entry is sent |
| `ReadmitUnanswered n1 v1` | `admit` | its answer is lost |
| `CheckRecord n1 v1` | `checkRegistration` | n1 reads its own record |
| `NoticeGone n1 v1` | `renewAdmissions` | the entry of the re-admission is not there, and nothing is written |
| `LandRoster` | storage | it arrives, and nobody has its identity |

## leave-by-run: ExecutingIsAdmitted

**What #110 is for.** An entry is given back by its run and not by its admission, as before that pull request.
News of an earlier admission frees the place of a later one.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `AdmitUnanswered n1 v1` | `admit` | the roster write is sent, and its answer is lost |
| `Lose n1` | `loseRegistration` | its registration lapses, and the entry is still to give back |
| `RegisterAgain n1` | `attemptRegistration` | n1 registers again |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | a new admission |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `Dispatch n1 v1` | `beginExecution`, `SetRunning` | n1 executes v1 |
| `LeaveLost n1 v1` | `leaveQueue` | the earlier admission is given back, and the later one's entry goes |

## own-entry-reclaimed: ExecutingIsAdmitted

**#110, found while it was written.** `reclaimStaleJobs` takes the entry of a lease this very node holds,
because its heartbeat is late (`holdsEntry` left out).

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `Dispatch n1 v1` | `beginExecution`, `SetRunning` | n1 executes v1 |
| `Reclaim n1 n1 v1` | `reclaimStaleJobs` | n1 drops the entry of the run it executes |

## left-while-executing: ExecutingWithinLimit

**#110, in review.** A re-admission under way when the lease is lost gives its entry back at once, though the
goroutine is still at work, and another run is let in beside it.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Submit v2` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `Dispatch n1 v1` | `beginExecution`, `SetRunning` | n1 executes v1 |
| `Reserve n2 v2` | `claimQueued`, `reserveClaim` | n2 has the slot of v2 |
| `Reclaim n2 n1 v1` | `reclaimStaleJobs` | the entry of n1 is late, and is dropped |
| `NoticeGone n1 v1` | `renewAdmissions` | n1 finds its entry gone |
| `Ask n1 v1` | `readmit`, `stillOurs` | n1 reads the roster, and then a manifest that names it |
| `Readmit n1 v1` | `admit` | the write that adds its entry is sent |
| `LandRoster` | storage | v1 has an entry again |
| `Lose n1` | `loseRegistration` | the registration of n1 lapses while the re-admission is under way. The goroutine has yet to return |
| `LeaveLost n1 v1` | `leaveQueue` | the re-admission gives the entry back, not the goroutine |
| `Admit n2 v2` | `admit` | the entry is on the roster |
| `ClaimQueued n2 v2` | `claimReserved` | n2 holds v2 |
| `Dispatch n2 v2` | `beginExecution`, `SetRunning` | n2 executes v2 beside v1, whose registration nobody has fenced |

## readmit-on-belief: KeptEntryIsOurs

**#110, in review.** A re-admission reads the manifest once, before the roster, and goes on by it whatever
happens to the roster since. It puts back a run that another node has taken.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `FenceNode n1` | `fence` | the registration of n1 is fenced |
| `Reserve n2 v1` | `claimQueued`, `reserveClaim` | n2 begins to take the run |
| `Reclaim n2 n1 v1` | `reclaimStaleJobs` | the entry of n1 is stale |
| `NoticeGone n1 v1` | `renewAdmissions` | n1 finds its entry gone |
| `Ask n1 v1` | `readmit`, `stillOurs` | n1 reads the roster, and then a manifest that names it |
| `Admit n2 v1` | `admit` | n2 is admitted. The write of n1 would be refused, and it would begin again |
| `ClaimQueued n2 v1` | `claimReserved` | n2 takes the run |
| `Reclaim n1 n2 v1` | `reclaimStaleJobs` | the entry of n2 is late, and is dropped |
| `Readmit n1 v1` | `admit` | n1 tries again without reading the manifest again |
| `LandRoster` | storage | the roster write arrives |
| `CheckRecord n1 v1` | `checkRegistration` | n1 does not ask its record either, and keeps an entry for the run of n2 |

## readmit-on-belief: FinishedRunHasNoEntry

**#110, in review, the first round.** The same, where the other node has finished the run by then. Nobody
comes back for the entry.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `FenceNode n1` | `fence` | the registration of n1 is fenced |
| `Reserve n2 v1` | `claimQueued`, `reserveClaim` | n2 begins to take the run |
| `Reclaim n2 n1 v1` | `reclaimStaleJobs` | the entry of n1 is stale |
| `NoticeGone n1 v1` | `renewAdmissions` | n1 finds its entry gone |
| `Ask n1 v1` | `readmit`, `stillOurs` | n1 reads the roster, and then a manifest that names it |
| `Admit n2 v1` | `admit` | n2 is admitted. The write of n1 would be refused, and it would begin again |
| `ClaimQueued n2 v1` | `claimReserved` | n2 takes the run |
| `Dispatch n2 v1` | `beginExecution`, `SetRunning` | n2 executes v1 |
| `Finish n2 v1` | `commitFinish` | n2 finishes v1 |
| `Reclaim n1 n2 v1` | `reclaimStaleJobs` | the roster is empty again |
| `Readmit n1 v1` | `admit` | n1 tries again without reading the manifest again |
| `LandRoster` | storage | the roster write arrives |
| `CheckRecord n1 v1` | `checkRegistration` | n1 does not ask its record either, and keeps an entry for a run that is over |

## readmit-without-record: KeptEntryIsOurs

**#110, in review.** A re-admission reads the manifest after the roster, and not its own record once it is
admitted (`checkRegistration` left out). A takeover that writes no roster, as a cancel's is, goes unseen.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `FenceNode n1` | `fence` | the registration of n1 is fenced |
| `Reclaim n2 n1 v1` | `reclaimStaleJobs` | the entry of n1 is stale |
| `NoticeGone n1 v1` | `renewAdmissions` | n1 finds its entry gone |
| `Ask n1 v1` | `readmit`, `stillOurs` | n1 reads the roster, and then a manifest that names it |
| `Readmit n1 v1` | `admit` | the write that adds its entry is sent |
| `CancelClaim n2 v1` | `claimPending` | n2 claims it to cancel it, and writes no roster |
| `LandRoster` | storage | the roster write arrives |
| `CheckRecord n1 v1` | `checkRegistration` | n1 does not ask its record, and keeps an entry for the run of n2 |

## readmit-without-record: FinishedRunHasNoEntry

**#110, in review, the second round.** The same with no cancel. Another node is admitted, loses its entry
before its claim, and claims and finishes the run while the re-admission is under way.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `FenceNode n1` | `fence` | the registration of n1 is fenced |
| `Reserve n2 v1` | `claimQueued`, `reserveClaim` | n2 has the slot of v1 |
| `Reclaim n2 n1 v1` | `reclaimStaleJobs` | the entry of n1 is stale |
| `NoticeGone n1 v1` | `renewAdmissions` | n1 finds its entry gone |
| `Admit n2 v1` | `admit` | n2 is admitted, and pauses before its claim |
| `Reclaim n1 n2 v1` | `reclaimStaleJobs` | n1 takes the entry of n2 for stale |
| `Ask n1 v1` | `readmit`, `stillOurs` | n1 reads the roster, and then a manifest that still names it |
| `Readmit n1 v1` | `admit` | the write that adds its entry is sent |
| `ClaimQueued n2 v1` | `claimReserved` | n2 takes the run, which writes no roster |
| `Dispatch n2 v1` | `beginExecution`, `SetRunning` | n2 executes v1 |
| `Finish n2 v1` | `commitFinish` | n2 finishes v1 |
| `LandRoster` | storage | the roster is as n1 read it, so the write arrives |
| `CheckRecord n1 v1` | `checkRegistration` | n1 does not ask its record, and keeps an entry for a run that is over |

## one-lease-ended: NothingAfterLoss

**#110, in review.** A re-admission that finds its node fenced gives back its own entry, and leaves the
registration and every other lease standing. The node goes on.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `FenceNode n1` | `fence` | the registration of n1 is fenced |
| `Reclaim n2 n1 v1` | `reclaimStaleJobs` | the entry of n1 is stale |
| `NoticeGone n1 v1` | `renewAdmissions` | n1 finds its entry gone |
| `Ask n1 v1` | `readmit`, `stillOurs` | n1 reads the roster, and then a manifest that names it |
| `Readmit n1 v1` | `admit` | the write that adds its entry is sent |
| `LandRoster` | storage | the roster write arrives |
| `CheckRecord n1 v1` | `checkRegistration` | n1 reads that it is fenced |
| `EndRegistration n1` | `endRegistration` | it gives up the entry, and not the registration |
| `Dispatch n1 v1` | `beginExecution`, `SetRunning` | it dispatches, knowing that it is fenced |

## one-lease-ended: NothingAfterSupersession

**#110, in review, the third round.** The same of a node whose id another process has registered.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `Supersede n1` | `attemptRegistration`, another process | another process registers the node id of n1 |
| `Reclaim n2 n1 v1` | `reclaimStaleJobs` | the entry of n1 is stale |
| `NoticeGone n1 v1` | `renewAdmissions` | n1 finds its entry gone |
| `Ask n1 v1` | `readmit`, `stillOurs` | n1 reads the roster, and then a manifest that names it |
| `Readmit n1 v1` | `admit` | the write that adds its entry is sent |
| `LandRoster` | storage | the roster write arrives |
| `CheckRecord n1 v1` | `checkRegistration` | n1 reads that the record is another's |
| `EndRegistration n1` | `endRegistration` | it gives up the entry, and not the registration |
| `Dispatch n1 v1` | `beginExecution`, `SetRunning` | it dispatches, knowing that it is superseded |

## registers-early: RunsReturnFirst

A node whose registration lapsed registers again before its runs have returned, while its record is good (`errRunsReturning` left out).
The new epoch lets a peer take a run whose handler is still at work, which a peer could otherwise do only by
fencing it.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `Dispatch n1 v1` | `beginExecution`, `SetRunning` | n1 executes v1 |
| `Lose n1` | `loseRegistration` | the registration of n1 lapses |
| `RegisterAgain n1` | `attemptRegistration` | n1 registers again, with v1 at work under the old epoch |

## late-news: SuccessorIsSpared

**#110, in review.** What was read of one registration ends the next one (`invalidate` without comparing
registrations).

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `FenceNode n1` | `fence` | the registration of n1 is fenced |
| `Reclaim n2 n1 v1` | `reclaimStaleJobs` | the entry of n1 is stale |
| `NoticeGone n1 v1` | `renewAdmissions` | n1 finds its entry gone |
| `Ask n1 v1` | `readmit`, `stillOurs` | n1 reads the roster, and then a manifest that names it |
| `Readmit n1 v1` | `admit` | the write that adds its entry is sent |
| `LandRoster` | storage | the roster write arrives |
| `CheckRecord n1 v1` | `checkRegistration` | n1 reads that it is fenced, and pauses |
| `Lose n1` | `loseRegistration` | the renewal finds the same, and ends the registration |
| `RegisterAgain n1` | `attemptRegistration` | n1 registers again |
| `EndRegistration n1` | `endRegistration` | the first news is acted on, and ends the new registration |

## superseded-returns: SupersededStaysDown

**#110, in review.** A node whose id another process has registered since takes that for a fencing, and
registers again (`ErrNodeSuperseded`, `retireLocked`). The two would take the id from each other for ever.

| Step | In the code | |
|---|---|---|
| `Lose n1` | `loseRegistration` | the registration of n1 lapses |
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
| `Leave n1 v1` | `leaveQueue` | its entry is given back, and the release goes on |
| `Reserve n2 v1` | `claimQueued`, `reserveClaim` | n2 has the slot of v1 |
| `Admit n2 v1` | `admit` | the entry is on the roster |
| `ClaimQueued n2 v1` | `claimReserved` | n2 takes the run, which had no owner |
| `HeedOwner n1 v1` | `heedOwner` | the release of n1 finds n2, and ends a registration that nobody has fenced |

## unfenced-dispatch: DispatchedByItsOwner

`SetRunning` does not ask whether the manifest still names the lease (`checkFence` left out).

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `ClaimQueued n1 v1` | `claimReserved` | n1 holds v1 |
| `FenceNode n1` | `fence` | the registration of n1 is fenced |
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
| `FenceNode n1` | `fence` | the registration of n1 is fenced |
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

## no-reclaim: NoneIsStarved

No node drops a stale entry (`reclaimStaleJobs` left out). The entry of a node that crashed keeps its place
for ever, and refuses its own run too. The steps go round: from state 7, the last two are repeated for ever.

| Step | In the code | |
|---|---|---|
| `Submit v1` | `START`, whole | the run is durable, and nobody owns it |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 has the slot of v1 |
| `Admit n1 v1` | `admit` | the entry is on the roster |
| `CrashNode n1` |  | n1 stops, and its process starts again |
| `RegisterAgain n1` | `attemptRegistration` | n1 registers again |
| `Reserve n1 v1` | `claimQueued`, `reserveClaim` | n1 asks again |
| `Refused n1 v1` | `admit` | n1 is refused: another entry of the run is there |
| `back to state 7` |  | the one after that `Reserve`. State 1 is the empty bucket |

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

## goes-on-unrecorded: FinalizersAwaitTheRecord

**Of the rule of #143, which is not in the code compared.** `canceller` goes on when an append is not
confirmed, as it does now.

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

**Of the same rule.** An append that is sent again does not ask whether the manifest names its event already.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Body 1 1 0` | `execute` | execution 1 runs T1 |
| `PutEvent 1 1 0` | `appendMidRun`, its PUT | its event is written |
| `RecordUnanswered 1 1 0` | `appendMidRun`, the CAS | the write is sent, and its answer is lost |
| `Land COMPLETE 1` | storage | it arrives |
| `Record 1 1 0` | `appendMidRun`, the CAS | execution 1 sends it again, and the COMPLETE of T1 is taken in a second time |

## refusal-is-final: RecordedOnce

**Of the same rule, as #143 had it at 340abf8,** and as a review of it found. A COMPLETE is taken in and its answer is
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

The same rule, where the manifest is read once, as the refusal arrives, and not by the write of the CANCEL.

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

**Of the same rule, on BoltDB, as #143 had it at bdc604e,** and as a review of it found. Two dispatches of a run are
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

## unconfirmed-complete: EveryCompleteIsRecorded

**No rule is broken here: this is what the code does.** `canceller` goes on when storage fails to record a
COMPLETE. The run succeeds, and its manifest has no COMPLETE of T1.

| Step | In the code | |
|---|---|---|
| `Claim 1` | `claimReserved`, `resumeOne` | execution 1 begins |
| `Body 1 1 0` | `execute` | execution 1 runs T1 |
| `PutEventFails 1 1 0` | `appendMidRun`, its PUT | storage fails |
| `Finalize 1` | `finisher` | execution 1 runs the finalizers |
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

# What a queue could promise

Of `capacity.tla`, which `capacity.md` describes. The queue has a limit of one. None of its designs is built, so there
is no code to name. These break a rule of a design.

## registers-past-fence: HandlersWithinLimit

F without its first rule. A process waits for its handlers to return before it registers again, but not once its
record is fenced, as `errRunsReturning` does now. The later epoch lets the entry go at once.

| Step | |
|---|---|
| `Submit v1` | the run is durable, and nobody owns it |
| `Submit v2` | the run is durable, and nobody owns it |
| `Admit n1 v1` | n1 puts the entry of v1 on the roster |
| `ClaimQueued n1 v1` | n1 holds v1 |
| `Dispatch n1 v1` | n1 runs v1's handler |
| `Lose n1` | the registration of n1 ends, and the contexts of its runs with it |
| `FenceNode n1` | the registration of n1 is fenced |
| `RegisterAgain n1` | n1 registers again, at the next epoch |
| `Drop n1 n1 v1` | the entry names an earlier epoch |
| `Admit n1 v2` | n1 puts the entry of v2 on the roster |
| `ClaimQueued n1 v2` | n1 holds v2 |
| `Dispatch n1 v2` | the second handler, on a queue of one |

## no-drain: HandlersWithinLimit

F or B without the drain time: an entry goes as soon as its registration is dead.

| Step | |
|---|---|
| `Submit v1` | the run is durable, and nobody owns it |
| `Submit v2` | the run is durable, and nobody owns it |
| `Admit n1 v1` | n1 puts the entry of v1 on the roster |
| `ClaimQueued n1 v1` | n1 holds v1 |
| `Dispatch n1 v1` | n1 runs v1's handler |
| `Lose n1` | the registration of n1 ends, and the contexts of its runs with it |
| `FenceNode n1` | the registration of n1 is fenced |
| `Drop n2 n1 v1` | n2 drops the entry, while the handler has yet to return |
| `Admit n2 v2` | n2 puts the entry of v2 on the roster |
| `ClaimQueued n2 v2` | n2 holds v2 |
| `Dispatch n2 v2` | the second handler, on a queue of one |

## clears-returning: HandlersWithinLimit

F, where the second rule does not spare a run whose lease was lost and whose handler has yet to return.

| Step | |
|---|---|
| `Submit v1` | the run is durable, and nobody owns it |
| `Submit v2` | the run is durable, and nobody owns it |
| `Admit n1 v1` | n1 puts the entry of v1 on the roster |
| `ClaimQueued n1 v1` | n1 holds v1 |
| `Dispatch n1 v1` | n1 runs v1's handler |
| `Regenerate v1` | its manifest is of another storage generation |
| `WriteRefused n1 v1` | the lease ends, and the handler has yet to return |
| `Drop n1 n1 v1` | n1 takes the entry for an orphan |
| `Admit n1 v2` | n1 puts the entry of v2 on the roster |
| `ClaimQueued n1 v2` | n1 holds v2 |
| `Dispatch n1 v2` | the second handler, on a queue of one |

## by-heartbeat: LiveEntryIsKept

F, where a peer goes by a heartbeat after all.

| Step | |
|---|---|
| `Submit v1` | the run is durable, and nobody owns it |
| `Admit n1 v1` | n1 puts the entry of v1 on the roster |
| `Drop n2 n1 v1` | n2 drops the entry of a node whose registration is live |

## keeps-orphans: EntriesGo

F without its second rule. Nothing happens after the last step: n1 is live, so its entry is nobody's to drop.

| Step | |
|---|---|
| `Submit v1` | the run is durable, and nobody owns it |
| `Admit n1 v1` | n1 puts the entry of v1 on the roster |
| `ClaimQueued n1 v1` | n1 holds v1 |
| `Dispatch n1 v1` | n1 runs v1's handler |
| `Finish n1 v1` | n1 finishes v1 |
| `LeaveUnanswered n1 v1` | the removal of its entry is sent, and never arrives |

## clears-when-admitting: NoneIsStarved

F, where a node clears its own orphans only when it has a run to admit to the queue. v1 is of an FSM that n1 alone
runs, and v2 of one that n2 alone runs. Nothing happens after the last step: n2 is live and wants nothing more of the
queue, so its entry stays, and v1 waits for ever.

| Step | |
|---|---|
| `Submit v1` | v1 waits for the queue. It is n1's to run |
| `Submit v2` | the run is durable, and nobody owns it |
| `Admit n2 v2` | n2 puts the entry of v2 on the roster |
| `ClaimQueued n2 v2` | n2 holds v2 |
| `Dispatch n2 v2` | n2 runs v2's handler |
| `Finish n2 v2` | n2 finishes v2 |
| `LeaveUnanswered n2 v2` | the removal of its entry is sent, and never arrives |

## drops-unbegun: BegunWithinLimit

D, where the entry of a dead owner may be dropped if its run has not begun. The owner does not know that it is
dead, and its manifest still names it.

| Step | |
|---|---|
| `Submit v1` | the run is durable, and nobody owns it |
| `Submit v2` | the run is durable, and nobody owns it |
| `Admit n1 v1` | n1 puts the entry of v1 on the roster |
| `ClaimQueued n1 v1` | n1 holds v1 |
| `FenceNode n1` | the registration of n1 is fenced |
| `Drop n2 n1 v1` | n2 drops the entry |
| `Dispatch n1 v1` | n1 begins v1 |
| `Admit n1 v2` | n1 puts the entry of v2 on the roster |
| `ClaimQueued n1 v2` | n1 holds v2 |
| `Dispatch n1 v2` | a second run has begun, on a queue of one |

## gives-back-inherited: BegunWithinLimit

D, where whoever took an entry over gives it back if its run has not begun. The first owner may still begin it.

| Step | |
|---|---|
| `Submit v1` | the run is durable, and nobody owns it |
| `Submit v2` | the run is durable, and nobody owns it |
| `Admit n1 v1` | n1 puts the entry of v1 on the roster |
| `ClaimQueued n1 v1` | n1 holds v1 |
| `FenceNode n1` | the registration of n1 is fenced |
| `Admit n2 v1` | n2 takes the entry over |
| `Lose n2` | the registration of n2 ends before its claim |
| `LeaveLost n2 v1` | n2 gives the entry back |
| `Dispatch n1 v1` | n1 begins v1 |
| `Admit n1 v2` | n1 puts the entry of v2 on the roster |
| `ClaimQueued n1 v2` | n1 holds v2 |
| `Dispatch n1 v2` | a second run has begun, on a queue of one |

The ones below break no rule. They are what a design does not give: without one of its assumptions, or at all.

## without-clocks: HandlersWithinLimit

F, where a peer's clock may run ahead by more than the margins.

| Step | |
|---|---|
| `Submit v1` | the run is durable, and nobody owns it |
| `Submit v2` | the run is durable, and nobody owns it |
| `Admit n1 v1` | n1 puts the entry of v1 on the roster |
| `ClaimQueued n1 v1` | n1 holds v1 |
| `Dispatch n1 v1` | n1 runs v1's handler |
| `FenceNode n1` | n2 takes the record to have expired |
| `Drop n2 n1 v1` | and the drain time to be over |
| `Admit n1 v2` | n1 puts the entry of v2 on the roster |
| `ClaimQueued n1 v2` | n1 holds v2 |
| `Dispatch n1 v2` | the second handler, on a queue of one |

## without-no-pause: HandlersWithinLimit

F, where a process may be paused, and ends no context when its record expires.

| Step | |
|---|---|
| `Submit v1` | the run is durable, and nobody owns it |
| `Submit v2` | the run is durable, and nobody owns it |
| `Admit n1 v1` | n1 puts the entry of v1 on the roster |
| `ClaimQueued n1 v1` | n1 holds v1 |
| `Dispatch n1 v1` | n1 runs v1's handler |
| `Expire n1 1` | the record of n1 expires, and n1 has not ended anything |
| `Drain n1 1` | the drain time after that is over |
| `FenceNode n1` | the registration of n1 is fenced |
| `Drop n2 n1 v1` | n2 drops the entry |
| `Admit n1 v2` | n1 puts the entry of v2 on the roster |
| `ClaimQueued n1 v2` | n1 holds v2 |
| `Dispatch n1 v2` | the second handler, on a queue of one |

## without-prompt: HandlersWithinLimit

F, where a handler may take longer than the drain time to return.

| Step | |
|---|---|
| `Submit v1` | the run is durable, and nobody owns it |
| `Submit v2` | the run is durable, and nobody owns it |
| `Admit n1 v1` | n1 puts the entry of v1 on the roster |
| `ClaimQueued n1 v1` | n1 holds v1 |
| `Dispatch n1 v1` | n1 runs v1's handler |
| `Lose n1` | the registration of n1 ends, and the contexts of its runs with it |
| `Expire n1 1` | the record of n1 expires |
| `Drain n1 1` | the drain time is over, and the handler has not returned |
| `FenceNode n1` | the registration of n1 is fenced |
| `Drop n2 n1 v1` | n2 drops the entry |
| `Admit n2 v2` | n2 puts the entry of v2 on the roster |
| `ClaimQueued n2 v2` | n2 holds v2 |
| `Dispatch n2 v2` | the second handler, on a queue of one |

## without-one-process: HandlersWithinLimit

F, where two live processes may have one node id. The later one's epoch lets the entry go at once.

| Step | |
|---|---|
| `Submit v1` | the run is durable, and nobody owns it |
| `Submit v2` | the run is durable, and nobody owns it |
| `Admit n1 v1` | n1 puts the entry of v1 on the roster |
| `ClaimQueued n1 v1` | n1 holds v1 |
| `Dispatch n1 v1` | n1 runs v1's handler |
| `Supersede n1` | another process registers the node id of n1 |
| `Drop n2 n1 v1` | the entry names an earlier epoch |
| `Admit n1 v2` | n1 puts the entry of v2 on the roster |
| `ClaimQueued n1 v2` | n1 holds v2 |
| `Dispatch n1 v2` | the second handler, on a queue of one |

## without-no-edits: HandlersWithinLimit

F, where an operator may remove an entry.

| Step | |
|---|---|
| `Submit v1` | the run is durable, and nobody owns it |
| `Submit v2` | the run is durable, and nobody owns it |
| `Admit n1 v1` | n1 puts the entry of v1 on the roster |
| `ClaimQueued n1 v1` | n1 holds v1 |
| `Dispatch n1 v1` | n1 runs v1's handler |
| `Edit n1 v1` | an operator removes n1's entry |
| `Admit n1 v2` | n1 puts the entry of v2 on the roster |
| `ClaimQueued n1 v2` | n1 holds v2 |
| `Dispatch n1 v2` | the second handler, on a queue of one |

## without-loop: HandlersWithinLimit

B, where a node's roster heartbeats may be late while it is registered.

| Step | |
|---|---|
| `Submit v1` | the run is durable, and nobody owns it |
| `Submit v2` | the run is durable, and nobody owns it |
| `Admit n1 v1` | n1 puts the entry of v1 on the roster |
| `ClaimQueued n1 v1` | n1 holds v1 |
| `Dispatch n1 v1` | n1 runs v1's handler |
| `Drop n2 n1 v1` | the entry has gone stale |
| `Admit n1 v2` | n1 puts the entry of v2 on the roster |
| `ClaimQueued n1 v2` | n1 holds v2 |
| `Dispatch n1 v2` | the second handler, on a queue of one |

## interleaved: BegunWithinLimit

F, with every assumption: a run that has begun and is given back leaves its place to another.

| Step | |
|---|---|
| `Submit v1` | the run is durable, and nobody owns it |
| `Submit v2` | the run is durable, and nobody owns it |
| `Admit n1 v1` | n1 puts the entry of v1 on the roster |
| `ClaimQueued n1 v1` | n1 holds v1 |
| `Dispatch n1 v1` | n1 runs v1's handler |
| `GiveBack n1 v1` | n1 gives v1 back |
| `ClearQueued n1 v1` | nobody owns it |
| `Leave n1 v1` | its entry is given back |
| `Admit n1 v2` | n1 puts the entry of v2 on the roster |
| `ClaimQueued n1 v2` | n1 holds v2 |
| `Dispatch n1 v2` | a second run has begun, and the first is not finished |

## same-run-twice: HandlersWithinLimit

D, with every assumption: the entry follows the run, and its old handler may still be returning.

| Step | |
|---|---|
| `Submit v1` | the run is durable, and nobody owns it |
| `Admit n1 v1` | n1 puts the entry of v1 on the roster |
| `ClaimQueued n1 v1` | n1 holds v1 |
| `Dispatch n1 v1` | n1 runs v1's handler |
| `Lose n1` | the registration of n1 ends, and the contexts of its runs with it |
| `FenceNode n1` | the registration of n1 is fenced |
| `Admit n2 v1` | n2 takes the entry over |
| `ClaimQueued n2 v1` | n2 holds v1 |
| `Dispatch n2 v1` | the second handler, of the same run |

## blocked-queue: NoneIsStarved

D, with every assumption: nobody can run v1 again, for whatever reason. Nothing happens after the last step, and v2
waits for ever.

| Step | |
|---|---|
| `Submit v2` | v2 will wait for the queue |
| `Submit v1` | the run is durable, and nobody owns it |
| `Admit n1 v1` | n1 puts the entry of v1 on the roster |
| `ClaimQueued n1 v1` | n1 holds v1 |
| `Dispatch n1 v1` | n1 runs v1's handler |
| `GiveBack n1 v1` | n1 gives v1 back |
| `ClearQueued n1 v1` | nobody owns it |
| `Leave n1 v1` | its entry stays, as the run has begun and is not finished |
