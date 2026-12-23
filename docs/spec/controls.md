# The broken rules, step by step

Each rule below is broken on purpose (`Broken` in `fsm.tla`), and TLC has to find the property named beside it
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
| `LoseRegistration n1` | `loseRegistration` | n1's registration ends |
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
| `LoseRegistration n1` | `loseRegistration` | n1 notices |
| `Register n1` | `attemptRegistration`, without `issueEpoch` | it registers at epoch 1 again |

## reused-live-epoch: EpochsAdvance

A node registers again at an epoch that nobody has fenced, so no record changes and `EpochsAreFinal` holds.

| Step | In the code | |
|---|---|---|
| `LoseRegistration n1` | `loseRegistration` | n1's registration lapses |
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
