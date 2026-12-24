# The model of queue admission

`queue.tla` is a TLA+ model of one queue: its roster, the claims that go through it, re-admission, and what the
end of a node's registration does to both. `README.md` says how to run it, and `controls.md` has its broken rules.

**It extends `fsm.tla`.** Claims, releases, a claim's lost answer, fencing, lapses, crashes and registrations are
that module's actions, used as they are, with what they do to the queue beside them. Four things are not reused:

- **START.** A run here is one whose queued START is durable and left it unowned (`Submit`). `fsm.tla` has one
  lock for all versions, where a queued run that stacks has a lock of its own.
- **FINISH** is the flip alone. The event, entry, marker and archive pass are `fsm.tla`'s to check.
- **Execution.** Here a goroutine is at work from `Dispatch` until it returns, and may outlive its lease.
- **The roster.** It is new.

## What was run

Every bound is small, and nothing is said beyond it. All have two nodes but `queue-progress-runs`, and a queue of
one place.

| Configuration | Nodes | Versions | Nodes that register twice | Highest lease epoch | Unanswered writes | Also |
|---|---|---|---|---|---|---|
| `queue-node` | 2 | 1 | 1 | 2 | 1 | late heartbeats, cancels, superseded, generation |
| `queue-pair` | 2 | 2 | none | 1 | none | late heartbeats, cancels |
| `queue-exclusive` | 2 | 2, both exclusive | none | 1 | 1 | late heartbeats, cancels |
| `queue-progress-node` | 2 | 1 | 1 | 2 | none | checked for liveness alone |
| `queue-progress-runs` | 1 | 2 | 1 | 2 | none | checked for liveness alone |
| `queue-shared` | 2 | 2 | none | 1 | 1 | late heartbeats, cancels |
| `queue-takeover` | 2 | 2 | none | 2 | none | late heartbeats |
| `queue-wide` | 2 | 2 | 1 | 2 | 1 | late heartbeats, cancels |

*Late heartbeats* let the entry of a run that a live node holds be taken for stale. *Superseded* lets another process
register a node's id. *Generation* lets a manifest become one of another storage generation.

A pull request runs the first five. Seven have been run to their end, on 23 December 2026, and none found a violation:

| Configuration | Distinct states | Depth | Time | On |
|---|---|---|---|---|
| `queue-node` | 6,708,482 | 44 | 3 min 35 s | 4 cores |
| `queue-pair` | 439,155 | 37 | 25 s | the same |
| `queue-exclusive` | 1,262,086 | 41 | 1 min 15 s | the same |
| `queue-progress-node` | 156,188 | 38 | 20 s | the same |
| `queue-progress-runs` | 384,099 | 49 | 40 s | the same |
| `queue-shared` | 6,622,928 | 41 | 7 min, with other work running | the same |
| `queue-takeover` | 16,627,816 | 55 | 24 min, with other work running | the same |

**`queue-wide` has not been run to its end, so it shows no more than that nothing was found so far.** It was stopped
after 2 h 35 min on 16 cores with 32 GB, when 49 GB of disk were full: 648,755,515 distinct states with no violation,
at depth 27, and 161,868,993 more on the queue, a number that was still growing. `queue-takeover` alone is 55 deep.
That run was of `edcb0cf`, before `NothingAfterSupersession` and `FinishedRunHasNoEntry`, which are parts of two
properties it did check. To end it needs a larger disk, or smaller bounds.

Every state of `queue-shared` and `queue-takeover` is one of it. Those two are for a nightly run.

## What is checked

| Property | Says |
|---|---|
| `RosterWithinLimit` | The roster never holds more entries than the queue's limit |
| `OneEntryPerRun` | Nor two for one run |
| `ExecutingWithinLimit` | No more runs than the limit execute under a registration that is not dead, but for those listed below |
| `ExecutingIsAdmitted` | What gives that: such a run has its entry on the roster |
| `FewAreOwed` | While heartbeats arrive in time, the only exceptions are runs whose lease was lost and whose handler is slow to return |
| `NoStrandedEntry` | Every entry is one that some node will give back, or one that nobody will because its node crashed or its removal went unanswered. The second kind goes stale |
| `NothingAfterLoss` | A node that has acted on the end of its registration reserves, admits, claims and dispatches nothing under it. `NothingAfterSupersession` is the part of it where another process has its id |
| `DispatchedByItsOwner` | No run is dispatched whose manifest does not name the lease |
| `KeptEntryIsOurs` | A re-admission that has asked everything does not leave an entry for a run another node has. `FinishedRunHasNoEntry` is the part of it where that node has finished the run |
| `SuccessorIsSpared` | News of one registration does not end the next |
| `SupersededStaysDown` | A node whose id another process has registered registers no more |
| `LiveRegistrationIsKept` | A manifest that names another owner ends no registration by itself |
| `RunsReturnFirst` | A node does not register again before its runs have returned, unless its record is fenced. One whose record has expired registers too: here that is a fence and then the registration |
| `StartedRunIsNotSettled` | A cancel settles only a run that never started |
| `OtherGenerationIsLeft` | No owner writes over a manifest of another generation |
| `ExclusiveRunsAlone` | Two exclusive runs of one resource are not unfinished at once |
| `NoneIsStarved` | No unfinished run waits for ever while a node could run it and the queue has a place that no live node's run has. Checked in the two `queue-progress` configurations |
| `FinishedByItsOwner`, `OwnerHoldsItsRun`, `OneLiveHolder`, `NoLateWrite`, `EpochsAreFinal`, `EpochsAdvance` | `fsm.tla`'s, with the queue around them |

A registration is *dead* once its record is fenced or replaced, as in `fsm.tla`. A lapse alone does not make it so.

**The limit is on admissions. Execution can exceed it, in two ways that the model shows and the code has.** Both are
stated here as found. What the queue is to promise has not been decided.

1. **A heartbeat is late.** The roster's heartbeats and the node's renewal are separate, so the entry of a live
   node's run can be taken for stale. The run goes on, and another is admitted beside it. The comment at
   `reclaimStaleJobs` and the reference (*Queues*) call capacity a soft limit for this.
2. **A handler is slow to return.** Only the entries of held leases are refreshed (`renewAdmissions`). Once a lease
   is lost its entry ages, and a handler that takes longer than the lease timeout to return loses its place while
   it is still at work.

Nothing is counted of a registration that is dead: a node that was fenced and does not know it may still execute,
and may still dispatch a run that nobody has taken. `SetRunning` asks the lease and the manifest, not the node's
record. Its writes are refused once another node has the run.

**What liveness assumes.** Every step of the protocol that stays possible is taken in the end, and a node with no
registration is fenced in the end. Faults, late heartbeats, cancels and registering again need never happen. A
run whose lease epoch is at the model's bound is not counted, since nothing can claim it there. It is checked with
no unanswered write.

## What allows each step

| Step | In the code | Allowed by | Without it |
|---|---|---|---|
| `Reserve` | `mayTake`, `reserveClaim` | The run can be claimed, and the node has no slot, entry or goroutine for it | `unreserved-start`, in `README.md` |
| `Admit` | `admit`, `casQueue` | The run has no entry, and there is room. Any other roster write refuses it | `second-entry`, `over-capacity`, `no-revision` |
| `ClaimQueued` | `claimReserved` | It was admitted, and still has the slot | `unadmitted-claim` |
| `ClaimLost`, `ResolveQueued` | `claimQueued`, `resolveClaim` | The entry is given back before the slot | `claim-keeps-entry` |
| `Leave`, `LeaveLost` | `leaveQueue` | It goes by the admission, and writes the roster whether or not the entry is there | `leave-by-run`, `leave-writes-nothing` |
| `Reclaim` | `reclaimStaleJobs`, `holdsEntry` | The entry is stale, and not of a lease this node holds | `own-entry-reclaimed`; `no-reclaim` for doing it at all |
| `Dispatch` | `beginExecution`, `SetRunning` | The node holds the lease, no goroutine of the run is at work, and the manifest names the lease | `unfenced-dispatch` |
| `ExecutionReturns` | `endExecution`, `leaveLost` | A lost lease's entry is given back, and only now | `lost-lease-keeps-entry`, `left-while-executing` |
| `Finish` | `commitFinish`, `checkFence` | The manifest names the lease and is of this generation | `generation-ignored` |
| `CancelClaim`, `SettleCancel` | `claimPending`, `cancelOwnedRun` | The run never started | `cancel-takes-started` |
| `NoticeGone` | `renewAdmissions` | The entry is not on the roster, which is written | `heartbeat-writes-nothing` |
| `Ask`, `Readmit` | `readmit`, `stillOurs` | The manifest names the lease, read after the roster on every attempt | `readmit-on-belief` |
| `CheckRecord` | `checkRegistration` | The node's record is read once the entry may be there | `readmit-without-record` |
| `EndRegistration` | `endRegistration`, `invalidate` | The registration is the one the news is of, and ends for every run | `late-news`, `one-lease-ended` |
| `Lose` | `endRegistration`, `loseRegistration` | Nothing, as in `fsm.tla`. A manifest is not enough (`heedOwner`) | `heed-is-proof` |
| `RegisterAgain` | `attemptRegistration` | Its runs have returned or its record is fenced (or expired, which is a fence here), and no other process has its id | `registers-early`, `superseded-returns` |
| `Submit` | `lockKey`, `Run.stacks` | An exclusive run waits for the lock | `exclusive-stacks` |

## The defects found in review of #110

| Defect | Broken rule |
|---|---|
| A re-admission under way when the lease was lost took the place of a run still at work | `left-while-executing` |
| An admission nobody waited for landed on a roster that had come back to the bytes it expected | `no-revision`, `leave-writes-nothing` |
| A re-admission went by what it had read of the manifest before the roster, and put back a run that a peer had taken, or taken and finished | `readmit-on-belief` |
| A takeover that writes no roster was not seen: a cancel's, or that of a peer whose entry was dropped before its claim | `readmit-without-record` |
| A node that read of its own fencing, or that another process had its id, in a re-admission went on claiming and dispatching | `one-lease-ended` |
| Late news of a registration ended its successor | `late-news` |
| A node whose id was taken by another process registered again | `superseded-returns` |
| An owner wrote over a manifest of another generation | `generation-ignored` |
| Such a run kept its place, having no next owner to free it | `lost-lease-keeps-entry`, which is the general rule: the model has one way to lose a lease and not one for each cause |

**Two cannot be said in this model.** Both are of what is counted and not of what is written: a re-admission that
failed was counted as an admission, and what a roster read showed was forgotten when the write after it failed.
The model has no metrics.

**`superseded-returns` is weaker than its defect.** The other process registers, and then does nothing in the
model. That the two would take the id from each other for ever follows from the step, and is not shown.

**The steps in `controls.md` were read against the defects after TLC gave them**, not written down before. Two
were longer or other than the defect at first, because the model gave an entry back before it had tried to clear
the owner, and took a release for refused where `clearOwner` does not. The model was corrected, not the steps.

## What is left out

| Left out | So this is not checked here |
|---|---|
| Several queues, and a limit above one with more runs than places | That one queue does not hold another up. The broken rules use a limit of 2 in places |
| A roster that is missing, seeded or changed in its limit | `casQueue`'s first write, and a limit that is lowered below what is admitted |
| The order of admission | None is promised |
| Delayed and run-after runs | They are not admitted |
| The answer of `SetRunning` | A run whose RUNNING was not confirmed is given back. That its manifest may say RUNNING all the same is not modelled |
| Shutdown | `handOver`, `leaveQueues` |
| What the second process of a node id does | See above |
| An operator who repairs a manifest of another generation | The run stays where it is |
| Transitions | A FINISH stands for every write an owner makes |
| A clock | A stale entry is one whose node is dead, crashed or no longer refreshes it, or any under late heartbeats. The margins that keep a live one fresh are the tests' |

## Keeping it in step

**Compared with the Go code at `fa5d51cfd0fcf86066cad4e4fcbbb11ad7fc1e99`** (23 December 2026, storage generation
1016). `StorageGeneration` is in `fsm.tla` and covers both. The rest of *Keeping it in step* in `README.md` holds
here too.
