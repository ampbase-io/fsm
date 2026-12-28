# The model of queue admission

`queue.tla` is a TLA+ model of one queue: its roster, the claims that go through it, and what the end of a node's
registration does to both. `README.md` says how to run it, and `controls.md` has its broken rules.

**It is of the design of #148** (storage generation 1017): a roster entry names the registration it was added under, and
while that stands nobody but its node may remove it. Before that an entry went stale by a heartbeat, and a run could be
admitted a second time. The model of that is in the commits of #140, up to `d658616`.

**It extends `fsm.tla`.** Claims, releases, a claim's lost answer, fencing, lapses, crashes and registrations are
that module's actions, used as they are, with what they do to the queue beside them. Four things are not reused:

- **START.** A run here is one whose queued START is durable and left it unowned (`Submit`). `fsm.tla` has one
  lock for all versions, where a queued run that stacks has a lock of its own.
- **FINISH** is the flip alone. The event, entry, marker and archive pass are `fsm.tla`'s to check.
- **Execution.** Here a goroutine is at work from `Dispatch` until it returns, and may outlive its lease.
- **The roster, and time.** Both are new.

## What is promised, and on what conditions

**No more handlers run than the queue's limit** (`HandlersWithinLimit`), whatever their registrations have come to, if
all of these are so. The README's *Queues and exclusivity* tells a user the same.

| Assumption | Says | In the code |
|---|---|---|
| `clocks` | A peer that takes a record's expiry, or the drain time after it, to be over is right | A node stops counting on its record a tenth of `LeaseTimeout` before it expires (`skewAllowance`) |
| `no-pause` | A node has ended its runs' contexts by the time its record expires | A timer of its own (`lapse`), which a process that is suspended does not run |
| `prompt` | A handler returns within the drain time of that | `Config.DrainTimeout`. One that does not is reported (`watchDrain`) |
| `one-process` | No two live processes have one node id | A later registration is a death with nothing to wait for. `ErrNodeSuperseded` stops the first, after the fact |
| `no-edits` | Nobody but the library writes the roster | Nothing puts an entry back |

**Each is needed**: the five controls that begin with `without` leave out one each, break no rule, and end with two
handlers on a queue of one.

**The model has no clock, so each is the order of two moments.** It can say that these orders are enough. It cannot say
that any length of time gives them: that the margins and the drain time add up is arithmetic, and the tests'.

**The rest holds without them**, but for `no-edits`. So with a pause or a wrong clock the queue can run too many
handlers. It does not lose its count, strand a place, or drop the entry of a node that is not dead.

**Two other designs were modelled and not built.** #144, which was closed unmerged, has the model and its steps:

- **B**, longer heartbeats, gives the same limit, and needs a sixth assumption: that a registered node's roster
  heartbeats are in time.
- **D**, an entry that stays until its run is finished, limits the runs that have begun and are not finished, and not the
  handlers. It needs none of `clocks`, `no-pause` and `prompt`. A run that nobody can run again blocks its queue.

## What was run

Every bound is small, and nothing is said beyond it. All have two nodes but `queue-progress-runs`, and a queue of
one place.

| Configuration | Nodes | Versions | Nodes that register twice | Highest lease epoch | Unanswered writes | Assumed | Also |
|---|---|---|---|---|---|---|---|
| `queue-node` | 2 | 1 | 1 | 2 | none | `no-edits` alone | cancels, superseded, generation |
| `queue-pair` | 2 | 2 | none | 1 | none | `no-edits`, `one-process` | cancels, generation |
| `queue-exclusive` | 2 | 2, both exclusive | none | 1 | 1 | the same | cancels |
| `queue-limit` | 2 | 1 | 1 | 2 | 1 | all | cancels, generation |
| `queue-handlers` | 2 | 2 | 1 | 1 | none | all | generation |
| `queue-progress-node` | 2 | 1 | 1 | 2 | 1 | all | checked for liveness alone |
| `queue-progress-runs` | 1 | 2 | 1 | 2 | none | all | checked for liveness alone |
| `queue-loose` | 2 | 1 | 1 | 2 | 1 | `no-edits` alone | cancels, superseded, generation |
| `queue-shared` | 2 | 2 | none | 1 | 1 | `no-edits`, `one-process` | cancels, generation |
| `queue-takeover` | 2 | 2 | none | 2 | none | all | generation |
| `queue-places` | 2 | 2 | 1 | 1 | 1 | all | generation |
| `queue-wide` | 2 | 2 | 1 | 2 | 1 | all | cancels, generation |

*Superseded* lets another process register a node's id. *Generation* lets a manifest become one of another storage
generation, which is here the way that a live node loses one lease and not its registration.

A pull request runs the first seven, and the 28 controls. That took 12 min here, and from 10 to 18 min on GitHub's
runners, where the job has a limit of 30. The seven were run to their end on 24 December 2026, on 4 cores, and
none found a violation:

| Configuration | Distinct states | Depth | Time |
|---|---|---|---|
| `queue-node` | 1,987,671 | 29 | 1 min 1 s |
| `queue-pair` | 1,942,490 | 31 | 1 min 39 s |
| `queue-exclusive` | 2,378,172 | 33 | 2 min 10 s |
| `queue-limit` | 3,732,419 | 35 | 1 min 58 s |
| `queue-handlers` | 2,218,896 | 38 | 1 min 38 s |
| `queue-progress-node` | 1,327,674 | 35 | 2 min 36 s |
| `queue-progress-runs` | 110,069 | 35 | 11 s |

`queue-progress-runs` was also run with one unanswered write, once: 1,897,617 distinct states, and nothing found.

A nightly build runs the next four (`.buildkite/pipeline.yml`). They were run to their end once, on the same day and
machine, and none found a violation:

| Configuration | Distinct states | Depth | Time |
|---|---|---|---|
| `queue-loose` | 32,673,876 | 35 | 18 min 34 s |
| `queue-shared` | 34,164,000 | 35 | 28 min 28 s |
| `queue-takeover` | 343,401 | 41 | 15 s |
| `queue-places` | 45,161,541 | 45 | 37 min 28 s |

`queue-wide` has not been run to its end, so nothing is claimed from it. The same pipeline runs it, by hand and with
`QUEUE_WIDE=yes`. From smaller runs it is expected to have 0.5 to 1.3 billion states.

**A run that finds nothing may have missed a state**, as TLC tells them apart by a 64-bit fingerprint. Its own estimates
of the chance were 0.2% for `queue-places` and less than 0.1% for the others that were run. By the same formula it is
roughly 10 to 50% for a `queue-wide` of the expected size. So one run of that which finds nothing is weak evidence, and
two are better: each picks its hash function anew.

## What is checked

| Property | Says |
|---|---|
| `HandlersWithinLimit` | No more handlers run than the queue's limit. Only where all five assumptions are made |
| `RosterWithinLimit`, `OneEntryPerRun` | The roster never holds more entries than the limit, nor two for one run |
| `ExecutingIsAdmitted` | A handler has its entry on the roster until its registration is dead |
| `LiveEntryIsKept` | An admission drops no other node's entry unless that one's registration is dead |
| `NoStrandedEntry` | While a registration stands, its node knows of every entry that names it, and will give it back. Nobody else may |
| `NoneIsStarved` | No unfinished run waits for ever while a node could run it and the queue has a place that no run of a live process has. Checked in the two `queue-progress` configurations |
| `DispatchedByItsOwner` | No run is dispatched whose manifest does not name the lease |
| `SupersededStaysDown` | A node whose id another process has registered registers no more |
| `LiveRegistrationIsKept` | A manifest that names another owner ends no registration by itself |
| `StartedRunIsNotSettled` | A cancel settles only a run that never started |
| `OtherGenerationIsLeft` | No owner writes over a manifest of another generation |
| `ExclusiveRunsAlone` | Two exclusive runs of one resource are not unfinished at once |
| `FinishedByItsOwner`, `OwnerHoldsItsRun`, `OneLiveHolder`, `NoLateWrite`, `EpochsAreFinal`, `EpochsAdvance` | `fsm.tla`'s, with the queue around them |

A registration is *dead* once its record is fenced or replaced, as in `fsm.tla`. A lapse alone does not make it so.

**A handler that never returns keeps its place for good** if its lease was lost and its node stays registered. That
follows from the design, and no configuration shows it: `NoneIsStarved` takes every handler to return in the end.

**What liveness assumes.** Every step of the protocol that stays possible is taken in the end, the record of a node with
no registration expires, and a peer fences it. Faults, cancels and registering again need never happen. A run whose
lease epoch is at the model's bound is not counted, since nothing can claim it there.

## What allows each step

| Step | In the code | Allowed by | Without it |
|---|---|---|---|
| `Reserve` | `mayTake`, `reserveClaim` | The run can be claimed, and the node has no slot, entry or goroutine for it | `unreserved-start`, in `README.md` |
| `Admit` | `admitQueued`, `admit`, `casQueue` | The run has no entry, and there is room. Any other roster write refuses it | `second-entry`, `over-capacity`, `no-revision` |
| `Admit`, for what it drops | `dropVacated`, `vacated` | Of its own entries those of an earlier registration. Of another node's those of one that has a later registration, or that is fenced and has had its drain time | `drops-live`, `no-drain`; `never-vacated` for doing it at all |
| `ClaimQueued` | `claimReserved` | It was admitted, and still has the slot | `unadmitted-claim` |
| `ClaimLost`, `ResolveQueued` | `claimQueued`, `resolveClaim` | The entry is given back before the slot | `claim-keeps-entry` |
| `Leave`, `LeaveLost` | `releaseQueued`, `leaveQueue`, `leaveLater` | It goes by the admission, writes the roster whether or not the entry is there, and is sent until it is answered | `leave-by-run`, `leave-writes-nothing`, `left-once` |
| `StopLeaving` | `leaveLater` | The registration that the entry names is over, so others can tell | |
| `Dispatch` | `beginExecution`, `SetRunning` | The node holds the lease, no goroutine of the run is at work, and the manifest names the lease | `unfenced-dispatch` |
| `ExecutionReturns` | `endExecution`, `leaveLost` | A lost lease's entry is given back, and only now | `lost-lease-keeps-entry`, `left-while-executing` |
| `Finish` | `commitFinish`, `checkFence` | The manifest names the lease and is of this generation | `generation-ignored` |
| `CancelClaim`, `SettleCancel` | `claimPending`, `cancelOwnedRun` | The run never started | `cancel-takes-started` |
| `Lose` | `endRegistration`, `loseRegistration` | Nothing, as in `fsm.tla`. A manifest is not enough (`heedOwner`) | `heed-is-proof` |
| `FenceNode` | `judge`, `fence` | The record has expired | `without-clocks`, `without-no-pause` |
| `CloseNode` | `handOver`, `fenceSelf`, `clearExpiry` | No goroutine is at work (`quiet`) | `closes-early` |
| `RegisterAgain` | `attemptRegistration`, `draining` | The queued runs of its last registration have returned or had their drain time, whatever its record says, and no other process has its id | `registers-early`, `superseded-returns` |
| `Submit` | `lockKey`, `Run.stacks` | An exclusive run waits for the lock | `exclusive-stacks` |

`endSettled` gives an entry back before the goroutine returns. That is no step of its own here: every caller is that
goroutine, after its handler has returned.

## The defects found in review of #110

| Defect | Broken rule |
|---|---|
| A lost lease gave its place away while its run was still at work | `left-while-executing`. It was found in a re-admission, which is gone |
| An admission nobody waited for landed on a roster that had come back to the bytes it expected | `no-revision`, `leave-writes-nothing` |
| A node whose id was taken by another process registered again | `superseded-returns` |
| An owner wrote over a manifest of another generation | `generation-ignored` |
| Such a run kept its place, having no next owner to free it | `lost-lease-keeps-entry`, which is the general rule |

**Five more were of re-admission or of what its read of the node's record did**, and went with both: a run put back that
a peer had taken, or taken and finished; a takeover that writes no roster and was not seen; a node that went on after it
had read of its own end; and late news that ended a successor. The guard against the last is still in the code
(`invalidate`), for a timer that fires late, and the model has no step for it.

**`superseded-returns` is weaker than its defect.** The other process registers, and then does nothing in the
model. That the two would take the id from each other for ever follows from the step, and is not shown.

**The steps in `controls.md` were read against the code after TLC gave them**, not written down before. One was not a
way the code can go: a node that had crashed closed itself. The model was corrected (`gone`), not the steps.

## What is left out

| Left out | So this is not checked here |
|---|---|
| Lengths of time | See above |
| Several queues, and a limit above one with more runs than places | That one queue does not hold another up. The broken rules use a limit of 2 in places |
| A roster that is missing, seeded or changed in its limit | `casQueue`'s first write, and a limit that is lowered below what is admitted |
| A verdict kept for the rest of a pass (`verdicts`) | A node found alive is not asked again until the next pass. A death is for good, so a kept one is never wrong |
| The order of admission | None is promised |
| Delayed and run-after runs | They are not admitted |
| Runs without a queue that are still returning | `returning`, which makes a node wait for them too while its record is good |
| A node's record that is lost | `awaitRuns`, which puts it back |
| The answer of `SetRunning` | A run whose RUNNING was not confirmed is given back. That its manifest may say RUNNING all the same is not modelled |
| The removals of a node that closes, in one write | `leaveQueues`. Here each entry goes by itself, or stays until it is vacated |
| What the second process of a node id does | See above |
| An operator who repairs a manifest of another generation | The run stays where it is |
| Transitions | A FINISH stands for every write an owner makes |

## Keeping it in step

**Compared with the Go code at `c7e68d13f981fdcf07f51a8abd76c86a1b361f7f`** (24 December 2026, storage generation 1017).
`StorageGeneration` is in `fsm.tla` and covers both. The rest of *Keeping it in step* in `README.md` holds here too.
