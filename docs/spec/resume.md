# The model of a run's progress

`resume.tla` is a TLA+ model of what a run's record says of its transitions, and of what the next owner does with
it. `README.md` says how to run it, and `controls.md` has the steps of its broken rules.

**It is coarse, and stands alone.** It does not extend `fsm.tla`: how a run is claimed, and that its last owner is
dead by then, is checked there. Here a run may be claimed at any moment, and an owner is its lease epoch. The
*execution* of a lease epoch is what one goroutine does with the run. One that lost its run goes on until a
write of it is refused. One that takes no further step has crashed. A run whose START runs it begins with a claim
like any other.

## What was run

| Configuration | Transitions | Repeated | Lease epochs | Unanswered writes |
|---|---|---|---|---|
| `resume-run` | 2 | the second, twice | 3 | 2 |
| `resume-long` | 3 | the second, twice | 3 | 2 |

In both a body may halt the run, as an abort or a cancel does. Run to their end on 23 December 2026, and neither
found a violation:

| Configuration | Distinct states | Depth | Time | On |
|---|---|---|---|---|
| `resume-run` | 1,026,618 | 30 | 18 s | 4 cores |
| `resume-long` | 2,788,471 | 33 | 52 s | the same |

A pull request runs both. Nothing is said beyond these bounds.

## What is checked

| Property | Says |
|---|---|
| `RecordedOnce` | The manifest takes in one COMPLETE of a transition, and one of each iteration |
| `RecordOnlyGrows` | It takes in only what the execution that has the run sent. Nothing recorded is undone, the lease epoch does not fall, and a finished run does not change |
| `RecordedEventExists` | An event that the manifest took in was written before |
| `NoneSkipped` | No body runs before every earlier one has run |
| `NoneRunAgain` | No execution runs a body that was recorded when it took the run, or that it recorded itself |
| `OncePerExecution` | No execution runs a body to its end twice |
| `RefusalStops` | One that was told that the run is not its own runs no further body |
| `HaltIsFinal` | The owner runs no body once the manifest has an outcome |
| `FinishedOnce`, `WinnerIsTold` | One FINISH is the run's. The execution told that it won is the one the manifest names, and that one is not told that it lost once its release is confirmed |
| `FinishedAfterLast` | A run that succeeded ran every body, and its record lacks only COMPLETEs whose recording storage did not confirm |
| `OutcomeIsTheFinishers` | The recorded outcome is the one that the finishing execution computed, or resumed with |

**Three things one might expect do not hold.** `check.sh` has the steps of each, with no rule broken, and fails if a
change comes to keep one:

- **A finished run may lack a COMPLETE** (`unconfirmed-complete`). When storage fails, `canceller` logs it and goes
  on to the next transition. So `completed_states` may have gaps, and FINISH may come without the last COMPLETE.
  Every body has run all the same, and resuming after a gap skips nothing: it goes by the last transition recorded.
- **`events/` may hold the same COMPLETE twice** (`orphan-event`). `appendMidRun` writes the event and then asks the
  manifest whose the run is. An owner that lost the run may leave an event that no manifest took in. Nothing resumes
  from `events/`, so no run is changed by it.
- **An execution may be told that it lost, and its FINISH be the run's all the same** (`loser-wins`). Storage answers
  neither the FINISH nor the release after it, and the FINISH lands before the release is sent again. The run is
  finished once and its outcome stands. Its waiters and its cleanup come from the manifest and the archive pass, and
  no node observes its run metric, as `docs/notes/row-3-finish-outcome.md` says.

## How often a body can run

- **To its end, once per execution.** An execution begins with a claim, or with the START, so the bound is the
  run's lease epoch, and nothing bounds that.
- **An attempt that fails is tried again in place**, as often as it takes. That is on top, and one step in the model.
- **After a crash, every transition since the last recorded COMPLETE runs again**, and not only the one that was in
  progress. That is the same one unless COMPLETEs before it went unconfirmed.
- **Two executions may run a body at once.** The one that lost the run is told when it next writes.

So a body has to bear being run again, also after later transitions have run.

## What allows each step

| Step | In the code | Allowed by | Without it |
|---|---|---|---|
| `Claim` | `claimReserved`, `manifestResource`, `remaining` | The run is not finished. What is resumed is the manifest that the claim wrote: its last recorded transition, count and outcome | `resume-from-earlier-read`, `resume-past-iterations`, `outcome-ignored` |
| `Body` | `iterate`, `execute`, `repeater` | The one before it was appended, or storage did not confirm that. A refusal stops the execution | `refusal-ignored`, `append-tried-again` |
| `PutEvent`, `PutEventFails` | `appendMidRun`, `putIdempotent` | It comes before the manifest | `manifest-first` |
| `Record`, `RecordUnanswered` | `appendMidRun`, `casOwned` | The manifest names this lease, and is as it was read | `unfenced-complete`, `complete-without-if-match` |
| `Finish`, `FinishRefused` | `commitFinish` | The same. The winner is known by its event's key | `wins-by-status` |
| `Reconcile` | `reconcileFinish`, `clearOwner` | The run is given back, so that the flip in flight is refused | `unconfirmed-is-lost` |
| `ReleaseUnanswered`, `ReleaseAgain` | `clearOwner`, `freeSlot`, `resendRelease` | Storage did not answer the release, which is sent until it does | |

These rules were written from the guards, and not from defects found in this repository. The steps in
`controls.md` were read against each rule after TLC gave them.

## What is left out

| Left out | So this is not checked here |
|---|---|
| Registrations, lease slots, queues | `fsm.tla` and `queue.tla` |
| A claim's lost answer | `fsm.tla` |
| ERROR events, and the retry count | Failed attempts, and the error they record |
| Responses and signals | That the last response stands, and that a signal is consumed with its COMPLETE |
| The kinds of outcome | The triple is one value: where the run halted, and which execution said so. That it is written and read whole is `stamp` and `recordedRunErr`'s |
| What finalizers do | They run once in each execution that comes to them, before its FINISH, and so more than once for a run |
| A change of the FSM between owners | `missing`: a recorded transition that is not declared any more |
| BoltDB | One process, and one transaction for the event and the entry |
| Liveness | That a run finishes |

## Keeping it in step

**Compared with the Go code at `9080844393c721b68186232a6eca06f7943a5ae8`** (23 December 2026, storage generation
1016), **which does not have #143.** Since #143 nothing follows a transition until its end is recorded, so what this
page says of a COMPLETE that storage did not confirm is no longer what the code does. The pull request on top of this
one brings the model to it. `StorageGeneration` in `fsm.tla` covers this model too, and the rest of *Keeping it in
step* in `README.md` holds here as well.
