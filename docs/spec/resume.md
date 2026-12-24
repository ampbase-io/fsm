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

A pull request runs both, and the three of *The rule of #143*. Nothing is said beyond these bounds.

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

## The rule of #143

#143 is to hold a run until the end of its transition is recorded: no next transition, iteration, finalizer or FINISH
before that. It is not in the code compared here. The model has it as a switch, `UntilRecorded`, checked in three
configurations of its own:

| Configuration | Transitions | Repeated | Lease epochs | Unanswered writes | Also | Distinct states | Time, 4 cores |
|---|---|---|---|---|---|---|---|
| `resume-recorded` | 2 | the second, twice | 3 | 2 | | 406,243 | 10 s |
| `resume-refused` | 2 | the second, twice | 3 | 1 | storage refuses the COMPLETE of the first for good | 3,947 | 1 s |
| `resume-late` | 2 | the second, twice | 3 | 2 | storage may refuse a COMPLETE that is sent again | 1,824,421 | 38 s |

**The rule does what it is for, within those bounds.** Everything in the table above holds with it, and so do three more:

| Property | Says |
|---|---|
| `EveryCompleteIsRecorded` | A run that succeeded has the COMPLETE of every transition |
| `FinalizersAwaitTheRecord` | No finalizer runs before the end of every body that the execution ran is recorded |
| `OneRunAgain` | An execution runs again at most one body that an earlier one had run, or one iteration |

An append is sent again under the same key, and does nothing if the manifest names its event already. A cancel waits
for the record. When storage refuses a COMPLETE for good, a CANCEL is recorded in its place, and the run ends with that.
If the CANCEL is refused too, the run is given back with no FINISH. The next owner then comes to the same transition and
the same refusal: nothing in the rule ends that.

**The CANCEL's own write has to ask whether the COMPLETE it stands in for was taken in after all.** An attempt that was
not answered may have been, and may yet be. If so the transition is recorded, no CANCEL is written, and the run goes on.
To ask once, when the refusal arrives, is not enough (`asks-only-once`). #143 does both since 7d460e4, and before it did
neither (`refusal-is-final`).
A response that does not encode, and a failure that ends the retries, are a body that halts here, as they are recorded.

**`events/` may still hold a COMPLETE twice.**

**A second dispatch on BoltDB may start from an old snapshot** (`stale-dispatch`). There an execution is a dispatch, with
no lease to refuse it. One queued before a transition was recorded, and started after the first gave the run up, runs
that transition again. #143 at bdc604e let it. Since cfb9a17 `SetRunning` refuses it when more ends were recorded than
its snapshot had. An iteration has to count as much as a transition (`iterations-uncounted`), and does. On the object backend the claim's own write gives
the snapshot, so there is no old one.

When the rule is merged, `UntilRecorded` becomes what the code does, `unconfirmed-complete` goes, and the section above
and the one below are changed to say so.

## A cancel that was accepted

`Cancel` returning nil says that the request is taken, and not that the run will end canceled. The model has the rules
of #143 at 9ac2484, #151 at 8124fc5 (object storage) and #152 at 41c0dea (BoltDB). None of them is in the code compared
here.

- **The record decides** (`RecordDecides`). Once the last transition is recorded as done, the run ends with its own
  outcome, whichever execution finishes it. A cancel that the last handler ignored is too late.
- A cancel that reaches an execution before that halts it: the handler returns an error, no further body or predicate
  runs, or the run goes to its finalizers once a transition that ignored it is recorded.
- **An execution that takes a run over asks for an accepted cancel** before it runs a transition, until that is answered
  (`KeptByTheNextOwner`). With none left it does not ask.

| Configuration | Unanswered writes | Also | Distinct states | Time, 4 cores |
|---|---|---|---|---|
| `resume-cancel` | 2 | | 4,184,975 | 1 min 28 s |
| `resume-cancel-late` | 1 | storage may refuse a COMPLETE that is sent again | 2,946,272 | 56 s |

Both have 2 transitions, the second repeated twice, and 3 lease epochs, and everything above holds in them.

| Trace | | |
|---|---|---|
| `cancel-unheard` | Allowed | The cancel comes too late for the owner's next sweep. No crash is needed |
| `cancel-while-finishing` | Allowed | The same, and the next owner has only the finisher left |
| `cancel-ignored` | Allowed | It reaches the last handler, which succeeds all the same |
| `takes-over-unasked` | A rule broken | The next owner does not ask, as before #151 and #152 |
| `unread-is-none` | A rule broken | It asks, and takes a failed read for none |
| `cancel-after-the-end` | A rule broken | The execution that ran the last handler goes by the cancel and not by the record, as #143 did at cfb9a17 |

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
| How a cancel travels | The sweep, the broadcast and how long they take, a second cancel, and a cancel of a run that never started, which `queue.tla` has |
| BoltDB, but for a second dispatch and the rules above | One process, and one transaction for the event and the entry. Which run it takes for one that never started, whose cancel settles it |
| Liveness | That a run finishes |

## Keeping it in step

**Compared with the Go code at `9080844393c721b68186232a6eca06f7943a5ae8`** (23 December 2026, storage generation
1016), **which does not have #143.** Since #143 nothing follows a transition until its end is recorded, so what this
page says of a COMPLETE that storage did not confirm is no longer what the code does. The pull request on top of this
one brings the model to it. `StorageGeneration` in `fsm.tla` covers this model too, and the rest of *Keeping it in
step* in `README.md` holds here as well.
