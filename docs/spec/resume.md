# The model of a run's progress

`resume.tla` is a TLA+ model of what a run's record says of its transitions, and of what the next owner does with
it. `README.md` says how to run it, and `controls.md` has the steps of its broken rules.

**It is coarse, and stands alone.** It does not extend `fsm.tla`: how a run is claimed, and that its last owner is
dead by then, is checked there. Here a run may be claimed at any moment, and an owner is its lease epoch. The
*execution* of a lease epoch is what one goroutine does with the run. One that lost its run goes on until a
write of it is refused. One that takes no further step has crashed. A run whose START runs it begins with a claim
like any other.

## What was run

| Configuration | Transitions | Repeated | Lease epochs | Unanswered writes | Also |
|---|---|---|---|---|---|
| `resume-run` | 2 | the second, twice | 3 | 2 | |
| `resume-long` | 3 | the second, twice | 3 | 2 | |
| `resume-refused` | 2 | the second, twice | 3 | 1 | storage refuses the COMPLETE of the first for good |
| `resume-late` | 2 | the second, twice | 3 | 2 | storage may refuse a COMPLETE that is sent again, and a FINISH |

In each a body may halt the run, as an abort or a cancel does. Run to their end on 24 December 2026, `resume-late` on
29 December, and none found a violation:

| Configuration | Distinct states | Depth | Time | On |
|---|---|---|---|---|
| `resume-run` | 406,243 | 28 | 9 s | 4 cores |
| `resume-long` | 1,034,866 | 31 | 23 s | the same |
| `resume-refused` | 3,947 | 17 | 1 s | the same |
| `resume-late` | 2,210,357 | 32 | 38 s | the same |

A pull request runs them, and those of *A cancel that was accepted* and *A definition that changed*. Nothing is said
beyond these bounds.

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
| `FinishedAfterLast`, `EveryCompleteIsRecorded` | A run that succeeded ran every body, and has the COMPLETE of every transition in its record |
| `FinalizersAwaitTheRecord` | No finalizer runs before the end of every body that the execution ran is recorded |
| `OneRunAgain` | An execution runs again at most one body that an earlier one had run, or one iteration |
| `RecordDecides` | Once its last transition is recorded as done, a run ends with its own outcome |
| `OutcomeIsTheFinishers` | The recorded outcome is the one that the finishing execution computed, or resumed with |

**Two things one might expect do not hold.** `check.sh` has the steps of both, with no rule broken, and fails if a
change comes to keep one:

- **`events/` may hold the same COMPLETE twice** (`orphan-event`). `appendMidRun` writes the event and then asks the
  manifest whose the run is. An owner that lost the run may leave an event that no manifest took in. Nothing resumes
  from `events/`, so no run is changed by it.
- **An execution may be told that it lost, and its FINISH be the run's all the same** (`loser-wins`). Storage answers
  neither the FINISH nor the release after it, and the FINISH lands before the release is sent again. The run is
  finished once and its outcome stands. Its waiters and its cleanup come from the manifest and the archive pass, and
  no node observes its run metric, as `docs/notes/row-3-finish-outcome.md` says.

## Nothing follows a transition until its end is recorded

That is so since #143: no next transition, iteration, finalizer or FINISH. Before it `canceller` logged an append that
storage did not confirm, and went on (`goes-on-unrecorded`). A run could then finish without a COMPLETE, and after a
crash several transitions could run again.

An append is sent again under the same key, and does nothing if the manifest names its event already
(`records-again`). When storage refuses a COMPLETE for good, a CANCEL is recorded in its place, and the run ends with
that. A response that does not encode, and a failure that ends the retries, are recorded the same way: in the model, a
body that halts. If the CANCEL is refused too, the run is given back with no FINISH. The next owner then comes to the
same transition and the same refusal: nothing in the rule ends that.

**The CANCEL's own write has to ask whether the COMPLETE it stands in for was taken in after all.** An attempt that was
not answered may have been, and may yet be. If so the transition is recorded, no CANCEL is written, and the run goes on.
To ask once, when the refusal arrives, is not enough (`asks-only-once`), and not to ask is worse (`refusal-is-final`).

**A second dispatch on BoltDB may have an old snapshot** (`stale-dispatch`). There an execution is a dispatch, with no
lease to refuse it. One queued before a transition was recorded, and started after the first gave the run up, would
run that transition again. `SetRunning` refuses it when more events that move the run were recorded than its snapshot
had: every end, which is what the model has, and since #168 a failed attempt too. An iteration has to count as much as a
transition (`iterations-uncounted`), and does. On the object backend the claim's own write gives
the snapshot, so there is no old one.

## A cancel that was accepted

`Cancel` returning nil says that the request is taken, and not that the run will end canceled. The model has the rules
of #143, #151 (object storage) and #152 (BoltDB), which are in the code compared here. Before the last two the next
owner did not ask (`takes-over-unasked`).

- **The record decides** (`RecordDecides`). Once the last transition is recorded as done, the run ends with its own
  outcome, whichever execution finishes it. A cancel that the last handler ignored is too late.
- A cancel that reaches an execution before that halts it: the handler returns an error, no further body or predicate
  runs, or the run goes to its finalizers once a transition that ignored it is recorded.
- **An execution that takes a run over asks for an accepted cancel** before it runs a transition, until that is answered
  (`KeptByTheNextOwner`). With none left it does not ask.
- #151 has a run that waited ask before its first dispatch too. The model has no such cancel: one comes only after the
  first claim.

| Configuration | Unanswered writes | Also | Distinct states | Time, 4 cores |
|---|---|---|---|---|
| `resume-cancel` | 2 | | 4,184,975 | 1 min 28 s |
| `resume-cancel-late` | 1 | storage may refuse a COMPLETE that is sent again, and a FINISH | 3,472,433 | 55 s |

Both have 2 transitions, the second repeated twice, and 3 lease epochs, and everything above holds in them.

| Trace | | |
|---|---|---|
| `cancel-unheard` | Allowed | The cancel comes too late for the owner's next sweep. No crash is needed |
| `cancel-while-finishing` | Allowed | The same, and the next owner has only the finisher left |
| `cancel-ignored` | Allowed | It reaches the last handler, which succeeds all the same |
| `takes-over-unasked` | A rule broken | The next owner does not ask, as in the code before #151 and #152 |
| `unread-is-none` | A rule broken | It asks, and takes a failed read for none |
| `cancel-after-the-end` | A rule broken | The execution that ran the last handler goes by the cancel and not by the record, as #143 did at cfb9a17 |

## A definition that changed

A run keeps the names of its steps from its START, the finisher's last. A later build may lack any of them. Then
`missing` stands in: it runs nothing, and the step is recorded as done. For a transition that is meant, and the
properties above hold with it: a body may be left out only if a stand-in for it is recorded.

**A finisher is not one of the steps** (#171). Whatever its name was, a run whose steps are through comes to the `End` of
the definition it is resumed under, and ends with a FINISH. Before that `missing` stood in for a finisher too, and an
`End` that was renamed stranded the run (`renamed-end`). The stand-in's COMPLETE was recorded, nothing was left, and the
execution returned with no finalizers and no FINISH. Nobody executed the run, and `Wait` hung. The model has a build of
that time as `Unfixed`. What follows from it:

- **Such a build could not end the run any more, even with the old `End`.** The record had the finisher as done, so
  nothing was left to it (`renamed-end`, the second). This was confirmed with a test of the code, on both backends.
- **A run that had halted was left as well** (`renamed-end-halted`). Nothing was recorded there, so a build with the old
  `End` did finish that one.

**The rules that keep it from happening:**

- A run that is not finished gets its finisher though its record has that as done (`recorded-finisher-is-done`). So a
  build since #171 finishes a run that was stranded, once it has the run.
- The last step is known as the last, whatever the definition calls its end (`stand-in-is-not-seen`). Otherwise a cancel
  that came too late replaces the outcome that the record has.
- A finisher that fails for good gives the run up, and the run loop does not go past it (`failed-finisher-returns`).

**During an upgrade a node from before #171 can still strand a run.** While it lives and renews its lease, nobody else
gets the run, and it stays stranded until a takeover. What is shown is what comes after that: a build since #171
finishes the run once it has it, even with the old finisher recorded as done. `IsFinished` in `resume-mixed-live` takes
for granted that the run is claimed in the end (`FairSpec`), and that the third owner is of such a build.

**The finalizers that run are those of the definition that is there**, and not of the one the run was started with
(`other-finalizers`). That is so by decision, and `check.sh` holds the steps.

| Property | Says |
|---|---|
| `ReturnsForAReason` | An execution returns only when it has recorded the FINISH, gave the run up, or was stopped. `FixedReturnsForAReason` says it of the builds since #171 alone, and is checked in every configuration on this page but the two for `IsFinished` |
| `OnlyAFinishEndsIt` | No record says that every step is done, the finisher among them, of a run that is not finished |
| `WholeDefinitionEndsIt` | An execution whose definition lacks nothing does not return with the run unfinished |
| `FinalizersOfItsStart` | The finalizers that ran are those of the definition the run was started with. This does not hold |
| `IsFinished` | A run that goes on being claimed is finished, if storage answers, no execution stops for good, and the last owner is of a build since #171 |

| Configuration | Transitions | The builds | Unanswered writes | Distinct states | Depth | Time, 4 cores |
|---|---|---|---|---|---|---|
| `resume-definition` | 2, the second twice | since #171 | 1 | 3,077,279 | 26 | 55 s |
| `resume-definition-mixed` | 1, twice | two before #171, then one since | 1 | 309,747 | 23 | 6 s |
| `resume-definition-cancel` | 2 | since #171, and an operator may cancel | 1 | 3,906,221 | 26 | 1 min 1 s |
| `resume-definition-live` | 2, the second twice | since #171, for `IsFinished` alone | none | 73,576 | 24 | 7 s |
| `resume-mixed-live` | 1 | as in `resume-definition-mixed`, for `IsFinished` alone | none | 3,033 | 15 | 1 s |

All have 3 lease epochs. The first execution is of the build that started the run, and each later one may lack any of
the steps, but for the first transition in `resume-definition-cancel`. Run to their end on 29 December 2026, and none
found a violation.

## How often a body can run

- **To its end, once per execution.** An execution begins with a claim, or with the START, so the bound is the
  run's lease epoch, and nothing bounds that.
- **An attempt that fails is tried again in place**, as often as it takes. That is on top, and one step in the model.
- **After a crash, only the transition that was in progress runs again**, or the one iteration of it.
- **Two executions may run a body at once.** The one that lost the run is told when it next writes.

So a body has to bear being run again.

## What allows each step

| Step | In the code | Allowed by | Without it |
|---|---|---|---|
| `Claim` | `claimReserved`, `manifestResource`, `remaining` | The run is not finished. What is resumed is the manifest that the claim wrote: its last recorded transition, count and outcome | `resume-from-earlier-read`, `resume-past-iterations`, `outcome-ignored` |
| `Body` | `iterate`, `execute`, `repeater` | The one before it is recorded. A refusal stops the execution | `goes-on-unrecorded`, `refusal-ignored`, `append-tried-again` |
| `PutEvent`, `PutEventFails` | `appendMidRun`, `putIdempotent` | It comes before the manifest | `manifest-first` |
| `Record`, `RecordUnanswered` | `recordEnd`, `appendMidRun`, `casOwned` | The manifest names this lease, and is as it was read | `unfenced-complete`, `complete-without-if-match` |
| `FoundRecorded`, `RetryIsRefused`, `FoundCompleted` | `appendMidRun`, `confirmRefusal`, `canceller` | The manifest names the event, or does not | `records-again`, `refusal-is-final`, `asks-only-once` |
| `Skip` | `remaining`, `missing` | The definition lacks the transition. It is recorded as any other. A finisher is no such step | `renamed-end` |
| `FinishGivenUp` | `finishOrGiveUp`, `giveUp` | Storage refuses the FINISH for good. The run is given back | `failed-finisher-returns` |
| `Finish`, `FinishRefused` | `commitFinish` | The same. The winner is known by its event's key | `wins-by-status` |
| `Reconcile` | `reconcileFinish`, `clearOwner` | The run is given back, so that the flip in flight is refused | `unconfirmed-is-lost` |
| `ReleaseUnanswered`, `ReleaseAgain` | `clearOwner`, `freeSlot`, `resendRelease` | Storage did not answer the release, which is sent until it does | |

Most of these rules were written from the guards. `goes-on-unrecorded` is a defect that the model found in the code, and
`refusal-is-final`, `stale-dispatch` and `cancel-after-the-end` are ones that a review of #143 found. The steps in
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
| Other changes of the FSM between owners | A step that was added, which no run started before has, a new order, and a transition that is repeated no more, or only now |
| How a cancel travels | The sweep, the broadcast and how long they take, a second cancel, and a cancel of a run that never started, which `queue.tla` has |
| BoltDB, but for a second dispatch and the rules above | One process, one transaction for the event and the entry, and the order of its events, which is that of their versions and so of a clock that may be set back (`mintEvent`, #168). Which run it takes for one that never started, whose cancel settles it |
| Liveness, but for a definition that changed | That a run finishes though storage goes on failing |

## Keeping it in step

**Compared with the Go code at `5c7373e984d4d7bd3698640b30f05aec39a51ae7`** (29 December 2026, storage generation
1018). `StorageGeneration` in `fsm.tla` covers this model too. The rest of *Keeping it in step* in `README.md` holds
here as well.
