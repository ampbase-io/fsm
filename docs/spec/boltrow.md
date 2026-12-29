# The model of a run's row on BoltDB

`boltrow.tla` is a TLA+ model of what the BoltDB store keeps in memory of a run, and of who may execute, settle or
forget the run by it. `README.md` says how to run it, and `controls.md` has the steps of its broken rules.

**It stands alone, and is small.** BoltDB has one process and no leases. Each call of the store is one step, since the
store holds one lock over it and writes one transaction. What the model looks for is what comes in between calls: a
dispatch waits for its turn while the run goes on, ends, or is canceled. `resume.tla` has the run's progress itself.

## What is checked

| Property | Says |
|---|---|
| `EntryIsTheRun` | The ACTIVE entry names a run from its START until it is finished |
| `FinishedOnce`, `OneAtATime` | A run finishes once, and one dispatch of it executes at a time |
| `NoneRunAgain` | No transition runs whose end is recorded |
| `StaleRunsNothing` | A dispatch executes only if nothing was recorded since it read the record: no end of a transition, and no failed attempt |
| `SettledRunsNothing` | A run that a cancel settled, or that is finished, executes no more |
| `StartedIsNotSettled` | A cancel settles, without finalizers, only a run that never started |
| `WaitingHasItsRow` | A run that a dispatch waits with or executes has a row, by which `Wait` and `Cancel` know it |
| `AcceptedIsKept` | A dispatch that waited, and begins after a cancel was accepted, runs no transition |

**`StaleRunsNothing` does not hold on `main` as compared here.** `SetRunning` counts the ends that are recorded, and not
the failed attempts (`attempts-uncounted`). A dispatch made before an attempt failed executes the run after it, from the
older retry index. No transition runs again for it. This was confirmed with the code. The configurations below have the
rule that #168 is to bring.

**One thing does not hold with every rule kept** (`at-once-is-not-asked`). A run that its own `Start` dispatches at once
is not asked for a recorded cancel, since a cancel of it settles it or finds it registered. That is not so if a Resume
found the run first: its dispatch executes, is canceled, and gives the run up because storage refused what it recorded,
all before the first dispatch has its turn. Then the first one runs a canceled run. It takes a refusal by storage in that
moment, and was not tried with the code.

## What was run

| Configuration | Runs | ACTIVE entry | Transitions | Failed attempts | Dispatches | Distinct states | Depth | Time, 4 cores |
|---|---|---|---|---|---|---|---|---|
| `bolt-one` | 1 | its own | 2 | 1 | 3 | 21,920 | 20 | 1 s |
| `bolt-two` | 2, one after the other | shared | 1 | 1 | 2 | 104,695 | 26 | 2 s |
| `bolt-apart` | 2, of two actions or stacked in a queue | one each | 1 | none | 2 | 113,687 | 24 | 2 s |

Each has one restart and one write that storage fails or refuses. Run to their end on 29 December 2026, and none found a
violation. A pull request runs them. Nothing is said beyond these bounds.

## What allows each step

| Step | In the code | Allowed by | Without it |
|---|---|---|---|
| `Start` | `record`, `activeKey` | Its entry is free. It drops the rows of runs that are finished, by their entries | `evicts-an-unfinished-row` |
| `Scan` | `Active`, `resumedState` | The entry names the run. A row that is there stands, and gets one more holder | `row-is-seeded-again` |
| `Forget` | `ForgetRun` | Its Resume could not dispatch the run. The row goes with the last holder | `forget-drops-the-row` |
| `Register` | `register` | No other dispatch of the run is registered | `two-at-once` |
| `SetRunning` | `SetRunning`, `activeIn`, `endsRecorded` | The row is not of a settled run, the entry names the run, and nothing was recorded since | `settled-row-is-not-asked`, `entry-is-not-asked`, `dispatch-is-never-stale`, `attempts-uncounted` |
| `Ask` | `applyRecordedCancel`, `recordedCancel` | A dispatch that waited asks before its first transition | `does-not-ask` |
| `GiveUp` | `giveUp` | Storage refuses what the execution records. The row stays, as of a run that has started | |
| `Finish` | `record` | The entry names the run | |
| `CancelWaiting`, `CancelWaitingFails` | `requestCancel`, `takePending`, `settle` | The row says that the run waits to start | `settle-takes-a-started-run` |
| `CancelAgain` | `resettle` | The row is of a settled run, and the entry is still there | |
| `CancelStarted` | `requestCancel`, `cancelRunning` | The row says that the run has started. The cancel is recorded on the entry | |

**`Finish` asks for the entry, and the model has no steps that need it.** With `SetRunning` as it is, no execution
outlives its entry here. In the code the question stays: it costs nothing, and guards the entry of a later run.

## What is left out

| Left out | So this is not checked here |
|---|---|
| The order of events, and the clock | That what is recorded is read back. A START that sorts after a later event hides it from a Resume |
| Entries, rows and events that cannot be read | `errRunUnverified`, which refuses the run |
| Runs that wait for a time, for another run, or in a queue | They wait as any dispatch does |
| The archive, signals and children | |
| Which of two cancels stands | The first, on the entry |

## Keeping it in step

**Compared with the Go code at `d0d4690afcc4c5e32bda0b7bf42e3386673eedfc`** (29 December 2026). The rest of
*Keeping it in step* in `README.md` holds here as well.
