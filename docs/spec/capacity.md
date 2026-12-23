# The model of what a queue could promise

`capacity.tla` is a TLA+ model of three designs for a queue's roster. **None of them is built**: they are options F, B
and D of the note on the queue's capacity contract (#137), and this is what the note asks to be shown first.
`queue.tla` is the model of the code as it is. `README.md` says how to run them, and `controls.md` has the steps.

| Design | When an entry goes |
|---|---|
| F | It names the registration it was added under. A peer drops it once that registration is dead and the drain time is past the expiry its owner wrote. A node drops its own entries that no run of it has. A later epoch is a death at once, so a process puts its next registration off until its handlers have returned or the drain time is over |
| B | It goes stale by its heartbeat. A peer waits a lease timeout, a heartbeat and the drain time, and a node goes on refreshing the entry of a run that is still returning |
| D | It stays with its run until the run is finished, and whoever takes the run over takes the entry |

It extends `fsm.tla` and uses its claims, releases and registrations as they are. Admission is one step, a roster read
and the write over it. FINISH is the flip alone, as in `queue.tla`.

## What it says

**A handler counts from its dispatch until it returns, whatever its registration has come to.** `queue.tla` counts
less: only those under a registration that is not dead.

- **F holds the number of handlers to the limit**, if all five assumptions below are so. Each of them is needed.
- **F needs both of its rules.** Without the wait before a registration the limit does not hold. Without the clearing of
  its own orphans, an entry whose removal was lost stays for ever. **A node has to clear them at any time while it is
  registered**, by a timer for one, and not only when it next admits to that queue: it may never do that again, while a
  peer's runs wait there.
- **Under F a handler that never returns keeps its place for good**, if its lease was lost and its node stays
  registered. Today that entry goes stale. This follows from the design, and no configuration shows it.
- **B holds it too, if roster heartbeats are in time as well.** Without that it does not.
- **D does not hold it at all.** It holds the number of runs that have begun and are not finished, with no assumption
  about clocks, pauses or handlers. For that an entry has to stay **from its admission, and not from when its run
  begins**, once the node that added it may be dead: that node may not know, and can still begin the run. And a run
  that nobody can run again blocks its queue for ever.

## What is assumed

The model has no clock. **Each assumption is the order of two moments, and can be switched off:**

| Assumption | Says |
|---|---|
| `clocks` | A peer that takes the expiry, or the drain time after it, to be over is right |
| `no-pause` | A node has ended its runs' contexts by the time its record expires |
| `prompt` | A handler returns before the drain time is over |
| `one-process` | No two live processes have one node id |
| `no-edits` | Nobody but the library writes the roster |
| `loop` | A registered node's roster heartbeats are in time. For B alone |

So it can say that these orders are enough, and that each is needed. **It cannot say that any length of time gives
them.** That a lease timeout, a drain time and a difference of clocks add up to `clocks` and `prompt` is arithmetic
that the note does and nothing here checks.

## What was run

All have two nodes and a queue of one place, and nothing is said beyond the bounds.

| Configuration | Design | Without | Versions | Nodes that register twice | Highest lease epoch | Unanswered writes |
|---|---|---|---|---|---|---|
| `capacity-registration` | F | `loop` | 2 | none | 1 | none |
| `capacity-restart` | F | `loop` | 2 | 1 | 1 | none |
| `capacity-takeover` | F | `loop` | 2 | none | 2 | none |
| `capacity-wide` | F | `loop` | 2 | 1 | 1 | 1 |
| `capacity-progress` | F, for liveness alone | `loop` | 1 | none | 2 | none |
| `capacity-apart` | F, for liveness alone, where each run is one node's alone | `loop` | 2 | none | 1 | 1 |
| `capacity-margin` | B | nothing | 2 | none | 1 | none |
| `capacity-follow` | D | `clocks`, `no-pause`, `prompt`, `loop` | 2 | none | 2 | none |

Run to their end on 23 December 2026, and none found a violation:

| Configuration | Distinct states | Depth | Time | On |
|---|---|---|---|---|
| `capacity-registration` | 36,149 | 27 | 10 s | 4 cores |
| `capacity-restart` | 1,065,373 | 33 | 1 min 16 s | the same |
| `capacity-takeover` | 139,281 | 35 | 4 s | the same |
| `capacity-wide` | 12,156,238 | 37 | 14 min, on two of them | the same |
| `capacity-progress` | 8,599 | 22 | 5 s | the same |
| `capacity-apart` | 54,574 | 24 | 5 s | the same |
| `capacity-margin` | 18,455 | 24 | 5 s | the same |
| `capacity-follow` | 2,069,998 | 39 | 2 min 55 s, with other work running | the same |

A pull request runs all but `capacity-wide`. In every configuration of F but `capacity-apart` a manifest may also
refuse its live owner, which is how a lease is lost while the registration stays.

| Property | Says | Of |
|---|---|---|
| `HandlersWithinLimit` | No more handlers than the limit run | F, B |
| `LiveEntryIsKept` | Only its own node drops the entry of a live registration | F |
| `BegunWithinLimit` | No more runs than the limit have begun and are not finished | D |
| `RosterWithinLimit`, `OneEntryPerRun` | The roster holds no more entries than the limit, nor two for one run | all |
| `EntriesGo` | An entry that no run has goes in the end, while there is a node | F |
| `NoneIsStarved` | No run waits for ever while there is a node that can run it, and a place that no live process has a run for | F |

## What is left out

| Left out | So this is not checked here |
|---|---|
| Lengths of time | Above |
| The roster read apart from its write, and the verdict on an owner between them | F's third rule: the verdict is reached outside the write |
| Runs that skip the queue: delayed, or after another run | They have no entry under any design |
| A limit above one, a changed limit, several queues | |
| Cancels, exclusive runs, shutdown | `queue.tla` has the first two |
| Side effects in flight | No design reaches them: the note, *What no design can give* |
| E, a queue's fencing token, and C, the report of a handler that overruns | Nothing of them is of the roster |

`StorageGeneration` in `fsm.tla` covers what this extends. When one of the designs is built, `queue.tla` is changed to
be of it, and this module goes.
