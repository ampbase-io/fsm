# The model of the object backend

`fsm.tla` is a TLA+ model of how the object backend starts, claims, finishes and archives the runs of one
resource. TLC tries every order in which the storage requests of a few nodes can happen, with some of them
unanswered, and checks that the rules below hold in each.

`queue.tla` extends it with queue admission. **`queue.md` is its README**: its bounds, results and properties, and
what it leaves out. `resume.tla` is a model of its own, of a run's progress and what a taker resumes, and
`resume.md` is its README. `boltrow.tla` is another, of a run's row in memory on BoltDB, and `boltrow.md` is its README.
All but *Running it* below is about `fsm.tla`.

They find a protocol that is wrong however it is coded. They do not check the code: that is what the tests are
for, and nothing here notices when the two differ but a person. See *Keeping it in step*.

## Running it

Java 11 or later. `check.sh` downloads `tla2tools.jar` and checks its SHA-256; set `TLA2TOOLS` to use one you
have, which is checked too.

```
docs/spec/check.sh               # what a pull request runs: the small configurations and every broken rule
docs/spec/check.sh queue-node    # one configuration of the queue; queue.md has the others
docs/spec/check.sh resume        # all that a pull request runs of one model: fsm, queue, resume or bolt
docs/spec/check.sh two-writes    # one configuration; so for one-restart and wide
docs/spec/check.sh second-claim  # one broken rule, and the states that show it
```

What TLC says goes to `out/<name>.log`, which git ignores. A run that is stopped prints how far it was.

| Configuration | Nodes | Versions | Nodes that register twice | Highest lease epoch | Unanswered writes |
|---|---|---|---|---|---|
| `ownership` | 2 | 1 | 2 | 3 | 2 |
| `resource` | 2 | 2 | none | 2 | 1 |
| `two-writes` | 2 | 2 | none | 2 | 2 |
| `one-restart` | 2 | 2 | 1 | 3 | 1 |
| `wide` | 2 | 2 | 2 | 3 | 1 |

Four have been run to their end, on 23 December 2026 at generation 1016, and none found a violation:

| Configuration | Distinct states | Depth | Time | On |
|---|---|---|---|---|
| `ownership` | 5,592,320 | 31 | 2 min | 4 cores, 3 GB heap |
| `resource` | 1,025,865 | 34 | 30 s | the same |
| `two-writes` | 9,051,202 | 37 | 6 min, with other work running | the same |
| `wide` | 289,290,615 | 45 | 51 min | 16 cores, 32 GB: a Fly `performance-16x` |

`one-restart` has not been run to its end on this form of the model. Every state of it is one of `wide`, so it
holds as well. Its use is that it needs no large machine.

**The model holds for these bounds, and this says nothing beyond them.** A defect that needs a third node, or a
third unanswered write, is not found. TLC tells states apart by a 64-bit fingerprint: its own estimate of the
chance that it took two for one, and so left some unchecked, is about 3% for `wide`, and far less for the others.
Every run picks its hash function anew, so two runs of `wide` that find nothing are worth more than one.

**An earlier form of the model held for the same bounds, and those results are withdrawn.** It let a node claim
a run it was still starting, which the code refuses, so two of the broken rules were found by steps the code
cannot take. It took a reused epoch that nobody had fenced for a good one. And it forgot that a write had been
decided once its node lost its registration. `wide` had been run on it for 28 minutes and found nothing, which
shows how little a run without a violation says by itself.

**The three larger configurations add depth.** All broken rules but one are found within the bounds of
`ownership` and `resource`: `unconditional-delete` needs a third version to show two runs at once, and none of
the five has one. With two it is still found, as a run without its lock. `wide` contains `resource` and
`one-restart`. `two-writes` is in none of the others.

**A nightly build runs `two-writes` and `wide`**, and the queue's long ones, by `.buildkite/pipeline.yml`, on 16 cores
and 32 GB. `one-restart` is in `wide`. For `wide` on another machine: it had 14 GB of heap and 14 GB for fingerprints
outside it, and used at least 23 GB of disk without the options in `TLC_FLAGS`. `.buildkite/tlc.sh` has what it is
given.

## What is checked

| Property | Says |
|---|---|
| `LiveRunHoldsLock`, `OneRunAtATime` | An unfinished run holds its lock, so a resource never has two (K) |
| `VersionsAreFinal` | A version is committed or aborted once, never both. Finished is final, the outcome does not change, and the lease epoch does not fall before the run is archived (C, A, O) |
| `FinishedRunHasEntry`, `FinishedRunHasMarker` | A finished run has its resource entry, and its due marker until it is archived (T, G) |
| `OutcomeIsKept` | Its FINISH event exists until its history does, and history is of the FINISH that won (R) |
| `FinishedByItsOwner` | An owner that lost a run to a takeover cannot finish it (E, item 3) |
| `OwnerHoldsItsRun` | A run that names a live registration is held by that node at the same lease epoch. The one exception is a run at lease epoch 1 whose START is unknown to its node, until its next claim pass |
| `OneLiveHolder` | Two nodes hold one run only when the registration of one is dead |
| `NoLateWrite` | A claim, a release or a FINISH's flip that lands after its sender decided what became of it changes nothing, whether or not the sender is still registered |
| `EpochsAreFinal`, `EpochsAdvance` | An epoch is fenced for good, and a node registers only above every epoch it had, fenced or not |
| `StartToldTheTruth` | What `Start` returned is what became of the version |

The letters are those of *Invariants* in `docs/rfc-object-storage-commit-and-discovery-reference.md`.

**Each of them but `TypeOK` and `LiveRunHoldsLock` has a rule that, broken on purpose, makes it fail** (`Broken`
in the model, the second table in `check.sh`). `OneRunAtATime` stands for the second, being what it is for.

**A broken rule has to be found by the steps of its defect, and not merely found.** `controls.md` gives those
steps for each, with the Go function behind every one, and `check.sh` fails when TLC takes any others. Seven are
defects found in this repository, one of them in review:

| Broken rule | The defect | Steps |
|---|---|---|
| `unconditional-delete` | #57: a finisher deletes its successor's lock | 14 |
| `reap-without-abort` | #57, closed by #124: a stalled START commits after its lock was reaped | 8 |
| `unreserved-start` | #68: a node claims a run it is still starting | 6 |
| `start-owner` | #104, #125: a START that committed reports failure | 7 |
| `second-claim` | #104: a claim's second write lands after its first was adopted | 9 |
| `earlier-epoch` | #104: a claim adopts the epoch of a lease its node had lost track of | 8 |
| `unguarded-claim` | #104, in review: a claim that was dropped lands | 7 |

The other eleven keep a rule that no merged version is known to have broken. One of them, `claim-any-status`, is
a compound fault: two guards of the code have to go before a claim can take an abort record, and the control is of
the rule that both keep.

`unguarded-claim` is checked a second time after a START that is unknown, where the node's own run may be held by
nobody only at lease epoch 1. An invariant that allowed it at any epoch, as this one did until 23 December 2026,
passes that control.

## What allows each step

The model was gone through step by step on 23 December 2026, asking which guard in the code allows each one.
**Bold** is a guard that it had left out until then, or had wrong.

| Step | In the code | Allowed by |
|---|---|---|
| `BeginStart` | `appendStart`, `reserve` | The node is registered, and **has no slot for the version** |
| `TakeLock` | `takeLock` | A conditional create, or the lock is its own |
| `Commit`, `Settle` | `writeStart`, `occupyVersion` | A conditional create. The lease is installed only if the manifest is as written, and **the slot is still the one the START reserved** |
| `AbortOverdue` | `settleHolder`, `abortStart` | The lock names the version, and nothing is under it. The create is conditional |
| `Reap` | `releaseLock`, `reapTerminalLock` | The version is over. The delete is conditional on the ETag |
| `Fence` | `fence` | The record is at that epoch. That it has expired is not modelled |
| `LoseRegistration` | `endRegistration`, `loseRegistration` | Nothing: in the code the registration has lapsed, the node is closing, or its own record says that it is over. It ends every slot of the node **but one that is being released** |
| **`Crash`** | | Nothing. It ends every slot and every START of the process, where `LoseRegistration` leaves a START to go on |
| `Register` | `attemptRegistration` | The node is not registered. The epoch is new |
| `Claim` | `claimReserved`, `claimable` | The node is registered, and **has no slot for the version, not even a START's**. The run is not finished, and has no owner, a dead one or this node. The scan comes to it by its lock, which `LiveRunHoldsLock` makes no further condition |
| `ResolveClaim`, `Release` | `resolveClaim`, `releaseLease` | The slot's state |
| `ClearOwner` | `clearOwner` | The slot is being released. The owner is compared with **the registration of the slot**, not the node's present one |
| **`StopReleasing`** | `resendRelease` | The slot's registration is over |
| `RecordFinish` | `appendFinish` | The node holds the lease |
| `Flip` | `commitFinish`, `checkFence` | It still does, and the manifest has its owner and lease epoch |
| `WriteHistory`, `DeleteEvents`, `CompactRun` | `ensureHistory`, `compactRun` | The run is finished; the marker names its FINISH; the history exists before anything is deleted. In the code the history must also agree with the manifest and the FINISH event |
| `DropMarker` | `archiveRun`, `dropOutrunMarker` | The run is archived, or finished under another FINISH. In the code the marker of that one must also exist, which `FinishedRunHasMarker` says it does |

Three guards the model does not have. What it allows without them the code can also do, a little later or by
another way:

- **The run's goroutine.** A slot whose lease is lost stays taken until the goroutine returns (`leaseUnwinding`),
  and the node waits for it before it registers again (`errRunsReturning`). In the model it has always returned.
  So a handler that is still running when a peer takes its run (#121) is not checked here.
- **`begin` and `end`.** A closing node fences itself only once its writes are done (`quiet`). In the model a node
  may be fenced at any moment, which is what a peer does to one that is paused past its expiry.
- **A cancel's claim** takes only a run that never started (`claimPending`). It is a `Claim` here, which a scan
  makes of any unfinished run.

## How storage and time are modelled

- **A compare-and-swap compares values, not revisions**, because on Tigris an ETag is a hash of the body. The
  model has no `updated_at`, so values come back more easily in it than in a bucket.
- **An unanswered write stays in flight** and lands at any later step, or never. The number of them is bounded.
- **There is no clock.** A registration may be fenced, and a START given up as overdue, at any moment. So the
  model needs no assumption about clocks, and cannot say that a handler stopped in time.
- **A crash is a process that takes no more steps.** `Crash` is only for one whose node starts again. What it had
  sent may still land.

## What is left out

| Left out | So this is not checked here |
|---|---|
| Queues, and cancels of runs that wait | `queue.tla` has them |
| Children, signals, delayed runs | Their records and orders of writes |
| STARTs that leave the run unowned | The model reaches an unowned run by a release |
| A START's event and link, and an abort's marker | What a stopped START leaves behind (#124, #125) |
| Unanswered writes of `nodes/<node>`, and the epoch counter | A registration, a fence or a renewal that lands late, and a counter that is lost. An epoch is always the record's and one more |
| Transitions between START and FINISH | `resume.tla` has them. A FINISH stands for every write an owner makes |
| Two processes with one node id | `queue.tla` has a little of it. `ErrNodeSuperseded`, after which a node registers no more. One that was fenced, or whose registration lapsed, may register again, and does in the model |
| Records that contradict each other | The refusals of `checkLock` and `checkOwnLock`, and in the archive pass those of `ensureHistory`, `checkLockLeft`, `checkResourceEntry`, `checkParent` and `checkLeftEvents`, which leave a run as it is |
| The format record, and other generations | `openFormat` |
| An operator's settle (`settleRun`), and ownership that is invalid | It ends a run that nobody alive owns, without its lease, and so breaks `FinishedByItsOwner` by design. The results above do not cover a bucket on which it was used |
| Liveness | That a run finishes, or a lock is freed. Every property here is that nothing bad happens |

## Keeping it in step

**Last compared with the Go code at `5c7373e984d4d7bd3698640b30f05aec39a51ae7`** (29 December 2026, storage
generation 1018). What had changed since the runs above was which function ends a registration, refusals in the archive
pass, that a run is held to its lock (`checkLock`) again as it is claimed, settled and archived, and what a START, a
renewal and a mid-run event make of an answer. No action or property of the model changed, so its results stand:

- A manifest that names another owner (`heedOwner`) ends nothing by itself: it wakes the renewal, which goes by the
  node's record.
- A claim that finds the run no longer that of its lock writes nothing. If its own write had landed, the lease is
  installed and given back (`undoClaim`), which is `ResolveClaim` and then `Release`. A write still on its way cannot
  land after that refusal: the same manifest had passed the check before the write was sent, so the manifest has
  changed since.
- A settle that is refused gives the lease back, which is `Release`.
- A START whose create was sent and that then reads a record contradicting it is told that nobody knows
  (`StartUnknownError`), as after a read that failed. The model has no such record, and has the outcome.
- A renewal answered after the registration's deadline ends the registration, which is `LoseRegistration`: that needs
  no reason.
- Generation 1017 (#148) changes the entries of a queue, which this model leaves out. A node also waits longer before
  it registers again, for queued runs that are still returning (`draining`), which is one more guard on `Register`. A
  node that closes sets the expiry of its fenced record to 0 (`fenceSelf`, `clearExpiry`), and the model has no expiry.
  A lost record is put back before that wait (`awaitRuns`), and the model loses none.
- Generation 1018 (#168) has a COMPLETE and a CANCEL unset the manifest's `retry_count`, and an ERROR name the step
  it is of (`retried_state`), in the writes they made before. This model has no transitions between START and FINISH,
  `resume.tla` leaves out ERROR events and the retry count, and nothing either has goes by those fields.
- Generation 1020 files a history record by the date in UTC. No model has the key of one.
- Generation 2, the release's, is the layout of 1020 under another number: no key, field or write changed.
- What follows a mid-run event that storage did not confirm (#143) is `resume.tla`'s, which has it.
- The owner of a run writes its manifest from what it remembers of it (`knownObjects`), and reads it once refused. That
  is the same compare-and-swap: `Flip` and `ClearOwner` compare the manifest's value as they write, and in `resume.tla`
  `Record`, `Finish` and `Reconcile` do. What it remembers is only written over: an answer such as `FoundRecorded` comes
  of a read, and after a write that was not answered nothing is remembered, nor once the lease has gone (#177). A write
  that has no ETag to compare with is not sent.

- Each action names the function it is of. A change to one of those is compared with the action, and the commit
  above is moved on.
- **A pull request that changes a file in `watched.txt` has to say what that means for the model**, or the `fresh`
  check fails. Either the commit above is moved, to one that has those files as the pull request has them. Or the
  description has a line `Model: unaffected — ` and the reason, in a paragraph of its own with a blank line before it.
  The reason is in plain words: no `<`, and not the form's own. **The top of the description is the place for it.**
  Further down it counts only if nothing above it is markup that could hide it or make it an example. The check reads
  no Markdown: it knows code blocks and comments that stand on lines of their own, and refuses any other fence or HTML
  tag. The failure says so. Only pull requests are checked, drafts and forks included.
  - **The list is the one of the branch, of where it left `main`, and of `main` as it is**, all taken together. So a
    branch that is older than a file's place on it is held to it. With no list at any of them the check fails.
  - **A file that is put back counts as changed**, though the commit above may have it so already.
  - **It cannot tell whether anyone compared**: a moved line and a reason are both taken at their word. It sees
    nothing of a change in a file that is not listed, and a function named in the table above is only held to have
    one of the files that declare its name on the list. A pull request may change the check itself, or what is listed,
    which is for its reviewer to see.
  - **A result is of the day it was made.** Nothing runs the check again when `main` moves or gets a longer list. And
    on a pull request that conflicts with `main` GitHub runs no check at all.
- `StorageGeneration` is the generation the model was last compared with, and `TestSpecIsOfThisGeneration` fails
  when `storageGeneration` is another.
- The claim is the one on `main` since #104, which sends one write. The code before it is `second-claim`.
- For a new rule, add what breaks it to `Broken`, a row to `check.sh` and its steps to `controls.md`. Write the
  steps down from the defect before running TLC, not from what TLC prints.
- When the steps of a broken rule change, ask first whether the model has come to allow something the code does
  not. That is what the comparison is for.
