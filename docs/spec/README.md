# The model of the object backend

`fsm.tla` is a TLA+ model of how the object backend starts, claims, finishes and archives the runs of one
resource. TLC tries every order in which the storage requests of a few nodes can happen, with some of them
unanswered, and checks that the rules below hold in each.

It finds a protocol that is wrong however it is coded. It does not check the code: that is what the tests are
for, and nothing here notices when the two differ but a person. See *Keeping it in step*.

## Running it

Java 11 or later. `check.sh` downloads `tla2tools.jar` and checks its SHA-256; set `TLA2TOOLS` to use one you
have, which is checked too.

```
docs/spec/check.sh               # what a pull request runs
docs/spec/check.sh wide          # a larger configuration, too long for a pull request
docs/spec/check.sh second-claim  # one broken rule, and the steps that show it
```

| Configuration | Nodes | Versions | Registrations each | Highest lease epoch | Unanswered writes |
|---|---|---|---|---|---|
| `ownership` | 2 | 1 | 2 | 3 | 2 |
| `resource` | 2 | 2 | 1 | 2 | 1 |
| `wide` | 2 | 2 | 2 | 3 | 1 |

**`ownership` and `resource` hold for these bounds, and say nothing beyond them.** A defect that needs a third
node, or a third unanswered write, is not found. **`wide` has never been run to its end**: stopped after 50
minutes on 4 cores, it had found no violation, which is not a result for its bounds.

## What is checked

| Property | Says |
|---|---|
| `LiveRunHoldsLock` | An unfinished run holds its lock, so a resource never has two (K) |
| `VersionsAreFinal` | A version is committed or aborted once, never both. Finished is final, the outcome does not change, and the lease epoch does not fall before the run is archived (C, A, O) |
| `FinishedRunHasEntry`, `FinishedRunHasMarker` | A finished run has its resource entry, and its due marker until it is archived (T, G) |
| `OutcomeIsKept` | Its FINISH event exists until its history does, and history is of the FINISH that won (R) |
| `FinishedByItsOwner` | An owner that lost a run to a takeover cannot finish it (E, item 3) |
| `OwnerHoldsItsRun` | A run that names a live registration is held by that node at the same lease epoch |
| `OneLiveHolder` | Two nodes hold one run only when the registration of one is dead |
| `NoLateWrite` | A claim or a release that lands after its sender decided what became of it changes nothing |
| `EpochsAreFinal` | An epoch is registered once, and fenced for good |
| `StartToldTheTruth` | What `Start` returned is what became of the version |

The letters are those of *Invariants* in `docs/rfc-object-storage-commit-and-discovery-reference.md`.

**Each of them has a rule that, broken on purpose, makes it fail** (`Broken` in the model, the second table in
`check.sh`). A model that cannot fail proves nothing. Some are defects this repository has had:

| Broken rule | The defect |
|---|---|
| `unconditional-delete` | #57: a finisher deletes its successor's lock |
| `reap-without-abort` | #57, closed by #124: a stalled START commits after its lock was reaped |
| `second-claim` | #104: a claim's second write lands after its first was adopted |
| `start-owner` | #104, fixed by #125: a START that committed reports failure |

## How storage and time are modelled

- **A compare-and-swap compares values, not revisions**, because on Tigris an ETag is a hash of the body. The
  model has no `updated_at`, so values come back more easily in it than in a bucket.
- **An unanswered write stays in flight** and lands at any later step, or never. The number of them is bounded.
- **There is no clock.** A registration may be fenced, and a START given up as overdue, at any moment. So the
  model needs no assumption about clocks, and cannot say that a handler stopped in time.
- **A crash is a process that takes no more steps**, and `LoseRegistration` for its node.

## What is left out

| Left out | So this is not checked here |
|---|---|
| Queues, children, signals, cancels, delayed runs | Their records and orders of writes |
| STARTs that leave the run unowned | The model reaches an unowned run by a release |
| A START's event and link, and an abort's marker | What a stopped START leaves behind (#124, #125) |
| Transitions between START and FINISH | A FINISH stands for every write an owner makes |
| Two processes with one node id | `ErrNodeSuperseded` |
| The format record, and other generations | `openFormat` |
| Liveness | That a run finishes, or a lock is freed. Every property here is that nothing bad happens |

## Keeping it in step

- Each action names the function it is of. A change to one of those is compared with the action.
- `StorageGeneration` is the generation the model was last compared with, and `TestSpecIsOfThisGeneration` fails
  when `storageGeneration` is another.
- The claim is the one on `main` since #104, which sends one write. The code before it is `second-claim`.
- For a new rule, add what breaks it to `Broken` and a row to `check.sh`, and see it fail first.
