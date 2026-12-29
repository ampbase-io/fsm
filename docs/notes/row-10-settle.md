# Row 10 design note: the administrative `settle`

|              |                                                                                  |
|--------------|----------------------------------------------------------------------------------|
| **For**      | Row 10 of the [commit and discovery RFC](../rfc-object-storage-commit-and-discovery.md)'s implementation plan; reference section *Administrative operations* |
| **Status**   | Decided by JP on 2026-12-29 (§9). The code is pull request 180 |
| **Read at**  | `main` at `f764fc5`, storage generation 1017. Pull requests 158, 168, 176 and 177 by their file lists |

"Reference" is `docs/rfc-object-storage-commit-and-discovery-reference.md`.

**Summary.** `settle` ends one unfinished run on the object backend that a cancel does not reach. It records
the FINISH itself, with the outcome of the cancel that stands, and runs none of the run's finalizers. **An earlier owner
may have run some or all of them**: they run before the FINISH is recorded, so one that died in between left no trace of
it. The operator has to look at what is there before cleaning anything up.

- **It takes no lease.** One compare-and-swap takes the manifest from the state it was read in to finished. So a
  `settle` that stops part way leaves the run as it was, and never a run that a worker may take up (§2).
- **It refuses a run with a live owner**, by the rule and the code a claim goes by.
- **It wants a cancel recorded first.** That gives a run that can be reached the chance to end with its
  finalizers, and gives the outcome its one reason.
- **Nothing new is stored**, so no storage generation is taken (§5).
- **It gets a service of its own**, not a method on `FSMService`: every consumer that serves that one on a network
  would otherwise start to serve `settle` with it (§3).

**What was decided before this note, and is not reopened** (reference, *Administrative operations*, *Ownership
conflicts* and *Decisions*): a FINISH with a cancellation outcome, through the winner rule; finalizers do not run and
the operator is told; its own authorization, explicit confirmation, one named version, and an audit line with the
operator's reason; never invoked by a worker or by the migration. `release` is optional, and is not in this
delivery: it does not fall out of this design, which never writes an owner.

## 1. Which runs it may end

Which runs a cancel does not reach today:

| Run | What `Cancel` does | Checked |
|---|---|---|
| The manifest's ownership is invalid | Records the cancel and returns nil. No node may claim the run, so nobody applies it | By reading |
| `RUNNING`, no live owner, and its lock is gone | The same: a claim comes to a run by its lock | By a throwaway test |
| `RUNNING`, no live owner, and no worker can resume it: its FSM is no longer registered, or its request no longer decodes | The same | By reading |

A `PENDING` run with a valid manifest is not one of them. `cancelPending` settles it by version, with or without a
lock (the second by the same test).

**The conditions, in the order they are asked.** The first that fails is the answer, and nothing has been written to
the run by then.

| # | Asked | By | Otherwise |
|---|---|---|---|
| 1 | The caller names the version, the resource type, the id and the action, gives a reason, and confirms that finalizers will not run | new | Invalid argument |
| 2 | This node is registered, and has no slot for the run: it neither executes nor claims it | `reserve` | Unregistered; refused: *this node still has hold of the run* |
| 3 | The version has a usable manifest of an unfinished run, of the resource the caller named | `getRun`, `runnable` | See the first table below |
| 4 | A cancel stands | `readCancel` | Refused: *cancel it first* |
| 5 | Nobody alive owns the run | `invalidOwnership`, and the owner's half of `claimable` | See the second table below |
| 6 | The manifest agrees with the run's lock or, with no lock, with its START event and its parent's link | `checkOwnLock` | See the third table below |

**Status** (3):

| Under the version | `settle` |
|---|---|
| `PENDING`, `RUNNING` | goes on |
| `COMPLETE`, `ARCHIVED`, an abort record, nothing | not found, as from `Cancel` |
| does not decode, names another run, is in an unknown state | refused. There is no telling what would be ended |

**Ownership** (5). Whether a claim may take the run is there to compare with:

| The manifest's ownership | A claim | `settle` |
|---|---|---|
| unowned | may | goes on |
| valid, owner dead: fenced, expired and then fenced by this call, or at a later epoch | may | goes on |
| valid, an earlier epoch of this node, or this one with no slot | may | goes on |
| **valid, owner alive** | no | **refused.** Cancel the run. If its handler ignores that, stop the node |
| valid, a later epoch of this node | no | refused |
| valid, owner's record missing, unusable, below the epoch, or unread | no | refused: nothing says that the owner is dead. The liveness addendum's gravestone is the repair |
| invalid: half an owner, a negative owner epoch, a lease epoch out of range, another generation | **never** | **goes on.** This is what `settle` is for |

**Lock** (6):

| The run's lock | `settle` |
|---|---|
| is there and agrees with the manifest | goes on, and deletes it at the end |
| is not there, and the START event and the parent's link agree | goes on. A lock of the resource that names another run is not touched |
| is not there, and one of those is missing or another run's | refused |
| contradicts the manifest, or is unusable | refused. History and the two discovery entries are for good, and one of the two objects is wrong about which run it is. This stays the README's *Clearing a contradictory lock* |

So a run is ended only where all three tables say "goes on". A combination that is not in them does not exist: 3, 5
and 6 are asked independently and each has a refusal as its default.

**What stops it from ending a healthy run that is being executed.** Condition 5. A death is a write on the node's own
record, never a guess: the owner is fenced only if its registration has expired, and an epoch that is over stays over.
A run that has been claimed since is caught by the write itself (§2).

**What does not.** Two cases, both on the operator:

- *A run between two owners* is unowned for a moment, during a deploy say, and could still be reached. Its cancel
  stands, so it is ending either way, and what is lost is its finalizers. The runbook says to wait two claim intervals
  after the cancel. Decision 3.
- *A run whose ownership is invalid may still have a handler at work*, begun before the damage. Its node would stop it
  at its next write today, with or without `settle`. The cancel has reached that handler, too.

## 2. The writes

| # | Write | Conditional on | If the process stops after it |
|---|---|---|---|
| 0 | `nodes/<owner>`: fenced, only if its registration has expired | its ETag | The node is dead, as after any claim pass that judged it |
| 1 | The FINISH event, the `runs-by-resource/` entry and the `archive-due/` marker, together | absent | The run is as it was. These are what a refused FINISH leaves today: the archive pass keeps the marker while the run is live, and drops it once it finishes another way. `settle` can be sent again |
| 2 | **`runs/<version>`: finished** | **the ETag of the manifest that 3 to 6 were asked of** | The run is finished. What follows is repaired as after a finisher that crashed |
| 3 | The lock is deleted | its ETag | By a claim scan or a START that meets the lock |
| 4 | The cancel's sentinel is deleted; history is created; the completion entry is created and then the link deleted | history: absent | By the archive pass |

1 is `commitFinish` up to its flip, and 3 and 4 are `cleanUpFinished`. No repair path is new.

**Step 2 writes over one manifest only, the one that was read.** If it is refused, the manifest is read again and
compared whole. If it differs in anything, `settle` writes nothing and says that the run has changed. That is the guard for a
claim, for a stale owner's transition that would change the response the FINISH has to carry, and for a repair by hand.

**The owner's fields and `lease_epoch` are left as they are.** Only an acquisition raises the epoch, and nobody asks a
finished run for its owner. The one field that is made right is `generation`: the reference gives that to `release`,
and without it the archive pass would keep the run for good.

**What answers a process that still goes by the run.** It cannot write to it any more:

| Whose write | Answered by |
|---|---|
| An owner that was fenced and has not noticed: a transition or its own FINISH | `checkFence` passes, since the manifest still names it. Then `manifestTerminal` answers `errRunSettled`, in `appendMidRun` and `commitFinish`. No retry, no finalizers, no outcome |
| The same after archival | `checkFence` itself, `errRunSettled` |
| The executor of a run whose ownership was damaged | `checkFence`, `ErrLeaseLost`, if the damage was to the owner or the lease epoch, for the manifest no longer matches its token. `errRunSettled` if it was to the generation. It stops either way |
| A claim | `runnable` refuses a finished run |
| Any write sent before step 2 and landing after it | its ETag no longer matches |

A queue slot is not freed by `settle`, which holds none. A dead owner's entry is dropped by the next admission that
judges it (`vacated`); a live node that met a damaged manifest has given its own back.

**If storage does not answer step 2**, the manifest is read, and says who won (the read half of `reconcileFinish`). If
it cannot be read, the operator is told that the outcome is unknown and to ask again. A write that lands later ends the
run as they asked.

**Two at once.** Each names its own event, and the swap has one winner. The other reads a finished run and answers not
found, as every later call does.

## 3. The surface

```go
// Settle ends an unfinished run that a cancel does not reach, without running its finalizers.
func (m *Manager) Settle(ctx context.Context, req SettleRequest) (state string, err error)
```

```protobuf
// FSMOperatorService is apart from FSMService so that serving that one does not serve this.
service FSMOperatorService {
  rpc Settle(SettleRequest) returns (SettleResponse) {}
}

enum SettleConfirmation {
  SETTLE_CONFIRMATION_UNSPECIFIED = 0;
  // Settle runs no finalizers. An earlier owner may have: what is still held is found out, and cleaned up, by hand.
  SETTLE_CONFIRMATION_FINALIZERS_WILL_NOT_RUN = 1;
}

message SettleRequest {
  string version = 1;
  // The run's own, as a guard against a version copied from another line.
  string type_name = 2;
  string id = 3;
  string action = 4;
  string reason = 5;                    // for the audit line; required
  SettleConfirmation confirmation = 6;  // required
}

message SettleResponse {
  // The transition the run had come to: where to begin looking at what it left.
  string state = 1;
}
```

**Who may call it.** Today fsm authorizes nobody. The admin unix socket is open to whoever its file permissions let
in, and `ServiceHandler` serves the same handler on a listener of the consumer's, who guards it. A guard written for
"may cancel" would let `settle` through on the day of the upgrade, if it were a method of the same service. So:

- `FSMOperatorService` is served on the admin unix socket, next to `FSMService`, and `ServiceHandler` stays as it is.
- An embedding process that wants it elsewhere calls `Manager.Settle` behind a check of its own.

No program is added to `cmd/`. Connect takes JSON over the socket, so `curl --unix-socket` sends it, and the README
gets that line.

**What is recorded.**

| Field | Value |
|---|---|
| outcome | `HALT_KIND_CANCELED` with the standing cancel's reason. `CLAUDE.md`: a run has one reason, its first cancel's |
| `error_state` | the transition the run had come to |
| FINISH `state`, manifest `final_state` | `settled`. A run canceled before it began has `canceled` there in the same way. This is what tells a settled run from a canceled one in `History` afterwards |
| response | the manifest's, as on every FINISH |
| discarded signals | those not consumed, best effort |

A run that has **recorded a halt already**, and only its FINISH is missing, keeps that outcome, as it would if it were
resumed. Its CANCEL event tells it too, and the archive pass keeps a run whose events and manifest tell two ends if the
FINISH event is lost (`checkLeftEvents`). Decision 2.

**The operator's own reason goes to the audit line**, at Warn with the run's identity: *settling a run for an operator,
finalizers skipped*, with the reason, the state, the owner and lease epoch it was found with, and what was invalid
about them. Every refusal is logged as well. The run is not counted in `fsm.run.completed`, like one that is settled
before it begins.

**What the client is told** (`admin.go`'s rule: the library's words and never storage's):

| | Code | Text |
|---|---|---|
| Malformed version, no reason, no confirmation, another resource than the run's | `InvalidArgument` | what is wrong with the request |
| Finished, aborted, unknown | `NotFound` | `ErrFsmNotFound` |
| Refused: a live owner, no cancel, a record that contradicts the manifest, changed meanwhile | `FailedPrecondition` | which one, with no key and no storage text |
| Shut down, superseded, not registered | `Unavailable` | the refusal, as for `Cancel` |
| BoltDB | `Unimplemented` | that this backend has none |
| Storage failed, or did not say whether the run was ended | `Internal` | that it failed, and to ask again |

An embedding caller gets every error whole, the refusals under one exported `ErrSettleRefused`.

## 4. BoltDB

Not needed. There is one process, no owner and no lease, and a run that executes is reached through its context. The
word is in use there for something else: `boltStore.settle` records the FINISH of a run that was canceled before it began, as
`cancelPending` does on both backends.

One run on BoltDB is out of a cancel's reach: one whose FSM the process no longer registers. No `Resume` finds it, and
`Cancel` says not found. Registering the FSM again reaches it, with its finalizers, which is the better end. So the
Manager asks for a narrow capability, declared where it is used, and answers `Unimplemented` without it.

## 5. What is stored

Nothing changes: the same objects under the same keys, no new field, and no event that a reader must not ignore. `state` on
a FINISH is already free text of the library's or the FSM's naming. **No storage generation is taken; 1019 stays free.**
The proto change is in `service.proto` alone.

## 6. The migration's step 6

**Historical.** This is about the offline, in-place conversion, which is parked. As decided on 2026-12-29 (#179), the old
fleet is drained and format 2 starts on a fresh prefix. That procedure settles nothing offline, and its own step 6
only reads.

**The migration's `settle` is a different program with the same rule.** This one cannot serve it:

| | This one | Step 6 |
|---|---|---|
| Runs in | a worker, with a registration | an offline tool, with the fleet stopped and its keys revoked |
| Prefix | `New` refuses any generation but its own, one that is `MIGRATING` included | format 1, before the format record exists |
| Alive or dead | the owner's node record | `lease_expiry` on the run's own manifest, a field that `main` has reserved |
| A FINISH writes | event, resource entry, marker, `completion_stamp` | event and `completed_at`. An entry or a marker written there would be in a prefix that is still format 1 |

What row 11 can take from here are the rules: the conditions of §1 less the ownership table, a swap from the manifest
that was read and nothing else, the caller naming the resource, the confirmation, the reason, and `settled` as the
FINISH's state. That it asks for a cancel first does not carry over: with the fleet stopped nobody applies one.
Since `New` refuses a prefix that is `MIGRATING`, "no administrative operation runs while `MIGRATING` stands" holds here
without a check.

## 7. Tests

All on the object backend, with one on BoltDB for the refusal. Each is proved by taking its rule out.

| Test | Rule taken out |
|---|---|
| Every row of §1's three tables, driven like `TestOwnershipDecidesClaim`, each met on the first read. A refusal there leaves the bucket as it was | each condition in turn |
| A `settle` refused at its swap has written the FINISH event, the entry and the marker. The manifest and the outcome of whoever won are kept, and the run is archived as if there had been no `settle` | the whole comparison in step 2 |
| No cancel stands: refused, and nothing written | condition 4 |
| A handler blocks on a live node; a peer's `settle` is refused, and the run then ends with its finalizers | condition 5 |
| The fenced owner's transition, and its FINISH, after `settle`: `errRunSettled`, no finalizers twice, the outcome unchanged | `manifestTerminal` in `commitFinish` |
| Against each of: that owner's FINISH or transition, a claim, a cancel's settle, a second `settle`, held between the read and the swap (`fake.S3.Hold`). One FINISH is named by the manifest, and the other side is told so | the whole comparison in step 2 |
| The archive pass over a settled run, and over the marker of a `settle` that stopped after step 1. `RunResult` and `History` answer the same before and after | — |
| The process stops after each write of §2; a peer's claim scan and archive pass bring the bucket to the same end | — |
| Step 2 lands and is not answered; does not land and is not answered; and the read fails as well | the reconciling read |
| Two unfinished runs on one resource: the one without the lock is settled, and the other keeps lock and run | the holder's version in `releaseLock` |
| A child, a run with a response, a run that had halted, a repeated transition, unread signals | — |
| The RPC: each code above, a row in the storage-words table of `admin_error_test.go`, and that `ServiceHandler` does not serve it | — |

**Corpus.** Its rows are defects this repository has had, so there is none to add on the way in. One that review finds
gets its row.

**The model** needs a new action in `fsm.tla`, not built yet. `SettleByOperator(n, v)`: the run is live, its owner is
none or dead, or its ownership is invalid, which the model does not have and would need as a value of the owner. It
writes the records of a FINISH and flips the manifest from the value it read, answered or not. With it come:

- an exception in `FinishedByItsOwner`, which it breaks by design;
- a property that no node holds a run under a live registration when it is settled;
- two broken rules: settling over a live owner, and swapping without comparing.

Until then the published results do not cover a bucket on which `settle` has been used. The README's list of what is
left out has to say so when the code lands.

## 8. Size

| Piece | Lines |
|---|---|
| `objstore_settle.go`: conditions, swap, audit | 170 |
| `objstore_store.go`, `objstore_lease.go`: `commitFinish` takes its guard as an argument, the end of `appendFinish` and the owner's half of `claimable` become functions | 60 |
| `manager.go`, `error.go`: `Settle`, `ErrSettleRefused`, serving the second service on the socket | 70 |
| `admin.go`: the handler | 60 |
| `service.proto` (generated code not counted) | 45 |
| Tests | 550 |
| README, `CLAUDE.md`, the reference, the model's README | 70 |
| **Total** | **about 1,025**, 405 of them neither tests nor docs |

Pull requests 158, 168, 176 and 177 are open on some of these files. None changes `appendFinish`, `commitFinish` or
`claimable`.

## 9. Decided

JP agreed with all four on 2026-12-29, as this note had recommended them.

1. **Where it is served:** as a service of its own on the admin unix socket only, and as `Manager.Settle`. Not as a
   method of `FSMService`, which would be on every consumer's network listener from the day they upgrade.
2. **The outcome of a run that is past canceling.** One that has recorded a halt keeps it, for the reason in §3: the one
   exception to "a cancellation outcome". One whose transitions are all complete gets the cancellation, although a
   cancel is too late for it otherwise: nothing says that its finalizers ran, and `ok` would hide that. Its response is kept
   either way.
3. **A cancel that stands is enough to say that a run cannot be reached**, with the wait in the runbook. The cancel need
   not be of any age, which a run whose ownership is invalid would wait out for nothing.
4. **A run of another generation is ended**, and `generation` set, as for every invalid ownership. Compaction then drops
   whatever fields this version does not know. That is accepted: the format record keeps other versions off the prefix,
   so such a run is damage, and its lock or START event has to agree with it.
