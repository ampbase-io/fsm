# Rows 5 and 5b: assessment of PRs 64, 59 and 54, and design

|              |                                                                                  |
|--------------|----------------------------------------------------------------------------------|
| **For**      | Rows 5 (epoch ownership) and 5b (queue admission identity) of the [commit and discovery RFC](../rfc-object-storage-commit-and-discovery.md)'s plan, and the shared records row 6 waits for |
| **Status**   | Assessment and design. The code follows as draft pull requests without waiting; §12 lists what is JP's to overrule |
| **Read at**  | `main` at `6435a1a`, PR 92 (row 4) at `3b23a02`, PR 93 (row 7's note) at `37f855f`, PR 64 at `a6a4cb5`, PR 59 at `14cfaa1`, PR 54 at `05a26ed` |

"Reference" is `docs/rfc-object-storage-commit-and-discovery-reference.md`; "addendum" is
`docs/rfc-addendum-node-liveness.md`. Findings are from reading the code unless marked **run**.
Nothing was run against a real bucket.

**Summary**

1. **PR 64** has the right protocol and the wrong base. Its node record, counter, renewal, fence and
   shutdown are reworked into row 5. Its ownership bookkeeping, mixed-format rules and queue receipt
   are dropped. I confirmed four defects by running it (§1.3).
2. **PR 59**: rows 5 and 5b need nothing from it. Row 6 takes its concurrent writes and their tests.
3. **PR 54**: I recommend closing it. Its parts belong to rows 6 and 7, or conflict with row 3. One
   idea, the cached manifest ETag, is worth its own pull request after row 5.
4. Row 5 adds no second ownership state. An acquisition records the registration it was made under,
   and losing the registration is an event on every slot, through `leaseState.on`.
5. Removing run leases takes away a repair nobody listed: **a release that fails leaves the run with
   a live owner that is not running it**. Row 5 has to retry it (§6).
6. The reference's re-admission rule 1 leaves one interleaving open, and row 5b closes it (§8).

## 1. PR 64

### 1.1 By commit

"Superseded" means `main` already does it, differently.

| Commits | What they do | Required by | On `main` since | Verdict |
|---|---|---|---|---|
| `8ab0491`, `b5b7cd5`, `5c0dba5` | Dispatch the runs a claim pass won before a later scan failed, through `partialClaimError` | — | #65: every run returned is owned and dispatched, error or not | **Drop** |
| `d6d04aa` | Refuse a dispatch or write on a terminal run | — | #66, then row 3 | **Drop** |
| `54a75a2`, `4c160ab` | An acquisition carried through dispatch; `pin`/`unpin` of an execution | Row 2 | #71, #75: `acquisition`, `leaseState`, `executionHolder`, `register` | **Drop** |
| `534921b` | `nodes/<id>` and `nodes-epoch`; registration; renewal in its own goroutine; a write that returns its ETag; `owner_epoch = 32` | Row 5 | — | **Rework.** The part most worth having |
| `4143ea3` | `confirmFence`; the shutdown fence; a drain of storage operations before it | Row 5 | Shutdown still releases each run | **Rework** |
| `904e109` | `EpochOnly`, a far-future expiry as a sentinel, `CountEpochRuns`, a rollout section | Nothing: "Made unnecessary" | — | **Drop** |
| `42dd466` | Local authority checked again on every CAS attempt; a claim whose answer was lost is read back | Row 5 | #71 has the first half | First half **drop**, second half **rework** (§5) |
| `d99a34a`, `1cc2ef0`, `a6a4cb5` | Interrupt delayed and run-after waits at shutdown | Not required: such a wait has not begun an execution, so it does not stop the fence (§7) | — | **Drop.** The wait that `Shutdown` spends on them today is a separate defect |
| `975284f`, `8c34d60`, `cca9dcf` | Refactoring of the above | — | — | **Drop** |
| The queue part of `54a75a2` onward | A roster entry matched by the last heartbeat timestamp its holder saw acknowledged | Nothing. The reference names timestamp matching as 5b's negative control | — | **Drop** |

### 1.2 Its tests

| Test | Would catch | Would miss | Verdict |
|---|---|---|---|
| `TestRegistrationAttemptAcrossReset` | Two processes accepting one epoch after the counter is deleted | — | Carry the scenario |
| `TestRegistrationSurvivesSingleRecordLoss` | An epoch taken from one record alone | Both records lost | Carry, add the second case |
| `TestFencedAndSuperseded` | Registering again after supersession | A landed registration whose answer was lost (§1.3) | Carry, add the case |
| `TestMixedTakeover` | A stale fence winning over a renewal; `fenced` lost on renewal | Its assertions are on the sentinel | Rework |
| `TestNoDeathFromMissingOrRegressedRecord` | A run taken on a missing or older record | That the violation is **reported**, which the addendum requires | Rework |
| `TestInvalidationDuringStart`, `TestClaimCrossesRegistration`, `TestInvalidationDuringExecutionWrite` | A lease installed, or a write made, after the registration was lost | A successor's reservation for the same run | Carry the scenarios |
| `TestShutdownFenceAnnouncement` | `pending` announced without a confirmed fence | A goroutine still executing at the fence (§1.3); a renewal in flight | Rework |
| `TestEpochOnlyRollout`, `TestClaimVerdictDoesNotCrossFormats`, `TestEpochRestartAndLegacyCompatibility` | Mixed-format rules | — | Drop |
| `TestHeartbeatLeavesMissingAdmissionAlone` | A heartbeat that re-adds an entry | Anything about identity | Drop for 5b's own |

Nothing covers the validity table, `generation`, the lock body, the number of liveness reads in a
pass, or leader routing of the node requests. Several faults are placed on the next PUT
(`LostPuts = 1`), which the renewal goroutine can take instead.

### 1.3 Defects

The first four were **run**, by a throwaway test in the PR's own harness.

| Defect | Observed |
|---|---|
| A recovery registration that lands, with its answer and the read after it lost, is taken for another process's at the next tick. The node retires for good | `errSuperseded`, epoch 0 |
| A claim pass reads liveness once per run, not once per owner | 5 GETs for 5 runs of one live owner |
| A set owner with epoch zero is claimed once its expiry passes. The table forbids it | Claimed, no report |
| Shutdown fences the node while a transition that ignored its context is still executing, so a peer can take the run at once | Object fenced, goroutine live |
| A renewal answered 412 that finds its own epoch unfenced returns success without establishing that the expiry moved | Read |
| The liveness GET and the fence CAS can run inside the manifest CAS's mutation | Read |
| `generation` is absent, the lock body is a bare version, and an empty owner with an epoch counts as unowned | Read |

## 2. PR 59

| Commit | What | Verdict |
|---|---|---|
| `1949fca` | After the lock, the START event, `index/` marker and parent link are sent together; the manifest waits for all three | **Row 6 carries it over**, minus the marker, which row 7 removes. The reference keeps it held until then |
| `14cfaa1` | `Runs` and `Children` read a manifest (and history) per entry, to hide starts that never committed | **Drop.** Row 7 replaces what they list |

Its tests place each fault by key. `TestStartWritesInertObjectsTogether` proves concurrency with a
barrier, and `TestStartBarrierCountsEachWriteOnce` proves the barrier survives a retransmission.
`TestStartLeavesNoRunWhateverSubsetLands` covers all eight subsets. Row 6 can take these three with
the marker removed. None would notice a lock released after an unknown outcome, which is row 6's.

Rows 5 and 5b touch `appendStart` in three places only: the reservation, the lock body, and the
manifest's owner fields.

## 3. PR 54

| Part | Belongs to | Problem |
|---|---|---|
| A held lock with no manifest is reported by `ActiveRuns` (`97e09cc`) | Row 7, which has it in its own design | PR 54's scan still deletes from a query, which the reference forbids |
| `Wait` holds on during a START (`d01d0ed`) | Row 6's outcome for an unresolved version | A time window stands in for a commit or abort record |
| The START writes go out together (`293cc83`) | Row 6, from PR 59 | A second version of PR 59 |
| An event is written beside the manifest CAS that names it (`293cc83`) | Nobody | A lost event is logged and the append succeeds. `CLAUDE.md` makes the event log the source of truth |
| FINISH cleanup runs before `done` is published (`293cc83`) | Nobody | Reverses row 3 (#85, #86): waiters are released first |
| The manifest and its ETag are cached on the lease, saving the GET before each CAS (`293cc83`) | A pull request of its own | Written before `leaseState`. Row 5 helps it: with no heartbeat on the manifest the ETag stops moving between transitions |
| Read and list counters on the fake, a job against a real S3 server | Whoever needs them | Rows 4 and 7 have their own request recording |

**Recommendation for JP: close it.** Nothing in it is needed by rows 5 or 5b, and none of it can be
merged as it stands. Record the ETag cache as a follow-up to row 5. It would save one GET per
transition, which nothing else in the plan does.

## 4. The records

The three schemas rows 4, 5 and 5b must agree on for row 6.

```protobuf
// locks/<type>/<id>/<action>[/<version>]
message ResourceLock {
  bytes run_version = 1;  // the holder, a textual ULID; always set
  bytes parent = 2;       // its parent, a textual ULID; empty if none
}

message RunManifest {
  reserved 23;  // lease_expiry
  reserved "lease_expiry";
  int64 owner_epoch = 32;  // the registration of owner_node the run was acquired under; 0 if none
  int32 generation = 33;   // the storage generation that created it
  // owner_node = 22 and lease_epoch = 24 keep their meaning
}

// nodes/<node_id>
message NodeLiveness {
  int64 epoch = 1;
  int64 expiry = 2;      // Unix milliseconds
  bool fenced = 3;
  bytes registrant = 4;  // the process that registered; epoch and registrant name one attempt
}

// nodes-epoch
message NodeEpoch { int64 last = 1; }

message QueueJob {
  // run_version = 1, owner_node = 2, heartbeat = 3
  bytes admission = 4;  // row 5b: the admission's identity, a textual ULID, minted when added
}
```

| Record | Read as |
|---|---|
| Lock | `run_version` must parse strictly, and `parent` too when set. Anything else, an empty body included, is an unreadable lock: Error with its key, counted, skipped by a scan, a START over it refused. A bare ULID, format 1's body, is unreadable too |
| Manifest | `generation` is `storageGeneration`, the constant the `format` record uses. An empty body parses, and its generation of 0 makes it a violation |
| Node, counter | An epoch below 1, or bytes that do not parse, is unusable: it authorizes nothing and is not overwritten |
| Roster | `owner_node` stays for operators and decides nothing after 5b |

- **`registrant`** meets the addendum's "unique identity preserved by renewal and fencing". Every
  attempt takes its own epoch, so the pair is unique per attempt. With one value per process, a node
  can always tell its own landed registration from another process's. That fixes the first defect of
  §1.3 without remembering past attempts. A gravestone has none, and none is required.
- **Row 6 needs from this**: the lock's `parent`, for an abort; and the owner tuple, to recognize
  its own START after a failed create.
- **Manifest field numbers.** Row 5 ends at 33. Row 9's completion stamp (PR 94) can take 34.
- **Generations.** PR 93 takes 1002 on another branch over the same base. Two open branches must not
  use one number for two layouts, so **row 5 takes 1003 and row 5b 1004**. What each becomes on
  merging is in the shared schema review, `docs/notes/shared-schema.md`.

## 5. Row 5: the validity table

One pure function classifies a manifest, and everything that reads ownership goes through it.

| Generation | `owner_node` | `owner_epoch` | `lease_epoch` | Class | A claim |
|---|---|---|---|---|---|
| other | any | any | any | violation | never |
| ours | any | any | negative, or the maximum | violation | never |
| ours | any | negative | any | violation | never |
| ours | set | 0 | any | violation | never |
| ours | empty | not 0 | any | violation | never |
| ours | empty | 0 | valid | unowned | yes |
| ours | this node | the current epoch | valid | ours | yes, if `reserveClaim` finds no slot |
| ours | this node | below the current epoch | valid | dead | yes: our own registration is the proof |
| ours | this node | above the current epoch | valid | a newer process of this id | never. Renewal will find it |
| ours | another | positive | valid | foreign | only once its death is confirmed |

A violation is logged at Error with the run's identity, counted, and skipped. The pass goes on.

**Where it sits.** `claimable` becomes this function. It is asked by the scan before anything is
sent, and again inside every CAS attempt. The mutation sends no request: it accepts a foreign owner
only if that exact `(node, epoch)` was already confirmed dead. A death is permanent, so the verdict
cannot go stale. An owner that changed is judged afresh.

**Death** of `(node, e)`:

| `nodes/<node>` | Verdict |
|---|---|
| Epoch above `e`, or fenced at `e` | Dead |
| Unfenced at `e`, not expired | Alive, for this pass |
| Unfenced at `e`, expired | Write `fenced` under `If-Match`. Success: dead. Refused: read and judge again, bounded |
| Fence answered with an error | Read and judge again. It may have landed |
| Missing, unusable, or below `e` | Violation: reported, counted, never dead |
| The read fails | No verdict in this pass. Not a violation |

A pass keeps its verdicts, so each owner costs one GET however many runs it has.

**A claim whose CAS answer is lost** is read back. Our tuple at the `lease_epoch` we wrote means it
was won; anything else, lost. If the read fails too, the claim is installed at the epoch it tried and
released at once, which is retried as in §6: under the fence, a release of a claim that never landed
changes nothing. Without this the run can have a live owner that is not running it.

## 6. Row 5: on `leaseState`

```go
type registration struct { epoch int64 }  // one successful registration of this process

// objectStore, all under leaseMu
registration *registration // nil between registrations
retired      error         // why there will be no other: superseded, or closing

type acquisition struct {
    version      ulid.ULID
    registration *registration // captured by reserveClaim, never changed
    leaseEpoch   int64
    queue        string
}
```

- **`reserveClaim` captures.** It refuses when there is no registration. It already runs before the
  first write of a START, a claim and a cancel's claim, so capture needs no new call.
- **Losing the registration is an event on each slot.** One critical section clears the
  registration, sends `claimAbandoned` to claiming slots and `leaseLost` to held and executing ones,
  through `advanceLocked`. No state or event is added.
- **So installation needs no epoch check of its own.** `leaseInstalled` applies only to a claiming
  slot owned by this acquisition, and no such slot outlives its registration. A separate comparison
  would restate that. The control for the addendum's test is to leave claiming slots alone at a loss.
- **Dispatch is already checked.** `executionBegun` applies only to a held slot of this acquisition.
- **An executing slot becomes `leaseUnwinding`**, and the run is refused here until its goroutine
  returns, as today.
- **`checkFence`** compares `owner_node`, `owner_epoch` and `lease_epoch` with the acquisition.
- **`adoptRunManifest`** adopts only its own create: this node, the captured epoch, `lease_epoch` 1.

**Stopping executions.** Renewal runs in its own goroutine. When it loses the registration it
signals the Manager, which runs `cancelUnleased` from a second goroutine, because the coordination
loop can be inside a claim pass. A run dispatched between the two is refused by `SetRunning`.

**A release that fails.** Today a run whose release or claim went wrong is taken by anybody once its
expiry passes. With no expiry, a manifest that names a live epoch is claimable only by that node,
and only if it registers the run's type. A cancel can claim a run of a type it does not register. So
a release that storage did not confirm keeps its slot (`leaseReleasing`, whose meaning already
covers it) and is sent again at `finishRetryInterval` until it is confirmed or the registration ends.

**What leaves:** `extendLeases` and its manifest CAS, `lease_expiry`, and `releaseLeases`. The tick
keeps the roster heartbeat, the cancel sweep and the signal sweep.

## 7. Row 5: every write in order

**Registration**, after `openFormat` and before the first goroutine. A node that cannot register
does not start.

| Step | Stops after it | Repaired by |
|---|---|---|
| 1. GET own record, GET counter | Nothing written | — |
| 2. cPUT counter = max(counter, own epoch) + 1. Any failure: read again, take another | A wasted epoch | Nothing to repair |
| 3. cPUT own record at that epoch | The old epoch is dead, and its runs claimable | The claim pass |
| 3a. No success: read back. Our epoch and registrant, **not fenced**: registered. Else start again, bounded | As 2 or 3 | — |

- The counter is behind the node's own record: reported, and the greater is used.
- The counter is missing and so is the node's record: one LIST of `nodes/`. Empty: a new prefix. Not
  empty: read the counter again, since a peer may have created both meanwhile. Still missing: the
  counter was lost, and the node refuses to start.
- Recovery takes an epoch above the one it lost as well. It may replace the record it lost, a lower
  one, a missing one, or one of its own. Another process's higher epoch: superseded, for good.
- An unusable record or counter is never replaced. The attempt fails and is reported, and the next
  tick tries again, so the node has no registration until storage answers properly or an operator
  repairs the record. At start-up it does not start.
- A record of its own that a peer has fenced is not adopted: the next renewal would clear `fenced`.

**Renewal**, each heartbeat period: cPUT with a new expiry under the ETag last held. A tick's
attempt lasts at most a heartbeat period and at most half the lease, so one storage never answers is
given up while the record still stands.

A 404 to the write, which S3 gives when the object is gone, is read again like a 412.

| Answer | The node |
|---|---|
| Success | Goes on |
| Storage error | Goes on; the next tick writes again |
| 412, own record, unfenced | Expiry at or past the one asked for: that write landed. Otherwise writes again on the fresh ETag, bounded |
| 412, own record, fenced | Loses the registration and registers again |
| 412, a higher epoch by another process | Loses it, retires, reports |
| 412, missing, lower, or its own epoch by another registrant | Violation; loses it and registers again |
| 412, and the read back is unusable | Violation; loses it. Registering waits for a usable record, as above |

**START** (requests unchanged; the marker is row 7's, writing together row 6's):

| Step | Stops after it | Repaired by |
|---|---|---|
| 0. Reserve, capturing the registration | — | — |
| 1. cPUT lock (message) | A lock with no manifest | A scan reaps it at the stale age, as today |
| 2. cPUT event, marker, link | The same, and orphans | Row 6 |
| 3. cPUT manifest: `generation`, owner tuple, `lease_epoch` 1. **The commit** | A run owned by this epoch, no slot | This node's next claim pass, or the node's death |
| 4. Install the lease | — | — |

A START whose registration ends during step 3 installs nothing and succeeds: the run exists, its
dispatch here is refused, and a claim takes it. Its other outcomes stay row 6's.

A START that would own its run is refused while the node has no registration. One persisted unowned
(the RPC ingress, a queued run) needs none, and is refused only by a store that has retired.

**Claim**: reserve; judge the owner (a fence CAS at most once per owner); admit, if queued; cPUT the
manifest with our tuple and `lease_epoch` + 1; install. A stop after the fence leaves the node dead
and its runs open to anybody. A stop after the manifest is as START step 3.

**Release**: cPUT clearing `owner_node` and `owner_epoch`, never `lease_epoch`; then the roster entry.

**Shutdown**, in `Close`:

1. In one critical section: retire, so there is no further reservation or START, and lose the
   registration, as in §6. Idle slots go, and no goroutine can begin an execution after this.
2. Wait, bounded, for storage operations in flight. Then ask the slots whether a goroutine is live.
3. Stop renewal, and let one in flight return. **On every path**: a store that closed and went on
   renewing would keep its runs from everybody.
4. An operation or a goroutine is still live: stop here. No fence, nothing published. The object
   expires, and a claimant fences it.
5. Remove the node's roster entries, one CAS per queue.
6. cPUT `fenced`. Refused or unanswered: read, and decide as the addendum says, bounded.
7. Confirmed fenced or superseded, and a run was held: publish `fsm.run.pending`, once. It is only a
   wake-up, and each scan it causes covers every run.

A delayed or run-after run waits in a held slot with no execution begun, so it does not block the
fence. If its wait ends during shutdown, its slot is gone and it is not started. Step 1 is one
section for that reason: asking first and dropping later would let a timer start a run in between,
and the fence would hand it to a peer mid-transition. Roster entries go in step 5 because the node
writes nothing after step 6, and a queued run whose old entry stayed would wait out the roster
timeout.

## 8. Row 5b: admission identity

The acquisition gains `admission`, guarded by `leaseMu`: the identity last sent for it, or none.

| Operation | On every CAS attempt |
|---|---|
| Admit | Reclaim stale entries. An entry with **this** identity: admitted (a lost answer). Any other entry for the run: refused. Room: add |
| Compensate, release | Remove the entry with this identity, else write nothing |
| Heartbeat | Renew the entries carrying the identities held; reclaim stale others; report the ones gone. Adds nothing |
| Any reclaim | Spares the entries of runs this node holds, however late |
| Re-admit | Below |

The identity is recorded before the CAS that adds it is sent, so an admission whose answer is lost
can still be compensated. Today that path frees nothing until the entry goes stale.

**Re-admission**, for each acquisition whose entry is gone, on the heartbeat tick:

1. GET the manifest: not terminal, and our tuple and `lease_epoch`.
2. Mint an identity and record it, under `leaseMu`. Step 3 is what refuses a lease that ended.
3. CAS the roster: on every attempt the lease is still held, no entry exists for the run, and there
   is room. Full: counted; the run goes on unadmitted, and the next tick tries again.
4. **Ask once more whether the lease is held. If not, remove the entry just added**, by the identity
   sent: a FINISH that found no entry has already forgotten it.

Every queue is renewed before any run is admitted again, so one queue's re-admissions cannot leave
another's entries to go stale. A queue that refuses one run is not asked about the others that tick,
and no re-admission starts after a heartbeat period of them.

Step 4 is not in the reference. It says a re-admission racing a FINISH is refused inside its CAS or
lands first and is removed by FINISH's release. There is a third order: the attempt checks the
lease, FINISH flips the manifest, FINISH's release reads the roster, finds no entry and **writes
nothing**, and then the re-admission lands on the ETag it read. The roster never changed, so its CAS
succeeds, and a finished run holds a slot until the entry goes stale.

| Stops after | Leaves | Repaired by |
|---|---|---|
| Admission | An entry with no owner | The roster's stale reclaim |
| Manifest claim | An admitted run with no execution | The claim rule; its old entry goes stale first |
| FINISH, before the release | A finished run's entry | Stale reclaim |
| Re-admission | One entry, under the recorded identity | The next heartbeat renews it |

**Metrics, per queue**: a gauge of runs executing unadmitted, a counter of admissions found gone, a
counter of re-admissions refused for capacity.

**Slower than today.** A node that restarts under the same id after a crash finds its old entry and
is not admitted over it. The run waits until the entry is stale, one lease timeout at most, as a
peer's takeover already does. A graceful stop removes its entries, and a lease lost in a process that
goes on has its entry removed once the run's goroutine returns. A process whose id another has taken
removes none.

## 9. Requests

Counted by reading. The pull requests assert them on the fake. Latency and idle volume need a real
bucket, which I do not have.

| | Before | Row 5 |
|---|---|---|
| Idle heartbeat, *R* runs held | *R* GET, *R* PUT | **1 PUT** |
| The same, per occupied queue | + 1 GET, 1 PUT | the same |
| Idle, per minute at the defaults, 1,000 runs | 6,000 writes | **6** |
| Claim pass, *L* locks, *O* distinct foreign owners | 1 LIST, 2*L* GET | + ***O* GET** |
| Taking one run | 1 GET, 1 PUT | the same |
| The first run of a dead owner | 1 GET, 1 PUT | + 1 PUT, the fence |
| Cancel of a pending run whose owner is live | 1 GET | + 1 GET |
| Start-up of a store | 1 GET | + **2 GET, 2 PUT** |
| Start-up on an empty prefix | 1 GET, 1 LIST, 1 PUT | + 2 GET, 1 LIST, 2 PUT |
| Shutdown, *R* runs held | *R* GET, *R* PUT | **1 PUT** |
| Shutdown, *Q* queued runs over *K* queues | + *Q* GET, *Q* PUT | + ***K* GET, *K* PUT** |
| START, transition, FINISH | — | unchanged |

Both columns leave out the cancel and signal sweeps, which do not change. Row 5b changes nothing on
these paths. A run found unadmitted costs 2 GET a tick, and 1 PUT when it is admitted again.

## 10. Tests

Object-only on `fake.S3`, except that the existing suite runs on both backends. Each fault names
method, key and occurrence, over a transport of the test's own. Every control is the rule reverted
in the editor.

**Row 5**

| Test | The write the fault hits | Control |
|---|---|---|
| Each row of §5's table, on the first read and after a conflict | A peer's `PUT runs/<v>` between the claim's GET and PUT | Read a zero epoch as unowned; drop the `generation` check; judge once, outside the CAS |
| A violation is counted and the pass claims the next run | — | Return it as an error |
| Epochs grow with either record lost; both lost refuses; a peer that registers before the LIST does not make a new prefix look like a lost counter | `PUT nodes-epoch` by the peer, before `LIST nodes/` | Use one record alone; skip the LIST; skip the second read |
| Counter answer lost: a new epoch | `PUT nodes-epoch` #1, landed | Reuse the candidate |
| Registration answer lost, read lost: adopted later, not superseded; fenced meanwhile: not adopted, and `fenced` stays | `PUT nodes/<id>`, then `GET nodes/<id>` | Compare the epoch alone; adopt without reading `fenced` |
| Renewal answer lost; renewal refused by a write that did not extend | `PUT nodes/<id>` #2 | Take any 412 as success; skip the extension check |
| Renewal against a fence, both orders | `PUT nodes/<id>`, from each side | Renew without a condition |
| Superseded: retires, claims nothing, never registers | — | Register on any refusal |
| Recovery over a missing and a lower record; not over an unusable one | — | Replace only the epoch lost |
| Missing, lower and unusable records: no claim, reported | `GET nodes/<id>` answered 404, or 200 with nothing | Treat missing as dead |
| Fence answer lost: the run is taken | `PUT nodes/<id>` by the claimant, landed | Give up on an error |
| A START, claim and cancel's claim across a loss, with and without a successor's reservation | Their own `PUT runs/<v>`, held | Leave claiming slots at a loss |
| One run, one process, a loss in mid-claim: one execution | The same | Skip the dispatch check |
| A loss during a blocked claim pass stops an executing run | `LIST locks/…`, held | Sweep only on the tick |
| A claim answer lost: the run is dispatched once. The read lost too: it is released | `PUT runs/<v>` that names us, then `GET runs/<v>` | Skip the read-back; free the slot |
| A claim gives up on its write, which lands afterwards: refused, because giving up raised the lease epoch | `PUT runs/<v>` that names us, delivered late | Only read the manifest |
| A failed release is sent again, for a type not registered here | `PUT runs/<v>` that clears the owner | Free the slot after one attempt |
| A released holder's write is refused; the next claim increments | — | Compare `lease_epoch` alone |
| Shutdown: renewal in flight; its answer lost; fence unconfirmed; goroutine live, and renewal stopped all the same; a delayed run due during shutdown not started; roster freed | `PUT nodes/<id>`, `PUT queues/<q>` | Fence without waiting; publish always; ignore the live goroutine; leave renewal running; drop the slots after asking |
| Lock bodies: message, empty, bare ULID, garbage | — | Accept a bare ULID; skip the count |
| §9's counts, and leader routing on every node request | — | Judge per run; drop the option |

**Row 5b**

| Test | The write the fault hits | Control |
|---|---|---|
| Release, compensation and heartbeat each held across a replacement under the same node name | `PUT queues/<q>`, the named attempt | Match version and node |
| A heartbeat's answer lost: the next succeeds | `PUT queues/<q>`, landed | Match the timestamp |
| An admission's answer lost, then the claim fails: no entry left | The same | Record the identity after the CAS |
| Full queue: not re-added, the run goes on, all three metrics move | — | Re-add regardless of capacity |
| Re-admission against FINISH, in the three orders of §8 | `PUT queues/<q>`, held | Check the lease once; drop step 4 |
| A stale holder after a successor's admission: roster unchanged | — | Re-attribute the entry |

## 11. The split

| Pull request | Base | Contents |
|---|---|---|
| This note | `main` | — |
| Row 5, draft | `claude/row-4-format-record` | In commits: the lock message; the node record, registration and renewal; the validity table, death and the cutover; shutdown |
| Row 5b, draft | Row 5 | §8 |

Row 5 is one pull request because no part of it is right alone. Registration without the cutover
writes records nobody reads, and the cutover without shutdown makes every restart wait out a lease
timeout. `ObjectStorageConfig` and `Config.Queues` are copied at construction in the same change: a
second goroutine now reads them.

## 12. Ambiguities, and decisions for JP

**The reading I build where the RFC is silent or loose**

| Where | Reading |
|---|---|
| The legacy-lock rule is in row 5's plan row, and the 2026-12-22 decision removes it | Not built. A bare ULID is an unreadable lock |
| "Own current epoch with no local slot" against a failed release | §6: the release is retried. Nothing else is claimable |
| Who may be told dead without a read | Only this node's own earlier epochs |
| A newer process of this node id has expired | Not fenced by the older one. A peer does it |
| "Drain outstanding storage operations" and `Close` | An operation can finish; a goroutine that ignored its context may not. The first is waited for, the second only asked |
| Re-admission racing FINISH | §8, step 4 |
| Terminal manifests keep their owner fields | As today. Nothing claims one |

**Decisions.** I proceed on the recommendation in each case.

| # | Question | Recommendation |
|---|---|---|
| 1 | Close PR 54? | **Yes** (§3) |
| 2 | Close PR 64 once row 5 is open? PR 59 stays until row 6 takes its tests | **Yes** |
| 3 | A node whose counter and own record are both gone, on a prefix with other nodes, refuses to start. With the default node ids, which are new per process, losing the counter alone stops every restart until an operator restores it | **Yes.** The addendum asks for it, and the counter is protected from deletion |
| 4 | A node that finds itself superseded stops for good, but its process lives on and refuses starts and claims with an exported error (`ErrNodeSuperseded`). Is that enough for an operator to act on? | **Yes.** The library should not end a process |
| 5 | Two processes configured with one `NodeID` worked, badly, until now. From row 5 the older stands down | **Yes**, and the README says so |

**Not checked:** a real bucket, for anything here. The conversion rules row 11 needs from this
workstream are not designed here.
