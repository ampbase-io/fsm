# [RFC Addendum] Node Liveness: One Lease per Node, Not per Run

|           |                                              |
|-----------|----------------------------------------------|
|**Created**|2026-12-17                                    |
|**Status** |Approved                                      |
|**Parent** |[Object Storage Backend](rfc-object-storage-backend.md), [Distributed Execution](rfc-object-storage-addendum-distributed-execution.md)|
|**Target** |ampbase-io/fsm v2                             |

## Overview

The base RFC leases each run separately: the owner CAS-extends `lease_expiry` on every manifest it owns, every heartbeat period. A node's write volume is therefore proportional to the runs it owns whether or not any of them is doing anything, nearly every write the backend issues is one of these, and the only regular contender for a run's manifest is that run's own heartbeat.

What the heartbeats establish is a single fact — *this node is alive* — restated once per run. This addendum states it once per node. Each node renews one **liveness object**; a run's manifest records which node claimed it and under which of that node's **epochs**; a run is claimable when the node that claimed it is dead. Restate leases per partition leader rather than per invocation for the same reason.

- Heartbeat writes fall from O(runs owned) to one per node per period.
- A transition's manifest CAS no longer races a heartbeat. While a run is owned, only its owner writes its manifest.
- Fencing is unchanged in kind: every manifest mutation is a conditional write whose mutation checks the fence. The fence gains the node epoch.

This revises the base RFC's **Run Leasing** section (claiming, heartbeat, lease expiry). Fencing, the no-grace-period trade-off, and the deployment guardrail stand as written.

Five things hold throughout and are what the rest is built on:

- **The manifest CAS is the only authority over a run.** Nothing below lets a node act on a run without winning that CAS under the fence.
- **Fence first.** A node is declared dead on its liveness object before any run is taken from it.
- **The per-run fencing token is monotonic.** `lease_epoch` increments on every claim, by any node of any release.
- **One execution per run per process**, enforced atomically with the claim.
- **Every operation is scoped to the registration epoch it began under.** A start, a claim or a cancellation claim that completes after its node has detected its own fencing installs nothing and dispatches nothing. The manifest CAS orders nodes against each other; it cannot order a node against its own past.

## Deployment prerequisite

The bucket must give **linearizable reads and conditional writes across every region a node runs in**: a consistent read observes every write acknowledged before it, including a read that answers not-found, and of two conditional writes on one ETag exactly one succeeds. A bucket type that is strongly consistent only within a region does not qualify for a cluster that spans regions.

This is a hard prerequisite, not a tuning note. The base RFC rests on the same property for manifests; this addendum extends the reliance to two more objects, and — unlike a manifest — a stale read of them is not caught by a later conditional write on the same object (see *Read consistency*).

No conditional delete is required by this addendum: it deletes nothing.

### Measured

Checked against the bucket type the hosting platform's default provisioning gives, from two machines — one in the bucket's own region, one on another continent — coordinating over a private network, so every cross-region ordering asserted below is a real one. Both machines resolved the same anycast endpoint and the same bucket.

**The bucket meets the requirement only when the consistency header is set on the conditional write as well as on the read.** A write issued from the bucket's own region is linearizable either way. A write issued from another region is evaluated against that region's own view unless the write itself carries the header, and then two regions disagree.

| Check | Plain write | Header on the write |
|---|---|---|
| Read-after-write, from the bucket's region outward | pass | pass |
| Read-after-write, from the far region inward | **fail** | pass |
| Read-after-create, far region inward | **fail** — not-found for a key just created, every round | pass |
| Write's ETag equals a later consistent read's, far region inward | **fail** | pass |
| Visibility delay, far region inward | median 249 ms, slowest 433 ms | median 14 ms |
| `If-Match` exclusivity, one region against the other | **fail** — both writes won, 30 of 30 | pass — exactly one winner, 30 of 30 |
| `If-None-Match` exclusivity, one region against the other | **fail** — both creates won, 30 of 30 | pass — exactly one winner, 30 of 30 |
| Epoch counter, 24 concurrent registrations split across both regions | **intermittent** — duplicate epochs in one run of three | pass — 24 distinct, no gaps |
| Delete visible cross-region, both directions | pass | pass |
| Stale ETag refused after several intervening writes, state untouched | pass | pass |
| Conditional write whose answer is lost: re-read reconciles, the retry on the spent ETag is refused | pass | pass |

The leader-routed column was measured first, so neither verdict is an artefact of ordering.

Two things follow.

**Every conditional write in the backend has to be leader-routed, not only the ones this addendum adds.** The header is set today on `GetObject` and on the list paginator (`consistentRead`, objstore.go) and on nothing else, so in a deployment spanning regions a manifest CAS, a lock create and a roster CAS are each evaluated against a regional view. Two nodes in two regions can both win one manifest CAS. That is a property the base RFC already assumed and does not have; it is not specific to node liveness, and it is not a tuning problem — no retry, backoff or re-read recovers from two winners. A deployment confined to the bucket's own region is unaffected, which is why it has not been seen.

**The epoch counter's intermittent result is the more dangerous shape.** A registration's CAS loop is several sequential round trips, so two registrations rarely overlap in the window that matters; two of three runs allocated 24 distinct epochs with no gaps, and one allocated duplicates. An invariant that usually holds is not one to build fencing on.

Re-measure when the bucket type changes, and record which type was tested and from where. A bucket whose conditional writes are not exclusive across regions, with the header, does not qualify for a cluster spanning regions at all.

## Objects

```
fsm/nodes/<node_id>      one liveness object per node id; never deleted
fsm/nodes-epoch          the cluster's epoch counter; never deleted
```

```protobuf
message NodeLiveness {
  int64 epoch = 1;    // this incarnation's epoch; only ever grows for a node id
  int64 expiry = 2;   // Unix milliseconds; renewed every heartbeat period
  bool  fenced = 3;   // declared dead at this epoch; never cleared at this epoch
}

message NodeEpoch {
  int64 last = 1;     // the highest epoch ever issued in this bucket
}
```

On the manifest:

```protobuf
int64 owner_epoch = 32;  // the owner_node epoch the run was claimed under; 0 if none
```

`owner_node` and `lease_epoch` keep their meaning. `lease_epoch` is still the fencing token handlers see (`FencingToken`).

## Epochs

An epoch names one incarnation of one node id. The protocol depends on one property: **for a given node id, every registration takes an epoch strictly greater than any that id has held.** Order is used three times below: to recognise a dead incarnation by a newer one's existence, to tell a node that was fenced from one that was superseded, and to make those verdicts immune to stale reads.

A registration takes

```
epoch = max(counter.last, epoch on the node's own liveness object, if any) + 1
```

and CAS-writes it back to the counter before writing the liveness object. Two durable records therefore each bound the epoch from below, and no clock is involved:

- The **liveness object** carries the node id's own history. It is never deleted (see *No garbage collection*), so a returning node id always finds its last epoch.
- The **counter** bounds it across the bucket, so the property survives the loss of one liveness object, and a later garbage-collection protocol has something to build on.

Losing either one alone cannot cause reuse. If the counter is deleted or reset, registration reads a `last` below the node's own recorded epoch, takes the greater, and its CAS moves the counter forward again. If a liveness object is deleted, the counter still exceeds every epoch that id held. Only losing both for one node id can repeat an epoch, and both are covered by the bucket-policy guardrail below. A registration that would write an epoch not greater than the one it read on the liveness object refuses to start.

The counter is contended only when nodes start, under the bounded CAS retry every other conditional write uses. A node that dies between the counter write and its liveness write wastes an epoch, which is harmless.

Random incarnation ids were considered. They need no shared object but carry no order, and each use of order above would have to be replaced by trust in a single read.

## Registration and renewal

**Registration.** Before a node accepts a start or claims a run it reads its liveness object and the counter, takes its epoch, advances the counter, and writes the liveness object at that epoch, unfenced, `expiry = now + LeaseTimeout`: created with `If-None-Match` if absent, replaced under `If-Match` on the ETag it read otherwise. Replacing a previous incarnation's object — fenced or not, expired or not — is the ordinary restart of a fixed node id and happens at once.

If the liveness write is refused, the object changed: the node re-reads and starts over with a fresh epoch, a bounded number of times. Two processes registering one node id concurrently therefore end with distinct epochs written in some order, and the one holding the lower is superseded at its first renewal (see *One process per node id*). A node that cannot register does not start. No manifest ever names an epoch whose liveness object was not written first.

**Renewal.** Every `HeartbeatPeriod` the node writes a fresh `expiry` under `If-Match` on the ETag of its own last write or read. A storage error leaves the node as it is and the next tick retries, as a failed heartbeat does today. A precondition failure means the object is not the one the node last saw; it re-reads and acts on what it finds:

| The object now is | Meaning | The node |
|---|---|---|
| its own epoch, unfenced | a write of its own whose answer it did not see | renews against the new ETag |
| its own epoch, fenced | declared dead by a claimant | is dead at this epoch (see *Lost detection*) and registers again |
| a higher epoch | another process registered under this node id | is superseded: stops for good, and does not register again |
| missing, or a lower epoch | deleted or rewritten outside the protocol | treats itself as dead at this epoch, reports the violation, and registers again |

A node never renews once it knows it is fenced or superseded, and nothing ever clears `fenced` within an epoch.

**Expiry** is compared against the reader's clock, as `lease_expiry` is today. It is a reason to *attempt* a fence, never a verdict by itself.

### Renewal against fencing

A renewal and a fence of the same object are both conditional writes on the same ETag, so exactly one lands:

- the renewal lands — the fence fails, the claimant re-reads an unexpired object, and the node is alive;
- the fence lands — the renewal fails, the node re-reads a fenced object, and it is dead, even if it was only slow.

A fence write changes `fenced` and nothing else. It never moves the epoch and never writes over an epoch other than the one it read.

## Which rule governs a run

Previous releases lease runs by `lease_expiry`, write no liveness object, and neither read nor clear `owner_epoch` — but they preserve it, as an unknown field, when they rewrite a manifest. A manifest can therefore carry a non-zero `owner_epoch` left by an earlier owner while being held by a node that knows nothing of epochs. `owner_epoch` alone does not say which rule a run is under. The pair does:

- A run is **held under an epoch** when it has an owner, `owner_epoch` is non-zero, **and** `lease_expiry` is the reserved value `leaseUnderEpoch` (the maximum `int64`). Only a node writing epoch-only ownership writes that value, and every claim and heartbeat in the legacy format overwrites it with a real time.
- Any other owned run is **legacy-held** and is governed by the base RFC unchanged: claimable when `lease_expiry` has passed, and not before. This includes every run with `owner_epoch == 0`.

**Node liveness is never consulted for a legacy-held run** — not at the scan, not in a CAS retry, not when the run names the claimant's own node id. Its owner may have no liveness object at all, so an absent or expired one says nothing about it.

Three rules keep the two from bleeding into each other:

1. **Releasing a run clears all three fields**: `owner_node` empty, `owner_epoch` zero, `lease_expiry` zero.
2. **The rule is chosen from the manifest each CAS attempt reads**, never carried over from the scan or an earlier attempt. If the manifest a retry reads is held differently than the one the claimant judged — another owner, another epoch, or the other rule — the attempt gives up as a lost claim and the next pass judges afresh. A liveness verdict about `(node, epoch)` authorizes a claim only on a manifest that still names exactly that pair, held under an epoch.
3. **A manifest write is in exactly one format.** A run held under an epoch is never heartbeated, and a legacy-held run never carries `leaseUnderEpoch`.

## Claiming and takeover

A non-terminal run is **claimable** when one of these holds for the manifest as read in the CAS attempt:

1. it is unowned;
2. it is legacy-held and its `lease_expiry` has passed;
3. it is held under an epoch and that `(owner_node, owner_epoch)` is **dead**;
4. it is held under an epoch, `owner_node` is the claimant, and `owner_epoch` is **the claimant's own current epoch** — a run it released or dropped without the manifest write landing.

Every one of these is subject to the local guard (*One execution per run per process*): the claimant holds no lease slot for the run and has no goroutine still executing it.

Rule 4 is deliberately narrow. An epoch belongs to one process, so a manifest naming the claimant's current epoch can be held by nobody else. Nothing else about sharing a node id confers a claim:

- A run under a **lower** epoch of the claimant's node id is a previous incarnation's. It qualifies through rule 3, like any dead owner's: the liveness object stands at a greater epoch.
- A run under a **higher** epoch of the claimant's node id belongs to a newer process that has superseded the claimant, which has not noticed yet. It is never claimable by the claimant on that ground; rule 3 judges it, and finds the newer process alive.
- A **legacy-held** run naming the claimant's node id is claimable under rule 2 only, when its lease has expired.

### Death

`(node, e)` is dead when the node's liveness object, read consistently, is in one of two states:

- **fenced at `e`**, or
- **at an epoch greater than `e`** — the node id registered again, so the incarnation that held the run is gone.

One state is not a verdict but a reason to try a conditional write, and only that write's success makes the node dead:

- **Unfenced at `e` and expired.** The claimant fences it: `If-Match` on the ETag just read, setting `fenced`. If the write is refused the object changed, and the claimant re-reads and judges again.

Two states authorize nothing, and are reported as violations:

- **Missing.** Liveness objects are never deleted, so under consistent reads this means the object was removed outside the protocol. The run stays where it is. (An earlier draft let a claimant write a fenced tombstone here; with the object's epoch history gone, a tombstone at the manifest's epoch can sit *below* epochs the node id later held and make those incarnations' runs unrecoverable.)
- **An epoch below `e`.** A manifest never names an epoch before its liveness object is written, and a node id's epoch only grows, so this cannot be the current object.

Taking a run is then the manifest CAS it is today: `owner_node` and `owner_epoch` become the claimant's, `lease_epoch` increments, and `lease_expiry` is written in the claimant's format (see *Rollout*).

Fencing the node before taking any of its runs is what makes a takeover visible to a node that is in fact alive. It is not what protects run state — the manifest CAS does that — and a fenced owner that has not yet noticed can still land a transition on a run nobody has taken, which is correct: the claimant's CAS then reads that newer manifest.

**Takeover still has no grace period**, for the same reason as in the base RFC: the fence stops a stale owner's writes, so a delay would only slow recovery.

**Liveness is read once per distinct foreign owner per claim pass.** A verdict of dead is permanent for that `(node, epoch)`; a verdict of alive is good for the pass. Caching across passes is deferred.

### Read consistency

Every read of a liveness object and of the epoch counter is a strongly consistent read, including one that answers not-found.

The manifest CAS cannot stand in for this. It proves the *manifest* has not changed since the claimant read it; it proves nothing about the liveness object consulted on the way. A stale manifest read is caught, because the write is conditioned on that manifest's ETag. A stale liveness read is not: the owner of an idle run, or of one in a long transition, does not write its manifest, so a claimant holding a wrong verdict wins the CAS, takes a run from a live node, and — having written no fence — leaves that node renewing and executing the same run.

The protocol is also built so that staleness alone cannot produce a wrong takeover, given that epochs only grow and `fenced` is never cleared:

| Observation | Why a stale copy cannot cause a wrong takeover |
|---|---|
| expired | not acted on until the fence CAS lands, and a stale ETag fails it |
| fenced at `e` | never cleared at an epoch, so an old copy showing it is still right |
| epoch greater than `e` | epochs only grow, so an old copy showing a greater one is still right |
| epoch below `e`, or missing | authorizes nothing |

This is defence in depth, not a substitute. Without consistent reads a claimant would attempt fences on out-of-date expiries and overlook nodes already fenced, and the argument above leans on invariants that an out-of-protocol write can break.

## Lost detection

Under per-run leases a node learned it had lost a run when that run's heartbeat CAS failed. With one lease per node there are three ways to lose a run, and each is detected where it happens:

| How the run was lost | Detected by | Reaction |
|---|---|---|
| The node was fenced or superseded | its next renewal is refused, within one heartbeat period | every lease is dropped, and the sweep that cancels executing runs without a lease (`cancelUnleased`) stops them all with `ErrLeaseLost`. A fenced node registers again under a new epoch; a superseded one does not |
| The node released the run itself | it is the one doing it | the lease is dropped at the release, as today |
| The fence tripped inside an append | that append | the lease is dropped and the append returns `ErrLeaseLost`, as today |

A run held under an epoch cannot be taken from a live, unfenced, unsuperseded node: the claim rules admit no such claim. So a node that renews successfully still owns every such run it believes it owns, which is the property the per-run heartbeat was buying.

A lease records both the run's `lease_epoch` and the registration epoch it was taken under, and registering again drops every lease. An operation already in flight across that moment is governed by *Operations are scoped to an epoch* below — not by the manifest fence, which cannot see it.

### Operations are scoped to an epoch

Every operation that can end with this node owning a run — a start, a claim, a cancellation claim — spans a conditional write, so it can be in flight when the node is fenced or superseded. An earlier draft of this addendum said the manifest fence refuses the first append from such an operation. It does not, and the counterexample is worth stating in full:

> Node `a` holds a reservation for run `V` and its claim CAS is in flight. `a` is fenced, fails its renewal, drops its leases and registers again as the same node id at a new epoch. Its claim pass reserves `V` — a legitimate reservation, since `V` is now dead-under-epoch and locally unheld — and claims it. Meanwhile the old operation's CAS returns and installs a lease for `V`, overwriting that reservation, and returns the manifest to its caller, which dispatches a second goroutine for `V`. Two goroutines in one process now execute one run. Appends look the lease up by version at append time, so both read whichever entry was installed last and both satisfy `checkFence`: the manifest names this node id, and the `lease_epoch` in the table is one of the two claims' own. The fence orders this node against *other* nodes; these are the same node.

Two states have to be told apart, which the earlier drafts ran together:

- **Fenced but unnoticed.** The node still believes its epoch is current. Its writes are indistinguishable from a healthy node's, and they are safe: each is a conditional write, so a takeover either precedes it and refuses it, or follows it and reads what it wrote. This is the overlap window of assumption 3, bounded by one heartbeat period, and nothing here narrows it.
- **Fenced and detected.** The node has seen a refused renewal and invalidated its epoch locally. From that instant peers may act on its death, so nothing that began under the invalidated epoch may install a lease or dispatch execution, whatever its storage round trip returns.

The protocol:

- **Capture.** A start, a claim or a cancellation claim reads the node's current registration epoch once, before its first write, and carries it. It writes that captured epoch into `owner_epoch` and never consults the node's epoch again while completing. Capturing also pins what is written: an operation that re-read the epoch at write time could write a *live* epoch under a lease the node never installed, leaving a run that looks held by a healthy node and is recovered only at that node's next registration — strictly worse.
- **Install under the lock that invalidates.** The node's current registration epoch and the lease table are one piece of state under one mutex. Installing a lease is a single critical section that verifies the captured epoch is still current and that the reservation it is replacing is this operation's own, and installs only if both hold. Invalidating the epoch and dropping every lease is a single critical section of the same mutex. No interleaving leaves a lease installed under an invalidated epoch.
- **Reservations have identity.** A reservation records which operation made it, at which registration epoch — not merely that the version is spoken for. A completion replaces only its own; one that finds the slot empty, deferred, held, or reserved by a successor leaves it untouched and reports a lost claim. Invalidation clears reservations along with leases, so a stale completion always finds its own gone.
- **Dispatch re-checks.** Winning a claim and dispatching the run are separate steps — a pass claims a batch and then resumes each run — so dispatch verifies the lease is still held at the captured epoch, atomically with registering the run as running. A run whose lease went away in between is not started. It is claimable by any node, this one included on a later pass.

A stale completion therefore writes a manifest naming a dead `(node, epoch)` and does nothing else: no lease, no dispatch, no reservation left behind. That manifest is claimable by rule 3 from the moment the fence landed, by any node, and this node reaches it like any other — through registration, death detection and a fresh claim. A manifest naming a dead epoch with no local state anywhere backing it is the expected outcome of a crossed fence, not an anomaly.

A cancellation claim completes on the same path and obeys the same rule. Its settle is additionally guarded — `cancelPending` admits only a `PENDING` manifest, and the FINISH append refuses once the run has started — but neither guard protects a successor's reservation, which is what the rule above is for.

### One execution per run per process

A fenced node drops its leases, registers again, and its old runs — still recorded under its dead epoch — are claimable, by it as much as by anyone. Their goroutines may not have exited: a canceled run still runs its finalizers and attempts its CANCEL and FINISH appends. Today this cannot arise, because losing a lease means another node holds the run.

It matters more than a doubled dispatch. An append finds its epoch by looking the run up in the node's lease table at the time of the append, not from anything the goroutine captured when it started. If the node re-claimed the run while the old goroutine was still unwinding, that goroutine's late append would find the *new* lease and pass the fence as the new incarnation.

Required:

- A run's local registration as running lasts **until its execution goroutine has fully returned** — after its transitions, its cancellation cleanup and finalizers, and its last append — and removing it is the last thing the goroutine does.
- Removal takes out only the goroutine's own registration, never a successor's.
- A run is claimable by this process only when it has **neither** a lease slot **nor** a running registration, decided atomically with reserving the claim.
- **A start reserves its lease slot before it writes the manifest**, not after the write returns. Otherwise a claim pass running between the two sees a manifest under the node's own current epoch with no local slot, and rule 4 takes it a second time.

Other nodes are not held back by any of this; they may claim the run at once, and the manifest fence handles the unwinding goroutine as it handles any stale owner.

## One process per node id

The base RFC asks that a node id be unique per process and notes that a zombie sharing one is still fenced by the lease epoch. Here the liveness object would otherwise become a prize two processes take from each other every heartbeat.

Two processes under one node id always hold different epochs. The one holding the lower finds a higher one at its next renewal and is **superseded**: it drops every lease, stops its runs, stops claiming, and reports an error. It does not register again — that is the difference from being fenced, and it is why epochs need an order. A restart under a fixed node id is the ordinary case: the old process, if any of it is still running, stands down.

Until that renewal, a superseded process is a stale owner like any other. Its runs are dead by rule 3 from the moment the newer registration lands, its appends are refused by the manifest fence once they are taken, and it cannot take a run from the newer process: rule 4 requires its own epoch, and rule 3 finds the newer one alive. What it can still do, for at most one heartbeat period, is execute transitions whose side effects overlap with the node that took the run over (see *Assumptions*).

## Graceful shutdown

Shutdown fences the node's own liveness object: one write, where today it releases each run's lease in turn.

1. The node stops accepting starts and stops its claim loop, and waits for any start or claim in flight to return.
2. Its runs are stopped and given the shutdown timeout to return, as today.
3. It drops every lease, so any append still in flight refuses locally.
4. It **stops renewing, and waits for any renewal in flight to return**, whatever its outcome.
5. It writes `fenced` under `If-Match` on the ETag it holds.
6. If that write is refused, it re-reads and decides from the object:
   - its own epoch, fenced — done: a claimant fenced it, or its own write landed and the answer was lost;
   - a higher epoch — done: superseded;
   - its own epoch, unfenced — its ETag was stale, typically a renewal that landed but whose answer was lost before step 4 finished waiting. It retries step 5 against the new ETag, a bounded number of times.
7. Only once the object is **confirmed** fenced or superseded does it publish `fsm.run.pending`, so peers with a live bus claim at once.

If the fence cannot be confirmed — storage unreachable, retries exhausted — nothing is published: announcing a takeover that is not there would only send peers to find the node alive. The object expires, a claimant fences it, and takeover is later by at most `LeaseTimeout`, as with a lease that failed to release today. The node writes nothing after step 5.

## Distributed cancel

Unchanged. The heartbeat tick remains; only what it writes changes. On every tick, and on a cancel broadcast, the owner lists `cancel/` once and intersects it with the runs it holds — an in-memory set, as now — canceling an executing run through its context and settling an owned-but-idle one directly.

A cancel for a run whose owner is dead waits, as today, for the takeover: the sentinel is durable, and the new owner's first sweep finds it. A cancel for a run no node has started (`cancelPending`) claims it under the same rules as above, restricted to a `PENDING` manifest, so a cancel and an admission still cannot both win, and a run that has started is never settled past its finalizers because its owner happened to be fenced.

The signal sweep rides the same tick and is likewise unchanged.

## Rollout

There are deployments running the previous release, and they must be able to roll back. The change therefore ships as an expand-and-contract migration over two releases. If no deployment needed compatibility, release N would be skipped.

| | Reads | Writes |
|---|---|---|
| **N−1** (today) | legacy only | legacy: real `lease_expiry`, per-run heartbeat |
| **N** (expand) | both formats, by the rules above | legacy: real `lease_expiry`, per-run heartbeat. Registers and renews its liveness object and records its `owner_epoch`, but ownership of what it holds is still decided by `lease_expiry` |
| **N+1** (contract) | both formats | epoch-only: `leaseUnderEpoch`, no per-run heartbeat |

Release N+1 is deployed only once every worker runs N. Nothing detects this at run time; it is an ordering the operator keeps.

What each boundary relies on:

- **N−1 beside N.** Every run is legacy-held and both judge it by `lease_expiry`. Behaviour is today's, plus one liveness write per N node per period that nothing yet depends on. Rolling N back to N−1 is safe at any time.
- **N beside N+1.** An N+1 node's runs are held under an epoch; an N node leaves them alone unless their owner is dead, and then recovers them fence-first and holds them in the legacy format, heartbeating. An N node's runs are legacy-held; an N+1 node judges them by `lease_expiry`, which the N node keeps fresh, and takes one only as today — on expiry, with the N node finding out at its next heartbeat CAS.
- **Rolling N+1 back to N** is safe at any time: N reads both formats. Each N+1 node fences itself on shutdown and N nodes take its runs.
- **Rolling N+1 back to N after N+1 has run** is the ordinary case above and needs nothing.
- **Rolling N back to N−1 after N+1 has run** needs a **preflight**, because N−1 will never judge `leaseUnderEpoch` expired and so can never recover a run held under an epoch:
  1. Quiesce every N+1 writer: stop them, and confirm each has shut down (its liveness object fenced, or expired and fenced by a peer).
  2. Let the N nodes' claim passes take those runs over. Every FSM holding such a run must be registered on some N node, or its runs are never scanned.
  3. Confirm **zero non-terminal manifests held under an epoch** — scan `locks/`, read each manifest, and count those whose `lease_expiry` is `leaseUnderEpoch`. The count must be zero, and must stay zero across two consecutive scans with no N+1 writer running.
  4. Only then roll N back.

  Nothing enforces this at run time. A rollback that skips it strands those runs until an N or N+1 node runs again.

### Deployment ordering is the operator's, and is not enforced

**Release N+1 must not be deployed until every worker against the bucket runs N.** Nothing in the library detects the version of another node: there is no inventory of nodes, and a previous-release node is recognisable only by the format it writes, after it has written it. The ordering, the rollback preflight above, and the unsupported combinations below are operational preconditions.

### Unsupported combinations

- **N−1 and N+1 against one bucket.** An N−1 node cannot recover an N+1 node's runs at all. Worse, the earlier claim that "neither takes a live run from the other" does not hold in general, and the legacy claim predicate is where it fails: it admits **any** non-terminal manifest whose `owner_node` equals the asking node's own id, without consulting `lease_expiry` — the base RFC's "a zombie sharing a NodeID is still fenced by the lease epoch". So where an N−1 process and an N+1 process share a fixed node id, the N−1 process claims the N+1 process's **live** epoch-held runs on sight; `leaseUnderEpoch` does not protect them, because that arm never looks at the expiry. The run itself is not corrupted — the claim increments `lease_epoch`, so the N+1 node's next append is refused and its run stops with `ErrLeaseLost` — but a live run is taken over and re-executed from its last recorded transition, which is a steal, not a recovery. With distinct node ids the claim does hold: an N−1 node reaches only the expiry arm, and never judges `leaseUnderEpoch` expired.
- **Two processes sharing a node id across releases**, for the same reason, in either direction.
- **N−1 beside N** does *not* have this problem in a new form: every run is legacy-held, both releases heartbeat, and a shared node id behaves exactly as it does today, including today's steal-then-fence. It is the existing supported case.

Release N itself does not carry the broad exception: its claim rules are the ones in this addendum, whose rule 4 admits a self-owned run only under the claimant's own current epoch. That narrowing is what trade-off 5 costs.

The benefit this addendum is for arrives with N+1. Release N carries today's write volume plus the liveness renewals.

The legacy rule, and with it the ability of an N-era node to read the legacy format, is deleted only when no node below N+1 can still run against the bucket.

## No garbage collection

Liveness objects are not collected in this design. Each is a few bytes, the claim path reads them by key and never lists the prefix, and a node id's object is the durable record of its epoch history, which the death rules depend on. A deployment whose node ids are fresh per process accumulates one small object per process start; that is a storage cost only.

Collection is deferred to its own proposal. It has to preserve what deletion destroys: that a node id's epoch never appears to go backwards, and that a run naming a collected epoch can still be judged.

### If a liveness object is deleted anyway

Deletion is denied by bucket policy (see the cross-check below), and both paths that can meet a missing object — a node's own renewal, and a claimant judging a foreign owner — report it as a protocol violation rather than inferring anything from it. **Alert on that report**; it is the only signal, and in the dead-owner case the runs wait until someone acts.

A live node needs nothing: its next renewal finds the object gone, it reports, and it registers again above the counter.

For a node id that is genuinely dead, an operator restores recoverability by **registering a gravestone on its behalf** — the only safe repair, because it moves the id's epoch forward rather than back:

1. Establish that no process is running under that node id. This is the step that cannot be automated, and getting it wrong means a live node's runs are declared dead; it is bounded by the per-run fence, exactly as a fast clock is.
2. CAS-increment the epoch counter and take the new value `g`.
3. Create `nodes/<node_id>` at `epoch = g`, `fenced = true`, `expiry = 0`, with `If-None-Match`. A refused create means the id registered again in the meantime, and nothing more is needed.

Every manifest naming any earlier epoch of that id is then dead by the greater-epoch rule, and an id that later returns registers above `g`. No epoch below a later one is ever created, which is what made the tombstone path unsafe. A gravestone is a legitimate liveness object and is never collected.

## Queue rosters

A queue's roster entry carries its own heartbeat today, refreshed with one CAS per queue per tick. Reclaiming a slot by its owner's node liveness instead would remove that write too. It is a **separate phase with its own design and correctness review**, not part of this addendum: until then roster heartbeats continue unchanged in every release, and a node's idle write volume is one liveness object plus one roster per queue it holds slots in.

## Failure modes

| Failure | Detection | Recovery |
|---|---|---|
| Node dies | its liveness object expires | the first claimant fences it; every run under that epoch is claimable |
| Node restarts under the same id | registration replaces the object with a higher epoch | its previous runs are claimable by rule 3; a surviving process of the old incarnation is superseded |
| Node partitioned from storage, then returns | its renewal is refused | it drops every lease, cancels its runs, registers again |
| Claimant dies between fencing a node and claiming its runs | none needed | the fence is durable; any other claimant takes the runs |
| Two claimants fence the same node | one CAS fails | the loser re-reads, sees `fenced`, proceeds to claim; the manifest CAS decides each run |
| Renewal races a fence | one CAS fails | whichever lands decides: alive, or dead |
| Claimant's clock runs fast | — | it fences a live node, which loses all its runs and registers again |
| Owner lands a transition after being fenced, before noticing | — | valid: nobody had taken the run. A later claim reads the newer manifest |
| Two processes share a node id | the lower epoch's renewal finds a higher one | it is superseded and stops; it can never claim the newer one's runs |
| Two processes register one node id at once | one liveness write is refused | it re-reads and takes a higher epoch; the other is superseded |
| Epoch counter deleted or reset | registration reads a `last` below the node's own epoch | it takes the greater and the CAS moves the counter forward |
| Liveness object deleted, node alive | its renewal finds it missing | it reports the violation, registers again above the counter |
| Liveness object deleted, node dead | a claimant finds it missing | reported; the runs stay until the node id registers again or an operator intervenes |
| Start, claim or cancellation claim completes after its node detected fencing | the captured epoch is no longer current, checked while installing the lease | no lease installed, nothing dispatched, no reservation disturbed; the manifest names a dead epoch and any node takes the run |
| The same, before the node has noticed | — | it commits as a healthy node would; the manifest CAS orders it against the takeover either way |
| A stale completion races a successor's reservation for the same run | the reservation's identity | the completion leaves it alone and reports a lost claim |
| N−1 process shares a fixed node id with an N+1 process | — | unsupported: the legacy self-claim arm takes the live run; `lease_epoch` keeps the state sound, but the run is re-executed |
| Upgraded node meets a run held in the legacy format | `lease_expiry` is not `leaseUnderEpoch` | legacy rule; liveness is not consulted |

## Cross-check against the parent RFCs

- **Run Leasing (base).** Claiming, heartbeat and lease expiry are replaced as described. Fencing by `lease_epoch`, and every manifest mutation being conditional, are kept.
- **"A zombie sharing a NodeID is still fenced by the lease epoch" (base).** Kept, and no longer the only protection: a run is now also unclaimable by a process on the strength of its node id alone.
- **Deployment guardrail (base).** The bucket policy that denies unconditional `PutObject` on `runs/` is extended: deny unconditional `PutObject` on `nodes/` and `nodes-epoch`, and deny `DeleteObject` on both. The first protects fence-first; the second protects epoch order.
- **Network partition (base failure table).** "Lease CAS fails for the partitioned node" becomes "its renewal is refused"; the outcome is the same.
- **Delayed start and run-after (base).** Both say the owner keeps heartbeating the lease while it waits. Under epoch-only ownership the node's renewal covers a waiting run, with no write of its own.
- **Resumability (base).** Resume still reads only the manifest. Liveness is read on the claim path, never on resume or on a transition.
- **Sequencer (base).** `(run_version, lease_epoch)` is unchanged and still monotonic per run.
- **`owner_node` is an identity, never an address (distributed execution).** Unchanged. Fencing is a write to an object, not a call to the node; there is still no worker-to-worker RPC.
- **Publish after the durable write (distributed execution).** Shutdown's `pending` follows a *confirmed* fence.
- **Cancel settles only a run that never started.** Kept: `cancelPending` is restricted to `PENDING` under the new claim rules.
- **Signals.** A sender still never writes the manifest, and the owner's sweep still rides the tick.

## Cross-check against the implementation

The invariants above land on these call sites. Nothing here is a change yet; it is the list the implementation is measured against.

**Lease installation.** `claimIf` (`objstore_lease.go`) calls `trackLease` unconditionally once its CAS returns, and `createRunManifest` and `adoptRunManifest` (`objstore_store.go`) do the same after the manifest PUT. All three are completions in the sense of *Operations are scoped to an epoch* and all three need the captured-epoch check and the own-reservation check, in one critical section with the installation.

**Reservations.** `reserveClaim` keys the lease table by run version alone and records only `leaseClaiming`, so a reservation carries no identity: nothing distinguishes this operation's reservation from a successor's, which is what lets a stale `trackLease` overwrite one. It needs the operation's identity and its captured registration epoch.

**Concurrent epoch invalidation.** `leaseMu` guards `leases` today. The node's current registration epoch has to come under the same mutex, so that "invalidate and drop every lease" and "install if the captured epoch is current" cannot interleave. `ownedEpoch`, `trackLease`, `dropLease` and `snapshotOwned` are already its only readers and writers.

**Adoption.** `adoptRunManifest` admits a manifest on `existing.GetOwnerNode() != s.node` alone. Under epoch-only ownership that test must also require the manifest's `owner_epoch` to equal the node's current registration epoch, or a restart under a fixed node id adopts a previous incarnation's lease — rule 4's narrowing, in the start path.

**Dispatch.** `claimPass` (`coordinate.go`) claims a batch and then calls `f.resumeOne` per run, and the run's registration in `m.running` happens inside `runFn` (`fsm.go`). The dispatch-time re-check belongs between them, atomic with that registration, which is also where the local guard of *One execution per run per process* is decided.

**Cancellation.** `cancelPending` → `claimPending` → `claimIf` (`objstore_cancel.go`, `objstore_lease.go`) is the same completion path and inherits the same requirement. `cancelOwnedRun`'s `PENDING` check and `appendFinish`'s `errRunStarted` refusal stay as they are.

**The legacy claim predicate.** `claimable` (`objstore_lease.go`) is the rule the rollout's compatibility argument rests on. Its `m.GetOwnerNode() == s.node` arm returns true without consulting `lease_expiry`; that arm is what rule 4 narrows, and what makes a shared node id across N−1 and N+1 unsupported.

**Lost detection.** `cancelUnleased` (`coordinate.go`) already stops a locally running run whose lease is gone, which is the reaction to invalidation; it needs no new rule, only for invalidation to drop the leases it reads.

**Leader-routed writes.** `consistentRead` (`objstore.go`) is applied to `GetObject` and to the list paginator. Every conditional write has to carry it too — `putConditional`, and so `putIfAbsent` and `putIfMatch` — or the exclusivity the whole design rests on does not hold across regions. That is a change to the existing backend, ahead of and independent of this addendum.

## Assumptions and trade-offs that remain

1. **The storage prerequisite holds only with the header on conditional writes**, as measured above, and is to be re-measured per bucket type. Until the backend sets it, a deployment spanning regions does not have the property, whatever this addendum does.
2. **A node is declared dead on another node's clock, and it dies whole.** A claimant with a fast clock fences a live node, which loses every run it owns at once and re-registers. Each run is re-executed by its new owner from its last recorded transition; run state is not corrupted. Clock skew is accepted, not mitigated. Lease-timeout tuning is out of scope.
3. **External side effects can overlap during a takeover**, as in the base RFC. A fenced or superseded node keeps executing transitions until its next renewal is refused — up to one heartbeat period, and for as long as it cannot reach storage at all. The fence protects fsm state only; systems that need protection use the sequencer.
4. **No self-fencing by clock.** A node that cannot reach storage does not stop its runs when its own clock says its liveness has expired. Deferred.
5. **A restart under a fixed node id waits for its own legacy leases.** Today a restarting node re-claims runs naming its id at once; now a legacy-held run is claimable only on expiry, whoever asks. Throughout release N every run is legacy-held, so a fixed-id restart recovers its previous runs up to `LeaseTimeout` later than today. Under N+1 they are recovered at once through rule 3.
6. **Out-of-protocol deletion of a dead node's liveness object strands its runs**, accepted: nothing recovers them automatically, by design, since the alternative was shown to break epoch order. The controls are bucket policy denying the delete, an alert on the reported violation, and the gravestone procedure above.
7. **Liveness objects accumulate**, one per node id ever registered.
8. **The benefit is deferred one release**, and queue-roster heartbeats remain until their own phase.
9. **Version ordering and the rollback preflight are operator-enforced**, with no run-time detection. Accepted for the initial rollout.
10. **Duplicate execution across nodes remains at-least-once**, as in the base RFC. What *Operations are scoped to an epoch* rules out is duplicate execution of one run inside one process, where no fence can tell the two apart.

## Regression tests

Each scenario is a test with a negative control: the rule it pins is reverted, the test is shown to fail, and the rule is restored.

**Epoch order and missing liveness**

- A node id registers three times; a manifest under each earlier epoch is claimable, and none is read as stale or as held. *Control: write a tombstone at a manifest's epoch after deleting the object.*
- A run held under an epoch whose liveness object is missing is not claimed, and the violation is reported. *Control: treat missing as dead.*
- With the counter deleted and the liveness object present, and again with the liveness object deleted and the counter present, the next registration takes an epoch greater than any the node id held. *Controls: take the epoch from the counter alone; from the liveness object alone.*
- The same with the clock set back an hour. *Control: derive the epoch from the clock.*
- The archive loop deletes nothing under `nodes/`.

**Self-claim**

- Two processes share a node id; the newer holds a run. The older runs a claim pass before its next renewal and does not claim it. *Control: claim any run naming the claimant's node id.*
- A legacy-held run naming the claimant's node id, with an unexpired lease, is not claimed; with the lease expired, it is. *Control: as above.*
- A run under the claimant's own current epoch with no local slot and no registration is claimed; with a registration still standing, it is not.
- After a restart under a fixed id, the previous incarnation's runs are claimed through the greater-epoch rule, by the restarted node or by a peer.
- A start's manifest is written while a claim pass runs: the run is dispatched once. *Control: reserve the slot after the manifest write.*

**Graceful shutdown**

- A renewal is in flight when shutdown begins: the self-fence is not attempted until it has returned, and the object ends fenced. *Control: fence without waiting.*
- A renewal lands and its answer is lost: the self-fence is refused, the node re-reads its own epoch unfenced, retries, and the object ends fenced. *Control: treat any refusal as done.*
- `pending` is published after a confirmed fence, after a confirmed supersession, and not at all when the fence cannot be confirmed. *Control: publish unconditionally.*
- A start or claim in flight at shutdown has returned before the fence is written.

**Operations crossing a fence** (each driven by injecting the fence at a fixed point in the operation, not by timing)

- A claim's CAS is in flight; the node is fenced, detects it, and registers again; the claim returns. No lease is installed, nothing is dispatched, and the manifest it wrote names the dead epoch. *Control: install the lease without checking the captured epoch.*
- The same, with the successor having already reserved the run: the stale completion leaves the reservation alone, and the successor's own claim and dispatch proceed exactly once. *Control: let the completion overwrite any reservation for its version.*
- The full counterexample end to end: one run, one process, a fence between reservation and completion, a successor claim, and an assertion that exactly one goroutine ever executes the run. *Control: drop the dispatch-time re-check.*
- A start whose manifest PUT is in flight across the fence installs no lease and does not execute; the run is recovered by a claim. *Control: `createRunManifest` tracks the lease unconditionally.*
- A cancellation claim in flight across the fence installs no lease and settles nothing. *Control: as above, on `claimPending`.*
- A completion that began **before** the fence landed and returns **before** the node notices still installs its lease and executes — the accepted overlap — and its first append after detection is refused.
- Invalidation and installation are serialized: with the two driven concurrently under the race detector, the lease table never ends with an entry at an invalidated epoch, in either order.
- A restart under a fixed node id does not adopt a previous incarnation's lease through the start path. *Control: `adoptRunManifest` admits on `owner_node` alone.*

**Mixed versions**

- A legacy-held run with an unexpired lease, whose owner has no liveness object, is left alone. *Control: consult liveness regardless of rule.*
- A manifest with a non-zero `owner_epoch` and a real `lease_expiry` is judged legacy. *Control: decide by `owner_epoch` alone.*
- A run judged dead-under-epoch at the scan is taken in the legacy format before the claimant's CAS lands; the retry gives up. And the mirror. *Control: carry the scan's verdict into the retry.*
- An N node recovers a dead N+1 node's run fence-first and then holds it in the legacy format, heartbeating; an N+1 node leaves it alone while that heartbeat is fresh.
- An N−1 claim rule, run against a manifest held under an epoch by a dead node, never claims it.
- A released run has no owner, no epoch and no lease expiry.
- **The legacy self-claim arm, exactly as it behaves:** a run held under an epoch by a live N+1 node, with an N−1 claim predicate asked about it under *the same* node id, is claimed — `leaseUnderEpoch` notwithstanding — and under a *different* node id is not. The test asserts both halves and stands as the executable record of the unsupported combination. *Control: none; it pins current behaviour, and the assertion that the sentinel alone protects a live run is what it refutes.*
- Following that claim, the N+1 node's next append is refused and its run stops with `ErrLeaseLost`, so the steal costs an execution and not the run's state.
- Rollback preflight: with N+1 nodes quiesced, N nodes take over every run held under an epoch and the count of non-terminal manifests at `leaseUnderEpoch` reaches zero; with one FSM unregistered on every N node, its run is still counted. *Control: report the count without requiring the quiesce.*

**Read consistency**

- Every liveness and counter read, including one answered not-found, is sent as a consistent read. *Control: drop the consistent-read option.*
- Every conditional write — manifest, lock, roster, liveness, counter — carries the consistency header. *Control: drop it from `putConditional` and watch the request-level assertion fail.* The cross-region behaviour itself is not reproducible against the in-process fake and belongs to the deployment check above.
- A liveness object at an epoch below the manifest's authorizes nothing. *Control: treat any differing epoch as dead.*
- An expired copy of an object that has since been renewed leads to a refused fence and no takeover.

**Registration and supersession**

- Two processes register one node id concurrently, with a refusal injected on the liveness write: they hold different epochs, and the lower is superseded at its first renewal without registering a third.
- Two nodes registering at once, with a conflict injected on the counter, hold different epochs.
- A registration that dies after the counter write leaves the next one unaffected.
- A superseded process stops and does not register again. *Control: register again on any refusal.*

**One execution per run per process**

- A node is fenced while a canceled run is held inside its finalizer; it registers again and runs a claim pass. The run is not dispatched until the goroutine returns, and is dispatched after. *Control: remove the registration at cancel rather than at return.*
- The unwinding goroutine's late append is refused, and does not pass under a lease the node has since re-taken. *Control: allow the claim while the registration stands.*
- An exiting goroutine does not remove a successor's registration.
- A claim whose manifest write lands after its node was fenced leaves a run any peer takes at once, and the fenced node's first append on it is refused.

**Renewal against fencing**

- A renewal and a fence are interleaved in both orders at the conditional write: exactly one lands and both sides agree on the outcome. *Control: renew unconditionally.*
- A fenced node's renewal never clears `fenced`.

**Cancel and reclaim**

- A cancel and a claim race for a never-started run whose owner is dead: exactly one wins the manifest.
- A `RUNNING` run whose owner was fenced is not settled by a cancel; the node that takes it over applies the cancel through its context and its finalizers run. *Control: let `cancelPending` claim any claimable run.*
- A cancel sentinel written while a run's owner is dead is applied by the new owner's first sweep.

## Implementation plan

The storage prerequisite is measured, and the gap it exposed — conditional writes that are not
leader-routed, so two regions each decide one compare-and-swap against their own view — is fixed
in its own change. **That change is a hard dependency of everything below**: every claim, fence,
registration and renewal here is a conditional write, and until it lands none of them is exclusive
across regions, however correct the protocol is.

1. **Release N.** The epoch counter, `NodeLiveness`, registration and renewal; the registration epoch under `leaseMu` with the lease table, epoch capture at every start, claim and cancellation claim, identified reservations, the checked installation and the dispatch-time re-check; `owner_epoch` recorded; both formats read, with the claim rules, fence-first takeover and the running-registration guard; legacy format written, per-run heartbeats kept; shutdown quiesces and fences, and still releases leases as today.
2. **Release N+1.** Epoch-only ownership written; per-run heartbeats removed. Deployed only once every worker runs N.
3. **Later, each with its own review:** queue rosters by node liveness; liveness garbage collection; removal of the legacy rule.

The epoch-scoping work in step 1 stands on its own: the counterexample it closes — two goroutines of one process executing one run after a fence — needs only a node identity that is reused, and the identified reservation plus the dispatch-time re-check are worth having whether or not the rest lands.
