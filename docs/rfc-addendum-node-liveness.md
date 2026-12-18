# [RFC Addendum] Node Liveness: One Lease per Node, Not per Run

|           |                                              |
|-----------|----------------------------------------------|
|**Created**|2026-12-17                                    |
|**Status** |Draft — for review before implementation      |
|**Parent** |[Object Storage Backend](rfc-object-storage-backend.md), [Distributed Execution](rfc-object-storage-addendum-distributed-execution.md)|
|**Target** |ampbase-io/fsm v2                             |

## Overview

The base RFC leases each run separately: the owner CAS-extends `lease_expiry` on every manifest it owns, every heartbeat period. A node's write volume is therefore proportional to the runs it owns whether or not any of them is doing anything, nearly every write the backend issues is one of these, and the only regular contender for a run's manifest is that run's own heartbeat.

What the heartbeats establish is a single fact — *this node is alive* — restated once per run. This addendum states it once per node. Each node renews one **liveness object**; a run's manifest records which node claimed it and under which of that node's **epochs**; a run is claimable when the node that claimed it is dead. Restate leases per partition leader rather than per invocation for the same reason.

- Heartbeat writes fall from O(runs owned) to one per node per period.
- A transition's manifest CAS no longer races a heartbeat. While a run is owned, only its owner writes its manifest.
- Fencing is unchanged in kind: every manifest mutation is a conditional write whose mutation checks the fence. The fence gains the node epoch.

This revises the base RFC's **Run Leasing** section (claiming, heartbeat, lease expiry). Fencing, the no-grace-period trade-off, and the deployment guardrail stand as written.

Two things hold throughout and are what the rest is built on:

- **The manifest CAS is the only authority over a run.** Nothing below lets a node act on a run without winning that CAS under the fence.
- **Fence first.** A node is declared dead on its liveness object before any run is taken from it.

## Objects

```
fsm/nodes/<node_id>      one liveness object per node id
fsm/nodes-epoch          the cluster's epoch counter
```

```protobuf
message NodeLiveness {
  int64 epoch = 1;    // this incarnation's epoch, drawn from the cluster counter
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

`owner_node` and `lease_epoch` keep their meaning. `lease_epoch` still increments on every claim and is still the fencing token handlers see (`FencingToken`), so it stays monotonic per run across owners.

## Epochs

An epoch names one incarnation of one node. Everything that follows depends on two properties: **an epoch is never issued twice**, and **a later incarnation's epoch is greater than an earlier one's**.

The first draft took `max(previous epoch + 1, now in milliseconds)` from the node's own liveness object. That breaks when the object has been garbage-collected and the clock has since stepped back: the returning node reads no previous epoch, takes a timestamp below one it used before, and a manifest still naming the old epoch can then read as held by the new incarnation. Neither a clock nor a collectable object can carry uniqueness.

Epochs are therefore drawn from **one durable counter**, `nodes-epoch`: registration CAS-increments `last` and takes the new value. It involves no clock, it does not depend on any liveness object surviving, and it is unique across node ids as well as within one. The counter is contended only when nodes start, under the bounded CAS retry every other conditional write uses. A node that dies between the increment and its liveness write wastes an epoch, which is harmless.

Random incarnation ids were the alternative. They are unique without a shared object, but they carry no order, and order is used twice below: to tell a stale read from a dead node (*Read consistency*), and to tell a node that was fenced from one that was superseded (*One process per node id*).

The counter is never garbage-collected. Deleting it by hand voids the guarantee; registration therefore also refuses an epoch not greater than the one in its own previous liveness object, if one exists, which catches a counter reset for any node id that is still on record.

## Registration and renewal

**Registration.** Before a node accepts a start or claims a run it draws an epoch and writes its liveness object at that epoch, unfenced, `expiry = now + LeaseTimeout`: created with `If-None-Match` if absent, replaced under `If-Match` if a previous incarnation left one. A node that cannot register does not start. No manifest ever names an epoch whose liveness object was not written first.

**Renewal.** Every `HeartbeatPeriod` the node writes a fresh `expiry` under `If-Match` on the ETag of its own last write or read. A storage error leaves the node as it is and the next tick retries, as a failed heartbeat does today. A precondition failure means someone else wrote the object; the node re-reads it and acts on what it finds:

| The object now is | Meaning | The node |
|---|---|---|
| its own epoch, unfenced | a write of its own it did not see answered | renews against the new ETag |
| its own epoch, fenced | declared dead by a claimant | is dead at this epoch (see *Lost detection*) and registers again |
| a higher epoch | another process registered under this node id | is superseded: stops, and does not register again |
| missing | collected, which only happens to a fenced object | is dead at this epoch and registers again |

A node never renews once it knows it is fenced, and a renewal never clears `fenced`: within one epoch the flag only ever goes from false to true.

**Expiry** is compared against the reader's clock, as `lease_expiry` is today. It is a reason to *attempt* a fence, never a verdict by itself.

### Renewal against fencing

A renewal and a fence of the same object are both conditional writes on the same ETag, so exactly one lands:

- the renewal lands — the fence fails, the claimant re-reads an unexpired object, and the node is alive;
- the fence lands — the renewal fails, the node re-reads a fenced object, and it is dead, even if it was only slow. That is the price of judging by a clock, and it costs the node its runs, not their state.

A fence write changes `fenced` and nothing else. It never moves the epoch and never writes over an epoch other than the one it read.

## Which rule governs a run

Nodes of the previous release lease runs by `lease_expiry`, write no liveness object, and neither read nor clear `owner_epoch` — but they do preserve it, as an unknown field, when they rewrite a manifest. So a manifest can carry a non-zero `owner_epoch` left by an earlier owner while being held by a previous-release node. `owner_epoch` alone therefore does not say which rule a run is under. The pair does:

- A run is **held under an epoch** when `owner_epoch` is non-zero **and** `lease_expiry` is the reserved value `leaseUnderEpoch` (the maximum `int64`). Only a node that implements this addendum writes that value, and every claim and heartbeat by a previous-release node overwrites it with a real time.
- Any other owned run is **legacy-held**, and is governed by the base RFC unchanged: claimable when `lease_expiry` has passed, and not before. This includes every run with `owner_epoch == 0`.

**Node liveness is never consulted for a legacy-held run.** Its owner has no liveness object, so a missing object says nothing about it, and treating that absence as death would let an upgraded node take a live run the moment it saw it.

Three rules keep the two from bleeding into each other:

1. **Releasing a run clears both.** A release sets `owner_node` empty, `owner_epoch` to zero and `lease_expiry` to zero, so an unowned run carries no epoch for a previous-release claimant to inherit.
2. **The rule is chosen from the manifest each CAS attempt reads**, never carried over from the scan or from an earlier attempt. A claim CAS that is retried re-reads the manifest; if the run it now reads is held differently than the one the claimant judged — another owner, another epoch, or the other rule — the attempt gives up as a lost claim and the next pass judges it afresh. A liveness verdict about `(node, epoch)` authorizes a claim only on a manifest that still names exactly that pair under an epoch.
3. **An upgraded node never extends a legacy lease and never holds a run as legacy.** Every claim it wins is written under its epoch with `leaseUnderEpoch`.

## Claiming and takeover

A non-terminal run is **claimable** when one of these holds for the manifest as read in the CAS attempt:

1. it is unowned;
2. it is legacy-held and its `lease_expiry` has passed;
3. `owner_node` is the claimant itself and the claimant neither holds the run nor has a goroutine still executing it (see *One execution per run per process*);
4. it is held under an epoch and that `(owner_node, owner_epoch)` is **dead**.

`(node, e)` is dead when the node's liveness object, read consistently, is in one of two states:

- **fenced at `e`**, or
- **at an epoch greater than `e`** — the node registered again, so the incarnation that held the run is gone.

Two other states are not verdicts. They are reasons to try a conditional write, and only that write's success makes the node dead:

- **Unfenced at `e` and expired.** The claimant fences it: `If-Match` on the ETag just read, setting `fenced`. If the write fails the object changed, and the claimant re-reads and judges again: renewed means alive.
- **Missing.** The claimant writes a tombstone — `epoch = e`, `fenced`, created with `If-None-Match`. If the create is refused an object exists after all, and the claimant re-reads and judges again.

A liveness object **at an epoch below `e`** cannot be the current one, since a manifest never names an epoch before its liveness object is written. It is a stale read, and it authorizes nothing.

Taking a run is then the manifest CAS it is today: `owner_node` and `owner_epoch` become the claimant's, `lease_expiry` becomes `leaseUnderEpoch`, `lease_epoch` increments.

Fencing the node before taking any of its runs is what makes a takeover visible to a node that is in fact alive. It is not what protects run state — the manifest CAS does that — and a fenced owner that has not yet noticed can still land a transition on a run nobody has taken, which is correct: the claimant's CAS then reads that newer manifest.

**Takeover still has no grace period**, and for the same reason as in the base RFC: the fence stops a stale owner's writes, so a delay would only slow recovery.

**Releasing one run** (a failed resume, a start whose `RUNNING` write failed) is a fenced manifest CAS, as today, clearing the three fields named above.

### Read consistency

Every read of a liveness object, and of the epoch counter, is a strongly consistent read — the same leader-routed read the base RFC requires before a manifest CAS — **including a read that answers not-found**.

The manifest CAS cannot stand in for this. A manifest CAS proves the *manifest* has not changed since the claimant read it; it proves nothing about the liveness object the claimant consulted on the way. A stale read of a manifest is caught, because the write is conditioned on that manifest's ETag. A stale read of liveness is not: the owner of an idle run, or of one in a long transition, does not write its manifest, so a claimant holding a wrong verdict wins the CAS, takes a run from a live node, and — having written no fence — leaves that node renewing happily and executing the same run.

So the design does not rest on consistent reads alone. Each way a node can be judged dead is either confirmed by a conditional write on the liveness object, or cannot be made true by staleness:

| Observation | Why a stale read cannot cause a wrong takeover |
|---|---|
| expired | not acted on until the fence CAS lands, and a stale ETag fails it |
| missing | not acted on until the tombstone create lands, and it is refused if any object exists |
| fenced at `e` | `fenced` is never cleared at an epoch, so an old copy showing it is still right |
| epoch greater than `e` | epochs only grow, so an old copy showing a greater one is still right |
| epoch below `e` | recognised as stale and ignored |

The consistent read is required regardless: it is what keeps a claimant from fencing on an out-of-date `expiry`, and from skipping a node that has in fact been fenced.

## Lost detection

Under per-run leases a node learned it had lost a run when that run's heartbeat CAS failed. With one lease per node there are three ways to lose a run, and each is detected where it happens:

| How the run was lost | Detected by | Reaction |
|---|---|---|
| The node was fenced | its next renewal is refused, within one heartbeat period | every lease is dropped, and the sweep that cancels executing runs without a lease (`cancelUnleased`) stops them all with `ErrLeaseLost`. The node then registers again under a new epoch and claims as any node does |
| The node released the run itself | it is the one doing it | the lease is dropped at the release, as today |
| The fence tripped inside an append | that append | the lease is dropped and the append returns `ErrLeaseLost`, as today |

A run cannot be taken from a live, unfenced node: the claim rules admit no such claim. So a node that renews successfully still owns every run it believes it owns, which is the property the per-run heartbeat was buying.

The cost of a false positive changes shape, not size: a node too slow to renew within `LeaseTimeout` loses all its runs at once, where today it loses each run whose heartbeat lapsed — which, in one heartbeat pass, is also all of them.

### One execution per run per process

A fenced node drops its leases, registers again, and its old runs — still recorded under its dead epoch — are claimable, by it as much as by anyone. Their goroutines may not have exited: a canceled run still runs its finalizers and attempts its CANCEL and FINISH appends. Today this cannot arise, because losing a lease means another node holds the run.

It matters more than a doubled dispatch. An append finds its epoch by looking the run up in the node's lease table at the time of the append, not from anything the goroutine captured when it started. If the node re-claimed the run while the old goroutine was still unwinding, that goroutine's late append would find the *new* lease and pass the fence as the new incarnation.

Required:

- A run's local registration as running lasts **until its execution goroutine has fully returned** — after its transitions, its cancellation cleanup and finalizers, and its last append — and removing it is the last thing the goroutine does.
- Removal takes out only the goroutine's own registration, never a successor's.
- A run is claimable by this process only when it has **neither** a lease slot **nor** a running registration, decided atomically with reserving the claim.

Other nodes are not held back by any of this; they may claim the run at once, and the manifest fence handles the unwinding goroutine as it handles any stale owner.

## One process per node id

The base RFC asks that a node id be unique per process and notes that a zombie sharing one is still fenced by the lease epoch. Here the liveness object would otherwise become a prize two processes take from each other every heartbeat.

Registration is a CAS, so two processes registering one id at once get different epochs and one write order. The process holding the lower epoch finds a higher one at its next renewal and is **superseded**: it drops every lease, stops its runs, stops claiming, and reports an error. It does not register again — that is the difference from being fenced, and it is why epochs need an order. A restart under a fixed node id is the ordinary case of this: the old process, if any of it is still running, stands down.

## Graceful shutdown

Shutdown fences the node's own liveness object: one write, where today it releases each run's lease in turn.

1. The node stops claiming and stops accepting starts.
2. Its runs are stopped and given the shutdown timeout to return, as today.
3. It drops every lease, so any append still in flight refuses locally.
4. It writes `fenced` under `If-Match` on its own ETag. A precondition failure means it was already fenced or superseded, and there is nothing left to do.
5. It publishes `fsm.run.pending`, after the write, so peers with a live bus claim at once.

A failed self-fence is not an error to act on: the object expires, a claimant fences it, and takeover is later by at most `LeaseTimeout`, as with a lease that failed to release today. The node writes nothing after step 4, so a self-fenced node cannot land a transition.

## Distributed cancel

Unchanged. The heartbeat tick remains; only what it writes changes. On every tick, and on a cancel broadcast, the owner lists `cancel/` once and intersects it with the runs it holds — an in-memory set, as now — canceling an executing run through its context and settling an owned-but-idle one directly.

A cancel for a run whose owner is dead waits, as today, for the takeover: the sentinel is durable, and the new owner's first sweep finds it. A cancel for a run no node has started (`cancelPending`) claims it under the same rules as above, restricted to a `PENDING` manifest, so a cancel and an admission still cannot both win, and a run that has started is never settled past its finalizers because its owner happened to be fenced.

The signal sweep rides the same tick and is likewise unchanged.

## Queue rosters

A queue's roster entry carries its own heartbeat today, refreshed with one CAS per queue per tick, and a slot is reclaimed when that heartbeat goes stale. That is the same fact again. A roster entry will record `owner_node` and `owner_epoch`, and a slot is reclaimable when that owner is dead by the rules above. The per-tick roster write goes away, which is what makes a node's idle write volume one object per period regardless of what it owns.

The same two-rule split applies: an entry with no epoch is judged by its heartbeat, and an entry under an epoch carries a heartbeat no previous-release node will find stale. This lands after the manifest change, as its own step.

## Rollout

Both generations share a bucket through the rules in *Which rule governs a run*:

- A run held under an epoch carries `leaseUnderEpoch`, so a previous-release node never judges it expired. It is recovered only by a node that implements this addendum — any upgraded node, or its own owner on restart.
- A legacy-held run is judged by `lease_expiry` by every node. The first claim by an upgraded node moves it under an epoch.
- A previous-release node that claims a run — an unowned one, or its own after a downgrade under a fixed node id — writes a real `lease_expiry`, which makes the run legacy-held whatever `owner_epoch` it left in place.

The legacy rule is deleted only when no previous-release node can still be running against the bucket.

## Garbage collection

The archive loop deletes a liveness object that is **fenced** and whose `expiry` is older than `ArchiveRetention`, with a conditional delete on the ETag it read. An object replaced in between — the node id registered again — is a different object and survives. An unfenced object is never collected, however old: collecting it would skip the fence.

A run still naming a collected epoch finds no object, and the tombstone path recovers it. The epoch counter is what keeps the node id from reusing that epoch when it returns.

## Failure modes

| Failure | Detection | Recovery |
|---|---|---|
| Node dies | its liveness object expires | the first claimant fences it; every run under that epoch is claimable |
| Node restarts under the same id | registration replaces the object with a higher epoch | its previous runs are claimable; a surviving process of the old incarnation is superseded and stands down |
| Node partitioned from storage, then returns | its renewal is refused (fenced) or finds the object gone | it drops every lease, cancels its runs, registers again |
| Claimant dies between fencing a node and claiming its runs | none needed | the fence is durable; any other claimant takes the runs |
| Two claimants fence the same node | one CAS fails | the loser re-reads, sees `fenced`, proceeds to claim; the manifest CAS decides each run |
| Renewal races a fence | one CAS fails | whichever lands decides: alive, or dead |
| Claimant's clock runs fast | — | it fences a live node, which loses its runs and registers again. The same clock steals runs one at a time today |
| Owner lands a transition after being fenced, before noticing | — | valid: nobody had taken the run. A later claim reads the newer manifest |
| Liveness object collected, node id returns after a clock step backwards | — | its epoch comes from the counter and is greater than any it held |
| Two processes share a node id | the lower epoch's renewal finds a higher one | it is superseded and stops |
| Upgraded node meets a run held by a previous-release node | `lease_expiry` is not `leaseUnderEpoch` | legacy rule; liveness is not consulted |

## Cross-check against the parent RFCs

- **Run Leasing (base).** Claiming, heartbeat and lease expiry are replaced as described. Fencing by `lease_epoch`, and every manifest mutation being conditional, are kept.
- **Deployment guardrail (base).** The bucket policy that denies unconditional `PutObject` on `runs/` should cover `nodes/` and `nodes-epoch` as well: an unconditional write to either bypasses the fence-first protocol or the epoch guarantee.
- **Network partition (base failure table).** "Lease CAS fails for the partitioned node" becomes "its renewal is refused"; the outcome is the same.
- **Delayed start and run-after (base).** Both say the owner keeps heartbeating the lease while it waits. The node's renewal now covers a waiting run, with no write of its own.
- **Resumability (base).** Resume still reads only the manifest. Liveness is read on the claim path, never on resume or on a transition.
- **Sequencer (base).** `(run_version, lease_epoch)` is unchanged and still monotonic per run.
- **`owner_node` is an identity, never an address (distributed execution).** Unchanged. Fencing is a write to an object, not a call to the node; there is still no worker-to-worker RPC.
- **Publish after the durable write (distributed execution).** Shutdown's `pending` follows the self-fence.
- **Cancel settles only a run that never started.** Kept: `cancelPending` is restricted to `PENDING` under the new claim rules.
- **Signals.** A sender still never writes the manifest, and the owner's sweep still rides the tick.

## Assumptions and trade-offs that remain

1. **Strong consistency is a property of the bucket.** Conditional writes and consistent reads must be linearizable across every region a node can run in. A bucket type that is strongly consistent only within a region is not sufficient for a cluster spanning regions. The base RFC rests on the same property; this addendum leans on it for one more object.
2. **A node is declared dead on another node's clock.** A fast clock fences a live node. The harm is bounded to that node's runs being taken over and re-executed from their last recorded transition; run state is never corrupted. Lease-timeout tuning is out of scope.
3. **Side effects can overlap during a takeover**, as in the base RFC. A fenced node that has not yet failed a renewal keeps executing for up to one heartbeat period, and for as long as it cannot reach storage at all.
4. **No self-fencing by clock.** A node that cannot reach storage does not stop its runs when its own clock says its liveness has expired. It could; that trades the overlap in (3) for runs abandoned during a storage blip nobody else noticed.
5. **A full rollback strands runs held under an epoch.** No previous-release node will ever judge `leaseUnderEpoch` expired, so if every node is rolled back, a run held under an epoch waits for an upgraded node, or for its own node id to return. The alternative is a two-release rollout — one release that keeps the per-run heartbeat alongside node liveness and requires both to lapse, then one that drops it — which is safe to roll back at the cost of one release at today's write volume.
6. **The epoch counter is a single object.** It is written only at registration, so its contention is a deployment's worth of nodes starting together; it must not be deleted.
7. **Liveness is read once per distinct foreign owner per claim pass.** A claimant could instead trust an owner it saw alive until that owner's `expiry` passes, at the price of a graceful shutdown taking up to `LeaseTimeout` to be noticed without a bus.

## Regression tests

Each scenario is a test with a negative control: the rule it pins is reverted, the test is shown to fail, and the rule is restored.

**Mixed versions**

- A legacy-held run with an unexpired lease, whose owner has no liveness object, is left alone by an upgraded claim pass. *Control: consult liveness regardless of rule.*
- A manifest with a non-zero `owner_epoch` left by an earlier owner and a real `lease_expiry` written by a previous-release claim is judged legacy. *Control: decide by `owner_epoch` alone.*
- A run judged dead-under-epoch at the scan is claimed by a previous-release node before the upgraded node's CAS lands; the retry reads a legacy-held run and gives up. And the mirror: a run judged legacy-expired is claimed under an epoch by a peer before the CAS lands. *Control: carry the scan's verdict into the retry.*
- A previous-release claim rule, run against a manifest held under an epoch by a dead node, never claims it; an upgraded node does.
- A released run has no owner, no epoch and no lease expiry.

**Read consistency**

- Every liveness and counter read, including one answered not-found, is sent as a consistent read. *Control: drop the consistent-read option from the liveness read.*
- A not-found answered for a liveness object that exists leads to a refused tombstone create and no takeover. *Control: treat missing as dead without the create.*
- A liveness object at an epoch below the manifest's is ignored. *Control: treat any differing epoch as dead.*
- An expired copy of a liveness object that has since been renewed leads to a refused fence and no takeover.

**Epoch uniqueness**

- A node id whose liveness object was collected registers again with its clock set back an hour: its epoch is greater than the collected one, and a manifest under the old epoch is claimable rather than read as held. *Control: derive the epoch from the clock and the node's own object.*
- Two nodes registering at once, with a CAS conflict injected on the counter, hold different epochs.
- A registration that dies after the counter increment leaves the next one unaffected.

**One execution per run per process**

- A node is fenced while a canceled run is held inside its finalizer; it registers again and runs a claim pass. The run is not dispatched until the goroutine returns, and is dispatched after. *Control: remove the registration at cancel rather than at return.*
- The unwinding goroutine's late append is refused, and does not pass under a lease the node has since re-taken. *Control: allow the claim while the registration stands.*
- An exiting goroutine does not remove a successor's registration.

**Renewal, fencing, shutdown, identity, collection**

- A renewal and a fence are interleaved in both orders at the conditional write: in each, exactly one lands and both sides agree on the outcome. *Control: renew unconditionally.*
- A fenced node's renewal never clears `fenced`.
- A process whose node id has been registered again stands down and does not register a third epoch. *Control: register again on any refusal.*
- After a graceful shutdown a peer claims the node's runs without waiting out `LeaseTimeout`; with the self-fence write failed, the peer claims after expiry and a fence.
- A liveness object replaced between the collector's read and its delete survives; an unfenced object is never collected. *Control: delete unconditionally.*

**Cancel and reclaim**

- A cancel and a claim race for a never-started run whose owner is dead: exactly one wins the manifest.
- A `RUNNING` run whose owner was fenced is not settled by a cancel; the node that takes it over applies the cancel through its context and its finalizers run. *Control: let `cancelPending` claim any claimable run.*
- A cancel sentinel written while a run's owner is dead is applied by the new owner's first sweep.

## What is deliberately not changed

- Every manifest mutation remains a conditional write checking the fence. Nothing here writes a manifest unconditionally.
- Resume reads only the manifest.
- Lease timings. `LeaseTimeout` and `HeartbeatPeriod` now govern the liveness object and keep their defaults.

## Implementation plan

Not started; this document is to be agreed first.

1. The epoch counter, `NodeLiveness`, registration and renewal; `owner_epoch` and `leaseUnderEpoch` on the manifest and in the fence; the claim rules with fence-first takeover and the tombstone; the two-rule split; the running-registration guard; shutdown by self-fence. Per-run heartbeats are removed in the same change — keeping both would leave the contention this removes — unless trade-off 5 is resolved in favour of a two-release rollout.
2. Roster entries reclaimed by node liveness; the roster heartbeat removed.
3. Liveness-object garbage collection in the archive loop.
