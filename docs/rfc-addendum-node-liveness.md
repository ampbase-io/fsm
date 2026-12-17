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

## The liveness object

```
fsm/nodes/<node_id>
```

```protobuf
message NodeLiveness {
  int64 epoch = 1;    // this incarnation of the node; never reused for a node id
  int64 expiry = 2;   // Unix milliseconds; renewed every heartbeat period
  bool  fenced = 3;   // declared dead, by a claimant or by the node's own shutdown
}
```

**Registration.** Before a node accepts a start or claims a run, it writes its liveness object: created with `If-None-Match` if absent, CAS-replaced if a previous incarnation left one. The new epoch is `max(previous epoch + 1, now in Unix milliseconds)`, `fenced` is false, `expiry` is `now + LeaseTimeout`. Taking the larger of the two keeps an epoch from repeating even after the previous object was garbage-collected. A node that cannot register does not start.

**Renewal.** Every `HeartbeatPeriod` the node CAS-writes a fresh `expiry`. The mutation refuses if the object is fenced or carries another epoch, and a renewal that is refused, or finds the object gone, means the node has been declared dead (see *Lost detection*). A storage error leaves the node as it is and the next tick retries, as a failed heartbeat does today.

**Expiry** is compared against the reader's clock, as `lease_expiry` is today: a liveness heuristic only. Correctness rests on the conditional writes.

## The manifest

```protobuf
int64 owner_epoch = 32;  // the owner_node epoch the run was claimed under
```

`owner_node` and `lease_epoch` keep their meaning. `lease_epoch` still increments on every claim and is still the fencing token handlers see (`FencingToken`), so it stays monotonic per run across owners. `lease_expiry` is no longer maintained for a run claimed under an epoch (see *Rollout* for what it holds instead).

**The fence.** A manifest mutation by an owner proceeds only if the manifest still records `owner_node`, `owner_epoch` and `lease_epoch` as the owner claimed them. The liveness object is never read on this path: a transition costs what it costs today, minus the heartbeat contention.

## Claiming and takeover

A non-terminal run is **claimable** when any of these holds:

1. it is unowned (`owner_node` empty);
2. `owner_node` is the claimant itself and the claimant does not hold the run — a previous incarnation's, or one it released without the write landing;
3. its owner's liveness object is missing, is fenced, or carries an epoch other than the manifest's `owner_epoch`.

An owner whose liveness object has merely **expired** is not yet dead. A claimant that finds one first **fences** it: a CAS on the liveness object, conditioned on the ETag just read, setting `fenced`. Then:

- the CAS succeeds — the node is dead at that epoch, durably and for every claimant; its runs are claimable under rule 3;
- the CAS fails — the object changed. Re-read: a renewed object means the node is alive and its runs are left alone; a fenced one means another claimant got there first, and rule 3 applies.

Taking a run is then the manifest CAS it is today: `owner_node` and `owner_epoch` become the claimant's, `lease_epoch` increments. Claimability is re-checked inside the CAS against the manifest as read, so two claimants cannot both win.

Fencing the node before taking any of its runs is what makes the takeover visible to a node that is in fact alive. It is not what protects run state — the manifest CAS does that — and a fenced owner that has not yet noticed can still land a transition on a run nobody has taken, which is correct: the claimant's CAS then reads that newer manifest.

**Takeover still has no grace period**, and for the same reason: the fence stops a stale owner's writes, so a delay would only slow recovery.

**Graceful shutdown** fences the node's own liveness object: one write, where today it releases each run's lease in turn. Every run it owned is claimable at once.

**Releasing one run** (a failed resume, a start whose `RUNNING` write failed) is unchanged: a fenced manifest CAS clearing `owner_node`.

### Cost on the claim path

Deciding rule 3 needs the owner's liveness object. A claim pass reads it once per distinct foreign owner among the runs it scanned — a handful of GETs per pass, against the two GETs per lock the scan already costs. The claim loop's read volume is otherwise untouched.

## Lost detection

Under per-run leases a node learned it had lost a run when that run's heartbeat CAS failed. With one lease per node there are three ways to lose a run, and each is detected where it happens:

| How the run was lost | Detected by | Reaction |
|---|---|---|
| The node was fenced | its next renewal is refused, within one heartbeat period | every lease is dropped, and the sweep that cancels executing runs without a lease (`cancelUnleased`) stops them all with `ErrLeaseLost`. The node then registers again under a new epoch and claims as any node does |
| The node released the run itself | it is the one doing it | the lease is dropped at the release, as today |
| The fence tripped inside an append | that append | the lease is dropped and the append returns `ErrLeaseLost`, as today |

A run cannot be taken from a live, unfenced node: rules 1–3 admit no such claim. So a node that renews successfully still owns every run it believes it owns, which is the property the per-run heartbeat was buying.

A node's old runs stay recorded under its dead epoch, so after it registers again they are claimable by any node, itself included. That includes a run whose canceled goroutine has not yet unwound on this node, which today cannot be claimable (losing a lease meant another node held it). The claim pass therefore gains a guard: it skips a run this process still has registered as running, so no run is dispatched twice on one node.

The cost of a false positive changes shape, not size: a node too slow to renew within `LeaseTimeout` loses all its runs at once, where today it loses each run whose heartbeat lapsed — which, in one heartbeat pass, is also all of them.

## Distributed cancel

Unchanged. The heartbeat tick remains; only what it writes changes. On every tick, and on a cancel broadcast, the owner lists `cancel/` once and intersects it with the runs it holds — an in-memory set, as now — canceling an executing run through its context and settling an owned-but-idle one directly.

A cancel for a run whose owner is dead waits, as today, for the takeover: the sentinel is durable, and the new owner's first sweep finds it. A cancel for a run no node has started (`cancelPending`) claims it under the same rules as above, restricted to a `PENDING` manifest, so a cancel and an admission still cannot both win.

The signal sweep rides the same tick and is likewise unchanged.

## Queue rosters

A queue's roster entry carries its own heartbeat today, refreshed with one CAS per queue per tick, and a slot is reclaimed when that heartbeat goes stale. That is the same fact again. A roster entry will record `owner_node` and `owner_epoch`, and a slot is reclaimable when that owner is dead by rule 3. The per-tick roster write goes away, which is what makes a node's idle write volume one object per period regardless of what it owns.

This lands after the manifest change, as its own step.

## Rollout

Nodes running the previous release decide claimability from `lease_expiry` alone and do not know `owner_epoch`. Two rules let both generations share a bucket:

- A run claimed under an epoch is written with `lease_expiry` set far in the future, so a previous-release node never judges it expired. Such a run is recovered only by a node that understands node liveness — any upgraded node, or its own owner on restart.
- A run with `owner_epoch` zero was claimed by a previous-release node. An upgraded node judges it by `lease_expiry`, as before, and does not extend it. The first claim by an upgraded node moves it under an epoch.

The second rule is deleted one release later.

## Garbage collection

The archive loop deletes a liveness object that has been fenced or expired for longer than `ArchiveRetention`. A manifest naming a node with no liveness object is claimable (rule 3), and the epoch rule keeps a node id that returns after its object was collected from reusing an epoch.

## Failure modes

| Failure | Detection | Recovery |
|---|---|---|
| Node dies | its liveness object expires | the first claimant fences it; every run under that epoch is claimable |
| Node restarts under the same id | registration replaces the object with a higher epoch | its previous runs are claimable by rule 2 or 3; a surviving zombie of the old incarnation fails its renewal and every fence |
| Node partitioned from storage, then returns | its renewal is refused (fenced) or finds the object gone | it drops every lease, cancels its runs, registers again |
| Claimant dies between fencing a node and claiming its runs | none needed | the fence is durable; any other claimant takes the runs |
| Two claimants fence the same node | one CAS fails | the loser re-reads, sees `fenced`, proceeds to claim; the manifest CAS decides each run |
| Claimant's clock runs fast | — | it fences a live node, which loses its runs and registers again. The same clock steals runs one at a time today |
| Owner lands a transition after being fenced, before noticing | — | valid: nobody had taken the run. A later claim reads the newer manifest |

## What is deliberately not changed

- Every manifest mutation remains a conditional write checking the fence. Nothing here writes a manifest unconditionally.
- Resume reads only the manifest. The liveness object is read on the claim path, never on resume or on a transition.
- Lease timings. `LeaseTimeout` and `HeartbeatPeriod` now govern the liveness object and keep their defaults.

## Implementation plan

1. `NodeLiveness`, registration and renewal; `owner_epoch` on the manifest and in the fence; claimability by rules 1–3 with the fence-first takeover; the rollout rules; shutdown by self-fence. Per-run heartbeats are removed in the same change — keeping both would leave the contention this removes.
2. Roster entries reclaimed by node liveness; the roster heartbeat removed.
3. Liveness-object garbage collection in the archive loop.

Each crash window above gets a test with a negative control: a claimant dying between the fence and the claim, a fenced node's in-flight append, a renewal racing a fence, a restart under the same id with a zombie still running, a fenced node re-claiming a run it is still unwinding, and a previous-release node scanning a run held under an epoch.

## Open questions

1. **Reading liveness per claim pass, or caching it.** A claimant could skip the read for an owner it saw alive until that owner's `expiry` passes by its own clock, at the price of a graceful shutdown taking up to `LeaseTimeout` to be noticed without a bus. This draft reads once per pass.
2. **Self-fencing by clock.** A node that cannot reach storage keeps executing until it can and is told it was fenced, as today. It could instead stop its runs once its own clock says its liveness has expired. That trades side effects that overlap with a new owner's for runs abandoned during a storage blip nobody else noticed.
