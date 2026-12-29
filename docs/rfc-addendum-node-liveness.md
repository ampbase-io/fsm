# [RFC Addendum] Node Liveness: One Lease per Node, Not per Run

|           |                                              |
|-----------|----------------------------------------------|
|**Created**|2026-12-17                                    |
|**Status** |Approved liveness architecture. Shared format changes below are proposed for revision 5.|
|**Parent** |[Object Storage Backend](rfc-object-storage-backend.md), [Distributed Execution](rfc-object-storage-addendum-distributed-execution.md)|
|**Target** |ampbase-io/fsm v2                             |

## Overview

The base RFC leases each run separately: the owner CAS-extends `lease_expiry` on every manifest it owns, every heartbeat period. A node's write volume is therefore proportional to the runs it owns whether or not any of them is doing anything, nearly every write the backend issues is one of these, and the only regular contender for a run's manifest is that run's own heartbeat.

What the heartbeats establish is a single fact — *this node is alive* — restated once per run. This addendum states it once per node. Each node renews one **liveness object**; a run's manifest records which node claimed it and under which of that node's **epochs**; a run is claimable when the node that claimed it is dead. Restate leases per partition leader rather than per invocation for the same reason.

- Heartbeat writes fall from O(runs owned) to one per node per period.
- A transition's manifest CAS no longer races a heartbeat. While a run is owned, only its owner writes its manifest.
- Fencing is unchanged in kind: every manifest mutation is a conditional write whose mutation checks the fence. The fence gains the node epoch.

This revises the base RFC's run leasing and deployment guardrails. The per-run fence and takeover without a grace period remain.

Five things hold throughout and are what the rest is built on:

- **The manifest CAS is the only authority over a run.** Nothing below lets a node act on a run without winning that CAS under the fence.
- **Fence first.** A node is declared dead on its liveness object before any run is taken from it.
- **The per-run fencing token is monotonic.** Every claim increments the stored `lease_epoch`. Migration and release never reset it.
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

**Route every storage request to the leader.** The backend already uses `leaderRouted` for reads, lists, writes and deletes. Registration, renewal, fencing and migration must use the same helpers. Cross-region conditional writes without this header allowed two winners in the measurements above.

**The epoch counter's intermittent result is the more dangerous shape.** A registration's CAS loop is several sequential round trips, so two registrations rarely overlap in the window that matters; two of three runs allocated 24 distinct epochs with no gaps, and one allocated duplicates. An invariant that usually holds is not one to build fencing on.

Re-measure when the bucket type changes, and record which type was tested and from where. A bucket whose conditional writes are not exclusive across regions, with the header, does not qualify for a cluster spanning regions at all.

### Tigris access-key policy and conditional writes

**A worker key is Allow-only and holds no bucket role.** On a Single-region Tigris bucket tested by hand on 2026-12-20, an explicit `Deny` on `s3:DeleteObject` overrode a broad allow: it blocked single, conditional and multi-object deletes, including a missing key, while deletes elsewhere and conditional creates and replacements on the protected keys still worked. That result does not generalize. On 2026-12-21 a key that held the bucket's `Editor` role, with a policy denying `s3:DeleteObject` under the permanent prefixes, deleted an object under `runs/`: the provider did not apply AWS's deny-wins precedence against a bucket role. The earlier test did not record how its key held its allow, so do not build on `Deny` at all.

The shape that was measured to hold: no bucket role on the key, and one policy that allows `ListBucket` and `GetObject` on the bucket, `PutObject` bucket-wide, and `DeleteObject` only on the prefixes a worker may empty. A delete of `nodes/*` or of the exact `nodes-epoch` key under the configured prefix is then refused for want of an allow. Require that shape on every worker key, and prove it on the bucket with `cmd/storageprobe` under `FSM_PROBE_PROTECTIONS=require`, which sends the requests and withholds approval on any that is not refused. A policy that reads as correct is not evidence.

**Every writer must enforce destination preconditions in code.** The policy editor rejected a `Null` condition on `s3:if-match` and `s3:if-none-match`. A plain PUT and a destination overwrite by CopyObject both succeeded. Snapshot retention with Object Lock preserved the old version but allowed the overwrite. We do not rely on it.

Create with `If-None-Match: *` and replace with `If-Match` on the ETag read from the destination. A copy-source condition cannot protect the destination. The shared fake fails the calling test for an unguarded write even when the caller ignores the storage error. This checks exercised code paths. A valid worker credential still permits a stray writer to corrupt the counter or a node record. Report inconsistent state and fail closed. A plausible overwrite may evade detection.

Revoke obsolete credentials before conversion and verify that they no longer work. The measured revocation took seconds. Use a denied request as evidence rather than relying on a fixed delay. Drain outstanding operations separately.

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

The surviving record provides an independent lower bound if the other is lost. Never issue an epoch at or below the node's previous epoch. Report unexpected deletion or regression. If both histories may have been overwritten or restored from an old snapshot, block registration until the high-water marks are independently established. Delete denial cannot prevent an overwrite.

The counter is contended only when nodes start, under the bounded CAS retry every other conditional write uses. A node that dies between the counter write and its liveness write wastes an epoch, which is harmless.

Random incarnation ids were considered. They need no shared object but carry no order, and each use of order above would have to be replaced by trust in a single read.

## Registration and renewal

**Registration.** Before a node accepts a start or claims a run it reads its liveness object and the counter, takes its epoch, advances the counter, and writes the liveness object at that epoch, unfenced, `expiry = now + LeaseTimeout`: created with `If-None-Match` if absent, replaced under `If-Match` on the ETag it read otherwise. Replacing a previous incarnation's object — fenced or not, expired or not — is the ordinary restart of a fixed node id and happens at once. Each registration attempt needs a unique identity preserved by renewal and fencing. After an ambiguous write, reconcile both the candidate epoch and that identity. Abandon ambiguous counter allocations. Recovery registration may replace only the fenced incarnation it observed.

If the liveness write is refused, the object changed: the node re-reads and starts over with a fresh epoch, a bounded number of times. Two processes registering one node id concurrently therefore end with distinct epochs written in some order, and the one holding the lower is superseded at its first renewal (see *One process per node id*). A node that cannot register does not start. No manifest ever names an epoch whose liveness object was not written first.

**Renewal.** Every `HeartbeatPeriod` the node writes a fresh `expiry` under `If-Match` on the ETag of its own last write or read. A storage error leaves the node as it is and the next tick retries, as a failed heartbeat does today. A precondition failure means the object is not the one the node last saw; it re-reads and acts on what it finds:

| The object now is | Meaning | The node |
|---|---|---|
| its own epoch, unfenced | the ETag changed | confirm an actual expiry extension within the bounded attempt, retrying with the fresh ETag if necessary |
| its own epoch, fenced | declared dead by a claimant | is dead at this epoch (see *Lost detection*) and registers again |
| a higher epoch | another process registered under this node id | is superseded: stops for good, and does not register again |
| missing, or a lower epoch | deleted or rewritten outside the protocol | treats itself as dead at this epoch, reports the violation, and registers again |

A node never renews once it knows it is fenced or superseded, and nothing ever clears `fenced` within an epoch.

**Expiry** is compared against the reader’s clock. It authorizes a fence attempt. Only confirmed fencing or a greater epoch establishes death.

### Renewal against fencing

A renewal and a fence of the same object are both conditional writes on the same ETag, so exactly one lands:

- the renewal lands — the fence fails, the claimant re-reads an unexpired object, and the node is alive;
- the fence lands — the renewal fails, the node re-reads a fenced object, and it is dead, even if it was only slow.

A fence write changes `fenced` and nothing else. It never moves the epoch and never writes over an epoch other than the one it read.

## Ownership and takeover

The following rules apply only in the new format. Validate the owner pair on every manifest CAS attempt, including retries after a changed owner.

| `owner_node` | `owner_epoch` | Meaning |
|---|---|---|
| Empty | Zero | Unowned |
| Set | Positive | Owned by this incarnation |
| Empty | Nonzero | Protocol violation |
| Set | Zero | Protocol violation |

Reject negative epochs as invalid. Report a violation and leave the run untouched. Release clears both owner fields together. The old `lease_expiry` field has no role in this protocol. Reserve its protobuf number and name when retired.

A non-terminal run is claimable only when it is unowned, its recorded incarnation is confirmed dead, or it names the claimant's exact current incarnation. In all cases the local execution guard must permit the claim. A matching node name alone grants no authority. A previous incarnation qualifies through the greater-epoch rule. A process that discovers its own supersession stops permanently.

### Death

`(node, e)` is dead when the node's liveness object, read consistently, is in one of two states:

- **fenced at `e`**, or
- **at an epoch greater than `e`** — the node id registered again, so the incarnation that held the run is gone.

One state is not a verdict but a reason to try a conditional write, and only that write's success makes the node dead:

- **Unfenced at `e` and expired.** The claimant fences it: `If-Match` on the ETag just read, setting `fenced`. If the write is refused the object changed, and the claimant re-reads and judges again.

Missing or inconsistent liveness state grants no authority. Report the violation and fail closed, including in these cases.

- **Missing.** Liveness objects are never deleted, so under consistent reads this means the object was removed outside the protocol. The run stays where it is. (An earlier draft let a claimant write a fenced tombstone here; with the object's epoch history gone, a tombstone at the manifest's epoch can sit *below* epochs the node id later held and make those incarnations' runs unrecoverable.)
- **An epoch below `e`.** A manifest never names an epoch before its liveness object is written, and a node id's epoch only grows, so this cannot be the current object.

The successful manifest CAS installs the claimant's captured node id and registration epoch and increments the stored `lease_epoch`. Refuse overflow. The registration epoch identifies a process incarnation. The per-run epoch fences handler operations within a run version.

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

Under per-run leases a node learned it had lost a run when that run's heartbeat CAS failed. With one lease per node there are four ways to lose a run, and each is detected where it happens:

| How the run was lost | Detected by | Reaction |
|---|---|---|
| The node was fenced or superseded | conditional renewal and reconciliation | invalidate local authority and cancel affected executions promptly, even during a blocked claim pass |
| The registration went unrenewed until its time was up | the node's own timer | as for a fenced node; it registers again once storage answers |
| The node released the run itself | it is the one doing it | the lease is dropped at the release, as today |
| The fence tripped inside an append | that append | the lease is dropped and the append returns `ErrLeaseLost`, as today |

A run held under an epoch cannot be taken from a live, unfenced, unsuperseded node: the claim rules admit no such claim. So a node that renews successfully still owns every such run it believes it owns, which is the property the per-run heartbeat was buying.

A lease records both the run's `lease_epoch` and the registration epoch it was taken under, and registering again drops every lease. An operation already in flight across that moment is governed by *Operations are scoped to an epoch* below — not by the manifest fence, which cannot see it.

### Unrenewed registrations

A renewal that fails says nothing about the record: a peer may have fenced it, or nobody may have. So a node cut off from storage would go on executing runs that a peer, reading an expired record, has taken. It stops them itself.

- **When.** `LeaseTimeout` less an allowance of a tenth of it, 27 s of 30 at the defaults, after the sending of the last renewal that storage acknowledged. It is measured on the process's own monotonic clock, so a correction of the wall clock does not move it. The allowance covers how far a peer's clock may run ahead and the time the runs take to stop. A renewal whose answer was lost is not counted on, though it may have landed.
- **What a run sees.** What it sees on any lost lease: its context ends with `ErrLeaseLost`, nothing more is recorded, and neither its finalizers nor its FINISH run here. Whoever takes the run next continues from its last recorded transition.
- **Work that is not executing.** Every lease ends with the registration, so a delayed or queued run that was claimed here and has not begun never does. The node refuses starts (`ErrNodeUnregistered`) and claims nothing. Unowned runs are not affected. A queue entry it cannot give back goes as a dead node's does.
- **If a renewal then succeeds.** It gives nothing back, since the leases have ended. The node registers at a new epoch and may claim its former runs like any other node, each once its goroutine has returned.
- **When it registers again.** As soon as every run the lapsed registration began has returned, or at the first heartbeat at which its record has expired or been fenced, and in any case a lease after the lapse. A peer takes a later epoch for the death of the earlier one without waiting for any expiry, so registering sooner would let it run a transition whose handler is still returning. A record found missing or rewritten is replaced at once all the same: peers never take that for a death, so if this process ended first, nothing would free its runs. **A run admitted to a queue is waited for in every one of these cases**, until it has returned or its drain time is over: `DrainTimeout` past the expiry of the last acknowledged renewal. A later epoch gives its slot away at once. A record found missing meanwhile is restored at the epoch the node last held, so that peers can still fence it if the process ends first.

An outage longer than that therefore stops every run of every node, where they used to go on and record what they had done once storage returned. A transition that was under way runs again. That is the price of not executing it in two places.

A node that takes up a registration it was not told had landed does not know when it was sent. It counts on what its wall clock says the record has left, less the allowance, and never on more than a new write would give. With nothing left it takes a new epoch.

### Operations are scoped to an epoch

Every operation that can end with this node owning a run — a start, a claim, a cancellation claim — spans a conditional write, so it can be in flight when the node is fenced or superseded. An earlier draft of this addendum said the manifest fence refuses the first append from such an operation. It does not, and the counterexample is worth stating in full:

> Node `a` holds a reservation for run `V` and its claim CAS is in flight. `a` is fenced, fails its renewal, drops its leases and registers again as the same node id at a new epoch. Its claim pass reserves `V` — a legitimate reservation, since `V` is now dead-under-epoch and locally unheld — and claims it. Meanwhile the old operation's CAS returns and installs a lease for `V`, overwriting that reservation, and returns the manifest to its caller, which dispatches a second goroutine for `V`. Two goroutines in one process now execute one run. Appends look the lease up by version at append time, so both read whichever entry was installed last and both satisfy `checkFence`: the manifest names this node id, and the `lease_epoch` in the table is one of the two claims' own. The fence orders this node against *other* nodes; these are the same node.

Two states have to be told apart, which the earlier drafts ran together:

- **Fenced but unnoticed.** The node still believes its epoch is current. Its writes are indistinguishable from a healthy node's, and they are safe: each is a conditional write, so a takeover either precedes it and refuses it, or follows it and reads what it wrote. This is the overlap window of assumption 3, bounded by one heartbeat period.
- **Fenced and detected.** The node has read on its own record that its registration is over, and invalidated its epoch locally. A refused renewal is one way to come to read it. A run's manifest or queue entry that names another holder is the other: nobody takes a run before its owner is fenced, so whoever meets one has the node renew at once, rather than at its next tick, and the refusal is then acted on for the whole node, not for that run alone. From that instant peers may act on its death, so nothing that began under the invalidated epoch may install a lease or dispatch execution, whatever its storage round trip returns.

The protocol:

- **Capture.** A start, a claim or a cancellation claim reads the node's current registration epoch once, before its first write, and carries it. It writes that captured epoch into `owner_epoch` and never consults the node's epoch again while completing. Capturing also pins what is written: an operation that re-read the epoch at write time could write a *live* epoch under a lease the node never installed, leaving a run that looks held by a healthy node and is recovered only at that node's next registration — strictly worse.
- **Install under the lock that invalidates.** The node's current registration epoch and the lease table are one piece of state under one mutex. Installing a lease is a single critical section that verifies the captured epoch is still current and that the reservation it is replacing is this operation's own, and installs only if both hold. Invalidating the epoch and dropping every lease is a single critical section of the same mutex. No interleaving leaves a lease installed under an invalidated epoch.
- **Reservations have identity.** A reservation records which operation made it, at which registration epoch — not merely that the version is spoken for. A completion replaces only its own; one that finds the slot empty, deferred, held, or reserved by a successor leaves it untouched and reports a lost claim. Invalidation clears reservations along with leases, so a stale completion always finds its own gone.
- **Dispatch re-checks.** Winning a claim and dispatching the run are separate steps — a pass claims a batch and then resumes each run — so dispatch verifies the lease is still held at the captured epoch, atomically with registering the run as running. A run whose lease went away in between is not started. It is claimable by any node, this one included on a later pass.

A stale completion therefore writes a manifest naming a dead `(node, epoch)` and does nothing else: no lease, no dispatch, no reservation left behind. That manifest is claimable by the confirmed-death rule from the moment the fence landed, by any node, and this node reaches it like any other — through registration, death detection and a fresh claim. A manifest naming a dead epoch with no local state anywhere backing it is the expected outcome of a crossed fence, not an anomaly.

A cancellation claim completes on the same path and obeys the same rule. Its settle is additionally guarded — `cancelPending` admits only a `PENDING` manifest, and the FINISH append refuses once the run has started — but neither guard protects a successor's reservation, which is what the rule above is for.

### One execution per run per process

A fenced node drops its leases, registers again, and its old runs — still recorded under its dead epoch — are claimable, by it as much as by anyone. Their goroutines may not have exited: a canceled run still runs its finalizers and attempts its CANCEL and FINISH appends. Today this cannot arise, because losing a lease means another node holds the run.

It matters more than a doubled dispatch. An append finds its epoch by looking the run up in the node's lease table at the time of the append, not from anything the goroutine captured when it started. If the node re-claimed the run while the old goroutine was still unwinding, that goroutine's late append would find the *new* lease and pass the fence as the new incarnation.

Required:

- A run's local registration as running lasts **until its execution goroutine has fully returned** — after its transitions, its cancellation cleanup and finalizers, and its last append — and removing it is the last thing the goroutine does.
- Removal takes out only the goroutine's own registration, never a successor's.
- A run is claimable by this process only when it has **neither** a lease slot **nor** a running registration, decided atomically with reserving the claim.
- **A start reserves its lease slot before it writes the manifest**, not after the write returns. Otherwise a claim pass running between the two sees a manifest under the node's own current epoch with no local slot, and self-claim takes it a second time.

Other nodes are not held back by any of this; they may claim the run at once, and the manifest fence handles the unwinding goroutine as it handles any stale owner.

## One process per node id

The base RFC asks that a node id be unique per process and notes that a zombie sharing one is still fenced by the lease epoch. Here the liveness object would otherwise become a prize two processes take from each other every heartbeat.

Two processes under one node id always hold different epochs. The one holding the lower finds a higher one at its next renewal and is **superseded**: it drops every lease, stops its runs, stops claiming, and reports an error. It does not register again — that is the difference from being fenced, and it is why epochs need an order. A restart under a fixed node id is the ordinary case: the old process, if any of it is still running, stands down.

Until it detects supersession, an old process can still execute transitions. The newer registration establishes death for takeover. Once the manifest changes hands, its fence rejects stale appends. External effects can overlap during this interval.

## Graceful shutdown

Shutdown fences the node's own liveness object: one write, where today it releases each run's lease in turn.

1. The node stops accepting starts and stops its claim loop, and waits for any start or claim in flight to return.
2. Its runs are stopped and given the shutdown timeout to return, as today.
3. It invalidates local authority and drains outstanding storage operations. If it cannot establish quiescence within the shutdown bound, it skips self-fencing and takeover publication.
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

A cancel for a run whose owner is dead waits, as today, for the takeover: the sentinel is durable, and the new owner reads it before it runs another transition. A cancel for a run no node has started (`cancelPending`) claims it under the same rules as above, restricted to a `PENDING` manifest, so a cancel and an admission still cannot both win, and a run that has started is never settled past its finalizers because its owner happened to be fenced.

The signal sweep rides the same tick and is likewise unchanged.

## Shared offline transition (revision 5 proposal)

**Replaced on 2026-12-29:** no store is converted in place. See [row 11's note](notes/row-11-migration.md).

The commit and discovery RFC owns the single resumable in-place migration and format commitment. Stop ingress, workers and background activity, revoke old access and establish storage quiescence. No incompatible workers may share the prefix. Ordinary startup requires a verified, committed format.

Preserve run versions, meaningful keys, progress, delays, dependencies, cancellations and signal state. Convert recoverable work to unowned runs without resetting `lease_epoch`. Keep terminal work ineligible. Reconcile obsolete admissions and verify the ownership pairs, token floors and discovery reachability before committing. Account for any experimental registration records and the global counter. The proposed lock body carries both version and parent.

After commitment, register upgraded workers before admitting STARTs or claims. The first claim of migrated work advances the preserved token. There is no runtime conversion, mixed fleet or automatic downgrade.

## No garbage collection

Liveness objects are not collected in this design. Each is a few bytes, the claim path reads them by key and never lists the prefix, and a node id's object is the durable record of its epoch history, which the death rules depend on. A deployment whose node ids are fresh per process accumulates one small object per process start; that is a storage cost only.

Collection is deferred to its own proposal. It has to preserve what deletion destroys: that a node id's epoch never appears to go backwards, and that a run naming a collected epoch can still be judged.

### If a liveness object is deleted anyway

The worker access-key policy denies deletion. If renewal or a claimant finds a missing record, report the violation and alert. Absence never establishes death.

A live node that detects the loss must invalidate its old authority. Recovery requires a trustworthy counter and a new conditional registration above the prior epoch. An unknown counter history requires operator repair.

For a node id that is genuinely dead, an operator restores recoverability by **registering a gravestone on its behalf** — the only safe repair, because it moves the id's epoch forward rather than back:

1. Establish that no process is running under that node id. This is the step that cannot be automated, and getting it wrong means a live node's runs are declared dead; it is bounded by the per-run fence, exactly as a fast clock is.
2. CAS-increment the epoch counter and take the new value `g`.
3. Create `nodes/<node_id>` at `epoch = g`, `fenced = true`, `expiry = 0`, with `If-None-Match`. A refused create means the id registered again in the meantime, and nothing more is needed.

Every manifest naming any earlier epoch of that id is then dead by the greater-epoch rule, and an id that later returns registers above `g`. No epoch below a later one is ever created, which is what made the tombstone path unsafe. A gravestone is a legitimate liveness object and is never collected.

## Queue rosters

An entry names the registration its run was admitted under, and stands for as long as that does. There is no roster heartbeat: this node's renewal covers its entries. A peer that finds the queue full takes an entry off over a death alone, at once at a later epoch, and at a fence only `drain` past the record's expiry, since the fenced node's stopped runs may still be returning. The table and its rules are in the reference's *Queues*.

## Failure modes

| Failure | Detection | Recovery |
|---|---|---|
| Node dies | its liveness object expires | the first claimant fences it; every run under that epoch is claimable |
| Node restarts under the same id | registration replaces the object with a higher epoch | its previous runs are claimable by the confirmed-death rule; a surviving process of the old incarnation is superseded |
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
| Invalid owner pair | manifest validation | report and refuse the claim |

## Cross-check against the parent RFCs

- **Run Leasing (base).** Claiming, heartbeat and lease expiry are replaced as described. Fencing by `lease_epoch`, and every manifest mutation being conditional, are kept.
- **"A zombie sharing a NodeID is still fenced by the lease epoch" (base).** Kept, and no longer the only protection: a run is now also unclaimable by a process on the strength of its node id alone.
- **Deployment guardrail (base).** On Tigris, give a worker key no allow to delete under the protected keys: an Allow-only policy and no bucket role, since a `Deny` was measured not to override a bucket role. Enforce conditional writes in every writer as described under *Tigris access-key policy and conditional writes*.
- **Network partition (base failure table).** "Lease CAS fails for the partitioned node" becomes "its renewal is refused"; the outcome is the same.
- **Delayed start and run-after (base).** Both say the owner keeps heartbeating the lease while it waits. Under epoch-only ownership the node's renewal covers a waiting run, with no write of its own.
- **Resumability (base).** Resume still reads only the manifest. Liveness is read on the claim path, never on resume or on a transition.
- **Sequencer (base).** `(run_version, lease_epoch)` is unchanged and still monotonic per run.
- **`owner_node` is an identity, never an address (distributed execution).** Unchanged. Fencing is a write to an object, not a call to the node; there is still no worker-to-worker RPC.
- **Publish after the durable write (distributed execution).** Shutdown's `pending` follows a *confirmed* fence.
- **Cancel settles only a run that never started.** Kept: `cancelPending` is restricted to `PENDING` under the new claim rules.
- **Signals.** A sender still never writes the manifest, and the owner's sweep still rides the tick.

## Cross-check against the implementation

The current backend still uses per-run leases. These changes belong to the shared format work unless already present.

**Lease installation.** `reserveClaim` already gives each leased START or claim attempt local identity. `installLease` checks that identity under `leaseMu`. The new protocol must also verify the captured registration epoch there.

**Concurrent epoch invalidation.** Use the existing lease mutex for both registration invalidation and checked installation. No storage call runs under that lock.

**Adoption.** In the new format, reconcile a START against the specific creation attempt and its captured incarnation. The current owner-name check alone would allow a restarted node to adopt an earlier incarnation’s lease. That decides only who executes the run: the manifest under the START's own version was written by that START, so the START has succeeded whoever owns the run by the time it is read.

**Dispatch.** `claimPass` (`coordinate.go`) claims a batch and then calls `f.resumeOne` per run, and the run's registration in `m.running` happens inside `runFn` (`fsm.go`). The dispatch-time re-check belongs between them, atomic with that registration, which is also where the local guard of *One execution per run per process* is decided.

**Cancellation.** `cancelPending` → `claimPending` → `claimReserved` (`objstore_cancel.go`, `objstore_lease.go`) is the same completion path and inherits the same requirement. `cancelOwnedRun`'s `PENDING` check and `appendFinish`'s `errRunStarted` refusal stay as they are.

**Claim eligibility.** Replace the current same-node shortcut with exact incarnation matching and validate both owner fields on every retry.

**Lost detection.** Registration loss must invalidate captured acquisitions and stop their executions without waiting for the next ordinary coordination sweep.

## Assumptions and trade-offs that remain

1. **Leader routing is required.** Revalidate cross-region conditional writes when changing bucket type.
2. **A node is declared dead on another node's clock, and it dies whole.** A claimant with a fast clock fences a live node, which loses every run it owns at once and re-registers. Each run is re-executed by its new owner from its last recorded transition; run state is not corrupted. Clock skew is accepted, not mitigated. Lease-timeout tuning is out of scope.
3. **External side effects can overlap during a takeover**, as in the base RFC. A fenced or superseded node keeps executing transitions until its next renewal is refused, up to one heartbeat period. The fence protects fsm state only; systems that need protection use the sequencer.
4. **A node that cannot reach storage stops its runs before its liveness expires** (*Unrenewed registrations*). The overlap that remains is a peer's clock more than the allowance ahead, a handler that does not return when its context ends, and a machine suspended whole, whose monotonic clock may not count the time.
5. **Out-of-protocol deletion of a dead node's liveness object strands its runs**, accepted: nothing recovers them automatically, by design, since the alternative was shown to break epoch order. The controls are access-key policy denying the delete, an alert on the reported violation, and the gravestone procedure above.
6. **Liveness objects accumulate**, one per node id ever registered.
7. **Duplicate execution across nodes remains at-least-once**, as in the base RFC. What *Operations are scoped to an epoch* rules out is duplicate execution of one run inside one process, where no fence can tell the two apart.

## Regression tests

The following scenarios specify regression coverage for the proposed protocol. For each, remove the protection, demonstrate failure and restore it.

**Epoch order and missing liveness**

- A node id registers three times; a manifest under each earlier epoch is claimable, and none is read as stale or as held. *Control: write a tombstone at a manifest's epoch after deleting the object.*
- A run held under an epoch whose liveness object is missing is not claimed, and the violation is reported. *Control: treat missing as dead.*
- With the counter deleted and the liveness object present, and again with the liveness object deleted and the counter present, the next registration takes an epoch greater than any the node id held. *Controls: take the epoch from the counter alone; from the liveness object alone.*
- The same with the clock set back an hour. *Control: derive the epoch from the clock.*
- The archive loop deletes nothing under `nodes/`.

**Self-claim**

- Two processes share a node id; the newer holds a run. The older runs a claim pass before its next renewal and does not claim it. *Control: claim any run naming the claimant's node id.*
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
- A restart under a fixed node id does not adopt a previous incarnation's lease through the start path. *Control: `startCommitted` admits on `owner_node` alone.*

**Ownership and write protection**

- Exercise all four owner pairs. Reject and report mismatches on the initial read and after a CAS conflict. A retry must evaluate the new owner.
- Preserve the per-run fencing token through offline conversion and verify the first new claim increments it.
- The suite-wide fake rejects unconditional PUT and COPY to `nodes/`, `nodes-epoch`, `format` and `runs/` under configured prefixes. Include every additional permanent run prefix when the shared format defines it. Verify that conditional creation and replacement work and that a copy-source precondition alone fails.
- Exercise counter allocation, registration, renewal and fencing with that guard enabled. Remove the destination precondition from each helper as a negative control.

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
- A cancel sentinel written while a run's owner is dead is applied by the new owner before it runs another transition.

## Implementation plan

Keep local execution correctness work independently reviewable against the current format. The shared storage format requires approval before implementation.

Develop registration and the global counter, renewal and fencing, epoch ownership and takeover, and removal of individual run heartbeats in separate reviews using isolated fresh prefixes. Verify migration with the discovery workstream. Activate only after the execution, discovery, migration and storage prerequisites pass together. Liveness garbage collection remains deferred.
