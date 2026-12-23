# Design note: what a queue's capacity promises

|              |                                                                                  |
|--------------|----------------------------------------------------------------------------------|
| **For**      | A decision on the queue contract. No code here |
| **Status**   | Proposal |
| **Read at**  | `main` at `a317850`, and PR 125's head `7b912f9`. `objstore_queue.go` is the same on both. What exists only on the unmerged chain is marked *(chain)*: PR 121's expiry stop, and `1ca711a` (PR 126), which the TLA+ traces ran against |

## Decisions for JP

JP's answers reached this session through the lead on 2026-12-23. **1 and 8 are decided: yes** (PR 139).
**2 and 3 waited for the TLA+ model's check of F, which found no violation within its bounds** (§4,
*What the model says*). They, and the rest, are open.

1. **Decided, yes. The contract.** Say that capacity bounds *admissions* exactly, and *executing
   handlers* only under stated assumptions (§6 has the README text).
2. **Judge a roster entry by its node's registration (option F), before
   format 2 is released.** It changes the entry's layout, which costs a development generation now
   and a new storage format after the release. *Recommended: yes.* It gives one deadline instead of
   two, closes traces 2a and 2b up to a stated bound, and removes the roster heartbeat.
3. **How long a handler may take to return once its context has ended,** before
   its slot goes to another run. *Recommended: a setting, `DrainTimeout`, default 10 s.* A
   crashed node's slots then come back 10 s later than today, unless it restarts under the same id.
4. **A handler that overruns it is reported** (metric and Error log). *Recommended: yes, together with
   2, and the library never exits the process.* Under F a handler that never returns can keep its slot
   for good, and this report is then the only sign of it.
5. **Slot follows the run (D), and a queue fencing token (E).** *Recommended: neither now.* Revisit E
   when a consumer needs a queue as a mutex. A mutex on one resource is `WithExclusiveQueue` already.
6. **An own-record read before dispatch (trace 1).** *Recommended: no.* Check the registration's own
   deadline instead, which costs no request.
7. **If 2 is declined:** the interim form of B in §5. *Recommended only then; F replaces it.*
8. **Decided, yes: document it. A queued run with a delay or a run-after skips its queue's limit** on
   both backends, and the README does not say so. Whether to change it is a separate decision.

## 1. Today's contract, from the code

### What "running" can mean

| | Meaning | Bounded by capacity? |
|---|---|---|
| R1 | The run has an entry on the roster | **Yes, exactly.** Every change is a compare-and-swap on one object, and only `admit` adds an entry, with `len(jobs) < capacity` checked against the state it writes over. No clock is involved |
| R2 | This node holds the run's lease under a registration it believes in | No. A live holder whose entry was reclaimed goes on unadmitted (`readmit`, the `fsm.queue.unadmitted` gauge) |
| R3 | The handler's goroutine has not returned | No. Nothing bounds how long a handler ignores its context |
| R4 | A side effect is in flight | No, and no library can (§3) |

The exception to R1 is an operator lowering `capacity`: entries already there stay. The stored
capacity is the authority. `Config.Queues` only seeds it when the roster is created, so changing the
setting later changes nothing. The README does not say that either.

### Every path that writes or drops an entry

| Path | Effect | Has the handler returned? |
|---|---|---|
| `admitQueued` → `admit` (claim) | reclaims stale entries, then adds one, or answers Occupied or Full | it has not begun |
| `readmit` → `admit` | the same, for a held run whose entry is gone; within capacity only. Gives the new entry back if the node's own record says it was fenced | may be executing |
| `renewAdmissions` (coordination loop, each heartbeat) | refreshes the entries of **held** leases, drops others' stale ones, adds none | – |
| **`reclaimStaleJobs`** (inside both of the above) | drops an entry whose `heartbeat` is older than the **reader's** `LeaseTimeout` by the **reader's** wall clock, unless the reader holds that lease | **not known** |
| `leaveUnclaimed` (lost claim), `endRelease` (release, failed resume, unconfirmed FINISH), `endSettled`, `cleanUpFinished` | removes by admission identity | yes, or never began |
| `leaveLost` (lost lease) | removes by identity, from `endExecution` or a refused `beginExecution` | yes |
| `handOver` → `leaveQueues` (Close) | removes every held entry, only if `quiet` | yes |
| `retire`, a lost registration, *(chain)* `lapse` | touch no roster. The slots of executing runs become `leaseUnwinding`, and their entries wait for `leaveLost` | – |
| `cancelPending` | none: it settles a run that never started, without an admission | never begins |

So a node gives a slot back only after the handler, except the new entry a fenced node has just added
in `readmit`, whose run was executing unadmitted already. **Staleness is the only path that takes a
slot from under a running handler**, apart from an operator's edit.

### What the documents promise

- README: "`Config.Queues` gives a queue a cluster-wide capacity … the claim loop admits it when the
  queue has room." No limits are stated.
- Base RFC: "only N runs of this queue can execute simultaneously." **Not true today.**
- Reference, *Queues*: "**Capacity bounds admissions, not execution.** … Queue capacity is therefore a
  soft limit on concurrent execution, as it is today." True. The cases it gives are a paused worker
  and a reclaimed entry; it names neither the slow handler nor the case below.
- `Config.Queues`' comment: "the maximum number of FSMs that can run concurrently." Not true on the
  object backend.

**BoltDB** is stricter. `queuedRunner` keeps the slot until the run's goroutine returns, so R3 holds
within the process. A queue that is not configured is no limit at all there: it logs a warning and
uses the default runner. On the object backend such a run waits for a node that can seed the queue.

## 2. The traces, checked against the code

I ran each on PR 125's tree with throwaway tests (fake storage, capacity 1, a 3 s lease). None is
committed.

**(1) A fenced node dispatches: confirmed.** `SetRunning` returned nil after a peer had fenced the
node. It asks `holds` and the manifest, and the manifest still names this node until a peer claims
the run. On its own this does not exceed capacity: the entry is still there, and it keeps v1 itself
from being claimed elsewhere (`admissionOccupied`) until it is stale.

**(2a) A live node's entry goes stale: confirmed, and a slow claim pass is enough.** Rosters are
refreshed by the coordination loop. The node's record is renewed by its own goroutine, *because* a
claim pass can hold the loop up. With renewals answered and no refresh for one `LeaseTimeout`, a peer
admitted v2 while the node was registered, held v1 and was executing it.

**(2b) A handler that does not return: confirmed.** It is not only a matter of lapses. A lease lost
with storage in reach has the same end: the loop goes on refreshing, but not that entry
(`snapshotOwned` is held leases only).

**(2c) New: a node cut off from storage exceeds capacity with a prompt handler, even with PR 121.**
The two deadlines start from different writes. A refresh can be a whole `HeartbeatPeriod` older than
the last renewal, so at the defaults the entry can go stale 20 s after that renewal, and the node
stops its runs 27 s after it: up to 7 s in which both execute, with nothing slow or paused. In the
test the peer admitted v2 while the node was registered and held v1. On `main`, without 121, such a
node does not stop at all.

**(2d) New: a peer judges by its own `LeaseTimeout`.** One configured with a 1 s lease took a 3 s
node's slot after 1 s. A node's record does not have this fault: its owner writes the expiry.

**So the first reading of (1), (2a) and (2b) holds, but is incomplete:** ordering the deadlines is not
a refinement for slow handlers. Today they are not ordered at all.

## 3. What no design can give

A handler checks that it may proceed, and then writes to something outside. Between the two, the
process can be paused, the machine suspended, or the request held in the network for any length of
time. No lease, deadline or roster rule sees that, and ending the process does not recall a request
already sent. **Only the resource written to can refuse a late write, by checking a token.** Every
bound below on R3 therefore assumes something about clocks and pauses, and none is a bound on R4. A
suspended machine is the sharp case: Go measures deadlines on Linux's `CLOCK_MONOTONIC`, which does
not count suspended time.

## 4. The options

`L` = `LeaseTimeout` (30 s), `H` = `HeartbeatPeriod` (10 s), `G` = the drain time, `s` = how far a
reclaimer's clock runs ahead of the owner's.

### A. Document only

- **Guarantee:** R1. **Open:** 2a–2d, all without a stated bound.
- **Cost:** none. It is needed under every other option too.

### B. Order the deadlines

As proposed: a node gives its admission up strictly before a peer may reclaim it.

- **It is two changes, and only one is small.** The peer's half is a longer wait. The node's half
  needs a deadline per admission (last acknowledged refresh + `L` − margin) that **stops a run whose
  lease is good**. Contention on a roster, or a loop held up by a claim pass, would then abort healthy
  work. The reference declines this ("a protocol this RFC does not adopt").
- **What the margin is made of:** `s`; the time from the context ending to the handler returning; and,
  if only the peer waits, the age of the refresh relative to the renewal, up to `H`.
- **The peer's half alone:** wait `L + H + G` instead of `L`, and go on refreshing the entry of a run
  that is still returning. That closes 2b and 2c while refreshes and renewals fail together. It does
  not close 2a or 2d.
- **Cost:** about 40 lines, no layout change, no requests. A crashed node's slot comes back after 50 s
  instead of 30 s. In a mixed fleet the old rule wins, since any one old worker reclaims early.

### C. A drain deadline

- **Guarantee:** none by itself. It makes the assumption "a handler returns within `G`" observable: a
  counter by queue and FSM, a gauge of runs still returning, and one Error log per run.
- **Exiting the process** would enforce it for the code in the process, not for a request already sent,
  and one stuck handler would kill every healthy run beside it. An operator can alert on the metric
  and restart. If enforcement is ever wanted, make it a callback the consumer supplies.
- **Cost:** about 60 lines, no requests, no layout. BoltDB has no lost leases; the same report could
  cover a handler that ignores a cancel there.

### D. The slot follows the run

A dead owner's entry is not dropped for another run. Whoever takes the run over takes the entry.

- **Guarantee:** at most `capacity` distinct runs that have begun and not finished, with no assumption
  about clocks, **if an entry stays until FINISH once its run has begun, or once its first owner may
  be dead**. Keeping it only for begun runs is not enough. A fenced node that does not know it yet can
  still dispatch v1 after a peer has dropped v1's entry as never begun, or has taken it and given it
  back. So whoever takes an entry over keeps it until FINISH, whether or not it began the run.
- **The excess is not only "an old executor of the same run".** Once the new owner *finishes* v1 the
  slot is free and v2 is admitted, and v1's old handler may still be returning beside it. D puts that
  overlap off; it does not exclude it.
- **What it really adds** is that begun runs do not interleave. Today v1 can stop after transition 1,
  v2 run from start to end, and v1 resume at transition 2. Every deploy can do that.
- **What it costs is progress.** An admitted run that nobody can run, begun or not, blocks its slot until
  someone repairs it: its FSM is not registered anywhere, its manifest is in violation, or its request
  no longer decodes. A capacity-1 queue then stops. A stale entry must also be resolved against its
  manifest (one more GET), since a finished run's cleanup may have crashed. It reverses re-admission
  rule 2 of the reference ("never adds, replaces or re-attributes").
- **Layout:** the same generation as F, if the two are taken together.

### E. A queue fencing token

- **Guarantee:** for capacity 1, a resource that remembers the highest number it has seen refuses
  every earlier admission, however late. It is the only option that reaches R4.
- **The number exists already.** Every write raises the roster's `revision`, so the revision that added
  an entry orders admissions strictly. `FencingToken` cannot serve: it orders the executors of *one*
  run, and two runs' versions follow submission order, not admission order.
- **Capacity above 1:** no use as one number. Two legitimate holders have different numbers, and the
  resource would refuse the lower. It would need a slot index and one protected resource per slot. A
  shared limit ("five connections") has none.
- **Open:** a deleted roster restarts its revision, so rosters would have to become permanent objects.
  BoltDB would need a persisted counter.
- **Cost:** a new accessor beside `FencingToken`, not a field on it: consumers may compare or store that
  struct. No extra requests. Consumers must do the check, or it gives nothing.

### F. Judge an entry by its node's registration (recommended)

The entry records `(owner_node, owner_epoch)`, as a manifest does, and loses its heartbeat. A peer
drops it only when that registration is dead by the rule runs already use, and `G` past the expiry the
owner itself wrote.

- **Guarantee:** handlers executing in a queue ≤ capacity, if after its context ends each handler
  returns within `L/10 + G − s` (13 s less the clock difference, at the defaults), no process is paused
  or suspended across that time, no operator edits the roster, and no two live processes share a
  `NodeID`.
- **Why it follows** *(chain)*: PR 121 ends every run at 0.9 `L` after the last acknowledged renewal's
  sending. The record's expiry is no earlier than `L` after it, and a reclaim is `G` after that, on a
  clock at most `s` ahead. One deadline now covers the lease and the slot, so nothing needs ordering.
- **What it closes:** 2a, since a held-up loop no longer matters; 2c; 2d, since the owner writes the
  expiry; and 2b up to the bound. **What stays open:** a handler slower than the bound, which C
  reports; pauses; and §3.
- **Three rules it needs:**
  1. *A later epoch is a death at once*, with no expiry left to add `G` to. So a process whose queued
     runs are still returning must put its next registration off until they have returned or
     expiry + `G` has passed. `errRunsReturning` *(chain)* is that gate today, up to the expiry and not
     past a fence. After a crash the next process of the same id frees the slots at once, which is
     better than today: its predecessor has no handlers left.
  2. *A live node must clear its own orphans, and only those.* Today staleness repairs a removal that
     storage did not answer. Under F, `admit` on the owning node drops an entry that names its
     registration and that no slot here has. A slot whose handler is still returning counts as having
     it. The other nodes cannot do this. That alone is enough; retrying an unanswered removal only makes it sooner.
  3. *No request inside the mutator.* An owner without a verdict ends the attempt and is judged
     outside, as `claimReserved` does with `errOwnerUnjudged`. Only a full or occupied roster asks.
- **A consequence:** if a run's lease alone is lost while its node stays registered, and its handler
  never returns, the slot is never freed. Today that entry goes stale, and another run is admitted
  beside the stuck handler. C's report is then the only sign, and restarting the process the remedy. (A
  stuck handler whose lease is still held keeps its slot today as well.)
- **Requests** (counted on the fake for today's half): a roster heartbeat is a GET and a PUT per
  occupied queue, per node, per `H`: **12 a minute per node and queue at the defaults, and 0 under F.**
  Added: at most one GET per distinct foreign owner per claim pass while a queue is full, shared with
  the verdicts that pass has made for runs. A claim and a FINISH cost what they do today.
- **Code:** `renewAdmissions`, the re-admission path and its two counters largely go, since a live
  node's entry is no longer taken from it. I estimate it removes more than it adds. An entry lost to an
  operator's edit is then reported, not re-admitted.
- **Layout:** `owner_epoch` on the entry, `heartbeat` reserved, `G` beside the expiry in the node's
  record so that peers use the owner's value. One generation (1017 is the next free number today).
- **Upgrade:** within format 2 a new generation refuses the old prefix, so there is no mixed fleet.
  Row 11 converts a stopped fleet's rosters, on which no entry is live. Done after the release, F needs a
  format of its own: that is the reason to decide it now.
- The reference has this as a "separate, later phase" (*Queue rosters by node liveness*).

### What the model says

`docs/spec/capacity.tla` in PR 144 (`995b39a`) models F, B and D: two nodes, capacity 1, and every
handler that has not returned counted, under a dead registration too. All of these ran to their end.

| Property (§5) | Result |
|---|---|
| F (i), (iii) | No violation: 2 runs, one node registering twice, one unanswered write, a lease lost under a live registration (12,156,238 states). Nor with 2 runs and a takeover, without the second registration and the unanswered write (139,281 states). All of these together were not run |
| F (ii) | Each assumption dropped alone gives a counterexample: clocks, no pause, prompt handlers, one process per `NodeID`, no operator's edit |
| F (iv) | Holds with one run, a takeover included. Two runs were not finished, so nothing is claimed for them |
| F (v) | Rules 1 and 2 are both needed. Without 1, a fenced node registers again and v1's slot goes while its handler returns |
| B | Holds only if roster refreshes are assumed to be in time, which is 2a |
| D | Fails as this note first had it. The rule above holds: 2 runs, a takeover, no assumption about clocks, pauses or handlers. The blocked queue is confirmed |

**What it does not cover.** It has no clock: it shows that the orders between events are enough and
that each is needed, not that `L/10 + G − s` delivers them. It takes the verdict on an owner, the
roster's read and its write as one step, so F's rule 3 is unchecked. Nor does it have a capacity above
1, a shutdown, or runs that skip the queue. PR 3 needs tests for each of these.

### Trace (1): should dispatch read the node's own record?

No. One GET per dispatch would catch a fence that has already landed, and one that lands a moment
later passes. Every later transition has the same exposure, and it is not a capacity problem under F.
The manifest compare-and-swap already refuses the dispatch once a peer has taken the run. There is a
free improvement: `holds` answers from state that a timer clears, and a process resuming from a pause
can reach `SetRunning` before that timer fires. **Have `SetRunning` also ask whether the
registration's `until` has passed**, before and after its write. Only the own-record read would
notice a suspended machine, and only at dispatch.

### How the options meet the rest

| | PR 121 / `endRegistration` *(chain)* | `WithExclusiveQueue` |
|---|---|---|
| A, C | C's clock starts where they end the context | The resource is held by the lock until FINISH, whatever the roster says: one unfinished run per resource, exactly. Two *executors* of that run remain possible, and `FencingToken` orders those |
| B | a second deadline beside theirs, per admission | as above |
| D | unchanged; only the entry's fate differs | adds the same non-interleaving across different resources |
| E | unchanged | adds nothing for one resource |
| F | uses their deadline; needs rule 1 in `attemptRegistration` | as A |

Of the format 2 rows still to come, only row 11 (conversion) and the release touch rosters. Row 10's
`settle` must free the entry of the run it ends under every option; under D it is the only way out
for a blocked slot.

## 5. Recommendation and build order

**A and C now, F before the release, not D or E.** This departs from "A and B now, D with the queue
rework". B's node half stops healthy runs, and its peer half leaves 2a and 2d. F reaches the same
ordering by removing the second deadline. D buys non-interleaving at the price of a queue that can
stop, which no consumer has asked for.

| PR | Contents | Layout | The model should show, before it is built |
|---|---|---|---|
| 1 | A: README, `Config.Queues`' comment, the base RFC's sentence, the reference's list of cases | none | R1 always: entries ≤ capacity. Traces 2a–2d stay reachable, so the text is not too strong |
| 2 | C, and the `until` check at dispatch | none | No dispatch begins after the node's own deadline has passed |
| 3 | F with its three rules, on row 6b's head or later | 1017 | (i) With clocks within `s`, handlers returning within the bound and no pause: executing handlers ≤ capacity. (ii) Drop each assumption in turn, one process per `NodeID` and no operator's edit included: a counterexample appears. (iii) An entry of a live registration is dropped only by its own node. (iv) Every entry with no run behind it goes eventually. (v) Without rule 1, (i) fails; without rule 2, (iv) fails |
| – | Interim B, **only if F is declined**: wait `L + H + G`, refresh returning runs' entries | none | 2b and 2c gone within the bound; 2a still reachable |
| – | D, if ever wanted | with F | With entries kept from admission to FINISH: distinct begun, unfinished runs ≤ capacity with no clock assumption; and the stuck run that blocks the queue |
| – | E, if ever wanted | roster made permanent | At capacity 1, a resource that keeps the highest number accepts no write from an earlier admission after a later one's |

## 6. Consumers

**What ampbase does.** I cannot read that repository. The lead read it and reports that it uses
`Config.Queues` as capacity limits (`IntelligenceMaxConcurrent`, the GC queues) and passes
`req.FencingToken()` into its rollout and routing writes. They found no queue used as a mutex, and did
not read every handler. If that holds, a brief excess costs it load, not correctness.

| Under | A consumer must |
|---|---|
| every option | return promptly when the context ends; not use a queue as a mutex; pass `FencingToken` to anything that must refuse a superseded executor of the same run |
| C, F | also keep that return within `DrainTimeout`, and alert on the overrun metric |
| D | also watch for an admitted run that cannot proceed, and settle it |
| E | also store the highest number in the resource and compare it in the same write |

**README paragraph for PR 1**, which is true of today's code:

> A queue's capacity limits how many runs are *admitted* at once, across all nodes. It is not a mutex.
> On the object storage backend a run can briefly execute beside the one admitted after it: when its
> node loses touch with storage, is paused, or is slow to refresh the queue, or when a handler keeps
> going after its context has ended. Return promptly on `ctx.Done()`. Use a queue to limit load, not to
> protect data. For one run at a time on a resource, use `WithExclusiveQueue`, and pass
> `req.FencingToken()` to whatever the handler writes to, so that it can refuse an executor that has
> been replaced. A run started with a delay or a run-after does not wait for its queue and does not
> count against it. The capacity is stored when the queue is first used; changing `Config.Queues`
> afterwards does not change it.

**After PR 3** its second and third sentences become:

> On the object storage backend, no more than that many handlers execute at once as long as each
> returns within `DrainTimeout` of its context ending, and nodes' clocks agree to within a tenth of
> `LeaseTimeout`. A paused or suspended process can still exceed it.

## Not verified

- Nothing was run on a real bucket. The tests behind §2 used the fake, one process and one clock.
- I have not run the model; its results are as PR 144 and the verification session report them. Nobody
  else has checked the bound's arithmetic.
- F is a design. Its line count, and the claim that it removes more code than it adds, are estimates.
  Its request count under a full queue is reasoned, not measured.
- How often 2a or 2c happens in production. `fsm.queue.admissions.lost` counts 2a. Nothing counts
  2b, nor 2c unless storage answers again before the node stops.
- That 10 s suits ampbase's handlers. Suspended machines: read from Go's runtime, not tried.
