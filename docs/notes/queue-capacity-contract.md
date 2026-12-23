# Design note: what a queue's capacity promises

|              |                                                                                  |
|--------------|----------------------------------------------------------------------------------|
| **For**      | A decision on the queue contract. No code here |
| **Status**   | **Accepted for 1, 2, 3, 4 and 8.** 5 and 6 are recommended and not decided. The plan is §7 |
| **Read at**  | `main` at `a317850`, and PR 125's head `7b912f9`. `objstore_queue.go` is the same on both. What exists only on the unmerged chain is marked *(chain)*: PR 121's expiry stop, and `1ca711a` (PR 126), which the TLA+ traces ran against |

## Decisions for JP

JP's answers reached this session through the lead on 2026-12-23. **Decided, yes: 1 and 8** (PR 139,
merged), **and 2, 3 and 4** ("Yes, go ahead with F, DrainTimeout and the overrun report").
**Recommended, not yet decided: 5 and 6.** With 2 accepted, 7 no longer arises.

1. **Decided, yes. The contract.** Say that capacity bounds *admissions* exactly, and *executing
   handlers* only under stated assumptions (PR 139 has the README text).
2. **Decided, yes. Judge a roster entry by its node's registration (option F), before
   format 2 is released.** It changes the entry's layout, which costs a development generation now
   and a new storage format after the release. *Recommended: yes.* It gives one deadline instead of
   two, closes traces 2a and 2b up to a stated bound, and removes the roster heartbeat.
3. **Decided, yes. How long a handler may take to return once its context has ended,** before
   its slot goes to another run. *Recommended: a setting, `DrainTimeout`, default 10 s.* A
   crashed node's slots then come back 10 s later than today, unless it restarts under the same id.
4. **Decided, yes. A handler that overruns it is reported** (metric and Error log). *Recommended:
   yes, together with 2, and the library never exits the process.* Under F a handler that never
   returns can keep its slot for good, and this report is then the only sign of it.
5. *Not decided.* **Slot follows the run (D), and a queue fencing token (E).** *Recommended: neither
   now.* Revisit E when a consumer needs a queue as a mutex. A mutex on one resource is
   `WithExclusiveQueue` already.
6. *Not decided.* **An own-record read before dispatch (trace 1).** *Recommended: no.* Check the
   registration's own deadline instead, which costs no request.
7. *No longer arises.* The interim form of B in §4, had 2 been declined.
8. **Decided, yes: document it. A queued run with a delay or a run-after skips its queue's limit** on
   both backends, and the README did not say so. Whether to change it is a separate decision.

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
- **What it costs is progress.** An admitted run that nobody can run, begun or not, blocks its slot
  until someone repairs it: its FSM is not registered anywhere, its manifest is in violation, or its
  request no longer decodes. A capacity-1 queue then stops. A stale entry must also be resolved
  against its manifest (one more GET), since a finished run's cleanup may have crashed. It reverses
  re-admission rule 2 of the reference ("never adds, replaces or re-attributes").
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
- **Why it follows** *(chain)*: PR 121 ends every run at 0.9 `L` after the last acknowledged
  renewal's sending. The record's expiry is no earlier than `L` after it, and a reclaim is `G` after
  that, on a clock at most `s` ahead. One deadline now covers the lease and the slot, so nothing
  needs ordering. **This rests on the expiry being the owner's own timestamp**, taken before the
  write is sent (`expiryFrom`). One that a reader or the server worked out would move the bound by
  the request's delay.
- **What it closes:** 2a, since a held-up loop no longer matters; 2c; 2d, since the owner writes the
  expiry; and 2b up to the bound. **What stays open:** a handler slower than the bound, which C
  reports; pauses; and §3.
- **Three rules it needs:**
  1. *A later epoch is a death at once*, with no expiry left to add `G` to. So a process whose queued
     runs are still returning must put its next registration off until they have returned or
     expiry + `G` has passed. `errRunsReturning` *(chain)* is that gate today, up to the expiry and not
     past a fence. After a crash the next process of the same id frees the slots at once, which is
     better than today: its predecessor has no handlers left.
  2. *A live node must take its own orphans off, whether or not it wants the queue again.* Today
     staleness repairs a removal that storage did not answer. Under F nobody else may drop such an
     entry, so the node sends the removal again, on a timer, until it is answered or its registration
     ends, as `freeSlot` does for a lease. Doing it only at the node's next admission is not enough: it
     may never have another run for that queue, while a peer's runs wait there.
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
  operator's edit is then not re-admitted, and is seen only when the run gives its slot back.
- **Layout:** `owner_epoch` and `G` on the entry, so that peers use the owner's value, and `heartbeat`
  reserved. One generation (1017 is the next free number today).
- **Upgrade:** within format 2 a new generation refuses the old prefix, so there is no mixed fleet.
  Row 11 converts a stopped fleet's rosters, on which no entry is live. Done after the release, F
  needs a format of its own: that is the reason to decide it now.
- The reference has this as a "separate, later phase" (*Queue rosters by node liveness*).

### What the model says

`docs/spec/capacity.tla` in PR 144 (`82b5fc9`) models F, B and D: two nodes, capacity 1, and every
handler that has not returned counted, under a dead registration too. All of these ran to their end.

| Property (§5) | Result |
|---|---|
| F (i), (iii) | No violation: 2 runs, one node registering twice, one unanswered write, a lease lost under a live registration (12,156,238 states). Nor with 2 runs and a takeover, without the second registration and the unanswered write (139,281 states). All of these together were not run |
| F (ii) | Each assumption dropped alone gives a counterexample: clocks, no pause, prompt handlers, one process per `NodeID`, no operator's edit |
| F (iv) | Holds with one run, a takeover included, and with two runs that are each one node's alone, with one unanswered write (54,574 states). Two runs with a takeover or a second registration: nothing is claimed |
| F (v) | Rules 1 and 2 are both needed. Without 1, a fenced node registers again and v1's slot goes while its handler returns. If a node clears its orphans only when it admits again, a peer's run can wait for ever |
| B | Holds only if roster refreshes are assumed to be in time, which is 2a |
| D | Fails as this note first had it. The rule above holds: 2 runs, a takeover, no assumption about clocks, pauses or handlers. The blocked queue is confirmed |

**What it does not cover.** It has no clock: it shows that the orders between events are enough and
that each is needed, not that `L/10 + G − s` delivers them. It takes the verdict on an owner, the
roster's read and its write as one step, so F's rule 3 is unchecked. Nor does it have a capacity above
1, a shutdown, or runs that skip the queue. PR b2 tests these (§7).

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

## 5. Recommendation

**A and C now, F before the release, not D or E.** A is done (PR 139); C and F are §7's PRs a and b2.
This departs from "A and B now, D with the queue rework". B's node half stops healthy runs, and its
peer half leaves 2a and 2d. F reaches the same ordering by removing the second deadline. D buys
non-interleaving at the price of a queue that can stop, which no consumer has asked for.

| PR | Contents | Layout | The model should show, before it is built |
|---|---|---|---|
| 139, merged | A: README, `Config.Queues`' comment, the base RFC's sentence, the reference's list of cases | none | R1 always: entries ≤ capacity. Traces 2a–2d stay reachable, so the text is not too strong |
| a | C (the `until` check at dispatch waits for decision 6) | none | Nothing of the protocol changes |
| b1 | A `Start` ends with its node's registration | none | What it leaves behind is modelled already, as a crash. What its caller is told is not: `fsm.tla` needs a step for it, held to `StartToldTheTruth`. Once the manifest's create may have been sent, any answer but `StartUnknownError` must fail |
| b2 | F with its three rules | 1017 | (i) With clocks within `s`, handlers returning within the bound and no pause: executing handlers ≤ capacity. (ii) Drop each assumption in turn, one process per `NodeID` and no operator's edit included: a counterexample appears. (iii) An entry of a live registration is dropped only by its own node. (iv) Every entry with no run behind it goes eventually. (v) Without rule 1, (i) fails; without rule 2, (iv) fails |
| – | D, if ever wanted | with F | With entries kept from admission to FINISH: distinct begun, unfinished runs ≤ capacity with no clock assumption; and the stuck run that blocks the queue |
| – | E, if ever wanted | roster made permanent | At capacity 1, a resource that keeps the highest number accepts no write from an earlier admission after a later one's |

## 6. Consumers

| Under | A consumer must |
|---|---|
| every option | return promptly when the context ends; not use a queue as a mutex; pass `FencingToken` to anything that must refuse a superseded executor of the same run |
| C, F | also keep that return within `DrainTimeout`, and alert on the overrun metric |
| D | also watch for an admitted run that cannot proceed, and settle it |
| E | also store the highest number in the resource and compare it in the same write |

**The README paragraph** is as PR 139 merged it.

**After PR b2** its list of cases on object storage gives way to:

> On the object storage backend, no more than that many handlers execute at once as long as each
> returns within `DrainTimeout` of its context ending, and nodes' clocks agree to within a tenth of
> `LeaseTimeout`. A paused or suspended process can still exceed it.

## 7. Implementation plan

Three stacked draft PRs on the chain, after PR 126's branch. **Neither starts before PR 111's fix has
been merged up the chain and the lead has named the new base.**

### PR a: `DrainTimeout` and the overrun report

**It goes first and alone.** It needs nothing of F, changes no layout and sends no request. On today's
layout it already shows an overlap that nothing counts: trace 2b.

- `Config.DrainTimeout`, default 10 s, negative refused by `New`. For now it says only when to report.
- **Only runs admitted to a queue are reported**, by `queueGated`, as only they hold a slot. A run with
  no queue, or one that skips its queue, is unaffected by this report and by F's drain time.
- **The clock starts when the run is stopped** (`runCtx` ends: `ErrLeaseLost` or `ErrShutdown`), and
  the report is due if its goroutine has not returned `DrainTimeout` later. After that point nothing
  of the run should be executing, finalizers included. **An operator's cancel does not start it:**
  the finalizers run on after one, for minutes by design.
- **The report:** one Error log with the run's `fsm` group, the cause and the queue; a counter,
  `fsm.run.overruns`; and a gauge of the overrun runs that have still not returned,
  `fsm.run.overrunning`. The gauge is what an alert needs, since a stuck handler reports once. An Info
  line when one returns says how long it took. It never ends the process.
- **BoltDB:** the same code, for a shutdown only, as no lease is lost there.
- **Tests, each with a control:** a handler that ignores a lost lease and one that ignores a shutdown
  are reported once, and the gauge falls when they return; a prompt handler, a run that finishes, and a
  cancelled run in a long finalizer are not, nor is a run with no queue that ignores its context. Both
  backends where they apply.

**A handler with no queue that takes minutes to return** is as it is today. PR 121 *(chain)* ends its
context at 0.9 `L` after the last acknowledged renewal's sending. A peer may take the run once the
record has expired, a tenth of `L` later, and runs the transition again **while the first handler is
still returning**. The old one can record nothing. This is at-least-once execution: what it does outside
is refused only by a resource that checks `FencingToken`. Its own node does not run it again until its
goroutine has returned.

### PR b1: a `Start` that ends with its node's registration

**A `Start` inside a handler does not end with the handler's context.** `record` drops the cancellation,
so that a write under way is finished. On the chain it is bounded by its own limits: one `L` for the
writes together, then about 30 s to settle them, as the README says. That is about 60 s at the defaults,
and it is spent exactly when storage does not answer, which is also what makes a registration lapse. A
drain time of 10 s does not cover it, and one that did would keep every crashed node's slots for a
minute.

So the `Start` has to end sooner, and `DrainTimeout` need not count it: **a `Start` under way ends
when the registration it captured ends.** An owned one's run would belong to a dead registration in
any case; a queued one's would not, and loses a START that might have gone through. It has to note the
registration as well, which today only an owned one does. The registration carries a context that
`loseRegistration` ends, and the writes and their settling run under it. The caller gets an error it
already knows: `StartUnknownError` if the manifest's create was sent, else the one that says the
resource may stay locked, which the claim scan aborts after two `L`. A lease lost alone does not end a
`Start`: the node is alive, and F keeps the slot until the handler returns.

- **Tests, each with a control:** a child's lock, event and manifest create, each held unanswered while
  the registration lapses: the `Start` returns, with the error its step calls for, and no later write is
  sent. The slot is not freed before the handler has returned. A `Start` whose registration stays is held
  as it is today.
- **What stays unbounded** is the library's own write after a handler has returned, a COMPLETE say, which
  has no limit of its own. No handler is executing then, so capacity is not exceeded. The report's log
  line says which of the two a run is in.
- **To check while building it:** every other library call a handler can make must end with the context it
  is given (`Wait`, `Cancel`, a signal's `Send`).

### PR b2: option F

- **Layout.** `QueueJob`: add `owner_epoch` and `drain`, milliseconds, from the owner's
  `DrainTimeout`; reserve `heartbeat`. `storageGeneration` 1017 if still free when the branch
  is cut, and named in the PR as the template asks.
- **When an entry may be dropped**, as one pure function of the entry, the owner's record and the time:
  a later epoch, at once; fenced at the entry's epoch, once the time is past `expiry + drain`; anything
  else, never. An owner expired and not fenced is fenced first, by `judge`. A clean `Close` has no
  handler left, so `fenceSelf` writes expiry 0, as the gravestone procedure does, and an entry it could
  not remove goes at once.
- **`drain` is on the entry, not in the node's record** as §4 first had it. It costs no more, and a drain
  time per queue could then be added without another layout change. **Per queue is not built now:**
  `Config.Queues` maps a name to a number, so it needs a second setting, and nothing asks for it yet.
- **Rule 1** in `attemptRegistration`: with an admitted run still returning, wait until `expiry +
  drain`, fenced or not. `returning` stops counting a run one lease after its registration ended;
  that limit must not come before the drain time is over.
- **Rule 2:** every path that gives a slot back (`leaveUnclaimed`, `leaveLost`, `endRelease`,
  `endSettled`, `cleanUpFinished`) hands a removal that failed to one retrier, which keeps the
  admission's identity and sends it at `releasePace` until it is answered. The identity is recorded
  before the write that adds the entry, so no entry of a live process is without one.
- **Rule 3:** the mutator returns `errOwnerUnjudged`, and `admit` judges and tries again. Verdicts
  are the claim pass's own. A verdict has to carry the expiry, where today's is a yes or no.
- **Removed:** `heartbeatQueues`, `renewAdmissions`, `readmit` and what serves only them, with the
  metrics `fsm.queue.unadmitted`, `fsm.queue.admissions.lost` and `fsm.queue.readmissions.refused`.
  Dashboards that use them break, so the PR says so.
- **Documents:** PR 139's README text gives way to F's guarantee and its assumptions (§6), and the
  reference, the liveness addendum and CLAUDE.md's map follow.
- **BoltDB:** unchanged. It has no roster and keeps a slot until its run's goroutine returns.
- **A requirement on row 11:** the conversion keeps each roster's capacity and drops its entries. They
  carry no epoch, and the fleet is stopped, so none is live.

| Condition on PR b2 | How it is met; each test has a control |
|---|---|
| The bound | The function above by table, on both sides of `expiry + drain`; then stores over the fake with the owner's record rewritten to a chosen expiry. No sleeps |
| Capacity above 1 | Capacity 2: one dead owner's entry goes and the live one stays; a third run waits |
| Shutdown | Close with handlers returned frees the slots at once; with one still running, only at `expiry + drain` |
| Rule 3 | A request sent while the mutator runs fails the test, with a wire that knows when it does |
| Takeover and a second registration | v1 is taken by a peer while its first node registers again, its old handler returning or not |
| Takeover and an unanswered write | The admission, the removal and the fence, each landed and not landed, each named by its key |
| Rule 2 | Each path's removal unanswered, with the node never admitting to the queue again and a peer's run waiting: the peer is admitted once storage answers |
| A slot held for good | A lease lost alone, a handler that never returns: the slot stays, and PR a's gauge shows it |
| Requests | Asserted on the fake: an idle heartbeat sends none for a queue. Then before and after on a real bucket, from a performance-1x machine in its region: an idle node-minute per occupied queue (12 → 0 expected), a claim, and a pass over a full queue |
| The model | The verification session checks liveness with two runs, and capacity 2, against the branch |

**The measurement needs a bucket and a machine in JP's accounts.** Nothing is created before JP has
agreed to it in this session.

## Not verified

- Nothing was run on a real bucket. The tests behind §2 used the fake, one process and one clock.
- I have not run the model; its results are as PR 144 and the verification session report them. The lead
  has checked the bound's arithmetic; no test has.
- F is a design. Its line count, and the claim that it removes more code than it adds, are estimates.
  Its request count under a full queue is reasoned, not measured.
- How often 2a or 2c happens in production. `fsm.queue.admissions.lost` counts 2a. Nothing counts
  2b, nor 2c unless storage answers again before the node stops.
- Whether 10 s suits a consumer's handlers, which is for the consumer to check. Suspended machines:
  read from Go's runtime, not tried.
