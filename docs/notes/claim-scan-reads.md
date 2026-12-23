# Fewer reads in the claim scan

A design note. Nothing here is built. File and line references are to #148's head, `35d8b22`, the top of
the object backend's open pull requests, because the claim pass on `main` is about to change.

The order of priorities is the owner's: correctness first, then a balance of total requests and latency.

## Recommendation

Build both steps, in this order, once the open chain has merged:

1. **Skip what this node already holds.** The scan does not read the lock or manifest of a run whose lease
   this node has. An idle node on its own then sends 16 requests a minute however many runs it holds, instead
   of 816 with 100 runs. (Runs that accept signals cost 6 more each, before and after.)
2. **Read another live node's run once a minute, not on every pass.** With 10 nodes and 100 runs, the fleet
   sends about 1,420 requests a minute instead of 8,520.

With them, two small fixes found on the way, below: **do not wake the fleet for a run its node already has**,
and **read a full queue's roster once per pass**, not once for each run waiting on it.

None of these changes what a claim may write, what is stored, or the storage generation. A claim still reads the
manifest again inside its conditional write and asks every question there. Skipping a read can therefore
make a node take a run late, never take one it must not.

What it costs:

| | Step 1 | Step 2 |
|---|---|---|
| Runs taken later | none | A run that a **live** node hands back: up to about 80 s instead of 19 s |
| Takeover after a crash | unchanged | unchanged, unless the crashed node had taken the run from a live one within the last minute: up to about 80 s from the last read |
| Damage noticed later | A held run's damaged manifest: before the owner's next write, not within 19 s | Another node's: within about 80 s |

## Today

A claim pass runs every `ClaimInterval`, half the lease timeout: 15 s by default, give or take a quarter. It
also runs shortly after a wakeup (below). It lists the locks of each resource type, then reads **every** lock
and its manifest (`scanLocks`, `resolveLock`, objstore_store.go:1206, :1222), 8 at a time. For each other
node that owns one of those runs it reads that node's record, once per pass (`judge`, objstore_node.go:699).

One idle minute, measured on a real bucket with one node holding 4 runs:

| Request | Count | Grows with |
|---|---|---|
| PUT the node's record | 6 | nodes |
| LIST cancels | 6 | nodes that hold a run |
| LIST locks | 4 | nodes, and resource types |
| GET locks | 16 | every unfinished run, on every node |
| GET manifests | 16 | the same |
| **Total** | **48** | |

For `R` unfinished runs of one type, one listing page, and `F` other nodes that own some of them, a node
sends **`12 + 4 × (1 + 2R + F)`** a minute, or 6 less if it holds no run itself. The fleet sends the sum over
its nodes, so the reads grow with nodes times runs. Two things come on top, and were not in that measurement:

- **a run waiting on a queue** costs one more GET per pass, of the roster (`admitQueued`), one after another;
- **an executing run that accepts signals** costs its node one LIST per heartbeat (`sweepSignals`, signal.go).
  Neither step changes that.

**Wakeups multiply this** (coordinate.go:185-190). A START left unowned, and the return of a queued run, start
a pass on that node. With a live bus, every START and every FINISH that frees a queue slot also start one on
**every** node. Wakeups close together share a pass. A busy fleet can therefore run many more than 4 a minute,
each costing `1 + 2R + F`.

### What the pass's latency bounds

| A run that is waiting because | Is taken within, by default |
|---|---|
| It was queued or started unowned, on this node or with a bus | about 50 ms, plus the pass |
| The same, on another node with no bus | 19 s, plus the pass |
| Its node crashed | 20 to 30 s for the node's lease to run out, then up to 19 s. A queued run waits `DrainTimeout` more |
| A live node handed it back | 19 s, plus the pass |

A round trip took about 15 ms in that measurement: a pass of 7 in sequence took 109 ms. By the code, a pass
takes `1 + 2⌈R/8⌉ + F` of them, and one more for each run waiting on a queue. So 100 held runs take about
0.4 s, and 100 waiting ones about 2 s. That time also holds up cancels and
signals, which the same loop delivers.

## Step 1: skip what this node holds

### The rule

The store remembers each lock it has read: its key, its ETag and what it said. A listing returns each key's
ETag. The scan skips a lock, reading neither it nor its manifest, when **both** hold:

- the listing's ETag is the one remembered, and
- this node holds the lease of the run it names: `leaseHeld` or `leaseExecuting` (`held()`,
  objstore_lease.go:56).

The slots are asked after the listing. An entry whose key is no longer listed is forgotten. A lock taken by a
START here is read once, by the first pass that lists it.

A lock's body names its run and parent, and a version is used once. The same ETag is therefore the same run's
lock, undamaged.

| Slot | Skipped? | Why |
|---|---|---|
| `leaseHeld`: a delayed run, or one claimed and not yet begun | yes | Its manifest is this node's, and a pass can only be refused the slot |
| `leaseExecuting` | yes | The same |
| `leaseClaiming`: a START in flight, or a queued run admitted and not yet claimed | **no** | There may be no manifest yet. A START that never commits has to be found and aborted |
| `leaseUnwinding`, `leaseReleasing`, and both | **no** | The lease is gone. The run may have finished and left its lock |
| None, though the manifest names this node, after a START or claim with an unknown outcome | **no** | Only this node may take it |

**The owner's writes check more.** Today they ask who owns the manifest (`checkFence`, objstore_lease.go:206)
and not whether it is still the manifest of the run they are executing: one whose parent or queue was altered
is written over, and only the scan reports it. Step 1 therefore has every owner's write compare the manifest's
type, id, action, queue form and parent with the run it holds in memory. A mismatch is reported and the run
given up, as for an unusable manifest. It costs no request, and it stops the write, which the scan never did.

### Why no run is lost or run twice

- **Not run twice.** The scan claims nothing for a held run today: `reserve` refuses a slot that is taken,
  before any write (objstore_lease.go:479). Skipping gives the same result without the reads.
- **Not lost.** A run is skipped only while this node has its lease. However that ends, the slot leaves those
  two states and the next pass reads the run.
- **A node that is fenced and does not know it** skips runs a peer may have by now. Every other node still
  reads them, and this one's leases end at its next renewal, or when its registration lapses.

### What the scan did for those runs

| Check | Afterwards |
|---|---|
| The lock is damaged, replaced or names another run | **Still made.** Its ETag changes, so it is read |
| The manifest is unusable | At the owner's next write (`appendMidRun`, objstore_store.go:661), which reports it and gives the run up |
| The manifest's owner fields are invalid | At the owner's next write (`checkFence`, objstore_lease.go:206) |
| The manifest is gone | At the owner's next write. The lease ends, and the scan then aborts the version, as it does now |
| The manifest is not the lock's run: its parent, type, id, action or queue form (`checkLock`, objstore_store.go:391) | At the owner's next write, by the new comparison, before it writes |
| The manifest names a later process of this node id | At the next renewal, 10 s at most |
| A finished run left its lock | Still made: a finished run's lease has ended, so it is not skipped |

The heartbeat's sweeps for lost leases, cancels and signals use the lease table and their own listings, never
the scan. The scan of every other node still makes every check, until step 2.

So damage by hand to the manifest of a run in a long transition is reported when the transition ends, and not
within 19 s. Nothing is written over it, which today holds only for some kinds of damage. An alert on `fsm.object_storage.violations` fires later.

### Before and after

By the formula, for a node on its own:

| Runs held | Requests a minute, today | After | Pass, today | After |
|---|---|---|---|---|
| 1 | 24 | 16 | 50 ms | 15 ms |
| 4 | 48 | 16 | 50 ms | 15 ms |
| 100 | 816 | 16 | 0.4 s | 15 ms |

## Step 2: read other nodes' runs less often

### The options

| Option | Staleness it needs a bound on | A live node's hand-back is found | Verdict |
|---|---|---|---|
| A. A longer `ClaimInterval`, relying on the bus | Everything | At the next pass | Configuration today. It delays crash takeover and every start without a bus as well |
| B. Read only runs whose owner is known to be dead | The owner last read | **Never** | Not correct: such a run could wait for ever |
| **C. B, and read each run at least once in a set time** | The owner last read | Within that time | Recommended |
| D. C, and the bus names the run handed back | The same | At once with a bus, else as C | Later, if hand-backs turn out to matter |

Verdicts within one pass are already shared: `seen` reads each owner's record once. That is F's, and stays.

### The rule

The store also remembers the owner each manifest named, and when it was read. A pass reads a lock only if its
ETag is new. It reads the manifest unless **all** of these hold:

- the lock's ETag is the one remembered;
- the remembered owner is another node, and valid;
- that owner's registration is not dead by its record, read in this pass; and
- the manifest was read less than **two lease timeouts** ago, 60 s by default.

A run last seen with no owner, or with this node as its owner and no slot here, is read on every pass.

The bound is a time and not a number of passes, since wakeups can bring many passes a minute. It is kept per
run, so a pass that fails does not start it again, and a restarted node reads everything.

### Why it is safe

- **What is claimed is unchanged.** The claim's own conditional write reads the manifest and asks again who
  owns it (`claimReserved`, objstore_lease.go:594).
- **A dead owner's runs are found at once.** A registration that is dead stays dead, so the remembered owner is
  enough, and a run that has since been taken from it is read and remembered anew.
- **What can be late** is a run whose remembered owner is alive and no longer has it: that owner handed it back,
  or did and the node that took it then died. It is found within 60 s and one pass, about 80 s.

A live node hands a run back in few cases: it could not resume it (`ForgetRun`, objstore_store.go:1467), its
start or its FINISH could not be recorded, or a claim's outcome was unknown. A clean shutdown is not one: it
fences the node's record, so its runs are found by their dead owner. The case to weigh is the first. During a
rolling deploy, a run the old version cannot read waits up to 80 s for a new node instead of 19 s.

### What is checked less often

For another live node's run: that its manifest is usable, agrees with its lock, and has a valid owner. Each is
made once a minute instead of on every pass. A damaged lock is still seen by its ETag on every pass.

### Before and after

Requests a minute for the whole fleet, by the formula. All runs are held, evenly spread, of one type, and accept no signals. No wakeups.

| Nodes | Runs | Today | Step 1 | Steps 1 and 2 |
|---|---|---|---|---|
| 1 | 1 / 4 / 100 | 24 / 48 / 816 | 16 / 16 / 16 | 16 / 16 / 16 |
| 3 | 1 / 4 / 100 | 68 / 168 / 2,472 | 60 / 136 / 1,672 | 46 / 80 / 272 |
| 10 | 1 / 4 / 100 | 222 / 588 / 8,520 | 214 / 556 / 7,720 | 151 / 304 / 1,420 |

Step 1 helps a small fleet and step 2 a large one. A pass on one of 3 nodes with 100 runs goes from about
0.45 s to 0.3 s with step 1 and to about 0.1 s with both. A waiting run has no owner and is read on every
pass, but only its manifest.

## Two small fixes

**A wakeup that finds nothing.** With a live bus, `record` announces every START as a run to claim
(objstore_store.go:273-277). A run with no queue is normally executed by the node that started it, which has
its lease by then. No other node can take it, yet each one makes a full pass to find that out. The fix is to
announce a START unless this node holds the run's lease as the START returns. A START that lost its lease, to a
shutdown for one, is still announced, and a node that shuts down later announces what it held (`handOver`,
objstore_node.go:798). With 10 nodes and 100 unfinished runs, a START that shares its wakeup with no other costs
the fleet about 2,100 requests today, and would cost none beyond its own.

**A full queue asked again and again.** Each run waiting on a queue reads the roster in its turn, so 100 waiting
runs read a full roster 100 times in one pass. The fix is to remember, for that pass, a queue that was full with
no entry to drop. A slot freed later in the pass is found at the next one, and the FINISH that frees it wakes one.

## With the other work

- **C, an owner that keeps its manifest's ETag:** independent. It saves reads on the owner's writes, and none
  here. If the scan also hands on the ETag of the manifest it has just read, a claim saves one more read. Only
  an ETag read in the same pass may be used for that.
- **A, no history record at FINISH:** no effect.
- **#126, a pass begins after the type that failed:** fits. The skip is inside one type's scan. With it, a
  manifest that storage cannot return no longer fails the scan of the node that holds the run.
- **F, queue entries by registration:** fits. A full queue still asks for each entry's owner, through the same
  `seen`. Where a manifest is no longer read, the owner's record still is, once per pass.

## The TLA+ models

The verification session answered from the specifications and ran nothing. **Neither step needs a change for
safety**: the models force no step, so a node may already pass over any run in any pass. The queue model's
liveness assumes that a claim which stays possible is made in the end, which the 60 s bound provides and option
B would not. The models have no clock, so they say nothing about how late a run is taken, and nothing about
liveness for runs without a queue.

## Decisions for JP

| | Decision | Recommendation | Rests on |
|---|---|---|---|
| 1 | Announce a START only if its node does not hold the run | Yes, first. The smallest change, and it delays no takeover | Reading |
| 2 | Build step 1, with the owner's comparison | Yes, next, as its own pull request | Reading. The counts today are measured, those after are not |
| 3 | Accept that a held run's damaged manifest is reported at the owner's next write | Yes, because that write is then refused | Reading |
| 4 | Build step 2 | Yes, after step 1. It is where a fleet's reads are | Reading. The fleet figures come from the formula alone |
| 5 | How stale another node's run may be | Two lease timeouts, 60 s by default, not a new setting | Judgement. 30 s would double those reads and find a hand-back within about 50 s |
| 6 | Read a full queue's roster once per pass | Yes, with step 2 | Reading |
| 7 | Name a handed-back run on the bus (option D) | Not now | Judgement. How often hand-backs happen is not measured |

## Not verified

- **That the provider's listing gives the same ETag as a read of the object.** Both steps rest on it for their
  saving. If it did not, every lock would be read as today, and nothing would break. It has to be checked on a
  real bucket before step 1 is built.
- Any measurement with more than one node, with 100 runs, or with runs waiting on a queue at that scale. The pass times above are worked out from a 15 ms
  round trip.
- How many passes wakeups cause in a busy fleet.
