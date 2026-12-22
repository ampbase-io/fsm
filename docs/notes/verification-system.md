# Design note: a verification system for the object backend

| | |
|---|---|
| **For** | The owner's request for verification that runs on every pull request and continuously against `main`, with a model of the protocol outside the code |
| **Status** | Design only, for review. No product code |
| **Designed against** | `claude/liveness-row-6b` at `9af3a75`, the newest protocol code (storage generation 1012). `main` was at `077ff5d` |
| **Measured** | 2026-12-22, on a 4-core Linux container with go1.27.5, with throwaway code that is not in this pull request |
| **Not run** | RustFS, MinIO and TLC. The session's permission checks refused to fetch them; see *Not checked* |

## Summary

**Should RustFS replace the in-memory S3? No. But the worry behind the question is right, and the
fake needs fixing now.** At `9af3a75` it differs from Tigris in ways that matter, and in one it is
*stricter* than the real store, which is the direction that hides bugs. RustFS would not have shown
that `DELETE` differs: by published reports it gives the fake's answer there, not Tigris's.

The recommendation is:

1. Hold the fake to **recorded Tigris answers** on every pull request, and ask Tigris again nightly.
2. Add RustFS as a second real server, for the conformance questions first.
3. Keep the fake for simulation, because only an in-process store works with virtual time.

| Layer | Catches | Cannot catch | Order |
|---|---|---|---|
| 0. Conformance of the fake | A store model that lies | Anything about fsm itself | First |
| 1. Bucket checker | Records that contradict each other, above all one that belongs to another run | Two executions of one run, a token that went backwards, lost progress | Second |
| 2. Seeded simulation | Bad interleavings of the real code: crashes, lost answers, late writes | What the fake gets wrong; behaviour outside the scenarios written | Third |
| 3. TLA+ model | A protocol that is wrong however it is coded | Code that does not follow the protocol | Alongside 2 |
| 4. Real bucket | What the provider really does, and what it costs | Rare interleavings | Nightly part after 0; the rest last |

A prototype of layers 1 and 2 already works. It ran three whole `Manager`s in one process, in virtual
time, with faults, and checked the bucket after every request. With an old bug put back (the
unconditional lock delete that `deleteUnchanged` replaced) it reported a live run without its lock in
**28 of 200 seeds**. On the real code it reported nothing in 200.

## JP's question: RustFS or the in-memory S3

### Where the fake is wrong today

`TestBucketAnswers` (#118) and some further questions were asked of the fake at `9af3a75` and of the
Tigris bucket. The other answers agreed.

| Asked | Tigris | Fake at `9af3a75` | Matters? |
|---|---|---|---|
| ETag | MD5 of the body | Key and revision, never repeated | **Yes** |
| PUT `If-Match` with the first ETag, after the body went A, B, A | **200** | 412 | **Yes: the fake is stricter** |
| DELETE `If-Match` with an old ETag, after a delete and a re-create with the same bytes | **204** | 412 | **Yes: the fake is stricter** |
| DELETE `If-Match`, key missing | 404 `NoSuchKey` | 412 | The one caller takes both |
| GET in a bucket that does not exist | 404 `NoSuchBucket` | 404 `NoSuchKey` | Yes: the archive pass rebuilds history only on `NoSuchKey` (`errKeyAbsent`), so no test on the fake can show that it tells the two apart |
| PUT, 1,025-byte key | 200 | 400 | No. fsm refuses it itself |
| PUT `If-Match: *`, key exists | 200 | 412 | No. fsm sends none |
| HEAD | 200 or 404 | 501 | No. fsm sends none |
| Error bodies on 412 | `PreconditionFailed` | Empty | No. fsm reads the status |

**The ETag row is the important one.** On Tigris a compare-and-swap compares *content*. A write sent
long ago lands if the object has since returned to the same bytes. fsm knows this: `clearOwner` raises
`lease_epoch` so that a late claim cannot match, and `deleteUnchanged` is kept off keys whose body can
repeat. But no test on the fake can fail when such a guard is removed.

With a fake changed to MD5 ETags and 404 on DELETE, the root suite passes. One of the fake's own tests
fails (`TestDeleteHonoursIfMatch`). So the fix is cheap. That the suite passes does not mean there is no
bug: an audit found one.

**Since this was measured** (later on 2026-12-22):

- **#118, at `f5d4696`, confirms two rows** in `docs/notes/bucket-answers.md`: the ETag is the MD5 of the
  body, over 400 writes, and a missing bucket is `NoSuchBucket`.
- **#128 audits every `If-Match` request for ETags that come back.** One object is exposed, the queue
  roster. An admission given up on can land after the queue has drained, and put a finished run back on
  it. On a queue of one, the next run then waits up to one lease timeout. Capacity is never exceeded.
- **The fix belongs to #110**: a counter in the roster that every write raises. It was not in #110's
  head, `e677b56`, when this was written.
- **#128 adds `fake.S3.ContentETags`**, off by default, which gives the fake MD5 ETags.

### What RustFS would answer

**This is read from public reports, not measured.** RustFS is Apache-2.0. The latest release is 1.1.0,
of 2026-12-18; the reports below are about 1.0.x or `main`.

| fsm relies on | RustFS, as reported | Source |
|---|---|---|
| PUT `If-None-Match: *`, key exists | 412, also with concurrent writers | [#8614](https://github.com/rustfs/rustfs/issues/8614) |
| PUT `If-Match`, wrong ETag | 412 `PreconditionFailed` | [#9081](https://github.com/rustfs/rustfs/issues/9081) |
| PUT `If-Match`, key never written | 404 `NoSuchKey`, as Tigris | [#9081](https://github.com/rustfs/rustfs/issues/9081) |
| DELETE `If-Match`, key missing | **412 when unversioned. Differs from Tigris, same as the fake** | [torx #40](https://github.com/dotnwat/torx/issues/40) |
| Read after write, unversioned | A third party's chaos tests found every unversioned history on `main` linearizable | [torx #36](https://github.com/dotnwat/torx/issues/36) |
| List after write | 1.0.0 listed writes in flight that later failed: 4 of 26 unversioned trials under faults were not linearizable. None in 10 on `main` | [torx #36](https://github.com/dotnwat/torx/issues/36) |
| Pagination | With `max-keys=1`, 1.0.0 ended a listing after one `prefix/` marker. Closed as fixed | [#8175](https://github.com/rustfs/rustfs/issues/8175) |
| Deletes that survive a crash | Killed mid-delete, it left objects neither listed nor deletable. Closed, with a request to reopen | [#8464](https://github.com/rustfs/rustfs/issues/8464) |
| ETag, key order, `NoSuchBucket`, start-after | No statement found | |

RustFS is therefore a good independent server and a poor authority. Where it and Tigris disagree,
Tigris decides, because that is what fsm is deployed on.

**MinIO: do not adopt it.** Its community repository was [archived on 2026-04-25](https://github.com/minio/minio),
is AGPL-3.0 and publishes no new binaries.

### The lead's view, tested

The view was that the two do different jobs: a real server cannot give a seeded fault schedule, a crash
between two requests, a held request or virtual time, and the fake can.

**Right:** they do different jobs, and the fake must be held to real servers.

**Wrong, or too strong, in four places:**

1. **Most faults do not need the fake.** Lost answers, held requests, late writes and a crash between
   two requests can all be made in the *client's* transport, in front of any server. `formatWire`
   (`objstore_format_test.go`) already does this. What only the in-process store gives is virtual time
   (a socket read is not "durably blocked" for `synctest`, so the clock would stop), a repeatable order,
   and a bucket cheap enough to check after every request.
2. **The fake's trouble is not only that it was wrong before.** It is wrong now, and more strict than
   Tigris where it counts.
3. **Two real servers on every pull request is not possible as stated.** The repository is public, and a
   pull request from a fork gets no secrets, so Tigris cannot be asked there. A committed record of its
   answers can be.
4. **"No run has two owners" is not something a bucket can show.** A manifest has one owner field. Two
   executions are seen by the simulation, which watches the handlers. Some overlap is allowed: see
   layer 2.

### The conformance suite

| Exists | Missing |
|---|---|
| `TestBucketAnswers` (#118): asks one real bucket and logs a tally | It does not run against the fake in CI, and accepts several answers where Tigris gives one |
| `fsmtest/fake/s3_test.go`: the fake's own tests | They assert what we believed, not what a server said |
| `cmd/storageprobe`: exclusivity and listing, from two regions | It needs two processes, so it is not a pull-request check. Its tests run against the fake and prove the probe only |

**Design.** One list of questions, each a function of a client and a prefix that returns an answer
(status, code, and facts such as "same ETag"). The answers are compared with
`fsmtest/fake/testdata/answers-tigris.json`, a committed recording.

| Target | When | A difference |
|---|---|---|
| Fake | Every pull request | Fails, unless listed as deliberate with a reason |
| RustFS, pinned by digest | Every pull request, in a job of its own | Fails, unless listed as a known RustFS difference |
| Tigris | Nightly | Fails: the provider changed, or the recording is wrong |

Questions to add to #118's: the first five rows of the table above, 16 concurrent creates, swaps and
swaps against deletes, and key order over unusual characters. On both Tigris and the fake those races
had exactly one winner in 30 of 30 rounds, and the listing was in byte order.

**#118 will not compile once #111 lands.** Both declare the name `listed` in package `fsm`. One has
to be renamed.

### Should the both-backends suite run on RustFS?

**Nightly, once its time is known. Not on pull requests.** By a scan of the 521 root tests that ran:

| Tests | Count | Test time on the fake |
|---|---|---|
| Both backends, through `runBackends` | 91 | 22 s, BoltDB included |
| Object backend only, using no hook or counter of the fake | at least 88 | 46 s |
| Object backend, using a hook, a counter or its own transport | at most 264 | 51 s |
| No object storage | 78 | 3 s |

The scan follows helpers by name and over-counts the third row. Only the first two rows can move. They
need one change, in `newObjectBackendWithBus` and its twin in `fsmtest`: take the client from the
environment, and give each test its own `Prefix`. Many of them use leases of a few hundred milliseconds,
so a slow server would make them flaky. The time over RustFS is not measured, so no figure is given.

### A fault-injecting proxy

| Can | Cannot |
|---|---|
| Drop, delay, hold or duplicate a request; lose an answer; cut off one node | Virtual time: a 30-second lease takes 30 seconds |
| Run unmodified binaries, and kill a real process | Repeat a run from a seed: the server and the scheduler are outside it |
| Work in front of RustFS or Tigris | See a settled bucket between two requests at low cost |

**Do not build a proxy process.** Write the simulation's fault schedule as an `HTTPClient` for the S3
client, so that it wraps the fake or a real server unchanged. That gives the middle option at no extra
cost. A proxy earns its place only for tests that kill real processes, which the nightly soak could add
later.

## Layer 0 and 1: the bucket checker

**One function reads a whole prefix and returns every violation it finds**, with the keys involved and
the rule's name. It goes in `internal/fsck`, with a small command, `cmd/fsmcheck`, over it.

- **It does not reuse the store's readers.** `lockHolder` and `checkHistoryOf` are what it checks. It
  imports the generated messages and an S3 client, and has its own copy of the key grammar. A test in
  package `fsm` holds that grammar to `runKeys`.
- **It is read-only.** It sends GET and LIST and nothing else, so it can be pointed at a production
  bucket with a read-only key.
- **It never skips a key it does not know.** An unknown prefix or an undecodable body is a violation.

### Two kinds of rule

- **Always**: true after every single write, so any moment may be checked.
- **Settled**: true once every node has stopped and repairs have run. Until then it is only reported.

A listing of a live bucket is not a snapshot. On one, the checker reads the records of each suspected
violation again, and reports it only if the same bytes are there after a wait. In simulation nothing
moves while it reads, so it needs no second look.

### The invariants

"Ref" is `rfc-object-storage-commit-and-discovery-reference.md`, "Live" is
`rfc-addendum-node-liveness.md`. Functions are at `9af3a75`.

**Identity.** Each is checked in both directions, key against body and body against key. This is the
class behind the reviewers' findings.

| # | Rule | Kind | From |
|---|---|---|---|
| I1 | `runs/<v>` decodes, names `v`, and is in a known state | Always | `getManifest`, `checkStatus` |
| I2 | A lock's body names a run; if its key names a version, it is the same one | Always | `lockOwner` |
| I3 | The manifest under a lock's version builds that very lock key | Always | `lockHolder` |
| I4 | An abort record under a lock names the lock's type, id and action | Always | `checkAbortOf` |
| I5 | `start_event_key`, `latest_event_key` and `end_event_key` lie under the run's own event prefix | Always | `finishEventFromManifest` |
| I6 | An event's type, id, action and run version match its key | Always | `checkFinishOf` |
| I7 | The FINISH event a manifest names records the same outcome, state and response | Always | `checkFinishOf` |
| I8 | A history record names its key's run, and the manifest's end event and outcome | Always | `checkHistory`, `checkHistoryOf` |
| I9 | A resource entry's type, id and action are those of the run it names | Always | Ref, invariant S |
| I10 | A link or completion entry under parent `p` names a run whose own parent is `p` | Always | `linkedChildren` |
| I11 | A signal's or cancel's key names a run with a manifest | Settled | `recordSignal`, `requestCancel` |

**Existence**

| # | Rule | Kind | From |
|---|---|---|---|
| E1 | A committed, unfinished run has its lock, and the lock names it | Always | Ref, K |
| E2 | A finished or archived run has its resource entry | Always | Ref, T; `commitFinish` |
| E3 | A finished run has the due marker its `completion_stamp` names | Always | Ref, G; `commitFinish` |
| E4 | A finished run has its FINISH event or its history. An archived one has its history, unless that is past the operator's lifecycle rule | Always | Ref, R; `compactRun` |
| E5 | A marker names a version with something under it | Always | Ref, *Archive*; `archiveRun` |
| E6 | A resource entry names a manifest or compact record, never an abort or nothing | Always | Ref, S |
| E7 | A run with a parent has its link or its completion entry | Always | Ref, D′; `completeChild` |
| E8 | A completion entry names a finished child | Always | Ref, S |
| E9 | An abort record is complete, and has its marker, or its lock, or was collected | Settled | `checkAbort`, `finishAbort` |

**Ownership, queues and generations**

| # | Rule | Kind | From |
|---|---|---|---|
| O1 | `owner_node` and `owner_epoch` are both set or both zero, and `lease_epoch` is in range | Always | `invalidOwnership` |
| O2 | An unfinished run's owner has a node record at that epoch or later | Always | Live, *Ownership*; `fence` |
| O3 | No node record's epoch is above `nodes-epoch` | Always | Live, *Epochs*; `issueEpoch` |
| O4 | Each roster has one entry per run and per admission | Always | Ref, *Queues*; `admit` |
| O5 | A roster has no more entries than its capacity | Reported | `reclaimStaleJobs`: capacity is a soft limit |
| O6 | A roster entry names an unfinished run | Settled | `cleanUpFinished` |
| G1 | `format` exists, is active, and names one generation | Always | `openFormat` |
| G2 | Every manifest, compact record and abort record is of that generation | Always | `checkOwnership`, `checkAbort`, `archiveRun` |

**Orphans, settled only.** A lock over nothing, over an abort or over a finished run. Events, signals or
a cancel left for an archived run. A link to a finished child. The accepted orphans (Ref, *Accepted
orphans*) are counted and never failed: a late event or link of an aborted START, a late FINISH event.

**What it cannot catch:** two executions of one run; a `lease_epoch` or node epoch that went backwards
between two looks; a finished run whose work was wrong; a run that is consistent and stuck. The
simulation compares consecutive states and covers the second.

**Cost.** One LIST per thousand keys, and one GET per object that has a body. That is linear in the
bucket, which is fine for a test prefix. Against a deployed bucket it takes a limit by time or resource.
Expect about 600 lines and as many of tests: each rule needs one bucket built to break only it.

## Layer 2: seeded simulation

**Several `Manager`s in one `synctest` bubble, over one fake, with every request parked until a seeded
driver releases it.** The driver:

1. waits until every goroutine is blocked (`synctest.Wait`);
2. runs the checker's *always* rules;
3. picks a parked request by the seed and gives it a fate: answer, lose the answer, drop, hold and land
   later, or cut its node off for good;
4. if nothing is parked, or by chance, lets virtual time pass.

At the end it stops the nodes, runs the repairs and checks the *settled* rules. Scenarios are small:
starts that contend, a queue, a child, a cancel, a signal, an archive pass.

**A crash is a node cut off from storage.** For the bucket that is exactly a crash. Its goroutines do go
on, as they would in a partition, and a handler may still be running after another node has taken its
run. Ref, invariant E item 5, allows that. So the driver asserts only this:

| Rule | Holds | From |
|---|---|---|
| Once another node has **taken over** a run, no manifest write by its earlier owner is accepted | Always | Ref, E items 2 and 3; `checkFence` |
| Once a node's own deadline has passed unrenewed, nothing more is dispatched under that registration | Always. The deadline is on the node's monotonic clock | Ref, E item 1; Live, *Unrenewed registrations*; #121 |
| By that deadline, the contexts of the runs held under it have ended | Always, in virtual time. In real time the timer can be late | Live, *Unrenewed registrations*; #121 |
| Those contexts ended before a peer fenced the registration | Only while the peer's clock is ahead by less than the allowance, a tenth of `LeaseTimeout` | Live, *Unrenewed registrations* |
| A handler has returned | **Never asserted.** A body may ignore its context, for any length of time | Ref, E item 5 |

**A fence alone refuses no manifest write.** A fenced owner that has not noticed may still record a
transition on a run nobody has taken, and that is correct (Live, *Death*). `checkFence` reads the
manifest, not the node record. An assertion that every write under a fenced epoch is refused would fail
on correct code.

### What the prototype showed

Three nodes, 24 starts, a queue of one, 350 requests a seed. Faults: 4% of answers lost, 4% of requests
dropped, one node cut off in some seeds.

| | Result |
|---|---|
| Time per seed, no checks | about 0.12 s real; 13 to 21 s virtual on average |
| Time per seed, checked after every request | 0.48 s; the checker was naive and reread the whole bucket |
| With `-race` | about 0.6 s unchecked, 3.1 s checked |
| 200 seeds of the real code | No violation; none of the runs waited on was stuck |
| 200 seeds with the unconditional lock delete | 28 seeds with a live run without its lock |

### What blocks determinism

Five seeds were run four times each, so 15 comparisons, with no faults.

| Step | Traces identical |
|---|---|
| The code as it is | 0 of 15 |
| Plus `cryptotest.SetGlobalRandom` and one processor | 0 of 15 |
| Plus the three seams below, on many processors | 3 of 15 |
| Plus the three seams **and** one processor | **15 of 15** |
| The same with faults, 100 seeds twice | 94 to 96 of 100; 89 with more contention |

| Source | Today | Way past it |
|---|---|---|
| Timers, tickers, timeouts | Real time throughout | None needed. `synctest` replaces them |
| Claim, archive and release jitter | `rand.N` in `spread` (`coordinate.go`), which cannot be seeded | **Seam 1:** a random source on the store and `Manager` |
| ULIDs | `ulid.Make` seeds one process-wide source from the clock | **Seam 2:** one mint per node, over that source. `orderedIDs` is nearly it |
| Backoff jitter | `cenkalti/backoff` uses the global source (`expBackoff`, `retry`) | **Seam 3:** no randomization in simulation |
| Clock skew | A bubble has **one** clock, so nodes cannot disagree | **Seam 4, not prototyped:** a `now` on the store, for the wall-clock comparisons (`expired`, `expiryFrom`, stamps, roster heartbeats, ULIDs) |
| Goroutine scheduling | The runtime chooses | One processor; and only one request is released at a time |
| HTTP transport | Sockets are outside the bubble | An `HTTPClient` that calls the fake's handler. The seam exists |
| The SDK's retries | Jitter from `crypto/rand` | A retryer with a fixed delay, set on the injected client |
| Map order | `snapshotOwned`, `byQueue`, `m.running` | Sort where it decides the order of requests |
| `select` with several ready cases | Random in the runtime | No switch for it |

The last two are the likely cause of the 4 to 11% that still differ under faults. **The cause was not
isolated.** Until it is, a failing seed is not certain to fail again, so three things are required:

- the driver writes its decisions and the trace to a file, which a failure uploads;
- replay follows that file by request name, not by drawing from the seed again;
- a test runs 20 seeds twice and reports the share that match, so that it can only improve.

The seams are unexported fields that default to today's behaviour. Nothing in the public API changes.

**What it cannot catch:** what the fake gets wrong, which is why layer 0 comes first; data races, since
one processor hides them, so the ordinary `-race` suite stays; anything no scenario does.

**Cost.** Seams about 100 lines, driver and scenarios about 600.

## Layer 3: a TLA+ model

**Recommendation: TLA+, checked with TLC, written directly and not in PlusCal.**

| | For | Against |
|---|---|---|
| **TLA+** | What was asked for. TLC is exhaustive within bounds and checks liveness. Best documented | Unfamiliar syntax |
| PlusCal | Reads like code; good for a fixed set of sequential processes | Late writes and crashes at any point fight its control flow. Adds generated text to review |
| Quint | Typed, friendlier syntax, good tools; runs on the same semantics | Younger. Another toolchain, for the same model |
| P | Built for communicating state machines, near to code | Explores schedules more than it proves; the simulation already does that on the real code |

### Scope

One resource, in `docs/spec/fsm.tla`. State: the lock, `runs/<v>`, the node records, entry, marker and
history per version, each node's local belief, and **a set of writes in flight**.

- **A compare-and-swap compares values, not revisions.** That is what Tigris does. A model with
  revisions would share the fake's mistake.
- An unanswered write stays in flight and may land at any later step, or never.
- Time is not modelled. A registration may expire at any moment; stopping runs before that is an
  assumption about clocks, which the simulation tests.

| Actions | From |
|---|---|
| Take lock, commit, abort by the starter or a reader, settle, reap | Ref, *Lifecycle*, *START outcomes* |
| Register, renew, expire, fence, crash | Live, *Registration and renewal*, *Death* |
| Claim (read, then write), give back an unanswered claim | Live, *Ownership and takeover* |
| FINISH (records, then flip, then cleanup), unconfirmed FINISH | Ref, *FINISH outcome and recovery* |
| Archive a run, archive an abort | Ref, *Archive* |
| Start on a prefix of another generation | Ref, *The storage format record* |

Queues, children and signals are left out. Each multiplies the states; a queue model is a later file.

### Properties

| Safety | |
|---|---|
| C | A version is committed or aborted at most once, and never both |
| K | An unfinished run holds its lock. So one resource never has two |
| A, O | Finished is final, and the outcome never changes |
| T, G, R | A finished run has its entry; its marker until archived; its FINISH event or history |
| Fencing | After a takeover, no write by the old owner changes the manifest. `lease_epoch` never falls |
| Epochs | A node id never registers twice at one epoch. `fenced` is never cleared within one |
| Format | No write to a prefix of another generation |

| Liveness, if some node stays up and storage answers in the end | |
|---|---|
| Progress | A committed run finishes |
| Release | A resource whose START stopped becomes free |
| Collection | A finished run is archived, and an aborted START collected |

### Bounds

TLC could not be run here, so its time is **not measured**. To size the bounds, an abridged model
(START, abort, claim, fencing, FINISH, archive; no generations, no liveness) was explored by a small
breadth-first program on one core:

| Nodes | Versions | Epochs per node | Lease epochs | Late writes | States | Result |
|---|---|---|---|---|---|---|
| 2 | 2 | 1 | 2 | 0 | 17,707 | Holds |
| 2 | 2 | 2 | 2 | 1 | 921,040 | Holds |
| 2 | 2 | 2 | 3 | 1 | 3,167,334 | Holds |
| 2 | 2 | 2 | 3 | 2 | 10,787,898 | Holds |
| 2 | 3 | 1 | 2 | 0 | 638,357 | Holds |
| 2 | 3 | 2 | 2 | 1 | over 14.9 million | Stopped after 70 s, unfinished |

Three rules were broken on purpose. Deleting a stale lock without writing an abort record is found in 5
steps, and a flip before the resource entry in 4. **The unconditional lock delete is not found with two
versions. It needs three**, and 9 steps. So one configuration is not enough. A pull request runs two:

- 2 nodes, 2 versions, 2 epochs, 1 late write;
- 2 nodes, 3 versions, 1 epoch, no late write.

The job is limited to 5 minutes. Nightly runs three versions with late writes, and liveness, which TLC
checks more slowly and without symmetry.

### Keeping it in step

- Each action names the reference section and the function it models.
- **The spec holds the storage generation it describes, and a Go test fails when `storageGeneration`
  differs.** Every storage change already has to raise that number, so each one forces a look at the spec.
- Each broken rule above stays as a configuration that must fail. A model that cannot fail proves nothing.

### Checking simulation traces against it

**Yes, later.** The simulation already puts every storage request in one order, so a trace is a list of
(node, request, record before, record after). A second spec constrains the model to that list and leaves
local steps free, and TLC says whether any behaviour fits. It is the only link between code and model
that people do not maintain by hand. It needs the model and the simulation first, and a mapping from
records to model values, which is most of the work.

**Cost.** About 400 lines of TLA+ and a CI job with Java and a TLC jar pinned by checksum.

## Layer 4: a real bucket

| Run | How often | Where | Why there |
|---|---|---|---|
| Conformance questions | Nightly | A GitHub runner | Any machine will do. 90 s today |
| Soak: a few `Manager`s, client-side faults, then the checker | Nightly | A GitHub runner | Real time, so 10 minutes and few runs |
| Benchmarks and idle volume | Weekly, and before and after a change of request pattern | A machine in the bucket's region | Latency from elsewhere means nothing |
| `storageprobe` | Weekly, and when the bucket's type changes | Two machines in two regions | It needs both |

- **Credentials** live in a GitHub environment that only `main` may use, for a bucket used for nothing
  else. The key must be able to read the lifecycle configuration: today's was answered 403.
- **Each run has a prefix of its own**, which it empties even when it fails. A sweep removes prefixes
  older than a day.
- **The weekly runs need machines started and destroyed by the workflow**, with a token for the machines
  provider. That is a new credential and an owner's decision.
- A weekly probe result does not approve a deployment bucket. That stays the separate, recorded run
  `CLAUDE.md` describes.

It catches a provider that changed, and cost regressions. It cannot reproduce a rare interleaving.

## When it runs

**Today.** The CI job `go` takes 2 min 22 s to 3 min 13 s, of which `go test -race ./...` is 1 min 52 s
to 2 min 27 s. Here the same command took 2 min 27 s, with 99 s in the root package.

**On a pull request.** New jobs run beside `go`, so the target is that nobody waits more than 5 minutes.

| Job | Content | Time |
|---|---|---|
| `go` | As today, plus the fake against the recorded answers, and the checker at the end of every object-backend test | Some seconds more; to be measured |
| `simulate` | 500 fixed seeds checked, in 4 processes; 20 seeds twice for determinism | About 1 minute, from the figures above, plus the build |
| `spec` | TLC, two configurations | Limited to 5 minutes |
| `rustfs` | Conformance questions | Not measured. Not required to merge until it has been stable for two weeks |

The seeds are fixed, so a pull request does not fail on another's bug.

**Nightly on `main`.** New seeds for an hour, which is about 30,000 at 0.48 s in 4 processes; 1,000
seeds under `-race`; the large TLC configurations; the both-backends suite on RustFS; conformance and
soak on Tigris. A seed that ever failed joins the pull request's list.

**Results.** Issues are disabled on this repository, so a nightly failure cannot open one. The workflow
writes a summary, uploads its files (trace, bucket dump, report) and fails. GitHub's mail for a failed
schedule reaches one person only. A message to a channel, or enabling issues, is the owner's choice.

**Reproducing a failure:**

| Layer | Command |
|---|---|
| Conformance | `go test -run TestAnswers ./fsmtest/fake`, or with the bucket's variable set |
| Checker | `go run ./cmd/fsmcheck -bucket B -prefix P`, or `-dump file` for an uploaded bucket |
| Simulation | `go test -run TestSimulation -sim.seed=N .`, or `-sim.replay=file` |
| Model | `docs/spec/check.sh <configuration>`, which prints the steps |

## Build plan

Each is one pull request, and each new check comes with the bug it catches put back.

| # | Pull request | Size | Needs |
|---|---|---|---|
| **1** | **Make the fake answer as Tigris does**: turn `ContentETags` on by default and correct `TestDeleteHonoursIfMatch`, which pins the old answer; 404 on a conditional DELETE of a missing key; `NoSuchBucket`. The questions of this note as a test over a recorded answer file | About 300 lines, almost all tests | #118, #128, #110's roster counter, and one `listed` renamed |
| 2 | `internal/fsck`: the identity and existence rules, with a broken bucket for each | 600 | Row 6b's records on `main` |
| 3 | The checker at the end of every object-backend test | 50, plus what it finds | 2 |
| 4 | Ownership, queue and orphan rules; `cmd/fsmcheck` | 300 | 2 |
| 5 | The random, ULID and backoff seams | 100 | |
| 6 | The simulation driver, two scenarios, the `simulate` job | 500 | 1, 3, 5 |
| 7 | `docs/spec`: START, abort, claim, fencing, FINISH; the `spec` job; the generation test | 400 | |
| 8 | Nightly workflow: simulation, large TLC, conformance and soak on Tigris | 200 | 1, 4, 6, 7, a bucket and key |
| 9 | The `rustfs` job, then the both-backends suite there nightly | 150 | 1 |
| 10 | The clock seam and skew; cancel, signal, child and archive scenarios | 300 | 6 |
| 11 | Archive, generations and liveness in the model | 200 | 7 |
| 12 | Weekly benchmarks and probe on machines in region | 200 | 8, a machines token |
| 13 | Simulation traces checked against the model | 400 | 6, 11 |

**#1 can land this week if #118, #128 and #110 do.** The root suite already passes over a fake with MD5
ETags and the 404. 5, 7 and 9 do not depend on the checker and can go in parallel. The order differs from
the four layers as proposed in one way: the fake is corrected first, because the checker's tests and the
simulation both stand on it.

## Antithesis

It has no free or open-source tier, by its own FAQ, so nothing here needs it. If bought, it would run
the real binaries and a real S3 server inside a deterministic hypervisor, and search for faults by
itself. It would add what the simulation lacks: true repeatability with no seams, many processors, the
real SDK and network stack, and exploration nobody scripted. The checker and the handler checks would
carry over as its properties, so none of this work would be wasted.

## Not checked

- **RustFS and MinIO were not run.** The Docker registry answered from this container; it was the
  session's permission checks that refused fetching and running the images. Whether RustFS passes the
  questions, `storageprobe` or the suite is unknown, and #9 above begins by finding out.
- **TLC was not run**, for the same reason. The state counts are from an abridged model and say nothing
  about TLC's time.
- **`storageprobe` was not run.** It needs two processes, and two regions to mean anything. The lead's
  runs are in #118's note.
- Tigris was asked from one machine, outside the bucket's region. The questions wrote 284 objects under
  prefixes of their own and deleted them; a listing of each came back empty. No setting was changed.
- The roster exposure on a real bucket. #128 shows it on the fake, and did not send the late write to
  Tigris either.
- Clock skew and held writes in the simulation, and what causes the remaining nondeterminism.
- The size estimates in the plan are judgment, not measurement.
