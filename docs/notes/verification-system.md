# Design note: a verification system for the object backend

| | |
|---|---|
| **For** | The owner's request for verification that runs on every pull request and continuously against `main`, with a model of the protocol outside the code |
| **Status** | Design. Parts 1, 2 and 7 of the build plan are built, in pull requests of their own; the rest is not started. See *Where it stands* |
| **Designed against** | `claude/row-7-claim-scan-order-stacked` at `2d881f2`, the newest protocol code (storage generation 1016). The measurements were made at `9af3a75`, generation 1012 |
| **Measured** | 2026-12-22, on a 4-core Linux container with go1.27.5, with throwaway code that is not in this pull request |
| **Not run** | RustFS and MinIO. The session's permission checks refused to fetch them; see *Not checked* |

## Where it stands, 24 December 2026

| Part of the plan | State |
|---|---|
| 1. The fake answers as Tigris does | Built, in #129. Not merged. #118, the measured answers it is held to, is on `main` |
| 2. The regression corpus | Built, in #130. Not merged. **Its rows are kept there and not here**: it has 44, with 18 defects found in #111, #116, #121 and #143 after the table below was written |
| 7, 12. The model | Built, in #132, #140, #142, #144 and #145, with more than was planned: queues, resume, the queue options and an accepted cancel. Not merged; the stack is based on #126 |
| 3 to 6, 8 to 11, 13 to 15. The checker, the simulation, the nightly and weekly runs, clock skew | **Not started.** What this note says of them is a proposal |

- `main` is at storage generation 1015. #124 to #126, which the rules for START and abort below rest on, are not on it.
- #121 is on `main`, so a node stops its runs before its registration expires (R24).
- #116 replaced `errKeyAbsent`: `getObject` itself takes only `NoSuchKey` for a missing object.
- #143 made a new rule that a checker or simulation has to have: nothing follows a transition until its end is recorded.

## Summary

**Should RustFS replace the in-memory S3? No. But the worry behind the question is right, and the
fake needed fixing first.** At `9af3a75` it differs from Tigris in ways that matter, and in one it is
*stricter* than the real store, which is the direction that hides bugs. RustFS would not have shown
that `DELETE` differs: by published reports it gives the fake's answer there, not Tigris's.

The recommendation is:

1. Hold the fake to **recorded Tigris answers** on every pull request, and ask Tigris again nightly.
2. Measure it against real defects: the regression corpus, bugs of this repository put back. 26 when this was written.
3. Add RustFS as a second real server later, if it proves useful. It blocks nothing.
4. Keep the fake for simulation, because only an in-process store works with virtual time.

| Layer | Catches | Cannot catch | Order |
|---|---|---|---|
| 0. Conformance of the fake | A store model that lies | Anything about fsm itself | First: #129 |
| Regression corpus | A layer that would not have found our own bugs | A kind of bug we have not had | Second |
| 1. Bucket checker | Records that contradict each other, above all one that belongs to another run | Two executions of one run, a run that is stuck, a false answer to a caller | Third |
| 2. Seeded simulation, with progress assertions and an operation record | Bad interleavings of the real code: crashes, lost answers, late writes, stranded runs, false answers | What the fake gets wrong; behaviour outside the scenarios written | Highest priority after those |
| 3. TLA+ model | A protocol that is wrong however it is coded | Code that does not follow the protocol | Alongside 2 |
| 4. Real bucket | What the provider really does, and what it costs | Rare interleavings | Nightly part early; the weekly part last |

**Approved as it stands: the fake.** The review approved correcting the fake against Tigris immediately. That
is #129: MD5 ETags, 404 for a conditional delete of a missing key, `NoSuchBucket`, and the questions as
a test over recorded answers. Nothing in this revision changes it, and it need not wait for this note.

A prototype of layers 1 and 2 already works. It ran three whole `Manager`s in one process, in virtual
time, with faults, and checked the bucket after every request. With an old bug put back (the
unconditional lock delete that `deleteUnchanged` replaced) it reported a live run without its lock in
**28 of 200 seeds**. On the real code it reported nothing in 200.

## JP's question: RustFS or the in-memory S3

### Where the fake was wrong

This is `9af3a75`, before #129.

`TestBucketAnswers` (#118) and some further questions were asked of the fake at `9af3a75` and of the
Tigris bucket. The other answers agreed.

| Asked | Tigris | Fake at `9af3a75` | Matters? |
|---|---|---|---|
| ETag | MD5 of the body | Key and revision, never repeated | **Yes** |
| PUT `If-Match` with the first ETag, after the body went A, B, A | **200** | 412 | **Yes: the fake is stricter** |
| DELETE `If-Match` with an old ETag, after a delete and a re-create with the same bytes | **204** | 412 | **Yes: the fake is stricter** |
| DELETE `If-Match`, key missing | 404 `NoSuchKey` | 412 | The one caller takes both |
| GET in a bucket that does not exist | 404 `NoSuchBucket` | 404 `NoSuchKey` | Yes: the archive pass rebuilds history only on `NoSuchKey`, so no test on the fake can show that it tells the two apart |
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
- **#128 audits every `If-Match` request for ETags that come back.** One object was exposed, the queue
  roster. An admission given up on could land after the queue had drained, and put a finished run back on
  it. On a queue of one, the next run then waited up to one lease timeout. Capacity was never exceeded.
- **#110 closed it, and is on `main`**: every write raises `QueueFile.revision`.
- **#129 corrects the fake** in the rows marked as mattering, and is stacked on #128.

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
`testdata/answers-tigris.json`, a committed recording.

| Target | When | A difference |
|---|---|---|
| Fake | Every pull request | Fails, unless listed as deliberate with a reason |
| RustFS, pinned by digest | Optional. Nightly at first, in a job that blocks nothing | Is reported. It may block once it has found something the other two did not |
| Tigris | Nightly | Fails: the provider changed, or the recording is wrong |

Questions to add to #118's: the first five rows of the table above, 16 concurrent creates, swaps and
swaps against deletes, and key order over unusual characters. On both Tigris and the fake those races
had exactly one winner in 30 of 30 rounds, and the listing was in byte order.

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

### First, what the prefix is

The checker reads `format` before anything else, because three legitimate states are not a format 2
bucket in use. For each it says so and stops, and none is a violation:

| It finds | It answers |
|---|---|
| no key at all | Empty. A worker's first write is the record (`openFormat`), so there is nothing to check |
| no record, and other keys | Not checkable: a format 1 prefix, or a format 2 one that lost its record. A bucket cannot tell the two apart, so this fails only when the caller says the prefix is format 2, as every test does |
| `MIGRATING` | An offline migration is under way. The rules do not hold until its verification has passed (Ref, *Invariants*) |
| `ACTIVE`, of a generation this checker does not know | Not checkable |
| `ACTIVE`, of its own generation | It applies the rules below |

### When a rule applies

"Always" was too strong for many rules. Each now has a condition, taken from the order of writes in the
code at `2d881f2`:

- **Always**: whenever the object itself exists.
- **Once *X***: only when the named write is visible. Before it, the state is legal and the rule is silent.
- **Settled**: after the recovery phase of layer 2, with every node that is still up idle.

| Operation | Order of its writes, at `2d881f2` | In |
|---|---|---|
| First start on a prefix | the format record, before anything else | `openFormat` |
| Register | `nodes-epoch`, then the node's record | `issueEpoch` |
| START | lock; then event and parent link together; then `runs/<v>`, **the commit** | `writeStart` |
| Abort | record in `runs/<v>`, **the commit**; then due marker; then lock delete. The starter's own abort deletes event and link between the last two | `abortStart`, `abortedStart` |
| FINISH | event, resource entry and due marker together; then the flip, **the commit**; then lock delete, cancel sentinel, history, completion entry, link delete, queue slot | `commitFinish`, `cleanUpFinished` |
| Archive | history; completion entry, link delete; signals, cancel, events; then the compact record, **the commit**; then marker delete | `compactRun` |
| Archive of an abort | events and link; then marker delete. The record stays | `archiveAbort` |
| Signal, cancel | read that the run is live; then the write. A signal reads again after it | `recordSignal`, `requestCancel` |

A listing of a live bucket is not a snapshot. On one, the checker reads the records of each suspected
violation again, and reports it only if the same bytes are there after a wait. In simulation nothing
moves while it reads, so it needs no second look.

### The invariants

**Every rule needs two fixtures**: a bucket that breaks only that rule, and a legal bucket caught in the
middle of an operation, on which the checker must report nothing. The names are `<rule>/broken` and
`<rule>/midway`; the tables say what each holds. `<v>` is a run version. "Run" means `runs/<v>` holds a
manifest or a compact record; "abort" means that it holds an abort record.

"Ref" is `rfc-object-storage-commit-and-discovery-reference.md`, "Live" is
`rfc-addendum-node-liveness.md`.

**Identity.** Each is checked in both directions, key against body and body against key. This is the
class behind the reviewers' findings.

| # | Rule | Applies | `broken` | `midway`, legal | From |
|---|---|---|---|---|---|
| I1 | `runs/<v>` decodes, names `v`, and is pending, running, complete, archived or aborted | Always | A manifest that names another version | A prefix with a lock and an event, and no `runs/<v>` yet | `getManifest`, `checkStatus` |
| I2 | A lock's body names a version; if its key names one, it is the same | Always | A stacked lock whose key and body differ | A lock over nothing: a START before its commit | `lockOwner` |
| I3 | The run under a lock's version builds that very lock key | Once `runs/<v>` holds a **run**. An abort record does not keep `queue` and `exclusive`, so its key cannot be rebuilt: I4 applies instead | A lock over another resource's run | A stacked lock over the abort of a queued START | `lockHolder` |
| I4 | The abort under a lock has the type, id and action in the lock's key | Once `runs/<v>` holds an **abort** | A lock over another resource's abort | The abort is written, its marker is not, and the lock stands | `checkAbortOf` |
| I5 | Each event key that `runs/<v>` holds lies under the run's own event prefix | Always, for the fields that are set: a compact record keeps only `end_event_key`, an abort none | A `latest_event_key` under another run | A compact record whose events are gone | `finishEventFromManifest` |
| I6 | An event's id, action and run version match its key | Always | An event filed under another run | A START event with no `runs/<v>` | `eventKey` |
| I6t | An event's type matches its run's. **The key does not hold the type** | Once `runs/<v>` exists | A FINISH event of another type | As I6 | `checkFinishOf` |
| I7 | The FINISH event that the manifest names has its outcome, final state and response | Once the run is `COMPLETE` and that event exists. Of a compact record, the outcome only | A manifest that says success over a FINISH that halted | A FINISH event under a run not yet flipped; or a losing FINISH beside the winner | `checkFinishOf` |
| I8 | A history record names its key's run, and that run is finished with the same end event and outcome | Always. History is written only after the flip | History of a run that is still running | A finished run with no history yet | `checkHistory`, `checkHistoryOf` |
| I9 | A resource entry's type, id and action are its run's | Always | An entry for a run of another action | An entry for a run whose flip has not landed | Ref, S; `commitFinish` |
| I10a | A link under parent `p` names a child that records parent `p` | Once `runs/<v>` exists, as run **or** abort. Before that the child is a START in progress | A link to a child of another parent | **A link whose child has no `runs/<v>` yet** | `linkedChildren`, `writeStart` |
| I10b | The same for a completion entry | Always. It is written after the child's flip | A completion entry under another parent | Link and completion entry both there | `completeChild` |
| I11 | A signal's or cancel's key names a run | Always. Both senders read the run before they write, and `runs/<v>` is never deleted | A signal for a version with no `runs/<v>` | A signal of a run that has finished | `recordSignal`, `requestCancel` |

**Existence**

| # | Rule | Applies | `broken` | `midway`, legal | From |
|---|---|---|---|---|---|
| E1 | An unfinished run's lock exists and names it | Once `runs/<v>` holds an unfinished run | A running run with no lock | A finished run whose lock still stands | Ref, K |
| E2 | A run has its resource entry | Once it is `COMPLETE` or `ARCHIVED` | A complete run with no entry | An unfinished run, its FINISH event written and its entry not | Ref, T; `commitFinish` |
| E3 | A run has the due marker its `completion_stamp` names | While it is `COMPLETE`. The marker goes after the compact record is written | A complete run whose only marker has another stamp | Two markers, one from a FINISH attempt that lost; or a compact record with its marker still there | Ref, G; `compactRun` |
| E4 | A run has its FINISH event or its history | While it is `COMPLETE` | A complete run with neither | A complete run with history, its events already deleted: an archive stopped before the compact record | Ref, R; `compactRun` |
| E4a | A run has its history | Once it is `ARCHIVED`, unless the operator's lifecycle rule has reached it | An archived run, younger than that rule, with no history | An archived run older than that rule | Ref, R |
| E5 | A marker names a version that has a `runs/<v>` | Always. FINISH needs a manifest to begin, and an abort writes its record first | A marker over nothing | A marker over a run that is still live | Ref, *Archive*; `archiveRun` |
| E6 | A resource entry names a run: not an abort, and not nothing | Always | An entry over an abort | An entry over a live run | Ref, S |
| E7 | A run that records a parent has its link or its completion entry | Once `runs/<v>` holds a **run**. An abort keeps its parent field after its link is collected | A running child with neither | **A collected abort: parent recorded, no link** | Ref, D′; `archiveAbort` |
| E8 | A completion entry names a finished child | Always | A completion entry for a running child | A finished child with a link and no entry yet | `completeChild` |
| E9 | An abort is complete: it has a cause, a stamp and a well-formed parent | Always | An abort with no stamp | An abort whose marker is not written yet | `checkAbort` |
| E9a | An abort whose event or link is still there has its marker, or its lock, to have them collected | Reported on a real bucket; settled in simulation, which knows of every late write. **From a bucket alone it looks the same as an accepted orphan** | An abort with an event, and neither marker nor lock | An abort under its lock, with event and link, and no marker | `finishAbort`, `abortedStart` |

**Ownership, queues and generations**

| # | Rule | Applies | `broken` | `midway`, legal | From |
|---|---|---|---|---|---|
| O1 | `owner_node` and `owner_epoch` are both set or both empty, and `lease_epoch` is from 0 to one below the largest `int64` | While `runs/<v>` is unfinished. A compact record has none of the three | An unfinished run at the largest epoch | No owner and `lease_epoch` 3: released | `invalidOwnership`, `clearOwner` |
| O2 | The owner has a node record at that epoch or later | While the run is unfinished and has an owner | An owner with no node record | An owner whose record is fenced, or at a later epoch: not taken over yet | Live, *Ownership*; `fence` |
| O3 | No node record's epoch is above `nodes-epoch` | Once a node record exists | A record above the counter | A counter above every record: an epoch issued and not used | Live, *Epochs*; `issueEpoch` |
| O4 | A roster has one entry per run and per admission | Once the roster exists | One run on it twice | A queued run that is on no roster | Ref, *Queues*; `admit` |
| O5 | A roster has no more entries than its capacity | Reported. An operator may lower the capacity | Three entries, capacity two | Capacity two, two entries, and a third run executing without one | Ref, *Queues* |
| O6 | A roster entry names an unfinished run | Settled, **and once a run has since been admitted through that queue**: stale entries are removed only by a node that uses the queue (`reclaimStaleJobs`) | An entry of a run long finished, on a queue in use | A finished run's entry before its cleanup; or a stale entry on an idle queue | `cleanUpFinished` |
| G1 | `format` is there, active, and of one generation | Once any other key exists, and outside a migration: see the first table | A record of state `UNSPECIFIED` over a used prefix | **An empty prefix; and one in state `MIGRATING`** | `openFormat` |
| G2 | Every manifest, compact record and abort is of that generation | While `format` is `ACTIVE` | One run of another generation | A prefix part way through a migration | `checkOwnership`, `checkAbort`, `archiveRun` |

**Orphans, settled only.** A lock over nothing, an abort or a finished run, if some node that is up scans
its type. Events, signals or a cancel left for an archived run. A link to a finished child. The accepted
orphans (Ref, *Accepted orphans*) are counted and never failed: a late event or link of an aborted START,
a late FINISH event. **That list looks incomplete.** A cancel or a signal whose write lands after its run
was archived is left for good too, and the reference does not name either. This is read from
`requestCancel` and `recordSignal`, not reproduced.

### Between two states

Some rules need the record before a write and the record after it. The simulation applies them to every
write it lets through. A single look at a bucket cannot.

| # | Rule | Until |
|---|---|---|
| C1 | `lease_epoch` never falls | **The run is archived.** The compact record drops the field, so it then reads as 0 |
| C2 | A finished run stays finished with the same outcome, end event and stamp. `COMPLETE` may become `ARCHIVED`, once | For good |
| C3 | An abort never changes, and `runs/<v>` is never deleted | For good |
| C4 | A node record's epoch never falls, and `fenced` is not cleared within one epoch | For good |
| C5 | A roster's `revision` rises with every write (#110) | For good |
| C6 | An archive entry, resource entry, completion entry or history record is never replaced | Its deletion, where that is allowed |

**What the checker cannot catch:** two executions of one run; a finished run whose work was wrong; a run
that is consistent and stuck; an answer to a caller that was false. The next section covers those.

**Cost.** One LIST per thousand keys, and one GET per object that has a body. That is linear in the
bucket, which is fine for a test prefix. Against a deployed bucket it takes a limit by time or resource.
Expect about 700 lines, and more than that of tests for the two fixtures of each rule.

## Layer 2: seeded simulation

**Several `Manager`s in one `synctest` bubble, over one fake, with every request parked until a seeded
driver releases it.** A run has four phases.

**1. Faults.** The driver:

1. waits until every goroutine is blocked (`synctest.Wait`);
2. runs the checker's rules, by their conditions, and the rules between two states;
3. picks a parked request by the seed and gives it a fate: answer, lose the answer, drop, hold and land
   later, or cut its node off for good;
4. if nothing is parked, or by chance, lets virtual time pass.

**2. Recovery, with no faults and no shutdown.** Every held write lands or is dropped, and from then on
storage answers. A node that was cut off stays off, as a crashed one does. **The others stay up**, and
virtual time runs for a fixed bound. Then the progress assertions below are checked, and the settled
rules.

**3. Shutdown.** The surviving nodes shut down one at a time, and the progress assertions hold again for
those that remain. A shutdown first would hide the bugs this is for: it fences the node's registration,
and so frees what the node had stranded.

**4. A new node** starts on what is left, finishes it, and the settled rules are checked once more.

Scenarios are small: starts that contend, a queue, a child, a cancel, a signal, an archive pass. Three
more are needed by the corpus below: **a node that cancels runs of an FSM it has not registered**, one that
starts from each `broken` fixture, and one whose storage expires history.

### Progress assertions

A run is **eligible** if a surviving node has registered its FSM and its queue, its delay has passed, the
run it waits for has finished, and its handlers return.

| # | At the end of recovery | Finds |
|---|---|---|
| P1 | Every eligible run has finished | A lost wakeup, a claim refused for good |
| P2 | Every run whose `Cancel` was accepted has finished, if it is eligible | A sentinel nobody applies |
| P3 | **An unfinished run that names a live owner is held by it.** The node's lease table has the run at the manifest's `lease_epoch` | The stranded cancel of #104 |
| P4 | No unfinished eligible run names a dead owner. If no survivor registers its FSM, a second `Cancel`, sent through any survivor, settles it when it has not started | A dead owner that was never judged |
| P5 | For every resource whose type a survivor scans, a new START succeeds once the earlier run is over | A lock over nothing |
| P6 | One new run through each queue is admitted and finishes | A slot nobody gives back |
| P7 | **By a later bound of its own**: every finished run is compact, every abort is collected, and no marker is left but one that the pass keeps on purpose (`missing`, `unknown`) | An archive pass that stops at one bad record |
| P8 | Once its run has finished, every signal acknowledged **before the finisher began to list the unread ones** is recorded as consumed or discarded. One acknowledged later may be neither, and so may all of them when that listing failed, as below | A marker lost at a takeover. A finisher that lists too little |

**P3 is the one that matters most, and it is not enough by itself.** I put today's #104 case to the code at
`2d881f2`. A cancel's claim is adopted at lease epoch 1, and its second write then lands at epoch 2:

- the manifest names a live owner that holds nothing, and **every bucket rule passes**;
- a peer's claim pass does not take the run, and a peer's cancel returns nil and settles nothing;
- a claim pass on the owner itself takes it back, **if that node registers the FSM**.

So a simulation in which every node registers every FSM heals this and finds nothing. That is why the
scenario with a node that only cancels is required.

**The first bound is for P1 to P6 and P8.** It is a sum of the configuration: twice the lease timeout (when a
START may be aborted), once more for a dead owner, two claim intervals with their jitter, the time the handlers
take, and all of that once for each run ahead in a queue. A bound this long hides delays shorter than it.
The corpus table says which defects that lets through.

**The second bound is for P7 alone**, and is counted from the last FINISH or abort of the recovery:

| Part | Length | From |
|---|---|---|
| Retention | `ArchiveRetention`, and one second because stamps are whole seconds | `runArchive` |
| Waiting for a pass | up to 1.25 × `ArchiveInterval`. The timer has a quarter of jitter each way, and starts again when a pass **ends** | `archive`, `withJitter` |
| The pass | up to one `ArchiveInterval`, and the page it is on | `archivePass.spent` |
| How many passes | one for each `archivePassLimit` (10,000) of due markers, rounded up, and one more: a pass takes its cutoff as it begins, and leaves a marker it contended for to the next | `runArchive`, `archiveContended` |

So with few runs it is `ArchiveRetention` + 1 s + 2 × (2.25 × `ArchiveInterval`). It holds only if a surviving
node has archiving on. The scenario sets retention **longer than the first bound**, so that P1 to P6 look at
runs before their events are gone, and short enough that virtual time stays cheap: the defaults are 7 days
and 10 minutes. A unit test, not the simulation, covers more than 10,000 markers.

### Decided: a signal accepted as its run finishes

The finisher lists the unread signals, then writes its FINISH. A signal accepted between the two is
acknowledged, never read and never listed. A throwaway test with a barrier at that point reproduced it at
`2d881f2` on both backends:

| | BoltDB | Object storage |
|---|---|---|
| The sender is told | the signal's id, and no error | the same |
| `discarded_signals` | does not name it | does not name it |
| Left behind | the SIGNAL event, until the run is archived. The pending entry is deleted with the FINISH | the SIGNAL event and the marker, until the run is archived |

`rfc-addendum-signals.md` allows this: "The list is best effort: a signal accepted in the moment the run
finishes may be discarded without being listed." The README and `event.proto` say the same.

**The owner's decision, 22 December 2026: narrow P8 to that contract, and change no code.** The addendum's
next sentence was false in the same race ("A run canceled before it executes lists every signal sent to
it"), and is corrected in a pull request of its own. Not taken:

| Option | Why it was on the table | What it would cost |
|---|---|---|
| Make the list exact on BoltDB only: list inside the FINISH transaction | One short scan | The two backends then promise different things |
| Make history exact on object storage: list the markers again after the flip, and write the late ones to history | A marker is written before the sender's last read, so none is missed | One LIST for each finish of an FSM that accepts signals. `History` read at once may not have them, and may name a signal whose sender was refused. The archive pass has to do the same after a crash. A new storage generation |
| Close the door first: mark the manifest as closing, then list, then FINISH | Senders are refused instead of not told | One more manifest write before waiters are released, for each such finish. A run refuses signals while it is not finished yet. A new storage generation |

**The window P8 allows is the documented one, and no wider.**

- It opens when the listing begins **whose result the recorded FINISH carries**, and closes with that
  FINISH. An earlier attempt to finish opens nothing.
- The driver sees it without asking the library: a wrapper round the `Store` stamps each
  `unreadSignalIDs`, and on object storage the request record has its LIST under `signals/<v>/`. For a run
  settled by a cancel on BoltDB, which has neither, it opens when `Cancel` is called.
- A signal whose `SendSignal` returned before the window opened must be consumed or listed. A signal
  whose call was still open then may be either.
- **The checker is tested both ways.** A signal sent inside the window must pass. These must fail: a
  finisher that lists nothing; one that leaves out one signal it found; one that lists as the last
  transition begins, and not after it.

**A listing that fails is excused, and nothing else is.** A finisher that cannot list the unread signals logs a
warning and records its FINISH with an empty list, so every one of them may be missing, however early it was
accepted. The words "in the moment the run finishes" did not cover that. **The owner's decision, 23 December
2026: document the failed listing, no code change.** The addendum, the README and `event.proto` say it since
#131. Not taken: have the finisher try again before it gives up the list, which would hold up every such
FINISH while storage is failing.

Run, and not read, with throwaway tests at `567d7e9`:

| Fault, on object storage | A normal finish | A cancel before the run executes |
|---|---|---|
| The LIST answers 503 twice, then works | Listed | Listed |
| The LIST answers 503 every time | Empty list, one warning; the run finishes | the same |
| The LIST answers 500 every time, or never answers | the same | not run |
| The LIST is refused, 403 | the same, after one attempt | the same, after one attempt |
| The manifest read after the LIST fails every time | the same code; not isolated | Empty list, one warning; the run finishes |

- **The storage client tries three times by default**, with a growing wait, before the finisher sees a failure:
  1.5 to 4 seconds in these runs. A refusal is not retried. `ObjectStorageConfig.Client` may bring another
  retryer.
- **BoltDB does not do the same.** Its listing fails only when the database is closed. The FINISH is then
  refused as well, on both paths, so no list is recorded, empty or not. P8 has no excuse there.
- **P8 excuses a FINISH only when** the request record shows that the LIST under `signals/<v>/`, or the
  manifest read that goes with it, was faulted on every attempt, in the listing whose result that FINISH
  carries. The list must then be empty. A fault that a retry got over, one on any other request, and one on
  the listing of an earlier attempt to finish excuse nothing, and neither does an empty list with no fault.
- The checker is tested on each of those: the first must pass and the others must fail.

**`Cancel` has the same shape, and P8 does not cover it.** Accepted in that window it returns nil and the run
ends as a success. On object storage its sentinel stays until the run is archived; BoltDB keeps nothing.
That is within the contract: the distributed-execution addendum speaks of a cancel that "lost the race
with FINISH", and the caller can see the outcome with `Wait`. A3 allows it.

### The operation record

**A correct bucket does not mean that callers were told the truth.** The simulation wraps the public API
and the handlers, and keeps its own record. It never reads the store. Each entry holds an operation
id, the node, the arguments, the virtual times of call and return, and the answer or error. Handlers
record when each transition was entered and left, with the run and its lease epoch.

| # | Checked against the record | |
|---|---|---|
| A1 | **START outcomes** | *Success*: `runs/<v>` held this run. *`ErrStartAborted`*: it never did, and no handler ran. *`AlreadyRunningError`*: the run it names held that resource at some moment during the call. *`StartUnknownError`*: either. **Any other error: the version never became a run** |
| A2 | **Exclusive admission** | Two runs of one lock key never overlap, from commit to flip. In a queue, more runs than its capacity execute only where the reference allows it: an entry was reclaimed after its heartbeat went stale, and its run went on. The record has to show that |
| A3 | **Cancellation** | After an accepted `Cancel` the run ends canceled with a cause somebody gave, or with an outcome of its own that it reached first. A run settled as never started has no handler entry. Once `Shutdown` has returned, `Cancel`, `SendSignal` and `Start` on that `Manager` are refused and write nothing |
| A4 | **Discovery is complete** | A run that finished before the call began is in `Runs`; one that was active throughout is in `ActiveRuns`; children likewise. The order is right, `WithNewest(n)` gives the newest `n`, and nothing is listed twice. A short answer is never allowed. **An error has to be explained**, as below |
| A5 | **Results survive** | `Wait`, `RunResult` and `History` of a run give one answer from the flip on: on every node, over RPC, before and after archival. It is the outcome and response that the handlers returned. After history has expired `Wait` still gives the outcome |
| A6 | **The right work is done** | A handler gets only runs of its own FSM, with the id they were started with. A transition recorded as complete was entered and returned. No transition begins after the run finished |

**When A4 allows an error.** Allowed without a condition, a query that always failed would pass.

| When | A query must |
|---|---|
| Recovery and after, over valid records | **Succeed, and be complete.** The driver asks every query for every resource and parent, on every surviving node |
| Recovery, from a damaged start | Fail if it has to read the damaged record. **Every query that does not must succeed** |
| While faults are injected | Succeed, unless one of **its own** requests was dropped, cut off or answered with an error. The trace names the operation of each request, so the driver can tell |

The same holds for the rest of the record: in recovery a `Cancel` or a signal for a live run, and a START on a
free resource, must succeed. Three controls prove these are not empty: `Runs`, `ActiveRuns` and `Children`
made to return an error always, each of which has to fail the check.

A1 to A6 are checked for each run by its version, which is unique, so no general linearizability checker
is needed. A2 and A4 compare intervals of virtual time.

**A1 to A6 also run on BoltDB**, with no faults but with restarts, over ids and actions that hold `#`, `/`
and nothing. BoltDB has neither the checker nor the simulation, and four of the defects below were
there.

### Rules for a node that is cut off

**A crash is a node cut off from storage.** For the bucket that is exactly a crash. Its goroutines do go
on, as they would in a partition, and a handler may still be running after another node has taken its
run. Ref, invariant E item 5, allows that. So the driver asserts only this:

| Rule | Holds | From |
|---|---|---|
| Once another node has **taken over** a run, no manifest write by its earlier owner is accepted | Always | Ref, E items 2 and 3; `checkFence` |
| Once a node's own deadline has passed unrenewed, nothing more is dispatched under that registration | Always. The deadline is on the node's monotonic clock | Ref, E item 1; Live, *Unrenewed registrations*; #121 |
| By that deadline, the contexts of the runs held under it have ended | Always, in virtual time. In real time the timer can be late | Live, *Unrenewed registrations*; #121 |
| Those contexts ended before a peer fenced the registration | Only while the peer's clock is ahead by less than the allowance, a tenth of `LeaseTimeout` | Live, *Unrenewed registrations* |
| A handler that returns within the allowance, a tenth of `LeaseTimeout` after its context ended, never overlaps the next execution of its run | While the nodes' clocks agree | Live, *Unrenewed registrations*; #121 |
| Every handler has returned | **Never asserted.** A body may ignore its context, for any length of time | Ref, E item 5 |

**A fence alone refuses no manifest write.** A fenced owner that has not noticed may still record a
transition on a run nobody has taken, and that is correct (Live, *Death*). `checkFence` reads the
manifest, not the node record. An assertion that every write under a fenced epoch is refused would fail
on correct code.

### A rule for late writes

**No conditional write of a claim, a release or an admission is accepted after its sender has decided what
became of it.** The driver holds the write, so it knows. Each such decision in the code (`resolveClaim`,
`clearOwner`, `leaveQueue`) is meant to leave behind an ETag that the late write no longer matches. The rule
finds a guard that is missing at the moment the write lands, whether or not harm follows. It does not
cover renewals or a run's own events, where a late write that lands is correct.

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
isolated.** Until it is, a failing seed is not certain to fail again. So a run is recorded, and a failure
is replayed from the record and not from the seed. A test also runs 20 seeds twice and reports the share
that match, so that it can only improve.

### Replay

A request's name is not enough to replay by: retries and two nodes send the same request at once. The driver
writes one line for each decision, and a failure uploads the file. A line holds:

| Field | Why |
|---|---|
| Sequence number, virtual time | The order, and which timers had fired |
| Node, and the epoch it was registered under | Two registrations of one node id are two senders |
| Operation: the API call's id in the operation record, or the background loop and its pass | Two calls can write one key |
| Step in the operation, and the compare-and-swap round | One claim can write a manifest twice, as in #104 |
| Attempt number | The SDK sends a request again by itself. It numbers the attempts in a header, `Amz-Sdk-Request` |
| Method, key, query, `If-Match` or `If-None-Match` | What was asked, and on what condition |
| Fingerprint: a hash of the row above and the body | The same place in the code can send another body |
| Fate: answered, answer lost, dropped, cut off, or held; for a held one, the line at which it landed | What the driver chose |
| Status and ETag that the fake gave | Whether storage was in the same state |

A line for passing time holds the new time. The file begins with the commit, the scenario, the
configuration, the seed and the toolchain.

**Replay looks up each line's request by node, epoch, operation, step and attempt**, among those parked. It
then compares the fingerprint and, after the answer, status and ETag. **It never takes the nearest match.**
It ends in one of three ways, each with its own exit status:

| Result | Meaning |
|---|---|
| Reproduced | Every line matched, and the same rule failed |
| **Diverged at line *n*** | The request was not there, or differed. It prints the line, what was parked, and the state of the bucket. This says nothing about the bug |
| Not reproduced | Every line matched and no rule failed. The driver or a check is itself not deterministic |

The operation is carried in the request's context, which the injected `HTTPClient` can read. The
11 places in the object backend and the coordinator that start from `context.Background()` have to
pass it on, which is part of the seams. That each request can be matched this way is a design, not something
the prototype did.

The seams are unexported fields that default to today's behaviour. Nothing in the public API changes.

**What it cannot catch:** what the fake gets wrong, which is why layer 0 comes first; data races, since
one processor hides them, so the ordinary `-race` suite stays; anything no scenario does.

**Cost.** Seams about 150 lines; driver, progress assertions, operation record and scenarios about 1,400.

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
| Fencing | After a takeover, no write by the old owner changes the manifest. `lease_epoch` never falls **while the run is not archived**: the compact record drops the field |
| Late claims | A claim's write that lands after its sender decided what became of it changes nothing |
| Epochs | A node id never registers twice at one epoch. `fenced` is never cleared within one |
| Format | No write to a prefix of another generation |

**Liveness needs more than a node that stays up and a store that answers.** With only those two, a run can
wait for ever and the protocol be right. The assumptions, each a named formula in the spec:

| # | Assumption | In TLA+ | Without it |
|---|---|---|---|
| L1 | From some moment on, storage answers every request, and no late write is left | Weak fairness on "answer"; faults are finite | A request parked for ever |
| L2 | **An eligible worker**: some node that has registered the run's FSM and its queue stays up from some moment on | A constant: which node registers what | Nobody may take the run |
| L3 | **Stable ownership**: that node keeps one registration from some moment on, renewed before its deadline | "Eventually always registered", and weak fairness on renewal | It loses its registration between every claim and FINISH |
| L4 | The node keeps scanning, and reaches every lock | Weak fairness on its claim pass, for each lock | One lock is passed over for ever |
| L5 | A claim or a FINISH that is possible again and again succeeds in the end | **Strong fairness** on those compare-and-swaps. Others writing in between turn them off and on, so weak fairness does not hold them | It loses every race |
| L6 | **The handler returns** | Weak fairness on "handler step" | A run that works for ever |

| Liveness | Assumes |
|---|---|
| Progress: a committed run finishes | L1 to L6 |
| Release: a resource whose START stopped becomes free | L1, L3, L4, and a survivor that scans the type |
| Recovery: a run that no process holds becomes claimable by any eligible node | L1, L3, and that dead nodes' records expire |
| Collection: a finished run is archived, and an aborted START collected | L1, and weak fairness on the archive pass |

**Each assumption gets a configuration without it, which must fail.** One that can be dropped with no
failure is either not needed or not modelled.

### Bounds

**The spec has since been written: #132.** TLC finds no violation in the two configurations that a pull request
runs, on 4 cores:

| Configuration | Nodes | Versions | Epochs per node | Lease epochs | Late writes | Distinct states | Time |
|---|---|---|---|---|---|---|---|
| `ownership` | 2 | 1 | 2 | 3 | 2 | 5,592,320 | 2 min |
| `resource` | 2 | 2 | 1 | 2 | 1 | 1,025,865 | 30 s |

Two larger configurations hold as well, for a nightly run. The largest, `wide`, has two versions, two epochs
and three lease epochs, one unanswered write and 289,290,615 states, and took 53 minutes on 16 cores.

**Its first form was wrong, and passed.** It let a node claim a run that it was still starting, which the code
refuses. Two rules broken on purpose, those of #104 and #125, were then found by steps the code cannot take, so
the control failed as it should and showed nothing of the defect. Now each of 18 broken rules has to be found by
the steps of its defect, written down with the Go function behind each, and any others fail the job.

The two in the table take the place of the two proposed below. The rest of this section is how the bounds were first sized,
before TLC could be run. For that, an abridged model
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
steps, and a flip before the resource entry in 4. The abridged model found the unconditional lock delete only
with three versions. The spec finds it with two as a run without its lock, and with three as two runs at once. Proposed then, for a pull request:

- 2 nodes, 2 versions, 2 epochs, 1 late write;
- 2 nodes, 3 versions, 1 epoch, no late write.

**"Holds" above did not cover the late claim of #104 (R9, R10).** In the abridged model a claim sends one
write. In the code a claim that is refused by its own earlier write sends a second. A model written
from the design, and not from the code, will miss the same thing, so the spec's claim has both writes, and
R9 is one of its configurations that must fail.

The job is limited to 5 minutes. Nightly runs three versions with late writes, and liveness, which TLC
checks more slowly and without symmetry.

### Keeping it in step

- Each action names the reference section and the function it models.
- **The spec holds the storage generation it describes, and a Go test fails when `storageGeneration`
  differs.** Every storage change already has to raise that number, so each one forces a look at the spec.
- Each broken rule above stays as a configuration that must fail, by the steps of the defect it stands for. A
  model that cannot fail proves nothing, and neither does one that fails by a step the code cannot take.

### Checking simulation traces against it

**Yes, later.** The simulation already puts every storage request in one order, so a trace is a list of
(node, request, record before, record after). A second spec constrains the model to that list and leaves
local steps free, and TLC says whether any behaviour fits. It is the only link between code and model
that people do not maintain by hand. It needs the model and the simulation first, and a mapping from
records to model values, which is most of the work.

**Cost.** About 750 lines of TLA+ and a CI job with Java and a TLC jar pinned by checksum.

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

## The regression corpus

**Real defects of this repository, put back on purpose, are how this system is measured.** Seeds passed
and states explored say how much was tried. They do not say what would have been found. The corpus is
built straight after the fake, before the checker and the simulation, and each later layer has to catch
its rows.

- Each row is a small edit, kept in `internal/corpus` and compiled over the source with `go test -overlay`.
- **A row passes when the layer named catches it.** An edit that no longer applies fails the plain `go test`.
- On the first day each row's witness is the test named in the table, where there is one. A row's layer is
  a claim until the pull request that builds the layer shows it.

"Layer" uses the rule numbers above. "Damaged start" means a scenario that begins from a checker's
`broken` fixture.

| # | From | Defect | Smallest edit that puts it back | Layer that must catch it | Test today |
|---|---|---|---|---|---|
| R1 | #57, review 6413702342 | A finisher deletes its successor's lock | Drop `IfMatch` in `deleteUnchanged` | E1. **Shown: 28 of 200 seeds. Model: shown in 14 steps** | `TestFinishLeavesSuccessorsLock` |
| R2 | #57, comment 7846031500; closed by #124 | A START that stalled commits after its lock was reaped, beside another run | Skip `createAbort` in `abortStart` | E1, A2. **Model: shown in 8 steps** | `TestStalledStartCannotCommit` |
| R3 | #57, review 6413702342 | A START that cannot read the holder's manifest says `AlreadyRunning` | In `takeLock`, answer `AlreadyRunningError` on any read error | A1, when the holder had finished | `TestTakeLockPropagatesAnUnreadableManifest` |
| R4 | #57, review 6413702342 | A 409 on the lock's delete fails the START | Do not try again after a 409 | **None.** A START may fail, by A1 | `TestStartRetriesALockDeleteRefusedByAConflict` |
| R5 | #57, review 6413702342 | A failed history write keeps the queue slot | Return from `cleanUpFinished` when `writeHistory` fails | **None.** The slot goes stale within the recovery bound | `TestFinishFreesTheQueueSlotWhenHistoryFails` |
| R6 | #96, body | A lock over another resource's run is acted on: the run goes to the wrong FSM, or a START takes the lock | Drop the key comparison in `lockHolder` | A6 and A1, damaged start (I3) | `TestContradictoryLockRunsNoOtherFSM`, `TestContradictoryLockRefusesStart` |
| R7 | #96, body | One manifest that does not decode stops the claims of every other run | Return its error from the scan | P1 for the other runs, damaged start (I1) | `TestClaimScanPassesAnUnusableManifest` |
| R8 | #96, body | A run whose longest key is over 1,024 bytes starts and can never finish | Skip `checkKeysFit` | P1, with a long id in the scenario. **On the fake only**: Tigris took a 1,025-byte key | `TestStartRefusesAnIDItCannotFinish` |
| R9 | #104 | A claim's second write lands after its first was adopted, through the claim pass. The owner is fenced by itself | In `claimReserved`, do not stop at its own earlier write; in `resolveClaim`, adopt any epoch it owns | The late-write rule. **Model: shown in 9 steps.** P3 does not see it: the next claim pass heals it | `TestOutstandingClaimSpoilsNoAdoption`, claim pass |
| R10 | #104 | The same through a cancel's claim: a live node owns a run it does not hold, and no peer may take it | The same edits as R9 | P3, **only with a node that cancels and has not registered the FSM**. The late-write rule | `TestOutstandingClaimSpoilsNoAdoption`, cancel |
| R11 | #104; fixed by #125 | A START that committed reports failure, because another node had taken the run by then | In `occupyVersion`, return the cause unless the manifest names this START's owner | A1. The bucket is right. **Model: shown in 7 steps** | `TestCommittedStartStaysCommitted` |
| R12 | #104 | `Cancel` and `SendSignal` are accepted after `Shutdown` | In `requestCancel` and `recordSignal`, go on when `begin` refuses | A3 | `TestClosedStoreWritesNothing` |
| R13 | #104 | A claim writes the largest `lease_epoch`, which every later read refuses | In `claimable`, compare with the largest number there is | O1, **only from a start one below it**. No run gets there by itself | `TestLastLeaseEpochIsNotClaimed` |
| R14 | #110, comment 5020689381 | A run that loses its registration during a re-admission gives its slot away while it still executes | In `readmit`, drop the `executing` check | A2 | `TestReadmissionMeetsLostLease` |
| R15 | #110, #128 | An admission given up on lands on a roster that has returned to the same bytes | Do not raise `revision` in `casQueue` | The late-write rule; C5. P6 does not see it: the entry goes stale | `TestLateAdmissionCannotLand` (#110), `TestLateAdmissionMeetsADrainedQueue` (#128) |
| R16 | #97, second reviewer | BoltDB: archiving a run deletes the events of one whose id holds the separator | In `runEvents`, yield every key with the prefix, without `isEventUnder` | A5 on BoltDB, with a restart | `TestBoltArchive_LeavesRunsNamedAfterAnother` |
| R17 | #97, second reviewer | BoltDB: a resumed run takes over another run's progress, and skips work | The same edit as R16: one function serves both | A6 on BoltDB, with a restart | `TestBoltResume_FoldsItsOwnEventsAlone` |
| R18 | #97, first reviewer | BoltDB: a run with no FINISH event takes another's history record, and its archive deletes that run's events | In `archivedRun`, take the record found without comparing it, and skip `checkHistory` | **None.** It needs a damaged database, and BoltDB has no checker | `TestBoltArchive_KeepsARunWhoseRecordIsNotIts` |
| R19 | #105 | `WithNewest` gives an older run when a page is out of order past the limit | Stop checking a page at the limit | A4, **only if the fake is given a fault that reorders a page**. No store asked so far does that | `TestRunsNewestUnusableAnswers` |
| R20 | #105 | Two entries of one run each take a place in the limit | Drop the version comparison in `newestEntries` | A4, damaged start. I9 finds the second entry itself | `TestRunsRefusesAnEntryNoRunWrites` |
| R21 | #105 | BoltDB: a malformed event key is logged and skipped, and the answer is short | In `Runs`, pass over a key it cannot read | **None**, as R18 | `TestBoltRunsReturnsAKeyItCannotRead` |
| R22 | #120 | The RPC `Wait` of a halted run answers `Internal` once its history has expired | Return `RunResult`'s not-found as an error | A5, with history that expires | `TestRPCWaitAfterHistoryExpires` |
| R23 | #124, comment 5022363216; fixed by #125 | A stalled START writes again after its abort was collected, and nothing collects what it left | In `abortedStart`, skip `markAbort` and the deletes when a reader wrote the record | E9a, in the simulation | `TestStartResumedAfterItsArchive` |
| R24 | #121, comment 5020953983 | A node registers again at once, and a peer takes a run whose handler is still inside its time to stop | Drop `errRunsReturning` in the registration | The overlap rule for a handler that returns in time | `TestRegistrationWaitsForTheRunsItStopped` |
| R25 | #104, found in its review | A run whose manifest is gone goes on executing | In `Append`, treat a missing manifest as a failure of storage | **None.** Nothing here deletes a manifest, so it needs a start that is damaged while a run executes | `TestMissingManifestStopsTheRun` |
| R26 | #104, found while fixing R9 | A claim adopts an earlier epoch of a lease its node lost track of, and its own write then lands | In `resolveClaim` alone, as R9 | The late-write rule, from a start in which a live node owns a run it has no lease on. **Model: shown in 8 steps** | `TestOutstandingClaimSpoilsNoAdoption`, a lease lost track of |

R9 to R13 came from the reviewer through the lead, and are in no review or comment on #104, so there is no
link to give. Four of them were reproduced at `2d881f2` by throwaway tests before #104 fixed them; #125 fixed
the other, R11.

**Five rows are caught by no proposed layer: R4, R5, R18, R21 and R25.** The tests in the last column are what
holds them today. What else would:

| Row | What would catch it |
|---|---|
| R4 | Seeds whose only fault is the 409 that storage asks callers to retry. There every START must succeed, which is stronger than A1 |
| R5 | A time limit on that one step: the slot is free within one heartbeat of the FINISH. Worth adding for R5 alone |
| R25 | A fault that deletes a manifest under a run. **Not proposed**: no path here deletes one, and the unit test is enough |
| R18, R21 | A checker for BoltDB files. **Not proposed**: BoltDB is one process with transactions, and both need a damaged file. The unit tests are enough |

**Many of the others need something particular in a scenario**, and without it the row is missed with no
sign: a long id (R8), a node that only cancels (R10), a damaged start (R6, R7, R20), a run one below the
largest epoch (R13), a page out of order (R19), history that expires (R22), ids that hold the separator, with a
restart (R16, R17). The corpus job is what keeps those scenarios in place.

## When it runs

**Today.** The CI job `go` takes 2 min 22 s to 3 min 13 s, of which `go test -race ./...` is 1 min 52 s
to 2 min 27 s. Here the same command took 2 min 27 s, with 99 s in the root package.

**On a pull request.** New jobs run beside `go`, so the target is that nobody waits more than 5 minutes.

| Job | Content | Time |
|---|---|---|
| `go` | As today, plus the fake against the recorded answers, and the checker at the end of every object-backend test | Some seconds more; to be measured |
| `simulate` | 500 fixed seeds checked, in 4 processes; 20 seeds twice for determinism | About 1 minute from the figures above, plus the build. **The prototype had no recovery phase and no operation record**, so this is to be measured again |
| `spec` | TLC, two configurations | Limited to 5 minutes |

The seeds are fixed, so a pull request does not fail on another's bug.

**Nightly on `main`.** The regression corpus, every row; new seeds for an hour, which is about 30,000
at 0.48 s in 4 processes; 1,000 seeds under `-race`; the large TLC configurations; conformance and soak on
Tigris. A seed that ever failed joins the pull request's list.

**Results.** Issues are disabled on this repository, so a nightly failure cannot open one. The workflow
writes a summary, uploads its files (trace, bucket dump, report) and fails. GitHub's mail for a failed
schedule reaches one person only. A message to a channel, or enabling issues, is the owner's choice.

**Reproducing a failure:**

| Layer | Command |
|---|---|
| Conformance | `go test -run 'TestFakeAnswersLikeTigris\|TestBucketAnswers' .` (#129), the second with the bucket's variable set |
| Checker | `go run ./cmd/fsmcheck -bucket B -prefix P`, or `-dump file` for an uploaded bucket |
| Simulation | `go test -run TestSimulation -sim.seed=N .`, or `-sim.replay=file` |
| Corpus | One command that takes a row's number, compiles its edit over the source and runs its layer |
| Model | `docs/spec/check.sh <configuration>`, which prints the steps |

## Build plan

Each is one pull request. **From #3 on, each says which corpus rows it now catches, and shows it.**

| # | Pull request | Size | Needs |
|---|---|---|---|
| **1** | **Make the fake answer as Tigris does.** Done: #129. Approved, and not held by this revision | About 1,100 lines, almost all tests and records | #118, #128 |
| **2** | **The regression corpus**: an edit for each fixed row, and the job that compiles each over the source with `go test -overlay` and expects its test to fail. #130, with the 20 rows whose fixes are on `main`. The others join with their fixes | 600 | 1, and the stack to #126 for the other six rows |
| 3 | `internal/fsck`: what the prefix is, then the identity and existence rules, **each with its `broken` and `midway` fixture** | 800 | Row 6b's records on `main` |
| 4 | The checker at the end of every object-backend test | 50, plus what it finds | 3 |
| 5 | The random, ULID and backoff seams, and the operation in each request's context | 150 | |
| **6** | **The simulation**: the four phases, P1 to P3 and P5, the operation record with A1 to A3, the late-write rule, record and replay, the `simulate` job. Two scenarios, and the node that only cancels | 900 | 1, 2, 3, 5 |
| 7 | `docs/spec`: START, abort, claim **with a second write**, fencing, FINISH; the `spec` job; the generation test. #132, with the archive pass as well | 1,000 | The stack to #126, whose generation it describes |
| 8 | Ownership, queue, orphan and between-states rules; `cmd/fsmcheck` | 350 | 3 |
| 9 | The other scenarios: queue, child, signal, archive, damaged start, expired history. P4 and P6 to P8, A4 to A6 | 500 | 6, 8 |
| 10 | The operation record on BoltDB, with restarts, over ids that hold separators | 200 | 9 |
| 11 | Nightly workflow: corpus, simulation, large TLC, conformance and soak on Tigris | 200 | 1, 6, 7, 8, a bucket and key |
| 12 | Liveness with its assumptions, archive and generations in the model | 300 | 7 |
| 13 | The clock seam and skew | 150 | 6 |
| 14 | Weekly benchmarks and probe on machines in region | 200 | 11, a machines token |
| 15 | Simulation traces checked against the model. Deferred, as before | 400 | 6, 12 |
| Optional | RustFS: the conformance questions, then the both-backends suite, nightly. **Blocks nothing until it has been shown useful** | 150 | 1 |

After the fake and the corpus, the simulation comes first: #3 and #5 are there because it needs them, and
#4 costs little on the way. 5 and 7 can start at once.

## Antithesis

It has no free or open-source tier, by its own FAQ, so nothing here needs it. If bought, it would run
the real binaries and a real S3 server inside a deterministic hypervisor, and search for faults by
itself. It would add what the simulation lacks: true repeatability with no seams, many processors, the
real SDK and network stack, and exploration nobody scripted. The checker and the handler checks would
carry over as its properties, so none of this work would be wasted.

## Not checked

- **RustFS and MinIO were not run.** The Docker registry answered from this container; it was the
  session's permission checks that refused fetching and running the images. Whether RustFS passes the
  questions, `storageprobe` or the suite is unknown. The optional pull request begins by finding out.
- The spec beyond its bounds, and liveness.
- **`storageprobe` was not run.** It needs two processes, and two regions to mean anything. The lead's
  runs are in #118's note.
- Tigris was asked from one machine, outside the bucket's region. The questions wrote 284 objects under
  prefixes of their own and deleted them; a listing of each came back empty. No setting was changed.
- The roster exposure, closed since by #110, on a real bucket. #128 showed it on the fake, and did not send the
  late write to Tigris either.
- **The new parts of this revision are designs.** The recovery phase, the progress assertions, the operation
  record and replay by operation were not prototyped. The `broken` and `midway` fixtures were derived by
  reading the code at `2d881f2`; none was built.
- **Of the corpus, only R1 and R2 were shown to be caught by the layer named**, R1 by the prototype and R2
  by the abridged model. #132 since shows R1, R2, R9, R11 and R26 in the spec. The other rows'
  layers are reasoning.
- Clock skew and held writes in the simulation, and what causes the remaining nondeterminism.
- The size estimates in the plan are judgment, not measurement.
