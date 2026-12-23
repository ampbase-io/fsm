# Row 4 design note: the format record and fresh-prefix initialization

|              |                                                                                  |
|--------------|----------------------------------------------------------------------------------|
| **For**      | Row 4 of the [commit and discovery RFC](../rfc-object-storage-commit-and-discovery.md)'s implementation plan; reference section *The storage format record* |
| **Status**   | Implemented by PR 92, merged as `36da872`. Kept as the record of the reasoning; see *Status* below |
| **Read at**  | `main` at `113d4f2`. PR 64 at `a6a4cb5`, PR 54 at `05a26ed`, PR 59 at `14cfaa1`, PR 84 at `1ae069f`, PR 87 at `5e03bba`, PR 89 at `3f35da8`, PR 72 at `02ecb14`, all read-only |

## Status

Checked against `main` at `4c7b964` on 2026-12-23. The rest of the note is as it was written, before
the code. A line that starts "**Now:**" marks a passage `main` no longer matches.

**The ten decisions of §11.** JP's rulings reached this workstream through the lead. PR 92 has no
review by JP on GitHub. The table *Decided on 2026-12-22* is in PR 109's draft of the reference, which
is not merged.

| # | Decided | Recorded in |
|---|---|---|
| 1 | v0.1.x and the record: deferred to row 11. No v0.1.1 is planned; #102 is parked | PR 109, *Decided on 2026-12-22* |
| 2 | A second GET after a listing that is not empty: yes | PR 109, same table |
| 3 | The stopped-fleet precondition: JP's ruling is **not recorded**. The rule itself is in CLAUDE.md and the README; its runbook wording is left to row 11 | PR 109, *Left to row 11's runbook* |
| 4 | A deadline: yes, the longer of the lease timeout and the lease-release timeout | PR 109, same table as 1 |
| 5 | Probe approval of a fresh bucket: **not recorded**; left to row 11 | PR 109, *Left to row 11's runbook* |
| 6 | Removing a mistaken record: **not recorded**; left to row 11 | PR 109, *Left to row 11's runbook* |
| 7 | An exemption for the probe's leftovers: **not recorded**. The code has none (PR 92's body); the order of the probe and the first worker is left to row 11 | PR 109, *Left to row 11's runbook* |
| 8 | Development generations from 1001, 2 reserved for the release: yes | PR 109, same table as 1. The rule is in CLAUDE.md |
| 9 | A pre-release tag on `main`: yes, `v0.2.0-alpha.0`. The tag exists, at `6435a1a` | PR 109, same table as 1 |
| 10 | Export `ErrStorageFormat`: yes. That an empty or unparseable record does not wrap it was decided after that | PR 109, same table as 1; PR 92's body for the second part |

**Where `main` departs from the note**

| Section | The note | `main` |
|---|---|---|
| 7 | Each layout change takes the next number; the second of two open PRs rebases and takes the one after | Generations are assigned in merge order, and a number given to another layout is never reused, unmerged branches included (JP's rule, in PR 115 §3). CLAUDE.md has "never reused". So the numbers have gaps: PR 92 is 1001, PR 96 1002, PR 104 1008, PR 110 1013 |
| 3, 9 | On an empty prefix `New` sends GET, LIST and PUT, and nothing more | The check still does exactly that. Since PR 104 `New` then registers the node, always: 5 more requests on a fresh prefix, 4 at a later start (counted on the fake) |
| 4, 9 | `New` fails within one deadline, 30 s at the defaults | Registration has a second deadline of the same length, after the check's |
| 3 | A lone format 1 lock is safe once row 5 has the legacy-lock rule | Row 5 has no such rule. A lock body it cannot read is reported, counted and left, and it blocks its resource |
| 8 | `lease_expiry` stays in the proto for the migration's reader | PR 104 removed it and reserved field 23. The migration's reader needs its own definition |
| 8, 10 | Format 1 fixtures come from a nested module that requires v0.1.0 | No nested module exists. `testdata/format1.json` holds what a v0.1.0 store wrote |
| 8 | Row 4 corrects the "today's format" wording it makes untrue | CLAUDE.md's probe section and the probe's approval text still say it |
| 8 | RFC passages to amend | Not amended on `main`. PR 109 does it, and is open |
| 9 | PRs 64 and 54 are open | Closed unmerged. PR 104 is row 5 |

"Reference" is `docs/rfc-object-storage-commit-and-discovery-reference.md`. Each claim is marked
**[R]**, by reading, or **[T]**, by a throwaway test: a prototype of the check run with `-race`
against `fake.S3` in a scratch copy, not committed. Nothing here was run against a real bucket.

**What changed in this revision.** The first one followed the RFC: format 2 as a separate store only
tests could reach. JP has since directed, as relayed by the lead, that v0.1.0 is released first and
format 2 is then built in place. This note takes that to mean:

- v0.1.0 is tagged from `main` once rows 1 to 3 are closed out. It is the format 1 release, and
  `release/v0.1` is for its fixes. No further v0.1 release is planned (JP, 2026-12-22).
- After the tag, `main` becomes format 2 in the existing object store, through `New`.
- `main` then cannot run on a format 1 bucket until the migration tool exists. That is accepted.
- The next release, v0.2.0 or later, is format 2. Migration stays offline and in place.

**Summary.** Two findings from the first revision stand and matter most:

1. **The RFC's start-up table needs one more read.** Without it, a worker can take a peer's fresh
   initialization for a format 1 bucket and refuse a correct store (§3).
2. **Initialization is safe only if no format 1 process can write to the prefix**, and an idle
   format 1 fleet leaves no trace (§3). No check in the format 2 worker can establish it.

Going in place adds two:

3. **The cost in tests is small.** With a prototype of the check inside `New`, the whole suite had
   one failure (§6).
4. **After row 4, `main` would write "generation 2" over a layout that is still format 1's.** I
   recommend a development generation that no release accepts (§7).

## 1. The record

| | |
|---|---|
| Key | `format` under the configured prefix: `s.key("format")` (`objstore.go:260`), so `fsm/format` by default (`objstore.go:85`) |
| Body | A protobuf `fsm.v1.StorageFormat` |
| Deleted | Never, by the library or by a worker key |

```protobuf
message StorageFormat {
  enum State {
    STATE_UNSPECIFIED = 0;
    STATE_MIGRATING = 1;
    STATE_ACTIVE = 2;
  }
  int32 generation = 1;  // 2 for the format this RFC defines
  State state = 2;
  string migration = 3;  // the migration that converted the prefix; empty for a fresh one
}
```

- The RFC gives the three fields but not the enum (reference, line 180 on). The zero value has to
  be "unspecified": an empty object parses as a valid message with every field zero, and must be
  refused. **[T]**
- `migration` stays on the record when it goes `ACTIVE`. The lost-activation rule (reference, line
  586) recognizes success by it. A worker does not read it except to print it.
- Unknown fields are ignored. A change a worker must not ignore needs a new `generation`.
- It goes in its own file, `proto/fsm/v1/format.proto`. PR 64 adds its messages at the end of
  `manifest.proto`, where this one would otherwise conflict. The message passes `buf` lint and
  generates with the pinned version. **[T]**
- Every "2" below is the generation the binary runs. Until the release that number is the
  development generation of §7.

| Who | Does what | Built in |
|---|---|---|
| A worker built from `main` | Reads it at start-up; creates `2 / ACTIVE` on an empty prefix, with `If-None-Match: *` | Row 4 |
| `apply` | Creates `2 / MIGRATING`; replaces it with `2 / ACTIVE` under `If-Match`; reads it to resume | Row 11 |
| `inspect`, `verify` | Read it | Row 11 |
| `storageprobe` | Reads the key and sends one conditional delete that cannot match. Never parses the body | On `main` |
| v0.1.x workers | Never write it, and v0.1.0 does not read it. A check is deferred (decision 1, §5) | #102, parked |

**What `main` already assumes. [R]**

| Where | Assumption | Holds? |
|---|---|---|
| `cmd/storageprobe/main.go:116`, `fsmtest/fake/s3.go:269` | `format` is a permanent key. Held equal by `TestPermanentSetIsTheLayouts` | Yes |
| `cmd/storageprobe/protections.go:22` | No expiring lifecycle rule may reach it | Yes |
| `cmd/storageprobe/protections.go:134` | A not-found on it counts as "the worker key can read here", so the probe can approve a bucket before the record exists | Yes; a fresh bucket needs that |
| `fsmtest/fake/s3.go:294` | Any unconditional PUT to it fails the test. Matches `format` as the last part of any key | Yes. It affects one control in §10 |
| `cmd/storageprobe/protections_test.go` `seedFormat` | Seeds the body `"2"` | Not a valid record: it does not parse **[T]**. Harmless, since the probe never parses it |

## 2. The start-up table

A binary supports exactly one format; none chooses at run time (reference, line 1317). "v0.1.x" is
the format 1 release line as v0.1.0 has it, without decision 1. v0.2.0-alpha.0, tagged on `main`
before row 4, has no check either and belongs in that column: neither may share a prefix with a
later version. "`main`" is `main` from row 4 on.

| Record | Prefix | v0.1.x | `main` after row 4 |
|---|---|---|---|
| absent | empty | starts; reads nothing | creates `2 / ACTIVE`, starts |
| absent | holds an object: **every format 1 store in use** | starts; reads nothing | refuses: **A**, after a second read (§3) |
| `2 / ACTIVE` | any | **starts; reads nothing** | starts |
| `2 / MIGRATING` | any | **starts; reads nothing** | refuses: **B** |
| generation 1, any state | any | starts; reads nothing | refuses: **C**. Nothing writes this: format 1 is the absence of a record |
| generation 2, state unspecified or unknown | any | starts; reads nothing | refuses: **C** |
| any other generation, including 0 | any | starts; reads nothing | refuses: **C** |
| body is empty or does not parse | any | starts; reads nothing | refuses: **D** |
| GET fails, other than not-found | not looked at | starts; reads nothing | refuses: **E** |
| absent | LIST fails, or its answer is unusable (§3) | starts; reads nothing | refuses: **E** |
| absent | empty, create fails and the re-read finds nothing | starts; reads nothing | refuses: **E** |

**The rule: v0.1.x and any later version must never run against the same prefix**, at the same
time or in turn, except through the migration.

| Direction | What enforces it |
|---|---|
| A later version on a format 1 prefix with data | The record check: refusal A |
| A later version on a format 1 prefix with no data yet | **Nothing in code** (§3). The operator stops the fleet |
| v0.1.x on a format 2 prefix | **Nothing in v0.1.x.** A store without the check started on an initialized prefix and ran a workflow there to completion **[T]**. The operator's procedure and separate keys are all that enforce it; the check of decision 1 is deferred |

The prefix is listed only when the record is absent.

| | Refusal, with `<p>` the prefix and `<b>` the bucket | Retry helps? |
|---|---|---|
| **A** | `holds objects (first: <key>) and no format record, so this version will not initialize it: it may be a v0.1.x or v0.2.0-alpha.0 store, which this version cannot run, or have lost its record, or hold what something else left there, such as storageprobe's control objects (<p>fsm-probe/) or a console's folder marker (<p>)` | No |
| **B** | `is being converted by migration <id>; finish the migration before starting workers` | Only after activation |
| **C** | `is generation <n>, state <s>; this version runs generation <g> only`, or `is in state <s>; this version runs STATE_ACTIVE only` | No |
| **D** | `cannot establish the storage format of <b>/<p>: the format record is empty`, or `cannot be parsed: <cause>` | Yes |
| **E** | `cannot establish the storage format of <b>/<p>: <request>: <cause>` | Yes |

A to C begin `unsupported storage format: <b>/<p>`.

- **A departs from the RFC's wording**, which has the message say "format 1" (line 198). The worker
  cannot know that, so it names the first key, which lets an operator tell, and what the objects may
  be. It names no migration tool: there is none until row 11.
- **D is an ordinary error. Decided by JP on 2026-12-22.** It was permanent when JP decided
  10. A body that is no format record says nothing about the prefix, just as an unusable listing does
  not: a gateway's error page would have stopped a worker for good. It is still never "no record" and
  never a record to start on. A body that parses with generation 0 is a record, and refused with C.
- A to C wrap one exported error, `ErrStorageFormat`, so a supervisor can tell a permanent refusal
  from an outage, which is worth retrying. `New` returns it from row 4 on (decision 10).

**A worker against partially converted records is refused.** `apply` creates `2 / MIGRATING` before
its first conversion write (reference, step 7), so every partly converted prefix has a record that
gives B. If that record were lost, the prefix still holds objects and gives A. Neither depends on
the other. **[R]**

## 3. Fresh-prefix initialization

```
GET format
  found      -> follow the table
  not found  -> LIST <p>/
    unusable answer    -> refuse E
    no key, more to come -> LIST the next page
    a key    -> GET format again: found -> follow the table; not found -> refuse A
    no key   -> PUT format If-None-Match: *
      accepted      -> start
      anything else -> GET format again: found -> follow the table; not found -> refuse E
```

### What "empty" means

- **One listing of the whole prefix**, not of known sub-prefixes. Anything there refuses,
  including objects fsm did not write. A list of sub-prefixes would miss whatever it left out.
- **The listed prefix ends in a slash**: `s.key("")` gives `fsm/`. Without the slash, `fsm` also
  matches the probe's `fsm-probe/` and the benchmark's `fsm-bench/` and refuses a fresh store.
  **[T]**
- **A page with no key is empty only if it is the last.** A versioned prefix that was emptied can
  answer with pages that hold no key and say there are more. The check follows them to a key or the
  end, inside the deadline. An earlier version of this note refused with E, which would have left an
  emptied bucket unusable.
- **The page size is storage's own.** The RFC asks for `max-keys=1`. A page of one could cost a
  round trip for each delete marker, and reach the deadline on every start.
- **Every page must prove what it is.** The SDK reads any 200, an unrelated document or an empty
  body included, as a page with no key. A page must carry `KeyCount` and `IsTruncated`; the count
  must match its entries, a token must be there exactly when it is truncated, and every key must be
  under the prefix. `Name` and `Prefix`, when present, must be this store's. Anything else refuses
  with E, and so does a page that says there are more where it started. That a real Tigris listing carries `KeyCount` and `IsTruncated` is to be confirmed.
  **Now:** measured on one single-region Tigris bucket, every page carried both (PR 118, open).
- **Every request is leader-routed** (`objstore.go:239`), the LIST included. That LIST sees every
  acknowledged create was measured across two regions once, on one
  bucket since destroyed (reference, line 945).
- **A missing bucket is not an empty prefix.** `getObject` turns every 404 into not-found
  (`objstore.go:327`, `:500`), a missing bucket's included. The LIST then fails and the worker
  refuses with E. **[R]**; the fake has only one bucket and cannot show it.
- A store nested inside another's prefix (`fsm/` and `fsm/staging/`) makes the outer one
  non-empty, so the outer store cannot be initialized second.

### The cases

| Case | Result |
|---|---|
| Two workers, both list empty | One create wins. The other is refused, reads the record, starts. 100 rounds of 8 workers: none refused **[T]** |
| **A peer initializes between this worker's GET and its LIST** | The LIST returns the peer's own `format` record. **The RFC's table, followed literally, refuses a correct store as format 1.** Reproduced; the second GET fixes it **[T]** |
| The create landed, its response was lost | The re-send or the re-read finds `2 / ACTIVE`: success, whoever wrote it. Shown for an answer of 409 and of 500 **[T]** |
| The create was refused, and the winner was not a worker | A 412 is not success. With `MIGRATING` there, re-reading refuses; taking 412 as success starts a worker mid-conversion **[T]** |
| The create failed and the re-read finds nothing | Refuse with E. The create may still land later; the next start finds it or tries again |
| The prefix holds exactly one object | Refused, whatever the object is **[T]** |

The second GET is conclusive. A format 2 process writes nothing before the record exists, and reads
see acknowledged writes. So if the listed key came from format 2, the second GET finds the record.

### The gap between the LIST and the PUT

`If-None-Match` tests one key. It proves no record existed, not that the prefix was still empty.
An object that lands in the gap is not detected: the worker initializes over it and starts, and so
does every later worker **[T]**.

| What lands in the gap | Safe? |
|---|---|
| A peer's record | **Yes.** The create is refused and the record is read |
| A peer's format 2 objects | **Yes.** They follow its record, so the create is refused |
| `apply`'s `MIGRATING` | **Yes.** One create wins; whichever loses stops |
| A format 1 lock only (a START cut off, or a late request) | **Yes**, once row 5 has its legacy-lock rule: the version is aborted and the lock removed |
| **A complete format 1 START** | **No.** Format 2 workers refuse to claim the run, because its manifest has no `generation`. It runs only while its format 1 worker lives. After that it is stranded, and its lock blocks the resource until an operator settles the run |
| Anything else (a stray event, a foreign object) | Harmless to runs; it stays as residue |

**Now:** row 5 landed without a legacy-lock rule, so the lone format 1 lock blocks its resource (*Status*).

Format 2's own runs are not damaged in the unsafe case: each format refuses to start over a lock
the other holds. **[R]**

**The gap is not the real exposure.** The same format 1 START one second after the PUT does the
same damage, and no check at start-up can see it. What makes initialization safe is a
precondition: **no format 1 process can write to the prefix.** Nothing in the library can check it.

**An idle format 1 fleet looks like an empty prefix.** Today's `New` sends no request, and an idle
manager writes nothing: no PUT and no key after 300 ms with a 20 ms heartbeat **[T]**. So a
rolling deploy of a format 2 binary onto a fleet that has not yet run anything initializes format 2
underneath live format 1 workers. The RFC's migration procedure covers buckets with data; it does not
say that an empty one also needs the old fleet stopped. The release runbook must.

**Now:** "today's `New`" is v0.1.x and v0.2.0-alpha.0. `New` on `main` writes the record and registers its node.

Considered and not recommended:

| Idea | Why not |
|---|---|
| List again after the PUT | Moves the gap and does not close it. By then peers may be writing, so the listing would have to judge objects by shape, which the RFC rejects ("Inferring the format from the objects present") |
| Delete the record if the second listing finds something | A worker key may not delete it, and peers may already be running on it |
| Create the record first, then list | An interrupted check leaves a format 1 store marked as format 2 |

### Two consequences

- **The probe can leave a prefix non-empty.** With protections required it writes its control
  objects inside the store's prefix, at `fsm/fsm-probe/<id>/` (`protections.go:108`), and deletes
  them at the end. If it is killed, or a delete is refused, the leftover makes the first worker
  refuse with A. The same happens if a worker starts while the probe runs. The message names the
  key. I recommend no exemption in the check; the runbook says to finish the probe and see
  "0 refused" in its cleanup line first.
- **A wrong `Prefix` now leaves a permanent mark.** Today a mistyped prefix is a silent empty
  store. From row 4 it is a silent empty store with a record no format 2 worker key can delete. The
  worker logs an initialization at Info with the bucket and prefix.

## 4. Where it runs

**In `newObjectStore`, once, after the `objectStore` value is built and before the archive block**
(`objstore.go:211`). The check calls the store's own `getObject` and `putIfAbsent`, plus one new
request, a LIST. It lives in a new file, `objstore_format.go`. There is no second
constructor and no helper to extract, so `objstore.go` gains one call.

| Order in `newObjectStore` | Today | With row 4 | With PR 64 on top |
|---|---|---|---|
| 1 | Validate the config, build the client | same | same |
| 2 | Build the `objectStore` | same | same |
| 3 | | **Format check** | **Format check** |
| 4 | Start the archive loop | Start the archive loop | `startNode`: register, then start the renewal and archive loops |

- **The check precedes every goroutine and every other write.** A refused `New` on a prefix with
  format 1 data sent no PUT and no DELETE **[T]**.
- **It precedes node registration.** `startNode` writes `nodes-epoch` and `nodes/<id>`. In the other
  order a worker makes its own prefix non-empty and then refuses it. PR 64 replaces the archive
  block with `startNode`, so the two changes meet on adjacent lines. This is a requirement on row 5.
- **Not on renewal, and not on re-registration.** PR 64 re-registers a fenced node in the same
  process (`maintainNode`). That is not a start-up and does not read the record.
- **It needs a deadline.** `openStore` passes `context.Background()` (`manager.go:314`), and the
  SDK's default client sets no overall request timeout. `New` sends nothing today, so a hang here
  is a new risk. I would bound the whole check by `max(leaseReleaseTimeout, leaseTimeout)`, as PR 64
  bounds its registration: 30 s at the defaults. With storage that never answers and a lease timeout
  of 1 s, `New` returned an error after 5.0 s **[T]**.
  **Now:** the check is bounded so, and node registration after it has a second bound of the same length.

**When the record changes under a running node, the node does not notice.** The RFC rejects reading
it on every renewal (reference, line 916).

| Change under a running fleet | Running nodes | A node that restarts | What the RFC relies on |
|---|---|---|---|
| `MIGRATING`, or a later generation | Keep writing the format they started with | Refused | Every worker stopped and its key revoked before the first write |
| Deleted | Unaffected | Refused with A, since objects remain | A worker key cannot delete it; the probe checks that |
| Overwritten with something else | Unaffected | Refused | No code path writes it unconditionally; the fake fails a test that does. **A worker key could still do it**, since the provider cannot require a precondition |

Each of these fails closed at the next start. None protects against a node that never restarts.

## 5. Row 4's boundary

**From row 4 on, `New` on the object backend reads the record and creates it on an empty prefix.**

Against an existing format 1 prefix, `main` refuses with A and writes nothing **[T]**. That is
intended, and it lasts until the migration tool lands: a process built from `main` cannot start on
any object bucket in use today. BoltDB is unaffected. Anyone who needs the object backend on real
data uses v0.1.x.

**Decision 1, reshaped: does v0.1.x do anything about the record?** It is now a question about the
release branch only.

| Option | Gains | Costs |
|---|---|---|
| Nothing | v0.1.x behaves exactly as today | A v0.1.x worker started on a format 2 prefix runs there, stopped only by its key |
| **Refuse to start if `format` exists** (recommended) | Enforces the missing direction of §2's rule at every start | One GET at start. Reverses an abandoned idea (reference, line 914) |
| Write a format 1 record | Also closes the idle-fleet hole | Changes what every fleet writes; the migration's create becomes a replace; a missing record still proves nothing about older binaries |

**This changes my earlier recommendation, which was "nothing".** Two reasons:

- v0.1.0 does not exist yet, so the check can be in every v0.1.x worker. It then covers every fleet
  that moves to v0.1.x before the cutover, which the runbook can require. Under the first plan no
  such release was foreseen.
- Two incompatible lines will now be in use together for the whole of the development. The mistake
  it catches, a deployment rolled back by reflex after the cutover, is one the RFC names and leaves
  to credentials.

It should be the smallest form: refuse if the object exists, without parsing it, and **if the read
fails, log and start as today**. Then v0.1.x gains no new way to fail when storage is down. It
belongs in v0.1.0 itself if that does not delay the tag, otherwise in v0.1.1. It does not replace
revoking keys: it acts only at a start, and does nothing about binaries from before v0.1.0.

**Deferred by JP on 2026-12-22.** No v0.1.1 is planned. #102 builds the check and is parked as a
draft, to be taken up again when the migration tool and the cutover (row 11) are designed. It reads
again for up to five seconds before it logs and starts. Failing `New` instead was considered and
dropped: it would stop a fleet whose key is scoped to v0.1's own prefixes and may not read `format`.
Until then only the operator's procedure and separate keys keep a v0.1 worker off a later version's
prefix.

## 6. Existing tests and benchmarks

Measured by putting the prototype check into `newObjectStore` and running every suite with `-race`:
the root module, `fsmtest`, `fsmtest/fake`, `cmd/storageprobe` and `eventbus/nats`. **One test
failed.** Counts below are by grep at `113d4f2`. The four functions that need a real
bucket were not run, as in CI.

| Class | Count | Breaks? | Way through |
|---|---|---|---|
| Tests on an empty fake, the store or manager built first | 118 uses of the lease harness, 10 of `newTestObjectStore`, 18 of `runBackends`, 18 of `newObjectBackend*` | No. The first store initializes; later ones on the same fake read the record | None |
| Absolute request counts | 1: `TestPutIfAbsentRetriesConflict` (`objstore_test.go:113`) wants 3 PUTs | **Yes.** It gets 4 **[T]** | Count from after the store is built, as the other tests do |
| Assertions that become vacuous | 3: `objstore_test.go:60` and `:88` (some PUT was sent), `:205` (some consistent read was sent) | **They still pass, and no longer prove anything**: `New`'s own requests satisfy them | Count from after the store is built. Must be in the same PR, since no failure points at them |
| Counts taken as a difference | 7 before-and-after pairs, in 7 files | No | None |
| Tests that `New` sends nothing | 0 | There are none | — |
| Objects seeded before the first store | 0: nothing in the suite was refused | No | A later test that needs it writes the record first, or builds a store first and seeds after |
| Faults armed before a store is built | None broke | No | A hook set before `New` now sees `format`; match on the key |
| Real-bucket benchmarks and tests | 4 functions, all through `openBenchBucket` | No, by reading. Each run uses a new `fsm-bench/<ulid>/` prefix, so leftovers of an earlier run are not under it. The counts are differences | The sweep now deletes `format` too, so the benchmark key must be allowed to. A worker key is not |
| `storageprobe`'s own tests | 13 places that start a fake | No. The probe never builds a store | None |
| The probe's control objects | 3 kinds, under `<prefix>/fsm-probe/` | Only in use: a leftover blocks a first initialization (§3) | Runbook order |

**`fsmtest`, the harness consumers use.** `NewObjectBackend` starts an empty fake, so its first
manager initializes and later ones read. `RunBackends` needs no change. It does not expose its fake.
A consumer that builds its own fake, which `fsmtest/doc.go:17` invites, can be affected in three
ways: an absolute count from `Puts()` rises by one; objects seeded before `fsm.New` cause refusal A;
and a `Hold` or a fault armed before `fsm.New` can now stop it. The v0.2.0 notes should say so.

So row 4's own cost is four assertions. **Later rows will cost more**, since they change what
existing tests assert about locks, manifests and index entries. That is not measured here.

**Now:** the counts and line numbers here are `113d4f2`'s. PR 92 fixed the four assertions.

## 7. `main` between row 4 and the release

After row 4 alone, a record saying `2 / ACTIVE` sits over format 1's lock bodies, `index/` and
unconditional archive deletes. Each later row changes the layout again. If all of them write
generation 2, a bucket made by `main` halfway through is accepted by the v0.2.0 release, which finds
manifests with no `generation`, finished runs with no resource entry, and nothing to repair them.

**Decision 8: how is a development bucket kept from passing as a real one?**

| Option | A development bucket meets the release | Two development builds of different layouts |
|---|---|---|
| Write 2 from row 4 on | **Accepted, wrongly.** Only a rule in a document prevents it | Accepted, wrongly |
| A `DEVELOPMENT` state | Refused | Accepted, wrongly |
| **A development generation, raised by every layout change** (recommended) | Refused: C | Refused: C |

The recommended form:

- One constant holds the generation the binary runs. During development it starts at **1001** and
  goes up by one in every pull request that changes what is stored. The record and, from row 5, the
  manifest's `generation` both use it.
- **2 is reserved for the release.** The release PR sets the constant to 2 and changes nothing else
  about the format.
- The check needs no special case: a different generation is already refused with C, both ways.
- Two open PRs that both raise it conflict on that line, so the second has to rebase and take the
  next number.
  **Now:** superseded by JP's rule: merge order, and no number reused, unmerged branches included (*Status*).
- A binary with a development generation logs a warning at every start: not a released format, and
  the data cannot be carried forward.
- There is no way to upgrade a development bucket. The migration tool refuses one. Whoever runs
  `main` starts on a fresh prefix after each raise.

Nothing forces the release to set 2. It is an item on row 12's joint approval. Missing it is safe
for existing data, since a migrated bucket would be refused, but a fresh bucket would be initialized
with a number the next release rejects.

Two more facts about the interval:

- **`main` cannot run under format 2's bucket protections until the archive row lands.** Its archive
  still deletes under `runs/`, which a format 2 worker key may not do.
- **Go's version numbers invite a mistake. Decision 9.** After the v0.1.0 tag, an untagged commit on
  `main` gets a version like `v0.1.1-0.<date>-<hash>`, which sorts *below* v0.1.1. A consumer
  testing `main` who runs `go get -u` once v0.1.1 exists moves to the format 1 line, which runs on
  its format 2 prefix (§2). Tagging `main` with a pre-release such as `v0.2.0-alpha.0` straight
  after the branch point makes those versions sort above every v0.1.x, and `@latest` still picks
  v0.1.x. This is from Go's version rules, not tested.

## 8. Consequences for later rows

| Row | Consequence |
|---|---|
| 5 to 9 | Each replaces format 1 behaviour in the store instead of adding a second one, keeps the suite passing on a half-converted layout, and raises the development generation |
| 11, reading | The store stops reading format 1 as the rows land, so the tool needs **its own format 1 reader**: bare-ULID locks, `lease_expiry`, `completed_at`, `history/`. Those manifest fields stay in the proto, unused by the store |
| 11, fixtures | They must be written **by v0.1.0**, not by hand and not by `main`. A module cannot import another version of itself, so this needs a nested module that requires `github.com/ampbase-io/fsm v0.1.0` and dumps the fake's objects to files the tool's tests read |
| Tests of an old binary (reference, line 1205) | They run a format 1 store against a format 2 bucket. They need that same nested module, since `main` no longer has a format 1 store |
| 12 | Shrinks from switching the constructor and deleting a store to removing what is left of format 1 and setting the generation to 2. The joint approval stays, and becomes the release gate |

**Now:** `lease_expiry` is gone from the proto, and there is no nested module (*Status*).

**RFC passages to amend.** Listed only; this PR does not edit the RFC.

| Where | What no longer holds |
|---|---|
| Condensed, line 212 | Rows 2 and 3 "in flight" |
| Condensed, line 228 | Row 12 as "switch to format 2 and delete format 1" |
| Condensed, lines 230 to 231 | "A separate store that only tests can reach, so `main` stays releasable" |
| Condensed, lines 118 to 119; reference, line 543 | "The existing binary (unchanged)": now v0.1.x, and changed only if the deferred check is taken up |
| Reference, lines 197 and 198 | The start-up table: the second GET, and the wording of refusal A |
| Reference, lines 293 and 408 | True only with §3's precondition |
| Reference, line 914 | The abandoned transitional release, if decision 1 is accepted. Line 1326 repeats it |
| Reference, line 1291 | "None begins before this revision is approved": the RFC's status is still Draft |
| Reference, line 1307 | Row 12's description |
| Reference, lines 1314 to 1320 | The whole paragraph: a separate `Store`, the constructor unchanged, every release from `main` being the existing binary. "No binary ever chooses a format at run time" still holds |
| Reference, lines 1322 to 1323 | Whether rows 2 and 3 go on format 1: settled, they do |
| Reference, line 1388 | "Cross-region LIST is still unmeasured", which line 945 contradicts |

**Now:** PR 109 makes these amendments and is not merged. The line numbers are `113d4f2`'s.

`CLAUDE.md` and the probe's approval text (`checks.go:403`) call format 1 "today's format". Row 4
should correct what it makes untrue. CodeQL runs only for `main`, so PRs to `release/v0.1` would not
get it.

**Now:** both still say "today's" format.

## 9. Overlap, cost and consumers

### Open pull requests

By reading each diff. None defines or reads a format record.

| PR | Overlap |
|---|---|
| **64**, node liveness | Defines `nodes-epoch` (`NodeEpoch`) and `nodes/<id>` (`NodeLiveness`), consistent with the RFC's layout and not row 4's. Adds `owner_epoch` as manifest field 32 and no `generation`. Implements the mixed-format design (`EpochOnly`, `CountEpochRuns`) the RFC supersedes. Meets row 4 on adjacent lines of `newObjectStore` (§4) |
| **54**, visibility and round trips | `putIfAbsent` returns an ETag; the check ignores it. Adds `Gets()` and `Lists()` to the fake, which test 13 also wants |
| **59**, concurrent START writes | None. Held by the RFC |
| **84**, **87**, `storageprobe` | None: neither changes what is sent at `format` |
| **72**, **89** | None. PR 72 also creates `docs/notes/` |

**Now:** 72, 84 and 89 are merged, 64 and 54 closed unmerged, 59 and 87 open. Row 5 is PR 104, merged.

Ownership is as the RFC has it (reference, line 1383): this workstream defines `StorageFormat`;
liveness proposes the lock message, the manifest's `generation`, the ownership fields and the
admission identity. The record's `generation` and the manifest's should share a name, a type and
§7's constant.

### Request cost at start-up

With no faults. `New` on the object backend sends nothing before row 4 **[T]**. The requests are
sequential, so the count is also the round trips.

| State | GET | LIST | PUT | Total |
|---|---|---|---|---|
| BoltDB | 0 | 0 | 0 | **0** |
| v0.1.x as it stands | 0 | 0 | 0 | **0** |
| v0.1.x with the deferred check (#102) | 1 | 0 | 0 | **1** |
| `main`, `ACTIVE`: every start but the first | 1 | 0 | 0 | **1** |
| `main`, record present and refused | 1 | 0 | 0 | **1** |
| `main`, fresh prefix, the winner **[T]** | 1 | 1 | 1 | **3** |
| `main`, fresh prefix, lost at the create | 2 | 1 | 1 | **4** |
| `main`, fresh prefix, a peer's record seen by the LIST | 2 | 1 | 0 | **3** |
| `main`, a format 1 prefix with data | 2 | 1 | 0 | **3** |
| `main`, *n* empty listing pages first | as above | + *n* | as above | **+ *n*** |

None grows with the bucket. Under faults the SDK makes up to 3 attempts at a request, and
`putConditional` re-sends a 409 up to 5 times (`objstore.go:376`). A real-bucket measurement is owed
with the code.

**Now:** this counts the check alone. Node registration adds 4 or 5 requests to every start (*Status*).

### What consumers meet at the format 2 release

Three changes to `fsm.New` on the object backend, now certain:

- It sends requests, so it takes at least a round trip.
- It can fail because storage is down or its key is not yet in effect. Before, that showed only at
  the first operation.
- It can take up to the deadline, 30 s at the defaults, before it fails.
  **Now:** up to two such deadlines, one for the check and one for node registration.

**The lead's reading of `ampbase-io/ampbase`**, which this session has no access to: three
production call sites of `fsm.New` (`internal/jobs/manager.go:124`,
`internal/console/rollout_manager.go:150`, `internal/configstore/configstoretest/deploys.go:30`),
each returning the error to its caller. It pins fsm at a pseudo-version of 2026-11-25; fsm has no
tags.

What follows for it: move that pin to v0.1.0 and hold it on v0.1.x until the migration. Moved to
`main` after row 4 instead, it would refuse to start on its existing buckets. That is an outage, not
a loss of data.

## 10. Tests the implementation will carry

Object backend only, against `fake.S3`: BoltDB has no format. Each control is the rule reverted in
the editor, the test seen failing, and the rule restored. All go through `New` or `newObjectStore`.
Numbers 1 to 13 and 15 are as in the first revision. 14 is replaced.

| # | Test | Control |
|---|---|---|
| 1 | Every "`main`" row of §2, asserting the refusal and that nothing was written | Drop the state check; drop the generation check |
| 2 | An empty body and a body that does not parse | Give `ACTIVE` the enum's zero value; ignore the parse error |
| 3 | Two workers held at the create on an empty prefix: one record, both start | Treat a refused create as a failure |
| 4 | A peer initializes between the GET and the LIST: this worker starts | Remove the second GET |
| 5 | The create loses to `MIGRATING`: this worker refuses | Take 412 as success |
| 6 | The create lands and its response is lost, as 409 and as 500: starts, one record. The create fails and nothing is there: refuses with E | Return the create's error without re-reading; start without a record |
| 7 | One object anywhere under the prefix, for each known sub-prefix and an unknown one: never initialized, and the message names it | Create without the emptiness check |
| 8 | Objects at `fsm-probe/` and `fsm-bench/`: `fsm/` still initializes | List without the trailing slash |
| 9 | Empty pages marked truncated are followed, to a key and to an empty end. A truncated page with no token, and an unusable page, refuse with E, on the first page and on a later one | Look only at the first page; drop each rule of a usable page |
| 10 | GET fails; LIST fails; storage never answers: `New` returns E, within the deadline | Treat a failed GET as absent; treat a failed LIST as empty; remove the deadline |
| 11 | A refused `New` leaves no archive loop and no object | Start the archive loop before the check |
| 12 | The record is created conditionally, and all requests are leader-routed | Create unconditionally; drop the routing option from the LIST |
| 13 | Request counts for each `main` row of §9 | Always list |
| 14 | **Replaced.** A prefix written by a real format 1 store, runs finished and unfinished: `New` refuses with A and changes nothing | Skip the check |
| 15 | An object lands between the LIST and the PUT: the worker starts. Pins the known gap in §3 | None: it records a limitation, not a rule |
| 16 | A second manager on the same prefix starts, resumes the first's runs, and leaves one record | Treat a present record as a failure |
| 17 | A record with another development generation, and one with 2, are refused by a development build | Accept any generation from 1001 up |
| 18 | `errors.Is(err, ErrStorageFormat)` holds for A to C and not for D or E | Wrap D or E as well |
| 19 | Changing the caller's `Prefix` or `Bucket` after `New` moves nothing: the store keeps a copy of the config it checked | Keep the caller's pointer |
| v1 | Deferred, in #102: any object at `format` refuses; none starts; a failed read is tried again for five seconds, then starts and logs | Skip the check; treat a failed read as a refusal |

- **Test 12's first control proves the fake's guard, not test 3.** The fake answers an
  unconditional PUT at `format` with 400 and fails the test itself (`s3.go:294`). That is the RFC's
  "create unconditionally" control, and it holds, but it cannot also show that test 3 detects a
  second write. Test 5's control covers that side.
- Test 14 cannot get its prefix from `main`, whose store now writes a record first. Until §8's
  nested module exists, it uses a small set of objects dumped from v0.1.0.
  **Now:** that is what it does, from `testdata/format1.json`; there is no nested module.
- Test 9 needs a doctored LIST answer, and test 10 a failed one; a transport wrapper on the client
  does both. `Hold` serves tests 3, 4 and the silent half of 10, and `SetPrePut` tests 5 and 15.
- The same PR fixes §6's four assertions.

## 11. Decisions, and what was not checked

### Decisions

JP has ruled on 1, 2, 4, 8, 9 and 10, each as recommended, relayed by the lead. 3, 5, 6 and 7 are
runbook wording and wait for row 11; until then the code follows the recommendation.

**Now:** where each ruling is recorded is in *Status*, at the top.

| # | Question | Recommendation | Ruling |
|---|---|---|---|
| 1 | **Changed.** Does v0.1.x do anything about the record? (§5) | **Yes: refuse to start if it exists; start as today if it cannot be read.** In v0.1.0 if that does not delay it. I recommended "nothing" before | **Deferred.** First decided as yes, in v0.1.1. JP then stopped v0.1 work: no v0.1.1 is planned, and #102 is parked for row 11 |
| 2 | Accept the second GET after a non-empty LIST, and amend the RFC's table? (§3) | **Yes.** Without it a fresh fleet's first deploy can refuse at random | **Decided: yes** |
| 3 | Accept that initialization is safe only with no format 1 process able to write, and state it in the RFC and the release runbook, for empty prefixes too? (§3) | **Yes.** No check can replace it | Row 11 |
| 4 | Bound the start-up check, and by how much? (§4) | **Yes**, by `max(leaseReleaseTimeout, leaseTimeout)`: 30 s at the defaults | **Decided: yes**, by that amount |
| 5 | Should first use of a fresh bucket need the probe's approval? | **In the runbook, not in code.** The library cannot see an approval, and small or single-region deployments may not run the probe | Row 11 |
| 6 | How is a mistaken record removed? | **By an operator with an administrative key, every worker stopped, after confirming nothing format 2 is under the prefix.** Written in row 11's runbook; no command | Row 11 |
| 7 | Exempt the probe's leftovers from the emptiness check? (§3) | **No.** Name the key in the refusal and order the steps in the runbook | Row 11. The code has no exemption and names the key |
| 8 | **New.** How is a bucket made by unreleased `main` kept from passing as format 2? (§7) | **A development generation from 1001, raised by every layout change; 2 reserved for the release** | **Decided: yes** |
| 9 | **New.** Tag `main` with a v0.2.0 pre-release right after the v0.1.0 branch point? (§7) | **Yes**, so `go get -u` cannot move a `main` user to v0.1.x | **Decided: yes**, as v0.2.0-alpha.0 |
| 10 | **New.** Export `ErrStorageFormat` from row 4? (§2) | **Yes.** `New` is public and now has a permanent failure and a retryable one | **Decided: yes** |

### To confirm about the direction itself

The direction reached this note through the lead. These follow from it and were not said:

- From row 4 until the format 2 release, **no release can be cut from `main` for a format 1 user**.
  Any feature or fix one needs would mean taking `release/v0.1` up again.
- "Or more if needed" cannot mean a release from `main` partway through. The layout would not be
  final, and a bucket made by it could not be carried forward.
- Row 4 starts before the RFC is formally approved (reference, line 1291). **Decided: yes**, before
  the amendment is written.
- Whether PR 54 is wanted in v0.1.0, since `main` stops being format 1 after the tag.
  **Now:** moot. v0.1.0 is tagged and PR 54 is closed unmerged.

### Where the RFC is silent, or the text and the code disagree

| | |
|---|---|
| The GET-then-LIST race | Silent. Its table refuses a correct store (§3) |
| The LIST-to-PUT gap | Silent. The reference says no path leaves a bare lock over a live manifest (line 293), and that the invariants hold for a bucket created in format 2 (line 408). Both need the precondition in §3 |
| An empty prefix with a live format 1 fleet | Silent (§3) |
| A start-up deadline | Silent. The error "is returned to the supervisor", but with no deadline there may be none |
| Approval of a fresh bucket | Silent. A migrated bucket needs the probe's approval before `ACTIVE`; a fresh one is made `ACTIVE` by the first worker with no such gate |
| Removing a record made by mistake | Silent. "Never deleted" leaves an operator no stated way back |
| Cross-region LIST | The reference disagrees with itself: lines 945 and 1388 |

### Not checked

- Anything on a real bucket: the check's latency, how the provider answers simultaneous creates of
  this key, what it answers for a missing bucket, how it pages over delete markers, which fields its listing
  carries, and the benchmarks
  with the check in place.
  **Now:** the listing's fields and the missing bucket are measured on one bucket (PR 118, open).
- What rows 5 to 9 will break in the existing tests. §6 measures row 4 alone.
- Consumers' own tests against `fsmtest`. The reading of ampbase is the lead's.
- That a format 1 worker and a format 2 worker refuse each other's locks. Format 2's lock does not
  exist yet; this rests on the RFC and on `lockOwner` (`objstore_store.go:248`).
  **Now:** it exists, as `ResourceLock` (PR 104).
- That a nested module can import v0.1.0 beside `main` as §8 needs. By reasoning; there is no tag to
  try it with.
  **Now:** v0.1.0 is tagged. It has still not been tried.
