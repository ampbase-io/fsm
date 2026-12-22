# Row 4 design note: the format record and fresh-prefix initialization

|              |                                                                                  |
|--------------|----------------------------------------------------------------------------------|
| **For**      | Row 4 of the [commit and discovery RFC](../rfc-object-storage-commit-and-discovery.md)'s implementation plan; reference section *The storage format record* |
| **Status**   | Design, for review. No code                                                      |
| **Read at**  | `main` at `113d4f2`. PR 64 at `a6a4cb5`, PR 54 at `05a26ed`, PR 59 at `14cfaa1`, PR 84 at `8b04187`, PR 87 at `d7a8297`, PR 89 at `3f35da8`, PR 72 at `02ecb14`, all read-only |

"Reference" is `docs/rfc-object-storage-commit-and-discovery-reference.md`. Each claim is marked
**[R]**, by reading, or **[T]**, by a throwaway test: a prototype of the check run with `-race`
against `fake.S3` in a scratch copy, not committed. Nothing here was run against a real bucket.

**Summary.** The RFC's start-up table is right in every row but needs one more read to be correct
under a race: a worker can take a peer's fresh initialization for a format 1 bucket (§3). The
conditional create decides who writes the record. It does not prove the prefix was still empty, so
initialization is safe only if no format 1 process can write there, and that includes an idle
format 1 fleet, which leaves no trace (§3). Until row 12 the library does nothing about the record;
the RFC says so, and whether to change that is JP's decision (§5).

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

| Who | Does what | Built in |
|---|---|---|
| An upgraded worker | Reads it at start-up; creates `2 / ACTIVE` on an empty prefix, with `If-None-Match: *` | Row 4 |
| `apply` | Creates `2 / MIGRATING`; replaces it with `2 / ACTIVE` under `If-Match`; reads it to resume | Row 11 |
| `inspect`, `verify` | Read it | Row 11 |
| `storageprobe` | Reads the key and sends one conditional delete that cannot match. Never parses the body | On `main` |
| Today's workers | Nothing | See §5 |

**What `main` already assumes. [R]**

| Where | Assumption | Holds? |
|---|---|---|
| `cmd/storageprobe/main.go:116`, `fsmtest/fake/s3.go:269` | `format` is a permanent key. Held equal by `TestPermanentSetIsTheLayouts` | Yes |
| `cmd/storageprobe/protections.go:22` | No expiring lifecycle rule may reach it | Yes |
| `cmd/storageprobe/protections.go:134` | A not-found on it counts as "the worker key can read here", so the probe can approve a bucket before the record exists | Yes; a fresh bucket needs that |
| `fsmtest/fake/s3.go:294` | Any unconditional PUT to it fails the test. Matches `format` as the last part of any key | Yes. It affects one control in §8 |
| `cmd/storageprobe/protections_test.go` `seedFormat` | Seeds the body `"2"` | Not a valid record: it does not parse **[T]**. Harmless, since the probe never parses it |

## 2. The start-up table

A binary supports exactly one format; none chooses at run time (reference, line 1317). "Today" is
every release cut before row 12. "Upgraded" supports generation 2 only.

| Record | Prefix | Today | Upgraded |
|---|---|---|---|
| absent | empty | starts; reads nothing | creates `2 / ACTIVE`, starts |
| absent | holds an object | starts; reads nothing | refuses: **A**, after a second read (§3) |
| `2 / ACTIVE` | any | starts; reads nothing | starts |
| `2 / MIGRATING` | any | starts; reads nothing | refuses: **B** |
| generation 1, any state | any | starts; reads nothing | refuses: **C**. Nothing writes this: format 1 is the absence of a record |
| generation 2, state unspecified or unknown | any | starts; reads nothing | refuses: **C** |
| any other generation, including 0 | any | starts; reads nothing | refuses: **C** |
| body does not parse | any | starts; reads nothing | refuses: **D** |
| GET fails, other than not-found | not looked at | starts; reads nothing | refuses: **E** |
| absent | LIST fails | starts; reads nothing | refuses: **E** |
| absent | empty, create fails and the re-read finds nothing | starts; reads nothing | refuses: **E** |

The prefix is listed only when the record is absent. The "Today" column is what makes stopping the
old fleet and revoking its keys mandatory; no record can stop it.

| | Refusal, with `<p>` the prefix and `<b>` the bucket | Retry helps? |
|---|---|---|
| **A** | `storage format: <b>/<p> holds objects (first: <key>) and no format record: it is a format 1 store, which this version cannot run, or its record was lost. Convert it with the fsm migration tool, or use an empty prefix` | No |
| **B** | `storage format: <b>/<p> is being converted to format 2 by migration <id>. Finish the migration before starting workers` | Only after activation |
| **C** | `storage format: <b>/<p> is generation <n>, state <s>; this version runs generation 2, ACTIVE only` | No |
| **D** | `storage format: the record at <b>/<p>format cannot be parsed: <cause>` | No |
| **E** | `storage format: cannot establish the format of <b>/<p>: <request>: <cause>` | Yes |

- **A departs from the RFC's wording**, which has the message say "format 1" (line 198). The worker
  cannot know that: a lost record, a restore that missed the record, or a leftover object looks the
  same. Naming the first key found lets an operator tell which. The tool has no name until row 11.
- A to D wrap one error value so a supervisor can tell a permanent refusal from an outage. It
  stays unexported until row 12, because nothing public can return it before then.

**A worker against partially converted records is refused.** `apply` creates `2 / MIGRATING` before
its first conversion write (reference, step 7), so every partly converted prefix has a record that
gives B. If that record were lost, the prefix still holds objects and gives A. Neither depends on
the other. **[R]**

## 3. Fresh-prefix initialization

```
GET format
  found      -> follow the table
  not found  -> LIST <p>/ max-keys=1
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
- **One page is enough.** A page with no key that claims to be truncated is not "empty"; it
  refuses with E. `listKeys` (`objstore.go:526`) walks every page and sets no `max-keys`, so this
  needs its own request.
- **Every request is leader-routed** (`objstore.go:239`), the LIST included. That LIST sees every
  acknowledged create, and honours `max-keys=1`, was measured across two regions once, on one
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

Format 2's own runs are not damaged in the unsafe case: each format refuses to start over a lock
the other holds. **[R]**

**The gap is not the real exposure.** The same format 1 START one second after the PUT does the
same damage, and no check at start-up can see it. What makes initialization safe is a
precondition: **no format 1 process can write to the prefix.** Nothing in the library can check it.

**An idle format 1 fleet looks like an empty prefix.** Today's `New` sends no request, and an idle
manager writes nothing: no PUT and no key after 300 ms with a 20 ms heartbeat **[T]**. So a
rolling deploy of the upgraded binary onto a fleet that has not yet run anything initializes format
2 underneath live format 1 workers. The RFC's migration procedure covers buckets with data; it does
not say that an empty one also needs the old fleet stopped. The row 12 runbook must.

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
  store. After row 12 it is a silent empty store with a record no worker key can delete. The worker
  logs an initialization at Info with the bucket and prefix.

## 4. Where it runs

- **Once, in the format 2 store's constructor**, before it starts a goroutine or writes anything.
  Today's constructor starts the archive loop as its last act (`objstore.go:219`); the check goes
  ahead of that.
- **Before node registration.** PR 64 registers inside `newObjectStore` (`startNode`), which writes
  `nodes-epoch` and `nodes/<id>`. In the other order a worker makes its own prefix non-empty and
  then refuses it. This is a requirement on row 5.
- **Not on renewal, and not on re-registration.** PR 64 re-registers a fenced node in the same
  process (`maintainNode`). That is not a start-up and does not read the record.
- **It needs a deadline.** `openStore` passes `context.Background()` (`manager.go:314`), and the
  SDK's default client sets no overall request timeout. Storage that accepts a connection and never
  answers would hang `New` for good. `New` sends nothing today, so this risk is new. The
  constructor should bound the whole check. PR 64 bounds its registration by
  `max(leaseReleaseTimeout, leaseTimeout)`, 30 s at the defaults; I would use the same.

**When the record changes under a running node, the node does not notice.** The RFC rejects reading
it on every renewal (reference, line 916).

| Change under a running fleet | Running nodes | A node that restarts | What the RFC relies on |
|---|---|---|---|
| `MIGRATING`, or a later generation | Keep writing the format they started with | Refused | Every worker stopped and its key revoked before the first write |
| Deleted | Unaffected | Refused with A, since objects remain | A worker key cannot delete it; the probe checks that |
| Overwritten with something else | Unaffected | Refused | No code path writes it unconditionally; the fake fails a test that does. **A worker key could still do it**, since the provider cannot require a precondition |

Each of these fails closed at the next start. None protects against a node that never restarts.

## 5. Row 4's boundary

After row 4 merges, **today's object store does nothing about the record**: it neither reads nor
writes it, and `New` still builds that store. Row 4 adds the message, the check and a constructor
only tests call. This is the RFC's recorded position: "The library's constructor keeps building the
format 1 store, unchanged, until row 12" (reference, line 1316), and a release that runs format 1
and understands the record is an abandoned idea (line 914).

**Decision for JP, not taken here:** should a format 1 release do more?

| Option | Gains | Costs |
|---|---|---|
| **Nothing** (the RFC; recommended) | Releases before row 12 behave exactly as today | A format 1 worker started against a format 2 bucket is stopped only by its key |
| Read, and refuse a record that is present | Closes that case for every binary new enough to have it. One GET at start | `New` can fail when storage is down, which it cannot today. Helps only once deployed fleet-wide, and not against older binaries. Reverses an abandoned idea |
| Write a format 1 record | An explicit marker, and it closes the idle-fleet hole in §3 | Changes what every fleet writes. Older binaries still write none, so its absence still proves nothing. The migration's `MIGRATING` create would have to become a replace |

The abandoned idea's reason is that the operator stops the fleet, so nothing needs it. The second
option's value is against an operator mistake after the cutover, a case the RFC accepts and covers
by revoking keys.

**Shape of the code.** The request helpers the check needs (`getObject`, `putIfAbsent`, key
building) are methods of `objectStore`. Embedding `objectStore` in the format 2 store would lend it
every format 1 method, and it would satisfy `Store` with format 1 behaviour. So the helpers move to
a small type both stores embed. It changes no behaviour, but it touches the functions PR 54 and
PR 64 edit in `objstore.go`. It should be its own commit, timed with their owners.

## 6. Overlap with open work

By reading each diff. None defines or reads a format record.

| PR | Overlap |
|---|---|
| **64**, node liveness | Defines `nodes-epoch` (`NodeEpoch`) and `nodes/<id>` (`NodeLiveness`): consistent with the RFC's layout, and not row 4's. Adds `owner_epoch` as manifest field 32 and no `generation`. Implements the mixed-format design (`EpochOnly`, `CountEpochRuns`) the RFC supersedes. Two things matter here: registration order (§4), and edits to `putConditional` and to the end of `manifest.proto`. If it merged as it stands, its workers would write `nodes/` at start, so an idle fleet on it would no longer look empty |
| **54**, visibility and round trips | `putIfAbsent` and `putConditional` return an ETag. The check ignores it. Adds `Gets()` and `Lists()` counters to the fake, which §8's request-count test also wants. Textual conflict only |
| **59**, concurrent START writes | None. Held by the RFC |
| **84**, **87**, `storageprobe` | None in behaviour: neither changes what is sent at `format` |
| **72**, **89** | None. PR 72 also creates `docs/notes/` |

Ownership is as the RFC has it (reference, line 1383): this workstream defines `StorageFormat`;
liveness proposes the lock message, the manifest's `generation`, the ownership fields and the
admission identity. The record's `generation` and the manifest's are different fields that carry
the same number. They should be named and typed alike when the three are reviewed before row 6.

## 7. Request cost at start-up

By reasoning, with no faults. `New` on the object backend sends nothing today **[T]**. The requests
are sequential, so the count is also the round trips.

| State | GET | LIST | PUT | Total |
|---|---|---|---|---|
| Today's store, any state, before and after row 4 | 0 | 0 | 0 | **0** |
| BoltDB | 0 | 0 | 0 | **0** |
| Format 2, `ACTIVE`: every start but the first | 1 | 0 | 0 | **1** |
| Record present and refused | 1 | 0 | 0 | **1** |
| Fresh prefix, the winner | 1 | 1 | 1 | **3** |
| Fresh prefix, lost at the create | 2 | 1 | 1 | **4** |
| Fresh prefix, a peer's record seen by the LIST | 2 | 1 | 0 | **3** |
| No record, prefix holds objects | 2 | 1 | 0 | **3** |

None grows with the bucket. Under faults the SDK makes up to 3 attempts at a request, and
`putConditional` re-sends a 409 up to 5 times (`objstore.go:376`). A real-bucket measurement is
owed with the code.

## 8. Tests the implementation will carry

Object backend only, against `fake.S3`: BoltDB has no format. Each control is the rule reverted in
the editor, the test seen failing, and the rule restored.

| # | Test | Control |
|---|---|---|
| 1 | Every "Upgraded" row of §2, asserting the refusal and that nothing was written | Drop the state check; drop the generation check |
| 2 | An empty body and a body that does not parse | Give `ACTIVE` the enum's zero value; ignore the parse error |
| 3 | Two workers held at the create on an empty prefix: one record, both start | Treat a refused create as a failure |
| 4 | A peer initializes between the GET and the LIST: this worker starts | Remove the second GET |
| 5 | The create loses to `MIGRATING`: this worker refuses | Take 412 as success |
| 6 | The create lands and its response is lost, as 409 and as 500: starts, one record. The create fails and nothing is there: refuses with E | Return the create's error without re-reading; start without a record |
| 7 | One object anywhere under the prefix, for each known sub-prefix and an unknown one: never initialized, and the message names it | Create without the emptiness check |
| 8 | Objects at `fsm-probe/` and `fsm-bench/`: `fsm/` still initializes | List without the trailing slash |
| 9 | An empty page marked truncated: refuses with E | Look only at the keys |
| 10 | GET fails; LIST fails; storage never answers: E, within the deadline | Treat a failed GET as absent; treat a failed LIST as empty; remove the deadline |
| 11 | A refused start leaves no goroutine and no object | Start the archive loop before the check |
| 12 | The record is created conditionally, and all requests are leader-routed | Create unconditionally; drop the routing option from the LIST |
| 13 | Request counts for each row of §7 | Always list |
| 14 | `New` on today's store sends no request, with a record present and absent | Call the check from today's constructor |
| 15 | An object lands between the LIST and the PUT: the worker starts. Pins the known gap in §3 | None: it records a limitation, not a rule |

- **Test 12's first control proves the fake's guard, not test 3.** The fake answers an
  unconditional PUT at `format` with 400 and fails the test itself (`s3.go:294`). That is the RFC's
  "create unconditionally" control, and it holds, but it cannot also show that test 3 detects a
  second write. Test 5's control covers that side.
- Test 9 needs a doctored LIST answer, and test 10 a failed one; a transport wrapper on the client
  does both. `Hold` serves tests 3, 4 and the silent half of 10, and `SetPrePut` tests 5 and 15.
- The RFC lists fake features needed first (paging, denied deletes, held requests) and the guard
  for unconditional writes. All are on `main`.

## 9. Not checked, and open decisions

### Where the RFC is silent, or the text and the code disagree

| | |
|---|---|
| The GET-then-LIST race | Silent. Its table refuses a correct store (§3) |
| The LIST-to-PUT gap | Silent. The reference says no path leaves a bare lock over a live manifest (line 293), and that the invariants hold for a bucket created in format 2 (line 408). Both need the precondition in §3 |
| An empty prefix with a live format 1 fleet | Silent (§3) |
| A start-up deadline | Silent. The error "is returned to the supervisor", but with no deadline there may be none |
| Approval of a fresh bucket | Silent. A migrated bucket needs the probe's approval before `ACTIVE`; a fresh one is made `ACTIVE` by the first worker with no such gate |
| Removing a record made by mistake | Silent. "Never deleted" leaves an operator no stated way back |
| Cross-region LIST | The reference disagrees with itself: measured on 2026-12-21 (line 945), "still unmeasured" (line 1388). The condensed RFC also says unmeasured |

### Decisions for JP

| # | Question | Recommendation |
|---|---|---|
| 1 | Does a format 1 release read, or write, the record before row 12? (§5) | **No**, as the RFC has it. If the second option is wanted, decide early: it helps only binaries deployed before the cutover |
| 2 | Accept the second GET after a non-empty LIST, and amend the RFC's table? | **Yes.** Without it a fresh fleet's first deploy can refuse at random |
| 3 | Accept that initialization is safe only with no format 1 process able to write, and state it in the RFC and the row 12 runbook, for empty prefixes too? | **Yes.** No check can replace it |
| 4 | Bound the start-up check, and by how much? | **Yes**, by `max(leaseReleaseTimeout, leaseTimeout)`: 30 s at the defaults |
| 5 | Should first use of a fresh bucket need the probe's approval? | **Required in the runbook, not enforced in code.** The library cannot see an approval, and small or single-region deployments may not run the probe |
| 6 | How is a mistaken record removed? | **By an operator with an administrative key, every worker stopped, after confirming nothing format 2 is under the prefix.** Written in row 11's runbook; no command |
| 7 | Exempt the probe's leftovers from the emptiness check? | **No.** Name the key in the refusal and order the steps in the runbook |

For the lead rather than JP: when the request helpers move out of `objectStore`, given PR 54 and
PR 64 (§5).

### Not checked

- Anything on a real bucket: the check's latency, how the provider answers simultaneous creates of
  this key, what it answers for a missing bucket, and an empty page marked truncated.
- That today's worker and a format 2 worker refuse each other's locks. Format 2's lock does not
  exist yet; this rests on the RFC and on `lockOwner` (`objstore_store.go:248`).
- That the SDK's client never times out by itself. Read in its source, not provoked.
- Consumers' handling of an error from `New`. `ampbase-io/ampbase` was not read.
