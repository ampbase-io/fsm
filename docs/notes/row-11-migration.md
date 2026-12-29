# Row 11 design note: the migration tool, its verification and the runbook

|              |                                                                                  |
|--------------|----------------------------------------------------------------------------------|
| **For**      | Row 11 of the [commit and discovery RFC](../rfc-object-storage-commit-and-discovery.md). "Reference" is its [reference](../rfc-object-storage-commit-and-discovery-reference.md), section *Migration* |
| **Status**   | Questions 1 to 3 and 8 decided by JP on 2026-12-29, relayed by the lead. 4 to 7 are open |
| **Read at**  | `main` at `f764fc5` (generation 1017); format 1 at tag `v0.1.1` (`09eaefd`) |

The reference already decides the shape: offline, in place, one executor, a backup as the only way back,
and the conversion table. This note does not repeat it. It says what the tool is, and where the
reference no longer fits `main`, which has changed since it was written.

**Where the reference no longer fits `main`.** Each row is a requirement on `convert`.

| | The reference | `main` | The conversion must | Shown by |
|---|---|---|---|---|
| a | A finished run's FINISH event and history are not read | Refuses to archive a run whose FINISH has another `final_state` than its manifest. Format 1 has none. `History` fails too if the history record is missing | Read the FINISH event, or history if that is gone, and set `final_state` | Test: `testdata/format1.json` through `ensureHistory` |
| b | The outcome, response included, is left as it is | Refuses the same when the two differ on the response. v0.1.x writes two such runs: a halted one, whose FINISH leaves its response out; and a success whose last COMPLETE storage refused, whose manifest lacks it | Give the manifest its FINISH's response (question 2) | Test: the first through `ensureHistory`; the second written by v0.1.1 |
| c | A START that left objects and no run gets an exclusion record | Reserves cause 3, and `checkAbort` refuses it | Wait for the library to read one (question 1) | Reading |
| d | A late format 1 roster write lapses by the roster's own timeout | Has no such timeout since #148: an entry that names no registration holds its slot until an operator removes it. A drained format 1 roster is byte for byte what the reference's conversion writes, so its ETag can match and the write can land | Raise `revision`, so that the two differ | Reading |
| e | History is unchanged | Looks for it under the day in the reader's time zone, as v0.1.x wrote it under the day in the writer's (`historyDate`). A worker elsewhere does not find it, and there can be two records of one run | Create the copy under the UTC date (question 8) | Reading |

## 1. Inventory: what format 1 writes, and what becomes of it

From v0.1.1's code. Its object layout is that of v0.1.0 and v0.2.0-alpha.0: `objstore*.go` and the
protos do not differ between the two older tags, and v0.1.1 changed only `context.go` and `fsm.go`.

| Format 1 key | Body | Written by | Format 2 | What the tool does |
|---|---|---|---|---|
| `runs/<v>`, PENDING or RUNNING | manifest | START; every event; claim; release; **a heartbeat on every run held, waiting ones included** | manifest, unowned, `generation` | **Converted**, one CAS. Clears `owner_node`, `lease_expiry`; keeps `lease_epoch` |
| `runs/<v>`, COMPLETE | manifest | FINISH | the same, plus `completion_stamp`, `final_state`; a resource entry; a completion entry if a child; a due marker | **Converted**: entries and marker first, then one CAS. `final_state` from the FINISH event, or from history if that is gone. `completed_at` becomes the stamp |
| `runs/<v>`, ARCHIVED or any other status | — | nothing in v0.1.x | — | **Refused** |
| `history/<date>/<v>`, manifest there | history record | FINISH, or the archive pass | unchanged | **Left**. One not under its UTC date is copied there |
| `history/<date>/<v>`, no manifest | the same | the same, then the archive pass deleted the manifest | compact record, resource entry, completion entry | **Left**, and the three are created from it |
| `locks/<type>/<id>/<action>[/<v>]` | the version as text | START; deleted by FINISH, a start or a claim scan | a `ResourceLock` message | Over an unfinished run: **converted** under its ETag. Over anything else: **deleted** under its ETag. Missing: created |
| `events/<id>/<action>/<v>/<e>` | event | every append; a signal's sender | unchanged | **Left**. One whose version has neither manifest nor history gets an exclusion record |
| `children/<parent>/<v>` | the version as text | a child's START; deleted by its **parent's** archive | the link of an unfinished child only | Child unfinished: **left**, created if missing. Otherwise **deleted**, once the completion entry is there |
| `index/<type>/<id>/<action>/<v>` | empty | START; never deleted | none | **Left**, never read; a lifecycle rule removes it later. It is counted: it proves a START was tried |
| `queues/<name>` | roster | admission, FINISH, release, **a heartbeat per queue in use** | the same, with `revision` | **Converted**, one CAS: keep `capacity`, drop every job, `revision` 1 |
| `cancel/<v>` | the reason as text | `Cancel`; deleted by FINISH or archive | unchanged | **Left**. The next owner applies it |
| `signals/<v>/<id>` | signal | `SendSignal`; deleted on consumption or archive | unchanged | **Left** |
| `format`, `nodes/`, `nodes-epoch`, `archive-due/`, `runs-by-resource/`, `runs-by-parent/` | — | nothing in v0.1.x | — | **Refused** in a source (question 4) |
| `fsm-probe/…`, any other key | — | `storageprobe`, or something else | — | **Refused**; the operator removes it |

**What a v0.1.x worker still writes with no traffic:** a manifest per run it holds and a roster per
queue it holds a run in, every heartbeat; claims of unowned runs; deletes of stale and terminal locks; and the archive
pass's deletes. **One that holds nothing writes nothing**, so it cannot be seen in the bucket (section 4).

Every event key in a manifest is a full key, prefix included. So the tool refuses a manifest whose
event keys are not under the prefix it was given, and **a bucket copied for a rehearsal keeps its prefix**.

## 2. Procedure

Four commands. The reference's `inspect` is `inventory`; its `apply` is split into `convert` and `activate`, so
that the point of no return and the activation are separate commands. `inventory` and `verify` cannot
write: their client has no write method, and they run under a read-only key.

**The migration identifier is a ULID.** Whatever needs "the migration's time" takes it from the identifier, so
a resumed run writes the bytes the first one did.

| # | Step | Key | Reads / writes | Safe to run twice because | Interrupted here |
|---|---|---|---|---|---|
| 0 | An hour ahead: deploy the v0.1.x fleet with `ArchiveDisabled` (question 5). Remove lifecycle rules on `events/` | fleet | config only | — | Format 1 runs on |
| 1 | `inventory` on the live bucket. Resolve what it finds (section 5) | read-only | reads all | read-only | Format 1 runs on |
| 2 | Stop ingress, then every worker | — | workers release their leases | — | Restart format 1 |
| 3 | Revoke every key the fleet had. Wait the settle interval, 15 minutes. Issue the migration key | admin | — | — | Give the fleet a key and restart it |
| 4 | Copy the prefix to another bucket. `inventory -out` on the source; `inventory -compare` on the copy | read-only; the copy's own | writes a local file | a new file each time | The same |
| 5 | `convert`: a dry run, the default. It lists every write it would make and every refusal | read-only | reads all | read-only | The same |
| 6 | `convert -apply`: compares the source with the inventory again, creates `format` as MIGRATING, **the point of no return**, then converts | migration | section 3's order | every write below is conditional and has one possible result | **MIGRATING stands.** No format 2 worker starts. `convert -apply -resume <id>`, or restore the copy |
| 7 | Worker keys, bucket protections, `storageprobe` with `FSM_PROBE_PROTECTIONS=require` from two regions | worker, revoked | the probe's own objects, cleaned up | the probe is | MIGRATING stands |
| 8 | `verify` | read-only | reads all; writes a report | read-only | MIGRATING stands |
| 9 | `activate`: takes the verify report and the probe report, and replaces MIGRATING with ACTIVE | migration | one CAS on `format` | ACTIVE with this identifier is success | Either state; run it again |
| 10 | Revoke the migration key. Start one worker, check it, start the rest | worker | — | — | **Forward only** from the first worker |

`activate` refuses unless the verify report passed, is of this identifier, bucket, prefix and tool
commit, carries the acknowledged count of excluded versions, and the probe's says
`approves_format_2: true` for the same bucket and prefix. Reports hold resource ids: they are the operator's, not for a public
issue.

MIGRATING does two things: `New` refuses it, and a second `convert -apply` finds it and stops. It does
not stop v0.1.x, which never reads it. Only revoked keys do.

### Order of the conversion

**Fill every key before releasing any lock**, as the reference has it. Within a run, the write that marks it done is last:

1. Retained finished runs: resource entry, completion entry, marker, then the manifest's CAS.
2. History-only runs: resource entry, completion entry, then the compact record.
3. Exclusion records, for versions with an event, a lock or a link and nothing else.
4. Unfinished manifests: the link if missing, then the CAS.
5. Locks: rewrite, create or delete. Then links of finished and excluded children. Then rosters.

- **There is no journal.** A resume lists everything again. A manifest that carries the target generation is done.
- **A refused create is not success.** The tool reads what is there and goes on only if it is what it would have written.
- **An unanswered write** is settled by reading the key.
- `convert` writes `storageGeneration`'s number, held to the library's by a test. While that is a development
  number, `-apply` needs a flag that says the result is to be thrown away.

## 3. Verification

`verify` shares two things with `convert`: the generated record types and the S3 client. It has its own
listing, key parsing and rules, and takes no number from `convert`.

**The source inventory**, one JSON line per key, is what it holds the destination to. Each line has the key, size
and ETag. For a manifest it adds the class, `lease_epoch`, and a **digest of every field conversion must leave alone**.
The reference compares only the token, so a converter that dropped a run's completed transitions would pass.

| Check | Fails closed because |
|---|---|
| Every listed key falls in exactly one class | A key in none is a failure, and the classes must add up to the listing's total |
| Every record decodes as format 2 with no unknown field | An unknown field is a failure, and a leftover `lease_expiry` (23) or `completed_at` (27) is one |
| Every manifest: `generation`, no owner, token and digest equal to the inventory's | Run over the inventory's lines, not the destination's: a line with no manifest is a failure |
| Every history-only version has a compact record that agrees with its history | The same |
| Every lock is a format 2 body over an unfinished run at the key that run builds; none has two | Unfinished runs are counted from the inventory; the number of locks must equal it |
| Entries, completion entries, links, markers: both directions | Each set is computed from the inventory and compared with the listing, key for key. An empty listing is not a pass unless the set is empty |
| `events/`, `history/`, `cancel/`, `signals/`, `index/`: every source key unchanged | Key, size and ETag against the inventory |
| No key added there but the UTC copies of question 8 | The copies owed are computed from the inventory: one for each run with a history record and none under its UTC date. A copy missing, one not owed, or one whose bytes are not the original's is a failure |
| Rosters: the inventory's capacity, no job, `revision` 1 | Run over the inventory's lines |
| `format` is MIGRATING with this identifier | Missing, ACTIVE or another identifier is a failure |

**Counts that must reconcile**, with the source on the right:

| Destination | Source |
|---|---|
| `runs/` | manifests + history-only versions + excluded versions |
| `runs-by-resource/` | finished manifests + history-only versions |
| `runs-by-parent/` | those of them with a parent |
| `archive-due/` | finished manifests |
| `locks/` | unfinished manifests |
| `children/` | unfinished manifests with a parent |

**A check that did not run is a failure.** As in the probe (`unproven`), the checks are a fixed list. Each
records how many records it examined and how many it had to, and the report passes only if every one is
there with the two equal. No inventory, an inventory of another identifier, a page that is not a whole
answer or a GET that failed: all of them end in a refusal.

## 4. Quiescence

| Evidence | Shows | Does not show |
|---|---|---|
| The old key is refused, once by hand at step 3 and again by the probe's revoked-key checks at step 7 | Nothing new from a process that has that key | That it was the only key. The operator lists every key with access to the bucket |
| No unexpired `lease_expiry` | Every owner released, or died a lease timeout ago | An idle worker |
| Two inventories more than two heartbeats apart are the same, ETags included. `convert -apply` makes the second itself | No worker holds a run | A worker that holds nothing |

So a revoked key is the proof, and stillness only catches a mistake. Step 7 comes before step 8 for this reason: what `verify`
reads, no format 1 process can change afterwards.

**A request accepted before the key was revoked** can land at any time; the provider documents no bound. The reference's table stands,
with these differences:

| Late request | On `main` | Answer |
|---|---|---|
| Lock create | Lands and blocks its resource | Runbook, below |
| Roster CAS | Refused, now that `revision` changes the ETag | — |
| Roster **create**, for a queue nobody had used | Lands. Its entry names no registration and holds a slot | The same runbook step |
| Archive delete | Lands | Cannot have been sent for an hour, by step 0 |

**The runbook's step for a late lock** (JP, 2026-12-23: runbook, no code rule):

1. Find it: `fsm.object_storage.violations` with `fsm.violation` = `lock`, or the log line "resource lock is unusable, leaving it", which has the key.
2. Read it, with its ETag. The body must be exactly one textual ULID.
3. Read `runs/<that ULID>`. Nothing there, or a finished, compact, aborted or excluded record: go on. **An unfinished run: stop.** That is a conversion defect.
4. Delete the lock with `If-Match` on that ETag.

For a roster entry with no `owner_epoch`: stop the workers that have the queue, delete the roster under its ETag, and start them. The next
admission makes it again, from the configured capacity.

## 5. What stops the migration

`inventory` reports all of these at once, before the window. `convert` refuses on any.

| Found | The operator |
|---|---|
| **Two unfinished runs on one resource** | Ends one, on v0.1.x (below). The tool never chooses |
| An unexpired lease, or a source that changed since the inventory | Finds the process, stops it, goes back to step 3 |
| A manifest, history record, lock or roster that does not parse, names another run than its key, or has a field format 1 does not define | Repairs or removes it by hand, then takes the backup and inventory again |
| A lock over an unfinished run whose own key is another | The same |
| A finished manifest that its FINISH event or history record contradicts | Decides which is right. `main` would keep such a run for good and never archive it |
| A token that is negative or at its last value | Decides by hand: no claim could take the run |
| A format 2 key longer than 1,024 bytes. `runs-by-resource/` keys are 11 bytes longer than `index/` keys | The run cannot be converted. Lets it finish, and expires its history |
| A key the tool does not know | Removes it |

**Ending one of two runs.** `Cancel` by version is enough while the run has a live owner. If it has no owner and no lock, no claim
finds it. v0.1.1 can still end it, tried against the fake:

1. `Cancel` the unwanted run by version. This records the cancel.
2. Keep the resource from being started again. Wait for the wanted run to finish, which frees the lock.
3. Create the lock with the unwanted run's version as its body and `If-None-Match: *`.
4. A worker claims the run, applies the cancel and runs the finalizers.

**The cost:** v0.1.1 looks for a cancel at its next heartbeat, not when it takes the run. The step the run was in begins
again first. Of two trials, the run whose step went on was canceled, and the one whose step returned at once finished as a success.

**The offline settle is not built** (JP, 2026-12-29; question 3). Row 10's (#178) cannot do it: it is a format 2 operation, and `New` refuses a
format 1 prefix. The hand-over needs a v0.1.x worker that still registers the run's FSM. If there is none, the way left is a `fsmmigrate settle -version <v> -reason <text>`,
under these rules:

- The fleet is stopped, its keys are revoked, there is no `format` record, and the run's `lease_expiry` has passed.
- One run, named by the operator, PENDING or RUNNING. Its finalizers do not run, and the operator says so.
- It writes only what a format 1 FINISH does: the event, one CAS of the manifest to COMPLETE with a cancellation and `completed_at`, history, and the delete
  of the lock if the lock names this run. No entry and no marker: the prefix is still format 1.
- A run that had halted keeps the outcome it recorded.

**What verification expects of a settled run, either way: nothing special.** It was settled before the backup and the inventory were taken, or they
are taken again. So it is a finished run like any other, and the other run holds the lock.

**Reported, not stopping:** excluded versions; finished runs with neither FINISH event nor history; locks to be
deleted; runs whose manifest and FINISH differ on the response (question 2).

## 6. The tool

`cmd/fsmmigrate`, in the main module, with no new dependency. It prints a summary and writes a JSON report with the tool's commit,
as the probe does, and refuses to pass a build from a dirty tree.

| Piece | Pull request | Lines, without tests |
|---|---|---|
| Format 1 record types: v0.1.1's protos under a package of their own | 2 | 250 proto, generated code apart |
| `inventory`, the report only: client, keys, checks of records, findings | 2 | 1,150 |
| Fixture generator, a module of its own | 2 | 500 |
| Exclusion records in the library | 3 | 80 |
| `convert`, `activate` | 4 | 600 |
| `verify`, with the source inventory it is held to (`inventory -out`, `-compare`) | 5 | 700 |
| Runbook | 6 | 200 of docs |

**Own protos, not hand decoding.** Format 1 is frozen, so a copy cannot drift. `main`'s `RunManifest` will not do: it
reserves 23 and 27, and it knows fields that in a format 1 bucket are evidence of something else. With format 1's own
message those show as unknown fields. A test walks the descriptor, so every format 1 field is either
mapped or listed as dropped.

The source inventory rests on a listing giving each key's size and ETag. No recorded answer of the real bucket says so
yet: `TestBucketAnswers` has to ask first. In a run of `inventory` over the fixtures on a real bucket on 2026-12-29, every listed key had
both, the same as its GET.

**Scale.** The inventory is held in memory, a few hundred bytes a key. That is fine for some millions of
keys, not for hundreds of millions (question 7).

## 7. Test plan

- **Fixtures by the real v0.1.1.** A nested module requires `github.com/ampbase-io/fsm v0.1.1`, runs its `Manager`
  against its own `fsmtest/fake`, and dumps the bucket. `go.sum` pins the code; the generator refuses to run
  on any other version and never overwrites a file. Crash states come from failing or parking a request and
  dumping what is there, not from edited bytes.
- **What they hold:** finished, halted after a response, canceled before it ran, archived, archived with its
  FINISH crashed at each step; children on both sides of their parent's archive; queued, exclusive,
  delayed, run-after and repeating runs; pending cancels and signals; a START stopped after each write; two live runs on one
  resource; ids that need escaping.
- **Refusals** are fixtures with one record changed, one test a row of section 5.
- **Interruption.** Convert each fixture on `fake.S3`, stopping at every write in turn, three ways: before it lands, after
  it lands, and answer lost. Resume each. The bucket must be the same as from a run that was not interrupted.
- **Every verification check is shown to fail:** for each, a converted bucket with that one thing broken.
- **`main` is the judge.** A converted fixture is opened by the library: unfinished runs resume and finish,
  and `Runs`, `Children`, `Wait`, `History` and `RunResult` answer what v0.1.1 answered. The archive pass then
  runs with no violation and no kept marker.
- **One rehearsal on a real bucket.** The generator run against a throwaway prefix, then the whole procedure, then the prefix deleted.

## 8. Questions for JP

Work goes on along the recommendations. **1 to 3 and 8 are decided: yes to each** (JP, 2026-12-29). The rest are cheap to change.

1. *Decided: yes.* **May the library learn to read exclusion records?** The reference decides that they exist and that `Wait` gives them an error of
   their own; no row built it. *Recommend yes*, in its own pull request, which takes a new generation.
   The alternative, recording them as aborted, says of a run that it never ran when nobody knows.
2. *Decided: yes.* **Where the two differ, may the converted manifest take the response its FINISH has?** `main` refuses to archive
   the run otherwise. *Recommend yes.* It is what v0.1.1 answers once it has archived the run, from the history record. A
   halted run then loses the response only its manifest had; a success whose COMPLETE was lost gets its real one. The other
   way is to relax `main`'s check for these runs for good.
3. *Decided: yes, and no offline settle is built.* **Two live runs: is ending one on v0.1.1 enough, with no offline settle built (section 5)?** The reference's step 6
   counts on a settle for a run with no owner, and row 10's is not one. *Recommend yes*, accepting that the unwanted
   run's current step may run again. `fsmmigrate settle`, about 150 lines, is built only if `inventory` finds such a run on the real bucket whose
   FSM no v0.1.x worker can still run.
4. **Refuse a bucket with `nodes/` or `nodes-epoch` in it?** The reference converts and fences them, for buckets
   that ran the liveness experiment. That was never released. *Recommend refusing*, unless such a bucket exists.
5. **Step 0 by `ArchiveDisabled` and not by a long `ArchiveRetention`?** v0.1.x has the switch, and there is no value to
   get wrong. *Recommend yes.*
6. **The backup is a copy made with the provider's or any S3 tool, not by this one?** `inventory -compare` checks it. *Recommend
   yes.* A bucket with snapshots is not an alternative: the probe refuses one.
7. **How many objects are in the bucket to be migrated?** *Assumed: a few million at most.* `inventory` is
   read-only and answers it as soon as it exists.
8. *Decided: yes.* **History records filed by the wrong day.** Today the day in a history record's key is the local date of the
   worker that wrote it, so a worker in another time zone may not find it. `main` now files by the date in UTC (#182), and the
   conversion copies any record that is under another day to its UTC key. The original stays.
