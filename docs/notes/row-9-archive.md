# Row 9 design note: archive

|              |                                                                                  |
|--------------|----------------------------------------------------------------------------------|
| **For**      | Row 9 of the [commit and discovery RFC](../rfc-object-storage-commit-and-discovery.md)'s implementation plan: stamped markers, compaction in place, history reconstruction, progress |
| **Status**   | Written, as draft pull requests (§10). §12 lists what JP has decided and what is still open |
| **Read at**  | `main` at `6435a1a`. Read-only: PR 92 (row 4) at `3b23a02`, the row 7 note (PR 93) at `37f855f`, PR 64 at `a6a4cb5` |

"Reference" is `docs/rfc-object-storage-commit-and-discovery-reference.md`. **[R]** is a claim
verified by reading the code; **[T]** by a throwaway test, run with `-race` against `fake.S3` or a
temporary BoltDB file. None of those tests is in the repository. Nothing was run against a real
bucket.

**Summary**

1. **The BoltDB archive loop is worse than the known defect, and v0.1.0 has it.** It loses a run
   when a history write fails, as reported. Under load it also loses runs with no fault at all, and
   crashes the process with SIGSEGV. It has nothing to do with format 2. PR 97 fixes it on `main`;
   v0.1.x is deferred (§8, defect a).
2. The pass becomes: read the marker's run once, make its history and child records durable, delete
   its events, replace its manifest with a compact record, delete the marker. Every crash point is
   repaired by the marker still being there (§4).
3. Compaction closes defect b. Defect c needs a rule: **a halted run's
   result is the last response it recorded**, before and after archival. The consumer relies on it.
4. The reference is wrong or silent in thirteen places (§9). The two that matter most: a
   reconstructed response is not "exact", and a late finisher must not take a compact record for
   its own win.
5. Six pull requests. Three do not need row 7 (§10).

## 1. What the RFC requires

| Requirement | Reference |
|---|---|
| `archive-due/<stamp>/<version>`, written by FINISH before the flip or by an abort, deleted by the archive pass. `<stamp>` is "ten digits of Unix seconds from the finisher's clock when the attempt begins" | *Object layouts* |
| "The terminal CAS writes the same value as the manifest's completion time, so **a terminal manifest names its own marker**." It goes under "a **new field number**"; format 1's `completed_at` "is never written" | *Object layouts* |
| `runs/<version>` is deleted "**never**". Compact record: "Identity, parent, the outcome triple, the end event key, the completion time. Status is the existing `ARCHIVED`" | *Object layouts* |
| "A pass walks `archive-due/` in key order up to the retention cutoff and reads each named key once", acting by what the key holds | *Lifecycle*, Archive |
| History is recovered "from the manifest and the FINISH event it names". Only if that event is "**definitively absent**" is it written "from the manifest alone, marked *reconstructed*. Any other read failure propagates and is retried next pass." It is "created only if absent" | *History reconstruction* |
| "Until the pass runs, `History` returns a distinct *history unavailable* error, `RunResult` answers from the manifest and `Wait` is unaffected" | *History reconstruction* |
| "A pass is bounded by its interval and by a count of candidates. Each node keeps, in memory only, the key at which its last pass stopped; the next continues from there and wraps at the cutoff" | *Scalability*, Archive progress |
| "No lifecycle rule may cover `events/`, `archive-due/` or the permanent prefixes" | *Retention classes* |

The plan lists row 9 as depending on rows 3, 4 and 7.

## 2. What `main` does **[R]**

| Step | Where | Behaviour |
|---|---|---|
| Find work | `objstore_archive.go:94` | Lists all of `runs/` and GETs every manifest, live and retained ones included, on every node, every ten minutes |
| Choose | `objstore_archive.go:132` | Terminal, and `completed_at` (field 27) at or before the cutoff. An unreadable manifest is logged on every pass, for good |
| Reap one run | `objstore_archive.go:168` | Ensure history; delete the prefixes `events/…`, `children/<version>/`; delete the cancel sentinel; delete the prefix `signals/<version>/`; delete the manifest last. **The lock is never touched** |
| Ensure history | `objstore_archive.go:204` | GET the record; if missing, rebuild it from the manifest and the FINISH event. If the event is missing too, the run is skipped on every pass |
| Set the clock | `objstore_store.go:670` | `CompletedAt` is the time of the flip, set inside the CAS |
| Read history | `objstore_store.go:1324` | The record; else the terminal manifest and its event; else the record again, which is conclusive because history is written before anything is deleted |
| Read a result | `objstore_store.go:1372` | The manifest's `latest_response`; if the manifest is gone, history's response |

BoltDB's archive is separate code (`store.go:233`): every minute, with no retention period.

## 3. The records

**Marker.** Key `s.key("archive-due", stamp, version)`, the stamp written `%010d`. Empty body,
`putIfAbsent`; an existing object is success. The stamp is taken once per call of `appendFinish`,
outside the CAS's retry, so the marker, the manifest and a reconciled answer agree. A new attempt
by a later claimant takes a new stamp and leaves the old marker redundant.

It is deleted **unconditionally**. `deleteUnchanged` protects nothing on an empty body (CLAUDE.md).
An unconditional delete is safe here because every reason to delete a marker is irreversible: a
compact record stays compact, and a terminal manifest never changes its completion time. A late
marker PUT that arrives afterwards is found over a compact record and deleted.

**Manifest.** One new field, the completion stamp in Unix seconds. Field 27 stops being written.
The number is set in the schema review with row 5: `main` ends at 31, PR 64 takes 32, and row 5
adds `generation`.

**Compact record.** The same `RunManifest` message, so every reader of `runs/` decodes one type.

| Kept | Why |
|---|---|
| `status` = `ARCHIVED` | `manifestTerminal` already accepts it (`objstore_store.go:852`) |
| `resource_type`, `resource_id`, `action`, `run_version`, `parent` | Identity. Row 7 refuses a manifest that does not name the version it was read at |
| **`queue`, `exclusive`** | Not in the RFC's list. They decide the lock key (`Run.stacks`). Without them the key built from a queued run's record is not the one that run held **[T]**, and row 7's check that a manifest belongs to the lock it was reached by would call a leftover lock an error |
| `error`, `halt_kind`, `error_state` | The outcome, for `Wait` |
| `end_event_key`, the completion stamp | The winner's identity; the marker's name |
| `generation` | Not in the RFC's list, but its own migration check wants it on "every manifest and compact record" |

Everything else is dropped: resource, transitions, response, options, trace context, ownership.
A record measured 139 to 183 bytes against 359 to 388 for the manifest, with very short ids **[T]**.
The error text is not truncated, so there is no fixed bound.

**History.** Key and message unchanged: `history/<date>/<version>`, `HistoryEvent`. One new field,
`reconstructed`. The History RPC copies two named fields (`admin.go:208`) and must copy this one.

**A reconstructed record** is `historyFromManifest` over a FINISH event built from the manifest:

| Field | Value |
|---|---|
| id, type, action, error, halt kind, error state | The manifest's |
| response | The manifest's, whatever the outcome. Exact once the FINISH CAS sets it (§8, c) |
| state | A field the FINISH writes, `final_state` (36). It cannot be worked out: an FSM may name a transition `canceled`, as a run settled before it ran ends |
| retry count, iterations, consumed signals | **Unset**, as on a real FINISH (§9, 2) |
| discarded signals | Unavailable |

## 4. One marker, step by step

The FINISH side first. The marker joins the group row 7 already writes before the flip.

| The finisher stops | Left | Repaired by |
|---|---|---|
| During the group: event, resource entry, marker | A live run, perhaps with a marker | The next claimant finishes the run under a new stamp. The marker is kept while the run is live, then deleted as redundant |
| Before the CAS, or the CAS is refused | The same | The same |
| After the CAS | A terminal manifest whose marker is durable | The pass, for everything FINISH's cleanup would have written |

If the marker PUT fails, the CAS is not sent and the FINISH is unconfirmed, as for a failed event
PUT. So no manifest is terminal without a marker.

The pass, for a marker whose key holds a terminal manifest with the marker's stamp:

| # | Step | A crash just after leaves | Repaired by |
|---|---|---|---|
| 1 | GET `runs/<version>`, keep the ETag | Nothing changed | — |
| 2 | GET history; if absent, build it and `putIfAbsent` | History durable, all else as it was | The marker: the next visit finds history and goes on |
| 3 | A child only: ensure the completion entry, then delete the link | An entry, perhaps the link too. Queries show one child | The same |
| 4 | LIST and delete the run's events | Some or no events. History does not need them now | The same |
| 5 | LIST and delete its signals; delete its cancel sentinel | Nothing a reader uses | The same |
| 6 | `putIfMatch` the compact record under step 1's ETag | A compact record and its marker | The next visit finds a compact record and deletes the marker |
| 7 | Delete the marker | Finished | — |

- **Step 2 before step 4** is invariant R: "A terminal manifest's FINISH event exists until its
  history record does." **Step 6 before step 7** keeps the repairer until there is nothing to repair.
- Any error in steps 1 to 6 ends this marker's visit and leaves the marker. It is counted by step.
- Step 6 is not `casManifest`, which reads again and stamps `updated_at`. A 412 means a peer
  compacted the run, or an earlier send of this write did. The marker is left for the next visit.
- Two nodes on one marker are safe: every step is a create-if-absent, a delete of something no
  longer needed, or a CAS that one of them wins.

The other things a key may hold:

| The key holds | The pass |
|---|---|
| A terminal manifest with another stamp, or a compact record | Deletes the marker |
| A live manifest | Leaves the marker, counts it |
| Nothing | Leaves the marker, logs at Error, counts it |
| Anything else, an abort record included until row 6 defines it | Leaves the marker, counts it |
| A read that failed or did not parse | Leaves the marker, counts it |

## 5. When history was lost

| History | FINISH event | The pass | `History` before the pass | `RunResult` |
|---|---|---|---|---|
| there | any | Goes on | The record | The manifest's |
| absent | there | Writes the full record from both | Answered from both, as today | The manifest's |
| absent | absent (a 404 for the key) | Writes a `reconstructed` record | ***history unavailable***, a new error | The manifest's |
| absent | read fails, or does not parse | Leaves the marker | That error | The manifest's |
| there, but not this run's | any | Leaves the run whole and the marker, logs an error and counts it | An error | The manifest's before archival, an error after |
| absent | there, but not this run's | The same | An error | The manifest's |
| read fails, or does not parse | any | Leaves the marker | That error | The manifest's |

Today the third row leaves the run in `runs/` for good and `History` answers not-found **[T]**. An
unreadable record is never rebuilt over.

**Whose record it is has to be shown before anything is deleted.** The review of PR 111 put one run's
record under another's key, and the pass deleted the only true account of the first. A record, and the
FINISH event one is rebuilt from, must now agree with the manifest on the run's version, type, id and
action, the end event, the outcome and the response, and in PR 116 on the final state. A compact record
holds neither of the last two, so after archival they cannot be compared. `History` does not read the
manifest, so it refuses another run's record but not one of this run with another outcome.

After compaction, a missing history record means the operator's lifecycle rule removed it.
`History` and `RunResult` answer not-found. Today's read order stays: record, `runs/`, record again.

## 6. Readers of a compact record

Tested by writing one by hand over a finished run's manifest, on today's code **[T]**:

| Reader | Today's code | Row 9 |
|---|---|---|
| `WaitRun` | Right, typed, with or without history | — |
| `takeLock` over the run's leftover lock | The start succeeds at once | — |
| Cancel | Not found | — |
| `RunResult` | **Nil, though history has the response** | Read history when the record is `ARCHIVED` |
| `History` with no record | "read finish event …: FSM not found" | A plain not-found |
| RPC `Wait` on a halted run whose history has expired | **`CodeInternal`** (`admin.go:126`) | Take the error state from the record, not from history |
| A late FINISH from a finisher that stalled past archival | `ErrLeaseLost`. When the manifest is deleted, as now, it is `errRunSettled` | `errRunSettled` (§9, 5) |
| `cleanUpFinished`, if it ever ran from a compact record | **Writes a history record with no resource and no transitions** | It must never run from one (§9, 5) |

## 7. Progress and requests

**Progress.**

- Each node keeps the last key it handled, in memory. A pass lists `archive-due/` from there with
  `StartAfter`, handles each page with today's fan-out of 8, and moves the position on when the page
  is done. It stops at the first stamp past the cutoff and wraps.
- A pass ends at its interval, after 10,000 markers, or after one full sweep.
- A marker that fails is passed over and met again on the next sweep. A block of them costs one read
  each per sweep and stops nothing.
- A restart loses only the position. The markers are the durable record of what is left to do.
- Each sweep starts at a random stamp between the oldest marker and the cutoff, not at the oldest
  (§9, 4). That costs one LIST of one key per sweep.

**Requests**, for a finished run of one transition. "Today" is measured on the fake **[T]**; the
design is arithmetic.

| | GET | LIST | PUT | DELETE | Total |
|---|---|---|---|---|---|
| Pass today | 2 | 3 | 0 | 5 | **10**, plus a GET of every other manifest in the bucket |
| Pass with row 7 | 2 | 2 | 0 | 5 | **9**, plus the same |
| Pass with row 9 | 2 | 2 | 1 | 5 | **10**, plus a share of one LIST page |
| … a child | 2 | 2 | 2 | 6 | 12 |
| … history missing | 3 | 2 | 2 | 5 | 12 |
| … a redundant marker, or one over a compact record | 1 | 0 | 0 | 1 | 2 |
| … a marker that is kept | 1 | 0 | 0 | 0 | 1, per sweep |

- Each further transition adds **one** DELETE. So does each recorded error and signal event.
- FINISH gains one PUT, beside the two it already sends together. No step is added to its sequence.
- With 20 finished runs inside retention and none due, today's pass costs 20 GET and 1 LIST **[T]**.
  Row 9's costs 2 LIST.

**Metrics.** The reference's list, as counters by result for markers (compacted, redundant, live,
empty, unknown, failed by step) and gauges for the oldest due marker and the sweep's length.

## 8. The known defects

### a. BoltDB: a failed history write loses the run, and so does no fault at all

**Confirmed, and wider than reported.**

- The error of the history transaction is discarded: "NOTE: we don't care about the error here"
  (`store.go:309`). The run's events, links and archive entry are deleted regardless (`:368`).
  With the history database made read-only, one pass left a run with no history and no events
  **[T]**. `Put`'s error is ignored too (`:326`), and a marshal failure skips the write but not the
  delete (`:319`). Those two look unreachable in practice **[R]**.
- **New: with no fault injected**, eight writers of 60 runs each and the archive loop signalled
  continuously left 2, 0, 0, 2 and 1 runs of 480 with no history, over five runs **[T]**.
- **New: the process crashes.** Two other runs of that test, out of seven in all, died with SIGSEGV
  in `boltStore.archive`, one at the event delete (`store.go:371`) and one at the archive entry's
  delete (`:385`) **[T]**. A `recover` cannot catch it.
- The cause, by reading **[R]**: the loop keeps slices that bbolt says are "only valid for the life
  of the transaction". `archiveKey` (`:276`), `childrenToDelete` (`:342`) and `eventsToDelete`
  (`:359`) all outlive theirs and point into a memory map that is by then reused or unmapped. The test drives the loop far harder than its one-minute tick, so
  the rate in service is lower; I do not know what it is.
- A missing end event unmarshals as an empty one without error (`:260`), so such a run would be
  archived as a success **[R]**.

**Placement: not row 9's design. Its own pull request, first, with no change to what is stored.**
It is written: PR 97. PR 98 has it for v0.1.x and stays an untouched draft, since JP has stopped work
on that line. Copy each key inside its transaction. Delete a run's records only after the history transaction that
holds it has committed. Check every error. Leave a run whose end event is missing. `store.go` is
identical on `release/v0.1`, so the fix applies there as it is.

### b. Object storage: a lock whose delete failed blocks the resource once its manifest is reaped

**Confirmed [T].** `takeLock` answers `AlreadyRunningError` for a lock with no manifest
(`objstore_store.go:340`), and `reapRun` deletes the manifest without looking at the lock. The start
is refused until a claim scan reaps the lock. That scan needs a node that registers the type.

**Placement: row 9 fixes it, by compaction.** The key is never empty again, so `takeLock` finds a
terminal record and reaps the lock itself. This was tested with a hand-written record **[T]**. The
pass does not need to touch the lock.

Deferred with the rest of v0.1.x: `reapRun` could call `releaseLock` before it deletes the manifest: one GET and one
conditional DELETE per run.

### c. A halted run's `RunResult` changes when it is archived

**Confirmed, and it is not only halted runs.** Every state was run on both backends, on `main` at
`6435a1a` **[T]**. The run's first transition returns `first`; its second ends it.

| The run | `RunResult`, object: before archival | Object: after | BoltDB: before and after |
|---|---|---|---|
| Succeeds, returning `second` | `second` | `second` | `second` |
| Aborts, fails for good, or is canceled in the second | **`first`** | **nil** | **nil** |
| Aborts, and returns a response with the error | **`first`** | **nil** | **nil** |
| Aborts, having recorded no response | nil | nil | nil |
| Succeeds, but the manifest write of its last COMPLETE failed | **`first`** | `second` | Not possible: one transaction |

| | `History` |
|---|---|
| Either backend, before or after archival | The record, with the halt kind and the state. **For a halted run its FINISH carries no response, always**, even where `RunResult` answers `first` |
| Object, before archival, history record lost | The same, rebuilt from the manifest and the event. `RunResult` still answers from the manifest |
| Object, after archival, history expired | Not found, for any run. `RunResult` answers nil with no error, for any run |

The manifest keeps the last recorded response whatever the outcome. The FINISH event carries one only
if the run did not halt (`interceptor.go:36`), and history and BoltDB have nothing else to answer
from. In the last row of the first table the canceller logs the failed append and goes on
(`interceptor.go:143`), and FINISH does not correct the manifest (`objstore_store.go:673`).

**What the consumer does.** `ampbase-io/ampbase` calls `RunResult` in five places. The lead read
them and their callers; I have not, so this is their account.

| Call site | Reads | An error from `RunResult` |
|---|---|---|
| `pool/provision.go:211`, `tofu/tofurun.go:148`, `directory/teardown.go:134`, `directory/deleteorg.go:317` | Successful runs only, after a `Wait` with no error and no halt. Nil decodes to an empty message | Returned, as "outcome unknown" or "read … result" |
| `configstore/deploy_run.go:741`, `resultOf`, from `deployMoves` | A run that `deployOutcome` found finished without error | Returned, as a failed read |
| The same, from `deployOutcome` (`:803` to `:822`) | **A halted run.** It decides from that response whether the deploy was refused, and with which cause, or only unfinished | Returned, as a failed read |

So the consumer depends on what the object backend answers before archival. An earlier revision of
this note recommended that a halted run have no result; that would have made every refused deploy
read as unfinished, and is withdrawn. **ampbase loses a refusal that way today**, when a refused
deploy is first asked about after its run was archived.

The lead checked where ampbase records a refusal: the step that meets it returns it as an ordinary
response (`deploy_run.go:178` to `:183`, called at `:431` to `:433`), and a later transition,
`refuse` (`:441` to `:457`), reads it and aborts. So a completed transition records it before the
halt, and the rule below covers it.

**The rule: `RunResult` is the last response the run recorded, whatever its outcome, on both
backends, before and after archival. Nil means it recorded none.** Two changes in one pull request:

1. **The finisher puts the last recorded response on every FINISH event**, halted or not. BoltDB and
   history then have it, so archival keeps it. The compact record need not carry it.
2. **The FINISH CAS copies the event's response to the manifest.** That mends the stale result, which
   every one of the five calls can read today, and makes a reconstructed response exact.

Neither costs a request or adds a field. I tried both in a throwaway copy: every bold cell above
that says nil became `first`, the last row's bold `first` became `second`, no other cell of the first
table changed, and the root test suite passed **[T]**.

- **Visible beyond `RunResult`:** `History` of a halted run gains a response, on both backends.
- **It is not retroactive.** A halted run whose FINISH was written before the change answers nil once
  archived, as now.
- **A limit that stays: a response returned together with the error that halts the run is not
  recorded**, by any version:
  the CANCEL event carries none (the third row). The rule keeps that. A transition that means to
  explain a refusal has to do it in an earlier transition's response, or in the error.
- v0.1.x could take both changes as they are. Deferred.

**Placement: PR 117, against `main`**, since the review of PR 111 asked for the final response to be
persisted at FINISH. PR 111 needs it, and no longer keeps halted runs unarchived. PR 117 also clears
the response a request reused for a second start still held, which every FINISH would have recorded.

## 9. Where the reference is ambiguous or wrong

| # | The reference | The problem | What I would build |
|---|---|---|---|
| 1 | Reconstructed response: "manifest's latest response, exact" | Stale after a failed COMPLETE, and more than a halted run's own FINISH carries (§8, c) | The last recorded response on every FINISH event, and on the manifest at the flip. Then "exact" is right |
| 2 | Retry count, iterations, consumed signals: "derived: the last recorded values" | A real FINISH carries none of them (`finishEvent`, `interceptor.go:57`). A run that retried twice had none in its event **[T]**. A reconstruction would claim more than the record it replaces | Leave them unset |
| 3 | "Each further transition adds two DELETEs" | It writes one COMPLETE event, so one **[T]** | Correct the text |
| 4 | Capacity in workers, as if they add up; "a restart begins at the oldest marker" | Nodes that walk one list in one order meet the same runs. Two nodes over 40 due runs sent 374 and 408 requests: nearly everything twice **[T]**, on today's pass, which has the same shape | A random start for each sweep. Dividing the work between nodes stays out, as the reference says |
| 5 | "The manifest names **its** event: the winner … runs cleanup with its event", and "the fence check precedes the terminal check" | A compact record names its winning event. A FINISH confirmed only after archival would run cleanup from it and could write a gutted history record **[T]**. The record has no fence to check either | `ARCHIVED` is asked first and answers `errRunSettled`, as CLAUDE.md already rules for an archived manifest. `reconcileFinish` counts a win only on `COMPLETE` |
| 6 | The pass handles an abort record, and row 6 is not among row 9's dependencies | The record does not exist yet. Whether its marker waits out the retention period is not said | An unknown shape is kept and counted. Whichever row lands second adds the branch. The same cutoff applies |
| 7 | "`History` and `RunResult` answer not-found" once history expires | Today `RunResult` answers nil with no error, which also means "no response" | Not-found for an archived run whose history has expired, halted or not, since the compact record cannot say whether it recorded a response, and for a version with no run. Both backends. RPC `Wait` then answers from the compact record with no result, not with an error |
| 8 | "Until the pass runs, `History` returns … *history unavailable*" | Read literally, it would refuse a run whose event is still there, which `main` answers today | Only when the event is absent as well |
| 9 | "No lifecycle rule may cover `events/`" | `ArchiveDisabled` is documented for "operators who bound growth with S3 lifecycle rules alone" (`objstore.go:58`). With it set everywhere, nothing is reclaimed or repaired | Keep it as a per-node switch. Document that at least one node must run the loop |
| 10 | Accepted orphans: three kinds | A cancel checks the run and then writes, so its sentinel can land after the pass (`objstore_cancel.go:34`). A signal checks again and withdraws, but not if its sender stops in between (`objstore_signal.go:40`). A stray sentinel is listed by every heartbeat sweep | Add `cancel/` and `signals/` to the offline sweep |
| 11 | "Definitively absent (a consistent read answers not-found)" | `getObject` reports every 404 as not-found, a missing bucket included (`objstore.go:509`) | Only a missing key counts |
| 12 | Early collection through clock skew is covered; late is not. Nor is a history rule shorter than the retention period | A clock ahead delays collection by as much. A short history rule makes the pass write the record again | Accept both. Document that the history rule must outlast `ArchiveRetention` |
| 13 | Compact record: "identity, parent, …" | Omits `generation`, `queue` and `exclusive` (§3) | Keep them |

The plan also says rows 4 to 10 build "the format 2 store as its own implementation of `Store`".
JP decided on 2026-12-22 to build it in place, and this note follows that.

## 10. Row 7, and the split

**What row 9 needs from row 7** (as its note has it, at `37f855f`):

| | For |
|---|---|
| The event and the resource entry written together before the flip, both waited for | The marker joins that group |
| The completion entry's key, and one function that ensures the entry and then deletes the link | Step 3 |
| The archive no longer deletes `children/<version>/` | Otherwise a parent's archive drops running children: `ActiveChildren` went from 1 to 0 **[T]** |
| `getManifest` refusing a body that does not name its version | "Anything else" in §4 |

Row 7 puts the last three in its own scope already, so nothing is asked of it that is not there.
Row 9 does not need the read paths or `Runs`. In turn row 9 closes two of the gaps row 7 leaves
open: a lock over an archived manifest, and `Wait` after history expires.

**Where the two notes differ.** They do not contradict each other. The crash matrix in §4 and the
split below take row 7's §6 as done: step 3 is its child repair, moved into the new pass. Three
points meet:

| Row 7's note | This one |
|---|---|
| §4: a manifest that belongs to another lock is an error | Holds for a compact record only if it keeps `queue` and `exclusive` (§3) |
| §7: the link of a START that never committed waits for "row 6's abort, row 9's pass" | Row 9's pass collects it only once the abort branch exists (§9, 6). If row 9 lands first, the gap stays open until row 6 |
| §2: `History`, `RunResult` and `Wait` are unchanged | True of row 7. Row 9 changes the first two (§5, §6) |

| # | Pull request | Needs | Generation |
|---|---|---|---|
| 1 | BoltDB archive: loss and crash (defect a) | — | — |
| 2 | Every FINISH carries the last recorded response, and its CAS puts it on the manifest (defect c) | row 4 | +1: what a manifest holds changes |
| 3 | Every reader accepts a compact record. Nothing writes one yet | — | — |
| 4 | The stamp, its field and the marker at FINISH. The present pass reads the new field and deletes the marker it names | 7 | +1 |
| 5 | The marker-driven pass: compaction, the child step, progress, metrics (defect b) | 3, 4 | +1 |
| 6 | Reconstruction, the flag, *history unavailable* | 2; edits the same code as 5 | +1 |
| 7 | `RunResult` answers not-found for a run nothing is recorded of (question 4) | 2 | — |

All are written, as drafts: 1 is PR 97, 2 is PR 117, 3 is PR 103, 4 and 5 are together in PR 111, 6 is
PR 116 and 7 is PR 120. PR 111 starts its sweeps at the oldest marker, as the reference says, until
question 5 is ruled on.

**Order and generations (JP).** One line: 92, 96, 105, 104, 110, 111, 116. Generations follow it, and one
given to a layout is never used for another, on an unmerged branch either: 111 takes 1010 and 116 takes
1011. Until PR 110 is merged into them they still say 1006 and 1007.

**From the schema review (PR 115), agreed:** the compact record keeps `generation`, `queue` and
`exclusive`; `HistoryEvent.reconstructed` is 3; `RunManifest.final_state` is 36, as 35 is row 6's;
`completed_at` is retired by reserving both its number, 27, and its name, with a way left to decode it
from a format 1 manifest for the migration.

## 11. Tests

On `fake.S3`, both backends where the behaviour is shared (`runBackends`). Each fault names the
write it hits. Each control is the rule reverted in the editor.

| Fault or case | Expect | Control |
|---|---|---|
| FINISH's marker PUT fails | No CAS is sent; the run stays live; a later claimant finishes it | Send the CAS regardless |
| FINISH's CAS refused, then a new attempt | Two markers. The first is kept while the run is live, then deleted; the second archives the run | Delete a live run's marker |
| FINISH's CAS applied, response lost | The manifest's stamp is the marker's | Take the stamp inside the CAS |
| The process stops after each of steps 1 to 6 | The next pass ends in the same objects as an unbroken one | Move each step past the next |
| History PUT fails | No event deleted; marker kept | Delete events first |
| Completion entry PUT fails | Link, events and marker kept | Delete the link regardless |
| Link, event, signal or sentinel DELETE fails | No compaction; marker kept; done on the next pass | Compact regardless |
| Compaction refused (412), and applied with its response lost | Marker kept, then deleted over the compact record | Delete the marker on any answer |
| Marker DELETE fails | The next pass deletes it in 2 requests | — |
| FINISH event absent | History is written and flagged; the RPC shows the flag | Skip, as today |
| FINISH event read fails, answers 404 for the bucket, or does not parse | Nothing written; marker kept | Reconstruct on any error |
| A record appears between the history GET and its PUT | The record stands | Write unconditionally |
| A marker over an empty key, a live run, an unknown shape | Kept and counted | Delete it |
| A block of failing markers longer than a page (`PageSize`) | Later runs are archived in the same sweep | Stop at the first failure |
| A marker inside retention | Its manifest is not read | Drop the cutoff |
| Two nodes over one backlog | Every run compacted once; less duplicated work than from the oldest | Start at the oldest |
| Lock DELETE fails at FINISH, then the pass runs (b) | The next start succeeds with no claim scan; a queued run's lock too | Delete the manifest; drop `queue` |
| Each reader over a compact record, with and without history | §6 | — |
| A FINISH confirmed after its run was compacted | `errRunSettled`; history unchanged | Accept `ARCHIVED` as a win |
| `RunResult` of a halted run, and of one whose last COMPLETE failed, before and after archival, over the RPC (c) | The last recorded response both times; nil only if there was none | Drop either half of the fix |
| The whole archive suite with `DenyDeletes` on every permanent prefix | Passes | Delete the manifest |
| Request counts of §7 | — | — |
| BoltDB: history write refused | Events and archive entry kept; done on the next pass | Discard the error |
| BoltDB: writers against a continuous archive loop | No crash; every run has history | Keep the slices |

Today's tests that assert a missing manifest after archival, and
`TestArchiveSkipsUnreconstructableHistory`, change with pull requests 5 and 6.

## 12. Decisions, and what was not checked

| # | Question for JP | Decision, or recommendation while it is open |
|---|---|---|
| 1 | Release the BoltDB fix (defect a) as v0.1.1, before any of row 9? | **Deferred.** JP has stopped v0.1.x, and no v0.1.1 is planned |
| 2 | Backport the small lock fix (defect b) to v0.1.x? | **Deferred**, with v0.1.x |
| 3 | A halted run's `RunResult` is the last response it recorded, on both backends, before and after archival (§8, c)? | **Decided: yes**, on `main`. PR 117. v0.1.x is deferred |
| 3a | A successful FINISH puts its response on the manifest? | **Decided: yes**, on `main`. PR 117. v0.1.x is deferred |
| 4 | `RunResult` answers not-found, not nil, for an archived run whose history has expired or a run that never existed? | **Decided: yes.** PR 120, both backends. The RPC `Wait` still answers the outcome |
| 5 | Sweeps start at a random marker, where the reference says the oldest? | **Yes.** Otherwise more workers mostly repeat each other |
| 6 | Keep `ArchiveDisabled`, documented as needing at least one node without it? | **Yes** |
| 7 | An archived run answers a late finisher `errRunSettled`, ahead of the fence check? | **Yes.** It is what `main` answers now |
| 8 | Leave the abort branch to whichever of rows 6 and 9 lands second? | **Yes** |
| 9 | Correct the reference for §9 in a docs change of its own? | **Yes**, once these are ruled on |

Questions 5 to 9 are open.

**Not checked:**

- A real bucket, by this row. Row 1's run on Tigris (PR 118) measured two answers it relies on: a GET
  of a missing key is 404 `NoSuchKey`, and `StartAfter` works. The design's request counts are
  arithmetic, and its latency and capacity are unknown.
- §6 was tested with hand-written records. PR 111 has since built §4 and §7, on the fake only.
- How often the BoltDB crash happens at the loop's normal pace. The fix (PR 97) ended it under the
  stress test: 60 failures in 60 runs before, none in 60 after.
- `ampbase-io/ampbase`, by me. What §8 says of its call sites is the lead's reading.
- Rows 5 and 6 beyond what the reference and PR 64 say, and row 7's code, which I have not seen.
- The repository's whole test suite was not run; this change is documentation only.
