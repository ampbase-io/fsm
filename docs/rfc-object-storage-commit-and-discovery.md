# [RFC] Object Storage Commit and Discovery Model

|               |                                                                          |
|---------------|--------------------------------------------------------------------------|
|**Created**    |2026-12-19                                                                |
|**Revision**   |8, condensed                                                              |
|**Status**     |Draft, for review. Rows 1 to 10 of the plan are merged; 11 and 12 are in it  |
|**Owner**      |JP                                                                        |
|**Baseline**   |`main` at `3c1197d`. Open pull requests are not baseline                    |
|**Detail**     |[Reference](rfc-object-storage-commit-and-discovery-reference.md): every table, case, test and cost figure|

This is the whole proposal at reading length. Each section ends with the name of the reference
section that holds its detail.

Revision 8 changes how format 2 is built, not what it is. v0.1.0 is released first and its line
carries format 1. `main` then becomes format 2 in place, behind a format record that named a
development generation until the release's 2. The model and the offline migration are unchanged.
*Reference: Changes in revision 8.*

## Overview

On format 1, which v0.1.x runs, a run's index marker and parent link are written *before* the
manifest that commits the run. When a START fails partway, those records describe a run that never
existed, and every query has to either trust them or read one object per run in history to check.

This RFC defines **storage format 2**, which fixes that by making one object decide whether a
run exists and by writing discovery records only for runs that are committed. It also adopts
node-epoch ownership, so idle runs stop writing heartbeats. A bucket moves to format 2 in one
offline maintenance operation.

## Background

What goes wrong on format 1:

1. `WaitByID` can resolve to a start that failed, hiding the last real outcome.
2. `Runs(id)` and `Children` list starts that never happened.
3. Checking each listed run costs one or two reads per run, forever growing with history.
4. A paused START can commit after its lock was reaped: two runs on one exclusive resource, and
   nothing can find the second.
5. A failed START blocks its resource for about a minute.
6. A failed FINISH can leave a run that nothing is executing.
7. Every idle run costs six writes a minute in heartbeats.

*Reference: Background, Defects.*

## Proposal

### The model

Six rules:

1. **`runs/<version>` is decided once and never emptied.** Creating the manifest there commits
   the run. Giving up on a START means creating an *abort record* at the same key, so a late
   START is refused by the storage layer, not by a timer. Archiving shrinks the manifest in
   place to a small permanent record.
2. **An active run is found through its lock. A finished run is found through a permanent
   index entry**, written just before the run is marked finished, keyed so the newest lists
   first.
3. **A child is found through its link while it runs, and through a permanent completion entry
   after.** A parent being archived no longer loses its children.
4. **The finished manifest decides a run's outcome.** A finisher that loses a race records
   nothing.
5. **Archive work is listed in the order it falls due**, so a pass reads only what is ready
   instead of every manifest in the bucket.
6. **A run is owned by a node, not by a per-run lease.** Each node renews one object; idle runs
   write nothing.

What stays in storage:

| Record | Kept |
|---|---|
| `runs/<version>`: manifest, then a ~200-byte outcome record | forever |
| `runs-by-resource/…`, `runs-by-parent/…`: empty index entries | forever |
| `locks/`, `children/`, `archive-due/`: working records | until the run finishes or is archived |
| `history/`: the detailed record and response | your lifecycle rule |
| `events/` | until the run is archived |

*Reference: Object layouts, Lifecycle, Reads, Invariants.*

### What callers see

| | Format 1 | Format 2 |
|---|---|---|
| `Runs(id)`, `Children` | can include failed starts | only runs that exist; optional "newest n" |
| `WaitByID(id)` | can return a failed start; slower as history grows | a real run; cost does not grow |
| `Wait(version)` | not-found once history expires | the outcome, permanently |
| `Start` that fails | resource blocked for a minute, or an error with no version | "aborted", and the resource is free; "unknown", with the version to check; or the storage error, when not even the abort could be stored |
| A waiting run | 6 writes a minute | none |
| Storage errors in a query | sometimes a short list | always an error |

Not provided: a retried `Start` whose first attempt's outcome was unknown can run the work
twice. Preventing that needs an idempotency key, which is a separate proposal.

*Reference: START outcomes, FINISH outcome and recovery, UX.*

### What it costs

| | Format 1 | Format 2 |
|---|---|---|
| START | 4 writes, 4 round trips | 3 writes, 3 round trips |
| FINISH | 3 writes | 5 writes, same round trips |
| A run that waits an hour | 369 writes | 10 writes |
| `Runs` for an id with 1,000 past runs | 1 list, wrong; or ~2,000 reads, right | 2 lists |
| Archive pass at 100,000 runs a day | reads 700,000 manifests | reads 694 |
| Permanent storage | none | ~3 small objects per run, never deleted |

The permanent records are the trade: about 7 GB a year at 100,000 runs a day. Past roughly 100
million records a future format change gets slow, and that is the point to plan compaction.

*Reference: Scalability.*

## Migration

**Replaced on 2026-12-29.** No store is converted in place. The v0.1.x fleet is drained, and format 2 starts on a fresh, empty
prefix: [row 11's note](notes/row-11-migration.md). What follows is the design that this replaced, kept for a user who has data to keep.

One offline operation, in place, with every worker stopped. No binary runs both formats, and
there is no rollback other than restoring a backup.

Three programs: a v0.1.x binary (format 1 only), a migration tool, and the upgraded binary
(format 2 only). A small `format` record in the bucket tells the upgraded binary whether it may
start.

The procedure:

1. At least an hour ahead, set `ArchiveRetention` longer than the bucket has existed, so the old fleet
   stops deleting things. (Longer than the wait is not enough: runs already older than the new
   value would still be collected.)
2. Run `inspect` against the live bucket. It reports size, an estimated window, and conflicts.
3. Stop everything. Revoke the old credentials. Take a backup and check it. Record an inventory
   of every run's fencing token with the backup. If a conflict is then resolved by changing
   anything, take both again.
4. Run `apply`: it validates, converts every record, and stops on anything it cannot resolve.
5. Set the new worker credentials and bucket protections. A worker key is Allow-only and holds
   no bucket role: a `Deny` was measured not to override one. `storageprobe` must approve this
   bucket, the one being activated, with protections required, from two regions, and its report
   is kept. The two-region run on the test bucket validated that configuration only.
6. Run `verify`: a separate, read-only check of every record in both directions, and of every
   fencing token against the inventory. Without the inventory it refuses.
7. Activate, revoke the migration credential, start one worker, check it, start the rest.

What conversion does: every archived run gets its permanent outcome record and index entries
(a finished run whose manifest still exists keeps the manifest);
every run is made unowned, so an upgraded worker picks an active one up where it left off;
fencing tokens are kept exactly as they were; stale locks and links are cleaned; queue capacity
is kept and admissions are cleared.

Estimated window, not yet measured, for conversion plus verification:

| Runs with a surviving record | At 1,000 requests/s | At 5,000 requests/s |
|---|---|---|
| 100,000 | about 9 min | 2 min |
| 1 million | about 1.5 h | 18 min |
| 10 million | about 15 h | 3 h |

Add the stop, the backup and the start. The number of records is bounded by your history
lifecycle rule; `inspect` reports it.

**Effect on node liveness:** its mixed-version rollout, sentinel value and rollback preflight
are no longer needed. #64 was closed, and #104 built the single representation instead.

*Reference: Migration (Procedure, Quiescence, Conversion, Queues, Verification, Recovery
boundaries, Node liveness).*

## Abandoned Ideas

- A rolling, mixed-version migration: four releases and many guards, to avoid a maintenance
  window that is acceptable.
- Preparing part of the migration online: reintroduces the concurrency the offline design
  removes.
- Checking each listed run on read (#59): correct, but the cost grows with history.
- Deleting the manifest at archival: reopens the key to a late START.

*Reference: Abandoned Ideas.*

## Correctness

What was measured on 2026-12-20, by hand, against scratch Single-region buckets:

| Property the design relies on | Result |
|---|---|
| A worker key can be denied deletes under the permanent prefixes | **Works** |
| A worker key can be forced to make only conditional writes there | **Not available on Tigris** |
| A revoked key stops working | **Works**, within seconds (one trial) |
| LIST sees every write, in order, across pages | **Works**, from one region on 2026-12-20 and across two on 2026-12-21, on one bucket |
| An overwritten record can be recovered | **Works** on a snapshots-enabled bucket, at the cost of one kept version per rewrite |

Risks that remain and are accepted or need a decision:

- **Overwrites are not blocked by credential.** Our own code never overwrites a permanent
  record unconditionally, but a stray old binary or an operator with a worker key could. That
  would be detected, not prevented. The node-liveness addendum assumed this was preventable.
- **A late delete from the old fleet.** The provider gives no bound on how long an accepted
  request can take. Step 1 of the procedure makes the dangerous kind at least an hour old
  before the cutover; it cannot be made impossible. Accepted.
- **A stray old binary after cutover** cannot read the new lock format, which stops its claim
  scan, but it can still act on a run addressed by version, such as cancelling one that never
  started. Revoking the old credentials is mandatory, not a backstop. Format 2 also stores a
  run's completion time in a new field, so the old binary's archive loop finds nothing to
  delete.
- **Two live runs on one resource** left by defect 4 stop the migration until an operator ends
  one by name. The tool never chooses.
- **Queue capacity limits running work only under conditions.** A handler that takes longer than
  `DrainTimeout` to return, or a process paused past it, can still be running when its slot goes to
  another run. The first is counted in a metric.
- **One run can execute in two processes.** A node cut off from storage stops its runs before its
  registration expires. What is left is a clock too far ahead, a handler that does not return when it
  is stopped, which has no bound, and a suspended machine. Every write to the run's record is refused for the stale one; what a transition does outside
  the bucket needs to be idempotent or to check the fencing token.

*Reference: Correctness (storage properties, Cases), Regression tests.*

## Implementation Plan

Each row is one or more pull requests, separate from the others. As of 2026-12-29, rows 1 to 10
are merged.

| # | Row | State |
|---|---|---|
| 1 | Storage probe checks for LIST, delete denial, revocation | Merged: #73, #84, #87, #100, #119, #136 |
| 2 | Local execution identity (with the liveness workstream) | Merged: #71, #75 |
| 3 | FINISH outcome and recovery | Merged: #72 (design note), #80, #81, #83, #85, #86, #88, #89 |
| 4 | The format record | Merged: #91 (design note), #92 |
| 5 | Node-epoch ownership (liveness workstream) | Merged: #104, without the rule for format 1 locks, and #121 |
| 5b | Durable queue admission identity (liveness workstream) | Merged: #110, #148 |
| 6 | Permanent occupation and START arbitration | Merged: #124, #125. Design note #122 closed unmerged |
| 7 | Committed discovery | Merged: #96, #126 |
| 8 | Bounded `Runs` | Merged: #105 |
| 9 | Archive | Merged: #97, #103, #111, #116, #117, #120 |
| 10 | Administrative `settle` (`release` accepted, may be left out) | Merged: #178 (design note), #180. `release` is not built |
| 11 | The move from v0.1.x: drain the old fleet to a fresh prefix, with a read-only `inventory` that says whether it is drained. Was: a migration tool, verification and a runbook, replaced on 2026-12-29 | Merged: #179 (note), #181 (`inventory`). The conversion in place is parked: #183 to #187 |
| 12 | Release: the format 2 generation becomes 2. Approved jointly | #191 |

**Two lines.** v0.1.0 was cut from `main` with rows 1 to 3 in it, except #84. v0.1.0 is what
anyone with data on object storage runs until format 2 is released. `release/v0.1` is there
for fixes to it; no further release is planned. `main` is format 2.

**One store, changed in place.** From row 4 on, `main` refuses a format 1 bucket. Until row 12
its format record carried a development generation, counted from 1001 and changed by every
change to what is stored, so two builds with different layouts refuse each other's buckets. JP's rule:
"Assign generations in merge order, never reusing a generation previously assigned to a different
storage layout, including unmerged branches."
`main` is at 2, which is the layout of 1020 and is never given to another. A later change to what is
stored takes 1021, the next unused number. A development bucket is thrown away, never converted.

**The two lines never share a prefix.** `main` refuses a v0.1.x store. v0.1.0 does not read the
record, and a check for it is deferred to the design of the cutover (#102, closed unmerged).

*Reference: Implementation Plan.*

## Decisions

Decided: offline in-place migration shared with node liveness, and backup as the only way back (both
replaced on 2026-12-29, below); permanent records; archived runs converted; conflicts resolved by an operator; the offline
`settle` command; late deletes from the old fleet accepted with a quiet period of about an hour;
no queue order promised after cutover; administrative `release` accepted and optional in the
first delivery; key revocation and LIST completeness probed before implementation starts; no
Object Lock, with a test-suite guard plus detection covering overwrites.

Decided on 2026-12-21: row 2 is #71 plus #75; a protection check that could not complete
withholds approval.

Accepted on 2026-12-21, from revision 7: fencing tokens preserved through conversion and
incremented only by an acquisition; a durable queue admission identity as its own row, with
what it takes for execution to stay within capacity stated; an independent source
inventory required for verification, checked in both directions; a narrow recovery rule for late
format 1 locks (replaced on 2026-12-23, below); the shared lock, manifest and roster schema reviewed jointly before START
arbitration; joint approval of activation.

Decided on 2026-12-22: v0.1.0 is released first, and format 2 is then built in place on `main`; a
development generation from 1001, with 2 reserved for the release; a second read of the format
record after a listing that is not empty; a deadline on the start-up check; an exported
`ErrStorageFormat`; a format record that is empty or does not parse is an error that may pass, not
a permanent refusal.

Also decided on 2026-12-22 and 23: how generations are numbered; the fields the abort and compact
records keep; what a START that failed answers, and that it gives up its version at once; a halted
run's result is its last recorded response; a node that cannot renew its registration stops its own
runs; the list of signals a run left unread stays best effort; nothing starts after a transition until
its COMPLETE is recorded; a cancel after the last transition is too late, and one before it survives a
takeover; a queue entry is tied to its owner's node registration, in place of the roster's heartbeat;
a run's owner writes its manifest without reading it first. *Reference: Decided on 2026-12-22 and
23.*

Deferred on 2026-12-22: a check in v0.1 for the format record. Work on v0.1.x has stopped and no
v0.1.1 is planned; #102 was closed unmerged, and the design of the migration tool decides.

Answered on 2026-12-22: Tigris answers a listing with every field the start-up check requires, as
measured on one bucket (`docs/notes/bucket-answers.md`).

Decided on 2026-12-23: no rule is built for a format 1 lock that lands after activation. Row 11's
runbook has an operator find and remove it. (Moot since 2026-12-29: no v0.1.x process writes to a format 2 prefix.)

Decided on 2026-12-29: **no in-place conversion.** The move to format 2 is by draining the v0.1.x fleet and starting
format 2 on a fresh, empty prefix. There is one known user and no production customer, and the conversion tool is out of
proportion to that. This replaces the offline in-place migration above, with what was decided about its backup, its converted
runs, its late requests and its verification. *Procedure: [row 11's note](notes/row-11-migration.md).*

Answered on 2026-12-23: Tigris steps over delete markers in a listing. The
reference's *Open* list is now empty.
