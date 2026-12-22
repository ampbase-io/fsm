# Shared schema review: rows 4, 5, 5b, 7, 8 and 9, before row 6

The plan has the shared records reviewed together before row 6 starts. This lists every stored
record those rows add, change or remove on object storage, taken from the branches, and what does
not fit. JP has answered its questions (§5). Row 6 is permanent START occupation: a START that never committed gets an *abort record*
at `runs/<version>`.

| Row | Pull request | Read at | Generation |
|---|---|---|---|
| 4, format record | #92 | `6552fd6e` | 1001 |
| 7, committed discovery | #96 | `070550ee` | 1002 |
| 5, ownership | #104 | `219d7188` | 1003 |
| 5b, queue admission | #110 | `c14f8225` | 1004 |
| 8, bounded `Runs` | #105 | `19c4ba33` | 1002, unchanged: it stores nothing new |
| 9, archive | #111 | `eed1fc34` | 1006 |
| 9, reconstruction, stacked on #111 | #116 | `db3063c7` | 1007 |

The table and §2 describe the branches as they were read, before they were restacked; §3, 1 has the
numbers they merge with.

**[T]** marks what I ran on a trial merge of all of these but #116, which came later. It is not
pushed. The rest is by reading, #116 included.

## 1. Result

- **No field number is used twice.** `RunManifest` 32 and 33 are row 5's, 34 and 36 are row 9's, 35
  is row 6's.
  `HistoryEvent` 3 is #116's.
- **With its conflicts resolved, the trial merge passes the root suite with `-race` [T].**
- **Six things do not fit** (§3). Two are in open pull requests: the compact record drops
  `generation`, and the generation numbers do not survive merging. One appears when rows 5 and 7
  meet. Three are for row 6, and the worst is that every reader takes an abort record for a live run
  and **a claim pass claims it**.
- Row 6 needs one enum value and one field, and no change to the lock or the roster (§4).

## 2. The records

### Keys

| Key | Body | Written by | Read by | Deleted by | Row |
|---|---|---|---|---|---|
| `format` | `StorageFormat` | `New` on an empty prefix | `New` | never | 4, new |
| `runs/<version>` | `RunManifest` | START; then every event, claim and release; the archive pass | everything | **never**, from row 9. Until then the archive pass | 5, 9 |
| `locks/<type>/<id>/<action>[/<version>]` | `ResourceLock`, was a bare ULID | START | claim scan, START over a held lock, queries | FINISH, a scan or a START, each under the ETag it read | 5 |
| `nodes/<node_id>` | `NodeLiveness` | registration, renewal, a fence by a peer or by itself | registration, claims | never | 5, new |
| `nodes-epoch` | `NodeEpoch` | registration | registration | never | 5, new |
| `queues/<name>` | `QueueFile` | admission, release, heartbeat | the same | never | 5b |
| `runs-by-resource/<type>/<id>/<~version>/<action>` | empty | FINISH, before the flip | `Runs`, `LatestRun` | never | 7, new |
| `runs-by-parent/<parent>/<child>` | empty | the child's FINISH cleanup; the archive pass | `Children` | never | 7, new |
| `children/<parent>/<child>` | the child's version | a child's START | `Children`, `ActiveChildren` | the child's cleanup or archive pass, after its completion entry. Was: the parent's archive | 7 |
| `index/…` | | | | | 7, removed |
| `archive-due/<stamp>/<version>` | empty | FINISH, before the flip | the archive pass | the archive pass | 9, new |

`events/`, `history/`, `cancel/` and `signals/` keep their keys, and their messages but for one
field of `HistoryEvent`. With #116 the archive pass can also write a `history/` record from the
manifest alone, by a conditional create, when the FINISH event is gone. From row 9 the objects under
these prefixes are reclaimed through the marker instead of a listing of `runs/`.

### Fields

| Message, field | Number | Type | Written by | Read by | Row |
|---|---|---|---|---|---|
| `StorageFormat.generation`, `state`, `migration` | 1, 2, 3 | int32, enum, string | `New`; the migration | `New` | 4 |
| `ResourceLock.run_version`, `parent` | 1, 2 | textual ULIDs | START | `run_version`: every lock reader. **`parent`: checked for form, used by nobody yet** | 5 |
| `RunManifest.lease_expiry` | 23 | | removed, reserved | | 5 |
| `RunManifest.owner_epoch` | 32 | int64 | START, claim; cleared by a release | claims, the fence | 5 |
| `RunManifest.generation` | 33 | int32 | START | claims, releases | 5 |
| `NodeLiveness.epoch`, `expiry`, `fenced`, `registrant` | 1–4 | int64, int64, bool, bytes | see keys | see keys | 5 |
| `NodeEpoch.last` | 1 | int64 | registration | registration | 5 |
| `QueueJob.admission` | 4 | textual ULID | admission | release, heartbeat, reclaim | 5b |
| `QueueJob.owner_node` | 2 | | as before | operators only | 5b |
| `RunManifest.completed_at` | 27 | int64 | **nobody**, from row 9 | nobody | 9 |
| `RunManifest.completion_stamp` | 34 | int64 | the flip to terminal | the archive pass | 9 |
| `RunManifest.status` = `ARCHIVED` | 1 | existing value | the archive pass | every reader | 9 |
| `RunManifest.final_state` | 36 | string | FINISH | the archive pass, for a record built from the manifest alone | 9, #116 |
| `HistoryEvent.reconstructed` | 3 | bool | the archive pass, on a record built from the manifest alone | callers of the history API; the library does not act on it | 9, #116 |

`RunManifest` 35 and `RunState` 5 are row 6's (§5). Next free: `RunManifest` 37, `ResourceLock` 3,
`QueueJob` 5, `HistoryEvent` 4, `RunState` 6.

### The shapes of `runs/<version>`

| Field | Manifest | Compact record (row 9) | Abort record (row 6, proposed) |
|---|---|---|---|
| `status` | `PENDING`, `RUNNING`, `COMPLETE` | `ARCHIVED` | a new value |
| type, id, action, `run_version`, `parent` | yes | yes | yes, from the lock's key and body |
| `generation` | yes | **missing**, should be there | yes |
| `queue`, `exclusive` | yes | yes | not known (§3, 4) |
| `error`, `halt_kind`, `error_state` | when halted | when halted | `error` |
| `completion_stamp` | once terminal | yes | **yes**: the reference omits it (§3, 5) |
| `end_event_key` | once terminal | yes | no |
| owner, `lease_epoch` | yes; kept by a terminal manifest | no | no |
| cause | no | no | a new field |

A record without a `lease_epoch` is safe only because nothing acquires a terminal run.

## 3. What does not fit

**1. The generation numbers collide on merging.** Rows 5 and 7 both branch from row 4. Merged, they
are a layout that is neither 1002 nor 1003. If `main` keeps row 5's 1003, a bucket that a build of
#104 wrote opens under it, and its finished runs have no resource entry: `Runs` omits them without
an error. The same holds for 1004, and for 1006, which was built without rows 5 and 5b. My own note
in #95 said a merge takes the next number only after a *higher* one, which is not enough.

> **JP's rule, 2026-12-22.** "Assign generations in merge order, never reusing a generation
> previously assigned to a different storage layout, including unmerged branches. The next unused
> number is 1008."

The branches are now one stack, and merge in its order:

| | #92 | #96 | #105 | #104 | #110 | #111 | #116 | row 6 |
|---|---|---|---|---|---|---|---|---|
| Generation | 1001 | 1002 | none of its own | 1008 | 1009 | 1010 | 1011 | the next unused after row 9 |

#104 and #110 are restacked and carry their numbers, at `f4b6944f` and `8c4cb026`. #111 and #116
take theirs as they are restacked. Any other change to what is stored takes the next unused number.

**2. The compact record drops `generation` [T].** `compactRecord` copies named fields, and 33 did
not exist on its branch. Archiving a run of generation 1006 leaves a record of generation 0. No
reader is misled today, because `claimable` refuses a terminal run first. Row 9's own note and the
migration's verification both want the field. *Fix: one line in #111 once row 5 is under it.*

**3. An abort record is a live run to every reader [T].** I stored one with an unused status, 5. The
code knows the terminal states and takes all others for live:

| Asked | Answer with an abort record |
|---|---|
| **claim** | **claims it**, and would dispatch a run that has no request |
| `Runs`, `Children`, `ActiveRuns`, `ActiveChildren` | list it |
| `Wait` | waits until its context ends |
| the archive pass, by reading | keeps the marker for good, as `unknown` |

A new generation keeps older builds away, so this is row 6's own list of places to change, not a
fault in a branch. *Row 6 should also make `claimable` refuse any status it does not know.*

**4. A queued run's abort record breaks queries [T].** Row 7's `readLock` rebuilds a run's lock key
from its record and fails if it is not the key it read. Whether the key carries the version depends
on `queue` and `exclusive`, and a lock states neither. For an abort under a version-qualified key,
`ActiveRuns` and `Runs` return an error for the whole resource. *Row 6 should answer an abort record
before that check. It compares type, id and action with the lock's key, and the version with the
lock's body (`ResourceLock.run_version`), because the key of an unqualified lock does not hold it.
Where the key does carry a version, that has to agree as well. No new lock field is needed.*

**5. An abort record has to name its marker.** The reference lets a later reader of the lock create
the marker "if it is absent", but its list of what an abort record holds has no time in it. A second
aborter would use its own clock and write a second marker. *Row 6 should set `completion_stamp` on
it. The field's comment, which speaks of a FINISH only, then needs widening.*

**6. An empty manifest is counted by row 5 and not after row 7 [T].** On #110 alone a claim pass
reports it as a violation of kind `ownership`. With #96, `getManifest` refuses it earlier
(`errManifestMismatch`): it is logged and `fsm.object_storage.violations` stays at 0. Row 7's
refusal is the better one. *Done in #104, which now has row 7 under it: `resolveLock` counts
it, and an owner that meets one stops the run.*

### Wording and smaller points

- **`completed_at` (27)** is left declared and unwritten where `lease_expiry` (23) is reserved.
  Reserving it too stops a later change from writing it by accident. Buf reports both alike.
- **`lease_epoch`** is "raised by every acquisition and by nothing else" in the reference and in row
  5's comment. In #104 a claim that gives up on an unanswered write also raises it, so that the
  write cannot land. It is still never reset or reused. Both texts should say *an acquisition, or
  one given up*.
- **The reference's compact record** omits `generation`, `queue` and `exclusive`.
- **`checkFence`** is changed by rows 5 and 9. The merged order is: archived answers
  `errRunSettled`, then the owner tuple is compared.
- **`firstKey` and `listPages`** have a different signature on each of rows 5, 7, 8 and 9. Those are
  compile errors, not silent ones.
- **An empty 200 for a manifest** could be written over by a release in #104 until `219d7188`, and
  the run lost. This review found it. Row 7's check in `getManifest` closes it a second time.

## 4. What row 6 needs from each row

| Row | Needs | There today? |
|---|---|---|
| 4 | The next generation number | Yes |
| 5 | The lock's `parent`, to write the abort's parent and delete its link | Stored. `parseLock` checks it and returns only the version, so it has to return both |
| 5 | A START that lost its create's answer told apart from one that did not commit | **Not fully.** The owner tuple is there, but `adoptRunManifest` uses it to decide whether the START succeeded, when it only decides whether the lease is this node's to install. A START whose run a peer has since claimed gets `ErrLeaseLost`, and one whose run has since finished gets `AlreadyRunningError`, though both committed. Row 6 has to answer *committed* to both, whoever owns the run now, and to recognize an abort record before an unowned START takes any manifest at its version for its commit |
| 5 | `claimable` refusing an abort | No (§3, 3) |
| 5b | Nothing. Admission follows reading a manifest, so an aborted START never has an entry | — |
| 7 | The link's key; readers that leave an abort out; `readLock` accepting one | The key only (§3, 3 and 4) |
| 9 | The marker's key, `completion_stamp`, and a branch in the pass that deletes an abort's events and link, then the marker | The first two. The pass keeps what it does not know, so nothing is lost before the branch exists |

For row 6: `RunState` 5, `RUN_STATE_ABORTED`, and `RunManifest` 35, the cause: by its
starter, by a scan, or excluded at migration. `HistoryEvent` 3 is taken by #116's `reconstructed`.
`RunState` is also in the RPC API, so clients can see the new value.

## 5. Decided by JP, 2026-12-22

| # | Question | Answer |
|---|---|---|
| 1 | A numbering rule for generations | **Yes**, in the words of §3, 1 |
| 2 | `RunState` 5 and `RunManifest` 35 for the abort record, `HistoryEvent` 3 for `reconstructed` | **Yes** |
| 3 | The abort record carries `generation` and `completion_stamp` | **Yes** |
| 4 | The compact record keeps `generation`, `queue` and `exclusive`, and the reference says so | **Yes** |
| 5 | Reserve `completed_at`, in row 9 | **Yes** |

Row 6 may start. Of the fixes to make as the branches merge, point 6 of §3 is done in #104; point 2
is #111's.

## 6. Not checked

- Anything on a real bucket.
- BoltDB's records. #97 and #103 touch its archive and are not part of this schema.
- The migration's records (row 11), beyond the fields named here.
- That the authors of rows 4, 7, 8 and 9 agree. I read their branches and did not ask.
- A resolution of the merge conflicts other than mine. The trial merge shows that one exists.
