# Row 7 design note: committed discovery

|              |                                                                                  |
|--------------|----------------------------------------------------------------------------------|
| **For**      | Row 7 of the [commit and discovery RFC](../rfc-object-storage-commit-and-discovery.md)'s implementation plan: the resource entry at FINISH, child completion and link eviction, the read paths, query error propagation |
| **Status**   | Design. The code follows as a draft pull request without waiting; §10 lists what is JP's to overrule |
| **Read at**  | `main` at `6435a1a` and PR 92 at `3b81ea6`, which row 7 stacks on. PR 54 at `05a26ed`, PR 59 at `14cfaa1`, PR 64 at `a6a4cb5`, all read-only |

"Reference" is `docs/rfc-object-storage-commit-and-discovery-reference.md`. Everything here is from
reading the code unless it says it was run. Nothing was run against a real bucket.

**Summary**

1. START stops writing `index/`. FINISH writes a permanent `runs-by-resource/` entry beside its
   event, before the flip. A finished child gets a permanent `runs-by-parent/` entry after its flip,
   and only then loses its `children/` link.
2. Queries list locks or links first and entries second, write nothing, and return every storage
   error. The claim scan keeps today's behaviour, reaping included.
3. The reference is silent on one hazard this change creates: **an id short enough to start can be
   too long to finish**, because the entry's key can exceed S3's limit when no START key did. START
   has to refuse it (§5).
4. Two of today's archive steps would break the new invariants and change here, not in row 9 (§6).
5. One pull request, one storage generation.

## 1. What the RFC requires

| Requirement | Reference |
|---|---|
| `runs-by-resource/<type>/<id>/<~version>/<action>`: written at FINISH, before the flip, created if absent, never deleted | *Object layouts*; *Lifecycle*, FINISH step 1 |
| `runs-by-parent/<parent>/<child>`: written by the child's cleanup, after its flip, created if absent, never deleted. The link goes only after it | *Object layouts*; FINISH step 4 |
| `index/` does not exist | *Object layouts* |
| A terminal manifest has its resource entry (T). Every committed run is named by a lock or an entry (D), every committed child by a link or an entry (D′) | *Invariants* |
| Locks before entries; links before entries. Queries return every unexpected storage error and never write | *Reads*; *Lifecycle*, Abort |
| `WaitByID`: the oldest active run, else the newest entry, with the locks listed once | *Reads* |

Not row 7's: the due marker and compaction (row 9), abort records (row 6), the lock message
(row 5), the limit on `Runs` (row 8).

## 2. What `main` does

| | Today | Under row 7 |
|---|---|---|
| `appendStart` | lock, event, `index/` marker, link, manifest, in turn | The marker goes. The order of the rest stays; writing them together is row 6's |
| `commitFinish` | event, then the CAS | event and entry together, then the CAS |
| `cleanUpFinished` | lock, cancel sentinel, history, queue slot. Since #85 a failed step is logged and counted, and returns nothing | Two steps more for a child, under the same rule |
| `reconcileFinish`, `endSettled` (#83, #81) | Settle who won, and end a loser's lease | Unchanged. A reconciled winner reaches the same cleanup |
| `scanLocks` | One scan for claims and queries. It reaps terminal and stale locks, and logs and skips a lock it cannot read | Split: queries read, the claim scan also reaps |
| `Runs` | `index/` only, so it lists failed starts. Skips a key it cannot parse | Locks, then entries |
| `Children` | `children/` only, so it lists failed starts, and is empty once the parent is archived | Links resolved, then entries |
| `ActiveChildren` | One GET per child ever started | One GET per link left |
| `resolveRun` (`WaitByID`) | Per type in map order: active runs, else the whole of `Runs` | §4 |
| `History`, `RunResult`, `Wait` | From the manifest and `history/` | Unchanged |

## 3. The records

Both have empty bodies. Everything a reader needs is in the key.

| | |
|---|---|
| Resource entry | `s.key("runs-by-resource", type, id, inverted version, action)`, each caller-supplied part escaped as in `locks/` |
| Inverted version | All 128 bits flipped, written as a ULID. ULID text sorts as its value does, so an ascending listing gives the newest first |
| Completion entry | `s.key("runs-by-parent", parent, child)`, not inverted: nothing asks for the newest child |
| Where the fields come from | The entry's from the FINISH event and the run version, as `index/`'s were from START's. The parent from the manifest the FINISH committed |
| Writes | `putIfAbsent`; an existing object is success. The fake already fails a test that writes either prefix without a condition |
| Reads | The version is parsed strictly. `ulid.UnmarshalText` accepts any 26 bytes and returns garbage |
| Generation | `storageGeneration` goes to 1002, the next after PR 92's 1001 |

## 4. Reads

| Query | Procedure | Requests |
|---|---|---|
| `ActiveRuns(type, id)` | List the id's locks, resolve each | 1 LIST, 2L GET |
| `Active(fsm)`, `ListActive` | The same over a type, or over all locks | ⌈L/1000⌉ LIST, 2L GET |
| `Runs(type, id)` | The id's locks, then its entries. Union, oldest first | 1 LIST, 2L GET, ⌈H/1000⌉ LIST |
| `LatestRun(type, id)`, new on `Store` | The first entry, `max-keys=1` | 1 LIST |
| `Children(parent)` | Links resolved, then entries. Union, oldest first | ⌈K/1000⌉ LIST, K GET, ⌈C/1000⌉ LIST |
| `ActiveChildren(parent)` | Links resolved | ⌈K/1000⌉ LIST, K GET |

*L* is locks listed, *H* the id's finished runs, *K* links left, *C* finished children.

**What each answer counts as.** "Error" fails the query. The claim scan column is today's behaviour, but for the check of a manifest's version, which is new.

| Answer | Query | Claim scan |
|---|---|---|
| Listing fails | Error | Error |
| A 200 that is not a page of this listing, by PR 92's `usablePage` | **Error**, now for every listing | Error |
| Page marked truncated with no continuation token, or with the token it was asked with | **Error.** The SDK's paginator ends the listing silently on the first and loops on the second | Error |
| A listed key that does not parse | **Error**, naming the key | Log, skip |
| Lock gone since the listing | Skip: its run finished, and its entry is in the listing that follows | Skip |
| Lock GET fails, or its body is not one ULID | **Error** | Log, skip |
| Manifest GET fails, or does not parse | Error | Error |
| Manifest that does not name the version it was read at. An empty body parses, as a run in no state | **Error**, in `getManifest`, so no CAS writes over one either | Log, skip: reading it again finds the same, and it must not stop the other runs' claims |
| Manifest that belongs to another lock or another parent | **Error** | Unchanged |
| No manifest under a lock | An unresolved START, not a run. `ActiveRuns` alone reports it, in state `RUN_STATE_UNSPECIFIED` | Reaped past the stale age, else skip |
| No manifest under a link | Not a child | — |
| Terminal manifest under a lock or link | A finished run, or child | Lock reaped |

**Why nothing is missed.** A run's entry is acknowledged before its flip, and its lock is deleted
only after. So a run that finishes between the two listings was either seen through its lock or has
its entry in the second one. A child's completion entry precedes its link's removal in the same way.

**`WaitByID` over several types.** Today the first type with any run answers, and the types come
from a map, so an id with a finished run in one type and a live one in another resolves differently
from call to call. The reference says "per type" and not how the types combine. I take the rule
`resolveRun` already documents, active before finished, over all types: every type's locks first,
the oldest active run of any; only if none, the newest entry of any. A type costs at most the
reference's 2 LIST and 2L GET. It applies to both backends.

## 5. FINISH

```
1. PUT event  ┐ together          fails: unconfirmed, as a failed event PUT is today
   PUT entry  ┘
2. CAS manifest terminal          the commit
3. end the lease, record the local outcome, publish done
4. cleanup: lock, sentinel, history,
   child only: PUT completion entry, then DELETE link
   queue slot
```

- **Row 3's invariant holds.** The entry precedes the commit, so its failure is an unconfirmed
  FINISH and `reconcileFinish` handles it. The completion entry follows the commit, so its failure
  is logged and counted as a cleanup step. Waiters are released before any of step 4.
- Both writes in step 1 are waited for. If either fails, the CAS is not sent.
- If the completion entry fails, the link stays: it is then the child's only record.
- The RFC lists the due marker in step 1 as well. Row 9 adds it to the same group.
- **A refused FINISH leaves its entry.** A superseded finisher, or a settle that finds the run
  started, has named a run that exists and is still live. `Runs` merges it with the lock, and
  `WaitByID` asks the locks first.

**The key that does not fit.** S3 limits a key to 1,024 bytes. Leaving out the prefix and
separators common to both, the longest key START writes is the event's, about 62 bytes plus id and
action; the entry's is about 46 plus type, id and action. For a type name over 16 bytes the entry is
the longer. Today `index/` has the same shape and START writes it, so such an id fails there with
nothing committed. With the entry written only at FINISH, the run would commit, execute, and fail
every FINISH, running its finalizers on each retry without end. A first version of #96 checked the
entry's key alone. Review found two others that can be the longest: the event's, for a short type
name, whose START then took the lock and failed; and a child's completion entry, under a long prefix,
whose cleanup then failed for good. START therefore checks every key the run writes over its life
(`runKeys`) before its first request, and refuses one over 1,024 bytes with the exported
`ErrIDTooLong`: permanent, so a caller can tell it from storage that failed. Over RPC it is
`InvalidArgument`. A later row that has a run write a new key adds it to that list.

**Empty names.** An FSM may be registered under an empty action, and v0.1.0 runs one on both
backends. Its entry's key then ends in a slash. The code first refused such a key, and one such run
failed every query of its resource for good. The key names its run without the action, so the reader
takes an empty one. Refusing it at registration would break FSMs that work today, and would not help
with the runs a format 1 bucket already holds. An empty id or type, which the object backend also
accepts, leaves an empty segment earlier in the key and is read as any other.

### Interrupted

| The finisher stops | Left | Seen as | Repaired by |
|---|---|---|---|
| During step 1 | A live run; perhaps an event and an entry | Active, once | The next claimant finishes it. Its entry create meets the first and succeeds |
| After step 1 | The same | The same | The same |
| After the flip | Lock, history, completion entry, link, slot as they were | Finished; the child is found by its link | A claim scan or START (lock); the archive pass (the rest); the roster timeout (slot) |
| After the completion entry | The link too | One child: the union drops the duplicate | The run's archive pass |

### Requests

Counted by reading; the tests will assert them on the fake. Latency needs a real bucket, which I
do not have.

| | PUT | GET | DELETE | Sequential steps |
|---|---|---|---|---|
| START, before | 4 | 0 | 0 | 4 |
| START, after | **3** | 0 | 0 | 3 |
| START of a child, before | 5 | 0 | 0 | 5 |
| START of a child, after | **4** | 0 | 0 | 4 |
| FINISH, before | 3 | 2 | 1 | 6 |
| FINISH, after | **4** | 2 | 1 | 6; waiters still released after 3 |
| FINISH of a child, after | **5** | 2 | **2** | 8 |

A queued child frees its slot two requests later than today. A run costs the same number of writes
over its life as before; a child costs two more.

## 6. The archive pass, before row 9

Row 9 rewrites it. Until then it still deletes manifests under `runs/`, and two of its steps change
here because the new records depend on them:

- **It stops deleting `children/<version>/`.** Those links belong to the children. Deleting them
  when the parent is archived loses a child still running, which breaks D′.
- **It repairs a child before it deletes the child's manifest:** ensures the completion entry, then
  deletes the link. The manifest is what names the parent. If it fails, the run is left for the next
  pass, as for history.

It does not ensure the resource entry. The entry was acknowledged before the flip.

## 7. What stays open until rows 6 and 9

| Gap | Until |
|---|---|
| **A run committed over a reaped lock** (reference, defect 4) has neither lock nor entry until it finishes, so `Runs` and `WaitByID` miss it. Today the `index/` marker shows it | Row 6 |
| **The link of a START that never committed** is collected by nobody. Today the parent's archive removes it. It is never reported as a child and costs each query one GET | Row 6's abort, row 9's pass |
| A lock whose manifest was archived reads as an unresolved START, in `ActiveRuns` too | Row 9 keeps the key occupied. A claim scan reaps the lock meanwhile |
| `Wait` on an archived run whose history has expired answers not-found | Row 9 |

All four are on the development line only.

## 8. Dependencies and overlap

| | |
|---|---|
| Row 5's lock message | Queries read a lock through `lockOwner` alone, so the body changes in one place |
| Row 6's abort record | One more case where a lock or link is resolved: not a run, not a child |
| Row 8's limit | A bounded listing of the same prefix |
| PR 54 | Also reports a held lock with no manifest from `ActiveRuns`, through a scan mode; it reaps from queries, which the reference forbids |
| PR 59 | Read repair on `Runs` and `Children`, superseded here. Its concurrent START writes stay row 6's |
| PR 64 | Meets this in `objstore_store.go` around the lock scan. No shared record |

## 9. Tests

Both backends where the behaviour is not a layout's: `Runs`, `Children` and `WaitByID` through the
Manager. The rest is object-only on `fake.S3`. Each fault names its request by method and key. Each
control is the rule reverted in the editor.

| Test | Control |
|---|---|
| FINISH writes the entry before the flip, and an entry that fails leaves the run live, with one run of its finalizers on that node | Write the entry after the flip |
| Entries list newest first, across actions | Store the version uninverted |
| A START that fails at its manifest is in none of `Runs`, `Children`, `WaitByID` | Trust the link; write the marker at START |
| A run finishes between the two listings of `Runs`; a child between those of `Children` | List the entries first |
| A child whose flip was refused stays active and has no completion entry | Write the completion entry before the flip |
| Completion entry fails: link kept, step counted, FINISH succeeds. The archive pass then repairs it | Delete the link regardless; skip the repair |
| A parent archived with one child running and one finished: both still listed | Keep the archive's link delete |
| Every "Error" cell of §4, per query | Log and skip |
| No query sends a PUT or a DELETE, over a terminal, a stale and an unresolved lock. The claim scan still reaps | Reap in the shared read |
| `WaitByID`: an active run in one type beats a finished one in another; locks listed once; an unresolved START is not waited on | First type wins; call `Runs` for the fallback |
| An id whose entry key is too long is refused by START with no request sent; one at the limit finishes | Drop the check |
| Request counts of §5 | — |

## 10. Decisions, and what was not checked

I proceed on the recommendation in each case.

| # | Question for JP | Recommendation |
|---|---|---|
| 1 | `Manager.Active` will include a resource held by an unresolved START, in state `RUN_STATE_UNSPECIFIED`. A consumer that takes any entry for a running run will see one that may never exist | **Yes.** The reference asks for it, and a start on that resource is refused meanwhile. See below for its consumers |
| 2 | `WaitByID` prefers an active run of any type over a finished one of another (§4) | **Yes.** Today's answer depends on map order |
| 3 | START refuses a run any of whose keys would exceed 1,024 bytes (§5) | **Yes.** Otherwise the run can never finish. It was refused before too, by the bucket |
| 4 | The gaps of §7 stay on `main` until rows 6 and 9 | **Yes.** Closing them here would mean building part of those rows |
| 5 | One unreadable manifest fails the whole claim scan of its type, although `claimRuns`'s comment says one bad manifest cannot block the rest. The reference allows a skip | **Leave it here**; a separate change. An explicit `Resume` reports that failure today and a test holds it |

**Question 1's consumers.** The lead read ampbase's four calls of `Manager.Active` (`entrypool.go`,
`assigner.go`, `deploy_run.go`, `rollout_guard.go`). Each matches on the action or version, none reads
the state, and each takes presence for busy, which is the safe side for an unresolved START. I have
not read them myself. `rollout_guard` neither waits on the version nor reads its result: it looks up
the rollout that recorded it as its settle run. For an unresolved START it can find none, and so
reports the channel held and names no rollout, which is the safe answer too. A consumer that did
pass the version on would get:

| On the version of an unresolved START | Answer |
|---|---|
| `Wait` | `ErrFsmNotFound`, at once. It does not wait for the START to create the run |
| `RunResult` | `ErrFsmNotFound` as well, since #120. Before it the answer was nil and no error, which could not be told from a run with no response |
| Either, once the START has created the run | The run's own answer |

**Where the reference is silent or loose**

- How `WaitByID` combines types (§4), and the key limit (§5).
- `Children`'s cost is given as `ActiveChildren`'s plus a listing, so links are resolved with a GET
  each. The text says only "links first, then `runs-by-parent/`". Without the GETs a failed start
  would be listed.
- It gives the completion-entry repair to the archive pass, which is row 9. It is needed as soon as
  the entry exists, because the pass deletes the manifest that names the parent.

**Not checked:** a real bucket, for anything here, the key limit included; what rows 5 and 6 will need of the split scan beyond what their sections say.

**Split.** One pull request. The writes and the reads cannot land apart: either half alone leaves
finished runs that no query lists.
