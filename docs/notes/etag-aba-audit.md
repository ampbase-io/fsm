# Conditional writes when an ETag can come back

On Tigris an ETag is the MD5 of the body (measured in #118, `docs/notes/bucket-answers.md`). So
`If-Match` proves what an object holds, and not that nobody wrote it since the caller read it. If an
object is changed and then changed back, a write or delete under the old ETag goes through. This note
goes through every request of the object backend that carries `If-Match` and asks whether that can
happen, and what it would do.

**Read at** `main` 60e3564, on 2026-12-24, site by site. Line numbers are of that commit. It was first read on
2026-12-22 at 02f6fc1 (#126), which has every change to the backend that was open then. What #111, #116, #121 and
#143 changed since adds no request with `If-Match`, and neither does #153, merged after that: it changes which
404 a conditional delete takes for done. #124 to #126 are not on `main`, and what they change here is
said where it does.

**Result.** One object was exposed to a returning ETag, and is no longer: the **queue roster**. A finished run could be put back on
it, and held a slot for up to one lease timeout. The roster never went over capacity by this. Since #110 every
write of a roster raises its `revision`, so it never holds the same bytes twice. Neither do manifests, node
records and the epoch counter. A lock can, and that does no harm. One delete of a lock
is unsafe on `main` for another reason, which #124 removes.

## What makes a site safe

A site is safe for either of two reasons:

- **The bytes never come back.** Something in the body only moves one way.
- **The bytes are the whole reason for the write.** If the decision depends on nothing but what the
  object says, and on facts that never change back, then acting on the same bytes later is as right as
  acting on them at once.

A site is exposed when the decision also rests on something outside the object that can change back or
end, such as "this node is still claiming the run".

The case that matters is not a slow loop between a read and a write, which reads again when refused. It
is a **late write**: a request whose caller gave up, and which storage applies afterwards.

## Every If-Match request

| Site | Body | Can the bytes return? | Verdict |
|---|---|---|---|
| **Queue roster**, PUT, `casQueue` (`objstore_queue.go:134`) | Capacity, and one entry per admitted run: version, node, heartbeat, admission id. Since #110 a `revision` | **Not since #110**: every write raises the revision. Before, a drained queue was the same two bytes every time, and any roster returned when an entry was added and removed before the others were renewed | Was **exposed**, for an admission. See below |
| **Manifest**, PUT, `casManifest` (`objstore_store.go:149`) | The run | No. See the next table | Safe |
| **Compact record**, PUT over a finished manifest, `compactRun` (`objstore_archive.go:345`) | Identity, outcome, end event | No. A finished manifest is written once more, by this, and an archived one never. Two passes write the same record, and the second is refused | Safe |
| **Node record**, PUT, `writeNode` (`objstore_node.go:120`): register, renew, fence | Epoch, expiry, fenced, registrant | Not across an epoch or a fencing: an epoch only grows, and `fenced` is never cleared within one. Between renewals only if the node's clock is set back and gives the same millisecond | Safe. A peer fences on the expiry it read. If those bytes are back, so is that expiry |
| **Epoch counter**, PUT, `issueEpoch` (the same) | The highest epoch issued | No. Every write is higher than what it read | Safe |
| **Resource lock**, DELETE, `deleteUnchanged` from `releaseLock` and `reapTerminalLock` (`objstore_store.go:511`, `:1425`) | The holder's run version, and its parent | **Yes, for the same run.** A START's create that is sent again lands after its lock was deleted | Safe. Both delete only for a run that has finished, which is never undone. The bytes name that run, so no other run's lock can match |
| **Lock with no manifest**, DELETE, `deleteUnchanged` from `resolveLock` (`objstore_store.go:1396`) | The same | The same | **Not safe on `main`**, under any kind of ETag. See below |

### The manifest's writers

Status, `lease_epoch`, `event_count` and "has an owner" order every manifest of a run. Each write
moves at least one of them forward and none back. `updated_at` is in seconds and proves nothing.

| Writer | What moves |
|---|---|
| Claim (`claimReserved`) | `lease_epoch` rises by one |
| Start of execution (`SetRunning`) | PENDING to RUNNING. A manifest already RUNNING is not written |
| Every mid-run event (`appendMidRun`) | `event_count` rises. The same event again is not written |
| FINISH (`commitFinish`) | The status becomes COMPLETE |
| Release (`clearOwner`) | An owner goes, at an unchanged `lease_epoch`, and only a claim sets one, which raises it. A release of a claim that may not have landed raises `lease_epoch` in the claim's place |
| Archive (`compactRun`) | COMPLETE to ARCHIVED |

The release's last case is the one that has to beat a late write, and it does so by changing the body.
`TestLateClaimCannotLand` passes with MD5 ETags as well.

## A lock with no manifest

A claim pass deletes a lock that is older than two lease timeouts and has no manifest. The bytes need not come back
for this one to be wrong: the lock never changes, and what it is deleted for, that there is no manifest, can end. A
START whose create of the manifest is slow or lands late then has a run without a lock, and another START of the
resource may run beside it. This is R2 of the regression corpus (#130), and it is not about ETags.

**#124 closes it**: the pass first creates an abort record at the manifest's key, which refuses the late create, and
only then deletes the lock (`finishAbort`). So with #124 every delete of a lock is for a run that has finished or can
never exist.

## The site that was exposed

**The interleaving**, on a queue of capacity 1, before #110:

1. The queue is empty. Node A reads the roster, and sends an admission of run R.
2. The request is slow. A gives up on the claim, looks for its entry, finds none, and writes nothing.
3. Node B admits R, runs it to its end, and takes it off the roster. The roster is empty again, with
   the ETag A read.
4. Storage applies A's admission. **R, which has finished, is on the roster.**

The next run on the queue was refused as over capacity until R's entry was stale: one lease timeout (30 s by
default) after A sent it. Nobody removed it sooner, since only A's acquisition could, and it had ended.

**#110 has step 4 refused**, in the two parts that this note had suggested:

1. `casQueue` raises `QueueFile.revision` on every write, so no roster repeats and no ETag comes back.
2. A node that gives up on an admission writes the roster even when it does not find its entry
   (`leaveQueue`). That refuses a late admission when nobody else has touched the roster in step 3, which was a
   gap under any kind of ETag. Without the revision it would write the same bytes and refuse nothing.

`TestLateAdmissionMeetsADrainedQueue` (`objstore_etag_test.go`) does the interleaving with both kinds of ETag,
and expects the late admission refused under either. With the revision left out its MD5 case fails.
`TestLateAdmissionCannotLand` and `TestRosterNeverRepeats` (`objstore_admission_test.go`), which came with #110,
cover the second part and the revision by itself.

The other three roster writes are safe:

| Write | Why a late one does no harm |
|---|---|
| Removal | It names an admission id. If that entry is there, its removal is still wanted |
| Renewal | It renews the entries it read. Bytes that hold them again mean they were never removed |
| Reclaim of stale entries | An entry with the same heartbeat is staler than it was |

No late write takes the roster over capacity: it lands only on the roster its author counted.

## Objects that carry no If-Match

| Object | How it is written and deleted |
|---|---|
| Format record | Created once with `If-None-Match`. Nothing here updates or deletes it |
| Abort record (#124, not on `main`) | Created once with `If-None-Match`, at the manifest's key. Never written again |
| Cancel sentinel | Created with `If-None-Match`, deleted without a condition once the run has finished |
| Signal marker | The same, once the manifest records it consumed, or the run finished before the send was done |
| Archive marker | The same, once the run is archived or finished under another marker. With #124 also once it is aborted |
| Events, history, links, resource entries | Created with `If-None-Match`. Deletes have no condition |

The form of the ETag changes nothing for these. A late create over a key deleted since succeeds on any
server, because absence always looks the same. Whether each of those is harmless was not audited here.

## How it was checked

- **By reading** each site above, its callers, and every writer of its object.
- **By running** the root test suite against a fake that logs each body a key had held before, with MD5 ETags.
  On 2026-12-24, over `main` at 60e3564 with #129's fake: 32,054 accepted writes, 8,300 of them with `If-Match`.
  **No roster came back.** Tests themselves brought back five manifests. The backend did so once: a renewal
  within the millisecond of the last one wrote a node record over itself, with the same expiry. Locks came
  back through creates, 19 times, as the table says.
- The same run on 2026-12-22 at 02f6fc1, before #110's revision, had 30 rosters come back, each a drained queue.

That the suite passes with MD5 ETags shows little on its own. What a returning ETag did is held by
`TestLateAdmissionMeetsADrainedQueue`, and is R15 of the regression corpus.

**Not checked:** the late write on a real bucket, `cmd/storageprobe`, and a body an operator edits by hand.
