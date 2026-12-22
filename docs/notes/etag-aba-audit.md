# Conditional writes when an ETag can come back

On Tigris an ETag is the MD5 of the body (measured in #118, `docs/notes/bucket-answers.md`). So
`If-Match` proves what an object holds, and not that nobody wrote it since the caller read it. If an
object is changed and then changed back, a write or delete under the old ETag goes through. This note
goes through every request of the object backend that carries `If-Match` and asks whether that can
happen, and what it would do.

**Read at** 02f6fc1 (#126, `claude/row-7-claim-scan-order-stacked`), which holds every open change to
the backend, on 2026-12-22. Line numbers are of that commit.

**Result.** One object is exposed: the **queue roster**. A finished run can be put back on it, and
holds a slot for up to one lease timeout. The roster never goes over capacity by this. Manifests, node
records and the epoch counter never hold the same bytes twice. A lock can, and deleting it is right
each time.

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
| **Queue roster**, PUT, `casQueue` (`objstore_queue.go:78`) | Capacity, and one entry per admitted run: version, node, heartbeat, admission id | **Yes.** A drained queue is the same two bytes every time, and any roster returns when an entry is added and removed before the others are renewed | **Exposed**, for an admission. See below |
| **Manifest**, PUT, `casManifest` (`objstore_store.go:131`) | The run | No. See the next table | Safe |
| **Compact record**, PUT over a finished manifest, `compactRun` (`objstore_archive.go:300`) | Identity, outcome, end event | No. A finished manifest is written once more, by this, and an archived one never. Two passes write the same record, and the second is refused | Safe |
| **Node record**, PUT, `writeNode` (`objstore_node.go:97`): register, renew, fence | Epoch, expiry, fenced, registrant | Not across an epoch or a fencing: an epoch only grows, and `fenced` is never cleared within one. Between renewals only if the node's clock is set back and gives the same millisecond | Safe. A peer fences on the expiry it read. If those bytes are back, so is that expiry |
| **Epoch counter**, PUT, `issueEpoch` (`objstore_node.go:159`) | The highest epoch issued | No. Every write is higher than what it read | Safe |
| **Resource lock**, DELETE, `deleteUnchanged` from `releaseLock`, `reapTerminalLock` and `finishAbort` | The holder's run version, and its parent | **Yes, for the same run.** A START's create that is sent again lands after its lock was deleted | Safe. Each deletes only for a run that has finished or whose version is aborted, and neither is ever undone. The bytes name that run, so no other run's lock can match |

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

## The exposed site

**The interleaving**, on a queue of capacity 1:

1. The queue is empty. Node A reads the roster, and sends an admission of run R.
2. The request is slow. A gives up on the claim, looks for its entry, finds none, and writes nothing.
3. Node B admits R, runs it to its end, and takes it off the roster. The roster is empty again, with
   the ETag A read.
4. Storage applies A's admission. **R, which has finished, is on the roster.**

The next run on the queue is refused as over capacity until R's entry is stale: one lease timeout (30 s
by default) after A sent it. Nobody removes it sooner, since only A's acquisition could, and it has
ended. With an ETag for every write, step 4 is refused.

`TestLateAdmissionMeetsADrainedQueue` (`objstore_etag_test.go`) does this with both kinds of ETag. It
passes on `main` and at 02f6fc1. Its MD5 case **records the exposure rather than failing on it**, so
that CI stays green: whoever fixes it turns `stranded` to false. With a value in the roster that never
repeats, tried in a scratch copy, that is what the test then finds.

The other three roster writes are safe:

| Write | Why a late one does no harm |
|---|---|
| Removal | It names an admission id. If that entry is there, its removal is still wanted |
| Renewal | It renews the entries it read. Bytes that hold them again mean they were never removed |
| Reclaim of stale entries | An entry with the same heartbeat is staler than it was |

No late write takes the roster over capacity: it lands only on the roster its author counted.

**A related gap that ETags do not cause.** If nobody touches the roster in step 3, A's late admission
lands under any kind of ETag, and strands an entry for a run that is still pending. Tried on the
default fake at 02f6fc1, and it does.

**Suggested fix**, for the lane that owns the roster. Both parts are needed to close both gaps:

1. Add a counter to `QueueFile` that every write raises, so that no roster repeats. This alone closes
   the exposure above.
2. Have a node that gives up on an admission and does not find its entry write the roster anyway. The
   late write is then refused, as `clearOwner` already arranges for a claim. Without the counter this
   does nothing: it would write the same bytes and leave the same ETag.

## Objects that carry no If-Match

| Object | How it is written and deleted |
|---|---|
| Format record | Created once with `If-None-Match`. Nothing here updates or deletes it |
| Abort record | Created once with `If-None-Match`, at the manifest's key. Never written again |
| Cancel sentinel | Created with `If-None-Match`, deleted without a condition once the run has finished |
| Signal marker | The same, once the manifest records it consumed, or the run finished before the send was done |
| Archive marker | The same, once the run is archived, aborted or finished under another marker |
| Events, history, links, resource entries | Created with `If-None-Match`. Deletes have no condition |

The form of the ETag changes nothing for these. A late create over a key deleted since succeeds on any
server, because absence always looks the same. Whether each of those is harmless was not audited here.

## How it was checked

- **By reading** each site above, its callers, and every writer of its object.
- **By running** the root test suite at 02f6fc1 against a fake that logs each body a key had held
  before: about 25,700 accepted writes, 6,100 of them with `If-Match`. Once with an ETag for every write
  and once with MD5 ones. Both runs passed. The only bodies the backend brought back with `If-Match`
  were rosters, 30 times, each a drained queue. A few manifests repeated too, all written by the tests
  themselves. Locks came back through creates, as the table says.

That suite passing with MD5 ETags shows little on its own: no test before this one sent a late
admission across a drained queue.

**Not checked:** the late write on a real bucket, `cmd/storageprobe`, versions before 02f6fc1 other than
the new test on `main`, and a body an operator edits by hand.
