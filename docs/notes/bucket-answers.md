# What a Tigris bucket answers

Several open pull requests rest on how storage answers a request that the in-memory S3 answers
only by our own choice. These are the answers of a real bucket, measured on 2026-12-22 and 23.

| | |
|---|---|
| **Bucket** | Single-region, by the owner's statement. Two APIs agree. S3's `GetBucketLocation` answers the one region `iad`, as measured here. Tigris's management API lists the bucket with regions `["iad"]`, type Regular, private, as read by the lead through the owner's Tigris connector on 2026-12-22, not by this test |
| **Endpoint** | `https://t3.storage.dev`, path-style, from one machine outside the bucket's region and through its HTTPS proxy |
| **How** | `TestBucketAnswers` (`objstore_answers_test.go`), which records the response before the SDK interprets it. Retries are off |
| **Runs** | Four: three on 2026-12-22 and one on 2026-12-23. The key could read the lifecycle configuration only in the second, which followed the owner giving it the Admin role on the bucket. Every other question asked more than once was answered the same each time. The ETag and missing-bucket questions were asked only in the last two, and the read after each refused write only in the last |
| **Volume** | In each run: each question 3 times with the leader-routing header and 3 times without; each read-back 50 times with and 50 without |
| **Left behind** | Nothing: 236 objects in each of the first two runs and 242 in each of the last two, each run under a prefix of its own, deleted, and a listing of it is empty. The bucket was empty before, and is not versioned |

**Result.** Every answer is one that #92, #104, #110, #111 and #116 expect, and that `main` expects
since #104. One mismatch is left, on `release/v0.1`: a PUT with `If-Match` to a key that is gone
answers 404, and that branch takes only 412 for "changed since it was read". **Leader routing changed no answer.** That
says nothing about consistency between regions, since one machine asked.

## Answers

Each was the same every time, with the header and without.

| Asked | Answered |
|---|---|
| LIST, 120 pages a run: an empty prefix, a prefix just emptied, one key, five keys at `max-keys` 1, 2, 5 and the default, and `start-after` a key, between keys and past the last | 200. `KeyCount` and `IsTruncated` on every page. `KeyCount` is the number of keys on the page |
| The same, the continuation token | Present exactly when `IsTruncated` is true. Never repeated in a listing. Every key once, in order |
| PUT `If-Match`, key never written, or deleted and sent its last ETag | **404 `NoSuchKey`** |
| PUT `If-Match`, key exists with another ETag | 412 `PreconditionFailed` |
| PUT `If-None-Match: *`, key exists | 412 `PreconditionFailed` |
| PUT `If-None-Match: *`, key never written | 200 |
| GET, key never written or deleted | 404 `NoSuchKey` |
| GET after a refused PUT or DELETE `If-Match`, or a refused PUT `If-None-Match` | The object as it was, body and ETag, or still 404. No refused write had changed anything |
| GET and LIST, a bucket that does not exist | **404 `NoSuchBucket`** |
| The ETag of a PUT, 600 to 4,097 bytes, 400 writes | **The MD5 of the body** |
| The same bytes written again: over themselves, after other bytes, and after a delete | **The first ETag again** |
| HEAD, key never written or deleted | 404 with no body, so no code. The backend sends no HEAD |
| DELETE `If-Match`, key never written or deleted | 404 `NoSuchKey` |
| DELETE `If-Match`, key exists with another ETag | 412 `PreconditionFailed` |
| DELETE `If-Match`, the current ETag | 204 |
| DELETE, key never written or deleted | 204 |
| GET after a create and after an overwrite, 600 and 4,096 bytes, 400 reads a run | 200 with the body and ETag just written, every time. No empty body and no older one |
| `GetBucketLifecycleConfiguration`, no rule set, a key with the Admin role | **404 `NoSuchLifecycleConfiguration`** |
| The same, a key without that role | 403 `AccessDenied` |
| `GetBucketLocation` | 200, `iad` |
| `HeadBucket` | 200. No header names a region or location type |

## Against the pull requests

| Assumes | Holds? |
|---|---|
| **#92** A listing page without `KeyCount` or `IsTruncated` is refused, so a provider that omits one could never start on a fresh prefix | **Holds.** Both were on every page, the empty prefix included |
| **#92** A page names a token exactly when there is more, and a repeated token is a fault | **Holds** |
| **#92** An empty page can say there is more | **Not seen.** Nothing here makes a bucket answer that way, and the handling costs nothing if it never does |
| **#92, #104, #110** A 200 with an empty body is a failure of storage, never "no record" | **Consistent.** None in 1,200 reads, so refusing one refuses no ordinary answer |
| **#104** A write under an ETag whose object is gone answers 404 or 412, and either is a refusal | **Holds.** It is 404 |
| **#110** A missing roster is a 404 on GET, and a roster that goes between the read and the write is read again | **Holds**, through #104's `isUpdateRefused` |
| **#111** `StartAfter` resumes a listing, together with continuation tokens. It had only been tried on the fake | **Holds**, whether or not the key it names exists |
| **#116** A missing event is `NoSuchKey`, not a bare 404 | **Holds.** A missing *bucket* is `NoSuchBucket`, so the code tells the two apart and the status does not |

**The mismatch: `putIfMatch` on `release/v0.1`.** It maps only a 412 to `errEtagMismatch`, which makes
`casManifest` and `casQueue` read the object again. On this bucket the object having gone is a 404, so
they return an error instead. #104 fixed this on `main`, where either answer is a refusal
(`isUpdateRefused`). By reading, not by a test, the effect on `release/v0.1` is small, because the next
pass reads the object as missing:

| Where | When | Effect |
|---|---|---|
| `casManifest` | The archive loop deletes a finished run's manifest between a read and a write of it | A heartbeat logs an error and settles on its next pass; a FINISH takes the unconfirmed path and reads again |
| `casQueue` | A roster is deleted from outside between the read and the write | That admission, release or heartbeat fails with an error. The next one finds no roster |

**The fake differs in one answer** on `main`: it answers 412 to an `If-Match` DELETE of a missing key,
where this bucket answers 404 `NoSuchKey`. The backend takes either as "not there any more". Its answers
to a GET and to an `If-Match` PUT of a missing key are the bucket's since #104.

**Two more things the fake does not show.** Both are by reading the fake.

- **Its ETags never repeat.** They count writes to the key, where Tigris's are the MD5 of the body. So a
  test on the fake cannot catch a conditional write or delete that an old ETag lets through because the
  same bytes came back. `If-Match` proves what an object holds, not that nobody wrote it since. This is
  the rule for `deleteUnchanged` in CLAUDE.md, and it applies to a conditional PUT too. The MD5 was
  measured only for single PUTs; a multipart upload was not asked, and the backend makes none.
- **It has no missing bucket.** It takes a request for another bucket as one for a key it does not hold.

## The lifecycle question

A bucket with no rules says so with an error, `NoSuchLifecycleConfiguration`, and not with an empty
configuration. That is what `storageprobe` expects. Its lifecycle check, run alone against this bucket,
passes: no rule can expire a guarded prefix. An empty configuration, which it treats as an answer nobody
could read, was not seen.

**The probe's own key must be allowed to read the lifecycle configuration.** A key that may not is
answered 403, which the probe reports as `INCONCLUSIVE`, and that withholds the format 2 approval. The
Admin role on the bucket is enough. Whether a narrower permission is was not tried. What a bucket *with*
rules answers was not asked, since that would mean setting one.

## Not checked

- **Two regions**, and any claim about consistency between them. That is `storageprobe`'s, which this
  machine could not run: it has no single-process form, since with no peer it only serves one. The
  lead ran it separately (below).
- Other location types, and the answers under load, concurrency or a provider fault.
- Latency, which the lead measured separately (below).

## Run by the lead, 2026-12-22

These are the lead's runs on Fly machines, since destroyed, recorded here as reported. They are not
from the test above and were not repeated for this note.

**`storageprobe` from two regions.** Verify mode, built clean from #100's head, 31276a6, with
go1.27rc1. Driver in `iad`, peer in `fra`.

| | `fsm-probe-sr-1038` | `fsm-probe-mr-1038` |
|---|---|---|
| Tigris lists regions | `["iad"]` | `["usa"]` |
| `LocationConstraint` | `iad` | `usa` |
| Location type | PASS | PASS |
| Leader-routed checks | 32 of 32 PASS | 32 of 32 PASS |
| Counter under aborts | 17 acknowledged, counter 17, 5 writes unanswered | 16 acknowledged, counter 18 |
| Successor with the same bytes, deletable under the old ETag | 10 of 10 | 10 of 10 |
| Cleanup | 586 objects deleted, 0 left | 586 objects deleted, 0 left |
| Approved for | Cross-region deployment only | Cross-region deployment only |

The first run's id is 01MAF4GTA2P5D0ZWS8VG5RBF5X. Neither approves storage format 2, because the
protections were not checked. The same-bytes row is why `deleteUnchanged` is kept off keys whose body
can repeat (CLAUDE.md). The probe called `usa` "a single location"; #119 corrects the sentence, and
the verdict stands.

**Benchmark, the "before" for rows 5, 7 and 9.** `main` at 6435a1a, `-benchtime 50x`, from a
shared-cpu-2x machine in `iad` against the `iad` bucket. Built with go1.27rc1, as the probe was; the
lead will build the "after" with the same toolchain.

| Operation | p50, ms | p90, ms | Reads | Writes |
|---|---|---|---|---|
| Start | 117.4 | 131.2 | 0 | 4 |
| Set running | 42.96 | 47.60 | 1 | 1 |
| Transition | 72.87 | 84.33 | 1 | 2 |
| Finish | 149.5 | 193.7 | 2 | 4 |
| Finish visible to a waiter | 85.14 | 106.7 | | |

Idle for one minute with 4 runs held: 6.00 writes a run a minute, 56.00 GETs and 10.00 LISTs a node a
minute.

## Asking again

```
FSM_ANSWERS_BUCKET=<bucket> go test -run TestBucketAnswers -v -count=1 .
```

with the AWS SDK's environment (`AWS_ENDPOINT_URL_S3`, `AWS_REGION`, credentials) set. It takes about
two minutes, logs the count of each answer, and fails if one is not what the backend expects. It
writes only under `fsm-check/<ulid>/`, which it empties; a run that is killed leaves that prefix. A
key from outside it that a listing returns is not deleted, and fails the test. It
reads the bucket's settings and changes none.
