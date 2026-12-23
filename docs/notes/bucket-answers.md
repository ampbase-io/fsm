# What a Tigris bucket answers

Several open pull requests rest on how storage answers a request that the in-memory S3 answers
only by our own choice. These are the answers of a real bucket, measured on 2026-12-22 and 23.

| | |
|---|---|
| **Bucket** | Single-region, by the owner's statement. Two APIs agree. S3's `GetBucketLocation` answers the one region `iad`, as measured here. Tigris's management API lists the bucket with regions `["iad"]`, type Regular, private, as read by the lead through the owner's Tigris connector on 2026-12-22, not by this test |
| **Endpoint** | `https://t3.storage.dev`, path-style, from one machine outside the bucket's region and through its HTTPS proxy |
| **How** | `TestBucketAnswers` (`objstore_answers_test.go`), which records the response before the SDK interprets it. Retries are off |
| **Runs** | Seven: five on 2026-12-22 and two on 2026-12-23. Questions were added as they went: ETags and a missing bucket from the third, old ETags, races and key order in the fourth, fifth and last, the read after a refused write in the last two, and the read after an accepted one and after a race in the last. That one made the recording. The key could read the lifecycle configuration only in the second, which followed the owner giving it the Admin role on the bucket, and could not again in the last. Every question asked more than once was answered the same each time |
| **Volume** | In each run: each question 3 times with the leader-routing header and 3 times without; each read-back 50 times with and 50 without |
| **Left behind** | Nothing: from 236 to about 330 objects in each run, under a prefix of its own, deleted, and a listing of it is empty. The bucket was empty before, and is not versioned |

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
| PUT `If-Match`, the ETag of bytes that were replaced and have come back | **200** |
| DELETE `If-Match`, the ETag of bytes that were deleted and written again | **204** |
| 16 requests at once on one object: creates, swaps under one ETag, or swaps and deletes under one ETag, 6 rounds of each a run | One accepted, every time. The rest refused, with 412, 409 or 404, which the test does not tell apart. The object was then as the accepted request left it: its body and ETag, or gone after a delete. That read was made in the last run, and is leader-routed |
| LIST of 13 keys with spaces, punctuation, `/`, `%`, capitals and characters beyond ASCII | In byte order |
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

From #111 on no manifest is deleted, which leaves only the roster. #104 fixed both.

**The fake now gives these answers.** On `main` it gives its own to the requests below. None of them is an
option any more, except the ETags: `fake.S3.ContentETags` can be cleared. Only the two tests of a late
admission do, `TestLateAdmissionMeetsADrainedQueue` and `TestLateAdmissionCannotLand`, which hold the roster
to both kinds of ETag.

| Asked | The fake on `main` | Tigris, and the fake now |
|---|---|---|
| The ETag of a PUT | One of its own for every write | The MD5 of the body |
| PUT `If-Match` with an old ETag, the same bytes back after others | 412 | 200 |
| DELETE `If-Match` with an old ETag, the same bytes back after a delete | 412 | 204 |
| DELETE `If-Match`, key missing | 412 | 404 `NoSuchKey` |
| Any request for a bucket that does not exist | As if for a key of the one it has | 404 `NoSuchBucket`. GET and LIST were asked of Tigris, the others not |
| A condition that fails | 412 with no code | 412 `PreconditionFailed` |
| HEAD of an object, or of the bucket | 501 | 200, or 404 with no body |

**`If-Match` proves what an object holds, not that nobody wrote it since.** This is the rule for
`deleteUnchanged` in CLAUDE.md, and it applies to a conditional PUT too. The MD5 was measured only for
single PUTs; a multipart upload was not asked, and the backend makes none.

**It still differs in three ways, on purpose.** It has no location to give. It refuses a key of 1,025
bytes, as S3's documented limit is 1,024. And it fails a test that sends `If-Match: *` under a permanent
prefix, which the backend must never do.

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

The answers are recorded in `testdata/answers-tigris.json`: for each question, every distinct answer to
a leader-routed request. `TestFakeAnswersLikeTigris` puts the same questions to the fake on every run of
the suite, and fails on any difference. To ask a real bucket, and hold it to the recording:

```
FSM_ANSWERS_BUCKET=<bucket> go test -run TestBucketAnswers -v -count=1 .
```

with the AWS SDK's environment (`AWS_ENDPOINT_URL_S3`, `AWS_REGION`, credentials) set. It takes about
two minutes, logs the count of each answer, and fails if one is not what the backend expects or not the
one recorded. It writes only under `fsm-check/<ulid>/`, which it empties; a run that is killed leaves
that prefix. A key from outside it that a listing returns is not deleted, and fails the test. It reads the
bucket's settings and changes none.

**To record anew**, add `FSM_ANSWERS_RECORD=1`, against a Tigris bucket and no other. A run that failed
records nothing. Do so after adding a question, and read the diff: an old answer that changed means
Tigris did. Answers about the one bucket or key, which are its lifecycle, its location and
`HeadBucket`, are logged and not recorded.
