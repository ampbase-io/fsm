# What a Tigris bucket answers

The object backend rests on how storage answers a request that the in-memory S3 answers
only by our own choice. These are the answers of a real bucket, measured from 2026-12-22 to 24, and of a second one on 2026-12-29.

| | |
|---|---|
| **Bucket** | Single-region, by the owner's statement. Two APIs agree. S3's `GetBucketLocation` answers the one region `iad`, as measured here. Tigris's management API lists the same one region, as read on 2026-12-22 and not by this test |
| **Endpoint** | `https://t3.storage.dev`, path-style, from one machine outside the bucket's region and through its HTTPS proxy |
| **How** | `TestBucketAnswers` (`objstore_answers_test.go`), which records the response before the SDK interprets it, and compares a body as the SDK delivers it. Retries are off |
| **Runs** | Thirteen: five on 2026-12-22, two on 2026-12-23 and six on 2026-12-24. Questions were added as they went: ETags, and a GET and a LIST of a missing bucket, from the third run; then the read after a refused write, old ETags, races, key order, the read after an accepted write and after a race; and on 2026-12-24 the writes and deletes to a missing bucket. The last run asked all of them and made the recording, which is the same as the one before it. The tenth was answered a 500 `InternalError` to one conditional create, with "Request body is not seekable", so it failed and recorded nothing. The key could read the lifecycle configuration only in the second, which followed the owner giving it the Admin role on the bucket. But for these two things, every question asked more than once was answered the same each time |
| **What only the last two runs checked** | That each request left with the routing header, or without it, as was meant: the transport is asked what it wrote. That the 16 requests of a race were under way together: they were, all 16, in each of 36 races. That a body passes the SDK's checksum, if the answer has one. That every listed key is in full |
| **Checked since, on the fake alone** | That the listings of the cleanup are ones to believe, by the rule that the questions about LIST go by: the count, whether there is more, the token, bucket and prefix. That no 429 or 409 passes for an answer about the settings. The requests sent are the same as in the last two runs, so the bucket was not asked again |
| **Volume** | In each run: each question 3 times with the leader-routing header and 3 times without; each read-back 50 times with and 50 without |
| **The second bucket** | One run on 2026-12-29, of another bucket in `iad`, without snapshots, from a machine in its region and with no proxy between. It asked every question above again, and for the first time what a listing says of an object. It made the recording: the new answers are added, and every other one is the same as before. `GetBucketLocation` answers `iad`; the location type was not looked up. It wrote and deleted 349 objects |
| **Left behind** | Nothing: from 236 to about 330 objects in each run, under a prefix of its own, deleted, and a listing of it is empty. The bucket was empty before, and is not versioned. A versioned one was asked separately (*A versioned bucket*) |

**Result.** Every answer is one that `main` expects, as of 5a461d4 on 2026-12-24. One mismatch is left, on `release/v0.1`: a PUT with `If-Match` to a key that is gone
answers 404, and that branch takes only 412 for "changed since it was read". **Leader routing changed no answer.** That
says nothing about consistency between regions, since one machine asked.

## Answers

Each was the same every time, with the header and without.

| Asked | Answered |
|---|---|
| LIST, 120 pages a run: an empty prefix, a prefix just emptied, one key, five keys at `max-keys` 1, 2, 5 and the default, and `start-after` a key, between keys and past the last | 200. `KeyCount` and `IsTruncated` on every page. `KeyCount` is the number of keys on the page |
| The same, the continuation token | Present exactly when `IsTruncated` is true. Never repeated in a listing. Every key once, in order |
| LIST, the `Size` and `ETag` of an object just written, one written over, and an empty one. 6 listings, of the second bucket alone | Those of its last PUT |
| PUT `If-Match`, key never written, or deleted and sent its last ETag | **404 `NoSuchKey`** |
| PUT `If-Match`, key exists with another ETag | 412 `PreconditionFailed` |
| PUT `If-None-Match: *`, key exists | 412 `PreconditionFailed` |
| PUT `If-None-Match: *`, key never written | 200 |
| GET, key never written or deleted | 404 `NoSuchKey` |
| GET after a refused PUT or DELETE `If-Match`, or a refused PUT `If-None-Match` | The object as it was, body and ETag, or still 404. No refused write had changed anything |
| GET, LIST, PUT `If-Match`, PUT `If-None-Match: *`, DELETE `If-Match` and DELETE, a bucket that does not exist | **404 `NoSuchBucket`**, to each |
| The ETag of a PUT, 600 to 4,097 bytes, 400 writes | **The MD5 of the body** |
| The same bytes written again: over themselves, after other bytes, and after a delete | **The first ETag again** |
| PUT `If-Match`, the ETag of bytes that were replaced and have come back | **200** |
| DELETE `If-Match`, the ETag of bytes that were deleted and written again | **204** |
| 16 requests at once on one object: creates, swaps under one ETag, or swaps and deletes under one ETag, 6 rounds of each a run | One accepted, every time. The rest refused, with 412, 409 or 404, which the test does not tell apart. The object was then as the accepted request left it: its body and ETag, or gone after a delete. That read was made in the seventh run and each since, and is leader-routed |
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

## Against what `main` assumes

Each row names the pull request that brought the assumption. All are merged.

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

**How the backend reads a 404.** Only the code `NoSuchKey` says that the object is not there (`isNoSuchKey`).
Any other 404, a missing bucket's or one that names no code, is a failure of storage:

| Request | Taken for "gone or changed" | Rests on |
|---|---|---|
| GET (`getObject`) | `NoSuchKey`, since #116 | *GET, key never written or deleted* |
| PUT `If-Match` (`isUpdateRefused`) | `NoSuchKey` or a 412. The caller reads the object again | *PUT `If-Match`, key never written, or deleted* |
| DELETE `If-Match` (`deleteUnchanged`) | `NoSuchKey`, a 412 or a 409. Nothing is reported | *DELETE `If-Match`, key never written or deleted*, and the 412 of a deleted key in a versioned bucket |

Until 2026-12-24 the last two took any 404, so a delete that a missing bucket refused counted as done.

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

**The fake now gives these answers.** It used to give its own to the requests below. None of them is an
option any more, except the ETags: `fake.S3.ContentETags` can be cleared. Only the two tests of a late
admission do, `TestLateAdmissionMeetsADrainedQueue` and `TestLateAdmissionCannotLand`, which hold the roster
to both kinds of ETag.

| Asked | The fake before | Tigris, and the fake now |
|---|---|---|
| The ETag of a PUT | One of its own for every write | The MD5 of the body |
| PUT `If-Match` with an old ETag, the same bytes back after others | 412 | 200 |
| DELETE `If-Match` with an old ETag, the same bytes back after a delete | 412 | 204 |
| DELETE `If-Match`, key missing | 412 | 404 `NoSuchKey` |
| Any request for a bucket that does not exist | As if for a key of the one it has | 404 `NoSuchBucket`. A HEAD was not asked of Tigris |
| A condition that fails | 412 with no code | 412 `PreconditionFailed` |
| LIST, the `Size` and `ETag` of an object | Not given | Those of its last PUT |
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

## A versioned bucket

Asked on 2026-12-23 of a snapshot-enabled bucket, Single-region, made for this. On Tigris a bucket
is versioned when it is created with snapshots enabled, or switched to them later, and
`GetBucketVersioning` answers `Enabled`. `GetBucketLocation` answers `iad`. Every request carried the
leader-routing header, from the one machine described above. The script is not committed.

**Result. The backend works on it as it is, and a deleted key looks deleted.** What changes is storage:
every overwrite and delete keeps the old bytes, and Tigris has no expiry rule to remove them. **Do not
run fsm on a snapshot-enabled bucket** unless something else deletes old versions.

### Listings over delete markers

Each listing was walked to its end once.

| Asked | Answered |
|---|---|
| 60 keys, 55 of them deleted, at `max-keys` 1, 2, 5 and the default | The 5 live keys, once each and in order. Every page but the last was full |
| The same at `max-keys=1`, `start-after` a deleted key, a live key, between keys, and past the last | The live keys after that point |
| 30 keys, all deleted | One page: no key, `KeyCount` 0, `IsTruncated` false, no token |
| 1,200 deleted keys and then one live, at `max-keys` 1, 5 and the default | **One page, holding the live key**, `IsTruncated` false |
| `delimiter=/`, two prefixes holding only deleted keys, two with a live one, and a deleted key beside them | The two live prefixes. `KeyCount` counts them. The same at `max-keys=1` |

**No page was short or empty while saying there was more.** Storage steps over the markers itself, and
they do not count against `max-keys`. More than 1,200 in a row was not tried, so following an empty page
that says there is more is still right.

### Conditional requests over a delete marker

Each asked three times, with the same answer each time.

| Asked | Answered | Unversioned bucket |
|---|---|---|
| DELETE, live key | 204, and adds a marker | 204 |
| GET, deleted key | 404 `NoSuchKey`, with `x-amz-delete-marker: true` | 404 `NoSuchKey` |
| HEAD, deleted key | 404, with the same header | 404 |
| **PUT `If-None-Match: *`, deleted key** | **200: the create succeeds** | 200 |
| PUT `If-None-Match: *`, live key | 412 | 412 |
| PUT `If-Match` its last ETag, deleted key | 404 `NoSuchKey`, and it stays deleted | 404 `NoSuchKey` |
| PUT or DELETE `If-Match` the ETag of an older version, live key | 412, and the object is unchanged | 412 |
| DELETE `If-Match` the current ETag | 204, and adds a marker | 204 |
| **DELETE `If-Match` its last ETag, deleted key** | **412 `PreconditionFailed`** | **404 `NoSuchKey`** |
| DELETE `If-Match`, key never written | 404 `NoSuchKey` | 404 `NoSuchKey` |
| DELETE, key deleted already or never written | 204, and **adds another marker** | 204 |
| The same bytes written again after a delete | The first ETag again, and a PUT `If-Match` that ETag from before the delete succeeds | The first ETag again |
| DELETE of a marker by its version id | 204, and **the deleted object is back** | |

One answer differs, and `deleteUnchanged` takes either as "not there any more". Eight writers at once
gave exactly one winner, whose bytes stayed, in 10 of 10 creates over a marker and 10 of 10 `If-Match`
PUTs.

### `storageprobe`

Verify mode, built from #119's head, 23306f2, with **both sides on one machine**: 32 of 32 leader-routed
checks passed, list-after-create, list-after-delete and paging under churn among them. **It says nothing
about two regions**, although the probe's own verdict reads "cross-region deployment", since it cannot
tell that its two sides share a machine.

The probe's cleanup reported 566 objects deleted and none left. It had left 811 versions and 906 markers,
because it deletes without a version id.

### What the backend leaves behind

The store at fe48ed3 (`main` as of 96e9b02, before #110) ran five unqueued runs of one transition, with archiving off, then sat idle.

| Under | Each run left, besides its live objects |
|---|---|
| `runs/` | 3 old versions of the manifest, about 400 bytes each |
| `locks/` | 1 old version, 28 bytes, and 1 marker |

**An idle node leaves versions too**: its `nodes/` record gained 4 in 35 seconds, at 37 bytes each. At
that rate a node adds about 10,000 a day with nothing running. By reading, a queue's roster gains one at
each admission, release and heartbeat, and archiving adds a marker for each object it deletes and keeps
its bytes. So storage grows with every write and never shrinks.

What Tigris's documentation says, read on 2026-12-23 and not tested:

- "[You only pay for new object versions stored](https://www.tigrisdata.com/docs/snapshots.md)", so old
  versions are paid for.
- "[Object expiration is not supported on snapshot-enabled buckets](https://www.tigrisdata.com/docs/snapshots.md)",
  and a bucket with lifecycle rules
  [cannot be switched to snapshots](https://www.tigrisdata.com/docs/buckets/snapshots-and-forks.md).
- The lifecycle pages do not mention a rule for noncurrent versions.
- The one way given to remove a version is a DELETE with its version id. It also removes that version
  from every snapshot.
- Snapshots can be switched off again. What then happens to the old versions was not found.

### What follows for the backend, the probe and the fake

None of these is fixed here. The owner decided the fourth on 2026-12-23.

- **Nothing in the backend must change for correctness.** It sends no version id, so it can neither
  remove an old version nor bring one back.
- **A delete by version id can bring a deleted lock, manifest or roster back.** Only an operator or
  another tool sends one, and must remove a key's older versions before its marker.
- **Follow-up: `storageprobe` does not check deletes by version id**, by reading. Its protection checks send deletes
  without one. On a versioned bucket a key that may delete versions could still destroy a permanent
  record. Whether a worker key as we scope it is refused was not asked.
- **`storageprobe` now refuses a versioned bucket**, in #136, merged. It reads
  `GetBucketVersioning` from both sides in every mode: Enabled or Suspended is `NOT-CONFIGURED`, and
  anything it could not read is `INCONCLUSIVE`. Run on 2026-12-23 from 6835dad, with both sides on one
  machine, it refused the snapshot-enabled bucket for that alone (32 of 34 checks passed) and passed the
  Single-region bucket of the answers above (34 of 34).
- **`fake.S3` has no versions.** It answers as an unversioned bucket does. The one answer above that differs is
  that to a DELETE `If-Match` of a deleted key: 412 `PreconditionFailed` when versioned, 404 `NoSuchKey` when not
  and from the fake. The backend takes either for a lock that is gone, and no test on the fake shows the first.

### Left behind

Nothing. Six prefixes were written, each new and under `fsm-check/` or `fsm-probe/`: 77, 2,588, 63, 1,717,
636 and 636 versions and markers, each deleted by its version id. `ListObjectVersions` of `fsm-check/` and
`fsm-probe/` then returned nothing. No setting was changed, no snapshot taken and no fork made.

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

| | Single-region bucket | Multi-region bucket |
|---|---|---|
| Tigris lists regions | `["iad"]` | `["usa"]` |
| `LocationConstraint` | `iad` | `usa` |
| Location type | PASS | PASS |
| Leader-routed checks | 32 of 32 PASS | 32 of 32 PASS |
| Counter under aborts | 17 acknowledged, counter 17, 5 writes unanswered | 16 acknowledged, counter 18 |
| Successor with the same bytes, deletable under the old ETag | 10 of 10 | 10 of 10 |
| Cleanup | 586 objects deleted, 0 left | 586 objects deleted, 0 left |
| Approved for | Cross-region deployment only | Cross-region deployment only |

Neither run approves storage format 2, because the
protections were not checked. The same-bytes row is why `deleteUnchanged` is kept off keys whose body
can repeat (CLAUDE.md). The probe called `usa` "a single location"; #119 corrects the sentence, and
the verdict stands.

**Benchmark, the "before" for rows 5, 7 and 9.** `main` at 6435a1a, `-benchtime 50x`, from a
shared-cpu-2x machine in `iad` against a Single-region bucket there. Built with go1.27rc1, as the probe was; the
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

**To record anew**, add `FSM_ANSWERS_RECORD=1`, against a Tigris bucket and no other. A run records only if
everything in it went well, the emptying of its prefix included, which comes first. A request that got no answer,
or a 5xx, 429 or 409 where nothing raced, fails the run, and is never taken for how the bucket behaves.
So does a listing of the cleanup that contradicts itself or leaves anything out. The new
file replaces the old one whole. Do so after adding a question, and read the diff: an old answer that changed means
Tigris did. Answers about the one bucket or key, which are its lifecycle, its location and
`HeadBucket`, are logged and not recorded.
