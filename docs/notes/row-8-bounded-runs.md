# Row 8 design note: bounded `Runs`

|              |                                                                                  |
|--------------|----------------------------------------------------------------------------------|
| **For**      | Row 8 of the [commit and discovery RFC](../rfc-object-storage-commit-and-discovery.md)'s implementation plan: a limit on `Runs`, on both backends |
| **Status**   | Design. The code follows as a draft pull request without waiting; §8 lists what is JP's to overrule |
| **Read at**  | `main` at `6435a1a` and PR 96 (row 7) at `3f8dc8d`, which row 8 stacks on. PR 97 (BoltDB archive) at `c9d6869`, read-only |

"Reference" is `docs/rfc-object-storage-commit-and-discovery-reference.md`. **[T]** marks what a
throwaway test showed; the rest is from reading. Nothing was run against a real bucket.

**Summary**

1. `Manager.Runs(ctx, id, fsm.WithNewest(n))` returns the newest *n* runs of the id, oldest first.
   Without the option `Runs` answers as before.
2. On the object backend it lists only the pages *n* entries need. On BoltDB it bounds the answer,
   not the read.
3. An active run counts like any other, by when it was started. **One older than the newest *n* is
   left out.** `Manager.Active` is the query that never leaves one out.
4. BoltDB's `Runs` returns another id's runs when an id contains `#` **[T]**. A limit would let them
   push out the id's own, so that is fixed here.
5. Nothing stored changes, so there is no new storage generation.

## 1. What the RFC requires

| Requirement | Reference |
|---|---|
| Per type: locks first, then the newest *n* entries. Merge across types, drop duplicate versions, keep the newest *n* overall, return them oldest first. Active runs are included | *Reads* |
| Per type 1 LIST, 2 GET per lock, ⌈n/1000⌉ LIST | *Reads* |
| "A backward-compatible option: without it `Runs` behaves as today" | *Reads* |
| "BoltDB implements the same contract from its own tables" | *Reads* |
| Test: newest *n* across two types with active runs, deduplicated, oldest first, on both backends | *Tests* |

"Active runs are included" and "keep the newest *n* overall" can disagree, when an active run is
older than *n* finished ones. I follow the procedure: active runs are candidates, and the cut comes
last (§8, question 1).

## 2. API

| Surface | Change |
|---|---|
| `Manager` | `Runs(ctx, id string, opts ...RunsOptionsFn) ([]ulid.ULID, error)` |
| Option | `WithNewest(n int) RunsOptionsFn`. An *n* below 1 is an error, not "all" and not "none" |
| `Store` | `Runs(ctx, resourceType, resourceID string, newest int)`, where 0 is all |
| RPC | `RunsRequest` gains `uint32 newest = 2`. 0, which every existing client sends, is all |
| `LatestRun` on `Store` | Stays. `Runs` with 1 would read the locks again, and `WaitByID` must list them once |

**Compatibility.** Every existing call compiles. What does not is code that uses the method's type:
a consumer's interface that declares `Runs(context.Context, string) ([]ulid.ULID, error)`, or a
variable of that function type. An older worker ignores the RPC's new field and answers with every
run, so a client that must have a bound also cuts the answer.

**When there are more.** Fewer than *n* versions means those are all. Exactly *n* may or may not be:
the answer does not say, and a caller that needs to know asks for one more. There is no cursor. The
reference has neither, and a flag would change what `Runs` returns.

## 3. Order

A version is the time the run was started, so newest means started last, whatever finished last. Two
runs started in one millisecond are ordered by the random part of their versions, as today.

The newest *n* of each type, merged and cut to *n*, is the newest *n* of all: a run cut from its
type's answer has *n* newer runs of that type alone.

## 4. Object backend

1. Read the type's locks, as `Runs` does now. All of them, whatever *n* is.
2. List `runs-by-resource/<type>/<id>/` with `max-keys` = min(*n*, 1000), and stop at the *n*th
   entry without asking for another page. Entries list newest first.
3. Drop repeats, cut to *n*, return oldest first.

The order row 7 relies on holds with a limit. A run that finishes between the two listings has its
entry by the second, and either it is among the newest *n* entries or *n* newer runs are.

**The answer now depends on storage's order**, where a full listing did not. A bucket that lists out
of order would give a wrong "newest *n*" that looks right, so keys that do not ascend are an error.
That catches disorder within what was read, not a newer entry left for a page nobody asked for.
`storageprobe` checks a bucket's order.

| | Before | After, no option | `WithNewest(n)` |
|---|---|---|---|
| LIST, per registered type | 1 + ⌈H/1000⌉ | same | 1 + ⌈min(n, H)/1000⌉ |
| GET, per type | 2 per lock under the id | same | same |

`H` is the type's finished runs of the id; an empty listing is still one LIST.

### What each storage answer is counted as

| Answer | Counted as |
|---|---|
| Lock listing, lock GET or manifest GET fails | Error, as in row 7 |
| Entry listing fails, or is not a page of this listing | Error, also when an earlier page gave some of the *n* |
| A page with no key that says there are more | Not the end; the next page is asked for |
| A page with fewer keys than asked, and more to come | The next page is asked for. Costs a request, not an answer |
| A page with more keys than `max-keys` | Its first ones, up to *n* |
| Keys out of order | **Error** (new) |
| An entry whose key does not parse | Error, if it was among those read. One past the *n*th is not seen |

## 5. BoltDB

It keeps reading every event key of the id, drops repeats, sorts and cuts. Event keys sort by action
before version, so the newest *n* are not together. What it reads is bounded otherwise: events are
deleted when a run is archived, about a minute after it finishes. So **the newest *n* on BoltDB are
the newest *n* not yet archived**, the retention `Runs` already has there.

Two things a limit makes worse change with it:

| Today | Why it matters with a limit | Change |
|---|---|---|
| An event key is `<id>#<action>#<version>#<event>`, read by the prefix `<id>#`. **`Runs("a")` returns the runs of `a#b`**, and `WaitByID("a")` waits for them **[T]** | They take places among the newest *n* | A key with more separators than that is settled by the id its event records. Other keys are not read |
| A key whose version does not parse is logged and skipped | A short list, which with a limit cannot be seen to be short | An error, as on the object backend |

It still returns every type's runs, registered or not, because its keys do not carry the type.

## 6. What callers see

| Caller | Sees |
|---|---|
| Any call of `Runs(ctx, id)` | The same answer; on BoltDB, without other ids' runs |
| A caller that takes the last element for the latest run | The same with `WithNewest(1)`, for one page of one entry per type |
| "Did I already start this child?" (README) | Must not use a small limit: the run it looks for may be older |
| A consumer's interface over `Manager` | Must add the variadic parameter |

**ampbase, as checked by the lead.** Production calls `Runs` only over the RPC, with an id and
nothing else, so it sees no change. Every call of `Manager.Runs` is in a test, passes `(ctx, id)` and
still compiles. No interface, mock or function variable spells out the method's type, nothing in
production takes the last element, and no check of an id depends on `#`. I have not read that code.

## 7. Tests

Each reverts its fix to be seen failing.

| Test | Backends |
|---|---|
| Newest *n* across two types with active runs, no repeats, oldest first, for every *n* from 1 past the total | Both |
| Finished runs enough to fill *n*, and an unfinished one newer than them: it is in the answer and the oldest finished one is not. From the store, through `Manager.Runs` and over the RPC | Both |
| An *n* below 1 is refused | Both |
| The RPC passes the limit; 0 is all | Both |
| An id with `#` in it stays out of another id's runs | Both |
| A key that does not parse is an error | BoltDB |
| LIST count and `max-keys` for *n* of 1, 1000 and 1001, and on short pages | Object |
| A run finishing between the two listings is in the newest *n* | Object |
| Keys out of order; a failure on the second page | Object |

**Not checked:** a real bucket, latency included.

## 8. Questions for JP

| # | Question | Recommendation |
|---|---|---|
| 1 | With `WithNewest(n)`, is an active run older than the newest *n* left out? | **Yes**, as the reference's procedure has it. Otherwise the answer can exceed *n*, and its order no longer means "newest". `Active` answers the other question |
| 2 | Should the answer say that there are more? | **No.** Ask for *n* + 1. A flag would change the method's results |
| 3 | Should BoltDB fail on a key it cannot parse, where it logs and skips today? | **Yes.** Same contract as the object backend. Only a damaged database has one |
| 4 | Fix BoltDB's `#` ids here? | **Yes**, for `Runs`, and so `WaitByID`. PR 97 does not touch it. `v0.1` has it too; a backport is a separate change |
