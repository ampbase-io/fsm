# Row 11: moving from v0.1.x to format 2

|              |                                                                                  |
|--------------|----------------------------------------------------------------------------------|
| **For**      | Row 11 of the [commit and discovery RFC](../rfc-object-storage-commit-and-discovery.md). "Reference" is its [reference](../rfc-object-storage-commit-and-discovery-reference.md) |
| **Decided**  | By JP on 2026-12-29, relayed by the lead: **drain the v0.1.x fleet, and start format 2 on a fresh, empty prefix.** No store is converted in place |
| **Why**      | There is one known user and no production customer. A conversion tool, with its verification and its runbook, is out of proportion to that |
| **Replaces** | The offline, in-place migration of the reference's *Migration* section, and the earlier text of this note |

The old store runs down to nothing, and the new one begins with nothing. No record crosses from one to the other, so there is nothing
to convert or to verify. What has to be true is only that no run is left behind, and that no v0.1.x process can reach the new prefix.

## The procedure

`inventory` is `fsmmigrate inventory` (#181). It only reads, and may run beside a live fleet.

**1. Prepare the new prefix.** It may be in the same bucket or another. It must be empty, and **no key that a v0.1.x process has may write to it**, not even while it
is empty: v0.1.x does not read the `format` record, so nothing in the library would stop it. An idle v0.1.x worker writes nothing, so an empty prefix
does not show that there is none. Give format 2 keys of its own, allowed on the new prefix alone, and check them with `storageprobe`.

**2. Stop new starts** on the v0.1.x fleet: its ingress, its schedules, and handlers that start runs of their own. Leave the workers running.

**3. Let the runs finish.** Cancel those that will not in time: ones that wait for a signal, a long delay or another run, and ones that repeat without end. `Cancel` by version, and
the run's finalizers run.

**4. Confirm that the store is drained:**

```
fsmmigrate inventory -bucket $BUCKET -prefix $OLD_PREFIX -drained
```

It says `DRAINED` and exits 0 only if there is no unfinished run, no lock and no queue entry. An unexpired lease is only ever on an unfinished run. A record or key it cannot read
counts as something left. Its report lists all of them, under `left`:

| Left | What to do |
|---|---|
| `runs/<version>` | It has not finished. Back to step 3 |
| `locks/…`, and its run has finished | A finish was cut off. A v0.1.x worker removes it at its next claim scan |
| `queues/<name>`, and its run has finished or is not there | A worker died with it. v0.1.x drops it only when something else uses the queue. It blocks nothing on the new prefix: note it and go on |
| Something it cannot read | Look at it. It may be a run |

**5. Stop the v0.1.x fleet, and revoke every key it had.** List the keys with access to the bucket, and do not go by memory. Try one, and see it refused: a change to a key
takes about 20 seconds.

**6. Confirm once more**, with a read-only key. A start may have come in between steps 4 and 5. If one did, give the fleet its key back and return to step 3.

**7. Start format 2 on the new prefix.** One worker first: it writes `format`. Then the rest, then the ingress.

**8. Keep the old prefix, read-only, for as long as its history is wanted.** Suspend the lifecycle rules that would expire it, and give nobody a key that writes to it. Delete it when nobody needs it.

**Never start a resource on the new prefix while it may still have a run on the old one.** The lock that keeps two runs of a resource apart is per prefix. In the order above that cannot happen,
because nothing starts on the new prefix before the old one is drained. The cost is that no run starts anywhere from step 2 to step 7.

**Going back.** Until step 7, give the v0.1.x fleet a key and start it. After that the two stores are separate: the old fleet could be started again, but it knows nothing of what ran on the new prefix.

## What is given up

- **History.** `History`, `Runs`, `Children`, `RunResult` and `Wait` on the new prefix answer `ErrFsmNotFound`, or nothing, for a run of the old one. Format 2 refuses to open the old prefix
  (`ErrStorageFormat`), and v0.1.x needs a key that writes. What is left is to read the objects under `history/` directly: each is a serialized `HistoryEvent`, under the date
  the run was started on in the time zone of the worker that wrote it.
- **A run that cannot be drained is abandoned.** Such a run ignores its cancel, its FSM is one no worker registers any more, or it holds no lock, so that no worker finds it. Its state stays on the
  old prefix, its finalizers do not run, and whoever owns the resource has to clean up. Write its version down before step 5.
- **A run's progress.** A long run is waited for or canceled. It is never carried over half done.
- **Queue capacities as stored.** The new prefix takes them from each node's configuration, as any new store does.

## What the parked pull requests would add

#183 to #187 convert a store in place: a sealed inventory of the source, `convert` with resume, an independent `verify`, `activate`, and a runbook. They are kept as drafts, for a user with data to keep. A rehearsal on a real bucket on
2026-12-29 converted seven small stores that v0.1.1 wrote, three of them after the conversion was killed midway, and `main`'s library then ran them. They would need three things first. The library has to
read exclusion records, for STARTs that left objects and no run; that part was taken out of #182 and is in its history. `TestBucketAnswers` has to record what a listing says of an object (branch `claude/row-11-listing-answers`). And #181 as it is
now has to be merged in. The earlier text of this note, at `dbf8be9`, has the requirements on a conversion.

## Found on the way, and still true of `main`

| | What | Where it stands |
|---|---|---|
| 1 | The day in a history record's key was the date in the process's own time zone, so a node in another zone could miss it | #182 files it by the date in UTC |
| 2 | BoltDB has the same | Left as it is: its files stay on one machine, and its existing records would be the ones not found |
