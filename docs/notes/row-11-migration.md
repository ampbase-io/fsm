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

**3. Let the runs finish.** Cancel those that will not in time: ones that wait for a signal, a long delay or another run, and ones that repeat without end. `Cancel` by version. A run that has
started runs its finalizers. One that is still waiting for its first step ends without them: nothing of it has happened yet.

**4. Confirm that the store is drained:**

```
fsmmigrate inventory -bucket $BUCKET -prefix $OLD_PREFIX -drained
```

It says `DRAINED` and exits 0 only if there is no unfinished run, no lock and no queue entry. An unexpired lease is only ever on an unfinished run. A record or key it cannot read
counts as something left. Its report lists all of them, under `left`. Settle each, and **write down the ones you accept**, with the version and why: step 6 goes by that list.

| Left | What to do |
|---|---|
| `runs/<version>` | It has not finished. Back to step 3. If it cannot be drained, accept it as abandoned: see *What is given up* |
| `locks/…`, and its run has finished | A finish was cut off. A v0.1.x worker removes it at its next claim scan |
| `queues/<name>`, and its run has finished or is not there | A worker died with it. v0.1.x drops it only when something else uses the queue. It blocks nothing on the new prefix: check that its run is over, and accept it |
| `locks/…` or `queues/<name>` of a run you abandon | It goes with the run: accept it too |
| Something it cannot read | Look at it, and put it right or remove it. It may be a run, so it is never accepted |

With something accepted, `-drained` goes on refusing, and that is right: from here on it is the list that decides, not the exit status.

A service that wants to check this for itself, before it opens the new prefix, calls `format1.Left` with the S3 client it already has: it returns the same list. Give it the old
prefix alone, and keep the new prefix out from under the old one, or the new store's keys count as left. It takes a prefix with nothing under it for drained, where the command refuses it, so a mistyped
one passes. It does not know what you accepted, and it does not stand in for steps 5 and 6.

**5. Stop the v0.1.x fleet, and revoke every key it had.** List the keys with access to the bucket, and do not go by memory. Try one, and see it refused: a change to a key
takes about 20 seconds.

**6. Confirm once more, and decide.** Run `inventory` again with a read-only key. A worker may have taken a start between steps 4 and 5, so hold **every** entry under `left` to the list of step 4:

- Nothing is left, or only what the list has: go on.
- **Anything that is not on the list, or cannot be read: stop.** For a run, give the fleet its key back and return to step 3.
- `INCOMPLETE` is no answer. Run it again.

**7. Start format 2 on the new prefix.** One worker first: it writes `format`. Then the rest, then the ingress. **Keep the resources of abandoned runs out of it** until the old workers
have stopped and what each run did outside the store has been looked at and settled.

**8. Keep the old prefix, read-only, for as long as its history is wanted.** Suspend the lifecycle rules that would expire it, and give nobody a key that writes to it. Delete it when nobody needs it.
Keep all of it and not `history/` alone: v0.1.x finishes a run before it writes the history record, and goes on if that fails. Such a run passes for drained, and only its manifest under
`runs/` and the FINISH event the manifest names, under `events/`, tell how it ended.

**Never start a resource on the new prefix while it may still have a run on the old one.** The lock that keeps two runs of a resource apart is per prefix. In the order above that cannot happen,
because nothing starts on the new prefix before the old one is drained, and the resources of abandoned runs are kept out. The cost is that no run starts anywhere from step 2 to step 7.

**Going back.** Until step 7, give the v0.1.x fleet a key and start it. After that the two stores are separate: the old fleet could be started again, but it knows nothing of what ran on the new prefix.

## What is given up

- **History.** `History`, `Runs`, `Children`, `RunResult` and `Wait` on the new prefix answer `ErrFsmNotFound`, or nothing, for a run of the old one. Format 2 refuses to open the old prefix
  (`ErrStorageFormat`), and v0.1.x needs a key that writes. What is left is to read the objects under `history/` directly: each is a serialized `HistoryEvent`, under the date
  the run was started on in the time zone of the worker that wrote it.
- **A run that cannot be drained is abandoned.** Such a run ignores its cancel, its FSM is one no worker registers any more, or it holds no lock, so that no worker finds it. Its state stays on the
  old prefix, and whoever owns the resource has to clean up. **Look at what it has already done first.** Its finalizers may have run: v0.1.x runs them before it records the FINISH, and a worker can die in between.
  And until step 5 is done a worker may still be running it. Cleaning up without looking could do the work twice, or under a run that goes on.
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
