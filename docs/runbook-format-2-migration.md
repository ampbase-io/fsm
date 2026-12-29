# Runbook: moving a v0.1.x store to storage format 2

For an operator with a bucket that v0.1.0 or v0.1.1 wrote. It is one offline operation, in place. Every process
that uses the store is stopped for all of it. **A backup is the only way back**, and only until an upgraded worker has run.

> **Not usable yet.** Today's builds convert to a development format that no release reads. Until the release, use this only on a
> store to be thrown away, with `-development` on `convert -apply` and `activate`.

The reasoning is in the [design note](notes/row-11-migration.md) and the [reference](rfc-object-storage-commit-and-discovery-reference.md), *Migration*.

## What you need

| | |
|---|---|
| **A bucket that format 2 can run on** | On Tigris a Single-region or Multi-region one, without snapshots or versioning. **`fly storage create` gives a Global one, which cannot be used.** Step 1 checks it, while there is time |
| **The tool** | `go build ./cmd/fsmmigrate`, from a clean commit. The same binary for every step |
| **The probe** | `go build ./cmd/storageprobe`, from a clean commit, on two machines in two regions |
| **A read-only key** | For `inventory` and `verify`, and for `convert` without `-apply` |
| **The migration key** | May read, write and delete under the store's prefix. Made at step 3, revoked at step 10. One person holds it |
| **The worker key** | For the upgraded fleet. Allow-only, and with **no role on the bucket**: on Tigris a `Deny` does not override a role. It may not delete under `runs/`, `runs-by-resource/`, `runs-by-parent/`, nor delete `format` or `nodes-epoch` |
| **The probe's key** | For `storageprobe` alone: may read, write and delete in the whole bucket, and read its settings. Revoked with the migration key |
| **An administrator's key** | To restore a backup, which no other key here can |
| **A second bucket** | For the backup, outside the reach of the fleet's keys |

The tools take credentials and the endpoint from the AWS SDK's environment. In the examples:

```
BUCKET=...            # the bucket
PREFIX=fsm/           # the store's prefix, as the fleet has it configured
MIGRATION=...         # a ULID, made once, before step 4, and used to the end
```

**Reports and inventories name your resources.** Keep them private, and with the backup.

## Before the window

**1. Look.** None of this disturbs the live fleet.

First the bucket. Run `storageprobe`, one process in each region, with `FSM_PROBE_MODE=verify` and without `FSM_PROBE_PROTECTIONS`. It writes only under `fsm-probe/`, and cleans up. If it does not approve
a cross-region deployment, for the bucket's location or its versioning above all, **do not migrate this bucket**: step 7 would refuse it too, and by then only the backup leads back.

Then the store:

```
fsmmigrate inventory -bucket $BUCKET -prefix $PREFIX
```

- `STOP` lines have to be resolved: see [What stops it](#what-stops-it). `unexpired_lease` is expected while the fleet runs.
- `note` lines do not. Read them once: [What the notes mean](#what-the-notes-mean).
- It also counts the store, which is what the window depends on. How long a conversion takes has not been measured on a real store.

**2. At least an hour before the window**:

- Deploy the v0.1.x fleet with `ArchiveDisabled: true`. From then on it deletes no run. A delete that was sent just before the stop could otherwise land after the conversion, and nothing prevents it.
- **Suspend every lifecycle rule that expires anything under the prefix**, those on `history/`, `index/` and `events/` that v0.1.x's documentation asks for included. Write them down. A record that expires during the window makes a store
  that can never be verified. Step 10 says which come back.

## The window

**3. Stop everything, then shut it out.**

1. Keep the id and the secret of one of the fleet's keys, for step 7.
2. Stop ingress, then every worker and anything else that starts runs or sends cancels and signals.
3. **Revoke every key any of them ever had.** List the keys with access to the bucket, and do not go by memory. An idle v0.1.x
   worker writes nothing, so nothing in the bucket shows that one is left. The revoked key is the only proof.
4. Try one request with a revoked key and see it refused. A change to a key takes about 20 seconds.
5. Wait 15 minutes, for requests that were already accepted. This is a margin and not a proof.
6. Make the migration key.

**4. Back up, and take the inventory.**

1. Copy everything under the prefix to the second bucket, **under the same prefix**, with any S3 tool.
2. Take the source inventory. It is written only if nothing stops the migration:

   ```
   fsmmigrate inventory -bucket $BUCKET -prefix $PREFIX -migration $MIGRATION -out source.inventory
   ```
3. Hold the copy to it:

   ```
   fsmmigrate inventory -bucket $BACKUP -prefix $PREFIX -compare source.inventory
   ```

   This compares ETags. A copy whose tool changed them, as a multipart upload does, fails here though its bytes are right: copy again without multipart.
4. Keep `source.inventory` with the backup. Without it the result cannot be verified.

**If anything in the source changes after this, do all of step 4 again**, the copy too, and with a new file name: the tool writes over nothing.

**5. Rehearse.** It lists every write and sends none:

```
fsmmigrate convert -bucket $BUCKET -prefix $PREFIX -migration $MIGRATION -inventory source.inventory
```

Up to here, going back is starting the old fleet with a new key and `ArchiveDisabled` as it was.

**6. Convert. This is the point of no return.** With the migration key:

```
fsmmigrate convert -bucket $BUCKET -prefix $PREFIX -migration $MIGRATION -inventory source.inventory -apply
```

It checks the store against the inventory once more, marks it as being migrated, and converts it. If it stops, for whatever reason:

1. Make sure that its process has exited, and wait the 15 minutes again.
2. Go on with `-resume` in place of `-inventory source.inventory`. It may be stopped and resumed as often as it takes.
3. If it says there is no migration to resume, it had not begun: run the command above again.
4. If it says that a run was converted and its record is gone, something deleted it. Go back to the backup.

**Never run two at once.** The tool refuses a second one that is not a resume, and cannot tell two resumes apart.

**7. Approve the bucket.** Make the worker key, and wait 20 seconds. The lifecycle rules are still suspended. Then run `storageprobe` with one process in each region. Both sign with the probe's own key. The side in
the far region only serves: give it `FSM_PROBE_LISTEN`, on an address nobody else can reach, and the other `FSM_PROBE_PEER` and `FSM_PROBE_PEER_REGION`. Both have `FSM_PROBE_REGION`, their own, and:

| Setting | Value |
|---|---|
| `FSM_PROBE_PROTECTIONS` | `require` |
| `FSM_PROBE_BUCKET`, `FSM_PROBE_KEY_PREFIX` | this bucket and this prefix |
| `FSM_PROBE_WORKER_ACCESS_KEY_ID`, `..._SECRET_ACCESS_KEY` | the new worker key |
| `FSM_PROBE_REVOKED_ACCESS_KEY_ID`, `..._SECRET_ACCESS_KEY` | the key of the old fleet's kept at step 3 |

Go on only if its report says `"approves_format_2": true`. If not, its `refusals` say why. A key or a rule can be put right, and the probe run again, as often as it takes: the store waits as it is. If the bucket itself
cannot be approved, go back to the backup. Keep the report. An approval of another bucket does not count, nor one from before a change to this one's keys, rules or location.

**8. Verify.** With the read-only key:

```
fsmmigrate verify -bucket $BUCKET -prefix $PREFIX -inventory source.inventory -report verified.json
```

Each run writes a new report.

| It says | Then |
|---|---|
| `VERIFIED` | Go on. If it says that versions are excluded, note how many: see `to_be_excluded` below |
| `INCOMPLETE` | It could not read the store or the inventory whole, or the store changed under it. **If it changed, something is still writing**: find it, revoke its key, and verify again |
| `missing`, under `runs-by-resource/`, `runs-by-parent/`, `archive-due/`, `locks/` or `children/` | `convert -apply -resume`, then verify again |
| `missing`, under `history/`, `events/`, `index/`, `cancel/` or `signals/` | A record of the source is gone. If a lifecycle rule was left on, suspend it. Copy the object back from the backup, with the administrator's key, and verify again. **Do not resume first** |
| `missing`, under `runs/` | **Do not resume.** Go back to the backup |
| `surplus`, under `fsm-probe/` | A probe that was killed left it. Delete it, and verify again |
| `surplus`, under `locks/` or `queues/` | A late write of the old fleet: see [Afterwards](#afterwards), and verify again |
| Anything else | Do not activate, and do not repair it by hand. Keep the report. Go back to the backup, or find out why first |

This comes after step 7 on purpose: from the moment the old keys are shown to be refused, what is verified stays as it is.

**9. Activate.** With the migration key, and with the number of excluded versions that you accept, if there are any:

```
fsmmigrate activate -bucket $BUCKET -prefix $PREFIX -verified verified.json -approved probe.json -excluded 0
```

`probe.json` is step 7's report. It makes one write. It refuses unless the verification passed, by this same build of the tool; the approval is of this bucket and prefix, and was finished before the verification began; and
the store lists exactly as it did then. It says "not activated", and why:

| Why | Then |
|---|---|
| The store is not what was verified | Something has written to it, or a lifecycle rule has run. Find out what, and go back to step 8 |
| The approval was finished after the verification began, or the tool is another build | Step 8 again, with this build |
| The approval is from before the source was inventoried, or not of this bucket or prefix, or does not approve | Step 7 again, then step 8 |
| Versions are excluded | Say how many you accept, with `-excluded` |
| Storage failed, or did not answer | Run it again. A store it has activated already is a success |

**10. Start.**

1. **Revoke the migration key and the probe's**, before any worker starts.
2. Start **one** upgraded worker. See it register, claim a run that was unfinished, and finish it. Ask it for `Runs`, `Children` and `Wait` of runs you know.
3. Look at `fsm.object_storage.violations`: it has to stay at zero.
4. Start the rest, then ingress.
5. Put back a lifecycle rule on `history/`, if you had one: it must keep records for longer than `ArchiveRetention`. One on `events/` never comes back. No rule may reach `format`, `nodes/`, `nodes-epoch`, `runs/`,
   `runs-by-resource/`, `runs-by-parent/` or `archive-due/`.

## Going back

| When | How |
|---|---|
| Before step 6 | Give the old fleet a key and start it |
| From step 6 until a worker has started | Delete everything under the prefix, copy the backup back, then as above |
| Once an upgraded worker has run | **Do not.** The backup would undo work that is done, and have it done again |

To restore:

1. Make sure that the converter has exited, **revoke the migration key, and wait the 15 minutes**. Its writes are conditional on what it read, and a restored object is the same as the one it read: a write still on its way would land.
2. With the administrator's key, delete everything under the prefix. What the conversion added is not in the backup, and an old worker would not remove it.
3. Copy the backup back, and check it with `inventory -compare source.inventory`.

## What stops it

| `inventory` says | It means | What to do |
|---|---|---|
| `two_unfinished_runs` | Two runs hold one resource, which v0.1.x could let happen | End one: [below](#ending-one-of-two-runs) |
| `unexpired_lease` | A worker holds the run | Expected on a live fleet. After the stop, a crashed worker's goes within `LeaseTimeout`. One that stays means a worker is running |
| `deleted_while_read` | Something is writing | The same |
| `unknown_key` | A key v0.1.x does not write | Find out whose it is and remove it. `fsm-probe/` is `storageprobe`'s. For `format` or `nodes/`, see [A later version was started on the store](#a-later-version-was-started-on-the-store) |
| `unusable_record` | It does not parse, names another run than its key, or has a field v0.1.x does not know | Read the detail. Restore the object if there is a good copy. Else decide what the run was, and remove what is damaged |
| `contradiction` | Two records tell different stories of one run | Decide which is right, and repair or remove the other |
| `another_end_left` | A finished run lost the event that ended it and its history, and another event tells an end too | If the manifest is right, delete that event |
| `key_too_long` | Format 2 needs a key longer than S3 allows, for an id v0.1.x could just hold | An unfinished run: let it finish on v0.1.x, and start it under a shorter id from then on. The finished run cannot be converted: remove its records, or do not migrate |
| `not_as_inventoried` | The store, or the copy, is not what the inventory has | Find out why, then do step 4 again |

### Ending one of two runs

The tool never chooses. The detail names both runs, how far each got and who owns it.

1. On the running v0.1.x fleet, `Cancel` the unwanted run by its version. If a worker owns it, that is all: it stops, and its finalizers run.
2. If nobody owns it and it holds no lock, no worker will find it. Keep the resource from being started again, and let the other run finish. Its lock goes with it.
3. Give the lock to the unwanted run. `KEY` is the key in the finding, with the prefix before it, and the body is the run's version with no newline:

   ```
   printf %s "$VERSION" > lock
   aws s3api put-object --bucket $BUCKET --key "$KEY" --if-none-match '*' --body lock
   ```
4. A worker claims the run, applies the cancel, and runs its finalizers.

**The step the run was in starts again first**, because v0.1.x looks for a cancel only at its next heartbeat. A short run may finish instead.

## What the notes mean

| `inventory` says | What the conversion does |
|---|---|
| `to_be_excluded` | A start left objects and no run. Its version is closed for good, and `Wait` on it answers `ErrStartExcluded`. **It may have run**, if its history has expired since. You are asked to accept how many there are |
| `lock_to_delete`, `lock_missing` | Deletes a lock nobody needs; gives an unfinished run its lock back |
| `response_not_on_finish` | A run that halted keeps its outcome, and loses the response only its manifest had. v0.1.x stops answering it too, once it archives the run |
| `response_newer_on_finish` | A run gets its real last response, which storage had refused |
| `history_not_under_utc_date` | Copies the record to where format 2 looks. The original stays |
| `finish_event_gone`, `finish_and_history_gone` | Uses what is left. In the second case the history is rebuilt from the manifest once the run is archived |
| `no_completion_time` | Counts the run's retention from the migration |
| `cancel_or_signal_of_no_run` | Nothing |

## Afterwards

**A late lock.** A lock the old fleet had sent before it stopped can still land, however unlikely. It blocks its resource, and nothing else.

1. **It shows as** `fsm.object_storage.violations` with `fsm.violation` = `lock`, and an Error, "resource lock is unusable, leaving it", with its key. A `Start` of the resource fails with "malformed resource lock".
2. Read it, and note its ETag. Go on only if the body is one ULID and nothing else:

   ```
   aws s3api get-object --bucket $BUCKET --key "$KEY" lock
   ```
3. Look the run up, by `Wait` on that version. **If the run is there and has not finished, stop**: this is not a late lock.
4. Delete it, only as you read it:

   ```
   aws s3api delete-object --bucket $BUCKET --key "$KEY" --if-match "$ETAG"
   ```

**A late queue entry.** The same can happen to `queues/<name>`, only for a queue that no run had been admitted to before the migration. Its entry holds a slot for good, and is reported as naming no registration.
Stop the workers that have the queue, delete the object with `--if-match`, and start them: the next run admitted makes it again.

**`index/`** is read by nobody now. Remove it with a lifecycle rule on `index/` alone, once step 10 is done.

**Never let a v0.1.x process at the store again.** It does not know about the format record. Taking the old keys away is what keeps it out.

## A new bucket

Nothing to convert, but the same rules:

1. No v0.1.x process may be able to write to the prefix, even while it is empty: an idle one leaves no trace.
2. Set the keys, protections and lifecycle rules, and have `storageprobe` approve them, **before** the first worker starts. The probe cleans up after itself. If it was killed, delete `fsm-probe/`
   under the prefix, or the first worker refuses it as in use.
3. Start one worker. It writes `format`, and the others go by that.

### A later version was started on the store

A later version refuses a prefix that holds a v0.1.x store. On one that was still empty it writes `format`, `nodes/` and `nodes-epoch`, and v0.1.x workers do not notice.

1. Stop every worker of the later version, and take its key away.
2. If `runs/` holds a run that it started, stop here: two versions have worked on one store, and that is no migration.
3. Otherwise delete `format`, `nodes-epoch` and what is under `nodes/`, with an administrator's key.
