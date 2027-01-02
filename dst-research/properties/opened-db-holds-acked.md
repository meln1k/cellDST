# opened-db-holds-acked — a runtime starts on a database that holds every acknowledged write

Agent P2 (focus: failure recovery). Owned area: eviction-snapshot-reuse.

## What led to it

- `reuse_local_snapshot` (`crates/celld/ltx_repl.rs:3693-3742`) renames `db.evicted` (or `.hibernated`) of epoch E-1 into place as epoch E's baseline. It does this without reading the bucket's tip at that point. The comment says that a live database "needs a remote bound", and the catch-up comes afterwards.
- The local file can be **behind** the bucket for two reasons:
  - the cell database runs `synchronous=NORMAL` (`storage.rs:438-447`), which loses the last commits on an OS crash;
  - `finish_remove_local` renames without a directory fsync (`ltx_repl.rs:3767-3779`).

  It can also be **ahead** of the bucket, holding rows that were staged but never uploaded.
- In the core DST, `lost-write` already judges at every database open, snapshot reuse included (`replica_opened`, `checks.rs:1184-1203`; `StaleSnapshot`). But P1 models neither local loss nor a missing directory fsync, and it keeps databases exactly as they were across a crash.
- The system DST's moonpool storage loses unsynced data on a crash (attrition), so only P2 can produce a stale local snapshot. P2's `lost-write`, however, fires only if a later client read starts after the ack, on the reopened epoch.

## Check

- **Kind:** always. It is a **simulator monitor** in the system DST. The scripted cell host (`sim/io/cell_host.rs`) reports its log at each runtime start: it reads the SQLite append log when `StartRuntime` succeeds, plus the (cell, epoch, process).
- The judge (`judge/checks.rs`) requires that the log hold every value whose write was acknowledged (`end_ms` ≤ the start time) at an epoch below the new one. Otherwise **opened-without-ack**.
- **Excuses:** as for `lost-write`: the write is covered by a loss record (`declared`), or the start comes from an `unowned` answer.
- It also records whether the start reused a snapshot (`info!("reused local eviction snapshot")`, or a `RestoreOutcome` flag), so that coverage can count reuse.

## Failure scenario

1. n0 evicts c at E, which renames `db` to `db.evicted` with no directory fsync.
2. Attrition crashes n0 and keeps the cache. The rename survives, but the last NORMAL-synchronous commits are lost.
3. n0 restarts, re-claims E+1 and reuses the snapshot.
4. The reused image is trusted as the whole base, because no catch-up runs (I2). If the image lost committed frames, for example a `-wal` deleted before its checkpoint, or a failed close preserved anyway, the runtime starts without writes acknowledged at E.

A later write at E+1 then forks from the acknowledged history. `fork` (enforced) catches that only if some read sees both histories.

## Relation to existing checks

Extends `lost-write` (system DST, enforced). It judges at open rather than at the next read, which catches losses on cells nobody reads again in the run and pinpoints the epoch that opened short. The core DST `lost-write` covers the same rule against a world without local loss.

## Planted bug

In `reuse_local_snapshot`, or in the catch-up after it, trust the local file's txid as the epoch's tip and skip applying the bucket's LTX above it. This is a realistic "we already have it locally" optimisation.

**I2: invalid as worded.** No catch-up runs after a reuse, by design (see Corrections). Use instead: `finish_remove_local` preserves the image even when `close_result` is an error, or `release` skips `final_durability_barrier`.

## Simulator gaps

- Whether attrition's `KillKeepCache` actually leaves a `db.evicted` behind the bucket depends on moonpool's unsynced-sector model. This was not verified.
- **Coverage:** a runtime start that reused a local snapshot after a crash of the same machine, at least 5 per 100 fleet seeds.

## Corrections from the open-question investigation (I2)

- **No catch-up follows a reuse.** When `reuse_local_snapshot` renames a `.evicted` file into place, the activation skips the remote restore altogether (`if !reused && !fresh { … }`, `ltx_repl.rs:2424-2426`). The reused image then starts a new LTX lineage at TXID 1 (comment at `:2401-2405`). The local image is the epoch's whole base, by design.
- The design's safety argument has two legs:
  - **Reuse only when nobody else wrote.** The record must still name this node at E-1, which makes the claim `takeover: false` (`crates/logic/lib.rs:4346-4362`; `restore.rs:27-29`).
  - **A `.evicted` image holds everything acknowledged.** It is created only by `release` after a successful `final_durability_barrier` (`ltx_repl.rs:3149-3172`), or by a clean reload's in-place close. A failed close discards it (`finish_remove_local`, `:3750-3766`).
- So the original planted bug ("skip applying the bucket's LTX above the local txid") describes no existing code path. Replacement planted bug: preserve the image even when `close_result` is an error (drop the `Err` arm at `ltx_repl.rs:3750-3763`), or release without `final_durability_barrier`. Either gives an `.evicted` image behind the bucket, which a later reuse opens as the base.
- **New lead, by reading, not run.**
  - `Db::close` releases its read lock and drops the connection (`crates/ltx/src/db.rs:2333-2337`). The result of SQLite's close, including its checkpoint-on-close, is never observed.
  - `finish_remove_local` then renames `db` to `db.evicted` and deletes the old `-wal` (`ltx_repl.rs:3768-3788`).
  - If the last close does not checkpoint the WAL into the database, committed frames are deleted with the `-wal`, and the `.evicted` image is behind the bucket. That can happen when another connection is still open, or when a sync fails under the `storage` extra.
  - This is the concrete failure the check would catch today, if it happens.
- **Reachability is unknown.** The scripted host calls `LtxRepl::release`, which writes a `.evicted` file, on a `StopRuntime` with `StopMode::Rebase` (`sim/io/cell_host.rs:706`). `StopRuntime` is reached: it is absent from the `NEVER effect` line of `/tmp/dst-research-probes/I2/bucket-alarms-0-12.txt`. But neither the stop mode nor a later reuse is counted. The info log "reused local eviction snapshot" is not in trace output, and no probe or hint marks it.

## From evaluation (synthesis, 2026-12-28)

- Implementability: read the log inside the opening `on_disk` closure; the close-failure plant needs a failed close on the fault VFS, which arms only reads and writes (`sqlite_fault.rs:27-58`). dst-fit F4: probably 0 reuses today; read the priority as "after the eviction source and the reuse hint land".

## Open questions

- Does the system DST ever reuse a local snapshot, and does any reuse follow a crash or a storage fault between the release and the reuse? Without a counter (a `hint!` at `reuse_local_snapshot`'s rename, `ltx_repl.rs:3735`), the check's coverage requirement cannot be measured. `(partial: StopRuntime is reached and the scripted host releases on Rebase; neither the Rebase share nor a reuse is counted)`
- Can the WAL hold committed frames when `Db::close` drops the last connection, so that deleting `-wal` (`ltx_repl.rs:3783-3788`) loses them? This decides whether the property can fail today or only under a planted bug. `(partial: by reading, close errors are not observed and the -wal is deleted unconditionally; whether SQLite's close-time checkpoint can be skipped or fail on the sim's VFS is not checked)`

### Investigation Log

#### After a snapshot reuse, does the restore always apply the bucket's LTX above the local txid?

- Examined: `crates/celld/ltx_repl.rs:2398-2430` (`activate_with`: the reuse comment, then `if !reused && !fresh` around the whole remote restore), `:3693-3742` (`reuse_local_snapshot`), `:3149-3172` (`release` → `final_durability_barrier` → `remove_local_on_disk(.., true)`), `:3610-3640, 3744-3792` (`close_removed`, `finish_remove_local`), `:5600-5608` (`close_replica_staged`); `crates/ltx/src/db.rs:2333-2337` (`Db::close`); `crates/logic/restore.rs:21-29` (`previous_epoch_reusable`); `crates/logic/lib.rs:4346-4380` (a claim over a record naming this node is `takeover: false`; over a blank record it is `takeover: true`).
- Found:
  - A reuse is never followed by a bucket catch-up. The local image becomes the epoch's base, and a new lineage starts at TXID 1.
  - This is safe only because a reuse requires that the record still named this node at E-1, and because the `.evicted` file is written only after a final durability barrier, on a successful close.
  - `Db::close` never observes SQLite's close result, and the `-wal` is deleted after the rename. That is a by-reading lead for an `.evicted` image behind the bucket.
- Not found: any path that applies bucket LTX over a reused image.
- Conclusion: resolved (by reading). The local position is always trusted. The planted bug is rewritten: preserve after a failed close, or release without the barrier. The close and WAL lead is recorded as a new open question.

#### Is a local snapshot ahead of the bucket truncated before reuse?

- Examined: `ltx_repl.rs:3149-3172` (`release` runs `final_durability_barrier` before preserving), `:3725-3741` (only `.evicted` or `.hibernated` files are reused; `dst_existed` is sampled "before a restore can replace the path"), `:2401-2416` (the comment: a live database "can contain rows which a crash or self-fence staged but did not upload, so its local position needs a remote bound").
- Found:
  - A `.evicted` file exists only after the barrier captured and uploaded everything the closed runtime committed, so it is not ahead of the bucket.
  - The database that can be ahead is the live `db` of a crashed or self-fenced epoch. It is never reused: reuse renames only `.evicted` or `.hibernated` of E-1, and a live file at `dst` is replaced by the remote restore.
  - A clean reload reuses the predecessor's in-place database only through `resume_local`, which "proved it durable and closed it in place".
- Not found: a path that reuses a non-certified live database.
- Conclusion: resolved (by reading). There is no ahead-of-bucket reuse, so no unproven rows are revealed by this path.

#### Does the system DST ever reuse a local snapshot, and does any reuse follow a crash or a storage fault between the release and the reuse?

- Examined: `sim/io/cell_host.rs:706` (the scripted host calls `LtxRepl::release` on a `StopRuntime` with `StopMode::Rebase`); the `NEVER effect` line of `/tmp/dst-research-probes/I2/bucket-alarms-0-12.txt` (run); trace output for the info log "reused local eviction snapshot".
- Found: `StopRuntime` is reached (it is absent from the `NEVER effect` line). Evaluation (dst-fit F4) adds, by reading, that the system DST runs no `Evict` or `Rebalance`, so reuse is probably never taken today.
- Not found: a count of the `Rebase` stop mode, or of reuses. The info log does not appear in trace output, and no probe or hint marks it.
- Conclusion: `(partial: StopRuntime is reached and the scripted host releases on Rebase; neither the Rebase share nor a reuse is counted)`. A `hint!` at `reuse_local_snapshot`'s rename (`ltx_repl.rs:3735`) would answer it.

#### Can the WAL hold committed frames when `Db::close` drops the last connection, so that deleting `-wal` loses them?

- Examined: as in the first entry above: `crates/ltx/src/db.rs:2333-2337` (`Db::close`) and `ltx_repl.rs:3744-3792` (`finish_remove_local`).
- Found (by reading): `Db::close` never observes SQLite's close result, and the `-wal` is deleted unconditionally after the rename.
- Not found: whether SQLite's close-time checkpoint can be skipped or fail on the sim's fault VFS. Nothing was run.
- Conclusion: `(partial: by reading, close errors are not observed and the -wal is deleted unconditionally; whether SQLite's close-time checkpoint can be skipped or fail on the sim's VFS is not checked)`.
