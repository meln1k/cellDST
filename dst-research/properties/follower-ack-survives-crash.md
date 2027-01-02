# follower-ack-survives-crash — an append a follower acknowledged is on its disk after any crash short of a wipe

Agent P3 (focuses: resource boundaries, lifecycle). Owned area: storage-failure-classification (fsync failures, torn and lost writes).

## What led to it

- **The fleet posture's RPO=0 rests on the ack-all rule.** A leader counts a fleet proof only when every member "confirmed every entry fsync'd" (`crates/celld/node_log.rs:3679`). G:242-245 says a fleet proof needs no bucket read.
- **How the follower append persists** (`node_log.rs:1862-1910`):
  1. it writes `{first}-{last}.batch` with a checksum footer;
  2. it runs `sync_all` on the file;
  3. it syncs the leader directory chain (`sync_leader_directory`, `:1225-1241`).

  Any error clears `commit_ok`. The comment at `:1233-1241` records a past bug shape: "a leaf-only fsync leaves the two [upper directories unsynced] … then find the directories present, skip the fsync, and acknowledge". The cache of "directories already fsynced" (`:1204-1207`) is the kind of optimisation that regresses.
- **State is persisted with fsync and rename** (`:1554-1578`). `FollowerStore::load` maps a read or parse error of `state.json` to `FollowerState::default()` with `sealed_to: 0` (`:1499-1508`).
- **Storage-failure classification history.** About 15 fixes on Dec 18 to 20 (`sut-analysis.md` §4.5) re-classified I/O errors call by call. Failed fsyncs and lost unsynced sectors are what moonpool's `storage` extra injects in the system DST: failed syncs and writebacks, short transfers, lost directory entries, and unsynced sectors on a crash (`sweep.rs:92-94`, masks at `:47-53`). Attrition crashes are `KillKeepCache`, which loses unsynced data.
- **No check judges this step directly.** The system DST's `lost-write` (enforced) catches it only if the owner also dies and every other copy is gone. The core DST models follower fsync abstractly (`fleet-proof-unbacked`, `append-after-seal`) and never runs `node_log.rs`.

## Check

- **Kind:** always. It is judged at each follower process start after a crash, in the system DST.
- **Recording.** In the harness's wire server for `/peer/log/append` (`crates/celld/sim/moonpool/wire.rs`), record each answer that confirms: (follower machine, leader session, log epoch, confirmed end).
- **Judging.** When that machine's next process builds its `FollowerStore` (`node_boot::boot_node`), load each recorded leader's state and batches. The stored tail for (session, epoch) must reach every confirmed end recorded before the kill. Otherwise it is `follower-ack-lost`.
- **Where.** Simulator monitor. Recording in `wire.rs`; the judge in `sim/fleet/props.rs`, or a new `sim/fleet/follower.rs`, called from `node.rs` at boot.
- **Excuses:**
  - the machine was wiped (`crash_and_wipe`; moonpool's kill cause is in `audit.rs`);
  - masked storage families (corruption, misdirect, phantom write, disk failure) are already off;
  - a batch legitimately removed by fragment GC after the leader sealed past it, or by the follower's own seal/GC rules. The judge must replay those rules, or compare only epochs still open at the kill.
- **Why this kind:** the ack is a durability promise at the instant it is sent, so the check must hold at each kill.

## Scenario

- The fleet posture, with the `storage` extra (fsync failures, lost unsynced data) and attrition crashes. Both exist today.
- The fault VFS (`sim/io/sqlite_fault.rs`) is not needed: the follower store uses `node_disk`'s filesystem over moonpool storage, not SQLite.
- Coverage: a follower machine killed (not wiped) within 100 ms of confirming an append, with a storage fault active, in at least 5 of 100 fleet+storage seeds.

## Planted bug

Ignore the directory-chain sync failure: `let _ = sync_leader_directory(...)`, keeping `commit_ok` true. Or skip the chain sync when the leader's directory is in the "already fsynced" cache even though this process re-created it. Either way, a crash that loses the directory entry drops an acknowledged batch, and the check fires on the follower's restart. `lost-write` stays quiet unless the leader also dies.

## Relation to existing checks

New. It is stronger than the system DST's `lost-write` and `declared-loss` (end-to-end, needing three coincident failures). In the core DST, `fleet-proof-unbacked` judges a model, not `node_log.rs`.

## Caveats

- ~~Whether moonpool loses directory entries independently of file data is per the docs only.~~ (I2: checked in moonpool's source. `StorageFault::DirEntryLoss`, "unsynced directory-entry loss at a crash", is drawn at 30 to 70% in swarm, `crates/moonpool-sim/src/storage/config.rs:138-139, 912`.)
- Recovery deliberately treats a complete, checksummed batch whose fsync failed as possibly durable (`node_log.rs:1893-1896`). That resurrects only unacknowledged writes, which the check allows.

## Findings from the open-question investigation (I2)

- **The judge's excuses are two pure rules, both replayable.**
  - (a) **On append:** once the new state is durable, the follower removes batches below the `base` the leader sent (`remove_entries_below(base)`, `node_log.rs:1917-1925`). `base` is the leader's bucket-covered watermark (`ship_batch_covered`, `ltx_repl.rs:1010-1019`).
  - (b) **Fragment GC:** it removes every batch of a fragment whose epoch is closed by the bucket's record. `log_tier::fragment_closed(record, epoch)` is `record.epoch > epoch` or "sealed at `epoch`" (`crates/logic/log_tier.rs:353-360`; `node_log.rs:2040-2100`).
  - The judge compares the reloaded `end` and the batches in `(base, end]` with each confirmed end. It skips a (session, epoch) for which `fragment_closed` holds on that leader's last `nodes/<leader>.json` version at or before the kill, read from `SimStore`'s history. `fragment_closed` is a pure `celld_logic` function the judge can call.
- **Moonpool's storage chaos reaches the follower store.**
  - `FollowerStore` uses `asyncrt::fs()` (`node_log.rs:1214-1224`). In a simulated node that is `NodeDisk` over moonpool's `StorageProvider` (`crates/celld/node_disk.rs:1-16`, `sim/fleet/node.rs:106, 127`).
  - `NodeDisk::sync_all` on a directory is the provider's `sync_dir` (`node_disk.rs:381-390`).
  - Moonpool's storage faults include `SyncFailure`, `DirEntryLoss` ("Unsynced directory-entry loss at a crash") and `CrashDamage` (moonpool `crates/moonpool-sim/src/storage/config.rs:119-147`). Swarm mode draws a dir-entry loss of 30 to 70% per unsynced entry, enabled in half the seeds (`:912, 1007-1009`).
  - `sweep.rs:47-53` masks only Corruption, Misdirect, PhantomWrite and DiskFailure.
  - This also settles the caveat below: moonpool does lose directory entries independently of file data.
- **A lost seal mark is backstopped by the record, so it does not need its own clause.**
  - `load` maps any `state.json` read or parse error to the default (`.ok()` on the read, `node_log.rs:1502-1507`), so an EIO, which moonpool's unmasked `ReadEio` can cause, reads as an absent file.
  - Batch footers carry `sealed_to` too, and `recover_committed_state` takes the maximum (`node_log.rs:1050, 1480-1495`). An emptied fragment, however, keeps `state.json` as its only seal carrier (`:2062-2072`).
  - The default also resets `fragment_epoch` to 0. The next append at epoch E then goes through `adopt` (`node_log.rs:1725-1745`), which re-reads the leader's record from the bucket. `adopt` refuses unless `record.epoch == E`, `record.state == Open` and the follower is a member (`:1589-1608`).
  - A recoverer moves the record to `recovering` before it asks for seals, then to `sealed` (trace of seed 1, `/tmp/dst-research-probes/I2/fleet-trace-1.txt` @19382-@19819). So a zombie leader's append after the reset is refused by the record, not by `sealed_to`.
  - By reading, a lost seal mark alone does not reopen a sealed epoch. One check, the batch clause, covers the follower store. A reset `sealed_to` is worth at most a watched note.

## From evaluation (synthesis, 2026-12-28)

- Implementability: judge from the boot's own reload, not a second open of the store.

## Open questions

None.

### Investigation Log

#### Does fragment GC or seal handling delete batches a leader still counts on, in a way the judge must replay?

- Examined: `crates/celld/node_log.rs:1905-1935` (after a durable append: `remove_entries_below(&leader, new_state.base)`), `:2040-2100` (fragment GC: `log_tier::fragment_closed`, removes all entries and persists `base = end`), `:1480-1495` (`recover_committed_state`); `crates/logic/log_tier.rs:344-360` (`fragment_closed`); `crates/celld/ltx_repl.rs:1010-1019` (`ship_batch_covered`: a batch is truncatable once the bucket covers it).
- Found: two deletion rules, both by design and both pure in their inputs.
  - Below `base`, the rows are bucket-covered, as the leader asserts with each batch.
  - A whole fragment goes once the bucket record closes its epoch.
  - Neither deletes a batch the leader still counts on for an open epoch above `base`. The judge can replay both: compare `end` and the batches in `(base, end]`, and skip epochs closed by the record version current at the kill.
- Not found: any other follower-side deletion. `tail` hides covered files left behind after a crash.
- Conclusion: resolved (by reading). The excuses become: batches at or below the reloaded `base`, and fragments for which `fragment_closed` holds on the record at the kill.

#### Does moonpool's storage chaos reach `node_disk` filesystem calls, or only the SQLite VFS?

- Examined: `crates/celld/node_disk.rs:1-45, 370-400` (module docs: celld's own files **and** SQLite's go over one moonpool `StorageProvider`; `sync_all` on a directory → `sync_dir`); `crates/celld/sim/fleet/node.rs:102-150` (`NodeDisk::new(bundle.providers.storage())`, `disk.filesystem()` installed as the execution domain's filesystem); `node_log.rs:1214-1228` (`FollowerStore::new` uses `asyncrt::fs()`); `asyncrt.rs:488-491`; moonpool at rev `40f0266` (`crates/moonpool-sim/src/storage/config.rs:119-147, 330-405, 895-1010`); `sim/fleet/sweep.rs:45-53`.
- Found:
  - The follower store's writes, `sync_all` calls and directory syncs all go through moonpool's provider.
  - Moonpool models `SyncFailure`, `DirEntryLoss` (unsynced directory entries lost at a crash, 30 to 70% per entry in swarm, on in half the seeds) and `CrashDamage`. None of these is masked.
- Not found: a separate fault path that only the SQLite VFS sees.
- Conclusion: resolved (by reading). No harness fault on `node_disk` is needed, and the caveat about directory-entry loss is settled: moonpool models it explicitly.

#### Should a `state.json` read error that resets `sealed_to` to 0 count here too?

- Examined: `node_log.rs:1497-1520` (`load`), `:1050, 1100-1150` (the batch footer carries `sealed_to`), `:2062-2072` (an emptied fragment keeps `state.json` as the seal carrier), `:1589-1610` (`adopt` checks the bucket record), `:1720-1765` (an append whose epoch differs from the loaded `fragment_epoch` must adopt first); run trace seed 1 (`nodes/n0.json` moves through `recovering` and then `sealed` while n1 recovers).
- Found:
  - A read error does reset the state silently, including `fragment_epoch`.
  - The next append must therefore pass `adopt`, which requires the record to be `Open` at that epoch with this follower a member.
  - A recovery moves the record off `Open` before it seals.
  - So the reset seal mark is backstopped by the record.
- Not found: a path where a reset `sealed_to` alone lets an append into a sealed or recovering epoch.
- Conclusion: resolved (by reading). It is not a second clause of this check. At most it is a watched note, for example "follower state reset by a read error", for coverage of the silent `.ok()`.
