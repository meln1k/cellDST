# storage-fault-classified

From gap agent G2 (coverage-balance G8).

## What led to it

- `crates/celld/storage.rs:955-993` (`is_io_failure`, `io_code`) decides what counts as a storage failure of the database itself:
  - `DatabaseUnreadable` (a sticky mark, `ltx_repl.rs:1022-1033`);
  - `celld_ltx::Error::LostFrames`;
  - `Io(EIO)`;
  - `SQLITE_IOERR*` except `IOERR_NOMEM` and the paged `IOERR_FETCH`.

  Anything else "may pass on the next call, or it is not this database's": a full disk, an EIO from another file, a timeout.
- A positive decision leads to a reset that discards the local database (`StorageFailed` → reset; `ltx_repl.rs:3150-3160` wraps a failed final barrier as `DatabaseUnreadable`).
- About 15 fixes landed here in 3 days (sut-analysis §4.5).
- **Run** (coverage-balance): `StorageFailed` and `ResetOnStorageFailure` were reached in 8 of 100 system fleet-swarm seeds.
- The system DST's fault VFS (`crates/celld/sim/io/sqlite_fault.rs:1-12`) fails only `xRead` (`SQLITE_IOERR_READ`, or a paged fetch) and `xWrite` (`SQLITE_IOERR_WRITE`). moonpool's storage extra injects EIO, failed syncs, lost directory entries and dropped mutations below it.

## Check

This is a differential against the fault ledger, in the system DST. For each injected storage fault on a cell's database file, record (file, op, code). Then judge the shell's next decision on that cell:

- An `IOERR_READ` or `IOERR_WRITE` on that database's own file, or a `LostFrames` from dropped writeback, leads to a reset before the cell serves another output from that file.
- An injected fault on another file, or a transient one (ENOSPC, a timeout), does not discard the database: no reset is caused by it alone.
- No cell serves a read after a fault that the classifier ignored and that later fails a read of the same page.

## Files

- **SUT:** `storage.rs:955-1000`, `ltx_repl.rs:1022-1033, 3150-3165`, and the `StorageFailed` and `RuntimeStopFailed{Storage}` producers (`actor.rs:1316-1333`).
- **Check home:** a system DST monitor beside `props.rs`, joining the fault ledger with `hint!` or `Fact`s at the reset decision.
- **Needs:** the fault VFS and moonpool's storage chaos must record what they injected, on which file; today the faults leave no ledger (by reading).

## Planted bug

- Drop the `IOERR_NOMEM` exclusion, or classify `SQLITE_FULL` as I/O. Either way a transient fault discards a healthy database, and the next activation pays a full restore.
- Or remove the `LostFrames` arm, so a cell keeps serving a database whose commits a failed writeback lost.

## Relation to existing checks

- Extends `liveness` and `kept-unreadable-base`. Those judge that a reset cell serves again and that an unreadable base is not kept. Neither judges whether the reset was the right decision for the fault.

## Open questions


- Does moonpool's storage chaos ever return ENOSPC to celld? If it does not, the "transient does not discard" clause has no trigger until a fault is added.
- Can the fault be attributed to the cell's own file when moonpool injects below the VFS, for example a lost directory entry? If it cannot, the check must start with the fault VFS's labelled faults only. `(partial: the fault VFS labels connection roles, sqlite_fault.rs:11-12; moonpool's storage chaos below it was not traced)`
- Should the Status be New rather than Extends? The gap review says, by reading, that `kept-unreadable-base` is a core DST check against the sim's own classifier copy (`world/stop.rs:198-222`), so the extension is loose. A status change waits for a re-derivation.

### Investigation Log

#### Can faults injected below the VFS be attributed to the cell's own file?

- Examined (gap-fill review): `sim/io/sqlite_fault.rs:7-12, 172, 184`.
- Found: the fault VFS labels connection roles and returns only `IOERR_WRITE`, `IOERR_READ` and a paged fetch code.
- Not found: attribution of moonpool's storage chaos below the VFS.
- Conclusion: `(partial: VFS faults are attributable by role; moonpool's are not traced)`.

