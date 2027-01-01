//! `Db::sync` captures what other connections commit to the WAL, and
//! reports `LostFrames` when the WAL file lacks frames SQLite's WAL index
//! says were committed. Local L0 retention leaves it the files it reads.
// The test damages the WAL on the host's disk, outside any node storage.
#![allow(clippy::disallowed_methods)]

use celld_ltx::db::Db;
use celld_ltx::internal::db as db_internal;
use celld_ltx::{CheckpointMode, Error};
use rusqlite::Connection;
use std::os::unix::fs::FileExt;
use std::path::Path;

fn wal_len(db: &Path) -> u64 {
    std::fs::metadata(db.with_extension("db-wal"))
        .unwrap()
        .len()
}

fn app(_db: &Db, path: &Path) -> Connection {
    Connection::open(path).unwrap()
}

fn wal_bytes(path: &Path, len: usize) -> Vec<u8> {
    let mut bytes = std::fs::read(path.with_extension("db-wal")).unwrap();
    bytes.truncate(len);
    bytes
}

/// Run `sql` and then zero the frames it appended. A failed writeback drops
/// them from the page cache, so reads return the file's older bytes; SQLite
/// does not notice.
fn lose(path: &Path, app: &Connection, sql: &str) {
    let end = wal_len(path);
    app.execute_batch(sql).unwrap();
    let grown = wal_len(path) - end;
    assert!(grown > 0, "the commit appended no frames");
    std::fs::OpenOptions::new()
        .write(true)
        .open(path.with_extension("db-wal"))
        .unwrap()
        .write_all_at(&vec![0; grown as usize], end)
        .unwrap();
}

fn assert_lost(db: &mut Db) {
    match db.sync() {
        Err(Error::LostFrames) => {}
        other => panic!("expected LostFrames, got {other:?}"),
    }
}

#[test]
fn captures_pass_across_checkpoints_and_idle_syncs() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cell.db");
    let mut db = Db::open(&path).unwrap();
    let app = app(&db, &path);
    app.execute_batch("CREATE TABLE t(x)").unwrap();
    for (round, mode) in [
        CheckpointMode::Passive,
        CheckpointMode::Truncate,
        CheckpointMode::Restart,
    ]
    .into_iter()
    .enumerate()
    {
        app.execute("INSERT INTO t VALUES (?1)", [round]).unwrap();
        db.sync().unwrap();
        db.sync().unwrap();
        db.checkpoint(mode).unwrap();
        db.sync().unwrap();
        app.execute("INSERT INTO t VALUES (?1)", [round]).unwrap();
        db.sync().unwrap();
    }
}

/// The max txids of the local L0 files, ascending.
fn local_l0(db: &Db) -> Vec<u64> {
    let dir = db_internal::ltx_level_dir(db, 0);
    let mut maxes: Vec<u64> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .map(|name| celld_ltx::ltx::parse_filename(&name).unwrap().1 .0)
        .collect();
    maxes.sort_unstable();
    maxes
}

#[test]
fn retention_deletes_covered_l0_files_but_the_newest() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cell.db");
    let mut db = Db::open(&path).unwrap();
    let app = app(&db, &path);
    app.execute_batch("CREATE TABLE t(x)").unwrap();
    db.sync().unwrap();
    for x in 0..4 {
        app.execute("INSERT INTO t VALUES (?1)", [x]).unwrap();
        db.sync().unwrap();
    }
    assert_eq!(local_l0(&db), [1, 2, 3, 4, 5]);

    assert_eq!(db.retain_l0_above(celld_ltx::TXID(3)).unwrap(), 3);
    assert_eq!(local_l0(&db), [4, 5]);
    // A reader behind the retention starts above it, and reads every file.
    let read: Vec<u64> = (db.local_l0_after(celld_ltx::TXID(1), celld_ltx::TXID(5)))
        .map(|(txid, bytes)| {
            bytes.unwrap();
            txid.0
        })
        .collect();
    assert_eq!(read, [4, 5]);
    // A fold through the newest still leaves it: the capture reads it.
    assert_eq!(db.retain_l0_above(celld_ltx::TXID(9)).unwrap(), 1);
    assert_eq!(local_l0(&db), [5]);

    // A reopened database recomputes its position from the directory.
    drop(db);
    let mut db = Db::open(&path).unwrap();
    app.execute_batch("INSERT INTO t VALUES (9)").unwrap();
    db.sync().unwrap();
    assert_eq!(db.pos().unwrap().txid.0, 6);
    assert_eq!(local_l0(&db), [5, 6]);

    // A cleared L0 directory starts a new chain, which may start lower:
    // readers no longer skip what the last fold covered.
    db.retain_l0_above(celld_ltx::TXID(5)).unwrap();
    db.reset_local_state().unwrap();
    let txids: Vec<u64> = (db.local_l0_after(celld_ltx::TXID(0), celld_ltx::TXID(2)))
        .map(|(txid, _)| txid.0)
        .collect();
    assert_eq!(txids, [1, 2]);
}

#[test]
fn a_capture_that_finds_no_frame_of_a_commit_fails() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cell.db");
    let mut db = Db::open(&path).unwrap();
    let app = app(&db, &path);
    app.execute_batch("CREATE TABLE t(x); INSERT INTO t VALUES (1);")
        .unwrap();
    db.sync().unwrap();
    let captured = db.pos().unwrap().txid;

    lose(&path, &app, "INSERT INTO t VALUES (2)");
    assert_lost(&mut db);
    assert_eq!(db.pos().unwrap().txid, captured);
    // Later commits land past the hole, where no capture can reach them.
    app.execute("INSERT INTO t VALUES (3)", []).unwrap();
    assert_lost(&mut db);
    assert_lost(&mut db);
}

/// A surviving earlier commit gives the capture frames to write; the lost
/// last commit must still fail it.
#[test]
fn a_capture_that_misses_the_last_commit_fails() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cell.db");
    let mut db = Db::open(&path).unwrap();
    let app = app(&db, &path);
    app.execute_batch("CREATE TABLE t(x)").unwrap();
    db.sync().unwrap();
    let captured = db.pos().unwrap().txid;

    app.execute("INSERT INTO t VALUES (1)", []).unwrap();
    lose(&path, &app, "INSERT INTO t VALUES (2)");
    assert_lost(&mut db);
    assert_eq!(db.pos().unwrap().txid, captured);
}

/// A reopened database starts a new watch; the first capture checks the
/// commits made since.
#[test]
fn the_first_capture_after_a_reopen_checks() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cell.db");
    {
        let mut db = Db::open(&path).unwrap();
        app(&db, &path)
            .execute_batch("CREATE TABLE t(x); INSERT INTO t VALUES (1);")
            .unwrap();
        db.sync().unwrap();
    }
    let mut db = Db::open(&path).unwrap();
    let app = app(&db, &path);
    lose(&path, &app, "INSERT INTO t VALUES (2)");
    assert_lost(&mut db);
}

/// A restart writes a new header and frame 1. When a failed writeback
/// reverts both, the file shows the previous generation, whose frame 1 an
/// earlier capture took: as many frames as the commit left, of the wrong
/// generation.
#[test]
fn a_capture_fails_when_a_restart_was_lost() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cell.db");
    let mut db = Db::open(&path).unwrap();
    let app = app(&db, &path);
    app.execute_batch("CREATE TABLE t(x); INSERT INTO t VALUES (1);")
        .unwrap();
    db.sync().unwrap();
    db.checkpoint(CheckpointMode::Passive).unwrap();
    db.sync().unwrap();
    // With the replicator's read lock briefly released, as around its own
    // checkpoints, and the last frame backfilled, the next commit restarts
    // the WAL.
    db_internal::release_read_lock(&mut db).unwrap();
    app.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |_| Ok(()))
        .unwrap();
    let frame = 32 + 24 + 4096;
    let before = wal_bytes(&path, frame);
    app.execute("INSERT INTO t VALUES (2)", []).unwrap();
    let after = wal_bytes(&path, frame);
    db_internal::acquire_read_lock(&mut db).unwrap();
    assert_ne!(
        before[16..24],
        after[16..24],
        "the commit did not restart the WAL"
    );
    std::fs::OpenOptions::new()
        .write(true)
        .open(path.with_extension("db-wal"))
        .unwrap()
        .write_all_at(&before, 0)
        .unwrap();
    assert_lost(&mut db);
}

/// A commit whose sync fails leaves valid frames past the WAL index's end;
/// SQLite never committed them and overwrites them with the next commit.
/// Restoring the index header as it was before the commit recreates that
/// state. The capture must skip those frames, then take the next commit.
#[test]
fn a_capture_skips_frames_whose_commit_failed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cell.db");
    let shm = path.with_extension("db-shm");
    let mut db = Db::open(&path).unwrap();
    let app = app(&db, &path);
    app.execute_batch("CREATE TABLE t(x); INSERT INTO t VALUES (1);")
        .unwrap();
    db.sync().unwrap();
    let captured = db.pos().unwrap().txid;

    // Two copies of the 48-byte index header, then the checkpoint info.
    let mut index = vec![0; 136];
    let shm_file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&shm)
        .unwrap();
    shm_file.read_exact_at(&mut index, 0).unwrap();
    let end = wal_len(&path);
    app.execute("INSERT INTO t VALUES (2)", []).unwrap();
    assert!(wal_len(&path) > end, "the commit appended no frames");
    shm_file.write_all_at(&index, 0).unwrap();

    db.sync().unwrap();
    assert_eq!(db.pos().unwrap().txid, captured);
    let x: i64 = app
        .query_row("SELECT max(x) FROM t", [], |row| row.get(0))
        .unwrap();
    assert_eq!(x, 1, "SQLite still counts the failed commit");

    app.execute("INSERT INTO t VALUES (3)", []).unwrap();
    db.sync().unwrap();
    assert_eq!(db.pos().unwrap().txid.0, captured.0 + 1);
}

/// A commit that restarts the WAL between `verify` and the capture's read
/// of the index leaves the last capture's offset in the generation that
/// ended. Nothing was lost: the capture takes the new generation whole.
#[test]
fn a_capture_passes_when_the_wal_restarts_after_verify() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cell.db");
    let mut db = Db::open(&path).unwrap();
    let app = app(&db, &path);
    app.execute_batch("CREATE TABLE t(x)").unwrap();
    for row in 0..20 {
        app.execute("INSERT INTO t VALUES (?1)", [row]).unwrap();
    }
    db.sync().unwrap();
    db.checkpoint(CheckpointMode::Passive).unwrap();
    // A capture after the checkpoint puts its offset past where the next
    // generation's first commit ends.
    app.execute("INSERT INTO t VALUES (20)", []).unwrap();
    db.sync().unwrap();
    // Backfill every frame while the replicator reads nothing, so it reads
    // again at read mark 0, which lets the next commit restart the WAL.
    db_internal::release_read_lock(&mut db).unwrap();
    app.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |_| Ok(()))
        .unwrap();
    db_internal::acquire_read_lock(&mut db).unwrap();
    let before = wal_bytes(&path, 24);
    let writer = path.clone();
    let synced = db_internal::sync_with_verify_hook(&mut db, move || {
        Connection::open(writer)
            .unwrap()
            .execute("INSERT INTO t VALUES (21)", [])
            .unwrap();
    });
    assert_ne!(
        before[16..24],
        wal_bytes(&path, 24)[16..24],
        "the WAL restarted"
    );
    synced.expect("a restart after verify loses nothing");
    db.sync().unwrap();
}
