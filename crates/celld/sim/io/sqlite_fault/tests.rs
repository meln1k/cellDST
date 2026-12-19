// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! In-crate storage tests, included into `storage.rs`.

/// The fault VFS fails writes only while the fault is armed, and the
/// database it leaves behind holds exactly the writes that succeeded.
#[test]
fn the_write_fault_fails_writes_until_disarmed() {
    let _turn = turn();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("cell.db");
    let path = path.to_str().unwrap();
    let connection = crate::sim::io::sqlite_fault::open_database(path).unwrap();
    connection
        .execute_batch("CREATE TABLE t(v INTEGER); INSERT INTO t VALUES (1);")
        .unwrap();

    let faulted = under_write_fault(|| connection.execute("INSERT INTO t VALUES (2)", []));
    assert!(faulted.is_err(), "a write under the fault succeeded");

    connection.execute("INSERT INTO t VALUES (3)", []).unwrap();
    drop(connection);
    let reopened = rusqlite::Connection::open(path).unwrap();
    let values: Vec<i64> = reopened
        .prepare("SELECT v FROM t ORDER BY v")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(values, vec![1, 3]);
}

/// The write fault is process-wide: a test that writes through the fault
/// VFS holds its turn from its first write to its last.
fn turn() -> std::sync::MutexGuard<'static, ()> {
    static TURN: std::sync::Mutex<()> = std::sync::Mutex::new(());
    TURN.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Run `write` with the write fault armed.
fn under_write_fault<T>(write: impl FnOnce() -> T) -> T {
    crate::sim::io::sqlite_fault::set_write_fault(true);
    let result = write();
    crate::sim::io::sqlite_fault::set_write_fault(false);
    result
}

/// A cell's database opened through the fault VFS, with the alarm table a
/// start's wake installation reads.
fn cell_database(directory: &tempfile::TempDir) -> rusqlite::Connection {
    let path = directory.path().join("cell.db");
    let connection = crate::sim::io::sqlite_fault::open_database(path.to_str().unwrap()).unwrap();
    connection
        .execute_batch(
            "PRAGMA journal_mode=WAL;
             CREATE TABLE _cf_ALARM(scope TEXT PRIMARY KEY, at_ms INTEGER);
             CREATE TABLE t(v);",
        )
        .unwrap();
    connection
}

/// An I/O error inside a transaction makes SQLite roll the transaction
/// back, savepoints with it. The wake installation a start runs must still
/// fail with that I/O error, not with the failed unwind's: the start's
/// caller resets the cell only on an I/O error (celld 266be71, system DST
/// seed 91).
#[test]
fn a_wake_installation_whose_write_fails_reports_the_io_error() {
    let _turn = turn();
    let directory = tempfile::tempdir().unwrap();
    let connection = cell_database(&directory);
    // Installed at epoch 1, so at epoch 2 the first write is the one inside
    // the installation's savepoint. A rollback journal writes a page's
    // original before the transaction first changes it, so that write
    // reaches the disk at once; a WAL would hold it until the commit.
    crate::storage::wake_record::initialize(&connection, "cell", 1).unwrap();
    connection
        .execute_batch("PRAGMA journal_mode=DELETE; BEGIN; INSERT INTO t VALUES (1);")
        .unwrap();
    let installed =
        under_write_fault(|| crate::storage::wake_record::initialize(&connection, "cell", 2));
    let error = installed.expect_err("the installation wrote under the fault");
    assert!(connection.is_autocommit(), "SQLite kept the transaction");
    assert!(crate::storage::is_io_failure(&error), "{error:#}");
}

/// A write that fails on I/O marks its connection, so a statement after it,
/// such as the handler's next query, does not hide the failure from the
/// core. The mark counts once.
#[test]
fn an_io_failure_outlives_the_statements_after_it() {
    let _turn = turn();
    let directory = tempfile::tempdir().unwrap();
    let connection = cell_database(&directory);
    let written = under_write_fault(|| {
        crate::storage::atomically(&connection, |c| {
            c.execute("INSERT INTO t VALUES (1)", [])?;
            Ok(())
        })
    });
    let error = written.expect_err("the write succeeded under the fault");
    assert!(crate::storage::is_io_failure(&error), "{error:#}");
    connection.query_row("SELECT 1", [], |_| Ok(())).unwrap();
    assert!(crate::storage::failed_io(&connection));
    assert!(!crate::storage::failed_io(&connection));
}

/// A cleanup's final barrier fails with the sync pass's own error
/// (`LtxRepl::release`). Only a device error on the database or lost
/// frames make the database unreadable, so the core discards it; a full
/// disk, a timed-out wait or a failed upload may pass on the next attempt.
#[test]
fn only_a_device_error_makes_a_barrier_failure_unreadable() {
    let barrier = |error: anyhow::Error| {
        error
            .context("ltx wal capture")
            .context("final durability failed for c epoch 1")
    };
    let os = |code| {
        anyhow::Error::new(celld_ltx::Error::Io(std::io::Error::from_raw_os_error(
            code,
        )))
    };
    assert!(crate::storage::is_io_failure(&barrier(os(libc::EIO))));
    assert!(crate::storage::is_io_failure(&barrier(anyhow::Error::new(
        celld_ltx::Error::LostFrames
    ))));
    assert!(!crate::storage::is_io_failure(&barrier(os(libc::ENOSPC))));
    assert!(!crate::storage::is_io_failure(&barrier(anyhow::anyhow!(
        "timed out after 10s"
    ))));
    let upload = std::io::Error::new(std::io::ErrorKind::ConnectionReset, "the bucket hung up");
    assert!(!crate::storage::is_io_failure(&barrier(
        anyhow::Error::new(celld_ltx::Error::Io(upload))
    )));
}
