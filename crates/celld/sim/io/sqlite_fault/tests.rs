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

    let faulted = under_write_fault(BAD_WRITE, || {
        connection.execute("INSERT INTO t VALUES (2)", [])
    });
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
/// VFS holds its turn from its first write to its last, whether it arms
/// the fault or not.
fn turn() -> std::sync::MutexGuard<'static, ()> {
    static TURN: std::sync::Mutex<()> = std::sync::Mutex::new(());
    TURN.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// A failed write's error.
const BAD_WRITE: std::ffi::c_int = rusqlite::ffi::SQLITE_IOERR_WRITE;

/// What SQLite's unix VFS answers a write that finds the disk full.
const DISK_FULL: std::ffi::c_int = rusqlite::ffi::SQLITE_FULL;

/// Run `write` with the write fault armed with `code`.
fn under_write_fault<T>(code: std::ffi::c_int, write: impl FnOnce() -> T) -> T {
    crate::sim::io::sqlite_fault::set_write_fault(code);
    let result = write();
    crate::sim::io::sqlite_fault::set_write_fault(rusqlite::ffi::SQLITE_OK);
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
/// caller resets the cell only on an I/O error (celld a786d81, system DST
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
    let installed = under_write_fault(BAD_WRITE, || {
        crate::storage::wake_record::initialize(&connection, "cell", 2)
    });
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
    let written = under_write_fault(BAD_WRITE, || {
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

/// Open `scope` through the fault VFS at epoch 2, after `setup` ran on its
/// database, with an empty page cache: the cell's next read of a page that
/// `setup` wrote reaches the disk. The caller holds a turn.
fn reopened_cell(directory: &tempfile::TempDir, scope: &str, setup: &str) {
    let path = directory.path().join(format!("{scope}.db"));
    let path = path.to_str().unwrap();
    crate::storage::open_at_epoch(scope, path, 2, false, None, false).unwrap();
    crate::storage::close(scope);
    rusqlite::Connection::open(path)
        .unwrap()
        .execute_batch(setup)
        .unwrap();
    crate::sim::io::sqlite_fault::register();
    let vfs = Some(crate::sim::io::sqlite_fault::VFS_NAME);
    crate::storage::open_at_epoch(scope, path, 2, false, vfs, false).unwrap();
}

/// Sixty-four rows of 4,000 bytes, each on its own page.
const PAGES_OF_ROWS: &str = "CREATE TABLE t(v BLOB);
     WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<64)
     INSERT INTO t SELECT zeroblob(4000) FROM n;";

/// A bad sector's read error.
const BAD_SECTOR: std::ffi::c_int = rusqlite::ffi::SQLITE_IOERR_READ;

/// A paged read's failed fetch, which says nothing of the local disk.
const FAILED_FETCH: std::ffi::c_int = celld_ltx::paged_vfs::SQLITE_IOERR_FETCH;

/// The storage failures the turn reported, after `scope` failed a read.
fn reported_failures(scope: &str) -> Vec<(String, u64)> {
    let failures = crate::storage::take_turn_report().storage_failures;
    assert!(
        crate::storage::sql_critical_error(scope).is_some(),
        "the cell answers after its read failed"
    );
    crate::storage::close(scope);
    failures
}

/// A cursor's step that meets a bad sector reports the cell's storage
/// failure (celld 871e77e).
#[test]
fn a_cursor_step_that_fails_a_read_reports_the_cell() {
    let directory = tempfile::tempdir().unwrap();
    let _writes = turn();
    let cells = crate::storage::Cells::default();
    let _turn = cells.install();
    reopened_cell(&directory, "cursor", PAGES_OF_ROWS);
    let started = crate::storage::sql_cursor_start("cursor", "SELECT v FROM t", &[]).unwrap();
    let stepped = crate::sim::io::sqlite_fault::under_read_fault(BAD_SECTOR, || {
        crate::storage::sql_cursor_next("cursor", started.0)
    });
    assert!(stepped.is_err(), "the step read under the fault");
    assert_eq!(reported_failures("cursor"), vec![("cursor".into(), 2)]);
}

/// A D1 batch whose read fails rolls back and reports the cell.
#[test]
fn a_d1_batch_that_fails_a_read_reports_the_cell() {
    let directory = tempfile::tempdir().unwrap();
    let _writes = turn();
    let cells = crate::storage::Cells::default();
    let _turn = cells.install();
    reopened_cell(&directory, "batch", PAGES_OF_ROWS);
    let request = r#"{"mode":"batch","statements":[
        {"sql":"INSERT INTO t VALUES (1)"},
        {"sql":"SELECT sum(length(v)) FROM t"}]}"#;
    let response = crate::sim::io::sqlite_fault::under_read_fault(BAD_SECTOR, || {
        crate::storage::d1_run_json("batch", request)
    });
    assert!(response.contains(r#""error""#), "{response}");
    assert_eq!(reported_failures("batch"), vec![("batch".into(), 2)]);
}

/// An alarm's due read that fails finds no alarm and reports the cell.
#[test]
fn an_alarm_read_that_fails_reports_the_cell() {
    let directory = tempfile::tempdir().unwrap();
    let _writes = turn();
    let cells = crate::storage::Cells::default();
    let _turn = cells.install();
    reopened_cell(
        &directory,
        "alarm",
        "INSERT INTO _cf_ALARM(scope,at_ms,retry,counted_retry,generation)
         VALUES ('alarm', 5, 0, 0, 1);",
    );
    let due = crate::sim::io::sqlite_fault::under_read_fault(BAD_SECTOR, || {
        crate::storage::due_alarm_entry("alarm", i64::MAX)
    });
    assert_eq!(due, None);
    assert_eq!(reported_failures("alarm"), vec![("alarm".into(), 2)]);
}

/// A failed fetch outside a transaction fails only its read: the cell
/// still answers, and nothing resets it.
#[test]
fn a_failed_fetch_outside_a_transaction_fails_only_the_read() {
    let directory = tempfile::tempdir().unwrap();
    let _writes = turn();
    let cells = crate::storage::Cells::default();
    let _turn = cells.install();
    reopened_cell(&directory, "fetch", PAGES_OF_ROWS);
    let started = crate::storage::sql_cursor_start("fetch", "SELECT v FROM t", &[]).unwrap();
    let stepped = crate::sim::io::sqlite_fault::under_read_fault(FAILED_FETCH, || {
        crate::storage::sql_cursor_next("fetch", started.0)
    });
    assert!(stepped.is_err(), "the step read under the fault");
    assert!(crate::storage::take_turn_report()
        .storage_failures
        .is_empty());
    assert_eq!(crate::storage::sql_critical_error("fetch"), None);
    crate::storage::close("fetch");
}

/// A failed fetch that destroys a transaction leaves the cell refusing every
/// request until it reopens, so it reports the cell as a bad sector does,
/// and the core resets it.
#[test]
fn a_failed_fetch_that_destroys_a_transaction_reports_the_cell() {
    let directory = tempfile::tempdir().unwrap();
    let _writes = turn();
    let cells = crate::storage::Cells::default();
    let _turn = cells.install();
    reopened_cell(&directory, "poisoned", PAGES_OF_ROWS);
    let request = r#"{"mode":"batch","statements":[
        {"sql":"INSERT INTO t VALUES (1)"},
        {"sql":"SELECT sum(length(v)) FROM t"}]}"#;
    let response = crate::sim::io::sqlite_fault::under_read_fault(FAILED_FETCH, || {
        crate::storage::d1_run_json("poisoned", request)
    });
    assert!(response.contains(r#""error""#), "{response}");
    assert_eq!(reported_failures("poisoned"), vec![("poisoned".into(), 2)]);
}

/// A full disk that destroys a storage transaction at its commit leaves the
/// cell refusing every request, reads included, until it reopens, though
/// the disk may have room again a moment later. So it reports the cell, and
/// the core resets it (denoland/celld#291).
#[test]
fn a_full_disk_that_destroys_a_transaction_reports_the_cell() {
    let directory = tempfile::tempdir().unwrap();
    let _writes = turn();
    let cells = crate::storage::Cells::default();
    let _turn = cells.install();
    reopened_cell(&directory, "full", PAGES_OF_ROWS);
    crate::storage::transaction_control("full", "start", false, "").unwrap();
    crate::storage::sql_exec("full", "INSERT INTO t VALUES (zeroblob(4000))", &[]).unwrap();
    let committed = under_write_fault(DISK_FULL, || {
        crate::storage::transaction_control("full", "commit", false, "")
    });
    let error = committed.expect_err("the commit wrote to a full disk");
    assert!(error.contains("database or disk is full"), "{error}");
    assert_eq!(reported_failures("full"), vec![("full".into(), 2)]);
}
