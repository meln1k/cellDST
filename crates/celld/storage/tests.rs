//! Tests of the storage layer's pure helpers.

/// Only a device error on the cell's database or lost frames make an error
/// a storage failure (`is_io_failure`), so the core discards the database.
/// A full disk, a timed-out wait, a failed upload, a paged read whose fetch
/// failed or an `EIO` from another file may pass on the next attempt, or is
/// not this database's.
#[test]
fn is_io_failure_counts_only_device_errors_on_the_database() {
    let barrier = |error: anyhow::Error| {
        error
            .context("ltx wal capture")
            .context("final durability failed for c epoch 1")
    };
    let ltx = |error| anyhow::Error::new(celld_ltx::Error::Io(error));
    let os = std::io::Error::from_raw_os_error;
    assert!(super::is_io_failure(&barrier(ltx(os(libc::EIO)))));
    assert!(super::is_io_failure(&barrier(anyhow::Error::new(
        celld_ltx::Error::LostFrames
    ))));
    assert!(!super::is_io_failure(&barrier(ltx(os(libc::ENOSPC)))));
    assert!(!super::is_io_failure(&barrier(anyhow::anyhow!(
        "timed out after 10s"
    ))));
    let upload = std::io::Error::new(std::io::ErrorKind::ConnectionReset, "the bucket hung up");
    assert!(!super::is_io_failure(&barrier(ltx(upload))));
    let elsewhere = anyhow::Error::new(os(libc::EIO)).context("read the module bundle");
    assert!(!super::is_io_failure(&elsewhere));
    let sqlite = |code| {
        let failure = rusqlite::ffi::Error::new(code);
        anyhow::Error::new(rusqlite::Error::SqliteFailure(failure, None))
    };
    assert!(super::is_io_failure(&sqlite(
        rusqlite::ffi::SQLITE_IOERR_READ
    )));
    let fetch = celld_ltx::paged_vfs::SQLITE_IOERR_FETCH;
    assert!(!super::is_io_failure(&sqlite(fetch)));
}

fn user_version(c: &rusqlite::Connection) -> i64 {
    (c.pragma_query_value(None, "user_version", |row| row.get(0))).unwrap()
}

/// A database from before the `_cf_*` names and the schema version runs the
/// migrations on open, keeps its rows, and records the version, so the next
/// open skips them.
#[test]
fn schema_migrates_a_database_below_the_schema_version() {
    let c = rusqlite::Connection::open_in_memory().unwrap();
    c.execute_batch(
        "CREATE TABLE kv (scope TEXT, k TEXT, v TEXT, PRIMARY KEY(scope,k));
         CREATE TABLE alarms (scope TEXT PRIMARY KEY, at_ms INTEGER, retry INTEGER DEFAULT 0);
         CREATE TABLE cell_metadata (scope TEXT PRIMARY KEY, actor_name TEXT);
         INSERT INTO kv VALUES ('s', 'k', 'v');
         INSERT INTO alarms (scope, at_ms) VALUES ('s', 7);",
    )
    .unwrap();
    super::schema(&c).unwrap();
    assert_eq!(user_version(&c), super::SCHEMA_VERSION);
    let value: String =
        (c.query_row("SELECT v FROM _cf_KV WHERE k = 'k'", [], |r| r.get(0))).unwrap();
    assert_eq!(value, "v");
    let alarm: (i64, i64, i64) = c
        .query_row(
            "SELECT at_ms, generation, counted_retry FROM _cf_ALARM WHERE scope = 's'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(alarm, (7, 0, 0));
}

/// deleteAll drops `_cf_KV` and `_cf_FACETS` with the application's tables,
/// then runs `schema`: it must get them back although the database was at
/// the schema version before.
#[test]
fn delete_all_gets_back_the_celld_tables_it_dropped() {
    let cells = super::Cells::default();
    let _turn = cells.install();
    super::open("c", ":memory:").unwrap();
    super::delete_all_with_alarm("c", false).unwrap();
    let tables: i64 = super::with("c", |c| {
        (c.query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name IN ('_cf_KV', '_cf_FACETS')",
            [],
            |row| row.get(0),
        ))
        .unwrap()
    })
    .unwrap();
    assert_eq!(tables, 2);
}
