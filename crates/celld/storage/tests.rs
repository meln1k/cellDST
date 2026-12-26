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

/// The tables and columns of a database, as `(table, columns)` sorted by
/// name, for celld's own `_cf_*` tables.
fn cf_tables(c: &rusqlite::Connection) -> Vec<(String, Vec<String>)> {
    let mut statement = c
        .prepare(
            "SELECT m.name, p.name FROM sqlite_schema AS m, pragma_table_info(m.name) AS p \
             WHERE m.type = 'table' AND m.name GLOB '_cf_*' ORDER BY m.name, p.name",
        )
        .unwrap();
    let mut tables: Vec<(String, Vec<String>)> = Vec::new();
    for row in statement
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .unwrap()
    {
        let (table, column) = row.unwrap();
        match tables.last_mut() {
            Some((last, columns)) if *last == table => columns.push(column),
            _ => tables.push((table, vec![column])),
        }
    }
    tables
}

/// `schema` skips its migrations for a database that has everything in
/// `CURRENT_SCHEMA`, so the list must name exactly what a new database gets.
#[test]
fn schema_lists_every_table_and_column() {
    let c = rusqlite::Connection::open_in_memory().unwrap();
    super::schema(&c).unwrap();
    let listed: Vec<(String, Vec<String>)> = (super::CURRENT_SCHEMA.iter())
        .map(|(table, columns)| {
            let mut columns: Vec<String> = columns.iter().map(|c| c.to_string()).collect();
            columns.sort();
            (table.to_string(), columns)
        })
        .collect();
    assert_eq!(cf_tables(&c), listed);
    assert!(super::schema_is_current(&c).unwrap());
}

/// A database from before the `_cf_*` names, and one missing a migrated
/// alarm column, are not current: opening them runs the migrations, and
/// their rows survive.
#[test]
fn schema_migrates_databases_that_are_not_current() {
    let legacy = rusqlite::Connection::open_in_memory().unwrap();
    legacy
        .execute_batch(
            "CREATE TABLE kv (scope TEXT, k TEXT, v TEXT, PRIMARY KEY(scope,k));
             CREATE TABLE alarms (scope TEXT PRIMARY KEY, at_ms INTEGER, retry INTEGER DEFAULT 0);
             CREATE TABLE cell_metadata (scope TEXT PRIMARY KEY, actor_name TEXT);
             INSERT INTO kv VALUES ('s', 'k', 'v');
             INSERT INTO alarms (scope, at_ms) VALUES ('s', 7);",
        )
        .unwrap();
    assert!(!super::schema_is_current(&legacy).unwrap());
    super::schema(&legacy).unwrap();
    assert!(super::schema_is_current(&legacy).unwrap());
    let value: String =
        (legacy.query_row("SELECT v FROM _cf_KV WHERE k = 'k'", [], |r| r.get(0))).unwrap();
    assert_eq!(value, "v");
    let alarm: (i64, i64, i64) = legacy
        .query_row(
            "SELECT at_ms, generation, counted_retry FROM _cf_ALARM WHERE scope = 's'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(alarm, (7, 0, 0));

    let partial = rusqlite::Connection::open_in_memory().unwrap();
    super::schema(&partial).unwrap();
    partial
        .execute_batch("ALTER TABLE _cf_ALARM DROP COLUMN counted_retry")
        .unwrap();
    assert!(!super::schema_is_current(&partial).unwrap());
    super::schema(&partial).unwrap();
    assert!(super::schema_is_current(&partial).unwrap());
}
