//! The scripted cell's handlers, on its SQLite database: the log a `POST`
//! appends to and a `GET` answers, its write positions, and its alarm.

use std::sync::Mutex;

/// Cache a cell's alarm after a turn, and report it if it moved to another
/// time, under the cache's lock as the engine's turn reporter does, so a
/// report never lands after a fresher one.
pub(super) fn moved(
    cache: &Mutex<celld_logic::wake::AlarmSnapshot>,
    alarm: celld_logic::wake::AlarmSnapshot,
    observe: Option<&crate::actor::CellObserver>,
    cell: &str,
) {
    let mut cached = cache.lock().unwrap();
    let changed = cached.at_ms() != alarm.at_ms();
    *cached = alarm;
    if let Some(observer) = observe.filter(|_| changed) {
        observer.alarm_moved(cell.to_string(), alarm);
    }
}

/// A cell's alarm as its database holds it now; none when it cannot be read.
pub(super) fn read_alarm(
    connection: &rusqlite::Connection,
    cell: &str,
) -> celld_logic::wake::AlarmSnapshot {
    write_position(connection)
        .and_then(|position| crate::storage::wake_record::snapshot(connection, cell, position))
        .unwrap_or(celld_logic::wake::AlarmSnapshot::without_wake(None))
}

/// The `POST` and `GET` handlers, on the cell's database: the answer's
/// body, the position of its write and the position it observed. With
/// alarms, `alarm` is the cached snapshot a write refreshes.
pub(super) fn answer(
    connection: &rusqlite::Connection,
    cell: &str,
    method: &str,
    body: &[u8],
    alarm: Option<&Mutex<celld_logic::wake::AlarmSnapshot>>,
) -> anyhow::Result<(Vec<u8>, Option<u64>, Option<u64>)> {
    match method {
        "POST" => {
            let value = String::from_utf8_lossy(body).into_owned();
            append_log(connection, &value)?;
            let position = write_position(connection)?;
            if let Some(alarm) = alarm {
                *alarm.lock().unwrap() = read_alarm(connection, cell);
            }
            Ok((b"appended".to_vec(), Some(position), None))
        }
        "GET" => {
            let values: Vec<String> = connection
                .prepare_cached("SELECT v FROM sim_log ORDER BY rowid")?
                .query_map([], |row| row.get(0))?
                .collect::<Result<_, _>>()?;
            // A write commits before its answer names it to the output gate:
            // its ticket reaches the core only after the commit's storage
            // calls return, and an arming `PUT` waits for its wake entry
            // too. A read in that window sees the write, so it carries what
            // it observed, as the engine's read-only ticket does
            // (`storage::observed_position`), and trails that write's proof.
            let observed = write_position(connection)?;
            Ok((values.join(",").into_bytes(), None, Some(observed)))
        }
        other => anyhow::bail!("the scripted cell has no {other} handler"),
    }
}

/// The committed-write position of `connection`, as the engine samples it:
/// every change this connection made, plus every commit another connection
/// made, plus the schema version.
pub(super) fn write_position(connection: &rusqlite::Connection) -> anyhow::Result<u64> {
    let sample = |sql: &str| {
        connection
            .prepare_cached(sql)
            .and_then(|mut statement| statement.query_row([], |row| row.get::<_, i64>(0)))
    };
    let position = sample("SELECT total_changes()")?
        + sample("PRAGMA data_version")?
        + sample("PRAGMA schema_version")?;
    Ok(position as u64)
}

pub(super) fn append_log(
    connection: &rusqlite::Connection,
    value: &str,
) -> rusqlite::Result<usize> {
    connection
        .prepare_cached("INSERT INTO sim_log(v) VALUES (?1)")?
        .execute([value])
}
