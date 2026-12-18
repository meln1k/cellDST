use super::*;
use crate::disk_bridge;
use moonpool_sim::{SimWorld, StorageConfiguration};
use std::net::IpAddr;

const NODE: &str = "10.0.0.1";

fn ip() -> IpAddr {
    NODE.parse().unwrap()
}

/// A world whose crashes lose every directory entry that was not synced.
fn losing_world() -> SimWorld {
    let mut config = StorageConfiguration::fast_local();
    config.unsynced_dir_entry_loss_probability = 1.0;
    let mut sim = SimWorld::new();
    sim.set_storage_config(config);
    sim
}

/// Run `job` as a storage job on moonpool's executor, which panics on a
/// wake from any other thread.
fn drive<T: Send + 'static>(sim: &mut SimWorld, job: impl FnOnce() -> T + Send + 'static) -> T {
    sim.block_on(1, disk_bridge::run(job))
}

fn open(disk: &NodeDisk, path: &str) -> rusqlite::Connection {
    let connection = rusqlite::Connection::open_with_flags_and_vfs(
        path,
        rusqlite::OpenFlags::default(),
        disk.vfs_name(),
    )
    .unwrap();
    connection
        .execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;")
        .unwrap();
    // A busy connection would sleep on the node's clock, and a test that
    // drives a disk by hand has no node: fail at once instead.
    connection.busy_timeout(std::time::Duration::ZERO).unwrap();
    connection
}

fn rows(disk: &NodeDisk) -> Vec<String> {
    let connection = open(disk, "/node/cell.db");
    let mut statement = connection
        .prepare("SELECT body FROM log ORDER BY id")
        .unwrap();
    let rows = statement
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    rows
}

/// A committed WAL transaction survives a crash that loses every unsynced
/// directory entry: the WAL's first sync also synced its directory, which
/// holds the database's name too. Every wake stays on the simulation thread.
#[test]
fn a_committed_transaction_survives_a_crash_of_the_simulated_disk() {
    let mut sim = losing_world();
    let disk = NodeDisk::new(sim.storage_provider(ip()));
    drive(&mut sim, {
        let disk = disk.clone();
        move || {
            disk.create_dir_all(Path::new("/node")).unwrap();
            disk.sync_all(Path::new("/")).unwrap();
            let connection = open(&disk, "/node/cell.db");
            connection
                .execute_batch(
                    "CREATE TABLE log (id INTEGER PRIMARY KEY, body TEXT);
                     INSERT INTO log (body) VALUES ('first'), ('second');",
                )
                .unwrap();
            // A transaction that never commits is not durable.
            connection
                .execute_batch("BEGIN; INSERT INTO log (body) VALUES ('torn');")
                .unwrap();
            std::mem::forget(connection);
        }
    });
    drop(disk);

    sim.simulate_crash_for_process(ip(), true);

    // The rebooted process opens the disk afresh.
    let disk = NodeDisk::new(sim.storage_provider(ip()));
    assert_eq!(drive(&mut sim, move || rows(&disk)), ["first", "second"]);
}

/// The filesystem surface ltx and celld use, with answers that do not
/// depend on the backend: the listing, and the written file's modification
/// time, which each backend reads off its own clock.
fn exercise(disk: &NodeDisk, root: &Path) -> (Vec<String>, i64) {
    let mut seen = Vec::new();
    let dir = root.join("cells/a");
    disk.create_dir_all(&dir).unwrap();
    disk.write(&dir.join("one"), b"first").unwrap();
    let mut file = disk.create(&dir.join("two")).unwrap();
    file.write_all(b"second ").unwrap();
    file.write_all(b"file").unwrap();
    file.sync_all().unwrap();
    assert_eq!(file.file_len().unwrap(), 11);
    drop(file);
    disk.create_dir_all(&dir.join("sub")).unwrap();
    disk.sync_all(&dir).unwrap();

    for entry in disk.read_dir(&dir).unwrap() {
        seen.push(format!(
            "{} dir={}",
            entry.file_name.to_string_lossy(),
            entry.is_dir
        ));
    }
    let metadata = disk.metadata(&dir.join("two")).unwrap();
    assert!((metadata.len, metadata.is_file, metadata.is_dir) == (11, true, false));
    assert!(disk.metadata(&dir.join("sub")).unwrap().is_dir);

    let mut file = disk.open(&dir.join("two")).unwrap();
    assert_eq!(file.read_exact_at(7, 4).unwrap(), b"file");
    assert_eq!(
        file.read_exact_at(8, 4).unwrap_err().kind(),
        io::ErrorKind::UnexpectedEof
    );

    disk.rename(&dir.join("one"), &dir.join("renamed")).unwrap();
    assert_eq!(disk.read(&dir.join("renamed")).unwrap(), b"first");
    assert_eq!(
        disk.read(&dir.join("one")).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    disk.remove_file(&dir.join("renamed")).unwrap();

    let mut scratch = disk.temporary_file(Some(&dir)).unwrap();
    scratch.write_all(b"scratch").unwrap();
    assert_eq!(scratch.read_exact_at(0, 7).unwrap(), b"scratch");
    let names: Vec<_> = disk
        .read_dir(&dir)
        .unwrap()
        .into_iter()
        .map(|entry| entry.file_name)
        .collect();
    assert_eq!(names, ["sub", "two"], "a scratch file has no name");
    drop(scratch);

    disk.remove_dir_all(&root.join("cells")).unwrap();
    assert_eq!(
        disk.metadata(&root.join("cells")).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    (seen, metadata.modified_unix_millis)
}

const LISTING: [&str; 3] = ["one dir=false", "sub dir=true", "two dir=false"];

#[test]
fn the_filesystem_answers_alike_on_the_simulated_disk() {
    let mut sim = losing_world();
    let disk = NodeDisk::new(sim.storage_provider(ip()));
    let (seen, modified_ms) = drive(&mut sim, move || exercise(&disk, Path::new("/data")));
    assert_eq!(seen, LISTING);
    // The world's time, counted from the Unix epoch.
    assert!((0..=sim.current_time().as_millis() as i64).contains(&modified_ms));
}

/// Two connections to one database share its locks and wal-index: a reader
/// sees the writer's commit, a second writer gets SQLITE_BUSY while the first
/// holds the write lock, and a database recreated under a removed name
/// starts empty rather than sharing the wal-index of the dead file, which a
/// stale handle still holds open.
#[test]
fn connections_share_locks_and_wal_index_by_file() {
    let mut sim = losing_world();
    let disk = NodeDisk::new(sim.storage_provider(ip()));
    let (busy, seen, fresh) = drive(&mut sim, move || {
        disk.create_dir_all(Path::new("/node")).unwrap();
        let writer = open(&disk, "/node/cell.db");
        writer
            .execute_batch("CREATE TABLE log (id INTEGER PRIMARY KEY, body TEXT);")
            .unwrap();
        let reader = open(&disk, "/node/cell.db");
        writer
            .execute_batch("BEGIN IMMEDIATE; INSERT INTO log (body) VALUES ('one');")
            .unwrap();
        let busy = reader
            .execute_batch("BEGIN IMMEDIATE;")
            .unwrap_err()
            .sqlite_error_code();
        writer.execute_batch("COMMIT;").unwrap();
        let seen: String = reader
            .query_row("SELECT body FROM log", [], |row| row.get(0))
            .unwrap();
        drop(writer);

        // `reader` stays open on the removed file, as a slow handle would.
        for suffix in ["", "-wal", "-shm"] {
            let _ = disk.remove_file(Path::new(&format!("/node/cell.db{suffix}")));
        }
        let recreated = open(&disk, "/node/cell.db");
        let fresh: i64 = recreated
            .query_row("SELECT count(*) FROM sqlite_master", [], |row| row.get(0))
            .unwrap();
        drop(reader);
        (busy, seen, fresh)
    });
    assert_eq!(busy, Some(rusqlite::ErrorCode::DatabaseBusy));
    assert_eq!(seen, "one");
    assert_eq!(fresh, 0);
}
