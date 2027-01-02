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

use rusqlite::Connection;

/// A root database as celld 0.5.1 left it, whose facet `["child"]` holds
/// the rows `a1` and `a2`, after `pad_bytes` of the root's own data.
fn legacy_root(pad_bytes: usize) -> Connection {
    let facet = Connection::open_in_memory().unwrap();
    facet
        .execute_batch(
            "CREATE TABLE items(id INTEGER PRIMARY KEY, v TEXT NOT NULL);
             INSERT INTO items(v) VALUES ('a1'), ('a2');",
        )
        .unwrap();
    let image = facet
        .serialize(rusqlite::DatabaseName::Main)
        .unwrap()
        .to_vec();
    let root = Connection::open_in_memory().unwrap();
    super::schema(&root).unwrap();
    root.execute_batch("CREATE TABLE pad(b BLOB NOT NULL)")
        .unwrap();
    for _ in 0..pad_bytes / 65536 {
        root.execute("INSERT INTO pad(b) VALUES (randomblob(65536))", [])
            .unwrap();
    }
    root.execute(
        "INSERT INTO _cf_FACETS(scope, path, image) VALUES ('Root:1', '[\"child\"]', ?1)",
        [&image],
    )
    .unwrap();
    root
}

fn parent(root_path: &std::path::Path, root_vfs: Option<&str>) -> super::StorageIdentity {
    super::StorageIdentity {
        root_path: root_path.to_string_lossy().into_owned(),
        root_vfs: root_vfs.map(str::to_string),
        root_scope: "Root:1".to_string(),
        facet_path: Vec::new(),
        epoch: 1,
        root_position: 0,
        root_observed: None,
    }
}

fn items(facet_path: &std::path::Path) -> Vec<String> {
    let facet = Connection::open(facet_path).unwrap();
    let mut statement = facet.prepare("SELECT v FROM items ORDER BY id").unwrap();
    let rows = statement.query_map([], |row| row.get(0)).unwrap();
    rows.collect::<rusqlite::Result<_>>().unwrap()
}

/// A facet that celld 0.5.1 kept as an image in its root's `_cf_FACETS`
/// takes that image the first time it opens (meln1k/cellDST#138,
/// denoland/celld#292), although replication's capture opened its file
/// first and made it non-empty. It takes it only that once: a later open
/// keeps what the facet wrote since.
#[test]
fn a_legacy_facet_image_imports_once_behind_capture() {
    let directory = tempfile::tempdir().unwrap();
    let root_path = directory.path().join("root.sqlite");
    let facet_path = directory.path().join("facet.sqlite");
    legacy_root(0)
        .backup(rusqlite::DatabaseName::Main, &root_path, None)
        .unwrap();
    let parent = parent(&root_path, None);

    let cells = super::Cells::default();
    let _installed = cells.install();
    // As `LtxRepl::activate_with` does, capture opens the file before storage.
    let mut capture = celld_ltx::db::Db::open(&facet_path).unwrap();
    let opened = capture.pos().unwrap().txid;
    super::open_embedded("Child:1", &parent, "child", &facet_path, false).unwrap();
    assert_eq!(items(&facet_path), ["a1", "a2"]);
    // The import replaced capture's control tables; capture recreates them
    // and captures the import.
    capture.sync().unwrap();
    assert!(capture.pos().unwrap().txid > opened);
    let control: i64 = Connection::open(&facet_path)
        .unwrap()
        .query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name IN ('_litestream_seq', '_litestream_lock')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(control, 2);

    Connection::open(&facet_path)
        .unwrap()
        .execute("DELETE FROM items WHERE v = 'a1'", [])
        .unwrap();
    super::close("Child:1");
    super::open_embedded("Child:2", &parent, "child", &facet_path, false).unwrap();
    assert_eq!(items(&facet_path), ["a2"]);
    capture.sync().unwrap();
    super::close("Child:2");
}

/// Serves an image's pages one at a time, as a paged restore's bucket does.
struct Pages(Vec<u8>);

impl celld_ltx::paged_vfs::PageReader for Pages {
    fn page_size(&self) -> u32 {
        4096
    }
    fn commit(&self) -> u32 {
        (self.0.len() / 4096) as u32
    }
    fn read_run(&self, pgno: u32) -> celld_ltx::error::Result<Vec<(u32, Vec<u8>)>> {
        let start = (pgno as usize - 1) * 4096;
        Ok(self
            .0
            .get(start..start + 4096)
            .map(|page| vec![(pgno, page.to_vec())])
            .unwrap_or_default())
    }
}

/// A paged root's local file holds only the pages the root faulted in, so
/// the facet reads the image, and `ctx.facets.delete()` deletes it,
/// through the root's paged VFS.
#[test]
fn a_legacy_facet_image_imports_from_a_paged_root() {
    let directory = tempfile::tempdir().unwrap();
    let root_path = directory.path().join("root.sqlite");
    let facet_path = directory.path().join("facet.sqlite");
    // The image's pages come after the padding, so the root's first faults
    // do not bring them in.
    let image = legacy_root(4 << 20)
        .serialize(rusqlite::DatabaseName::Main)
        .unwrap()
        .to_vec();
    let vfs = celld_ltx::paged_vfs::next_registration_name();
    celld_ltx::paged_vfs::register_paged_vfs(
        &vfs,
        None,
        &root_path,
        std::sync::Arc::new(Pages(image)),
    )
    .unwrap();

    // The root's own connection faults its header and schema in.
    let root = super::open_db(&root_path.to_string_lossy(), Some(&vfs)).unwrap();
    root.query_row("SELECT count(*) FROM sqlite_schema", [], |_| Ok(()))
        .unwrap();

    let cells = super::Cells::default();
    let _installed = cells.install();
    let parent = parent(&root_path, Some(&vfs));
    super::open_embedded("Child:1", &parent, "child", &facet_path, false).unwrap();
    assert_eq!(items(&facet_path), ["a1", "a2"]);
    super::close("Child:1");

    super::legacy_facets::delete(&parent, "child").unwrap();
    let images: i64 = root
        .query_row("SELECT count(*) FROM _cf_FACETS", [], |row| row.get(0))
        .unwrap();
    assert_eq!(images, 0);
    // A facet recreated after the delete starts empty.
    let recreated = directory.path().join("recreated.sqlite");
    super::open_embedded("Child:2", &parent, "child", &recreated, false).unwrap();
    let tables: i64 = Connection::open(&recreated)
        .unwrap()
        .query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name = 'items'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(tables, 0);
    super::close("Child:2");
    drop(root);
    celld_ltx::paged_vfs::unregister_paged_vfs(&vfs).unwrap();
}
