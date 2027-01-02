//! Facets that celld 0.5.1 wrote. Before facets had databases and streams
//! of their own, a facet's database was an image in a `_cf_FACETS` row of
//! its root's database, keyed by the root's scope and the facet's path.
//! The first open of such a facet imports the image
//! (meln1k/cellDST#138, denoland/celld#292).

use super::{open_db, StorageIdentity};
use anyhow::Context as _;
use rusqlite::{Connection, OptionalExtension as _};

/// Give the facet at `facet_path` its image, if its root holds one and
/// `connection`'s database has never been opened as a facet.
///
/// Such a database is not an empty file: replication opens its capture on
/// the file first, and that creates the replicator's control tables
/// (`celld_ltx::db::Db::open`). Every facet open leaves celld's own `_cf_`
/// tables behind, which neither `deleteAll()` nor application SQL can
/// drop, so a schema of control tables alone means the facet's data still
/// lives in the image, and a facet imports at most once. The image is
/// copied through the WAL that capture watches, and capture recreates the
/// control tables the copy replaces.
///
/// The converse does not hold: releases 0.6.0 to 0.8.1 opened such facets
/// without importing them (their test was for an empty file, which capture
/// never leaves), and gave them `_cf_` tables. Those facets keep reading
/// what they hold; their images stay in the root.
///
/// The import does not write the root, so the image outlives it: a facet
/// stream lost with no copy in the bucket rolls back to its 0.5.1 image.
pub(super) fn import(
    connection: &mut Connection,
    parent: &StorageIdentity,
    facet_path: &[String],
    stream: &str,
) -> anyhow::Result<()> {
    if !holds_only_control_tables(connection)? {
        return Ok(());
    }
    let Some(image) = open_root(parent)?
        .query_row(
            "SELECT image FROM _cf_FACETS WHERE scope=?1 AND path=?2",
            rusqlite::params![parent.root_scope, serde_json::to_string(facet_path)?],
            |row| row.get::<_, Vec<u8>>(0),
        )
        .optional()?
    else {
        return Ok(());
    };
    let mut source = Connection::open_in_memory()?;
    source.deserialize(
        rusqlite::DatabaseName::Main,
        owned_sqlite_data(&image)?,
        true,
    )?;
    rusqlite::backup::Backup::new(&source, connection)?
        .run_to_completion(i32::MAX, std::time::Duration::ZERO, None)
        .context("import the facet's legacy image")?;
    tracing::info!(
        stream,
        bytes = image.len(),
        "imported the facet's legacy image"
    );
    Ok(())
}

fn holds_only_control_tables(connection: &Connection) -> rusqlite::Result<bool> {
    let mut statement = connection.prepare("SELECT name FROM sqlite_schema")?;
    let mut names = statement.query([])?;
    while let Some(row) = names.next()? {
        if !celld_ltx::db::is_control_table(&row.get::<_, String>(0)?) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Delete the images of a facet and every facet below it, so a deleted
/// facet cannot import its old image when it is recreated.
pub(crate) fn delete(parent: &StorageIdentity, name: &str) -> anyhow::Result<()> {
    let mut facet_path = parent.facet_path.clone();
    facet_path.push(name.to_string());
    let mut root = open_root(parent)?;
    let paths = {
        let mut statement = root.prepare("SELECT path FROM _cf_FACETS WHERE scope=?1")?;
        let rows = statement.query_map([&parent.root_scope], |row| row.get::<_, String>(0))?;
        rows.collect::<rusqlite::Result<Vec<_>>>()?
    };
    let transaction = root.transaction()?;
    for path in paths {
        let candidate: Vec<String> = serde_json::from_str(&path)?;
        if candidate.starts_with(&facet_path) {
            transaction.execute(
                "DELETE FROM _cf_FACETS WHERE scope=?1 AND path=?2",
                rusqlite::params![parent.root_scope, path],
            )?;
        }
    }
    transaction.commit()?;
    Ok(())
}

/// The root's database, through the root's own VFS: a paged root's local
/// file is sparse, and a plain connection reads zeros where the root has
/// not faulted its pages in yet.
fn open_root(parent: &StorageIdentity) -> rusqlite::Result<Connection> {
    open_db(&parent.root_path, parent.root_vfs.as_deref())
}

fn owned_sqlite_data(bytes: &[u8]) -> anyhow::Result<rusqlite::serialize::OwnedData> {
    let pointer = unsafe { rusqlite::ffi::sqlite3_malloc64(bytes.len() as u64) }.cast::<u8>();
    let pointer = std::ptr::NonNull::new(pointer)
        .ok_or_else(|| anyhow::anyhow!("allocate an embedded facet database"))?;
    unsafe {
        std::ptr::copy_nonoverlapping(bytes.as_ptr(), pointer.as_ptr(), bytes.len());
        Ok(rusqlite::serialize::OwnedData::from_raw_nonnull(
            pointer,
            bytes.len(),
        ))
    }
}
