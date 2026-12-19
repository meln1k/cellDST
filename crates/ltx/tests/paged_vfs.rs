//! The paged VFS fails a read whose page the bucket did not deliver with
//! its own extended code, so celld does not take a network failure for a
//! bad sector.
// The test lays out a sparse database on the host's disk.
#![allow(clippy::disallowed_methods)]

use celld_ltx::paged_vfs::{self, PageReader, SQLITE_IOERR_FETCH};
use std::sync::Arc;

/// A bucket that delivers page 1, which an open reads, and no other.
struct Unreachable {
    page_one: Vec<u8>,
    pages: u32,
}

impl PageReader for Unreachable {
    fn page_size(&self) -> u32 {
        4096
    }
    fn commit(&self) -> u32 {
        self.pages
    }
    fn read_run(&self, pgno: u32) -> celld_ltx::error::Result<Vec<(u32, Vec<u8>)>> {
        match pgno {
            1 => Ok(vec![(1, self.page_one.clone())]),
            _ => Err(celld_ltx::Error::Other("the bucket hung up".into())),
        }
    }
}

#[test]
fn a_failed_fetch_fails_the_read_with_its_own_code() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cell.db");
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch("PRAGMA page_size=4096; CREATE TABLE t(x); INSERT INTO t VALUES (1);")
        .unwrap();
    // A restore's sparse file: as long as the database, none of it fetched.
    let bytes = std::fs::read(&path).unwrap();
    std::fs::write(&path, vec![0; bytes.len()]).unwrap();
    let reader = Unreachable {
        page_one: bytes[..4096].to_vec(),
        pages: (bytes.len() / 4096) as u32,
    };
    assert!(reader.pages > 1, "the table has a page of its own");
    let name = paged_vfs::next_registration_name();
    paged_vfs::register_paged_vfs(&name, None, &path, Arc::new(reader)).unwrap();
    let flags = rusqlite::OpenFlags::default();
    let connection = rusqlite::Connection::open_with_flags_and_vfs(&path, flags, &name).unwrap();
    let read = connection.query_row("SELECT count(*) FROM t", [], |row| row.get::<_, i64>(0));
    match read {
        Err(rusqlite::Error::SqliteFailure(failure, _)) => {
            assert_eq!(failure.extended_code, SQLITE_IOERR_FETCH, "{failure}");
        }
        other => panic!("the read did not fail on the fetch: {other:?}"),
    }
    drop(connection);
    paged_vfs::unregister_paged_vfs(&name).unwrap();
}
