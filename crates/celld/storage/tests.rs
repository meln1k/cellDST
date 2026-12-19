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
