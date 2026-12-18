//! The SQLite VFS of one [`NodeDisk`](super::NodeDisk).
//!
//! Bytes, syncs and names go through the disk's provider, so SQLite's files
//! fail, tear and vanish on a crash exactly as the node's own files do.
//! What the kernel keeps in memory stays in memory here: file locks between
//! the handles of one file, and the wal-index (`-shm`), which the last
//! handle to unmap drops, so the next connection rebuilds it from the WAL.
//!
//! As SQLite's unix VFS does, a journal or WAL that a connection creates
//! syncs its directory after its first sync, and a delete asked to be
//! durable syncs its directory too: otherwise a crash may lose the name of
//! a file whose bytes were synced.
//!
//! A callback must not unwind into SQLite, so each one that reaches the
//! provider catches a panic and answers with an I/O error. The lock and
//! wal-index callbacks touch only memory here.

use super::{name_of, parent_of, read_full_at, write_all_at, File, Inner};
use rusqlite::ffi;
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{c_void, CStr, CString};
use std::os::raw::{c_char, c_int};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

use moonpool_core::OpenOptions;

/// A registered VFS and the in-memory state its handles share.
pub(super) struct Registration {
    name: String,
    vfs: *mut ffi::sqlite3_vfs,
    shared: Mutex<Shared>,
}

// SAFETY: `vfs` is a registration SQLite reads and nobody writes after it
// is built; the rest is behind the mutex.
unsafe impl Send for Registration {}
unsafe impl Sync for Registration {}

#[derive(Default)]
struct Shared {
    /// The files some handle has open, by name: what their handles share.
    nodes: BTreeMap<String, Arc<Node>>,
    next_handle: u64,
}

/// What the handles of one file share in memory.
#[derive(Default)]
struct Node {
    /// The SQLite lock level of each handle holding one.
    locks: Mutex<BTreeMap<u64, c_int>>,
    /// The wal-index of a database, while some handle maps it.
    shm: Mutex<Option<Arc<Shm>>>,
    /// How many handles have the file open.
    opens: Mutex<usize>,
}

/// The shared memory SQLite keeps beside a WAL database.
#[derive(Default)]
struct Shm {
    regions: Mutex<Vec<Box<[u8]>>>,
    /// Per lock slot: the handles holding it shared, and the one holding it
    /// exclusive.
    locks: Mutex<[(BTreeSet<u64>, Option<u64>); ffi::SQLITE_SHM_NLOCK as usize]>,
    mappers: Mutex<BTreeSet<u64>>,
}

impl Registration {
    pub(super) fn new(disk: Weak<Inner>) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let name = format!("celld-node-disk-{}", NEXT.fetch_add(1, Ordering::Relaxed));
        let app = Box::into_raw(Box::new(disk));
        let vfs = Box::into_raw(Box::new(ffi::sqlite3_vfs {
            iVersion: 2,
            szOsFile: std::mem::size_of::<VfsFile>() as c_int,
            mxPathname: 1024,
            pNext: std::ptr::null_mut(),
            zName: CString::new(name.clone())
                .expect("a VFS name has no NUL")
                .into_raw(),
            pAppData: app.cast::<c_void>(),
            xOpen: Some(x_open),
            xDelete: Some(x_delete),
            xAccess: Some(x_access),
            xFullPathname: Some(x_full_pathname),
            xDlOpen: None,
            xDlError: None,
            xDlSym: None,
            xDlClose: None,
            xRandomness: Some(x_randomness),
            xSleep: Some(x_sleep),
            xCurrentTime: Some(x_current_time),
            xGetLastError: Some(x_get_last_error),
            xCurrentTimeInt64: Some(x_current_time_int64),
            xSetSystemCall: None,
            xGetSystemCall: None,
            xNextSystemCall: None,
        }));
        // SAFETY: the registration, its name and its app data are leaked, so
        // they outlive every connection that found the VFS through them.
        let rc = unsafe { ffi::sqlite3_vfs_register(vfs, 0) };
        assert_eq!(rc, ffi::SQLITE_OK, "register a node disk's VFS");
        Self {
            name,
            vfs,
            shared: Mutex::default(),
        }
    }

    pub(super) fn name(&self) -> &str {
        &self.name
    }

    /// Open `name` as one more handle of its node.
    fn attach(&self, name: &str) -> (u64, Arc<Node>) {
        let mut shared = self.shared.lock().expect("vfs state");
        shared.next_handle += 1;
        let id = shared.next_handle;
        let node = shared.nodes.entry(name.to_owned()).or_default().clone();
        *node.opens.lock().expect("node opens") += 1;
        (id, node)
    }

    /// The name `name` no longer reaches the file its open handles share:
    /// it was removed or renamed over. Those handles keep their node, and
    /// the next open of the name starts a new one, as a new inode would.
    pub(super) fn forget(&self, name: &str) {
        self.shared.lock().expect("vfs state").nodes.remove(name);
    }

    /// A handle id for a scratch file, which no other handle shares.
    fn attach_scratch(&self) -> u64 {
        let mut shared = self.shared.lock().expect("vfs state");
        shared.next_handle += 1;
        shared.next_handle
    }

    /// A handle of `name` closed; the last one forgets the node.
    fn detach(&self, name: &str, node: &Arc<Node>) {
        let mut shared = self.shared.lock().expect("vfs state");
        let mut opens = node.opens.lock().expect("node opens");
        *opens -= 1;
        if *opens == 0
            && shared
                .nodes
                .get(name)
                .is_some_and(|current| Arc::ptr_eq(current, node))
        {
            shared.nodes.remove(name);
        }
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        // The registration itself stays allocated: a connection may still
        // hold it, and closing that connection reads it.
        // SAFETY: `vfs` was registered in `new`.
        unsafe {
            ffi::sqlite3_vfs_unregister(self.vfs);
        }
    }
}

/// Run a callback's body, turning a panic into `failed`: unwinding into
/// SQLite would abort the process.
fn guard(failed: c_int, body: impl FnOnce() -> c_int) -> c_int {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(body)).unwrap_or(failed)
}

/// Our `sqlite3_file`. SQLite reads `methods`; the handle is ours.
#[repr(C)]
struct VfsFile {
    methods: *const ffi::sqlite3_io_methods,
    handle: *mut Handle,
}

/// One SQLite file handle on the disk.
struct Handle {
    id: u64,
    disk: Arc<Inner>,
    file: Box<dyn File>,
    /// The file's name and node; a scratch file has neither.
    name: Option<(String, Arc<Node>)>,
    delete_on_close: bool,
    readonly: bool,
    /// A journal or WAL this handle created: its first sync also syncs the
    /// directory, so the name survives with the bytes.
    sync_directory: bool,
    /// The wal-index this handle mapped, kept alive while SQLite may hold
    /// pointers into it.
    shm: Option<Arc<Shm>>,
}

impl Handle {
    fn node(&self) -> Option<&Arc<Node>> {
        self.name.as_ref().map(|(_, node)| node)
    }
}

unsafe fn disk_of(vfs: *mut ffi::sqlite3_vfs) -> Option<Arc<Inner>> {
    let weak = &*((*vfs).pAppData as *const Weak<Inner>);
    weak.upgrade()
}

unsafe fn handle<'a>(file: *mut ffi::sqlite3_file) -> &'a mut Handle {
    &mut *(*file.cast::<VfsFile>()).handle
}

unsafe fn name_from(name: *const c_char) -> Option<String> {
    let path = CStr::from_ptr(name).to_str().ok()?;
    name_of(Path::new(path)).ok()
}

unsafe extern "C" fn x_open(
    vfs: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    file: *mut ffi::sqlite3_file,
    flags: c_int,
    out_flags: *mut c_int,
) -> c_int {
    // SQLite calls xClose only on a file whose xOpen succeeded, and reads
    // `methods` to find it, so a failure leaves it null.
    (*file.cast::<VfsFile>()).methods = std::ptr::null();
    guard(ffi::SQLITE_CANTOPEN, || {
        let Some(disk) = disk_of(vfs) else {
            return ffi::SQLITE_CANTOPEN;
        };
        let readonly = flags & ffi::SQLITE_OPEN_READONLY != 0;
        let create = flags & ffi::SQLITE_OPEN_CREATE != 0;
        let (opened, name) = if name.is_null() {
            (disk.scratch(None), None)
        } else {
            let Some(path) = name_from(name) else {
                return ffi::SQLITE_CANTOPEN;
            };
            let options = OpenOptions::new()
                .read(true)
                .write(!readonly)
                .create(create)
                .create_new(create && flags & ffi::SQLITE_OPEN_EXCLUSIVE != 0);
            (disk.storage.open(&path, options), Some(path))
        };
        let Ok(opened) = opened else {
            return ffi::SQLITE_CANTOPEN;
        };
        let new_log =
            ffi::SQLITE_OPEN_MAIN_JOURNAL | ffi::SQLITE_OPEN_SUPER_JOURNAL | ffi::SQLITE_OPEN_WAL;
        let (id, name) = match name {
            Some(path) => {
                let (id, node) = disk.vfs.attach(&path);
                (id, Some((path, node)))
            }
            None => (disk.vfs.attach_scratch(), None),
        };
        let handle = Box::new(Handle {
            id,
            disk,
            file: opened,
            delete_on_close: flags & ffi::SQLITE_OPEN_DELETEONCLOSE != 0,
            readonly,
            sync_directory: create && flags & new_log != 0 && name.is_some(),
            name,
            shm: None,
        });
        let vfs_file = file.cast::<VfsFile>();
        (*vfs_file).handle = Box::into_raw(handle);
        (*vfs_file).methods = &IO_METHODS;
        if !out_flags.is_null() {
            *out_flags = flags;
        }
        ffi::SQLITE_OK
    })
}

unsafe extern "C" fn x_delete(
    vfs: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    sync_directory: c_int,
) -> c_int {
    guard(ffi::SQLITE_IOERR_DELETE, || {
        let (Some(disk), Some(path)) = (disk_of(vfs), name_from(name)) else {
            return ffi::SQLITE_IOERR_DELETE;
        };
        match disk.delete(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return ffi::SQLITE_IOERR_DELETE_NOENT;
            }
            Err(_) => return ffi::SQLITE_IOERR_DELETE,
        }
        if sync_directory != 0 && disk.storage.sync_dir(parent_of(&path)).is_err() {
            return ffi::SQLITE_IOERR_DIR_FSYNC;
        }
        ffi::SQLITE_OK
    })
}

unsafe extern "C" fn x_access(
    vfs: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    _flags: c_int,
    out: *mut c_int,
) -> c_int {
    guard(ffi::SQLITE_IOERR_ACCESS, || {
        let (Some(disk), Some(path)) = (disk_of(vfs), name_from(name)) else {
            return ffi::SQLITE_IOERR_ACCESS;
        };
        let exists = match disk.storage.metadata(&path) {
            Ok(_) => true,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
            Err(_) => return ffi::SQLITE_IOERR_ACCESS,
        };
        *out = c_int::from(exists);
        ffi::SQLITE_OK
    })
}

unsafe extern "C" fn x_full_pathname(
    _vfs: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    n: c_int,
    out: *mut c_char,
) -> c_int {
    let bytes = CStr::from_ptr(name).to_bytes_with_nul();
    if bytes.len() > n as usize {
        return ffi::SQLITE_CANTOPEN;
    }
    std::ptr::copy_nonoverlapping(bytes.as_ptr().cast::<c_char>(), out, bytes.len());
    ffi::SQLITE_OK
}

/// SQLite seeds its PRNG from the default VFS, never from this one, so a
/// run replays whatever this answers; zeros keep it obvious.
unsafe extern "C" fn x_randomness(
    _vfs: *mut ffi::sqlite3_vfs,
    n: c_int,
    out: *mut c_char,
) -> c_int {
    std::ptr::write_bytes(out, 0, n as usize);
    n
}

/// A busy connection's back-off: the job waits on the node's clock while
/// the lock holder runs, as a real one waits on the kernel's.
unsafe extern "C" fn x_sleep(_vfs: *mut ffi::sqlite3_vfs, micros: c_int) -> c_int {
    guard(0, || {
        let wait = std::time::Duration::from_micros(micros.max(0) as u64);
        let slept = crate::disk_bridge::call(async move {
            crate::asyncrt::sleep(wait).await;
            Ok(())
        });
        if slept.is_ok() {
            micros
        } else {
            0
        }
    })
}

/// The node's wall clock, as Unix milliseconds; zero outside every node,
/// as in a unit test that drives a disk by hand.
fn wall_ms() -> i64 {
    crate::asyncrt::try_wall_ms().unwrap_or(0)
}

unsafe extern "C" fn x_current_time(_vfs: *mut ffi::sqlite3_vfs, out: *mut f64) -> c_int {
    *out = 2_440_587.5 + wall_ms() as f64 / 86_400_000.0;
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_current_time_int64(
    _vfs: *mut ffi::sqlite3_vfs,
    out: *mut ffi::sqlite3_int64,
) -> c_int {
    *out = 210_866_760_000_000 + wall_ms();
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_get_last_error(
    _vfs: *mut ffi::sqlite3_vfs,
    _n: c_int,
    _out: *mut c_char,
) -> c_int {
    0
}

unsafe extern "C" fn x_close(file: *mut ffi::sqlite3_file) -> c_int {
    let vfs_file = file.cast::<VfsFile>();
    let mut handle = Box::from_raw((*vfs_file).handle);
    (*vfs_file).handle = std::ptr::null_mut();
    guard(ffi::SQLITE_IOERR_CLOSE, move || {
        release_shm(&mut handle);
        let Some((name, node)) = handle.name.take() else {
            return ffi::SQLITE_OK;
        };
        node.locks.lock().expect("locks").remove(&handle.id);
        handle.disk.vfs.detach(&name, &node);
        if handle.delete_on_close && handle.disk.delete(&name).is_err() {
            return ffi::SQLITE_IOERR_DELETE;
        }
        ffi::SQLITE_OK
    })
}

unsafe extern "C" fn x_read(
    file: *mut ffi::sqlite3_file,
    buf: *mut c_void,
    amt: c_int,
    ofst: ffi::sqlite3_int64,
) -> c_int {
    let handle = handle(file);
    let out = std::slice::from_raw_parts_mut(buf.cast::<u8>(), amt as usize);
    guard(ffi::SQLITE_IOERR_READ, || {
        let Ok(bytes) = read_full_at(handle.file.as_ref(), ofst as u64, out.len()) else {
            return ffi::SQLITE_IOERR_READ;
        };
        out[..bytes.len()].copy_from_slice(&bytes);
        if bytes.len() < out.len() {
            out[bytes.len()..].fill(0);
            return ffi::SQLITE_IOERR_SHORT_READ;
        }
        ffi::SQLITE_OK
    })
}

unsafe extern "C" fn x_write(
    file: *mut ffi::sqlite3_file,
    buf: *const c_void,
    amt: c_int,
    ofst: ffi::sqlite3_int64,
) -> c_int {
    let handle = handle(file);
    let bytes = std::slice::from_raw_parts(buf.cast::<u8>(), amt as usize);
    guard(ffi::SQLITE_IOERR_WRITE, || {
        if handle.readonly || write_all_at(handle.file.as_ref(), ofst as u64, bytes).is_err() {
            return ffi::SQLITE_IOERR_WRITE;
        }
        ffi::SQLITE_OK
    })
}

unsafe extern "C" fn x_truncate(file: *mut ffi::sqlite3_file, size: ffi::sqlite3_int64) -> c_int {
    let handle = handle(file);
    guard(ffi::SQLITE_IOERR_TRUNCATE, || {
        if handle.readonly || handle.file.set_len(size as u64).is_err() {
            return ffi::SQLITE_IOERR_TRUNCATE;
        }
        ffi::SQLITE_OK
    })
}

unsafe extern "C" fn x_sync(file: *mut ffi::sqlite3_file, flags: c_int) -> c_int {
    let handle = handle(file);
    guard(ffi::SQLITE_IOERR_FSYNC, || {
        let synced = if flags & ffi::SQLITE_SYNC_DATAONLY != 0 {
            handle.file.sync_data()
        } else {
            handle.file.sync_all()
        };
        if synced.is_err() {
            return ffi::SQLITE_IOERR_FSYNC;
        }
        if handle.sync_directory {
            let Some((name, _)) = &handle.name else {
                return ffi::SQLITE_OK;
            };
            if handle.disk.storage.sync_dir(parent_of(name)).is_err() {
                return ffi::SQLITE_IOERR_DIR_FSYNC;
            }
            handle.sync_directory = false;
        }
        ffi::SQLITE_OK
    })
}

unsafe extern "C" fn x_file_size(
    file: *mut ffi::sqlite3_file,
    size: *mut ffi::sqlite3_int64,
) -> c_int {
    let handle = handle(file);
    guard(ffi::SQLITE_IOERR_FSTAT, || match handle.file.size() {
        Ok(len) => {
            *size = len as ffi::sqlite3_int64;
            ffi::SQLITE_OK
        }
        Err(_) => ffi::SQLITE_IOERR_FSTAT,
    })
}

/// POSIX-style SQLite file locks between the handles of one file. A
/// scratch file has one handle, which always gets its lock.
unsafe extern "C" fn x_lock(file: *mut ffi::sqlite3_file, level: c_int) -> c_int {
    let handle = handle(file);
    let Some(node) = handle.node() else {
        return ffi::SQLITE_OK;
    };
    let mut locks = node.locks.lock().expect("locks");
    let current = locks
        .get(&handle.id)
        .copied()
        .unwrap_or(ffi::SQLITE_LOCK_NONE);
    if current >= level {
        return ffi::SQLITE_OK;
    }
    let others = locks.iter().filter(|(id, _)| **id != handle.id);
    let highest_other = others
        .clone()
        .map(|(_, level)| *level)
        .max()
        .unwrap_or(ffi::SQLITE_LOCK_NONE);
    let other_readers = others
        .filter(|(_, level)| **level >= ffi::SQLITE_LOCK_SHARED)
        .count();
    let granted = match level {
        ffi::SQLITE_LOCK_SHARED => highest_other < ffi::SQLITE_LOCK_PENDING,
        ffi::SQLITE_LOCK_RESERVED | ffi::SQLITE_LOCK_PENDING => {
            highest_other <= ffi::SQLITE_LOCK_SHARED
        }
        ffi::SQLITE_LOCK_EXCLUSIVE => {
            if highest_other > ffi::SQLITE_LOCK_SHARED {
                false
            } else if other_readers > 0 {
                // Hold PENDING so no new reader starts while this one waits.
                locks.insert(handle.id, ffi::SQLITE_LOCK_PENDING);
                return ffi::SQLITE_BUSY;
            } else {
                true
            }
        }
        _ => false,
    };
    if !granted {
        return ffi::SQLITE_BUSY;
    }
    locks.insert(handle.id, level);
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_unlock(file: *mut ffi::sqlite3_file, level: c_int) -> c_int {
    let handle = handle(file);
    let Some(node) = handle.node() else {
        return ffi::SQLITE_OK;
    };
    let mut locks = node.locks.lock().expect("locks");
    if level == ffi::SQLITE_LOCK_NONE {
        locks.remove(&handle.id);
    } else if let Some(current) = locks.get_mut(&handle.id) {
        *current = (*current).min(level);
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_check_reserved_lock(file: *mut ffi::sqlite3_file, out: *mut c_int) -> c_int {
    let handle = handle(file);
    let reserved = handle.node().is_some_and(|node| {
        node.locks
            .lock()
            .expect("locks")
            .iter()
            .any(|(id, level)| *id != handle.id && *level >= ffi::SQLITE_LOCK_RESERVED)
    });
    *out = c_int::from(reserved);
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_file_control(
    _file: *mut ffi::sqlite3_file,
    _op: c_int,
    _arg: *mut c_void,
) -> c_int {
    ffi::SQLITE_NOTFOUND
}

unsafe extern "C" fn x_sector_size(_file: *mut ffi::sqlite3_file) -> c_int {
    4096
}

/// A torn write damages only the bytes it was writing, as on a modern
/// disk and on moonpool's: SQLite need not pad a WAL frame to a sector.
unsafe extern "C" fn x_device_characteristics(_file: *mut ffi::sqlite3_file) -> c_int {
    ffi::SQLITE_IOCAP_POWERSAFE_OVERWRITE
}

unsafe extern "C" fn x_shm_map(
    file: *mut ffi::sqlite3_file,
    region: c_int,
    size: c_int,
    extend: c_int,
    out: *mut *mut c_void,
) -> c_int {
    let handle = handle(file);
    *out = std::ptr::null_mut();
    let shm = match (&handle.shm, handle.node()) {
        (Some(shm), _) => shm.clone(),
        (None, Some(node)) => {
            let shm = node
                .shm
                .lock()
                .expect("shm")
                .get_or_insert_with(Arc::default)
                .clone();
            shm.mappers.lock().expect("mappers").insert(handle.id);
            handle.shm = Some(shm.clone());
            shm
        }
        (None, None) => return ffi::SQLITE_IOERR_SHMMAP,
    };
    let mut regions = shm.regions.lock().expect("regions");
    let region = region as usize;
    if region >= regions.len() {
        if extend == 0 {
            return ffi::SQLITE_OK;
        }
        while regions.len() <= region {
            regions.push(vec![0u8; size as usize].into_boxed_slice());
        }
    }
    *out = regions[region].as_mut_ptr().cast::<c_void>();
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_shm_lock(
    file: *mut ffi::sqlite3_file,
    offset: c_int,
    n: c_int,
    flags: c_int,
) -> c_int {
    let handle = handle(file);
    let Some(shm) = &handle.shm else {
        return ffi::SQLITE_IOERR_SHMLOCK;
    };
    let mut locks = shm.locks.lock().expect("shm locks");
    let slots = offset as usize..(offset + n) as usize;
    let id = handle.id;
    if flags & ffi::SQLITE_SHM_UNLOCK != 0 {
        for (shared, exclusive) in &mut locks[slots] {
            shared.remove(&id);
            if *exclusive == Some(id) {
                *exclusive = None;
            }
        }
        return ffi::SQLITE_OK;
    }
    if flags & ffi::SQLITE_SHM_SHARED != 0 {
        if locks[slots.clone()]
            .iter()
            .any(|(_, exclusive)| exclusive.is_some_and(|holder| holder != id))
        {
            return ffi::SQLITE_BUSY;
        }
        for (shared, _) in &mut locks[slots] {
            shared.insert(id);
        }
    } else {
        if locks[slots.clone()].iter().any(|(shared, exclusive)| {
            exclusive.is_some_and(|holder| holder != id)
                || shared.iter().any(|holder| *holder != id)
        }) {
            return ffi::SQLITE_BUSY;
        }
        for (_, exclusive) in &mut locks[slots] {
            *exclusive = Some(id);
        }
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_shm_barrier(_file: *mut ffi::sqlite3_file) {
    std::sync::atomic::fence(Ordering::SeqCst);
}

unsafe extern "C" fn x_shm_unmap(file: *mut ffi::sqlite3_file, _delete: c_int) -> c_int {
    release_shm(handle(file));
    ffi::SQLITE_OK
}

/// Drop `handle`'s mapping and its shm locks; the last mapper drops the
/// wal-index itself.
fn release_shm(handle: &mut Handle) {
    let Some(shm) = handle.shm.take() else {
        return;
    };
    for (shared, exclusive) in shm.locks.lock().expect("shm locks").iter_mut() {
        shared.remove(&handle.id);
        if *exclusive == Some(handle.id) {
            *exclusive = None;
        }
    }
    let mut mappers = shm.mappers.lock().expect("mappers");
    mappers.remove(&handle.id);
    if mappers.is_empty() {
        if let Some(node) = handle.node() {
            let mut current = node.shm.lock().expect("shm");
            if current
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(current, &shm))
            {
                *current = None;
            }
        }
    }
}

static IO_METHODS: ffi::sqlite3_io_methods = ffi::sqlite3_io_methods {
    iVersion: 2,
    xClose: Some(x_close),
    xRead: Some(x_read),
    xWrite: Some(x_write),
    xTruncate: Some(x_truncate),
    xSync: Some(x_sync),
    xFileSize: Some(x_file_size),
    xLock: Some(x_lock),
    xUnlock: Some(x_unlock),
    xCheckReservedLock: Some(x_check_reserved_lock),
    xFileControl: Some(x_file_control),
    xSectorSize: Some(x_sector_size),
    xDeviceCharacteristics: Some(x_device_characteristics),
    xShmMap: Some(x_shm_map),
    xShmLock: Some(x_shm_lock),
    xShmBarrier: Some(x_shm_barrier),
    xShmUnmap: Some(x_shm_unmap),
    xFetch: None,
    xUnfetch: None,
};
