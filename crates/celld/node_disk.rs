//! One node's local disk: celld's own files and SQLite's, over a moonpool
//! [`StorageProvider`].
//!
//! [`NodeDisk`] is a simulated node's `celld_ltx::FileSystem` and registers a
//! SQLite VFS of its own (`node_disk/vfs.rs`), so the replicator reads exactly
//! the WAL that SQLite wrote, through the same provider. Both are
//! synchronous: every call goes through [`disk_bridge::call`], from a storage
//! job. Production keeps the host's files and SQLite's own VFS, which are
//! several times faster than any provider in front of them.
//!
//! Durability is the provider's: written bytes survive a crash once their
//! file is synced, and a new, removed or renamed name once its directory is.
//!
//! One `NodeDisk` serves one boot of a process. The SQLite locks and
//! wal-indexes it keeps in memory die with the process, so a rebooted
//! process builds a new one over the same provider.

#[path = "node_disk/vfs.rs"]
mod vfs;

use crate::disk_bridge;
use celld_ltx::{FileSystem, HostDirEntry, HostFile, HostFileIo, HostMetadata};
use moonpool_core::{FileMetadata, OpenOptions, StorageFile, StorageProvider};
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::UNIX_EPOCH;

/// A node's storage as synchronous calls: the one place that turns a
/// provider's operations into answers a blocking job can wait for.
trait Storage: Send + Sync {
    fn open(&self, path: &str, options: OpenOptions) -> io::Result<Box<dyn File>>;
    fn metadata(&self, path: &str) -> io::Result<FileMetadata>;
    fn delete(&self, path: &str) -> io::Result<()>;
    fn remove_dir(&self, path: &str) -> io::Result<()>;
    fn rename(&self, from: &str, to: &str) -> io::Result<()>;
    fn create_dir_all(&self, path: &str) -> io::Result<()>;
    fn list_dir(&self, path: &str) -> io::Result<Vec<String>>;
    fn sync_dir(&self, path: &str) -> io::Result<()>;
}

/// An open file as synchronous calls. A read or a write may transfer fewer
/// bytes than asked, as the provider's do.
trait File: Send + Sync {
    fn read_at(&self, offset: u64, len: usize) -> io::Result<Vec<u8>>;
    fn write_at(&self, offset: u64, bytes: &[u8]) -> io::Result<usize>;
    fn sync_all(&self) -> io::Result<()>;
    fn sync_data(&self) -> io::Result<()>;
    fn size(&self) -> io::Result<u64>;
    fn set_len(&self, len: u64) -> io::Result<()>;
}

/// A provider behind [`Storage`], its type erased.
struct ErasedStorage<S>(S);

/// Run one provider operation from a synchronous caller.
fn on<S: Clone, T: Send + 'static, F>(target: &S, operation: impl FnOnce(S) -> F) -> io::Result<T>
where
    F: std::future::Future<Output = io::Result<T>> + Send + 'static,
{
    disk_bridge::call(operation(target.clone()))
}

impl<S: StorageProvider> Storage for ErasedStorage<S> {
    fn open(&self, path: &str, options: OpenOptions) -> io::Result<Box<dyn File>> {
        let path = path.to_owned();
        let file = on(&self.0, |s| async move { s.open(&path, options).await })?;
        Ok(Box::new(ErasedFile(Arc::new(file))))
    }

    fn metadata(&self, path: &str) -> io::Result<FileMetadata> {
        let path = path.to_owned();
        on(&self.0, |s| async move { s.metadata(&path).await })
    }

    fn delete(&self, path: &str) -> io::Result<()> {
        let path = path.to_owned();
        on(&self.0, |s| async move { s.delete(&path).await })
    }

    fn remove_dir(&self, path: &str) -> io::Result<()> {
        let path = path.to_owned();
        on(&self.0, |s| async move { s.remove_dir(&path).await })
    }

    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        let (from, to) = (from.to_owned(), to.to_owned());
        on(&self.0, |s| async move { s.rename(&from, &to).await })
    }

    fn create_dir_all(&self, path: &str) -> io::Result<()> {
        let path = path.to_owned();
        on(&self.0, |s| async move { s.create_dir_all(&path).await })
    }

    fn list_dir(&self, path: &str) -> io::Result<Vec<String>> {
        let path = path.to_owned();
        on(&self.0, |s| async move { s.list_dir(&path).await })
    }

    fn sync_dir(&self, path: &str) -> io::Result<()> {
        let path = path.to_owned();
        on(&self.0, |s| async move { s.sync_dir(&path).await })
    }
}

/// An open provider file behind [`File`], its type erased.
struct ErasedFile<F>(Arc<F>);

impl<F: StorageFile> File for ErasedFile<F> {
    fn read_at(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        on(&self.0, |f| async move {
            let mut bytes = vec![0; len];
            let read = f.read_at(offset, &mut bytes).await?;
            bytes.truncate(read);
            Ok(bytes)
        })
    }

    fn write_at(&self, offset: u64, bytes: &[u8]) -> io::Result<usize> {
        let bytes = bytes.to_vec();
        on(&self.0, |f| async move { f.write_at(offset, &bytes).await })
    }

    fn sync_all(&self) -> io::Result<()> {
        on(&self.0, |f| async move { f.sync_all().await })
    }

    fn sync_data(&self) -> io::Result<()> {
        on(&self.0, |f| async move { f.sync_data().await })
    }

    fn size(&self) -> io::Result<u64> {
        on(&self.0, |f| async move { f.size().await })
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        on(&self.0, |f| async move { f.set_len(len).await })
    }
}

/// Read up to `len` bytes at `offset`, fewer only at the end of the file.
fn read_full_at(file: &dyn File, offset: u64, len: usize) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(len);
    while bytes.len() < len {
        let chunk = file.read_at(offset + bytes.len() as u64, len - bytes.len())?;
        if chunk.is_empty() {
            break;
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

fn write_all_at(file: &dyn File, offset: u64, bytes: &[u8]) -> io::Result<()> {
    let mut written = 0;
    while written < bytes.len() {
        match file.write_at(offset + written as u64, &bytes[written..])? {
            0 => return Err(io::ErrorKind::WriteZero.into()),
            count => written += count,
        }
    }
    Ok(())
}

/// The provider's name for `path`: `.` components dropped, UTF-8 only.
fn name_of(path: &Path) -> io::Result<String> {
    let normal: PathBuf = path
        .components()
        .filter(|component| !matches!(component, Component::CurDir))
        .collect();
    normal.into_os_string().into_string().map_err(|path| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{} is not UTF-8", Path::new(&path).display()),
        )
    })
}

fn parent_of(path: &str) -> &str {
    match Path::new(path).parent().and_then(Path::to_str) {
        Some("") | None => ".",
        Some(parent) => parent,
    }
}

/// A node's disk. Clones share it, its VFS and the SQLite locks held on it.
#[derive(Clone)]
pub struct NodeDisk {
    inner: Arc<Inner>,
}

struct Inner {
    storage: Box<dyn Storage>,
    vfs: vfs::Registration,
    /// Names the scratch files of this process apart.
    next_scratch: AtomicU64,
}

impl NodeDisk {
    pub fn new<S: StorageProvider>(storage: S) -> Self {
        let inner = Arc::new_cyclic(|this| Inner {
            storage: Box::new(ErasedStorage(storage)),
            vfs: vfs::Registration::new(this.clone()),
            next_scratch: AtomicU64::new(0),
        });
        Self { inner }
    }

    /// The SQLite VFS that reads and writes this disk.
    pub fn vfs_name(&self) -> &str {
        self.inner.vfs.name()
    }

    /// The disk as the node's `celld_ltx::FileSystem`.
    pub fn filesystem(&self) -> Arc<dyn FileSystem> {
        Arc::new(self.clone())
    }
}

impl Inner {
    /// Open a file no name reaches: create it, then remove its name. The
    /// handle keeps the bytes until it closes, as an `O_TMPFILE` does. With
    /// no directory, it goes in `/tmp`: never the host's `TMPDIR`, which
    /// would make the simulated namespace depend on the machine.
    fn scratch(&self, directory: Option<&Path>) -> io::Result<Box<dyn File>> {
        let directory = match directory {
            Some(directory) => name_of(directory)?,
            None => "/tmp".to_owned(),
        };
        self.storage.create_dir_all(&directory)?;
        let scratch = self.next_scratch.fetch_add(1, Ordering::Relaxed);
        let path = format!("{directory}/.celld-scratch-{scratch}");
        let file = self
            .storage
            .open(&path, OpenOptions::create_write().read(true))?;
        self.delete(&path)?;
        Ok(file)
    }

    /// Remove the name `path`. Handles still open keep the file, and the
    /// SQLite locks and wal-index they share, as an unlinked inode does; a
    /// file created at the name later starts fresh.
    fn delete(&self, path: &str) -> io::Result<()> {
        self.storage.delete(path)?;
        self.vfs.forget(path);
        Ok(())
    }

    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        self.storage.rename(from, to)?;
        self.vfs.forget(to);
        self.vfs.forget(from);
        Ok(())
    }

    fn remove_dir_all(&self, path: &str) -> io::Result<()> {
        for name in self.storage.list_dir(path)? {
            let child = format!("{path}/{name}");
            if self.storage.metadata(&child)?.is_dir {
                self.remove_dir_all(&child)?;
            } else {
                self.delete(&child)?;
            }
        }
        self.storage.remove_dir(path)
    }
}

/// An open file through the filesystem interface: a cursor over it.
struct Cursor {
    file: Box<dyn File>,
    position: u64,
}

impl HostFileIo for Cursor {
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        write_all_at(self.file.as_ref(), self.position, bytes)?;
        self.position += bytes.len() as u64;
        Ok(())
    }

    fn read_exact_at(&mut self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let bytes = read_full_at(self.file.as_ref(), offset, len)?;
        if bytes.len() < len {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "read past the end of the file",
            ));
        }
        Ok(bytes)
    }

    fn sync_all(&mut self) -> io::Result<()> {
        self.file.sync_all()
    }

    fn file_len(&mut self) -> io::Result<u64> {
        self.file.size()
    }
}

fn host_file(file: Box<dyn File>) -> HostFile {
    HostFile::from_io(Cursor { file, position: 0 })
}

impl FileSystem for NodeDisk {
    fn temporary_file(&self, directory: Option<&Path>) -> io::Result<HostFile> {
        Ok(host_file(self.inner.scratch(directory)?))
    }

    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        let file = self
            .inner
            .storage
            .open(&name_of(path)?, OpenOptions::read_only())?;
        let len = usize::try_from(file.size()?).map_err(io::Error::other)?;
        read_full_at(file.as_ref(), 0, len)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<HostDirEntry>> {
        let directory = name_of(path)?;
        let mut names = self.inner.storage.list_dir(&directory)?;
        names.sort();
        names
            .into_iter()
            .map(|name| {
                let is_dir = self
                    .inner
                    .storage
                    .metadata(&format!("{directory}/{name}"))?
                    .is_dir;
                Ok(HostDirEntry {
                    path: path.join(&name),
                    file_name: name.into(),
                    is_dir,
                })
            })
            .collect()
    }

    fn metadata(&self, path: &Path) -> io::Result<HostMetadata> {
        let metadata = self.inner.storage.metadata(&name_of(path)?)?;
        let modified_unix_millis = metadata
            .modified
            .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
            .map_or(0, |since| since.as_millis() as i64);
        Ok(HostMetadata {
            len: metadata.len,
            is_dir: metadata.is_dir,
            is_file: !metadata.is_dir,
            modified_unix_millis,
        })
    }

    fn create(&self, path: &Path) -> io::Result<HostFile> {
        let file = self
            .inner
            .storage
            .open(&name_of(path)?, OpenOptions::create_write())?;
        Ok(host_file(file))
    }

    fn open(&self, path: &Path) -> io::Result<HostFile> {
        let file = self
            .inner
            .storage
            .open(&name_of(path)?, OpenOptions::read_only())?;
        Ok(host_file(file))
    }

    fn write(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        let file = self
            .inner
            .storage
            .open(&name_of(path)?, OpenOptions::create_write())?;
        write_all_at(file.as_ref(), 0, bytes)
    }

    /// `fsync` of a file, or of a directory, which makes its entries durable.
    fn sync_all(&self, path: &Path) -> io::Result<()> {
        let path = name_of(path)?;
        if self.inner.storage.metadata(&path)?.is_dir {
            return self.inner.storage.sync_dir(&path);
        }
        self.inner
            .storage
            .open(&path, OpenOptions::read_only())?
            .sync_all()
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.inner.rename(&name_of(from)?, &name_of(to)?)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.inner.delete(&name_of(path)?)
    }

    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        self.inner.remove_dir_all(&name_of(path)?)
    }

    fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        self.inner.storage.create_dir_all(&name_of(path)?)
    }
}

#[cfg(test)]
#[path = "node_disk/tests.rs"]
mod tests;
