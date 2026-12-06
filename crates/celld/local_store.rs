// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! The persistent object store for `celld dev`.
//!
//! The development supervisor and its node are separate processes, and both
//! write the fleet store during a reload. SQLite supplies the cross-process
//! transaction that a directory of files cannot: a conditional update checks
//! its ETag and installs the new object in one commit. This backend is local to
//! one development machine. It is not a shared-filesystem production mode.

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::stream::{self, BoxStream};
use futures_util::FutureExt as _;
use futures_util::StreamExt as _;
use object_store::list::{PaginatedListOptions, PaginatedListResult, PaginatedListStore};
use object_store::path::Path;
use object_store::{
    Attribute, AttributeValue, Attributes, Error, GetOptions, GetResult, GetResultPayload,
    ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMode, PutMultipartOptions, PutOptions,
    PutPayload, PutResult,
};
use rusqlite::{params, Connection, OptionalExtension as _, TransactionBehavior};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::fmt;
use std::path::{Path as FsPath, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

const STORE: &str = "celld development store";

#[derive(Clone, Debug)]
pub(crate) struct LocalStore {
    database: PathBuf,
}

#[derive(Debug)]
struct StoredObject {
    key: String,
    body: Vec<u8>,
    size: u64,
    etag: i64,
    modified_ms: i64,
    attributes: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct StoredAttribute {
    kind: String,
    name: Option<String>,
    value: String,
}

impl LocalStore {
    pub(crate) fn open(database: impl AsRef<FsPath>) -> object_store::Result<Self> {
        let database = database.as_ref().to_path_buf();
        let store = Self { database };
        let connection = store.connect()?;
        connection
            .pragma_update(None, "journal_mode", "WAL")
            .map_err(db_error)?;
        connection
            .execute_batch(
                "CREATE TABLE IF NOT EXISTS objects (
                   key TEXT PRIMARY KEY,
                   body BLOB NOT NULL,
                   etag INTEGER NOT NULL,
                   modified_ms INTEGER NOT NULL,
                   attributes TEXT NOT NULL
                 );
                 CREATE TABLE IF NOT EXISTS store_sequence (
                   singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                   next_etag INTEGER NOT NULL
                 );
                 INSERT OR IGNORE INTO store_sequence(singleton, next_etag) VALUES (1, 1);
                 CREATE INDEX IF NOT EXISTS object_listing
                   ON objects(key, etag, modified_ms, length(body));",
            )
            .map_err(db_error)?;
        Ok(store)
    }

    fn connect(&self) -> object_store::Result<Connection> {
        let connection = Connection::open(&self.database).map_err(db_error)?;
        configure_connection(&connection)?;
        Ok(connection)
    }

    fn read(&self, key: &str) -> object_store::Result<StoredObject> {
        self.connect()?
            .query_row(
                "SELECT key, body, etag, modified_ms, attributes, length(body)
                 FROM objects WHERE key = ?1",
                [key],
                |row| {
                    Ok(StoredObject {
                        key: row.get(0)?,
                        body: row.get(1)?,
                        size: row.get(5)?,
                        etag: row.get(2)?,
                        modified_ms: row.get(3)?,
                        attributes: row.get(4)?,
                    })
                },
            )
            .optional()
            .map_err(db_error)?
            .ok_or_else(|| not_found(key))
    }

    /// Visit, in key order, the metadata of every object whose key starts
    /// with `prefix` and sorts after `after`, until `visit` returns false.
    /// The scan starts at the prefix and stops at the first key past it, so
    /// a listing reads only its own range of keys.
    fn scan(
        &self,
        prefix: &str,
        after: Option<&str>,
        mut visit: impl FnMut(ObjectMeta) -> object_store::Result<bool>,
    ) -> object_store::Result<()> {
        let connection = self.connect()?;
        // Keep the existing row format, including for older dev binaries.
        // This index contains everything a listing needs without following
        // the body's overflow pages (denoland/celld#328). Select it explicitly:
        // SQLite can otherwise prefer the primary-key index and read bodies.
        // Seek to the tighter bound; filtering `key > after` after seeking to
        // the prefix would rescan all earlier pages on every continuation.
        let start = after.unwrap_or(prefix).max(prefix);
        let mut statement = connection
            .prepare(
                "SELECT key, etag, modified_ms, length(body)
                 FROM objects INDEXED BY object_listing
                 WHERE key >= ?1 AND (?2 IS NULL OR key != ?2) ORDER BY key",
            )
            .map_err(db_error)?;
        let mut rows = statement.query(params![start, after]).map_err(db_error)?;
        while let Some(row) = rows.next().map_err(db_error)? {
            let key: String = row.get(0).map_err(db_error)?;
            if !key.starts_with(prefix) {
                break;
            }
            if !visit(object_meta(
                &key,
                row.get(3).map_err(db_error)?,
                row.get(1).map_err(db_error)?,
                row.get(2).map_err(db_error)?,
            )?)? {
                break;
            }
        }
        Ok(())
    }

    fn put_sync(
        &self,
        key: String,
        body: Bytes,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        let attributes = encode_attributes(&options.attributes)?;
        let modified_ms = crate::asyncrt::wall_ms();
        let mut connection = self.connect()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        let current = transaction
            .query_row("SELECT etag FROM objects WHERE key = ?1", [&key], |row| {
                row.get::<_, i64>(0)
            })
            .optional()
            .map_err(db_error)?;
        match options.mode {
            PutMode::Overwrite => {}
            PutMode::Create if current.is_some() => return Err(already_exists(&key)),
            PutMode::Create => {}
            PutMode::Update(version) => {
                let current = current.map(|etag| etag.to_string());
                if current.as_deref().is_none() || version.e_tag.as_deref() != current.as_deref() {
                    return Err(precondition(&key));
                }
            }
        }
        let etag = transaction
            .query_row(
                "UPDATE store_sequence SET next_etag = next_etag + 1
                 WHERE singleton = 1 RETURNING next_etag - 1",
                [],
                |row| row.get::<_, i64>(0),
            )
            .map_err(db_error)?;
        transaction
            .execute(
                "INSERT INTO objects(key, body, etag, modified_ms, attributes)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(key) DO UPDATE SET
                   body = excluded.body,
                   etag = excluded.etag,
                   modified_ms = excluded.modified_ms,
                   attributes = excluded.attributes",
                params![key, body.as_ref(), etag, modified_ms, attributes],
            )
            .map_err(db_error)?;
        transaction.commit().map_err(db_error)?;
        Ok(PutResult {
            e_tag: Some(etag.to_string()),
            version: None,
        })
    }

    fn copy_sync(&self, from: &str, to: &str, create: bool) -> object_store::Result<()> {
        let source = self.read(from)?;
        let attributes = decode_attributes(&source.attributes)?;
        self.put_sync(
            to.to_string(),
            source.body.into(),
            PutOptions {
                mode: if create {
                    PutMode::Create
                } else {
                    PutMode::Overwrite
                },
                attributes,
                ..PutOptions::default()
            },
        )?;
        Ok(())
    }
}

fn configure_connection(connection: &Connection) -> object_store::Result<()> {
    // `synchronous` is connection-local. Setting it only while the schema is
    // created leaves later writes at the bundled SQLite default, so a build
    // configuration can silently weaken the development store's durability.
    connection
        .pragma_update(None, "synchronous", "FULL")
        .map_err(db_error)?;
    connection
        .busy_timeout(Duration::from_secs(30))
        .map_err(db_error)
}

impl fmt::Display for LocalStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "LocalStore({})", self.database.display())
    }
}

#[async_trait]
impl ObjectStore for LocalStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        let store = self.clone();
        let key = location.to_string();
        let body: Bytes = payload.into();
        crate::asyncrt::blocking(move || store.put_sync(key, body, options))
            .await
            .map_err(db_error)?
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Ok(Box::new(LocalUpload {
            store: self.clone(),
            location: location.clone(),
            attributes: options.attributes,
            parts: Arc::new(Mutex::new(Vec::new())),
        }))
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let store = self.clone();
        let key = location.to_string();
        let object = crate::asyncrt::blocking(move || store.read(&key))
            .await
            .map_err(db_error)??;
        let meta = object_meta(&object.key, object.size, object.etag, object.modified_ms)?;
        options.check_preconditions(&meta)?;
        let full = 0..object.body.len() as u64;
        let range = match options.range {
            Some(range) => range.as_range(full.end).map_err(db_error)?,
            None => full,
        };
        let body = Bytes::from(object.body).slice(range.start as usize..range.end as usize);
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::once(async move { Ok(body) }).boxed()),
            meta,
            range,
            attributes: decode_attributes(&object.attributes)?,
        })
    }

    async fn delete(&self, location: &Path) -> object_store::Result<()> {
        let store = self.clone();
        let key = location.to_string();
        crate::asyncrt::blocking(move || {
            store
                .connect()?
                .execute("DELETE FROM objects WHERE key = ?1", [key])
                .map_err(db_error)?;
            Ok(())
        })
        .await
        .map_err(db_error)?
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let prefix = prefix.cloned().unwrap_or_default();
        let mut objects = Vec::new();
        let result = self.scan(&key_prefix(&prefix), None, |meta| {
            if meta
                .location
                .prefix_match(&prefix)
                .is_some_and(|mut remainder| remainder.next().is_some())
            {
                objects.push(meta);
            }
            Ok(true)
        });
        match result.map(|()| objects) {
            Ok(objects) => stream::iter(objects.into_iter().map(Ok)).boxed(),
            Err(error) => stream::once(async move { Err(error) }).boxed(),
        }
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let prefix = prefix.cloned().unwrap_or_default();
        let mut common_prefixes = BTreeSet::new();
        let mut objects = Vec::new();
        self.scan(&key_prefix(&prefix), None, |object| {
            let Some(mut remainder) = object.location.prefix_match(&prefix) else {
                return Ok(true);
            };
            let Some(child) = remainder.next() else {
                return Ok(true);
            };
            if remainder.next().is_some() {
                common_prefixes.insert(prefix.child(child));
            } else {
                drop(remainder);
                objects.push(object);
            }
            Ok(true)
        })?;
        Ok(ListResult {
            common_prefixes: common_prefixes.into_iter().collect(),
            objects,
        })
    }

    async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        let store = self.clone();
        let from = from.to_string();
        let to = to.to_string();
        crate::asyncrt::blocking(move || store.copy_sync(&from, &to, false))
            .await
            .map_err(db_error)?
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        let store = self.clone();
        let from = from.to_string();
        let to = to.to_string();
        crate::asyncrt::blocking(move || store.copy_sync(&from, &to, true))
            .await
            .map_err(db_error)?
    }
}

#[async_trait]
impl PaginatedListStore for LocalStore {
    async fn list_paginated(
        &self,
        prefix: Option<&str>,
        options: PaginatedListOptions,
    ) -> object_store::Result<PaginatedListResult> {
        let prefix = prefix.unwrap_or_default();
        let after = options.page_token.as_deref().or(options.offset.as_deref());
        let delimiter = options.delimiter.as_deref();
        let limit = options.max_keys.unwrap_or(usize::MAX);
        let mut entries: Vec<(String, Option<Path>, Option<ObjectMeta>)> = Vec::new();
        // One entry past the limit tells that the page is truncated; the
        // entry before it is complete, so the scan stops there.
        self.scan(prefix, after, |object| {
            let key = object.location.to_string();
            let remainder = &key[prefix.len()..];
            let common = delimiter.and_then(|delimiter| {
                remainder.find(delimiter).map(|index| {
                    stored_location(&format!("{prefix}{}{}", &remainder[..index], delimiter))
                })
            });
            let common = common.transpose()?;
            if let Some(common) = common {
                if let Some((last, Some(previous), _)) = entries.last_mut() {
                    if *previous == common {
                        *last = key;
                        return Ok(true);
                    }
                }
                entries.push((key, Some(common), None));
            } else {
                entries.push((key, None, Some(object)));
            }
            Ok(entries.len() <= limit)
        })?;
        let truncated = entries.len() > limit;
        entries.truncate(limit);
        let page_token = truncated
            .then(|| entries.last().map(|(last, _, _)| last.clone()))
            .flatten();
        let mut result = ListResult {
            common_prefixes: Vec::new(),
            objects: Vec::new(),
        };
        for (_, common, object) in entries {
            if let Some(common) = common {
                result.common_prefixes.push(common);
            }
            if let Some(object) = object {
                result.objects.push(object);
            }
        }
        Ok(PaginatedListResult { result, page_token })
    }
}

#[derive(Debug)]
struct LocalUpload {
    store: LocalStore,
    location: Path,
    attributes: Attributes,
    parts: Arc<Mutex<Vec<Bytes>>>,
}

#[async_trait]
impl MultipartUpload for LocalUpload {
    fn put_part(&mut self, data: PutPayload) -> BoxFuture<'static, object_store::Result<()>> {
        self.parts.lock().unwrap().push(data.into());
        async { Ok(()) }.boxed()
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        let parts = std::mem::take(&mut *self.parts.lock().unwrap());
        let bytes = parts.iter().map(Bytes::len).sum();
        let mut body = Vec::with_capacity(bytes);
        for part in parts {
            body.extend_from_slice(&part);
        }
        self.store
            .put_opts(
                &self.location,
                body.into(),
                PutOptions {
                    attributes: self.attributes.clone(),
                    ..PutOptions::default()
                },
            )
            .await
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.parts.lock().unwrap().clear();
        Ok(())
    }
}

fn object_meta(
    key: &str,
    size: u64,
    etag: i64,
    modified_ms: i64,
) -> object_store::Result<ObjectMeta> {
    let modified = SystemTime::UNIX_EPOCH
        .checked_add(Duration::from_millis(modified_ms.max(0) as u64))
        .ok_or_else(|| message_error("the object timestamp is outside the system clock range"))?;
    Ok(ObjectMeta {
        location: stored_location(key)?,
        last_modified: modified.into(),
        size,
        e_tag: Some(etag.to_string()),
        version: None,
    })
}

fn encode_attributes(attributes: &Attributes) -> object_store::Result<String> {
    let mut stored = Vec::with_capacity(attributes.len());
    for (attribute, value) in attributes {
        let (kind, name) = match attribute {
            Attribute::ContentDisposition => ("content-disposition", None),
            Attribute::ContentEncoding => ("content-encoding", None),
            Attribute::ContentLanguage => ("content-language", None),
            Attribute::ContentType => ("content-type", None),
            Attribute::CacheControl => ("cache-control", None),
            Attribute::StorageClass => ("storage-class", None),
            Attribute::Metadata(name) => ("metadata", Some(name.as_ref().to_string())),
            _ => {
                return Err(message_error(
                    "the development store does not support this attribute",
                ))
            }
        };
        stored.push(StoredAttribute {
            kind: kind.to_string(),
            name,
            value: value.as_ref().to_string(),
        });
    }
    serde_json::to_string(&stored).map_err(db_error)
}

fn decode_attributes(encoded: &str) -> object_store::Result<Attributes> {
    let stored: Vec<StoredAttribute> = serde_json::from_str(encoded).map_err(db_error)?;
    let mut attributes = Attributes::with_capacity(stored.len());
    for stored in stored {
        let attribute = match stored.kind.as_str() {
            "content-disposition" => Attribute::ContentDisposition,
            "content-encoding" => Attribute::ContentEncoding,
            "content-language" => Attribute::ContentLanguage,
            "content-type" => Attribute::ContentType,
            "cache-control" => Attribute::CacheControl,
            "storage-class" => Attribute::StorageClass,
            "metadata" => Attribute::Metadata(stored.name.unwrap_or_default().into()),
            kind => return Err(message_error(format!("unknown stored attribute {kind:?}"))),
        };
        attributes.insert(attribute, AttributeValue::from(stored.value));
    }
    Ok(attributes)
}

/// The key prefix a [`Path`] prefix lists: its own keys sit under
/// `prefix/`, and the empty path lists every key.
fn key_prefix(prefix: &Path) -> String {
    if prefix.as_ref().is_empty() {
        String::new()
    } else {
        format!("{prefix}{}", object_store::path::DELIMITER)
    }
}

/// The [`Path`] a stored key came from. Every key is stored as
/// `location.to_string()`, which is already percent-encoded, so this parses
/// that form back. `Path::from` would encode it a second time, and a listed
/// `přehled.html` would come back as `p%25C5%2599ehled.html`, a key that
/// names no object (denoland/celld#232).
fn stored_location(key: &str) -> object_store::Result<Path> {
    Ok(Path::parse(key)?)
}

fn db_error(error: impl fmt::Display) -> Error {
    message_error(error.to_string())
}

fn message_error(message: impl Into<String>) -> Error {
    Error::Generic {
        store: STORE,
        source: Box::new(std::io::Error::other(message.into())),
    }
}

fn not_found(path: &str) -> Error {
    Error::NotFound {
        path: path.to_string(),
        source: Box::new(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "the object does not exist",
        )),
    }
}

fn already_exists(path: &str) -> Error {
    Error::AlreadyExists {
        path: path.to_string(),
        source: Box::new(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "the object already exists",
        )),
    }
}

fn precondition(path: &str) -> Error {
    Error::Precondition {
        path: path.to_string(),
        source: Box::new(std::io::Error::other("the ETag does not match")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::TryStreamExt as _;

    // Exercise the real SQLite backend in both builds. The simulated build
    // still needs a domain for put_sync's clock, not a Tokio fallback.
    fn run(test: impl std::future::Future<Output = ()> + Send + 'static) {
        #[cfg(celld_internal_tests)]
        {
            let sim = crate::asyncrt::sim::Simulation::new(328);
            let domain = sim.domain("local-store");
            sim.block_on(&domain, test);
        }
        #[cfg(not(celld_internal_tests))]
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(test);
    }

    fn store() -> (LocalStore, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        (
            LocalStore::open(dir.path().join("objects.sqlite3")).unwrap(),
            dir,
        )
    }

    fn put(store: &LocalStore, key: &str, body: Vec<u8>) {
        store
            .put_sync(key.to_string(), body.into(), PutOptions::default())
            .unwrap();
    }

    async fn keys(store: &LocalStore, prefix: &str) -> Vec<String> {
        let prefix = Path::parse(prefix).unwrap();
        store
            .list(Some(&prefix))
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(|meta| meta.unwrap().location.to_string())
            .collect()
    }

    /// Bytes this thread has read through system calls so far.
    #[cfg(target_os = "linux")]
    #[allow(clippy::disallowed_methods)] // the kernel's counter, not node storage
    fn read_bytes() -> u64 {
        let io = std::fs::read_to_string("/proc/thread-self/io").unwrap();
        io.lines()
            .find_map(|line| line.strip_prefix("rchar: "))
            .unwrap()
            .parse()
            .unwrap()
    }

    // denoland/celld#328: the fleet sample, the orphan-alarm scan and every
    // R2 list read the whole store, because a listing read past each row's
    // body. A listing must cost its own keys, not the bytes of other objects.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_listing_does_not_read_object_bodies() {
        run(async {
            let (store, _dir) = store();
            for index in 0..32 {
                put(&store, &format!("assets/f{index}"), vec![7; 1 << 20]);
            }
            put(&store, "leases/node-a", b"lease".to_vec());
            put(&store, "leases/node-b", b"lease".to_vec());

            let before = read_bytes();
            assert_eq!(
                keys(&store, "leases").await,
                ["leases/node-a", "leases/node-b"]
            );
            assert!(keys(&store, "nothing").await.is_empty());
            let page = store
                .list_paginated(
                    Some(""),
                    PaginatedListOptions {
                        max_keys: Some(1),
                        ..PaginatedListOptions::default()
                    },
                )
                .await
                .unwrap();
            let read = read_bytes() - before;
            assert_eq!(page.result.objects[0].location.as_ref(), "assets/f0");
            assert_eq!(page.result.objects[0].size, 1 << 20);
            assert_eq!(page.page_token.as_deref(), Some("assets/f0"));
            // Three listings over a 32 MiB store: the old scan read it all three
            // times. The key pages are a few KiB.
            assert!(read < 1 << 20, "the listings read {read} bytes");
        });
    }

    #[test]
    fn older_writers_and_reopening_preserve_objects_and_listing_metadata() {
        run(async {
            let dir = tempfile::tempdir().unwrap();
            let database = dir.path().join("objects.sqlite3");
            Connection::open(&database)
                .unwrap()
                .execute_batch(
                    "CREATE TABLE objects (
                   key TEXT PRIMARY KEY, body BLOB NOT NULL, etag INTEGER NOT NULL,
                   modified_ms INTEGER NOT NULL, attributes TEXT NOT NULL);
                 CREATE TABLE store_sequence (
                   singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                   next_etag INTEGER NOT NULL);
                 INSERT INTO store_sequence VALUES (1, 8);
                 INSERT INTO objects VALUES ('a/b', X'0102', 6, 1000, '[]');
                 INSERT INTO objects VALUES ('a/bc', X'030405', 7, 2000, '[]');",
                )
                .unwrap();

            let store = LocalStore::open(&database).unwrap();
            assert_eq!(keys(&store, "a").await, ["a/b", "a/bc"]);
            assert!(keys(&store, "a/b").await.is_empty());
            let object = store.read("a/bc").unwrap();
            assert_eq!(
                (object.body, object.size, object.etag, object.modified_ms),
                (vec![3, 4, 5], 3, 7, 2000)
            );
            // An older binary can still read and write the original table.
            // SQLite must maintain the listing index for that writer too.
            let older = Connection::open(&database).unwrap();
            assert_eq!(
                older
                    .query_row("SELECT body FROM objects WHERE key = 'a/b'", [], |row| row
                        .get::<_, Vec<
                        u8,
                    >>(
                        0
                    ))
                    .unwrap(),
                [1, 2]
            );
            older
                .execute_batch(
                    "BEGIN IMMEDIATE;
             UPDATE objects SET body = X'090A0B0C', etag = 8, modified_ms = 3000 WHERE key = 'a/b';
             UPDATE store_sequence SET next_etag = 9 WHERE singleton = 1;
             COMMIT;",
                )
                .unwrap();
            let store = LocalStore::open(&database).unwrap();
            let listed = store
                .list(Some(&Path::from("a")))
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(listed[0].size, 4);
            assert_eq!(listed[0].e_tag.as_deref(), Some("8"));
            assert_eq!(listed[0].last_modified.timestamp_millis(), 3000);
            // The newer writer is visible through the old table as well, with
            // the same sequence, and its changed size updates the index.
            put(&store, "a/b", vec![9]);
            assert_eq!(store.read("a/b").unwrap().etag, 9);
            assert_eq!(
                older
                    .query_row("SELECT body FROM objects WHERE key = 'a/b'", [], |row| row
                        .get::<_, Vec<
                        u8,
                    >>(
                        0
                    ))
                    .unwrap(),
                [9]
            );
            let listed = store
                .list(Some(&Path::from("a")))
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(listed[0].size, 1);
            assert_eq!(listed[0].e_tag.as_deref(), Some("9"));
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn prefixes_and_late_pages_do_not_scan_unrelated_metadata() {
        run(async {
            let (store, _dir) = store();
            // Small bodies expose metadata-wide scans that the large-body
            // regression above cannot distinguish from a prefix seek.
            store
                .connect()
                .unwrap()
                .execute_batch(
                    "WITH RECURSIVE n(i) AS (
                   VALUES(0) UNION ALL SELECT i + 1 FROM n WHERE i < 99999
                 ) INSERT INTO objects
                   SELECT printf('bulk/%06d', i), X'01', i, 1000, '[]' FROM n;",
                )
                .unwrap();
            put(&store, "wanted/a", vec![2]);
            put(&store, "wanted/b", vec![3]);

            let before = read_bytes();
            assert_eq!(keys(&store, "wanted").await, ["wanted/a", "wanted/b"]);
            assert!(keys(&store, "missing").await.is_empty());
            let read = read_bytes() - before;
            assert!(read < 256 * 1024, "narrow prefixes read {read} bytes");

            // Check both page ends: forgetting the page limit would scan
            // the rest of bulk/, and filtering the cursor would scan its past.
            for after in [None, Some("bulk/099997")] {
                let before = read_bytes();
                let page = store
                    .list_paginated(
                        Some("bulk/"),
                        PaginatedListOptions {
                            max_keys: Some(1),
                            page_token: after.map(str::to_owned),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
                let read = read_bytes() - before;
                let expected = if after.is_none() {
                    "bulk/000000"
                } else {
                    "bulk/099998"
                };
                assert_eq!(page.result.objects.len(), 1);
                assert_eq!(page.result.objects[0].location.as_ref(), expected);
                assert_eq!(page.page_token.as_deref(), Some(expected));
                assert!(read < 256 * 1024, "page after {after:?} read {read} bytes");
            }
            let final_page = store
                .list_paginated(
                    Some("bulk/"),
                    PaginatedListOptions {
                        max_keys: Some(1),
                        page_token: Some("bulk/099998".into()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            assert_eq!(
                final_page.result.objects[0].location.as_ref(),
                "bulk/099999"
            );
            assert!(final_page.page_token.is_none());
        });
    }

    #[test]
    fn delimiter_pages_neither_repeat_nor_split_groups() {
        run(async {
            let (store, _dir) = store();
            for key in [
                "p/a/1", "p/a/2", "p/b", "p/c/1", "p/c/2", "p/c/3", "p/d", "outside",
            ] {
                put(&store, key, vec![1]);
            }
            let listed = store
                .list_with_delimiter(Some(&Path::from("p")))
                .await
                .unwrap();
            assert_eq!(
                listed.common_prefixes,
                [Path::from("p/a"), Path::from("p/c")]
            );
            assert_eq!(
                listed
                    .objects
                    .iter()
                    .map(|o| o.location.as_ref())
                    .collect::<Vec<_>>(),
                ["p/b", "p/d"]
            );

            let mut token = None;
            for (common, object, next) in [
                (Some("p/a"), None, Some("p/a/2")),
                (None, Some("p/b"), Some("p/b")),
                (Some("p/c"), None, Some("p/c/3")),
                (None, Some("p/d"), None),
            ] {
                let page = store
                    .list_paginated(
                        Some("p/"),
                        PaginatedListOptions {
                            max_keys: Some(1),
                            delimiter: Some("/".into()),
                            page_token: token,
                            // An offset before the prefix must not move the scan
                            // earlier than the prefix. The token overrides it later.
                            offset: Some("a".into()),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    page.result.common_prefixes,
                    common.map(Path::from).into_iter().collect::<Vec<_>>()
                );
                assert_eq!(
                    page.result
                        .objects
                        .iter()
                        .map(|o| o.location.as_ref())
                        .collect::<Vec<_>>(),
                    object.into_iter().collect::<Vec<_>>()
                );
                assert_eq!(page.page_token.as_deref(), next);
                token = page.page_token;
            }
            let beyond = store
                .list_paginated(
                    Some("p/"),
                    PaginatedListOptions {
                        offset: Some("q".into()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            assert!(beyond.result.objects.is_empty());
            assert!(beyond.page_token.is_none());
        });
    }
}
