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
        let mut connection = store.connect()?;
        connection
            .pragma_update(None, "journal_mode", "WAL")
            .map_err(db_error)?;
        // A listing reads `entries` alone. Bodies live in their own table, so
        // a list never walks the overflow pages of an object's bytes, and its
        // cost follows the keys under its prefix rather than the store's size
        // (denoland/celld#328). A store written before the split kept each
        // body in `objects`, ahead of the columns a listing reads. The
        // supervisor and the node open the store together, so the rows move
        // over under the write lock, in the transaction that creates the
        // tables, and only once.
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        transaction
            .execute_batch(
                "CREATE TABLE IF NOT EXISTS entries (
                   key TEXT PRIMARY KEY,
                   etag INTEGER NOT NULL,
                   modified_ms INTEGER NOT NULL,
                   size INTEGER NOT NULL,
                   attributes TEXT NOT NULL
                 );
                 CREATE TABLE IF NOT EXISTS bodies (
                   key TEXT PRIMARY KEY,
                   body BLOB NOT NULL
                 );
                 CREATE TABLE IF NOT EXISTS store_sequence (
                   singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                   next_etag INTEGER NOT NULL
                 );
                 INSERT OR IGNORE INTO store_sequence(singleton, next_etag) VALUES (1, 1);",
            )
            .map_err(db_error)?;
        let legacy = transaction
            .query_row(
                "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'objects'",
                [],
                |_| Ok(()),
            )
            .optional()
            .map_err(db_error)?
            .is_some();
        if legacy {
            transaction
                .execute_batch(
                    "INSERT INTO entries(key, etag, modified_ms, size, attributes)
                       SELECT key, etag, modified_ms, length(body), attributes FROM objects;
                     INSERT INTO bodies(key, body) SELECT key, body FROM objects;
                     DROP TABLE objects;",
                )
                .map_err(db_error)?;
        }
        transaction.commit().map_err(db_error)?;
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
                "SELECT key, body, etag, modified_ms, attributes, size
                 FROM entries JOIN bodies USING (key) WHERE key = ?1",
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
        mut visit: impl FnMut(StoredObject) -> object_store::Result<bool>,
    ) -> object_store::Result<()> {
        let connection = self.connect()?;
        let mut statement = connection
            .prepare(
                "SELECT key, etag, modified_ms, attributes, size FROM entries
                 WHERE key >= ?1 AND (?2 IS NULL OR key > ?2) ORDER BY key",
            )
            .map_err(db_error)?;
        let mut rows = statement.query(params![prefix, after]).map_err(db_error)?;
        while let Some(row) = rows.next().map_err(db_error)? {
            let object = StoredObject {
                key: row.get(0).map_err(db_error)?,
                body: Vec::new(),
                size: row.get(4).map_err(db_error)?,
                etag: row.get(1).map_err(db_error)?,
                modified_ms: row.get(2).map_err(db_error)?,
                attributes: row.get(3).map_err(db_error)?,
            };
            if !object.key.starts_with(prefix) || !visit(object)? {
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
            .query_row("SELECT etag FROM entries WHERE key = ?1", [&key], |row| {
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
                "INSERT OR REPLACE INTO entries(key, etag, modified_ms, size, attributes)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![key, etag, modified_ms, body.len() as i64, attributes],
            )
            .map_err(db_error)?;
        transaction
            .execute(
                "INSERT OR REPLACE INTO bodies(key, body) VALUES (?1, ?2)",
                params![key, body.as_ref()],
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
        let meta = object_meta(&object)?;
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
            let mut connection = store.connect()?;
            let transaction = connection.transaction().map_err(db_error)?;
            transaction
                .execute("DELETE FROM entries WHERE key = ?1", [&key])
                .map_err(db_error)?;
            transaction
                .execute("DELETE FROM bodies WHERE key = ?1", [&key])
                .map_err(db_error)?;
            transaction.commit().map_err(db_error)
        })
        .await
        .map_err(db_error)?
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let prefix = prefix.cloned().unwrap_or_default();
        let mut objects = Vec::new();
        let result = self.scan(&key_prefix(&prefix), None, |object| {
            let meta = object_meta(&object)?;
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
            let location = stored_location(&object.key)?;
            let Some(mut remainder) = location.prefix_match(&prefix) else {
                return Ok(true);
            };
            let Some(child) = remainder.next() else {
                return Ok(true);
            };
            if remainder.next().is_some() {
                common_prefixes.insert(prefix.child(child));
            } else {
                objects.push(object_meta(&object)?);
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
            let remainder = &object.key[prefix.len()..];
            let common = delimiter.and_then(|delimiter| {
                remainder.find(delimiter).map(|index| {
                    stored_location(&format!("{prefix}{}{}", &remainder[..index], delimiter))
                })
            });
            let common = common.transpose()?;
            if let Some(common) = common {
                if let Some((last, Some(previous), _)) = entries.last_mut() {
                    if *previous == common {
                        *last = object.key;
                        return Ok(true);
                    }
                }
                entries.push((object.key, Some(common), None));
            } else {
                entries.push((object.key.clone(), None, Some(object_meta(&object)?)));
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

fn object_meta(object: &StoredObject) -> object_store::Result<ObjectMeta> {
    let modified = SystemTime::UNIX_EPOCH
        .checked_add(Duration::from_millis(object.modified_ms.max(0) as u64))
        .ok_or_else(|| message_error("the object timestamp is outside the system clock range"))?;
    Ok(ObjectMeta {
        location: stored_location(&object.key)?,
        last_modified: modified.into(),
        size: object.size,
        e_tag: Some(object.etag.to_string()),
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

    fn keys(store: &LocalStore, prefix: &str) -> Vec<String> {
        let prefix = Path::parse(prefix).unwrap();
        store
            .list(Some(&prefix))
            .collect::<Vec<_>>()
            .now_or_never()
            .unwrap()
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
        let (store, _dir) = store();
        for index in 0..32 {
            put(&store, &format!("assets/f{index}"), vec![7; 1 << 20]);
        }
        put(&store, "leases/node-a", b"lease".to_vec());
        put(&store, "leases/node-b", b"lease".to_vec());

        let before = read_bytes();
        assert_eq!(keys(&store, "leases"), ["leases/node-a", "leases/node-b"]);
        assert!(keys(&store, "nothing").is_empty());
        let page = store
            .list_paginated(
                Some(""),
                PaginatedListOptions {
                    max_keys: Some(1),
                    ..PaginatedListOptions::default()
                },
            )
            .now_or_never()
            .unwrap()
            .unwrap();
        let read = read_bytes() - before;
        assert_eq!(page.result.objects[0].location.as_ref(), "assets/f0");
        assert_eq!(page.result.objects[0].size, 1 << 20);
        assert_eq!(page.page_token.as_deref(), Some("assets/f0"));
        // Three listings over a 32 MiB store: the old scan read it all three
        // times. The key pages are a few KiB.
        assert!(read < 1 << 20, "the listings read {read} bytes");
    }

    #[test]
    fn a_store_from_before_the_split_keeps_its_objects() {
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
        // A second open, as the node does after the supervisor, finds nothing
        // left to move.
        let store = LocalStore::open(&database).map(|_| store).unwrap();
        assert_eq!(keys(&store, "a"), ["a/b", "a/bc"]);
        assert!(keys(&store, "a/b").is_empty());
        let object = store.read("a/bc").unwrap();
        assert_eq!(
            (object.body, object.size, object.etag, object.modified_ms),
            (vec![3, 4, 5], 3, 7, 2000)
        );
        // The ETag sequence carries on from the old store.
        put(&store, "a/b", vec![9]);
        assert_eq!(store.read("a/b").unwrap().etag, 8);
    }
}
