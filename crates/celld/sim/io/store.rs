// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! The simulated object store, `crate::sim::io::store`.
//!
//! `SimStore` is the bucket every node of a simulated fleet shares: an
//! in-memory object store with compare-and-swap writes, stamped by the
//! simulation's clock, whose requests take seeded time and can fail. A
//! request that fails before the store applies it changed nothing; one whose
//! response is lost changed the store, and the caller cannot tell the two
//! apart, as with a real bucket. A partitioned domain reaches nothing.

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream::{BoxStream, StreamExt as _};
use object_store::path::Path;
use object_store::{
    Attributes, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, UploadPart,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

mod faulted;
mod paged;
mod plants;

use faulted::{Again, Duplicate, Kind, Request, Stall};
pub use faulted::{Fate, StoreClient, WorldLink};
pub use paged::LIST_PAGE_KEYS;
pub use plants::StorePlants;

/// How the store's requests behave. Each request draws its latency and its
/// fate from the calling domain's `sim-store` stream.
#[derive(Clone, Debug)]
pub struct StoreFaults {
    /// The round trip of one request, drawn uniformly from this range and
    /// spent half before the store applies it and half after.
    pub latency_ms: std::ops::Range<u64>,
    /// Requests per thousand that fail before the store sees them.
    pub unavailable_per_mille: u32,
    /// Requests per thousand that the store applies and whose response is
    /// then lost.
    pub lost_response_per_mille: u32,
    /// Requests per thousand that take ten times their drawn latency, as a
    /// store's tail does.
    pub slow_per_mille: u32,
    /// Requests per thousand that meet a stalled endpoint ([`Hang`]).
    pub hang_per_mille: u32,
    /// The `dup` extra: an unconditional PUT or DELETE whose response is
    /// lost applies again 0 to 30 s later, as a request a client's retry
    /// overtook lands late (`object_store`'s retries, `bucket.rs`). It
    /// draws its delay only when it fires.
    pub duplicate_late: bool,
}

impl Default for StoreFaults {
    fn default() -> Self {
        Self {
            latency_ms: 5..30,
            unavailable_per_mille: 0,
            lost_response_per_mille: 0,
            slow_per_mille: 0,
            hang_per_mille: 0,
            duplicate_late: false,
        }
    }
}

/// One change the store applied, in the order it applied them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mutation {
    pub at_ms: i64,
    pub domain: String,
    pub op: &'static str,
    pub path: String,
    /// The new object's tag, or `None` for a delete.
    pub e_tag: Option<String>,
    /// Whether the caller heard back.
    pub answered: bool,
}

/// One request that met a fault: it failed, it applied with its response
/// lost, or it answered late. Kept beside the mutations, out of the trace,
/// so a check can excuse what a fault explains.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failed {
    /// When the caller sent it and when it heard back or gave up, on the
    /// simulation's wall clock.
    pub sent_ms: i64,
    pub at_ms: i64,
    pub domain: String,
    pub op: &'static str,
    /// The key, or the listed prefix.
    pub path: String,
    pub fate: Fate,
    /// Whether the store applied it.
    pub applied: bool,
}

impl Failed {
    /// Whether the request was in flight at some point in `[from_ms, to_ms]`.
    pub fn overlaps(&self, from_ms: i64, to_ms: i64) -> bool {
        self.sent_ms <= to_ms && self.at_ms >= from_ms
    }
}

/// The shared simulated bucket.
#[derive(Clone, Debug, Default)]
pub struct SimStore {
    inner: Arc<Mutex<StoreState>>,
}

#[derive(Debug, Default)]
struct StoreState {
    next_etag: u64,
    objects: BTreeMap<Path, Object>,
    faults: StoreFaults,
    partitioned: BTreeSet<String>,
    /// With `StorePlants::stale_owner_reads`, the owner record each domain
    /// last wrote, by path.
    owner_writes: BTreeMap<(String, Path), Object>,
    mutations: Vec<Mutation>,
    /// The bytes each mutation left at its path, beside `mutations`; `None`
    /// for a delete. Kept apart from `Mutation` because the bytes of a
    /// database object carry SQLite's process-wide WAL salts, so they
    /// repeat only in a process of their own, and a `Mutation` must replay.
    bodies: Vec<Option<Bytes>>,
    /// How many body bytes each domain read from each path. Kept apart from
    /// `mutations`: a read changes nothing, so it is cost, not history, and
    /// stays out of the trace.
    read_bytes: BTreeMap<(String, String), u64>,
    /// Every request that met a fault, in the order they ended; out of the
    /// trace, like `read_bytes`.
    failed: Vec<Failed>,
    plants: StorePlants,
    /// The `dup` extra's late copies, waiting to land
    /// (`StoreFaults::duplicate_late`).
    duplicates: Vec<Duplicate>,
    /// The `stall` extra's listing, held before it fails as a call
    /// without its client's timeout would be.
    stall: Option<Stall>,
}

#[derive(Clone, Debug)]
struct Object {
    data: Bytes,
    e_tag: u64,
    last_modified_ms: i64,
    attributes: Attributes,
}

impl Object {
    fn meta(&self, location: &Path) -> ObjectMeta {
        ObjectMeta {
            location: location.clone(),
            last_modified: chrono::DateTime::from_timestamp_millis(self.last_modified_ms)
                .expect("a simulated time is a valid timestamp"),
            size: self.data.len() as u64,
            e_tag: Some(self.e_tag.to_string()),
            version: None,
        }
    }
}

/// Who changes the store, and when: the request being applied.
struct Stamp {
    at_ms: i64,
    domain: String,
    op: &'static str,
}

/// The domain recorded for a change made outside every node.
pub const OUTSIDE: &str = "operator";

fn outside(op: &'static str, at_ms: i64) -> Stamp {
    Stamp {
        at_ms,
        domain: OUTSIDE.to_string(),
        op,
    }
}

/// What a request does once it reaches the store.
type Apply<T> = Box<dyn FnOnce(&mut StoreState, &Stamp) -> object_store::Result<T> + Send>;

fn unreachable_error(op: &str, why: &str) -> object_store::Error {
    object_store::Error::Generic {
        store: "SimStore",
        source: format!("{op}: {why}").into(),
    }
}

impl SimStore {
    pub fn new(faults: StoreFaults) -> Self {
        let store = Self::default();
        store.set_faults(faults);
        store
    }

    pub fn set_faults(&self, faults: StoreFaults) {
        self.inner.lock().unwrap().faults = faults;
    }

    /// Delete `key` as someone outside every node does: an operator, or a
    /// lifecycle rule. It applies at once, at `at_ms` on the simulation's
    /// wall clock, and is recorded under the domain [`OUTSIDE`]. Returns
    /// whether the object existed.
    pub fn outside_delete(&self, key: &str, at_ms: i64) -> bool {
        let mut state = self.inner.lock().unwrap();
        let location = Path::from(key);
        let existed = state.objects.remove(&location).is_some();
        if existed {
            state.record(&outside("delete", at_ms), &location, None);
            state.mutations.last_mut().unwrap().answered = true;
        }
        existed
    }

    /// Write `key` as someone outside every node does; see
    /// [`Self::outside_delete`].
    pub fn outside_put(&self, key: &str, data: Bytes, at_ms: i64) {
        let mut state = self.inner.lock().unwrap();
        let stamp = outside("put", at_ms);
        state.put(&Path::from(key), data, Attributes::default(), &stamp);
        state.mutations.last_mut().unwrap().answered = true;
    }

    /// Plant the store bugs `plants` names.
    pub fn set_plants(&self, plants: StorePlants) {
        self.inner.lock().unwrap().plants = plants;
    }

    fn plants(&self) -> StorePlants {
        self.inner.lock().unwrap().plants
    }

    /// Every request that met a fault, in the order they ended.
    pub fn failed(&self) -> Vec<Failed> {
        self.inner.lock().unwrap().failed.clone()
    }

    /// Hold `domain`'s next listing for `ms` before it fails (the `stall`
    /// extra): the node-log maintenance phases list. It draws nothing.
    pub fn stall_next(&self, domain: &str, ms: u64) {
        self.inner.lock().unwrap().stall = Some(Stall::Armed {
            domain: domain.to_string(),
            ms,
        });
    }

    /// When `domain`'s held listing ends, on the simulation's wall clock,
    /// once it began.
    pub fn stall_ends(&self, domain: &str) -> Option<i64> {
        match &self.inner.lock().unwrap().stall {
            Some(Stall::Held {
                domain: held,
                end_ms,
            }) if held == domain => Some(*end_ms),
            _ => None,
        }
    }

    /// Cut `domain` off from the store, or reconnect it.
    pub fn set_partitioned(&self, domain: &str, partitioned: bool) {
        let mut state = self.inner.lock().unwrap();
        if partitioned {
            state.partitioned.insert(domain.to_string());
        } else {
            state.partitioned.remove(domain);
        }
    }

    /// Every change the store applied, oldest first.
    pub fn mutations(&self) -> Vec<Mutation> {
        self.inner.lock().unwrap().mutations.clone()
    }

    /// Every change the store applied, oldest first, each with the bytes it
    /// left at its path (`None` for a delete).
    pub fn mutations_with_bodies(&self) -> Vec<(Mutation, Option<Bytes>)> {
        let state = self.inner.lock().unwrap();
        state
            .mutations
            .iter()
            .cloned()
            .zip(state.bodies.iter().cloned())
            .collect()
    }

    /// How many body bytes each domain read from each path, by (domain,
    /// path).
    pub fn read_bytes(&self) -> BTreeMap<(String, String), u64> {
        self.inner.lock().unwrap().read_bytes.clone()
    }

    /// The object at `key`, read directly, outside any request.
    pub fn object(&self, key: &str) -> Option<Bytes> {
        let state = self.inner.lock().unwrap();
        state
            .objects
            .get(&Path::from(key))
            .map(|object| object.data.clone())
    }

    /// Every key under `prefix`, read directly, outside any request.
    pub fn keys(&self, prefix: &str) -> Vec<String> {
        let state = self.inner.lock().unwrap();
        state
            .objects
            .keys()
            .map(|path| path.to_string())
            .filter(|key| key.starts_with(prefix))
            .collect()
    }

    /// A node's client of this bucket: its requests travel over `link`.
    pub fn client(&self, link: WorldLink) -> StoreClient {
        StoreClient {
            store: self.clone(),
            link,
        }
    }
}

impl StoreState {
    fn get(&self, location: &Path) -> object_store::Result<&Object> {
        self.objects
            .get(location)
            .ok_or_else(|| object_store::Error::NotFound {
                path: location.to_string(),
                source: "no such object".into(),
            })
    }

    fn record(&mut self, stamp: &Stamp, location: &Path, e_tag: Option<u64>) {
        self.mutations.push(Mutation {
            at_ms: stamp.at_ms,
            domain: stamp.domain.clone(),
            op: stamp.op,
            path: location.to_string(),
            e_tag: e_tag.map(|e_tag| e_tag.to_string()),
            answered: false,
        });
        let body = self.objects.get(location).map(|object| object.data.clone());
        self.bodies.push(e_tag.and(body));
    }

    fn put(&mut self, location: &Path, data: Bytes, attributes: Attributes, stamp: &Stamp) -> u64 {
        self.next_etag += 1;
        let e_tag = self.next_etag;
        self.objects.insert(
            location.clone(),
            Object {
                data,
                e_tag,
                last_modified_ms: stamp.at_ms,
                attributes,
            },
        );
        self.record(stamp, location, Some(e_tag));
        e_tag
    }

    fn put_opts(
        &mut self,
        location: &Path,
        data: Bytes,
        opts: PutOptions,
        stamp: &Stamp,
    ) -> object_store::Result<PutResult> {
        match (&opts.mode, self.objects.get(location)) {
            _ if self.plants.blind_writes => {}
            (PutMode::Overwrite, _) => {}
            (PutMode::Create, Some(_)) => {
                return Err(object_store::Error::AlreadyExists {
                    path: location.to_string(),
                    source: "the object exists".into(),
                })
            }
            (PutMode::Create, None) => {}
            (PutMode::Update(version), existing) => {
                let current = existing.map(|object| object.e_tag.to_string());
                if version.e_tag.is_none() || current != version.e_tag {
                    return Err(object_store::Error::Precondition {
                        path: location.to_string(),
                        source: format!("{current:?} does not match {:?}", version.e_tag).into(),
                    });
                }
            }
        }
        let e_tag = self.put(location, data, opts.attributes, stamp);
        Ok(PutResult {
            e_tag: Some(e_tag.to_string()),
            version: None,
        })
    }

    fn list(&self, prefix: Option<&Path>) -> Vec<ObjectMeta> {
        let root = Path::default();
        let prefix = prefix.unwrap_or(&root);
        self.objects
            .iter()
            .filter(|(key, _)| {
                key.prefix_match(prefix)
                    .is_some_and(|mut rest| rest.next().is_some())
            })
            .map(|(key, object)| object.meta(key))
            .collect()
    }

    fn list_with_delimiter(&self, prefix: Option<&Path>) -> ListResult {
        let root = Path::default();
        let prefix = prefix.unwrap_or(&root);
        let mut common_prefixes = BTreeSet::new();
        let mut objects = Vec::new();
        for (key, object) in &self.objects {
            let Some(mut rest) = key.prefix_match(prefix) else {
                continue;
            };
            let Some(first) = rest.next() else {
                continue;
            };
            if rest.next().is_some() {
                common_prefixes.insert(prefix.child(first));
            } else {
                objects.push(object.meta(key));
            }
        }
        ListResult {
            objects,
            common_prefixes: common_prefixes.into_iter().collect(),
        }
    }
}

#[async_trait]
impl ObjectStore for StoreClient {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let location = location.clone();
        let data = self
            .store
            .plants()
            .l1_object(&location, Bytes::from(payload));
        let kind = match opts.mode {
            PutMode::Overwrite => Kind::Repeatable(again_put(&location, &data, &opts.attributes)),
            _ => Kind::Conditional,
        };
        self.request(
            Request::new("put", location.to_string(), kind),
            Box::new(move |state, stamp| {
                if let Some(skipped) = state.skipped_tombstone(&location, &data) {
                    return Ok(skipped);
                }
                let put = state.put_opts(&location, data, opts, stamp)?;
                state.remember_own_write(&stamp.domain, &location);
                Ok(put)
            }),
        )
        .await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Ok(Box::new(SimUpload {
            client: self.clone(),
            location: location.clone(),
            attributes: opts.attributes,
            parts: Vec::new(),
        }))
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let location = location.clone();
        self.request(
            Request::new("get", location.to_string(), Kind::Retried),
            Box::new(move |state, stamp| {
                let object = match state.stale_owner_read(&stamp.domain, &location) {
                    Some(object) => object,
                    None => state.get(&location)?,
                };
                let meta = object.meta(&location);
                options.check_preconditions(&meta)?;
                let range = match &options.range {
                    Some(range) => range.as_range(object.data.len() as u64).map_err(|error| {
                        object_store::Error::Generic {
                            store: "SimStore",
                            source: error.to_string().into(),
                        }
                    })?,
                    None => 0..object.data.len() as u64,
                };
                let data = if options.head {
                    Bytes::new()
                } else {
                    object.data.slice(range.start as usize..range.end as usize)
                };
                let attributes = object.attributes.clone();
                *(state.read_bytes)
                    .entry((stamp.domain.clone(), location.to_string()))
                    .or_default() += data.len() as u64;
                Ok(GetResult {
                    payload: GetResultPayload::Stream(
                        futures_util::stream::once(std::future::ready(Ok(data))).boxed(),
                    ),
                    attributes,
                    meta,
                    range,
                })
            }),
        )
        .await
    }

    async fn delete(&self, location: &Path) -> object_store::Result<()> {
        let path = location.to_string();
        let location = location.clone();
        let delete = Arc::new(move |state: &mut StoreState, stamp: &Stamp| {
            if state.objects.remove(&location).is_some() {
                state.record(stamp, &location, None);
            }
        });
        let again = delete.clone() as Again;
        self.request(
            Request::new("delete", path, Kind::Repeatable(again)),
            Box::new(move |state, stamp| {
                delete(state, stamp);
                Ok(())
            }),
        )
        .await
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let client = self.clone();
        let prefix = prefix.cloned();
        futures_util::stream::once(async move {
            client
                .request(
                    Request::new("list", listed_path(prefix.as_ref()), Kind::Retried),
                    Box::new(move |state, _| {
                        Ok(if state.plants.hides(prefix.as_ref()) {
                            Vec::new()
                        } else {
                            state.list(prefix.as_ref())
                        })
                    }),
                )
                .await
        })
        .flat_map(|listed| match listed {
            Ok(objects) => futures_util::stream::iter(objects.into_iter().map(Ok)).boxed(),
            Err(error) => futures_util::stream::once(std::future::ready(Err(error))).boxed(),
        })
        .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let prefix = prefix.cloned();
        self.request(
            Request::new("list", listed_path(prefix.as_ref()), Kind::Retried),
            Box::new(move |state, _| Ok(state.list_with_delimiter(prefix.as_ref()))),
        )
        .await
    }

    async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        let (from, to) = (from.clone(), to.clone());
        self.request(
            Request::new("copy", to.to_string(), Kind::Retried),
            Box::new(move |state, stamp| {
                let object = state.get(&from)?.clone();
                state.put(&to, object.data, object.attributes, stamp);
                Ok(())
            }),
        )
        .await
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        let (from, to) = (from.clone(), to.clone());
        self.request(
            Request::new("copy", to.to_string(), Kind::Retried),
            Box::new(move |state, stamp| {
                let object = state.get(&from)?.clone();
                if state.objects.contains_key(&to) {
                    return Err(object_store::Error::AlreadyExists {
                        path: to.to_string(),
                        source: "the object exists".into(),
                    });
                }
                state.put(&to, object.data, object.attributes, stamp);
                Ok(())
            }),
        )
        .await
    }
}

/// A multipart upload: parts stay with the client until `complete` puts
/// them as one object in one request.
#[derive(Debug)]
struct SimUpload {
    client: StoreClient,
    location: Path,
    attributes: Attributes,
    parts: Vec<PutPayload>,
}

#[async_trait]
impl MultipartUpload for SimUpload {
    fn put_part(&mut self, payload: PutPayload) -> UploadPart {
        self.parts.push(payload);
        Box::pin(std::future::ready(Ok(())))
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        let mut data = Vec::new();
        for part in self.parts.drain(..) {
            for chunk in part.iter() {
                data.extend_from_slice(chunk);
            }
        }
        let location = self.location.clone();
        let attributes = std::mem::take(&mut self.attributes);
        let data = (self.client.store.plants()).l1_object(&location, data.into());
        let again = again_put(&location, &data, &attributes);
        self.client
            .request(
                Request::new("put", location.to_string(), Kind::Repeatable(again)),
                Box::new(move |state, stamp| {
                    let e_tag = state.put(&location, data, attributes, stamp);
                    Ok(PutResult {
                        e_tag: Some(e_tag.to_string()),
                        version: None,
                    })
                }),
            )
            .await
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        Ok(())
    }
}

/// What a late copy of an unconditional put of `data` at `location` does.
fn again_put(location: &Path, data: &Bytes, attributes: &Attributes) -> Again {
    let (location, data, attributes) = (location.clone(), data.clone(), attributes.clone());
    Arc::new(move |state: &mut StoreState, stamp: &Stamp| {
        state.put(&location, data.clone(), attributes.clone(), stamp);
    })
}

/// The path a listing of `prefix` is noted under.
fn listed_path(prefix: Option<&Path>) -> String {
    prefix.map(Path::to_string).unwrap_or_default()
}

/// A bucket over `client` with every key under `prefix`, the way a node
/// configures one from `CELLD_BUCKET`.
pub fn bucket(client: &StoreClient, prefix: &str) -> crate::bucket::Bucket {
    let store: Arc<dyn ObjectStore> = Arc::new(client.clone());
    crate::bucket::Bucket::with_stores(
        store.clone(),
        Arc::new(client.clone()),
        store,
        crate::bucket::StorageBackend::S3,
        "sim".to_string(),
        prefix.to_string(),
    )
}

#[cfg(test)]
mod tests;
