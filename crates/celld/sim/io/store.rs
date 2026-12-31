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
use futures_util::future::BoxFuture;
use futures_util::stream::{BoxStream, StreamExt as _};
use object_store::path::Path;
use object_store::{
    Attributes, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, UploadPart,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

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
    /// `unavailable`, `partitioned`, `hang-timeout`, `hang-late`, `slow`,
    /// `lost-response`, `partitioned-response`, `duplicate` for the late
    /// copy of a lost-response request that the `dup` extra applied, or
    /// `stall` for the `stall` extra's held request.
    pub fate: &'static str,
    /// Whether the store applied it.
    pub applied: bool,
}

/// Planted store bugs (`Mutation` in `sim/fleet/options.rs`) that stand in
/// for a shell bug the bucket's history shows the same way.
#[derive(Clone, Copy, Debug, Default)]
pub struct StorePlants {
    /// A lease tombstone (`expires_ms: 0` on `nodes/<n>.json`) answers as
    /// applied and changes nothing, so dead-node GC's delete removes the
    /// record it meant to fence, as a GC that deletes without
    /// tombstoning first does.
    pub gc_skips_tombstone: bool,
    /// A conditional lease write that applied and then lost its response
    /// or answered late answers as a clean rejection, as a classifier that
    /// reads a lost response or a timeout as "did not commit" would.
    pub lost_lease_as_rejected: bool,
    /// An L1 LTX object loses its last page on its way in, as a compaction
    /// that drops its last input's pages writes it.
    pub drop_l1_page: bool,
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
    blind_writes: bool,
    hide_ltx: bool,
    /// With `stale_owner_reads`, the owner record each domain last wrote,
    /// by path.
    stale_owner_reads: Option<BTreeMap<(String, Path), Object>>,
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
    /// The `stall` extra: the domain whose next listing is held this long
    /// before it fails, as a call without its client's timeout would be.
    stall: Option<(String, u64)>,
    /// The held listing's domain and when its hold ends, once it began.
    stalled: Option<(String, i64)>,
}

/// A late copy of a request whose response was lost: what it does, and
/// when and for whom it lands.
struct Duplicate {
    sent_ms: i64,
    due_ms: i64,
    domain: String,
    op: &'static str,
    path: String,
    apply: Again,
}

impl std::fmt::Debug for Duplicate {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "{} {} {} due {}",
            self.domain, self.op, self.path, self.due_ms
        )
    }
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

/// What an unconditional PUT or DELETE does again when its late copy lands
/// (`StoreFaults::duplicate_late`).
type Again = Arc<dyn Fn(&mut StoreState, &Stamp) + Send + Sync>;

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

    /// A planted bug: conditional writes apply whatever the object's tag,
    /// so two nodes can both win one compare-and-swap.
    pub fn set_blind_writes(&self, blind: bool) {
        self.inner.lock().unwrap().blind_writes = blind;
    }

    /// A planted bug: a plain listing of `cells/<cell>/ltx` finds nothing,
    /// so a cell whose owner record is lost looks like one never claimed.
    /// Restores list each epoch's prefix, or this one with a delimiter, and
    /// see everything.
    pub fn set_hide_ltx(&self, hide: bool) {
        self.inner.lock().unwrap().hide_ltx = hide;
    }

    /// A planted bug: a node reads an owner record (`own.json`) as it last
    /// wrote it, as a cache of its own writes that nothing invalidates
    /// would. Its conditional writes still meet the real record, so only
    /// what it reads goes stale.
    pub fn set_stale_owner_reads(&self, stale: bool) {
        self.inner.lock().unwrap().stale_owner_reads = stale.then(BTreeMap::new);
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

    /// Every request that met a fault, in the order they ended.
    pub fn failed(&self) -> Vec<Failed> {
        self.inner.lock().unwrap().failed.clone()
    }

    /// Cut `domain` off from the store, or reconnect it.
    /// Hold `domain`'s next listing for `ms` before it fails (the `stall`
    /// extra): the node-log maintenance phases list. It draws nothing.
    pub fn stall_next(&self, domain: &str, ms: u64) {
        self.inner.lock().unwrap().stall = Some((domain.to_string(), ms));
    }

    /// When `domain`'s held listing ends, on the simulation's wall clock,
    /// once it began.
    pub fn stall_ends(&self, domain: &str) -> Option<i64> {
        let state = self.inner.lock().unwrap();
        (state.stalled.as_ref())
            .filter(|(stalled, _)| stalled == domain)
            .map(|(_, end_ms)| *end_ms)
    }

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

/// One request's round trip and fate.
#[derive(Clone, Copy, Debug)]
struct Trip {
    latency_ms: u64,
    /// The latency is ten times its draw.
    slow: bool,
    /// The request fails before the store sees it.
    unavailable: bool,
    /// The store applies the request and the response is lost.
    lost: bool,
    hang: Option<Hang>,
}

/// A request that met a stalled endpoint, as production's client
/// (`bucket.rs`) sees it: it gives up on an attempt after 15 s and retries
/// within a 30 s budget, except a conditional write, which it never
/// retries. A retry can answer late; a request that runs out of time fails,
/// and the attempt that stalled may have stalled before the store applied
/// it or after.
#[derive(Clone, Copy, Debug)]
struct Hang {
    ms: u64,
    /// The store applied the request before it stalled.
    applied: bool,
    /// A retry answered after the stall.
    answered: bool,
}

impl Hang {
    /// Drawn only when the hang fires, so a run without the hang extra
    /// keeps its trace.
    fn draw(retried: bool) -> Self {
        let coin = || moonpool_sim::sim_random_range_or_default(0..2_u64) == 1;
        let answered = retried && coin();
        let applied = !answered && coin();
        let ms = match (retried, answered) {
            (false, _) => 15_000,
            (true, true) => moonpool_sim::sim_random_range_or_default(15_000..30_000),
            (true, false) => 30_000,
        };
        Self {
            ms,
            applied,
            answered,
        }
    }
}

/// How one node reaches the bucket: who it is, how long each request takes,
/// and whether it fails. The bucket's state is shared by the run; the link
/// is the node's. Requests take world time, whatever the node's
/// own clock reads. Latency comes from the run's one random stream; an
/// unavailable, lost or slow request is a named buggify site, so it fires
/// only on seeds that activate it and stays quiet in the recovery tail.
#[derive(Clone)]
pub struct WorldLink {
    domain: String,
    time: moonpool_sim::SimTimeProvider,
}

impl WorldLink {
    pub fn new(world: moonpool_sim::WeakSimWorld, domain: &str) -> Self {
        Self {
            domain: domain.to_string(),
            time: moonpool_sim::SimTimeProvider::new(world),
        }
    }

    fn domain(&self) -> String {
        self.domain.clone()
    }

    fn world_wall_ms(&self) -> i64 {
        crate::sim::moonpool::clock::world_wall_ms(&self.time)
    }

    fn trip(&self, faults: &StoreFaults, retried: bool) -> Trip {
        let per = |per_mille: u32| f64::from(per_mille) / 1_000.0;
        let mut latency_ms = moonpool_sim::sim_random_range_or_default(faults.latency_ms.clone());
        let slow = moonpool_sim::buggify_named!("celld.store.slow", per(faults.slow_per_mille));
        if slow {
            latency_ms *= 10;
        }
        let unavailable = moonpool_sim::buggify_named!(
            "celld.store.unavailable",
            per(faults.unavailable_per_mille)
        );
        let lost = !unavailable
            && moonpool_sim::buggify_named!(
                "celld.store.lost-response",
                per(faults.lost_response_per_mille)
            );
        // Drawn last, and with no draw at all while the rate is 0, so a run
        // without the hang extra keeps its trace.
        let hang = moonpool_sim::buggify_named!("celld.store.hang", per(faults.hang_per_mille))
            .then(|| Hang::draw(retried));
        Trip {
            latency_ms,
            slow,
            unavailable,
            lost,
            hang,
        }
    }

    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        use moonpool_sim::TimeProvider as _;
        let time = self.time.clone();
        // A sleep fails only once the simulation is gone.
        Box::pin(async move {
            let _ = time.sleep(duration).await;
        })
    }
}

/// A node's client of the shared bucket: the `ObjectStore` it holds.
#[derive(Clone)]
pub struct StoreClient {
    store: SimStore,
    link: WorldLink,
}

impl std::fmt::Debug for StoreClient {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("StoreClient")
    }
}

impl std::fmt::Display for StoreClient {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("SimStore")
    }
}

impl StoreClient {
    /// One request over the node's link: travel, apply, travel back.
    /// `retried` says whether production's client retries it: all but a
    /// conditional write. `again`, for an unconditional PUT or DELETE, is
    /// what a late copy of it does.
    async fn request<T: Send + 'static>(
        &self,
        op: &'static str,
        path: String,
        retried: bool,
        again: Option<Again>,
        apply: Apply<T>,
    ) -> object_store::Result<T> {
        let (link, store) = (&self.link, &self.store);
        let domain = link.domain();
        let faults = store.inner.lock().unwrap().faults.clone();
        let trip = link.trip(&faults, retried);
        let sent_ms = link.world_wall_ms();
        // Note a faulted request's fate; it draws nothing.
        let failed = |state: &mut StoreState, fate: &'static str, applied: bool| {
            state.failed.push(Failed {
                sent_ms,
                at_ms: link.world_wall_ms(),
                domain: domain.clone(),
                op,
                path: path.clone(),
                fate,
                applied,
            });
        };
        let timed_out = || unreachable_error(op, "the request timed out");
        let stall = {
            let mut state = store.inner.lock().unwrap();
            match &state.stall {
                Some((stalled, ms)) if *stalled == domain && op == "list" => {
                    state.stalled = Some((domain.clone(), sent_ms + *ms as i64));
                    state.stall.take()
                }
                _ => None,
            }
        };
        if let Some((_, ms)) = stall {
            // Noted as the hold begins, with the time it ends: a run can end
            // inside the hold, and the judges' stall excuses must still see it.
            store.inner.lock().unwrap().failed.push(Failed {
                sent_ms,
                at_ms: sent_ms + ms as i64,
                domain: domain.clone(),
                op,
                path: path.clone(),
                fate: "stall",
                applied: false,
            });
            link.sleep(Duration::from_millis(ms)).await;
            return Err(timed_out());
        }
        link.sleep(Duration::from_millis(trip.latency_ms / 2)).await;
        if let Some(hang) = trip.hang.filter(|hang| !hang.applied) {
            link.sleep(Duration::from_millis(hang.ms)).await;
            if !hang.answered {
                failed(&mut store.inner.lock().unwrap(), "hang-timeout", false);
                return Err(timed_out());
            }
        }
        let (applied, first_mutation) = {
            let mut state = store.inner.lock().unwrap();
            if trip.unavailable || state.partitioned.contains(&domain) {
                let fate = if trip.unavailable {
                    "unavailable"
                } else {
                    "partitioned"
                };
                failed(&mut state, fate, false);
                return Err(unreachable_error(op, "the store was unreachable"));
            }
            state.land_duplicates(link.world_wall_ms());
            let first_mutation = state.mutations.len();
            let stamp = Stamp {
                at_ms: link.world_wall_ms(),
                domain: domain.clone(),
                op,
            };
            (apply(&mut state, &stamp), first_mutation)
        };
        link.sleep(Duration::from_millis(trip.latency_ms - trip.latency_ms / 2))
            .await;
        if let Some(hang) = trip.hang.filter(|hang| hang.applied) {
            link.sleep(Duration::from_millis(hang.ms)).await;
            failed(&mut store.inner.lock().unwrap(), "hang-timeout", true);
            return Err(timed_out());
        }
        let mut state = store.inner.lock().unwrap();
        if trip.lost || state.partitioned.contains(&domain) {
            let fate = if trip.lost {
                "lost-response"
            } else {
                "partitioned-response"
            };
            failed(&mut state, fate, true);
            if let Some(again) = again.filter(|_| state.faults.duplicate_late && applied.is_ok()) {
                // Drawn only here, so a run without the extra keeps its
                // trace.
                let delay_ms: i64 = moonpool_sim::sim_random_range_or_default(0..30_000);
                state.duplicates.push(Duplicate {
                    sent_ms,
                    due_ms: link.world_wall_ms() + delay_ms,
                    domain: domain.clone(),
                    op,
                    path: path.clone(),
                    apply: again,
                });
            }
            let lease = op == "put" && !retried && path.starts_with("nodes/");
            if lease && state.plants.lost_lease_as_rejected && applied.is_ok() {
                return Err(object_store::Error::Precondition {
                    path: path.clone(),
                    source: "planted: a lost response reads as a rejection".into(),
                });
            }
            return Err(unreachable_error(op, "the response was lost"));
        }
        if trip.slow || trip.hang.is_some() {
            let fate = if trip.slow { "slow" } else { "hang-late" };
            failed(&mut state, fate, true);
            let lease = op == "put" && !retried && path.starts_with("nodes/");
            if lease && state.plants.lost_lease_as_rejected && applied.is_ok() {
                return Err(object_store::Error::Precondition {
                    path: path.clone(),
                    source: "planted: a late response reads as a rejection".into(),
                });
            }
        }
        for mutation in &mut state.mutations[first_mutation..] {
            mutation.answered = true;
        }
        applied
    }
}

impl StoreState {
    /// Land every late copy due by `now_ms`, as its domain's request, in
    /// the order they were lost; each is noted as a `duplicate` request.
    fn land_duplicates(&mut self, now_ms: i64) {
        while let Some(index) = (self.duplicates.iter()).position(|dup| dup.due_ms <= now_ms) {
            let dup = self.duplicates.remove(index);
            let stamp = Stamp {
                at_ms: now_ms,
                domain: dup.domain.clone(),
                op: dup.op,
            };
            (dup.apply)(self, &stamp);
            self.failed.push(Failed {
                sent_ms: dup.sent_ms,
                at_ms: now_ms,
                domain: dup.domain,
                op: dup.op,
                path: dup.path,
                fate: "duplicate",
                applied: true,
            });
        }
    }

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
            _ if self.blind_writes => {}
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
        let data = planted_l1(&self.store, &location, Bytes::from(payload));
        let conditional = !matches!(opts.mode, PutMode::Overwrite);
        let again = (!conditional).then(|| {
            let (location, data, attributes) =
                (location.clone(), data.clone(), opts.attributes.clone());
            Arc::new(move |state: &mut StoreState, stamp: &Stamp| {
                state.put(&location, data.clone(), attributes.clone(), stamp);
            }) as Again
        });
        self.request(
            "put",
            location.to_string(),
            !conditional,
            again,
            Box::new(move |state, stamp| {
                if state.plants.gc_skips_tombstone && is_lease_tombstone(&location, &data) {
                    state.next_etag += 1;
                    return Ok(PutResult {
                        e_tag: Some(state.next_etag.to_string()),
                        version: None,
                    });
                }
                let put = state.put_opts(&location, data, opts, stamp)?;
                if location.filename() == Some("own.json") {
                    let written = state.objects.get(&location).cloned();
                    if let (Some(cache), Some(written)) = (&mut state.stale_owner_reads, written) {
                        cache.insert((stamp.domain.clone(), location.clone()), written);
                    }
                }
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
            "get",
            location.to_string(),
            true,
            None,
            Box::new(move |state, stamp| {
                let cached = (state.stale_owner_reads.as_ref())
                    .and_then(|cache| cache.get(&(stamp.domain.clone(), location.clone())));
                let object = match cached {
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
            "delete",
            path,
            true,
            Some(again),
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
                    "list",
                    prefix.as_ref().map(Path::to_string).unwrap_or_default(),
                    true,
                    None,
                    Box::new(move |state, _| {
                        let hidden = state.hide_ltx
                            && prefix
                                .as_ref()
                                .is_some_and(|prefix| prefix.filename() == Some("ltx"));
                        Ok(if hidden {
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
            "list",
            prefix.as_ref().map(Path::to_string).unwrap_or_default(),
            true,
            None,
            Box::new(move |state, _| Ok(state.list_with_delimiter(prefix.as_ref()))),
        )
        .await
    }

    async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        let (from, to) = (from.clone(), to.clone());
        self.request(
            "copy",
            to.to_string(),
            true,
            None,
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
            "copy",
            to.to_string(),
            true,
            None,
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
        let data = planted_l1(&self.client.store, &location, data.into());
        let again = {
            let (location, data, attributes) = (location.clone(), data.clone(), attributes.clone());
            Arc::new(move |state: &mut StoreState, stamp: &Stamp| {
                state.put(&location, data.clone(), attributes.clone(), stamp);
            }) as Again
        };
        self.client
            .request(
                "put",
                location.to_string(),
                true,
                Some(again),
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

/// Whether `data` at `location` is a lease tombstone: `nodes/<n>.json` with
/// `expires_ms: 0`.
fn is_lease_tombstone(location: &Path, data: &Bytes) -> bool {
    location.as_ref().starts_with("nodes/")
        && serde_json::from_slice::<serde_json::Value>(data)
            .is_ok_and(|record| record["expires_ms"] == 0)
}

/// `data` for `location`, without its last page when `drop_l1_page` is
/// planted and it is an L1 LTX object (`cells/<cell>/ltx/e<epoch>/0001/…`)
/// of more than one page.
fn planted_l1(store: &SimStore, location: &Path, data: Bytes) -> Bytes {
    let key = location.as_ref();
    let l1 = key.starts_with("cells/") && key.contains("/ltx/e") && key.contains("/0001/");
    if !(l1 && store.inner.lock().unwrap().plants.drop_l1_page) {
        return data;
    }
    let dropped = (|| {
        let file = celld_ltx::ltx::decode_file(&data).ok()?;
        let mut pages = celld_ltx::ltx::decode_file_pages(&data).ok()?;
        (pages.len() > 1).then_some(())?;
        pages.pop();
        let trailer = file.trailer.post_apply_checksum;
        celld_ltx::ltx::encode_file(&file.header, &pages, trailer).ok()
    })();
    dropped.map_or(data, Bytes::from)
}

/// How many keys one page of a paginated listing holds at most, whatever
/// the caller asks for: small, so a listing of a few dozen keys pages, and
/// the caller's cursor and its wrap after the last page run. Fixed, so a
/// listing draws nothing beyond its request's own trip.
pub const LIST_PAGE_KEYS: usize = 3;

/// The opaque token that resumes a listing after `key`.
fn page_token(key: &str) -> String {
    let hex: String = key.bytes().map(|byte| format!("{byte:02x}")).collect();
    format!("sim-page-{hex}")
}

/// The key a token from [`page_token`] resumes after.
fn page_token_key(token: &str) -> Option<String> {
    let hex = token.strip_prefix("sim-page-")?;
    let bytes = (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(hex.get(at..at + 2)?, 16).ok())
        .collect::<Option<Vec<u8>>>()?;
    String::from_utf8(bytes).ok()
}

impl StoreState {
    /// One page of the keys under the raw string `prefix`, as a provider's
    /// paginated LIST serves it: in key order, after `offset` and after
    /// the key the token names, at most `max_keys` and [`LIST_PAGE_KEYS`],
    /// with a token when keys remain.
    fn list_page(
        &self,
        prefix: &str,
        options: &object_store::list::PaginatedListOptions,
    ) -> object_store::Result<object_store::list::PaginatedListResult> {
        let after = match options.page_token.as_deref() {
            Some(token) => {
                Some(
                    page_token_key(token).ok_or_else(|| object_store::Error::Generic {
                        store: "SimStore",
                        source: format!("no such page token {token}").into(),
                    })?,
                )
            }
            None => None,
        };
        let limit = (options.max_keys.unwrap_or(LIST_PAGE_KEYS)).clamp(1, LIST_PAGE_KEYS);
        let mut listed = (self.objects.iter())
            .filter(|(key, _)| key.as_ref().starts_with(prefix))
            .filter(|(key, _)| options.offset.as_deref().is_none_or(|o| key.as_ref() > o))
            .filter(|(key, _)| after.as_deref().is_none_or(|a| key.as_ref() > a));
        let objects: Vec<ObjectMeta> = (listed.by_ref().take(limit))
            .map(|(key, object)| object.meta(key))
            .collect();
        let more = listed.next().is_some();
        let page_token =
            (more.then(|| objects.last()).flatten()).map(|last| page_token(last.location.as_ref()));
        Ok(object_store::list::PaginatedListResult {
            result: ListResult {
                objects,
                common_prefixes: Vec::new(),
            },
            page_token,
        })
    }
}

#[async_trait]
impl object_store::list::PaginatedListStore for StoreClient {
    async fn list_paginated(
        &self,
        prefix: Option<&str>,
        options: object_store::list::PaginatedListOptions,
    ) -> object_store::Result<object_store::list::PaginatedListResult> {
        if options.delimiter.is_some() {
            return Err(object_store::Error::NotImplemented);
        }
        let prefix = prefix.unwrap_or_default().to_string();
        self.request(
            "list",
            prefix.clone(),
            true,
            None,
            Box::new(move |state, _| state.list_page(&prefix, &options)),
        )
        .await
    }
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
