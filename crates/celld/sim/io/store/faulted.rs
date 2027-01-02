//! How a node's request reaches the shared bucket: its link, its round
//! trip, and every fault it can meet on the way (`Fate`).

use super::{unreachable_error, Apply, Failed, SimStore, Stamp, StoreFaults, StoreState};
use futures_util::future::BoxFuture;
use std::sync::Arc;
use std::time::Duration;

/// What a faulted request met (`Failed::fate`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fate {
    /// It failed before the store saw it.
    Unavailable,
    /// Its domain was cut off from the store when it arrived.
    Partitioned,
    /// It met a stalled endpoint ([`Hang`]) and ran out of time.
    HangTimeout,
    /// It met a stalled endpoint and a retry answered late.
    HangLate,
    /// It took ten times its drawn latency.
    Slow,
    /// The store applied it and its response was lost.
    LostResponse,
    /// The store applied it and its domain was cut off before the response.
    PartitionedResponse,
    /// The late copy of a lost-response request that the `dup` extra
    /// applied.
    Duplicate,
    /// The `stall` extra's held request.
    Stall,
}

impl Fate {
    /// The coverage name of the fault the fate counts under (`fault` in
    /// `coverage.rs`).
    pub fn coverage_name(self) -> &'static str {
        match self {
            Self::Partitioned | Self::PartitionedResponse => "store-partitioned",
            Self::HangTimeout | Self::HangLate => "store-hang",
            Self::Slow => "store-slow",
            Self::LostResponse => "store-lost-response",
            Self::Duplicate => "store-duplicate",
            Self::Stall => "store-stall",
            Self::Unavailable => "store-unavailable",
        }
    }

    /// Whether the request met a stalled endpoint ([`Hang`]).
    pub fn hung(self) -> bool {
        matches!(self, Self::HangTimeout | Self::HangLate)
    }
}

/// The `stall` extra's one held listing (`SimStore::stall_next`).
#[derive(Debug)]
pub(super) enum Stall {
    /// `domain`'s next listing will be held `ms`.
    Armed { domain: String, ms: u64 },
    /// `domain`'s listing is held until `end_ms`, on the simulation's
    /// wall clock.
    Held { domain: String, end_ms: i64 },
}

/// What an unconditional PUT or DELETE does again when its late copy lands
/// (`StoreFaults::duplicate_late`).
pub(super) type Again = Arc<dyn Fn(&mut StoreState, &Stamp) + Send + Sync>;

/// One request as a node's client sends it.
pub(super) struct Request {
    pub(super) op: &'static str,
    /// The key, or the listed prefix.
    pub(super) path: String,
    pub(super) kind: Kind,
}

/// How production's client (`bucket.rs`) treats a request.
pub(super) enum Kind {
    /// A read, a listing or a copy: retried.
    Retried,
    /// An unconditional PUT or DELETE: retried, and what its late copy
    /// does (`StoreFaults::duplicate_late`).
    Repeatable(Again),
    /// A conditional write: never retried.
    Conditional,
}

impl Request {
    pub(super) fn new(op: &'static str, path: impl Into<String>, kind: Kind) -> Self {
        Self {
            op,
            path: path.into(),
            kind,
        }
    }

    fn retried(&self) -> bool {
        !matches!(self.kind, Kind::Conditional)
    }

    /// Whether it is a conditional write of a node's lease.
    pub(super) fn lease_cas(&self) -> bool {
        self.op == "put" && !self.retried() && self.path.starts_with("nodes/")
    }
}

/// A late copy of a request whose response was lost: what it does, and
/// when and for whom it lands.
pub(super) struct Duplicate {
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

    fn sleep(&self, ms: u64) -> BoxFuture<'static, ()> {
        use moonpool_sim::TimeProvider as _;
        let time = self.time.clone();
        // A sleep fails only once the simulation is gone.
        Box::pin(async move {
            let _ = time.sleep(Duration::from_millis(ms)).await;
        })
    }
}

/// A node's client of the shared bucket: the `ObjectStore` it holds.
#[derive(Clone)]
pub struct StoreClient {
    pub(super) store: SimStore,
    pub(super) link: WorldLink,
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
    pub(super) async fn request<T: Send + 'static>(
        &self,
        request: Request,
        apply: Apply<T>,
    ) -> object_store::Result<T> {
        let (link, store) = (&self.link, &self.store);
        let faults = store.inner.lock().unwrap().faults.clone();
        let trip = link.trip(&faults, request.retried());
        let sent_ms = link.world_wall_ms();
        // Note a faulted request's fate; it draws nothing.
        let failed = |state: &mut StoreState, fate: Fate, applied: bool| {
            state.failed.push(Failed {
                sent_ms,
                at_ms: link.world_wall_ms(),
                domain: link.domain.clone(),
                op: request.op,
                path: request.path.clone(),
                fate,
                applied,
            });
        };
        let timed_out = || unreachable_error(request.op, "the request timed out");
        if let Some(ms) = store.begin_stall(&link.domain, &request, sent_ms) {
            link.sleep(ms).await;
            return Err(timed_out());
        }
        link.sleep(trip.latency_ms / 2).await;
        if let Some(hang) = trip.hang.filter(|hang| !hang.applied) {
            link.sleep(hang.ms).await;
            if !hang.answered {
                failed(&mut store.inner.lock().unwrap(), Fate::HangTimeout, false);
                return Err(timed_out());
            }
        }
        let (applied, first_mutation) = {
            let mut state = store.inner.lock().unwrap();
            let unreachable = if trip.unavailable {
                Some(Fate::Unavailable)
            } else {
                state
                    .partitioned
                    .contains(&link.domain)
                    .then_some(Fate::Partitioned)
            };
            if let Some(fate) = unreachable {
                failed(&mut state, fate, false);
                return Err(unreachable_error(request.op, "the store was unreachable"));
            }
            state.land_duplicates(link.world_wall_ms());
            let first_mutation = state.mutations.len();
            let stamp = Stamp {
                at_ms: link.world_wall_ms(),
                domain: link.domain.clone(),
                op: request.op,
            };
            (apply(&mut state, &stamp), first_mutation)
        };
        link.sleep(trip.latency_ms - trip.latency_ms / 2).await;
        if let Some(hang) = trip.hang.filter(|hang| hang.applied) {
            link.sleep(hang.ms).await;
            failed(&mut store.inner.lock().unwrap(), Fate::HangTimeout, true);
            return Err(timed_out());
        }
        let mut state = store.inner.lock().unwrap();
        let lost = if trip.lost {
            Some(Fate::LostResponse)
        } else {
            (state.partitioned.contains(&link.domain)).then_some(Fate::PartitionedResponse)
        };
        if let Some(fate) = lost {
            failed(&mut state, fate, true);
            if let Kind::Repeatable(again) = &request.kind {
                if state.faults.duplicate_late && applied.is_ok() {
                    // Drawn only here, so a run without the extra keeps its
                    // trace.
                    let delay_ms: i64 = moonpool_sim::sim_random_range_or_default(0..30_000);
                    state.duplicates.push(Duplicate {
                        sent_ms,
                        due_ms: link.world_wall_ms() + delay_ms,
                        domain: link.domain.clone(),
                        op: request.op,
                        path: request.path.clone(),
                        apply: again.clone(),
                    });
                }
            }
            if let Some(rejected) = state.plants.rejects_lost_lease(&request, &applied, "lost") {
                return Err(rejected);
            }
            return Err(unreachable_error(request.op, "the response was lost"));
        }
        if trip.slow || trip.hang.is_some() {
            let fate = if trip.slow {
                Fate::Slow
            } else {
                Fate::HangLate
            };
            failed(&mut state, fate, true);
            if let Some(rejected) = state.plants.rejects_lost_lease(&request, &applied, "late") {
                return Err(rejected);
            }
        }
        for mutation in &mut state.mutations[first_mutation..] {
            mutation.answered = true;
        }
        applied
    }
}

impl SimStore {
    /// Hold `domain`'s request for the `stall` extra, if it is the listing
    /// the stall is armed for: returns how long. Noted as the hold begins,
    /// with the time it ends: a run can end inside the hold, and the
    /// judges' stall excuses must still see it.
    fn begin_stall(&self, domain: &str, request: &Request, sent_ms: i64) -> Option<u64> {
        let mut state = self.inner.lock().unwrap();
        let ms = match &state.stall {
            Some(Stall::Armed { domain: armed, ms }) if armed == domain && request.op == "list" => {
                *ms
            }
            _ => return None,
        };
        let end_ms = sent_ms + ms as i64;
        state.stall = Some(Stall::Held {
            domain: domain.to_string(),
            end_ms,
        });
        state.failed.push(Failed {
            sent_ms,
            at_ms: end_ms,
            domain: domain.to_string(),
            op: request.op,
            path: request.path.clone(),
            fate: Fate::Stall,
            applied: false,
        });
        Some(ms)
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
                fate: Fate::Duplicate,
                applied: true,
            });
        }
    }
}
