//! Which L0 objects of an owner's own epoch L0 GC may delete
//! (denoland/celld#303).
//!
//! Compaction only adds: it merges L0 objects into L1 objects of the same
//! epoch and leaves the sources. Without a delete, an epoch kept one L0
//! object per upload for as long as it lasted. An L0 object may go once L1
//! objects span its whole range, so every level stays contiguous and a
//! restore plan is unchanged. The L1 objects must be `grace_ms` old: a
//! reader that listed the epoch before they landed planned the L0 objects
//! and may still be downloading them.
//!
//! The decision is pure; the owner lists the epoch and supplies the ages.
//! The owner must read `own.json` after the listing and before the delete,
//! the order epoch GC (`epoch_gc`) uses, so a successor that continues the
//! epoch lists every L1 object the delete relied on.

/// One listed L1 object: its txid range, and how long ago it landed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListedL1 {
    pub min: u64,
    pub max: u64,
    pub age_ms: u64,
}

/// What one L0 GC pass does for one epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plan {
    /// Indices into the listed L0 objects to delete, lowest range first.
    pub delete: Vec<usize>,
    /// The txid through which the epoch is decided: every covered L0
    /// object at or below it is in `delete` but the marker and the newest,
    /// which stay. A later pass has work only once compaction folds past
    /// it. A pass that deletes nothing and waits for nothing decides the
    /// epoch through what compaction had folded.
    pub through: u64,
    /// When an L1 object above `through` is still inside its grace, how
    /// long until the first of them settles; a pass before then deletes
    /// nothing more.
    pub settles_in_ms: Option<u64>,
}

/// Joins txid ranges into the spans they cover together. Adjacent ranges
/// join too: a merged L0 tail can cross the boundary between two L1
/// objects.
pub fn spans(mut ranges: Vec<(u64, u64)>) -> Vec<(u64, u64)> {
    ranges.sort_unstable();
    let mut spans: Vec<(u64, u64)> = Vec::new();
    for (min, max) in ranges {
        match spans.last_mut() {
            Some(span) if min <= span.1.saturating_add(1) => span.1 = span.1.max(max),
            _ => spans.push((min, max)),
        }
    }
    spans
}

/// Whether one of `spans` holds the whole of `min..=max`.
pub fn covers(spans: &[(u64, u64)], (min, max): (u64, u64)) -> bool {
    spans.iter().any(|(lo, hi)| *lo <= min && max <= *hi)
}

/// Whether the L0 range `(min, max)` is the marker of an epoch whose first
/// txid is `base`: above 1, the epoch continues a paged chain, and its
/// single-txid L0 object at `base` names the epoch it continues.
pub fn is_marker(base: u64, (min, max): (u64, u64)) -> bool {
    base > 1 && min == base && max == base
}

/// The index of the newest of `l0`, the range with the highest `max`.
pub fn newest(l0: &[(u64, u64)]) -> Option<usize> {
    (0..l0.len()).max_by_key(|&index| (l0[index].1, l0[index].0))
}

/// Plans one epoch's L0 GC. `l0` holds the listed L0 ranges, `l1` the
/// listed L1 objects, `base` the epoch's first txid, and `folded` the txid
/// compaction had folded through before the listing.
///
/// Two L0 objects always stay. The marker ([`is_marker`]) stays, since
/// `EpochChain` reads the epoch a paged epoch continues from it. The
/// newest ([`newest`]) stays, as Litestream's L0 retention keeps its
/// newest: a replica that forgets its position re-derives it from the L0
/// listing alone (`Replica::calc_pos`), and without it would restart its
/// uploads from the bottom of the epoch.
///
/// Every other covered object goes in one pass: the delete is batched by
/// the client, and the listing already costs one request per thousand
/// objects, so a cap on the delete would bound nothing the listing does not
/// and only make a backlog relist the whole epoch once per thousand.
pub fn plan(l0: &[(u64, u64)], l1: &[ListedL1], base: u64, grace_ms: u64, folded: u64) -> Plan {
    let (settled, pending): (Vec<&ListedL1>, Vec<&ListedL1>) =
        l1.iter().partition(|f| f.age_ms >= grace_ms);
    let spans = spans(settled.iter().map(|f| (f.min, f.max)).collect());
    let newest = newest(l0);
    let mut delete: Vec<usize> = (0..l0.len())
        .filter(|&index| Some(index) != newest)
        .filter(|&index| !is_marker(base, l0[index]) && covers(&spans, l0[index]))
        .collect();
    delete.sort_unstable_by_key(|&index| l0[index]);
    // The watermark stops below an L1 object still in its grace, so the
    // pass after it settles comes back for the L0 objects it covers.
    let below_pending = (pending.iter().map(|f| f.min.saturating_sub(1)).min()).unwrap_or(u64::MAX);
    let mut through = (spans.iter().map(|span| span.1).max())
        .unwrap_or(0)
        .min(below_pending);
    let settles_in_ms = pending.iter().map(|f| grace_ms - f.age_ms).min();
    // Nothing to delete and nothing to wait for: the listing lags the fold,
    // or the fold covered only what stays. Either way the epoch is decided
    // through the fold, so it is not listed again until compaction moves.
    if delete.is_empty() && settles_in_ms.is_none() {
        through = through.max(folded);
    }
    Plan {
        delete,
        through,
        settles_in_ms,
    }
}

/// The waits the L0 GC schedule uses, in milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Waits {
    /// The maintenance tick, the shortest wait between two passes.
    pub tick_ms: u64,
    /// The wait after a pass that found the cell no longer owned here.
    pub retry_ms: u64,
    /// The wait before a decided epoch is listed again though compaction
    /// has not folded past it: an upload that raced the last pass can
    /// still land an L0 object that an L1 covers.
    pub settled_ms: u64,
}

/// The most times L0 GC doubles its wait after consecutive failed passes:
/// from the next tick to 16 ticks.
pub const BACKOFF_DOUBLINGS: u32 = 4;

/// How one pass over an epoch ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Pass {
    /// It carried out this plan.
    Planned(Plan),
    /// The cell is not resident here with running compaction, or the
    /// ownership record no longer names this node.
    NotOwned,
    Failed,
}

/// What L0 GC's last pass left for an epoch.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Mark {
    /// The txid through which the epoch is decided ([`Plan::through`]).
    pub through: u64,
    /// The passes that failed in a row since one last succeeded.
    pub failures: u32,
}

impl Mark {
    /// How long after its last pass an epoch compaction has folded through
    /// `folded` is due: at once once compaction folds past what the pass
    /// decided, else after [`Waits::settled_ms`].
    pub fn due_after(&self, folded: u64, waits: Waits) -> u64 {
        if folded > self.through {
            0
        } else {
            waits.settled_ms
        }
    }

    /// What `pass` leaves: the wait before the epoch is judged again, and
    /// the mark. A plan waits for its first pending L1 object to settle. A
    /// failed pass keeps the watermark; the next tick retries a first
    /// failure, and each failure in a row after it doubles the time between
    /// passes, up to [`BACKOFF_DOUBLINGS`] times.
    pub fn after(self, pass: &Pass, waits: Waits) -> (u64, Mark) {
        match pass {
            Pass::Planned(plan) => (
                plan.settles_in_ms.unwrap_or(0),
                Mark {
                    through: plan.through,
                    failures: 0,
                },
            ),
            Pass::NotOwned => (waits.retry_ms, self),
            Pass::Failed => {
                let failures = self.failures.saturating_add(1);
                let doublings = (failures - 1).min(BACKOFF_DOUBLINGS);
                let wait = (waits.tick_ms << doublings) - waits.tick_ms;
                (wait, Mark { failures, ..self })
            }
        }
    }
}
