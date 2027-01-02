//! The simulated bucket.
//!
//! It provides what `docs/guarantees.md` requires of a real bucket and
//! nothing more: conditional writes on ETags and read-after-write
//! consistency. Each operation applies atomically at one simulated instant.
//! Latency and loss around that instant belong to the world, not here.
//!
//! It holds:
//!
//! - node leases, `nodes/<node>.json`, which carry each node's log state;
//! - ownership records, `cells/<cell>/own.json`;
//! - replica prefixes, `cells/<cell>/ltx/e<epoch>/`, and the marker a paged
//!   epoch continues the chain below it from;
//! - node bundles, `log/<session>/bundle/<seq>`;
//! - wake entries, `wake/<minute>/<cell>/<id>`: one per alarm installation
//!   that some node must wake its cell for, each cell's retirement
//!   certificate, `wake/retired/<cell>.json`, and the waker role,
//!   `wake/waker.json`;
//! - the fleet drain token, `drain/token.json`.
//!
//! What the bucket ever held, deleted since or not, is the oracle's
//! (`Checker::held`), not the bucket's.

mod listing;
mod log;
mod wake;

use std::collections::{BTreeMap, BTreeSet};

use celld_logic::drain::DrainToken;
use celld_logic::epoch_gc::ListedEpoch;
use celld_logic::wake::{PublicationId, Retirement};
use celld_logic::{
    format::BUCKET_FORMAT, CapacityPeer, CasGuard, CasOutcome, Epoch, LeaseCasOutcome,
    NodeLeaseRecord, OwnerRecord,
};

use crate::{Mutation, WriteId};

pub use listing::Listing;
pub use log::Claim;

/// One row of a bundle: a cell epoch's database as the flush carried it.
pub type Row = (String, Epoch, Vec<WriteId>);

/// A bundle row without its writes: its cell epoch and how many it holds.
pub type RowLen = (String, Epoch, usize);

/// A restore found objects for a cell but no chain down to its first
/// position: what the epochs above continue was deleted or never written.
#[derive(Debug)]
pub struct NoBase;

/// The load a node reports in its lease body, sampled when it writes it.
/// Peers read it to choose where an unowned cell should land.
#[derive(Clone, Debug)]
pub struct Load {
    pub resident: usize,
    pub owned: usize,
    pub sampled_ms: u64,
    /// The memory the node last measured, whether it is shedding, and
    /// whether that measurement left headroom below every resume line.
    pub memory: u64,
    pub pressured: bool,
    pub memory_headroom: bool,
    /// Cold activations waiting or running, and whether it is draining.
    pub restoring: u64,
    pub draining: bool,
}

/// One epoch prefix of a cell, `cells/<cell>/ltx/e<epoch>/`.
#[derive(Default)]
struct Prefix {
    /// A cell's database is a list of writes, so a prefix holds the longest
    /// list any upload into it carried. Real LTX files are immutable and
    /// named by transaction range: a late or repeated upload adds files and
    /// never rolls the prefix back. Keeping the longest list has the same
    /// effect.
    writes: Vec<WriteId>,
    /// A paged epoch (`CELLD_LTX_PAGED`): the position it continues the
    /// chain below it from, and whether its marker is still in the bucket.
    /// Its objects hold only the positions above the cut; the ones below are
    /// the chain's (`Store::spans`). 0 for an epoch that opens at the first
    /// position.
    cut: usize,
    marker: bool,
    /// What a paged epoch's marker records. `None` for an epoch that opens
    /// at txid 1.
    continues: Option<Continuation>,
    /// The node that uploaded into it last: the `celld-owner` metadata of
    /// its largest key, which the repair of a lost record names. Each
    /// upload names its epoch's owner, so the two differ only in an epoch
    /// two writers shared, which a reused epoch is. The sim writes no
    /// object without the name, as celld before it named owners did.
    owner: String,
    /// Every upload that grew the prefix, oldest first: when it landed,
    /// true wall clock ms, how long the prefix was after it, and the node
    /// whose region it was written from. What a lagging listing sees.
    history: Vec<(u64, usize, String)>,
}

/// A paged epoch's marker (`seed_continuation`): the epoch it continued,
/// and the marker's own txid, one past that chain's last. A marker takes a
/// transaction of its own, so a paged epoch's writes follow it, and txids
/// run ahead of positions by one per paged epoch in the chain.
#[derive(Clone, Copy, Debug)]
struct Continuation {
    source: Epoch,
    txid: u64,
}

/// A chain a restore read: its writes, base first, and its newest epoch
/// and last txid (`EpochChain::spans`, `max_txid`), which a paged
/// activation's marker names and follows.
#[derive(Clone, Debug)]
pub struct Chain {
    pub writes: Vec<WriteId>,
    pub newest: Epoch,
    pub hi: u64,
}

impl Prefix {
    /// The txid of the write at `position` (from 1), above the cut.
    fn txid(&self, position: usize) -> u64 {
        match self.continues {
            None => position as u64,
            Some(marker) => marker.txid + (position - self.cut) as u64,
        }
    }

    /// The position of the write at `txid`, the inverse of `txid`; the
    /// marker's txid is the cut.
    fn position(&self, txid: u64) -> usize {
        match self.continues {
            None => txid as usize,
            Some(marker) => self.cut + (txid - marker.txid) as usize,
        }
    }
}

#[derive(Default)]
pub struct Store {
    /// A planted bug in the bucket itself, if any.
    mutation: Option<Mutation>,
    next_etag: u64,
    leases: BTreeMap<String, (NodeLeaseRecord, u64, Load)>,
    /// The recovery claim folded into each lease body while its log is
    /// `Recovering`: the claimant node and its last heartbeat, its own wall
    /// clock ms.
    claims: BTreeMap<String, (String, u64)>,
    /// Cell → (owner node, epoch, etag).
    owners: BTreeMap<String, (Option<String>, Epoch, u64)>,
    /// Each owner record lost and not yet repaired: the node it named and
    /// its epoch.
    lost: BTreeMap<String, (Option<String>, Epoch)>,
    /// One prefix per cell epoch. A deleted prefix keeps its entry, empty and
    /// without its marker, so a late upload lands above the same cut.
    prefixes: BTreeMap<(String, Epoch), Prefix>,
    /// How long a chain each epoch was restored from. An older owner can
    /// still extend the prefix below after the restore read it, and those
    /// writes are not in this epoch's database.
    bases: BTreeMap<(String, Epoch), usize>,
    /// When the newest upload into each prefix landed, true wall clock ms:
    /// what epoch GC's grace reads.
    uploaded_ms: BTreeMap<(String, Epoch), u64>,
    /// Epochs epoch GC deleted: production's retired mark, which makes
    /// per-cell coverage count every row of them as covered.
    retired: BTreeSet<(String, Epoch)>,
    /// Node bundles, `log/<session>/bundle/<seq>`: the rows one flush of a
    /// session's bundle loop carried, each a cell epoch's database. No
    /// restore reads them; a fold, a recovery or a compaction copies them
    /// into prefixes, and bundle GC deletes them.
    bundles: BTreeMap<(String, u64), Vec<Row>>,
    /// Each session's last bundle sequence number: the flusher's counter,
    /// so a deleted bundle's key is never used again.
    bundle_seq: BTreeMap<String, u64>,
    /// Wake entries: (cell, installation) → when it is due, wall clock ms.
    wake: BTreeMap<(String, PublicationId), i64>,
    /// Each cell's retirement certificate, `wake/retired/<cell>`: the newest
    /// installation an owner proved durable, below which every wake entry is
    /// obsolete.
    retirements: BTreeMap<String, Retirement>,
    /// The waker role, `wake/waker.json`: its holder and when it expires.
    waker: Option<(String, i64)>,
    /// The fleet drain token, `drain/token.json`, and its ETag.
    drain: Option<(DrainToken, u64)>,
}

impl Store {
    pub fn new(mutation: Option<Mutation>) -> Self {
        Self {
            mutation,
            ..Self::default()
        }
    }

    fn etag(&mut self) -> u64 {
        self.next_etag += 1;
        self.next_etag
    }

    pub fn read_lease(&self, node: &str) -> Option<NodeLeaseRecord> {
        self.leases
            .get(node)
            .map(|(record, etag, _)| NodeLeaseRecord {
                etag: etag.to_string(),
                ..record.clone()
            })
    }

    /// For a judge: the lease record the bucket holds for `node`, without
    /// copying it.
    pub fn lease_record(&self, node: &str) -> Option<&NodeLeaseRecord> {
        self.leases.get(node).map(|(record, _, _)| record)
    }

    pub fn cas_lease(
        &mut self,
        guard: &CasGuard,
        record: &NodeLeaseRecord,
        load: Load,
    ) -> LeaseCasOutcome {
        let current = self.leases.get(&record.node).map(|(_, etag, _)| *etag);
        if !guard_matches(guard, current) {
            return LeaseCasOutcome::Rejected;
        }
        let etag = self.etag();
        self.leases
            .insert(record.node.clone(), (record.clone(), etag, load));
        self.claims.remove(&record.node);
        LeaseCasOutcome::Applied {
            etag: etag.to_string(),
        }
    }

    /// Every node's lease with its load, scanned at this instant. Production
    /// reads a shared fleet sample that can be a few intervals old; that
    /// staleness is not modeled yet. Only the fields the simulation varies
    /// are measured; the rest say every node is healthy with memory to spare.
    pub fn capacity_peers(&self) -> Vec<CapacityPeer> {
        self.leases
            .values()
            .map(|(record, _, load)| CapacityPeer {
                node: record.node.clone(),
                addr: record.addr.clone(),
                expires_ms: record.expires_ms,
                peer_protocol: record.peer_protocol,
                sampled_ms: load.sampled_ms,
                owned_cells: Some(load.owned),
                placement_weight: Some(1),
                bucket_format: Some(BUCKET_FORMAT),
                resident_cells: load.resident,
                host_websockets: 0,
                rss_bytes: load.memory,
                in_use_bytes: Some(load.memory),
                pressured: load.pressured,
                memory_headroom: Some(load.memory_headroom),
                restoring: load.restoring,
                paced_handoff: true,
                rebalance_paused: false,
                draining: load.draining,
            })
            .collect()
    }

    /// The drain token and its ETag, if the object exists.
    pub fn drain_token(&self) -> Option<&(DrainToken, u64)> {
        self.drain.as_ref()
    }

    /// Write the drain token if its ETag is still `guard` (`None`: only if
    /// absent). Returns the new ETag, or `None` when the guard lost.
    pub fn cas_drain_token(&mut self, guard: Option<u64>, token: DrainToken) -> Option<u64> {
        if self.drain.as_ref().map(|(_, etag)| *etag) != guard {
            return None;
        }
        let etag = self.etag();
        self.drain = Some((token, etag));
        Some(etag)
    }

    pub fn read_owner(&self, cell: &str) -> Option<OwnerRecord> {
        self.owners
            .get(cell)
            .map(|(node, epoch, etag)| OwnerRecord {
                node: node.clone(),
                epoch: *epoch,
                etag: etag.to_string(),
            })
    }

    pub fn cas_owner(
        &mut self,
        cell: &str,
        guard: &CasGuard,
        epoch: Epoch,
        node: &str,
    ) -> CasOutcome {
        let current = self.owners.get(cell).map(|(_, _, etag)| *etag);
        match self.mutation {
            Some(Mutation::IgnoreCasGuard) => {}
            // Answered as if it applied, but nothing is written.
            Some(Mutation::PhantomClaim) => return CasOutcome::Applied,
            Some(Mutation::RejectClaims) => return CasOutcome::Rejected,
            _ if !guard_matches(guard, current) => return CasOutcome::Rejected,
            _ => {}
        }
        let epoch = match (self.mutation, self.owners.get(cell)) {
            (Some(Mutation::StaleEpoch), Some((_, current, _))) => *current,
            _ => epoch,
        };
        let etag = self.etag();
        self.owners
            .insert(cell.to_string(), (Some(node.to_string()), epoch, etag));
        CasOutcome::Applied
    }

    /// Someone outside the fleet deletes the owner record of `cell`.
    /// Returns what it named.
    pub fn lose_owner(&mut self, cell: &str) -> Option<(Option<String>, Epoch)> {
        let (node, epoch, _) = self.owners.remove(cell)?;
        self.lost.insert(cell.to_string(), (node.clone(), epoch));
        Some((node, epoch))
    }

    /// Whether `cell`'s owner record is lost and not yet repaired.
    pub fn is_lost(&self, cell: &str) -> bool {
        self.lost.contains_key(cell)
    }

    /// For a judge: who `cell`'s owner record names and at which epoch, or
    /// named when it was lost. A lost record still says who owns the cell
    /// until a repair replaces it; only a read in the bucket misses it
    /// (`Store::bucket_owner`).
    pub fn recorded_owner(&self, cell: &str) -> Option<(Option<&str>, Epoch)> {
        self.bucket_owner(cell)
            .or_else(|| (self.lost.get(cell)).map(|(node, epoch)| (node.as_deref(), *epoch)))
    }

    /// The newest epoch of `cell` the bucket holds objects in.
    pub fn newest_ltx_epoch(&self, cell: &str) -> Option<Epoch> {
        self.view(None).newest_ltx(cell).map(|(epoch, _)| *epoch)
    }

    /// `repair_lost_record` in `ownership_store.rs`: write a record at
    /// `epoch` naming `owner`, only if no record exists. Whether it wrote.
    pub fn repair_owner(&mut self, cell: &str, owner: Option<String>, epoch: Epoch) -> bool {
        if self.owners.contains_key(cell) {
            return false;
        }
        let etag = self.etag();
        (self.owners).insert(cell.to_string(), (owner, epoch, etag));
        self.lost.remove(cell);
        true
    }

    /// `release_owner` in `ownership_store.rs`: if `node` still owns the
    /// cell at `epoch`, publish it as unowned at the same epoch. Production
    /// reads, then writes conditionally on what it read; one atomic step
    /// gives the same outcomes.
    pub fn release_owner(&mut self, cell: &str, epoch: Epoch, node: &str) -> CasOutcome {
        let ours = self
            .owners
            .get(cell)
            .is_some_and(|(owner, e, _)| owner.as_deref() == Some(node) && *e == epoch);
        if !ours {
            return CasOutcome::Rejected;
        }
        let etag = self.etag();
        self.owners.insert(cell.to_string(), (None, epoch, etag));
        CasOutcome::Applied
    }

    /// Upload the whole database of one epoch into its prefix, from
    /// `region`'s node: a recovery uploads a dead owner's writes from its
    /// own. A late upload into a deleted prefix recreates it with what it
    /// carries.
    pub fn put(
        &mut self,
        region: &str,
        cell: &str,
        epoch: Epoch,
        content: &[WriteId],
        at_ms: u64,
        owner: &str,
    ) {
        let key = (cell.to_string(), epoch);
        self.uploaded_ms.insert(key.clone(), at_ms);
        let prefix = self.prefixes.entry(key).or_default();
        prefix.owner = owner.to_string();
        if content.len() > prefix.writes.len() {
            prefix.writes = content.to_vec();
            (prefix.history).push((at_ms, content.len(), region.to_string()));
        }
    }

    /// `put_bundle`: one flush of `session`'s bundle loop.
    pub fn put_bundle(&mut self, session: &str, rows: Vec<Row>) {
        let seq = self.bundle_seq.entry(session.to_string()).or_default();
        *seq += 1;
        self.bundles.insert((session.to_string(), *seq), rows);
    }

    /// Every bundle of `session` still in the bucket: its sequence number,
    /// and each row's cell epoch and length.
    pub fn bundles_of(&self, session: &str) -> Vec<(u64, Vec<RowLen>)> {
        let range = (session.to_string(), 0)..=(session.to_string(), u64::MAX);
        (self.bundles.range(range))
            .map(|((_, seq), rows)| {
                let rows = (rows.iter())
                    .map(|(cell, epoch, content)| (cell.clone(), *epoch, content.len()))
                    .collect();
                (*seq, rows)
            })
            .collect()
    }

    /// Delete bundles of `session` (`delete_many`), returning the rows the
    /// deleted ones carried. A bundle already gone is skipped.
    pub fn delete_bundles(&mut self, session: &str, seqs: &[u64]) -> Vec<Row> {
        (seqs.iter())
            .filter_map(|seq| self.bundles.remove(&(session.to_string(), *seq)))
            .flatten()
            .collect()
    }

    /// Every session with bundles whose name starts with `prefix`.
    pub fn bundle_sessions(&self, prefix: &str) -> Vec<String> {
        let mut sessions: Vec<String> = (self.bundles.keys())
            .filter(|(session, _)| session.starts_with(prefix))
            .map(|(session, _)| session.clone())
            .collect();
        sessions.dedup();
        sessions
    }

    /// How long the live prefix of a cell epoch is: what its objects hold,
    /// not counting the base below it or a retired mark.
    pub fn prefix_len(&self, cell: &str, epoch: Epoch) -> usize {
        (self.prefixes.get(&(cell.to_string(), epoch))).map_or(0, |prefix| prefix.writes.len())
    }

    /// The longest row of each cell epoch in `session`'s bundles: of `cell`
    /// alone, when given (`uncovered_bundle_rows_for`).
    pub fn bundle_rows(
        &self,
        session: &str,
        cell: Option<&str>,
    ) -> BTreeMap<(String, Epoch), Vec<WriteId>> {
        let mut rows: BTreeMap<(String, Epoch), Vec<WriteId>> = BTreeMap::new();
        let range = (session.to_string(), 0)..=(session.to_string(), u64::MAX);
        for (_, bundle) in self.bundles.range(range) {
            for (c, epoch, content) in bundle {
                if cell.is_some_and(|cell| cell != c) {
                    continue;
                }
                let longest = rows.entry((c.clone(), *epoch)).or_default();
                if content.len() > longest.len() {
                    *longest = content.clone();
                }
            }
        }
        rows
    }

    /// `scan_epochs`: the restore chain's epochs, oldest first, and every
    /// epoch that holds objects, with its newest upload's time.
    pub fn list_epochs(&self, cell: &str) -> (Vec<Epoch>, Vec<ListedEpoch>) {
        let chain = match self.view(None).spans(cell, Epoch::MAX) {
            Ok(spans) => spans.iter().rev().map(|span| span.epoch).collect(),
            Err(NoBase) => Vec::new(),
        };
        let cell_range = (cell.to_string(), 0)..=(cell.to_string(), Epoch::MAX);
        let listed = (self.prefixes.range(cell_range))
            .filter(|(_, prefix)| prefix.listed(None))
            .map(|(key, _)| ListedEpoch {
                epoch: key.1,
                newest_ms: self.uploaded_ms[key],
            })
            .collect();
        (chain, listed)
    }

    /// Delete every object of one epoch prefix, its marker too.
    pub fn delete_epoch(&mut self, cell: &str, epoch: Epoch) {
        let key = (cell.to_string(), epoch);
        if let Some(prefix) = self.prefixes.get_mut(&key) {
            prefix.writes.clear();
            prefix.marker = false;
        }
        self.retired.insert(key);
    }

    /// A paged activation's marker (`seed_continuation`): `epoch` continues
    /// the chain it restored from its last position. Uploaded before the
    /// cell serves, and it counts as covering that position
    /// (`note_covered`). The marker names the chain's newest epoch, and
    /// takes the txid after its last.
    pub fn put_marker(&mut self, cell: &str, epoch: Epoch, chain: &Chain, at_ms: u64, owner: &str) {
        let prefix = self.prefixes.entry((cell.to_string(), epoch)).or_default();
        prefix.cut = chain.writes.len();
        prefix.marker = true;
        prefix.continues = Some(Continuation {
            source: chain.newest,
            txid: chain.hi + 1,
        });
        self.put(owner, cell, epoch, &chain.writes, at_ms, owner);
    }

    /// What a restore at `epoch` reads: the chain below it, as `listing`
    /// finds it. `None` when no epoch below holds objects.
    pub fn read_chain(
        &mut self,
        cell: &str,
        epoch: Epoch,
        listing: Option<&Listing>,
    ) -> Result<Option<Chain>, NoBase> {
        let chain = self.view(listing).chain(cell, epoch)?;
        let len = chain.as_ref().map_or(0, |chain| chain.writes.len());
        let base = self.bases.entry((cell.to_string(), epoch)).or_default();
        *base = (*base).max(len);
        Ok(chain)
    }

    /// How long a chain below `epoch` `listing` finds, and how long the
    /// bucket holds, when the listing's is the shorter: a listing that
    /// lagged an upload the bucket proved. A broken chain counts as empty.
    pub fn listed_behind(
        &self,
        cell: &str,
        epoch: Epoch,
        listing: &Listing,
    ) -> Option<(usize, usize)> {
        let len = |listing| {
            let view = self.view(listing);
            (view.chain_below(cell, epoch).ok().flatten()).map_or(0, |c| c.writes.len())
        };
        let (listed, held) = (len(Some(listing)), len(None));
        (listed < held).then_some((listed, held))
    }

    /// An activation opened `epoch` from an eviction snapshot of `len`
    /// writes, all in the bucket below it: the chain it restored from.
    pub fn reused(&mut self, cell: &str, epoch: Epoch, len: usize) {
        let base = self.bases.entry((cell.to_string(), epoch)).or_default();
        *base = (*base).max(len);
    }

    /// How long a chain the epoch was restored from, as long as the restore
    /// read it.
    pub fn base_len(&self, cell: &str, epoch: Epoch) -> usize {
        (self.bases.get(&(cell.to_string(), epoch)).copied()).unwrap_or(0)
    }

    /// How much of the epoch's database the per-cell layout holds, which is
    /// all a restore reads (`percell_coverage`): bundles do not count, and
    /// a retired epoch counts as covered whole.
    pub fn percell_len(&self, cell: &str, epoch: Epoch) -> usize {
        if self.retired.contains(&(cell.to_string(), epoch)) {
            return usize::MAX;
        }
        self.covered(self.prefix_len(cell, epoch), cell, epoch)
    }

    fn covered(&self, len: usize, cell: &str, epoch: Epoch) -> usize {
        match len {
            0 => self.base_len(cell, epoch),
            len => len,
        }
    }

    /// The cell's newest database in the per-cell layout, as its restore
    /// chain holds it. `None` when nothing is listed, `NoBase` when the
    /// chain is broken.
    pub fn newest(&self, cell: &str) -> Result<Option<Vec<WriteId>>, NoBase> {
        let chain = self.view(None).chain_below(cell, Epoch::MAX)?;
        Ok(chain.map(|chain| chain.writes))
    }

    /// Who the bucket's owner record names for `cell`, and at which epoch,
    /// as a read of the record finds it now: `None` once it is lost. For a
    /// shell's request; a judge asks `Store::recorded_owner`.
    pub fn bucket_owner(&self, cell: &str) -> Option<(Option<&str>, Epoch)> {
        self.owners
            .get(cell)
            .map(|(node, epoch, _)| (node.as_deref(), *epoch))
    }
}

fn guard_matches(guard: &CasGuard, current: Option<u64>) -> bool {
    match (guard, current) {
        (CasGuard::Absent, None) => true,
        (CasGuard::Match(etag), Some(current)) => *etag == current.to_string(),
        _ => false,
    }
}
