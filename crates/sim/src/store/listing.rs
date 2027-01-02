//! How a shell's listing of LTX sees the bucket (`Listing`), and what a
//! restore reads through it (`View`).

use celld_logic::epoch_chain::{Step, Walk, Wants};
use celld_logic::Epoch;

use super::{Chain, NoBase, Prefix, Store};
use crate::{Mutation, WriteId};

/// A listing by the shell of `viewer`, at `at_ms` true wall clock ms, that
/// sees other nodes' uploads only `lag_ms` after they land and its own at
/// once (`SimConfig::list_lag_ms`). `None` lists what the bucket holds: the
/// oracle's view, and every listing when nothing lags.
#[derive(Clone, Debug)]
pub struct Listing {
    pub at_ms: u64,
    pub lag_ms: u64,
    pub viewer: String,
}

/// One epoch of a restore chain: the positions above `cut` up to `ends`,
/// the last of them at txid `hi`.
pub(super) struct Span {
    pub(super) epoch: Epoch,
    cut: usize,
    ends: usize,
    hi: u64,
}
/// The bucket's replica prefixes as `listing` finds them; with `None`, as
/// the bucket truly holds them (`Store::view`).
pub struct View<'a> {
    store: &'a Store,
    listing: Option<&'a Listing>,
}

impl Store {
    /// The bucket as `listing` finds it.
    pub fn view<'a>(&'a self, listing: Option<&'a Listing>) -> View<'a> {
        View {
            store: self,
            listing,
        }
    }
}

impl Prefix {
    /// Whether a listing finds objects in the prefix: its marker, or a
    /// position above its cut.
    pub(super) fn listed(&self, listing: Option<&Listing>) -> bool {
        let (len, marker) = self.seen(listing);
        marker || len > self.cut
    }

    /// How long the prefix is, and whether its marker is there, as
    /// `listing` sees it: as the newest upload it sees left the prefix.
    /// One it sees none of shows nothing above its cut, and no marker. A
    /// deleted prefix is seen deleted at once.
    fn seen(&self, listing: Option<&Listing>) -> (usize, bool) {
        let Some(listing) = listing.filter(|listing| listing.lag_ms > 0) else {
            return (self.writes.len(), self.marker);
        };
        let cutoff = listing.at_ms.saturating_sub(listing.lag_ms);
        let seen = (self.history.iter().rev())
            .find(|(at_ms, _, region)| *at_ms <= cutoff || *region == listing.viewer);
        match seen {
            None => (self.cut, false),
            Some((_, len, _)) => ((*len).max(self.cut).min(self.writes.len()), self.marker),
        }
    }
}

impl View<'_> {
    /// The newest epoch of `cell` a listing finds objects in.
    pub(super) fn newest_ltx(&self, cell: &str) -> Option<(&Epoch, &Prefix)> {
        let cell_range = (cell.to_string(), 0)..=(cell.to_string(), Epoch::MAX);
        (self.store.prefixes.range(cell_range))
            .rev()
            .find(|(_, prefix)| prefix.listed(self.listing))
            .map(|((_, epoch), prefix)| (epoch, prefix))
    }

    /// The newest epoch of `cell` a listing finds objects in, and the node
    /// that uploaded into it last, as `read_owner_for_core` in
    /// `ownership_store.rs` finds them.
    pub fn newest_ltx_owner(&self, cell: &str) -> Option<(Epoch, String)> {
        self.newest_ltx(cell)
            .map(|(epoch, prefix)| (*epoch, prefix.owner.clone()))
    }

    /// Whether a listing finds a prefix at `epoch` or above with objects.
    pub fn used_since(&self, cell: &str, epoch: Epoch) -> bool {
        let range = (cell.to_string(), epoch)..=(cell.to_string(), Epoch::MAX);
        (self.store.prefixes.range(range)).any(|(_, prefix)| prefix.listed(self.listing))
    }

    pub(super) fn chain(&self, cell: &str, epoch: Epoch) -> Result<Option<Chain>, NoBase> {
        let epoch = match self.store.mutation {
            // The planted bug skips the previous epoch's prefix, the usual
            // source.
            Some(Mutation::StaleRestore) => epoch.saturating_sub(1),
            // The planted bug restores the newest epoch that opens at the
            // first position, as if no epoch continued a chain.
            Some(Mutation::NewestBase) => {
                let range = (cell.to_string(), 0)..(cell.to_string(), epoch);
                return Ok((self.store.prefixes.range(range).rev())
                    .find(|(_, prefix)| prefix.cut == 0 && !prefix.writes.is_empty())
                    .map(|(key, prefix)| Chain {
                        writes: prefix.writes.clone(),
                        newest: key.1,
                        hi: prefix.txid(prefix.writes.len()),
                    }));
            }
            _ => epoch,
        };
        let chain = self.chain_below(cell, epoch)?;
        Ok(match (self.store.mutation, chain) {
            // The planted bug drops the chain's first write; the marker of an
            // epoch paged from it still follows the chain's head.
            (Some(Mutation::TornRestore), Some(mut chain)) if chain.writes.len() >= 2 => {
                chain.writes.remove(0);
                Some(chain)
            }
            (_, chain) => chain,
        })
    }

    /// The database the chain below `epoch` restores, as `listing` finds
    /// it; with `None`, as the bucket truly holds it. The oracle reads
    /// that, so a planted bug never bends its view.
    pub(super) fn chain_below(&self, cell: &str, epoch: Epoch) -> Result<Option<Chain>, NoBase> {
        let spans = self.spans(cell, epoch)?;
        Ok(spans.first().map(|head| Chain {
            writes: self.assemble(cell, &spans),
            newest: head.epoch,
            hi: head.hi,
        }))
    }

    /// `EpochChain::build` over the epochs below `below`, newest first, with
    /// production's walk (`celld_logic::epoch_chain::Walk`), over the
    /// objects' txids (`Prefix::txid`): an epoch's objects hold the writes
    /// above its cut, and a paged epoch's marker has a txid of its own just
    /// below them, as production's does. Empty when nothing is listed
    /// (production's `TxNotAvailable`), `NoBase` when objects are but no
    /// span opens at the first position: production builds that chain and
    /// fails later, when its restore plan finds no first position
    /// (`calc_restore_plan`).
    pub(super) fn spans(&self, cell: &str, below: Epoch) -> Result<Vec<Span>, NoBase> {
        self.walk(cell, below).map(|(spans, _)| spans)
    }

    /// How many epochs below `below` that hold objects the chain walk passed
    /// over because a marker named an older source.
    pub fn passed_by_source(&self, cell: &str, below: Epoch) -> u64 {
        self.walk(cell, below).map_or(0, |(_, passed)| passed)
    }

    /// `spans`, and how many listed epochs the walk passed.
    fn walk(&self, cell: &str, below: Epoch) -> Result<(Vec<Span>, u64), NoBase> {
        let mut spans: Vec<Span> = Vec::new();
        let mut passed = 0;
        let mut walk = Walk::new();
        let range = (cell.to_string(), 0)..(cell.to_string(), below);
        for (key, prefix) in self.store.prefixes.range(range).rev() {
            match walk.wants(key.1) {
                Wants::List => {}
                Wants::Pass => {
                    passed += u64::from(prefix.listed(self.listing));
                    continue;
                }
                Wants::Done => break,
            }
            if !prefix.listed(self.listing) {
                continue;
            }
            let (len, marker) = prefix.seen(self.listing);
            // One object per write above the cut, and the marker at its own
            // txid.
            let writes = (prefix.cut + 1..=len).map(|position| prefix.txid(position));
            let continues = prefix.continues.filter(|_| marker);
            let marker = continues.map(|marker| marker.txid);
            let files = writes.chain(marker).map(|txid| (txid, txid));
            let Step::Link {
                lo,
                hi,
                base,
                marker: at_lo,
            } = walk.visit(key.1, files)
            else {
                continue;
            };
            // The object at `lo` is the marker only if it is still listed;
            // a write there names nothing, as production reads it.
            if let Some(marker) = continues.filter(|marker| at_lo && marker.txid == lo) {
                walk.continues_from(marker.source);
            }
            spans.push(Span {
                epoch: key.1,
                cut: prefix.cut,
                ends: prefix.position(hi),
                hi,
            });
            if base {
                return Ok((spans, passed));
            }
        }
        match spans.is_empty() {
            true => Ok((spans, passed)),
            false => Err(NoBase),
        }
    }

    /// The database the spans restore: each span's positions, base first.
    fn assemble(&self, cell: &str, spans: &[Span]) -> Vec<WriteId> {
        (spans.iter().rev())
            .flat_map(|span| {
                let prefix = &self.store.prefixes[&(cell.to_string(), span.epoch)];
                &prefix.writes[span.cut..span.ends]
            })
            .copied()
            .collect()
    }
}
