//! Planted store bugs (`Mutation` in `sim/fleet/options.rs`) that stand in
//! for a shell bug the bucket's history shows the same way.

use super::faulted::Request;
use super::{Object, StoreState};
use bytes::Bytes;
use object_store::path::Path;
use object_store::PutResult;

/// Every planted store bug, set once for the run (`SimStore::set_plants`).
#[derive(Clone, Copy, Debug, Default)]
pub struct StorePlants {
    /// Conditional writes apply whatever the object's tag, so two nodes
    /// can both win one compare-and-swap.
    pub blind_writes: bool,
    /// A plain listing of `cells/<cell>/ltx` finds nothing, so a cell
    /// whose owner record is lost looks like one never claimed. Restores
    /// list each epoch's prefix, or this one with a delimiter, and see
    /// everything.
    pub hide_ltx: bool,
    /// A node reads an owner record (`own.json`) as it last wrote it, as a
    /// cache of its own writes that nothing invalidates would. Its
    /// conditional writes still meet the real record, so only what it
    /// reads goes stale.
    pub stale_owner_reads: bool,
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

impl StorePlants {
    /// `lost_lease_as_rejected`: the error a conditional lease write that
    /// applied answers with once its response was lost (`how` is `lost`) or
    /// came late (`late`).
    pub(super) fn rejects_lost_lease<T>(
        &self,
        request: &Request,
        applied: &object_store::Result<T>,
        how: &str,
    ) -> Option<object_store::Error> {
        (self.lost_lease_as_rejected && request.lease_cas() && applied.is_ok()).then(|| {
            object_store::Error::Precondition {
                path: request.path.clone(),
                source: format!("planted: a {how} response reads as a rejection").into(),
            }
        })
    }

    /// `hide_ltx`: whether a plain listing of `prefix` finds nothing.
    pub(super) fn hides(&self, prefix: Option<&Path>) -> bool {
        self.hide_ltx && prefix.is_some_and(|prefix| prefix.filename() == Some("ltx"))
    }

    /// `drop_l1_page`: `data` for `location`, without its last page when it
    /// is an L1 LTX object (`cells/<cell>/ltx/e<epoch>/0001/…`) of more than
    /// one page.
    pub(super) fn l1_object(&self, location: &Path, data: Bytes) -> Bytes {
        let key = location.as_ref();
        let l1 = key.starts_with("cells/") && key.contains("/ltx/e") && key.contains("/0001/");
        if !(l1 && self.drop_l1_page) {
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
}

impl StoreState {
    /// `gc_skips_tombstone`: the answer a lease tombstone put gets without
    /// applying.
    pub(super) fn skipped_tombstone(&mut self, location: &Path, data: &Bytes) -> Option<PutResult> {
        let tombstone = self.plants.gc_skips_tombstone
            && location.as_ref().starts_with("nodes/")
            && serde_json::from_slice::<serde_json::Value>(data)
                .is_ok_and(|record| record["expires_ms"] == 0);
        tombstone.then(|| {
            self.next_etag += 1;
            PutResult {
                e_tag: Some(self.next_etag.to_string()),
                version: None,
            }
        })
    }

    /// `stale_owner_reads`: remember the owner record `domain` just wrote
    /// at `location`.
    pub(super) fn remember_own_write(&mut self, domain: &str, location: &Path) {
        if !(self.plants.stale_owner_reads && location.filename() == Some("own.json")) {
            return;
        }
        if let Some(written) = self.objects.get(location).cloned() {
            (self.owner_writes).insert((domain.to_string(), location.clone()), written);
        }
    }

    /// `stale_owner_reads`: the owner record `domain` last wrote at
    /// `location`, which it reads instead of the real one.
    pub(super) fn stale_owner_read(&self, domain: &str, location: &Path) -> Option<&Object> {
        (self.plants.stale_owner_reads)
            .then(|| {
                self.owner_writes
                    .get(&(domain.to_string(), location.clone()))
            })
            .flatten()
    }
}
