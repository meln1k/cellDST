//! Whether a node acts on its authority only while its own clock says its
//! published lease still holds (`route-after-published-expiry` and kin).

use celld_logic::{Effect, OwnershipBasis, Route};

use super::super::World;
use crate::checks::Watched;

impl World {
    /// Watched: **authority holds on the node's own wall clock.** A local
    /// route, a Worker route or an alarm fire happens only while the
    /// node's wall clock is before the expiry of the lease it published,
    /// and a release on the lease only while it is before that expiry less
    /// the ownership margin (`docs/guarantees.md`, `node_authoritative`).
    /// The node's own clock is the one the claim names, so skew and steps
    /// excuse nothing; a VM suspend the monotonic clock does not count is
    /// what breaks it today.
    pub(in crate::world) fn judge_authority(&mut self, node: usize, effect: &Effect) {
        let ttl = self.config.ttl_of(node);
        let (kind, cell, margin) = match effect {
            Effect::Complete {
                result: Ok(Route::Local),
                ..
            } => (Watched::RouteAfterPublishedExpiry, None, 0),
            Effect::CompleteWorker {
                route: Some(route), ..
            } => (Watched::RouteAfterPublishedExpiry, Some(&route.cell), 0),
            Effect::FireAlarm { cell, .. } => (Watched::AlarmAfterPublishedExpiry, Some(cell), 0),
            Effect::Release {
                result: Ok(OwnershipBasis::Lease),
                ..
            } => (Watched::LeasedReleaseInMargin, None, ttl / 3),
            _ => return,
        };
        let m = &self.machines[node];
        let Some(record) = self.store.lease_record(&m.name) else {
            return;
        };
        // Only the lease this process published: a predecessor's, or a
        // tombstone, is no authority it claims.
        if record.generation != super::super::shutdown::generation(node, m.inc) {
            return;
        }
        let (wall, bound) = (self.wall(node), record.expires_ms.saturating_sub(margin));
        if wall >= bound {
            let who = self.who(node);
            let what = match cell {
                Some(cell) => format!("{} on {cell}", kind.name()),
                None => kind.name().to_string(),
            };
            let detail = format!(
                "{who}: {what} at wall {wall}, {} ms past its bound {bound}",
                wall - bound
            );
            self.checker.watch(self.t, kind, who, detail);
        }
    }
}
