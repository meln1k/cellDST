//! Remote routes: what proves one, and how it is refreshed ahead of expiry.
//!
//! A node forwards a request for a cell another node owns on a route that a
//! cold resolution proved: `own.json` names the owner at an epoch, and the
//! owner's node lease, read after it, shows the owner live and reachable.
//! The route may be reused only until that lease's observed deadline
//! (`RemoteLeaseDeadline`), when the owner might be dead and its cells taken.
//!
//! The node-lease cache lapses at the same instant, so the first request after
//! a route lapsed waited for both reads before it could be forwarded: two
//! sequential bucket round trips, every lease period, on every node but the
//! owner. A request in the last third of the lease instead starts the same
//! two reads in the background (`RouteRefresh`) and still takes the cached
//! route. The refresh replaces the route only with one its own reads prove,
//! by the same test a cold resolution applies (`lease_names_owner`); any
//! other outcome leaves the route to lapse at its observed deadline, as it
//! did before. Nothing reuses a route past that deadline.
//!
//! The refresh lives in the route it refreshes, so its op is the phase's op
//! (`phase_op`): it is indexed, validated and expired like every other, and a
//! phase change that leaves the route retires it.

use crate::*;

/// The share of an observed lease a route is used for before it is
/// refreshed: two thirds, as a node renews its own lease a third of the way
/// before expiry (`NodeLeaseSpec::renew_cadence_ms`).
const REFRESH_AFTER: (u64, u64) = (2, 3);

/// The two local upper bounds on reusing an observed remote lease.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RemoteLeaseDeadline {
    expires_ms: u64,
    expires_mono_ms: u64,
    /// Where the lease's last third begins: a route used past it is
    /// refreshed in the background.
    refresh_mono_ms: u64,
}

impl RemoteLeaseDeadline {
    pub(crate) fn observed(expires_ms: u64, issued_mono_ms: u64, received_ms: u64) -> Self {
        // The read starts before its response samples wall time. Pairing
        // that wall sample with the earlier monotonic instant can only
        // shorten reuse. Using the core's latest monotonic observation
        // could instead extend a delayed snapshot beyond its expiry.
        let remaining_ms = expires_ms.saturating_sub(received_ms);
        let (used, of) = REFRESH_AFTER;
        Self {
            expires_ms,
            expires_mono_ms: issued_mono_ms.saturating_add(remaining_ms),
            refresh_mono_ms: issued_mono_ms.saturating_add(remaining_ms / of * used),
        }
    }

    pub(crate) fn live(self, now_ms: u64, now_mono_ms: u64) -> bool {
        now_ms < self.expires_ms && now_mono_ms < self.expires_mono_ms
    }

    fn due_for_refresh(self, now_mono_ms: u64) -> bool {
        now_mono_ms >= self.refresh_mono_ms
    }
}

/// The evidence that permits another request to reuse a remote route.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemoteCache {
    /// The node lease observed while resolving this cell's foreign owner,
    /// and where the route's background refresh stands.
    OwnerLease {
        deadline: RemoteLeaseDeadline,
        refresh: RouteRefresh,
    },
    /// An epoch-zero placement hint, not evidence of cell ownership. It is
    /// never refreshed: the placement settles on the peer's answer.
    CapacitySample {
        sampled_ms: u64,
        deadline: RemoteLeaseDeadline,
    },
    /// An adoption response carries no lease. Resolve the next request.
    Uncached,
}

impl RemoteCache {
    pub(crate) fn reusable(self, now_ms: u64, now_mono_ms: u64) -> bool {
        match self {
            Self::OwnerLease { deadline, .. } | Self::CapacitySample { deadline, .. } => {
                deadline.live(now_ms, now_mono_ms)
            }
            Self::Uncached => false,
        }
    }
}

/// Where an owner-lease route's background refresh stands. Each read is the
/// one a cold resolution makes at the same step.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RouteRefresh {
    /// No refresh has run against this route.
    #[default]
    Idle,
    /// Reading `own.json`.
    ReadingOwner { op: OpId },
    /// `own.json` still names the route's owner at its epoch; reading the
    /// owner's node lease, issued at these instants.
    ReadingLease {
        op: OpId,
        issued_ms: u64,
        issued_mono_ms: u64,
    },
    /// The refresh could not extend this route, which lapses at its
    /// deadline rather than re-reading on every request.
    Spent,
}

impl RouteRefresh {
    /// The read in flight, if one is.
    pub(crate) fn op(self) -> Option<OpId> {
        match self {
            Self::ReadingOwner { op } | Self::ReadingLease { op, .. } => Some(op),
            Self::Idle | Self::Spent => None,
        }
    }
}

/// The refresh of the route `phase` holds, if it is an owner-lease route.
pub(crate) fn route_refresh(phase: &Phase) -> Option<RouteRefresh> {
    match phase {
        Phase::Remote {
            cache: RemoteCache::OwnerLease { refresh, .. },
            ..
        } => Some(*refresh),
        _ => None,
    }
}

/// Drop the op index entry of `cell`'s refresh, before a phase change takes
/// the route it belongs to. Left behind, it would point at a cell whose
/// phase no longer holds it.
pub(crate) fn retire_route_refresh_op(cell_ops: &mut BTreeMap<OpId, CellId>, cell: &Cell) {
    if let Some(stale) = route_refresh(&cell.phase).and_then(RouteRefresh::op) {
        cell_ops.remove(&stale);
    }
}

fn route_refresh_mut(phase: &mut Phase) -> Option<&mut RouteRefresh> {
    match phase {
        Phase::Remote {
            cache: RemoteCache::OwnerLease { refresh, .. },
            ..
        } => Some(refresh),
        _ => None,
    }
}

#[derive(Clone, Debug)]
pub(crate) struct CachedNodeLease {
    pub(crate) record: NodeLeaseRecord,
    pub(crate) deadline: RemoteLeaseDeadline,
}

/// Whether a node lease read at `issued_ms` shows `owner` live and
/// reachable. Whether its peer protocol matches is the caller's to judge:
/// a cold resolution answers a mismatch, a refresh just lets the route lapse.
pub(crate) fn lease_names_owner(owner: &str, issued_ms: u64, lease: &NodeLeaseRecord) -> bool {
    lease.expires_ms > issued_ms && !lease.addr.is_empty() && lease.node == owner
}

/// The route to a cell `lease`'s node owns at `epoch`, proved by `lease`.
pub(crate) fn owner_route(
    lease: NodeLeaseRecord,
    epoch: Epoch,
    deadline: RemoteLeaseDeadline,
) -> Phase {
    Phase::Remote {
        node: lease.node,
        addr: lease.addr,
        epoch,
        peer_protocol: lease.peer_protocol,
        cache: RemoteCache::OwnerLease {
            deadline,
            refresh: RouteRefresh::Idle,
        },
    }
}

impl State {
    /// The cached node lease of `owner`, if it is still live.
    pub(crate) fn cached_node_lease(&self, owner: &str) -> Option<CachedNodeLease> {
        self.node_lease_cache
            .get(owner)
            .filter(|lease| lease.deadline.live(self.now_ms, self.now_mono_ms))
            .cloned()
    }

    /// Take a node lease read issued at `issued_mono_ms` for a cell `owner`
    /// owns, and cache it when it can route that owner's cells.
    pub(crate) fn observe_node_lease(
        &mut self,
        owner: &str,
        issued_mono_ms: u64,
        now_ms: u64,
        record: NodeLeaseRecord,
    ) -> CachedNodeLease {
        let lease = CachedNodeLease {
            deadline: RemoteLeaseDeadline::observed(
                record.expires_ms,
                issued_mono_ms,
                now_ms.max(self.now_ms),
            ),
            record,
        };
        if lease.record.node == owner
            && lease.deadline.live(self.now_ms, self.now_mono_ms)
            && !lease.record.addr.is_empty()
        {
            self.node_lease_cache
                .insert(lease.record.node.clone(), lease.clone());
        }
        lease
    }

    /// A request just took `cell`'s cached route. In the route's last third,
    /// start its refresh, unless one already ran.
    pub(crate) fn refresh_route_ahead(
        &mut self,
        id: &str,
        cell: &mut Cell,
        effects: &mut Vec<Effect>,
    ) {
        let now_mono_ms = self.now_mono_ms;
        let Phase::Remote {
            cache: RemoteCache::OwnerLease { deadline, refresh },
            ..
        } = &mut cell.phase
        else {
            return;
        };
        if *refresh != RouteRefresh::Idle || !deadline.due_for_refresh(now_mono_ms) {
            return;
        }
        // A held cell's route lapses rather than read a lost record again.
        if self
            .lost_records
            .get(id)
            .is_some_and(|hold| now_mono_ms < hold.due_mono_ms)
        {
            return;
        }
        let op = self.cell_op(id);
        *refresh = RouteRefresh::ReadingOwner { op };
        self.probe(Probe::RouteRefreshStarted);
        effects.push(Effect::ReadOwner {
            op,
            cell: id.to_string(),
        });
    }

    /// The cell whose route still waits on refresh read `op`, consuming its
    /// index entry. A refresh whose route has gone is no longer indexed.
    fn take_route_refresh(&mut self, op: OpId) -> Option<CellId> {
        self.take_cell_op(op, |cell| {
            route_refresh(&cell.phase).and_then(RouteRefresh::op) == Some(op)
        })
    }

    fn set_route_refresh(&mut self, id: &str, refresh: RouteRefresh) {
        let cell = self.cells.get_mut(id).expect("refreshed cell exists");
        *route_refresh_mut(&mut cell.phase).expect("refreshed route stands") = refresh;
    }

    fn spend_route_refresh(&mut self, id: &str) {
        self.probe(Probe::RouteRefreshSpent);
        self.set_route_refresh(id, RouteRefresh::Spent);
    }

    /// A refresh read `own.json`. Only the route's own owner at its own
    /// epoch continues it; anything else is for a cold resolution to settle
    /// once the route lapses.
    pub(crate) fn route_refresh_owner_read(
        &mut self,
        op: OpId,
        now_ms: u64,
        result: Result<Option<OwnerRecord>, Failure>,
        effects: &mut Vec<Effect>,
    ) {
        let Some(id) = self.take_route_refresh(op) else {
            return;
        };
        if matches!(result, Ok(Some(_))) {
            self.forget_lost_record(&id);
        }
        let Phase::Remote { node, epoch, .. } = &self.cells[&id].phase else {
            unreachable!("take_route_refresh checked the phase")
        };
        let unchanged = matches!(&result, Ok(Some(record))
            if record.node.as_deref() == Some(node.as_str()) && record.epoch == *epoch);
        if !unchanged {
            self.spend_route_refresh(&id);
            return;
        }
        let owner = node.clone();
        // A lease as old as the route would extend it straight into its
        // last third, so only a newer one saves the read.
        let fresh = self
            .cached_node_lease(&owner)
            .filter(|lease| !lease.deadline.due_for_refresh(self.now_mono_ms));
        if let Some(lease) = fresh {
            self.extend_route(&id, now_ms, lease);
            return;
        }
        let next = self.cell_op(&id);
        let refresh = RouteRefresh::ReadingLease {
            op: next,
            issued_ms: now_ms,
            issued_mono_ms: self.now_mono_ms,
        };
        self.set_route_refresh(&id, refresh);
        effects.push(Effect::ReadNodeLease {
            op: next,
            cell: id,
            owner,
        });
    }

    /// A refresh read the owner's node lease.
    pub(crate) fn route_refresh_lease_read(
        &mut self,
        op: OpId,
        now_ms: u64,
        result: Result<Option<NodeLeaseRecord>, Failure>,
    ) {
        let Some(id) = self.take_route_refresh(op) else {
            return;
        };
        let Phase::Remote {
            node,
            cache:
                RemoteCache::OwnerLease {
                    refresh:
                        RouteRefresh::ReadingLease {
                            issued_ms,
                            issued_mono_ms,
                            ..
                        },
                    ..
                },
            ..
        } = &self.cells[&id].phase
        else {
            unreachable!("only a lease read is answered as one")
        };
        let (owner, issued_ms, issued_mono_ms) = (node.clone(), *issued_ms, *issued_mono_ms);
        let Ok(Some(record)) = result else {
            self.spend_route_refresh(&id);
            return;
        };
        let lease = self.observe_node_lease(&owner, issued_mono_ms, now_ms, record);
        self.extend_route(&id, issued_ms, lease);
    }

    /// A refresh read outlived its deadline. The route lapses on its own.
    pub(crate) fn route_refresh_expired(&mut self, op: OpId) {
        if let Some(id) = self.take_route_refresh(op) {
            self.spend_route_refresh(&id);
        }
    }

    /// Replace a cell's route with one a refresh proved, by the test a cold
    /// resolution routes on, with a deadline outside its last third.
    fn extend_route(&mut self, id: &str, issued_ms: u64, lease: CachedNodeLease) {
        let Phase::Remote { node, epoch, .. } = &self.cells[id].phase else {
            unreachable!("only a standing route is extended")
        };
        let epoch = *epoch;
        let proved = lease_names_owner(node, issued_ms, &lease.record)
            && lease.record.peer_protocol == self.config.peer_protocol
            && lease.deadline.live(self.now_ms, self.now_mono_ms)
            && !lease.deadline.due_for_refresh(self.now_mono_ms);
        if !proved {
            self.spend_route_refresh(id);
            return;
        }
        self.probe(Probe::RouteRefreshExtended);
        let cell = self.cells.get_mut(id).expect("refreshed cell exists");
        set_phase(
            &mut self.occupied,
            cell,
            owner_route(lease.record, epoch, lease.deadline),
        );
    }
}
