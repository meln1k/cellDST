//! How a request reaches a node ([`Via`]), why a forward comes back
//! without running ([`Bounce`]), and what the ingress does then
//! ([`RouteRetry`]).

use celld_logic::routing::{Attempt, Dispatcher};
use celld_logic::Epoch;

use super::super::{Time, OPERATION_DEADLINE_MS};

/// How long the ingress paces a retry after a capacity candidate refused.
const CAPACITY_REFUSED_WAIT_MS: u64 = 25;

/// Why a forward came back without running.
#[derive(Clone, Copy, Debug)]
pub(in crate::world) enum Bounce {
    /// The peer answered `409 stale route`: it does not own the cell, or,
    /// asked to take an unowned cell, has no room.
    Stale,
    /// No process was listening: the connection was never established.
    Unreachable,
    /// The connection broke after the peer admitted the request: its
    /// handler may have run (`Faults::ambiguous_forwards`).
    Ambiguous,
}

/// How a request reached the node it is on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::world) enum Via {
    /// From its client, through the load balancer.
    Client,
    /// Forwarded by the ingress to the cell's owner at this epoch.
    Owner(Epoch),
    /// Forwarded by the ingress to a peer with room, to take an unowned
    /// cell. The peer must refuse at once if it has none.
    Capacity,
}

impl Via {
    /// The route a forward follows. Epoch zero names a capacity candidate,
    /// not an owner, as it does in the core's `Route::Remote`.
    pub(super) fn forward(epoch: Epoch) -> Self {
        match epoch {
            0 => Via::Capacity,
            epoch => Via::Owner(epoch),
        }
    }
}

/// The ingress's retry state for one request: `RemoteRouteRetry` in
/// `crates/celld/main.rs`. It keeps the shared one-retry budget, but does
/// not spend that retry on an owner a peer already rejected. Instead it
/// waits, with backoff, for the route to change.
pub(super) struct RouteRetry {
    dispatcher: Dispatcher,
    /// The `(node, epoch)` route the budget belongs to.
    pub(super) generation: Option<(String, Epoch)>,
    blocked: bool,
    deadline: Time,
    next_wait_ms: u64,
}

impl RouteRetry {
    const INITIAL_WAIT_MS: u64 = 10;
    const MAX_WAIT_MS: u64 = 250;

    pub(super) fn new(now: Time) -> Self {
        Self {
            dispatcher: Dispatcher::default(),
            generation: None,
            blocked: false,
            deadline: now + OPERATION_DEADLINE_MS,
            next_wait_ms: Self::INITIAL_WAIT_MS,
        }
    }

    /// True when this route is already known not to be usable. A new route
    /// gets a fresh budget.
    pub(super) fn observe(&mut self, node: &str, epoch: Epoch) -> bool {
        let changed = self
            .generation
            .as_ref()
            .is_none_or(|(n, e)| n != node || *e != epoch);
        if changed {
            self.generation = Some((node.to_string(), epoch));
            self.blocked = false;
            self.dispatcher = Dispatcher::default();
            self.next_wait_ms = Self::INITIAL_WAIT_MS;
        }
        self.blocked
    }

    /// A forward on the current route came back without running: how long
    /// to wait before resolving again, or `None` to give up. Production's
    /// `RemoteRouteRetry::failed` and `wait`, plus the capacity refusal
    /// that `dispatch_do_call` handles before them.
    pub(super) fn failed(&mut self, why: Bounce, now: Time) -> Option<u64> {
        let (_, epoch) = self.generation.as_ref().expect("a route was tried");
        match (why, Via::forward(*epoch)) {
            // A capacity candidate's refusal spends no budget and has no
            // deadline: invalidate, pace, retry.
            (Bounce::Stale, Via::Capacity) => Some(CAPACITY_REFUSED_WAIT_MS),
            // The owner said it is not the owner. Spend the one retry, and
            // do not send to that same route again until it changes.
            (Bounce::Stale, _) => {
                if !self.dispatcher.redispatch(Attempt::NotOwner) {
                    return None;
                }
                self.blocked = true;
                self.wait(now)
            }
            // Nobody listened, so nothing ran: one retry, at once.
            (Bounce::Unreachable, _) => self
                .dispatcher
                .redispatch(Attempt::NeverConnected)
                .then_some(0),
            // It may have run: never again.
            (Bounce::Ambiguous, _) => self.dispatcher.redispatch(Attempt::Ambiguous).then_some(0),
        }
    }

    /// How long to wait before resolving again, or `None` once the
    /// deadline has passed.
    pub(super) fn wait(&mut self, now: Time) -> Option<u64> {
        let remaining = self.deadline.saturating_sub(now);
        if remaining == 0 {
            return None;
        }
        let wait = remaining.min(self.next_wait_ms);
        self.next_wait_ms = (self.next_wait_ms * 2).min(Self::MAX_WAIT_MS);
        Some(wait)
    }
}
