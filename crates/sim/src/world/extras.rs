//! What a run adds when an extra names it (`Extra`, `--extras`): streaming
//! handlers, a node that leaves for good and one that joins, a crash in
//! the calm window, a low monotonic origin, memory that leaves its samples
//! late, and a long tail of cells, a submodule each. A run without an
//! extra draws nothing here: every choice comes from a stream
//! seeded apart from the run's (`Rngs`), and every item is scheduled only
//! when its extra is on.

mod calm_crash;
mod clocks;
mod membership;
mod streams;
mod tail;

use celld_logic::RequestError;

use super::clients::CLIENTS_STOP_BEFORE_END_MS;
use super::{Item, Time, World};
use crate::{Extra, Rng};

pub(super) use membership::Departure;
pub(super) use streams::Stream;

/// The streams the extras draw from while the run goes on, one per extra,
/// each seeded from the run's seed and its extra's salt.
pub(super) struct Rngs {
    stream: Rng,
    scale_in: Rng,
    scale_out: Rng,
    calm: Rng,
    origin: Rng,
    memory: Rng,
    tail: Rng,
}

impl Rngs {
    pub(super) fn new(seed: u64) -> Self {
        Self {
            stream: Extra::Streams.stream(seed),
            scale_in: Extra::ScaleIn.stream(seed),
            scale_out: Extra::ScaleOut.stream(seed),
            calm: Extra::CalmCrash.stream(seed),
            origin: Extra::LowMono.stream(seed),
            memory: Extra::LaggedMemory.stream(seed),
            tail: Extra::ManyCells.stream(seed),
        }
    }
}

impl World {
    pub(super) fn start_extras(&mut self) {
        if self.config.extras.scale_in.is_some() {
            self.after(self.config.chaos_ms, Item::Depart);
        }
        if let Some(join) = self.config.extras.scale_out {
            self.after(join.at_ms, Item::Join);
        }
        if self.config.extras.calm_crash.is_some() {
            self.after(self.config.chaos_ms, Item::CalmCrash);
        }
    }

    /// Whether an extra that acts `after` the fleet settled may act now.
    /// If the fleet settled less than `after` ago, `item` comes again then.
    /// If it settled too late, the act would fall in the probe, which
    /// judges a fleet no fault disturbs, and it never comes: a departed
    /// node's recovery claims hold its log for longer than the probe waits
    /// (swarm 208), and a slow-mono node crashed then fences again and
    /// again (swarm 6677).
    fn calm_window_open(&mut self, after: u64, item: Item) -> bool {
        let due = self.settled_from() + after;
        if self.t < due {
            self.after(due - self.t, item);
            return false;
        }
        self.t < self.config.run_ms()
    }

    /// The nodes an extra may take down in the calm window: up, not
    /// retired and not shutting down.
    fn calm_candidates(&self) -> Vec<usize> {
        (0..self.machines.len())
            .filter(|&n| {
                let m = &self.machines[n];
                m.up() && !m.retired && m.proc().shutdown.is_none()
            })
            .collect()
    }

    // -----------------------------------------------------------------------
    // Failures in a quiet fleet (`quiet-failure`)

    /// Whether a request sent at `sent_at` is in the quiet window: once
    /// the fleet settled, and before the clients stop.
    pub(super) fn quiet_sent(&self, sent_at: Time) -> bool {
        sent_at >= self.settled_from()
            && sent_at + CLIENTS_STOP_BEFORE_END_MS < self.config.run_ms()
    }

    /// The core on `node` refused client request `op` with `error`: the
    /// client hears it (`Outcome::answers`), and the quiet-failure judge
    /// looks at it.
    pub(super) fn refused(&mut self, node: usize, op: u64, error: RequestError) {
        self.op_errors.insert(op, error_kind(error));
        self.judge_quiet_failure(node, op, error);
    }
}

/// A refusal's kind, for `Outcome::answers`.
fn error_kind(error: RequestError) -> &'static str {
    match error {
        RequestError::NodeUnavailable => "NodeUnavailable",
        RequestError::ResolveFailed => "ResolveFailed",
        RequestError::AcquireFailed => "AcquireFailed",
        RequestError::RestoreFailed => "RestoreFailed",
        RequestError::RuntimeFailed => "RuntimeFailed",
        RequestError::PublishFailed => "PublishFailed",
        RequestError::NodeFenced => "NodeFenced",
        RequestError::PeerIncompatible => "PeerIncompatible",
        RequestError::CapacityExhausted => "CapacityExhausted",
        RequestError::DurabilityUnproven => "DurabilityUnproven",
    }
}
