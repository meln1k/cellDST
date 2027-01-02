//! A fleet of real celld nodes on moonpool, under faults, and the checks on
//! what its clients saw and what the bucket went through.
//!
//! Each node is a moonpool [`Process`](moonpool_sim::Process)
//! ([`node::CelldNode`]) that boots as `main` does, on a runtime
//! (`ProviderExec`) over its process's providers: shipped code spawns,
//! sleeps, reads and writes through moonpool. Its disk is moonpool's, its
//! peers and clients reach it over moonpool's TCP through the shipped
//! `peer_routes`, and moonpool's attrition kills, wipes and reboots it. A
//! node that exits is restarted, as its supervisor would.
//!
//! The clients are one [`Workload`](moonpool_sim::Workload)
//! ([`clients::Clients`]): eight of them append to and read six cells
//! through whichever node they pick, and follow a redirect to the owner.
//! The faults moonpool has no surface for are one
//! [`FaultInjector`](moonpool_sim::FaultInjector) ([`faults::Faults`]): a
//! pause long or short against the lease, a partition from the bucket and a
//! wall-clock step, plus the operator's extras. Then every fault heals, and
//! every node must serve every cell.
//!
//! Each process's core hands its facts (`core_audit`) to the checks as it
//! applies events, through its observer (`node::Watch`), into what the
//! checks judge ([`judge`], [`props`]) and the coverage tally
//! ([`coverage`]); moonpool's kills come back from its timeline ([`audit`]). Each `Mutation` plants a bug that
//! one check must catch. `sweep.rs` runs a seed and sweeps many.

mod audit;
mod clients;
mod core_view;
mod coverage;
mod faults;
mod judge;
mod node;
mod operator;
mod options;
mod props;
mod run;
mod scenarios;
mod shutdown;
mod sweep;
#[cfg(test)]
mod tests;
mod timeline;

use std::sync::{Arc, Mutex};

/// Every core event a node applied, as `node: event`, in order.
type History = Arc<Mutex<Vec<String>>>;

pub(super) const NODES: [&str; 3] = ["n0", "n1", "n2"];
pub(super) const CELLS: [&str; 6] = ["do:c0", "do:c1", "do:c2", "do:c3", "do:c4", "do:c5"];
pub(super) const CLIENTS: usize = 8;
/// Where every node keeps its cells, on its machine's disk.
pub(super) const DATA_DIR: &str = "/data";
/// Virtual time with clients and faults, then with neither.
pub(super) const RUN_MS: u64 = 40_000;
/// Twice the shell's longest wait: a boot whose third recovery attempt
/// failed backs off three lease TTLs (30 s here), and a stale recovery
/// claim and the log's maintenance tick are 30 s too.
const HEAL_MS: u64 = 60_000;

/// How long the fleet runs healed before the liveness check.
/// `CELLD_SIM_HEAL_MS` changes it, to tell a node that is slow to come back
/// from one that never does.
pub(super) fn heal_ms() -> u64 {
    std::env::var("CELLD_SIM_HEAL_MS")
        .ok()
        .and_then(|ms| ms.parse().ok())
        .unwrap_or(HEAL_MS)
}
