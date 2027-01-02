//! Scripted runs on moonpool that a planted bug needs and the random fleet
//! seldom draws.
//!
//! A stale owner: n0 serves a cell to a steady writer and keeps its lease
//! throughout. n1's wall clock steps 9.9 s ahead, so it reads n0's 10 s
//! lease as expired and takes the cell, and nothing tells n0. Each gate
//! ends with a fresh read of the owner record, which says the cell is gone,
//! so n0 acknowledges nothing more; with that read stale
//! (`Mutation::UnverifiedAck`) it goes on acknowledging writes the new
//! owner never restores, which `ack-unowned` and `lost-write` see.
//!
//! A pause cannot make this owner: a node that stops past its lease fences
//! on its first timer when it runs again, before any proof completes.
//!
//! A fold that declares a loss: n0 leads a fleet-posture log whose only
//! follower is n1, and serves a steady writer. n0 is cut off from the
//! bucket. Its writes are still proven by n1, and its last ownership read
//! vouches for them while its lease does; once the lease, which it cannot
//! renew, enters its last third, the next gate reads the owner record,
//! fails, and resets the cell with a tail that only n1's fragment holds. Then n1's machine is wiped.
//! Once the partition heals, the restore's fold finds no member with the
//! fragment and no round out, degrades n0's log, declares the epoch's loss
//! (`log/<session>.e<epoch>.loss.json`, cause `fold`), and the cell is
//! served again. The cell is n0's only writer, so nothing else ships to
//! show that n1 lost its fragment: before the fold degraded the log
//! itself, it refused forever, waiting on a shipper still active at that
//! epoch.
//!
//! An all-node restart: the fleet's clients write in the fleet posture,
//! and 12 to 20 s in every node crashes at once with its disk intact, and
//! all come back within a second of each other, as the operator docs'
//! "start every node at once" advises. Each boot's recovery reaches its
//! peers' recovery listeners, which serve seal and tail, so no log epoch is
//! declared lost. The paired control restarts them 1, 6 and 12 s after the
//! crash, the documented ordered restart, and is recorded, not judged.
//!
//! A reused address: n0 and n1 each lead a fleet-posture log whose only
//! follower is the other, and n0 serves a steady writer. Both lose the
//! bucket at once, past their leases, and fence. Each machine's supervisor
//! starts celld again with no `CELLD_NODE`, so each process runs as a new
//! node, `n0.1` and `n1.1`, on the address its predecessor's lease still
//! names. A read of the cell through `n0.1` must first recover n0's log,
//! and its seal request to n1's address reaches `n1.1`, which refuses it as
//! signed for another node and marks the route stale. Once n1's lease is
//! past the recovery's grace, that refusal settles n1's fate as an address
//! nothing answers on would, the recovery declares the bounded loss (cause
//! `recovery`) and the cell is served again. With the refusal unmarked
//! (`Mutation::UnmarkedStaleOwner`), the recovery takes it for n1's answer
//! and refuses to seal for as long as the run lasts.
//!
//! A bad sector: n0 serves a cell to a steady writer, and every read of
//! its database at epoch 1 starts to fail, as behind a latent sector error.
//! The shell reports the failed read, the core resets the cell, and the
//! restore from the bucket serves it again.

use super::clients::Verdict;
use super::judge::{judge, kind_of, Op};
use super::node::{CelldNode, WAKER_TICK_MS};
use super::options::{Extras, Mutation, NodeOptions, Posture};
use super::run::{Bundle, Config, Run};
use super::sweep::{run_budget, simulate, SeedRun};
use crate::sim::io::store::StoreFaults;
use crate::sim::moonpool::clock::world_wall_ms;
use crate::sim::moonpool::wire::{call_cell, Wire};
use async_trait::async_trait;
use axum::http::Method;
use moonpool_sim::Providers as _;
use moonpool_sim::{
    FaultContext, FaultInjector, RandomProvider as _, RebootKind, SimContext, SimTimeProvider,
    SimulationBuilder, SimulationResult, TimeProvider as _, Workload,
};
use std::sync::atomic::Ordering;
use std::time::Duration;

mod all_restart;
mod bad_sector;
mod bundle_gc;
mod fold_loss;
mod next_minute_alarm;
mod reused_address;
mod stale_owner;

const CELL: &str = "do:c0";

/// How many seeds each scenario's test runs.
const SEEDS: u64 = 6;

fn config(options: NodeOptions) -> Config {
    Config {
        options,
        store: StoreFaults::default(),
        fresh_names: false,
    }
}

/// One request to `node`, recorded as the fleet's clients record theirs.
async fn request(
    run: &Run,
    wire: &Wire,
    world: &SimTimeProvider,
    node: &str,
    write: Option<String>,
) -> bool {
    let start_ms = world_wall_ms(world);
    let (method, body) = match &write {
        Some(value) => (Method::POST, value.clone()),
        None => (Method::GET, String::new()),
    };
    let addr_of = |node: &str| run.addr_of(node);
    let answered = call_cell(wire, addr_of, node.to_string(), CELL, &method, &body).await;
    let ok = answered.is_ok();
    run.record_op(
        Op::answered(CELL, write, start_ms, world_wall_ms(world), answered),
        node,
    );
    ok
}

/// Read the cell through `node` until it answers, for up to 20 s, and
/// say whether it did.
async fn read(run: &Run, wire: &Wire, world: &SimTimeProvider, node: &str) -> bool {
    let deadline = world_wall_ms(world) + 20_000;
    loop {
        if request(run, wire, world, node, None).await {
            return true;
        }
        if world_wall_ms(world) >= deadline {
            return false;
        }
        let _ = world.sleep(Duration::from_millis(500)).await;
    }
}
