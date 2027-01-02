//! The fleet's clients, as one moonpool workload: they append to and read
//! cells through whichever node they pick, then, once the faults heal,
//! check that every node serves every cell.

use super::judge::{judge, FleetRun, Op};
use super::node::ttl_of;
use super::options::{Extras, NodeOptions};
use super::run::{Bundle, Config, Disk, Run};
use super::timeline::Outstanding;
use super::{heal_ms, CELLS, CLIENTS, DATA_DIR, NODES, RUN_MS};
use crate::sim::moonpool::clock::world_wall_ms;
use crate::sim::moonpool::wire::{call_cell, Wire};
use async_trait::async_trait;
use axum::http::Method;
use moonpool_sim::Providers as _;
use moonpool_sim::{
    RandomProvider as _, SimContext, SimStorageProvider, SimTimeProvider, SimulationResult,
    StorageProvider as _, TimeProvider as _, WeakSimWorld, Workload,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Where a run's verdict goes, for the sweep that asked for it.
pub(super) type Verdict = Arc<Mutex<Option<FleetRun>>>;

pub(super) struct Clients {
    pub(super) config: Config,
    pub(super) verdict: Verdict,
}

/// A client's view of the world: the wire, the world's clock, and the
/// world itself, whose machines' disks it lists at the end.
#[derive(Clone)]
struct Client {
    run: Run,
    wire: Wire,
    world: SimTimeProvider,
    sim: WeakSimWorld,
    random: moonpool_sim::SimRandomProvider,
}

impl Client {
    fn wall_ms(&self) -> i64 {
        world_wall_ms(&self.world)
    }

    async fn sleep_ms(&self, ms: u64) {
        let _ = self.world.sleep(Duration::from_millis(ms)).await;
    }

    async fn request(
        &self,
        node: String,
        cell: &str,
        method: &Method,
        body: &str,
    ) -> Result<(String, String, u64), String> {
        let addr_of = |node: &str| self.run.addr_of(node);
        call_cell(&self.wire, addr_of, node, cell, method, body).await
    }

    /// Think, pick a cell and a node, append or read, record it. With
    /// alarms, a fifth of the writes also arm the cell's alarm, for up to
    /// eight seconds later. With far alarms, a tenth of those are due past
    /// year 9999 instead.
    async fn work(self, index: usize, extras: Extras, stop: Arc<AtomicBool>) {
        let mut writes = 0;
        while !stop.load(Ordering::SeqCst) {
            self.sleep_ms(self.random.random_range(20..200)).await;
            let cell = CELLS[self.random.random_range(0..CELLS.len())];
            let node = NODES[self.random.random_range(0..NODES.len())].to_string();
            let write = self.random.random_bool(0.7).then(|| {
                writes += 1;
                format!("k{index}.{writes}")
            });
            let start_ms = self.wall_ms();
            let mut arm_at = (extras.alarms && write.is_some() && self.random.random_bool(0.2))
                .then(|| start_ms + self.random.random_range(500..8_000_i64));
            // The first minute of year 10000 and the largest JavaScript `Date`.
            if let Some(at_ms) = arm_at.as_mut().filter(|_| extras.far_alarms) {
                if self.random.random_bool(0.1) {
                    *at_ms = [253_402_300_800_000, 8_640_000_000_000_000]
                        [self.random.random_range(0..2_usize)];
                }
            }
            let (method, body) = match (&write, arm_at) {
                (Some(value), Some(at_ms)) => (Method::PUT, format!("{value}@{at_ms}")),
                (Some(value), None) => (Method::POST, value.clone()),
                (None, _) => (Method::GET, String::new()),
            };
            if let (Some(value), Some(at_ms)) = (&write, arm_at) {
                self.run.arm(cell, value.clone(), at_ms);
            }
            let asked = node.clone();
            let outstanding = Outstanding {
                cell,
                node: asked.clone(),
                since_ms: start_ms,
            };
            self.run.outstanding(index, Some(outstanding));
            let answered = self.request(node, cell, &method, &body).await;
            let end_ms = self.wall_ms();
            self.run.outstanding(index, None);
            (self.run).record_op(
                Op::answered(cell, write, start_ms, end_ms, answered),
                &asked,
            );
        }
    }

    /// The scale extra: 5 to 20 s in, one node leaves for good (moonpool
    /// retires its process), and 10 to 30 s later a node of a new name
    /// joins (moonpool spawns one, `n3`). Only a workload changes the
    /// deployment. A node that is down when its time comes is tried again
    /// a second later.
    async fn scale(&self, ctx: &SimContext<Bundle>) {
        self.sleep_ms(self.random.random_range(5_000..20_000)).await;
        let departed = loop {
            let node = NODES[self.random.random_range(0..NODES.len())];
            let ip = (self.run.addr_of(node))
                .and_then(|addr| addr.split(':').next().map(str::to_string));
            if let Some(ip) = ip {
                if ctx.deployment().retire(&ip).is_ok() {
                    break node;
                }
            }
            self.sleep_ms(1_000).await;
        };
        self.run.depart(departed, self.wall_ms());
        self.sleep_ms(self.random.random_range(10_000..30_000))
            .await;
        match ctx.deployment().spawn("celld") {
            Ok(ip) => {
                self.run.note(format!("scale: a new node joins at {ip}"));
                self.run.tally_fault("join");
            }
            Err(error) => self.run.note(format!("scale: no node joins: {error}")),
        }
    }

    /// Liveness: once the faults heal, each node serves each cell; a node
    /// that left for good is not asked. The stall extra's held listing is a
    /// call without its timeout that no heal ends: its node gets its 20 s
    /// from the end of the hold and the boot ladder's longest backoff after
    /// it, three of its TTLs (`node_boot::recover_predecessor`).
    async fn check_liveness(&self, options: &NodeOptions) {
        for node in NODES {
            if self.run.departed(node) {
                continue;
            }
            let stall_ends = (self.run.store().stall_ends(node))
                .map_or(i64::MIN, |end_ms| end_ms + 3 * ttl_of(options, node) as i64);
            for cell in CELLS {
                let start_ms = self.wall_ms();
                let deadline = start_ms.max(stall_ends) + 20_000;
                let served = loop {
                    let answer = self.request(node.to_string(), cell, &Method::GET, "").await;
                    if answer.is_ok() || self.wall_ms() >= deadline {
                        break answer;
                    }
                    self.sleep_ms(500).await;
                };
                if let Err(error) = &served {
                    self.run.violation(format!(
                        "liveness: {node} never served {cell} after healing: {error}"
                    ));
                }
                let end_ms = self.wall_ms();
                (self.run).record_op(Op::answered(cell, None, start_ms, end_ms, served), node);
            }
        }
    }

    /// List every file under each machine's data directory, for the checks
    /// of what a node keeps on its disk (`props/disk.rs`).
    async fn list_disks(&self) {
        for (node, ip) in self.run.machines() {
            let disk = SimStorageProvider::new(self.sim.clone(), ip);
            let at_ms = self.wall_ms();
            let mut files = Vec::new();
            let mut dirs = vec![DATA_DIR.to_string()];
            while let Some(dir) = dirs.pop() {
                for name in disk.list_dir(&dir).await.unwrap_or_default() {
                    let path = format!("{dir}/{name}");
                    match disk.metadata(&path).await {
                        Ok(metadata) if metadata.is_dir => dirs.push(path),
                        Ok(_) => files.push(path[DATA_DIR.len() + 1..].to_string()),
                        Err(_) => {}
                    }
                }
            }
            files.sort();
            self.run.listed(Disk { node, at_ms, files });
        }
    }
}

#[async_trait]
impl Workload<Bundle> for Clients {
    fn name(&self) -> &'static str {
        "clients"
    }

    async fn run(&mut self, ctx: &SimContext<Bundle>) -> SimulationResult<()> {
        let bundle = ctx.providers();
        let client = Client {
            run: Run::shared(ctx.state(), &self.config),
            wire: Wire {
                net: bundle.providers.network().clone(),
                time: bundle.providers.time().clone(),
            },
            world: SimTimeProvider::new(bundle.world.clone()),
            sim: bundle.world.clone(),
            random: bundle.providers.random().clone(),
        };
        let stop = Arc::new(AtomicBool::new(false));
        let clients = (0..CLIENTS).map(|index| {
            client
                .clone()
                .work(index, self.config.options.extras, stop.clone())
        });
        let timer = async {
            client.sleep_ms(RUN_MS).await;
            stop.store(true, Ordering::SeqCst);
        };
        let scale = async {
            if self.config.options.extras.scale {
                client.scale(ctx).await;
            }
        };
        futures_util::future::join3(futures_util::future::join_all(clients), timer, scale).await;
        // The faults heal as the chaos window closes, at `RUN_MS`, and the
        // fleet runs healed until `RUN_MS + heal_ms()`, as the old one does.
        let now_ms = client.world.now().as_millis() as u64;
        client
            .sleep_ms((RUN_MS + heal_ms()).saturating_sub(now_ms))
            .await;
        client.check_liveness(&self.config.options).await;
        // A faulty disk fails or hangs a listing, and the checks of local
        // files do not judge such runs.
        let extras = self.config.options.extras;
        if !extras.storage && !extras.hang {
            client.list_disks().await;
        }
        client.run.end();
        Ok(())
    }

    async fn check(&mut self, ctx: &SimContext<Bundle>) -> SimulationResult<()> {
        let run = Run::shared(ctx.state(), &self.config);
        run.catch_up(ctx.observability());
        *self.verdict.lock().unwrap() = Some(judge(run.record(), self.config.options));
        Ok(())
    }
}
