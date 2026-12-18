//! A simulated node's wall clock.

#[cfg(test)]
use crate::asyncrt::WallClock;
use moonpool_sim::TimeProvider as _;
#[cfg(test)]
use std::sync::atomic::{AtomicI64, Ordering};
#[cfg(test)]
use std::sync::Arc;

/// Where every simulated wall clock starts, in milliseconds after the Unix
/// epoch (January 2027): far from zero, so no reading underflows.
pub const WALL_EPOCH_MS: i64 = 1_800_000_000_000;

/// The simulation's own wall clock, which no node's offset skews: the time
/// a shared service such as the bucket stamps on what it stores.
pub(crate) fn world_wall_ms(time: &moonpool_sim::SimTimeProvider) -> i64 {
    WALL_EPOCH_MS.saturating_add(time.now().as_millis() as i64)
}

/// World time plus the node's offset. The offset belongs to the machine,
/// so a step outlives the process that saw it, as a host clock's does.
/// World time, not the process's drifting clock, so a reboot never moves
/// the wall clock.
#[cfg(test)]
pub(crate) struct WorldWallClock {
    time: moonpool_sim::SimTimeProvider,
    machine: Arc<MachineClock>,
}

/// What a machine's wall clock keeps across its processes: its offset from
/// world time, which a step moves, and the highest reading taken on it.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct MachineClock {
    pub(crate) offset_ms: AtomicI64,
    seen_ms: AtomicI64,
}

#[cfg(test)]
impl MachineClock {
    /// The highest reading any process on the machine has taken: how far
    /// its clock has shown time to be, whatever a later step did.
    pub(crate) fn seen_ms(&self) -> i64 {
        self.seen_ms.load(Ordering::SeqCst)
    }
}

#[cfg(test)]
impl WorldWallClock {
    pub(crate) fn new(world: moonpool_sim::WeakSimWorld, machine: Arc<MachineClock>) -> Self {
        Self {
            time: moonpool_sim::SimTimeProvider::new(world),
            machine,
        }
    }
}

#[cfg(test)]
impl WallClock for WorldWallClock {
    fn wall_ms(&self) -> i64 {
        let ms =
            world_wall_ms(&self.time).saturating_add(self.machine.offset_ms.load(Ordering::SeqCst));
        self.machine.seen_ms.fetch_max(ms, Ordering::SeqCst);
        ms
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A step moves one machine's clock and outlives the clock that saw
    /// it; world time moves every clock alike.
    #[test]
    fn a_step_moves_one_machine_and_outlives_its_process() {
        let mut world = moonpool_sim::SimWorld::new();
        let machine = Arc::new(MachineClock::default());
        let stepped = WorldWallClock::new(world.downgrade(), machine.clone());
        let other = WorldWallClock::new(world.downgrade(), Arc::default());
        let sleep = moonpool_sim::SimTimeProvider::new(world.downgrade());
        world.block_on(0, async move {
            let _ = sleep.sleep(std::time::Duration::from_millis(40)).await;
        });
        assert_eq!(stepped.wall_ms(), WALL_EPOCH_MS + 40);
        machine.offset_ms.fetch_add(-2_000, Ordering::SeqCst);
        let rebooted = WorldWallClock::new(world.downgrade(), machine.clone());
        assert_eq!(other.wall_ms(), WALL_EPOCH_MS + 40);
        assert_eq!(stepped.wall_ms(), WALL_EPOCH_MS + 40 - 2_000);
        assert_eq!(rebooted.wall_ms(), stepped.wall_ms());
        // The machine's clock has shown 40 ms, which the step does not undo.
        assert_eq!(machine.seen_ms(), WALL_EPOCH_MS + 40);
    }
}
