//! What the suites share: a pinned swarm seed's configuration as it was
//! when the seed was found.

use celld_sim::{ExtraPlan, SimConfig};

/// What `SimConfig::swarm` drew only after a pinned seed was found, oldest
/// first.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Added {
    SlowStarts,
    PublishFailures,
    ReuseFailures,
    RecoveryLimits,
    BackgroundAlarms,
    LostRecords,
    Condemns,
    DrainGrace,
    StorageFailures,
    AlarmResidency,
    AmbiguousForwards,
    /// Extras (`ExtraPlan`), mixed TTLs and misreported releases.
    Extras,
}

/// A swarm seed's configuration as it was before `added`: without it and
/// everything added since. Each draws from streams of its own, so without
/// them the seed runs exactly as it did when it was found. A new draw is a
/// new last variant, undone here.
pub fn swarm_before(seed: u64, added: Added) -> SimConfig {
    let mut config = SimConfig::swarm(seed);
    if added <= Added::Extras {
        config.extras = ExtraPlan::default();
        config.node_ttl_ms.clear();
        config.faults.misreported_releases = 0.0;
    }
    if added <= Added::SlowStarts {
        config.faults.slow_starts = 0.0;
    }
    if added <= Added::PublishFailures {
        config.faults.publish_failures = 0.0;
    }
    if added <= Added::ReuseFailures {
        config.faults.reuse_failures = 0.0;
    }
    if added <= Added::RecoveryLimits {
        config.log_recovery_attempts = 240;
    }
    if added <= Added::BackgroundAlarms {
        config.background_alarms = 0.0;
    }
    if added <= Added::LostRecords {
        config.faults.lost_records = 0.0;
    }
    if added <= Added::Condemns {
        config.faults.condemns = 0.0;
    }
    if added <= Added::DrainGrace {
        config.drain_grace_ms = 0;
    }
    if added <= Added::StorageFailures {
        config.faults.storage_failures = 0.0;
    }
    if added <= Added::AlarmResidency {
        config.alarm_resident_ms = SimConfig::QUICK_ALARM_RESIDENT_MS;
        config.far_alarms = 0.0;
    }
    if added <= Added::AmbiguousForwards {
        config.faults.ambiguous_forwards = 0.0;
    }
    config
}
