//! What the suites share: a pinned swarm seed's configuration as it was
//! when the seed was found, and the crashing, pausing fleet. Each suite
//! uses some of it.

#![allow(dead_code)]

use celld_sim::{ExtraPlan, Faults, SimConfig};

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

/// The crashing fleet, whose processes also pause past their leases:
/// fresh ownership reads must refuse outputs from a superseded owner,
/// and reset must retire any in-flight alarm.
pub fn crashing_and_pausing() -> SimConfig {
    let base = SimConfig::crashing(6.0);
    SimConfig {
        websocket_probability: 0.0,
        faults: Faults {
            pauses: 6.0,
            max_pause_ms: 2 * base.ttl_ms,
            suspend_probability: 0.3,
            ..base.faults.clone()
        },
        ..base
    }
}
