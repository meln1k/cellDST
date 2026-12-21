//! What the core's integration tests share. Each test crate uses part of it.

#![allow(dead_code)]

pub mod leased;

use celld_logic::*;

/// A node without a required lease, so a test drives routing alone.
pub fn config() -> Config {
    Config {
        max_resident: 2,
        max_activations: 2,
        max_evictions: 1,
        max_releases: 1,
        max_outbound_websockets: 32,
        ownership_on_evict: OwnershipOnEvict::Release,
        require_node_lease: false,
        peer_protocol: 1,
        operation_deadline_ms: Some(15_000),
        owner_log_recovery_backoff_ms: 1_000,
        owner_log_recovery_attempts: 240,
        alarm_resident_ms: 1_000,
        idle_evict_ms: None,
        pressure: pressure::PressureConfig::default(),
    }
}
