//! The system DST on moonpool, `crate::sim::moonpool`.
//!
//! Each node is a moonpool process whose runtime comes from its provider
//! bundle, so shipped code spawns, sleeps, reads and writes through
//! moonpool, and the runner's faults reach it. This module holds what the
//! bundle adds to moonpool's own providers.
//!
//! - [`clock`] is a node's wall clock: world time plus an offset a fault
//!   steps.
//! - [`wire`] carries peer and client requests over moonpool's simulated
//!   TCP. Peers send the real signed bytes, and a node answers them with
//!   the shipped peer routes.
//!
//! The bucket's moonpool link is `WorldLink`, beside the bucket in
//! `io/store.rs`.

pub(crate) mod clock;
#[cfg(test)]
pub(crate) mod wire;
