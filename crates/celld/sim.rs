// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! The system DST: the real celld shell, run on simulated I/O.
//!
//! Everything here builds only with `--cfg celld_internal_tests`, and
//! `docs/testing.md` explains what it models and checks.
//!
//! - `asyncrt.rs` is the simulated runtime: tasks, timers, clocks, seeded
//!   randomness and the file system on virtual time. It replaces
//!   `crate::asyncrt` under the flag (see `lib.rs`), so production code runs
//!   on it unchanged.
//! - [`io`] is what a node touches outside its process: the shared bucket,
//!   each node's disk, the SQLite fault VFS, and a scripted cell host that
//!   stands in for V8.
//! - `fleet` runs a fleet of real actors on those, under faults, and checks
//!   what its clients saw and what the bucket went through. `sim/sweep.sh`
//!   sweeps it over many seeds.
//! - `hooks/` holds the test seams that must sit inside a production module;
//!   each is included by that module (`include!("sim/hooks/<module>.rs")`).

#[allow(clippy::disallowed_methods)]
pub mod io;

#[cfg(test)]
mod fleet;
