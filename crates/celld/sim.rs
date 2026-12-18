// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! The system DST: the real celld shell, run on moonpool.
//!
//! Everything here builds only with `--cfg celld_internal_tests`, and
//! `docs/testing.md` explains what it models and checks. Shipped code runs
//! unchanged: `crate::asyncrt` answers from the `ProviderExec` of the
//! process being polled, whose providers are moonpool's.
//!
//! - [`io`] is what a node touches outside its process and that moonpool
//!   does not model: the shared bucket, the SQLite fault VFS, and a scripted
//!   cell host that stands in for V8.
//! - [`moonpool`] is what ties a node to moonpool: its wall clock, and the
//!   wire that carries peer and client requests over moonpool's TCP.
//! - `fleet` runs a fleet of real nodes on those, under faults, and checks
//!   what its clients saw and what the bucket went through. `sim/sweep.sh`
//!   sweeps it over many seeds.

#[cfg(test)]
pub(crate) mod ingress;
#[allow(clippy::disallowed_methods)]
pub mod io;
pub mod moonpool;

#[cfg(test)]
mod fleet;
