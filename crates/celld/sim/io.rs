// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! What a simulated node touches outside its process.

pub mod disk;
pub mod sqlite_fault;
pub mod store;

#[cfg(test)]
pub mod cell_host;
