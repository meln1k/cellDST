// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Points the harness slots at the in-tree harness.
//!
//! A build with `--cfg celld_internal_tests` includes harness files through
//! `include!(env!("CELLD_INTERNAL_…"))` and `include!(env!("CELLD_CONFORMANCE_…"))`.
//! Each slot reads `internal/<name>.rs` or `conformance/<name>.rs`, where
//! `<name>` is the slot's suffix in lower case. A slot listed in [`ABSENT`]
//! has no harness yet and reads an empty file. Any other missing file, an
//! [`ABSENT`] slot that has a file, and a harness file that no slot names
//! fail the build, so a misspelled name cannot drop a module in silence. A
//! slot already set in the environment is left alone, so an external
//! harness still takes precedence. Other builds skip all of it.

// The build script runs on the build host, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

use std::io::Write as _;
use std::path::{Path, PathBuf};

/// One `cargo:` directive. `println!` is forbidden crate-wide.
macro_rules! cargo {
    ($($arg:tt)*) => {
        writeln!(std::io::stdout(), $($arg)*).expect("write a cargo directive")
    };
}

/// The slots whose harness is not in the tree: each compiles to an empty
/// module. Remove a slot from here when its file lands.
const ABSENT: &[&str] = &[
    "CELLD_CONFORMANCE_CORE_LOOP_TESTS",
    "CELLD_CONFORMANCE_FACET_FAILURE_TESTS",
    "CELLD_CONFORMANCE_MAIN_DURABILITY_TESTS",
    "CELLD_CONFORMANCE_O3_ORACLE_TESTS",
    "CELLD_CONFORMANCE_PEER_TUNNEL_TESTS",
    "CELLD_CONFORMANCE_SOCKET_CANCEL_TESTS",
    "CELLD_CONFORMANCE_WORLD_COVERAGE_TESTS",
    "CELLD_CONFORMANCE_WORLD_S1_TESTS",
    "CELLD_CONFORMANCE_WORLD_S2_TESTS",
    "CELLD_CONFORMANCE_WORLD_S3_TESTS",
    "CELLD_CONFORMANCE_WORLD_S5A_TESTS",
    "CELLD_CONFORMANCE_WORLD_S5B_TESTS",
    "CELLD_CONFORMANCE_WORLD_S5C_TESTS",
    "CELLD_CONFORMANCE_WORLD_TESTS",
    "CELLD_INTERNAL_ASSETS_TESTS",
    "CELLD_INTERNAL_BUCKET_TESTS",
    "CELLD_INTERNAL_CLI_OUTPUT_TESTS",
    "CELLD_INTERNAL_DEPLOY_TESTS",
    "CELLD_INTERNAL_DEV_TESTS",
    "CELLD_INTERNAL_FLEET_TESTS",
    "CELLD_INTERNAL_INPUT_GATE_TESTS",
    "CELLD_INTERNAL_KV_CLI_TESTS",
    "CELLD_INTERNAL_LOCAL_STORE_TESTS",
    "CELLD_INTERNAL_MACHINE_TESTS",
    "CELLD_INTERNAL_MEMORY_TESTS",
    "CELLD_INTERNAL_OWNERSHIP_STORE_TESTS",
    "CELLD_INTERNAL_PYTHON_DEPLOY_TESTS",
    "CELLD_INTERNAL_SIMULATION_REPRODUCTION",
    "CELLD_INTERNAL_STORAGE_OBSERVERS",
    "CELLD_INTERNAL_TELEMETRY_TESTS",
    "CELLD_INTERNAL_TOKEN_PROBE",
    "CELLD_INTERNAL_WEBSOCKET_TESTS",
];

fn main() {
    cargo!("cargo:rerun-if-changed=build.rs");
    if std::env::var_os("CARGO_CFG_CELLD_INTERNAL_TESTS").is_none() {
        return;
    }
    let root = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap());
    // The slots come from the sources and the files from the harness
    // directories, so any change in the crate can move one.
    cargo!("cargo:rerun-if-changed=.");
    let empty = root.join("internal/empty.rs");
    let mut slots = Vec::new();
    collect_slots(&root, &mut slots);
    slots.sort();
    slots.dedup();
    let mut named = vec![empty.clone()];
    for slot in &slots {
        cargo!("cargo:rerun-if-env-changed={slot}");
        let (dir, suffix) = match slot.strip_prefix("CELLD_INTERNAL_") {
            Some(suffix) => ("internal", suffix),
            None => ("conformance", &slot["CELLD_CONFORMANCE_".len()..]),
        };
        let file = root.join(dir).join(format!("{}.rs", suffix.to_lowercase()));
        named.push(file.clone());
        if std::env::var_os(slot).is_some() {
            continue;
        }
        let path = match (file.exists(), ABSENT.contains(&slot.as_str())) {
            (true, false) => file,
            (false, true) => empty.clone(),
            (false, false) => panic!("{slot} has no harness file {}", file.display()),
            (true, true) => panic!("{slot} has {}; remove it from ABSENT", file.display()),
        };
        cargo!("cargo:rustc-env={slot}={}", path.display());
    }
    for absent in ABSENT {
        assert!(
            slots.iter().any(|slot| slot == absent),
            "{absent} in ABSENT names no slot"
        );
    }
    for dir in ["internal", "conformance"] {
        for entry in std::fs::read_dir(root.join(dir)).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().is_some_and(|ext| ext == "rs") && !named.contains(&path) {
                panic!("{} is named by no harness slot", path.display());
            }
        }
    }
}

/// Every `env!("CELLD_INTERNAL_…")` or `env!("CELLD_CONFORMANCE_…")` named in
/// the crate's sources, outside the harness directories.
fn collect_slots(dir: &Path, slots: &mut Vec<String>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy();
        if path.is_dir() {
            if !matches!(&*name, "internal" | "conformance" | "target") {
                collect_slots(&path, slots);
            }
            continue;
        }
        // This file names the slot pattern in its own docs.
        if !name.ends_with(".rs")
            || (dir == Path::new(env!("CARGO_MANIFEST_DIR")) && name == "build.rs")
        {
            continue;
        }
        let source = std::fs::read_to_string(&path).unwrap();
        for prefix in ["env!(\"CELLD_INTERNAL_", "env!(\"CELLD_CONFORMANCE_"] {
            for (start, _) in source.match_indices(prefix) {
                let rest = &source[start + "env!(\"".len()..];
                if let Some(end) = rest.find('"') {
                    slots.push(rest[..end].to_string());
                }
            }
        }
    }
}
