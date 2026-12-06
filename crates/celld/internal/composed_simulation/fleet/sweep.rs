// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! `fleet_sweep`, the sweep a person or a job runs over many seeds, and its
//! brief output.

use super::*;

/// `CELLD_SIM_SEEDS=0..200 cargo test … fleet_sweep -- --ignored` runs a
/// sweep, `CELLD_SIM_MUTATION=early-ack` or `blind-cas` plants a bug in
/// it, `CELLD_SIM_EXTRAS=drain` adds an extra, and `CELLD_SIM_TRACE=1`
/// prints each seed's whole trace.
/// `CELLD_SIM_BRIEF=1` is for a sweep too large to keep every line; see
/// [`brief_sweep`]. A sweep ends with a `NEVER` line per class of thing no
/// seed reached, and `CELLD_SIM_COVERAGE=1` prints every count before them
/// (`coverage.rs`).
#[test]
#[ignore = "a sweep, run on demand"]
fn fleet_sweep() {
    let seeds = std::env::var("CELLD_SIM_SEEDS").unwrap_or_else(|_| "0..20".into());
    let (from, to) = seeds.split_once("..").expect("CELLD_SIM_SEEDS is FROM..TO");
    let (from, to): (u64, u64) = (from.parse().unwrap(), to.parse().unwrap());
    let mutation = std::env::var("CELLD_SIM_MUTATION")
        .ok()
        .map(|name| match name.as_str() {
            "early-ack" => Mutation::EarlyAck,
            "blind-cas" => Mutation::BlindCas,
            "unverified-ack" => Mutation::UnverifiedAck,
            "hide-ltx" => Mutation::HideLtx,
            "eager-handoff-ack" => Mutation::EagerHandoffAck,
            "silent-alarm" => Mutation::SilentAlarm,
            "ungapped-repair" => Mutation::UngappedRepair,
            other => panic!("no mutation {other}"),
        });
    let posture = match std::env::var("CELLD_SIM_POSTURE").as_deref() {
        Ok("fleet") => Posture::Fleet,
        Ok("bucket") | Err(_) => Posture::Bucket,
        Ok(other) => panic!("no posture {other}"),
    };
    let epoch_gc = std::env::var_os("CELLD_SIM_EPOCH_GC").is_some();
    let extras = std::env::var("CELLD_SIM_EXTRAS").unwrap_or_default();
    let options = |seed: u64| NodeOptions {
        posture,
        epoch_gc,
        extras: Extras::parse(&extras, seed),
        planted: None,
    };
    if std::env::var_os("CELLD_SIM_BRIEF").is_some() {
        return brief_sweep(from..to, mutation, options);
    }
    let mut failed = Vec::new();
    let mut swept = coverage::Swept::default();
    for seed in from..to {
        let outcome = run_in(seed, mutation, options(seed));
        swept.add(&outcome.coverage);
        let exits = outcome
            .faults
            .iter()
            .filter(|fault| fault.contains("exited"))
            .count();
        eprintln!(
            "seed {seed}: {} violations, {} acknowledged writes, {} reads, {} faults, {exits} exits, \
             trace {:016x}",
            outcome.violations.len(),
            outcome.acknowledged,
            outcome.reads,
            outcome.faults.len(),
            trace_hash(&outcome.trace),
        );
        for hit in &outcome.watched {
            eprintln!("WATCH seed {seed}: {hit}");
        }
        if !outcome.violations.is_empty() {
            for violation in &outcome.violations {
                eprintln!("FAIL seed {seed}: {violation}");
            }
            failed.push(seed);
        }
        let hit = !outcome.violations.is_empty() || !outcome.watched.is_empty();
        if hit {
            eprintln!("faults of seed {seed}: {:#?}", outcome.faults);
        }
        if std::env::var_os("CELLD_SIM_TRACE").is_some() {
            eprintln!("{}", outcome.trace.join("\n"));
        }
    }
    for line in swept.report(std::env::var_os("CELLD_SIM_COVERAGE").is_some()) {
        eprintln!("{line}");
    }
    assert!(failed.is_empty(), "failing seeds: {failed:?}");
}

/// A hash of a run's whole trace. The same seed, options and binary give
/// the same hash, so a change to the harness that must not change a run
/// keeps it.
fn trace_hash(trace: &[String]) -> u64 {
    use std::hash::{Hash as _, Hasher as _};
    let mut hasher = std::hash::DefaultHasher::new();
    trace.hash(&mut hasher);
    hasher.finish()
}


/// How many findings there are of each kind.
fn kinds_of(findings: &[String]) -> BTreeMap<&str, usize> {
    let mut kinds = BTreeMap::new();
    for finding in findings {
        *kinds.entry(kind_of(finding)).or_default() += 1;
    }
    kinds
}

/// A sweep that prints one line per seed with a finding, and nothing for a
/// clean seed:
///
/// - `HIT seed N: fail[kind=count …] watch[kind=count …] | first failure`
/// - `PANIC seed N: message`, for a run that panicked; the sweep goes on.
/// - `HASH seed N: trace H extras[…]`, for every seed that ran, with
///   `CELLD_SIM_HASHES=1`: a baseline to compare a later binary against.
/// - `PROGRESS …` every 500 seeds and `DONE …` at the end, with the totals
///   and, per kind, how many seeds hit it.
///
/// It fails nothing, so a shard of a large sweep always completes and the
/// lines are its result. Replay a seed it names without `CELLD_SIM_BRIEF`.
fn brief_sweep(
    seeds: std::ops::Range<u64>,
    mutation: Option<Mutation>,
    options: impl Fn(u64) -> NodeOptions,
) {
    let (from, to) = (seeds.start, seeds.end);
    let (mut ran, mut panics, mut acknowledged, mut reads, mut faults) = (0u64, 0u64, 0, 0, 0);
    let mut failing: BTreeMap<String, u64> = BTreeMap::new();
    let mut watching: BTreeMap<String, u64> = BTreeMap::new();
    let mut swept = coverage::Swept::default();
    let totals = |label: &str,
                  ran: u64,
                  panics: u64,
                  counts: (usize, usize, usize),
                  failing: &BTreeMap<String, u64>,
                  watching: &BTreeMap<String, u64>| {
        eprintln!(
            "{label} seeds {from}..{to}: ran {ran}, panics {panics}, acknowledged {}, reads {}, \
             faults {}; fail-seeds {failing:?}; watch-seeds {watching:?}",
            counts.0, counts.1, counts.2
        );
    };
    let hashes = std::env::var_os("CELLD_SIM_HASHES").is_some();
    for seed in seeds {
        let run = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            run_in(seed, mutation, options(seed))
        }));
        ran += 1;
        match run {
            Err(panic) => {
                let message = panic
                    .downcast_ref::<String>()
                    .map(String::as_str)
                    .or_else(|| panic.downcast_ref::<&str>().copied())
                    .unwrap_or("a panic without a message");
                panics += 1;
                eprintln!("PANIC seed {seed}: {message:.400}");
            }
            Ok(outcome) => {
                if hashes {
                    eprintln!(
                        "HASH seed {seed}: trace {:016x} extras[{}]",
                        trace_hash(&outcome.trace),
                        options(seed).extras.names().join(" ")
                    );
                }
                swept.add(&outcome.coverage);
                acknowledged += outcome.acknowledged;
                reads += outcome.reads;
                faults += outcome.faults.len();
                let (fail, watch) = (kinds_of(&outcome.violations), kinds_of(&outcome.watched));
                for kind in fail.keys() {
                    *failing.entry(kind.to_string()).or_default() += 1;
                }
                for kind in watch.keys() {
                    *watching.entry(kind.to_string()).or_default() += 1;
                }
                if !fail.is_empty() || !watch.is_empty() {
                    let list = |kinds: &BTreeMap<&str, usize>| {
                        kinds
                            .iter()
                            .map(|(kind, count)| format!("{kind}={count}"))
                            .collect::<Vec<_>>()
                            .join(" ")
                    };
                    let first = outcome.violations.first().map_or("", String::as_str);
                    eprintln!(
                        "HIT seed {seed}: fail[{}] watch[{}] extras[{}] | {first:.300}",
                        list(&fail),
                        list(&watch),
                        options(seed).extras.names().join(" ")
                    );
                }
            }
        }
        if ran % 500 == 0 {
            let counts = (acknowledged, reads, faults);
            totals("PROGRESS", ran, panics, counts, &failing, &watching);
        }
    }
    for line in swept.report(std::env::var_os("CELLD_SIM_COVERAGE").is_some()) {
        eprintln!("{line}");
    }
    let counts = (acknowledged, reads, faults);
    totals("DONE", ran, panics, counts, &failing, &watching);
}
