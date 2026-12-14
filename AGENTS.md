# celld

`crates/logic` owns every decision (`on_event` returns effects);
`crates/celld` only carries effects out. `crates/sim` is the deterministic
simulator (DST) that drives `celld_logic::on_event` under faults and checks
every property in `crates/sim/src/checks.rs` and `checks/`. `docs/testing.md`
explains what it models, what it checks and which core bugs are known.

## Running the DST

Run it on every change to `crates/logic` or `crates/sim`, in both modes. The
two modes find different bugs: with validation on, `State::validate` stops a
run at the first broken invariant; with it off, the run goes on, as it does in
production, and shows what that broken state leads to.

```sh
# The suite, as CI runs it (.github/workflows/sim.yml): debug, validation on.
cargo fmt -p celld-sim -- --check
cargo clippy -p celld-sim --all-targets --locked -- -D warnings
cargo test -p celld-sim --locked

# The same suite with validation compiled out, as the image build runs it.
cargo test --release -p celld-sim --locked
```

A sweep runs many seeds and prints one line per failing seed (`FAIL`) and
per watched hit (`WATCH`). Build both modes optimized, in their own target
directories:

```sh
# Validation on.
CARGO_TARGET_DIR=target/sweep CARGO_PROFILE_DEV_OPT_LEVEL=2 \
  CARGO_PROFILE_DEV_DEBUG=0 cargo build -p celld-sim
# Validation off: no debug assertions, no overflow checks.
CARGO_TARGET_DIR=target/sweep-nodebug CARGO_PROFILE_DEV_OPT_LEVEL=2 \
  CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_DEV_DEBUG_ASSERTIONS=false \
  CARGO_PROFILE_DEV_OVERFLOW_CHECKS=false cargo build -p celld-sim

B=target/sweep/debug/celld-sim             # or target/sweep-nodebug/...
$B --swarm --seeds 0..1000                 # a quick sweep
seq 0 31 | xargs -P32 -I{} sh -c \
  "$B --swarm --seeds \$(({}*3125))..\$((({}+1)*3125)) > q.{}.txt"  # 100k
$B --swarm --seed 92204 --trace            # replay one seed, event by event
$B --swarm --seeds 0..1000 --coverage      # every phase transition and probe taken
```

A seed is the whole run: the same seed and binary give the same trace hash.
`--swarm` draws each seed's configuration from the seed. A 100k sweep takes
about five minutes on 32 cores.

## Running the system DST

The system DST runs the real `celld` shell (`Actor::run`, `LtxRepl`, the node
log, `BucketOwnership`, SQLite) on a simulated runtime, bucket, disk and peer
network. It lives in `crates/celld/sim/` (`crates/celld/sim.rs` maps it)
and builds only with `--cfg celld_internal_tests`, in its own target
directory. Run it on every change to `crates/celld` or `crates/ltx`.
celld links a V8 that Nix builds (`nix/README.md`): run cargo for it in
`nix develop`, which points cargo at that V8.

```sh
export RUSTFLAGS='--cfg celld_internal_tests' CARGO_TARGET_DIR=target/internal \
  CARGO_PROFILE_DEV_DEBUG=0
cargo test --locked -p celld --lib                 # the suite
crates/celld/sim/sweep.sh 0 400                    # a sweep, bucket posture
CELLD_SIM_POSTURE=fleet CELLD_SIM_EPOCH_GC=1 \
  crates/celld/sim/sweep.sh 0 400                  # fleet posture, epoch GC on
crates/celld/sim/sweep.sh 0 24 blind-cas           # with a planted bug
CELLD_SIM_EXTRAS=drain \
  crates/celld/sim/sweep.sh 0 400                  # with an extra: lost-record,
                                                   # drain, alarms, compaction,
                                                   # a list, all or swarm
CELLD_SIM_POSTURE=fleet CELLD_SIM_SEEDS=9..10 CELLD_SIM_TRACE=1 \
  cargo test --locked -p celld --lib \
  sim::fleet::world::sweep::fleet_sweep -- --ignored --nocapture   # replay
```

A sweep prints `FAIL` per violated enforced property and `WATCH` per hit of a
watched one, with the seed's faults. `CELLD_SIM_BRIEF=1` prints one line per
seed with a finding, for sweeps too large to keep. Replay a **liveness**
failure with `CELLD_SIM_HEAL_MS=600000`: a node that then serves was slow,
one that does not is wedged. A sweep ends with a `NEVER` line per class of
what no seed reached: core effects, events, timers, probes and phases, and
peer requests (`sim/fleet/coverage.rs`).
`CELLD_SIM_COVERAGE=1` prints every count. A property over an effect, a
phase or a probe on a `NEVER` line passes without testing anything: extend
what the fleet generates first, and check that a sweep reaches it.

What a run generates beyond its base faults and clients is an *extra*
(`Extras` in `sim/fleet/node.rs`), off unless `CELLD_SIM_EXTRAS` names it. A new
extra draws from a stream of its own and adds nothing to a run it is off
in: the trace hash a sweep prints per seed must not change for seeds
without it. Compare the hashes of a set of seeds in the four configurations
before and after. The properties are in
`sim/fleet/world/checks.rs` (what clients saw) and `props.rs`
(the bucket's history). The rules for a new check are the core DST's: it
starts watched, and is enforced only with a planted bug (`Mutation` in
`sim/fleet/world.rs`) that it catches. `docs/testing.md` lists what the harness does
not run.

## When a change touches the core

- A new `Effect` or `Event`: the simulated shell (`crates/sim/src/world/`)
  must carry the effect out and send the event as production does. The
  shell's match on `Effect` and `coverage::name` are exhaustive, so a new
  variant stops the build until it is modelled. A new `Phase` must also be
  added to `coverage::PHASES`; a test checks that.
- A fix to a rare branch: probe the branch first (`crates/logic/probe.rs`),
  as its own commit, with trace hashes unchanged, and check that a sweep
  takes it.
- Compare a 100k sweep in both modes before and after the change. A new
  failure kind is either a core bug or a simulator bug; trace it with
  `--trace` before calling it either.
- A simulator refactor must not change behavior: the trace hashes of a set
  of seeds must match before and after.

## Adding a check

- Every property lives in `checks.rs`, or, when it judges one core alone,
  in `checks/contract.rs` (its events and effects) or `checks/ledger.rs`
  (its bookkeeping, `State::ledger`), or, when it judges a cell's epochs,
  in `checks/epochs.rs`, or, when it reads the fleet's state at a moment,
  in `world/judges.rs`.
- A new property starts as *watched* (`Checker::watch`): it prints but fails
  nothing. Enforce it only once every hit in a 100k sweep traces to the core.
- An enforced check needs a planted bug (`Mutation` in `crates/sim/src/lib.rs`)
  that it catches, listed in `every_planted_bug_is_caught_by_its_check`.

## Known core bugs

`crates/sim/known-failures.txt` lists every seed known to fail, exactly how,
in each mode: the suite's own configurations, and swarm seeds 0..10000. The
suite and `--known` fail on any other failure, and on a listed seed that no
longer fails as listed. Each listed failure must be a documented core bug:
`KNOWN_CORE_PANICS` and `KNOWN_CORE_KINDS` in `crates/sim/tests/sim.rs`,
described in `docs/testing.md`.

```sh
crates/sim/sweep.sh $B 0 10000      # judge, on every core, as CI does
$B --swarm --seeds 0..10000 --record | rg '^[0-9]+ swarm '         # lines
```

CI (`.github/workflows/sim.yml`) runs that sweep in both modes on every
change to `crates/logic` or `crates/sim`.

A failing suite test prints the lines it needs. Never regenerate the list
blindly: trace every seed whose line changes, and name the bug or the
simulator change behind it in the commit. When a core fix lands, its seeds
stop failing and their lines go, so the suite guards against the bug's
return. Add a new kind or invariant to the two constants only with a traced
seed and a description in `docs/testing.md`.
