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
cargo fmt -p celld-logic -p celld-sim -- --check
cargo clippy -p celld-logic -p celld-sim --all-targets --locked -- -D warnings
cargo test -p celld-logic --locked
cargo test -p celld-sim --locked

# The same suite with validation compiled out, as the image build runs it.
cargo test --release -p celld-sim --locked
```

A sweep runs many seeds and prints one line per failing seed (`FAIL`) and
per watched hit (`WATCH`). Build both modes with the `sweep` profile
(`Cargo.toml`), in their own target directories:

```sh
# Validation on.
CARGO_TARGET_DIR=target/sweep cargo build --profile sweep -p celld-sim
# Validation off: no debug assertions, no overflow checks.
CARGO_TARGET_DIR=target/sweep-nodebug CARGO_PROFILE_SWEEP_DEBUG_ASSERTIONS=false \
  CARGO_PROFILE_SWEEP_OVERFLOW_CHECKS=false cargo build --profile sweep -p celld-sim

B=target/sweep/sweep/celld-sim             # or target/sweep-nodebug/...
$B --swarm --seeds 0..1000                 # a quick sweep
seq 0 31 | xargs -P32 -I{} sh -c \
  "$B --swarm --seeds \$(({}*3125))..\$((({}+1)*3125)) > q.{}.txt"  # 100k
$B --swarm --seed 92204 --trace            # replay one seed, event by event
$B --swarm --seeds 0..1000 --coverage      # every phase transition and probe taken
```

A seed is the whole run: the same seed and binary give the same trace hash.
`--swarm` draws each seed's configuration from the seed, every extra,
mixed TTLs and misreported releases included, each in a share of the
seeds; a new workload or fault joins that draw on a stream of its own.
`--extras NAME` forces one on in every seed, to bisect a failure.
`--list-lag MS` is the one fault left opt-in: it breaks **lost-write**.
A 100k sweep takes about five minutes on 32 cores.

## Running the system DST

The system DST runs the real `celld` shell (`Actor::run`, `LtxRepl`, the node
log, `BucketOwnership`, SQLite, the peer routes) on moonpool: each node is a
moonpool process whose runtime, clock, disk, network and random stream are
moonpool's providers, and the shell's code runs unchanged on them. Read
moonpool's book (Parts II to IV and its "Sim Compatibility Checklist")
before changing how a node runs. It lives in `crates/celld/sim/`
(`crates/celld/sim.rs` maps it) and builds only with
`--cfg celld_internal_tests`, in its own target directory. Run it on every
change to `crates/celld` or `crates/ltx`. celld links a V8 that Nix builds
(`nix/README.md`): run cargo for it in `nix develop`, which points cargo at
that V8.

```sh
export RUSTFLAGS='--cfg celld_internal_tests' CARGO_TARGET_DIR=target/internal \
  CARGO_PROFILE_DEV_DEBUG=0
cargo test --locked -p celld --lib                 # the suite
crates/celld/sim/sweep.sh 0 400                    # a sweep, bucket posture
CELLD_SIM_POSTURE=fleet CELLD_SIM_EPOCH_GC=1 \
  crates/celld/sim/sweep.sh 0 400                  # fleet posture, epoch GC on
crates/celld/sim/sweep.sh 0 24 blind-cas           # with a planted bug
CELLD_SIM_POSTURE=fleet CELLD_SIM_EPOCH_GC=1 CELLD_SIM_EXTRAS=swarm \
  crates/celld/sim/sweep.sh 0 400                  # every extra, a subset per seed
CELLD_SIM_EXTRAS=drain \
  crates/celld/sim/sweep.sh 0 400                  # force one on, to bisect:
                                                   # a name, a list, or all
CELLD_SIM_POSTURE=fleet CELLD_SIM_SEEDS=9..10 CELLD_SIM_TRACE=1 \
  cargo test --locked --profile sweep -p celld --lib \
  sim::fleet::sweep::fleet_sweep -- --ignored --nocapture   # replay
```

Sweeps and replays build with the `sweep` profile (`Cargo.toml`): it
optimizes the simulation's whole path and keeps debug assertions on, so a
seed gives the same trace hash as in the dev suite, about six times faster.
It costs a slower cold build and slower rebuilds of `celld`, which is why
the dev profile does not carry it.

A sweep prints `WATCH` per finding and `LOSS` per log epoch a node
declared lost, with the path that declared it (`recovery` or `fold`);
`SWEEP_LOG` keeps the rest: a line per seed with its trace hash, and the
`FAULT` lines of each seed with a finding. Until
a 100k sweep on moonpool is clean, every finding prints as `WATCH`, the
enforced ones too. Replay a **liveness** failure with
`CELLD_SIM_HEAL_MS=600000`: a node that then serves was slow, one that does
not is wedged. A sweep ends with a `NEVER` line per class of what no seed
reached: core effects, events, timers, probes and phases, peer requests and
`hint!` sites (`sim/fleet/coverage.rs`). `CELLD_SIM_COVERAGE=1` prints every
count. A property over an effect, a phase or a probe on a `NEVER` line
passes without testing anything: extend what the fleet generates first, and
check that a sweep reaches it.

Faults come from moonpool's chaos surfaces where moonpool has one
(`run` in `sim/fleet/sweep.rs`): attrition (crashes, wiped machines,
restarts), the CPU model and gray failures, and its network and storage
faults with the **network** and **storage** extras, with the families
celld claims nothing against masked. Their hits stay watched until a 100k
sweep with them is clean. The fleet adds only what moonpool has no surface for
(`sim/fleet/faults.rs`): a pause, a partition from the bucket, a
wall-clock step, and the bucket's own faults (`sim/io/store.rs`). Do not
reimplement in the harness what moonpool provides.

A run draws from moonpool's one random stream; only the choice of extras
and the drain grace come before it, from streams seeded by the seed. What
a run generates beyond its base faults and clients is an *extra* (`Extras`
in `sim/fleet/options.rs`). `CELLD_SIM_EXTRAS=swarm` draws each seed's
subset; every new extra joins that draw, on a stream of its own, so the
three sweeps above cover it without a knob to remember. A new extra draws
nothing from the run's stream while it is off: the trace hash a sweep
prints per seed must not change for seeds without it. Compare the hashes
of a set of seeds in the three configurations before and after. The properties are in
`sim/fleet/judge/checks.rs` (what clients saw) and `sim/fleet/props.rs`
(the bucket's history). The rules for a new check are the core DST's: it
starts watched, and is enforced only with a planted bug (`Mutation` in
`sim/fleet/options.rs`) that it catches, in `every_planted_bug_is_caught`
or a scripted run in `sim/fleet/scenarios.rs`. `docs/testing.md` lists
what the harness does not run.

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
  in `checks/epochs.rs`, or, when it judges the node log or alarms, in
  `checks/fleet.rs` or `checks/alarms.rs`, or, when it reads the fleet's
  state at a moment, in `world/judges.rs` and `world/judges/`. A watched
  kind is a `Watched` variant (`checks/watched.rs`).
- A new property starts as *watched* (`Checker::watch`): it prints but fails
  nothing. Enforce it only once every hit in a 100k sweep traces to the core.
- An enforced check needs a planted bug (`Mutation` in `crates/sim/src/lib.rs`)
  that it catches, listed in `every_planted_bug_is_caught_by_its_check`
  (`crates/sim/tests/planted.rs`).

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
