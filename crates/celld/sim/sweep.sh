#!/usr/bin/env bash
# Sweep the system DST fleet over seeds FROM..TO on every core.
#
#   crates/celld/sim/sweep.sh 0 200 [mutation]
#
# Prints one line per finding (WATCH; every finding is watched until a 100k
# sweep on moonpool is clean) and per declared log loss (LOSS), then the
# totals, then per class what no seed reached (NEVER; see
# sim/fleet/coverage.rs). CELLD_SIM_COVERAGE=1 prints every count
# first, as COVER<tab>class<tab>name<tab>seeds<tab>times. Replay one seed
# with its whole trace:
#
#   CELLD_SIM_SEEDS=N..N+1 CELLD_SIM_TRACE=1 cargo test -p celld --lib \
#     sim::fleet::sweep::fleet_sweep -- --ignored --nocapture
set -euo pipefail
from=$1 to=$2 mutation=${3:-}
export RUSTFLAGS='--cfg celld_internal_tests' CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-target/internal}
export CARGO_PROFILE_DEV_DEBUG=0
binary=$(cargo test --locked -p celld --lib --no-run --message-format=json 2>/dev/null |
  jq -r 'select(.profile.test == true and .target.name == "celld") | .executable' | tail -1)
jobs=$(nproc)
out=$(mktemp -d)
# The lib test binary has no #[global_allocator], so every Rust allocation
# goes through glibc (production links jemalloc). Keep glibc from trimming
# the heap top and from mapping large buffers on each use; a seed's run
# allocates and frees the same sizes over and over.
tunables=glibc.malloc.trim_threshold=536870912:glibc.malloc.mmap_threshold=67108864
step=$(( (to - from + jobs - 1) / jobs ))
for job in $(seq 0 $((jobs - 1))); do
  lo=$((from + job * step)) hi=$((from + (job + 1) * step))
  ((hi > to)) && hi=$to
  ((lo >= hi)) && continue
  env GLIBC_TUNABLES=$tunables CELLD_SIM_SEEDS="$lo..$hi" CELLD_SIM_COVERAGE=1 ${mutation:+CELLD_SIM_MUTATION=$mutation} \
    "$binary" --ignored --exact sim::fleet::sweep::fleet_sweep --nocapture \
    >"$out/$job.txt" 2>&1 &
done
wait || true
cat "$out"/*.txt | grep -E '^(WATCH|LOSS) ' | sort -t' ' -k3n || true
echo "seeds: $(cat "$out"/*.txt | grep -c '^seed ')," \
  "with a finding: $(cat "$out"/*.txt | grep '^WATCH ' | awk '{print $3}' | sort -u | wc -l)," \
  "watched kinds: $(cat "$out"/*.txt | grep '^WATCH ' | awk '{print $4}' | sort | uniq -c | tr '\n' ' ')"
# Each shard counts its own seeds, so the shards' counts add up.
cat "$out"/*.txt | awk -F'\t' -v OFS='\t' '
  $1 == "COVER" { key = $2 OFS $3; seeds[key] += $4; times[key] += $5 }
  END { for (key in seeds) print "COVER", key, seeds[key], times[key] }' | sort >"$out/cover"
[[ -n ${CELLD_SIM_COVERAGE:-} ]] && cat "$out/cover"
awk -F'\t' '
  $2 != "bucket" { never[$2] = never[$2] ($4 == 0 ? " " $3 : "") }
  END { for (class in never) print "NEVER " class ":" never[class] }' "$out/cover" | sort
cat "$out"/*.txt >"${SWEEP_LOG:-/dev/null}"
rm -rf "$out"
