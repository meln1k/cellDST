# mixed-ttl-fleet-safe

Gap agent G1 (wildcard W2). Discovery-phase evidence.

## What led to it

The lost-record safety argument (`crates/logic/lost_record.rs:27-45`) compares two windows that come from two different nodes' configurations:

- **The owner's vouching.** An ownership read vouches for outputs for `ownership_proof_max_age_ms` = the owner's `ttl_ms / 2` (`crates/logic/types.rs:352-354`, used at `output_gate.rs:354-355`). It is re-read each renewal, `ttl_ms / 3` apart (`types.rs:337-339`), and a re-read that finds the record gone drops the vouch.
- **The finder's hold.** The finder repairs past the gap `lost_record_hold_ms` = the finder's own `ttl_ms` after its first sighting (`types.rs:359-361`; `lost_record.rs:144, 161`).

The argument ("half a lease after the loss, no node answers on a read from before it… it repairs a whole lease after that") holds only if both use one TTL. The lease record carries no TTL (`NodeLeaseRecord`, `types.rs:208-220`), so a finder cannot use the owner's. Validation accepts any positive `CELLD_TTL_MS` per node (`env_vars.rs:279`, per wildcard W2), and no document requires a uniform TTL. `docs/README.md:615-623` warns about exactly this shape for the v0.7.6 to v0.7.7 upgrade.

Arithmetic, by reading: an owner at To = 10 s and a finder at Tf = 2 s. The owner's last pre-loss read vouches until min(To/2, next re-read) after the loss, which is up to about 3.3 to 5 s. The finder repairs 2 s after its sighting. Between the two, the owner can release an answer on a pre-loss read while the repair has already given the cell a new epoch elsewhere. That is the stale read `answer-after-repair` judges. The draw is unsafe whenever Tf < about To/3 plus the read latency. For the core's existing set {2, 3, 5, 10} s, the pairs (10, 2) and (10, 3) qualify, and (5, 2) is marginal.

Both DSTs use one TTL per run:

- core `Config.ttl_ms`, `crates/sim/src/lib.rs:36, 610`, read per process at `world/process.rs:49`;
- system DST `LEASE_TTL_MS`, `sim/fleet/node.rs:269`.

## Check

**Always**, in the core DST, with the existing enforced checks as judges: `answer-after-repair`, `stale-read`, `lost-write`, `two-writers`. Under a new per-node configuration draw (`Config.node_ttl_ms: Vec<u64>`, from its own stream, off by default so that seeds without it keep their trace), any hit in a seed whose nodes' TTLs differ is **mixed-ttl-unsafe**. The single-TTL excuses (`leased-*`, `stepped`) are computed per node, using the releasing node's own TTL. Starts watched.

## Scenario

The lost-record operator (exists), a live owner that keeps serving (exists), and the new per-node TTL draw (missing). The core DST can also draw a different TTL per restart of the same machine, which is a config roll.

Coverage: a repair past the gap by a finder whose TTL is below a third of the live owner's, with the owner answering on that cell within To/2 of the loss, at least 5 per 300 seeds with the draw.

## Planted bug

With uniform TTLs, `lost_record_hold_ms` returns `ttl_ms / 3`. That is a core change, pinned by a unit test in `checks/`. With the draw on, the check should fire on the existing mixed-TTL path without any plant (expected, not run).

## Relation to existing checks

New configuration dimension. The judges are existing enforced checks.

## From the second evaluation (gap-fill review, 2026-12-28)

- Gap review claim (a), traced: correct by arithmetic, with a narrower precondition (a serving owner the newest LTX does not name) and a wider threshold (`ttl_F < ttl_Y/2` once a refresh fails). It adds the wrong-owner loss consequence (`docs/guarantees.md:172-184`), so `lost-write` fires as well as `answer-after-repair`. Applied to Property, Check and Scenario. Not run, so not `fails today`.
- Core reach (run, swarm 0..299): `LostRecordHeld` 36 seeds, `LostRecordRepaired` 40.

## Open questions


- Should `CELLD_TTL_MS` be documented as fleet-uniform, or should the lease record carry `ttl_ms` so that a finder holds for max(own, owner's)? Carried from wildcard W2; a human answer is likely needed, but it has not been investigated here. The answer decides whether a hit is a docs fix or a core bug.
- Is the window reachable at the core DST's bucket latencies for the {10, 2} pair, and how often is a live Y that the newest LTX does not name present at a past-gap repair? The gap review could not measure the second without a per-node TTL build; it sizes the coverage requirement. Not run: it needs a per-node TTL in `Config`, a code change outside the scope of discovery.
- Should the same per-node draw judge the other cross-node constants, the member-fate grace `max(3·own_ttl, 20 s)` (`node_log.rs:4877`, which judges another node's lease with the judge's own TTL) and `ownership_margin_ms`? Wildcard pass of the gap review, by reading. If yes, the property becomes the general mixed-configuration property and, if rolling TTL changes are supported, deserves P1.

