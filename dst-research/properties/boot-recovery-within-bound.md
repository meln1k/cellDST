# boot-recovery-within-bound

From gap agent G2 (coverage-balance G2, and G12's V12 half).

## What led to it

- `crates/celld/node_boot.rs:141-196` (`recover_predecessor`). It makes up to 4 attempts of `recover_self`, each bounded at 15 min, with a sleep of `max(ttl, 1 s) × attempt` between attempts. After the 4th failure it returns "refused to install a lease over an unrecovered predecessor log", which is fatal for the boot.
- The comment says the ladder "waits out the predecessor's own lease, because the fence recheck refuses a live lease".
- A boot also waits behind a peer's live recovery claim and takes it over once its heartbeat is stale (30 s, V12).
- In the system DST, attrition restarts a node 0.5-15 s after a crash, below the 10 s TTL, so the live-predecessor refusal is reachable there (by reading).
- In the core DST, a restart always comes at least one TTL after the crash (`world/faults.rs:334-348`, per coverage-balance F5), so the live-predecessor path never runs there.
- The `LogRecoveryGaveUp` probe was 0 in core 0..200 and in system fleet-swarm 0..100 (run, from coverage-balance).

## Files

- **SUT:** `node_boot.rs:141-196`, `NodeLogManager::recover_self` / `ensure_predecessors_recovered` (`node_log.rs` ~5374).
- **Check home:** a system DST fleet monitor that records each process start time and the time its first lease install applies in the bucket (`nodes/<n>.json` history in `props.rs`). For each restarted process it judges `install − max(start, predecessor expiry)`.

## Failure scenario

- A restart against a live predecessor lease is refused, and the backoff multiplies. With ttl 10 s the attempts cost 10, 20 and 30 s, so a node can take about 60 s or more to come back even though nothing is wrong.
- A regression that fails the attempt for good, for example by treating the node's own live predecessor as a foreign live lease forever, uses up the ladder and kills the boot. Attrition restarts the process, and the loop never serves.

## Relation to existing checks

- New. `liveness` (system DST, enforced) checks only that each node serves after a 60 s heal. Heal was sized to "twice the shell's longest wait" (`sim/fleet.rs:55-57`), so a slow ladder is invisible, and the heal constant itself hides it.
- `one-writer` judges safety only.

## Open questions


- What bound K should the check use for one recovery round with followers up? It must be calibrated from a run of `start → install` deltas per restart before the check is enforced.
- Does the system DST ever reach the live-predecessor refusal at all? There is no probe or `hint!` at the fence recheck. Add one first: if it is unreached, the property is vacuous until it is.
- Does a give-up exit the process without a lease install, and does attrition then restart it? If yes, a `Sometimes` scripted scenario (follower set wiped mid-recovery) is needed to reach `LogRecoveryGaveUp` once.
- Is the bound wrong for a live predecessor? The gap review reads `recover_predecessor` as sleeping `ttl × attempt` after a refused attempt (`node_boot.rs:155-157, 163-181`), so a restart against a live lease installs at about two rounds + ttl, and the stated bound would fire on every such restart unless K ≥ ttl. Whether `recover_self` refuses at once was not traced, so the bound is unchanged until a probe.

