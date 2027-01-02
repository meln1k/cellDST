# client-op-bounded-response

From gap agent G2 (coverage-balance G7; V13).

## What led to it

- V13 (sut-analysis) claims "no held output hangs forever", bounded by `CELLD_OPERATION_DEADLINE_MS`.
- The core DST judges this with `unresolved` and `unanswered` (`crates/sim/src/checks.rs`, both watched). The system DST has no such check (inventory Part 2).
- The system DST client loop (`crates/celld/sim/fleet/clients.rs:60-84`) records `start_ms` and `end_ms` for each op (`Op::answered`), but no judge reads the duration.
- If an op never returns, one of the 8 client loops (`CLIENTS`, `sim/fleet.rs:51`) stops issuing. No finding results, and the sweep only loses workload.
- The system DST runs the real moving proof deadline (`ltx_repl.rs:3103-3119`, D7), which the core DST does not model. A deadline that keeps moving can only show up in the system DST.

## Files

- **SUT:** `ltx_repl.rs:3103-3119` (proof deadline), the output gate, and the operation deadline in `actor.rs`.
- **Check home:** `sim/fleet/judge/checks.rs`, a new watched kind `op-unbounded`. It judges each recorded `Op` with `end_ms − start_ms`. At the end of the run, each client loop's last issued request must also have a recorded op. That needs a per-loop "outstanding since" marker in `clients.rs`.

## Check

Every client op ends (answered or failed) within D + K. D is the operation deadline plus the durability deadline (the shell's configured values in the harness). No op may still be outstanding at the end of the heal. The excuses are a process paused, or partitioned from the client, for part of the window; the window is extended by the overlap.

## Planted bug

The proof deadline is re-armed from `now` on every renewal instead of from the request's start, so a held output under a slowly renewing lease never fails.

## Open questions


- Which durability deadline does the system DST run with? `(partial: the operation deadline is 30 s (sim/fleet/node.rs:356) and each client hop times out at 10 s (wire.rs:38-40); the durability deadline was not read)`. It sets K in the bound.

### Investigation Log

#### Does the harness HTTP client time out requests itself, hiding a hang as an error?

- Examined (gap-fill review, traced): `sim/moonpool/wire.rs:38-40, 440-443, 454`, `sim/fleet/node.rs:356`.
- Found: yes, `PEER_TIMEOUT` = 10 s per hop, at most 3 hops, against a 30 s operation deadline.
- Conclusion: resolved; the check now judges client timeouts in the healed phase as hits.

#### Which operation and durability deadlines does the system DST run with?

- Examined: `sim/fleet/node.rs:356`.
- Found: the operation deadline is 30 s.
- Not found: the durability deadline.
- Conclusion: `(partial: operation deadline 30 s, client hop timeout 10 s; durability deadline not read)`.

