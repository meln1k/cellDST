# simultaneous-restart-no-loss

From gap agent G2 (coverage-balance G12, the V11 half).

## What led to it

- The operator docs (`R:520-534`, per coverage-balance) say an *ordered* restart after an all-node crash causes a declared loss, and advise starting every node at once.
- Mechanism, by reading:
  - each boot recovers its predecessor's log, gathering tails from the old followers;
  - a follower that is still down cannot answer;
  - recovery then waits `max(3·ttl, 20 s)` past that member's expiry (`crates/celld/node_log.rs:4877`) before declaring loss.
- A restarting node must answer seal and tail requests before its own recovery is done (S34). If it does, a simultaneous restart can recover everything. If it does not, two mutually recovering nodes wait on each other.
- No scenario runs an all-node crash.

## Check

**Never**, as a scripted run in `crates/celld/sim/fleet/scenarios.rs`. Crash every node at once, with no wipes, after fleet-acked writes. Restart all of them within 1 s of each other and heal. The run must print no `LOSS` line, and every acked write must be served afterwards.

A paired control run with staggered restarts, each more than the hold apart, records whether a loss is declared. That records the documented behaviour and does not judge it.

## Planted bug

The internal router answers seal and tail only after `recovered` (the S34 rule inverted, `sim/fleet/node.rs:418-419` mirrors `main`'s router). Mutual recovery then waits out the hold and declares loss.

## Relation to existing checks

- New. `declared-loss` and `unjustified-loss` judge whether a declared loss was justified. They never run this scenario.
- The S34 gating is re-implemented by the harness rather than run from `main` (coverage-balance F2.3). The planted bug therefore exercises the harness copy, which is a fidelity caveat.

## Open questions


- Does an all-node crash with the bucket intact lose any acknowledged write at all in the fleet posture? If the bucket holds every acked frame, a declared loss forgives nothing real, and the property is liveness, not data safety.

### Investigation Log

#### Is the harness's seal-and-tail gating identical to `main`'s internal listener?

- Examined (gap-fill review): `sim/fleet/node.rs:414-420, 440-442`, `main.rs:3010-3021, 3101-3103`.
- Found: no, the harness has its own copy (doc: "as `main`'s internal listener does"), and it does not retire recovery connections at recovery end.
- Conclusion: resolved. The plant is a harness plant; fidelity is judged by `harness-copies-match-shell` and `recovery-surface-stale`.

