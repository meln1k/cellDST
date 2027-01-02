# recovery-surface-stale

Split out of `harness-copies-match-shell` at the second evaluation (gap-fill review, lens 1). Original finder: gap agent G1.

## What led to it

The system DST runs the harness's own copy of `main`'s internal recovery listener (`crates/celld/sim/fleet/node.rs:414-454`). By reading, the harness snapshots `recovering` per connection at accept (`node.rs:440-442`) and never retires that connection, while `main` retires every recovery connection when recovery ends (`main.rs:3101-3103`). A connection opened during a peer's recovery can then keep answering 503 "predecessor recovery in progress" after recovery is over, so the harness's S34 rule differs from production's.

## Check

Never, as a system DST monitor: a process whose `recovered` flag is set answers a `/peer/` request with 503 "predecessor recovery in progress". Kind **recovery-surface-stale**.

## Scenario

Fleet posture with attrition restarts. Coverage: a peer connection opened during a peer's recovery and used after it, at least 5 per 100 fleet seeds.

## Planted bug

The harness's per-connection snapshot is today's code; once the harness retires recovery connections as `main` does, the regression is the snapshot again. In the SUT: `main` stops retiring recovery connections at `main.rs:3101-3103`, which matters only if the harness then runs `main`'s listener.

## Relation to existing checks

New. `simultaneous-restart-no-loss` depends on the listener's seal-and-tail rule being faithful.

## Open questions

- Does the system DST's peer client reuse a connection opened during a peer's recovery after that recovery ends? If it never reuses one, the check cannot fire and the divergence is harmless in the harness.
