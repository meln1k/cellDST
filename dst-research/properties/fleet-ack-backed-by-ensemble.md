# fleet-ack-backed-by-ensemble

From gap agent G2 (coverage-balance G11; S26).

## What led to it

- `docs/guarantees.md:284-299` claims:
  - "A node never counts itself as a follower, and one follower is enough";
  - "A node recruits up to two followers, so a fleet of three or more nodes holds three copies of an acknowledged write";
  - "The ensemble keeps acknowledging while one follower remains".
- `crates/celld/node_log.rs:2511-2530`: the shipper POSTs to every member, and "the watermark is the minimum across members".
- The system DST checks nothing on copy count (sut-analysis S26).

## Check

**Always**, in the system DST. For each fleet ack (credit of `shipped_seq`), the frames it credits were confirmed by every member of the ensemble that shipped them. That ensemble has at least one member, and none of its members is the leader itself.

A separate watched liveness clause: in fleet posture with at least 3 live, undegraded nodes for 2 maintain ticks, each leader's ensemble has 2 members.

## Files

- **SUT:** `node_log.rs` shipper and `StreamWindow` (~2511-2620), `maintain` recruitment (~5477).
- **Check home:** a system DST recorder of follower append confirmations. It is the same recorder that `follower-ack-survives-crash` already needs (catalog "Simulator gaps"). The check is joined at the bundle credit (`ltx_repl.rs:4815-4866`).

## Planted bug

- The watermark takes the *maximum* across lanes instead of the minimum.
- Or the leader is counted in its own ensemble during a reconfiguration.

Either way, writes are acknowledged on one copy fewer than claimed.

## Relation to existing checks

- New, and it shares a recorder with `follower-ack-survives-crash`. That property judges that a confirmed append survives on the follower's disk. This one judges that an ack needed every member's confirmation.

## Open questions


- Does the system DST ever run 3 or more live undegraded nodes long enough for the 2-member clause to be judged? `NODES` and the attrition rate decide it.

### Investigation Log

#### With the default `CELLD_LOG_WINDOW=0`, does the round-bound ship loop need every member's confirmation or only one?

- Examined (gap-fill review, grep): `node_log.rs:5625-5637`, `crates/celld/sim`.
- Found: with 0 the round-bound ship loop runs; no `StreamWindow` is ever built in the sim.
- Conclusion: resolved; the `StreamWindow` plant is replaced by a round-loop plant.

