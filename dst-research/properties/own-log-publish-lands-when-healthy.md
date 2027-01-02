# own-log-publish-lands-when-healthy

From gap agent G2 (coverage-balance G3).

## What led to it

- `crates/celld/node_log.rs:516-553` (`OwnLog::write`). It calls `set_own_log` and the nudge, then waits up to 10 s for an applied lease write with `seq >= mine`. Otherwise it bails with "no lease write carried the folded log within 10s; treating this session as fenced".
- The callers are:
  - activation, `node_log.rs:611`, with `may_have_fleet_acks = true`;
  - the open of a new log epoch, `node_log.rs:5598`, where "a failure means our lease is not applying and the posture stays bucket";
  - the graceful seal, `node_log.rs:5362-5368`, which on error logs "seal not durable" and returns.
- The core sets only `nudge_pending` (`crates/logic/lib.rs:7323-7343`, per coverage-balance).
- Hazard (sut-analysis §3.3 #3): a transient lease error drops authority to `Retrying`, and a nudged renewal that does not apply within 10 s makes the shell treat a live session as fenced. The consequences are no fleet posture, an unsealed log on a graceful stop, and a 16 s takeover recovery of the kind seen in drain seed 3.
- The comment at `node_log.rs:5592-5595` admits that "a write admitted here can finish after fallback". The desired object stays set, so a later renewal can still publish an Open epoch the node treats as failed.

## Files

- **SUT:** `node_log.rs:516-553, 600-612, 5350-5368, 5585-5600`; `ownership_store::BucketOwnership::set_own_log` and `applied_log`.
- **Check home:** a system DST fleet monitor over the healed phase. Each `OwnLog::write` call and outcome is recorded through a `hint!` or `Fact` at its `bail!`.

## Failure scenario

The bucket is healthy after heal, and a renewal is delayed by its 1/3-TTL cadence or by a CAS conflict with the node's own previous write. The 10 s wait expires, and the shell refuses activation or leaves the seal undurable. No safety check fails: acknowledgements stay on the bucket posture. The fleet posture quietly never engages, or a drain turns into a takeover.

## Relation to existing checks

- New. `stop-unsealed` (system DST) judges `Stop::sealed`, not the outcome of `OwnLog::write`; the catalog's Open Questions note that it misses a skipped seal.
- The 2439 `NudgeNodeLease` events in 100 fleet-swarm seeds (run, coverage-balance) show the path is exercised.

## From the second evaluation (gap-fill review, 2026-12-28)

- Gap review (traced for `seq`): the original plant text was wrong about the mechanism; corrected. The 10 s bound is too loose to catch a no-op nudge, so a watched ttl/3 + K latency clause is added.

## Open questions

- Is a timeout on the activation path retried on the next maintain tick, or does it leave the posture bucket for the rest of the session? It decides whether the property is "no timeout" or "no timeout whose consequence outlives one tick".
- When a write times out and a later renewal publishes the stale desired object, is that Open record ever sealed? By reading, dead-session recovery is responsible (`node_log.rs:5594-5595`), but only after the session dies.
