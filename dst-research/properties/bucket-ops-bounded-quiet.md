# bucket-ops-bounded-quiet

From gap agent G2 (coverage-balance G10; V8, user-visible failure #8).

## What led to it

- `docs/guarantees.md:258-260` claims "A node with N resident cells makes about 3N record reads per lease for this; a renewal skips a cell whose last read is younger than a twelfth of the lease".
- Every Ambiguous lease renewal costs a read-back (sut-analysis §4.8).
- GC is off by default.
- No check bounds bucket requests. A retry storm, a refresh loop, or a skip rule that stops skipping is invisible to every safety and liveness check, but it is a real cost and throttling exposure (no DST models 429s).

## Files

- **SUT:** the background ownership reads on renewal (actor/effects), `ownership_store.rs`, and the lease renewal.
- **Check homes:**
  - **core DST:** `world/judges.rs`, from the world bucket's call log (`world/bucket.rs`, `store_call_within`);
  - **system DST:** from `sim/io/store.rs`, which keeps `mutations` and `read_bytes` per (domain, path) (`store.rs:85-96`). It needs a per-call read count, since `read_bytes` holds only bytes.

## Check

In a quiet healed window W of at least 3 TTL, per node: record GETs ≤ 3N·(W/ttl)·(1+ε) + c, where N is the node's resident cells, and the node's lease writes are ≤ (W/(ttl/3))·(1+ε) + c. Also, no single object key is read more than r times per TTL by one node. This last clause catches a refresh loop on one key.

## Planted bug

Drop the ttl/12 skip, so every renewal and every output re-reads each record. Or make a `NudgeNodeLease` re-arm itself without limit.

## Open questions

- Does the core DST world bucket count calls per (node, op kind, key)? If it does not, the core home needs a counter first; adding one draws no randomness.
- Which ε and c should the check use? Calibrate them from quiet windows in 300 core seeds, and land the check watched.
