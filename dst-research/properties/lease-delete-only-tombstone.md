# lease-delete-only-tombstone — dead-node GC deletes only the tombstone it wrote

Agent P2. Owned area: dead-node-gc-delete (W4).

## What led to it

- `retire_dead_node` (`crates/celld/dead_node_gc.rs:356-410`) refuses to delete a record that carries a folded log. Its own comment says why: "object_store has no conditional delete, so an unconditional delete can land arbitrarily late — after the node's successor generation reinstalled the key and activated its log — and erase an acked tail" (`:369-381`).
- A record **without** a log is still fenced by a CAS tombstone and then deleted with an unconditional `bucket.delete(&key)` (`:396-409`), on the retrying `store` client (`bucket.rs:660-678`).
- If that delete lands after the node's next generation has written through the tombstone's etag, it erases a live lease. In the fleet posture it could erase a just-activated `log` field. `TakeoverGate` reads absence as `BucketComplete` (`log_tier.rs:271-280`), and G:311-312 says absence proves that nothing was fleet-acked.
- **Run:** in `/tmp/dst-research-probes/sys/`, the `COVER bucket` lines of fleet+epoch GC+swarm seeds 0..100 and of bucket-posture seeds 0..100 show **no `delete nodes/n#.json` at all**. They do show `put nodes/n#.json` in 100 of 100 seeds and `delete cells/do:c#/own.json` (the operator) in 51.
  - ~~In the fleet posture every lease carries a log, so retire only tombstones.~~ (I2: wrong. Each generation's first lease write has no `log`, and fleet+`alarms` seeds 0..12 deleted a lease once; see Findings.)
  - The bucket-posture baseline runs without `alarms`, and dead-node GC runs only with that extra (`wake.rs:258-262`).
  - ~~Whether the bucket posture with `alarms` reaches a delete is untested.~~ (I2: it does: 11 deletes in 9 of 12 seeds.)

## Check

- **Kind:** always. It is a **simulator monitor** in the system DST (`crates/celld/sim/fleet/props.rs`, in the `nodes/` branch at `:275-355`).
- **Oracle:** the bucket history. For every mutation that deletes `nodes/<n>.json`, the version it removed must be a tombstone (`expires_ms == 0`) that the deleting domain itself wrote, with no other version between them. A delete that removes any other version is **lease-deleted-live**. When the removed version carried a `log` field, the finding is **lease-log-erased**, the severe form.
- The check is cheap and has no excuses: object_store has no conditional delete, so only the history can say what was removed.
- **Coverage:** a delete of `nodes/<n>.json`, at least 5 per 100 seeds, in a configuration with `alarms`.

## Failure scenario

1. n1 dies in the bucket posture. Its lease has no log.
2. n0's GC tombstones the lease and issues a delete, which stalls (`hang` extra, 15 s) or is retried late.
3. The supervisor restarts n1 within 0.5 to 3 s (`sim/fleet/node.rs:161-180`). n1 CASes its new lease over the tombstone.
4. The delete lands and erases n1's live lease.
5. n1's next renewal finds the record missing and halts (fence on a missing record), which is a liveness cost. Meanwhile peers read n1 as absent and may take over its cells early.

In a mixed or fleet posture the erased record could hold an activated log, which is a safety cost.

## Relation to existing checks

New. `lease-tombstoned-live` (watched) judges *when* the tombstone was written, not the delete. `lease-foreign-writer` (watched) exempts tombstones and ignores deletes. The core DST does not model dead-node GC (`crates/sim/src/store.rs:248-262`).

## Planted bug

In `retire_dead_node`, delete even when the tombstone CAS was rejected: `match put_cas { _ => delete }`. Or skip the tombstone, deleting right after the dead read. Either way a restarted generation that wrote in between gets erased. Both are realistic simplifications of a "best effort" GC.

## Simulator gaps

- `SimStore` never retries or duplicates a delete. The 15 s `hang` is the only late delete it can produce.
- Dead-node GC runs only with `alarms`.
- Coverage is **zero** in the 200 baseline seeds, which run without `alarms` (run). With `alarms` it is 9 of 12 bucket-posture seeds and 1 of 12 fleet-posture seeds (I2, run).

## Findings from the open-question investigation (I2)

- **A fleet-posture lease lacks `log` at the start of every generation, and such a record is deleted.**
  - In 8 traced fleet+epoch-GC+swarm seeds, every generation's first `nodes/<n>.json` write carries no `log` field.
  - The first log-bearing write follows 10 ms to 7 s later (42 generations; median about 40 ms, and a cluster at about 1 s).
  - 3 generations never wrote a log field before they died.
  - Fleet posture with `alarms`, seeds 0..12: one `delete nodes/n#.json`. `retire_dead_node` deletes only records with no `log` (`dead_node_gc.rs:382-409`).
- So the severe shape is reachable in production terms. Generation G dies log-less. GC tombstones and issues the delete. G+1 CASes over the tombstone, and within 10 ms to 7 s it activates its log in the lease. The delete then lands late: in the sim through `hang`, applied after 15 to 30 s; in production through `object_store`'s retry within 30 s. The late delete erases G+1's record together with its activated log.
- Peers then read absence as `TakeoverGate::BucketComplete` (`crates/logic/log_tier.rs:266-281`: "the record is created before the first fleet-durable ack and never deleted"), and they take over G+1's cells without recovering its fleet-acked tail. That is a lost acknowledged write. **Priority raised to P1.** Not run end to end: the late-delete timing was not produced in these seeds.
- The earlier statement "in the fleet posture every lease carries a log, so retire only tombstones" is wrong.
- **Coverage.** The bucket posture with `alarms`, seeds 0..12, deleted `nodes/n#.json` 11 times in 9 seeds, which meets "at least 5 per 100 seeds with `alarms`". The fleet posture reached it once in 12.

## From evaluation (synthesis, 2026-12-28)

- Implementability: plants reordered; the delete-without-tombstone plant fires at every GC delete, the CAS-rejected plant only in a rare interleaving. No excuse is needed (traced in `dead_node_gc.rs:381-409`).

## Open questions

None.

## From P1 (focus: idempotency and replay; owned area bucket-retry-and-classification)

P1 considered a general form: "an unconditional DELETE removes only a version its deleter observed" (one that it read, listed or wrote), across every delete site. Then it narrowed that form to this property. By reading, these are the delete sites:
- `dead_node_gc.rs:337` (markers), `:406` (the lease);
- `node_log.rs:4354, 6071` and `node_log/bundles.rs:268` (bundles and recovery objects of other or sealed sessions);
- `wake.rs:469, 620` (wake entries);
- `telemetry.rs:995`;
- epoch and L0 GC.

Only `nodes/<n>.json` is a key that another party re-creates under the **same name** after a delete:
- wake entry keys embed a unique `PublicationId` (`crates/logic/wake.rs:236`);
- LTX keys are re-created only by a retry or a recovery of identical content, which `ltx-chain-links` judges;
- the session paths name a generation.

So the general form reduces to this property, plus the LTX case already in `ltx-chain-links`.

**What P1 adds: the fault the property needs to bite.** Neither DST re-applies an unconditional mutation late:
- the core DST applies one late copy, never a duplicate (`crates/sim/src/world/bucket.rs:271-287`);
- the system DST's `SimStore` deletes within the request's latency, or 15 s with `hang`, and never retries (`sim/io/store.rs:400-445, 649-662`);
- production's `store` client retries unconditional PUT and DELETE 2 times within a 30 s budget (`bucket.rs:660-678`), so a delete can apply twice, the second time up to about 30 s after the first answer was lost.

Proposed fault (system DST, `StoreFaults`): `duplicate_per_mille`. When a request that `retried == true` (every non-CAS call, `store.rs:396-399`) loses its response, re-apply the same closure once more after a delay of 0 to 30 s. It needs a `buggify_named!("celld.store.duplicate")` site that draws nothing at rate 0, so that seeds without it keep their hashes. With it, the W4 shape becomes reachable without the `hang` extra.

Coverage it should add: a delete of `nodes/<n>.json` whose duplicate lands after a newer generation's put, at least 1 per 100 seeds with `alarms` and the fault on.

### Investigation Log

#### Can a fleet-posture lease lack a `log` field when it dies?

- Examined: `crates/celld/dead_node_gc.rs:356-410` (`retire_dead_node`: a record with `log` is never deleted, a record without one is tombstoned and then deleted); `crates/logic/log_tier.rs:266-281` (`takeover_gate`: absent → `BucketComplete`); `crates/logic/types.rs:653-659` (`stamped_log_state: None` means "the body carried no log object"); `crates/celld/sim/io/store.rs:271-305` (`Hang::draw`: a retried request that answers applies after a 15 to 30 s stall).
- Runs:
  - 8 traced seeds (`CELLD_SIM_POSTURE=fleet CELLD_SIM_EPOCH_GC=1 CELLD_SIM_EXTRAS=swarm`, seeds 0..8, `/tmp/dst-research-probes/I2/fleet-trace-*.txt`), analysed with `.amp/in/orb-backup/i2-lease-gap.py`.
  - `CELLD_SIM_POSTURE=fleet CELLD_SIM_EXTRAS=alarms CELLD_SIM_SEEDS=0..12 CELLD_SIM_COVERAGE=1` (`fleet-alarms-0-12.txt`).
- Found:
  - 3 to 10 log-less lease puts per seed. Each is the first write of a generation, for example `@19249 n1 put nodes/n1.json … generation 9fa7140a` with no `log`.
  - The gap to that generation's first log-bearing write ranges from 10 to 7026 ms over 42 generations.
  - 3 generations never wrote a log.
  - The fleet+`alarms` run has `COVER bucket delete nodes/n#.json 1 1`.
  - By the code, only a log-less record is ever deleted, so a fleet-posture lease was deleted while log-less. The erase-an-activated-log shape needs the delete to land after the next generation's activation. That is possible with `hang` (15 to 30 s) against a 10 ms to 7 s activation gap, but it was not observed.
- Not found: any guard that makes the delete conditional on the version it tombstoned.
- Conclusion: resolved (run plus reading). Yes. W4 can erase an activated log in the fleet posture, so the priority is raised to P1. Expected from reading, not observed: a takeover then skips recovery of fleet-acked rows.

#### Does the bucket posture with `alarms` reach the delete in a sweep?

- Examined: run `CELLD_SIM_EXTRAS=alarms CELLD_SIM_SEEDS=0..12 CELLD_SIM_COVERAGE=1` (bucket posture), `/tmp/dst-research-probes/I2/bucket-alarms-0-12.txt`, 63 s.
- Found: `COVER bucket delete nodes/n#.json 9 11`, that is, 11 deletes in 9 of 12 seeds. One watched hit was unrelated to the delete: `lease-tombstoned-live` on seed 1. The test passed.
- Not found: nothing missing.
- Conclusion: resolved (run). The coverage requirement of 5 per 100 seeds with `alarms` is met by a wide margin.
