# recovery-claim-exclusive — a log recoverer writes only while its claim is current

Agent P2 (focuses: distributed coordination and failure recovery). Owned area: node-log-recovery-fold.

## What led to it

- A recovery claim's liveness rests on two machines' wall clocks: `RECOVERY_CLAIM_TTL` is 30 s and the heartbeat 5 s (`node_log.rs:321-326`, `log_tier.rs:201-235`).
- A second recoverer can take over while the first is still uploading, for up to `IO_TIMEOUT` (`recovery_progress.rs:19`). Either of two things allows it: a claimant paused for more than 30 s, or a reader whose clock runs about 25 s ahead.
- ~~`beat_claim` drops the heartbeat CAS result, transport errors included.~~ **Corrected by investigation:** `beat_claim` (`node_log.rs:4697-4723`) first re-reads the record and bails when `refresh_recovery` says the claim is no longer this node's (`log_tier.rs:211-221`). It ignores only a lost CAS (`Ok(None)`), and transport errors propagate through `?`. The final seal re-reads the record and requires `recovery_claimed_by` (`node_log.rs:5186-5211`). What remains exposed is the stretch *between* beats: `beat_claim` reads only once `RECOVERY_HEARTBEAT` (5 s of the claimant's *monotonic* time) has passed since the last beat (`:4701`), and the epoch loss record is written after the member loop with no claim re-check right before it (`:5040-5057`).
- The system DST already records who recovers. `props.rs:295-299` collects `(node, claimant)` pairs from `log.state == "recovering"` leases, but only to excuse `ltx-without-claim`. Nothing checks that a recoverer still holds its claim when its writes land.

## Check

- **Kind:** always, judged at the end of the run over the bucket history. It is a **simulator monitor** in the system DST (`crates/celld/sim/fleet/props.rs`).
- **Tenure**, judged by the store's apply order and not by any clock: R's tenure over S runs from the version of `nodes/<S>.json` that made R the claimant to the next version that names a different claimant or seals the log.
- **Enforceable part:** the seal (`state: sealed` written by R) and every `log/<S>.e<E>.loss.json` R creates must land inside R's tenure. A loss record or seal outside it is **recovery-after-takeover**.
- **Watched part:** per-cell LTX puts (`cells/*/ltx/e<E>/…` for an epoch S owned) by R after its tenure ended are reported as `recovery-upload-after-takeover` but fail nothing. By design these are idempotent per txid, though not per key: the key carries `[min_txid, max_txid]` of the merged rows (`node_log.rs:4605-4625`), so two recoverers with different gathers write overlapping objects under different keys, each holding the dead session's single version of every txid. What a restore makes of the overlap is `ltx-chain-links`' concern. `recovered/` checkpoints are hints written only after an upload succeeds (`node_log/recovery_progress.rs:1-6`; `node_log.rs:4652-4658`), so they need no check.

## Failure scenario

1. R1 claims S's log, gathers the members, and decides on a bounded loss because the only follower looks long dead.
2. R1 stops for more than 30 s of R2's wall time (a VM suspend, or a pause plus a step) between its last beat and `declare_epoch_loss`.
3. R2 takes the claim over and reaches the follower, which has since come back with its disk, so it finds a complete witness.
4. R1 resumes, writes the create-only loss record without re-reading its claim, then bails at its next beat.

The bucket now holds a loss record for an epoch whose writes R2 uploads whole, and `discard_past_hole` (`node_log.rs:6407-6427`) treats any loss record of the session as licence to discard rows past a hole. By reading, this needs R1's stop to fall between the member loop and the loss write. Under a VM suspend, R1's monotonic clock does not advance, so even its next beat may not re-read (`:4701`).

## Relation to existing checks

New. `ltx-without-claim` (watched) *excuses* any recoverer, at any time. `declared-loss` and `declared-fork` judge what clients saw. In the core DST, `unjustified-loss` judges the content of a loss, not who wrote it or when. The core DST models recovery claims (`world/node_log/recovery.rs:40-44`), but in its own copy.

## Planted bug

Drop the `recovery_claimed_by` check before the seal (`node_log.rs:5197-5200`). The seal CAS then uses the current token and seals R2's recovery while R2 is still uploading, so the seal lands outside R1's tenure. A second option: `beat_claim` returns `Ok(())` instead of bailing when `refresh_recovery` is `None` (`:4709-4711`).

## Simulator gaps

- The system DST pauses for at most 15 s (`sim/fleet/faults.rs:110-121`) and steps clocks by at most ±2 s (`:126-131`). With a beat at most 5 s before the stop, the claim's staleness reaches about 22 s at most, short of the 30 s claim TTL, unless several faults stack. The check would pass silently.
- A system DST pause gates the process while moonpool time, and with it the process's monotonic clock, keeps running. A VM suspend (wall time advances, the monotonic clock stops) exists only in the core DST (`suspend_probability`), whose recovery is a model (`crates/sim/src/world/node_log/recovery.rs`). The suspend shape of the scenario above is therefore in neither DST.
- It needs a pause or gray window longer than the claim TTL. One way is an extra that pauses a recovering node for 35 s.
- **Coverage:** a recovery claim taken over from a live claimant, at least 3 per 100 seeds with that extra.

## From evaluation (synthesis, 2026-12-28)

- Implementability C1: the long-pause fault needs a recorded interval.

## Open questions

None open; see the Investigation Log. The property was narrowed: the enforceable part is the seal and the loss record, and late uploads are watched.

### Investigation Log

#### Are two recoverers' uploads and loss records idempotent?

- Examined: `crates/celld/node_log.rs:4559-4660` (`upload_gathered`: rows grouped per (cell, epoch), filtered by the progress watermark, merged by `merge_l0_rows`, and put under `upload_raw_l0(cell, epoch, owner, min_txid, max_txid)`, with "Racing recoverers PUT the same idempotent keys"), `:5120-5175` (windowed gather; "the same bytes under the same key wherever a row is held"), `:6360-6396` (`declare_epoch_loss`: `put_cas(key, …, None)`, which is `PutMode::Create`, `crates/celld/bucket.rs:1027-1037`; "Created once… keeps the first one's time and cause"), and `node_log/recovery_progress.rs:1-60`.
- Found: per txid, the content is unique (one leader per epoch), so uploads agree per txid. Keys are not identical across recoverers whose gathers differ, because the merged object's key carries its `[min, max]` range. Loss records are create-only: two loss records for one epoch cannot exist, but the first writer wins, even a stale one. Checkpoints are hints that follow successful uploads.
- Conclusion: resolved. The property narrows to the seal and the loss record, plus watched late uploads. The old excuse ("identical in key and bytes") would have flagged harmless overlapping uploads.

#### Does anything other than its own CAS tell `beat_claim` that its claim was lost?

- Examined: `node_log.rs:4697-4723` (`beat_claim`), `log_tier.rs:195-239` (`recovery_claimed_by`, `recovery_claim_live`, `refresh_recovery`, `take_over_recovery`), `node_log.rs:4652-4658, 4879, 5137` (beat call sites: after each upload, per ensemble member, per fetched bundle), `:5186-5211` (seal re-check), `:5040-5057` (loss declaration), and the core model's header (`crates/sim/src/world/node_log/recovery.rs:14-17`: the claimant "stops once it finds the claim taken over").
- Found: yes. The beat re-reads the record and bails if the claimant changed, and only a lost CAS race is ignored. The seal is claim-checked. The gaps are timing: a beat re-reads only once 5 s of monotonic time have passed, and the loss record has no re-check of its own. The earlier text ("drops the heartbeat CAS result, transport errors included"; "probably fails today") was wrong: `let _ = write_dead_record(...).await?` propagates transport errors.
- Conclusion: resolved. There is no `fails today` claim. The residual exposure is the loss record and in-flight uploads between beats, and the scenario was rewritten around it.

#### Should the tenure be judged in the claimant's monotonic time?

- Examined: `log_tier.rs:203-209` (a contender judges staleness by its own wall clock against the claimant's wall-clock `claimed_ms`), `node_log.rs:4701` (the claimant's beat cadence is monotonic), `crates/logic/lib.rs:3151-3155` (the core's own note that a VM suspend advances wall time while the monotonic clock is stopped), and the fault surfaces of both DSTs (above).
- Found: who may write is decided by the record's history, not by any clock. A claimant's monotonic time decides only when it next looks, and the contenders' wall clocks decide when a takeover is allowed. Clocks therefore shape the scenario (step, suspend, pause) but not the verdict.
- Conclusion: resolved. Judge tenure by the store's apply order. A clock-step-only takeover is within the property: if the loss record lands after the takeover, it is a hit whatever the clocks said, and the clock envelope is relevant only to whether the scenario is in scope for the docs' guarantees.
