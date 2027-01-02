# preserve-resume-after-claim — the real shell resumes a preserved database only after its own claim of the next epoch applied

Agent P3 (focuses: lifecycle transitions). Owned area: preserve-clean-reload.

## What led to it

- **The claim (S6, G:97-100).** "A preserved restart claims the next epoch before reusing the database, whatever the clocks say."
- **Bug history.**
  - `f3ac9a0` (2026-11-03): a replacement resumed its predecessor's databases at their epoch with no owner read, taking its lease CAS as proof. A takeover in between was then served from the superseded epoch, and in the fleet posture writes were acknowledged without the takeover's restore (swarm 502, 2457). The fix: claim epoch+1 first, and reuse only on a claim from this node at the database's epoch (`resumes_local`).
  - `1bdbe50` (2026-11-05): `prepare_clean_reload` could prune while a restore the core had retired still wrote its file. The replacement reused that file as an eviction snapshot. The fix was `close_activations_for_reload` (`crates/celld/ltx_repl.rs:4136`) before `prune_stale_live` (`:4140`). Its commit says "Inferred from the code: no simulator run shows it".
  - An open shell bug: "An eviction snapshot abandons every clean reload" (`docs/testing.md:1913-1919`).
- **Coverage.**
  - The real `clean_reload.rs`, `reload_gate` and `prune_stale_live` are run by **no** DST. The system DST never sends `BeginPreserve`: `NEVER event: BeginPreserve` in every system run here, for example `/tmp/dst-research-probes/sys/fleet-swarm-0-100.txt` and my `alarms` and `drain` traces.
  - The core DST re-implements the preserve (`crates/sim/src/world/shutdown.rs:148-215`) and judges `resumed-superseded` (watched, no planted bug) and `claim-during-shutdown` (watched, 11 of 500).
  - In core seeds 0..300 (validated, `/tmp/dst-research-probes/p3/preserve-stats-0-300.txt`): 108 seeds ran 183 preserves and resumed 157 databases. Probe `ResumeSuperseded` was taken 0 times in 200 seeds (`failure-deps/cov200.txt`).

## Check

- **Kind:** always. It runs as a simulator monitor in the system DST, at each runtime start in a process that booted from a clean-reload marker.
- **What is judged.** For each `Fact::StartRuntime{cell, epoch}` whose database came from the predecessor's file (the resume path), the bucket history must hold an `own.json` version naming (this node, `epoch`), written by **this** process, applied before the start. And `epoch` must exceed the predecessor's epoch for that cell. Otherwise it is `resume-unclaimed`.
- **What it adds over `runtime-without-claim`.** That check ignores timing and process identity. This one is about the moment of the resume, and about the claim of the new process.
- **Second clause, at the same start.** The reused file holds no write past what the predecessor proved, compared against the bucket's LTX for the old epoch. That covers the `1bdbe50` shape: a sparse or late restore file reused as a snapshot.
- **Which bytes it compares (I3, by reading).** The predecessor does not rename anything. `close_for_reload` runs the final durability barrier and leaves the live `cells/<c>/ltx/e<E>/db.sqlite` in place (`crates/celld/ltx_repl.rs:4043-4075`); a paged cell's file is deleted instead (`:4054-4057`). The replacement, on a claim with `resume_local` at `E+1`, renames that live E file to `E.evicted` (`finish_remove_local(…, true, …)`, `:3720-3725`), then renames `E.evicted` to the `E+1` live path (`:3727-3741`). If no live E file exists, the same code reuses whatever `E.evicted` or `E.hibernated` is there, an eviction snapshot left from before the preserve included. So the clause must judge the file the replacement opened at `E+1`, which came either from the predecessor's live file or from an older snapshot. It compares it with the bucket's LTX position for epoch E.
- **Excuses:** none. The claim must precede the resume whatever the clocks say.
- **Why this kind:** the safety guarantee is per resume and immediate.

## Scenario

- **Simulator gap: a preserve extra in the system DST.** An operator `BeginPreserve` (as `main.rs:4703` sends it), then the clean-reload marker at exit, and the replacement booting with `resume_generation`. This needs:
  1. the harness to drive `prepare_clean_reload` the way `main` does;
  2. the marker to survive `KillKeepCache`;
  3. the supervisor restart to keep the cache.

  The extra must draw nothing while off.
- **What `main` does on a preserve, in order (I3, by reading `crates/celld/main.rs`).** The harness's preserve twin of `drain_and_seal` must mirror these steps.
  1. `POST /shutdown?handoff=preserve` selects `ShutdownMode::Preserve` (`:2673-2684`). Admission closes (`connection_drain_tx`), the actor gets `Message::BeginPreserve`, and `drain.preserve()` starts the stall window with no grace (`:4701-4705`; `shutdown_drain.rs:212-221`). No drain token is claimed: `claim_token` runs only on the handoff branch.
  2. The loop polls every 50 ms until `shell_drained && status.activating == 0 && status.evicting == 0`, or the stall or handoff deadline cuts it (`:4714-4767`). Once requests are drained, it reaps containers (`:4752-4759`). While preserving, the actor stores load samples without folding them (`actor.rs:2879`).
  3. It calls `release_token` (a no-op without a claim) (`:4842-4852`), then `container::shutdown`, then the connection flush (`:4936-4950`).
  4. `quiesce_and_seal_within(remaining)` runs: the node-log seal comes **before** the prepare (`:4954-4968`).
  5. Only if `clean_reload_is_eligible(durability_quiesced, drained, Preserve)` (`:183-189`): `app.presence()`, then `runtime.prepare_clean_reload(&presence.cells)` (`:4976-4996`). The prepare runs `close_activations_for_reload`, then, per cell, `swap_out_cell`, `close_for_reload` for each facet and the cell, and `prune_stale_live(&keep)` (`runtime.rs:1095-1138`).
  6. `app.healthy()` must be `Some(true)`, then `write_clean_reload_marker` (`:4998-5016`; `clean_reload.rs:36-49`). Every failure is logged `clean_reload_abandoned`.
  7. `shutdown_local_within(remaining)`, then `exit_flushed(0)` (`:5032-5051`).
- **Where the core DST's model diverges.** `crates/sim/src/world/shutdown.rs:146-215` checks authority *before* the prune and seals the log *after* it, at `exit`. `main` seals first and checks `healthy()` after the prune. The core DST also does not model the paged-cell discard of step 5 (see `preserve-keeps-clean-reload`).
- **Boot timing (I3).** The replacement takes the resume branch only if `resume_local` holds when its first node-lease read returns (`crates/logic/lib.rs:2806-2812`): no prior lease in this process, not read-back-only, `record.expires_ms > now_ms` **by the replacement's wall clock**, and `resume_generation == record.generation`. Otherwise it takes `confirm_local` (`:2591-2593`). In the system DST the supervisor restarts an exited process after 500..3000 ms (`crates/celld/sim/fleet/node.rs:161-168`), and the lease is renewed about every 3.3 s against a 10 s TTL (seen in drain seed 3's `nodes/n0.json` writes). So a replacement normally boots inside the predecessor's lease and takes the resume branch. The `confirm_local` branch needs an extra delay before the restart, or a forward clock step, longer than the lease has left. A preserve extra should draw both so that both branches are covered. `docs/README.md:537-540` describes the operation as a "same-node restart", which matches the prompt-restart shape.
- **Faults that make it bite:** a bucket partition or pause of the preserving node long enough for a peer's takeover (TTL 10 s), and a clock step. Both exist.
- Coverage: a takeover of a preserved cell lands between the predecessor's exit and the replacement's claim, in at least 3 of 100 seeds with the preserve extra.

## Planted bug

Revert the `f3ac9a0` ordering in the shell's resume: when `ReadLocalCells` reports a cell at the predecessor's epoch, reuse the database at that epoch before the core's `CasOwner` applies. Alternatively, drop `close_activations_for_reload` from `prepare_clean_reload`, which is the `1bdbe50` bug. That one fails the second clause when a restore is in flight at the preserve.

## Relation to existing checks

- **Extends `resumed-superseded`** (core DST, watched, no planted bug). It adds the real `clean_reload.rs` and `ltx_repl.rs` reload path and a claim-before-resume ordering judged on the real bucket history. It also extends `one-writer` (system DST, enforced), which would see the two-writer consequence only if both processes started a runtime.

## From evaluation (synthesis, 2026-12-28)

- Implementability C4: claims are paired by node domain within the replacement's lifetime; `Fact::StartRuntime` needs a resume flag.

## Open questions

None remain. All three were resolved by reading; see the investigation log.

### Investigation Log

#### What exactly does `main` do between `BeginPreserve` and exit?

- Examined: `crates/celld/main.rs:2665-2690, 4640-5051`, `crates/celld/runtime.rs:1095-1138`, `crates/celld/shutdown_drain.rs:212-221`, `crates/celld/clean_reload.rs`, `crates/celld/actor.rs:2879`, and the harness's `crates/celld/sim/fleet/shutdown.rs:61-140` for comparison.
- Found: the seven steps listed under Scenario. The order matters for the harness: admission closes, the drain loop polls `activating`/`evicting`, the token is released and the connections flushed, the log is sealed, the cells are prepared and pruned, `healthy()` is checked, the marker is written, and only then does the process exit. No drain token is claimed on a preserve. The core DST's re-implementation orders the authority check and the seal differently.
- Conclusion: resolved by reading. A preserve twin of `drain_and_seal` can reuse `ShutdownDrain` and `DurabilityOwner`. It must additionally call `prepare_clean_reload`, `app.healthy()` and `write_clean_reload_marker` in that order, as the shipped functions do.

#### Can a replacement boot within the predecessor's live lease in the sim, and is that the production shape?

- Examined: `crates/logic/lib.rs:2580-2600, 2790-2815` (`resume_local`), `crates/celld/main.rs:3863-3903` (`take_clean_reload_generation`), `crates/celld/sim/fleet/node.rs:150-170` (supervisor restart delay), `crates/celld/machine.rs:101-103` (TTL 10 s), the `nodes/n0.json` renewals in system drain seed 3 (`/tmp/dst-research-probes/i3/drain-3.full`), and `docs/README.md:537-540`.
- Found: the resume branch requires the predecessor's published expiry to lie ahead of the replacement's wall clock at its first lease read. The sim restarts 0.5 to 3 s after the exit, inside a lease renewed about every 3.3 s with a 10 s TTL, so the resume branch is the usual one. The expired-lease branch (`confirm_local`) needs an added delay or a clock step. Production documents a preserve as a same-node restart.
- Conclusion: resolved. Yes, and yes. The preserve extra should also draw a pre-restart delay or a clock step beyond the lease, so the `confirm_local` branch is covered too.

#### Is the reused file always the `.evicted` rename of the predecessor's live file?

- Examined: `crates/celld/ltx_repl.rs:2398-2425` (the comment in `activate_with`), `:3692-3745` (`reuse_local_snapshot`), `:3747-3793` (`finish_remove_local`) and `:4043-4075` (`close_for_reload`).
- Found: no. The predecessor leaves its live `db.sqlite` at epoch E in place; a paged cell's file is deleted. The **replacement** does the `.evicted` rename on its `resume_local` claim, then renames it into `E+1`. Without a live E file, it falls back to any `E.evicted` or `E.hibernated` already on disk, which may be an eviction snapshot older than the preserve.
- Conclusion: resolved. The second clause compares the database opened at `E+1` against the bucket's LTX position for epoch E, whichever file it came from. The Check section above says so.
