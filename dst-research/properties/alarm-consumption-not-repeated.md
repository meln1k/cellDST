# alarm-consumption-not-repeated

From gap agent G2 (coverage-balance G6; S53, S51).

## What led to it

- `docs/guarantees.md:499-501` claims that "one installation's consumption is not repeated".
- The system DST's `alarm-refired` (`crates/celld/sim/fleet/judge/checks.rs:144-145, 188-193`) is described as "which the at-least-once contract allows". `alarms_fire_and_survive_faults` (`sim/fleet/tests.rs:179`) excludes it.
- In the system DST the harness's alarm handler (`sim/io/cell_host.rs:747-800`) appends `<token>!` and runs the real `storage::consume_alarm` in **one transaction** (`storage::atomically`, ~781-786).
- A read whose log holds `<token>!` twice therefore means a second firing ran on a database that already held the first firing's consumption. That is the repeat the docs exclude, unless the same token was armed again.
- A firing whose commit was lost cannot appear in the read at all, so at-least-once never produces a duplicate in one lineage. `alarm-refired` is therefore stricter than its comment says, and it can be enforced.

## Core DST alarm-not-due triage (G6, run)

`alarm-not-due` hit 18 of 500 core seeds. I traced two of them with `--trace` (`/tmp/dst-research-probes/G2/`).

**Seed 53, t=27993, n0, c5, epoch 5.**
- At 27965 and 27970, `AlarmObserved` (position 140, seq 45, the installation due at 27942) lands while the alarm is `Firing` (op 908), and it is staged.
- At 27982, `AlarmFinished` op 908 returns the consumed state (position 141, seq 46, next due 29026), which passes durability.
- On `OwnershipVerified` op 913, `alarm_finished` settles with `observed.unwrap_or((alarm, covered))` (`crates/logic/lib.rs:3623-3625`). The staged observation wins even though it is **older** (seq 45 < 46).
- `alarm_observed` re-arms the consumed installation at 27942 and emits `ReconcileWakeEntry` with the stale snapshot. `FireAlarm` op 914 fires at once, with `scheduled_ms` 27942.
- The second `AlarmFinished` op 914 comes back with position `None`, so no handler wrote anything.

The cause is a core decision: a staged observation that the completion supersedes overrides the completion. The guard at `lib.rs:3337-3342` only drops an older *incoming* observation, never a staged one that is older than the completion.

**Seed 49, t=36033, n1, c4, epoch 7.**
- A `CellAlarm` timer (generation 19, `scheduled_ms` 25840) was armed from a wake hint at 24895 and re-polled every 100 ms while c4 was not resident.
- After the takeover, `RestoreCompleted` reports `alarm: None` at 36023, and the old timer then fires `FireAlarm` on epoch 7.
- This is a second mechanism: an Armed state from before the restore survives a restore that reports no alarm.

**Production impact, by reading.** The real runtime claims only due rows: `js.rs:5151-5155` `due_alarm_entry` ("Nothing is due: another dispatch already ran it … no handler ran"). Both hits are therefore wasted dispatches and briefly stale wake entries, not repeated handlers.

**Decision.** These are core bugs that the shell masks. Keep `alarm-not-due` watched, file both mechanisms as core bugs, and do not add a new property for them. The shell-level property below guards what users would see if the shell's due check regressed.

## Files

- **SUT:** `js.rs:5140-5160`, `storage::due_alarm_entry`, `storage::consume_alarm`, `runtime.rs:1653-1700`.
- **Check home:** the system DST `judge/checks.rs::alarm_checks`. Turn `alarm-refired` into a property excused only when the token was armed twice.

## Planted bug

- `storage::consume_alarm` returns without deleting the row when it is called inside `atomically`.
- Or the harness handler drops its `a.at_ms<=?2` due test, to mimic the real runtime losing `due_alarm_entry`. That mutation is shell-side, so it fits the project's `Mutation` rules.

## From the second evaluation (gap-fill review, 2026-12-28)

- The gap review said a re-fire of a consumed installation cannot happen in the harness and that the due-test plant only fires early. The re-derivation confirmed the atomic consume but refuted the second half: a skipped or delayed consume does cause a repeat through the next `fire_alarm` query (`cell_host.rs:771`), and `alarm-early` (`node_ms < at_ms`) never sees a refire. Both plant variants are kept.
- Production's consume is a separate write after the handler (`storage.rs:4213-4216`), so the property's strict form applies to the scripted host; a production form needs a crash-between excuse. Priority P2 kept; the P3 proposal is an open question.

## Open questions


- Does the harness handler's due check (`cell_host.rs:766-774`) duplicate `due_alarm_entry`'s semantics closely enough? If the real runtime's check differs, for example by also checking `scheduled_ms`, the system DST judges the harness, not the shell.
- Should the priority drop to P3? The gap review argues that production's `js.rs` path, which is what matters, needs V8 and is not run, so the property judges the harness's contract. That is an impact judgment no probe settles.

### Investigation Log

#### Can a client arm the same token twice?

- Examined (`/tmp/dstr/rederive-gap.md`): `sim/fleet/clients.rs:66`, `sim/moonpool/wire.rs:444-472`.
- Found: each client value is unique and the wire client only follows redirects, never resends a value.
- Conclusion: resolved, no. The excuse is vacuous today.

