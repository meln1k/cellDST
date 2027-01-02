# lease-expiry-regress-net-of-steps — a renewal lowers its expiry by no more than its writer's clock stepped back

Agent P4 (focus: time; owned watched kind: lease-expiry-regress).

## Triage of the watched hits (validated per `references/validating-claims.md`)

- **The competing explanation**, named first: the hit is the property's view of a backward wall-clock step on the writer (`docs/testing.md:2903-2911` says so). It is not a renewal bug.
- **Replayed (run):** system DST, fleet posture, epoch GC 1, extras swarm, seed 13, with `CELLD_SIM_TRACE=1` (`/tmp/dst-research-probes/clock/seed13-trace.txt`). The trace hash `d77b50d61f472e23` matches the untraced sweep line.
  - n2's generation `1e960ed8` put `expires_ms` 1800000013123 at t=3131 and 1800000012189 at t=4106 (trace lines 2473, 2482).
  - Between them, the fault injector stepped n2's wall clock by −1906 ms (the first fault of the run, 2 to 6 s in, `sim/fleet/faults.rs:216`).
  - The regress is (13123 − 12189) = 934 ms. A renewal at true time 4106 on a clock 1906 ms behind gives 4106 − 1906 + 10 000 ≈ 12 200, against 3131 + 10 000 = 13 131 for the previous one. That matches within the few ms of local delay.
  - The next renewal (t=5129, 1800000013216) is above the pre-step value again.
- **Seeds 4, 44 and 63** (from the FAULT lines in `/tmp/dst-research-probes/sys/fleet-swarm-0-100.txt`):
  - seed 4: n1 regressed 752 ms, and n1 has steps of −1936 and −1250;
  - seed 44: n2 regressed 665 ms, with steps −995 and −1555;
  - seed 63: n0 regressed 717 ms, with steps −1721 and −727.

  In each seed the regressing node has a backward step larger than the regress. Seed 84 also hits, on two nodes (n2 914 ms with a −1421 step, n1 484 ms with a −1126 step).
- **Verdict:** in every case checked, the stepped node's clock caused the regress, and the regress is smaller than the step. **It is neither a SUT bug nor a simulator bug** (the step fault behaves as designed: a machine offset that never heals, `faults.rs:126-131`). **The property is too strict.**
- **Why it is harmless.** The renewal computes `expires_ms` from the raw event wall time (`crates/logic/lib.rs:3191`), not from the latched maximum `state.now_ms` (`lib.rs:7311-7316`), so a backward step lowers the published expiry. The holder's own deadlines stay consistent:
  - the fence timer compares the same clock (`lib.rs:3156`);
  - `node_authoritative` uses the monotonic anchor (`lib.rs:1011-1018`);
  - `HeldNodeLease::vouches` compares the *higher* latched `now_ms` with the lower expiry, which errs toward ending vouching sooner (`lib.rs:581-587`).

  A lower published expiry makes peers judge the lease dead sooner. That is the relative-skew case the envelope covers (`clock-envelope-enforced`), not a separate hazard.
- The validated generator of the excuse: `docs/testing.md:2903-2911` reports "none regresses further than that node's backward steps add up to" over 142 hits in fleet seeds 0..1600. The seeds checked here agree.

## The property

Within one lease generation, if an owner renewal v_{i+1} lowers `expires_ms` below v_i's by Δ > 0, then the writer machine's backward wall-clock steps between the landing of v_{i-1} and the landing of v_{i+1} must add up to more than Δ. Equivalently: `expires_ms − offset_at_sample` strictly increases across the landed versions of a generation, with no ε.

Why no ε is needed (by reading, `crates/logic/lib.rs:3186-3208`, `:2830-2850`): `expires_ms` is `now_ms + ttl` at the renewal's wall sample, and every renewal is a CAS guarded by the etag of the version it replaces. A version is therefore sampled only after the version before it landed: S_i < L_i < S_{i+1}. Then `expires_ms − offset_at_sample = true_sample + ttl` strictly increases. The only slack comes from the harness not knowing the sampling instant: a step that falls between S_i and L_i shifts the offset that the monitor reads at L_i. Bounding S_i below by L_{i-1} covers that case. This replaces the earlier "ε = renewal attempt bound" wording.

Judge only owner renewals: the writer domain is the lease's node, `expires_ms` changed, and the version is not a tombstone. A recovery claimant's stamp copies `expires_ms` unchanged (`log.state` `recovering` or `sealed`, written by another domain or by a restarted process of the same name). Dead-node GC writes `expires_ms 0`. Both appear in system traces (seed 13: `bucket @10622 n1 put nodes/n0.json … "claimant":"n1"`; seed 1: `bucket @47120 n1 put nodes/n2.json expires_ms 0`).

## Where the check goes

- **System DST, simulator monitor.** Replace the bare comparison at `sim/fleet/props.rs:343-354` with one net of the writer's backward steps in (L_{i-1}, L_{i+1}]. That needs each step's moonpool time: `run.note` stores only the text (`sim/fleet/run.rs:148-150`), and the step is applied at `sim/fleet/faults.rs:126-131`. Recording `run.clock(node).offset_ms` beside each lease mutation is the other way.
- Kind: always. Once a sweep shows it clean, it can be enforced. Today the kind is about 8k per 100k fleet seeds (`docs/testing.md:3036-3075`), all noise.

## Planted bug

On an ambiguous renewal, the readback path (`lib.rs:2700-2760`) re-sends the *previous* attempt's `desired` record, with its older `expires_ms`, under the new etag instead of recomputing it. The lease then lands with an expiry one cadence (about 3.3 s) lower than the version it replaces, with no step. A second option: compute `expires_ms` from `anchor_mono_ms` translated by a stale wall sample. Each makes peers judge the lease expired up to a cadence early while the holder's monotonic authority still runs, which is the overlap window the envelope argument excludes.

## Relation to existing checks

**Extends** `lease-expiry-regress` (system, watched). It turns a kind with about 8 000 hits per 100k that nobody reads into one that should be clean, and that catches a real expiry regression.

## From evaluation (synthesis, 2026-12-28)

- Coverage-balance: this and `lease-renewal-cadence` judge the same lease mutations and could be one monitor.

## Open questions

None open. The two questions below were investigated; see the Investigation Log.

### Investigation Log

#### Is lease-expiry-regress (seeds 4, 13, 44, 63) a SUT bug, a simulator bug or the property?

- Examined: the seed 13 trace (replayed with `CELLD_SIM_TRACE=1`, same hash as the sweep); the FAULT lines of seeds 4, 44, 63 and 84; `crates/logic/lib.rs:3151-3200, 7305-7316, 1011-1018, 581-587`; `sim/fleet/props.rs:343-354`; `sim/fleet/faults.rs:126-131`; `docs/testing.md:2903-2911`.
- Found: the regress equals the writer's backward step minus the time elapsed between renewals (seed 13: −1906 ms step, 975 ms apart, 934 ms regress), and in every checked seed it is less than the node's backward steps.
- Conclusion: the property is too strict; this is neither a SUT nor a simulator defect. The non-healing step is intended.

#### Is a step-driven regress acceptable by design, or should renewals publish `max(previous expires_ms, now + ttl)`?

- Examined: `crates/logic/lib.rs:598-614` (`anchor_mono_ms`: "`expires_ms` … is sampled here rather than when the write lands"), `:3151-3166` (authority ends at whichever comes first, the published wall deadline or the monotonic one), `:3186-3208` (renewal `expires_ms = now_ms + ttl`), and `:2702-2760` (zombie adoption: it requires `record.expires_ms > prior.record.expires_ms` and bounds the anchor by both the delta and the observed expiry, "a wall-clock step between the write attempts is present in one bound but not the other"). Also `docs/guarantees.md:396-407`, `docs/README.md:589`, and `docs/guarantees.md:269-272` (the clock envelope is skew < ttl/3).
- Found: the core deliberately publishes the raw wall sample and anchors its own authority to the monotonic instant of that sample. It never compares a renewal's expiry with the previous one, except in the adoption arm, and that arm refuses (fences on) an own record whose expiry went down.
  - Worked through for a holder whose clock steps back by s between renewals. With the raw sample, peers on a correct clock see the lease end s before the holder's own authority ends. With `max(prev, now + ttl)`, peers see the lease end at T1 + ttl while the holder's monotonic authority runs to T2 + ttl. Both leave an overlap, of s or of T2 − T1 (≤ s). The overlap is the relative-skew case that the ttl/3 margin covers. Publishing the max removes no overlap, and it decouples the published expiry from the anchor that the adoption arm and the fence rely on.
  - The evidence file's earlier wording ("it would also let the holder's published lease outrun its own monotonic authority") had the direction wrong: with the max, the published lease ends *before* the holder's monotonic authority, not after it.
- Not found: any doc that states monotonicity of `expires_ms` as a guarantee.
- Conclusion: resolved. A step-driven regress is the designed behaviour, so the property stays "net of steps". Strict monotonicity would flag designed behaviour.

#### What is the right ε?

- Examined: the CAS chaining of renewals (`lib.rs:3203`, `CasGuard::Match(prior.record.etag)`), and the zombie path (`lib.rs:2702-2760`; an adopted zombie was sampled after the version it replaces landed). Also the fault notes (`sim/fleet/run.rs:148-150`: text only, no time). Also the owner/non-owner writes in replayed system traces: `/tmp/dst-research-probes/clock/seed13-trace.txt`, and fleet swarm seeds 0-9 in `/tmp/dst-research-probes/I4/sys*.trace`.
- Found: the landed versions of a generation are sampled in strictly increasing true time, so `expires − offset_at_sample` strictly increases and ε = 0. The only harness slack is a step between a version's sample and its landing. "Sum of the writer's backward steps in (L_{i-1}, L_{i+1}] > Δ" is sound without knowing sample instants. The monitor must also skip recovery-claimant stamps (expiry unchanged) and GC tombstones (`expires_ms 0`); both kinds occur in seeds 1 and 13.
- Conclusion: resolved. There is no ε. The Property and Check wording changed accordingly.
