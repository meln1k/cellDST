# peer-auth-no-member-refused — a signed peer request between current fleet members is never refused by authentication

Agent P3 (focus: security boundaries). This focus yields little for celld, as explained below. This is the one property it gives.

## The security pass

- **Peer authentication** (`crates/celld/peer_auth.rs`):
  - HMAC-SHA256 over method, path, body hash, source, target, timestamp and a 16-byte nonce (`:265-275`);
  - a ±30 s wall-clock window (`CLOCK_WINDOW_MS`, `:22`);
  - an in-memory replay cache of nonces kept for 60 s, capped at 1 000 000 entries, which refuses with `ReplayCapacity` (503) when full (`:23-29, 236-247`).
- **What the system DST runs.** Every node gets `PeerAuth::new([0; 32], node)` (`sim/fleet/node.rs:276`). The harness transport signs each request afresh (`sim/moonpool/wire.rs:202`), and the shipped `peer_routes` verify it. So only `verify` is exercised.
  - The secret bootstrap `load_or_create` (`:281-300`), a conditional create with a re-read on a lost race, is not run.
  - Neither is the production signing path (`node_log.rs:2397, 2426`). By investigation, the harness's `wire.rs:202` signs once per `post` call, exactly as `SignedPeerTransport::post` does (`node_log.rs:2381-2401`). Only the transport differs, so the signing *policy* that the sim runs matches production.
- **No adversary in either sim.** No forged, replayed or cross-fleet request exists, so "an unauthenticated party cannot act" cannot fail there. Its home is unit tests.
- **Other boundaries:**
  - The drain token is advisory by design: a corrupt token counts as claimable (`drain_token.rs:43-44`).
  - Cell isolation is the cell-scope charset (S62, `logic/cell.rs:20-25`), a pure function, best unit-tested.
  - The reserved bucket prefixes (S64) are an operator rule. The lost-record fault models its one violation.
  - None of these gives a DST property.
- **What is left.** The availability side of authentication: *false* refusals between members. Three can arise:
  - **wall-clock skew past 30 s**: the system DST steps ±2 s, so this needs P4's clock work;
  - **a replay rejection** of a request the client legitimately re-sent with the same headers, for example a retry or hedge path that re-uses a signed builder;
  - **a full replay cache under load.**

  Each turns a peer append or handoff into a failure. The node log then degrades to bucket acknowledgements, and handoffs fail.

## Check

- **Kind:** never. It is a simulator monitor in the system DST: the harness's wire server records every `VerifyError` that `peer_routes` returns.
- **The finding.** A refusal `Unauthorized`, `Replay` or `ReplayCapacity`, for a request whose source and target are both live fleet members by the bucket's leases at that time, is `peer-auth-refused`.
- **Excuses:**
  - any refusal while the two machines' clocks differ by at least ttl/3: that is outside the documented clock envelope (`docs/README.md:589`, `docs/guarantees.md:269-272`). Inside the envelope the 30 s window can refuse only if ttl/3 > 30 s, that is `CELLD_TTL_MS` > 90 000, which validation allows (`crates/celld/env_vars.rs:279`, positive only).
  - `WrongTarget` after the target restarted under the same name. That is not an authentication fault.
  - `IncompatibleVersion` during a deploy. Not modelled.
- **Why this kind:** with a fixed shared key and no adversary, any such refusal is a defect: in signing, in retry or hedging, in the clock window, or in cache sizing.

## Scenario

- **Today:** fleet posture (peer appends) and the `drain` extra (handoffs) exist. Clock steps of ±2 s stay far inside the 30 s window.
- **Simulator gaps:**
  1. steps or drift beyond 30 s (shared with the clock-envelope work);
  2. ~~the production signer instead of the harness signer~~. Withdrawn: no shipped path re-sends signed headers (Investigation Log), and the harness signs per call as production does.
- Coverage: none required beyond a peer request after a ≥ 10 s clock step between the two machines, in at least 5 of 100 seeds, so that the window logic is reached.

## Planted bug

Tighten `CLOCK_WINDOW_MS` (`peer_auth.rs:22`) to 1 000. Machines stepped by more than 1 s then refuse each other's requests, which the ±2 s steps of today's fault mix produce. The earlier replay plant (a hedge re-sending the same signed headers) would have to be planted in the harness's `wire.rs` signing and in `node_log.rs` together, since no shipped path builds headers once and sends them twice.

## Relation to existing checks

- **New.** Downstream symptoms only: `log-degraded-at-end` (watched), `drain-stalled` (watched), and `reopen-stuck` (core DST, watched).

## From evaluation (synthesis, 2026-12-28)

- dst-fit: unit-test territory; the home moves to a test of `PeerAuth::verify` plus config validation of `CELLD_TTL_MS`. Implementability: a system DST form needs a verify hook, because the harness sees only the refusal's status and message. Priority stays P3.

## Open questions

- (needs human input: by reading, the documented envelope is skew < ttl/3 and the auth window a fixed 30 s, so the two disagree only for `CELLD_TTL_MS` > 90 s, which nothing forbids) Should the peer-auth window follow the lease TTL (for example `max(30 s, ttl)`), or should `CELLD_TTL_MS` be capped at 90 s? It decides whether a refusal between members inside the envelope with a long TTL is a defect or a configuration error. The property itself is unaffected: it excuses skew ≥ ttl/3.

### Investigation Log

#### Does any shipped retry path re-send a signed request without re-signing?

- Examined: every `sign`/`signed_headers` call in `crates/celld` outside `sim/` (`node_log.rs:2397, 2426`, `main.rs:675`, `main/peer_tunnel.rs:366`, `peer_probe.rs:127`, `operator_cell.rs:131`); the hedge (`node_log.rs:2905-2945`: the hedge calls `post_append_to` again, which calls `transport.post`, which signs again); `rg 'try_clone\(\)'` outside tests and sim (no hits); and `crates/celld/Cargo.toml:68` (`reqwest` with `rustls-tls, stream, json`, and no retry middleware crate).
- Found: each attempt builds and signs its own request with a fresh nonce, and `reqwest::RequestBuilder` is consumed by `send`, with no clone in shipped code. hyper's own retry of a request on a pooled connection that closed (`retry_canceled_requests`) applies, per hyper-util's documentation, only before the request was written, so the receiver never saw a first copy. That point was not checked against the vendored hyper source. The harness (`sim/moonpool/wire.rs:195-210`) signs per call too.
- Not found: any path that re-sends signed headers.
- Conclusion: resolved. The replay planted bug and simulator gap 2 are withdrawn. The property now guards the clock window, cache capacity, and any future signing refactor.

#### Is a skew above 30 s an operator error, or should the window follow the lease TTL?

- Examined: `peer_auth.rs:15-29` (`CLOCK_WINDOW_MS = 30_000`, replay retention 60 s), `docs/README.md:585-590` and `docs/guarantees.md:253-282` (envelope: clocks agree within a third of `CELLD_TTL_MS`), `docs/security.md:60-70` ("a clock limit", with no value), and `crates/celld/env_vars.rs:265-284` (`CELLD_TTL_MS` validated only as positive).
- Found: a skew above 30 s is outside the documented envelope at any TTL up to 90 s. Beyond that TTL, the envelope admits skews that the window refuses. No doc reconciles the two.
- Conclusion: partly resolved. The property excuses skew ≥ ttl/3. Whether the window or the TTL should change is a design decision (open question above).

Note (not a question): confidence is low. This property is kept for completeness of the security focus and should rank last.
