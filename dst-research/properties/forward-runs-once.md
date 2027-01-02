# forward-runs-once — a client request runs its handler at most once fleet-wide

Agent P1 (focuses: idempotency and replay, protocol and interface contracts). Owned area: forwarding-at-most-once.

## What led to it

- **The claim.** At-most-once forwarding is promised in three places:
  - G:417-419 and R:509-513: "the ingress retries only an attempt that provably did not start";
  - `crates/logic/routing.rs:3-18`: "Re-sending those would break at-most-once execution".
- **The rule.** `routing::Dispatcher::redispatch` (`crates/logic/routing.rs:44-61`) never re-sends an `Attempt::Ambiguous`. It allows one `NotOwner` and one `NeverConnected` retry.
- **The classification lives in the shell.** `classify_remote_attempt` (`crates/celld/main.rs:345-361`) does the following:
  - `StalePeerRoute` / `StaleTunnelRoute` → `NotOwner`;
  - `reqwest::Error::is_connect` → `NeverConnected`;
  - everything else → `Ambiguous`.

  The peer answers `409` + `STALE_ROUTE_HEADER` only from routing results, before any handler runs (`main.rs:2077-2094`, `main.rs:2202-2210`).
- **`RemoteRouteRetry::observe` resets the `Dispatcher` whenever the route's (node, epoch) generation changes** (`main.rs:403-418`). The retry budget is therefore per generation, not per request. A request that bounces across several generations can be sent several times. That is safe only if every bounce really means "nothing ran".
- **The core DST copies all of this** (`crates/sim/src/world/clients.rs:141-178` `Retry::failed`, using the real `Dispatcher`), but it generates only two kinds of bounce (`Bounce`, `clients.rs:66-72`):
  - `Stale`, from a peer core's routing answer before `run_handler` (`clients.rs:470-483`);
  - `Unreachable`, decided at arrival from the partition state or a down process (`clients.rs:380-397`).

  **By reading, no simulated forward ever fails after the peer admitted it.** A forward's reply always reaches the ingress, or the ingress process dies, in which case the client fails (`fail_requests` `clients.rs:569-592`). `Attempt::Ambiguous` appears nowhere under `crates/sim/src` (`rg 'Attempt::'` finds only `clients.rs:153, 162`). So the branch that carries the at-most-once guarantee never runs.
- **No oracle counts handler runs per request.** `answered-twice` (contract, watched) judges only that the core routes each `RequestId` once per process (`contract.rs:498-502`). A forwarded copy is a new `RequestId` on another process.
- **Run** (`$B --swarm --seed 1`): forwarded 639, bounced 8, so forwarding and bounces are common. The output is in the shell transcript only; it is reproducible with that command.

## SUT and simulator code

- SUT: `crates/logic/routing.rs` (`Dispatcher`), `crates/celld/main.rs:345-445` (`classify_remote_attempt`, `RemoteRouteRetry`), `dispatch_forwarded_fetch` `main.rs:1926-2100`.
- Sim: `crates/sim/src/world/clients.rs`:
  - `run_handler` `:653` is where a handler is admitted: `req.admitted = t`, `req.epoch = Some(epoch)`;
  - `bounced`/`redispatch` `:537-567`;
  - `Retry::failed` `:144`.
- Check home: `crates/sim/src/checks.rs`, a new `Checker::handler_admitted(op, process)` called from `run_handler` after the published-epoch test. It keeps a map `op → first process`, and a second admission of the same `op` on any process is **handler-ran-twice**. The `op` is the client operation id (`Req.op`). Liveness goals resend under new ops (`liveness.rs:141-149`), so they are not double-counted.

## Failure scenario (needs a new fault)

1. The ingress forwards a write to owner B. B admits it, and the handler commits.
2. The reply is lost: the connection resets after the request bytes were written, or the ingress's forward times out while B's handler runs.
3. Production must classify this as `Ambiguous` and fail the client. A regression that classifies it as `NeverConnected` re-sends it. Plausible regressions:
   - a `reqwest` timeout mis-mapped as connect;
   - a tunnel error type added to the `NotOwner` set;
   - a peer that answers `409 stale route` after an abort during handoff.
4. If ownership moved in between, the second copy runs at the new owner. The write applies twice.

## Fault to add (core DST)

A forward reply lost after admission: with probability p per forward, the peer runs the handler but the ingress sees a failure after a delay. Model the failure as a `Bounce::Ambiguous` that `Retry::failed` maps to `Attempt::Ambiguous`. Draw it from its own stream so that older seeds keep their hashes (AGENTS.md).

## Planted bug

`Mutation::RetryAmbiguousForward`: the simulated ingress maps the new ambiguous bounce to `Attempt::NeverConnected`, the way a mis-classified timeout would. A second candidate, which needs no new fault: `Mutation::AbortBouncesStale`, where `abort_requests` (`clients.rs:595`) bounces a forwarded, already-admitted request as `Stale` instead of failing it.

## Relation to existing checks

New. `answered-twice` and `answer-unasked` (contract, watched) are per process. `fork` (system DST) would see a doubled append only if that DST forwarded, and it does not: the client follows a 307 instead (`wire.rs:432-475`).

## Caveats

- A client-level retry is not a violation. Only a re-send of the same client op by the ingress counts.
- A WebSocket message is not a request. Exclude `Via::Client` upgrades, or key on (op, message).
- The real shell's classification (`classify_remote_attempt`) is not run by the core DST. The property tests the core plus the copied retry policy. A system-DST version would need forwarding in `wire.rs`.
- **(I1)** Production has a second re-send layer below that policy. `peer_tunnel::send_inner` (`crates/celld/main/peer_tunnel.rs:447-460`) re-sends a `Bytes` request on a fresh tunnel after any pooled-tunnel failure, including one after the request was written. The core DST must model this layer, or the check cannot see the at-most-once hole that exists today (by reading). See "From I1" below.

## From I1 (open-question investigation)

- **The oracle counts admissions.** `docs/README.md:509-513` says celld "retries only an attempt that provably did not start", and `crates/logic/routing.rs:7-13` says the same: only a never-established connection may be re-sent. A read that runs twice has already broken the promise. `handler-ran-twice` is keyed on `run_handler` admission (`req.epoch = Some`), and a double read is a violation, not a watched hit.
- **A production re-send outside the modelled policy, found by reading.** `peer_tunnel::send_inner` (`crates/celld/main/peer_tunnel.rs:427-461`) sends a forwarded fetch or RPC on a pooled tunnel first. If `send_on_tunnel` fails, it sends the request again on a fresh tunnel whenever the body is `Bytes` (`:447-460`). It does this for any error. `send_on_tunnel` uses hyper's `SendRequest::send_request` (`:464-473`). In hyper 1.11.0, that call returns `Err(IncompleteMessage)` when the connection hits EOF after the request was written and before the response head arrived (`hyper-1.11.0/src/proto/h1/conn.rs:470-473, 500-504`), and `Err(Io)` on a reset. Only `try_send_request` (`client/conn/http1.rs:243-262`) can tell "never sent" apart from these. This replay happens below `classify_remote_attempt` and `RemoteRouteRetry`, so the `Dispatcher` policy never sees it. The owner keeps no dedupe by request id: `REQUEST_ID_HEADER` is used only for abort routing (`peer_tunnel.rs:179-183`), and `rg -i 'dedup|seen_request|idempot'` finds nothing on the request path. The trace:
  1. The ingress checks out a pooled tunnel and writes the request.
  2. The owner admits the handler, and the handler commits a write.
  3. The tunnel's TCP connection resets or closes before the response head is sent.
  4. `send_inner` sends the same request again on a fresh tunnel.
  5. The owner runs the handler a second time.

  **Neither DST runs this code.** The core DST copies only the `Dispatcher` policy, and the system DST does not forward (`crates/celld/sim/moonpool/wire.rs:423, 465` follow a 307). By reading, at-most-once fails today in production on a tunnel that dies mid-request. The check as specified in the core DST would not see it.
- **Scenario addition.** The new "reply lost after admission" fault should also model the pooled-tunnel replay: the first attempt dies after admission on a pooled connection, and the simulated ingress re-sends once at once, as `send_inner` does. With that, the check is expected to fail in the core DST (suspected, by reading; see the synthesis note). Without it, the check only guards the `Dispatcher` and the classification. The bug can then be confirmed with a system-DST forwarding path and moonpool's `RandomClose` network fault, which closes connections mid-I/O (moonpool `network/config.rs:188-189`).
- **The abort path cannot produce a 409.** The owner sends `409` + `STALE_ROUTE_HEADER` only for routing answers made before any handler runs: `Route::Remote` and `CapacityExhausted` (`crates/celld/main.rs:2073-2092, 2198-2206`), and a peer-auth `WrongTarget`, for example in `internal_abort` (`:2116-2123`). A rejected tunnel establishment surfaces as `StaleTunnelRoute` (`main/peer_tunnel.rs:370-376`). A forwarded request that was admitted and then aborted ends in `local.run` returning one of two things:
  - `LocalRequestFailure::Handler` → `internal_do_worker_error` → 500 with `HANDLER_FAILURE_HEADER` (`main.rs:1596-1612`). The ingress treats that as complete and does not retry (`main.rs:1221-1235, 1275-1280`).
  - `OutputGate` → `peer_gate_failure`, a 500 without the header (`main.rs:335-344`). It returns as an ordinary response and is not retried.

  The simulator's `abort_requests` (`crates/sim/src/world/clients.rs:594-614`) fails the client, which matches production.
- **More than two sends of one request are possible even with honest bounces.** `RemoteRouteRetry::observe` resets the `Dispatcher` on every new `(node, epoch)` (`main.rs:403-418`). Within one generation, a request can be sent at most twice: the first send plus one `NeverConnected` retry. A `NotOwner` blocks that generation (`blocked = true`, `:427-433`), and the loop waits (10 to 250 ms backoff, `:482-498`) until routing yields a new generation or `operation_deadline_ms` runs out (`:1101-1118`, default 15 s, `docs/README.md:509-510`). So the number of sends is bounded only by the number of generations seen within the deadline. Separately, an epoch-0 capacity refusal re-sends without limit, paced every 25 ms, with no budget and no deadline check in the loop (`main.rs:1294-1307`). Honest bounces carry no safety cost, but a mis-classification is multiplied by these counts.

## From evaluation (synthesis, 2026-12-28)

- dst-fit F1 and wildcard W1: the core DST check judges only the core DST's copy of the dispatcher policy. The catalog now gives the property three homes: an integration test of `send_inner`, a system DST forwarding model that runs the real `peer_tunnel`, and the core DST monitor as a cheap watched model guard. Priority stays P1 because it now has a home that runs production code.
- Status is now `fails today (traced path)`, backed by the independent re-derivation logged below.

## Open questions


- Does the double execution reproduce at runtime (the `send_inner` integration test), and does hyper's server drop the owner's service future on every such break, so that `AbortPeerFetchOnHangUp` (`main.rs:5076-5106`) fires for DO fetches? `rederive-forward.md` lists both as not verified. The first decides whether the fix is urgent; the second decides how much of a first copy's effect survives (RPCs have no hang-up guard at all).

### Investigation Log

#### Q1: Should the oracle count admissions or commits?
- **Examined:** `docs/README.md:509-513`, `docs/guarantees.md:417-418`, `crates/logic/routing.rs:3-18`.
- **Found:** the promise is that celld "retries only an attempt that provably did not start". Under that promise a re-run read is a violation.
- **Not found:** any doc that limits the promise to writes.
- **Conclusion:** resolved. Count admissions. A double read is **handler-ran-twice**.

#### Q2: Can an admitted, then aborted, forward come back to the ingress as anything other than a failure?
- **Examined:**
  - `dispatch_forwarded_fetch` (`main.rs:1926-2100`);
  - `internal_do_worker_error` (`:1596-1612`);
  - `peer_gate_failure` (`:335-344`);
  - the RPC peer path (`:2180-2210`);
  - the ingress handling of `STALE_ROUTE_HEADER` and `HANDLER_FAILURE_HEADER` (`:1172-1235`);
  - `peer_tunnel::send_inner` and `send_on_tunnel` (`main/peer_tunnel.rs:427-473`);
  - hyper 1.11.0's `send_request` and `try_send_request`, and its EOF handling.
- **Found:**
  - A stale-route 409 comes only from routing results or `WrongTarget`, all before a handler runs.
  - An aborted handler ends as a 500 that is never retried.
  - But `send_inner` re-sends a `Bytes` request on a fresh tunnel after **any** pooled-tunnel failure. That includes `IncompleteMessage` after the request was written. This is a duplicate-execution path below the retry policy.
- **Not found:**
  - any owner-side dedupe by request id;
  - a use of `try_send_request`.
- **Conclusion:** resolved. The abort path is safe. A separate at-most-once hole exists in production by reading, at `peer_tunnel.rs:447-460`, and is unseen by both DSTs. The scenario now includes modelling it.

#### Q3: Does the per-generation reset allow more than two sends with honest bounces?
- **Examined:** `RemoteRouteRetry` (`main.rs:384-499`), the dispatch loop (`:1011-1320`) and `Dispatcher::redispatch` (`routing.rs:44-61`).
- **Found:**
  - at most 2 sends per generation;
  - a new generation resets the budget, bounded only by `operation_deadline_ms`;
  - epoch-0 capacity refusals loop unbounded at a 25 ms pace (`:1294-1307`).
- **Not found:** a whole-request send cap.
- **Conclusion:** resolved. Yes, more than two sends happen. This is load, not safety, while bounces are honest.

#### Does production's `peer_tunnel::send_inner` re-send a request the owner already admitted?

- Examined (independent re-derivation, `/tmp/dstr/rederive-forward.md`): `main.rs:1136-1151, 1395`; `main/peer_tunnel.rs:333-340, 427-473, 527, 612-631`; hyper 1.11.0 `client/conn/http1.rs:213-266`, `proto/h1/dispatch.rs:713-729`, `proto/h1/conn.rs:470-474, 501-505`; the owner path `peer_tunnel.rs:84-293`, `main.rs:1926-1995, 2168-2195, 5076-5106`.
- Found: `send_inner` replays a `Bytes` body on any pooled-tunnel error; `send_request` discards whether the request was sent, and an EOF after the write yields `IncompleteMessage`; the owner keeps no seen-set of request ids; the core's `Ambiguous` classification never sees the first failure. Wildcard W1 traced the same path and the `NeverConnected` re-dispatch after an owner death.
- Not found: a runtime reproduction; whether hyper's server drops the service future on every break.
- Conclusion: resolved by an independent trace. The catalog marks the property `fails today (traced path)` for the production guarantee; the core DST clause judges only a copy of the policy.

## Synthesis note (catalog sync after the open-question investigation)

- Superseded at evaluation: the catalog first kept this property out of `fails today` because the trace lacked a file:line per step. An independent re-derivation (`/tmp/dstr/rederive-forward.md`, logged above) then supplied one, so the catalog now marks it `fails today (traced path)` for the production guarantee. Priority stays P1.
