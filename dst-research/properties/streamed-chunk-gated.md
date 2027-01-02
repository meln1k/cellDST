# streamed-chunk-gated — each chunk and each later output of a request reveals only durable writes

Agent P1 (focuses: protocol and interface contracts, data integrity). Owned area: output-channel-holds.

## What led to it

- **The claim.** S15 (G:228-234; `types.rs:500-530`): "A response whose body streams takes one ticket for its head and one more for each chunk, because a chunk the producer makes after the release can reveal a later write." The same holds for a WebSocket frame per message, a TCP write per write, and `storage.sync()`.
- **The core is channel-blind** (`output_gate.rs:20-32`). It allows **one held output per (request, channel)**. `Effect::Release` names no op, only `(request, channel)`, and "`(request, channel)` is unique by construction — `State::validate` enforces it" (`types.rs:1460-1468`; `validate_held` `lib.rs:1361-1384`). So the shell must wait for each release before it takes the next ticket on that channel. That contract is checked only in validated builds.
- **What the core DST drives.** Each handler makes:
  - at most one write, at 0 to 10 ms;
  - at most one `Fetch`, at a time between the commit and the end;
  - one `Response` (`clients.rs:653-712`, `clients.rs:798-822` asserts "handlers answer or fetch").

  No handler emits a second output on the same channel, writes after an output it already released, or streams. The core's paths for a request that has already had an output released, then commits again (a `position` ticket opening a new barrier after `trail_open_barrier`), and then takes another ticket, are not exercised.
- **The system DST** runs no V8, and its scripted host answers once (`cell_host.rs`). The shell's per-channel holds in `js.rs` are run by neither DST. That part is a simulator gap no property here can close.

## Check

- **Kind:** always. It extends the core-DST monitor `read-before-durable` / `ack-before-durable` (`checks.rs:1086-1111`).
- **New workload** in `world/clients.rs`. With probability `stream_probability`, a handler:
  1. answers its head early, with a ticket observed at its start;
  2. commits a write (or a second write);
  3. emits K = 1 to 3 chunks, each a new `OutputAt{Channel::Response, observed: the write it saw}` taken only after the previous chunk's `Release`.

  **(I1) Correction.** Production sends each chunk as its own gate request: `GateRequestAt`, then `OutputAt` on the new request, `Channel::Response` (`crates/celld/js.rs:9097-9103`, `cell_dispatch.rs:48-67`). The ticket is `position` when the cell's committed position passed the handler's start sample, by any writer, and `observed` otherwise (`js.rs:746-776`). The workload reuses the `fetch` gate-request path in `world/gates.rs`, not a second `OutputAt` on the handler's request.

  A WebSocket-style variant uses `Channel::WsHibernatable`, one frame per message.
- **Oracle:** each chunk's release goes through `Checker::response_released` with the writes the chunk reveals (the `Reveal` model). `read-before-durable` must hold for every chunk. A new sub-kind, **chunk-before-durable**, flags a chunk that leaves the shell with no `Release` of its own.
- **Ordering clause:** chunks of one request leave in production order. A chunk released while an earlier one is still held is **chunk-reordered**.

## Planted bug

`Mutation::StreamOneTicket`: the simulated shell takes a ticket for the head only, and lets later chunks out at once once the head is released. That is the bug the S15 comment describes. The chunk that reveals the post-head write leaves before that write's proof, so chunk-before-durable or read-before-durable fires.

Second pin: `Mutation::TicketBeforeRelease`. The shell takes chunk k+1's ticket before chunk k's release. Validated mode panics with "request … has two outputs held on response" (`lib.rs:1376-1381`). Unvalidated mode shows what production would release.

**(I1)** Because production gives every chunk its own request, this pin must plant the shell bug directly, renamed `Mutation::TwoTicketsOneKey`: two tickets on one `(request, channel)`. By reading, an unvalidated build then releases the **newer** output on the **older** barrier's proof (`actor.rs:2886-2892, 4039-4057`), and read-before-durable fires. A chunk-k+1-before-release-k bug on separate requests is caught by **chunk-reordered** instead.

## Relation to existing checks

Extends `read-before-durable` (core DST, enforced; pinned by `ReadsBypassGate`, `ErrorsBypassGate`, `AckBeforeUpload`). It adds multi-output requests, write-after-release and the one-held-per-channel shell contract. `release-unheld` (contract, watched) judges that a release answers a held output once, but no workload produces a second output.

## Caveats

- This tests the core and a modelled shell, not `js.rs`'s real stream adapter. A planted bug in the real adapter is out of reach of both DSTs.
- The extra draws must come from a stream of their own so that older seeds keep their hashes (AGENTS.md, core DST conventions).

## From I1 (open-question investigation)

**How production tickets a chunk (by reading).**
- `op_stream_write` (`crates/celld/js.rs:9064-9105`) samples `egress_gate_request(&event_context(scope), channel)` for each chunk and awaits `await_egress_gate` before `response_stream_write`.
- `egress_gate_request` (`js.rs:746-776`) reads the cell's committed write position and compares it with the running event's start sample (`EgressFrame.before`, `js.rs:723-735`, pushed for the event's whole life at `js.rs:4759-4768`):
  - if the position advanced (any event's commit since this event started), the ticket is `Wrote` → `position: Some(current)`, `observed: None`;
  - otherwise it is `ReadOnly` → `position: None`, `observed: storage::observed_position`.
- `egress_gate_verdict` (`js.rs:835-864`) sends the ticket through `host_channels::request_gate` (`host_channels.rs:250-274`) to `dispatch_gate` (`cell_dispatch.rs:48-67`). That **routes a new core request for every ticket**: `app.gate_request` → `GateRequestAt` (`actor.rs:1482-1485`). It then holds the output as `Message::Output{request: <that new request>, ticket}`.

**So each chunk is its own core request.** It is not a second `OutputAt` on the handler's request. The same holds for `fetch`, service, RPC, queue, R2 and TCP egress. Only the handler's answer uses the activity's own request, once, in `LocalRequest::run` (`actor/local_request.rs:59-70`). `storage.sync()` (`js/storage_ops.rs:268-347`) always takes a `Wrote` ticket at the cell's committed position on `Channel::Sync`, through the same per-ticket gate request, even for a handler that never wrote.

**The core DST already models this path for `fetch`.** It routes a `GateRequestAt` and then holds an `OutputAt` on `Channel::Fetch` (`crates/sim/src/world/gates.rs:1-8, 79-150`). The chunk workload should reuse it with `Channel::Response`. The ticket must use production's rule: `position` when the cell's position passed the handler's start sample (any writer), `observed` otherwise. That differs from `World::egress`'s per-handler `wrote` flag (`gates.rs:44-66`).

**What two tickets on one (request, channel) would do in an unvalidated build (by reading).**
1. The shell's `Message::Output` arm does `gated_responses.insert(key, reply)` keyed by `(request, channel)` (`crates/celld/actor.rs:2881-2892`). A second ticket on the same key replaces the first sender. Its receiver then gets `RecvError`, which becomes `GateRefusal::Dropped` (`host_channels.rs:272`), and the first output fails closed.
2. The core keeps both: each `OutputAt` opens its own barrier or joins one as a follower (`crates/logic/output_gate.rs:97-170, 193-210`).
3. When the **earlier** barrier settles, its `Release{request, channel}` takes the map entry (`actor.rs:4039-4057`), which is the **newer** output's sender.
4. The newer output leaves on the older proof. If it reveals a later write, that is a write revealed before it is durable.

`State::validate` (`lib.rs:1361-1384`) is the only guard, and it is compiled out of release builds. **No production path does this today**, because every egress ticket gets a fresh request (`cell_dispatch.rs:48-67`). The hazard is latent: one shell refactor away. It does not warrant P1.

**Ordering in production.** The body pump awaits each chunk's write before it asks the producer for the next chunk (`js.rs:9086-9088`), so one chunk ticket is in flight per stream. "chunk-reordered" judges the simulated shell's ordering. It is not a property of the core.

## From evaluation (synthesis, 2026-12-28)

- Implementability: `chunk-reordered` in production's order is vacuous against the core; redefined to a both-tickets-outstanding variant. `TwoTicketsOneKey` panics in validated mode, so its pin runs in a release-mode test.
- dst-fit F1 proposed P3; the argument is by reading, so it is an open question rather than a priority change.

## Open questions


- Should the priority drop to P3? dst-fit F1 argues, by reading and unconfirmed, that what is new for the core is only a later position on one cell, which concurrent requests already produce, and that both plants are simulated-shell mutations. If so, the property is workload breadth and the S15 risk sits in `js.rs`.

### Investigation Log

#### Q1: Does production's stream adapter ticket each chunk with `observed` or with `position`?
- **Examined:** `op_stream_write`, `egress_gate_request`, `EgressFrame`, `start_cell_event`, `egress_gate_verdict`, `request_gate` and `dispatch_gate`.
- **Found:** both, by rule. `position` when the cell's committed position is past the event's start sample (any writer), `observed` otherwise. Each chunk is a fresh core request through `GateRequestAt`.
- **Not found:** a per-request chunk sequence on one request id.
- **Conclusion:** resolved. Model chunks as gate requests (like `raise_call` in `world/gates.rs`) on `Channel::Response`, with production's ticket rule.

#### Q2: In an unvalidated build, which held output does `Release{request, channel}` free when the shell took two tickets on one channel?
- **Examined:**
  - `actor.rs:2881-2900` and `4034-4060`;
  - `output_gate.rs:97-260`;
  - `host_channels.rs:250-274`;
  - `cell_dispatch.rs:48-67`.
- **Found:** the newer output's sender, on the older barrier's proof, while the older output fails as `Dropped`. Production never takes two tickets on one key, because each egress ticket is its own request.
- **Not found:** a production path that reuses a request id for a second ticket. `gate_write` (`actor.rs:1751-1754`) reuses one but has no callers (`rg '\.gate_write\('`).
- **Conclusion:** resolved. Latent hazard, guarded only by validate. Priority stays P2. The second pin becomes `Mutation::TwoTicketsOneKey`, which plants the two-tickets-on-one-key shell bug directly, so that an unvalidated run shows read-before-durable.

#### Q3: Should `Channel::Sync` get the same workload?
- **Examined:** `op_storage_sync` (`js/storage_ops.rs:268-347`), `Channel::Sync` docs (`crates/logic/types.rs:525-532`), `rg 'Channel::Sync' crates/sim/src` (no hits).
- **Found:** `sync()` always takes a `position` ticket at the cell's committed position through a gate request. The core DST never generates it.
- **Not found:** nothing missing.
- **Conclusion:** resolved. Yes, as a cheap variant: a `sync()` from a read-only handler exercises a `position` ticket from a request that made no write. The oracle is "settles only after a proof covering every write committed at the call".
