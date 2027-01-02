# Testing

celld makes three promises:

- An acknowledged write is durable.
- A cell has one writer at a time.
- Code written for Cloudflare Workers and Durable Objects operates the same on
  celld.

We test the API contract by differential execution against workerd, the
coordination protocol by model checking and deterministic simulation, and the
full system by fault injection on live fleets.

## Conformance: two runtimes, one output

We run the same Workers and Durable Objects programs on workerd, Cloudflare's
production runtime, and on celld, and the outputs must match. workerd supplies
the reference output, so the expected behavior does not depend on celld.

Each new API adds fixtures to the corpus. We also port the workerd Durable
Objects contract tests, its web-platform globals tests, and the upstream Web
Platform Tests. Before a release, we replay storage, SQL, alarm, stream,
WebSocket, and lifecycle scenarios through the full `celld` binary in each
deployment mode.

## Specification: exhaustive at small size

The coordination protocol is specified in TLA+. Heyang Zhou wrote the
specifications against celld v0.1.0. His model checking found four bugs and a
split-brain that lost an acknowledged write. All are fixed. None had surfaced
in our own review or testing.

At a small configuration, the checker visits every reachable state. The model
grants a linearizable object store and perfect shared clocks, so a violation
needs no clock skew or storage anomaly. The invariants are one writer for each
epoch and no lost acknowledged write. The checker also verifies that the epoch
in the key stops a stale owner's late writes from losing an acknowledged write.

Each configuration pins an expected verdict, and most verdicts are failures:
each models a past protocol bug or a deliberately broken checker, and must
produce its counterexample.

A redesign of the write-acknowledgment fence was checked before it was built.
The check found an eight-state counterexample against the old version: a
dormant cell resumes at its old epoch while its release is in flight,
acknowledges a write, and the following takeover restores without it. The fix
shipped, and the counterexample stays as a pinned failure.

The checker also removed code. celld once sealed a cell's durable history at
restore. The verdicts showed that the seal only prevented the return of an
unacknowledged write, which celld does not promise, and that it could turn a
recoverable ordering error into permanent data loss.

We update the specifications by hand with protocol changes. They do not run in
continuous integration. A separate record tracks what the model does not yet
describe, including guarantees weaker than the code's.

## Simulation: the protocol under adversarial schedules

The dangerous bugs are in coordination: a crash during an ownership handoff, a
lease renewal that races a takeover, an alarm against a partially restored
cell. These windows are too narrow and too rare to wait for.

The coordination protocol is therefore a
[pure decision core](https://github.com/denoland/celld/tree/main/crates/logic)
with no I/O. The clock, the randomness, and the object store are interfaces
that a simulator drives. The simulated store injects latency, compare-and-swap
races, and lost responses. The clocks drift, and a node can crash at each
await point. Scripted adversaries play the cells, such as a handler that never
returns or a write stream that stops halfway. V8 is not deterministic, so it
stays out of the simulation.

A seeded scheduler drives each run, so a failure reproduces exactly. We check
safety (two writers in one epoch, a lost acknowledged write, an expired lease
that returns) and liveness (each armed alarm fires, ownership settles on one
node after a crash). A property must survive tens of thousands of seeds, and
the core protocols have run through millions of schedules. Deliberately broken
protocol variants verify that the checkers detect the faults.

### The simulator in this repository

[`crates/sim`](../crates/sim) covers the core of this design. It runs
several `celld-logic` cores in one thread, on one simulated clock, against
one simulated bucket. A simulated shell carries out each effect the way
`crates/celld/actor.rs` does. A cell is a scripted handler that can commit
one write and answers through the output gate. A handler can also call a
third party mid-request, which waits at the gate too, and can upgrade its
request to a WebSocket, whose messages are requests of their own. An alarm
handler that consumes or re-arms its alarm can call a third party after
its commit, as often as a request handler does, through the same gate.
Top-level
Worker requests borrow idle resident isolates. Some clients give up before
they hear back, an operator evicts cells by hand and shuts nodes down, a
balancer gives idle cells away, and the log tier nudges node leases. A node
that shuts down or gives a cell away offers it to its peers until one
acquires it, as `AdoptReleased` and the peer's handoff endpoint do in
production. A drain first claims the fleet drain token, one bucket object
written under its ETag, so that donors hand off one at a time: it retries
every second for up to three quarters of its shutdown budget, then hands off
unserialized, and it releases its claim on the way out. In seeds with a
balancer, a fresh process runs the first-readiness gate
(`drain::fleet_status`) over the token and the node leases every second, and
balances only once it is ready. A node can also be replaced in place: its
process preserves its cells and exits, and the replacement reads each
cell's owner record and, where it still names the node at the database's
epoch, claims the next epoch and reuses the database as that epoch's
eviction snapshot. An idle eviction or a cleanup
keeps the closed database on its node as an eviction snapshot, and the
node's next activation of the cell opens it instead of reading the bucket,
unless that activation took the cell over. A database a crash or a fence
left live goes once nothing opens it again: when the node opens a later
epoch of the cell, or when a process starts and the disk holds a later epoch
of it, live or an eviction snapshot (denoland/celld#311). An eviction or a cleanup stops
its cell as `report_stopped_when_released` does, attempt after attempt: an
eviction first captures its handoff snapshot, and a request that reaches the
cell can take the eviction back only until that capture ends; then the final
upload has 10 s, a failed attempt retries after 50 ms, and only a failed
attempt reads a bounded stop's deadline. In half of the swarm seeds, owners
also run epoch GC every 5 s: list the cell's epochs, plan with
`epoch_gc::plan`, read the owner record, then delete each epoch prefix below
the restore chain's base, one bucket call per step. In half of the swarm
seeds, some or all bucket restores page their cell (`CELLD_LTX_PAGED`): the
epoch's marker lands before the cell serves, names the epoch it continues
and takes a txid of its own, as production's does, and the epoch then continues
the chain below it from the restored position instead of opening at the
first one. A restore walks the chain with production's own rule
(`celld_logic::epoch_chain::Walk`, which `EpochChain::build` calls too):
down from the newest listed epoch, clipping each lower epoch below the cut
above it, linking only an epoch that ends exactly at that cut, and stopping
at one that opens at the first position. Below a linked paged epoch whose
marker is still listed, it links only the epoch the marker names, passing
the ones between unlisted: a fenced owner's late upload can end one of them
at the same cut with other writes. A paged cell pins epoch GC until its
background fill completes, a few seconds later. Every fill here completes;
production can turn the fill off, and such a cell pins epoch GC for as long
as it stays open. Page faults themselves are not modelled: a paged cell
holds its whole database from the start. Nor are markers written before
markers named their source, which production still links by the cut alone,
or the marker's read: the simulator takes a listed marker's source from its
prefix, where production reads the object. A deploy moves a node's resident
cells onto a new application generation, which restarts each runtime on its
open database; in half of the swarm seeds, some of those restarts fail
during the chaos window, as new code that does not load would. A write can set or clear its cell's alarm, which lives in the
database like any other write, with its installation id: opening the
database at a new epoch moves the id into that epoch, as production's wake
record does. Its wake entry goes to the bucket, a timer fires it on the
owner, and each node scans the due wake entries every second to wake cells
nobody holds. One node holds the advisory waker role, a lease in the bucket,
and hints the cells whose owner is dead or absent. Old entries go only below
a retirement certificate, which an owner raises once it has proven its
current alarm durable and its ownership current. Its eager delete of them
can fail, and every node's collector lists the entries each second, deletes
those the certificate retires, and wakes the due cells it does not. Each of
these bucket calls can fail like any other.

The simulated shell carries out every effect the core can return, and sends
every event production sends, in its timed form.

Half of the swarm seeds run the fleet posture (`CELLD_DURABILITY=fleet`,
`--fleet`), modelled in `crates/sim/src/world/node_log.rs`:

- Each process leads a log with up to two followers on other machines.
  Each commit ships to them, and once both have confirmed it, the output gate
  checks the exact cell owner before releasing the response. Clean and
  already-proven outputs also need a fresh owner read after their sample,
  unless an earlier read of the residency still holds under the node lease
  (below); samples arriving after a read was issued cannot share its
  result. A failed or missing owner read refuses output, including during
  a bucket outage.
  This output-authority candidate is not yet accepted: the broader seeded
  comparisons, fleet recovery and production delayed-egress gates remain open.
  Every 2 s the
  bundle loop puts one bundle per session in the bucket, holding every open
  database with writes past what the bucket covers. A bundle counts for the
  gate only if the record is still open at its log epoch when it lands;
  otherwise its shipper degrades. It counts for no restore: a stop's final
  upload, a fold or a recovery copies its rows into the cell's prefix, and
  so does compaction: once credited bundles cover a few rows of an open
  cell epoch past its prefix, its owner folds them in. On the 30 s tick,
  bundle GC deletes every bundle of its own session whose rows the per-cell
  layout covers, judging an epoch it holds open by its own coverage; a boot
  that recovered its predecessor deletes every earlier generation's
  bundles.
- The first fleet proof of each log epoch waits for the activation fence:
  a lease write must carry the record with `may_have_fleet_acks` set before
  any proof of that epoch credits. Without one within 10 s, the shipper
  degrades; the record keeps the flag, and the next proof waits again.
- A follower that has not confirmed a frame within 1.6 s degrades its
  leader: nothing ships, and the gate waits for bundles. So does a member
  that `log_evict` judges gray from the latencies of its appends and of
  the idle probes the posture watch sends, and every member stalling at
  once, which the leader takes for its own partition: it then recruits no
  one until a member answers. While degraded, the posture watch runs
  `maintain` about once a second, backing off to 10 s, and the 30 s tick
  runs it in any posture. It reads the peers' leases, a bucket call that
  can fail. Once no round is outstanding and the bucket holds everything
  the log shipped, the leader reopens the log at the next log epoch with
  the first two peers live by its own clock. A healthy log reopens only to
  grow wider. The new epoch has no fleet acks yet, and its followers hold
  only the rows shipped after the reopen.
- A cell epoch that ends without its final upload, after a reset or a fence,
  keeps what its log shipped or a bundle covered as a tail. The cell's next
  activation on that process first folds in the session's bundles and what
  its current followers hold of the cell, as `fold_cell` does, and drops the
  tail. If the session may have fleet acks and no follower that answers
  holds the whole log epoch, the activation fails rather than open a
  database missing acknowledged writes, while any member's answer can still
  change: a member does not answer, or a round is still out at that log
  epoch. Once every member answers and none is, the fold degrades the log
  if it is still active, since a member that lacks acknowledged rows never
  gets them back, declares a bounded loss for that log epoch, as recovery
  does, and the activation goes on.
- Taking over a cell whose dead owner's log is not sealed, or restarting
  after such a process, first recovers that log, once the dead lease has
  expired by the recoverer's clock. Recovery runs step by step, as
  production's does. It claims the log in the lease body (`Recovering`, with
  its node as claimant), which fences the dead session's renewals. A node
  that finds another's live claim waits for the seal, and takes the claim
  over once the claimant's heartbeat, beaten every 5 s, is 30 s stale. The
  claimant then seals every follower that answers, so the dead leader can
  prove nothing more, and uploads what they hold. A booting process answers
  for its follower disk while it waits, and a crash can kill it there. A
  session that never proved a write through the fleet has nothing to lose,
  and seals what it gathers. One that may have (`may_have_fleet_acks`) and
  has no follower holding the whole session waits for every follower that
  might come back, then declares a bounded loss, and the oracle forgets what
  that loss covers. Recovery drains every bundle of the session first, and
  seals the log only while it still holds the claim. It reads and writes the
  bucket, so it fails, times out, or applies with its answer lost, as a
  bucket call does, at boot too, and a recoverer that dies or is cut off
  between steps leaves its claim to go stale. The maintenance sweep of dead
  leaders is not modelled.
- A graceful exit seals its own log if its prefixes hold everything it
  shipped and bundled, and no tail waits for a fold.

Most swarm seeds, and the chaos runs, have some handlers throw at the end of
their turn, after any write they made. As in production, the error answer
takes the same output-gate ticket as a success (`answer_ticket`), and waits
for its arm gate. A handler stopped under it, by a closed database, fails
outside its turn and reveals nothing.

Half of the swarm seeds also model memory (`--memory ROOM`, `Memory` in
`crates/sim/src/lib.rs`). A process holds a fixed base, a fixed amount for
each V8 heap its cells' realms live in, and a fixed amount for each database
it has open, and each load sample reports that to the core, as it is sampled
before the first lease and every second after. The machine is sized so that
the core's ceiling (`from_limits`: 80% of the machine) is crossed a little
above ROOM open cells in one heap and its resume line sits just above ROOM.
A node over the ceiling sheds, and its lease tells peers it is pressured and
whether it has headroom. In half of those seeds, memory also surges during
the faults: a process holds 20 MB to 400 MB more for one to five seconds,
which no cell owns, so shedding cells cannot give it back.

Every seed places each starting runtime on a heap, as `runtime.rs` does with
`isolate::place_cell`: the fullest heap of the current generation with room,
or a new one. The core hears the heap and evicts from the heap closest to
empty, and a heap is freed, with its memory, when its last cell leaves.
Production lets a heap hold 32 cells, which a fleet this small never fills,
so the swarm also draws a limit of 1, 2 or 3.

In half the swarm seeds the shell also condemns heaps during the faults
(`Faults::condemns`, 2 or 6 a minute), as celld condemns a heap that stays
over its V8 limit after a full collection: placement skips the heap, every
load sample reports it to the core (`Event::HeapsCondemned`) while it holds
a cell, and it is freed once the last has left. The core moves each cell
off it through the swap pump at once, cancelling what the cell runs. A
deploy moves a cell before its maximum age only at a safe point, so it
holds no room a condemned heap's cell waits on
(`a_condemned_heap_moves_while_a_deploy_waits` in `crates/logic`).

In half the swarm seeds a drain has a grace (`SimConfig::drain_grace_ms`,
2 or 10 s, as `CELLD_DRAIN_GRACE_S`): a cell in the handoff batch finishes
the requests and alarm it runs before it is handed off, and only the core's
`Timer::DrainGrace` cancels what still runs (`DrainGraceCancelled`). As
in `main.rs`, the stop budget is the grace plus 20 s, so the process does
not exit inside the grace. Within the grace the core admits the output
gate of work it waits for (`DrainGraceGateAdmitted`), as a swap does:
queued behind the cell's own handoff, a turn that wrote before its next
model call waited until the grace ran out.

A runtime can fail to start during the faults: a swap's restart in half the
swarm seeds (the new generation's code does not load), and any other start
in another half (the code does not load, or the database does not open).
As production's `start_cell` does, a failed start leaves the database its
restore opened, or the swap left, open. In half the swarm seeds a start can
also be slow (`Faults::slow_starts`): it reports, started or failed, only
after up to 20 or 30 s more, as code that takes long to load. The core gives
a start 15 s; past that it fails the callers and keeps the operation, since
no shell can cancel a start. In another half a publish can fail
(`Faults::publish_failures`) and publish nothing. Production's fails when
its registry holds no started runtime of that epoch (`publish_cell`);
nothing simulated empties the registry, so the shell fails the publish
outright.

A seed fixes the whole run. With `--swarm`, the seed also draws the run's
configuration: the fleet size, the cell count, the lease lifetime, the
residency caps, the eviction policy, and which faults happen. The faults are
crashes with or without the disk, pauses and VM suspends, partitions that hang
or refuse, clock steps and skew, bucket calls that fail, time out, lose
their answer, or arrive late, and gray log followers, which stay up but
for a while write appends and answer probes late, in order, sometimes
past the append deadline.

The checks, in `crates/sim/src/checks.rs` and `checks/`:

- **two-writers**: two processes ran one cell epoch, or uploaded into its
  prefix.
- **unclaimed-runtime**: a node ran a cell epoch that its own claim did not
  install in the bucket.
- **local-without-runtime**: the core routed a request locally with no
  runtime published.
- **ack-before-durable** and **read-before-durable**: a response left before
  the bucket, or every follower of its node's log, held every write its
  handler saw. An error a handler threw inside its turn is a response too:
  its message can quote what the handler read, so it reveals the cell's
  state, its own unacknowledged write included (`FailedInTurn`).
- **lost-write**: a restore opened without an acknowledged write.
- **torn-restore**: a restore opened with a state that no earlier database
  ever held, such as one with a hole or a reordering.
- **late-ack**: a write was acknowledged after a later epoch had opened
  without it.
- **unverified-ack**: a write was acknowledged with no read of the owner
  record, naming this node at this epoch, since the bucket held the write,
  and no fleet proof covered it.
- **epoch-reused**: an ownership claim did not advance the cell's epoch.
- **evicted-but-serving**: the core reported an eviction while the cell's
  runtime was still published.
- **evicted-pinned**: the core evicted a cell that held a regular or outbound
  WebSocket open.
- **uncovered-alarm**: the core evicted a cell with an armed alarm, and no
  wake entry in the bucket for that cell comes due by the alarm's time, so
  no node would wake it in time. An entry from an older installation counts,
  because the woken owner reads the alarm its database really holds. A
  runtime that a newer epoch already superseded is exempt: its entries were
  rightly retired.
- **crash-uncovered-alarm**: a process died holding an alarm whose handler
  told its client it was set, with no wake entry due by its time. As in
  production, a handler that sets an alarm answers only once the alarm's wake
  entry lands, and fails if that write fails. Its `fetch()` calls are not
  held, so with a fast fleet proof a third party can learn of the write
  before the entry lands, and the alarm waits for the next activation.
- **alarm-not-fired**: when the liveness probe ends, a cell's newest durable
  database still holds an alarm that came due more than 10 s earlier.
- **stale-read**: a response missed a write that a client had already been
  told succeeded when the request was sent.
- **liveness**: once every fault is over, each cell takes a write within
  30 s. Then the whole fleet stops for good, and one fresh node must restore
  every cell from the bucket alone.

In debug builds, the core's own `State::validate` runs after every event, and
a failure ends the run.

A check can judge only the phases the core actually reaches. The simulator
reads every cell's phase before and after each event
(`crates/sim/src/coverage.rs`). A sweep ends with the number of distinct
transitions its seeds took and the phases none of them entered, and
`--coverage` prints every transition with how many seeds took it. The
fault tests require their runs to enter every phase of `Phase`, so a
simulator change that stops reaching one fails a test.
A phase the core enters and leaves within one event is not seen.

Phases are coarse, so the core also carries code probes
(`crates/logic/probe.rs`): named rare branches, such as a reset of a cell
holding a WebSocket, a handler's commit that finishes after its cell left
its epoch, or a deadline of each kind. A probe counts the times its branch
ran and decides nothing, so adding one changes no trace hash. A sweep ends
with the probes none of its seeds took, and `--coverage` prints how many
seeds took each. Before a fix is judged by the seeds that stop failing, the
probes on the branch it changes show whether any seed reaches it at all.
When they were added, 43 of the 51 probes were taken in 100,000 swarm
seeds, and 8 never were.
`PublishFailed` could not be: the simulated `Publish` always succeeded,
while production's can fail. `LogRecoveryGaveUp` needs 240 failed recoveries a
second apart, longer than a run. The other six (`StartTimedOut`,
`EvictionDeadline`, `GateProofShort`, `ResumeFailed`,
`AlarmTimerDroppedFenced`, `AlarmCancelledEviction`) were branches no
simulated schedule reached. A fix to any of them needs a schedule that
takes it first. The faults below now reach `PublishFailed`,
`LogRecoveryGaveUp`, `StartTimedOut`, `EvictionDeadline`, `ResumeFailed` and
`AlarmCancelledEviction`. Some are taken rarely: a swap stop on a draining node (the
lost-write fix below) in 4 seeds, a dormant cell released with sockets
parked on it in 3.

Slow starts reach `StartTimedOut`: in 100,000 swarm seeds, 9,142 time a start
out (9,650 with validation compiled out). The fault changed only seeds that
drew it: of 250 reference seeds in each mode, the 127 without it kept their
trace hash, and 52 of the 123 with it changed. No failure kind is new: 9,818
seeds fail in a debug build against 10,105 before, and 781 against 805 with
validation compiled out. In `known-failures.txt` 314 lines changed (22),
every one a seed that drew the fault, each to another known failure (traced:
swarms 7662 and 9605 fail liveness on a cell whose restore fails 113 and 117
times, as swarms 1000 and 2062 did before the fault, 134 and 321 times). No
watched property fired that had not: with a timed-out start reached,
**runtime-duplicated** and **stranded-request** stay silent. One fires far
more often. A slow start widens the window between a start and its publish,
and **local-route-unauthoritative** went from 0 seeds to 43 (1 to 46): the
`published` bug below (swarm 5140: n2 started c2 at t=11297, was paused from
t=15551 to t=24068, past its lease, then took the late `RuntimeStarted`,
published, and routed 17 waiting requests to itself at the instant it
resumed, before it halted on `NodeLeaseExpired`). The suite runs swarms 10
and 51.

Failed publishes reach `PublishFailed`: in 100,000 swarm seeds, 21,114 fail a
publish (21,368 with validation compiled out). The core fails the callers
with `PublishFailed` and stops the started runtime with a cleanup stop (swarm
32: c2 on n1 at t=355). The fault changed only seeds that drew it: of the 250
reference seeds, the 128 without it kept the trace hash they had with slow
starts, and 40 of the 122 with it changed. No failure kind is new, and no
watched property fired that had not: 9,729 seeds fail in a debug build
against 9,818, and 775 against 781 with validation compiled out. In
`known-failures.txt` 297 lines changed (25), every one a seed that drew the
fault, each to another known failure (traced: swarms 5792 and 6453 fail one
publish early and fail liveness on another cell, whose restore fails 51 and
133 times on its owner until the probe's deadline). The suite runs swarms 32
and 74.

Eviction proofs reach `EvictionDeadline`. Production waits for an eviction's
proof as for an output gate's (`wait_for_durability_ticket`): its deadline
moves with the node's other proofs and the cell's capture, up to six budgets.
The simulator gave it a fixed 10 s budget, so the core's 15 s operation
deadline never won. With the moving deadline, 19 of 100,000 swarm seeds take
the branch (20 with validation compiled out). Of 250 reference seeds, three
changed their trace hash in each mode, each at an eviction proof that now
outlives its old budget (swarm 225: n0's proof of op 463 answers `Ok` at
t=19432 where it timed out at t=18570). No line of `known-failures.txt`
changed. Of 100,000 seeds in a debug build, four fail that did not and five
pass that failed, each on a known kind; with validation compiled out nothing
changed.

Failed reuses reach `ResumeFailed`. Production's `restore_cell` renames and
opens a database left on its node's disk, an eviction snapshot or a clean
reload's resumed file, and either step can fail. The simulated reuse always
succeeded, so no resume failed. `Faults::reuse_failures` fails a reuse from a
stream of its own, and the file stays where it was. In 100,000 swarm seeds,
1,372 fail a resume (1,396 with validation compiled out), and seeds that fail a restore
rise from 13,480 to 26,969. Of 250 reference seeds, the 135 without the
fault kept their trace hash, and 33 of the 115 with it changed. No failure
kind is new: 9,739 seeds fail in a debug build against 9,728, and 758 against
775 with validation compiled out. In `known-failures.txt` 209 lines changed,
every one a seed that drew the fault, each to another known failure (traced:
swarms 174 and 247 first diverge at a failed reuse of c2 at t=1258 and of c5
at t=12242, then reach the known alarm-firing and release-ceiling
invariants). One watched property fires more often: a resume that fails
leaves its cell dormant on a kept record, and **stranded-on-kept-record**
went from 466 seeds to 654 (551 to 771). The suite runs swarms 8 and 278.

An unreadable local database resets its cell (`Event::StorageFailed`). A
disk's latent sector error fails every read of its page, so a cell whose
database hits one fails every request on it until something drops that
database; the system DST found the wedge under moonpool's storage faults
(the **storage** extra, below). Production's storage classifies an I/O
failure at the SQLite call that failed and fails the cell closed, and the
turn that saw it reports it to the actor as it ends (`CellObserver`),
before the turn's activity can finish; an alarm's turn reports the same
way. `tests/storage_failure.rs` pins both orders on a real `celld dev`
node, whose cell WAL writes a preloaded library fails with `EIO`. The host marks the database failed before it reports
(`LtxRepl::mark_failed`, the flag a capture that finds lost frames also
sets), and the mark is sticky: every later proof, eviction and release of
that epoch refuses with `DatabaseUnreadable`. So the core decides the same
whichever order the report and a proof's or a stop's answer reach it in.
Each answer says when it failed on storage (`RuntimeFailure::Storage`): a
start's (`RuntimeStarted`), an eviction proof's (`DurabilityChecked`) and a
stop's (`RuntimeStopFailed`). The core resets a resident cell, as a failed
proof does, and ignores the report in any other phase; refuses an eviction
whose proof failed on storage and resets the cell
(`ProofFailedOnStorage`); discards the database with a reset stop when an
eviction stop failed on storage, instead of restarting the cell on it
(`EvictionUnreadableDiscards`); and the stop after a start that failed on
storage discards the database instead of proving and keeping it
(`CleanupDiscardsFailedStorage`). The next activation restores from the
bucket. Both orders are scripted in `reset_lifecycle.rs`
(`a_proof_that_fails_on_storage_resets_the_cell`,
`an_eviction_stop_that_fails_on_storage_discards_the_database`). `Faults::storage_failures`
makes a read hit a bad sector, from a stream forked after every other, and
the mark stays on that database: a request handler's, an alarm handler's,
a background task's or a start's read of a page, or the WAL read of the
capture an eviction's proof kicks or a stop's final capture. A turn's
failure reaches the core as its own work item, before the activity's or
the alarm's end and apart from it, so other answers can come between; a
background task's reaches it with no activity at all, perhaps while an
eviction proves the cell. The fault in the WAL stands for a bad sector or
for frames a failed writeback lost: a capture that meets it marks the
database failed, as `ltx_repl::capture` does when it finds frames lost. In 2,000 swarm
seeds the core resets a resident cell in 751, discards a failed start's
database in 161, refuses an eviction whose proof failed on storage in 32
(`ProofFailedOnStorage`) and discards an eviction's database in 12
(`EvictionUnreadableDiscards`). Delivering a turn's failure apart from its
activity's end, and the reads that can now meet a bad sector, changed 156
lines of `known-failures.txt` in seeds 0..10000 in a debug build and 2 with
validation compiled out, every one a seed with storage faults, each to a
known kind or to a pass (traced: swarm 42's first difference is a request's
end delivered after its failure's report instead of with it, swarm 9392's a
failure a new read drew). Before that, reporting a request's failure
ahead of its alarm observation, as the turn reporter does, and a start's
failure in its own result (`RuntimeFailure::Storage`) instead of as a
separate report, changed the lines of 16 seeds (traced each: 53, 1380,
1529, 2447, 2448, 5353, 6371, 6938, 7557, 8019 and 8466 the first, 3560,
4881, 6392, 6745 and 7997 the second). In
seeds 0..10000, 133 lines of `known-failures.txt` changed in a debug build
and 3 with validation compiled out, every one a seed that drew the fault,
each to a known kind (traced: swarm 6797's **uncovered-alarm** is the
eviction and alarm-observation race, on a cell that saw no storage failure).
A clean stop's final capture reads the database, so on an unreadable one
every attempt fails, and a stop that kept retrying would hold its cell in
`Cleaning` for good. A start that failed for another reason leaves a
cleanup whose capture may be the first read to hit the bad sector, as
system DST seed 91 found. So a cleanup reports `RuntimeStopFailed` at once
when its capture cannot read the database, and the core answers with a
reset stop that discards it (probe `CleanupUnreadableDiscards`). The next
activation restores from the bucket and serves the requests waiting on
the cell. `LtxRepl::release` names the failure
(`DatabaseUnreadable`) when the final barrier fails on a device error on
the database, which `storage::is_io_failure` decides: an SQLite I/O
error, an `EIO` from an ltx read of the database's files or lost frames,
not a full disk, a timeout, a network error, a paged read whose page the
bucket did not deliver (`SQLITE_IOERR_FETCH`,
`a_failed_fetch_fails_the_read_with_its_own_code`) or an `EIO`
from any other file (`is_io_failure_counts_only_device_errors_on_the_database`).
A failure that destroys a transaction (`SQLITE_FULL`, `IOERR`, `NOMEM` or
`INTERRUPT`, `celld_logic::sqlite::poisons_actor`), a full disk or a failed
fetch included, leaves the cell refusing every request until it reopens, so
it resets the cell too
(`a_failed_fetch_that_destroys_a_transaction_reports_the_cell`,
`a_full_disk_that_destroys_a_transaction_reports_the_cell`). The stop
loop reports it as `RuntimeStopFailed`
(`an_unreadable_cleanup_reports_its_stop_failed`), and so does a facet's
cleanup, which `FacetStreams::stop_root` otherwise retries until it
passes; the reset then discards the facets the cleanup did not finish
(`an_unreadable_facet_ends_the_stop_and_the_reset_discards_it`). The system DST does not
reach it yet: in 3,200 seeds with every extra, a start that read a bad
sector was discarded 267 times, but no start failed for another reason over
one, and the scripted host has no way to fail a start. In this simulator a
cleanup's capture draws from `Faults::storage_failures` on every attempt
until one hits, and the replica records the bad sector as lying in the WAL
(`Sector::Wal`), so a hit fails each later capture too; a swarm sweep
takes the branch in about one seed in a hundred. The planted bug `CleanupRetriesUnreadable`
keeps retrying instead, and fails **liveness**. A capture reads the WAL,
not the page a failed start hit (`Sector::Page`), so a cleanup after a start that did not
report its storage failure passes and keeps the bad database as the next
activation's base: the watched check **kept-unreadable-base** fires on it,
and catches the planted bug `StartFailureUnreported` (the unwind fix
below, in a786d81). In
seeds 0..10000, against the lines before `StorageFailed` (443fd37), 135
seeds changed their line of `known-failures.txt` in a debug build and 4 with
validation compiled out, each to a known kind or to a pass. Every one draws
storage faults but swarm 1913, which a fold's degrade of an epoch without
fleet acks then moved off its known panic; the fold no longer degrades
there. A 100k swarm sweep
against 443fd37, before `StorageFailed`, found no new failure kind in either
mode (seeds 0..100000 less 18000..20000): validated 3,331 failing seeds
against 3,374, unvalidated 28 against 27, the same kinds in about the same
numbers.

A low recovery limit reaches `LogRecoveryGaveUp`. Production reads the limit
on failed log recoveries in a row from `CELLD_OWNER_LOG_RECOVERY_ATTEMPTS`,
240 by default, four minutes at one second apart and longer than a run. Half
the swarm seeds now draw a limit of 1 or 3, from a stream of their own, and
557 of 100,000 give up an activation (587 with validation compiled out). Of
250 reference seeds, the 125 at 240 kept their trace hash, and 3 of the 125
with a low limit changed. No line of `known-failures.txt` changed, and no
failure kind is new. The suite runs swarms 49 and 203.

Background alarm writes reach `AlarmCancelledEviction`. A handler can leave a
background task, a timer or `waitUntil` work, that sets or clears its cell's
alarm after the request ended, outside any activity, and production's alarm
reporter tells the core at once, uncovered. The simulator wrote alarms only
inside handlers, which report before their activity ends, so no alarm changed
while an eviction proved its cell durable. Half the swarm seeds now draw
`SimConfig::background_alarms`, from streams of their own: in 100,000, 1,399
cancel an eviction for an alarm (1,567 with validation compiled out). Of 150
reference seeds in each mode, the 81 without background writes kept their
trace hash and all 69 with them changed. In `known-failures.txt` 885 lines
changed, every one a seed that drew background writes, each to another known
failure (traced: swarms 15 and 19 first diverge at a background write, c8 on
n0 at t=1644 and c5 on n1 at t=1368). 10,754 seeds fail in a debug build
against 9,748, mostly on the known alarm-firing invariant (3,619 seeds against
2,551), and 736 against 757 with validation compiled out. **alarm-not-due**
fires in 2,380 seeds against 1,622: a restore that reads no alarm keeps the
armed one the core held from an earlier epoch here (`RestoreKeepsArmedAlarm`),
and fires it on a database a handler elsewhere already consumed it from
(swarm 133: c2 at epoch 9 on n0, consumed at epoch 7 on n3). The suite runs
swarms 144 and 235.

Graceful moves change what a deploy and a drain do. A deploy moves a cell
before its maximum age only at a safe point it reaches on its own, so no cell
quiesces for it until then. A drain with a grace (`SimConfig::drain_grace_ms`,
drawn from a stream of its own) lets the requests and alarm a cell in its
handoff batch runs finish, and cancels only what still runs when
`Timer::DrainGrace` fires (`DrainGraceCancelled`, 2,665 of 100,000 seeds). Of
61 reference seeds, the 13 with neither deploys nor a grace kept their trace
hash. No failure kind is new and no watched property fired that had not:
3,520 seeds fail in a debug build against 3,393, and 25 against 27 with
validation compiled out. Most of the rise is the known release-ceiling
invariant (2,422 seeds against 2,293): a batch cell that waits out its work
keeps the drain open while an eviction from before it finishes (swarm 412:
n1's drain at t=22386 starts with c4's eviction in flight and trips at
t=24166). In `known-failures.txt` 93 lines changed, every one a seed that drew
a deploy or a grace.

They also find a new kind, a known core bug `known-failures.txt` now lists
(swarms 3706 and 9156): in 22 of 100,000 seeds (23 with validation compiled out) the core evicts a cell
whose database holds an alarm no wake entry covers (**uncovered-alarm**). An
eviction proves the position it asked for, and a background write can land
after it, before the proof's answer. Its report and the answer are not
ordered, in production as here, and when the answer comes first the core
stops the runtime for eviction with an alarm it has not heard of (swarm
14255: n2 asks to prove c0 at t=27365, a write sets its alarm at position 69,
and the report arrives just after `StopRuntime`). The core then takes the
alarm in `Cleaning`, writes its wake entry, but does not abandon the stop as
it does for a request. Swarm 12786 does the same with c2 on n0 at t=31728.

Three probes no schedule could take are gone. `GateProofShort` needed a
proof shorter than the position asked for, and production's
`LtxRepl::await_durable` answers with that position; the gate still compares
the two, as `DurableReached` reports the position proved.
`AlarmTimerDroppedFenced` needed an armed alarm on a fenced cell, and a
fenced node is not authoritative, so its alarm timers return first, and
fencing clears every cell's alarm anyway; its arm went with it.
`OwnerReleaseWhileBusy` was taken in 15 seeds before the handoff wake fix
below and in none since; the check it marked stays.

Each check has a planted bug (`Mutation` in `crates/sim/src/lib.rs`) in the
simulated shell or bucket. A test requires every check to catch its bug, so a
check cannot go blind without a test failing.

Some properties are only watched. A hit is printed (`WATCH`) but never fails a
run. A property is enforced only once every hit a sweep finds traces to the
core, not to the simulator or to the property itself.

- **resumed-superseded**: a clean reload reused a database while the owner
  record named another node or another epoch.
- **audit-alarm-not-fired**: when the audit ends, a cell's newest durable
  database still holds an alarm that came due more than 10 s earlier.
- **claim-during-shutdown**: a claim sent while its node was draining or
  preserving took a cell that the record did not name that node for.
- **deploy-stuck**: 10 s after a deploy's maximum age, a cell still runs on an
  older generation.
- **condemned-heap-kept**: in a quiet fleet, a cell still lives in a heap
  condemned more than 10 s earlier. Before the core moved cells off a
  condemned heap, celld failed every call such a cell made until the
  process restarted.
- **work-cut-early**: the core cancelled a request or an alarm still
  running on a cell before its time: within a drain's grace, or in a
  deploy before its maximum age on a cell whose heap is not condemned. A
  cut request may be a model call its user already paid for. The planted
  bug `CutWorkEarly` gives the core no grace and a maximum age of zero, as
  celld had, while the judge keeps the drawn ones. `SwapAtIdlePoint`
  counts a deploy that moved a cell early at a safe point it reached on
  its own (25,055 of 100,000 seeds). A drain's grace counts from the stop
  signal, as in celld: `ReleaseAll` carries what is left of it, and the
  judge holds the core to that from the moment it sends the event, so a
  cut while the core handles `ReleaseAll` counts too. It also judges a draining process that exits within
  its grace while a cell still runs work: with the stop budget left at
  20 s, 4 of 3,000 seeds hit it.
- **idle-not-evicted**: a cell with nothing in flight, no socket and no alarm
  stayed resident long past its idle limit.
- **released-with-tail**: the core released a cell's owner record while its
  node held an unfolded tail of the cell: acknowledged writes from an epoch
  that ended without its final upload, which only that node's next restore
  folds.
- **dormant-replica-open**: at a load sample, the core held a cell dormant
  while its node still had a database of the cell open.
  A preserving process is exempt: the restores its preserve retired still
  run to the end, and the clean reload's prune deletes what they opened.
- **local-file-dead**: at a load sample, a node that serves, having resumed
  and confirmed what its disk held, kept a closed live database of a cell
  its core does not hold (denoland/celld#290). Only a clean reload's resume
  opens one again, and the local cache's byte limit counts only eviction
  copies, so it stays on the disk for good. A cell whose record is lost is
  exempt: nothing shows it moved on, and the node's repair claims it back.
- **socket-outlives-runtime**: an outbound WebSocket stayed open after its
  cell's runtime stopped.
- **memory-not-relieved**: a node with no socket open stayed latched on
  memory pressure for over 10 s.
- **lost-handler-write**: a database opened without an alarm handler's
  commit that the output gate had proven. No client hears of such a write,
  so **lost-write** does not cover it, but the core acts on it: it settles the
  alarm and deletes the consumed alarm's wake entry.
- **alarm-undiscoverable**: after a change to the bucket, the alarm a restore
  of a cell would load was set by an acknowledged write, and no wake entry
  is due by its time.
- **unclaimed-handoff**: a peer told a donor it accepted a cell at an epoch
  that no claim by the peer's node installed.
- **base-deleted**: epoch GC deleted an epoch prefix of the chain a restore
  of the cell would read.
- **unrestorable**: a restore listed objects for its cell but found no chain
  down to the first position, so the cell can never be served again.
- **unjustified-loss**: a declared loss forgave an acknowledged write that a
  follower disk on a machine still in the fleet holds. The loss is declared
  after recovery uploads what it gathered, so it forgives only what that
  recovery could not restore.
- **reopen-stuck**: in a quiet fleet, a degraded log stayed degraded 10 s
  after it could have reopened: the bucket held everything it shipped, and
  a peer was running and reachable.
- **bundle-credit-unheld**: a bundle credit counted writes the bucket does
  not hold, neither in a prefix nor in a bundle a recovery can still drain.
- **fleet-proof-unbacked**: a fleet proof covered writes that a follower of
  the log's newest ensemble never fsynced.
- **append-after-seal**: a follower accepted an append to a durably sealed
  log session, even if the output authority check later refused its reply.
- **credit-before-activation**: a recovery or a fold read a log record as
  having no fleet acks at a log epoch at which the fleet proved writes.
- **bundle-deleted-uncovered**: bundle GC deleted a bundle holding an
  acknowledged write that no per-cell prefix holds.
- **donors-overlap**: two processes began handing cells off, each under a
  claim on the drain token of its own.
- **ready-stuck**: in a quiet fleet, a process stayed unready for over 10 s
  while the bucket's token and leases showed the fleet settled, at the true
  time and by the process's own clock. A peer short of memory or an
  ownership skew keeps the gate shut by design, and does not count.
- **zombie-process**: in a quiet fleet, a process that was up, not halting
  and not shutting down held no node lease for two lease periods and 5 s.
  A node whose lease expired fences itself and exits, and one whose first
  lease write failed keeps asking.
- **alarm-not-due**: the core fired a cell's alarm although the newest
  report of it the core had taken (from the restore, an observation or a
  finished handler, by database position) held no alarm, or one not yet
  due by the node's clock. It judges what the core knew, not the database:
  a report already on its way when a handler commits a new alarm is stale
  when the core fires on it, in production too, and the handler then
  finds nothing due.
- **unresolved**: in a quiet fleet, a request running on a node, a
  handler's call held at the output gate, or an alarm handler the core
  fired was still unanswered 20 s after it began, or after the fleet
  settled if later: the operation deadline and 5 s.
- **unanswered**: in a quiet fleet, a client still waited for an answer
  (a route, a refusal or a failure) two operation deadlines, 30 s, after
  it sent the request, or after the fleet settled if later. It judges
  from the client's side, so it needs no knowledge of what holds a
  request: it catches a stall that no check of the cores' bookkeeping
  names. A cold route can chain several queue stints, each with a
  deadline of its own: over 100k swarm seeds in both modes the longest
  such wait was 24.9 s (seed 11336, a takeover that recovers a dead
  owner's log four times). With the queue-deadline gap above put back, it
  catches 1 of the 100k seeds (34741), where **stranded-in-queue** catches
  about 2,850: in most, other activity admits the stuck cell before the
  fleet settles. It is a backstop for stalls that last, not a substitute
  for a bookkeeping check.
- **alarm-call-repeated**: an alarm handler released a call to a third
  party for an installation (named by the write that set the alarm)
  whose call another run, here or on another node, had already released
  after a different consuming commit. The gate releases a call only once
  the consumption is durable, and every later restore loads it, so the
  same installation never fires twice with a released call.
- **rearm-undiscoverable**: as **alarm-undiscoverable**, or
  **crash-uncovered-alarm** at a death, for an alarm that an alarm
  handler's proven commit re-armed. No client hears of it, but the core
  settles it as durable. A re-arm's arm gate tells nobody when its wake
  entry write fails (production reports `Ok` either way), so while its
  owner lives only an entry that landed and was then removed counts.

- **superseded-read**: a response answered a request from an epoch that a
  later epoch's claim had superseded before the request was sent.
  **stale-read** needs an acknowledged write in between; this needs none.
- **epoch-skipped**: an applied claim did not take the epoch after the
  cell's newest.
- **released-open**: the core released a cell's owner record while its
  process still had a database of the cell open. A preserving process is
  exempt, as for **dormant-replica-open**.
- **handler-ran-twice**: a client request was admitted to a handler a
  second time, on any process. The ingress may send a forward again only
  if the first attempt provably never started (`routing::Dispatcher`). The
  swarm draws `Faults::ambiguous_forwards` in half its seeds: the
  connection back to the ingress breaks once the peer has admitted the
  forward, the ingress hears `Attempt::Ambiguous` and fails the client, and
  the handler runs on. The planted bugs `RetryAmbiguousForward` (the
  ingress takes the break for a connection never made) and
  `AbortBouncesStale` (a handoff's abort of a running forward answers
  `409 stale route`) are caught by it. It judges only the core DST's copy
  of the retry policy: production's `peer_tunnel::send_inner` re-sends
  below it, and no simulator runs that code.
- **restore-listing-behind**: a restore listed a shorter chain below its
  epoch than the bucket held, because its listing lagged an upload. Only
  the opt-in list lag (below) reaches it, and it stays watched because a
  restore may lose an unacknowledged write; **lost-write** and
  **stale-read** judge the acknowledged ones.

Three more faults. `--swarm` draws two of them, misreported releases and
mixed TTLs, each in a quarter of its seeds from a stream of its own
(`SimConfig::swarm`), so `known-failures.txt` lists runs under them; their
flags force them on in every seed, to bisect a failure. List lag stays
opt-in (`--list-lag`), because it breaks the enforced **lost-write** today:

- `--misreported-releases RATE` (`Faults::misreported_releases`; the swarm
  draws a rate of 0.1 or 0.5): that
  share of the owner record releases the bucket applied answer
  `Err(Definite)`, as production's `ReleaseOwner` maps every error, so the
  core keeps the cell dormant over a record that no longer names it
  (**held-cell-unrecorded**). Without it the core DST answers an applied
  release only with `Err(Ambiguous)`.

- `--list-lag MS` (`SimConfig::list_lag_ms`): a node's listings of LTX see
  other nodes' uploads `MS` after they land, and its own at once, as a
  multi-region bucket's LIST may. It lags the restore's chain and its
  check for a later epoch, the lost-record read and the first-claim
  re-list, never epoch GC or the oracle. Swarm 0..200 at 250 ms fails
  **lost-write** in seeds 11, 152, 163, 173 and 194 and **stale-read** in
  188 (seed 152: n1's takeover restore of c1 at epoch 5 listed 42 of the 51
  writes the bucket held and opened without 7 acknowledged ones). The
  `REACH` lines `restore-listed-short`, `takeover-restore-listed-short`,
  `lost-record-ltx-unlisted` and `lost-record-ltx-listed-stale` count, among
  the seeds run with the lag, those whose listings hid a proven upload on
  each path. The planted bug `HideLtx`, the system DST's twin, hides every
  LTX from the lost-record read and the re-list without any lag, and
  **epoch-reused** and **two-writers** catch it.
- `--mixed-ttl` (`SimConfig::mixed_ttl`): each node runs a lease TTL of its
  own, node 0 a long one (5 or 10 s) and node 1 a short one (2 or 3 s), so
  that a short-lease finder can repair a lost record past the gap while a
  long-lease owner still vouches on an earlier read
  (`mixed-ttl-fleet-safe`). Judges' windows use the longest TTL, and clock
  excuses the shortest.

Workload and clock additions are extras (`SimConfig::extras`, an
`ExtraPlan` of each extra's settings, `SimConfig::with_extras`, the core
twin of the system DST's
`CELLD_SIM_EXTRAS`). `--swarm` turns each on in its share of the seeds,
from a stream keyed by the seed and the extra's salt (`Extra::swarm_share`):
many-cells in a tenth, scale-in in a fifth, every other one in a quarter.
Those two are rarer because they mostly raise the rate of the known
`exceeds release ceiling` panic, fivefold and threefold in swarm 0..300,
and many cells make a run slower. `--extras NAME[,NAME…]` or `--extras all`
forces the named ones on as well, in every seed. An extra's settings come
from a stream of its own, and what it draws while the run goes on from
another (`world/extras/`), so a seed that draws no extra, mixed TTLs or
misreported releases keeps the trace it had before they joined the swarm
(the suite's pinned seeds replay it: `Added::Extras` in `tests/common`),
and one extra moves no draw of another. A run that needs the fleet calm
for a while after it settles is made longer (`SimConfig::run_ms`).
`Outcome::extras` names them, and the `REACH` lines below judge each
extra's situation among the seeds run with it.

- **streams** (`streamed-chunk-gated`): 10 or 30% of client handlers stream.
  Their answer is the head; once the gate releases it, the handler writes
  and sends one to three chunks, each taken only after the previous one's
  release, as production's body pump awaits each chunk, and each a gate
  request of its own (`GateRequestAt`, then `OutputAt` on the new request
  and `Channel::Response`, as `op_stream_write` does). A chunk's ticket
  carries `position` once any writer moved the cell past the handler's
  start sample, and `observed` otherwise (`egress_gate_request`). One
  stream in five is a `storage.sync()` instead: a `position` ticket on
  `Channel::Sync` from a handler that writes nothing more. The handler's
  activity lasts until its last output. Every chunk and sync the gate
  releases is judged by **read-before-durable**. Watched:
  **chunk-before-durable**, a chunk that left without a release of its
  own. Planted bugs: `StreamOneTicket` (chunks after the head leave at once,
  on the head's release; caught by both) and `TwoTicketsOneKey` (the next
  chunk's ticket on the held chunk's request, two tickets on one
  `(request, channel)`, the newer output kept under the key as
  `actor.rs`'s map does). With validation on, `State::validate` stops that
  run ("two outputs held") before any check judges what it releases, so
  `every_planted_bug_is_caught_by_its_check` expects the validate panic in
  debug builds and **read-before-durable** under `cargo test --release`.
  The catalog's **chunk-reordered** is dropped: in production's order the
  next ticket does not exist until the previous chunk is released, so the
  core cannot reorder, and a variant that takes both would judge only the
  simulated shell.
- **scale-in** (`departed-member-released`): once the fleet settles, a node
  leaves for good, by a crash or a drain, and no supervisor restarts it.
  Never the last node that can keep a lease (the slow-mono node cannot,
  swarm 4434), and never once the probe is due: a crashed node's recovery
  claims hold its log for 30 s, the whole probe window (swarm 208).
  Its member fate is decided `ttl + max(3·ttl, 20 s)` after it left
  (`Machine::gone_from`, production's member-fate grace): until then the
  fold model counts it undecided, and `takeover-slow`'s fleet-posture
  excuse holds only until then, after which the takeover clock starts.
  Watched: **departed-member-held**, judged `ttl + max(3·ttl, 20 s) + 30 s +
  10 s` after the departure: no record still names it for a cell a
  request reached the fleet for after its fate was decided, and no live
  log's ensemble names it while that log ships or has a peer to reopen
  with (a degraded log with no peer left rides the bucket and waits on
  nobody). Excused: a fault elsewhere in the window, and a lost record.
  The core DST runs no dead-node GC, so the catalog's lease clause is the
  system DST's; the catalog's planted bug is in production's member-fate
  rule, which only the system DST runs.
- **scale-out**: a node with a name the fleet has not seen joins mid-run.
- **calm-crash** (`takeover-within-bound`): a process crashes once the fleet
  has settled, with no other fault under way, and restarts as after any
  crash, so `takeover-slow` judges takeovers no fault excuses
  (`REACH calm-takeover-judged`). A fleet that settles only once the probe
  is due gets no calm crash: it would fall in the probe (swarm 6677 and
  8110, where the slow-mono node with the short TTL kept halting).
- **slow-mono** (`clock-envelope-enforced`): one machine's monotonic clock
  runs at a quarter speed (`ExtraPlan::slow_mono`; the older
  `Faults::slow_mono_clock` slows every machine's, and then no node keeps a
  lease: each halts `NodeLeaseExpired` a few seconds after it starts, and
  the probe fails **liveness**). Its leased releases are judged with the
  clock excuse.
- **low-mono** (`mono-origin-invariant`): every process's monotonic clock
  starts just above the longest suspend and within a lease of it, as on a
  freshly booted host, instead of at 1e9 to 2e9 ms. The base is relative to
  simulated time zero and wraps (`World::mono`), so a resume's subtraction
  cannot underflow. `tests/mono_origin.rs` runs swarm seeds 0..24 twice,
  with the drawn origin and with the low one, and requires the same answer
  for every client request (`Outcome::answers`) and the same set of check
  kinds, excusing a run whose low-origin core took the early-uptime fence
  (`Probe::LeaseAnchorUnrepresentable`, new, at the unrepresentable
  adopted-lease anchor).
- **quiet**: a minute of client traffic once the fleet settles, and no drain
  or preserve after the chaos (each holds the fleet unsettled for a shutdown
  deadline and three leases, and the operator draws them until the clients
  stop). Watched, in every run: **quiet-failure**, a client request sent in
  the quiet window that the core refused with `NodeUnavailable`,
  `ResolveFailed`, `AcquireFailed`, `RestoreFailed`, `RuntimeFailed`,
  `PublishFailed`, `CapacityExhausted` or `DurabilityUnproven`, unless a
  fault touched its ingress, the refusing node, the cell's owner (in the
  fleet posture, any machine, as any may follow the logs a restore folds) or
  the bucket since it was sent; the cell's record is lost; an operator act
  reached one of them within an operation deadline before, or one is
  shutting down; the cell's database there has a bad sector; two live
  machines' wall clocks stand a third of a lease apart (a step lasts past
  the chaos, and lets a peer take a live owner's cell: swarm 87 with
  **quiet**); or, for `CapacityExhausted`, the refusing node was full or
  shedding at a load sample since (an approximation of "waiting for
  capacity").
- **lagged-memory** (`memory-walkdown-terminates`): turns the memory model
  on, and a closed database's memory stays in the next one to three
  samples, a quarter or half of it in one close of two until a trim three
  to eight samples later. `REACH walkdown-cleared-after-cuts` counts latches
  that took at least two cuts or more than five seconds and then cleared.
- **many-cells** (`core-state-bounded-by-live-work`, clause c): 20 or 50%
  of client requests read one of 1,000 tail cells `t0..`, by a log-uniform
  rank; a tail cell's handler leaves no background alarm write. Watched, in
  every run: **idle-entries-unbounded**, a settled
  core keeping more idle cell entries (`State::idle_cells`: `Inactive`, or
  `Remote` with a cache it would not reuse, with no alarm, wake, resume
  epoch, resume demand, confirmation, request, operation, refusal or
  socket) than the workload's hot cells plus the cells a request reached it
  for in the last 10 s. Today's core keeps an entry for every cell it ever
  saw, so it fires in most many-cells seeds, as the catalog expects by
  reading. The tail reads stop 45 s before the run ends, and the run is 45 s
  longer for it; the probe then waits, for up to two minutes, until no tail
  read is in flight. A fleet with one activation slot per node still
  queues, bounces and retries tail reads 45 s later, and a probe cell would
  wait behind them (swarm 4951, 4999 and 6985).

The next properties judge the core alone, at every step of every process:
`Checker::core_asked` takes the event before the core does, and
`Checker::core_answered` takes the effects and the bookkeeping the step
left. The first group reads only the events a core takes and the effects it
returns, the contract any shell relies on (`checks/contract.rs`):

- **answered-twice** and **answer-unasked**: the core routed a request a
  second time, or one no shell sent it.
- **release-unheld**: the core released an output no shell held for it.
- **ack-after-stop**: the core released an output as proven after it had
  stopped the runtime that produced it, or for a request it never routed
  locally.
- **route-unclaimed**: the core routed a request to a node at an epoch that
  no claim of that node installed. Epoch zero, a capacity placement, names
  no owner.
- **route-unproven**: the core refused a request's route with
  `DurabilityUnproven`. An unrouted request has run nothing whose proof
  could fail. A reset refused this way every request queued behind its stop
  (#179).
- **evicted-unproven**: the core stopped a runtime for an eviction outside
  the step that took the successful durability proof of that cell epoch.
- **runtime-duplicated**: the core started a cell's runtime while the one
  it last started on that process had neither stopped nor failed to start.
- **epoch-restored-twice**: the core restored a cell epoch that some
  process had already restored.
- **stale-op**: an effect carried an operation id its core had already
  issued, or named one it never issued.
- **eviction-unadmitted**: the core finished an operator's eviction it had
  not admitted as pending, or finished one twice.
- **fence-incomplete**: the step that halted a node left a request unrouted
  or an output held.
- **alarm-overlap**: the core fired a cell's alarm while the handler it
  last fired there had neither finished nor been cancelled, with its
  runtime still up.

The second group reads the core's bookkeeping beside its phases
(`checks/ledger.rs`). `State::ledger` projects it, and is compiled only with
`celld-logic`'s `ledger` feature, which `celld-sim` alone enables.
`State::validate` asserts none of these, and they are judged in both modes:

- **permit-leaked** and **eviction-unpermitted**: a cell held an eviction
  permit outside an eviction, or an eviction ran without one.
- **gate-pin-orphaned**: a request stayed pinned for the output gate with no
  output of its behind a barrier.
- **barrier-off-epoch**: an output waited behind a barrier whose cell was
  not resident at the barrier's epoch.
- **capacity-mark-leaked** and **ownership-mark-leaked**: the core still
  marked a request as a capacity or an ownership-only handoff after the
  request was routed or cancelled. A handoff offer is exempt until its
  cancellation: the checker follows offers itself, from `HandoffRequestAt`
  to `Cancel`.
- An unrouted request sat on a cell at rest, in a phase that no operation,
  queue or handoff ends. Each way to be at rest is a kind:
  **stranded-on-resident**, a resident cell that is not quiescing, on a
  node that is not draining; **stranded-on-kept-record**, a dormant cell
  on a draining node that keeps its record, where a draining node hands
  every other dormant record and every resident cell to a successor; and
  **stranded-request**, a cell with nothing under way at all: inactive,
  remote, a start that timed out, or dormant with no release in flight on
  a node that is not draining; and **stranded-in-queue**, a cell behind the
  admission gate with no `QueuedActivation` deadline armed, so nothing
  refuses its requests if the gate never opens.

  **stranded-in-queue** is enforced; the other stranded kinds are watched.
  It had no hit in 100,000 swarm seeds in either mode once the core
  re-armed a parked queue's deadline. It has no planted bug: a planted bug
  breaks the shell or the bucket, and only the core can leave a queue with
  no deadline. Its proof is the core without the re-arm, which fails 28
  of swarm seeds 0..1000 on it.
- **quiescing-unowned**: a cell quiesced with no drain and no swap.
- **activation-parked-stale**: a cell kept a parked activation outside the
  capacity queue.

The third group reads an effect against the bookkeeping its step left
(`checks/contract.rs`):

- **local-route-unauthoritative**, **worker-route-unauthoritative**,
  **alarm-unauthoritative** and **output-unauthoritative**: the core routed
  a request locally, gave a Worker a resident cell, fired an alarm or
  released an output as good while `node_authoritative` was false. An
  output that a durability proof releases in the step that takes the proof
  is exempt: the fleet arbitrated the proof, or an ownership read confirmed
  the record after the bucket held the write, so a successor restores what
  the output reveals.
- **claim-while-draining**: a draining core claimed a cell that another
  node owned or that nobody owned.
- **wake-reconciled-unowned**: the core reconciled the wake entry of a cell
  it held without a runtime.

**deploy-stuck**, **condemned-heap-kept**, **idle-not-evicted**,
**memory-not-relieved**, **reopen-stuck**, **ready-stuck**,
**zombie-process**, **unresolved** and **unanswered** judge only once the fleet is quiet, 15 s after the faults end, so that a
bucket call lost just before the end has timed out. The others judge at the moment their fact arrives.
**unclaimed-handoff**, **base-deleted**, **unjustified-loss**,
**bundle-credit-unheld**, **fleet-proof-unbacked**,
**credit-before-activation**, **bundle-deleted-uncovered**,
**unrestorable**, **donors-overlap**, **ready-stuck**, **zombie-process**,
**unresolved**, **rearm-undiscoverable**, **condemned-heap-kept** and
**work-cut-early** have
never fired on the
current simulator (**bundle-deleted-uncovered** not until the
1,000,000-seed sweep below), and **alarm-undiscoverable** fires only after
a known
bug lost the write behind it, so each has a planted bug that the test suite
requires it to catch, as it does for an enforced check. The sweep below is
the evidence that the others can fire, except **deploy-stuck**, which has
never fired, so nothing yet shows that it can. In 100,000 swarm seeds:

- 406 seeds kept an idle cell resident, 364 of them in a run where a
  walk-down had wedged: the core evicts idle cells only while it is not
  shedding.
- About 300 seeds claimed during a preserve or the close that follows it.
  An eviction already in flight finishes, or an owner read lands, and the
  core claims the cell, though `begin_preserve` retires cold work. Since the
  drain token is modelled, far more claim during a drain (2,039 seeds in
  all, 2,315 with validation compiled out), all while the donor waits for
  the token: its core hears `ReleaseAll` only once the token is decided, so
  until then it is not draining, advertises itself in its lease as a
  landing place, and takes cells over from wake hints and forwarded
  requests, which it hands off again moments later. Production waits the
  same way, for up to 30 s, behind a crashed donor's claim that lives for
  120 s (swarm 91: n1 crashed mid-drain holding the token, and n0, waiting
  15 s for it, took over a cell n1's next process released).
- 49 seeds (54 with validation compiled out) resumed a superseded epoch:
  after faulty clocks, the slow clean reload (since fixed, below), or a
  claim during a preserve. Fewer seeds reload cleanly than before: a node that has evicted a
  cell to a snapshot never does (the shell bug below).
- 1,601 seeds (1,830 with validation compiled out) fired an alarm the core
  had no due report of. Both causes are in the core, and both are
  harmless here and in production, because the handler reads the alarm
  again, finds nothing due and writes nothing. In a sample of 194 traced
  hits, 131 came after a restore that reported no alarm:
  `restore_completed` sets the alarm mirror only when the restore
  reports one, so an older epoch's armed alarm and its timer survive a
  takeover that found the alarm consumed. The other 63 came after
  `alarm_finished` settled on an observation that reached the core while
  the handler ran (`observed.unwrap_or`), read before the consuming
  commit, so the core armed the consumed alarm again.
- 1 seed (1 with validation compiled out) released an alarm handler's
  call twice for one installation: swarm 91268, where the known lost write
  below lost the proven commit that consumed the alarm, so the cell fired
  it again. The others the first sweep found followed a declared loss that
  forgave the consuming commit, which the check now forgives too.
- 2 seeds (2 with validation compiled out) left an acknowledged alarm with
  no wake entry due by its time, both after a failed activation handed its
  cell away (below) and lost the write that set it.
- 9 seeds (13 with validation compiled out) left a durable alarm unfired
  when the audit ended, every one in a run where a memory walk-down wedged.
- 61 seeds lost a proven alarm handler commit (79 with validation
  compiled out), all after a failed activation handed the cell away, the
  slow clean reload (since fixed), a clock fault, or a drain that released a
  swapped cell: the same failures that lose acknowledged writes, seen
  through an alarm.
- 126 seeds (158 with validation compiled out) left a degraded log
  unreopened. In 117 (148), `maintain` found no peer live by its own wall
  clock while a peer kept renewing, the clock-skew shell bug below; in 6
  (8), self-suspicion parked recruitment while every member was down,
  the third shell bug below. In one (swarm 71053), the leader had no lease
  of its own: its first lease write was lost and a bucket hang held its
  retries, so no reopen could apply. In one (swarm 62319), a peer read sent
  just before a partition healed hung for the bucket's 15 s timeout, and
  the posture watch waited on it, as production's does.
- With validation compiled out, 1,833 seeds kept an outbound socket open
  after its runtime stopped: the live transport that a failed proof or
  ownership read leaves on a reset cell, which the live-transport invariant
  below catches. Of 45 such seeds traced in an earlier sweep, the same run
  with validation on
  stopped on that invariant at or before the hit in 43, and on another
  invariant first in 2.

The properties that judge the core alone have no planted bug. A `Mutation`
changes the simulated shell, and no shell makes a core break its own
contract, so unit tests in `checks/contract.rs` and `checks/ledger.rs` feed
each of them a broken step or a broken ledger instead. They have been swept
over 1,000,000 swarm seeds in each mode. **epoch-skipped**,
**released-open**, **answered-twice**, **answer-unasked**,
**release-unheld**, **ack-after-stop**, **route-unclaimed**,
**evicted-unproven**, **runtime-duplicated**, **epoch-restored-twice**,
**stale-op**, **eviction-unadmitted**, **fence-incomplete**,
**wake-reconciled-unowned**, **permit-leaked**, **eviction-unpermitted**,
**gate-pin-orphaned**, **barrier-off-epoch**, **quiescing-unowned**,
**activation-parked-stale** and **claim-while-draining** never fired. That
sweep ran before the mark, grant and stranded kinds were split: it judged
each of those three families as one kind, and a sweep prints a seed's first
hit of a kind. The counts below are its lines by their shape, so a seed's hit
of one shape can hide a later hit of another. Five families fired, and every
hit traced is the core's:

- 163,638 seeds (172,652 with validation compiled out) leaked a capacity mark
  (**capacity-mark-leaked**). `State::request` marks a capacity request
  before it routes it, and only `complete_request` and `cancel` drop the
  mark. The arms that answer at once push `Effect::Complete` themselves: a
  node without authority, a cached remote route, a fenced cell, a start that
  timed out, and an inactive cell on a draining node. Production sends no
  cancellation for a request it has answered (`request_path` disarms its
  guard), so `capacity_requests` grows by one id for each such request until
  the process exits. Request ids are not reused, so the leak costs memory and
  decides nothing. No line was an ownership mark (**ownership-mark-leaked**):
  `accept_handoff` always cancels (swarm 11: n1 answered capacity request 69
  with a cached route at t=897 and kept its mark).
- 25,628 seeds (26,529) granted work without a live node lease, nearly all of
  them a resident cell to a Worker (**worker-route-unauthoritative**).
  `worker_request` does not ask `node_authoritative`, as `request` and
  `gate_request` do (swarm 19: n1 resumed from a pause at t=30287 with its
  lease expired, refused every request with `NodeUnavailable`, and gave
  Worker request 669 a route on c5). Production no longer sends
  `WorkerRequest`: `worker_route` in `crates/celld/actor.rs` is dead code. In
  at least 27 seeds (31) the grant was a local route
  (**local-route-unauthoritative**): `published` routes the requests that
  waited for a cold start without asking, so a node that takes `Published`
  after its lease lapsed and before its fence timer fires routes them to
  itself (swarm 217112: n2 resumed from a 1.9 s pause at t=15213, 36 ms after
  its 2 s lease ran out, took `RuntimeStarted` and `Published` for c7 and
  routed request 551 locally, while it refused every new request with
  `NodeUnavailable`). The output gate asks again, so such a request runs and
  its output is refused. No line was an alarm or an unproven output
  (**alarm-unauthoritative**, **output-unauthoritative**). A local route
  after a Worker route in the same seed was not printed, so it is not
  counted.
- 4,543 seeds (5,457) parked a request on a cell at rest. In 4,509 of them
  (5,421) a draining node parked it on a dormant cell whose record it keeps
  (**stranded-on-kept-record**, `Cell::keeps_record`). A draining node queues
  no activation, and `pump_release` never releases a kept record, so nothing
  ends the wait, while an inactive cell in the same place is refused at once
  with `NodeUnavailable`. In five seeds traced the request ended only when
  the process exited (swarm 981: n1, draining since t=20354, parked request
  2854 on c2 at t=26849 and exited at t=37454). The other 34 seeds (36) are a
  rescue (**stranded-on-resident**). In swarm 13965 a generation swap
  quiesced c3 on n1 at t=11091 and 20 requests parked behind it. The cell's
  eviction began at t=21823, and at t=22140 a new request rescued it
  (`request_authorized`, the `EnsuringDurability` arm). The rescue routed
  that request, returned the cell to `Resident` and left the 20 parked, until
  a later generation change evicted and restarted the cell at t=25152. A
  Worker route rescues an eviction the same way (`worker_request`), in 7 of
  the 36 hits (9 of 38). No line was a cell with nothing under way at all
  (**stranded-request**).
- 531 seeds (558) ran two alarm handlers on one cell (**alarm-overlap**),
  each after the first handler passed its deadline.
  The handler's deadline re-arms the alarm as a failed handler does, but
  cancels nothing, so the next alarm fires while the timed-out handler
  still runs (swarm 1285: c2's handler, fired on n3 at t=18695, passed its
  15 s deadline at t=33695; a newer alarm fired at t=33722, and the first
  handler finished at t=33723).
- 5,396 seeds (5,921) answered a request from a superseded epoch
  (**superseded-read**), every one in a run with skewed, stepped or
  suspended clocks: the stale reads below, without the acknowledged write
  that **stale-read** needs.

That sweep ran as a Job on 250 shards of 8,000 seeds. Every failure in it
is one of the known kinds below. **bundle-deleted-uncovered** fired in it,
in 4 seeds (5): swarm 522594, 777926, 840562, 926628 and, with validation
compiled out, 601346. None of them fails, each run also declared a loss,
and none is traced yet.

The simulator does not yet model V8, or, in the fleet log, the
incapable-peer quarantine, hedged retransmission of a slow append,
recruitment at startup, and the epoch opener's forced compaction
(`crates/sim/src/world/node_log.rs` says how each is approximated). Its
memory has no allocator slack, cgroup or containers, no noise between
samples, and returns a cell's whole share when the cell goes, and its heap's
the moment the heap is empty.

### Combined authority, reset and refusal acceptance (2026-11-29)

The candidate is based on `acd151b7d3d5a3467209f1978dac2ba9fc017e2d`,
not a claim that the remote branch contains these fixes. Each immutable
output now needs a fresh exact-node/epoch ownership read after its sample
and required durability proofs; later samples cannot reuse that authority.
Reset closes sockets and retires a firing alarm. A placement traversal
retains refusals until its demand ends. Production outbound handshakes
also carry the initiating storage opening's identity, including across a
same-epoch replacement. A delayed immutable response that overlaps a
takeover remains legal; this is not physical exclusion of old handlers or
destination-side fencing of arbitrary network effects.

All seed execution was in bounded nonroot Kubernetes Jobs in `tasks`.
The final 100,000-seed sweep in each mode reproduced the previous combined
run's 200 chunk logs byte-for-byte: **3,957 validated / 645 unvalidated**
failed seeds, versus the pinned parent's **10,105 / 805**. Counts alone
are not acceptance. The simulator-only acceptance changes also preserve
4,400 reference trace hashes (200 calm and 2,000 swarm seeds per mode).

Before reconciling `known-failures.txt`, all 1,280 changed swarm records in
its 10,000-seed range were replayed against parent and candidate:

- 939 now pass.
- 109 still fail because repeated folds find no complete follower for
  every failed cell. Fold remains deferred, not excused as a fixed bug.
- 45 overwrite an unanswered older `ReleaseOwner` slot during a newer
  epoch's rebalance stop, leaving an indexed operation orphaned.
- 133 exceed the release ceiling during drain.
- 17 retain a handoff flag after fencing its pipeline.
- 37 retain a confirmation index after preserve or lease fencing.

The five invariant mechanisms were independently reproduced by identical
public-event sequences on the unmodified parent and candidate, not
classified by matching panic text alone. The additional suite witnesses
are chaos 10 and true-clocks 3 (overlapping releases), and true-clocks 8
(drain ceiling). The exact list now contains 379 validated / 58
unvalidated swarm failures plus those three validated suite failures.
Its guard no longer permits stale-read, lost-write, late-ack,
evicted-pinned or the two repaired reset invariants to be listed.

The broader unvalidated sweep has 641 seeds with repeated incomplete-
follower fold witnesses. The other four, 20828/59753/62753/69691, stall
on the pre-existing memory cut that counts a stopping cell after its
bytes have disappeared. Trace-only probes preserve their hashes. These
are availability failures, not new safety failures. Validated runs may
stop before a later violation, so absence of a safety kind is bounded
evidence, not a proof for every future execution.

All 38 planted bugs have passing unplanted controls again. A slow
monotonic clock is now a supported fault in both sides of the ownership
mutation test; `ReuseOwnershipProof` plants the actual broken contract.
`FollowerIgnoresSeal` is caught directly by the new watched
**append-after-seal** property, since fresh ownership reads may suppress
the old late-ack symptom. Existing consistency checks are unchanged.
Branch witnesses still assert that their target probes are reached.

The retained production regression uses real member lanes, two disk
followers, tail codecs, recovery/CAS and SQLite restore, with only network
scheduling replaced. It recovers the acknowledged first transaction,
includes the second transaction if acknowledged before sealing, and
refuses its fleet proof when the append arrives after sealing and both
followers restart. It starts with an already-active log; it does not test
first activation, live sockets or a real object-store outage.

#### One deadline per output gate (2026-11-30)

A gate is now in one explicit phase: `AwaitingDurability { position }`,
`VerifyingWrite { position }` once the proof covered it, or
`VerifyingSample` for an output that reveals no unproven write. Before,
the phase was an optional position plus a `verifying` flag. A gate opens
only in `open_gate`, which registers the barrier, starts its first proof
and arms its one operation deadline. A durability proof that moves a write
to its owner read no longer arms a second deadline for the same op. That
second deadline tripped the Actor's "an operation deadline displaced
another" assertion, and without the assertion it silently extended the
deadline. A deadline settles the gate unproven in whatever phase it is.
The Actor regression
`write_output_keeps_one_deadline_through_ownership_verification` failed
before the fix and passes after it.

The fix changes seeded schedules from the first removed duplicate timer
onward. The 100,000-seed sweep went from 3,957 / 645 to **3,944 / 626**
failed seeds. In 0..10000, 39 validated and 4 unvalidated records changed.
Each was replayed with and without the duplicate deadline, and every pair
first diverges at that removed timer:

- 18 records now pass: 805 in both modes, and 2338, 2607, 4349, 4421,
  4428, 5837, 6493, 6752, 6998, 7174, 7243, 7416, 8110, 8324, 9043, 9092
  validated.
- 17 validated seeds exceed the release ceiling: 15 newly, and 1561 and
  7479 now with 3 handoffs instead of 4. Each panics on a node already
  draining after `ReleaseAll`.
- 851 orphans an indexed op (overlapping releases), and 5920 retains a
  confirmation index.
- 828, 2555 and 6757 fail liveness in both modes behind 224 to 725
  "finds no complete follower" fold attempts. Fold stays parked.

Outside the listed range, 67900 (both modes) is the memory-cut wedge
above: n1's cut still counts 4 cells at 738,197,504 bytes, occupancy drops
to 3 with the sample flat, the futile-stop latch holds and c7 waits for
capacity until its probe deadline. 98789 (validated) is the drain
ceiling: while nominating c5, `pump_release` cancels c5's held outputs,
the finished activity runs `shed_one`, which evicts c8 outside the batch
count, and the stale resident list then also marks c8 quiescing. c8 is
counted twice, giving 3 handoffs against 2. Both paths exist on the
pinned parent. The exact list now has 380 validated / 58 unvalidated
swarm failures.

#### An ownership answer after a lapsed lease refuses (2026-12-04)

A 1,000,000-seed sweep found swarm **660217** failing late-ack, lost-write
and stale-read in both modes. Fleet is on, there are 2 nodes and the lease
is 5 s. At t=13610, n1 holds c1 at epoch 4. Write 278 gets a fleet proof,
and the gate issues its owner read. n1 then pauses for 11.4 s. Meanwhile n0
restarts with its disk wiped, recovers n1's log with every follower gone
and declares a loss. Write 278 was never acknowledged, so the loss does
not forgive it, and n0 restores c1 at epoch 5 without it. On resume, n1
handles the owner read's `Ok`, which the store answered before the pause,
and acknowledged 278 before fencing itself 6 s past its lease. Every later
epoch then serves c1 without the write. The pre-fix build fails the same way.

`Event::OwnershipVerified` now carries `now_mono_ms`, stamped by the actor
in `Actor::drive` and by the simulator at delivery, and it advances the core
clock like every other stamped event. So `node_authoritative` and the fence
timer judge the lease on one clock. An `Ok` acted on at or past the lease's
end fences the node, as its fence timer would have (probe
`GateOwnershipAfterLease`). The fence refuses every open gate with
`NodeFenced`. An earlier candidate judged the lapse on a second clock and
refused only this gate with `DurabilityUnproven`, leaving the node serving
on a lease it no longer held until the timer fired. The public-event
regression is
`ownership_answer_delivered_after_the_node_lease_lapsed_refuses_the_write`:
4,999 ms acknowledges, and 5,001 and 16,000 refuse with `NodeFenced` and
halt. It fails with the check disabled.

The simulator's alarm oracle no longer predicts `settle_gate`. It records
a covering proof's source before the core takes the event, and afterwards
counts a handler commit proven only when the core closed that gate while
confirming its ownership read (`GateOwnershipConfirmed`). A refused late
answer, a deadline, a reset or a fence closes it unproven.

Advancing the clock moves every later deadline and clock-judged choice on
that node by a few milliseconds. In 0..10000, 65 records changed: 57
validated and 8 unvalidated. Each paired replay against the second-clock
candidate is identical up to its first divergence. 123 first diverge at a
deadline armed later on a node that had already taken an
`OwnershipVerified` stamped ahead of its clock. 838 diverges at an
eviction victim and 6462 at a cached remote lease judged expired, both
read from the same clock. No new failure kind appears, and the list stays
at 379 validated / 58 unvalidated. Paged-restore witness 1685 still pages
but no longer passes an epoch by its marker's source; 127, the lowest seed
in 0..20000 that does and passes in both modes, replaces it beside 3197
and 4105. The 100,000-seed sweep went from 3,936
/ 625 to 3,967 / 620 failed seeds, with no new kind. The extra validated
failures are mostly the drain ceiling (2,287 to 2,309).

The fresh GET adds a store round trip to uncovered outputs and a fail-
closed store dependency, including each stream chunk. Adversarial seeds
87/7350 measured successful GET means of 120.0/40.8 ms and p95 of
200/69 ms, with refused calls including 15-second deadlines. These are
simulator call latencies, not production request percentiles or outage
probabilities; production latency, throughput and cost remain unmeasured.

#### Ownership reads under the node lease (2026-12-09)

In production every gated output paid one `own.json` GET, about 70 ms
against R2 EU, while the cell's own work took 1–2 ms. A gate whose read
confirms this node at this epoch now records it as the cell's ownership
proof, with `State::lease_continuity` at the gate's opening. A read-only
output with no barrier to trail, and a write whose covering proof came
from the fleet, release on that proof without a read of their own while
`lease_vouches_for_ownership` holds: the node lease is outside its last
third on both clocks, and no renewal since landed inside that margin (each
such renewal bumps `lease_continuity`). Any phase change drops the proof.
A bucket-proven write still reads. Probes `GateReadUsesLeasedOwnership`,
`GateWriteUsesLeasedOwnership` and `LeaseRenewedInsideMargin` mark the
branches; 100 swarm seeds take each (100, 48 and 60 seeds).

This trades the read's independence from clocks for its round trip. A peer
whose wall clock runs ahead by more than the margin, or a suspend the
monotonic clock does not count, can take the cell while the old owner still
believes its lease. Each `Effect::Release` names what its ownership rests
on (`OwnershipBasis::Read` or `Lease`), and the oracle judges a release the
core made on the lease apart: in a run with skewed, stepped, slowed or
suspended clocks its stale read, late acknowledgement or lost write is
watched, as
**leased-stale-read**, **leased-late-ack** and **leased-lost-write**. Every
other one still fails as **stale-read**, **late-ack** and **lost-write**,
and no clock-true run excuses anything.

Over swarm seeds 0..10000, 27 seeds per mode hit **leased-stale-read**;
none hit **leased-late-ack** or **leased-lost-write**, and none fails a
safety kind. Over 2,000 swarm seeds with true clocks and reads on the lease
(before writes joined), 437,614 lease releases and 3,068 late renewals
produced no stale read. Every changed list line was replayed against the
build before it: 460 validated and 30 unvalidated against v0.7.1 for reads,
and 207 validated and 1 unvalidated against the read-only candidate for
writes. Each first diverges where the older core issued `VerifyOwnership`
and the newer one releases on the lease, or settles the alarm gate or
unpins the request that release would have. Suite seeds chaos 9, 10 and 19
and true-clocks 3 and 8 diverge the same way. The list now has 367
validated / 3 unvalidated swarm failures, all of known kinds; unvalidated
8186 no longer fails `uncovered-alarm`.

The schedules moved, so several witnesses changed seeds: paged restore
975, 3197, 4184; uncovered re-arm 25; resume failure 8, 132; log recovery
given up 107, 470; alarm cancels eviction 70, 235; wake during handoff 549;
walk-down recut 19; and, in the system DST, a fold declaring its loss 186,
792, and a lost record repaired without its gap 6177, 6783.

A 100k swarm sweep (seeds 0..100000) against v0.7.1 found no new failure
kind in either mode: validated 3,549 failing seeds against 3,328, all of
kinds v0.7.1 also fails; unvalidated 22 against 23. **leased-stale-read**
hit 278 seeds validated and 286 unvalidated. **superseded-read**, which
v0.7.1 never hits, hit 435 seeds validated, every one with skewed, stepped
or suspended clocks. `DormantKeptUnrestored`, which v0.7.1 takes in a few
seeds per 100k (22651 is one), was taken by none, nor by 100k slow-starts
seeds or 50k drain seeds scanned for it. Its seed witness (21530) gave way
to the core test in `crates/logic/tests/drain.rs`, which builds the
unrestored claim from events rather than waiting for a schedule to reach
it.

Against a delayed S3 fake (two nodes, fleet, 50 ms per request), one
Durable Object read call went from 54.2 ms to 0.9 ms at the median, three
from 161.3 ms to 1.7 ms, and a write call from 56.5 ms to 2.7 ms; 40 writes
made one owner GET, the residency's first.

#### Ownership reads age out (2026-12-09)

The lease rules out a takeover, not a lost record. In fleet seed 73 with
the **lost-record** extra, n2 owned `do:c4` at epoch 1 and read its record
at 10.97 s; the operator deleted it at 11.14 s, and after its 10 s hold
n0 repaired it at 26.69 s naming n2 at epoch 1048577. n2's lease never
lapsed, so it went on releasing every output of `do:c4` on that one read
until a bucket-proven write read the record at 30.2 s: 14 writes failed
**ack-unowned**. The lost-record repair counted on each output gate ending
with a read of the record, which the lease-vouched release had dropped.
Seeds 0..400 with the extra failed two seeds this way, 73 and 334 (n0 at
epoch 1 after n2's repair, six writes), and swarm-config seed 123 of an
unpushed branch with epoch GC and every extra failed it too.

An ownership proof now vouches only for `OWNERSHIP_PROOF_MAX_AGE_MS`
(5 s) from the opening of the gate that read it, half the repair's hold
(`LOST_RECORD_HOLD_MS`, which a const assertion keeps at least twice
the age). A gate that settles on the lease leaves the proof's age as it
was. No probe is new: the age narrows the `GateReadUsesLeasedOwnership` and
`GateWriteUsesLeasedOwnership` branches. The core test
`an_ownership_read_stops_vouching_once_it_is_older_than_its_max_age` fails
without the age check. Seeds 0..400 with the extra now fail none, and
**read-unowned** went from 17 hits to none. **declared-loss** is not this
bug: 15 seeds and 540 lost values before, 17 and 544 after. Seed 123 on
that branch passes with the fix.

The age, and #61's lease margin, are judged at the instant a fleet proof
lands, so `Event::DurableReached` carries `now_mono_ms`, which shells set
with `Event::stamp_delivery` as for `OwnershipVerified`. Without it the
core judged a fleet proof at the last event that carried a clock: a
quiet node whose followers took seconds to fsync released on a read older
than the age, by up to a renewal period (`CELLD_TTL_MS` / 3), and on a
lease already inside its margin. The same core test fails without the
stamp: a write sampled at 5,199 whose proof lands at 5,200 must read.
The stamp moved 14 validated list lines, all of known kinds. Thirteen first
diverge at an operation deadline set a few milliseconds later, as the core
clock now advances on the proof. In seed 5756 n0's lease, last renewed at
1,807,498,547 with a 1,334 ms trusted window, vouched at the previous
event's clock (…880) but not at the proof's own (…881), so n0 reads the
record where the older core released. The witness of an alarm cancelling
an eviction moved from 235 to 147.

The schedules moved. Every changed list line first diverges where the
older core released a fleet-proven output or settled an alarm gate on the
lease and this one issues `VerifyOwnership`: 157 validated lines (74 new
or changed, 83 gone) and one unvalidated (8367 now fails
**uncovered-alarm**), all of known kinds, which left 352 validated / 4
unvalidated swarm failures; with the stamp the list has 354 / 4. New
witnesses: resume failure 8, 190; log recovery given up 356, 470; wake
during handoff 1688, the lowest
seed that takes it. `EarlyAck` was caught in system seeds 0..8 by seed
5 alone; it now looks at 0..16, where 10, 12 and 13 catch it.

A 100k swarm sweep (seeds 0..100000), with the age and the stamp, against
#61 found no new failure or watched kind in either mode: validated 3,550
failing seeds against 3,549, unvalidated 25 against 22, all of kinds #61
also fails. **leased-stale-read** hit 258 seeds against 278 validated, and
**superseded-read** 419 against 435.

In `tools/s3bench` against #61 (three nodes, two rounds), churn and the
default hot workload cost the same requests in both postures: neither
keeps a cell busy for 5 s. A hot cell with 8 writers × 1,500 fleet writes,
about 23 s of writes, made 32 owner GETs per run against none, 3 per 1,000
writes, with the same latency (p50 12 ms). Each time the proof ages out,
every writer then in flight reads the record, about eight at once.

#### Remote routes refreshed ahead of their lease (2026-12-10)

A remote route lapses with the owner's node lease it observed, and so does
the cached node lease, so every lease period the first request a non-owner
forwarded waited for `own.json` and then the owner's lease: two sequential
bucket reads (`crates/logic/remote_route.rs`). A request in the route's last
third now starts both reads in the background and still takes the cached
route. Only the same owner at the same epoch, with a live lease outside its
own last third, extends the route; anything else leaves it to lapse at its
old deadline. The refresh is the route's phase op, so a phase change that
leaves the route retires it. Probes `RouteRefreshStarted`,
`RouteRefreshExtended`, `RouteRefreshSpent` and `RouteRefreshDeadline` mark
the branches. Swarm seeds 0..300 take the first three 25,943, 21,240 and
2,978 times; a refresh outlives its deadline more rarely, in 67 of the 100
shards of 1,000 seeds of the sweep below.

The added reads move every schedule. In 0..10000 the list went from 354 to
360 validated swarm failures and kept 4 unvalidated ones (5327, 6752 and
8367 pass; 5409, 6772 and 8801 now fail **uncovered-alarm**), all of known
kinds; chaos 9 and 19 now pass, and chaos 17 and true-clocks 2 stop on
`exceeds release ceiling`. Sampled seeds trace to their documented bugs:
chaos 17 to a drain begun with an eviction in flight, swarm 287 to n0's
unindexed `ReleaseOwner` op, swarms 735 and 1677 to a restarted node
confirming its ownership, swarm 5409 to a background alarm write after an
eviction's proof. Witnesses moved: paged restore 2348, 3197, 5566; uncovered
re-arm 31; failed start 7, 30; wake during handoff 3172; alarm cancels
eviction 11, 70; walk-down recut 39; and, in the system DST, a fold
declaring its loss 323, 709, and a lost record repaired without its gap
1879, 6830, the lowest of 0..13000.

A 100k swarm sweep (seeds 0..100000, on 100 shards of the K3s burst
machines) against `4301afe`, before the lease-proof cap of #63, found no new failure kind in either mode:
validated 3,541 failing seeds against 3,549, unvalidated 25 against 22. Two
seeds, 29357 and 34741, fail **alarm-not-fired** with **liveness**, which
the base build does not combine in this range: in each a node's memory
walk-down wedged (**memory-not-relieved**; `ShedStoppedFutile` 51 and 65
times), so its cells were never served and their alarms never fired.
**bundle-deleted-uncovered** fired once, in 25863, which passes and
declares a loss of 14 writes, like the four untraced hits of the
1,000,000-seed sweep. **resumed-superseded** fired once, in 63154: n1
paused 5.4 s with its resume claim of c0 at epoch 4 in flight, n0 took the
cell over at epoch 5, and on waking n1 took the late `Applied` and issued
the resume's `Restore` in the step that halted it on `NodeLeaseExpired`.
c0 never had a remote route there.

Against a delayed S3 fake (two nodes, fleet, 75 ms per request), a cell on
one node called every 250 ms through the other stalled one request in
every 7 to 10 s for 158 ms before the change, an `own.json` GET and then a
node-lease GET; after it, only the first, cold request did, and
`remote_route_refreshes` stayed 0.

#### Lost owner records in the core DST (2026-12-10)

The core DST could not lose an owner record, so #61's bug, which only the
system DST's **lost-record** extra found, would have passed every core
sweep. `Faults::lost_records`, drawn in half the swarm seeds from a stream
of its own, deletes the record of a cell whose record names an epoch with
LTX. The shell repairs it as celld does (`world/lost_record.rs`): each
process refuses the cell for 10 s from the first claim read that finds it
lost, then writes a record 2^20 above the newest epoch with LTX, naming
that epoch's uploader. A first claim lists LTX again before it writes, as
celld does since seed 119056, so it never lands over a lost record.

**answer-after-repair** is enforced: no request sent after a repair is
answered from an epoch below it. A read released on the lease in a run
with faulty clocks is watched as **leased-answer-after-repair**, as
**stale-read** is. The planted bug `RepairWithoutHold` repairs at the first
claim read, while the owner's last ownership read may still vouch for its
outputs, and the check catches it.

The fault first took any record of a cell with LTX. A 100k sweep then
failed 97 seeds on new kinds, 95 of them in two ways the repair does not
cover, both with a lost record whose epoch had shipped nothing yet: it
named the owner of the newest LTX, not the record's (swarm 326:
**lost-write** and **stale-read**, n0's fleet-acknowledged write at epoch 5
lost to n1, owner of epoch 1), or a second loss before the epoch claimed
past the first repair shipped landed the repair below it (swarm 7854:
**epoch-reused**). Covering them would cost a PUT on every activation, so
they are accepted edge cases (`docs/guarantees.md`), and the fault takes
only records whose epoch has LTX. The other two were the harness's: a
crash judge that read a lost record as no supersession (78548), and a
probe window shorter than a lost record's hold (97567). The probe now
waits a hold longer for a cell whose record is lost, and a route to the
node a repaired record names counts as a route to an owner.

Without the fault a seed runs as before: the 47 of seeds 0..100 that do
not draw it kept their trace hash. A 100k sweep against main at #64 found
one new failure kind: validated 3,399 failing seeds against 3,545,
unvalidated 28 against 25, every other one of a kind main also fails.
**answer-after-repair** broke in one seed in both modes, 95939, a bug in
celld's hold, not the accepted edge cases: c1's record was lost at 4.8 s,
and n2 found the loss at 6.5 s and began its hold. n0 repaired the record
at 16.0 s while n2 still refused c1 without a read, so n2 never saw a
record and kept its hold. n0 claimed epoch 1048578, shipped, and lost the
record again at 16.47 s; n2's hold had ended, so it took the new loss for
the old one and repaired at 16.66 s, 188 ms later, while n0's last
ownership read still vouched for its answers until 17.9 s. A hold is
forgotten only when its own node reads a record, so it outlives a peer's
repair. The fix moves the hold into the core. **leased-answer-after-repair**
hit 5 seeds, each a second loss in a run with faulty clocks.
`known-failures.txt` changed for 101 seeds, every one a seed that lost a
record, each first diverging at the loss and to a known kind (swarm 303
at 5.1 s, 5754 at 5.9 s); the list has 347 validated / 6 unvalidated swarm
failures. Two witnesses run without the fault (`Added::LostRecords`): the
paged restore's 2348, 3197, 5566 and an alarm cancelling an eviction, 11
and 70.

#### The lost-record hold in the core (2026-12-11)

The hold and the repair decision moved from celld's `ownership_store.rs`
into the core (`crates/logic/lost_record.rs`), so the core DST runs the
code production runs instead of a copy in its shell. A read that finds the
record missing beside LTX answers `Event::OwnerLost` with the newest epoch
that has LTX; the core holds the cell for `LOST_RECORD_HOLD_MS`, refusing
its cold routes without a read and skipping its route refreshes, then asks
for `Effect::RepairOwner` at `LOST_RECORD_EPOCH_GAP` above that epoch and
reads the record again once `Event::OwnerRepaired` lands. The shells, the
core DST's and celld's, only read and write the bucket. The probes
`LostRecordHeld`, `LostRecordRefused` and `LostRecordRepaired` mark the
three branches; seeds 0..60 take each. The planted bug `RepairWithoutHold`
is now a shell that repairs behind the core and answers the read with the
repaired record.

Seeds without the fault keep their trace hash: all 101 of seeds 0..200
that do not draw it. Of the 99 that do, 61 changed. Swarm 100 diverges at
the first read that finds a record lost (6.9 s), which the core now hears
as `OwnerLost` instead of a failed `OwnerRead`. A held cell's request then
fails without a store round trip, and a repair takes two more.

Seed 95939's bug moved with the hold, and the new trajectories no longer
reach it, so the core test `a_second_loss_after_a_peers_repair_is_held_again`
reproduces it: a node holds a loss and refuses the cell without reading it,
a peer repairs, claims past the repair, ships and loses the record again,
and the node, its hold ended, repaired at once. A hold now records the
newest epoch with LTX it began at, and a loss with other LTX begins a new
hold.

The sweeps cannot guard that fix: undone, it broke no seed of 0..1500.
A configuration that loses the records of two cells 20 times a minute
does: undone, 6 of its seeds 0..300 broke **answer-after-repair**, and
with it none of 0..1000 did. The suite runs three of those seeds
(`a_record_lost_again_after_a_peers_repair_is_held_again`), and the probe
`LostRecordLostAgain` checks that each still takes the branch that holds
the cell anew. Swarm seeds 0..2000 take it in 6 seeds.

A 100k sweep against #66 (b3d8d06) found no new failure kind:
validated 3,412 failing seeds against 3,399, unvalidated 30 against 28.
The 359 seeds that fail only after the change all draw the fault, each
to a kind #66 also fails. **answer-after-repair** went from 1 seed to
none and **leased-answer-after-repair** from 5 hits to none, in both
modes. The one new watched hit, **resumed-superseded** in swarm 63154,
is main's: 61d5455 hits it the same way, c1 never loses its record, and
#66's fault had moved the seed off that path. `known-failures.txt` is
unchanged by the fix.

Two of the checker's seams around a lost record were narrowed after a
review of #66. The checker keeps one record of what installed each cell
epoch, a claim or a repair, and one scan judges an answer against the
later ones: **answer-after-repair** when a repair is among them,
**superseded-read** otherwise, no longer both. The store answers a shell's
read of the record with `Store::bucket_owner`, which misses a lost record
as a GET does, and a judge with `Store::recorded_owner`, which still names
the lost record's owner. The clean-reload judge (**resumed-superseded**)
read the first and would have taken a resume under a lost record for a
superseded one; it reads the second now. Seeds 0..3000 print the same
lines as before.

The rest of that review changed what the fault and the store model. The
fault took only records naming a node, though a lifecycle rule deletes a
released one as readily, and the system DST's extra already does; it now
takes any record whose epoch has LTX, and a released one is repaired
naming the node that released it (swarm 63, 133, 181 each lose one). A
prefix's owner is the node that uploaded into it last, the metadata of
the largest key, which celld's repair reads; the move into the core had
made celld read the first key, and reads the largest again. The two
differ only in an epoch two writers shared. A prefix always has an owner,
since the sim writes no LTX without the name. A 100k sweep against the
change before it found no new failure or watched kind: validated 3,399
failing seeds against 3,412, unvalidated 27 against 30. The 103 seeds
that fail only after it all draw the fault, and `known-failures.txt`
changed for 30 seeds, all of them seeds that lose a record; it has 349
validated / 3 unvalidated swarm failures.

The counts above are per commit; #67's squashed diff of the list adds
them up, 92 seeds in all, each one a seed that loses a record. Three of
them stopped failing **uncovered-alarm** at the move into the core, in
both modes: 4801, 8702 and 8751. Each diverges at the first read that
finds a record lost, now `OwnerLost` (4801 at 4.2 s after c7's loss at
3.8 s; 8702 at 19.2 s after c4's at 19.0 s; 8751 at 4.8 s after c4's at
3.8 s), and #66 failed each later, on a cell whose record was never lost
(c0 at 8.6 s, c5 at 24.1 s, c0 at 34.1 s). The bug is still there; the
seeds no longer reach it.

#### A held cell refused at admission (2026-12-11)

A held cell took an activation permit and an operation, entered
`ReadingOwner`, and waited in a queue that `pump_activations` drained at
the end of the step with a failed read. It is now refused before it takes
either: `begin_cold_route` gives the permit back and resolves the cell as
a failed read of its record does (`resolve_owner_read`, which
`owner_read` now calls too). The startup loops that confirm or resume
local cells register every cell before admitting any, so a refusal cannot
empty their set early, and a confirmation admits one cell per id, as the
old loop did by skipping an id already in the map. A hold now also ends
on a read that finds no record at all, so a cell that lost its LTX keeps
none. Seeds without the fault keep their trace hashes (101 of 0..200).
The 61 fault seeds of 0..200 whose hash changed run the same events and
effects in the same order: a refused cell no longer takes an operation
id, so later ids shift, and with ids masked every trace line matches.
A 100k sweep against #67 (1af5d08) found the same failing seeds in both
modes, 3,399 validated and 27 unvalidated, and the same watched hits.
`known-failures.txt` changed in four lines, 347, 1173, 7259 and 9511,
each only in the op id its panic names.

#### Background ownership reads replace the 5 s read age (2026-12-20)

An ownership read vouched for 5 s (`OWNERSHIP_PROOF_MAX_AGE_MS`), so any
output of a cell idle for longer read `own.json` before it left. In a
two-node fleet behind 150 ms of added S3 latency, a Worker request that
touched five cells in a chain paid five sequential reads, about 800 ms
instead of 40. The age existed for lost-record repair: a peer that found a
record lost repaired it after a 10 s hold, so the owner had to read the
record again before the repair landed.

A read now vouches for half the lease, on both clocks, and every lease
renewal, a third of the lease apart, reads the record of each resident cell
that has one again in the background (`refresh_ownership`, probes
`OwnershipRefreshIssued`, `OwnershipRefreshed`,
`OwnershipRefreshRefused`). A cell in use keeps a young read, so no request
reads `own.json`; a background read that fails drops the cell's read, and
its next output reads the record itself. A renewal skips a cell whose read
is younger than a twelfth of a lease, so a renewal the log tier moved
forward soon after another costs nothing. A first version skipped reads up
to a sixth of a lease old: such a read reached the next renewal close to
half a lease old and lapsed before that renewal's read answered, so outputs
read the record again, and the system DST's seed 2 fell to 83 acknowledged
writes, below its floor of 100. The cost is
about three record reads per resident cell per lease. Gate and background
reads settle through one rule (`ownership_read_answered`): only a cell still
resident at the read's epoch takes the read, and a later read's stamp wins.

A lease alone could not do this. Letting a read vouch for the whole lease
needs a peer to repair a lost record only once its owner's lease is dead,
but the newest LTX need not name the node serving the cell: one that
claimed it since and shipped nothing yet, or whose LTX predates celld
0.7.0 and names no node, goes on answering on its read while the finder
reads someone else's lease, or none. So a peer that would repair past the
gap holds the cell, failing its requests (`LostRecordHeld`) and then
refusing them without a read (`LostRecordRefused`), for a whole lease from
the read that first found the loss (`hold_lost_record`); the serving node
reads the record again within half a lease and stops first.
`Event::OwnerLost` carries the monotonic clock, stamped at delivery, so
the hold never starts before the loss. Only a peer that would repair past
the gap notes a sighting, and it ends when the cell routes to a live owner,
when any read finds a record, a route refresh's included, and once it is
two holds old: an owner's
restore leaves the LTX as it was, so a sighting kept from an earlier loss
let a peer repair a later one at once, while a node that had read the
restored record still answered on it.

A read that finds the record lost names the node that uploaded the newest
LTX, and the core reads that node's lease as for a record that named it
(`ForeignOwner::Lost`). While it is live, the cell routes to the owner
(`LostRecordRoutedToOwner`). The owner finds the loss on its own
ownership reads: `Effect::VerifyOwnership` answers a missing record as
`Unverified::Lost`, and the owner writes its record back at the epoch it
holds (`own_record_lost`, `LostRecordRepairedByOwner`), on a background
read within a third of a lease, or on an output's read for a residency
that has none yet, while the cell is still resident at the read's epoch.
The restore is the cell's `restoring` op, and no release of the record
starts before it lands (`Cell::may_release`): a release that landed first
missed the absent record, and the restore then named a node that had given
the cell up. A background read that finds the record naming another node
or epoch now answers `Unverified::Superseded`, not a refusal, and resets the
cell (`OwnershipRefreshSuperseded`), as a refused output does: swarm 1544
found an owner, its wall clock stepped 1.76 s back, keep c2 resident at
epoch 2 after a peer took it at epoch 3 on that clock, read the peer's
record, and, when the record was lost again before epoch 3 shipped, write
epoch 2 back below it (**epoch-reused**). A refusal only dropped its read,
so the residency, and its claim to restore, outlived the read that showed
it over. A first version had the peer tell the owner over a peer
route instead; the background read made that redundant, and it is gone.
An owner restores its epoch only while its lease vouches and no release of
the record is under way (`owned_repair_epoch`), and otherwise repairs past
the gap after the hold. Swarm 4385 found the first rule, with the report:
a suspended owner woke to a queued report, still authoritative on its
monotonic clock, and wrote epoch 1 back below a peer's 1048578
(**epoch-reused**). Swarm 8292 found the second: n1, told that c8's record
was lost while its own release of c8 was in flight, wrote epoch 3 back and
its release op lost its slot. A background read that answers after a drain
began releasing the cell reaches the same branch. The bucket judge counts a record equal to the
lost one as its repair only when the node it names wrote it. The planted
bug `RepairWithoutHold` is now `RepairUnderLiveOwner`, a shell that repairs
past the gap at the first read that finds the record lost, and
**answer-after-repair** catches it.

Core tests: `an_idle_cell_answers_on_background_ownership_reads_without_reading_its_record`,
`a_renewal_before_the_margin_keeps_an_ownership_read`,
`a_background_ownership_read_that_fails_drops_the_proof`,
`a_renewal_reads_again_only_a_record_whose_read_would_lapse_before_the_next_one`,
and, in `tests/lost_record.rs`,
`a_peer_holds_a_lost_record_for_a_lease_without_reading_it_then_repairs_it_past_the_gap`,
`a_peer_holds_each_loss_from_its_own_first_sighting`,
`an_owner_restoring_its_record_releases_it_only_once_the_restore_lands`,
`a_background_read_answered_once_its_cell_began_stopping_restores_nothing`,
`an_owner_whose_background_read_finds_another_owner_stops_and_restores_nothing_later`,
`an_owner_whose_background_read_finds_its_record_lost_restores_it_while_its_lease_vouches`
and `an_owner_releasing_its_record_leaves_a_lost_record_alone` each fail
when their mechanism is removed. Against a delayed S3 fake (two
nodes, fleet, 150 ms per request, RustFS, the default 10 s lease), a read
of each of three Durable Objects after 20 s idle went from one `own.json`
GET in flight and about 155 ms to none and 1 to 2 ms, while the idle
period carried 18 background `own.json` GETs, one per cell per renewal.

Over swarm seeds 0..10000, every changed line was traced against a build of
the same tree with the refresh, the age, the hold and the delivery stamp
switched off, which reproduced the old list exactly. 429 validated seeds
moved (204 now fail, 199 no longer do, 26 fail differently), all on known
panic kinds, and 4 unvalidated ones (3720 and 6298 now fail
**uncovered-alarm**, 5409 and 8801 no longer do). Each one's first
divergence is a background ownership read issued on a lease renewal (426,
10 of those on a renewal an ambiguous write's readback confirmed), a
fleet-proven alarm write whose read had aged past half the lease (5621), the
hold (6066), or a deadline armed after `OwnerLost` that moved 5 ms with the
delivery stamp (6632). Chaos seed 17 no longer fails; it first diverges at a
background read too, as do all four unvalidated ones. Witnesses moved:
paged restore 1238, 4184, 6956; re-arm over an uncovered alarm 15; wake
during handoff 417; log recovery given up 470, 593; alarm cancels an
eviction 26, 109; walk-down recut 32.

Dropping the report moved 70 more validated seeds (34 now fail, 32 no
longer do, 4 fail differently), all on known panic kinds, and one
unvalidated one (9019 now fails **uncovered-alarm**), traced against the
build with the report: each first diverges where that build sent the
report (30) or where an ownership read now answers `Unverified::Lost`
instead of a refusal (41). The suite's frequent-loss test ran without crashes, so its owners
never died; with the owner finding its own loss, no peer then held or
repaired a record. It now crashes nodes twice a minute and runs seeds 8 and
20, which take every lost-record probe.

The review's fixes moved 420 more validated seeds (196 now fail, 198 no
longer do, 26 fail differently) and 5 unvalidated ones (7524 and 8378 now
fail **uncovered-alarm**, 3720, 6298 and 9019 no longer do), all on known
kinds, traced against a build of the tree before them that reproduced the
old list exactly in both modes. 415 first diverge at a renewal that no
longer reads a cell whose read is young, 3 where a background read answers
`Superseded`, and 2 (6066, 9511) where a held cell is refused without a
read. Chaos seeds 8, 13 and 19 now fail on the known overwritten release
slot, each first diverging at a skipped background read. The first build
of the fixes checked `releasing` as well at the eviction's release, which
moved 47 seeds, 6157 and 6208 among them no longer failing on that bug; the
release now waits on `restoring` alone, and that bug keeps its entry. The list has 351 validated / 3
unvalidated swarm failures. Witnesses moved: paged restore 2348, 2389,
10117 (none of 3000..9000 reaches it); re-arm over an uncovered alarm 47;
wake during handoff 1826; alarm cancels an eviction 53, 67; walk-down
recut 15. `RetireUnproven` first fires **rearm-undiscoverable** at seed
61, so the planted-bug test tries 80 seeds.

In the system DST the bucket judge read an owner's own repair as a fault:
**repair-below-record** wanted every repair above the lost record, and an
epoch-1 record its owner writes looks like a first claim. A record equal to
the lost one, its node at its epoch, is now its repair. `UngappedRepair`
takes its gap only for a repair past the hold, so its witnesses moved to 268
and 302, 2 of the 5 of 1,000 seeds that reach it with the bug planted after
the review's fixes. With the **lost-record**
extra over seeds 0..200, both sweeps reached every lost-record probe,
event and effect but `OwnershipRefreshSuperseded`, which a takeover under
clock skew reaches (3 of swarm seeds 0..400 in the core DST). The bucket
posture found nothing. `HideLtx` is caught only when a peer claims before
the owner restores its own record; the first seed of a lost-record sweep
with it to do so is 9, so its test tries twelve. With the report, its
seed 74 found one **read-unowned**: n2's wall clock ran 2.9 s ahead and
n0's 4 s behind, so n2 read n0's lease as dead while n0's renewal had
landed in time on its own clock, took c4 at epoch 4, and n0 answered a read
from epoch 3 on its lease: the clock-skew stale read `docs/guarantees.md`
accepts. After the review's fixes, the fleet posture found **declared-loss**
in 3 seeds (3 before, on base), **declared-fork** in none (none), and
**lease-expiry-regress** in 11 (10), within the rates the 100k fleet sweep below reports; seed 1 has
the documented shape, every node crashed and wiped before recovery read
its log.

Over swarm seeds 0..100000, against `bef06c5`, 3,555 validated seeds fail
(3,464 before) and 23 unvalidated ones (23), every one on a known kind:

| Kind | Before | After |
| --- | --- | --- |
| handoffs exceed the release ceiling | 2,385 | 2,480 |
| indexed cell op has no owning slot | 520 | 527 |
| owner read left in Fenced / Inactive | 180 / 202 | 210 / 163 |
| handoff cell outside the pipeline | 155 | 153 |
| **uncovered-alarm** (unvalidated) | 15 (16) | 20 (20) |
| **liveness** (unvalidated) | 5 (5) | 2 (2) |
| **epoch-reused** (unvalidated) | 2 (2) | 1 (1) |

Each kind churns far more than it moves: 590 seeds fail the release
ceiling in both builds, 550 only before and 624 only after, and swarm 489,
one of those, reaches it through overlapping evictions in a drain, with no
restore and no `Superseded` answer. The one new **liveness** seed, 38870,
is the wedged walk-down below: after a pause, n0 sampled three resident
cells but two cells' memory in the step its eviction stop of c3 landed, and
stayed latched, refusing c3 while its lease kept peers off it.

The refresh halves the stale reads the core DST watches: **leased-stale-read**
fell from 276 to 124 seeds and **superseded-read** from 424 to 290.
**stranded-on-kept-record** rose from 878 to 971 (685 only before, 778
only after); swarm 85, 188 and 244, three of the new ones, each keep the
record after a restore that failed on a draining node, with no lost record,
restore or `Superseded` answer. **bundle-deleted-uncovered** fired once,
in 80685 in both modes: n1 crashed and wiped in a two-node fleet, the fleet
declared a loss of 6 writes, and bundle GC deleted the bundles holding
those 6, the shape of the untraced hits of the 1,000,000-seed sweep.

The system DST ran each build over seeds 0..8000 of the bucket posture and
of the fleet posture with epoch GC, and 0..2000 of each with the
**lost-record** extra (seeds with a finding, before / after):

| Configuration | Findings |
| --- | --- |
| bucket | **read-unowned** 1 / 2, **stale-read** 0 / 1, **lease-expiry-regress** 1 / 0 |
| fleet | **lease-expiry-regress** 456 / 483, **declared-loss** 52 / 42, **declared-fork** 12 / 10, **read-unowned** 0 / 1, **actor-panic** 0 / 1 |
| lost-record, bucket | none / none |
| lost-record, fleet | **lease-expiry-regress** 104 / 102, **declared-loss** 18 / 12, **declared-fork** 3 / 2 |

The nine lost-write seeds traced in the change's lost-record fleet run
each followed disks emptied by moonpool's `crash_and_wipe`, and in 1035,
the one whose lost writes were on the cell with the lost record, every
node was wiped within half a second of the write, 11 s before any node
found the record gone. Seven of the nine lose writes before the change
too; 1544 and 1745 drew no crash there, since the change uses the random
stream differently. The **actor-panic** (fleet 6120) is the known `confirming cell …
left the owner read in Fenced`. Bucket 2884 and fleet 6643, like 7404
before the change, are clock steps past the margin: 4.4 s to 8 s between
the two nodes' clocks.

Bucket 2317 is not. n1's renewal landed 2.2 s after its authority ended
(`LeaseRenewedInsideMargin`), and n1 then read `do:c5`'s record, still
its own at epoch 1. n2, whose clock ran 2.8 s ahead of n1's, inside the
3.3 s margin, had read n1's lease just before the renewal landed, found
it expired, and queued a takeover behind a capacity wait. Its
compare-and-swap at epoch 2 landed after n1's read, and n1 answered from
epoch 1 on that read 0.8 s later, missing two writes n2 had acknowledged.
A read taken after a renewal inside the margin does not exclude a takeover
a peer decided before the renewal and lands after the read. The rule is
the same before the change (`a_renewal_inside_the_margin_ends_an_ownership_read`
asserts it), with reuse bounded by 5 s instead of half a lease; it is
listed with the known core bugs below.

`LostRecordRoutedToOwner` and `LostRecordRepairedByOwner` are reached only
with the extra (about 1,050 and 800 of 2,000 seeds), and
`OwnershipRefreshSuperseded` only in the bucket posture (31 seeds, 11 with
the extra): no fleet seed tests the background read that finds another
owner.

#### Alarms due later hold cells resident (2026-12-25)

A `celld dev` node serving an application's end-to-end tests kept growing
until the kernel killed it: two passes of two test files took it from
188 MB to 1,365 MB, and 363 cells stayed resident although idle eviction
was 60 s. Many of its Durable Objects arm an alarm about 27 minutes ahead, inside the hour `CELLD_ALARM_RESIDENT_MS`
keeps a cell for, so `begin_eviction` refused each with `AlarmImminent`.
`evict_idle` chose such a cell, was refused, and returned; the next sample
chose the same cell, and no other idle cell was ever evicted. The core DST
could not see it: `alarm_resident_ms` was 1 s, and every alarm a handler set
came due within 3 s, before the quiet period **idle-not-evicted** judges.

Half the swarm seeds now draw production's residency window, 60 s or an
hour, and a share of alarms set half an hour ahead, past the end of the run
(`SimConfig::alarm_resident_ms` and `far_alarms`), from a stream of their
own, so the draw alone leaves a seed that does not take it as it was: of
seeds 0..60, the 32 that do not draw it kept their trace hash and 19 of the
28 that do changed. Before the fix, **idle-not-evicted** fired in 33 of
seeds 0..2000 against 3 without the draw. `begin_eviction` and
`shed_candidate_where` now share the refusals that depend on a cell's state
alone (`eviction_refusal`), so idle eviction never picks a cell it would be
refused, and the count went back to 2, both seeds that hit it before the
draw (270 and 837). **idle-not-evicted** passes over a cell that holds an
alarm, so it shows only that the cells behind a held one are evicted again.
On that application, the same two passes on 4 CPUs and 8 GB, 150 s idle
after each, ended at 978 MB with 79 resident cells against 1,557 MB with
372 on 0.7.7. A cell whose alarm re-arms 27 minutes ahead on every firing
still stays resident while the node has room, as the hour window intends.

The draw found two more core bugs, both as **liveness** failures. A node at
its residency cap whose residents all held alarms due within the hour
refused every capacity eviction for them, so a cell waiting for a slot was
refused until its deadline (swarm 41: c1 on n3, 202 refusals). A cell now
stays for its imminent alarm only while no cell waits for a slot
(`kept_for_alarm`), and the probe `CapacityShedAlarmImminent`, which counted
those refusals, is gone. A cell restored with an armed alarm reports it
uncovered, and nothing told the core that the wake entry
`ReconcileWakeEntry` wrote covered it, so such a cell, with no more
requests, could never be evicted. Wake maintenance now reports the alarm
whenever an entry covers it once the write ends, landed or failed, since
an earlier entry may cover it still; the simulator's `Report::IfCovered`
and `AlarmWork::ReconcileFailed` do the same. An unchanged covered report
during an eviction proof leaves the eviction running
(`AlarmConfirmedEviction`, taken by swarm 147 and 433 and in 13 of seeds
0..2000).

In seeds 0..10000, `known-failures.txt` changed for 7 seeds with
validation compiled out, each to or from the known **uncovered-alarm**:
3706, 7524 and 8378 draw the window and no longer fail; 6439 and 8148 draw
it and fail; 1298 and 3124 do not draw it and fail, first diverging at the
new coverage report (1298: n0 reports c3 covered at 4.761 s). Each new
failure is the known race of an eviction with a background alarm write:
the alarm's report arrives in the step that stops the runtime (3124: c7 on
n0 at 37.701 s). With validation on, 148 lines went and 140 came, on 272
seeds, every one a panic `KNOWN_CORE_PANICS` already names or one of the
same **uncovered-alarm** seeds; no seed failed a new way. Each was traced
against the build before the fix to the first step where the two part:
186 seeds draw the window, 85 that do not first part at a covered report
of wake maintenance, and 4445 parts where a node with a cell waiting for a
slot evicts a resident whose alarm is due in 170 ms, which it refused
before (c7 on n2 at 1.431 s). The report also moved three witness seeds of
the scripted suite off their paths, and each test now names a seed that
takes the path today: 548 for a wake during a handoff (was 1826), 90 for a
background write cancelling an eviction (was 67), and 2348 and 10117 alone
pass an epoch by its source (2389 no longer does, and no seed below 9000
replaces it).

A 100k swarm sweep in both modes, before and after the fix, failed in the
same kinds. It ran before the simulator reported coverage after a failed
write, which moves the trace of 126 of seeds 0..400; the 10k list above
is from the simulator as it stands. With validation off, 23 seeds failed before and 26 after:
**uncovered-alarm** in 20 and 24, **liveness** in 2 and 1, and
**epoch-reused** in 94425 in both. All three liveness seeds are a node
latched over its memory ceiling whose walk down stops short of its last
heap (**memory-not-relieved**). With validation on, 3,477 seeds panicked
before and 3,512 after, in the same five messages. **idle-not-evicted**
stayed level, since most seeds do not draw the window. **alarm-not-due**
rose from 2,553 to 3,585 hits in the same core race as before: a firing
keeps an older runtime observation (`AlarmState::Firing::observed`) and
re-arms it once its own result is durable, so the alarm fires early or
after it was cleared (10668: c0 on n1 at 39.449 s).

The system DST, 400 seeds before and after: the bucket posture found
nothing in either. The fleet posture with epoch GC found the same 36 seeds
line for line (48 **declared-loss**, 32 **lease-expiry-regress**, 2
**declared-fork**). With the alarms extra, 16 seeds had
**lease-tombstoned-live** in both, though not the same 16 (16 hits before,
24 after, 9 of them in seed 205), and the fleet takes
`AlarmConfirmedEviction`.

### Historical pinned-main failures

The following descriptions and sweep counts record the baseline and
earlier simulator development. The acceptance section above describes
which mechanisms remain in the candidate; the exact list is authoritative
for its current bounded failure contract.

The core at the pinned `main` revision fails some seeds.

- **Stale reads.** A clean read is released without a read of the owner
  record, so it is only as fresh as its node's belief that it still owns the
  cell. A peer whose wall clock runs ahead by a large part of a lease (in
  one seed a 1.3 s step against a 2 s lease) can judge a lease expired
  while its holder's late renewal is still in flight.
  The renewal then lands, the holder keeps its lease, and nothing tells it
  that the peer took its cells. It answers reads of them from the old epoch
  until a write fails its ownership read, 8 s later in one seed. A VM
  suspend, which `CLOCK_MONOTONIC` does not count, does the same. Writes
  stay safe. The test suite excuses a stale read only in a run with skewed,
  stepped or suspended clocks, and runs chaos with true clocks too.
- **Lost writes with faulty clocks in the fleet posture.** A peer whose wall
  clock has stepped ahead by most of a lease judges a live owner's lease
  expired, recovers its log and later claims the cell. With bucket proofs the
  owner's next write would fail its ownership read; a fleet proof needs
  none, so the owner goes on acknowledging writes the claim then restores
  without (swarm 38836, after a 0.9 s step against a 5 s lease). A VM
  suspend does the same (swarm 40737).
- **A stale read after a renewal inside the margin** (watched as
  **stale-read** and **read-unowned**; system DST bucket posture, seed
  2317). A renewal that lands inside the prior lease's margin makes the
  owner read the record again, and the gate then reuses that read. A peer
  whose clock runs ahead by less than the margin may already have read the
  old lease as expired and decided a takeover that lands after that read,
  so the owner answers from a superseded epoch. Reuse lasts at most half a
  lease (5 s by default, 45 s with a 90 s lease). A fix would make every
  output read the record for itself until the old lease's expiry plus a
  peer's activation deadline has passed.
- **Nine `State::validate` invariants:**
  - `indexed cell op N has no owning slot`.
  - `confirming cell … left the owner read in Fenced`.
  - The same in `Inactive`: a client gives up on the only request for a cell
    that a restarted node is still confirming it owns.
  - `handoffs N exceeds release ceiling N`: a drain begins while an
    eviction is already in flight.
  - `handoff cell … is outside the pipeline in Fenced`: a node loses its
    lease while it is handing a cell off, then gets a request for that cell.
  - `cell … has a live transport while not resident`: a failed proof or
    ownership read resets a cell that holds a regular or outbound WebSocket.
    One failed bucket read is enough, so the simulator opens few sockets
    under faults.
  - `cell … is firing an alarm while not resident`: an ownership read fails
    while the cell's alarm handler is running, or while its reply waits for
    the wake entry of the alarm it re-armed.
  - `occupied counter N disagrees with the walk N`: the startup scan finds
    two live epochs of one cell on disk. Production left the older until
    `prune_stale_live`; since denoland/celld#311 a process deletes it
    before the scan.
  - `activation waiter … is queued twice`: the same scan, for a cell that
    a request is also waiting on.
- **A memory walk-down that wedges.** A latched node holds the latch while
  shedding no more, so it refuses every new cell and never evicts an idle
  one, and nothing measures differently again (**memory-not-relieved**, and
  **liveness** or **alarm-not-fired** when the cells it refuses have nowhere
  else to go). One way in is left of the futility stop's, below: a cut
  sampled after an eviction's memory left but before its stop reached the
  core counts the cell and not its bytes, so the stop that lands next reads
  as zero yield (swarm 34741, after a pause). Most wedges left, 34 of 38 in
  100,000 seeds, never take the futility stop, and are not traced yet
  (swarm 2515).

Three shell bugs fail no check, and the simulator models each as production
behaves.

**An eviction snapshot abandons every clean reload.**
`prune_stale_live` deletes stale live databases, then requires the local
inventory to be exactly the resident set, but the inventory also lists
eviction snapshots (`db.evicted`), which it keeps. Once a node has evicted
a cell to a snapshot, its graceful exits write no clean-reload marker, and
its replacement restores from the bucket.

**Clock skew stops a degraded log from recruiting** (watched as
**reopen-stuck**). `NodeLogManager::maintain` in `crates/celld/node_log.rs`
counts a peer as recruitable only if `peer.expires_ms > now`, where `now` is
its own wall clock and `expires_ms` was stamped by the peer's. Once the two
clocks are stepped apart by more than the time a renewed lease has left,
which is less than the TTL, a node whose clock runs ahead, or whose peers'
clocks run behind, finds every peer expired and reports a fleet shortfall
on every tick. Its log stays degraded for as long as the skew lasts. Nothing
is lost and no check fails: the output gate rides the bundle loop, so writes
are acknowledged at the bucket's latency instead of the fleet's, and the
node's acknowledged writes have only the bucket as their witness. In 100,000
swarm seeds this held 117 logs degraded (148 with validation compiled out):
in each, `maintain` found no peer live by its own clock while a peer went
on renewing its lease. A fix would
judge a peer's liveness without comparing two machines' wall clocks, for
example by a successful probe, or by how long ago this node saw the peer's
lease change on its own monotonic clock.

**Self-suspicion parks recruitment while every member is down** (watched as
**reopen-stuck**). When every member of a leader's ensemble stalls past the
backstop at once, `evict_gray_followers` in `crates/celld/node_log.rs` takes
it for the leader's own partition: it degrades and sets `suspect_self`, and
`maintain` recruits no one until a member answers a probe. Members that are
paused or down answer nothing until they come back, so the log stays
degraded while live peers could follow it: 29 s in swarm 4564, where its
members paused and then crashed. As with the skew above, writes go on at the
bucket's latency and nothing is lost. In 100,000 swarm seeds this held 7
logs degraded (8 with validation compiled out). A fix would let an answer
from any peer, such as a lease read that shows peers renewing, lift the
suspicion.

In 100,000 swarm seeds, 11,798 failed in a debug build: 10,233 on the
invariants (3,170 of them on live transports, 2,626 on alarms firing while
not resident), 1,000 on liveness or `alarm-not-fired`, 374 on stale reads,
189 on lost writes and 2 on late acknowledgements in the fleet posture. Of
the liveness and alarm failures, 781 are seeds where a node's memory
walk-down wedged (the node stayed latched, **memory-not-relieved**), 187 a
degraded log waiting on a tail, and 32 the capacity livelock; 1,236 seeds
kept a node latched on memory pressure in all. Of the lost writes, 187
followed a failed activation (179 a failed fold, 8 a failed bucket read),
1 a drain that released a swapped cell and 1 the slow clean reload; every
late acknowledgement followed a clock step or a superseded resume. With
validation compiled out, 2,008 failed: 1,188 on liveness or
`alarm-not-fired` (942 wedged, 206 waiting on a tail, 40 the capacity
livelock), 452 on stale reads, 132 on `evicted-pinned` (the core goes on
to evict a cell whose live transport the invariant would have caught), 233
on lost writes in the fleet posture (231 after a failed activation, 1
after a drain released a swapped cell, 1 after the slow clean reload), and
3 on late acknowledgements. Between them, the seeds entered every phase.

Lost writes in the fleet posture rise and fall with how long logs stay
degraded, since a failed activation needs a tail that only followers and
bundles hold. Gray followers degrade logs more often. Compaction makes
them rarer: it moves bundle rows into the per-cell layout while the cell
is still open, so the peer that adopts a cell handed away restores them
from the bucket (lost writes fell from 321 to 189 when it was modelled).

The numbers above predate paged restores. Modelling them changed only the
seeds that page, and the totals moved within the noise: 11,737 failing
seeds in a debug build and 2,049 with validation compiled out, 186 and 229
on lost writes, 131 and 167 holding a log degraded. The only new failure
is one seed (swarm 3664) that stops on the known `queued twice` invariant.
Across both modes, every seed that newly lost writes followed a failed
fold (86), a failed bucket read (7) or a superseded replacement (swarm
19158), and no restore found its chain broken (**unrestorable** and
**torn-restore** never fired).

Modelling the clean stop's retry loop moved timing in every seed that
evicts. In 100,000 swarm seeds, 11,502 failed in a debug build and 1,978
with validation compiled out; no failure kind is new, and late
acknowledgements no longer occur. Lost writes went from 186 to 207, and
from 229 to 254; every seed that newly lost writes followed a failed fold
(180), a failed bucket read (11) or a clock step in the fleet posture
(swarm 87144). A request takes an eviction back in about half the seeds; a
final upload outlasts its 10 s attempt only rarely, under a long partition.

Memory surges changed only the seeds that surge with memory modelled, and
nothing new failed: 11,516 and 1,977 failing seeds, 203 and 253 on lost
writes, every new one after a failed fold. A surge makes a node shed in
about a quarter of the seeds that surge.

The drain token changed every seed that drains, and with a balancer every
seed, since a fresh process now balances only once its readiness opens. No
failure kind is new: 11,175 failing seeds in a debug build, one of them on
the known `queued twice` invariant, and 2,027 with validation compiled out.
Lost writes went from 203 to 202 and from 253 to 243, and liveness from 905
to 954 and from 1,041 to 1,095. Every seed that newly failed either traces
to a known class: a failed fold, a failed bucket read or a clock fault for
lost writes, and a wedged walk-down, a late fold or the capacity livelock
for liveness. Of the drains, nine in ten claim the token, and a few in a
hundred wait out their bound behind a crashed holder's claim and hand off
unserialized. **donors-overlap** and **ready-stuck** never fired.

A clean stop's attempt now fails as soon as its upload fails, and its 10 s
budget starts before the capture, as in production's `evict`. That moved
timing in every seed that evicts. No failure kind is new: 11,192 failing
seeds in a debug build and 2,046 with validation compiled out. Lost writes
went from 202 to 208 and from 243 to 247, and liveness from 954 to 970 and
from 1,095 to 1,109. Every seed that newly lost writes followed a failed
fold (8) or a failed bucket read (2). Every seed that newly failed on
liveness had a wedged walk-down (61) or a late fold (1).

Paging then got a random stream of its own, so that a paged restore no
longer shifts every later network delay. That moved timing in every seed
that pages, about half, and reshuffled which of them fail: 11,178
failing seeds in a debug build and 2,036 with validation compiled out.
Lost writes went from 208 to 213 and from 247 to 252; every seed that
newly lost writes followed a failed fold (56) or a failed bucket read (2),
and every one that newly failed on liveness or `alarm-not-fired` a wedged
walk-down (299), a late fold (26) or the capacity livelock (11). One seed
(swarm 98934) acknowledged a write late: a replacement resumed a cell in
place after a peer had taken it over, the slow clean reload (since fixed,
below).

Recovery then got its claim and ran step by step, and a boot started
waiting out its predecessor's lease, as production's does. In 10,000 swarm
seeds, 17,097 recoveries ran: 1,113 waited behind another node's claim,
and 11 took a stale claim over. In 100,000 swarm seeds no failure kind is
new: 11,125 failing seeds in a debug build and 2,042 with validation
compiled out. Late acknowledgements went from 1 to 8 and from 1 to 9,
every one the slow clean reload: a replacement waits for its predecessor's
lease to expire when that predecessor left its log open, and peers take
its cells over meanwhile. Lost writes went from 213 to 219 and from 252 to
266; every seed that newly lost writes followed a failed fold (77), a
failed bucket read (1), a clock fault (1), the slow clean reload (1) or a
drain that released a swapped cell (1). Every new liveness or
`alarm-not-fired` seed had a wedged walk-down (275), a late fold (32) or
the capacity livelock (3).

A degraded log used to wait forever on a tail (**liveness**,
**alarm-not-fired**). A leader whose follower missed a frame degrades, and
reopens its log only once the bucket holds every row it shipped
(`all_fragment_rows_tiered`), of stopped cells too. A cell reset while
degraded leaves a tail that only a fold uploads, and the fold needed a
complete follower, which the one that missed the frame never becomes. So
the fold failed, the log never reopened, and the cell never activated on
that node again (swarm 1809, 2864, 5099); nor did it move, because a cell
whose last restore failed keeps its owner record (swarm 2617). Only the
leader appends to its own log, so once every member has answered and the
leader no longer ships at the log epoch (degraded with no round out, or
replaced), no answer can change. The fold now decides with
`log_tier::fold_verdict`, which both the shell's `fold_cell` and this
simulator's `fold_tail` call: it still fails while a member does not
answer or the leader ships at that epoch, and otherwise declares the loss
of the cell's tail, as recovery does for a dead session, and folds.
Recovery decides by the same rule, with a dead leader that ships nothing,
in the shell and here. In
100,000 swarm seeds per mode, failures went from 3,914 to 3,328 in a debug
build and from 627 to 23 with validation compiled out. Every seed that
stopped failing (596 and 604) had a fold refuse before the change and
declare a loss after it. With validation compiled out, those 604 seeds
forgave 735 acknowledged writes in 34 seeds, where before the leader's
eventual recovery forgave 5,283 in 490. In a debug build 26 seeds changed
between known `State::validate` panics, 18 of them seeds that passed
before. Each declared a loss that forgave no write and then took another
path to a known invariant. No seed hit **unjustified-loss**, so no
declaration forgave a write a follower disk still held. The four liveness
seeds left (10680, 25299, 79137, 84607) fail as before and never refuse a
fold.

The rule still waited forever when the cell was the session's only writer.
In the system DST's fold-loss scenario, n0 is cut off from the bucket, its
gate's ownership read fails, and it resets its only cell with a tail that
only n1 holds; then n1's machine is wiped. The shipper never degraded: n1
had failed no append, and nothing shipped, because the only writer was
the cell whose fold kept refusing on a shipper still active at that log
epoch. Retransmission resends only unanswered frames, so with no round
out, a member that lacks acknowledged rows never receives them. The
shell's `fold_cell` now degrades an active shipper in that case, as a
missed frame does, and declares the loss. `log_tier::fold_verdict` owns
that rule, and the shell's `fold_cell` and the core simulator's
`fold_tail` both carry out its answer: with an epoch that may have fleet
acks, no round out, every member decided and none a complete witness, it
declares the loss and degrades an active shipper. An epoch without fleet
acks folds and degrades nothing: a fresh log epoch before its first append
has no member holding it, and its shipper is healthy. The fold used to
degrade such a shipper too, which moved swarm 1913 off a known `handoffs 3
exceeds release ceiling 2` panic, because the degraded log rerouted the run
after t=29532; without that degrade it fails as listed again. The system
DST's trace hashes did not move on 200 seeds in each of its four
configurations.

A failed activation used to hand its cell away. A cell epoch that ended
without its final upload leaves acknowledged writes that only its node's
followers and bundles hold, and only that node's tail names. When the cell
next activates there, `fold_cell` finds no complete follower and fails the
restore, as it must. The cell parked dormant, and the balancer or a drain
then released its owner record. The peer that claimed it next restored
from the bucket alone, and the acknowledged writes were gone (swarm 9197:
n1 failed to fold c1 at epochs 4 to 12, released it, and n0 opened epoch
13 without its write). Nothing in production repaired them later: only
recovery and the reactivation fold upload a tail. Now a dormant cell
whose last restore failed keeps its record (`Cell::restore_failed`, probe
`DormantKeptUnfolded`) until a restore here succeeds. A later request
retries the fold here, and a peer reaches the cell only by taking it over,
which recovers this node's log first, or declares a loss a follower that
stayed down justifies. In 100,000 swarm seeds lost writes went from 217 to
2 in a debug build and from 262 to 3 with validation compiled out: the
slow clean reload (swarm 28200), a drain that released a swapped cell
(81438) and a clock fault (91139). Lost alarm handler commits went from 65
to 9 and from 79 to 9. Liveness and `alarm-not-fired` rose by 70 seeds and
by 76: 48 and 49 are a fold that never succeeds, the degraded log above,
nearly all of them seeds that lost writes before, and 22 and 27 a wedged
walk-down. Two seeds that lost writes before (swarm 515, 6074) now stop on
the known release-ceiling invariant instead, in a debug build only. No
failure kind is new.

A drain used to release a cell it had stopped for a generation swap. A
swap stop is the first half of moving a cell to a new isolate: it runs no
durability barrier and leaves the database open, because the same epoch
starts again at once. When the node began draining between the two
halves, `runtime_stopped` parked the cell dormant, and the drain released
its owner record with no proof, as it does for a dormant cell an eviction
already proved. The writes that only the log and bundles held were gone
when a peer claimed the cell (swarm 81438: a deploy stopped c0 and c3 on
n0 for a swap, the drain began in between, c3 restarted, was proved and
evicted, and c0 was released, so n1 opened epoch 4 without write 543).
Now the swap's second half runs on a draining node too: the cell restarts
at the same epoch, and the drain proves and evicts it like any other
resident (probe `SwapStopWhileDraining`). In 100,000 swarm seeds lost
writes went from 2 to 1 in a debug build and from 3 to 1 with validation
compiled out, leaving the slow clean reload (swarm 28200). Swarm 91139,
blamed on a clock fault above, was this bug: its swap stop on n1 also
ended after the drain began. Nothing else changed in either mode. With
drains and deploys raised in every seed of a scratch build, lost writes
in 10,000 seeds went from 7 to 1, the 1 a superseded resume.

A restore could link the wrong epoch below a paged one (**torn-restore**).
A paged epoch continues the chain it restored from the cut, and a restore
used to link below it the newest epoch whose objects end exactly at that
cut. A fenced owner's last upload can end there too, in an epoch that was
empty when the paged epoch restored: the same length, other writes. In
swarm 240955, n2 restored c6 at epoch 2 and was suspended for 9.8 s; n0
took it over at epoch 3, paging in epoch 1's 22 writes; n2 woke and
uploaded epoch 2, also 22 writes long but ending in its own write 247
instead of 199; n1's restore at epoch 4 linked epoch 2 below epoch 3 and
opened a database no owner ever held. Epoch GC trusted the same chain, so
it deleted epoch 1, the real source (swarm 2889492). Production builds the
chain this way (`EpochChain::build`), and LTX files carry no checksum
across the link that would catch it. Now a paged epoch's marker names the
epoch it continued, in its header's otherwise unused `node_id`, and the
walk (`celld_logic::epoch_chain::Walk`, which production and the
simulator share) links only that epoch below it. A marker written before
names none and keeps the old rule. The bug was rare in a sweep, 3 seeds in
3,000,000 (240955, 1744217, 2889492), because it needs a bucket restore,
paging, and a pause or suspend at once; the suite runs those three seeds.

A swap's failed restart parked its cell dormant with no proof. The swap
stop proves nothing and leaves the database open, so when the new
generation's runtime failed to start, the epoch's last writes lived only in
its log and bundles, and its database stayed open with nothing to close
it. A drain or the balancer then released the record, or the cell's next
activation here claimed a new epoch and restored past them. The simulator
could not reach it, since its runtimes started whenever their database was
open; now a swap's restart fails in half of the swarm seeds (probe
`SwapRestartFailed`). With that fault and no fix, 100,000 swarm seeds lost
writes in 1,432 seeds in a debug build and 1,603 with validation compiled
out, and two invariants broke that never had: a process restarted on the
node found the swapped epoch's database still live beside the cell's
newer one, so its residency counted twice (`occupied counter … disagrees
with the walk`, `activation waiter … queued twice`). Now a failed swap
restart stops the cell with a cleanup stop, which proves and closes the
database as a failed publish does, before it parks dormant. With the fix
and the fault, lost writes are back to 1 in both modes, the slow clean
reload, and no failure kind is new. The fault changed the run of every seed
where it fired and no other: of the 2,200 reference runs, the 57 whose
hash changed all failed a swap restart, and so did every seed whose line
in `known-failures.txt` changed (47 in a debug build, 11 with validation
compiled out), each to another known failure.

A clean reload resumed its databases on its node lease alone. The
replacement opened each database at its predecessor's epoch with no read of
the owner record, taking its node lease CAS, guarded on the predecessor's
ETag, as proof that no peer had taken the cell. A takeover CASes the cell's
record, not the node's lease, and judges the lease by its own clock, so a
replacement whose lease write landed late, or with little of the lease left
and a peer's clock ahead, served a cell that peer had already taken: stale
reads, and in the fleet posture writes acknowledged at the superseded epoch
and lost (swarm 502: 137 ms of a 5 s lease left, a peer 420 ms ahead). Now
a resumed cell reads its record and claims the next epoch from it, as a
wake does; only a claim from this node at the database's epoch reuses the
database, which becomes that epoch's eviction snapshot (the probe
`ResumeSuperseded` marks the cells a peer took, 41 seeds in 10,000). The CAS
orders the resume and any takeover, whatever the clocks say, and every
activation now advances the epoch. In 100,000 swarm seeds, lost writes went
from 1 to 0 and late acknowledgements from 5 to 0 in both modes, lost proven
alarm commits from 9 to 0, and resumes of a superseded epoch from 50 to 3
(53 to 4 with validation compiled out). Each of those left paused or
suspended between its claim and its restore while a peer took the cell
over, as any activation can, and none breaks a safety check. No failure
kind is new, and stale reads (366 to 335, 428 to 395) and liveness failures
(961 to 927, 1,100 to 1,065) went down. Every seed that newly fails ran a
clean reload, and fails a known way: a stale read with a clock fault or a
suspend (17), a wedged walk-down (102), a fold that finds no complete
follower (13), the capacity livelock (10), or `evicted-pinned` with
validation compiled out (2). So did every seed whose line in
`known-failures.txt` changed; swarm 502 and 2457 no longer fail. A
replacement no longer counts as its predecessor's writer, so **two-writers**
now holds a clean reload to one writer per epoch too.

A drain released a cell whose claim here never restored. A node's claim
can land and park its cell dormant at the claimed epoch with no restore,
when its demand goes away while the CAS is out. The restore is what folds
the tail the node's earlier epoch left in its log, so that tail was still
unfolded, and a drain or the balancer then released the record: the peer
that adopted it restored from the bucket alone (swarm 138032: n4 reset c3
at epoch 1, then its claim of epoch 2 hung and came back ambiguous 15 s
later, after it had applied; the drain released epoch 2 and n0 opened epoch
3 without a write n4 had acknowledged with a fleet proof). Now such a cell
keeps its record as one whose restore failed does (`Cell::keeps_record`,
probe `DormantKeptUnrestored`) until a restore here succeeds. The branch is
rare: 1 seed in 100,000 swarm seeds takes it besides 138032, and in both
modes every failing line of those 100,000 is the same as the parent's.
`crates/logic/tests/drain.rs` drives the core through that sequence
directly, so the branch is covered however the swarm's schedules move.

A failed alarm handler's re-arm hid a newer alarm from eviction. A handler
that fails, or outlives its operation deadline, re-arms the alarm it fired
with that alarm's wake coverage, and drops the observation staged while it
ran. When that observation was a newer alarm no wake entry covered yet, the
cell looked covered, so eviction let it go with an alarm in its database
that nothing in the bucket named (**uncovered-alarm**, swarm 7053222: a
request armed c3 for 22560 while its handler ran 15 s through a partition;
the deadline re-armed the fired alarm as covered, and the balancer evicted
c3). Now the re-arm is covered only if the staged state was too (probe
`AlarmRearmedOverUncovered`), so the cell stays until the retry or a later
observation settles the alarm and its entry. The suite runs swarm 7053222.

A runtime start that failed outside a swap parked its cell dormant with the
database its restore had opened still open, and nothing ever closed it:
the next activation here opened the next epoch beside it. The leaked
replica held its memory for good, so a node that leaked enough shed
forever and served nothing (swarm 30), and a restarted process listed both
epochs as live (`activation waiter … queued twice`, swarm 84). Data was
safe: the restore had already uploaded the fold, and the epoch never
served. The simulator failed only swap restarts until this fault
(`cold_start_failures`); with it and no fix, 100,000 swarm seeds failed
liveness in 2,269 seeds instead of 1,065 with validation compiled out
(memory-not-relieved watches 1,426 to 3,415), and `queued twice` broke in
335 with it on. Now every failed start takes the cleanup stop a failed swap
restart already took, which proves and closes the database before the cell
parks dormant (probe `StartFailed`). With the fix, liveness is at 1,095 and
949 against 1,065 and 927, `queued twice` at 0, and no kind is new; every
seed that newly fails diverges from the parent at a failed start and fails
a known kind (traced samples: a wedged walk-down, a fold that never succeeds, a lease lost
mid-handoff). The suite runs swarms 30 and 84.

The memory walk-down's futility stop held its latch on a cut that a cell
still on its way in had made meaningless. A cell counts as occupied from its
claim, but its database and heap open only as it starts. When the cut
evicted one cell and an activating cell's memory then landed, the next
sample read flat, the stop took that for zero yield per eviction, and the
node held the latch with no cut left to measure, refusing every cell for
good (swarm 19: one more eviction would have reached the resume line, and
c5 was never served). Now a cut remembers how many cells were on their way
in, and a stop whose cut has seen one land since takes a fresh cut instead
(probe `ShedRecutAfterActivationLanded`). Admission is closed while
latched, so it re-cuts only as often as those cells land, and a stop on a
fully weighed cut holds as before. In 100,000 swarm seeds, liveness went
from 1,095 to 218 with validation compiled out and from 949 to 198 with it
on, **alarm-not-fired** from 177 to 105 and 140 to 84, and
**memory-not-relieved** watches from 1,452 to 38 and 1,246 to 36. Every one
of the 30 seeds that newly fail takes the re-cut and fails a known kind. The
suite runs swarm 19.

A clean reload could keep a database no owner had served. A preserve retires
the cell's restore in the core and parks it dormant, but the restore still
runs in the shell. `prepare_clean_reload` keeps only the core's resident
cells and prunes every other live file, so a restore that wrote its file
after the prune had listed the directories left it live behind the marker,
and the replacement reused it as an eviction snapshot, a sparse one if the
restore was paged. The simulator kept every open database instead, so it
reused each such file (229 of 100,000 swarm seeds hit
**dormant-replica-open** that way). Now the prepare closes the activation gate first
(`close_activations_for_reload`): it waits for the activations in flight
and refuses later ones, so the prune comes after every restore's last
write. The simulator keeps only the core's resident inventory, read once
as the preserve drains, and waits for its running restores as the gate
does. The epoch never served, so no seed lost data either way. Of the
2,200 reference runs, the 28 whose hash changed all had a restore in
flight when a node began a preserve; in 100,000 swarm seeds no kind is
new, and every changed FAIL line follows a preserve (with validation on,
58 of 67 with a restore in flight, the rest a preserve that no longer
waits for a cleanup stop's upload of a cell the core does not list).

Alarm wakes could overtake a balancing handoff. Requests already waited
behind its reservation, but an owned or fleet wake hint, or the cell's own
alarm timer, could start another activation while the owner-record release
was in flight. The release reply then started yet another owner read over
the cell's current restore or stop. Its real completion no longer matched
the phase and was dropped, leaving an old epoch's database open beside later
epochs (**dormant-replica-open**). In swarm 477773 a late release replaced
c5's restore; in 4839226 it replaced c1's eviction stop before the shell
reported its cancellation. Neither lost data in the nightly sweep.

Now every alarm wake waits behind the same handoff reservation as a
request (probe `WakeDuringHandoff`). A late release never restarts a
lifecycle already in progress (probe `OwnerReleaseWhileBusy`, since
removed), and a failed
release or adoption preserves alarm-only demand even when no client is
waiting. The probe-only commit preserved all 2,200 reference runs in each
mode. Both regression seeds now complete without violations or a dormant
open database; the suite checks both and that they still wake during a
handoff. A temporary public-event harness also checked owned hints, fleet
hints and alarm timers across applied, rejected and failed releases, with
and without a waiting client, and successful or failed successor adoption.

In 100,000 swarm seeds per mode, the probe-only build changed no failure or
watched result. The fix reduced validated failing seeds from 10,159 to
10,104: all 62 changed runs first diverge at a handoff wake (60 hints and
two alarm timers); 55 now pass, three reach the known fenced-handoff bug,
three the release-ceiling bug and one the deferred fold deadlock (84201).
With validation compiled out, all 859 failing-seed records are unchanged,
while `OwnerReleaseWhileBusy` falls from 15 seeds to none. No failure kind
is new, and neither mode reports a **lost-write**, **late-ack** or
**torn-restore** violation. Only three of the 2,200 reference runs change in either mode,
each at a handoff wake. In the known list, six seeds now pass and 2153
reaches the existing fenced-handoff invariant instead; all seven were
traced before their lines changed.

Capacity placement could traverse the same full peers forever instead of
making room locally (swarm 1227). A capacity refusal disproves an advisory
load sample, but every newer sample cleared that refusal, even when the
peer's occupancy had not changed. If the bucket round trips outlasted the
sample interval, the next lookup named the peer again before exhausting the
fleet. The local demand-shedding fallback already existed; the traversal
never reached it. Two nodes with one slot each, three cells, fixed 300 ms
one-way bucket latency and no faults or alarms reproduce the failure.

Each cell now remembers the peers that refused its current placement until
it finds an owner, fails, or exhausts the traversal and waits locally. Fresh
samples still clear the shared sample-level refusal, so other cells can try
the peer again. A later placement after the local wait expires can do the
same. Nothing changes the residency cap, eviction guards, or claim proofs.
The suite runs the two-node reproduction; it failed before the fix and
passes in both modes. A temporary public-event harness also checked fresh
samples for another cell, mismatched route invalidations, an active resident
that must not be shed, a timed-out local wait, and a failed capacity lookup.
The probe-only commit preserved all 2,200 reference trace hashes per mode.

In 100,000 swarm seeds per mode, failing seeds change from 10,104 to 10,105
with validation and from 859 to 805 without it. The changed routing schedules
reach only existing failure kinds. Seed 1227 now passes without validation;
with validation it reaches the known alarm-reset invariant instead. All 139
changed known-list entries were traced in both builds before updating them;
each first diverges at a capacity-peer lookup. Both 10,000-seed known-failure
sweeps then have zero mismatches.

The known failures are listed seed by seed in
[`crates/sim/known-failures.txt`](../crates/sim/known-failures.txt): every
failing seed of the suite's configurations and of swarm seeds 0..10000, in
both modes, with every property kind it breaks and the invariant it stops on.
A run is known only if it fails exactly as listed, so a new bug that fails
like a known one in another seed, or adds to a known seed's failure, still
fails the suite and the sweep.

```
cargo test -p celld-sim                                    # the suite
cargo run -p celld-sim -- --seeds 0..1000 --swarm          # a sweep
cargo run -p celld-sim -- --seed 1562 --swarm --trace      # replay one seed
cargo run -p celld-sim -- --seeds 0..20 --crashes 6 --mutation IgnoreCasGuard
cargo run -p celld-sim -- --seeds 0..1000 --swarm --coverage  # every transition
cargo run -p celld-sim -- --seeds 0..10000 --swarm --known crates/sim/known-failures.txt
cargo run -p celld-sim -- --seeds 0..10000 --swarm --record   # the list's lines
```

A sweep prints one line for each failing seed. A large sweep runs faster with
`--profile sweep` (`Cargo.toml`), which keeps debug assertions on. The
[Simulation workflow](../.github/workflows/sim.yml) runs the suite in the
debug profile on every change to `crates/logic` or `crates/sim`, and judges
swarm seeds 0..10000 against the known failures in both modes
(`crates/sim/sweep.sh`).

### The system simulator: the shell itself

[`crates/celld/sim`](../crates/celld/sim) runs the real shell on
[moonpool](https://github.com/meln1k/moonpool/tree/celld-storage), a
deterministic simulator for Rust services, pinned to the fork's
`celld-storage` branch; [`sim.rs`](../crates/celld/sim.rs) maps it. It
builds only with `--cfg celld_internal_tests`. Each node is a moonpool
process. `crate::asyncrt` has no simulated twin: it reaches the runtime of
the process being polled, a `ProviderExec` over that process's moonpool
providers, so the shipped code spawns, sleeps, reads the clock and draws
randomness through moonpool, as production does through Tokio's. A node
boots as `main` does and runs production's `Actor::run`, the real
`BucketOwnership`, `LtxRepl`, `NodeLogManager` and `FollowerStore`, and
SQLite. Its disk is moonpool's simulated storage: SQLite's VFS and ltx's
`FileSystem` stay synchronous, and the storage bridge (`disk_bridge`) runs
each storage job as a coroutine on the simulation thread and carries its
file calls out as moonpool storage operations. Peer and client requests
travel over moonpool's TCP in a small frame (`sim/moonpool/wire.rs`): the
log and handoff requests are signed by the node's `PeerAuth`, and the peer
serves them with the shipped `peer_routes`, as `main`'s router does. The
nodes share one simulated bucket (`SimStore`, `sim/io/store.rs`) at
celld's object-store boundary, and a node's wall clock is world time plus
an offset a fault steps. A scripted cell host stands in for V8. The checks
read the core through the facts the actor emits on `celld::core_audit`
(off in production by default), which each simulated process hands them
directly through its observer (`Watch` in `sim/fleet/node.rs`).

A fleet run (`sim/fleet/sweep.rs`) is three nodes, six cells and eight
clients for 40 s under faults, then 60 s healed. Moonpool's attrition
crashes, wipes and restarts processes, so the `hint!` sites in shipped
code (an upload in the bucket and not yet credited, a restored database
not yet installed, a follower batch synced and not answered, a node-log
epoch published and not installed) take crashes at their worst moments.
Its CPU model charges every poll to the node's one core, and its gray
failures slow a machine for a long window. The fleet's own injector
(`sim/fleet/faults.rs`) adds what moonpool has no surface for: a pause, a
partition from the bucket and a wall-clock step. The bucket fails, loses
and delays requests at named buggify sites. A node that exits, on a fence
or a dead actor, crashes itself with `KillKeepCache`, which keeps its
machine as a supervisor restart does. Nodes run in the bucket or the
fleet posture, with or without epoch GC. The run draws from moonpool's
one random stream; only the choice of extras and the drain grace are drawn
before it, from streams seeded by the seed. SQLite's own generator, which
writes WAL salts, is the process's and would seed itself from the OS; each
booting node reseeds it from the run's stream. Every node of the run, and
any test running beside it in the process, shares that one generator, so
celld lets nothing it draws decide anything: it calls no SQL `random()`,
and a salt only has to differ from the last. A seed and a binary give one
trace, and the sweep prints its
hash per seed. `CELLD_SIM_CHECK_DETERMINISM=1` runs every seed twice in
one process and reports the first draw where the runs part (moonpool's
determinism canary).

Three seeds in 30,000 (18267, 22207 and 28833) gave a different trace
hash in two K3s runs of the same binary: a node's process generation,
which names its lease and its log, came from the OS's entropy. It now
comes from `asyncrt::rng()`, the node's random stream, and in a simulated
build a draw outside a node panics instead of falling back to the OS.
`peer_auth` and `peer_probe` still draw keys from `OsRng`, which only
`main` reaches.

Moonpool's network and storage fault families run only with the
**network** and **storage** extras below. Without them the peer network
loses nothing, and the disk loses only what a crash or wipe takes.

The findings and counts below that name a commit before the move to
moonpool, and every seed they name, are from the earlier harness: its own
executor, disk and in-process peers on per-label random streams. Its seeds
do not replay on moonpool; its last commit is `ae85d8f`.

The checks on what clients saw: **lost-write**, **fork**, **one-writer** and
**liveness**, as the core simulator defines them. The checks on the bucket's
own history (`props.rs`), from every change the store applied and the bytes
it left:

- **epoch-reuse** (enforced): within one epoch the owner record changes only
  by its owner releasing it.
- **ack-unowned** (enforced): a write is acknowledged only while the record
  names the node at the epoch that ran the handler.
- Watched: **epoch-regress**, **owner-record-deleted**,
  **claim-for-another**, **ltx-without-claim** (LTX under an epoch only from
  the node the record named there, or from a node recovering that node's
  log), **runtime-without-claim**, **runtime-restarted** (a process starts
  an epoch once, unless the core restarts it in place: a generation swap's
  second half, or an eviction stop cancelled or past its deadline),
  **read-unowned**,
  **lease-foreign-writer** (a peer changes only the folded log of a lease),
  **lease-expiry-regress**, **lease-tombstoned-live** (dead-node GC fenced
  a lease before it ran out), **gc-kept-epoch**, **log-degraded-at-end**,
  **actor-panic** (the actor panicked; the node exits and the supervisor
  restarts it, as `main` does when the actor's thread is gone) and
  **wake-entry-unclassified** (a node put a wake entry that
  `wake::parse_entry_key` rejects, so no collector pass deletes it).
- Watched, over the run's records of time (`sim/fleet/timeline.rs`: each
  pause, partition, step and stop with its start and heal, each process's
  boot and end, moonpool's kills) and of faulted bucket requests
  (`SimStore::failed`), all kept out of the trace:
  **lease-deleted-live** and **lease-log-erased** (a delete of a lease
  removed anything but the tombstone its deleter wrote last; planted bug
  `GcSkipsTombstone`), **renewal-late** (an owner renewal landed past the
  previous version's last third by the node's own clock, with no pause,
  partition, stop, forward step of its clock or faulted lease request to
  excuse it),
  **lease-expiry-regress** (now net of the writer's backward steps since the
  version two back landed, and only over owner renewals: a claimant's stamp
  and a tombstone are skipped), **cas-misreported** (the core was told a
  lease write applied that never landed, or was rejected while it landed;
  planted bug `LostLeaseAsRejected`), **recovery-after-takeover** and
  **recovery-upload-after-takeover** (a recoverer sealed, declared a loss or
  uploaded after the lease named another claimant; planted bug
  `StaleRecoveryClaim`, pinned on fleet seed 189), **wake-delete-unretired**
  (planted bug `InclusiveWakeRetire`), **ltx-fork**, **ltx-l1-mismatch**,
  **ltx-delete-gap** and **ltx-hole** (LTX objects linked by decoded pages and
  txid ranges, since celld's carry no checksums; planted bug
  `CompactionDropsLast`), **op-unbounded** (a client op timed out, overran
  35 s or never ended with no fault to explain it; moonpool's gray failures
  and CPU model are always on and untimed, so only ops that start once the
  chaos window closed are judged; planted bug `StuckProof`), **drain-token-left** (planted bug `KeepDrainToken`),
  **drain-left-unserved** (a record a drained node left kept its cell
  unserved 20 s past the exit and the heal of the faults on the node and its
  log's recoverers) and **grace-work-cut** (planted bug
  `GraceFromHandOff`). The coverage report counts each fault kind (`fault`;
  `THIN fault` names a kind the configuration enables that fired in fewer
  than half its seeds) and each situation these checks judge
  (`situation`).
- Watched, over what the shell decided outside its core and what each
  process's listener answered its peers (`sim/fleet/judge/shell.rs`). The
  shell tells the run through its process's observer
  (`asyncrt::ShellNote`, `cfg(celld_internal_tests)`), which draws nothing:
  each maintenance pass and phase and the watchdog's warning, each
  `OwnLog::write` outcome, each failed attempt and the end of the boot's
  recovery ladder, each follower store's first read of a leader's fragment
  from its disk, each fleet credit with its ensemble, and each
  `storage::is_io_failure` decision. The harness's listener keeps each peer
  answer (`core_view::HeardPeer`), with the end an append confirmed.
  **follower-ack-lost** (a follower process's first reload of a leader's
  fragment holds less than the previous process of its machine confirmed,
  with no wipe since, unless `log_tier::fragment_closed` holds for the
  confirmed epoch on the leader's last lease record before the reload:
  fragment GC and `adopt` remove a closed fragment, and a crash can cut
  that removal before its state lands), **fleet-ack-unbacked**, **fleet-ack-no-follower**
  and **fleet-ack-leader-member** (a credit beyond what a member's
  listener confirmed before it, at the credited epoch; planted bug
  `CreditAnyMember`), **maintenance-phase-stuck** (the 60 s watchdog
  warned, with no pause or partition of the node or **stall** extra's held
  request of its own in the minute before to excuse it) and
  **maintenance-ticker-stalled** (no pass for 65 s in a process neither
  paused nor partitioned; the **stall** extra's held request stands for a
  call without its timeout), **own-log-publish-failed** and
  **own-log-publish-slow** (once healed, an own-log write failed, or took
  over a third of the node's TTL and a second, with no pause, partition,
  stop, faulted request of the node or foreign lease write in its window;
  planted bug `OwnLogLaterSeq`), **boot-recovery-slow** (a process alive
  and uncut installed no lease within 20 s of its boot or its
  predecessor's published expiry, whichever is later, plus the member-fate
  grace, max(3·TTL, 20 s), when a peer was down or cut off then; a stall
  extra's held request excuses it; planted bugs `OwnPredecessorLive` and
  `StaleRecoveryClaim`, the latter pinned on fleet seed 33) and
  **boot-recovery-gave-up** (the ladder's fourth attempt failed; planted
  bug `MemberNeverLongDead` with the **scale** extra: recovery of a log
  whose ensemble names the departed node never ends),
  **recovery-surface-stale** (a 503 "predecessor recovery in progress"
  to a `/peer/` request on a connection accepted after the process had
  recovered: the harness snapshots `recovering` per connection at accept
  and judges against that snapshot), **peer-auth-refused**
  (a member refused by authentication while the two clocks were less than
  a third of a TTL apart and neither end paused for 20 s or more in the
  minute before, since a request read after a long pause is older than the
  30 s window; planted bug `NarrowClockWindow`),
  **storage-lost-frames-kept** (a database that lost committed frames
  judged no I/O failure; planted bug `IgnoreLostFrames`, which no sweep has
  reached) and **storage-failure-without-fault** (an I/O failure judged in
  a run without storage faults). The per-file ledger of injected storage
  faults the catalog asks for is not built: moonpool's storage fault
  events carry a file id, not a path.
- A scripted all-node restart (`scenarios::all_restart`,
  `a_fleet_restarted_at_once_declares_no_loss`): in the fleet posture,
  every node crashes at once 12 to 20 s in, keeping its disk, and all
  restart 1 s later; no log epoch may be declared lost and nothing
  enforced may fail. A staggered control (1, 6 and 12 s) is printed, not
  judged. With the harness plant `NoRecoverySealTail` the recovery
  listeners refuse seal and tail too, and a loss is declared.
- Watched, once the run is over, over a copy of the final bucket's LTX
  objects in an `object_store` `InMemory` store, restored by the shipped
  code on a thread and a Tokio runtime of their own, so they draw nothing
  from the run (`sim/fleet/judge/restore.rs`): **bucket-lost-ack** (a
  restore of a cell from the bucket alone, of the chain production
  restores, `EpochChain::build` over every non-empty epoch, lacks a value a
  client saw acknowledged; excused as `lost-write` is; not judged with the
  **bundles** extra, where an acknowledged row can live only in its
  session's bundles; planted bug `CompactionDropsLast`),
  **bucket-unrestorable** (the chain of a cell with an acknowledged write
  does not build or restore) and **paged-diverged** (the paged reader's
  page map over the same plan, `build_page_map` and `PageMap::read_page`,
  serves a page, a page count or a page size the full restore does not;
  planted bug `PagedDropsTop`, which drops the top page from the judge's
  page map as `p < header.commit` in `build_page_map` would, a stand-in in
  the judge since `celld_ltx` carries no planted bugs). Paged restore
  itself stays off in the nodes. **opened-without-ack** (watched): a
  runtime started at epoch E on a database without a write acknowledged at
  an epoch below E before the start; excused as `lost-write` is. The host
  learns what a runtime opened on from the runtime's first read, less what
  it appended since, because a read in the step that opens the database
  takes storage calls of its own and moves the trace; a runtime that
  served no read is not judged. A reused local snapshot is counted at the
  `hint!` "ltx activation: reused local snapshot"; the fleet runs no
  eviction or rebalance, so no seed reuses one yet, and the check's planted
  bugs (a preserved image after a failed close, a release without its final
  durability barrier) need one. **wake-entry-uncollected** (watched): a wake
  entry alive at the end that its cell's retirement record had retired, and
  that was put, at least `ceil(N / LIST_PAGE_KEYS) + 2` waker ticks before
  the end, with N the most entries alive at once: the collector
  (`wake::Collector::pass`), one page of `objects_page` per tick, is the
  backstop for the entries an epoch change orphans. Excused while a hung
  request lasted into that window. Planted bug `CollectorExactOnly` (the
  collector deletes only the exact identity a record names).
- **The simulated bucket pages** (a simulator change): `SimStore` serves
  `PaginatedListStore` (`Bucket::with_stores` takes it; the sim is that
  constructor's only caller), at most `LIST_PAGE_KEYS` (3) keys a page with
  an opaque token, so a node's paginated listings run as production's do.
  Before, `with_stores` installed a store that refused every paginated
  listing, so every wake cleanup pass failed and no collector ran. Of the
  node's paginated callers only the wake collector runs in the fleet, with
  the **alarms** extra; each page is one bucket request, so the trace
  hashes of runs with **alarms** changed, and no others (seeds 0..6:
  unchanged in the bucket and fleet configurations; fleet with epoch GC
  and swarm, seeds 1, 2, 4 and 5; every seed of `all`). `wake_format`'s
  boot check, which `main` runs and also pages, is not run at a fleet
  node's boot yet.
- moonpool kills every process still in its graceful reboot's grace when
  the chaos window closes (`cut_pending_graces`), as a crash, so a stop the
  **drain** extra draws late is cut there before its own deadline and no
  stop check judges it. The coverage report counts those as the situation
  `stop-cut-by-chaos-end`, and a stop killed after its own deadline as
  `stop-killed-past-deadline`.

Once the clients are done, they list every file under each machine's data
directory through moonpool's storage provider, unless the run has storage or
hang faults, and `props/disk.rs` judges what a node keeps on its disk:
**local-epoch-superseded** (watched) is a live database of a cell below a
later epoch of that cell on the same disk, which a crash or a fence leaves
and a claim or a boot deletes (denoland/celld#311).
**local-file-foreign** (watched) is a live database of a cell that the
disk's node held and whose owner record names another node, or none, when
the disk is listed. A crash leaves it, and the restarted node's startup scan
deletes it once an owner read shows the cell moved on (denoland/celld#290).
`KeepMovedFiles` plants a discard that deletes nothing, and
`every_planted_bug_is_caught` checks that **local-file-foreign** catches it.
The **compaction** extra adds **local-l0-covered**, below.

Until a 100k sweep on moonpool is clean, the sweep prints every finding as
`WATCH`, the enforced ones too, and so are moonpool's own: a panic no task
observed, a stall, a failed always-assertion. A `LOSS` line names each log
epoch a node declared lost and the path that declared it (`recovery` or
`fold`).

Five planted bugs prove the enforced checks, and three more the watched
checks of the extras below (`HideLtx`, `EagerHandoffAck`, `SilentAlarm`): `EarlyAck` (lost-write),
`BlindCas` (one-writer, epoch-reuse), `UnverifiedAck` (ack-unowned) and
`UngappedRepair` (one-writer after the repair of a lost record: the repair
releases the cell at the newest epoch with LTX, with no gap), and
`RereadEvictedBundles` (bundle-reread, in the scripted bundle-GC run: GC
downloads every bundle that left the row index again). Three more plant
L0 GC bugs for the watched checks of the **compaction** extra below:
`KeepCoveredL0`, `DeleteUncoveredL0` and `DeleteNewestL0`. Since
every output gate ends with a fresh owner read, `UnverifiedAck` makes that
read stale: a node reads each owner record as it last wrote it.

Every fleet run keeps each machine's node name across restarts, so no peer
ever answered for another node. celld without `CELLD_NODE` takes a new
name at every start, on the address its predecessor's lease still names. A
recovery counts a follower whose lease expired more than its grace ago
(three lease TTLs, at least 20 s) as gone with its disk when nothing
answers at its address. When another node listens there, it refuses the
seal request as signed for another node (409), and the recovery took that
refusal for the follower's own answer, which left the follower undecided
however long its lease had been dead. Two nodes that fenced together and
restarted in place, each the other's only follower, then refused to seal
each other's log for good, and no cell either had served could be restored
(a K3s fleet, December 2026). The log routes now mark that refusal a stale
route (`peer_routes::refusal`), as the abort and tunnel routes already
did, and a recovery counts a stale-route refusal as an address nothing
answers on. The scripted reused-address run (`scenarios.rs`) names each
restarted process anew (`Config::fresh_names`), cuts both nodes off from
the bucket past their leases, and reads a cell n0 served through `n0.1`:
the recovery declares the loss once n1's lease is past the grace, and the
cell is served. `UnmarkedStaleOwner` drops the mark, and the cell is never
served again (liveness).

A run generates more when `CELLD_SIM_EXTRAS` names an *extra*; `all` turns
every one on, and `swarm` gives each seed its own subset, drawn from a
stream seeded by the seed: each of the first ten below with even odds, and
dup, stall, preserve, scale, mixed-ttl and long-wait, added later, each in a
quarter of the seeds from a second stream, so a seed that draws none of
those six keeps its earlier trace; a new one is appended to that stream, so
each earlier one keeps its draw. An extra draws from the run's stream only while
it is on, so a seed without it is the run it was before the extra existed.
The extras so far:

- **lost-record**: someone outside the fleet deletes the owner record of a
  cell that has LTX in the bucket, as a lifecycle rule can. celld repairs
  it itself (the core's `lost_record.rs`, `docs/guarantees.md`): a node
  that finds the loss reads the lease of the newest LTX's owner, from the
  LTX object's `celld-owner` metadata. While it is live the node routes to
  the owner, which finds the loss on its own ownership reads and writes its
  record back at its own epoch; once it is dead, and the node has held the
  record for a lease, the node writes a record 2^20 epochs above the newest
  epoch with LTX, naming that owner. The
  liveness check needs every cell served again.
  Watched: **claim-over-lost-record** (no node
  writes a record over a lost one; planted bug `HideLtx`, where the listing
  that tells a lost record from a new cell finds nothing),
  **ack-record-lost** (in the bucket posture nothing is acknowledged while
  the record is gone) and **repair-below-record** (a repair below the lost
  record's epoch, or at it naming another node; the owner's own repair
  restores the lost record exactly). A process that runs an epoch an earlier one ran is
  **one-writer**, enforced with or without a repair.

  Over seeds 0..1000 of each posture with epoch GC, the record was lost in
  every seed, and the first three never hit. Without the extra, `HideLtx`
  changes nothing in 24 seeds; with it, **claim-over-lost-record** hits in
  24 of 24 bucket-posture seeds and 20 of 24 fleet-posture ones. In 48
  seeds traced while the repair still crashed its nodes, no write to the
  cell was acknowledged while its record was gone in the bucket posture
  (1,012 failed), and 91 were in the fleet posture, on fleet proofs, as
  `docs/guarantees.md` says.

  **The documented operator repair could give out an epoch twice** (fixed;
  see below). The record is
  written before any LTX, so a cell claimed at epoch N that shipped nothing
  there yet has its highest LTX under an earlier epoch. The repair then
  writes a released record below N (**repair-below-record**: 40 and 30 of
  1,000 seeds, bucket and fleet posture), and the next claim takes an epoch
  that a process already ran. In 3 and 1 of those seeds two processes
  started the cell at one epoch (**repair-reused-epoch**, which is
  **one-writer** broken by the repair); in bucket-posture seed 698, n0 ran
  `do:c0` at epoch 2 and crashed before a write, and after the repair a
  later process of n0 claimed epoch 2 and ran it too. No seed lost an
  acknowledged write that way. Stopping the nodes gracefully does not close
  the gap: a last upload has nothing to ship for an epoch that wrote
  nothing. Of the 40 bucket-posture seeds, the operator stopped the serving
  node gracefully in 28 (19 of those stops ran to a drained exit), stopped
  a node still starting in 2, and found no node up to stop in 10; with a
  crash in place of the stop the counts were 41 and 31, and 4 and 2.

  The fix replaces the operator: celld repairs a lost record itself, 2^20
  epochs above the newest epoch with LTX. Each epoch that ran without
  shipping is a claim since the cell's last upload, so none comes near the
  gap, and the repair costs nothing until a record is lost. (A first fix
  wrote an epoch mark on every activation, one more PUT per claim; it was
  dropped for that cost.) Over bucket-posture seeds 0..2400 with the extra,
  13 seeds ran an epoch twice and 99 repaired below the lost record before;
  with the gapped repair none do either. With the gap removed
  (`UngappedRepair`, the old documented procedure), 13 seeds fail
  **one-writer**, 12 of them seeds that ran an epoch twice before. 

  **A released repair lost a fleet-acknowledged write**, fixed by naming
  the owner. A released record names no node, so the claim after it did not
  recover the previous owner's node log first, as the operator procedure
  waited for. Fleet seed 102 with the extra: n0 owns `do:c2` at epoch 1
  and acknowledges `k5.18` on a fleet proof at 4.0 s, then is partitioned;
  the record is lost at 10.5 s; n1 repaired it at 30.9 s and claimed epoch
  1048578 from the bucket, where `k5.18` was not yet; it was in n0's log,
  which n1 recovered at 40.1 s. Now the repair names n0, n0 claims epoch
  1048578 itself with its own tail, and the seed passes. The tally counts the
  probes `LostRecordRoutedToOwner`, `LostRecordHeld`,
  `LostRecordRepairedByOwner` and `LostRecordRepaired`, the `OwnerLost`
  and `OwnerRepaired` events, and the `RepairOwner` effect.

- **drain**: an operator stops one to three nodes gracefully while the
  clients run, as a rolling restart does with SIGTERM; half the runs with
  more than one stop put two of them a moment apart. The stop is
  moonpool's graceful reboot. A stopped node runs the handoff shutdown
  of `main.rs` through the shipped `ShutdownDrain` (`shutdown_drain.rs`),
  which `main` drives too (`drain_and_seal` in `sim/fleet/shutdown.rs`
  drives it without `main`'s listeners and dispatch queues): it closes
  public admission, claims the fleet's drain token
  (`drain_token.rs`) while its admitted requests finish, sends the core
  `ReleaseAll`, and polls the drain status until nothing is left or the
  stall and process deadlines cut it (the defaults, 25 s and 40 s). Then it
  releases the token, seals its node log and exits, and its supervisor
  starts it again. A node still starting exits at once: `main` takes
  SIGTERM only after boot. The donor's search for a successor, its signed
  request and its reading of the answer are the shipping ones
  (`Effect::AdoptReleased`), and so is the peer's acquisition
  (`accept_handoff`). The signed request travels over moonpool's TCP to the
  peer, which serves it with the shipped `peer_routes`. A client's first hop
  passes the public gate (`admit_public`), which a draining node has closed;
  a redirect stands for a peer's forward, which it still serves.

  Watched: **handoff-unclaimed** (the donor takes a successor only once an
  owner record has named that node at that epoch; planted bug
  `EagerHandoffAck`, a peer that acknowledges without acquiring),
  **handoff-epoch** (the successor's epoch is above the released one),
  **claim-while-draining** (a draining core issues no claim over a record
  that does not name it), **drain-token-overlap** (no node claims the token
  while another's claim is live), **drain-stalled** (the stop ended before
  the core had handed everything off), **stop-unsealed** (a drained node's
  log sealed before the process deadline), **drain-left-record** and
  **drain-kept-record** (below).

  Over seeds 0..1000 of each posture, with and without epoch GC, nothing
  enforced failed, and the first six never hit. The core began a drain in
  847, 847, 773 and 775 of 1,000 seeds (bucket, bucket with epoch GC, fleet,
  fleet with epoch GC), and a peer adopted a released cell in 764, 764, 639
  and 638, 9,753 adoptions in all. With `EagerHandoffAck`,
  **handoff-unclaimed** hits in 21 of 24 bucket-posture seeds and 17 of 24
  fleet-posture ones, and without the extra the bug changes nothing. In 200
  fleet-posture seeds the operator stopped 326 nodes; 34 were still
  starting, other faults cut 86 stops short, and the 206 that ran to their
  exit all drained: 102 in under a second, 48 in one to five, 47 in five
  to fifteen and 9 in longer. Three of them proceeded without the drain
  token after their 30 s wait: a donor that dies holding it leaves it for
  its 120 s TTL.

  **A drained node can still be named by owner records**
  (**drain-left-record**: 49, 50, 40 and 38 of 1,000 seeds). The drain
  releases the cells its core holds as resident or dormant, and two kinds
  of record never come into that walk:

  - A cell the core gave up on. A failed proof or ownership check resets
    the cell to `Inactive`, on purpose, so that the next request reads the
    record again; the record goes on naming the node, and a draining node
    refuses the request that would read it (`NodeUnavailable`). 40, 41, 29
    and 23 seeds. In bucket-posture seed 13, n0 held `do:c2` at epoch 3
    when the operator stopped it. A bucket partition kept it from the
    drain token for 5 s and failed the ownership check of a write, and n0
    reset the cell. The drain then handed three other cells to peers, the
    core reported itself drained, and n0 exited at 10.976 s with
    `cells/do:c2/own.json` still `{"epoch":3,"node":"n0"}`. Of the 42 such
    records in the bucket posture, the last thing the core did with the
    cell was a reset for at least 32, a restore for 5 and a claim for 1;
    for 4 a trace does not say which of two processes left it.
  - A record the node's previous process left, for a cell the new process
    has not been asked for: its core does not know the cell. 11, 11, 13
    and 15 seeds.

  Either cell waits for the node to come back or for its lease to run out,
  which the shutdown does not shorten, and is then taken over as a crashed
  node's cell is. No seed lost an acknowledged write on the way.
  **drain-kept-record** (59, 58, 78 and 80 seeds) is the case the core
  intends: it keeps the record of a dormant cell whose last restore failed
  (`Cell::keeps_record`, `Probe::DormantKeptUnfolded`), because the node
  may hold a tail that a peer restoring from the bucket would lose.

- **alarms**: a fifth of the clients' writes arm their cell's alarm for 0.5
  to 8 s ahead, with a `PUT` the scripted host serves as `setAlarm` does:
  it appends the value and upserts `_cf_ALARM` in one transaction, then
  holds the answer on the wake-entry gate (`wake_entry::launch_arm_gate`),
  whose failure fails the answer with the write's position, as
  `fail_in_turn_error` does. A read carries the position it observed, so
  it trails an arm whose answer is still held. Every node installs the
  gate with its own `WakeFlusher` and, once healthy, runs the waker: the
  boot due scan, the elected pass and dead-node GC, and `run_periodic`
  every 5 s. A cell's alarm handler appends `<value>!` and consumes the
  alarm. A scripted run (`scenarios.rs`, the next-minute-alarm run) arms
  an alarm for a second into the next minute, crashes the node 1.5 s
  before the minute turns and restarts it, and finds **alarm-late** when
  the alarm fires more than 500 ms late: the boot scan opened only the
  minutes already begun, so it waited for the first periodic scan
  (denoland/celld#308). Watched: **alarm-lost** (the last alarm the final
  read of a cell shows armed came due 30 s before that read, and nothing after it fired
  it; planted bug `SilentAlarm`, a handler that consumes its alarm without
  running), **alarm-early** (a handler ran before its node's own clock had
  ever shown its alarm's time; a step back between the core's firing and
  the handler's start, which the CPU model leaves time for, does not
  count), **alarm-unarmed** (a firing without the write that
  armed it before it) and **alarm-repeated** (a read holds one firing
  twice though its token was armed once: the handler appends its marker and
  consumes the alarm in one transaction, so a repeat in one lineage ran on
  a database that held the first consumption; planted bug
  `UnconsumedAlarm`). The host also reports alarms to the
  actor as the engine does, on the actor's channel apart from an
  activity's end: the alarm a cell starts with, and each one a turn moves
  to another time (`turn_reporter` in `runtime.rs`), so the core meets
  those reports out of order with the activity's, as it does in
  production.

  Over seeds 0..1000 of each posture, with and without epoch GC, nothing
  enforced failed and no alarm property hit; 21,114, 21,171, 15,825 and
  15,809 alarms fired (bucket, bucket with epoch GC, fleet, fleet with
  epoch GC). With `SilentAlarm`, **alarm-lost** hits in 6 of 6 seeds.
  The extra reaches `FireAlarm`, `ReconcileWakeEntry`, `AlarmFinished`,
  `WakeHintAt`, the `CellAlarm` timer, nine or ten alarm probes the base
  run never takes, and the bucket's wake entries, retired markers, waker
  lease and dead-node GC. It also reaches the core's documented invariant
  `cell … is firing an alarm while not resident` (**actor-panic**) in 2, 3,
  1 and 2 seeds. **lease-tombstoned-live** hits in 19, 16, 4 and 3 seeds,
  each after a forward wall-clock step on the node that fenced, by no more
  than the step: the GC judges expiry by its own clock, as a renewal does,
  and leases already assume bounded skew.

- **grace**: a drain lets running work finish for 2 or 10 s
  (`CELLD_DRAIN_GRACE_S`, drawn from a stream of its own) before it cancels
  it; without the extra the grace is 0. A run's nodes share one OS process,
  so each node passes its grace to `env_vars::shutdown_timing_with_grace_ms`
  rather than through the variable. With **drain**, it
  reaches `Timer::DrainGrace` and the shutdown path's grace, which the
  default of 900 s, longer than a run, never did. With it an append leaves
  1 s of `waitUntil` work running after its answer, shorter than the
  shortest grace, and draws nothing; with **long-wait** too, one append in
  four draws a length up to 15 s, longer than the longest, so a grace can
  end with work running and the core cancels it (`end_drain_grace`; the
  situation `grace-cut-long-work`). **grace-work-cut** also judges longer work: it
  may be cut only once the grace is over. A work item is cut by the first
  stop of the runtime it ran on, or a cancel of its cell before that; a
  runtime the core reset (a refused ownership read, as a partition that
  lapses the lease gives, or a failed database) is excused. Over seeds
  0..40 of fleet with epoch GC and swarm, `all`, and fleet with epoch GC
  and `drain,grace,dup,compaction`, the core cancelled long work after
  its grace in 3, 17 and 14 seeds (it never did before the draw), and the
  four hits the check first gave were runtimes reset after a partition,
  or work of an earlier epoch's runtime.

- **network**: moonpool's network faults on the peer network
  (`Chaos::Network`, swarm-sampled per seed): clogs, partitions, random
  closes, failed or hung connects, clock drift, buggified delays, slow
  pairs and black holes. Bit flips are masked: TCP's checksum stops them.
- **storage**: moonpool's storage faults on every node's disk
  (`Chaos::Storage`, swarm-sampled per seed): read and write `EIO`, failed
  syncs and writebacks, short transfers, directory entries and unsynced
  sectors a crash loses, stalls and dropped mutations. Corruption,
  misdirected and phantom writes are masked, since SQLite keeps no
  checksums and celld claims nothing against them, and so is a disk that
  fails for good, which hangs every operation until an operator replaces
  the machine. A failed writeback drops WAL bytes from the page cache, and
  SQLite never notices. A capture reads SQLite's WAL index first, which
  says where the committed frames end, and reads the WAL only that far: a
  commit whose write failed partway, or under `synchronous=FULL` whose
  sync failed, leaves valid frames past it that SQLite never committed. A
  capture whose WAL ends short of the index, is a generation behind it, or
  starts past its end in the same generation fails with `LostFrames`,
  every durability wait on the cell fails with it, and the core resets the
  cell. A handoff snapshot checks what it read the same way. A commit that
  restarts the WAL between the capture's continuity check (`verify`) and
  its read of the index leaves the last capture's offset in the generation
  that ended; the capture then takes a snapshot, as `verify` does when it
  cannot prove continuity. Before, that race failed a healthy cell with
  `LostFrames` (`a_capture_passes_when_the_wal_restarts_after_verify`);
  4 of 400 reference seeds with every extra changed their trace with the
  fix, none with a violation before or after.

  An I/O error inside a transaction makes SQLite roll the whole
  transaction back, savepoints with it. A `ROLLBACK TO` after it then
  fails, and its error reached the caller instead of the I/O error: a
  start whose wake installation met a bad sector failed without
  reporting `StorageFailed`, so the core cleaned the cell up instead of
  discarding its database (seed 91; the core DST's planted bug
  `StartFailureUnreported`). `storage::unwind` now undoes only while a
  transaction is still open, and a D1 rollback does the same. Every
  statement after a failed one resets SQLite's error code, so the
  connection keeps the failure until `failed_io` reads it
  (`keep_io_failure`;
  `a_wake_installation_whose_write_fails_reports_the_io_error`,
  `an_io_failure_outlives_the_statements_after_it`).

  In 80 seeds of each posture with both extras, the network faults added
  nothing new. A read `EIO` is a latent sector error that outlives the
  chaos window, and in 3 bucket-posture seeds (30, 44, 49) it wedged a
  cell: every request failed with `SQLITE_IOERR_READ` (266), its final
  upload timed out, its eviction never finished, so the drain at the end
  stalled, and some nodes never listened again (**liveness**,
  **drain-stalled**, a moonpool stall). celld now resets such a cell and
  restores it from the bucket (`Event::StorageFailed`, above). A scripted
  run makes the cell's database fail every read and checks that the cell
  is reset and served again (`scenarios.rs`, the bad-sector run); seed 62
  covers the discard of a database a start failed on, which no scripted
  fault can reach.

  A latent sector error also stopped evictions. The handoff snapshot reads
  every page of the database, so on a bad page each attempt failed the
  same way, and a bounded eviction retried every 50 ms for its 15 s
  deadline while a queued cell waited for its slot, then restarted the
  cell in place (bucket seed 8724 at `b9531f3`: the queued activation
  outlasted the liveness probe). Now a snapshot that cannot read the
  database is declined, as one too large for the deadline is, and the
  eviction proves the handoff through the L0 chain, which never reads the
  database file.
- **hang**: now and then a bucket request meets a stalled endpoint
  (`StoreFaults::hang_per_mille`, 2 per thousand), as production's client
  (`bucket.rs`) meets one: it gives up on an attempt after 15 s and retries
  within a 30 s budget, but never retries a conditional write. A retried
  request answers late, 15 to 30 s on, or fails at 30 s; a conditional
  write fails at 15 s. A request that fails may have stalled before the
  bucket applied it or after, so a write can land without its answer.
  Every hang outlasts the core's 15 s operation deadline, which the base
  faults' slowest request, about 300 ms, never does. Hangs stop when the
  chaos window closes, as every bucket fault does.
- **bundles**: every node runs the bundle loop (`CELLD_LOG_FLUSH_MS`, every
  100 ms here), so writes are tiered into their session's bundles and bundle
  GC has work. Without it no node writes a bundle. Compaction never runs, so
  nothing covers a bundle's rows and every bundle stays until a recovery
  drains it. A 40 s run stays under the 512 bundles a session's row index
  holds; the scripted bundle-GC run (`scenarios.rs`) fills n0's session past
  them, idles through two GC passes, and finds **bundle-reread** when n0
  read as many bytes of one of its own bundles as the bundle holds. GC
  reads at most the footer of a bundle it never indexed, once. Bundle GC
  downloaded every retained bundle outside the index on every 30 s pass: in
  production (faden-prod, December 2026) each about every seven minutes,
  up to 15 GB a day. The planted bug `RereadEvictedBundles` restores that
  download, and the run catches it. No sweep with this extra has run yet.
- **far-alarms**: turns on **alarms**, and a tenth of its arms are due at
  the first minute of year 10000 or at the largest JavaScript `Date` (year
  275760), as `setAlarm` accepts. Their wake entries carry a year of five
  or more digits. Before the parser read such years (denoland/celld#322),
  **wake-entry-unclassified** hit in 180 of bucket-posture seeds 0..200
  (2,101 puts of 1,185 entries); since, in none, and nothing enforced
  fails.

- **dup**: an unconditional PUT or
  DELETE whose response is lost lands again 0 to 30 s later
  (`StoreFaults::duplicate_late`), as a request that a client's retry
  overtook lands late with `object_store`'s retries (`bucket.rs`). The copy
  lands when the next request reaches the bucket after it is due, under
  its domain, and is noted as a `duplicate` request. It draws its delay
  only when it fires, so a run without it keeps its trace. A late copy of
  a lease delete or of an LTX put is what **lease-deleted-live** and the
  LTX lineage checks judge; the coverage report counts `dup-landed` and
  `dup-over-newer-write` (a copy landed after another domain wrote its
  key).

- **stall**: once, 3 to 30 s in, one node's next bucket
  listing (the node-log maintenance phases list) is held for 70 s and then
  fails (a `stall` request), past the maintenance watchdog's 60 s, as a
  call without its client's timeout would be; and once, 2 to 8 s in, one node pauses for 31 to 40 s, past
  the 30 s recovery-claim TTL, which gives **recovery-after-takeover** its
  situation. Drawn from the run's stream only while it is on. The liveness
  check gives the stalled node its 20 s from the end of its held listing
  plus the boot ladder's longest backoff, three of its TTLs, and the run's
  time budget grows by the 70 s hold and that backoff.

- **preserve**: one to three times, an operator preserves
  a node: SIGTERM in `main.rs`'s `ShutdownMode::Preserve`, which the
  harness mirrors in order (`shutdown::preserve_and_seal`):
  `BeginPreserve` and `drain.preserve()` with no token claim, poll until
  nothing activates or evicts, release the token, seal the node log,
  prepare the clean reload with the shipped `LtxRepl` steps
  (`close_activations_for_reload`, each resident cell swapped out and
  `close_for_reload`, `prune_stale_live`), check `app.healthy()`, write the
  marker, and `shutdown_local_within`. The replacement reads the marker
  (`take_clean_reload_generation`) and passes it to the actor as `main`
  does. `LtxRepl::close_for_reload` checks the closed database's metadata in a
  storage job, in production and here alike. Watched: **clean-reload-abandoned** (a preserve that
  drained and sealed wrote no marker; a lost lease, the deadline and a
  bucket fault on a final upload are excused), **clean-reload-unused**
  (the next process found no marker, with no wipe between),
  **resume-at-old-epoch** and **resume-unclaimed** (a resumed process
  started a kept cell at or below the kept epoch, or before its own claim
  of that epoch applied).

- **scale**: 5 to 20 s in, the clients' workload retires
  one node (moonpool's `Deployment::retire`: killed, never restarted; its
  process ends there in the timeline), and 10 to 30 s later spawns one.
  moonpool gives a spawned process the next rank of the shrunk group,
  which can be a live node's, so with this extra a node is named by its
  host (`10.0.1.(k+1)` is `nk`) and the new one is `n3`. The liveness
  check skips the departed node. Watched over the bucket at the end, once the member-fate grace
  (max(3·TTL, 20 s)), a maintenance tick and 10 s have passed since the
  departure: **departed-cell-held** (an owner record names it),
  **departed-in-ensemble** (an open log's ensemble names it; planted bug
  `MemberNeverLongDead`) and, with **alarms**, **departed-lease-kept**.

- **mixed-ttl**: each machine's lease TTL, drawn for its rank from a
  stream of its own, 2, 5, 10 or 30 s (`Extras::ttl_ms`;
  `BucketOwnership::with_lease_ttl_ms` and the actor's
  `lease_spec.ttl_ms`, since `CELLD_TTL_MS` is the shared process
  environment). Every process of a machine runs its TTL, under a fresh
  name too, and the scale extra's joiner draws its own. In a run whose
  TTLs differ, each loss finding is repeated as **mixed-ttl-unsafe**.
  **renewal-late** judges each node with its own TTL. The fleet claims
  safety only while clocks agree within a third of the smallest TTL
  (`docs/guarantees.md`), so with this extra a clock step is clamped to
  keep each node's offset within a sixth of the smallest TTL of a machine
  that booted; it draws nothing more.
- **long-wait**: with **grace**, one append in four leaves `waitUntil`
  work of a length drawn up to 15 s (see **grace**). It was part of
  **grace**, where every append's draw moved the trace of every seed with
  that extra; on its own, a seed with **grace** and without it keeps the
  trace it had before the draw.

`CELLD_LOG_WINDOW` is not set by any extra: the stream it enables needs an
upgradable connection, which the simulated wire does not carry.

- **compaction**: every node runs additive L1 compaction, with a trigger of
  4 txids in place of production's 256, and L0 GC with no grace. Watched,
  each with the planted bug it catches (`props/l0.rs`):
  - **l0-covered** (`KeepCoveredL0`, which is L0 GC before it existed): at
    the end of the run, the epoch a cell's record names still lists L0
    objects that confirmed L1 objects of that epoch cover. An L1 object is
    confirmed when it landed at least 75 s before the end (two maintenance
    ticks and the pass) and a later L1 object, landed that long before the
    end too, starts above it, which shows that the round that uploaded it
    finished and that L0 GC has had its window since: a round that fails after its
    upload folds the same txids again, and leaves L0 GC nothing due until
    one finishes. The newest L0 object, the marker, and the highest covered
    one may stay: a pass keeps the then newest object and decides the epoch
    through it, so once a newer one lands it waits for the next fold.
    Judged only where the record and the owner's process predate the L1
    objects, the owner's lease still runs, and the run had no storage,
    network or hang faults.
  - **l0-deleted-uncovered** (`DeleteUncoveredL0`): a node deleted an L0
    object that no L1 objects cover, in an epoch it claimed, its newest
    or the one before.
  - **l0-tip-deleted** (`DeleteNewestL0`): a node deleted the newest L0
    object of such an epoch.
  - **local-l0-covered**: once the clients are done, the owner's disk keeps
    local L0 files of the epoch it runs at or below a fold of its process,
    other than the newest (denoland/celld#311). A fold is confirmed as for
    **l0-covered**, by a later L1 object above it, with no wait: the round
    that uploaded it deleted the local files before the next round began.
    Before the fix, every owner kept a file per transaction: seed 0 of the
    bucket posture left 29 to 119 on each owner.

  With this extra, a delete of an L0 object in such an epoch is L0 GC's,
  and only one that these checks flag is also a **gc-kept-epoch** hit: a pass confirms
  the owner and then deletes, and the node can release the cell and claim
  the next epoch while it does. Without the extra, every such delete is
  judged as epoch GC's. With `DeleteUncoveredL0` some seeds reach no
  verdict: cells never restore ("non-contiguous ltx files") and a client's
  workload is lost. `every_planted_bug_is_caught` skips those seeds for
  that bug alone.

  A paged epoch's marker and the fence against a successor that pages from
  the epoch are out of reach: no simulated restore pages
  (`SimCellHost::restore_cell`), and one that does deadlocks, because the
  paged reader drives the store from a helper thread's own runtime while
  the simulation's thread waits. The logic tests cover the marker.

**All extras together, on k3s** (`CELLD_SIM_EXTRAS=all`, at `d0297af`,
before the **bundles** extra existed, so `all` now runs more than this):
200,000 seeds of each bucket configuration and 150,000 of each fleet one,
700,000 in all, 276,289,627 acknowledged writes. An enforced property
failed in 32 seeds, three kinds of them:

- **The documented lost-record repair breaks more than one-writer.** All 22
  liveness failures and the bucket posture's two mass losses (seeds 46464
  and 190916, 126 and 138 acknowledged writes) are seeds where the repair
  wrote a record below the lost one and a process ran a cell at an epoch
  that an earlier process had run (**repair-reused-epoch**). In bucket
  seed 21136 every start of `do:c4` from the reused epoch on fails
  (`alarm and wake installation disagree` in `wake_record::initialize`):
  each restored database holds the alarm installation of the process that
  ran that epoch before the record was lost, and 170 epochs later no node
  serves the cell. In bucket seed 46464 the writes n2 acknowledged at
  epoch 3, the first epoch after the repair, are gone once n2 runs epoch 4
  a second time. Fixed by celld's own gapped repair (the **lost-record** extra): it
  releases the cell far above every epoch that ran. At the fix,
  seed 21136 passes.
- **A claim over a lost record from a stale read** (fleet seed 119056,
  **claim-over-lost-record**, one-writer, epoch-reuse, ack-unowned). n0
  read `do:c5`'s record at 0.6 s and found none, while the cell was new.
  Its claim waited 10.6 s behind a capacity read; meanwhile n1 created the
  cell, shipped LTX, and its record was deleted at 9.3 s. n0's
  `CasOwner { guard: Absent }` then succeeded, and n0 and n1 both ran epoch
  1. The shell's lost-record check happened at the owner read, not at the
  claim. Fixed: a first claim (`CasGuard::Absent`) lists the cell's LTX
  again just before its compare-and-swap and is rejected over a lost
  record (`a_first_claim_does_not_land_over_a_lost_record`).
- **A declared loss of an alarm handler's write** (six fleet seeds). The
  fork check called a fork declared only when the declaring node had
  acknowledged a client write to the cell; an alarm write is never
  acknowledged to a client. It now counts any answer that node gave on the
  cell before its loss record, and all six are **declared-fork**.

No alarm, handoff or drain-token property hit. **drain-stalled** hit in 144,
143, 272 and 278 seeds: in the one traced, every peer was down or cut off
for most of the stop, and the 25 s stall deadline ended it with an
adoption in flight. **stop-unsealed** hit in 8 to 9 seeds per
configuration; none was traced.

What it finds on `main`:

- **Declared losses in the fleet posture** (watched as **declared-loss**
  and **declared-fork**). An acknowledged write is gone and the shell wrote
  `log/<session>.e<epoch>.loss.json`. Every traced seed has the same shape:
  the owner's process dies while the write is only in its node log, and
  every follower's disk is emptied before a recovery reads it. In 11 of
  the 16 seeds traced, the owner's own disk was never emptied, and in 6 of
  those its process only crashed or fenced, so the disk kept the write:
  recovery reads followers only, and the restarted owner restores the cell
  from the bucket. A boot recovery waits
  out the predecessor's lease first, so the window is at least one TTL. An
  owner cut off from the bucket goes on acknowledging on fleet proofs until
  its lease runs out, so one emptied follower disk can take every write of
  those seconds (145 in fleet seed 464). Of 400 seeds, 16 declared a loss
  (seeds 0..400), 23 (400..800) and 11 (0..400 with epoch GC). No seed lost
  an acknowledged write without the record.
- **Stale reads** (**stale-read**, **read-unowned**), the core's known bug,
  with the real shell: a peer whose wall clock was stepped ahead takes a
  cell from an owner that still holds its lease, and the owner answers a
  read without the peer's writes.
- **lease-expiry-regress** hits only after a backward wall-clock step on the
  node itself: the next renewal stamps an earlier expiry. With every extra,
  all 142 hits in fleet seeds 0..1600 are on a stepped node, and none
  regresses further than that node's backward steps add up to. The extras
  raise the rate only by adding renewals off the 3.3 s cycle, when a
  partition or a storage fault changes the node's log state, so more of them
  land within a step of the last one (fleet seed 3: a −969 ms step, then a
  renewal 568 ms later, 394 ms short). A renewal is a CAS on the lease's
  etag, so a late renewal cannot land over a newer one: the check sees only
  clock steps.
- **The core's `State::validate` panics, through the real shell**
  (**actor-panic**): `confirming cell … left the owner read in Fenced` and
  `indexed cell op N has no owning slot`, both listed above.
- **A degraded log waits forever on a tail**, the core's known bug, with the
  real shell (**liveness**; fleet posture with epoch GC, seeds 771399 and
  910440 at `de4b9b9`). In seed 771399, n0 leads a log whose only follower
  is n1. n0 resets `do:c3` after a bucket partition while n1 is paused, and
  the restore waits for n1's tail. n1's disk is emptied, and from then on every restore of
  `do:c3` on n0 fails with `fold session n0/… has no complete follower tail
  for do:c3`. n0 keeps its lease, so nothing recovers its log or declares a
  loss; no node serves the cell 600 s after healing, and each attempt
  claims a new epoch (122 by then). n0's own disk is never touched.
  Since the merge of `main` at `b0df59a` it is far more frequent: fleet
  posture with epoch GC, seeds 0..400, fails it in 2 seeds at the merge
  (186 and 300), 3 at `ce9f84c` and 1 with a claim mark tried since, each with
  `fold session … has no complete follower tail`. The rise is `af34c28`
  ("prove output ownership freshly"): over fleet seeds 0..20000 with epoch
  GC, `2db03a4` (before the merge) fails none, the merge without `3916aa9`
  fails 109 and `0e54c87` fails 111, all `RestoreFailed`. The other merged
  commits that touch `crates/logic` only add the ledger behind a feature,
  and the shell parts of `af34c28` change no recovery path, so the cause is
  the core's output gate. It reads ownership after every proof, fleet
  proofs included, and a failed read (a bucket partition, or any store
  fault) resets the cell. Over fleet seeds 3000..3015 with epoch GC the
  core asked for 2,266 ownership reads and reset 30 times before
  `af34c28`, and 8,729 and 115 after; every reset followed a failed read.
  A resident cell needs no restore, and a reset one restores at a new
  epoch from the bucket and the follower's tail. In four of five traced
  seeds (808, 1519, 1837, 2559) the stuck cell's first reset followed a
  fleet-proven write whose read failed, and its follower's disk was lost
  before the next restore. Seed 808: n2 is partitioned at 8.19 s, the read
  after a fleet proof fails at 8.42 s and resets `do:c2`, n1, the only
  follower, is wiped at 11.96 s, and every restore from the claim at 16.65
  s on fails. The fifth (1329) is the takeover shape: n0 recovers n1's log
  and the restore fails on n0's own session. `af34c28` does not add the
  bug; it makes the restore that hits it about four times as common.

  **Fixed in the real shell.** The wait never ended because nothing could
  change the fold's answer, and the fold was the only thing that could end
  the wait. In seed 300 (fleet posture with epoch GC), n0 leads log epoch 1
  with n1 as its only follower. n0 resets `do:c0` at 21.5 s with txid 79
  shipped but not yet in the bucket, n1 is wiped at 24.6 s, and from 31.1 s
  on every restore of `do:c0` fails: n1 answers the fold's tail request with
  fragment epoch 0, and n0's log record says epoch 1 may have fleet acks.
  The log degrades at 32.0 s, and `maintain` then waits forever in
  `may_reconfigure` because `all_fragment_rows_tiered` still counts the
  retained tail (durable 78, shipped 79). n0 keeps its lease, so no
  recovery runs either. Seeds 321 and 323 are the same loop after a wipe of
  the only follower (n0 for n1's log; n1 for n2's). Only the leader appends
  to its own log, so once every member answers and the leader's shipper no
  longer ships at the record's epoch (it degraded with no round out, or a
  later epoch replaced it), no answer can change. `fold_cell` now writes the
  bounded-loss record `log/<session>.e<epoch>.loss.json` then, as recovery
  does for a dead session, and folds what the bundles and followers hold.
  Both write it through one helper (`declare_epoch_loss`), create-only, so
  a later declaration of the same epoch keeps the first, and its `cause`
  field says which path declared it (`recovery` or `fold`). Recovery used
  to overwrite the record, and kept its own copy of the rule; it now
  decides with `fold_verdict` too. Over the same 0..400 fleet seeds this
  still passes 400/400 with the same watched hits. 69 trace hashes change,
  each by a loss record's body (its `cause`, and recovery's
  `declared_at_ms` now read when it writes), and in seed 258 by a second
  recovery of n1's log epoch 1, which no longer overwrites the first's
  record. The bucket posture's hashes do not change. The log reopens right after. A member without a lease or
  an answer, or a leader still shipping at that epoch, still fails the fold.
  Fleet posture with epoch GC, seeds 0..400, failed liveness in exactly
  300, 321 and 323 (12 violations) before and in none after. Only those
  three seeds' trace hashes changed, and no seed gained a watched hit; in
  particular no **declared-loss**, so none of the three declarations lost a
  write a client was told was acknowledged. The core's own model
  (`crates/sim`) folds by the same rule; see "A degraded log used to wait
  forever on a tail" above.

A sweep of 994,000 seeds of the fleet posture with epoch GC (seeds
6000..1000000, at `de4b9b9`, validation on; 467,280,876 acknowledged
writes, 219,224,577 reads) broke no enforced property but **liveness**, in
154 seeds. In 96 the actor had panicked on one of the two invariants above;
the harness then left the node running without an actor, and now exits it
as `main` does. In 56 a booting node was still in its recovery ladder: the
third attempt failed just before the faults healed, and the ladder sleeps
three lease TTLs, 30 s here, before the fourth. All 56 serve every cell
with 60 s healed, which is the window now. The last two are seeds 771399
and 910440, the same bug: both still fail with 600 s healed.
Watched: **lease-expiry-regress** in 6.4% of seeds,
**declared-loss** in 3.1%, **declared-fork** in 1.0%, **read-unowned** in
0.3% and **stale-read** in 0.1%. **log-degraded-at-end** hit beside the
liveness failures and in one more seed, 390413: a node whose wall clock
ended 7.8 s ahead seals a live peer's log. No other watched property hit.
Every
sampled declared loss (100) has an emptied disk, which one run in ten has;
every sampled **read-unowned** (60) has a stepped wall clock; every sampled
**lease-expiry-regress** (80) is on a node whose own clock stepped back.
`CELLD_SIM_HEAL_MS` sets the healed window, to tell a slow node from a
wedged one.

A sweep of 1,000,000 seeds at `4163136` ran 250,000 seeds (0..250000) in
each of the four configurations, bucket and fleet posture with and without
epoch GC, with every extra (`CELLD_SIM_EXTRAS=swarm`), validation on. No
run panicked. `CELLD_SIM_HASHES=1` printed every seed's trace hash; that
baseline is kept outside the repository. Enforced failures:

- **liveness**: 1,007 fleet seeds and 1,030 fleet seeds with GC. All but two
  are a node whose restore fails on `no complete follower tail` (the follower
  tail bug above, about 0.4% of fleet seeds now). Seed 184216 (fleet, GC)
  is slow: it serves with 600 s healed. Seed 22878 (bucket, GC) is a core
  bug. At 40.4 s n0's `QueuedActivation` deadline for `do:c0` expires
  while the cell waits for capacity with an alarm wake. `expire_queued`
  refuses the requests but keeps the cell in `WaitingCapacity`, because the
  wake still needs it, and leaves no deadline armed. A request that joins
  a `WaitingCapacity` cell takes the `_ => {}` arm of `request_authorized`,
  so it arms no deadline and sheds nothing. The cell is admitted only when
  `pump_capacity` runs on another activity's finish. Requests at 640 s and
  650 s waited until an unrelated request on `do:c1` ended at 660.5 s. With
  less traffic they would wait forever. The core DST takes the branch that
  keeps the cell parked (probe `QueuedKeptParked`) in about 4% of swarm
  seeds, and **stranded-in-queue** caught the bug in 112 of seeds 0..4000.
  Now a request that joins a queued cell with no deadline arms a fresh one
  in `request_authorized`, and those seeds hit nothing.
- **epoch-reuse**: seed 61443 (bucket, with and without GC), and seed
  177479 (fleet, GC), which also breaks **one-writer**. A first claim's CAS
  lands at epoch 1 after the lost-record operator deleted the record while
  the claim was in flight, after the LTX re-list of `ce9f84c`. In 177479 the
  record was deleted 35 ms after it was written. Since `0e54c87` the
  operator deletes only a record that has stood 10 s, as a lifecycle rule
  or cleanup would, and both seeds pass. With the lost-record extra and
  epoch GC, bucket seeds 0..4000 then fail nothing, and fleet seeds 0..2000
  fail only **liveness**, in 11 seeds of counterexample 4.

Watched: **declared-loss** in about 1,230 seeds per fleet configuration,
**lease-expiry-regress** in about 17,600, the drain extra's
**drain-left**/**drain-kept** in about 8,500, and **lease-tombstoned-live**
in about 2,000 bucket seeds.

A sweep at `e3561ee` ran seeds 0..100000 in sixteen configurations: each
posture, with and without epoch GC, with no extra and with every extra
(`CELLD_SIM_EXTRAS=all`), in both validation modes (289,339,703
acknowledged writes, 154,263,176 reads). The harness itself never failed,
and no enforced property failed but **liveness**, once: seed 67038 (fleet,
every extra, both modes), which serves with 600 s healed. **lost-write**
hit nothing. With every extra it had hit 513 of 30,000 seeds before a
capture refused lost WAL frames (`ltx_repl::capture`) and 20 after; which
of the storage fixes since closed those 20 is not traced.
**runtime-restarted** hit nothing, where it had hit up to 21 seeds per
configuration before a restart in place was exempted. On the seeds both
this sweep and the one before logged, every other watched kind hit the same
seeds, except **declared-loss** and **declared-fork** (one to six more per
fleet configuration with every extra) and **lease-expiry-regress** (one
more), not yet traced. The core DST (`crates/sim`, `--swarm`) printed the
same lines for seeds 0..100000 before and after `6613ba0` in both modes.
Watched seeds per configuration, validation on (off differs by at most 8,
and has no **actor-panic**):

| Kind | bucket | bucket, GC | fleet | fleet, GC | every extra: bucket | bucket, GC | fleet | fleet, GC |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| **drain-left-record** | | | | | 13,384 | 13,351 | 12,487 | 12,464 |
| **lease-expiry-regress** | 18 | 18 | 5,615 | 5,571 | 15 | 17 | 7,992 | 7,832 |
| **lease-tombstoned-live** | | | | | 3,362 | 3,347 | 383 | 381 |
| **drain-kept-record** | | | | | 1,670 | 1,630 | 1,425 | 1,445 |
| **declared-loss** | | | 623 | 624 | | | 699 | 706 |
| **drain-stalled** | | | | | 223 | 216 | 256 | 243 |
| **declared-fork** | | | 119 | 115 | | | 168 | 180 |
| **actor-panic** | 3 | 3 | 1 | 1 | 100 | 107 | 74 | 75 |
| **log-degraded-at-end** | | | 3 | 1 | | | 9 | 10 |
| **read-unowned** | 10 | 5 | 2 | 2 | 3 | 3 | | |
| **stale-read** | 2 | 2 | 1 | 1 | 1 | | | |

Every **actor-panic** is one of `KNOWN_CORE_PANICS` (`exceeds release
ceiling`, `left the owner read in Fenced`, `has no owning slot`), which the
core DST fails and the system DST watches. **read-unowned** and
**stale-read** are the core's clock-skew bug. The other kinds are not yet
traced on this tree. Each seed's trace hash and watched kinds are kept
outside the repository, as the baseline for the next sweep.

What it does not run: V8, `RuntimeManager` and the isolate pool (a scripted
host stands in; it runs alarms, the wake entries and the waker only with
the **alarms** extra, and a handler that fails, retries or re-arms never),
balancing
moves (`Rebalance`), the preserve shutdown and clean reload
(`BeginPreserve`), the readiness gate that reads the drain token, paged
restore, memory pressure, deploys, compaction, the bundle loop (only
with the **bundles** extra), HTTP itself (hyper does not replay, so
the wire carries requests in its own frame), the ordered log stream, and
a full disk: no run gives a node's disk a capacity, the node disk's VFS
answers `ENOSPC` as a failed write, and the scripted handler runs its SQL
outside `storage`, so no cell is ever failed closed by a destroyed
transaction (`a_full_disk_that_destroys_a_transaction_reports_the_cell`
covers that reset).
Peer handoff and the handoff shutdown run only with the **drain** extra.
Moonpool's network and storage fault families run only with their extras.
A node boots as `main` does, through `node_boot::boot_node`: once its
actor is built, the follower store, the node log, the predecessor's
recovery while the recovery listener serves, and the durability owner.
What stays by hand in `sim/fleet/node.rs` is what differs by platform:
the actor's limits, scripted host and services, the handle's fields, the
wire listener, the core run on the process's own task (`main` gives it a
thread), and the waker task. The
shutdown's deadlines, drain token and pacing are the shipped
`ShutdownDrain`.

Until `v0.3.0` brought them in, 32 test suites of the shell came from a
harness outside this repository, through `include!(env!("CELLD_…"))` slots in
the modules they tested. No commit here ever held them, the archive of the
earlier system DST does not either, and the slots compiled to empty modules
until they were removed. Their names are all that is left:

| Module | Missing suites |
| --- | --- |
| crate root (`lib.rs`) | `core_loop_tests`, `facet_failure_tests`, `simulation_reproduction`, `token_probe`, `o3_oracle_tests`, `world_tests`, `world_s1_tests`, `world_s2_tests`, `world_s3_tests`, `world_s5a_tests`, `world_s5b_tests`, `world_s5c_tests`, `world_coverage_tests` |
| `main.rs` | `main_durability_tests` |
| `main/peer_tunnel.rs` | `peer_tunnel_tests` |
| `main/websocket.rs` | `socket_cancel_tests`: both cell socket loops read the socket in the same `select!` as the cell's outbound queue, so an outbound frame that won the race dropped a read in progress |
| `ws_registry.rs` | `websocket_tests` (the input queue) |
| `js/input_gate_lifecycle.rs` | `input_gate_tests` |
| `storage.rs` | `storage_observers` |
| `ownership_store.rs`, `bucket.rs`, `local_store.rs`, `fleet.rs`, `machine.rs`, `memory.rs`, `telemetry.rs` | one `*_tests` suite each |
| `assets.rs`, `cli_output.rs`, `deploy.rs`, `deploy/python.rs`, `dev.rs`, `kv_cli.rs` | one `*_tests` suite each |

A sweep measures what it reached (`coverage.rs`): each effect the core gave
the shell, each event the shell sent, each timer, each code probe and cell
phase of the core, each node-log request between peers, and each kind of
change to the bucket. It ends with what no seed reached. Over seeds
0..1000 of each posture, with and without epoch GC, when the tally was
added:

- **Effects:** 21 of 29. Never: `AdoptReleased`, `CancelCellActivity`,
  `CloseWebSocket`, `CompleteWorker`, `EvictionAdmission`,
  `EvictionFinished`, `FireAlarm`, `ReconcileWakeEntry`.
- **Events:** 25 of 48. Never: `AlarmFinished`, `BeginPreserve`, `Cancel`,
  `CapacityRequestAt`, `Evict`, `EvictRequested`, `GateRequestAt`,
  `GenerationChanged`, `HandoffRequestAt`, `InvalidateRemote`, `NodeFenced`,
  `Output`, `Rebalance`, `ReleaseAll`, `Request`, `RuntimeStopFailed`,
  `SuccessorAdopted`, `WakeHint`, `WakeHintAt`, `WebSocketClosed`,
  `WebSocketOpened`, `WebSocketRequestAt`, `WorkerRequest`.
- **Probes:** 18 of 66: `AlarmObservationDuringReset`,
  `CapacityPeersExhausted`, `CapacityShedNoCandidate`,
  `DormantConfirmedUnrestored`, `EvictionRefused`, `EvictionReleasedOwner`,
  `EvictionTurnedAround`, `GateOwnershipRefused`, `GateProofFailed`,
  `GateProvenByBucket`, `GateProvenByFleet`, `GateRefusedUnauthoritative`
  (one seed in 4,000), `InitialLeaseFailed`, `LogRecoveryDeadline`,
  `LogRecoveryFailed`, `NodeFenced`, `RestoreFailed`, `StopFailedRestarts`.
- **Phases:** 19 of 21. Never: `adopting`, `swapping`.
- **Timers:** all but `CellAlarm`.
- **Peer requests:** append, seal and tail, in every fleet-posture seed.
- **The bucket:** owner records, LTX, node leases, the capacity sample,
  epoch GC's deletes and `retired.json`, and loss records. The only
  objects written under `log/` are loss records, so no run wrote a
  node-log bundle, and nothing under `log/` or `nodes/` was deleted.

With the **drain** extra, over the same seeds: 23 effects
(`AdoptReleased`, `CancelCellActivity`), 30 events (`Cancel`,
`HandoffRequestAt`, `InvalidateRemote`, `ReleaseAll`, `SuccessorAdopted`),
the phase `adopting`, the probes `AdoptDeadline`,
`CapacityRefusalRefreshed`, `DormantKeptUnfolded` and `DormantReleased`,
the peer request `/peer/handoff`, and the drain token in the bucket.

A fleet-posture seed writes a loss record about four times as often as a
client sees a loss: 170 and 156 of 1,000 seeds wrote one (without and with
epoch GC), and 46 and 35 had a **declared-loss**.

#### A recovery claim left without a heartbeat (2026-12-31)

A 10,000-seed fleet sweep hit **recovery-after-takeover** in 7 seeds and
**boot-recovery-slow** in 22, with no pause past the claim's TTL. A recovery
pass that refused to seal (`FoldVerdict::Refuse`) returned and left its
claim on the dead node's log with its last heartbeat. The next pass came on
the 30 s maintenance tick, the claim's own TTL; it resumed the claim
without a heartbeat, so a boot that read it stale took it over, and the old
claimant then declared the epoch lost without re-reading its claim (seed
189: n2 took over at 69968 ms, n0 wrote the loss record at 69974 ms). A
boot of the dead node meanwhile waited out the abandoned claim (seed 33:
23 s). Recovery now stamps a claim it resumes, lands a heartbeat before it
declares a loss (`confirm_claim`), and releases its claim when it refuses
to seal (`log_tier::release_recovery`). `StaleRecoveryClaim` restores the
old behaviour, and `every_planted_bug_is_caught` pins it on seeds 189 and
33, whose traces under it match the build before the fix.

## Live fleets: what simulation cannot see

Simulation cannot see real S3 tail latency, real kernel and filesystem
behavior, or V8 under memory pressure. A permanent fleet lab runs standard VMs
from standard providers against a real bucket. Workloads rotate: chat rooms
with many WebSocket connections, working sets that shift across tens of
thousands of checksummed cells, deployment cutovers under load, and nodes
filled to the memory limit. The lab qualifies each release. We archive each
run's configuration, verification sweeps, node journals, kernel logs, and
phase timings, including failed runs.

Faults land between verification passes. A pass fetches each cell through
different nodes and compares the status, the body, and the full message
ledger. A cell can be briefly unavailable while ownership moves, but its
committed state must stay complete and a live node must serve it again.

The scenarios:

- `SIGKILL` a node mid-write-stream and delete its local database, so recovery
  comes only from the bucket. Every acknowledged write returns, because the
  output gate held each response until the write was durable.
- Freeze an owner, write to its cells through other nodes, and unfreeze it.
  The node sees that its lease moved and refuses to serve the old state. Each
  write lands exactly once.
- Cut a node off from the bucket. It fences itself.
- Throttle the bucket to 429 on every request. The engine slows to the store's
  rate and does not amplify the throttle.
- Stop a full host at the provider level mid-workload. Its cells move to other
  nodes, and the returning host rejoins with no duplicate residency.

Across every run of every scenario, the verification sweeps show zero body
faults, zero status faults, and zero lost messages.

### Local S3 deployment and WebSocket regression

`crates/celld/tests/ws_attachment_s3.mjs` runs three real celld servers, not
`celld dev`, against an isolated MinIO instance. It deploys the shared
`tests/fixtures/ws_attachment` Worker through S3, opens before/after-accept
sockets through every ingress node, deploys v2, and checks the same sockets
for the new deployment version, their attachments and a SQLite marker. It
also requires S3 ownership, the deployment pointer and durable SQLite
artifacts in the bucket. Fleet mode waits for paced S3 tiering rather than
assuming a follower acknowledgement means the upload has already finished.
This covers [upstream #329](https://github.com/denoland/celld/issues/329),
which neither DST runs through V8.

Requires Node 22+, curl with `--aws-sigv4`, esbuild and a MinIO binary
(`RELEASE.2025-04-22T22-12-26Z`; not the incompatible September release).
Build celld in `nix develop`, which provides the V8 it links
(`nix/README.md`):

```sh
cargo build -p celld --bin celld --locked
MINIO_BIN=/path/to/minio node crates/celld/tests/ws_attachment_s3.mjs
MINIO_BIN=/path/to/minio CELLD_TEST_DURABILITY=fleet \
  node crates/celld/tests/ws_attachment_s3.mjs
```

The default posture is `bucket`, forcing S3 durability even with peers.
`CELLD_BIN` selects another built binary for a before/after comparison.
The script binds only loopback ports, uses disposable local credentials and
always stops its processes on completion. Successful runs remove temporary
data; failed runs retain it and print its location for diagnosis.
`CELLD_TEST_KEEP=1` also preserves successful runs' component logs, operator
state, deployment output and bucket listing alongside the isolated data.
This is a local full-stack regression, not cloud-provider qualification or
a crash/recovery test.

## A few numbers we trust

- **The epoch fence holds under contention.** Five hundred concurrent
  claimants made 5,500 attempts on the same cells: one writer for each epoch,
  zero violations.
- **Historical warm-request baseline, before output-bound ownership reads.**
  A request to a resident cell did zero bucket operations and returned in
  p50 ~1.1 ms and p99 ~7 ms (a fixed-host measurement). These numbers do not
  describe the output-authority candidate: it adds a fresh owner GET even
  for clean reads. Its production latency and throughput remain unmeasured.
- **A durable write waits for a durability proof.** A single node proves each
  write through the bucket, so one storage round trip is the minimum. A fleet
  of two or more nodes can instead prove a write when each follower holds it
  on disk. A lab fleet measured about 600 ms for a bucket proof and about 25 ms
  for a fleet proof. The bucket upload races every fleet proof, so a slow
  follower cannot make a write slower than a bucket proof. Concurrent writes
  to one cell share one upload.
- **A restore is normal work.** Placement treats the restore of an inactive
  cell as ordinary work. The measured restore times come from the retired
  external replicator, so this page gives no number until a fleet run measures
  `celld-ltx`.
- **Ten small nodes held real scale.** Ten nodes, each with 4 vCPU and 8 GB,
  held 10,000 resident cells and 20,000 concurrent WebSocket connections. With
  two of the ten nodes stopped, every cell was available again on another node
  in ~11 s at the tail (with reserve headroom).

## Known failure edges

A fleet at its resident limit has no space for a lost node's cells, so losing
multiple nodes degrades service. We test recovery with and without reserve
capacity to measure this limit.

A lost owner record whose epoch had shipped no LTX yet can be repaired with
the wrong owner or below the lost epoch (`docs/guarantees.md`). Covering it
would cost a PUT on every activation, so it is accepted, and the core DST's
**lost-record** fault takes only records whose epoch has LTX.

Report a schedule that breaks a guarantee, an untested fault, or a measurement
that you cannot reproduce in the
[issue tracker](https://github.com/denoland/celld/issues).
