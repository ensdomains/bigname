# Chain Intake

Chain intake is split into explicit per-chain phases. The checked-in runtime
implements `ingest`, `interpret`, `project`, read-only `verify`, and continuous
`live` follow. The old monolithic indexer, its provider reconciliation loop,
its persisted backfill scheduler, and its normalized-event replay driver are no
longer part of the source tree.

The architecture model lives in [`architecture.md`](architecture.md), storage
ownership in [`storage.md`](storage.md), projection behavior in
[`projections.md`](projections.md), and manifest and discovery authority in
[`manifests.md`](manifests.md).

## Implemented phase boundary

For each configured chain, the path is:

1. `ingest` resolves provider heads and finite source ranges, fetches selected
   chain data, and writes lineage plus immutable [raw facts](glossary.md#raw-fact).
2. `interpret` waits on the ingested range and writes schema-v2 identity rows,
   discovery edges, and [normalized events](glossary.md#normalized-event).
3. `project` publishes the retained current projections from canonical identity
   and normalized events. When configured, it then applies
   [canonical-head hydration](glossary.md#hydration) to the two documented
   current projection surfaces.
4. `verify` freezes a finalized boundary. Only a [`verification-only`](glossary.md#source-role) source is independent. Base can compare with dRPC and record
   `cross_checked` only through the Coinbase-to-dRPC ingest seam, Ethereum
   Mainnet can compare with reth in an opt-in reader build and record `node_checked`, and Ethereum
   Sepolia can record `cross_checked` with a distinct verification-only dRPC or
   `quick_synced` from its target-covering intake cursor without one.
   That cursor must cover the target. Its binding and coverage are checked when
   verification completes. The final returned block-number/hash marker must
   equal the frozen target before Verify records completion or Live can run.
   Every runner start checks the current source configuration and cursor again
   against that completion-time target; later Live finality does not extend the
   completed Verify extent.
5. `live` normally follows a provider snapshot from the completed ingest
   handoff, walks backward to a stored readable ancestor, loads at most one
   bounded winning suffix batch, and publishes the resulting head through the
   shared head path. Only recovery of an unreadable required Ingest end may use
   the published readable head when an interrupted finite Ingest recorded no
   handoff.

The runner persists phase and per-source cursors. A phase advances only through
the exact block-number/hash markers returned by its implementation. `interpret`
never fetches missing provider data or calls an old adapter; its input is the
raw-fact range already admitted by `ingest`. The project phase likewise reads
only canonical identity and normalized-event input.

Starting Ingest redo stamps overlapping Verify phase state with a recorded cursor
as [required redo](glossary.md#redo-marker-scope). Sepolia's
[provider-trusted verification](glossary.md#verification-level) readiness degrades
until re-verification completes. On Base and Ethereum Mainnet, serving remains
governed by Project: the demotion is visible in phase status and operator surfaces,
but `/v1/status` readiness does not observe the Verify marker today. On every
chain, any prior level remains historical until the ordinary or continuous runner
re-verifies.

When a non-retryable check of an already-completed Ingest or Verify phase
fails, the runner changes that phase from `completed` to `failed` and keeps its
completed range, source provenance, and verification evidence for diagnosis.
A Verify phase can reach the same failed state without ever becoming
`completed` when an ordinary, non-validation failure is recorded after its
final progress write but before phase completion. Only Ingest rows marked as a
completed-phase validation failure that still hold equal current, target, and
live-handoff block numbers and hashes, and Verify rows that still hold equal
current and target block numbers and hashes plus a retained verification level,
may be restored without replay. On the next start, the runner repeats the checks
for the retained completion and records the phase `completed` without replaying
its completed range. An interrupted redo of another phase does not keep it from
checking Ingest, because an Interpret redo in turn waits for a completed Ingest.
Rows without that structural proof resume their ordinary
phase work; error text alone never authorizes restoration. A stamped Verify row is not eligible for this shortcut.
At startup, the runner also probes the advisory locks for Interpret, Project,
and Verify. A `running` or `paused` row with no explicit redo is resolved only
while its advisory lock remains held. For such a row, a saved Interpret or
Project final checkpoint is recorded as `completed`; an earlier checkpoint is
marked `failed` and resumes through the ordinary phase path. A saved Verify
final checkpoint remains `failed` until the current verification configuration
and retained evidence pass the same checks as an already-completed Verify row.
A supervised start retries a lock held during this settlement with backoff
until it is free. A lock held once the chain runs still stops it. A
`--phase ingest` redo started while a required Ingest redo is pending runs the
same settlement first. A supervisor killed before a deploy that widens the
watch plan therefore leaves no `running` row outside a redo that blocks that
redo, and a lock still held refuses it. A required Interpret or
Verify redo the supervisor had begun returns to pending with its range and
progress, so it blocks no other phase. Any other operator redo settles only the
rows that it cannot run beside. An operator's own interrupted redo is not
settled. A Verify one blocks no other phase. A redo that one of the others
blocks is refused with the command that finishes it, unless that command would
be refused.
[Rows left by a process that ended](storage.md#rows-left-by-a-process-that-ended)
lists each case. The state update uses the same database
connection that holds the lock. If that connection is lost, the runner runs
that chain again and reads the durable phase state again. This covers the case
where the client cannot tell whether PostgreSQL committed the update before the
connection failed. An unlock or connection-close error after an acknowledged
update is also reported.
After an explicit redo of a demoted Ingest or Verify row succeeds, the row
still shows `failed` until the next ordinary runner start repeats the retained
checks and records it `completed`.

Per-source cursors remain bounded by the finite ingest snapshot. Live reuses
the intake write path but does not claim that it extended every historical
source, so it does not advance those cursors. For later replay, a source cursor
proves only the part of the requested range through that source's persisted
target; complete readable lineage proves that the Live-loaded suffix contains
the facts selected by the [watch plan](glossary.md#watch-plan--watched-tuple)
active when each block was loaded. It does not prove facts required by a later
watch plan.

After the initial spine completes, the live loop takes one provider snapshot,
fills its bounded gap, then advances or redoes `interpret` and `project` through
the published head before polling again. Base uses the RPC member of its
Coinbase-SQL/RPC source pair for head follow; Ethereum uses the same configured
RPC provider as ingest (or the direct Reth provider in an opt-in reader build). The live code reuses ingest's provider cache,
source validation, watch plan, fetch, and persistence path.
Before publishing a loaded suffix, live verifies that its stored parent path
reaches the common ancestor selected from the snapshot. A provider reorg between
the ancestry read and suffix read leaves the immutable observation stored but
returns a retryable result, so the next attempt starts from a fresh snapshot.
Those `observed` rows are intake staging and never become a normal spine target.
Successful head publication atomically marks conflicting observed suffix rows
orphaned through the proposed latest height without widening downstream redo for
rows that were never readable. Higher observations remain staging until a
provider snapshot proves or displaces them, so a crash before publication
restarts without manual database repair. If a
provider snapshot is lower than the published latest marker but its latest hash
still matches the published readable path at that height, live treats the batch
as provider lag and performs no publication, orphaning, or stamping. A hash
mismatch remains a genuine lower-head reorg and follows the normal publication
path.

The `verify` reader may overlap the live loop. It freezes its target at the
finalized marker while live continues toward the latest head. Every [provider-trusted verification](glossary.md#verification-level) plan completes that finite scan before entering Live, including reference-less Base, Ethereum Mainnet, and Sepolia. A Compared Base plan remains paired unless the chain is configured with `verify-before-live`. Ethereum-head intake derives that setting, so Mainnet and Sepolia remain serial even with a distinct verification-only reference. For an independent RPC reference, a comparison mismatch triggers one fresh
reference fetch for the same frozen batch and watch filter. Verify logs the first
mismatch and repeats the complete comparison; it advances only if that comparison
passes. A second mismatch is non-retryable and stops only that chain. Local Reth
reference mismatches remain immediately fatal. Transport errors retain their
existing bounded retry policy; this additional attempt covers inconsistent data
in otherwise successful RPC responses.
The frozen target remains protected across resume: every source's head
publication must retain the same durable finalized block, and operator rewind
cannot go below the safe head, so neither path can orphan a block inside an
in-flight normal Verify batch.

Manifest synchronization uses the schema-v2 repository and checks the selected
[deployment profile](glossary.md#deployment-profile) fingerprint against the
[interpreter content hash](glossary.md#interpreter-content-hash) before a phase
runs. Manifest declarations and current discovery edges determine admission and
the watch filter. Discovery does not infer missing historical facts: a newly
admitted source must return to `ingest` for its required range before
`interpret` can derive it.

## Sources and range progress

`phase-runner run` accepts a comma-delimited chain list and source descriptors in this form:

```text
CHAIN:KEY:KIND:SEED_BASIS:START_BLOCK[:ROLE]=URL_ENV
```

The endpoint is read from `URL_ENV`; `ROLE` is `intake`, `verification-only`, or `both`, and omission defaults to `both`. Role tokens are exact: use `verification-only`, not `verification_only`; source-kind normalization does not apply to roles. Ingest, Live, cursor identity, and ingest progress receive only `intake` and `both` sources. A verification-only source receives no cursor and alone can earn independent `cross_checked` (dRPC) or `node_checked` (local reth); `both` earns only provider-trusted `quick_synced`. The runner rejects dRPC endpoints with the same parsed URL identity—including host-case, default-port, trailing-slash, and unreserved percent-encoding aliases—without logging them. It resolves relative reth paths from the process working directory and compares filesystem device and inode for both the configured datadir and each storage root the provider opens (`db`, `static_files`, and `rocksdb`); any shared object rejects independence, including symlink and bind-mount aliases. Missing or inaccessible roots fall back individually to canonical or lexical spelling identity; configured paths are not logged. No new verification level is introduced. A stronger level is downgraded when current roles support only `quick_synced`; retained `quick_synced` is not automatically upgraded. Changing intake membership requires the reset and [full source
re-walk](glossary.md#re-derivation-boundary) below. Source cursors are independent, so
one source cannot claim another source's range. The runner records the resolved
target and last processed block hash for each source; restart resumes from that
stored boundary. Before Ingest can make its first provider write, the runner
persists a cursor row containing the source kind, seed basis, and start block,
with no progress recorded. On every chain, that row makes the normalized source
kind immutable even while its progress fields are empty. Case-only changes,
surrounding whitespace, and hyphen/underscore spelling changes are equivalent;
any other kind change fails before Ingest runs or changes phase progress. Before
a runnable Ingest phase contacts a provider, the row's seed basis and start block
must also match the runtime source. A restart that skips an already-completed
Ingest phase applies the same check to every configured intake-capable source: its persisted
key, kind, seed basis, and start block must all still match, and no persisted
source key may be omitted from configuration. Interpret redo applies that exact
source-key set check before it rewrites derived data. A change to a persisted
identity field—source key, normalized kind, seed basis, or start block—requires
an explicitly reviewed reset that removes the cursor and every durable Ingest
output that may have come from that source, followed by a [full source
re-walk](glossary.md#re-derivation-boundary); it is never an implicit in-place cursor update. The narrow same-node RPC/direct-DB
transport exception below preserves that physical source and its retained extent. Changing only the provider endpoint is allowed because endpoints are
not persisted source identity and therefore do not trip the runtime identity
guard. Every RPC endpoint must still pass the
[RPC chain check](deployment.md#rpc-chain-check): its `eth_chainId`, and in
`full` mode its block 0 hash, must match the configured chain at startup and
again during the run, and a cursor refuses an endpoint that reports another
chain than the one recorded in its `verified_chain_id` and
`verified_genesis_hash`. An independent level attests only that the current verification-only
endpoint was excluded from intake for all facts retained since the last full
source re-walk under that endpoint-and-role configuration; it does not prove
independence across earlier endpoint values. Never assign an endpoint that
served intake during the retained walk to `verification-only`, even under a new
key. Doing so voids the `cross_checked` or `node_checked` claim despite the
current descriptors being distinct. First apply the same reviewed reset and
full source re-walk under the new configuration. The operator must preserve and
check that endpoint-rotation history because the runner cannot reconstruct it.
Retained raw facts, chain lineage, or
header-audit rows block creation
of any missing configured source row. The lineage and header rows remain even
when a loaded range contains no watched transactions, receipts, or logs. The
runner cannot distinguish a safe source addition from replacement of the
provider that supplied this retained output, so it requires the same reset
before Ingest runs. Because retained output does not identify its provider, an
explicitly reviewed reset and re-walk is required. For the Issue #411
transition, only the
[owner-ratified Sepolia source-role rollout](deployment.md#owner-ratified-sepolia-source-role-rollout),
its applicable reviewed reset and preservation procedure, and the owner-approved
rollback and restoration plan authorize that reset; the generic
verification-mismatch prose does not, and an ordinary redo is not a substitute.

### Same-node Sepolia transport change

`phase-runner source-transport --from-source OLD --to-source NEW --attest-same-node`
is an explicit maintenance operation for switching the same Sepolia execution
node between its HTTP (`drpc`) and direct database (`reth_db`) interfaces: a
[source transport](glossary.md#source-transport) change. `reth`, the other
accepted spelling of the direct reader's kind, names the same interface; the
command treats it as `reth_db` when deciding what the change moves between and
keeps the spelling the deployment configured in the cursor.
Both descriptors must keep the same key, `ethereum_head` seed, start zero,
and explicit `intake` role. This exception does not admit another source or
claim new historical coverage. Stop every phase writer first. The command takes
all five phase advisory locks, locks the cursor and Ingest state, compares
both endpoints' retained canonical boundary hashes, compares the watched logs
of the block the resumed work reads first, and applies the
[source-floor admission](#download-range-planning) that the resumed work
applies, before changing only the persisted source kind. The admission is the
engine's own rule (`bigname_ingest::admit_source_floor`) applied to the proposed
descriptor, and which work resumes is read from the persisted phase state the
way the runner reads it:

- a redo in progress with blocks left is judged on what remains of its range.
  Both interfaces must also return the same hash for the range's last block,
  which the redo batch resolves before loading its first window;
- a redo that read its last block before the runner cleared its marker (its
  `redo_current_block_number` equals `redo_to_block_number`) has nothing left
  to read. Rerunning it only clears the marker and restores the lifecycle the
  redo interrupted, so the command judges that restored lifecycle by the rules
  below; the receipt then shows `ingest_phase.redo_in_progress: true` together
  with a populated `live_continuation` when the interrupted pass had handed off
  (the compared block is the ancestor when the next block does not exist yet).
  A redo position outside its range is refused, as the engine refuses it;
- an unfinished Ingest phase, or a completed phase that never handed off,
  replans from the declared start block (zero, so a direct reader that has pruned
  any history is refused). The proposed reader must also report safe and
  finalized checkpoint heads, as the normal Ingest batch requires before it
  plans work. When the cursor retains a normal target, both interfaces must
  return the same hash for that block: normal Ingest resolves its retained
  target before loading the next window, even when the reader's latest head is
  lower. This check does not lower or reset the target and does not apply to
  live follow;
- a completed Ingest phase that handed off to live follow is judged where live
  follow resumes, not on the retained Ingest cursor, which stops at the handoff
  while live progress is recorded separately. The command selects that block
  from the published chain head with the live engine's own rule
  (`bigname_ingest::plan_live_continuation`): the block after the highest
  published block the node still reports with the published hash, no lower than
  the published finalized block. When live follow has already published the
  node's head there is no next block to compare yet, so the command compares
  the published head itself, the boundary live follow extends, and still applies
  the floor to the block after it;
- a failed Ingest phase that retains a completed extent awaiting
  completed-phase revalidation (the failed status, the completed-validation
  error, matching current and target markers and a matching live handoff) is
  judged like a handed-off phase, because the runner revalidates it without a
  historical rescan. Every other failed or unfinished Ingest phase replans from
  the declared start.

A refusal names the floor and the range the resumed work would plan, and
changes nothing; without it the command would report success and the next
batch would fail the same check.
It emits a receipt containing the previous cursor, unchanged phase state,
checked boundaries, the block it compared, the checked `normal_target` or
`redo_target` when applicable and, after a handoff, the selected live
continuation; retain that receipt with the deployment record. Raw facts,
positions, redo ranges, manifest authority and verification state are preserved.
A mismatch or held writer lock aborts before the update. The inverse change is
supported for rollback after the same checks. An ordinary startup still rejects
an unreviewed source-kind change.

The direct reader must retain the next required Ingest range, and it refuses to
open a datadir whose stored genesis block hash is not Sepolia's
([direct Reth reader](reth-db-reader.md)). Switching
transport does not recover pruned history, grant historical state access or
make the node independent of its former HTTP interface. Keep a separate state
RPC where needed. A verification-only endpoint that previously supplied any
retained facts still cannot establish independent coverage of those facts;
this command does not clear that provenance restriction.

Production intake shape is exact:
`ethereum-mainnet` has exactly one RPC intake source with `ethereum_head` seed
basis and start block zero. A direct Reth DB source remains available only in
an opt-in `reth-db` build. The standard build and example configuration use
RPC and retain provider-trusted `quick_synced` verification; they do not claim
independent `node_checked` verification. Contract manifests do not select the
intake transport, so their watched addresses, ranges and capabilities are unchanged.
Existing database source bindings still apply: changing a stored source kind or
key is not an automatic transport migration. `base-mainnet` has one Coinbase
SQL historical source and one dRPC source meeting at block `48,428,000`. Each
chain may add one distinct verification-only source of its supported kind. `ethereum-sepolia` has exactly one
dRPC or local Reth DB intake source with `ethereum_head` seed basis and start block zero, plus zero or one verification-only dRPC with the same seed basis and start (a development exception follows below). The
runner will validate the Sepolia rule before Ingest creates a source cursor,
contacts the provider, or writes raw facts. Live follow uses only the chain
block provider from that
already-validated set. Verification uses a distinct local reth for Ethereum Mainnet and a second, distinct dRPC—the third Base source overall—as the independent reference for Base facts loaded from Coinbase. Without one, each chain records `quick_synced` from
its target-covering intake cursor. The dRPC
source kind is capped at `cross_checked`, and chain policy caps its independent extent at the `48,428,000` seam. A Base
`reth_db` reference is unsupported because the pinned reader uses reth's
Ethereum node type, whose signed transaction and receipt types are the Ethereum
primitives (upstream: .refs/reth/crates/ethereum/node/src/node.rs:L128 @ reth@189c0df3)
(upstream: .refs/reth/crates/ethereum/primitives/src/lib.rs:L27 @ reth@189c0df3)
(upstream: .refs/reth/crates/ethereum/primitives/src/lib.rs:L51 @ reth@189c0df3). Bigname does not
implement a separate OP Stack transaction and receipt reader.
Base-aware local database verification is tracked by
[issue #433](https://github.com/ensdomains/bigname/issues/433). Under the Issue #411
enforcement, a distinct verification-only Sepolia dRPC records
`cross_checked`; without one, Verify records `quick_synced` and never compares
intake with itself.

Development exception: with `BIGNAME_DEV_ALLOW_SEPOLIA_START` set to exactly `1`,
a Sepolia source may start after block zero. A copy of Sepolia on a local test chain
needs this. Unset, or with any other value, the rules above apply unchanged.
The switch lifts only the start condition, and only for `ethereum-sepolia`. It has limits:

- The verification-only source must start at the same block as the intake source.
  Start-up refuses a pair whose starts differ and names both.
- The first batch waits until the finalized block reaches the start. Until then Ingest
  stores no block. Each try records a retryable failure of the Ingest phase and logs a warning.
  A start the chain has not reached yet waits the same way.
  Head publication needs stored ancestry down to the finalized block.
- `phase-runner source-transport` still requires a start of zero.
- The history is partial. Never set it in a deployment.

The target-covering Sepolia intake cursor must match the configured intake
source key, kind, seed basis, and start block and must cover the finalized
verification target. Verify checks
the binding and coverage when it completes, and the returned final marker must
exactly match the frozen target marker. The cursor's retained tip may later be
orphaned by a reorg above that target, but its stored parent chain must still
reach the exact frozen target hash. A fork at or below that block fails the
check. On every runner start, Verify repeats this check once against the
completion-time target and leaves the recorded `quick_synced` extent unchanged
when finality has moved.
Unsupported combinations fail as configuration errors rather than falling back to another provider or range.

## Download range planning

The ingest [watch plan](glossary.md#watch-plan--watched-tuple) gives each
contract address an inclusive block window. When a manifest version or
discovery update retires an address, that is local indexing bookkeeping, not an
onchain event. A retired manifest-declared address with a known end block
remains in download planning for the part of its bounded history that
intersects the requested range; without an end block, it is removed. For a
discovered address, a non-orphaned discovery edge with a known end block can
supply that bound: a retired address row without its own end remains in
download planning for the overlap with the edge's bounded history. It is
removed when no end block is available from either side, and likewise when
the edge itself was retired without one (a retired end-less edge excludes
its address regardless of the address row's own bound). These retirement rules apply when an explicit historical download
range overlaps the closed interval. Later live intake does not fetch that
interval after its end block.

The planner validates stored windows before clipping them to the requested
range. Orphaned discovery edges do not participate in fetching or validation.
A manifest declaration is a configuration error only when none of the stored
address ranges considered by planning has an effective start at or before its
end. When one contract instance has multiple non-overlapping address ranges,
one valid range is enough for the declaration to pass validation; any range
whose effective start remains after its end is omitted from fetching. A
non-orphaned discovery edge whose window does not overlap the discovered
address window is also a configuration error. Planning stops and names the
governing manifest and inconsistent bounds for either error.

Planning also refuses a range the source cannot serve. Before any window is
fetched, a local reth source reports its earliest available block — reth's
expired-history floor, raised to the lowest block its receipt static files still
cover — and planning fails as a configuration error naming that floor and the
requested range instead of reading a pruned window as empty coverage. The floor
is read a second time after a window is fetched and before it is stored, because
a node can prune while a batch is in flight; a window whose floor rose under it
fails the same way rather than being recorded. The live suffix is checked the same
way once its common ancestor is known, because extending the published head does
not imply starting above a floor that moved during downtime or a deep reorg.

Those refusals are an early, cheap answer, not the guarantee. The reported floor
is optimistic even on an idle node: reth advances a receipt static file's block
position before deciding whether to write that block's receipts
(upstream: .refs/reth/crates/storage/provider/src/providers/database/provider.rs:L2635 @ reth@189c0df3)
(upstream: .refs/reth/crates/storage/provider/src/providers/database/provider.rs:L2643 @ reth@189c0df3),
so the lowest retained range can begin with receipt-less blocks, and a receipt log
filter can drop individual receipts inside a block that was written
(upstream: .refs/reth/crates/storage/provider/src/providers/database/provider.rs:L2659 @ reth@189c0df3).
The guarantee is at the read: every fetched block whose receipt count does not
match the transaction count in its retained body indices fails the log read. That
covers what no floor can express — receipt-less blocks inside a retained range,
receipts pruned out of database tables, and a partial receipt list, which would
otherwise attribute logs to the wrong transaction. Pruning
receipts deletes whole static-file ranges while leaving their headers readable
(upstream: .refs/reth/crates/prune/prune/src/segments/receipts.rs:L34 @ reth@189c0df3)
(upstream: .refs/reth/crates/prune/prune/src/segments/mod.rs:L41 @ reth@189c0df3),
and a deleted range reads back as no rows and no error
(upstream: .refs/reth/crates/storage/provider/src/providers/static_file/manager.rs:L2047 @ reth@189c0df3)
(upstream: .refs/reth/crates/storage/provider/src/providers/static_file/manager.rs:L2049 @ reth@189c0df3).

The rule is deliberately stricter than the reference client's own guard. reth
refuses an `eth_getLogs` range below its expired-history floor with
`PrunedHistoryUnavailable`
(upstream: .refs/reth/crates/rpc/rpc/src/eth/filter.rs:L597 @ reth@189c0df3)
(upstream: .refs/reth/crates/rpc/rpc/src/eth/filter.rs:L599 @ reth@189c0df3),
but that floor tracks the lowest transaction static file
(upstream: .refs/reth/crates/storage/provider/src/providers/static_file/manager.rs:L1226 @ reth@189c0df3)
(upstream: .refs/reth/crates/storage/provider/src/providers/static_file/manager.rs:L1229 @ reth@189c0df3),
so a node whose receipts were pruned while its transactions were kept passes the
guard, and each of its receipt-less blocks then contributes no logs rather than
an error
(upstream: .refs/reth/crates/rpc/rpc/src/eth/filter.rs:L1282 @ reth@189c0df3)
(upstream: .refs/reth/crates/rpc/rpc/src/eth/filter.rs:L1289 @ reth@189c0df3).
Intake reads receipts directly, so it refuses there too. That widening is
recorded in `docs/upstream.md` § Known divergences. The receipt floor is read
from the static files on disk, so it bounds nothing on a node that keeps
receipts in database tables
(upstream: .refs/reth/crates/storage/provider/src/either_writer.rs:L193 @ reth@189c0df3)
(upstream: .refs/reth/crates/storage/provider/src/either_writer.rs:L195 @ reth@189c0df3),
whose row-wise prune checkpoints are not read. On that configuration the floor
falls back to expired history alone, and the receipt-count check is what stops a
pruned window from being recorded: any block whose bloom admits a watched event
fails the read rather than contributing nothing. A node pruning receipts by log
filter is upstream-healthy but cannot serve historical intake at all, because the
receipts it dropped are exactly the ones our reader would have to account for.

Historical ingest is judged on the source's declared start block, not on how far
its cursor has advanced, so a resumed run whose cursor already stands above the
floor is refused too: planning cannot tell coverage recorded before the node
pruned from coverage recorded through a pruned window, and refuses both until
the node holds the declared range again or the declared start block moves. A
redo is judged on what it has left to read instead: its range start, the source's
declared start, and the block after its own durable progress, whichever is
highest. A redo that has not reached the floor yet is refused, one already past
it keeps running, and one with nothing left to read plans nothing for that
source. Progress outside the range is not judged at all: a resume marker below
the range start or past its end is refused as a misconfigured request. Work
already recorded is not re-examined: an Ingest phase completed through the
normal completion checks is not planned again, so a chain that recorded a
pruned window before this rule existed keeps that stored coverage. A row changed
to `completed` only because its chain was absent from runtime configuration is
replanned if its current block or live handoff does not match its target.
Re-indexing validated stored coverage needs the node to hold the range again —
a fresh resync or redo across the pruned window is refused rather than silently
repeating the empty read. Live follow plans no declared range, so it is judged
on the suffix it is about to load. Sources that do not read a node's database
report no floor: an RPC endpoint owns its retention behind the wire, and the
Coinbase SQL warehouse is not a block provider at all.

## Remote fetch and stored-fact cross-checks

A 256-block ingest window remains the interpret, project, lineage, and commit
unit. How a JSON-RPC source fills that window is separate from what the window
means, and is shaped by the fact that a remote endpoint charges a round trip for
every request.

**Per-transaction fetch.** For a remote JSON-RPC source, a window fetches
exactly the transactions its range log queries selected: the distinct
transaction hashes go out as `eth_getTransactionReceipt` and
`eth_getTransactionByHash` in JSON-RPC batches, with a bounded number of batches
in flight. A window no longer asks for a block body
(`eth_getBlockByHash(hash, true)`), a block's whole receipt set
(`eth_getBlockReceipts`), or a block's whole log set
(`eth_getLogs({blockHash})`). The one exception is a block whose log read the
provider refuses, described below. What ingest stores is unchanged: the selected
transactions, their receipts, and every log of those transactions. The local
reth datadir reader keeps reading whole blocks, because it already holds them.

**Whole-block consistency of unstored data is no longer checked.** The old path
fetched a block's full transaction list, its complete log set, and all of its
receipts, cross-checked those against each other, and then discarded almost all
of it. Those checks covered data that was never stored, and they are gone. Each
check below applies to a fact ingest actually keeps.

**Resolved-hash pin.** A fetched receipt and its transaction must both name the
block number *and* the block hash the window already resolved, and must agree
with each other on transaction index. A disagreement is the chain moving under
an in-flight window, so it is transient and retried. A null receipt or a null
transaction — the transaction left the chain between the range query and the
fetch — is transient the same way.

**Range-versus-receipt identity.** Every log the range query selected must
reappear inside its receipt with the same log index and identical address,
topics, data, transaction hash, and block hash. Every stored log comes from the
receipt. A mismatch is a data-integrity failure.

**Header bloom membership.** Every stored log's address and every one of its
topics must be admitted by the `logsBloom` of that block's header — the header
the window already fetched by hash for its lineage row. This ties each stored
log to the block header without refetching the block. A log the header's bloom
does not admit is a data-integrity failure.

**Filter completeness.** Every log in a fetched receipt that the window's watch
filter admits for that block must have been present in the range-query result.
The range query and the receipt are two independent reads of the same
transaction; a watched log that only one of them reports means one read is
wrong and the window would silently store less than it should. That is a
data-integrity failure. Like the other data-integrity failures in this section,
it does not stop ingest on first sight: RPC ingest re-fetches the complete
window at most twice, every attempt must pass the same checks, and a
disagreement that outlasts both re-fetches is terminal
([Intake architecture](architecture.md#intake-architecture)).

**Receipt sanity.** Log indices strictly increase within a receipt, every
receipt log belongs to the requested transaction and its block, and a receipt
that reports a status must decode one.

**Hash re-check while loading headers.** Range log lookups for all of a window's
queries run first, concurrently. RPC then loads every window header by block
number and compares its hash with the initial resolution before storing any
facts. This includes blocks that returned no logs: a replacement block's empty
result cannot be paired with an old header fetched by hash. A mismatch fails
with `provider block hashes changed during range log lookup` and is retried.
The required header fetch performs this check without separate re-resolve calls.
The direct datadir reader keeps its hash-pinned local reads.

**Wide-range log prefetch.** The persisted watch filter's queries do not change
from window to window, so each is read over a wide block range — 10,000 blocks,
halved on a provider's `range_too_large` refusal exactly as a window-sized query
already is — and the result is sliced into the 256-block windows that consume
it. The watch query's own bounds are already clipped to the window that loaded
the filter, so they cannot bound the prefetch; each window instead takes only
the slice its own query admits, which is why reading past a watch's true end
costs bytes and never widens what a window stores. A cached range carries the block hash the
provider reported at prefetch time; a window may use it only when every cached
log's block hash equals the hash that window resolved. Anything else drops the
cache entry and rereads the window's own range. Prefetching is limited to normal
historical batches and to blocks at or below the finalized head: a block that
can still reorg might gain a log after the prefetch read it, and nothing later
would notice: a later header re-check cannot detect a log omitted by an earlier
cache entry whose empty block had no recorded hash. Redo windows and live-follow
windows therefore always read their own range.
Supplemental discovery queries — the ones that admit registry-announced
addresses part-way through a window — are never prefetched, for the same reason.

**Filter position limit.** No range log query lists more than the configured
number of addresses, `topic0` values or `topic1` values
([tuning](deployment.md#phase-runner-configuration)). That covers a window's own
queries, prefetches, discovery queries and the reads of Verify's separate
reference provider.
A longer list is cut into chunks, and every combination of chunks is queried in
turn. An empty list still matches every value. The answers are merged by block
hash and log index, so the result equals one unsplit query. Two different logs
under one identity are a data-integrity failure. Each split query halves its
own block range on a `range_too_large` refusal, so one query's refusal never
narrows the others. A provider's refusal of a filter over its own cap is
transient and retried like any other transient provider error. The block range
is not halved for it, since the filter would stay as long. A failure in
any split query fails the whole lookup, and a prefetch caches nothing from it.

**Range log reads that time out.** A range log read over more than one block
that gets no answer in time is not sent again at the same width. It is halved at
once, and the rest of that split query stays at the narrower width. A timeout is one of:

- No complete response within the 45-second request timeout.
- HTTP 408, 504 or 524.
- A JSON-RPC error whose message says `timeout` or `timed out`.

A connection that cannot be made is not one, and is retried as it is. Neither is
a timeout of the [RPC chain check](deployment.md#rpc-chain-check), which runs
again after a request timeout. So a provider that answers nothing at all is not
asked for ever narrower ranges. A single block that times out is a transient
error. It is retried, and the phase restarted, without limit.

**A single block the provider refuses.** A block whose own log read is refused
for matching too many logs cannot be halved. Its logs are then read with
`eth_getBlockReceipts` by block number, and the query's addresses and topics are
applied locally. The resolved-hash pin, the header bloom check and the
per-transaction receipt fetch apply to these logs as to any others. The filter
completeness check loses its force for the block, because the selection and the
check then both rest on receipts. So the block's header is read as well, and it
has to show that the receipts hold every log of the block:

- Each transaction the header lists has exactly one receipt, and there is no other.
- Each log belongs to its receipt's transaction and to this block, and the logs are
  numbered from 0 without a gap.
- The addresses and topics of a receipt's logs give exactly the receipt's bloom,
  and those of all logs the header's.

At least one log has to match the query, since the provider refused the block for
matching too many. The logs are what tells a block that replaced the resolved one
between the reads, by the hash they name.

One case stays open. When the last logs of the block are missing, the numbering
shows no gap. A bloom shows it then, unless the logs that are left already set
every bloom bit of the missing ones. Logs with the same addresses and topics do
that, and many different logs together can.

A receipt that names another block hash means that the block changed between the
two reads, which is a transient error. The code `-32005` also stands for rate and
filter limits, so a refusal leads here only when its message names too many
logs. Verify reads such a block the same way.

When the receipts cannot be read, the outcome depends on why:

- The provider has no such method, or its answer fails one of the checks above
  other than the one of the block hash. The refusal of the log read stands, and
  Ingest stops at that block unless the refusal is itself transient.
- The receipt read fails with a transient error. The phase restarts and tries
  again, without limit.

**A prefetch that fails at one block.** A prefetch reads up to 10,000 blocks from
the start of a window. When it has come down to a single block that fails with a
transient error, and that block lies after the window, the window reads its own
range instead. So the block holds back only the window that contains it. Each
window before it repeats the failing prefetch first, so Ingest is slow there. A
block inside the window fails the window at once, since the window's own read
would meet it too.

**Concurrency.** The initial batched block-hash lookups (`resolve`), the subsequent batched
header lookups (`headers`), the per-window range log queries, and the per-transaction
receipt and transaction fetches all run with the same bounded parallelism,
preserving output order. Nothing about window boundaries, markers, cursor pins,
or what a window stores changes.

## Reorgs and required downstream redo

Head publication marks a displaced readable suffix orphaned. If that suffix
starts at or below the recorded `interpret`, `project`, or `verify` cursor, the same
transaction stamps the affected phase's existing redo state from the first
orphaned block through that cursor and clears affected resolution-divergence
rows. The next live cycle runs the stamped `interpret` range and then the
stamped `project` and `verify` ranges before those phases advance normally.
Verify has no independent catch-up wait: its recorded cursor cannot exceed
Interpret's, so the Interpret wait fills the winning path through Verify's
stamped upper bound. If a provider's latest marker temporarily falls below the
old downstream cursor, live keeps polling and fills the winning path through
the stamped upper bound before redo starts. On process restart, the live
advisory lock also fences recovery of a
`running` live row left between atomic head publication and phase completion.
An operator redo of Ingest, Interpret, Project, flag recomputation or all
phases performs the same recovery under the same lock before it starts, as
[table ownership](storage.md#table-ownership) describes.

A successful interpret redo also stamps project for the same actual replayed
suffix. This includes an operator-requested data repair where the canonical
block hash did not change. The stamp is a persisted range in
`chain_phase_state`, not a repair queue or scheduler. Existing interrupted or
operator-requested redo state is extended rather than silently replaced.
System-owned state distinguishes a pending stamp from an active replay. Pending
stamps may coexist only while live fills the required winning range or the
runner selects the next dependency; once replay starts, that phase occupies the
normal writer slot and excludes every other non-verify writer.
Because interpret replaces normalized events before project runs, project redo
also retains keys from current-row provenance when a cited normalized event is
no longer readable. That deletion scope includes both the reverse event and
claim event cited by a primary-name tuple, so an event-only losing-fork update
cannot survive merely because its resource or name identity predates the redo
range.

## Redo and rewind

`phase-runner redo` runs a finite historical range through the existing phase
implementation and its per-chain writer lock:

```sh
cargo phase redo \
  --chain <chain> \
  --phase <ingest|interpret|project|verify|recompute-flags|all> \
  --from-block <inclusive-start> \
  --to-block <inclusive-end>
```

Interpret, Project, and Verify join Ingest and `all` in requiring the complete
intake-capable `--source` descriptor set at startup for every selected chain.
Before loading each Base Ingest redo batch whose requested range spans the
Coinbase/RPC seam, the runner independently queries the seam-block identity
from Coinbase SQL `base.blocks` and from RPC. A mismatch is a terminal data
integrity error for that attempt and prevents redo completion; retry only after
the sources agree. This applies to required and ordinary redos. The
[manifest widening workflow](manifests.md#mandatory-historical-fetch-after-watch-plan-widening)
documents the source-schema evidence and why the check runs for every batch.
For `--phase verify`, Base may add one distinct verification-only `drpc`, Ethereum Mainnet one distinct verification-only `reth_db` in an opt-in reader build, and Sepolia one distinct verification-only `drpc`. Without that optional reference, each chain records `quick_synced` from its target-covering intake cursor. Base with `reth_db` is rejected during configuration validation rather than starting
a database walk. More than one `--chain` may
be supplied. `--all-chains` is separate sugar that discovers every chain with
an active synchronized manifest and applies the same phase selection and range
through the ordinary per-chain path.

`--phase all` means all four finite phases: ingest, interpret, project, and
verify in dependency order. If Interpret widens a
partial request through its recorded head, its downstream redo stamp carries
that widened range into Project. Project still owns canonical-head hydration;
there is no standalone hydrate phase. Any already-pending redo must be completed
before `--phase all`, so the all-phases shorthand cannot consume or clear
unrelated operator work. Before any selected phase starts, the runner
also refuses `--phase all` when Verify has no recorded extent or the requested
end exceeds it. Complete Verify first, or run the needed finite phases
individually and then complete Verify through the normal runner. A Verify stamp
created by Ingest must match the all-phase range; a clipped overlap is reported
instead of shrinking Verify. A phase failure leaves its normal durable redo
marker and stops the remaining phases for that chain. The error reports every
pending phase-specific recovery command in dependency order, including a
required Verify redo created by Ingest. Complete those commands in order, then
rerun `--phase all`. Historical live redo remains invalid because live is a head
follower. A multi-chain command continues with later chains and exits nonzero
with the collected chain failures; cancellation stops further chain dispatch.

Redo state is persisted and range-bound. An interpret redo prepares the
schema-v2 derived range, replays it from retained raw facts, and resumes after
interruption. Project redo uses the same state machinery to replace the
affected current projection scope. Neither path uses the deleted
normalized-event upsert, repair, supersession, adapter-checkpoint, or
coverage-authority machinery. Historical live redo is rejected because live
is a head follower. When manifest synchronization invalidates Interpret, it
records a [manifest-authority marker](glossary.md#manifest-authority-marker). A
redo that would discharge that marker fails closed. If the manifest widened the
watch plan, run the [mandatory historical fetch for the affected
range](manifests.md#mandatory-historical-fetch-after-watch-plan-widening);
otherwise confirm that it widened nothing. Re-run the redo with
`--attest-watch-set-coverage <token>`, using the invalidation token printed by
the fence error. For a multi-chain redo, repeat
`--attest-watch-set-coverage <chain>=<token>` for each affected chain. The
locked redo begin rejects stale tokens, including a token from an earlier
transition to the same authority. The flag is the operator's attestation. The
same transaction that begins the redo appends one immutable audit row with the
chain, Interpret phase, range, authority fingerprint, token, runner instance
ID, and attestation time. The runner emits error-level telemetry from that row
after commit and re-emits it on restart only after the locked begin matches and
commits the same interrupted redo.
The same token-valued command may resume that exact active, audited redo; the
token remains invalid everywhere else. If the interpreter content hash changes
while the redo is interrupted, the same token preserves the audit association,
but the new binary clears the redo cursor written under the prior interpreter
content hash and walks the exact audited range again from its beginning.
Manifest synchronization compares the previous and desired [compiled watch
plans](glossary.md#compiled-watch-plan). A widening over retained Ingest
coverage stamps a required Ingest redo
from the earliest newly watched block through the latest published head. The
ordinary runner reports the exact chain, phase, and range command prefix and
instructs the operator to append configured sources. It refuses to run that
potentially expensive fetch automatically; successful explicit completion clears the
obligation after its start stamps any overlapping Verify phase state with a
recorded cursor.
Narrowing, a same-set sync, and a chain with no retained Ingest
coverage stamp nothing. The attestation remains required for every
manifest-authority change, including one with no Ingest stamp. Cursors and
readable lineage prove only the facts selected by the watch plan active when
each block was loaded. Interpreter content hash rotations remain flagless only
when neither a current manifest-authority marker nor an active audited redo
exists. Verify redo uses the same scanner as normal
verification, rechecks the requested finalized range, and persists the level
reported by the phase. A partial redo keeps the weaker of the retained full-extent level and the level available from the current source roles; a full-extent redo can establish the current plan's level.
Its source and Base seam preflight happens before redo state is created. A
mismatch retains the resumable redo marker and its diagnosis;
rerunning the same command after wipe-and-resync repair resumes the attempt.
The range end must already be `canonical`, `safe`, or `finalized`; an
`observed` staging row is rejected before a redo session is claimed.
Flag recomputation is supported through `--phase recompute-flags`. Among
otherwise configured redo requests, historical `live` redo, an unreadable
range end, and an Interpret, Project, or recompute-flags redo requested while
a required Ingest redo is still stamped for that chain are rejected before a
redo marker is written. These preflight refusals and terminal verification
failures cannot strand unresumable redo state.

The thin rewind command moves only the published latest head:

```sh
cargo phase rewind \
  --chain <chain> \
  --ancestor-block <block> \
  --ancestor-hash <hash>
```

It takes the ingest, interpret, project, and live advisory locks so no head
publisher or downstream writer can overlap it, requires the exact ancestor to
be stored and readable, refuses to cross the safe head, and invokes normal head
publication. Before publication, it refuses a rewind that would leave an
unfinished redo of one of these kinds ending above the readable head, where no
command could finish it:

- An operator Ingest redo.
- An operator Interpret redo or flag recomputation. A rewind widens it through
  Interpret's recorded head, so that head counts as its end. A recomputation
  that itself ends below the ancestor is therefore refused too.

The refusal leaves heads, lineage, cursors, and redo state unchanged and reports
the ancestor, retained range, and redo command. Complete that redo with the
configured sources before retrying the rewind. It resumes from its retained
checkpoint, unless a manifest change or another binary makes it start over. This
check does not depend on whether a checkpoint has already been saved or on the
phase's lifecycle status. It does not repair state stranded by an earlier rewind.

An unfinished Project redo needs no check. Project never stands above Interpret,
so a rewind below the end of its redo also records a required Interpret redo.
With that the runner
[takes the Project redo over](storage.md#rows-left-by-a-process-that-ended). The
next supervised run fetches the rewound blocks again through Live and then runs
both. A Verify redo needs no check either. It ends at or below a finalized
block, and a rewind below the safe block is refused.

For an Interpret redo the refusal says what the runner asks of that redo now:

- The command names the invalidation token when the redo has to attest one. That
  is the token of a recorded manifest-authority marker, or else the one the redo
  was begun with. A marker needs a review of the watch plan first, as above.
- After a change of the interpreter content hash alone, the command names the full
  range. No other range adopts the new hash.
- After a manifest change the command names the range on record. The runner can
  refuse that one as too short, and then names the full range.
- After either change the runner refuses to resume a flag recomputation. The
  rewind then names no command. No redo and no supervised run of that binary gets
  past such a recomputation, with or without a rewind. A change of the projection
  content hash alone does not stop it.

A rewind below a block that Interpret has read leaves Interpret a required redo,
and only Live fetches the blocks of that redo again. Live starts after Project
has completed, or beside a pending required Project redo. The rewind records such
a redo only on a Project that has reached the rewound blocks. So the rewind is
also refused while Project has not completed and stands at or below the ancestor,
as before Project's first run. Let the runner complete Project first. It can stop
before that and ask for a redo, as after a manifest change. Finish that redo, and
start the runner again. When the required Interpret redo already on record has to
attest a token, the rewind prints its command ahead of that.

After one step the rewind can be refused again and name another. An Interpret
redo starts only beside a completed Ingest, so these two come ahead of it:

- An unfinished operator Ingest redo, also one that ends at or below the ancestor.
  Alone, such a redo does not stop a rewind.
- A completed Ingest that is recorded as failed, as after a start with another
  source list. Start the runner with the right one, and it checks Ingest again.
  It then stops at the Interpret redo that the rewind names.

The rewind is accepted beside a required Interpret redo, unless Project keeps
Live from starting in that way, or the redo is recorded on a flag recomputation
that the runner refuses to resume. That includes a redo whose process was killed:
the next supervisor start
[returns it to pending](storage.md#rows-left-by-a-process-that-ended). The rewind
is accepted while a required Ingest redo is in progress, whatever Interpret and
Project hold. Live intake brings the ends of both back.

The rewind does not write raw facts or normalized events. An uncompleted
required Ingest redo remains stamped if its end moves above the readable head.
The next supervised run uses Live intake to publish the winning suffix under
the current watch plan, then repeats the required Ingest command prefix and
source instruction; it does not perform that operator-owned historical fetch
automatically. If finite
Ingest was interrupted before recording its handoff, this recovery-only Live
pass anchors at the published readable ancestor. The resulting orphaning also
stamps downstream redo, which remains fenced until the suffix is readable
again.

The retained schema-v2 inspection windows are read-only `phase-runner`
subcommands alongside redo and rewind:

```sh
cargo phase inspect --database-url "$BIGNAME_DATABASE_URL" \
  block-canonicality --chain <chain> --from-block <n> --to-block <n>

cargo phase inspect --database-url "$BIGNAME_DATABASE_URL" \
  stored-lineage --chain <chain> --from-block <n> --to-block <n>

cargo phase inspect --database-url "$BIGNAME_DATABASE_URL" \
  raw-events --chain <chain> --from-block <n> --to-block <n>
```

Each command reads one bounded repeatable-read snapshot and emits JSON.
Block-canonicality labels every stored fork and reports raw-fact and
normalized-event counts. Stored-lineage includes optional
`chain_header_audit` fields. Raw-events joins retained logs to their raw
transaction, receipt, header-presence, lineage canonicality, and any matching
current-epoch normalized events. Orphaned lineage and retained raw facts remain
visible and explicitly labeled. Before required redo, matching losing-fork
normalized rows remain physically present but inherit unreadability from their
orphaned lineage; after redo, those superseded derivations are absent by design.
There are no API routes for these windows. Drift, cache, execution-trace, and
watch-plan inspection were cut and have no phase-runner replacements.

## Canonical-head hydration

Hydration runs inside Project's family publication on configured Ethereum
Mainnet follow blocks. A short preparation transaction previews the block with
the normal reducers and closes before any RPC. Eligible calls go through
Multicall3 with an EIP-1898 block selector containing the exact number and hash
of the block being published, never provider `latest`, and the publication
transaction revalidates the predecessor, input revision, canonical block and
each result's selected identity before accepting it. Replay, rebuild and
rebuild ranges make no calls, so newer execution state is never layered over
an older target, and there is no historical hydration pass.

The candidate set is current-only:

- existing ENS/60 reverse tuples whose latest canonical reverse
  claim and resolver edge select a configured legacy event-silent resolver (upstream: .refs/ensnode/packages/datasources/src/mainnet.ts:L311 @ ensnode@2017ae6) (upstream: .refs/ensnode/packages/datasources/src/mainnet.ts:L316 @ ensnode@2017ae6);
- supported ENSv1 text entries whose event did not retain a value, plus
  previously hydrated entries that need refresh.

Results are overlays on the event-derived family rows, journalled with them: a
reverse-name result on the reverse tuple and its baseline, a text result in
`project_node_record_value.hydrated_value` with the block hash and selectors.
The event-derived columns stay unchanged. Only the head block hydrates. A call
that fails inside an answered Multicall3 aggregate removes its own overlay. A
batch that fails as a whole removes no reverse name and no text value that
was still served; the only overlay it can clear is a text overlay that no
longer matched its selector and so was already not served. Either way the block still
publishes and a later head block retries. If a previously hydrated reverse tuple no longer selects
a configured legacy resolver, the reader exposes its baseline without another
call. No hydration value is written to raw facts, identity rows, or normalized
events. [Follow-only hydration](projections.md#follow-only-hydration) has the
full rules.

## Canonicality and replay facts

Block hash is identity and block number is position. [Canonicality](glossary.md#canonicality)
is stored explicitly in lineage and raw fact rows; consumers do not infer it
from row insertion order. Raw facts remain the durable input boundary.
Schema-v2 identity and normalized-event rows are derived output and can be
recreated by an explicit interpret redo over a complete ingested range.
Current projections can be rebuilt from those canonical inputs without
hydration; hydration is a separately reproducible head-only enrichment.

Hydration and verified lookup call providers only at their documented block
position. Those request-scoped responses are not raw facts and do not make the
API a general chain-intake owner.

## Runtime boundary

The phase runner is the only continuously supervised ingest-through-live
writer. The API reads `bigname_phase` projections and lookup state; no serving
path reads the retired `public` lineage, projection, replay, or execution
tables. Historical migrations remain append-only evidence, while the legacy
tables themselves are removed by a schema-qualified versioned migration.
