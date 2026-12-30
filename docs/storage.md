# Storage

PostgreSQL is the durable indexing and serving store. Current runtime objects
live in `bigname_phase`. The fresh baseline and schema fixtures live in
[`crates/storage/schema/`](../crates/storage/schema/README.md), with the
combined regression check at `scripts/check-schema`. The append-only SQLx
history in `migrations/` records
the retired `public` schema, its schema-qualified deletion, and reviewed
in-place schema-migrations for initialized `bigname_phase` databases.
Deployments do not require the database itself to use C collation, but the
deployed collation must order fixed-width lowercase hexadecimal text
byte-lexically as C does; the API relies on that property to retain the existing
B-tree service for identity keys. Other comparisons that need C ordering apply
it locally. Numeric or otherwise hex-incompatible collations are unsupported
until a schema-migration index or startup locale gate explicitly admits them.
The repository's CI/test database and default Docker deployment use
`postgres:16-alpine`: musl-backed libc collations are bytewise, so those images
satisfy this contract by construction but cannot validate its glibc behavior.
An external glibc 2.39 deployment probe confirmed that 25,000 fixed-width lowercase
hexadecimal strings sort identically under `en_US.UTF-8` and C. This remains a
deployment property rather than a suite-enforced gate. The ignored integration
test runs the same probe on the available glibc PostgreSQL image; issue `#833`
tracks glibc 2.39 CI. Expression-local `COLLATE "C"` remains load-bearing on a
glibc server for noncanonical operands, where lowercase and uppercase
hexadecimal text can sort differently.

## Invariants

- [Raw facts](glossary.md#raw-fact) are immutable and block-hash anchored.
- A Verify row with a recorded cursor is stamped before intake replay can
  rewrite its readable raw-fact extent; stamping makes any retained level
  historical until Verify reruns.
- [Canonicality](glossary.md#canonicality) is explicit; block number alone is
  never sufficient identity.
- Interpretation output and [projections](glossary.md#projection) are
  rebuildable.
- Execution-provider responses are request-scoped. They are not persisted as
  reusable outcomes or durable traces.
- Unsupported behavior is stored and returned explicitly.
- API serving reads use `bigname_phase`; they have no fallback to legacy
  `public` tables.

## Schema and layers

`phase-runner init-schema` installs the fresh baseline into an empty
`bigname_phase` namespace and refuses a nonempty target. The phase runner and
API use that namespace in one database. Reviewed versioned schema-migrations
normally upgrade an initialized namespace in place when the change can preserve
its durable state; the reviewed replacement procedure is required otherwise.
One deployment's `bigname_phase` tables are one table set. Chains carrying the
`ens` namespace never share a table set: Ethereum Mainnet and Ethereum Sepolia
must not write to the same tables, and Sepolia always runs as its own deployment
with its own tables. Two chains may share one database only when their
chain-native name-system namespaces differ, as in the supported Ethereum-plus-Base
production deployment. The phase runner derives each configured chain's
namespace from the binary-approved [deployment
profiles](glossary.md#deployment-profile) and refuses this invalid topology
before starting any chain. A chain ID absent from those approved deployment
profiles is unsupported and refused explicitly. The check runs for supervised
startup and operator redo after its chain set is resolved, before manifest
synchronization or any indexing phase runs.
An additive baseline index may be an explicitly reviewed release exception when
its production build must use `CREATE INDEX CONCURRENTLY`: the release runbook
must carry the exact live DDL, validity checks, recovery procedure, and
release-record evidence instead of silently treating the baseline edit as an
initialized-namespace upgrade.

Interpret redo preparation looks up name bindings across canonicality states,
including rows it has just staged as orphaned. The
`surface_bindings_chain_name_history_idx` index covers `(chain_id, logical_name_id)`
without a canonicality predicate for that historical lookup. It complements the
canonical-only serving indexes and changes no replay or identity semantics.
Existing installations receive it through
`20260916120000_surface_bindings_name_history_idx.sql`; pause the phase runner
while applying this ordinary index build, then resume its existing redo.

The physical layers are:

1. lineage and head state — `chain_lineage`, `chain_header_audit`,
   `chain_heads`, and per-phase progress;
2. selected immutable raw facts — admitted blocks, transactions, receipts,
   and logs;
3. manifests and discovery — synchronized declarations, admitted contract
   instances, capability state, and discovered edges;
4. interpreted identity and events — name surfaces, bindings, resources, token
   lineages, label preimages, and normalized events; and
5. current projections — name, relation, child, permission, resolver, record,
   and primary-name read models.

## Query ownership

`crates/storage` owns [canonicality](glossary.md#canonicality), snapshot selection,
reusable row reads, and database invariants. These rules are shared across callers and remain
below route code even when a route composes them into a larger query.

`apps/api` owns route-specific joins, pagination, and wire shaping. Route-specific queries
therefore live with the API surface, while their reusable canonicality predicates come from
storage. API helpers that confirm one request reads against an
unchanged selected chain position also remain in `apps/api`; they are not reusable database reads.

This documented boundary is authoritative. `scripts/check-query-ownership` is a tripwire for
known naming patterns, not a complete classification of SQL ownership. Review for every new
direct-SQL module in `apps/api` must state whether storage or the API owns its query behavior.

The first four layers are inputs to Project, but ENSv1→ENSv2
migration-correlated contributions marked `consumer_visibility=candidate` are
diagnostic input only until their contracted consumer activation. Current
projections can be rebuilt from canonical consumer-visible identity and
normalized events. Canonical-head
[hydration](glossary.md#hydration) is execution-derived enrichment applied by
Project to the documented record and primary-name surfaces. The served hydrator
runs after event-derived publication; the family path applies prepared results
inside follow-block publication and journals them with the event-derived rows.
The [projection contract](projections.md) describes text and reverse hydration
admission, invalidation, and replay behavior.

## Identity

Stable identity follows [ADR 0002](adrs/0002-surface-resource-identity.md) and
the continuity rules in [`architecture.md`](architecture.md#identity-model).

- deterministic namehash-based IDs identify chain-native name surfaces;
- opaque UUIDs identify backing resources, bindings, and token lineages where
  upstream has no stable global identifier; and
- monotonic database IDs are limited to append-only observation order where
  they are not public identity.

Permissions and control attach to `resource_id`, not display text. Historical
surface-to-resource changes remain reconstructible through `surface_bindings`.
Canonical display text is derived from verified preimages and normalization
state; it is never identity.

### Name identity and raw evidence

A `name_surfaces` row is a node's [name surface](glossary.md#surface-name-surface).
Its identity columns are always present: `logical_name_id`, `namehash`, and
`labelhashes`, the complete verified label-hash path, leaf first. `block_hash`,
`block_number` and `provenance` anchor the first canonical observation that
established the node.

The raw bytes of its labels are optional evidence, stored as one bundle:
`raw_name`, `raw_labels` and `dns_encoded_name` are all present or all NULL.
A row whose bytes are not all known stores NULL in all three, never an empty
string, an empty array or the DNS encoding of the root; it is always `active`
with no normalization errors, because unknown bytes have no normalization
verdict. `preimage_event_identity` names the row's
[preimage witness](glossary.md#preimage-witness), the `event_identity` of the
earliest canonical `PreimageObserved` event of that name, and is NULL whenever
the bundle is. It is the deterministic event identity, not the sequence-assigned
`normalized_event_id`, and is not a foreign key, because a redo deletes and
rewrites its range's events. The `name_surfaces_raw_evidence_check` constraint
holds these rules.

A byte-oriented shadow whose observed bytes have no PostgreSQL-safe text
decoding stores an empty `raw_name` and empty `raw_labels`, its complete verified
`labelhashes` path, a nonempty `preimage_event_identity`, and DNS wire bytes where
those bytes can be encoded. Its `PreimageObserved.raw_labels_hex` remains the
recoverable evidence even when DNS encoding is unavailable. This narrow shadow
shape is separate from active raw-backed rows, whose raw-label and hash-path
cardinalities must agree, and from identities whose bytes are unknown. Hashes
are computed from the raw bytes before decoding. Legacy empty paths are repaired
with their byte evidence by full Interpret re-derivation, never a path-only SQL
backfill. A structural observation cannot reactivate a known byte shadow.

Interpret's surface writer accepts a second observation of a stored surface
when the namespace, namehash, label-hash path and chain match and, where both
sides carry raw bytes, the bytes match too. An observation with raw bytes
enriches a row that has none and takes the incoming normalization verdict; an
observation without them leaves stored bytes, witness and verdict alone. When
one batch observes a name's bytes more than once in a block, the writer stores
the earliest of those events by transaction and log position as the witness,
whichever observation it writes first. The
identity anchor moves on its own rule, to a strictly earlier observation or
onto an orphaned row, whichever kind of observation arrives. Anything else is
a data-integrity error.

An event establishes a surface without raw bytes by carrying
`name_identity_observed: true` in its `after_state` and naming the surface.
The ENSv1 registry adapter emits it on `SubregistryChanged` for admitted
`NewOwner` observations whose complete path is proven from the root or a known
full path; the event also retains `labelhashes`. The identity is known before
ownership and resolver attribution for the log. That event uses a dedicated
retained state scope, so later authority changes cannot replace its evidence.
State restore and redo re-anchoring accept it as an identity observation, as
they accept `PreimageObserved`. Neither a transfer, a resolver log, a query nor
an imported preimage establishes missing ancestry. Cold and incremental restore
retain structural and byte evidence separately: surviving invalid-byte evidence
wins regardless of observation order, while removal of the final byte witness
can recover a surviving identity without bytes. This evidence belongs to the
same namespace and node across admitted source families: an ENSv2 named
`PreimageObserved` shadow also suppresses later ENSv1 structural control claims.
Only the explicitly witnessed node's complete path is retained as an ancestor
anchor; no suffix ancestor is inferred from a descendant's path. This leaves
node-local restoration independent of descendant enumeration.

The readers serve a row without raw bytes. The name compositor reads every
`active` surface whose `raw_name` is not the empty string, so it composes a
[name row](glossary.md#composed-name-row) for a row whose `raw_name` is NULL
as it does for one with a name, and every reader that asks whether a node has
a name row applies the same test, so no node is served both by its name row
and by a reader for nodes without one. The row is served under its
[rendered name](glossary.md#rendered-name), computed at read time from
`labelhashes` and `label_preimages`: each label is its `decoded_label` when
that is present and `normalized_under_version` is true, else
`[<64 lowercase hex digits of the labelhash>]`. A row with raw bytes is served
under `raw_name` and the read does not consult `label_preimages` for it. The
composition Project's name summary step shares uses only the bracketed form
and reads no label preimage, and the summary stores no name text, so a
preimage import changes the served name on the next read and changes no
Project summary. The same transaction updates the identity-owned search document
and postings described below. The same rendered name orders such a row in name-sorted lists,
names it as a parent of its children, and is what the `parent` and `q` filters
compare.

Where a name sits relative to the registrars (a `.eth` second-level name, a
name below one, or a Basenames second-level name) is read from `labelhashes`
for every surface, not from name text. That placement selects the registrar
grace period and resolver withholding a name is composed with, so a surface
without raw bytes is placed as the same node with bytes would be. The mirror
walks compare a surface with a walked label suffix by raw labels when both
sides store them and by lower-cased label hashes when either does not.

The normalization-flag recompute (`phase-runner redo --phase recompute-flags`)
gives a row without raw bytes no verdict: it stays `active` with no errors and
only takes the current normalizer version. When it newly rejects a row's
bytes, `deactivated_at` comes from the row's anchor, or from its preimage
witness when that event lies after the anchor: in a later block, or at a later
log index in the anchor's block. A rainbow-table import never fills
the raw bundle; it writes `label_preimages` and atomically refreshes the search
documents of affected structural identities.

### Durable search data

Search splits identity spelling from public registration fields. Interpret and the
verified preimage importer maintain one `name_search_documents` row per text-eligible
active identity, with its exact candidate spelling, byte-length class and optional
raw-backed display override. Structural names keep display equal to their rendered
spelling. `name_search_postings` stores Unicode-scalar contains tokens of lengths
one through three and anchored prefix tokens; its document foreign key removes
obsolete postings with a document. The reverse GIN index on structural `name_surfaces.labelhashes`
covers their complete paths so a changed verified label can find every affected name.
These are rebuildable identity derivations, without their own publication marker.
Documents may retain an orphaned anchor; the reader always rechecks canonical
lineage and the current publication before serving a candidate.

A writer determines its full label lock set before changing labels or surfaces:
256 fixed advisory label buckets, exclusive for every label it submits to
`label_preimages` and shared for other path labels, with exclusive winning when
paths share a bucket. It locks buckets in increasing order, then every affected
existing `name_surfaces` row in logical-name order, before changing any source
row. The affected rows are the names the writer changes and every surface
without raw bytes whose path holds a changed label. A bucket collision can
serialize unrelated writers; readers take none of these locks. It never
upgrades a shared bucket or acquires a new one after a row lock.

A changed label is a label the write inserts into `label_preimages` or rewrites
there, meaning a label whose rendering the write can change. Interpret and the
rainbow-table import are insert-only writers: neither changes the bytes or the
normalization verdict of a stored row. So for them a submitted label that is
already stored is unchanged. They read which submitted labels are stored after
taking the buckets. The normalizer recompute rewrites the verdict of every label it
loads, so all of its labels are changed. Every writer that inserts or rewrites
a `label_preimages` row takes that label's bucket exclusive first, and nothing
deletes from the table. A stored row read under the bucket therefore stays as
read until the writer commits.

Label updates, affected document replacements, length-class changes and exact
posting set replacement commit atomically. An aborted import or Interpret write exposes
none of those changes. Reorg re-anchoring and normalizer recompute use the same
writer; retained verified preimages are not deleted with a chain observation.

Within one Interpret write transaction, a label hash observed more than once is
submitted to `label_preimages` once. Every observation must carry the same bytes and
normalization verdict, or the write fails as it would row by row. The submitted
source is the highest-priority observation, and the last one wins a tie, which is
the row the row-by-row upserts would leave. Discovered addresses are written in
batch order. A later observation with the same spelling of an address reuses the
row the transaction already locked or inserted for it instead of reading it again.
A different spelling of the same address reads and locks the row again. An update
that would change nothing is skipped when the observation's provenance is flat
JSON, which every provenance the adapters build is. An address without an active
row is read again on each observation. The stored rows are the ones the row-by-row
writes produce.

After changing the source rows, the writer refreshes the affected documents. It first
writes the affected names once into a temporary table. These are the names it changed
and every surface without raw bytes whose path holds a changed label. It then reads
that table in logical-name order, 100 names per statement, and each of those statements
carries only the last name of the page before. The cost of one page therefore does not
grow with the number of affected names. A redo from a chain's first block affects every
name on that chain.

The temporary table belongs to the database connection. The first refresh on a
connection creates it, and it stays until the connection closes. PostgreSQL empties it
at each commit, and a rollback discards the rows written since. A later refresh in the
same transaction deletes the earlier rows first. A refresh on a connection that already
has the table therefore writes no system catalog row, unless it stages more than 50,000
names and gathers planner statistics on them. The refresh must run inside the writer's
open transaction and fails without one. The writer's database role needs PostgreSQL's
`TEMPORARY` privilege on the database, which every role has by default. Creating the
table runs a `DO` block, so the role also needs `USAGE` on the `plpgsql` language, which
every role has by default.

While a connection holds its temporary table, PostgreSQL cannot advance the database's
`datfrozenxid` past that table. Two kinds of connection run the refresh. A pool
connection is bounded by the pool's maximum connection lifetime. That is sqlx's default
of 30 minutes, and no pool sets another value. No crate may set `max_lifetime(None)` on
a pool that refreshes search. The phase runner's advisory-lock connection runs the
refresh when a redo with a normalization-flag recompute completes. It is not a pool
connection. It lives until the runner releases that phase lock and closes it.

Project extends its existing `project_name_summary` with `search_supported`,
`search_fields` and `search_creation_transport_resource_id`. The supported payload
holds the shared public registration and ENSv1 fields, including resolved wrapper
expiry, preserving omitted fields separately from explicit JSON null. It uses
existing summary `owner` and `public_authority`; no name text or selected
publication timestamp is copied into the payload. Missing data for an admitted
supported row is an integrity error. API code never populates these tables.

The search reader selects the bounded token probe or complete ordered fallback,
rechecks current identity eligibility, exact text match and supported summary
before the final page limit, and reads fields and creation context on one snapshot.
The probe threshold is a strategy choice, never a result limit. Declared creation
wins; otherwise the reader uses the current admitted publication timestamp and,
for the existing Basenames transport shape, the live batched pointer and Ethereum
context qualifiers. An L1-only advancement therefore requires no Base-wide write.
Readiness retains the existing Interpret fingerprint, redo and Project publication
fences; table existence alone cannot admit a partial derivation.

The search route keeps its existing global and explicit-namespace admission and disclosure.
On a ready scope it checks the captured Project generation on the request's repeatable-read
connection even for an empty page. A selected match without a finished summary or matching
identity document is an integrity error; it is never silently omitted or rebuilt by the API.
An explicit scope without a selected publication keeps the original lexical candidate walk:
matching source publications are checked before unsupported rows are omitted. Thus a stale
matching publication still returns stale, while a truly empty lexical page retains the existing
unavailable metadata. Post-request revalidation covers the active manifest declarations and the
Interpret redo state only. Search does not adopt the different admission policy of the other
collection routes.

### Binding intervals and authority arms

Every `surface_bindings` row stores a non-null `authority_arm` with one of the
closed values `ens_v1`, `ens_v2`, or `basenames`. The value is the persistence
form of the name's [authority epoch](glossary.md#authority-epoch), not a
replacement for `binding_kind`: both ENS eras can use
`declared_registry_path`. Adapters put the arm on each binding or closure draft,
and Interpret writes it directly. SQL must not infer it from strings or
provenance.

Ordinary binding interval operations use
`(chain_id, logical_name_id, authority_arm)` as their conflict domain. Their
predecessor and successor lookups, explicit closes, and implicit predecessor
caps cannot affect another chain or arm. The existing ordering and interval
rules are otherwise unchanged within that domain. This permits an ordinary
ENSv1 row and an ordinary ENSv2 row derived from an [independently admitted
event](glossary.md#independently-admitted-event) for the exact same logical name
to remain simultaneously open until an explicit activated
[migration boundary](glossary.md#migration-boundary) selects the successor.

Interpret restores the timestamp of each activated `MigrationApplied` transition
from its canonical normalized evidence. A later ENSv1 registrar-expiry boundary
retains the old lease release without opening a replacement ENSv1 registry
binding or granting its retained registry owner current control. No new
persisted marker or identity is introduced. If a physical batch contains both
the migration and that later expiry, complete-group correlation first proves
the migration and the adapter reinterprets that batch with the proof's timestamp;
earlier blocks cannot use a future boundary. The resulting activated
transitions must remain identical. A resumed session and a cold restore apply
the same retained proof. Redo and reorg rebuild it from surviving canonical
events; replay without the activated boundary restores ordinary ENSv1 expiry
behavior. Real later ENSv1 ownership observations are not suppressed. This
interpreter-content change
requires the normal Interpret and Project redos for previously derived rows.

When an ENSv2 registration release, a move away from a registry path, or a
block-boundary expiry closes this arm-wide conflict domain but the surface still
has a registered holder with a linked resource, Interpret reasserts the elected
holder at the same raw-log or block-boundary position.
The elected holder is the greatest lowercase `registry-address:token-id` key
among the retained registered holders with linked resources. The reassertion
writes the replacement binding and a closure that exempts it; it does not
synthesize registration, release, transfer, expiry, resolver, or subregistry
normalized events. The affected surfaces are tracked only while interpreting
the current batch, cleared at its boundary, and never persisted or restored.
The non-lifecycle `PreimageObserved` row written with a survivor reassertion
records the replacement binding and closed authority arm for redo. A raw-log
reassertion uses the existing `raw_log_preimage_observation`
[derivation kind](glossary.md#derivation-kind); a block-boundary reassertion
uses `raw_block_preimage_observation`. The latter derivation kind is admitted
by the fresh schema and by an in-place schema-migration for initialized
databases.

The append-numbered phase-schema upgrade adds
`surface_bindings.authority_arm text NOT NULL` with the closed-value check. It
ships before the planned production re-walk from block zero, so it does not
guess arms for historical rows or perform a historical backfill. Fresh replay
always supplies the value. The fresh phase baseline has the identical column,
constraint, and comment. That historical schema-migration required an offline replacement of bindings
and their then-existing serving dependents; the removal schema-migration
`20260929160000_remove_served_projections.sql` later dropped those serving
tables. Preserve the actual dependency order for an upgrade from that
older schema; raw facts, manifest identities,
normalized-event identities, and unrelated phase rows remain in place for the
mandatory full Interpret and Project redos.

`POST /v1/lookup` reads the Project-owned lookup state described below. Other
address-name collections retain their existing family composition and predicates.

### Published lookup state

Project publishes five current-state tables in the same transaction as the family
marker. `project_lookup_name` holds stable name decisions and an explicit null
core for an evaluated absence, plus its small supported flag for count/page filtering
without reading the JSON payload; `project_lookup_relation` holds exact current
`token_holder` and `effective_controller` relations. `project_lookup_inventory`
holds small metadata or a known absence for each referenced record-serving resource.
`project_lookup_record` stores selected entries and evidence per resource/key;
`project_lookup_dependency` records the typed inputs consulted by that inventory
selection, including absent inputs. Deferred foreign keys keep names, relations,
inventories, selected keys and dependencies complete at commit.

The name-to-resource index bounds reference checks. The address-first relation
index supplies reverse membership and exact counts before page hydration. Its
compact keys are ordered with the current identity spelling and current primary
claim; owner ranks before manager, and the existing primary-first/name/namespace/
namehash cursor remains unchanged. Counts may inspect all matching relation keys,
but neither counts nor feed pages load inventory payloads. Detail reads share
inventories across aliases and read at most 256 requested resources per batch.

The dependency source index finds inventories affected by resource pointers,
classification, consulted registry nodes, admitted partitions, exact/default
links and linked record IDs. Empty and losing inputs remain dependencies, so
later insertions are considered. Name work uses the shared summary and resolution
path selectors before their clocks are consumed. Project composes against its
upcoming publication, diffs complete rows, and journals only changed keys through
`project_family_undo`. An ordinary value edit retains its exact record key and
reselects only that key across the admitted partitions and selected record ID,
using the same cutoff and winner rules as full composition. Indexed source reads,
component construction and old-row comparison are bounded to those keys; other
selected values, inventory metadata and dependencies are not recomposed or rewritten.
Partition bookkeeping and classification usage touches do not force full refresh:
Project compares the journalled old selection inputs with the final base rows.
Changes to pointer/link/reference selection, partition version, classification or
admission still select full refresh, which takes precedence over key work. An unreferenced inventory and its keys/dependencies are removed
in that transaction. Undo and full reset cover all five tables.

Spelling, publication positions, surface provenance and primary claims remain
read-time joins. Verified label imports therefore affect lookup without a Project
rewrite. API requests never populate these tables. Stored reads require the live
marker and matching Interpret/Project phase input hashes; a missing prepared name
or inventory is an integrity error, while an explicitly evaluated absence retains
its ordinary result. There is no automatic composition fallback. The API role
receives SELECT on the first four tables; dependency maintenance remains private
to the writer. See [deployment](deployment.md#published-lookup-state) for the
required full epoch adoption and rollback procedure.

Resolver roles and resolver permission reads expose `eac_resource` from the
current served grant's already-retained `grant_source.upstream_resource` when
`source_event` is `EACRolesChanged`. The API converts this uint256 word to an
exact decimal string independently of display selectors. Selection, publication
bounds, grant identity, and Project retention are unchanged; this read-path
field requires no schema migration or replay.


## Table ownership

| Family | Writer | Meaning |
| --- | --- | --- |
| `chain_lineage`, `chain_header_audit`, `chain_heads`, ingest cursors | Ingest and head publication; the phase runner's startup [RPC chain check](deployment.md#rpc-chain-check) fills `ingest_cursors.verified_chain_id` and `verified_genesis_hash` | Block ancestry, readable heads, source progress, explicit canonicality, and the chain each intake source's endpoint reported when it passed the check. |
| selected `raw_*` | Ingest | Immutable transaction, receipt, and log interpretation inputs. |
| `manifest_*` | manifest synchronization | Authored source declarations and admitted capability versions. |
| `discovery_*` | Interpret | Canonical discovered edges and admission evidence. |
| `name_surfaces`, `surface_bindings`, `resources`, `token_lineages` | Interpret | Stable identity anchors. |
| `project_lookup_name`, `project_lookup_relation`, `project_lookup_inventory`, `project_lookup_record`, `project_lookup_dependency` | Project | Journalled current lookup facts, exact relations and per-resource selected records/dependencies; published with the family marker. |
| `name_search_documents`, `name_search_postings` | Interpret and the verified label-preimage importer | Atomic current spelling and lexical indexes; rebuilt from surface and retained verified label evidence. |
| `label_preimages` | Interpret and `phase-runner label-preimages import-ens-rainbow` | Verified labelhash-to-label observations from chain events and the proof-checked rainbow import. |
| `ens_names` | operator rainbow load, and the API's [label candidates](deployment.md#api-label-candidates) | Unverified rainbow-table candidates consumed by the import command. No serving path reads them. |
| `normalized_events` | Interpret; manifest synchronization for `SourceManifestUpdated` only | Protocol events normalized transactionally with identity output, plus retained manifest-authority history. Manifest synchronization's rows must not be deleted or rebuilt as Interpret output: [discovery-rule widening checks](glossary.md#discovery-rule-widening-and-narrowing) reconstruct historical declaration floors from them. |
| `discovery_watch_admissions` | Interpret | The last acknowledged [discovery-watch admission snapshot](glossary.md#discovery-watch-admission-snapshot) for the active manifest-authority fingerprint. Each row also records the lineage-orphaning epoch current when it was written, which does not scope the comparison. This is replay coordination state, never fetched-fact evidence, redo authority, projection, or serving data. |
| `interpret_decode_skips` | Interpret | Append-only operator diagnostics for selected event logs from undeclared emitters skipped after malformed ABI decoding or because they contradict themselves or their emitter's earlier logs, and for logs that preceded their emitter's same-batch discovery admission; never identity, normalized-event, projection, or serving data. |
| `migration_event_associations`, `migration_discovery_associations`, `migration_candidate_identity_effects`, `migration_candidate_discovery_effects` | Interpret | Correlation-versioned diagnostic associations and effects that slice 1 must not use to alter independently admitted normalized events, identity rows, or [discovery edges](glossary.md#discovery-graph--discovery-edge). The ordinary `registry_announcement` indexability edge remains a watch-plan input. |
| `child_registration_events` | Project | Historical membership of each name's [direct child registration](glossary.md#direct-child-registration) events, rebuildable from canonical interpreted input; name history selects rows through it and reads the events themselves from `normalized_events`. |
| `project_family_marker`, `project_family_undo`, `project_repair_record` and [owned key family tables](glossary.md#per-block-publication) | Project | Permanent current serving state, publication generation, undo journal and repair progress. Readers compose names, records, control, permissions, resolver collections, reverse claims and address relations from one family snapshot. Child lists and counts read `project_child_listing` and `project_child_listing_count`, which the family step composes from `project_child_edge_candidate`, `project_parent_subregistry` and `project_name_summary`; the `GET /v1/names` expiry walk reads `project_name_summary.authority_arm` to skip names an `authority` filter cannot list. An unavailable marker or overlapping redo refuses composed reads. Family data is rebuildable from canonical interpreted input; hash-pinned hydration overlays follow the documented replay policy. |
| `project_compose_name_work` | Project | The work list of a rebuild's [composition pass](glossary.md#composition-pass): every name id the pass composes or indexes, with what it composes for each, numbered in `COLLATE "C"` order once when the pass begins. The names stream's workers claim the rows not yet composed, in number order, skipping those another worker's open chunk holds, and mark each row composed in the chunk that composed it, with a composed name's current address relations, which the catalogue build reads. It holds rows only during a pass: the pass end and a family reset clear the chain's rows. Not journalled, not served. |
| `project_compose_history_work` | Project | The work table of the pass's history catalogue build: every catalogue source key the pass reaches, with its partial aggregates per block span, its key partition and whether a resource also gets edges and memberships. The build merges it into the catalogue. It holds rows only during a pass: the pass end and a family reset clear the chain's rows. Not journalled, not served. |
| `project_compose_event_count_work` | Project | The work table of the pass's event count stream: the per-key event counts of each block span at or below the pass block, with the key partition of the anchor. The stream sums them into `project_event_count`. It holds rows only during the stream: the pass's beginning, the stream's last partition, the pass end and a family reset clear the chain's rows. Not journalled, not served. |
| `project_text_hydration_work`, `project_reverse_hydration_work` | Project | Derived indexes of pending text hydration and continuously refreshed reverse tuples. Keyed like their source rows, with indexed attempt order. The order is scheduling state only: `project_reverse_tuple.attempt_ordinal` can advance while the tuple's name and the block it was observed at (`hydrated_name`, `attempt_block`, `attempt_hash`, `baseline`) stay. The source rows also carry the largest Multicall3 aggregate a selector may next be sent in after its aggregate failed (`attempt_limit`, `hydration_limit`) and the count of reads in a row that observed nothing (`attempt_failures`, `hydration_failures`, copied into the work indexes). Selection uses a positive failure count, a null aggregate limit and the attempt height to delay an individually failed child's retry by 7,200 blocks; outer failures retain their split scheduling. Fresh selector evidence clears obsolete limits and counts. They are journalled and undone with their row. Publication and undo refresh affected keys transactionally; reset clears them and rebuild repopulates them. No provider payloads or separate history. |
| `chain_phase_state`, redo/invalidation state, `service_heartbeats` | phase runner; manifest synchronization may stamp or widen required Ingest redo work recorded by the [manifest-authority marker](glossary.md#manifest-authority-marker), and Interpret may stamp discovery-owned required Ingest work in the transaction that finalizes a completed pass | Phase progress, repair work, and runtime liveness. Both coordination writers use the shared required-Ingest installer under the existing synchronization and runner phase-exclusion rules. They preserve lifecycle backup fields, clear resumable evidence for genuinely new demand, and never execute the redo. The phase runner remains the sole executor and redo authority. |
| `resolution_divergences` | guarded non-API lookup functions; Project publication may only clear outdated direct observations | Active live/indexed resolver disagreements and retained observations retired after the exact resolver becomes null; diagnostic only. |

The API owns `normalized_events_registry_token_idx`, a read-only partial index on
Interpret's `normalized_events`. It serves `storage:normalized_events.registry_tokens`
(`crates/storage/src/registry_token_ids.rs`): at most 200 deduplicated resources per query,
with one latest-event index probe for each chain/resource bounded by the selected publication.
Only activated, readable `TokenResourceLinked` and `TokenRegenerated` events from the ENSv2
root/registry source families can supply a token. The query also checks matching readable
chain/hash/number lineage. It selects the latest event by physical block/transaction/log position
before parsing its token word as U256; invalid latest evidence fails instead of selecting an
older value. Resource UUIDs remain stable permission handles, independent of token versions.

Name detail loads its selected composed row and token evidence in one short read-only
REPEATABLE READ snapshot, then closes it before verified RPC work. Resolver bound-name pages
reuse their collection snapshot; detail lookup enriches all forward and reverse records once
on the request's read snapshot. Feed and DTOs without `token_id` make no token read. There is
no historical token endpoint: exact name/resolver selectors below the current publication still
return `stale`. The reader changes no normalized or projected rows.
The [concurrent prebuild runbook](../ops/registry-token-index/README.md) gives the large-database
installation, adoption and recovery procedure for schema-migration
`20261005090000_normalized_events_registry_token_index.sql`. This index is rebuilt with the
[walk index set](#walk-index-set) before serving resumes.

The same index serves `storage:history.token_ids`
(`crates/storage/src/history/token_ids.rs`). With history `include=data`, registration and
transfer rows retain their own recorded ENSv2 token word. A non-root registry permission row
without a token uses one bounded predecessor probe at its exact block/transaction/log position,
never the current token of its name or resource. The page supplies captured publication bounds;
the query checks the selected row, its source manifest, matching readable lineage and the
same block hash for evidence at the row's height. Only the current deployment and the historical
June post-audit model support this inference. The initiating role event precedes its regeneration
marker, so its token is the old token.
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/access-control/EnhancedAccessControl.sol:L280-L287 @ ens_v2_sepolia_20261001@07e55a05)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L577-L587 @ ens_v2_sepolia_20261001@07e55a05)
(upstream: .refs/ens_v2_sepolia_20260629/contracts/src/registry/PermissionedRegistry.sol:L529-L538 @ ens_v2_sepolia_20260629@ccaeb58b)
Deprecated pre-audit permission rows without direct token evidence omit the token: that model
calls the mint receiver before emitting its regeneration marker, so a predecessor alone cannot
prove a callback's token. Direct recorded registration/transfer tokens remain supported.
(upstream: .refs/ens_v2_sepolia_dev/contracts/src/registry/PermissionedRegistry.sol:L451-L462 @ ens_v2_sepolia_dev@554c309b)
(upstream: .refs/ens_v2_sepolia_dev/contracts/src/erc1155/ERC1155Singleton.sol:L245-L261 @ ens_v2_sepolia_dev@554c309b)
The caller uses a short read-only repeatable-read context snapshot and revalidates the page's
Interpret redo fence after enrichment. This changes no row selection, counts, cursors or stored
data. Missing evidence omits the field; a malformed selected token fails closed. Pages without
`include=data`, and pages with only direct token evidence, need no predecessor query.

`storage:history.payment_values` (`crates/storage/src/history/payment_values.rs`) supplements
only the selected page's existing ENSv2 registration grants and Sepolia ENSv1 numeric renewals.
It probes normalized observations by exact chain/block-hash/transaction position using the
existing block index. At most two matching candidates are retained to prove uniqueness; a
contradiction or ambiguity yields no supplement. ENSv2 registration additionally proves the
same name/token, registrar sender and resource linkage within that transaction. Sepolia renewal
requires the producing manifest's declared controller, matching name/expiry and no intervening
numeric renewal. Only small payment objects return to the API. Token and payment reads share
the page context's read-only snapshot and the surrounding redo fence. No normalized event is
updated, inserted or newly exposed as a history row.

`project:families.hydrate.text.select` reads changed selector keys and the ordered share from
`project_text_hydration_work_order_idx`. Its reserved old-work scan checks eligibility through
keyed source and dependency probes before limiting the share; inactive overlays retain their
ordinary cleanup path. The reverse selector uses
`project_reverse_hydration_work_active_idx` and `_stale_idx` before joining tuple state.
`project:families.hydrate.reverse.keys` finds dependents through
`project_reverse_tuple_node_idx`, `project_reverse_tuple_claim_idx`, and
`project_reverse_node_claim_event_idx`; the reverse selector's resource-pointer lookup uses
`project_resource_pointer_hydration_node_idx`. All are indexes on Project-owned tables.
Text dependency selection uses the existing value primary-key prefixes for resolver and
partition. Work-table deletion and insertion use the same source primary keys.

Schema-migration `20260930220000_project_hydration_work.sql` takes the family marker lock
and resets family state on first installation, atomically with creating both derived work
tables. Fresh baselines have the same tables and indexes. Reapplying the migration when both
tables exist preserves publication. The changed Project source rotates the interpreter content
hash; adoption follows the existing Interpret redo and installed Project rebuild policy.

Child pages and counts calculate authority-arm agreement once per child across the candidate
relation. Exact filtered totals still require evaluating every eligible child, even for a small
`page_size`. Display-name ordering uses label preimages with the documented placeholder
fallback; keyset pagination bounds the returned rows, while the count and ordering evaluate
the filtered child relation. A registry's labels page and count build only the ENSv2
candidates under a parent whose current subregistry is that registry, and evaluate the
ENSv1 and Basenames edges only for those children, since another arm can only refuse a child
that also has an ENSv2 candidate.

The permission reader adds four read-only indexes on Interpret-owned
`normalized_events`, installed by schema-migration
`20261005200000_registry_permission_history_indexes.sql` and the phase baseline.
`registry_support_origins` uses `normalized_events_registry_origin_idx` to
seek at most two canonical factory origins by chain/proxy and semantic event
order. `registry_support_announcements` uses
`normalized_events_registry_announcement_idx` to seek at most two ordinary
`RegistryCreated` facts by chain/emitter and block/log/identity order. Its literal
family, event-kind, activated-visibility and readable-canonicality predicate
avoids scanning unrelated registry history, including when no announcement exists.
`registry_support_departure` probes canonical upgrades of the registry's proxy away from the
implementation of its factory origin. Schema-migration
`20261027150000_registry_permission_departure_index.sql` and the phase baseline add
`normalized_events_registry_departure_idx`, keyed by chain, proxy, implementation and block,
for every declared implementation of every deployment. The probe reads the proxy's rows
either side of the origin's implementation and its rows with no implementation, so it never
visits a same-code upgrade and stops at the first departure.
The four per-implementation sparse indexes the earlier migrations added,
`normalized_events_wrapper_departure_idx`, `normalized_events_user_registry_departure_idx`,
`normalized_events_mainnet_wrapper_departure_idx` and
`normalized_events_mainnet_user_registry_departure_idx`, stay installed and no query reads
them.
The partial predicates match the production queries under generic plans, include
malformed/null targets, and deliberately do not filter consumer visibility. They change no
Interpret row.
The F16 reverse parent-entry index finds only registries associated with an
ownership/approval candidate. The same schema-migration adds
`project_grant_registry_parent_idx` on Project-owned `project_grant`: chain,
subject and the root grant’s registry address, restricted to root grants.
Each candidate probes its virtual parent’s grant on that one registry, avoiding
a join against every child registry for which the parent holds root roles.
The new candidate arms expose ordinary owner/subject equality alongside the
public bytewise key order so existing ownership/approval indexes remain usable.
No new projected classification or holder rows are stored. The concurrent
prebuild validates each index against its actual relation; a populated
`project_grant` requires its own prebuilt index even when `normalized_events`
is empty. API startup already requires `project_grant`; its deployment grant
list additionally requires
`project_ens_v2_registry_parent` for this reader.

Family indexes serve these concrete readers:

- Expiring names select from the name summary's expiry selector through
  `project_name_summary_expiry_idx` (a namespace's listable names by expiry) and
  `project_name_summary_authority_expiry_idx` (the same within one public authority), joined
  to `name_surfaces` by its primary key for the name order within one expiry. A name is
  ordered, matched against `parent` and continued by its served name: its raw name, or for a
  surface that stores no raw bytes the name built from its label hashes, the same text its
  composed row carries. The family step maintains both indexes.
- A resolver's bound names (`GET /v1/resolvers/{chain_id}/{address}`) select from the name
  summary's bound-name selector, `resolver_chain_id`, `resolver_address`,
  `resolver_listing_eligible` and `resolver_support_exempt`, which the family step writes
  from the same composition and rule text as the listing's own check
  (`families/name/bound_rules.rs`). The page first reads the resolver's binding-enumeration
  support from its classification row, on the page's snapshot. A supported resolver's page is
  one range of `project_name_summary_bound_order_idx` from the cursor, by `order_name`,
  `namespace` and `namehash`. An unsupported resolver lists only the names exempt from the
  capability gate, and its page is one range of `project_name_summary_bound_exempt_order_idx`,
  the same key over the exempt names alone. So a page reads at most one name past its last,
  whatever share of the resolver's names the gate leaves out. `order_name` is the name rendered
  from chain data alone: the raw name, else each label as `[<labelhash>]`, cut to its first
  2000 bytes (`bound_rules::order_name`, from the surface alone). The index leaves out a raw name over 2000 bytes, as search does. The
  surface fences run once for each summary row the range reads, as a scalar subquery, so
  either plan stops after the page's last name and never joins every surface. Only the page's
  names are composed, and the listing rules run again over them. The page shows each name as
  served, imported preimages included. The capability gate is never stored, because a
  classification can change while no name is composed again. `include=total_count` counts
  the same names on the same snapshot with the page's statement under a limit: the same index
  range in page order, the surface fences as the same scalar subquery, and no cursor. It stops
  after 100,001 names pass the fences, and the API serves `null` above 100,000. So a count
  reads index rows in page order until 100,001 pass, whatever the resolver's size. The
  fences are not written as `EXISTS`, which the planner can run as a semi-join that hashes
  every surface before the first row, past any limit. The count is sent unprepared, inside a
  savepoint that sets `plan_cache_mode = force_custom_plan`, so PostgreSQL plans each count
  with the resolver's own values and limit even on a session set to `force_generic_plan`.
  The savepoint also sets `enable_sort = off`. A resolver whose size the planner estimates
  below the limit would otherwise be read by a bitmap scan of every listed row, each probed
  by the fences, and then sorted. Without a sort only the index range in page order meets the
  count's order.
  Interpret writes a surface's raw bytes and its shadow
  state in place when it observes a preimage for it, and keeps the surface's block. The summary
  writer reads them as the composed block does (`loaders::surfaces_at`): only when the surface's
  preimage witness is a readable `PreimageObserved` at or below the block. Otherwise the surface
  counts as active and without raw bytes. The family step composes the name again at the
  witness's block, which its name selection reads (`PreimageObserved`). So the stored order
  name, raw name, and exempt and textless selection depend only on evidence at or below the
  composed block, wherever Interpret is. Every surface at or below the block has a summary row.
  One the block does not compose, such as a shadow, stores only `zero_owner`, with no
  bound-name selector, so no bound-name page or count reads it. A witness repair
  inside an Interpret redo above the marker changes nothing Project published. One at or below
  it stamps a Project redo, whose undo restores the rows it composed. A surface that stores raw
  bytes and names no witness is read as stored. When an Interpret redo releases such a raw name,
  the family step's first block sweeps the summaries whose stored `raw_name` their surface no
  longer stores. Until the family step composes a name again it stays at its stored order name
  and is shown as served. An imported label preimage changes no stored value.
  `project_named_resource_pointer_resolver_idx` and `project_registry_pointer_resolver_idx`
  remain, though the listing no longer reads them.
- Name-summary recomposition uses `project_name_summary_recompose_idx`,
  `project_binding_candidate_predecessor_idx`, `project_binding_candidate_lease_idx`,
  `project_lifecycle_association_target_idx` and `project_registry_owner_event_resource_idx`;
  zero-owner attribution uses `project_registry_owner_event_name_idx`. A Universal Resolver
  proxy upgrade recomposes no name summary. Project reclassifies retained proxy rows when
  its captured manifest set changes or a current proxy declaration starts. These changes
  use the same undo journal. Retired addresses keep their latest upgrade without retaining
  the current client-facing role.
- The subnames page, the registry labels page and the child counts read the child listing
  family F17 ([projections](projections.md#child-listing)). A page is one range of the sort's
  index from the cursor, ascending forwards and descending backwards, with no sort step:
  `project_child_listing_name_idx` for the name sort,
  `project_child_listing_expires_idx` and `project_child_listing_registered_idx` for the
  timestamp sorts, `project_child_listing_labels_idx` for a registry's labels and
  `project_child_listing_label_owners_idx` for an `owner` filter. Each leads with `(chain_id,
  parent_logical_name_id)` and ends with `display_key` and `child_logical_name_id`.
  `display_key` is `COLLATE "C"`, so a `q` prefix is a range of it under any database
  collation, rechecked against the stored name. The name index carries the expiry filter's
  columns, so a total filtered by `include_expired=false` alone can be counted from the index
  alone. An unfiltered total is a primary-key read
  of `project_child_listing_count`. The family step reads
  `project_child_listing_recompose_idx` for the rows the migration gate drops at a block's time,
  `project_parent_subregistry_address_idx` for the names whose subregistry an address window
  moves, and the partial GIN index `project_child_listing_unhealed_idx` on
  `unhealed_labelhashes` for the rows whose stored name still spells an observed label as
  `[labelhash]`. All are installed by the phase baseline and
  `20261103120000_project_child_listing.sql`.
- The children relation, which composes the listing rows and spells a page row's label
  placeholders again at read, checks that an ENSv1 or Basenames edge is its child's latest across
  parents through `project_child_edge_candidate_child_idx`, by chain, namespace and child
  node, and finds a registry instance's ENSv2 registrations through
  `project_child_registration_state_registry_idx`; both primary keys lead with a column
  those lookups do not bind. The registry children an address owns read their edges through
  the same index by their candidate nodes rather than by parent.
- The same child reads, and the registry children an address owns, find the registrar lease
  events of a child with no name surface through `project_lifecycle_event_namehash_idx`, by
  chain and the child node, to tell whether its lease has been released and who holds it; the
  primary key leads with the lease's resource, which the child does not know. Children with an
  active named surface at the clock never probe, and the child counts read neither probe.
- The name-ordered search walk (`storage:families.name.search_candidates`) can read
  `name_surfaces_name_order_idx` in page order, `(raw_name, namespace, namehash,
  logical_name_id)` over active, readable surfaces, with the keyset cursor as the index
  condition and no sort. The planner chooses it on cost. Its predicate leaves out names longer
  than 2000 bytes, because a btree entry larger than about 2.7 KB fails the insert, and the
  walk carries the same bound, so those names are never listed there. A `LIKE` prefix becomes an index range only on a database whose collation PostgreSQL
  recognises as C (`C` or `POSIX`); under any other collation it filters the ordered scan.
  Search orders, filters and continues in SQL alone, under the database collation throughout.
- The search walk runs its statement for the surfaces with raw bytes as the first arm of a
  `UNION ALL`. That statement's text is unchanged. The second arm walks the surfaces without raw bytes: it
  computes each one's [rendered name](glossary.md#rendered-name) before its `LIMIT`, applies
  the same filters and keyset cursor to that name, and has no length bound. The two arms are
  merged in served-name order. The second arm is guarded by a test that any surface without
  raw bytes exists; the test reads no column of the statement around it, so it runs once, and
  the arm is not executed when it is false. The test steps through the namespaces and, for
  each, probes `name_surfaces_project_suffix_hash_idx`, whose expression
  `hash_array_extended(raw_labels, 0)` is NULL exactly for a row without raw bytes; the arm
  can reach its rows through the same index when the statement names the namespace. With no
  such surface the cost is those probes. The cost of rendering before `LIMIT` with a large
  population of such surfaces has not been measured.
- A prefix search over a class of [search documents](#durable-search-data) with more than
  1,024 postings for every term of the prefix reads `name_search_documents`, one statement
  per bucket length (`storage:families.name.search_candidates.prefix1` to `prefix3`). Each
  walks `name_search_documents_prefix{k}_idx`, `(spelling_class, left(name, k), name,
  namespace, namehash)` over the raw-backed and short structural classes. Equality on the
  class and on the first `k` characters of the prefix leaves the entries in page order under
  the database collation, so the keyset cursor is the start key and the page limit stops the
  walk. Every index condition is a plain equality or the cursor, so a generic plan can take
  the same path. That bounds what a short prefix reads by the page, not by the names that
  sort before it. A prefix of four or more characters reads the three-character bucket and
  filters it by the prefix. A class with at most 1,024 postings for some term reads its
  matching documents by id instead. A contains or exact search over a raw-backed or short
  structural class with more than 1,024 postings for every term walks
  `name_surfaces_name_order_idx` (raw-backed) or `name_search_documents_structural_order_idx`
  (short structural) in name order, as before. The long structural class, names over 2000
  bytes, reads every posting id of its first term in that state, in any match mode, and then
  those documents by id.
- The address-names walk (`storage:families.records.address_name_walk`) orders one address's
  candidate names, read from `project_address_name_index` by its primary key, by their sort
  key: the `name_surfaces` and `project_name_summary` primary keys, one probe per candidate,
  then a sort of that address's candidates only. Its closure read
  (`storage:families.records.address_name_walk_closure`) finds the names bound to the walked
  resources through `project_binding_candidate_resource_idx`. The `relation=resolves_to`
  walk orders the names `storage:families.records.names_reaching_resources` returns for the
  address's candidate resources the same way, and its closure reruns that statement for the
  resources it reached.
- Permission pages use `project_grant_subject_idx`, `project_grant_scope_idx`,
  `project_account_approval_subject_idx`, `project_registry_binding_observation_resource_idx`
  and `project_registry_binding_observation_owner_idx`. Their registry lookups also read
  `project_registry_binding_observation_target_idx`, the
  `project_registry_binding_observation` primary key and
  `project_binding_candidate_resource_idx`.
- The resolver links page (`storage:families.topology.resolver_links`, for
  `GET /v1/resolvers/{chain_id}/{address}/links`) walks `project_resolver_link_order_idx`,
  `(chain_id, resolver_address, lpad(record_id, 78, '0'), node)` over the links with a
  non-zero record, in page order from the keyset cursor, and stops at the page size. Only the
  page's links are rendered with their names and link events. The total counts the resolver's
  links on the same snapshot, so it reads all of them. Schema-migration
  `20261103130000_project_resolver_link_order_index.sql` adds the index.
  `crates/storage/src/families/topology/collections_tests.rs` checks the plan under both plan
  modes and compares every page with the statement it replaced.
- The role-holder page (`storage:families.topology.resolvers_by_role_holder`, for
  `GET /v1/resolvers?role_holder=`) reads `project_grant_resolver_role_holder_idx`,
  `(subject COLLATE "C", scope COLLATE "C")` over the grants with scope kind `resolver`, not
  revoked, whose grant source is an `EACRolesChanged` log. Its index condition carries the
  holder and the page's scope range, so the page reads only the holder's live ENSv2 EAC
  resolver grants from the cursor. It never reads the derived ENSv1 and Basenames resolver
  authority rows, which share the scope kind and far outnumber them. The statement carries the
  index predicate as literals, so the index qualifies under generic plans too. Schema-migration
  `20261112140000_project_grant_resolver_role_holder_index.sql` adopts the index. It is
  advisory: an operator prebuilds it with
  [`ops/resolver-role-holder-index/install.sql`](../ops/resolver-role-holder-index/README.md),
  the phase runner never builds it, and the API starts and serves without it, with a WARN at
  startup. Without it the page returns the same rows and reads every grant of the holder
  through `project_grant_subject_resource_idx`.
  `crates/storage/src/families/topology/role_holder_tests.rs` checks the plan under both plan
  modes.
- The [ENSv2 registry entry](projections.md#ensv2-registry-entries) tables carry the indexes
  the registry operator read will use, two of which no reader uses yet:
  `project_ens_v2_entry_owner_owner_idx` `(chain_id, owner, registry, entry_key)` over rows
  with an owner, from an approval's owner to the entries it owns in the approving registry;
  `project_ens_v2_entry_owner_resource_idx` `(chain_id, resource_id)` over rows with a
  resource, from a served resource to its entry; and
  `project_ens_v2_registry_parent_entry_idx` `(chain_id, parent, parent_entry_key)` over rows
  with a parent, from a parent entry to the registries that name it. Schema-migration
  `20261005140000_project_ens_v2_registry_entries.sql` adds the two tables and these indexes.
  One of the three now has a reader: `project:families.resolution_paths.prepare` reads
  `project_ens_v2_entry_owner_resource_idx` in its `slots` and `chains` steps, listed below.
  The permission reads probe the same index for the entries of released registrations
  (`storage:families.control.permissions.live_entries`).
- The composed name reader's resource pointer lookup
  (`storage:families.name.resource_pointers`) can probe `project_resource_pointer_pkey` by
  resource and the partial `project_resource_pointer_root_node_idx` (ENSv2 root registry
  pointers only) by namespace and namehash, joined by a BitmapOr; the planner chooses that
  path on cost, and the plan test pins it for a selective request.
- A follow block's name-summary work list (`project:families.derived.summary_names`) reads
  the registry events and name surfaces of the blocks after the family marker's through
  `normalized_events_chain_block_number_idx` (or its descending twin) and
  `name_surfaces_chain_block_number_idx`, with the marker's block bound as a parameter, and
  each such event's resource through `normalized_events_resource_history_idx`. Name-summary
  composition looks names up through `project_lifecycle_key_state_name_idx` (beside the key
  state primary key, joined by a BitmapOr) and `project_name_state_name_idx`, since
  `project_name_state`'s primary key leads with the namespace.
- The direct read's [alias path](glossary.md#alias-path) walk reads each entry
  (`storage:families.alias_path.entry`) by the `project_ens_v2_entry_owner` primary key, and
  each hop's subregistry pointer (`storage:families.alias_path.entry_pointer`) through
  `normalized_events_resource_history_idx`, as `storage:families.name.resolution_entry_pointers`
  does. The leaf's canonical name (`storage:families.alias_path.association`) reads
  `project_lifecycle_association_target_idx`, and its check for a later binding release
  reads `normalized_events_resource_history_idx`. The walk takes its root registry from the
  family marker. No index is added.


Three read-only indexes serve other API reads. The baselines and
`20261028120000_serving_read_indexes.sql` install them. They change no row:

| Index | Table and writer | Serves |
| --- | --- | --- |
| `chain_lineage_timestamp_idx` | `chain_lineage`, Ingest | the history timestamp window (`resolve_chain_block_ranges`): the first readable block at or after a `from_timestamp` bound and the last at or before a `to_timestamp` bound, one ordered probe for each |
| `project_resource_pointer_namehash_resolver_idx` | `project_resource_pointer`, Project | the `resolves_to` candidates (`candidates.rs` under `crates/storage/src/families/records`): the resource pointers at an inverse-index row's node or name and resolver |
| `project_registry_pointer_resource_idx` | `project_registry_pointer`, Project | `storage:families.records.names_reaching_resources`: the registry pointers on each candidate resource |

The timestamp index has no canonicality column. The window statement filters each probed
row's state, and readable blocks are almost every row of the table.

Interpret writes `discovery_edges` and `contract_instance_addresses`. A phase
that reads them may add read-only indexes through its own schema-migration, never
changing a row, when it records each index here with the statement it serves.
The owned key families add six, named for their reader:

| Index | Serves |
| --- | --- |
| `project_families_discovery_edges_resolver_from_block_idx` | `project:families.classification.activated`: resolver edges that start at the block. `project:families.input.work_blocks`: the walk of resolver edges that start in the requested range, one ordered step to each next start block |
| `project_families_discovery_edges_resolver_to_block_idx` | `project:families.classification.activated`: resolver edges that stop at the block. `project:families.input.work_blocks`: the walk of resolver edges that stop in the requested range, one ordered step to each next stop block |
| `project_families_contract_instance_addresses_from_block_idx` | `project:families.classification.activated`: contract addresses that start at the block. `project:families.input.work_blocks`: the walk of addresses that start in the requested range, one ordered step to each next start block, and the addresses that start at each block it reaches |
| `project_families_contract_instance_addresses_to_block_idx` | `project:families.classification.activated`: contract addresses that stop at the block. `project:families.input.work_blocks`: the walk of addresses that stop in the requested range, one ordered step to each next stop block, and the addresses that stop at each block it reaches |
| `project_families_discovery_edges_resolver_destination_idx` | `project:families.classification.activated`: whether an address that starts or stops at the block is any resolver edge's destination, deactivated edges included. `project:families.input.work_blocks`: the same test for each address at a block an address walk reaches, as one ordered step per address to the lowest resolver edge destination at or above its instance |
| `project_families_discovery_edges_resolver_admission_idx` | `project:families.classification.classify`: one active resolver edge per active manifest to each touched resolver's contract instance |

Interpret also writes `name_surfaces`. The API's name-ordered reader adds a read-only index on
it, installed by the identity baseline and its own schema-migration and changing no row:

| Index | Serves |
| --- | --- |
| `name_surfaces_name_order_idx` | `storage:families.name.search_candidates`: readable surfaces in name order after the keyset cursor |

The expiring listing of `GET /v1/names` with `parent` adds one more, installed by the identity
baseline and `20261104120000_name_surfaces_project_parent_key_index.sql` and changing no row:

| Index | Serves |
| --- | --- |
| `name_surfaces_project_parent_key_idx` | `storage:families.name.expiring_names` and `storage:families.name.expiring_union`: the surfaces one label below a parent, by namespace and the hash of their labelhashes after the first |

It is a btree on `(namespace, hash_array_extended(entry_key_hashes(labelhashes[2:]), 0))` over
every surface. It is not partial, because PostgreSQL estimates an expression from an index's
statistics only when the index has no predicate. The statement keeps its visibility and
root-name terms as filters. The statement also compares
the labelhashes after the first with the parent's path, so a hash collision never lists a name.
A parent with few names below it is read from this index. A parent above most names, such as
`eth`, is read from `project_name_summary_expiry_idx`, with the key compared on each row. With a
parent, both statements run unprepared, so each is planned with its own parent and the index statistics
choose between the two. `crates/storage/src/families/name/list/expiring/parent_tests.rs` checks
the rows of every parent class and the rows each plan examines. Interpret pays one btree entry
when it inserts a surface.

Interpret and the verified label-preimage importer write `name_search_documents`. The
API's prefix search adds three read-only indexes on it, installed by the identity baseline
and `20261029120000_search_prefix_bucket_indexes.sql` and changing no row:

| Index | Serves |
| --- | --- |
| `name_search_documents_prefix1_idx` | `storage:families.name.search_candidates.prefix1`: a dense class's one-character prefix bucket in name order after the keyset cursor |
| `name_search_documents_prefix2_idx` | `storage:families.name.search_candidates.prefix2`: the same for a two-character prefix |
| `name_search_documents_prefix3_idx` | `storage:families.name.search_candidates.prefix3`: the same for a prefix of three or more characters, filtered by the whole prefix |

The same reader and Project's raw-name sweep
(`project:families.derived.summary_raw_name_sweep`) also read
`name_surfaces_project_suffix_hash_idx`, which the identity baseline and
`20260923140000_project_name_surfaces_label_indexes.sql` install on
`(namespace, hash_array_extended(raw_labels, 0))`. They use it to find the surfaces that
store no raw bytes, whose indexed expression is NULL, and to learn that none exists. The sweep
runs on the first family block after a completed Interpret redo attempt and reads every such
surface of the chain once.

An Interpret redo finds the surfaces whose raw labels lost their
[preimage witness](glossary.md#preimage-witness) through two partial indexes of Interpret's
own, installed by the identity baseline and
`20261027140000_name_surfaces_lost_witness_indexes.sql`. They change no row:

| Index | Serves |
| --- | --- |
| `name_surfaces_released_witness_idx` | `interpret:identity_search.redo_names` and `interpret:reanchor.repair_preimage_witnesses`: surfaces that keep raw labels without a witness |
| `name_surfaces_byte_shadow_idx` | the same two statements: byte-oriented shadows, each probed for a readable witness, because a redo keeps their witness when it deletes the event |

The same statements find the witnesses on orphaned blocks from the orphaned `chain_lineage`
rows, through `chain_lineage_state_idx` and `normalized_events_block_idx`. No statement reads
every surface of the chain.

Project's selection of the names under a changed ENSv2 path
(`project:families.resolution_paths.prepare`, see
[projections](projections.md#owned-key-families)) adds two read-only indexes on
`name_surfaces` and one function. The identity baseline and
`20261012120000_name_surfaces_project_path_indexes.sql` install them. They change no row:

| Index | Serves |
| --- | --- |
| `name_surfaces_project_path_hash_idx` | `project:families.resolution_paths.prepare`, step `source_ancestors`: the ancestors of a touched name, one probe for each suffix of its label hash path |
| `name_surfaces_project_entry_keys_idx` | `project:families.resolution_paths.prepare`, steps `candidates` and `affected`: the surfaces that hold the key of an entry that points at a changed registry, one key per probe. The surfaces that hold a changed root registry entry's label, one key per probe. The surfaces that hold a changed ENSv2 entry's label and the key of an entry that points at its registry, two or three key hashes in one probe (the third from step `chains`). The names under a changed path, found by its first label |

The same statement finds the entries that point at a registry changed in the
publication or holding a changed entry, and the ENSv1→ENSv2 migration evidence
of a touched name's ancestors, through
four indexes that already exist. It adds none:

| Index | Serves |
| --- | --- |
| `normalized_events_v2_key_probe_idx` | `project:families.resolution_paths.prepare`, step `slots`: the `SubregistryChanged` events that name a changed registry or the registry of a changed entry, one probe for each registry. Step `chains`: the same events for each registry above, when a changed entry has the key of an entry that points at its registry, one probe for each registry it climbs to |
| `project_ens_v2_entry_owner_resource_idx` | the same step: the entry of each such event's resource |
| `normalized_events_resource_history_idx` | the same step: the events of that resource, for an entry row that holds no resource yet and is tied to its pointer by the event that last wrote it. The `reached` step reads each entry's latest pointer through the same index |
| `normalized_events_name_history_idx` | `project:families.resolution_paths.prepare`, step `changed_registries`: the `MigrationApplied` events of each ancestor of a touched name |

`normalized_events_v2_key_probe_idx` is an index of Interpret's lookahead loader
(see [walk index set](#walk-index-set)). The `slots` and `chains` steps repeat
the index's array expression and its two predicates, so a change to that index
must change the steps with it. The plan tests
`the_registry_route_probes_read_their_indexes` and
`the_changed_entry_probes_read_their_indexes` fail when a step stops reading
the index.

- `name_surfaces_project_path_hash_idx` is a btree on
  `(namespace, hash_array_extended(labelhashes, 0))`.
- `name_surfaces_project_entry_keys_idx` is a GIN index on `entry_key_hashes(labelhashes)`.
  An ENSv2 registry keys an entry by the label hash with its low 32 bits cleared
  (upstream: .refs/ens_v2_sepolia_20261001/contracts/src/utils/LibLabel.sol:L7-L16 @ ens_v2_sepolia_20261001@07e55a05)
  (upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L677-L693 @ ens_v2_sepolia_20261001@07e55a05).
  The function `entry_key_hashes` gives one 64-bit hash of that key for each label hash,
  in label order.
- Both hold fixed-size hashes, so no label can make an entry too large. The statement also
  compares the label hashes themselves, so a hash collision never changes its result.
- Neither index is partial. The statement reads surfaces of every visibility and chain
  state as path members and filters only the names it selects.
- Interpret pays for them when it inserts a surface: one btree entry, and one GIN entry for
  each label.

History's record attribution (`crates/storage/src/history/attribution`) adds two read-only
indexes on `normalized_events`, installed by the normalized-events baseline and
`20261003120000_normalized_events_record_id_attribution_indexes.sql` and changing no row:

| Index | Serves |
| --- | --- |
| `normalized_events_record_id_write_idx` | `push_record_link_arm` in `history/attribution/sql.rs`: a selected record's `RecordChanged` writes by chain, resolver and record id |
| `normalized_events_record_id_link_idx` | the `links` CTE of `push_record_link_ctes` in `history/attribution/sql.rs`: the `ResolverRecordLinked` rows on a pointer's chain and resolver at its node or the zero node |

The Project [address-history catalogue](glossary.md#address-history-catalogue) adds no event
payload copies. Its chain-owned
`project_address_history_anchor` rows pack independent current and historical address/name
or address/resource relations; current name rows retain their selected resource after
Project validates the cited relation position. `project_history_source` holds shared source bounds and conservative
event-kind/record-key summaries. `project_history_source_edge` records resource-to-resolver
source reachability and pointer/link provenance. Project journals these facts and writes
`project_history_catalogue_marker` in the same transaction as its family publication. A
rebuild's composition pass builds the three tables once at its block instead, from set-based
statements in key partitions, and journals nothing
([projections](projections.md#owned-key-families)).
The reader requires the catalogue version, content hash, publication sequence and block/hash
to match the captured family publication. Missing or incomplete catalogue state is stale.
An ordinary publication between API admission and the read snapshot retains the original
bound through the authoritative history reader in that same transaction.

The catalogue migration replaces four existing normalized-event index definitions, preserving
their equality prefixes and readable-row predicates. On populated databases it adopts
validated [concurrent prebuilds](../ops/address-history-catalogue-indexes/README.md) by name;
it refuses missing candidates before dropping any old index. Their order suffix is the full public
history comparator, so a bounded source prefix needs no complete source-history sort:

| Index | Additional statement served |
| --- | --- |
| `normalized_events_name_history_idx` | `history/address_walk/catalogue_source.rs`: direct events for one logical name |
| `normalized_events_resource_history_idx` | the same reader: direct events for one resource |
| `normalized_events_project_node_history_idx` | the same reader and `project:history.source_envelopes`: chain/node record events |
| `normalized_events_record_id_write_idx` | the same reader and `project:history.source_envelopes`: chain/resolver/record-ID writes |

The new suffix keeps block, chain where not fixed, block hash, transaction, log and event
identity order, including null placement. Existing Project and Interpret consumers retain
their leading name/resource/node/record-ID probes. The replaced indexes are not kept as
duplicates. Catalogue masks and 256-block ranges only reject impossible candidates; exact
relation, duplicate and record attribution checks still decide returned events and counts.

Conservative catalogue work discovery also visits noncanonical events: a retired or no longer
readable fact can still identify a key whose old membership needs removal. Two complementary
indexes, `normalized_events_history_discovery_name_idx` and
`normalized_events_history_discovery_resource_idx`, contain only named/resource events outside
canonical, safe and finalized states, keyed by chain, name/resource and block. Discovery keeps
the two state branches keyed before applying its publication/NULL bound, avoiding repeated
reads of unrelated unpositioned manifest history. This reads all retained history of each
touched key, including future events rejected by that bound; repeated early rebuild ranges
can revisit a deep key's future suffix. The indexes add no canonical entries or stored facts.

Project also owns `normalized_events_history_registrar_lease_idx(resource_id)` on Interpret's
`normalized_events`. It serves the lease-existence arm of
`storage:history.publication_memberships` in `history/address_evidence.rs`, also used by the
shared token-holder history matcher. Its predicate is exactly
`source_family = 'ens_v1_registrar_l1' AND canonicality_state <> 'orphaned'`: observed rows
count too, with no publication, event-kind or visibility restriction. The readable-event
resource index cannot serve that broader probe. The phase baseline and
`20261006080000_normalized_events_history_registrar_lease_index.sql` install this access path;
populated upgrades must first use the [concurrent installer](../ops/history-registrar-lease-index/README.md).
No facts, memberships, markers or hash inputs change, so this addition requires no Interpret
or Project reset and an existing rebuild can continue from its recorded progress.

The historical address membership statement (`push_historical_address_matches_query` in
`crates/storage/src/history/address_evidence.rs`), which `/v1/events?address=`,
`/v1/diagnostics/events?address=` and the address history walker send, reads three read-only
indexes on `normalized_events`. The normalized-events baseline and
`20261112150000_normalized_events_address_key_indexes.sql` install them, and populated upgrades
require the [concurrent prebuild](../ops/address-key-indexes/README.md):

| Index | Serves |
| --- | --- |
| `normalized_events_address_registrant_idx` | the `registrant` probe: rows whose `registrant` value is 42 characters long, by the lowercased value |
| `normalized_events_address_to_idx` | the `to` probe, which the token holder and ENSv2 controller arms share: rows whose `to` value is 42 characters long, by the lowercased value |
| `normalized_events_address_owner_idx` | the `owner` probe of the registry owner arm: rows whose `owner` value is 42 characters long, by the lowercased value |

Their predicates name no event kind, visibility or canonicality state, so one probe text serves
every flag combination, diagnostics included, and the statement applies those filters after the
probes. They change no rows, hash inputs, catalogue encoding or phase markers and require no
replay. The earlier kind-partial `normalized_events_address_*_match_idx` indexes stay installed
and no statement reads them.

Address history (`crates/storage/src/history/filters.rs`) adds one read-only index on
`normalized_events` for its registry root role branch, installed by the normalized-events
baseline and `20261005120000_normalized_events_address_root_permission_idx.sql` and changing no
row:

| Index | Serves |
| --- | --- |
| `normalized_events_address_root_permission_idx` | the `OrRootPermissionSubject` branch of `push_selector_filter` in `history/filters.rs`: activated, readable `RootPermissionChanged` rows by lowercased subject |

The API/storage history reader additionally owns three partial read indexes for direct
account activity. They serve `history/direct_accounts.rs` in the bounded address walker,
the catalogue bucket discovery/page probes, exact-count walks, and `/v1/events?address=`:

| Index | Serves |
| --- | --- |
| `normalized_events_history_account_owner_idx` | Account-wide operator approvals by `lower(after_state #>> '{scope,owner}')` |
| `normalized_events_history_account_subject_idx` | The same approvals by `lower(after_state ->> 'subject')` |
| `normalized_events_history_reverse_address_idx` | Reverse events by `lower(after_state ->> 'address')` |

All three select activated events with readable canonicality. The approval indexes additionally
require the retained account scope and operator relation. The phase baseline and
`20261006160000_normalized_events_history_direct_account_indexes.sql` carry the same definitions;
populated upgrades require the [concurrent prebuild and verifier](../ops/history-direct-account-indexes/README.md).
They change no rows, hash inputs, catalogue encoding or phase markers and require no replay.

History's registry handoff read (`load_history_registry_handoffs` in
`crates/storage/src/history/registry_handoffs.rs`) reads two indexes on `normalized_events`
for its owner arms. The normalized-events baseline installs both.
`20260917131000_project_scoped_history_indexes.sql` installs the first, and
`20261102130000_normalized_events_v1_transfer_node_index.sql` the second:

| Index | Serves |
| --- | --- |
| `normalized_events_project_name_child_idx` | the `SubregistryChanged` arm of `owner_probe`: the `SubregistryChanged` events of one name in source family `ens_v1_registry_l1`, by chain and name key, the namespace joined by `:` to `lower(after_state ->> 'child_node')` |
| `normalized_events_v1_transfer_node_idx` | the `AuthorityTransferred` arm of `owner_probe`: the `AuthorityTransferred` events with source event `Transfer` of one name in source family `ens_v1_registry_l1`, by chain and name key, the namespace joined by `:` to `lower(after_state ->> 'node')` |

Neither index restricts `consumer_visibility`. The statement filters it.

The Transfer arm needs its own partial index. A registry `NewOwner(node, label, owner)` log is
stored as a `SubregistryChanged` and an `AuthorityTransferred` event, and both carry the parent
in `after_state ->> 'node'`. `normalized_events_project_name_node_idx` has the same key and
admits both, so under a top-level node such as `eth` it holds every second-level name's
`NewOwner` events, and none of them is a `Transfer`. The Transfer arm read through it visits
every one of them and keeps none, and it cannot stop early, because an arm that finds nothing
reads its whole key range before the `LIMIT 1` above it is decided.
`normalized_events_v1_transfer_node_idx` admits `Transfer` events only, so the same arm reads
the parent's own transfers and nothing else. The handoff read no longer uses
`normalized_events_project_name_node_idx`.

`history/registry_handoffs_tests.rs` checks that each arm reads its index, and that the
Transfer arms under a parent with many children read none of the children's rows.

A registry's role counts (`registry_role_count` and `label_role_counts` in
`apps/api/src/v2/registries/role_counts.rs`) read one index on `normalized_events`. The
registry detail route and its labels route run them with `include=counts`. The
normalized-events baseline and `20261102140000_normalized_events_registry_roles_index.sql`
install it:

| Index | Serves |
| --- | --- |
| `normalized_events_registry_roles_idx` | the `latest` step of `CURRENT_ROLES`: activated, readable `PermissionChanged` and `RootPermissionChanged` rows from `EACRolesChanged` in source families `ens_v2_root_l1` and `ens_v2_registry_l1` with a resource and a subject, by chain and lowercased emitting registry, then in the statement's `DISTINCT ON` order |

Its predicate is the statement's constant terms on `normalized_events`, so it holds only the
rows the statement reads. The lineage join, the block bound and `DISTINCT ON` still drop some
of them. Its key order lets `DISTINCT ON` read it without a sort. Without it the statement reads
`normalized_events_emitter_history_idx`, which holds every event the registry emitted, and
drops every row that is not a role change.
`apps/api/src/tests/v2_registry_role_counts_index.rs` checks that both statements read the
index under custom and generic plans and return what the unindexed read returns.

A `/v1/events` page filtered by `resolver` alone, or with kind, namespace, block or time filters,
reads three arms (`crates/storage/src/history/resolver_source.rs`): the events the resolver
emitted, the pointers set to it and the pointers cleared from it. Each arm reads its own index
and hands the page at most one page of rows with a block and one page of rows without. A page
that combines `resolver` with `name`, `registration_id`, `address` or, without a record key,
`contract_address` has no such limit. With `registration_id` it draws from the registration's own
rows: the events of its names, the events of its resources and the record writes attributed to
those resources (`crates/storage/src/history/source.rs`). Without `registration_id` it reads
`normalized_events` directly. Either way the resolver is a condition on the rows read, and the
number of rows read before the page is full is not bounded by the page size. This is deliberate:

- A name, registration or address picks its events through conditions that cannot be applied
  inside an arm before its limit. The arms would have to finish the resolver's whole history
  against them before the page could stop.
- A `contract_address` page can read `normalized_events` through that emitter's index in page
  order, which the pointer arms cannot use.

History pages filtered by one record key (`/v1/events`, name history and address history with
`record_key`) that no name, registration or address anchors read two arms per chain of their
window (`crates/storage/src/history/record_key_source.rs`): the key's `RecordChanged` rows and
the chain's `RecordVersionChanged` rows, each in page order and each stopped after one page.
A `resolver` or `contract_address` scope is the emitter equality inside both arms. Two indexes
on `normalized_events` serve the `RecordChanged` arm. The normalized-events baseline and
`20261111120000_normalized_events_record_history_indexes.sql` install them:

| Index | Serves |
| --- | --- |
| `normalized_events_record_key_history_idx` | the `RecordChanged` arm of an unscoped page: activated, canonical `RecordChanged` rows by chain and the first 256 characters of `after_state ->> 'record_key'`, newest block first |
| `normalized_events_record_emitter_key_history_idx` | the `RecordChanged` arm of a page scoped by an emitter: the same rows by chain, lowercased emitting address and key prefix, newest block first |

Both indexes key on `left(after_state ->> 'record_key', 256)`, at most 1,024 bytes, because a
whole key could pass the largest entry a btree index holds and the chain permits such keys:
`setText` takes the key as a `string` with no length check and emits it whole in `TextChanged`
(upstream: .refs/ens_v1/contracts/resolvers/profiles/TextResolver.sol:L15-L22 @ ens_v1@91c966f).
Stored keys longer than the indexed prefix exist. The arm matches the prefix in its index
condition and the whole key on the row, so two keys that share their first 256 characters are
told apart. The arm has every equality the read carries
in its index condition, so it reads at most one page of entries, and one probe for a key with
no write on the chain. The lineage, namespace, window and duplicate conditions still drop some
rows inside the arm, before its limit. A scoped read needs the emitter-led index. The key index
would walk every write of a common key looking for one emitter, and
`normalized_events_emitter_history_idx` would walk every event of a large resolver looking for
one key.

The `RecordVersionChanged` arm reads `normalized_events_projection_idx` with the kind, the
canonical states and the chain in its index condition, and sorts the chain's record-version
resets. It reads at most the chain's `RecordVersionChanged` events and no `RecordChanged` row,
scoped or not, so its cost grows with the chain's record-version resets.

Pages on the record arms are sent unprepared, scoped or not, so each is planned with its own
values, and anchored pages keep their prepared statements. The planner's choice of the
emitter-led index for a scoped arm does not rest on the values: PostgreSQL uses no statistics
from the expressions of a partial index, so each expression equality gets the same default
selectivity whatever the key or emitter, and the emitter-led index matches three equalities
where the key index matches two. Extended statistics on either expression, or a change to the
indexes' predicates, would change that estimate. Either one means reading the scoped plans
again. On a table with no statistics at all the two can tie, which the tests record.

The `include=total_count` count of a `record_key` read scoped by an emitter reads the same
arms. Each arm is an ordered scan of its index that returns at most the count's cap plus one
row, and the count is the capped sum. The arm's limit applies after its own namespace, lineage
and duplicate conditions, so the scan also reads the rows those conditions drop. Rows read per
arm are bounded by the cap plus one plus those dropped rows, for any key and any emitter, and
`history/record_key_plan_tests.rs` pins the cap plus 17 on its fixture. A bitmap over the
plain statement could not stop at the cap, and the emitter's own index read in order walks
every event of a large emitter looking for a rare key. Without
a key the count keeps the plain statement, which for `kind=RecordChanged` can read the
emitter's `RecordChanged` rows through the emitter-led index in order and stop at the cap.

Without the indexes the arms return the same rows and walk the chain's events in page order.
`history/record_key_plan_tests.rs` checks each arm's driver and bound in unprepared and custom
plans, and the rows against the plain statement with and without the indexes. It records the
generic plans and the plans before `ANALYZE` as evidence only, since these pages are never
prepared and served tables are analyzed. The
indexes are advisory ([walk index set](#walk-index-set)). The prebuild is in
[`ops/record-history-indexes/README.md`](../ops/record-history-indexes/README.md).

When an ENSv1 BaseRegistrar manifest admits ordinary numeric registration and renewal,
Interpret retains the registrar resource, token lineage, owner and expiry independently of
registrar-controller logs. A numeric event followed in its transaction by an admitted
controller event of the same kind for the same node that declares `RegistrationGranted`, with no
other numeric event of that kind for the node between them, is the controller's registration or
renewal, which the controller event interprets, so the numeric event derives no lifecycle row.
Only the Mainnet profile admits such controller events. Before an admitted plaintext label is
known, these lifecycle rows have no `logical_name_id` unless a proven registry path already
establishes the name identity or does so in the same registration transaction. The numeric
event alone creates no name surface. A previously admitted,
non-shadow preimage in the same namespace can make the name known before numeric registration;
with matching current-registry ownership setup, that registration binds the registrar resource.
A later admitted controller preimage binds the current retained ENSv1 authority, while a preimage
from another ENS source alone does not choose registrar authority. A subsequent numeric event can
bind a now-known name when the registrar remains current. Earlier resource-only rows are not rewritten.
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L130-L168 @ ens_v1@91c966f)

When an admitted controller event names a registrar lease whose label was unknown, Interpret
writes the binding and nothing else about the lease: the earlier grant, renewal, expiry and
release rows keep their null `logical_name_id` and stay keyed by the registrar `resource_id`.
A resolver set on the node before the label was known was linked to that resource alone, so the
naming event also emits one named [state-derived normalized event](glossary.md#state-derived-normalized-event)
of kind `ResolverChanged` for the current non-zero resolver. It is sourced to the registrar's
manifest at the naming event's raw position, marked `state_derived=true` and
`surface_materialization=true` with `pointer_reason=surface_materialization_current_resolver`,
and copies the link's `resolver_source_role`. Restoration reads that key only for the
`registry_old` role, so it does not rebuild the named resolver link from this row. Later
resolver writes carry the name either way, whether the interpreter kept its state or restored it
from stored events. The replay is sourced to the manifest recorded on the authority being named;
a registry-only authority opened by a registrar transfer without `reclaim` records none, and its
resolver is not replayed.
Same-transaction reconciliation does not treat this replay as a successor authority epoch of the
resource, so the binding made at that position survives.

The `NameWrapped`-derived rows that inherit the wrap's shared observation object record
`after_state.wrapped_registrar_resource_id`. Those rows are `TokenControlTransferred`,
`ExpiryChanged` and `PermissionScopeChanged`, and the authority-transition rows the wrap emits
from the same object: `AuthorityEpochChanged`, and `SurfaceBound`, `SurfaceUnbound` and the
authority `ResolverChanged` whenever the wrap emits them. The value is the
`resource_id` of the BaseRegistrar lease whose token the wrap moved into the NameWrapper, when a
registrar lease with a token lineage is the node's current authority as the log is interpreted.
On those rows the key is always present and is `null` otherwise: for a wrapped subname, which has
no registrar lease, and for a registration where a controller event creates the lease only after
`NameWrapped` in the same transaction. The wrap's holder `PermissionChanged` rows and the
`PreimageObserved` row generated for its name are built separately and do not carry the key.
Project follows a wrap to its registrar lease through this recorded
identity rather than by matching names or timestamps.
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L264-L268 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L289-L305 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/deployments/mainnet/WrappedETHRegistrarController.json:L656 @ ens_v1@91c966f)

History reads follow the same recorded identity. A product read by `registration_id` reports
the lease for NameWrapper rows whose wrapper `SurfaceBound` row names it, and the name and
resource anchors of a history read include the leases a name's wrapper bindings recorded and the
names whose wrapper bindings recorded a lease. Like every other anchor loader, the wrapper-link
loader takes the read's publication block bounds, so a link recorded above the published block
of its chain is not followed. A registration-scoped product read gathers its candidates from
three index-keyed arms (the lease's names, the resources of those names, and resolver record
writes attributed to them) and then keeps a row only when its product registration identity is
the requested lease, or when the row has no resource and falls inside a binding of that lease
that was open at the row's position. The rows that prove the requested resource is a registration
(its grant, a wrapper `SurfaceBound` row that names it, the binding a resource-less row falls
inside) also lie at or below the read's published block, so a grant Interpret has written above
the publication a read is bound to does not turn that publication's older rows, count, or cursor
anchors into registration history.

Address history (`GET /v1/addresses/{address}/history`) keeps one read-only repeatable-read
transaction in `crates/storage/src/history/address_walk/`. Address-indexed SQL joins enumerate
narrow event keys and the name/resource evidence that can admit each event. A non-holdable
PostgreSQL cursor returns at most 256 such rows per batch. Only those names requiring current
membership are composed, using the base address composer without topology or record inventory;
compact membership and attribution caches each retain at most 1,024 answers. Historical
membership reuses `address_matches.rs`: it finds names and resources held in the past from
three kinds of activated, canonical events. A current relation row counts only when the event Project cites
for it (`provenance.chain_id` and `chain_positions.block_number`) lies at or below the read's
published block of that chain, so a relation acquired after that block cannot admit the
resource's older events; a row without a cited block does not count under a bound. The name's
attachment to the row's resource is judged at or below the published block too: some
`surface_bindings` row with the row's `logical_name_id` and `resource_id` on that chain must have a
`block_number` at or below the bound, whatever block the row cites. It need not be the row's
current [surface binding](glossary.md#surface-binding): a registry owner moved away and restored
rebinds the name to the same resource above the bound while the holder held it throughout. A
resource first attached above the bound has no such row, so it does not count. The canonical read
counts canonical bindings only; the probe reads `surface_bindings` by name or resource. A row
cited above that block still counts when every registration event between the bound and the cited
one is a same-holder token transfer: the cited event (`provenance.normalized_event_id`, read by
primary key) is a `TokenControlTransferred` whose `before_state.from` and `after_state.to` both
equal the address, and every activated, canonical `RegistrationGranted`, `RegistrationReleased`
and `TokenControlTransferred` row on the cited event's resource with a block above the bound and
at or below the cited block is such a transfer too, with no ENSv2 `RegistrationReserved` row in
that range; an effective-controller row also needs no
`AuthorityTransferred`, `SurfaceBound` or `PermissionChanged` row in that range. The range is read
from `normalized_events_resource_history_idx`. Project cites the latest registration event for the
token holder and fallback controller rows, so a transfer from the holder to itself
moves the citation without changing the holder; the earliest transfer in the range names the
address as its sender, which proves the address held the name at the bound. The three
kinds of historical events are: a `RegistrationGranted` whose `registrant` is the address, a
`TokenControlTransferred` whose `to` is the address, and an `AuthorityTransferred` whose `owner`
is the address, each compared lowercased. The membership statement
(`push_historical_address_matches_query` in `crates/storage/src/history/address_evidence.rs`)
reads them through one subquery per key, `registrant`, `to` and `owner`. Each subquery holds only
the key's lowercased match and the address length of its value, ends in `OFFSET 0`, and reads
one partial expression index over every row whose value under the key is 42 characters long: `normalized_events_address_registrant_idx`,
`normalized_events_address_to_idx`, and `normalized_events_address_owner_idx`. The event kind,
visibility, canonicality, namespace, publication bound and arm filters all apply after the
subqueries. PostgreSQL keeps no statistics on a partial index's expression and estimates every
address alike, so a merged statement combined the address probes with
`normalized_events_projection_idx` over every grant and transfer of the chain. The fence leaves
the planner no such clause to combine. A row that holds the address under two keys comes from two
subqueries and yields one anchor. The indexes' expressions and predicates must stay identical to
the subqueries' text. Each candidate arm probes the name, resource, node, resolver/record
key, or selected link through the corresponding index. A lateral planning boundary keeps event
probes keyed by that address's evidence even at large cardinalities. The database may sort and
spill all address-specific candidates before returning the first batch; this bounds API memory,
not the amount of address-specific SQL work.

The same batched validator determines page membership and counts. Record attribution accepts
only requested `(resource_id, normalized_event_id)` pairs, materializes those event IDs once,
and retains all pointer/link boundary evidence needed to evaluate them correctly. It never loads
the resource's complete attributed-event set for this route. An event reached through several
names, resources, or attribution paths counts once. Fallback handoff copies choose the least
eligible event identity across the complete peer group, independently of the public cursor or
batch boundary. The API retains at most `page_size + 1` accepted IDs, one scalar count, and the
final page's payloads. The public address-history route skips counting by default and returns
`total_count: null`; `include=total_count` walks the complete collection for an exact total.
The storage reader also supports capped counting: for a cap of 10,000, it stops after 10,001
eligible events and returns a null total above the cap. This storage mode is not the public
address-history default. Page and requested count walks share the transaction and compact
caches. Name display enrichment loads base names and verified label preimages on that same snapshot.
The cursor closes on success and the transaction releases it on error or cancellation. There
is no full-address application-side anchor, payload, or attribution collection. A single name
can still require many retained facts during composition; the fixed name batch does not impose
a new bound on that name's lifecycle evidence.

The legacy full-selector reader remains in use for unpaged/diagnostic storage calls and for a
`GET /v1/events` read that combines `address` with a `name`, `registration_id` or `resolver`
anchor. A `GET /v1/events` read that `address` alone anchors uses this bounded reader, with its
`namespace`, `contract_address`, `from_block` and `to_block` applied to every event inside the
walk.

That bounded reader and the full-selector page must admit the same events. Membership comes from
the address's anchors, and then every event must also pass the same event-level filters on both
paths, before paging and before counting. A change to either path is checked against this list:

- the requested namespace of the event itself, not only of the anchor that reached it;
- activated rows only;
- readable canonicality, including the block's lineage;
- `contract_address`, as the event's emitting contract;
- the block window: `from_block`, `to_block`, the timestamp window and the publication bound;
- the event kinds: `type`, `exclude_type`, `kind`, or the default product kinds;
- `record_key`, with its record-version resets;
- account kinds reached only through their own account arms, never through a name or resource;
- the product duplicate rules for retained snapshots, token-state-only rows and ENSv2 pointers restated at a `TokenResource`. A registration-keyed read (`registration_id`, a `Resources` selector, or the address walk's `scope=registration`) keeps the restated pointer, because it cannot admit the pointer log's own row, which has no resource. A read of a name or its resources (a `LogicalNamesOrResources` selector, also as an address read's anchors) leaves a restated pointer out only when the selector reads its name, so it keeps one with no name and one read under a later name. The address walk's `scope=both` lists a pointer log row only by the address's names under the read's relations: a name the address held or a current name whose binding is open at the publication, as the composer judges it, or in the catalogue a name anchor of the address. It keeps a restated pointer whose name is none of these, or that has no name. The exact `total_count` of a catalogue page is recounted by the authoritative walk with the catalogue's names, so it leaves out the restatements the page leaves out;
- one winner among registry handoff copies, chosen over the same filters;
- the cursor position in the shared history order;
- `at` and `finality`, refused before either path reads.
The three indexes cover only activated rows in readable canonicality states, so an anchor read
that drops either condition cannot use them and falls back to a broad scan, such as
`normalized_events_projection_idx` without the address as a key: a read with `canonical_only=false` (possible only through the
storage functions `load_address_history_for_relations` and
`load_address_history_page_for_relations`, which the public route always calls with `true`), and
`GET /v1/diagnostics/events` with an address filter, which also reads candidate rows.
That unbounded raw diagnostic path derives its anchors entirely from retained
normalized events, so clearing family rows during Project rebuild does not remove
the audit. It additionally accepts resource-scoped `PermissionChanged` evidence
whose before or after state assigns `resource_control` to the address and
state-derived registry-only `SurfaceBound` owner evidence. This intentionally
includes former-controller audit history after revocation or replacement; it does
not assert current ownership. The bounded product path keeps the current-relation
and publication checks above; its compact caches exist only within one request snapshot.
`GET /v1/names/{name}/history` with `scope=both` keeps its existing selector filter. The registration-scoped
read keeps a correlated `IN` because its attribution check refers to the row. These are access
paths only: no stored row, response, or [interpreter content
hash](glossary.md#interpreter-content-hash) input changes. Existing installations receive the
three indexes through `20260923120000_normalized_events_address_match_indexes.sql`; prebuild
them concurrently on a large database with
[`ops/address-history-indexes/install.sql`](../ops/address-history-indexes/README.md) first.

A registry root role change (`RootPermissionChanged`) belongs to no name, and its resource is
the registry's root resource, which every holder of that registry shares, so neither anchor
reaches it without also reaching every other holder's changes. The page and count of a product
address read in `both` or `registration` scope whose relations admit `role_holder` therefore
add one more branch to the same OR: `RootPermissionChanged` rows whose lowercased
`after_state ->> 'subject'` is the address. `normalized_events_address_root_permission_idx`
keys that branch by the lowercased subject, then the block and log position, over activated
rows in readable canonicality states, so a page whose address has no other anchor reads it in
history order. That branch also carries the read's namespace. Every name, resource and
registration branch of a product read excludes `RootPermissionChanged` rows, so a root role change reaches an
anchored read only through its subject, even when a nonconforming registry tied a name or
registration to its root resource. Diagnostics reads neither add the branch nor exclude those
rows. Existing installations receive the
index through `20261005120000_normalized_events_address_root_permission_idx.sql`; the same
`ops/address-history-indexes/install.sql` prebuilds it concurrently.

Node-keyed resolver record writes carry neither a name nor a resource, so history reaches them
through the registration's resolver pointers (`attribution.rs`). The reader evaluates the
evidence that ties a node-keyed write to a resource, but only the evidence at or below the read's
published block of each chain: the resource's
`ResolverChanged` pointers (each paired with its name's `name_surfaces.namehash`), the
node-keyed `RecordChanged` and `RecordVersionChanged` writes on each pointer's resolver before
the next pointer (through `normalized_events_ens_v1_record_node_resolver_idx` and
`normalized_events_basenames_record_node_resolver_idx`), the `ResolverRecordLinked` rows that
split a pointer's window on a record-ID resolver, and, for a latest pointer at a declared ENSv1
mirror resolver, the ENSv1 resolver the mirror would call as the ENSv1 registry stood at that
block. The reader follows that resolver only when the walk selects it at the name's own node
(`ancestor_depth = 0`), and it reads each registry pointer by the node the event addresses
(`child_node`, then `namehash`, then `node`), matching the family mirror reader. A nearest
resolver on an ancestor attributes nothing, and the reader does not look past it for a farther
one. A pointer or link above the published block neither attributes an older write nor closes
an earlier pointer's window, so a resolver selected after the block cannot pull an older write
into a read bound to it. Superseded pointers keep their windows and a clear closes the previous
window without opening one. A resource whose latest pointer is a mirror resolver that cannot be
followed to an ENSv1 resolver attributes nothing. One input is current state: whether a
resolver is a supported, manifest-declared ENSv1, `public_resolver_v2`, or mirror resolver comes
from its `project_resolver_classification` row, and the read refuses when a chain the pointer
walk reaches has no servable [family publication](glossary.md#family-marker). The record
inventory's `provenance.attributed_event_ids` is this same reader evaluated at the current
publication, so the two cannot drift. The family inventory reader takes the field from
its caller's mode: `FamilyAttribution::Load` computes it with this reader, as
`load_family_record_inventory` does; `FamilyAttribution::Given` supplies a caller's set, and the
topology, resolves-to and record-count reads pass an empty one; `FamilyAttribution::Omit` leaves
the field out. The inventory reads behind `GET /v1/names/{name}`, `GET /v1/names/{name}/records`,
`POST /v1/lookup`, verified lookup and `GET /v1/diagnostics/names/{name}/records` use `Omit`. An
unsupported mirror row attributes nothing, so under `Load` and `Given` it carries an empty list. No response, guard or comparison reads the field, and on a resolver with
many writes the reader costs seconds per resource. Reads without publication bounds (the unbounded storage loaders and diagnostics reads
that pass none) evaluate every readable pointer and write. The ENSv1 and Basenames node-keyed arms
use the node and resolver expression indexes on `normalized_events`. The ENSv2 declared-resolver
arm reads its writes through `normalized_events_project_node_history_idx`, keyed by chain and
node: its family comes from the resolver's classification at run time, so the arm also names the
two families it admits literally, which lets the planner prove that index's partial predicate.
The record-ID arm reads a selected record's writes through `normalized_events_record_id_write_idx`
and the record links on the pointer's resolver, at the pointer's node or the zero node (the
resolver's default link), through `normalized_events_record_id_link_idx`.
Without these, the declared-resolver arm read every `RecordChanged` and `RecordVersionChanged`
row of the chain, the record-ID arm every `RecordChanged` row and the `links` CTE every
`ResolverRecordLinked` row, through the broad
`normalized_events_projection_idx`. The mirror lookup of the ENSv1 registry pointer by addressed node uses
`normalized_events_project_v1_pointer_addressed_node_idx`
([`ops/mirror-pointer-index`](../ops/mirror-pointer-index/README.md)). The lookup of
the declaring manifest also reads through the projection index, on every deployment. Plan tests
in `history/address_plan_tests.rs` check that neither statement reads `normalized_events`
sequentially, that every record write and record link the attribution reads goes through one of
the five indexes above, that the plan reads `normalized_events_project_node_history_idx`,
`normalized_events_record_id_write_idx` and `normalized_events_record_id_link_idx`, each probe
keyed by the pointer (its node, its resolver and record id, or its resolver and node), and that
the mirror lookup, run over a non-empty walk, reads registry pointers
through `normalized_events_project_v1_pointer_addressed_node_idx`. That lookup reads the index
key behind an `OFFSET 0` fence, with the readable filter, the order and the `LIMIT` outside it.
`history/attribution/mirror_plan_tests.rs` checks it on a fixture where the unfenced lookup walks
`normalized_events_chain_block_number_desc_idx`, and checks its rows against the unfenced lookup.

History loaders called with `canonical_only=false` also return rows of activated losing
branches. For those reads every binding, grant and wrapper-link witness must lie on the event's
own parent-hash path in `chain_lineage`; matching block numbers or canonicality states do not
connect two retained forks. The HTTP product routes always read canonical rows only, where the
check is skipped.

A canonical, admitted, normalization-valid readable observation may also disclose a retained unnamed ENSv1 registrar lease to its exact namehash and labelhash only when that same live resource and token lineage are already the selected authority. Current admitted ENS registry ownership evidence must match the registrar's nonzero current owner; missing ownership evidence, a different authority, expiry, release, or migration retirement prevents attachment. A readable observation does not select authority. The binding begins at the observation. Earlier resource-only events remain unchanged.

`registration_window` retains whether restoration reconciles preceding setup logs or the complete
registration transaction. `registration_registry_setup` retains proof of registry setup matching
the registrar owner. `registry_migrated` retains the current-registry ownership observation needed
to continue suppressing the retired registry, and `surface_known` retains whether an active
plaintext name was known at the authority observation. These are normalized-event restoration
fields, not new identity anchors or projection writes. Resource-only restoration derives an
internal name identity from namespace and namehash without publishing a readable-name binding.
Current-registry `Transfer` also restores terminal [registry fallback handoff](glossary.md#registry-fallback-handoff),
independently of the registration marker.
(upstream: .refs/ens_v1/contracts/registry/ENSRegistryWithFallback.sol:L29-L34 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L63-L68 @ ens_v1@91c966f)

Numeric BaseRegistrar expiry above the signed timestamp range is retained as `i64::MAX`.
The `ens_v1_registrar_l1` controller events that repeat that expiry next to the label use the same
rule, so an out-of-range value does not fail interpretation and lose the label; Basenames expiry
decoding stays strict.
(upstream: .refs/ens_v1/contracts/ethregistrar/ETHRegistrarController.sol:L116-L124 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/ethregistrar/ETHRegistrarController.sol:L133-L139 @ ens_v1@91c966f)
Settlement treats an expiry whose grace addition overflows that range as live.
Public rendering uses decimal Unix-second strings for finite retained expiry;
calendar range alone never makes it null. Null and an expiry reason describe
only a contract-specific absent expiry in a registration context (see
[the timestamp contract](api-v1.md#timestamp-format-and-absent-expiry)). Co-admitted
ENSv1→ENSv2 migration evidence retains over-`u64` expiry as decimal text and does not use it for
wrapper-expiry correlation. Exact Graveyard cleanup still requires its owner and expiry predicate.
The block-local unwrapped reconciliation and exact predecessor cleanup rules below are unchanged.
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L130-L168 @ ens_v1@91c966f)

Adapters provide interpretation behavior. They do not write projections. API
code reads projections and request-scoped lookup output without writing database
state. The guarded [resolution divergence ledger](glossary.md#resolution-divergence-ledger)
writer remains available to non-API lookup callers.

Interpret finalizes the discovery-watch admission snapshot in the same database
transaction as the completed pass's discovery/address writes and any required
Ingest stamp. It compares the complete normalized union of concrete
address/topic intervals rather than a cursor-clipped view. An absent snapshot
or an active manifest-authority fingerprint change is a conservative empty
baseline: existing discovery rows do not prove that earlier intake fetched the
address-scoped logs the active authority asks for. The admission's
acknowledgement is kept across a lineage orphaning, so a changed
lineage-orphaning epoch is not an empty baseline. Blocks below the orphaned
range are unchanged, and the replacement blocks were loaded with the watch
filter current at load time. An announcement on the orphaned branch leaves the
discovered union, and its acknowledgement leaves the snapshot, at the next
completed pass. An announcement first seen on the new branch, or one repeated
at an earlier block, is new demand from its own announcement block. The
snapshot records only that Interpret acknowledged the coverage demand;
`chain_phase_state` remains the sole work and redo authority.

Interpret redo may temporarily orphan and restage discovery rows without
creating repeated intake work because the acknowledged snapshot survives that
restaging. The row set is replaced only when a completed Interpret pass finds
a union different from the one acknowledged under the active authority, and
each row it writes records the lineage-orphaning epoch current at that pass.
Dropping and recreating a chain starts a fresh comparison scope only when the
wipe also clears that chain's rows from `discovery_watch_admissions`; changing
its active authority fingerprint also starts a fresh scope. Advancing its
lineage-orphaning epoch does not.
Rollback leaves discovery writes, the snapshot, and the required Ingest stamp
unchanged together. Neither Project nor API code reads the snapshot.

Projection rows have foreign keys into `name_surfaces`, `surface_bindings`,
`resources`, and `token_lineages`. An offline rebuild must therefore remove
projection rows before removing any identity rows, rebuild or preserve the
identity rows first, and rebuild projections afterward. If an operator clears
projections before that rebuild completes, serving remains unavailable until
Project has published a coherent replacement; a failed partial rebuild is not
a serveable intermediate state.

Each `interpret_decode_skips` row records the chain, block and transaction
identity, log index, emitter, selected [source family](glossary.md#source-family)
and signature, selection scope, decoder context, and [interpreter content
hash](glossary.md#interpreter-content-hash). A malformed log from an emitter
declared in an active manifest is fatal regardless of selection scope, so this
table receives rows only for undeclared emitters. Its primary key combines
the raw-log position with that content hash, and Interpret inserts with conflict
ignore, so replaying or redoing the same log under one interpreter build does
not duplicate the diagnostic. The rows remain append-only across canonicality
changes and derived-state rebuilds; they are not replay input.

The table also records a well-formed log from an undeclared emitter that
decodes cleanly but contradicts itself or the emitter's own earlier logs.
Any contract can emit the ENSv2 registry event signatures, and Interpret admits
an emitter that announces itself with `RegistryCreated()` as a registry
([manifests.md](manifests.md#discovery-admission)). Five checks make such a
log inconsistent. Each is named in the row's `decode_context`, which reads
`inconsistent <check>: <reason>`:

- `label_hash_mismatch`: a `LabelRegistered` or `LabelReserved` whose `label`
  does not hash to its `labelHash`.
- `transfer_batch_length_mismatch`: a `TransferBatch` whose `ids` and `values`
  differ in length.
- `token_resource_conflict`: a `TokenResource` that links a token to a
  different resource from the one the token already holds, whether an earlier
  `TokenResource` linked it or a `LabelReserved` assigned it.
- `token_resource_ambiguous`: an `EACRolesChanged` for a resource that the
  emitter's earlier logs linked to two different tokens.
  Every later role change on that resource from that emitter is skipped too.
- `token_regenerated_without_predecessor`: a `TokenRegenerated` whose
  `oldTokenId` names a token the emitter holds no earlier state for, or one
  since released, regenerated away, or displaced by a later registration or
  reservation of its label. Earlier state is a registration, reservation or
  `TokenResource` link of the token, a `SubregistryUpdated` or
  `ResolverUpdated` for it, or an earlier `TokenRegenerated` to it.

The decision reads only the log and the state the emitter's earlier logs left,
so a redo reproduces it. Interpret treats the log as absent: the batch's other
logs, including earlier and later logs of the same transaction, are interpreted
exactly as they would be without it. The same log from a manifest-declared
emitter is fatal, and every other interpretation error stays fatal for every
emitter. A committed batch also logs one warning for each such row and counts
it in `phase_runner_interpret_inconsistent_log_skips_total`
([pipeline monitoring](runbooks/pipeline-monitoring.md#interpret-inconsistent-log-skips)).
The table's column comments still describe only malformed logs.

The same table also records a well-formed log that Interpret could not select
because its emitter was admitted by discovery only in a later block of the
same batch: discovery is forward-only from the admitting observation, so the
earlier log stays uninterpreted. Such a row carries the source family the
emitter interprets under, the log's `topic0` as its selection signature,
`match_all = false`, and a `decode_context` naming the admitting block. A log
from the admitting block itself is interpreted in log order in a later pass of the block
([manifests.md](manifests.md#resolver-admission-by-implementation-announcement))
and produces no pre-admission row. It can still produce a malformed-log or
inconsistent-log row.

For a manifest-declared address, an omitted `start_block` is initially stored
as `contract_instance_addresses.active_from_block_number = NULL`; interval
readers treat it as an effective block-zero lower bound. Refreshing that same
initial-epoch active row materializes zero instead of replacing it with a later
finite declaration start. Omitting a previously finite start also backdates
that active epoch to zero so the widened watch range is reproducible. A
readmission after retirement remains bounded after the preceding epoch, and a
fresh admission still stores its declared finite start. For compatibility,
retained omitted-start manifest history supplies the zero widening floor even
when an older binary left a finite first-observed block. Interpret's discovery
refresh now leaves the stored `NULL` untouched, fixing
[issue #547](https://github.com/ensdomains/bigname/issues/547), so this repair is
legacy-only for the laundering sequence between unchanged synchronizations of
an already-declared address, while it still intentionally fires when a finite
discovery-created address row is later declared for the first time with an
omitted start. When a desired active declaration omits its start,
synchronization restores zero on the
earliest address epoch even if retired; later re-admitted epochs keep their
bounded starts. It stamps the required Ingest redo from block zero (clamped to
the earliest configured source start) and invalidates the derived phases for the
restored interval. The repair is
one-shot because the stored row is then zero and its positive-floor predicate
cannot fire again; a current finite declaration keeps its finite watch bound.

Manifest synchronization does not reduce these address epochs to a minimum
when it validates a newly widened direct-address watch. It constructs the
continuous union of [persisted Ingest
coverage](glossary.md#persisted-ingest-coverage) for each chain, source family,
address, and event topic after applying the declaration start to every usable
epoch. A gap or finite tail refuses the synchronization transaction, preserving
the preceding manifest rows, address epochs, derived-phase markers, and Ingest
redo state. The refusal never stamps the missing range as repaired. Operators
must instead choose the first continuously covered start or rebuild from zero.
A retained database that still requires the earlier start needs a separately
planned repair which explicitly fetches the gap before the wider promise;
ordinary address-scoped redo follows the persisted epochs and cannot fill it.

Before re-deriving a range, Interpret preserves a finitely retired
manifest-declared contract-address row as coordination state. An event-derived
observation at or before that row's close block may reproduce its discovery
edge but cannot reopen its address range. An observation after the close block
may append a range or backdate an existing later active range to the greater of
the observation block and the greatest preceding address range's close plus
one. Retired ranges remain unchanged. This preservation does not change raw
facts, normalized-event identity, or projection ownership.

[Phase state](phase-state.md) names each state a `chain_phase_state` row can
be in and lists every statement that moves a row, with the code line of each.

A non-retryable validation failure on an already-completed Ingest or Verify
row changes its lifecycle status from `completed` to `failed` without clearing
the retained range markers, source provenance, verification level, or content
hash. Verify can also retain its final completion evidence without ever becoming
`completed` when an ordinary, non-validation failure is recorded after its final
checkpoint but before phase completion. A retained row may be restored without
replay only from structural evidence: Ingest requires matching current, target,
and live-handoff markers; Verify requires matching current and target markers
plus a verification level. The next accepted start repeats the checks for the
retained completion and moves that row through `failed` to `completed`. Error
text alone never authorizes that transition. This preserved evidence is
diagnostic state, not permission to publish: policy-based Sepolia readiness
requires both Ingest and Verify to remain completed.

At runner startup, and before a `--phase ingest` redo begins while a required Ingest
redo is pending, a `running` or `paused` Interpret, Project, or Verify row with no
explicit redo is resolved only while its advisory lock remains held. A required
redo whose `last_error` begins with `required downstream redo active:` and outlived its
advisory-lock session is changed back to `required downstream redo:` while the next
runner holds that lock. A Project one is changed back only while Interpret carries a
required redo. Its `redo_from_block_number`, `redo_to_block_number`,
`redo_current_block_number`, `redo_current_block_hash`, `redo_target_block_number`,
`redo_target_block_hash`, `redo_source_boundary_markers`, and
`redo_manifest_authority_fingerprint` remain unchanged for the exact-range retry.
Pool-backed progress for a required Ingest redo also requires the active `last_error`
prefix, so a delayed write from the abandoned attempt cannot change those fields.
A saved Interpret or Project final checkpoint is recorded as `completed`; an
earlier checkpoint is recorded as `failed` so ordinary phase execution can
resume it. A saved Verify final checkpoint stays `failed` until current
configuration and retained verification evidence pass the completed-Verify
checks. A lock still held by another runner, or a lost lock connection during
the state update, refuses the redo. A supervised runner runs that chain again
with backoff until the lock is free. The update and lock use one database
connection. If the client cannot tell whether PostgreSQL committed the update
before that connection failed, the next start reads the durable phase state
again. An unlock or connection-close error after an acknowledged update is also
reported.

A supervisor stopped while its Live phase is polling leaves the `live` row
`running`. It leaves the row `paused` when the stop lands during a capacity
pause. A clean SIGTERM stop does this as well as a killed process.

Two things record that row `completed`, each while holding the Live advisory
lock:

- The next supervisor start.
- An operator redo of Ingest, Interpret, Project, flag recomputation or all
  phases, before it starts. It does so after its range checks pass, except in
  the required Ingest case described below.

A Live attempt takes that lock before its row becomes `running` and keeps it
while it works. A free lock therefore shows that no process is running Live. A
held lock refuses the redo with `LockHeld` and leaves the row unchanged.

The redo probes the Live lock only for a row that claims to be `running` or
`paused`. It leaves the lock alone for an `idle`, `completed` or `failed` row,
because none of those blocks a redo. A supervisor whose last Live attempt
recorded the row `completed` or `failed` therefore does not meet the redo on
that lock between attempts. An attempt that lost its lock connection leaves the
row `running`, and the paragraphs below cover that case. If the row becomes
`running` after the redo read it, the redo's own start is refused with
`InvalidTransition`.

The required Ingest case above is the exception. A `--phase ingest` redo with
a required Ingest redo pending takes every phase lock in turn, Live included,
whatever each row says. A supervisor that tries to take one of those locks
during that hold stops that chain with `LockHeld`. This redo also settles
before it checks its range. When it is then refused for its range, a stale
`live` row has already been recorded `completed`.

When the runner finds the lock connection of a phase lost during a batch, it
drops the batch wherever it waits. When the batch was waiting for the reply to a
`BEGIN`, its pooled connection can come back with that transaction still open.
The runner's writer pool therefore makes the same check as the API's pools
before it hands out an idle connection. It rolls such a transaction back and
logs a warning, so the retry's statements do not run inside it. The check takes
the place of the database driver's ping, so an acquire that finds no such
transaction costs no extra round trip.

A Live attempt probes its lock connection once per live poll interval, one
second by default. An attempt whose lock connection is lost can keep writing
until its next probe fails, and a statement already in flight can still commit.
The attempt then stops with its row still `running` and retries after a
backoff. Until the retry takes the lock again, the lock is free.

A redo that starts in that gap wins. It settles the row and runs. While it
runs, the supervisor's Live retry fails with `InvalidTransition`, which is not
retried, so that chain's supervisor stops. Other chains keep running, and the
runner stays up until it is stopped. Restart the runner after the redo
finishes.

The lost attempt's head publication can still commit while that redo runs.
When it replaces readable blocks, it stamps a required redo on Interpret,
Project and Verify, as every such publication does. An Ingest redo's row is
never stamped. What happens to a redo that is already running depends on the
stamp.

A stamp that leaves the redo's range as it was refuses the redo in one of two
ways:

- At its next progress write, with `redo attempt superseded; progress not
  recorded`. This error names no command and records nothing on the row.
- At completion, with `was overtaken before it completed`. This error is
  recorded on the row. It names the command to rerun, or says that no command
  applies. A Project redo is the exception described below.

A stamp that reaches outside the redo's range, below it or above it, widens
the marker. The next
progress write is refused in the same way. A redo that reaches completion
returns without an error, and the widened marker stays in place.

In every case but the Project exception the redo stays in progress with the
repair in place. What follows
depends on the redo:

- An operator Interpret redo is rerun with the same command.
- A flag recomputation is rerun with `--phase recompute-flags` over the
  recorded range. While that range ends above the published head the rerun is
  refused, and a supervisor start first lets Live fetch the missing blocks. The
  recomputation derives nothing again, so its completion records a
  required Interpret redo over that range. The next supervisor start runs it,
  and after it an operator Project redo that was interrupted beside it
  ([rows left by a process that ended](#rows-left-by-a-process-that-ended)).
- An operator Verify redo is rerun after the Interpret and Project repairs
  have completed. Until then it is refused because Project is not completed.
  The completion error says so.
- A supervisor's own required redo refused at completion stops that chain.
  Restart the runner. That start reruns the required redo.

Project is treated differently at completion. A Project redo that a stamp
overtook after its last progress write still completes on one condition.
Interpret must carry a required redo at that moment, and that redo's range
must reach the top of the Project redo's execution range. Completion reads
Interpret's row in the transaction that holds the Project row lock. The
reason is what follows each completion. An Interpret repair ends by stamping
Project over the repair's range up to Project's cursor. The next supervisor
start then redoes Project on the new chain. That redo replays at least as far
as the standing Project family marker the earlier completion left, unless the
readable head is lower. The Project completion on the replaced blocks is
therefore short-lived. Nothing redoes Interpret after an Interpret completion
on replaced blocks, so that one is refused.

A publication stamps each phase by its own cursor, and each stamp ends at
that phase's cursor. Interpret's stamp therefore reaches the top of the
Project redo's range when two things hold:

- Project's cursor is not above Interpret's. That holds by sequencing: one
  supervisor runs Interpret and then Project against the same head. No check
  enforces it.
- The Project redo's execution range ends at or below Interpret's cursor. The
  range ends at the highest of the requested end, the standing Project family
  marker and the end of a retained redo, capped at the readable head. It can
  therefore end above the requested range.

When either fails, the Interpret repair ends below the top of the Project
redo's range, or Interpret is not stamped at all. Nothing would redo Project
on the blocks above the repair, so the overtaken Project redo is refused at
completion like the others. The rule errs toward refusal. A Project redo
whose execution range ends above its requested range and above Interpret's
cursor is refused even when the two cursors are equal. No test covers that
case.

What follows a refused Project redo depends on Interpret and on who owns the
redo:

- Interpret is completed. The redo is rerun with the printed command.
- Interpret carries a required redo and the Project redo is an operator's.
  Project waits for Interpret's repair. The next supervisor start, or an
  operator Interpret redo, turns the Project redo into a pending required one,
  as [the next section](#rows-left-by-a-process-that-ended) describes. The
  Interpret repair then runs, and the Project one after it.
- Interpret carries a required redo and the Project redo is itself a required
  one. The failure returns it to a pending required redo, which blocks no
  other phase. The next supervisor start runs the Interpret repair and then
  the Project one.

The second case also follows a refusal at a progress write, and a process
killed after the stamp.

The redo holds the Live lock only while it settles a stale row. A supervisor
that starts at that instant and tries to take the Live lock during the hold
stops that chain with `LockHeld`. Start it again.

A Verify-only redo skips this step, because Verify may run beside a running
Live phase.

#### Rows left by a process that ended

A process killed in Ingest, Interpret, Project or Verify leaves that row
`running` too. After its range checks, an operator redo takes the lock of each
such row that it cannot run beside. An Interpret or Project redo can run beside
Verify, so it leaves that row alone. A held lock refuses the redo with `LockHeld`
and leaves the row unchanged. The command synchronizes the manifests first, which
any held phase lock of the chain refuses, so this concerns only a lock taken
since. A free lock shows that the process has ended, and the row then decides. An
all-phase redo is refused beside any unfinished redo, so only the normal runs in
this table concern it:

| Row | What the redo does |
| --- | --- |
| A normal run of Interpret, Project or Verify | Settles it as a supervisor start does |
| A normal run of Ingest | Records it `failed` with `phase stopped before completion; ...`. The next supervisor start resumes it. |
| A required Ingest, Interpret or Verify redo that had begun | Returns it to pending, with its range and progress |
| A required Project redo that had begun, while Interpret carries a required redo | The same |
| An operator's Project redo while Interpret carries a required redo | Makes it a pending required redo |
| An operator's Verify redo | Leaves it, and runs |
| Any other interrupted redo | Leaves it, and is refused with `InvalidTransition` and the command that finishes that redo, except as described below |

A supervisor start applies the same table to every phase except in two rows.
It resumes a normal Ingest run instead of settling it. It leaves any other
interrupted redo, and a phase that this redo blocks is refused with the same
command when it starts. It runs a required Project redo itself. At an operator's
Verify redo it stops once Project has completed, and prints the command that
finishes the redo.

After a release that changes the [interpreter content
hash](glossary.md#interpreter-content-hash), an interrupted Project redo or
flag recomputation cannot be rerun until Interpret records the new hash. At the
Project redo the refusal asks for the full-range Interpret redo that adopts the
new hash, which supersedes the Project redo. An interrupted flag recomputation
refuses that Interpret redo too, and the refusal names no command, so finish it
before such a release. Beside an interrupted Interpret redo the refusal names
the full range, whatever the redo began with. When the release also changed the
manifests it names the range on record. The runner may refuse that one, and then
names the full range.

An Interpret redo that stopped at a label with a stale flag would stop there
again. The refusal then names no command. [Stale label
flags](deployment.md#stale-label-flags) says how to repair the flag and finish
the redo.

An interrupted Interpret redo or flag recomputation needs a completed Ingest. So
does the Interpret redo that has to come before an interrupted Project redo.
While Ingest is not completed, the refusal names no command and asks for a
supervisor start. One with the right sources does this although the redo is
unfinished, and then stops and prints what has to come next:

- It checks an Ingest again that a start with another source list recorded as
  failed.
- It runs a required Ingest redo by itself that a newly discovered contract asked
  for.
- It prints the command of a required Ingest redo that an operator has to run. If
  a rewind took back blocks of its range, Live fetches them again first.

The row that changes the owner ends a standstill. A reorg stamps Interpret and
Project together. The operator's Project redo cannot be rerun until Interpret
has been repaired, and its row would refuse that repair. As a required redo it
blocks nothing, and the runner runs it in its turn without the operator. Its
recorded range is kept. A supervisor whose own discovery repair leaves Interpret
the required redo stops at the Project redo instead, and asks for another start.

An operator's Verify redo keeps its owner. A mismatch that it found stays
recorded, and the runner cannot know which reference the operator compared with.
For the same reason a Verify redo that compares with a reference resumes at its
checkpoint only in the process that compared the blocks up to it, and only while
the contracts and events watched over its range are the same. Otherwise it starts
over from its first block. A redo without a reference compares nothing and
reports `quick_synced` at most, so it always resumes there.

One attempt of a Verify redo with a reference reads the watched contracts and
events once and compares all of its batches with that reading. It is refused
while contracts that Interpret discovered can be missing from them, and the
refusal says what has to come first:

- An unfinished Interpret redo that starts at or below the end of Verify's
  range. It starts by taking back the contracts that it discovered in its range
  and finds them again block by block.
- An unfinished flag recomputation that starts there, because it can have taken
  over such a redo.
- A manifest change that Interpret has not adopted. A discovered contract is
  watched while the manifest version that found it is active, so Interpret has
  to find it again under a new version. When the change also widened the watch
  plan, the Ingest redo that it requires comes first.

When one of the first two begins just before the attempt reads the list, the
attempt fails and its retry gets that refusal.

An interrupted Verify redo refuses no Ingest redo, because the logs that Verify
misses can be the ones that redo fetches. When an Ingest redo reaches blocks at or
below the end of Verify's recorded extent, it widens the Verify redo over them as
it begins and clears its progress. The Verify redo then compares all of its range
again.

A running Verify redo refuses an operator's Ingest redo with `LockHeld`. The
Ingest redo tries Verify's lock again in the transaction that records it, so a
Verify redo that began after the first look refuses it too.

An Ingest redo that the runner starts itself, for a contract it has discovered,
takes no lock but its own. It can overtake a Verify redo that still runs. That
redo then ends like one that a reorg stamps, as described above: with an error,
or without one when it had only its completion left and its range was widened. In
both cases it stays in progress, and has to be rerun over the range on its row.

A process that lost only its lock connection leaves the lock free as well. It
can write until its next probe fails, as described for Live above.

A redo still needs the phase before it to be completed, and a redo does not
complete a stopped normal run. After a stop in Ingest, or in Interpret below its
target, a redo of the phase directly after it is refused with
`prerequisite ... is not completed`. So is a Verify-only redo after any stop in
Project, because it does not settle that row. An all-phase redo is refused when
it reaches the phase after the stopped one. Start a supervisor to complete the
stopped phase first.

#### Project redo ranges

Project redo retains its requested invalidation in
`redo_requested_from_block_number` and `redo_requested_to_block_number`.
Its existing `redo_from_block_number` and `redo_to_block_number` describe the
execution extent: undo can reach a journal predecessor below the request, a
rebuild starts from retained inputs, and replay can reach a standing marker
above the request. Before beginning the attempt, the runner asks Project to
plan that extent from its marker, repair record and undo journal. Every saved
marker remains inside the execution extent under the existing database check;
progress writes still require the exact attempt generation, mode and execution
bounds. Required stamps union requested invalidations while retaining automatic
ownership, clear stale progress, and advance the generation. Completion and
prior-hash supersession clear both pairs of bounds. Composed reads and lookup
revalidation use the requested lower bound to detect publication overlap, with
the existing lower bound as the fallback on legacy rows. A progress checkpoint
below the request does not itself invalidate that publication. Actual undo or
reset changes the family marker and sequence atomically with its rows, so an
earlier captured publication still fails revalidation.

The additive `20260930230000_project_redo_execution_extent.sql` migration leaves
existing rows unchanged. An active legacy Project row with NULL requested
bounds uses its existing redo bounds as the request at its next begin. A
same-hash interrupted rebuild can therefore resume after the runner atomically
plans its full execution extent; it does not need manual progress edits.
An accepted restart with a wider request retains the interrupted execution's
replay endpoint, capped by the current readable head. Retaining that pending
work does not authorize reuse of its partial prefix: reuse still requires the
same request, content hash, immediate attempt and unchanged input revision.
The request columns are otherwise limited to active Project redo and must be
contained in its execution extent. They are not a separate work authority.

Startup settlement for a chain absent from runtime configuration records
`settled_while_unconfigured = true` on every active phase row that it changes to
`completed`. This nullable marker distinguishes a row deliberately settled
during chain removal from an ordinary completed row. Settlement requires the
row's `updated_at` revision to remain exactly the one observed by the startup
scan; if it changes before the locked update, startup reports a transient error
and its retry scans the durable state again. When that chain is configured
again, incomplete Ingest evidence resumes from its preserved source cursors,
and incomplete Verify evidence with the marker resumes normal verification.
The same incomplete Verify row with a NULL marker follows completed-evidence
validation and is recorded as failed with its diagnosis. Existing rows remain
NULL and therefore retain their ordinary phase-start behavior. Only
unconfigured-chain startup settlement writes the marker. It remains present
through a resumed attempt or retry. A failed completed-state validation leaves
it present with the diagnosis. Recovery clears it only after the same current
configuration and retained phase evidence that ordinary completed-state
revalidation requires have been accepted. Genuine normal completion or a
successful redo that leaves complete retained phase evidence also clears it, so
the recovered row is indistinguishable from an ordinary completion. These
clearing writes use the phase advisory-lock connection, so losing phase
ownership aborts the write. While any phase marker is present, that chain is not
eligible for `ready` on the status endpoint and reports `degraded` unless a
stronger `stale` condition applies, such as a genuinely failed phase or an
expired heartbeat. Interpret and Project do not
run a separate completed-state revalidation pass. For those phases, the
phase-start check is the revalidation: their retained current block must match
the canonical head's height and hash before `AlreadyCompleted` authorizes the
marker-clearing write. If no canonical head is stored, startup reports a data
integrity error and leaves both the retained position and marker unchanged.

### ENSv1→ENSv2 correlation visibility

The slice-1 ENSv1→ENSv2 intake persists the
[migration correlation group](glossary.md#migration-correlation-group) without
making it consumer-authoritative. A normalized event whose existence depends on
that correlation stores top-level `migration_correlation_ids` and
`consumer_visibility`. Ordinary events default to an empty ID set and
`activated`; a correlation-dependent event has a sorted, duplicate-free,
nonempty ID set and is `candidate` before consumer activation or `activated`
after it.
`MigrationApplied` has exactly one ID. A shared correlation-dependent event
keeps one event identity and lists every participating per-name ID; a
name-independent registrar controller event has one stable
`controller_configuration` derivation-group ID.

Independent admission takes precedence over correlation visibility. If an
existing manifest and discovery path already produces a normalized event without
the ENSv1→ENSv2 correlation, Interpret reproduces that ordinary event
byte-for-byte: its event identity, payload, provenance, and `activated`
visibility do not change. Interpret records the correlation relationship in a
separate `migration_event_associations` row keyed to the ordinary event identity,
with the sorted correlation ID set, `correlation_kind`, evidence references,
chain positions, canonicality, and `consumer_visibility`: candidate while its
group is incomplete or refused and activated when its [complete
group](glossary.md#complete-group) is admitted. Correlation
never duplicates, suppresses, or reclassifies the independently admitted event.
The event identity is a plain value rather than a foreign key. A redo deletes
normalized events in its range before replay, but retains association rows whose
lineage is already orphaned as fork evidence; such a row may therefore have no
normalized-event parent. Replay of the same block re-creates that event under
the same identity; a block replaced by a competing fork does not, because every
event identity carries the block hash, so a row retained from the replaced fork
stays parentless. Project and product history readers ignore event-association rows;
diagnostic readers treat the normalized-event join as optional and can read a
retained association from its own position and `chain_lineage` anchor.

**The correlation tables' own `canonicality_state` is not maintained by
canonicality changes.** All four
ENSv1→ENSv2 correlation tables — `migration_event_associations`,
`migration_discovery_associations`, `migration_candidate_identity_effects`, and
`migration_candidate_discovery_effects` — copy `canonicality_state` from the
parent event when Interpret writes them, and no canonicality change touches it
afterwards: head publication orphans and re-promotes `chain_lineage` only,
Interpret redo orphaning covers identity, discovery, and binding rows but never
names these tables, and `clear_redo_range` deletes only rows whose anchor is
still readable so that losing-fork rows survive as evidence. The only later
write to a retained row is Interpret's own idempotent upsert
(`crates/interpret/src/write/migration.rs`): when Interpret derives the same
key again, in a repeated batch or a redo replay, with every stored column but
the stamps unchanged (position, kind, and evidence set, plus the registry,
manifest, and proposed effect on the discovery and candidate-effect tables),
`ON CONFLICT ... DO UPDATE` re-stamps `canonicality_state` from the re-derived
parent event, `consumer_visibility`, and the writing session's content hash.
Only three of the four tables can see that visibility change: completed-group
activation raises it on normalized events and the two association tables
(`crates/adapters/src/schema_v2/migration/activation.rs`), while both
candidate-effect tables stay `candidate` and a schema `CHECK` rejects any other
value, so their re-stamp never moves that column. A same-key row that differs in
any of those columns is refused: the Interpret write fails with a
data-integrity error and the batch rolls back. The re-stamp is a re-derivation
on the same block, never lineage maintenance. A retained losing-fork row
therefore reads `canonical` on an `orphaned` anchor: the column records what
was true when the row was last derived, not a current fact. Every event
identity these rows carry is fork-distinct: ordinary event identities embed
the block hash
(`crates/adapters/src/schema_v2/normalized.rs`), and a `MigrationApplied`
identity, `ens_v2_migration:{manifest}:{chain}:{correlation id}:MigrationApplied`,
is fork-distinct through its correlation id — a keccak over the serialized
evidence set, every entry of which carries the block hash, transaction hash,
and log index of the log it came from (`crates/adapters/src/schema_v2/migration/support.rs`,
`observation_evidence`, `event_evidence`, `correlation_id`). A losing-fork
association and the canonical event replayed after a reorg therefore never
share an `event_identity`. Each row also copies its position and stamp from the
very event whose identity it carries (`associate_event`), and the writer refuses
to move a row to a different position or evidence set, so a row's own anchor is
always the block of its named event. Two consequences follow. A lineage-checked
join to `normalized_events` on `event_identity` does establish the row's
readability whenever it finds a row, because a same-identity event can only
exist on the same block. What the join cannot do is find retained rows at all:
a redo deletes every normalized event in its range but keeps association rows
whose block is no longer readable, so a losing-fork row has no normalized-event
parent and still reads `canonical`. Any reader that reaches these rows without
that join, or treats one as current, must anchor the row's own
`(chain_id, block_number, block_hash)` on `chain_lineage` with a readable-state
predicate. The readers that treat these rows as current — the family child
reader (`crates/storage/src/families/topology/children.rs`) and the Interpret
admission loader (`crates/interpret/src/load/migration.rs`) — both anchor on
`chain_lineage`.

In today's one publishing reader the association-lineage predicate cannot be
the reason a row is withheld, so no test isolates it. The family child reader
reaches a correlation row only
through rows that sit at or after its block, and that ordering is bigname's own
invariant rather than a claim about ENSv2. A migration boundary's `evidence`
array is built from the raw-log observations the interpreter had already decoded
when it derived the boundary
(`crates/adapters/src/schema_v2/migration/support.rs`, `observation_evidence`),
and the child reader matches a correlation row only when the parent's retained
migration evidence (`project_name_state.migration_evidence`) contains the row's
`evidence_refs`. A matched
row therefore sits at or before the boundary that reads it, and the child
registration follows the boundary. A reorg that orphans the association's block
orphans every later block with it, so those rows fail their own lineage checks
in the same pass, and no reorg can orphan the row while leaving the rows that
read it readable. Both readers also require the `registry_announcement` edge,
joined on the association's own
`(block_number, block_hash)`, and an edge pinned to that block is orphaned by
the same Interpret redo. Deleting the lineage anchor from the child reader
therefore changes no outcome, both after the redo cascade and in the window
head publication opens before Interpret runs. Nor can a runner-driven run see
the checks disagree: head publication orphans the lineage and stamps the
required Interpret redo in one transaction, and Project cannot start until
Interpret has completed. After a real head publication and redo cascade the
retained row still reads `canonical` on an orphaned anchor, the edge is
orphaned, and no child is served from it. The anchor rule above still governs
any reader that reaches these rows without an edge join, which is where it is
the only guard.

The one place the identity-only attach is used is raw diagnostics, and it
never surfaces an orphaned row. `GET /v2/diagnostics/events` reads with the
canonical-only predicate (`apps/api/src/v2/diag_events.rs`,
`crates/storage/src/history/source.rs`): a normalized event is returned only
while its own `canonicality_state` and the `chain_lineage` row for its block
hash are both readable, so an event on a block that head publication has
orphaned leaves the route at once, before Interpret's redo deletes it. The
attach then adds every `migration_event_associations` row sharing the returned
event's `event_identity` with no lineage predicate of its own
(`crates/storage/src/history/paging.rs`). Because the identity is
fork-distinct, those rows sit on the returned event's readable block, and a
retained losing-fork row, whose event no longer exists, attaches to nothing.
What the response does not assert is current correlation: the only
per-association field it carries is `consumer_visibility`, which, like the
row's stored `canonicality_state`, is what Interpret recorded when it last
derived the row, and the route contract in `api-v1-routes.md` says so. The route behavior is pinned by
`diagnostics_hide_an_event_on_an_orphaned_lineage_with_its_still_canonical_association`
in `apps/api/src/tests/v2_history.rs`.
The position indexes on these
tables (`migration_event_associations_position_idx` and the two
`*_candidate_*_effects_position_idx` in `crates/storage/schema/baseline/05_normalized_events.sql`)
exist for `clear_redo_range` and range-scoped selection, both of which resolve
readability through `chain_lineage`; they are not an alternative to that anchor.

Slice 1 applies the same precedence to identity and discovery, with one explicit
intake carveout. A migration-created registry's independently admitted
`registry_announcement` edge remains an ordinary discovery row, active from the
announcement position, because it records indexability only and the watch plan
traverses it. Interpret attaches the `migration_registry_creation` relationship
in `migration_discovery_associations`, keyed to that ordinary edge;
the association does not change the edge's columns or active range. After an
activated parent transition, Project may use the readable canonical association
and active ordinary announcement to prove the current parent subregistry is the
migration-created `WrapperRegistry`; authority selection does not read it. Candidate or activated, the association establishes neither
result by itself and activates no correlation-dependent effect. Parent
reachability additionally requires the association's evidence-reference array
to be non-empty, every reference to be a non-empty object, and the whole array
to be contained in the activated boundary; an empty array, non-object reference,
or empty-object reference cannot authorize an ENSv1 child relation under a locked parent.
Correlation-dependent parent, topology, identity,
role, registration, renewal, and normalized-event rows from the watched registry
activate only when every group they reference is complete. Refused and incomplete
rows remain candidate. Association with the migration group is not
sufficient to reclassify an effect that the ordinary edge and raw event produce
without that association; independently derivable existing-family output remains
ordinary.

Each `migration_discovery_associations` row keys identity by the tuple
([`logical_edge_identity`](glossary.md#logical-discovery-edge-identity),
`migration_correlation_id`), never by the sequence-
assigned `discovery_edge_id`. `logical_edge_identity` uses the exact canonical
tuple, length-prefix encoding, domain separator, and Keccak-256 representation
in [ADR 0002](adrs/0002-surface-resource-identity.md#discovery-edge-observation-identity). The row may
retain the current numeric edge ID as a foreign-key join accelerator, but a full
schema rebuild rebinds that value without changing association identity. The row stores
`correlation_kind=migration_registry_creation`, the announcement position,
complete evidence references, canonicality anchors, `consumer_visibility`, and
the interpreter content hash. A reorg retains the association as diagnostic
evidence under its original lineage but excludes it from current correlation
state when either the ordinary edge or cited evidence is unreadable. On an
Interpret restart, the input loader restores readable associations for active
ordinary announcement edges before folding later facts from those registries.
Full replay restages the association before its downstream effects; replaying
the same evidence produces the same key and payload, with candidate or activated
visibility derived under the current interpreter content hash.

Other candidate identity or discovery values do not merge into ordinary
materialized rows. Interpret writes correlation-versioned
`migration_candidate_identity_effects` and
`migration_candidate_discovery_effects` rows containing the proposed stable
identity or edge key, complete proposed value/range delta, sorted correlation ID
set, `correlation_kind`, evidence references, chain positions, canonicality, and
`consumer_visibility=candidate`. Those diagnostic rows are not Project input
and cannot update an ordinary row's columns, provenance, `active_from`, or
`active_to`. An independently activated ordinary identity or discovery row is
therefore byte-for-byte unchanged by candidate evidence. Candidate interpretation writes no
ENSv1→ENSv2 migration-driven predecessor close or successor open to
`surface_bindings`.

One `migration_candidate_identity_effects` row proposes no effect. An
[activation refusal](glossary.md#activation-refusal) has `effect_kind`
`activation_refusal` and records why an unwrapped or unlocked wrapped
ENSv1→ENSv2 migration boundary stays a candidate:

- `effect_identity` is `migration-activation-refusal:<correlation id>:<clause>`.
- `migration_correlation_ids` holds the boundary's one correlation ID, and
  `correlation_kind` is `authority_transition`.
- `proposed_effect` holds `logical_name_id`, `boundary_event_identity`,
  `migration_path` (`unwrapped` or `unlocked_wrapped`), `refusal` and `clause`.
  `refusal` is `unlocked_registration_unmatched` when the boundary does not name
  the `.eth` name of its token's label with a recorded cleanup, and
  `unwrapped_cleanup_unproven` when the unwrapped cleanup proof below refused.
  `clause` names the check that refused.
- `evidence_refs` is the boundary's evidence. Position, block hash and
  canonicality are the boundary's.

`clause` takes exactly these values. The metric
`phase_runner_interpret_migration_activation_refusals_total` carries the same
value as its `clause` label.

- `registration of the label's .eth name with a recorded cleanup`: refusal
  `unlocked_registration_unmatched`, on an `unwrapped` or `unlocked_wrapped`
  boundary.
- `cleanup proof evaluated for the boundary`: refusal
  `unwrapped_cleanup_unproven`. No proof ran for the `unwrapped` boundary.
- The clauses of the unwrapped cleanup proof, each with refusal
  `unwrapped_cleanup_unproven`:
  - `unlocked migration controller declared at the block`
  - `one boundary for the name in the transaction`
  - `registrar observations in the boundary transaction`
  - `incoming and cleanup registrar transfers of the label`
  - `terminal transfer pair ending at the selected cleanup`
  - `ENSv1 predecessor and registrar lease of the name`
  - `lease live at the migration`
  - `boundary selector names this BaseRegistrar lease and cleanup`
  - `registrar transfers on the lease token in the boundary transaction`
  - `registrar transfers of the lease carry the name and token id`
  - `incoming transfer from the registrar owner`
  - `registrar transfers into the controller and from it to the Graveyard, in order`
  - `complete ENSv2 successor`
  - `ENSv1 registry reclaim, transfer to the Graveyard and record clears`

`locked_wrapped`, `locked_child` and `emancipated_child` boundaries are not
checked before activation and never get a refusal row.

Activation runs over the same batch output and emits no transition for a
correlation ID that a refusal row in it names. It does not read stored rows.
The clause is part of the identity, so a later derivation that refuses with
another clause writes a second row instead of conflicting with the first. Redo
clears these rows with the other candidate-effect rows of its range.

Only a registration the manifest-declared ENSv2 `.eth` registry emitted starts a
`.eth` second-level boundary: an admission of its address with no discovery edge,
under the `registry` role of `ens_v2_registry_l1`, holding at the registration's
block. Both migration controllers register only into their `ETH_REGISTRY`.
Each deployment sets it to the declared address through the `ethRegistry`
constructor argument, the third word of the deployment's `argsData`.
(upstream: .refs/ens_v2_mainnet_20261002/contracts/src/migration/UnlockedMigrationController.sol:L153-L166 @ ens_v2_mainnet_20261002@4f47cbcc)
(upstream: .refs/ens_v2_mainnet_20261002/contracts/src/migration/LockedMigrationController.sol:L102-L110 @ ens_v2_mainnet_20261002@4f47cbcc)
(upstream: .refs/ens_v2_mainnet_20261002/contracts/deployments/mainnet/UnlockedMigrationController.json:L16-L19 @ ens_v2_mainnet_20261002@4f47cbcc)
(upstream: .refs/ens_v2_mainnet_20261002/contracts/deployments/mainnet/UnlockedMigrationController.json:L624 @ ens_v2_mainnet_20261002@4f47cbcc)
(upstream: .refs/ens_v2_mainnet_20261002/contracts/deployments/mainnet/LockedMigrationController_Implementation.json:L16-L19 @ ens_v2_mainnet_20261002@4f47cbcc)
(upstream: .refs/ens_v2_mainnet_20261002/contracts/deployments/mainnet/LockedMigrationController_Implementation.json:L744 @ ens_v2_mainnet_20261002@4f47cbcc)
(upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/UnlockedMigrationController.json:L16-L19 @ ens_v2_sepolia_20261207@2d1a5f27)
(upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/UnlockedMigrationController.json:L624 @ ens_v2_sepolia_20261207@2d1a5f27)
(upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/LockedMigrationController_Implementation.json:L16-L19 @ ens_v2_sepolia_20261207@2d1a5f27)
(upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/LockedMigrationController_Implementation.json:L724 @ ens_v2_sepolia_20261207@2d1a5f27)
The declared addresses are in
`manifests/mainnet/ethereum/ens/ens_v2_registry_l1/v1.toml` and
`manifests/sepolia/ethereum/ens/ens_v2_registry_l1/v3.toml`.

A redeploy of the ENSv2 `.eth` registry keeps the earlier ENSv1→ENSv2 migrations
only while the old address stays declared as a closed range in the manifest. A
full redo checks each registration against the declarations at its own block,
so an address no longer declared starts no boundary for any earlier
ENSv1→ENSv2 migration. The
[2026-12-07 Sepolia redeploy](deployment.md#sepolia-ensv2-redeploy-of-2026-12-07)
drops the previous set whole, so no ENSv1→ENSv2 migration made on that set
starts a boundary.

A `.eth` second-level registration that no declared ENSv2 `.eth` registry
emitted starts no `.eth` second-level boundary. It stays ordinary ENSv2 state
under its registry's name.

A `locked_child` or `emancipated_child` boundary is matched separately. It starts
only from a registry an ENSv1→ENSv2 migration created. Bigname proves that
registry by the declared VerifiableFactory's `ProxyDeployed`, whose `sender` is
the declared locked migration controller or a registry an earlier
ENSv1→ENSv2 migration created. A registration such a registry emits can start a
child boundary and join its correlation group. A registration from any other
registry starts no boundary, joins no correlation group, and writes no refusal
row.

Consumer activation is a re-derivation semantic, not an in-place serving flag.
Slice 2A rotated the interpreter content hash for arm-scoped ordinary writes and
added an explicit transition value. The final activation slice now runs the
shared production/test activation function after all batch correlation paths finish;
there is no second test-only transition implementation. Its transition carries the exact
logical name, full chain position, expected `ens_v1` arm, predecessor selector,
expected `ens_v2` arm, and concrete successor binding/resource. The writer
locks the exact ENSv2 successor binding `FOR UPDATE`, resolves the predecessor
(the wrapper and child paths lock the one NameWrapper binding they close
`FOR UPDATE`; the registrar path reads the lease's evidence rows unlocked and
takes row locks only through the `UPDATE` that closes the open ENSv1
binding), and performs the cross-arm close and successor retain/open in that
same transaction. It never
ranks multiple predecessors and never applies the transition to descendants.
There is no runtime or manifest activation flag.

The `.eth` second-level selector is path-specific. The registrar-token
`unwrapped` and `unlocked_wrapped` paths record their exact BaseRegistrar
transfer to the Graveyard and select the lease: the one resource of the name
that carries an activated registrar lifecycle event (`RegistrationGranted`,
`RegistrationRenewed`, `ExpiryChanged`, `TokenControlTransferred`) with the
recorded token id, emitted by the recorded BaseRegistrar instance before that
cleanup, and whose registration was not released before the cleanup. Whether
the lease ever had an `ens_v1` binding is not consulted. The token is the
predecessor because the controller takes it from whoever holds it and reclaims
the registry record for itself before parking both in the Graveyard; the
registry-owner record never holds the token. A lease whose binding a
[registry-only handoff](glossary.md#registry-only-handoff) closed earlier
therefore still qualifies, and so does a lease granted with `registerOnly`
under such a binding, which never gets a binding of its own. Resources share a
token id only as successive leases of the same label, and a successor grant
requires the earlier lease to be past its grace period, which the adapters
settle as a `RegistrationReleased` no later than the grant's block, so the
release guard leaves exactly one live lease. Token evidence positioned at the
cleanup itself must also satisfy one of the two evidence conditions below.
Which of the four kinds carries the token id depends on the deployment profile:
the Sepolia profile indexes every BaseRegistrar numeric `NameRegistered` and
`NameRenewed` as a lifecycle event with the token id, while the Mainnet profile
indexes only those no admitted controller event covers
(`manifests/mainnet/ethereum/ens/ens_v1_registrar_l1/v1.toml`,
`crates/adapters/src/schema_v2/session_transaction.rs`). A controller registration
or renewal is interpreted from the controller's event, whose
`RegistrationGranted`/`RegistrationRenewed` after-state carries no token id, so on
Mainnet a lease a controller granted and renewed has only `TokenControlTransferred`
as lease evidence, and which transfer that is depends on the path. A retained lease
never transferred before its direct unwrapped migration is handed to the
controller first, so the migration transaction's own holder-to-controller
transfer precedes the cleanup. On the unlocked-wrapped path `unwrapETH2LD`
moves the token from the NameWrapper straight to the Graveyard, so for a name
registered straight into the NameWrapper that cleanup transfer is the lease's
first and only token-bearing event. The writer admits token evidence positioned
at the cleanup in two cases: when a canonical ENSv1 binding for the same name
and resource is positioned at the cleanup log, or when that resource carries an
activated canonical registrar lifecycle event of an admitted kind for the same
name, on a canonical lineage block, positioned strictly before the cleanup.
The latter event need not carry a token id; on Mainnet it can be the controller
grant. An earlier event in the same transaction qualifies. Either way the token
id, the BaseRegistrar instance, the release guard and the exactly-one rule
still apply: the cleanup transfer alone cannot establish a predecessor.
Predecessor resolution therefore relies on those
transfers being activated with the name's `logical_name_id`, which the
ordinary registrar adapter gives them whenever the surface is known.
For the registrar-token `unwrapped` path the cleanup proof below checks this
before activation. It refuses a boundary whose incoming or cleanup transfer row
lacks the name or the token id the boundary records.
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L118-L152 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L382-L395 @ ens_v1@91c966f)
(upstream: .refs/ens_v2/contracts/src/migration/UnlockedMigrationController.sol:L128-L150 @ ens_v2@a971bd6) The writer closes whatever `ens_v1` binding of the
name is still open at the cleanup position, zero or one, and refuses an
`ens_v1` binding opened at the cleanup instant itself. Authority-boundary
events are not lease evidence: they carry the registrar observation but land
on the resource that gained or lost the name. The `locked_wrapped` path
selects the live NameWrapper resource immediately before the ENSv2 registration
boundary and closes it there.
(upstream: .refs/ens_v2/contracts/src/migration/UnlockedMigrationController.sol:L92-L121 @ ens_v2@a971bd6)
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L172-L175 @ ens_v1@91c966f) The unlocked wrapped controller unwraps before
injecting the ENSv2 registration, so ordinary ENSv1 interpretation has already
closed its wrapper binding and reactivated its registrar position before that
recorded transfer. If no prior registrar identity was materialized, that exact
transfer confirms the fallback identity with its binding effective from the
preceding `NameUnwrapped`; the cleanup-relative time predicate remains strict.
For an existing registrar-token `unwrapped` migration, adapters reconcile the
complete transaction before folding that block's retained ENSv1 state. The
proof requires the admitted BaseRegistrar holder-to-controller transfer,
registry reclaim to that controller, registry transfer to Graveyard, any
emitted resolver/TTL clears, the matching registrar transfer to Graveyard,
and exactly one complete ENSv2 successor for the same name and transaction.
A complete successor is the registry's registration with one mint to the
registrant by the controller, one link of the token to its resource, and the
first role grant on that resource, to the registrant. The proof counts the
resource's links from the registration to the end of the transaction and
requires exactly one. The link precedes the grant. The mint precedes the
link, or follows the grant with no other role change on the token between
them. These are the two orders the declared registries emit.
(upstream: .refs/ens_v2_mainnet_20261002/contracts/src/registry/PermissionedRegistry.sol:L501-L506 @ ens_v2_mainnet_20261002@4f47cbcc)
(upstream: .refs/ens_v2_sepolia_20261207/contracts/src/registry/PermissionedRegistry.sol:L503-L516 @ ens_v2_sepolia_20261207@2d1a5f27)
The controller entry and selected cleanup must be the unique terminal pair
of same-label registrar transfers, in strict log order. Earlier ordinary
transfers remain outside the reconciliation window: their token control,
permissions, binding changes and authority history are preserved and folded
into the predecessor state. An approved intermediary can therefore receive
the token before transferring it into the controller in the same transaction.
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/migration/UnlockedMigrationController.sol:L92-L120 @ ens_v2_sepolia_20261001@07e55a05)
The name may enter the transaction bound to its lease or, after a registrar
transfer without `reclaim`, to the registry-only resource the lease goes on
under; the registrar state is the lease either way.
The successor proof's mint and role checks stop once its registration's mint
and role grant have both occurred. Subsequent same-transaction token transfers
and role changes remain ordinary. The resource-link count does not stop there.
It runs from the registration to the end of the transaction, requires exactly
one link, and checks that link's position.
(upstream: .refs/ens_v2/contracts/deployments/sepolia-20260629-r1/ETHRegistry.json:L2347 @ ens_v2@a971bd64)
Reconciliation retains raw facts and normalized ownership/cleanup observations,
but removes intervening ENSv1 authority bindings and the permission grants
those temporary authorities derive. Permission revocations stay on the resource
whose grant they close. On the lease every revocation is kept for audit. On the
registry-only resource a transfer without `reclaim` left the name bound to, a
revocation is kept when it closes a grant made before the transaction: the
controller's reclaim revokes the registry owner's handoff grants there, and
dropping those revocations would leave the grants as the latest permission rows
Project folds. A revocation that closes a grant the reconciliation itself
removed is removed with it; the removed grant must precede the revocation in the
transaction for the same subject and scope, since the registry owner the reclaim
revokes may already be the Graveyard, which the transaction's own registry
transfer grants again one log later.
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L63-L68 @ ens_v1@91c966f)
Registry metadata observations remain attached
to the existing registrar resource without fields that would restore temporary
registry-only authority. Thus the actual registrar lease stays the predecessor
at cleanup, and no replacement ENSv1 binding survives the strict cross-arm
transition. Missing,
ambiguous, or mismatched proof leaves ordinary interpretation unchanged. The
boundary then stays a candidate: Interpret stores one
[activation refusal](glossary.md#activation-refusal) naming the refusing clause,
emits no migration authority transition and commits the batch. The writer still
treats zero or multiple eligible predecessors of an activated boundary as
integrity errors.
(upstream: .refs/ens_v2/contracts/src/migration/UnlockedMigrationController.sol:L111-L119 @ ens_v2@a971bd64)
(upstream: .refs/ens_v2/contracts/src/migration/UnlockedMigrationController.sol:L146-L148 @ ens_v2@a971bd64)
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L382-L395 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L1022-L1031 @ ens_v1@91c966f)

A lease that bigname first learns of from a legacy-controller `NameRenewed`, with
no registration observed, records the zero address as its holder until a
BaseRegistrar transfer names one. For such a lease the proof does not compare the sender of the
holder-to-controller transfer with the recorded holder, since the controller
takes the token from whoever holds it. Every other clause above still applies,
so a transfer of that lease to anyone but the controller is not reconciled.
(upstream: .refs/ens_v2/contracts/src/migration/UnlockedMigrationController.sol:L92-L121 @ ens_v2@a971bd64)

The proof requires a `NewResolver` clear to the zero address when the name has
an ENSv1 resolver, except when that resolver link came from the 2017 registry.
A lease can exist with no write to the current registry. The current registry
reads its fallback to the 2017 registry only while it holds no record of the
name. Its `setRecord` emits `NewResolver` only when its own stored resolver
changes. So a name whose resolver only the 2017 registry holds is not refused
for a missing resolver clear.
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L118-L128 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistryWithFallback.sol:L18-L24 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L33-L41 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L174-L188 @ ens_v1@91c966f)

The proof refuses some ordinary chain shapes. Each such boundary stays a
candidate with its activation refusal:

- A name whose current-registry owner was set to the zero address before the
  ENSv1→ENSv2 migration, while its lease has no recorded holder.
- A lease bigname never named by its label, known only from a numeric
  BaseRegistrar history.

Each unwrapped boundary that stays a candidate without the proof logs a warning,
`unwrapped ENSv1→ENSv2 migration boundary stays a candidate without its cleanup
proof`, naming the clause that refused it, with the chain, block, transaction
and name.

For an activated `.eth` second-level boundary, zero matching ENSv1
predecessors and multiple matching ENSv1 predecessors are both integrity
errors in the identity writer. Only `unwrapped` and `unlocked_wrapped`
boundaries are checked before activation. For `unlocked_wrapped`,
`locked_wrapped` and child boundaries the writer's predecessor check is the
only predecessor check: they are not checked against their predecessor before
activation. The unlocked ERC-721 entry accepts transfers only from BaseRegistrar,
whose `ownerOf` rejects a token after its expiry, and both wrapper entry points
accept transfers only from NameWrapper. NameWrapper treats a `.eth` second-level
name as expired for transfer at the start of registrar grace.
(upstream: .refs/ens_v2/contracts/src/migration/UnlockedMigrationController.sol:L92-L103 @ ens_v2@a971bd64)
(upstream: .refs/ens_v2/contracts/src/migration/AbstractWrapperReceiver.sol:L48-L55 @ ens_v2@a971bd64)
(upstream: .refs/ens_v2/contracts/src/migration/AbstractWrapperReceiver.sol:L101-L124 @ ens_v2@a971bd64)
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L35-L50 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L71-L76 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L815-L835 @ ens_v1@91c966f)
Therefore a completed supported second-level migration with no active ENSv1
predecessor means an ENSv1-from-genesis interpretation is corrupt; it is not a
valid chain state to tolerate. This rule is deliberately limited to `.eth`
second-level transitions. An emancipated child is gated by wrapper expiry
rather than registrar expiry and can migrate while its parent sits in registrar
grace, so slice 3A must state and prove its own predecessor rule instead of
inheriting this one.
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L820-L823 @ ens_v1@91c966f)

The separately reviewed and separately merged slice-1, slice-2A, slice-2B, and
slice-2C implementation PRs deploy together at one planned [re-derivation
boundary](glossary.md#re-derivation-boundary), alongside
[PR #391](https://github.com/ensdomains/bigname/pull/391). The deployment adopts
one interpreter content hash, performs one full source re-walk, and makes one
Project publication decision for `ethereum-sepolia`.
Other chains retain independent publication decisions. Candidate
and activated forms remain distinct replay and acceptance-test inputs, but there
is no production interval that serves candidate-only data on the migration
target chain for ENSv1→ENSv2 migration. The ordinary announcement edge prevents
an intake gap in the restart, historical-replay, and live-follow boundary
fixtures.

Product history cursors hold a position in the history order rather than a
normalized-event row ID, so the slice-1 test re-walk leaves them to the
[history walk](glossary.md#history-walk) rule in
[api-v1.md](api-v1.md#cursors-and-pagination). A diagnostic-events
cursor issued before the re-walk at a fixed readable chain head must remain
valid and continue from the same stable normalized-event anchor, although its remaining rows and fields
may reflect candidate admission. A pre-existing diagnostic row's numeric
`normalized_event_id` may change while its `event_identity` and pre-existing
semantic fields remain stable. Storage may preserve the numeric normalized-
event ID or resolve the old token through stable `event_identity` plus its stored
sort tuple; these are alternative strategies. Newly issued cursor bytes need
not match their earlier values.
The control and candidate test runs hold every other shared-boundary input
constant, including PR #391's topology serialization.

## Raw facts and payload retention

Ingest persists the minimum selected transaction, receipt, and log fields
needed to reproduce interpretation. These `bigname_phase` rows are the complete
current raw-fact family; there is no retained call-snapshot or generic payload-
cache table. Project hydration and request-scoped lookup call providers at an
explicit block position without turning those responses into raw facts.

`label_preimages` stores a verified labelhash-to-label observation: the proven
raw label bytes plus the normalization verdict for those bytes. A preimage
may improve readability but cannot create a surface, ownership, resolver,
record, permission, or primary-name fact by itself. The verdict gates how the
decoded text is consumed: Project reads it at build time and composes the text
into name-typed output only when the verdict is true. A later verdict change
does not reach projections by itself — a recompute-flags verdict flip stamps a
redo only for a surface visibility-class transition on its own chain, so any
other flip propagates through the full-range Project redo on every chain that the
[recompute-flags runbook](deployment.md#stale-label-flags) requires, not
automatically. A false or error verdict keeps the proven bytes in the
store but withholds the text from names, so serving falls back to the
documented [non-name forms](glossary.md#non-name-form) — the escape-encoded raw
bytes when the label does not decode, the labelhash placeholder when it does.
For a name surface that stores no raw bytes the serving read applies the
verdict itself, each time it computes the
[rendered name](glossary.md#rendered-name): a label is text only when its
preimage decodes and its verdict is true, and is the labelhash placeholder
otherwise, undecodable bytes included. No Project redo is involved, so a new
preimage or a changed verdict shows on the next read.

## Rainbow-table preimage import

The ENS rainbow table maps a labelhash to a candidate human-readable label.
`ens_names` keeps the upstream table shape — one `(hash, name)` row per
candidate, where the generator records `hash =
keccak256(name)`.[^graph-ens-rainbow-table][^graph-ens-rainbow-hash]

Authority stays split between the two tables. `ens_names` is an unverified
staging store: every operator-loaded row is only a claim. The API also stages
there each label a name request proves
([name inputs](api-v1.md#name-inputs)), and the import checks those rows like
any other. `label_preimages`
remains the verified store: a candidate becomes a preimage row only when it is
exactly one DNS label and re-hashes — keccak256 of the raw label bytes — to the
row's recorded hash. A rejected candidate leaves no trace beyond the import's
logged counters. Collapsing the split would put unverified claims into the
verified store, so it stays.

**Load the dump into `bigname_phase`, not `public`.** The upstream generator
emits SQL that clears `search_path` and then creates and fills
`public.ens_names`
(upstream: .refs/ens_rainbow/src/main.rs:L26 @ ens_rainbow@bc44492)
(upstream: .refs/ens_rainbow/src/main.rs:L36 @ ens_rainbow@bc44492)
(upstream: .refs/ens_rainbow/src/main.rs:L46 @ ens_rainbow@bc44492).
bigname declares its own `ens_names` inside the phase schema
(`crates/storage/schema/baseline/07_labels.sql`), and the runner connects with
`search_path = bigname_phase` and no `public` fallback, so the import reads
`bigname_phase.ens_names` only. Applying the upstream dump unmodified therefore
fills a table the importer never reads, and the run reports zero scanned rows
rather than failing — the phase table exists, it is just empty. Load the dump's
rows into `bigname_phase.ens_names` without letting the rest of the dump run
against that table: `\copy` the data section, or extract the dump's `COPY`
statement and retarget only that. A `COPY` into the table fails on the first
hash it already holds, and API hosts may already have staged label candidates
there. Setting `BIGNAME_API_LABEL_STAGING_PER_SECOND=0` stops new candidates
but keeps those already staged. So whenever the table may hold candidates, copy
into a temporary table and insert from it with `ON CONFLICT DO NOTHING`. Copy
directly only when staging is `0` on every API host and the table is still empty
after that. Do not rewrite the dump's schema
qualification globally, because the same rewrite also redirects the dump's
`DROP TABLE`
(upstream: .refs/ens_rainbow/src/main.rs:L33 @ ens_rainbow@bc44492)
and `CREATE TABLE`
(upstream: .refs/ens_rainbow/src/main.rs:L36 @ ens_rainbow@bc44492)
at the phase table. That drops it along with any rows already imported and
rebuilds it from upstream's two-column `character varying` definition, losing
the baseline's `text` types, both `CHECK` constraints, its comments, and the
`bigname_verify` SELECT grant, which is not restored by default privileges.
Then run the import and check the logged scanned-row counter against the dump's
row count.

`phase-runner label-preimages import-ens-rainbow` walks `ens_names` in
hash-keyset batches, proof-checks every row, and inserts the survivors with
`source_kind = 'ens_rainbow_import'` at priority 10 — below the interpreter's
chain-observed priority 100, so within one normalizer version a later chain
observation of the same label takes provenance precedence. A normalizer-version
bump suspends that precedence until repair: every `label_preimages` row written
under the old version — rainbow-imported rows included — must be refreshed by
`phase-runner redo --phase recompute-flags` before interpretation of the
label's next chain observation can proceed, and because rainbow rows carry no
chain coordinates the recompute selects them chain-independently, so one
chain's pass repairs every rainbow row. Conflicts on the `label_preimages`
primary key insert nothing: a re-run is a no-op and an existing verified row
is never rewritten. Rows carry the same normalization verdict the interpreter stores —
a proof-checked label whose bytes differ from their normalized form is kept
with `normalized_under_version = false` and the reason, not discarded. The
deleted worker importer instead hashed the normalized form, which admitted only
already-normalized labels; the current schema keys the labelhash on the raw
bytes and stores the verdict as a flag, so the port proofs the raw bytes.

The import writes `label_preimages` only — never projection rows. Projections
pick up the new preimages through Project:

- On a fresh deployment, load `ens_names` and run the import before the first
  Project walk; the first walk derives child names with the preimages present.
- On a populated database, run the import and then redo Project over each
  chain's full retained range, for example
  `phase-runner redo --chain ethereum-mainnet --source 'ethereum-mainnet:<key>:<kind>:<seed-basis>:<start>[:<role>]=<endpoint-env>' --phase project --from-block <first retained block> --to-block <head>`.
  Repeat `--source` with the complete intake-capable descriptor set recorded by
  that chain's Ingest cursors.
  A windowed or incremental Project run re-derives only its affected scope.
  Child-topology closure can add a connected component, but it does not cover
  older disconnected child edges; the full-range redo is the required
  sequence.

[^graph-ens-rainbow-table]: (upstream: .refs/ens_rainbow/src/main.rs:L36 @ ens_rainbow@bc44492)
[^graph-ens-rainbow-hash]: (upstream: .refs/ens_rainbow/src/main.rs:L50 @ ens_rainbow@bc44492)

## Canonicality and reorgs

Every fact-derived row that can be invalidated by a reorg carries chain,
number, hash, and canonicality evidence. `chain_lineage` is the authority for
parentage and readable block identity. Serving paths never join the deleted
`public.chain_lineage` table.

**At most one readable block per height, enforced by the schema.** A partial
unique index makes a second readable row at the same height impossible to
insert:

```sql
CREATE UNIQUE INDEX chain_lineage_readable_height_idx
    ON chain_lineage (chain_id, block_number)
    WHERE canonicality_state IN ('canonical', 'safe', 'finalized');
```

`chain_lineage` holds every competing branch it has observed, but only one row
per `(chain_id, block_number)` may be readable at a time, so "the block at
height N" is a total function on the readable set rather than a choice among
candidates. Head publication must therefore orphan a displaced branch in the
same transaction that promotes its replacement — that ordering is not a
convention, it is what keeps the index satisfiable.

Two consequences for readers. A height lookup on readable rows needs no
tie-break, ordering, or `LIMIT 1` to be deterministic; adding one hides a
constraint violation rather than resolving an ambiguity. And a presence check
that treats an ambiguous readable height as a fatal error — see the interpret
range checks below — is asserting an invariant the database already guarantees,
not handling a reachable state.

Head publication walks by block hash, marks the orphaned suffix explicitly,
publishes the replacement readable head, and records downstream redo in one
transaction. The same transaction clears active resolution-divergence
observations whose recorded positions include an orphaned block. There is no
legacy execution-cache invalidation call.

Project output is admitted only when its publication target is at or before the
selected readable head. Equal-height admission requires the selected block hash
to match. Name, relation, inventory, and primary-name reads all apply
this rule against phase lineage.

When a chain is removed from runtime configuration, recovery may change its
active phase row to the non-paging `completed` state without claiming that the
phase finished its work. If the chain is configured again, a completed Ingest
row resumes unless its current block and live handoff match its target. A
completed Verify row resumes unless it has a matching current/target block pair
and a [verification level](glossary.md#verification-level). Ingest already
persists its summary and every configured source cursor in one transaction.
That atomic set contains only
[intake-capable sources](glossary.md#source-role), so those completion markers
cannot survive without the matching source progress. Recovery also clears the
live handoff when it changes an active Ingest row to `completed`; this makes a
later re-add resume from the preserved source cursors even if an older runner
stopped between its formerly separate summary and cursor writes.

When a bounded Ingest redo loads a source boundary in its completing batch, the
source progress adopts the boundary marker returned by that load. The marker
must match the source target resolved before the load; a different hash at the
same boundary height fails the redo instead of substituting the pre-load target
for the loaded marker. The completing phase summary comes from the source whose
target is the redo range end after its boundary marker passes these checks. If
multiple sources meet at that height, all of their checked markers must agree.
In a multi-source redo, the final batch reloads an in-range source boundary below
the overall redo end when durable phase progress has passed it, so its completion
evidence also comes from the current
[watch plan](glossary.md#watch-plan--watched-tuple). An equal-height
durable phase marker is not intercepted by that reload. Each non-completing
batch also stores a map from source key to the boundary marker returned by an
actual source load during the active redo. At any source boundary where the
durable phase marker is exactly that height, including the overall redo range
end, a later batch resuming exactly there accepts only the stored load-derived
marker, which must
exist at that height and equal the fresh source target. A missing marker, such
as an active checkpoint written before this map existed, or a different hash
fails closed and requires a fresh redo of the full range. When this per-source
evidence proves that the boundary was inside the completed redo range, redo
completion updates the source cursor only when matching block lineage already
records that height and hash. The map is cleared with the other resumable redo
progress on completion or boundary divergence. The cursor update and phase
summary share one transaction. The previous live handoff remains in place until
the next normal Ingest pass confirms the reconciled cursor and publishes the
replacement handoff.

`chain_phase_state.redo_manifest_authority_fingerprint` binds the numeric
Ingest redo checkpoint and its per-source marker map to the chain's active
manifest payloads, excluding `normalizer_version`. Those payloads include the
roots, contracts, addresses, and watched block ranges contributed directly by
the manifests. Watch-relevant discovery-edge admissions are not fingerprinted.
An exact-range resume preserves evidence only when the stored fingerprint
matches the fingerprint of the current active payloads. Today no production
Interpret path can write a watch-relevant discovery edge while an interrupted
Ingest redo retains its checkpoint: phase-start compatibility checks gate those
writers. Manifest synchronization may run after the interrupted session's locks
are gone, but any widening stamp clears the redo cursor, fingerprint, and
per-source boundary markers before another attempt can resume. A missing or
different fingerprint likewise clears the resumable evidence and reports that
the active manifest/watch-plan inputs changed; rerunning the redo then loads the
full range under those inputs. Existing active redo rows receive no backfill,
so their first post-upgrade resume fails closed and requires that full-range
reload.

During one active Ingest redo attempt, the runner prepares persisted manifest and
discovery [watch intervals](glossary.md#watch-plan--watched-tuple) once, then clips
them to each fetch window. The existing phase exclusion and manifest-sync locks
keep those inputs stable. This process-local plan is keyed by chain, attempt
generation, and redo range; a new or resumed attempt reloads it. A completed
outcome or error from redo batch execution discards the matching entry.
Interruption or failure elsewhere in the runner may retain an entry until it is
replaced or the engine is dropped. A subsequent attempt cannot reuse that entry
because its generation changes. Canonical creation announcements are still read
for each window, and same-window announcements still expand the fetch before it commits.
Normal Ingest, Live, and uncoordinated library calls retain their per-window
planning. Redo batch size, provider reads, and fork checks are unchanged.

`chain_phase_state.redo_attempt_generation` has this contract: This nonnegative, row-local counter increments when an explicit redo begins, when the phase runner installs or extends a required redo stamp for a downstream phase (Interpret/Project), and when the shared required-Ingest installer records genuinely new manifest or discovery demand. New same-range demand advances the generation because an older attempt may already have passed those blocks under a narrower filter. Repeated observation of an unchanged discovery-watch admission never calls the installer and therefore does not advance the generation.
A batch carries that generation together with the persisted redo mode and the actual execution
range chosen at begin time. Its pool-backed progress update, including the
per-source boundary-marker map, succeeds only while all three values still
match the active row. No match means another attempt has superseded the batch;
the update records nothing and returns `redo attempt superseded; progress not
recorded`. Completion reads the generation again in the transaction that locks
the row. A stamp can land after the last progress write and leave the mode and
range as they were. Completion then finds a changed generation and does not
clear the redo or restore the cursor. It records the failure on the row, keeps
the redo in progress, and returns `was overtaken before it completed` with the
command to rerun. A Project redo completes all the same while Interpret
carries a required redo that reaches the top of the Project redo's range, as
[table ownership](#table-ownership) explains.
Completion, failure recording, and downstream redo finalization use
the connection that owns the phase advisory lock, so losing that connection
also prevents their writes. This generation fence closes the redo-progress
instance of [#452](https://github.com/ensdomains/bigname/issues/452); that issue
continues to track whether every pool-backed phase write should move to its
lock-owning connection.

Retained lineage alone does not authorize that reconciliation when an
interrupted redo has already advanced past its last boundary. If the provider
then reports a different hash at the same boundary height and that older fork
also has retained lineage, the resumed redo fails instead of treating the fresh
hash as newly loaded. The failure keeps the redo marked in progress, clears
only its resumable progress, and leaves the source cursor unchanged. Re-running
the redo therefore starts at the requested range beginning and loads the
boundary under the current [watch plan](glossary.md#watch-plan--watched-tuple)
before cursor reconciliation can proceed. If that fresh hash has no retained
lineage, the equal-height evidence requirement still applies: the phase summary
cannot adopt the fresh resolution without a matching per-source marker returned
by a load during that redo.
Together with the per-chain manifest/watch-plan fingerprint, this closes the
last-boundary case when active inputs change between attempts. At manifest
synchronization, a semantic comparison of previous and desired watched event,
emitter scope, and start block now covers interior retained heights: any
widening that intersects stored Ingest coverage stamps a required Ingest redo
through the latest published ingested head. That redo reloads the whole
affected range under one current manifest/watch-plan fingerprint. Every redo
checkpoint uses the boundary returned by the load itself. Loaded headers must
form one parent-linked window, and each resumed window must descend from the
durable prior-batch checkpoint; a fork switch restarts the redo from its range
beginning instead of combining coverage from sibling forks. Completion of a
manifest-required redo also requires its loaded range-end hash to equal the
readable hash at that height. Ordinary repair redos retain their existing
ability to reconcile a source cursor to another retained fork before normal
head publication.

The widening comparison first proves that persisted address epochs continuously
honor the desired direct-address promise. It refuses an existing gap before the
ordinary widening path can stamp a required Ingest redo; redo state is created
only for a promise that the persisted interval union can represent. If a
required Ingest redo is pending anywhere on the chain, manifest synchronization
deliberately and conservatively refuses to remove a previous all-emitter watch
when the desired address-scoped replacement would expose a persisted epoch gap.
The redo need not belong to that watch; let it complete and retry, or split a combined
[registry-announcement widening](glossary.md#discovery-rule-widening-and-narrowing) and
all-emitter removal so its redo completes first. The transaction leaves the
previous watch plan and redo state unchanged.

### Resolver record IDs

For the record-ID resolver generation described in [architecture](architecture.md),
Interpret retains link and value changes as immutable normalized events. Project
alone joins canonical links to record values and publishes per-name inventory.
Interpret never stores a current record-value map for later event fan-out.
`ResolverPermissionArgument` retains the permission resource's raw argument;
Interpret may restore this bounded selector metadata to interpret subsequent
role changes. It is not a name binding or a record value. The fresh schema admits
`ResolverRecordLinked` and `ResolverPermissionArgument` in the normalized-event
kind constraint; both retain the existing `ens_v2_resolver` derivation kind.
Initialized databases require the three `20260909120000`–`20260909120200`
schema-migrations before enabling this resolver generation. They add a wider
constraint without validating old rows, validate it in a separate transaction,
and then replace the old constraint. No rows or identity keys change.
The old constraint continues to reject the new kinds until the final swap.
A failed stage leaves the preceding constraint effective; fix the failure and
resume the ordered schema-migrations. After new facts exist, retain the wider
constraint when rolling back application code so those immutable facts remain
valid. An application rollback must also stop interpreting this generation.

## Interpretation replay

Normalized-event writes preserve immutable event identities and payloads,
compatible replay, input occurrence order, and successful first-insertion order.
Database constraints remain authoritative for invalid references and values.
An error rejects the entire physical Interpret write transaction, including
identity and discovery writes made earlier in that transaction; it does not
undo previously committed batches. Runner progress is recorded after success,
separately from that write transaction.

Rejected input does not promise exact sequence consumption or subsequent
numeric IDs, that no later submitted row was attempted, or which error wins
when several faults coexist. SQL failures identify the attempted INSERT slice
with original submitted indexes and at most 500 identities; immutable conflicts
identify rejected identities. The SQLSTATE-based classifier and explicit
classification of immutable identity conflicts are unchanged. The former
preflight message and whole-call summary are not part of this contract.
This writer is covered by the [interpreter content hash](glossary.md#interpreter-content-hash);
changing it requires the full-history adoption described below, including
restarting an interrupted attested range when its hash changes.

Interpretation is deterministic for a fixed manifest set, interpreter content
hash, canonical raw facts, and requested block range. A bounded Interpret redo
may replace only derived identity, discovery, and normalized-event output in
that range. Immediately before replacement, it may preserve the resolver
references Project needs to identify rows affected by disappearing events.
Those coordination rows are consumed by Project publication and are never
served. Raw facts are never edited by replay.

The ENSv1→ENSv2 `consumer_visibility` rule is included in the interpreter
content hash. Replaying one fixed hash reproduces the same correlation sets,
visibility, event identities, and payloads. Changing candidate groups to
activated groups therefore invalidates the full interpreted range and downstream
Project range; it is never a row-local patch or API-only configuration change.

Interpret redo proves raw-data presence without pretending that Live extended
each finite ingest source. Each `ingest_cursors` row proves that the source
reached from its configured start through its persisted target; Live does not
advance those source cursors. Before checking range coverage, the redo guard
already requires the complete configured source-key set and each source's
normalized kind, seed basis, and start block to match the persisted cursor
identities. That same check applies to
the configured intake-capable source set. A runtime
start above the redo range does not bypass that identity check. The guard also
requires one readable `chain_lineage` row at every height in the full execution
range. The schema-v2 baseline's partial unique index on
`(chain_id, block_number)` for `canonical`, `safe`, and `finalized` rows makes
two readable hashes at one height
structurally impossible in the supported schema; the redo check still fails if
the row is missing or if database integrity has been compromised. Cursors and
lineage both prove only the facts selected by the [watch
plan](glossary.md#watch-plan--watched-tuple) active when each block was loaded;
neither proves facts added by a later watch plan. Manifest synchronization
records a [manifest-authority marker](glossary.md#manifest-authority-marker)
when that authority changes, a persisted admission-floor repair invalidates
derived results, or stored manifest event history is repaired. Every Interpret
redo that would discharge the marker fails closed unless the operator passes
`--attest-watch-set-coverage <token>` with the invalidation token printed by the
fence error. Before passing it, the operator must run the
[mandatory historical fetch for any widened
range](manifests.md#mandatory-historical-fetch-after-watch-plan-widening), or
confirm that the change widened nothing. A multi-chain redo takes repeated
`--attest-watch-set-coverage <chain>=<token>` values. The locked redo begin
rejects a token that no longer matches the current marker.

Each attested discharge appends one immutable
`manifest_authority_attestations` row in the same transaction that begins the
redo and adopts the new [interpreter content
hash](glossary.md#interpreter-content-hash). It records the chain, Interpret
phase, redo range, authority fingerprint, invalidation token, runner instance
ID, and attestation time, with one row allowed per chain, phase, and generation.
The runner emits error-level structured telemetry from that row after commit;
if it stops before emission completes, a restart re-emits the row only after
the locked begin matches and commits the same interrupted redo. The same token
may resume that exact active, audited redo, but it is invalid after completion
or for any other redo. If the interpreter content hash changes while that redo
is interrupted, the same token and exact range preserve the audit
association while the redo cursor is cleared. Interpret walks the audited range
again from its beginning under the new hash; later interruptions under that
hash resume normally.

Manifest synchronization distinguishes manifest-authored watch-plan widening
from narrowing and unrelated authority changes. A widening over retained
coverage stamps the required Ingest redo; successful completion supplies the
current-watch-plan fetch before Interpret can run. The attestation remains the
operator's durable acknowledgement of every manifest-authority change,
persisted admission-floor repair, or stored manifest event-history repair,
including invalidations that stamp no Ingest work. An interpreter content hash
rotation with neither a current manifest-authority marker nor an active audited
redo remains flagless.
A missing lineage height, more than one readable row after loss of the schema
constraint, or an uncovered part of a source's finite target remains a fatal
presence failure.

The interpret engine loads the prior identity state required by the range,
folds physical batches without changing semantic order, and revalidates the
resume marker and current block anchors in the write transaction. A concurrent
reorg therefore cannot publish interpretation derived from an unreadable
branch.

An ENSv1 surface-materializing renewal may emit an additive
[state-derived normalized event](glossary.md#state-derived-normalized-event).
Its `source_manifest_id` comes from the retained registry authority or registry
state used for serving, while its block, transaction, log, canonicality, and
`raw_fact_ref` come from the renewal that materializes the surface. It retains
the existing `ens_v1_unwrapped_authority` derivation kind and is distinguished
by `after_state.state_derived=true`. The earlier [pre-surface](glossary.md#pre-surface)
`ResolverChanged` keeps its null `logical_name_id` and remains immutable. Its
`resource_id` may already identify a known control authority before the surface
is learned; it remains null when no authority or registry read resource was known.
This behavior requires no
`normalized_events` check change or schema-migration.
Surface-materialization and per-log authority-transition resolver copies carry
`after_state.resolver_source_role`, preserving their old- or current-registry origin
so compacted restoration survives a later global resolver selection.

The additive named `RegistrationGranted` is a [state-derived normalized event](glossary.md#state-derived-normalized-event), marked `state_derived`, `surface_materialization`, and `registrar_surface_snapshot`. It reports the retained lease's original registration timestamp and current expiry, owner, resolver, and ownership permissions. Its raw position is the readable trigger; a bounded provenance object retains the original numeric grant and latest registrar-owner, registry-owner, and resolver evidence. Subsequent retained state carries these references without accumulating history. Restoration handles the marked snapshot separately from an on-chain registration. Project uses the verified original timestamp only for this marked case; compact product history omits rows with both markers `state_derived=true` and `registrar_surface_snapshot=true` before pagination, while diagnostics retains them. Missing, null, or false markers do not exclude any row; other state-derived events and the original resource-only grant keep their existing history behavior.

The marked snapshot (the [registrar surface snapshot](glossary.md#registrar-surface-snapshot)) and Project's join by resource identity coexist, and each covers reveals the
other does not. The snapshot gives an immediate adapter-side binding when a source that is
neither a registrar controller nor the NameWrapper discloses the label; the ENSv1→ENSv2 migration
on Sepolia depends on that binding existing before the migration boundary. It is deliberately not
emitted where a registrar controller event or a wrap names the lease, which is nearly every mainnet
name, because copying a grant, an expiry and permission rows per registration would duplicate
facts the original rows already hold. There Project attaches the original resource-keyed rows to
the name (see [projections](projections.md#exact-name-projection)). When both exist for one name,
they describe one registration: the original grant and the snapshot share a `resource_id`, and
`registered_at` is the original grant's block time either way.

For this disclosure rule, launch-bounded transfers to the manifest-declared Graveyard and admitted cleanup observations carry `registrar_surface_retired` in their existing event payload. The bounded retained evidence records that retirement separately from the ENSv1 current-registry fallback marker. It prevents a later preimage from reopening that lease and does not replace migration correlation or relax exact cleanup evidence. A subsequent independently proven new numeric grant has a new lease identity.
Numeric registrar renewal and controller name enrichment use the same retirement
veto before creating a new ENSv1 binding. They retain the actual renewal, expiry,
name, resource, lineage, holder and bounded retirement evidence. Retirement does
not close an existing ordinary binding, delete the retained lease, or prove
that an ENSv1→ENSv2 migration completed; incomplete migration evidence remains
subject to the same exact correlation requirements.

Only active manifests participate in raw-log selection and watch authority.
Interpret separately retains metadata for stored deprecated manifest versions
so a state-derived event can preserve the manifest identifier and source family
of the state it surfaces. A retained manifest identifier absent from all stored
versions is a data-integrity error in both live interpretation and restoration;
it is never attributed to the currently active triggering source.

A current-registry `NewOwner` or `Transfer` that ends old-registry fallback
resolution persists that handoff at the ownership log's raw position. When an
old-registry pointer was already linked, the current registry source emits
additive linked `ResolverChanged` rows with the zero address for every retained
registry, registrar, or wrapper resource that could carry the old pointer, and
`after_state.registry_fallback_handoff=true`; the earlier selection and surface
materialization rows remain immutable. Retained linkage includes resources that
inherited the pointer during an earlier authority epoch and are no longer the
current registry, registrar, or wrapper resource. A same-owner `Transfer` still
leaves a normalized handoff row when it would otherwise produce no state delta,
so compacted restoration cannot reopen old-registry input. Same-transaction
registration reconciliation leaves each resource-specific handoff row attached
to its original resource.
An old-registry zero selection clears active copies but retains an inactive resource carrying the prior pointer. Whenever that resource becomes active again through a registry, registrar, or wrapper authority transition, reactivation emits a zero `ResolverChanged` before handoff.
A current-registry resolver selection discards the retained old-registry resource set, so a later ownership event cannot clear the current-registry pointer. A current-registry zero selection retains one per-name marker—not a per-resource fan-out set—so a known registrar reactivated after the clear cannot expose its earlier pointer.
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L60-L68 @ ens_v1@91c966f) (upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L75-L82 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistryWithFallback.sol:L18-L24 @ ens_v1@91c966f) (upstream: .refs/ens_v1/contracts/registry/ENSRegistryWithFallback.sol:L48-L54 @ ens_v1@91c966f)

A current-registry `NewResolver` cannot precede that node's current-record creation:
`setResolver` authorizes against the owner stored in the current registry, while an
absent record has the zero owner and no caller able to authorize the write. A parent
owner can create a current record with a getter-visible zero owner and a resolver in
one `setSubnodeRecord`; its `NewOwner` precedes its `NewResolver`. The fallback getter
serves the old registry only until that current record exists, including when the
current registry stores itself for a requested zero owner.
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L16-L20 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L49-L57 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L75-L82 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L86-L95 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L123-L131 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L153-L156 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L174-L182 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistryWithFallback.sol:L18-L34 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistryWithFallback.sol:L48-L55 @ ens_v1@91c966f)

### Resolver creation replay

`ResolverCreated` is stored as `ContractDiscovered` and an Interpret-owned
`resolver` self-edge anchored to the raw creation log. This is the only permitted
resolver self-edge. ENSv2 registry-pointer edges remain binding history and are
excluded from emitter admission. Canonical raw creation logs drive Ingest's
same-window capture and its subsequent windows; orphaned creation logs cannot
expand a watch filter. Installing
[creation capture](glossary.md#resolver-creation-capture) requires the normal
manifest-driven Ingest redo and full Interpret replay, preserving raw facts.

The rule is one validated CHECK on `discovery_edges` named
`discovery_edges_self_edge_check`. The baseline creates it on a fresh install.
Schema-migration `20260917140000_resolver_creation_self_edge.sql` replaces the
older rule on an existing database; it is already applied on a live database,
so its content is fixed. Schema-migration
`20260917141000_discovery_self_edge_check_name.sql` then settles the name: it
renames a rule that has the right text under a generated name, and replaces the
rule only when its text differs. Both files find the existing rule by searching
the text `pg_get_constraintdef` prints; `20260917141000` turns
`quote_all_identifiers` off while it reads that text and restores the caller's
value, while the fixed `20260917140000` needs the migration session to run with
the setting at its default, `off`, as the
[production runbook](runbooks/production-docker.md#planned-migration-and-fingerprint-boundary)
states.

### Interpret process memory

`normalized_events` is the working store for each [interpreter state
key](glossary.md#interpreter-state-key)'s `after_state`. The retained
[interpreter session](glossary.md#interpreter-session) may keep only a bounded
cache of those values. Cache capacity is an operator setting measured in entries;
changing it must not change normalized events, identity rows, discovery edges,
or the latest persisted state per key. A smaller capacity may cause more
database reads, but it has no interpretation meaning and is not part of the
[interpreter content hash](glossary.md#interpreter-content-hash).

The [lookahead loader](glossary.md#lookahead-loader) holds at most 1,024 decoded
prior events at a time. Its rounds read events in chunks of that size and keep
only the references they follow. Its restore applies the final set's events in
chunks of that size, in restore order, and drops each chunk once applied. The
adapter state the restore builds is not bounded this way: it keeps every loaded
name, resource and [ENSv2 state key](glossary.md#ensv2-state-key) until the batch
ends. A batch whose time span makes many registrations fall due still needs
memory in proportion to them.

ENSv1 [registry fallback handoff](glossary.md#registry-fallback-handoff)
tracking is populated only by pointers selected through the old registry. Its
per-name fan-out contains at most one entry for each distinct registry, registrar, or wrapper resource given an old-registry pointer since the preceding handoff. Repeated authority epochs and wrap/unwrap cycles can therefore grow this set without a fixed per-name ceiling until handoff.
Replacing an old-registry pointer on an exact resource overwrites that resource's
fan-out entry with the new address, while clearing it removes the resource. A
current-registry selection discards the old-source set, and the current-registry
handoff drains any remaining name entry. The single selected-link slot may retain a
current-registry zero marker until a later selection replaces it; this does not add
entries to the per-resource fan-out map.

Every cached value is the `after_state` of the latest readable normalized event
for the exact interpreter state key before the current batch. A cache miss uses
the existing interpreter-state history index: chain, presence of an opaque key,
SHA-256 of that key, and descending event position select the bounded index
range, then an exact comparison of the original key preserves correctness in
the event of a digest collision. The lookup applies the same canonical-lineage
and pre-batch boundary rules as a full restore. It does not scan an event range.
Every block-anchored normalized event produced by the schema-v2 adapter carries
an opaque state key; normalized bookkeeping rows without one are not adapter
state and are not eligible for cache reload. A key with no earlier readable row
has the empty object as its prior state, as it does during a fully resident
walk. Its [state facet](glossary.md#state-facet) groups event kinds that share
one value stream.

Values derived while a physical batch is being interpreted are a separate,
batch-bounded working set. They are not reloadable before the batch commits.
After each block's same-transaction reconciliation, ENSv1 protocol state
advances through only that block's surviving normalized events before the next
block's time-derived ENSv1 lifecycle checks run. Before-state chaining still
starts from the cached or reloaded pre-batch value and advances through the
exact surviving normalized-event sequence. Only those survivors update the
retained cache after the database transaction persists the batch. This keeps
dropped or retargeted provisional events out of later ENSv1 block-boundary
decisions, retained memory, and future restore input.

Ordinarily, a cold restore streams the latest readable event per [interpreter
state key](glossary.md#interpreter-state-key) in chain order. A zero-address
ENSv2 `SubregistryUpdated` carrying the
[`subregistry_invalidated_token_ids` marker](architecture.md#normalized-event-taxonomy)
is retained separately from the ordinary latest event for the same key. This
preserves one logical before/after stream and the clear needed to invalidate
older token-version pointers. Restore rebuilds the adapter's protocol state
while admitting at most
the configured number of `after_state` values to the cache; it does not first
materialize every retained JSON value in one process allocation. The restore query
ranks and orders event identifiers before retrieving their payloads in the same
read snapshot. Plan validation must keep full payloads out of history-wide sorts
and materialization. This reduces the data carried by those operations; it does
not bound temporary storage, individual row size, or the protocol state retained
by the adapter. If the chain
[lineage orphaning epoch](glossary.md#lineage-orphaning-epoch) changes, the
process discards the whole interpreter session and rebuilds it from readable
rows. It retains only the block anchors added since the last validation while
the epoch is unchanged, rather than one dependency entry per historical state
key. A redo's first batch always rebuilds the session, because adapter state
only moves forward; a completed Interpret redo ends at the block the normal
phase resumes from, so its session carries into the next normal batch, under
the same epoch check. Interpret also supplies the timestamp of the resume
position's readable predecessor block from `chain_lineage`; there is no predecessor at block zero
or before the first retained lineage block. After replaying retained events,
the adapter advances time-derived protocol state to that timestamp. Exact
cold-restore reconstruction therefore depends on the predecessor remaining
readable in the same input snapshot.

On a chain whose manifests all belong to ENSv1, ENSv2 or Basenames Base source
families (or to the families that interpret no logs), Interpret instead
restores state for each batch with the [lookahead loader](glossary.md#lookahead-loader).
Interpret's adapter handles the Basenames Base families with its ENSv1 protocol
code, so the loader applies the same name model and dependency rules to them. Before
interpreting, the adapter decodes the batch's logs without interpreting them
and lists every name (by namehash) and resource the logs can touch.
For a name a log carries, that is the name and each of its parents, hashed in
one pass from the root, so listing costs time linear in the log's bytes. A
dot-separated name of more than 128 labels is observed as no name
([architecture](architecture.md#normalization-and-preimage-observation)), so it
lists none of its nodes. An ENSv2 resolver's DNS-encoded name of more than 128
labels lists only its own node, the one interpreting it can read. The name a
declared NameWrapper's `NameWrapped` carries has no such limit.
Interpret adds the names whose registrar expiry plus the 90-day grace period
falls inside the batch's time span (the Basenames Base registrar has the same
grace period (upstream: .refs/basenames/src/util/Constants.sol:L15 @ basenames@1809bbc)
(upstream: .refs/basenames/src/L2/BaseRegistrar.sol:L296 @ basenames@1809bbc)), because time-derived releases touch names no
log mentions. A registration is released at the first block whose timestamp is
strictly greater than its expiry plus the grace period (upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L17 @ ens_v1@91c966f) (upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L100-L103 @ ens_v1@91c966f), so the span runs from
the timestamp of the block before the batch, inclusive, to the timestamp of the
batch's last block, exclusive. One case lies below that span: a registrar event
in the block just before the batch that recorded an expiry already lapsed at its
own block. The adapter releases such a name at the next block boundary, which is
the batch's first block, so Interpret adds those names too; every earlier block
boundary has already settled. Interpret then reads, in the batch's input
snapshot, the latest readable event per interpreter state key among the events
of those names and resources, adds the names and resources those events
reference, and repeats until a round adds nothing. Each round reads only the
names, resources and ENSv2 state keys the previous round added, and a retried
attempt (below) only the names and keys it adds and what those link to, so
the rounds read each name, resource and key once per batch. They read events
only to follow their references. The restore then reads the latest events of the
final set again in one query, which returns exactly the rounds' events: in one
snapshot the latest event of a key does not depend on which names, resources or
keys asked for it. To find the state keys of the
requested names and resources it reads every stored event of theirs marked
canonical, safe or finalized, whether or not the event's block is still on the
canonical lineage, and the restore then takes, for each key, the latest event on
that lineage. This returns the same events as checking every scanned event,
because every event of one interpreter state key is filed under the same name or
resource: the key embeds the event's logical name and resource, and its state
scope the node the event is filed under
(`crates/adapters/src/schema_v2/state_key.rs`). An event on an orphaned block can
therefore only name a key whose latest readable event, if there is one, is also
among the events read. Separately, every Interpret write rechecks that no block
was orphaned between the batch's input snapshot and the write
(`crates/interpret/src/write.rs`). The read by
[ENSv2 state key](glossary.md#ensv2-state-key) below still checks the lineage of
every event it scans. A registry may emit `LabelRegistered` for one token id under
a second label: the adapter keys the token's registration state by registry and
token and checks the supplied label only against its own hash, never against the
token (`crates/adapters/src/schema_v2/protocol/v2_registry.rs`,
`crates/adapters/src/schema_v2/state_v2.rs`), and the event's state scope carries
the token, not the label hash (`crates/adapters/src/schema_v2/protocol.rs`),
while its ENSv2 state keys include one derived from the label hash
(`crates/interpret/src/load/lookahead/v2_keys.sql`). So one interpreter state key
can be reached through several ENSv2 state keys. There is no round limit: each
continuing round adds a name, resource or ENSv2 state key from a finite set (the
names, resources and keys the batch's logs and the chain's stored history
reference or derive, and the registry-only resource of each of those names), so the
repetition ends. On a chain with an ENSv2 manifest the rounds also read the
readable ENSv2 events filed under each name and
[ENSv2 state key](glossary.md#ensv2-state-key) in the set, starting from the
keys the batch's logs name and the keys of registry tokens whose expiry falls
inside the batch's time span; the keys, names and resources those events
reference join the set. Interpret restores a fresh adapter state from exactly those events under the
same canonical-lineage and pre-batch boundary rules as a cold restore, and
interprets the batch against it in the same input snapshot. ENSv2
interpretation derives names from registry state, such as the ENSv1 predecessor
an [ENSv1→ENSv2 migration](glossary.md#ensv1ensv2-migration) retires, so the collector cannot list them all in advance: when
restore or interpretation reads a name or ENSv2 state key that was not loaded,
Interpret discards that attempt, adds it, repeats the rounds above and
interprets again. Every attempt that continues adds a name or key not loaded
before, and those a batch can read are derived from its logs and the snapshot's
finite stored history, so the attempts end. A read under another spelling than
the loaded one fails the batch only when that spelling is loaded too, so the
adapter's state keys must match the keys its events are filed under. Only an attempt that read nothing unloaded is
published. The
session is discarded after the batch.

A batch marks an ENSv2 registry for a name refresh when its parent claim
changes, when a subregistry pointer to it is set or cleared, or when the token
pointing at it is released, replaced, regenerated, or has its expiry changed or
crossed. Interpret then walks the registry's
[name suffix](glossary.md#ensv2-name-suffix-walk): its parent claim, the
subregistry pointer and expiry of each token that points at it, and so on up to a
manifest-declared registry, whose suffix is fixed. It compares the result with the same walk over the
registry-level state as it stood at the previous refresh, which the session keeps
alongside its other state. That copy shares its unchanged parts with the current
state, so it costs memory only for what events have changed since; Interpret drops
it once the walks are compared, before refreshing names, so the refresh itself copies
nothing for it, and keeps a new one afterwards. When the two walks agree, no token changes name
because of the registry's suffix, so only the tokens the batch touches for their
own reasons (a registration, renewal, expiry, release or replacement) are
refreshed, and the lookahead loader reads only those and the rows the walk
reads. An ENSv1 event that makes its resource current for a name an ENSv2 token
also holds reads and refreshes that name's ENSv2 tokens as well. Of the ENSv2
tokens holding the name with a registration and a resource, the one whose
registry address and token id sort last stays current, immediately, as a full
refresh does; the ENSv1 resource is current only when no such token exists, and
becomes current again when the last one leaves the name. That holds for the session
a batch commits, which is rebuilt by replaying the batch's events; while the batch is
being interpreted, a token that a discovered registry registers again under another
label can leave its old name pointing at its resource until that replay. This is the adapter's
internal choice of which resource an ENSv2 resolver record attaches to, not the
authority the API serves. For a name moved from ENSv1 to ENSv2, the leftover
ENSv1 registration's resource can be attached again after the ENSv2 registration
ends, as a restore of the same history also does; whether it should stay detached
is open as TYR-206. When the two walks differ, both
loaders refresh every retained token in the registry at the triggering event:
each one whose registration is live takes the new name, or loses its name when
the suffix is gone, and a token that had already expired stays unnamed. The same
holds for every registry below it, whose suffixes move
too. The lookahead loader then reads the whole
history of each of those registries for that batch: the latest event per
interpreter state key filed under each registry's `<registry>:*` key. The batch
holds all of those events in memory at once, beside the rest of its input, so its
size is set by the moved registry and every registry below it. Once the input is
read, the runner logs one warning per registry with its token count, event
count and the bytes of the events' serialized state; it marks a completed read,
not a written batch, so a batch that fails later and is retried logs it again.
The first batch with ENSv2 events on a chain has no earlier refresh to compare
with, so it counts every dirty registry as moved and reads it whole, even a
manifest-declared one; its registries are new, so those reads return few or no
events. Apart from that batch, a manifest-declared registry, such as Sepolia's
`.eth` registry, is never read whole, because its walk ends at itself; only a
registry discovered through a subregistry pointer can move. No mainnet manifest
declares an ENSv2 registry yet; once one declares mainnet's `.eth` registry,
the same holds for it. Memory sizes here are estimates, not bounds: on a Sepolia
staging copy, one discovered registry's 37,832 retained events averaged about
1.4 KB of serialized state, and resident memory is higher than that. Assuming
about three retained events per token (registration, resource link, resolver),
a move of a registry tree holding 100,000 tokens needs at least 0.4 GB in that
batch, and one the size of a million-name `.eth` at least 4 GB.

Two partial expression indexes on
`normalized_events` serve these reads for the ENSv1 families:
`normalized_events_v1_direct_node_probe_idx` (events of one name) and
`normalized_events_v1_due_probe_idx` (registrar expiry ranges); two more with the
same expressions, `normalized_events_basenames_direct_node_probe_idx` and
`normalized_events_basenames_due_probe_idx`, serve them for the Basenames Base
families. For ENSv2, `normalized_events_v2_direct_node_probe_idx` has the
same name expression, `normalized_events_v2_key_probe_idx` is an inverted
(GIN) index over the [ENSv2 state keys](glossary.md#ensv2-state-key) each event
is filed under, which the loader probes once per requested key. Its array includes the registry-level key of the registry an event's
`subregistry` value names, so a registry's read reaches the tokens that point at it.
`normalized_events_v2_due_probe_idx` finds registry tokens whose
expiry falls in a batch, and `normalized_events_v2_lookahead_probe_idx`, keyed
by chain and block, finds the latest ENSv2 registry event before it. An ENSv2
read of an unloaded state key is retried like an unloaded name. The loader is an access path, not a semantic: it must produce the same
normalized events, identity rows and discovery edges as the full-state loader,
and it is bound by the same interpreter content hash. The loader choice
therefore looks past the manifests the batch interprets: the full-state loader
restores every retained row regardless of family and lookahead reads only the
ENSv1, ENSv2 and Basenames Base families, so `normalized_events` history of a family lookahead does not cover,
written while that family's manifest was `active` and still retained after the
manifest moved to `draft` or `shadow`, would be restored by one loader and not
the other. Before choosing lookahead, Interpret lists the chain's manifests in
those two states and, for each uncovered family among them, asks whether a
readable event of that family is retained before the batch; one such event
chooses the full-state loader. The probe is bounded by the chain's manifests
because every event is written under one of them and manifest rows are only
ever moved between rollout states, never deleted. No index leads with
`source_family`, so each probed family costs one scan of the chain's retained
events, stopping at the first match; a chain with no uncovered manifest in those
states runs no probe.
It never publishes an attempt that read a name that was not loaded.

For ENSv2, a retained registry/root `PreimageObserved` event for a canonical
[name surface](glossary.md#surface-name-surface)
permanently establishes that the surface is known in restored protocol state.
A registration release or expiry can remove the current
binding and resource without removing that observation. Normalization-rejected
name observations are not admitted to this state. Later `RecordChanged` and
`RecordVersionChanged` resolver events
therefore retain the logical-name attribution but carry no `resource_id` when
no current resource exists, identically in a continuous walk and after a cold
restore. Project's record inventory attached to a resource
follows the resource's latest retained linked `ResolverChanged` event whose
name has a readable canonical surface staged at the target. If a later linked
event's name lacks such a surface, an earlier linked event with one is the
fallback. A selected zero-address resolver suppresses inventory rather than
reviving an older nonzero event; surface visibility does not participate in
this pointer choice. Record events that already carry a logical name are joined
without restricting either the pointer or record event's source family. An
`ens_v1_resolver_l1` event with no logical-name attribution may instead join
when the selected pointer's source family is `ens_v1_registry_l1`,
`ens_v1_registrar_l1`, or `ens_v1_wrapper_l1`. A selected
`ens_v2_registry_l1` or `ens_v2_root_l1` pointer may also join when its target
resolver has a final supported `ens_v1_resolver_l1` classification from an
applicable exact declaration, and that classifying manifest's namespace
matches the pointer's namespace. Incremental staging applies the same guarded
exception by requiring the pointer namespace and exact declared resolver
address to match.

For an exact direct `public_resolver_v2` declaration in `ens_v2_resolver_l1`,
node-keyed `RecordChanged` and `RecordVersionChanged` observations retain their
resolver instance, node, selector, value, and version provenance without an
ENSv1 `resource_id`, even if an old ENSv1 resource is materialized. Project uses
the existing guarded node-inventory join against a selected `ens_v2_registry_l1`
or `ens_v2_root_l1` pointer only when the namespace and exact declared resolver
address match. Record-only and version-only incremental changes select that
same resource; a stale pointer or different emitter cannot contribute records.
Canonical retraction and cold replay rebuild from the same retained source facts.
The active version is tracked per resolver and node, and inventory includes
only that version's observations. Explicit empty writes are retained; a version
change invalidates older values without deleting their historical observations.
The inherited reset increments `recordVersions[node]` and emits `VersionChanged`.
(upstream: .refs/ens_v1_publicresolver_5141a2a/contracts/resolvers/ResolverBase.sol:L8-L22 @ ens_v1_publicresolver_5141a2a@5141a2a)
This reuses existing normalized-event and inventory storage; no schema or
record-ID mapping is added. It does not supply PermissionedResolver
permission resources, or resolver binding enumeration.

A `basenames_base_resolver` event without logical-name
attribution may join only through a `basenames_base_registry` pointer on the
same chain, node, and resolver emitter. Basenames keeps the current resolver by
node, authorizes its registrar controller and reverse registrar independently
of the node owner, and stores text by record version, node, and key.
(upstream: .refs/basenames/src/L2/Registry.sol:L173-L180 @ basenames@1809bbc)
(upstream: .refs/basenames/src/L2/L2Resolver.sol:L193-L199 @ basenames@1809bbc)
(upstream: .refs/basenames/lib/ens-contracts/contracts/resolvers/ResolverBase.sol:L7-L24 @ basenames@1809bbc)
(upstream: .refs/basenames/lib/ens-contracts/contracts/resolvers/profiles/TextResolver.sol:L7-L36 @ basenames@1809bbc)
When an ended
resource still has a pointer to the emitting resolver, the newly attributed event can therefore
change that resource's rebuildable inventory row even though the event remains
resource-less. This does not restore a current binding. Registry-only ENSv1 and
Basenames names are different when a current nonzero resolver pointer remains
event-linked: the composed name's `resource_id` stays null while the
[`serving_resource_id`](glossary.md#serving-resource) joins resolver and
inventory reads without creating control. An ENSv2 TLD whose root-registry
token has a current [root-registry resolver
pointer](glossary.md#root-registry-resolver-pointer) but no observed
registration takes the same shape while its row stays
`current_authority_not_projected`. An explicitly released ENSv2 name
instead keeps a row for a [released v2
authority](glossary.md#released-v2-authority) whose `resource_id` still
references the released resource, but its `serving_resource_id` is null; the
tombstone's summary nulls resolver state, so inventory attributed to that
resource stays out of current serving. A [released v1
authority](glossary.md#released-v1-authority) keeps the same shape on its
lapsed lease binding. Family readers select the binding for composed names and address relations in
one publication snapshot. An overlapping Interpret or Project redo makes the
publication unavailable until the changed identity is reflected in the families.
Canonicality checks reject orphaned identity and family publications. Project omits current ownership
and address-record memberships when its selected name has
`control.status` set to `unregistered`; the retained name identity remains readable. Ownership uses the
same registrant and supporting event selected by name composition, rather than
ranking other tokens' registrations again. Released tombstones therefore
remain readable on their closed bindings without a separate binding-liveness
exception in the read filter. A state-derived ENSv2 expiry release
removes the composed name when ENSv2 is the selected authority, or when no
authority is selected and the row reports `current_authority_not_projected`;
for a resource-backed binding, the release's `resource_id` must also match the
binding's resource.
If a different ENSv2 reservation survives that expiry, the row's lifecycle
summary follows the reservation, but `surface_binding_id`, `resource_id`,
`serving_resource_id`, `token_lineage_id`, and `binding_kind` are all null: a
reservation does not write a surface binding, and the expired registration's
identity and record inventory are not current name data. This is an intentional serving narrowing
(a root-registry TLD reservation is the exception, served through its
[root-registry resolver pointer](glossary.md#root-registry-resolver-pointer)):
ENSv2 stores a nonzero resolver supplied for an ownerless reservation and
returns it until expiry. (upstream:
.refs/ens_v2/contracts/src/registry/PermissionedRegistry.sol:L255-L258 @
ens_v2@a971bd64) (upstream:
.refs/ens_v2/contracts/src/registry/PermissionedRegistry.sol:L461-L478 @
ens_v2@a971bd64)
A surviving row whose ENSv1 and ENSv2 evidence cannot select one authority
instead remains explicitly unsupported. For a removed row, retained inventory
is reachable only through history. ENSv2 stores resolver records by node and
version.
`setName` passes
part zero, selecting the node-specific, any-part permission resource; the cited
authorization path reads EnhancedAccessControl role mappings and contains no
current registry-registration lookup. (upstream: .refs/ens_v2_sepolia_20260629/contracts/src/resolver/PermissionedResolver.sol:L127-L133 @ ens_v2_sepolia_20260629@ccaeb58) (upstream: .refs/ens_v2_sepolia_20260629/contracts/src/resolver/PermissionedResolver.sol:L77-L85 @ ens_v2_sepolia_20260629@ccaeb58) (upstream: .refs/ens_v2_sepolia_20260629/contracts/src/resolver/PermissionedResolver.sol:L178-L186 @ ens_v2_sepolia_20260629@ccaeb58) (upstream: .refs/ens_v2_sepolia_20260629/contracts/src/resolver/PermissionedResolver.sol:L467-L472 @ ens_v2_sepolia_20260629@ccaeb58) (upstream: .refs/ens_v2_sepolia_20260629/contracts/src/resolver/PermissionedResolver.sol:L247-L254 @ ens_v2_sepolia_20260629@ccaeb58) (upstream: .refs/ens_v2_sepolia_20260629/contracts/src/resolver/libraries/PermissionedResolverLib.sol:L66-L78 @ ens_v2_sepolia_20260629@ccaeb58) (upstream: .refs/ens_v2/contracts/src/access-control/EnhancedAccessControl.sol:L185-L192 @ ens_v2@a971bd64) (upstream: .refs/ens_v2/contracts/src/access-control/EnhancedAccessControl.sol:L374-L382 @ ens_v2@a971bd64) (upstream: .refs/ens_v2/contracts/src/access-control/EnhancedAccessControl.sol:L443-L455 @ ens_v2@a971bd64)

Redo preparation restages only identities anchored inside the range, so an
identity derived before it keeps its anchor even when an in-range event
references it. An identity the replay re-observes is restored by the ordinary
upsert at its first derivation block; only one still orphaned afterwards is
re-anchored, and a name surface re-anchors from the earliest surviving
observation that establishes it, a `PreimageObserved` row or a
[label-hash-path observation](#name-identity-and-raw-evidence), staying
orphaned when none survives. A shadow surface's `deactivated_at` follows its
earliest surviving `PreimageObserved` row.
Fresh writes, normalization recompute, re-anchoring and witness repair use the
plain block timestamp of the earliest surviving relevant byte witness for
`deactivated_at`; transaction/log position and event identity order the witnesses
separately. No log-index microseconds are added to this public timestamp.

A surface's [preimage witness](glossary.md#preimage-witness) is repaired
separately from its anchor, so raw bytes learned after the node was established
are handled even when the node's first observation lies before the redo range.
Redo preparation releases every witness whose event is in the range. An ordinary
raw-backed row clears its pointer. A byte-oriented shadow retains the pointer
through the unpublished redo interval to preserve its nonempty-witness shape;
a missing or noncanonical referenced event makes that witness replaceable.
At completion each surface with a released witness, or with a preimage observation
in the range, takes its earliest surviving canonical `PreimageObserved` event as
witness. A canonical surface left with none loses its raw bundle and its
normalization verdict, and stays as the identity alone, when a surviving
label-hash-path observation still establishes it; without such an observation
the row is left as it was. Witness identity is repaired even when a replacement
has the same block timestamp. This change rotates the content hash and requires
full Interpret plus Project re-derivation before publication.

Two content hashes cover the interpretation and projection inputs. The
[interpreter content hash](glossary.md#interpreter-content-hash) covers what
Interpret persists. The [projection content
hash](glossary.md#projection-content-hash) covers that hash plus what only
Project reads: it hashes the project inputs together with the interpreter
content hash as one more input, so every interpreter change rotates both. Each
hashed root and file carries one class and a reason
(`crates/content-hash/src/classes.rs`). An *interpret* or *both* input feeds
the interpreter content hash, and a *project* input feeds only the projection
content hash. A file joins the interpreter set when any path Interpret's
persistence or manifest sync executes can be changed by it. Otherwise it joins
the projection set when Project's persisted output depends on it. A doubtful
file is labelled interpret: a wrong project label would leave interpreted rows
stale with no redo, while a wrong interpret label costs one unneeded Interpret
redo. A file that production code compiles in with `include_str!` or
`include_bytes!` takes the class of the files that read it, and interpret when
both kinds do.

The interpreter set holds the adapter and manifest-authority sources, the
manifest ABI event declarations, Interpret's persistence stage (below), and the
named semantic dependencies those sources call to decide a persisted row: ENS
normalization, the closed wire vocabularies the manifest repository uses, the
resolver-read features the manifest model re-exports, and the storage code
Interpret prepares and refreshes identity search documents and label preimages
through, including the rendered-name SQL those documents embed
(`crates/storage/src/families/name/rendered.rs`). The lockfile fingerprints
(version and checksum) of the semantic dependencies are in it on the same rule:
alloy-sol-types, alloy-sol-macro and its expander and input crates,
alloy-sol-type-parser, alloy-dyn-abi, and alloy-primitives can change how a raw
log word decodes into a persisted event body; serde, serde-core, serde-derive,
and serde-json can change how a manifest parses and the final projected-topology
serialization. The rest of the lockfile stays outside, so an unrelated
dependency bump does not force a re-derivation.

The projection set holds the project sources and the semantic dependencies only
Project calls: the typed projected-resolution topology serializer, the chain
identity a stored resolver summary carries, the resolver-call encode/decode,
record-selector vocabulary, batched record and reverse-name read helpers, and
the JSON-RPC envelope interpretation deciding which provider response those
helpers accept as an answer during hydration.
Every `.sql` file under `crates/project/src` is a hash input, because the hash
reads those files whole without asking which code loads them. SQL that only
tests load, such as fixtures and reference-oracle queries, therefore lives in
`crates/project/testdata/sql/`, outside the hashed tree, and a content-hash
test fails when SQL under `crates/project/src` is loaded only by test code.
The part of the storage families code (`crates/storage/src/families`) that
Project's family step calls is in the projection set as well: the step stores
the [name summaries](glossary.md#name-summary) that code composes and orders
its rows by the family positions defined there, so a change to it rotates the
projection content hash and forces a Project rebuild like a project change
does. That part is an explicit file list
(`COMPOSITION_FILES` in `crates/content-hash/src/storage_families.rs`): the
summary composition, the composed name-row loader it calls, the lifecycle
evaluation and control rows that loader reads, and the position ordinals. The
physical-pointer predicate shared by name composition and Project's dependency
walk is also in that composition list. The rendered-name SQL is the one
composition file in the interpreter set, because Interpret writes search
documents through it. The
read-only queries beside it (search and bound-name listings, record, reverse,
permission, children and topology readers) are listed as readers and stay
outside, so an API-only change there needs no redo. Every production `.rs` file
under that directory must be in exactly one of the two lists: a listed
composition file that is missing, or an unlisted `.rs` file, fails the build, so
a file cannot move into or out of the hashed set unreviewed. A file the
composition embeds, such as SQL, must be listed as composition by hand. Also in
the projection set are `crates/storage/src/address_names/query.rs` and its
`query/timestamps.rs` helper, whose expiry and registration timestamp reads the
summaries store, plus `crates/storage/src/unix_seconds.rs` and `expiry.rs`, which
decode exact expiry and classify the contract-specific absent-expiry values.
The rest of the
storage crate serves reads and stays outside.
Interpret's persistence stage is in the interpreter set on the
same rule: which interpreted row wins a conflict, how a redo range reopens and
reanchors bindings, and which surfaces a normalizer-version recompute
activates all decide which identity, discovery, and label-preimage rows the
projections then read, so they are interpretation rather than plumbing.

Three tests hold the classes. The crate graph guard proves the root labels: no
interpret-side crate depends on `bigname-project`, and `bigname-project`
depends on none of the adapter, manifest and interpret crates. The interpret
closure guard parses every interpret- and both-class file and fails when a path
it names resolves to a project-class file or to a file neither hash covers,
following `use` re-exports. Its few exemptions each name the item and a reason,
such as error plumbing that aborts a write and never shapes a row. A third test
checks that every input has exactly one class and a reason. Each build writes
both hashes and the list of every input with its class and content hash
(`content_hash_inputs.tsv` beside the generated constants), which
`scripts/check-upstream-rotation` compares between two trees.
Interpret's batch sizing stays outside, because completed walks that fold the same events into
differently sized physical batches produce the same rows. Request-scoped
serving is outside because it writes no interpreted, discovery, or projection
row — the guarded divergence ledger is diagnostic output, not interpretation
input. The rest of RPC transport — client construction, timeouts, and endpoint
configuration — is outside because it can only abort a request, never reshape
an answer. So a serving-only change does not force a re-derivation.

Test-only code is outside the hash. The hash finds it by walking the module tree
of each crate that holds hashed sources, from the roots of its library and
binary targets, resolving module files as rustc does. A file leaves the hash
only when the walk proves that every route to it passes a declaration gated by
exactly `#[cfg(test)]`. Routes are module declarations at any depth, including
`#[path]`, inline and block-scoped modules, and literal `include!` paths. A
`#[cfg_attr(test, path = "…")]` path is a test-only route, and a `cfg_attr`
path under any other condition is a production route. A path in a nested
`cfg_attr` is test-only when any predicate on its chain is `test`. A file that
production code reads with `include_str!` or `include_bytes!` is never
test-only. When it is read from a hashed file, it is hashed too, whatever its
extension or directory and whatever else reaches it. That holds for a call in
code, including one nested in another macro's arguments. The walk does not scan
attribute token streams, so a call such as `#![doc = include_str!("shared.rs")]`
keeps nothing in the hash. Each crate that holds a file hashed by name is walked
too, so a compiled one is read in rustc's own context, under the same rules. A
production module that one of these files declares, and each module below it,
must be a hashed source. A file hashed by name that no route reaches is not
compiled, so nothing it declares is checked. The walk's refusals below cover all
of these crates, serving code included, so an ordinary file there fails the
build on the same shapes. Every other file under the hashed
source roots is hashed, including a file the walk never reaches, such as an
undeclared file in a test module's directory. A wider condition, such as
`#[cfg(any(test, feature = "test-activation"))]`, stays hashed too. The build
fails instead of guessing when it meets:

- A file reached from both test-only and production code.
- A module or `include!` whose file is missing, unless a non-test cfg or a
  `cfg_attr` path makes it optional.
- A walked file that is not UTF-8 text or does not parse.
- A `cfg_attr` path on an inline module.
- An `include!`, `include_str!` or `include_bytes!` whose path is not one
  string literal, with an optional trailing comma.
- An `include!` whose text declares a module, each time the file is included.
- A macro definition or invocation whose tokens hold `mod` anywhere, or name
  `include`, `include_str` or `include_bytes` other than as a direct call the
  walk follows. A `macro_rules!` body may not call them either.
- A `use` that imports `include!`, `include_str!` or `include_bytes!`, renamed
  or not.
- A production `#[path]` module in a hashed file, a production module declared
  inside an inline module that has a `#[path]`, or a production module declared
  in a file hashed by name or below one, whose file is not a hashed source.
- A walked crate whose `Cargo.toml` does not set `package.build = false`,
  because a build script's cfgs and generated code are not hashed. With it,
  Cargo never runs a `build.rs`, even one added later. A walked `src/` with no
  `Cargo.toml` beside it fails too, since a manifest elsewhere could compile it.
- A production file outside the walked source roots that is not a hashed
  source, such as a `[lib]` or `[[bin]]` path or a `#[path]` module outside
  `src/`.
- A target root or module file that is not Rust, such as a `[lib]` path to a
  `.txt` file.
- An `include!` in a hashed file whose target is not a hashed source, such as a
  file that is not Rust or sits outside the hashed roots.
- An `include_str!` or `include_bytes!` in a hashed file that reads a file
  outside the workspace.

One shape is outside what the walk can see. A macro defined outside the walked
crate can expand to `mod x;` with no `mod` token at the call site, and only
macro expansion would reveal it. The walk does not see a module declared that
way, so a test-only route to its file would still take the file out of the hash.
Nor does the walk see an include macro that an unwalked crate re-exports under
another name.

Several semantic surfaces are outside the hash today and are guarded by review
rather than by a rotation:

- interpret's input loader — which earlier interpreted state an adapter sees,
  which manifest versions, discovery rules, admitted address ranges, and
  canonical blocks it reads, and the order raw logs arrive in;
- the interpret engine's redo and completion gates, which decide whether a run
  clears a redo range or reanchors stable identities, and its prior-session
  reuse rule, which decides whether a batch folds onto retained adapter state
  or reloads it;
- the phase runner, which owns the redo marker, decides the replay range each
  run receives, and publishes the
  [lineage orphaning epoch](glossary.md#lineage-orphaning-epoch) interpret's
  prior cache revalidates against. It is outside the hash on purpose — no
  semantic interpretation may live there — but that is a rule it must be held
  to, not a property the hash enforces;
- checked-in SQL, meaning migration trigger bodies and the schema-v2 baseline
  constraints;
- chain intake's event-signature allowlist, which decides which resolver and
  registry-announcement logs become raw facts at all on the all-emitter path —
  the logs matched by topic with no address filter, and so the only way an
  unwatched emitter's logs are retained. A change there is a re-ingest decision
  as well as a re-derivation one.

Treat a change to any of them as a re-derivation decision and follow the
[planned migration and fingerprint boundary](runbooks/production-docker.md#planned-migration-and-fingerprint-boundary).

An interpreter content hash rotation requires a planned full-history
interpretation and projection walk; the system refuses to mix generations from
different hashes. Interpret accepts the full finite-ingest range and extends
its execution through its recorded live-followed head. Its downstream Project
redo covers what Project's hash adoption requires: from the first ingested
block to the Ingest handoff or Project's own recorded head, whichever is
higher. That matches the Interpret range unless a crash between the two
phases' live-cycle advances left Project one block behind, and it still
reaches the handoff when Project stood below it; while upstream discovery
repair holds required Ingest work, the stamp is clipped to Project's head until
the Interpret replay after that repair widens it. Project adopts the new hash
only when the redo covers that range. An
interrupted redo retains that same effective range; recovery cannot narrow back
to the finite ingest handoff. If an interrupted attested Interpret redo spans
the hash rotation, its token remains valid only for that exact range. The new
binary clears the redo cursor written under the prior interpreter content hash
and walks the range from its beginning while retaining the durable audit
association. A Project redo the prior hash started and left unfinished is superseded when
the new hash's Interpret redo starts, in the same transaction, and stamped again
when that redo completes.
A projection content hash rotation on its own, where Interpret records this
binary's interpreter content hash and Project another projection content hash,
needs one full-range Project redo and no Interpret redo or watch-set
attestation. The runner never starts that redo itself. A normal Project start
that has blocks to process is refused with
`redo the full range A..=B of phase project alone` and the
`phase-runner redo --phase project` command to run. A completed Project that
already stands at the canonical head is not restarted, so it is not refused.
The Live start that follows in the same run gives that refusal. A Project redo
short of that range is refused with the full range. A Project redo that began under
another projection content hash restarts from the first block instead of
resuming its cursor. While it is active, an Interpret redo is refused and names
that Project redo, with the interrupted redo's range, to finish first: no
Interpret redo supersedes it while Interpret records this binary's interpreter
content hash. A rerun short of the full range is refused with the full range
printed. Moving a covered
semantic source without updating the covered set fails the build rather than
silently narrowing the fingerprint.

### Walk index set

An operator may drop the `normalized_events` indexes Interpret does not read for the length of a
from-zero walk or a full-history Interpret redo with
[`ops/walk-index-set`](../ops/walk-index-set/README.md). The phase runner rebuilds any that is
missing or invalid before Project's first batch, and `install.sql` rebuilds them by hand. The
indexes Interpret keeps are the [walk index set](glossary.md#walk-index-set). Indexes are access
paths, not hash inputs: dropping or rebuilding one changes no stored row and leaves the primary
key, the `event_identity` unique key and every foreign key in place, so database constraints
stay authoritative. The rule that splits the indexes:

- An index is kept when a statement Interpret runs can read it: its loaders, its writer, the
  redo-range preparation, the flag recompute, or the manifest sync a runner start performs.
- Every other index is a read path for Project, the API or an operator's
  `phase-runner inspect` command. Project starts only after Interpret completes, and the API
  refuses the routes that read them while an Interpret redo is in progress (the public namespace
  snapshot and the composed name reads require each served chain's Interpret not to be in a
  redo). The one exception is the event audit, `GET /v1/diagnostics/events`, which stays
  available during a redo by design. Its record attribution reads six of the dropped indexes
  (the ENSv1 and Basenames record node indexes, the two record-ID indexes,
  `normalized_events_project_node_history_idx` and
  `normalized_events_project_v1_pointer_addressed_node_idx`), so while they are dropped it reads
  without them and, on a large database, may exceed the API's statement timeout
  (`BIGNAME_API_DB_STATEMENT_TIMEOUT_MS`, [production settings](production.md)) until the runner
  or `install.sql` rebuilds them. The `phase-runner inspect` block and raw-event windows, which
  an operator runs by hand, count and list normalized events by block hash through
  `normalized_events_block_idx` and read more of the table while it is dropped.

The 17 kept indexes and the statements that read them:

| Index | Read by |
| --- | --- |
| `normalized_events_pkey` | the lookahead loader's final join (`load/lookahead/events.sql`), the full-state restore's payload read |
| `normalized_events_event_identity_key` | the writer's `ON CONFLICT (event_identity)` and identity transitions |
| `normalized_events_interpreter_state_history_idx` | prior-state value reads and the full-state restore (`load/prior.rs`) |
| `normalized_events_resource_history_idx` | the lookahead loader's resource arm, registrar transition evidence |
| `normalized_events_name_history_idx` | migration transition evidence by name (`write/identity/transition/registrar.rs`) the flag recompute's raw-label fallback (`recompute.rs`) and the redo's preimage-witness repair (`write/reanchor.rs`), which look a name's events up by name alone |
| `normalized_events_chain_block_number_idx`, `normalized_events_chain_block_number_desc_idx` | the redo-range clear and preparation, the full-state restore, the loader-choice family probe and the due-names block-before-batch read; either twin serves each |
| `normalized_events_projection_idx` | the manifest sync's retained admission history (`retained_admission_manifests` in `crates/manifests/src/schema_v2_persistence.rs`), which reads every `SourceManifestUpdated` row by kind |
| `normalized_events_manifest_idx` | the manifest sync's latest `SourceManifestUpdated` per manifest at runner start (`lock_phase_writers` in `crates/manifests/src/schema_v2_sync_state.rs`, `load_manifest_states` in `schema_v2_event_history.rs`), one index probe per manifest |
| `normalized_events_v1_direct_node_probe_idx`, `normalized_events_v1_due_probe_idx`, `normalized_events_basenames_direct_node_probe_idx`, `normalized_events_basenames_due_probe_idx`, `normalized_events_v2_direct_node_probe_idx`, `normalized_events_v2_key_probe_idx`, `normalized_events_v2_due_probe_idx`, `normalized_events_v2_lookahead_probe_idx` | the lookahead loader (`ops/v1-lookahead-indexes/README.md`); every lookahead chain runs every arm, so all eight stay even where some hold no rows. Project also reads `normalized_events_v2_key_probe_idx`, in the `slots` and `chains` steps of `project:families.resolution_paths.prepare` ([table ownership](#table-ownership)) |

The other 38 serve only Project, the API and `phase-runner inspect`, and `ops/walk-index-set/drop.sql` drops exactly
these: `normalized_events_history_account_owner_idx`,
`normalized_events_history_account_subject_idx`, `normalized_events_history_reverse_address_idx`,
`normalized_events_history_registrar_lease_idx`, `normalized_events_registry_token_idx`,
`normalized_events_v1_subregistry_after_child_scope_idx`,
`normalized_events_v2_subregistry_pointer_scope_idx`, `normalized_events_block_idx`,
`normalized_events_emitter_history_idx`, `normalized_events_ens_v1_record_node_resolver_idx`,
`normalized_events_basenames_record_node_resolver_idx`, `normalized_events_record_id_write_idx`,
`normalized_events_record_id_link_idx`, `normalized_events_history_discovery_name_idx`,
`normalized_events_history_discovery_resource_idx`,
`normalized_events_resolver_upgrade_history_idx`, `normalized_events_registry_origin_idx`,
`normalized_events_registry_announcement_idx`, `normalized_events_wrapper_departure_idx`,
`normalized_events_user_registry_departure_idx`, `normalized_events_mainnet_wrapper_departure_idx`,
`normalized_events_mainnet_user_registry_departure_idx`,
`normalized_events_registry_departure_idx`,
`normalized_events_pointer_after_resolver_history_idx`,
`normalized_events_pointer_before_resolver_history_idx`, `normalized_events_project_name_node_idx`,
`normalized_events_project_name_child_idx`, `normalized_events_v1_transfer_node_idx`,
`normalized_events_address_registrant_match_idx`,
`normalized_events_address_token_holder_match_idx`,
`normalized_events_address_registry_owner_match_idx`,
`normalized_events_address_to_idx`, `normalized_events_address_registrant_idx`,
`normalized_events_address_owner_idx`,
`normalized_events_address_root_permission_idx`, `normalized_events_registry_roles_idx`,
`normalized_events_project_node_history_idx`
and `normalized_events_project_v1_pointer_addressed_node_idx`.

Two indexes on `normalized_events` are advisory, outside both sets:
`normalized_events_record_key_history_idx` and
`normalized_events_record_emitter_key_history_idx`, which serve history pages filtered by one
record key ([table ownership](#table-ownership)). `drop.sql` leaves them, so Interpret keeps
them current through a walk. An operator builds them with
[`ops/record-history-indexes/install.sql`](../ops/record-history-indexes/README.md) before the
schema-migration that adopts them. The phase runner never builds them. The API starts and
serves without them, whatever `BIGNAME_API_WALK_INDEX_SET_CHECK` says, with a WARN at startup
naming each one that is not in place. The reads they serve return the same rows without them,
more slowly.

A new index on `normalized_events` joins one list in the change that adds it: the drop list
when Interpret does not read it, the kept set when Interpret does, or the advisory list when it
is an API read path that the runner must not build and whose absence must not stop the API.
The phase runner carries the lists, with the statements and reviewed definitions, in
`crates/storage/src/walk_index_set/constants.rs`, and
`crates/storage/src/walk_index_set/tests.rs` fails until they match the scripts.
`crates/interpret/src/load/walk_index_set_tests.rs` fails until the three lists together are
every index the baseline defines on the table, and proves that Interpret, over ENSv1,
Basenames and ENSv2 histories through either loader, scans `normalized_events` sequentially
nowhere without the drop list and stores the same rows. That test shows each statement keeps
an index path, not that the path is keyed: a name-only read falls back to a range of
`normalized_events_chain_block_number_idx`, which is why `normalized_events_name_history_idx`
stays although a walk over ENSv1-only history never reads it.

Before every Project entry the runner reads the drop list's state in the catalog
(`crates/storage/src/walk_index_set.rs`). It builds each missing index with `install.sql`'s
statement, concurrently and outside a transaction, and drops and rebuilds an index that is not
valid and ready (`apps/phase-runner/src/walk_index_restore.rs`). It never drops a valid index,
and a valid index whose definition differs from `install.sql`'s is kept and read as found,
with a warning that prints both. A changed definition therefore takes a new name: a release
that changes what one of these indexes holds adds an index under a new name and drops the old
one, so a runner or API of the previous release still finds the names it expects. A name held
by another relation stops Project instead. The
[walk index set README](../ops/walk-index-set/README.md#the-phase-runners-rebuild) describes the
rebuild, its log lines and its failures.

The API reads the same state at startup and refuses to start while any of these indexes is
missing, not valid and ready, or under a name another relation holds, unless
`BIGNAME_API_WALK_INDEX_SET_CHECK=warn` (`apps/api/src/startup_preflight.rs`,
[the API's startup check](../ops/walk-index-set/README.md#the-apis-startup-check)). It reads
an index with another definition as found, as the runner does.

## Projection publication

Project is the only projection writer. A normal follow block atomically commits
its affected [owned key families](glossary.md#owned-key-family), undo entries and
[family marker](glossary.md#family-marker). Rebuilds use bounded ranges and keep
the marker unavailable until publication completes. There is no obsolete serving
batch, claim queue, dead-letter queue or separate serving-table refresh.

Replay needs no Interpret-to-Project handoff: Project undoes its journalled
family publications to a trusted base and replays retained canonical input, so
a redo range's deleted normalized rows are not copied anywhere first.

Each family has its own typed keys and state; there is no generic set of old
`*_current` columns. The table list and reducer ownership are in
[per-block publication](glossary.md#per-block-publication). The marker gives the
publication for the whole chain, including unchanged keys. Composition cannot
recover an older name snapshot from the last block that happened to touch a key.
Child registration history remains in `child_registration_events`, derived by
Project from retained canonical events. Historical upgrade migrations remain
append-only; `20260929160000_remove_served_projections.sql` drops the obsolete
serving tables, the old generation-failure audit and the redo handoff tables
from initialized databases, and the current baseline no longer creates them.

The composed name's `declared_summary` carries the current ENSv1 NameWrapper lifecycle
label and [expiry-effective](glossary.md#expiry-effective-namewrapper-fuse-word)
fuse summary together. The underlying normalized
`PermissionScopeChanged` event keeps its expiry-unadjusted interpreted fuse word
unchanged; Project
clears only the rebuildable current summary when the served projection timestamp
passes wrapper expiry. Permission reads derive restrictions from the same family state by
`resource_id`; they do not persist a second per-resource permission fan-out.
Registry-wide approvals use the same rule: Project owns the replayable
[account permission state](glossary.md#account-permission-state) and the
[registry-owner binding](glossary.md#registry-owner-binding). Revoked account
rows remain in the current-state table so losing-fork grants and losing-fork
revocations both rebuild from surviving canonical history. Interpret re-walks
retained raw facts through the [`standard_approval`
derivation](glossary.md#standard-approval-derivation); Project then rebuilds both state legs without a provider
refetch. Storage serving combines those two state legs into effective
registry-operator permission rows without persisting per-resource fan-out.
For namespace-scoped reads, direct and effective registry-operator rows share
one membership rule: a resource is a member when a retained, activated
normalized event for that resource carries the namespace, and both the event
and its `chain_lineage` anchor are canonical, safe, or finalized. Membership
therefore does not need a current name binding, so unnamed and superseded
registrations stay readable through a namespace-filtered [resource
audit](glossary.md#resource-audit-context) read. A resource with no such event
has no namespace membership but remains visible to unscoped reads.

For ENSv2, a latest state-derived `RegistryPathExpired` release removes that resource's effective
permission rows without removing its partial-coverage summary, unless the resource's
[registry entry](projections.md#ensv2-registry-entries) is still `registered` with an
`expiry` after the publication's block time, as when only an ancestor of the name
expired. A later
`RegistrationRenewed` marked as a revival readmits retained grants when the same
resource has an earlier path-expiry release, regardless of whether that release
named a surface. A grant or reservation also readmits the resource. A new
versioned resource receives grants only from its own permission events. An
owner-zero reservation is different: registration keeps both version counters,
including `eacVersionId`, so it reuses the reservation's permission resource ID.
(upstream: .refs/ens_v2/contracts/src/registry/PermissionedRegistry.sol:L29-L34
@ ens_v2@a971bd64) (upstream:
.refs/ens_v2/contracts/src/registry/PermissionedRegistry.sol:L428-L471 @
ens_v2@a971bd64) (upstream:
.refs/ens_v2/contracts/src/registry/PermissionedRegistry.sol:L632-L645 @
ens_v2@a971bd64)

Coverage wording is not an exhaustiveness claim. `support_status` and
`unsupported_reason` carry admission separately from projection completeness.
`operator_approval_surfaces_not_ingested` maps to partial, best-effort
permission coverage. Family permission composition uses that broad reason for every
non-wrapper authority class. The serving layer maps each stored reason to the
documented list of unlisted permission surfaces and reports the union for
account-wide or mixed reads.
`wrapper_parent_and_resolver_delegation_not_projected` marks NameWrapper
resources partial: holders, operators, and per-token delegates are projected,
while parent control of a wrapped subname and resolver delegation are not; the
summary's `resource_restrictions` field carries the
[resource restrictions](glossary.md#resource-restrictions) block the API
serves. Readers reject inconsistent typed combinations and
map an unrecognized persisted unsupported reason to unknown partial product
coverage rather than treating it as wrapper support or returning an internal
server error. The adapter-owned mapping requires a full-history Interpret
re-walk and Project rebuild under the rotated interpreter content hash; Ingest
does not rerun only when retained raw facts cover the registry
`ApprovalForAll` range required by the current [compiled watch
plan](glossary.md#compiled-watch-plan). That range was declared by commit
`b22bccee` on 2026-08-31 through
[`ens_v1_registry_l1` manifest version 3](../manifests/mainnet/ethereum/ens/ens_v1_registry_l1/v3.toml)
on Ethereum Mainnet,
[`ens_v1_registry_l1` manifest version 1](../manifests/sepolia/ethereum/ens/ens_v1_registry_l1/v1.toml)
on Sepolia, and
[`basenames_base_registry` manifest version 2](../manifests/mainnet/base/basenames/basenames_base_registry/v2.toml)
on Base Mainnet. A retained database whose Ingest predates that declaration must
have completed the retained-range Ingest redo; otherwise, the [re-derivation
boundary](glossary.md#re-derivation-boundary) must start with Ingest for that
range before Interpret and Project. A
from-zero Ingest under the current compiled watch plan satisfies the
precondition directly.

The ENSv2 expiry Project fold also rotates
the shared interpreter content hash without changing raw facts or
normalized-event semantics; the expiry interpretation slice must not be served
before its paired Project fold is deployed and that coherent replay and rebuild
has completed.

## Snapshot serving

Snapshot selection resolves `at`, explicit `chain_positions`, and consistency
to one concrete set of phase chain positions. Current head, safe, and finalized
positions come from `chain_heads`; timestamp and historical selection use
readable `chain_lineage` rows.

Projection `chain_positions` timestamps are decoded as RFC 3339 instants.
PostgreSQL JSON may spell UTC as `+00:00`; request selectors or retained rows
may carry other numeric UTC offsets and one to nine fractional-second digits.
Snapshot selection normalizes these values to UTC before comparing the
timestamp component of a chain-position identity. Storage reserializes the
normalized instant with `Z` and preserves non-zero fractional seconds. Public
API metadata projects these instants to whole Unix-second strings; opaque
snapshot tokens and cursor positions retain the precision needed for identity
and comparison. Invalid timestamp syntax remains unusable projection state; a valid alternate offset
spelling is not stale state. This is a serving-boundary compatibility rule and
does not change which stored projection rows are authoritative or when they are
rebuilt.

Every selection also requires a live [family marker](glossary.md#family-marker)
with the API's compiled [projection content
hash](glossary.md#projection-content-hash), at or below the newest stored
head and at most the API's
[publication lag tolerance](glossary.md#publication-lag-tolerance) (one block
by default) behind it. The API reads only projections eligible for the selected
positions and revalidates the Project generation before returning; a
current-state collection checks it instead on its one read snapshot, before its
first read. A head that advances within that tolerance leaves the publication
servable; a replaced publication, or one that stops being servable, before that
check returns `409 stale`.

### History page order

Product history selection is read-only. Before every page and count it suppresses only a
proved adjacent legacy ETH-address pair's AddrChanged row, preserving the AddressChanged
row's existing identity and richer value. Eligibility includes the same readable fork and
publication for both mates, exact physical log adjacency, equivalent values and declared
source-generation proof; see [source coverage](upstream.md#product-history-actions-and-legacy-eth-address-pairs).
The same predicate removes the derived wrapping transfer when the retained before/after
owners do not prove a different nonzero owner, including a TransferSingle mint with positively
matched NameWrapped completion evidence. It never edits normalized events or the Project
catalogue. Account approvals and reverse activity use direct account probes in both bounded
and catalogue readers; they are not expanded into name memberships. Lifecycle events never
acquire name/registration/address membership.

Page-local registry handoff context probes retained normalized ownership observations under
the selected publication and redo fence. It returns the exact earlier-old/earliest-current
witnesses for selected event IDs, adds no rows, and changes no ordering or count. These reader
changes do not change table ownership, producer hash inputs or catalogue encoding.

Name history, address history, and `/v1/events` pages sort normalized events by
chain position: block number newest first with events without a block last,
then chain, block hash, transaction index, log index, and event identity, with
an event that has no transaction position before every transaction of its
block. The transaction hash is not an ordering key. `order=asc` is the exact
reverse. The served reads always carry a block window,
the published block of each chain, so the events they return always have a
block number, although the column itself allows NULL for events such as
manifest updates.

For a read that no name, registration, address, or resolver anchors, such as an
unfiltered `/v1/events` page, on one chain,
`normalized_events_chain_block_number_desc_idx` on
`(chain_id, block_number DESC NULLS LAST)` returns rows in the page order: read
forward newest first and backward oldest first. PostgreSQL stops after one page
instead of sorting every matching event; the remaining sort keys only order the
events of one block. Anchored reads start from their anchor's own indexes. The
older ascending `(chain_id, block_number)` index read backward puts events
without a block first, so it cannot serve this order.

A page with a `record_key` filter that no name, registration, or address
anchors, scoped by `resolver` or `contract_address` or not, reads the key's
writes through their own partial indexes instead, and the record-version resets
through the kind index, one arm of each per chain of the window, each in the
page order ([table ownership](#table-ownership)). So a rare or unknown key costs
one index probe for its writes, and a window over several chains merges at most
one page of writes per chain.

A continued page built by the ordinary history page builder also bounds the
scan at the cursor event's block, read in the same transaction that validates
the cursor, so page N does not reread the rows of earlier pages. Name history
with `include=child_registrations` does not get this bound. It builds its own
query with two parts, the name's own events and its direct child registrations
from `child_registration_events`, and continues each part from the cursor
through that part's own index. That bound is added only when the read already
excludes events without a block. An unanchored page query is sent unprepared, so
PostgreSQL plans each page with the actual block values instead of a cached
generic plan's guess at the size of the block range. On the test fixture the
generic plan also reads the index from the cursor block, so this is a margin,
not a requirement. Planning an unanchored page takes about 16 to 19 ms on the
test machine. Anchored pages keep their cached prepared plans.

A window that spans several chains, such as an unanchored read over a namespace
published on two chains, still reads and sorts every matching event, because no
single index returns block order across chains. The prebuild procedure for the
index is in [`ops/events-order-index/README.md`](../ops/events-order-index/README.md).

## Verified lookup storage

Schema-v2 verified lookup has no execution cache, durable trace, reusable
outcome, or persisted request-validation state. Each admitted provider lookup
runs for the current request at the selected block identity. See
[`execution.md`](execution.md).

API verification starts a fresh `REPEATABLE READ, READ ONLY` transaction after
provider calls and revalidates the captured state without advisory or row locks.
Its fixed-`search_path`, security-definer guard checks the same predicates as the
retained locking ledger writer. The API role needs `EXECUTE` only on
`revalidate_resolution_lookup_state_read_only`, which fixes locking to false.
The shared boolean core remains private to the schema owner; clients cannot
choose its locking mode. The API role needs no access to the ledger or its
writer. API requests never create, refresh or clear a
divergence, on either primary databases or physical streaming standbys.
Existing ledger rows remain diagnostic observations and can still be retired
by Project publication and reorg handling. No serving path consumes them.

For non-API direct resolver comparisons, the original eight-argument guard
invokes the shared body with locks enabled; the writer retains its transaction
and mutation behavior.

Lookup composes name topology and inventory in one repeatable-read family
snapshot. The guarded writer receives the captured indexed entries, read rules,
coverage and resolver path. It locks the live family marker and checks its
sequence, block identity and interpreter hash, the execution heads and canonical
positions, and the actual manifest row versions. It also locks Interpret and
Project phase rows through the ledger commit and refuses any redo range that
overlaps the publication. An unrelated phase-row update alone does not invalidate
a captured family generation. A same-height family republish does.

The writer evaluates the captured exact-or-ENSIP-19 indexed answer before
comparing the provider response. The internal snapshot is never client-supplied
request data or a reusable persisted lookup outcome. The current baseline and
the removal schema-migration keep the guarded functions' signatures and grants
while removing their former serving-table inputs.

Ledger rows are durable operational observations, not authority for served
values or a response cache. When a family publication changes an ENS Mainnet or Sepolia exact resolver
to null, Project retires active direct observations for that name on the
publication's chain in the same transaction. The
[Universal Resolver cutover](glossary.md#universal-resolver-cutover) is adopted
by a full redo, which composes every name again. That redo retires the
observations for names without a live ENSv2 entry and for their descendants. A
Universal Resolver proxy upgrade retires nothing. When a later ENSv2 entry
release removes the path below a second-level name, the resolution-path
refresh of the same publication recomposes its descendants and retires their
active observations. Previously retired observations, other parents with live
entries and other chains are unchanged.
[Universal Resolver ancestor discovery](glossary.md#universal-resolver-ancestor-discovery)
revalidates the exact composed name, Ethereum head, family publication, canonical
positions and Universal Resolver manifest authority. It does not write, compare
or clear by agreement with a request-scoped ancestor-served result. The writer
normalizes the legacy indexed status alias `failed` to `execution_failed`,
matching the Rust evaluator. Retired ledger rows remain available for audit.

## Inspection

`phase-runner inspect` provides bounded, read-only block-canonicality,
stored-lineage, and raw-event windows. These commands do not expose public API
routes and do not mutate raw facts, canonicality, manifests, or projections.
There is no worker inspection surface for backfill jobs, replay staging,
manifest drift, watch plans, or execution traces.

## Schema-migration rules

- SQLx schema-migrations are append-only and versioned. Applied files are never
  rewritten.
- Every destructive schema-migration names the target schema explicitly. This is
  mandatory where retired `public` table names collide with `bigname_phase`
  names.
- Schema-v2 baseline changes require either a reviewed in-place upgrade or the
  documented offline namespace replacement and full pipeline walk.
- Explicitly reviewed additive baseline indexes may use the manual concurrent
  build procedure documented for that release. The step must be named in
  deployment preflight and recorded outside `_sqlx_migrations`; it does not
  establish a general manual schema-change path.
- An index that a reviewed schema-migration drops may be dropped by hand first,
  with the concurrent procedure documented for that release. The
  schema-migration still applies afterwards and records itself. The step is
  recorded in the release record. It does not establish a general manual
  schema-change path either.
- A schema-migration that changes identity, manifest authority, canonicality,
  projection meaning, or replay behavior updates the corresponding contract
  docs in the same change.
- The generic worker schema-migration entrypoint has been deleted. Deployment
  automation applies reviewed versioned schema-migrations at a planned boundary.

The legacy deletion schema-migration removes only schema-qualified `public`
objects. It preserves the SQLx schema-migration ledger and extension-owned
objects.

## Repository ownership

- `crates/ingest` and phase-runner intake own immutable chain facts and lineage.
- `crates/interpret` plus adapters own derived identity, discovery, and
  normalized events.
- `crates/project` and the phase runner own current projection publication.
- `crates/lookup` owns verified lookup behavior and guarded divergence writes;
  Project publication may only clear outdated direct observations when an ENS
  Mainnet exact resolver becomes null.
- `crates/storage` provides the typed persistence and read boundaries above.
- `apps/api` reads phase projections and lookup output; it does not write raw
  facts, interpretation output, projection rows, or legacy execution artifacts.

### Same-node source transport maintenance

The phase runner owns the explicit Sepolia [source transport](glossary.md#source-transport) change described under [same-node Sepolia transport change](chain-intake.md#same-node-sepolia-transport-change). It changes only `ingest_cursors.source_kind` under all phase advisory locks after checking the old and new node interfaces against retained hashes and the next block. Source key, seed, start, progress, raw identities/canonicality, redo obligations and derived output remain unchanged. It grants no new verification independence. This documented exception does not permit arbitrary provider replacement or ordinary startup to rewrite cursor identity.

## Registration lifecycle publication

project_name_summary retains expires_at and grace_ends_at as exact numeric selectors. The partial indexes on (namespace, grace_ends_at, logical_name_id, chain_id) and (namespace, public_authority, grace_ends_at, logical_name_id, chain_id) serve GET /v1/names grace windows. expiry_listable is the shared finite canonical registration eligibility flag. Neither index promises current control. Explicitly terminated registrations retain scheduled dates and remain selectable.

The existing internal registration_status column now stores the flat public lifecycle. Prepared search_fields carries status, without registration_status. Lookup core carries the same composed registration facts. Canonical provenance and lifecycle_recompose_at are internal composition inputs. No new durable wrapper callback state is introduced: whole-transaction mint/completion correlation is rebuilt from raw logs before interpretation.

Schema migration 20261008120000_registration_lifecycle invalidates old publications under the existing marker lock and resets every Project-owned family. Adoption requires the matching interpreter content hash, a full Interpret redo and Project rebuild, then normal publication/readiness checks. The public registration-ID scheme is unchanged. Read API rollout as a contract break, not as proof that no consumers are deployed.

For the callback path above, the normalized state-derived registry SurfaceBound carries `callback_retained_registrar_resource_id`. Its binding candidate uses the existing `lease_resource_id`, `predecessor_resource_id`, positions, and `predecessor_node` columns to attach the observed lease without inventing an earlier binding. Project naming and composed lifecycle reads load those candidates through `project_binding_candidate_lease_idx` and require the recorded node to match the name. The existing predecessor-node column therefore also records this explicit callback lease attachment, in addition to ordinary wrapper predecessors.
