# Deployment

The deployable runtime consists of the API and the phase runner. The phase
runner implements `ingest`, `interpret`, `project`, read-only `verify`, and
continuous `live` follow. The deleted indexer, worker, legacy execution crate,
and their operational commands are not present in the image.

## Container contents

The image contains these runnable binaries:

- `bigname-api`
- `phase-runner`

The entrypoint selectors are:

```sh
docker run --rm ghcr.io/ensdomains/bigname:latest api
docker run --rm ghcr.io/ensdomains/bigname:latest phases-migrate
docker run --rm ghcr.io/ensdomains/bigname:latest phases
```

The one-time `phases-migrate` command invokes `phase-runner init-schema` and
requires an empty `bigname_phase` schema. It refuses every nonempty phase schema
because initialized-schema upgrades are applied separately through reviewed
versioned schema-migrations, or through the replacement procedure when an
in-place change cannot preserve durable state. `phases` then invokes
`phase-runner run` with `bigname_phase` as its search path. It can
persist ingest-through-project output and continuously follow provider heads,
including reorg-driven downstream redo and canonical-head hydration. Its
read-only verification phase can compare Base's Coinbase-loaded range with dRPC
through the `48,428,000` ingest seam and, in an opt-in reader build, Ethereum Mainnet with local reth. Only a distinct [verification-only](glossary.md#source-role) reference earns an independent level, and the target-covering intake cursor records
`quick_synced` without one. V2 and operational paths consume its
phase projections and lookup output. Apply append-only SQLx schema-migrations
through deployment automation; there is no application schema-migration command
in the image. A release may also carry explicitly reviewed additive baseline
indexes whose exact `CREATE INDEX CONCURRENTLY` statements and validity checks
are listed in the release runbook. Those exceptional indexes are applied and
recorded as a separate pre-deploy step rather than entered in `_sqlx_migrations`.

Standard builds and the published image currently omit direct Reth database
support and the `reth-db-smoke` executable. Mainnet intake uses the configured
`ETHEREUM_INTAKE_RPC_URL` via `drpc`; without an independent reference, Verify
records `quick_synced`. The optional reader remains available for explicit local
builds described in [Direct Reth reader](reth-db-reader.md).

## Server Compose

`docker-compose.server.yml` starts PostgreSQL, the API, and the phase runner.

```sh
cp .env.server.example .env.server
# Set credentials, the image, a positive disk floor and an absolute probe path.
# Complete the capacity preflight linked below before starting services.
docker compose --env-file .env.server -f docker-compose.server.yml up -d
```

Server Compose requires nonempty `BIGNAME_PHASE_RUNNER_MINIMUM_FREE_DISK_BYTES`
and `BIGNAME_PHASE_RUNNER_WRITABLE_PATH`; missing or empty values fail rendering.
It also requires a container memory ceiling per service —
`POSTGRES_MEMORY_LIMIT`, `BIGNAME_API_MEMORY_LIMIT`,
`BIGNAME_PHASE_RUNNER_MEMORY_LIMIT`, and `BIGNAME_PUBLIC_PROXY_MEMORY_LIMIT`
with the public overlay — rendered as `deploy.resources.limits.memory`, so a
data-dependent spike is contained to the container that produced it (it is
OOM-killed and restarted under `restart: unless-stopped`) rather than left to
the host OOM killer to resolve among the runner, the API, PostgreSQL and a
co-resident archive node. There are no defaults: size them in the
[capacity preflight](runbooks/production-docker.md#capacity-preflight), where
PostgreSQL's ceiling includes the page cache it reads through (the kernel
charges it to the container), and validate the rendered model with
`scripts/check-compose-memory-limits`, since Compose accepts `0` and Docker
reads it as no limit. Every
service logs through the `json-file` driver with rotation
(`BIGNAME_LOG_MAX_SIZE`, default `100m`, times `BIGNAME_LOG_MAX_FILE`, default
`5`), so container logs are bounded on the volume PostgreSQL writes to.
Choose a positive reserve for the actual deployment, and pre-create a dedicated
writable sibling on PostgreSQL's filesystem. The same absolute path is used on
the Docker daemon host and inside the runner. Do not expose database files or
change the existing PostgreSQL volume. Complete the [capacity preflight](runbooks/production-docker.md#capacity-preflight)
for every active overlay before recreating the runner. A successful render alone
does not prove filesystem identity, permissions or protection.

Before the full `up`, apply reviewed versioned schema-migrations with the
schema-migration runner — `sqlx migrate run --source migrations` from the
deployed commit, named
step by step in
[`runbooks/production-docker.md`](runbooks/production-docker.md#planned-migration-and-fingerprint-boundary)
— then initialize `bigname_phase` only for a fresh database. Retain an existing
namespace when its in-place schema-migrations pass; replace it as described
below only when a reviewed schema-migration cannot preserve its durable state.
Then provision the non-owner `bigname_api` login. Set
`BIGNAME_API_DATABASE_URL` to that login; Compose deliberately does not fall
back to `BIGNAME_DATABASE_URL` for the API. The phase runner and
schema-migration automation use the writer URL.

Preflight every release with `sqlx migrate info --source migrations` against
the writer URL and confirm no version is pending. Also complete any explicitly
listed manual concurrent baseline-index step and verify each named index before
starting the new artifact. Neither the API nor the phase runner reports the
applied schema version. Missing lookup DDL checked by API startup produces the
diagnostic described under [Surviving services](#surviving-services); other
forgotten schema-migrations or release-specific index steps surface only as
runtime query failures or unacceptable query plans.

For the historical discovery lookup index, prebuild concurrently on a large live
database following [the index runbook](../ops/discovery-history-index/README.md)
before applying its matching schema-migration. Verify index validity and record
the before/after query plans and completed-batch throughput.

The exact discovery observation reopen lookup has a separate unrestricted index
because replay must also find orphaned and closed observations. Follow its
[online index runbook](../ops/discovery-reopen-index/README.md) before applying
the matching schema-migration on a large initialized database.

History's registry handoff read uses two indexes on `normalized_events`.
Prebuild them concurrently on a large initialized
database following [their index runbook](../ops/project-scoped-history/README.md)
before applying the matching schema-migrations. The script fails unless both
are valid, ready, and have the reviewed definition, and the later validity-check
schema-migration refuses the same shapes.

Project's scoped node history and progressive mirror dependency traversal read
`normalized_events` and `name_surfaces` through three indexes. Prebuild them
concurrently on a large initialized database following
[their index runbook](../ops/project-progressive/README.md) before applying the
matching schema-migrations, and run its `validate.sql` before recording the
release. A deployment that already recorded
`20260922010100_project_mirror_scope_indexes.sql` (Sepolia) must first update
that version's recorded checksum, as the runbook's
[checksum section](../ops/project-progressive/README.md#recorded-checksum-of-20260922010100)
describes, because the file no longer builds two obsolete label indexes.

Interpret's per-batch [lookahead loader](glossary.md#lookahead-loader) reads
`normalized_events` through eight partial indexes: two expression indexes for
the ENSv1 families, two for the Basenames Base families and four for the ENSv2
families. Follow their
[online index runbook](../ops/v1-lookahead-indexes/README.md) before applying
the matching schema-migrations on a large initialized database, and before
starting a release whose loader covers the chain.

The address history read looks up an address's past names and resources
through three partial expression indexes on `normalized_events`, and its
registry root role changes through a fourth. Follow their
[online index runbook](../ops/address-history-indexes/README.md) before applying
the matching schema-migrations on a large initialized database.

History and event pages read `normalized_events` in chain-position order through
`normalized_events_chain_block_number_desc_idx`. Follow its
[online index runbook](../ops/events-order-index/README.md) before applying the
matching schema-migration on a large initialized database; without the prebuild
that schema-migration blocks writes to `normalized_events` while it builds.

Project's [ENSv1 mirror resolver](glossary.md#ensv1-mirror-resolver-ensv1_mirror_resolver)
dependency expansion and evidence staging, and the history reader's mirror
lookup, find ENSv1 registry resolver pointers by the node each event addresses
through `normalized_events_project_v1_pointer_addressed_node_idx`. Follow its
[online index runbook](../ops/mirror-pointer-index/README.md) before applying the
matching schema-migration on a large initialized database, and before starting a
release that reads it; without the prebuild that schema-migration blocks writes to
`normalized_events` while it builds.

The permission family readers use the indexes in
`20260928190000_project_families_permission_read_indexes.sql` and
`20260928223000_project_permission_candidate_indexes.sql`. On a large initialized
database, prebuild these concurrently before applying those schema-migrations;
without a prebuild their ordinary index creation blocks writes to the indexed
tables. Run each statement outside a transaction:

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS project_grant_subject_idx
    ON bigname_phase.project_grant (subject);
CREATE INDEX CONCURRENTLY IF NOT EXISTS project_grant_scope_idx
    ON bigname_phase.project_grant (chain_id, scope);
CREATE INDEX CONCURRENTLY IF NOT EXISTS project_account_approval_subject_idx
    ON bigname_phase.project_account_approval (subject, authority_kind);
CREATE INDEX CONCURRENTLY IF NOT EXISTS project_registry_binding_observation_resource_idx
    ON bigname_phase.project_registry_binding_observation (chain_id, resource_id);
CREATE INDEX CONCURRENTLY IF NOT EXISTS project_registry_binding_observation_owner_idx
    ON bigname_phase.project_registry_binding_observation
        (chain_id, registry_contract, registry_owner);
CREATE INDEX CONCURRENTLY IF NOT EXISTS project_grant_subject_resource_idx
    ON bigname_phase.project_grant (subject COLLATE "C", resource_id, scope COLLATE "C");
CREATE INDEX CONCURRENTLY IF NOT EXISTS project_grant_resource_subject_idx
    ON bigname_phase.project_grant (resource_id, subject COLLATE "C", scope COLLATE "C");
CREATE INDEX CONCURRENTLY IF NOT EXISTS project_registry_binding_observation_owner_target_idx
    ON bigname_phase.project_registry_binding_observation
        (chain_id, registry_contract, registry_owner, target_resource_id);
CREATE INDEX CONCURRENTLY IF NOT EXISTS project_registry_binding_observation_owner_resource_idx
    ON bigname_phase.project_registry_binding_observation
        (chain_id, registry_contract, registry_owner, resource_id);
```

Confirm all nine indexes are `indisvalid` and `indisready` in `pg_index`, and
compare `pg_get_indexdef` with the statements above before applying the
schema-migrations. `IF NOT EXISTS` does not validate an existing definition or
repair an invalid concurrent build. Record account-page query plans and latency
on representative data before serving the release; bounded candidate batches
can still examine many resources when most grants are masked or observations
no longer match the current registry binding.

`20260928130000_project_families_name_history.sql` adds `project_name_history`
to the [owned key families](glossary.md#owned-key-family) and, on a database
whose families were built without it, resets every family table and the
[family marker](glossary.md#family-marker), so the next family run rebuilds
them. Every fenced route answers `409 stale` until that rebuild finishes. It
does not coordinate with a
running family publisher: a family run in flight when it applies fails once and
the next run rebuilds.

`20260928160000_project_families_name_summary.sql` adds `project_name_summary`,
the [name summary](glossary.md#name-summary), the same way, with the indexes its
writer reads. Apply it before starting a release that writes it: that
release's family step writes the table on every block, so it fails until the
table exists. It opens the same `409 stale` window until the rebuild finishes,
and, as above, a family run in flight when it applies fails once and the next
run rebuilds.

`20261005170000_project_address_history_catalogue.sql` installs the compact Project
address-history tables, replaces four source-event indexes with the full public history
order, and adds two complementary noncanonical name/resource indexes for conservative work
discovery. On a populated database, first follow the
[concurrent prebuild and adoption runbook](../ops/address-history-catalogue-indexes/README.md).
It retains the four old indexes while building their replacements under temporary names,
and builds the two new indexes concurrently. The migration validates all six before any
old-index drop and adopts the replacements by a short transactional rename; missing or
invalid prebuilt candidates fail before old-index loss. Empty databases can build directly.
Record the preceding migration versions before prebuilding, and budget the temporary index,
WAL and sort-file space described in the runbook. Installing it alone publishes no catalogue. This producer changes the interpreter
content hash: use matching runner/API binaries and complete the full-history Interpret redo
and the Project redo it installs before serving with the new binary. Existing interpreted
inputs are replayed through the normal lifecycle; no request backfill, manual marker edit or
extra Ingest fetch is part of this change. The per-chain completeness stamp must match the
family marker's content hash, version, sequence and block/hash; absent or mismatched state
remains stale. When another release change already requires replay, one replay under the final
combined binary covers both changes. A replay under an earlier hash does not cover this one.
After applying this schema-migration, grant an existing API role SELECT on all four
[address-history catalogue](glossary.md#address-history-catalogue) tables using the
[upgrade grants below](#address-history-catalogue-role-upgrade) before starting the new API.

`20260929160000_remove_served_projections.sql` drops the tables the API and
Project used before the [owned key families](glossary.md#owned-key-family)
became the only serving path: `name_current`, `children_current`,
`permissions_current`, `account_permission_state_current`,
`permissions_current_resource_summary`, `record_inventory_current`,
`resolver_current`, `address_names_current`, `address_records_current`,
`primary_names_current`, the append-only `project_generation_failures` audit,
and the three Project redo handoff tables `project_redo_resolver_evidence`,
`project_redo_expiry_roots` and `project_redo_child_registration_history`. It
also drops the trigger function that retired divergence observations when the
old exact-name table published a null exact resolver, and replaces the two guarded
lookup functions so they compare captured family publications only, keeping
their signatures and grants. Family tables, the [family
marker](glossary.md#family-marker), normalized events and their history
indexes, and `child_registration_events` are unchanged; the migration itself
does not reset or rebuild them.
Stop every older phase runner, one-shot redo and API process before applying
it: those binaries still read the dropped tables and fail once they are gone.
Rows in the dropped tables, including historical generation-failure audit rows,
are not preserved; export them first if an incident record needs them.
`BIGNAME_SERVE_FROM_FAMILIES` no longer exists: Compose does not forward it, and
neither binary reads it, so a value left in `.env.server` has no effect.

`20260929180000_project_resource_pointer_root_node_index.sql` adds the partial
index `project_resource_pointer_root_node_idx` that the composed name reader's
resource pointer lookup can probe for ENSv2 root registry pointers. It builds
with a plain `CREATE INDEX` inside the schema-migration transaction, which takes a
SHARE lock on the whole of `project_resource_pointer`, every chain and every
source family, until the schema-migration commits. That blocks every write to the
table and `VACUUM` and `ANALYZE` on it; reads continue. Before the build starts,
the schema-migration also waits for any transaction already writing the table. Apply
it in the same planned window as the 7c removal above, with the phase runner,
redo processes and API stopped, so nothing waits on it and it waits on nothing.
It needs no concurrent prebuild in that window.

The build reads the table once and stores only the root registry rows. On a
500,000-row copy held in cache it took about 50 ms. That is an observation of
that copy, not a bound on staging or production, whose size, cache state and
dead rows differ; watch the actual lock wait and duration. To bound them, apply
the versions before it as usual, then apply this one on its own with a lock and
statement budget, for example:

```sh
PGOPTIONS='-c lock_timeout=10s -c statement_timeout=10min' \
  sqlx migrate run --source migrations --database-url "$BIGNAME_DATABASE_URL" \
  --target-version 20260929180000
```

If it fails on either timeout, the schema-migration's transaction rolls back and
`_sqlx_migrations` does not record it, so it stays pending. On a lock timeout,
find the session holding a lock on `bigname_phase.project_resource_pointer` in
`pg_locks` and `pg_stat_activity`, stop the process that owns it, and run the
same command again. On a statement timeout, check the table's size and rerun
with a larger budget that still fits the window. Afterwards, confirm that
`project_resource_pointer_root_node_idx` is `indisvalid` and `indisready` in
`pg_index` and that `pg_get_indexdef` shows `(chain_id, namespace, namehash)`
with `WHERE (source_family = 'ens_v2_root_l1'::text)`: `IF NOT EXISTS` skips an
existing index of the same name without checking its definition.

`20260929190000_project_family_name_lookup_indexes.sql` adds
`project_lifecycle_key_state_name_idx` (partial, `WHERE logical_name_id IS NOT NULL`) and
`project_name_state_name_idx`, both on `(chain_id, logical_name_id)`, which the name summary
composition probes by name id. Each is a plain `CREATE INDEX` inside the
schema-migration transaction, so it takes a SHARE lock on its whole table until the
schema-migration commits, blocking every write to the table and `VACUUM` and `ANALYZE` on
it, and waits first for any transaction already writing it. Apply it in the same planned
window as the two above, with the phase runner, redo processes and API stopped. The same
`lock_timeout`, `statement_timeout` and retry procedure apply, with
`--target-version 20260929190000`. Afterwards, confirm both indexes are `indisvalid` and
`indisready` in `pg_index` and that `pg_get_indexdef` shows `(chain_id, logical_name_id)`,
with `WHERE (logical_name_id IS NOT NULL)` on the key state index only.

`20261001110000_project_child_registration_registry_index.sql` adds
`project_child_registration_state_registry_idx` on `(chain_id,
registry_contract_instance_id)`, and
`20261001110100_project_child_edge_candidate_child_index.sql` adds
`project_child_edge_candidate_child_idx` on `(chain_id, namespace, child_node)`; the child
pages and counts, the registry labels read among them, probe both. Each is a plain
`CREATE INDEX` with the same SHARE lock on its table until the schema-migration commits.
Apply them with the phase runner, redo processes and API stopped, with the same
`lock_timeout`, `statement_timeout` and retry procedure, `--target-version
20261001110000` and then `20261001110100`. Afterwards, confirm both indexes are
`indisvalid` and `indisready` and that `pg_get_indexdef` shows those columns.
The same build narrows the child reads in `crates/storage/src/families`, so it also
rotates the [interpreter content hash](glossary.md#interpreter-content-hash) for every
chain even though no stored row changes. After the migrations, an existing deployment finishes the
full-range Interpret redo and then the stamped Project redo it installs before the
matching API serves, as the [handoff](#phase-runner-configuration) describes; until
then its snapshot-selected reads answer `409 stale`. When this build ships together with the
[resolver set while registering a wrapped name](#resolver-set-while-registering-a-wrapped-name)
change, which rotates the hash too, that change's single redo pair discharges both rotations.

`20261001120000_name_surfaces_name_order_index.sql` adds `name_surfaces_name_order_idx` on
`name_surfaces (raw_name, namespace, namehash, logical_name_id)`, partial on active surfaces in
the three readable canonicality states whose name is at most 2000 bytes. The search candidates
and a resolver's bound names can read it in page order instead of sorting every match ([storage](storage.md#table-ownership)). It is a plain `CREATE INDEX`
with the same SHARE lock on `name_surfaces` until the schema-migration commits, which blocks
Interpret's writes to it. Apply it with the phase runner, redo processes and API stopped, with
the same `lock_timeout`, `statement_timeout` and retry procedure and `--target-version
20261001120000`. On a large initialized database, prebuild it concurrently first, outside a
transaction, so the schema-migration finds it and skips the build:

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS name_surfaces_name_order_idx
    ON bigname_phase.name_surfaces (raw_name, namespace, namehash, logical_name_id)
    WHERE visibility_state = 'active'
      AND canonicality_state IN ('canonical', 'safe', 'finalized')
      AND octet_length(raw_name) <= 2000;
```

Either way, confirm the index is `indisvalid` and `indisready` in `pg_index` and that
`pg_get_indexdef` shows those four columns and the three predicate terms before serving. `IF NOT EXISTS` matches the name
only: an interrupted concurrent build leaves an invalid index that must be dropped with `DROP
INDEX CONCURRENTLY` before the build is run again. The same build adds the matching length bound
to those two readers in `crates/storage/src/families`, so it rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every chain although no
stored row changes. An existing deployment finishes the full-range Interpret redo and then the
stamped Project redo it installs before the matching API serves, as the
[handoff](#phase-runner-configuration) describes; a release batch that rotates the hash for
another change discharges both with one redo pair. Names longer than 2000 bytes are no longer
listed by search or a resolver's `bound_names` ([routes](api-v1-routes.md#get-v1search));
reverse lookup still lists them. Cursors issued before the change continue.

The record inventory reads behind `GET /v1/names/{name}`, `GET /v1/names/{name}/records`,
`POST /v1/lookup`, verified lookup and `GET /v1/diagnostics/names/{name}/records` no longer evaluate the history record attribution, which
none of them serves or checks ([storage](storage.md#table-ownership)); a name on a resolver with
many writes no longer holds a database connection for seconds on each read. Responses do not
change. The edit is in `crates/storage/src/families`, so it rotates the [interpreter content
hash](glossary.md#interpreter-content-hash) for every chain although no stored row changes; a
release batch that rotates the hash for another change discharges both with one redo pair.

The API binds to the configured `BIGNAME_API_HOST` and
`BIGNAME_API_PORT`; `/healthz` remains its local readiness endpoint. Current
runtime configuration is documented in
[`production.md`](production.md) and [`development.md`](development.md).
A directly launched API can configure its metrics listener with
`BIGNAME_API_METRICS_BIND_ADDR`. The server Compose file instead fixes that
container listener at `0.0.0.0:9464`; `BIGNAME_API_METRICS_HOST` and
`BIGNAME_API_METRICS_PORT` change only its host port mapping.

## Phase-runner configuration

The implemented phases use:

- `BIGNAME_DATABASE_URL`
- `BIGNAME_PHASE_RUNNER_VERIFICATION_DATABASE_URL`
- `BIGNAME_PHASE_RUNNER_MANIFESTS_ROOT`
- `BIGNAME_PHASE_RUNNER_CHAINS`
- `BIGNAME_PHASE_RUNNER_SOURCES`
- `BIGNAME_PHASE_RUNNER_HYDRATION_RPC_URLS`
- `BIGNAME_PHASE_RUNNER_RPC_CHAIN_CHECK` — `full` (default) or `chain-id-only`; see [RPC chain check](#rpc-chain-check)
- `BIGNAME_PHASE_RUNNER_INSTANCE_ID`
- `BIGNAME_PHASE_RUNNER_INTERPRETER_STATE_CACHE_ENTRIES`
- `BIGNAME_PHASE_RUNNER_MINIMUM_FREE_DISK_BYTES` — required server-Compose floor
- `BIGNAME_PHASE_RUNNER_WRITABLE_PATH` — required server-Compose probe directory
- `BIGNAME_PHASE_RUNNER_DATABASE_MAX_BYTES` — optional logical database ceiling
- `BIGNAME_PHASE_RUNNER_MEMORY_LIMIT` — required server-Compose container memory ceiling
- `BIGNAME_PHASE_RUNNER_METRICS_BIND_ADDR`
- `BIGNAME_PHASE_RUNNER_REDO_METRICS_BIND_ADDR`
- `BIGNAME_PHASE_RUNNER_HEARTBEAT_STALE_AFTER_SECS`
- `BIGNAME_PHASE_RUNNER_LIVE_PUBLICATION_LAG_BLOCKS` — optional, 0 (default) to 3; see [Live publication lag](#live-publication-lag)
- `BIGNAME_PHASE_RUNNER_RESTORE_MAINTENANCE_WORK_MEM` — optional `maintenance_work_mem` for the walk index rebuild; see [The phase runner rebuilds the indexes drop.sql drops before Project](#the-phase-runner-rebuilds-the-indexes-dropsql-drops-before-project)
- `BIGNAME_PHASE_RUNNER_RESTORE_PARALLEL_MAINTENANCE_WORKERS` — optional `max_parallel_maintenance_workers` for the same rebuild
- `BIGNAME_PHASE_RUNNER_PROJECT_FAMILIES_MAX_BLOCKS` — most owned key family blocks one Project batch applies or undoes, 256 by default
- `BIGNAME_PHASE_RUNNER_PROJECT_FAMILIES_MAX_RANGE_EVENTS` — most interpreted events one [rebuild range](glossary.md#rebuild-range) applies, 4,096 by default
- `BIGNAME_PHASE_RUNNER_PROJECT_FAMILIES_COMPOSE_BLOCK_SPANS` — block spans of the [composition pass](glossary.md#composition-pass)'s history catalogue build, 64 by default; see [The composition pass builds the history catalogue once](#the-composition-pass-builds-the-history-catalogue-once)
- `BIGNAME_PHASE_RUNNER_PROJECT_FAMILIES_COMPOSE_KEY_PARTITIONS` — key partitions of that build, a power of two, 16 by default
- `BIGNAME_PHASE_RUNNER_PROJECT_FAMILIES_COMPOSE_WORK_MEM` — `work_mem` of each build transaction, the server's setting when unset
- `BIGNAME_PHASE_RUNNER_PROJECT_FAMILIES_COMPOSE_WORKERS` — workers composing the composition pass's names stream side by side, 1 by default; see [The composition pass composes its names stream on parallel workers](#the-composition-pass-composes-its-names-stream-on-parallel-workers)

An unset optional ceiling configures no limit; Docker inspection may show its bare
variable name without `=`. An explicitly empty `KEY=` value is invalid.
The two rebuild settings follow the same rule: unset keeps the server's value.
A configured ceiling must parse as an unsigned 64-bit integer; zero is a limit,
not a way to disable it. The floor must also parse as an unsigned 64-bit integer.
Operational admission rejects floor zero: Compose only enforces presence, and
the unchanged CLI accepts zero. Direct CLI defaults remain floor zero, path `.`
and no ceiling; the existing capacity poll interval remains five seconds.
These settings are read at startup. Shell values override `--env-file`, so inspect
both interpolation inputs and the effective service/container configuration.

### Live publication lag

`BIGNAME_PHASE_RUNNER_LIVE_PUBLICATION_LAG_BLOCKS` (`--live-publication-lag-blocks`)
makes live follow publish the readable head that many blocks below the newest block
it has loaded. The blocks above it stay `observed`, and Interpret, Project,
hydration and the API read none of them. A reorg that replaces only those blocks
orphans them with no downstream redo. Without the lag, a one-block reorg at the
head redoes Interpret and Project for that block, and the API refuses to serve the
chain until the redo completes. A reorg deeper than the lag still redoes the
readable blocks it replaces.

Served data runs N blocks behind head, about 24 seconds at N=2. Each live poll
loads those N blocks again from the node. The writes are no-ops, so the cost is N
block reads per poll. The setting applies to every chain the runner follows.
Finite Ingest and a rewind publish without it. A redo publishes no heads.
Server Compose forwards the variable to the phase-runner service, 0 when unset or empty.

The API's `BIGNAME_API_PUBLICATION_LAG_TOLERANCE_BLOCKS` keeps its default. The
stored head itself lags, so the publication stands at the head as before. The
runner refuses a value above 3 at startup. `/v1/status` reads `stale` once the
published block is more than 60 seconds (`DEFAULT_MAX_LAG_SECS`) older than the
network head. On a chain with 12-second blocks, each lagged block adds 12 seconds
to the age the head already has, up to one block plus the five-second network-head
refresh. That makes 53 seconds at 3 blocks and 65 at 4.

Metrics under the lag:

- `phase_runner_publication_lag_blocks{chain}` is the configured lag.
- `phase_runner_publication_gap_blocks{chain}` is the newest block Live has loaded
  minus the published chain head. At steady state it equals the configured lag,
  and it is 0 without one. It also reads 0 while the node reports a head below
  the published one: Live then records the published head as its position, even
  though the observed blocks above it are still stored. Both gauges carry the
  same `chain` label, so the two join on instance and chain.
- `phase-runner redo` exports `phase_runner_publication_lag_blocks` as 0 on its
  own metrics listener, whatever `run` was given.
- `phase_runner_chain_head_block` is the published, lagged head.
- `phase_runner_head_lag_blocks{phase="live"}` reads 0 when Live is caught up.
  Live's target is the node's head and its position the newest block it loaded,
  which match once it has caught up.
  Interpret and Project stand on the published head, so theirs read 0 too.
- `phase_runner_served_lag_blocks` measures from the node's head, so at steady
  state it reads the lag rather than 0. A rule that alerts on it above 1 fires at
  a lag of 2.
- `/v1/status` reports the network head beside the canonical block, so its
  `ingestion_lag_blocks` reads the lag.

The runner syncs every manifest in the
[deployment profile](glossary.md#deployment-profile), whichever chains
`BIGNAME_PHASE_RUNNER_CHAINS` names. The API's requests with no `namespace` cover
only the namespaces whose authority chain has phase-runner state or a stored head.
A namespace whose authority chain the deployment does not index stays out of their
scope, whatever manifests it holds on other chains
(see [`docs/api-v1.md`](api-v1.md#parameters)). A deployment that follows a subset
of the chains its manifests name runs `phase-runner redo` with explicit `--chain`
values. `--all-chains` creates phase state for every manifest chain, and the
requests with no `namespace` then need a publication on every authority chain
among them.
A chain removed from `BIGNAME_PHASE_RUNNER_CHAINS` stays in that set and in
`GET /v1/status`, because the
[removal procedure](runbooks/pipeline-monitoring.md#removing-a-configured-chain)
preserves its rows so it can be re-added. Only a decommission cleanup that deletes
its `chain_phase_state` and `chain_heads` rows takes it out, as the
[readiness endpoint notes](development.md#readiness-endpoint) say. Until then
the requests with no `namespace` keep it in scope, serving its last publication or
refusing while it has none.

`BIGNAME_DATABASE_URL` is the writer credential. Supervised `run` and a
`verify` redo also require
`BIGNAME_PHASE_RUNNER_VERIFICATION_DATABASE_URL`, pointing at the same
database with a different login. The verifier rejects that login unless it has
USAGE on `bigname_phase`, SELECT on every relation there, no write privilege on
an application relation, no database/schema creation authority, no elevated
role attributes, and no role memberships. The URL must authenticate that login
directly: startup rejects a writer session that assumes the reader role. A
reader is accepted only when its PostgreSQL system identifier, database OID,
and database name match the writer connection. A non-verification redo does
not require the reader URL.

`BIGNAME_PHASE_RUNNER_INTERPRETER_STATE_CACHE_ENTRIES` bounds the number of
persisted per-key interpreter values held by each active [interpreter
session](glossary.md#interpreter-session). It defaults to 65,536 entries. Lower
values reduce process memory and cause more indexed reads from
`normalized_events`; zero is valid and forces every required pre-batch value
through that read path. The setting does not change stored output or the
[interpreter content hash](glossary.md#interpreter-content-hash).

`BIGNAME_PHASE_RUNNER_PROJECT_FAMILIES_MAX_BLOCKS` bounds the work one Project
batch commits for the [owned key families](glossary.md#owned-key-family): the
blocks it applies or undoes, where each block of a [rebuild
range](glossary.md#rebuild-range), each chunk of the [composition
pass](glossary.md#composition-pass) and each partition of its history catalogue
build counts as one. The runner records progress and writes its heartbeat
between batches, so a long rebuild runs as a series of batches within this
budget. `BIGNAME_PHASE_RUNNER_PROJECT_FAMILIES_MAX_RANGE_EVENTS` bounds the
interpreted events one rebuild range folds in its one transaction. The
composition pass's history catalogue build does not read it: its block spans and
key partitions split the build's transactions. A range keeps every row it
loaded, with its pre-range and pre-block images, in memory until it commits. A
resource-bearing event loads at least its resource pointer row, so the working
set grows with this value. The default of 4,096 is about twice Sepolia's densest
block and keeps a range's working set to tens of megabytes. A larger value grows
the working set and the transaction one failure has to redo. A smaller one gives
up more of the saving a range makes, about fifteen round trips for each block
after its first. Live follow applies one block to a transaction and never reads
the cap. Zero counts as one for the run budget and the range event cap, and
neither of them changes stored output or the [projection content
hash](glossary.md#projection-content-hash).

Interpret chooses how it restores prior adapter state for each chain and each
batch; there is nothing to enable. When every active or deprecated manifest of
the chain belongs to a source family the
[lookahead loader](glossary.md#lookahead-loader) covers (the five `ens_v1_*`
families, the four `basenames_base_*` families, plus `basenames_l1_compat` and
the `*_execution` families, whose only log, a Universal Resolver proxy's
`Upgraded`, reads no prior state, and the five `ens_v2_*` families), and the
chain retains no `normalized_events` history of an uncovered family whose
manifest has moved to `draft` or `shadow`, Interpret uses the lookahead loader:
it reads the names and resources the batch's logs mention plus the
registrations falling due in the batch, restores only their history, and keeps
no [interpreter session](glossary.md#interpreter-session) between batches. On a
chain with an ENSv2 manifest it also restores the ENSv2 events filed under the
[ENSv2 state keys](glossary.md#ensv2-state-key) those logs and events link to,
such as the registry, token and resolver a log names and the registries above
it, plus the ENSv2 tokens whose expiry falls in the batch, and then the ENSv1
history of every name those events mention. Interpretation can reach a name or
key no log or event mentions, such as the ENSv1 predecessor of a name being
migrated; when it does, Interpret adds it, reads its history and interprets the
batch again inside the same read snapshot, until an attempt reads only loaded
names and keys. Only that attempt's output is published.
Otherwise it uses the full-state loader, which restores all retained history
once and then carries the session. Ethereum mainnet, Ethereum Sepolia and Base
all use the lookahead loader. On a lookahead chain a reorg costs one redo batch read for
the names it touches and a runner restart costs nothing, where the full-state
loader restores the chain's history again after each. Both loaders must produce identical stored output and share one
[interpreter content hash](glossary.md#interpreter-content-hash), so a change
of loader needs no redo. The choice can change only when a release changes the
chain's manifest set, including moving to `draft` or `shadow` a manifest whose
family wrote history that is still retained, or when a redo removes the last
retained history of such a family; a change to the full-state loader costs one
cold restore of the chain's history, with the memory that implies.

The runner logs the choice at info level when a chain's loader is first chosen
and whenever it changes (`interpret chose its prior-state loader`,
`interpret changed its prior-state loader`), with the source family, and the
rollout status of its manifest, that required the full-state loader.
Each full-state cold restore logs at info level when it starts (`interpret is
restoring prior adapter state from stored events`, with the chain, the first
block of the batch and the reason) and when it finishes (`interpret restored
prior adapter state`, with the number of events read and the elapsed
milliseconds). After a reorganization the chain restores once, for the redo of
the orphaned blocks: the session the completed redo ends with carries into the
next normal batch, unless the lineage is orphaned again before that batch.
`BIGNAME_INTERPRET_FORCE_FULL_STATE_LOADER=true`
(`--interpret-force-full-state-loader`) is the one operator override: it makes
every chain use the full-state loader. It defaults to false. The lookahead
loader depends on all eight: the two `normalized_events_v1_*_probe_idx`, the
two `normalized_events_basenames_*_probe_idx` and the four
`normalized_events_v2_*_probe_idx` indexes. Every chain runs the same name
probe queries, each with an ENSv1, a Basenames and an ENSv2 arm, so a missing
name index slows every lookahead chain, not only the chain whose events it
holds; only a chain with an ENSv2 manifest reads the other three ENSv2 indexes.
Build all eight on an
initialized database as described in
[`ops/v1-lookahead-indexes/README.md`](../ops/v1-lookahead-indexes/README.md)
before starting a release that contains the loader. If interpretation reads a
name the loader did not restore, that attempt is discarded; Interpret never
publishes output from partial state.

Ingest throughput can be tuned at process startup for both `run` and `redo`:

| Environment variable | CLI option | Default | Allowed values |
| --- | --- | --- | --- |
| `BIGNAME_INGEST_BLOCKS_PER_BATCH` | `--ingest-blocks-per-batch` | 256 | 1–4096 |
| `BIGNAME_INGEST_RPC_BATCH_SIZE` | `--ingest-rpc-batch-size` | 32 | 1–256 |
| `BIGNAME_INGEST_RPC_MAX_IN_FLIGHT` | `--ingest-rpc-max-in-flight` | 8 | 1–32 |
| `BIGNAME_INGEST_RPC_LOG_FILTER_POSITION_LIMIT` | `--ingest-rpc-log-filter-position-limit` | 500 | 1 or more |

The block limit applies to normal RPC Ingest and the shared window used by
Ingest redo. Normal Coinbase SQL keeps its 1024-block window; normal direct-Reth
and Live keep their existing block limits. RPC request settings apply to the
shared Ingest/Live engine, including Coinbase's companion RPC. They do not tune
the separate verification provider or API requests. CLI options override the
environment; invalid limits fail configuration before database startup.

RPC batch size counts JSON-RPC calls within one HTTP request; a value of 1 sends
standalone calls. The in-flight limit is shared across HTTP requests to each
provider instance, including range-log queries, retries and batch fallbacks.
It is not a process-wide limit across different chains/providers. All header,
source-boundary and reorg checks still run, regardless of window size.

The filter position limit is the most addresses, or the most values for one
topic, that one `eth_getLogs` filter may list. Some hosted providers refuse a
filter that lists more than their own cap. Ingest splits a longer list across
several queries, run one after another, and merges their answers. Splitting
changes no result, but watching many contracts multiplies the `eth_getLogs`
calls. A provider with no per-position cap can take a high value to avoid split
queries. The verification provider always splits at the default of 500.

A provider's refusal of a filter over its cap is a transient error. Ingest
retries it with the usual provider backoff, and the runner restarts Ingest
when those retries run out, so the refusal never stops the chain. A provider
whose cap is below the configured limit refuses every attempt, and Ingest
makes no progress. Repeated `retrying transient JSON-RPC request` warnings
whose `reason` field is `filter_position_cap` mean the limit is too high for
that provider: lower it.

Some hosted providers answer `null` for a receipt or transaction they hold when
many batches run at once. Ingest asks for each selected receipt or transaction
that came back `null` again, without the rest of the window, up to three times
with a 250 ms, 500 ms and 1 s pause, before it fails the window as a transient
error. A result still `null` after that is treated as the transaction leaving
the chain, as before. `phase_runner_ingest_provider_null_results_total` counts
every `null` answer Ingest accepted, including re-requests ([monitoring
runbook](runbooks/pipeline-monitoring.md#ingest-rpc-traffic)); if it keeps
climbing, lower the batch size or the in-flight limit.

For a first historical-ingest comparison, set these in the server Compose env
file, or export them when launching `phase-runner` directly:

```dotenv
BIGNAME_INGEST_BLOCKS_PER_BATCH=1024
BIGNAME_INGEST_RPC_BATCH_SIZE=128
BIGNAME_INGEST_RPC_MAX_IN_FLIGHT=8
```

Confirm the RPC endpoint accepts that batch width, then compare throughput,
request failures, memory and batch duration against the defaults. Larger windows
reduce per-window work and commits, but still fetch and verify every block.
They retain more data, extend transactions and increase work retried after a
failure. The settings do not impose a log-count or memory-byte cap, and the
provider's per-response log limit is not an aggregate memory budget. Normal
finalized-history log prefetch remains 10000 blocks; redo does not use it.
Changes require a runner restart, but no schema migration or redo of completed
history. Reset to 256 / 32 / 8 to restore the default tuning.

`BIGNAME_INTERPRET_BLOCKS_PER_BATCH` (`--interpret-blocks-per-batch`) sets how
many canonical blocks one Interpret [batch](glossary.md#batch-grid) reads,
interprets and publishes in one transaction. It defaults to 500 and must be at
least 1. It is the operator's control over Interpret memory per batch: the
lookahead loader has no row or byte limit of its own, so a batch in which very
many registrations fall due or very many names change loads all of their
history, and a smaller batch holds fewer of them at once. Names that fall due at
one block timestamp cannot be split across batches. The setting must not change
stored output or the interpreter content hash, so it can be changed between runs
without a redo.

A one-shot `phase-runner redo --phase interpret` or `--phase all` can instead
size each Interpret redo batch with
[`--interpret-adaptive`](development.md#adaptive-interpret-batches). The planner
adds whole canonical blocks until the next block would pass a raw log count or an
estimated raw input size, and a block over either target runs alone. Without the
flag the fixed 500-block batch is unchanged. A `--interpret-blocks-per-batch` or
`BIGNAME_INTERPRET_BLOCKS_PER_BATCH` value set by the operator also caps the
adaptive block span. The supervised `run` does not accept the flag. Inside a redo
it applies only to batches Interpret runs in redo mode, so a Normal Interpret run
in the same process keeps fixed batches. Like the batch length, it does not
change stored output or the interpreter content hash.

The input estimate is not a memory limit. The lookahead loader also restores the prior
history of every name a batch touches or that falls due within its time span, and
the estimate does not count that history. A long sparse batch can therefore
restore far more than its raw logs suggest.

`BIGNAME_INTERPRET_LOOKAHEAD_STATEMENT_TIMEOUT_SECS`
(`--interpret-lookahead-statement-timeout-secs`) sets a PostgreSQL
`statement_timeout`, in seconds, on the lookahead loader's read transaction. It
defaults to 0, which sets no timeout, so a legitimately large batch is never
killed by default. With a value set, a read that exceeds it fails the batch with
a database error and the runner retries the same batch; use it only to surface a
bad query plan, and prefer a smaller batch when a batch is simply large.

`BIGNAME_PHASE_RUNNER_METRICS_BIND_ADDR` configures the Prometheus listener for
a directly launched runner and defaults to `127.0.0.1:9465`. The server Compose
file fixes the container listener at `0.0.0.0:9465` and publishes it on host
loopback by default; `BIGNAME_PHASE_RUNNER_METRICS_HOST` and
`BIGNAME_PHASE_RUNNER_METRICS_PORT` change only that Compose port mapping. The
redo command deliberately ignores that runner variable: its separate
`BIGNAME_PHASE_RUNNER_REDO_METRICS_BIND_ADDR` defaults to the ephemeral
`127.0.0.1:0`. Its info-level startup event records the selected port; set
`RUST_LOG=info` to display it. Set the redo variable or pass
`--metrics-bind-addr` when a stable, unique repair target will be scraped. Each
listener serves `GET /metrics`. Every five seconds it reads phase progress,
heartbeats, verification, unfinished repair work, and the published chain head
from the runner-owned tables. It also reports an in-process heartbeat for the
runner loop of each supervised chain or the active one-shot repair chain, plus
the process-start timestamp used to detect repeated restarts.
It does not write metric state to PostgreSQL. Missing block positions and phase
heartbeats are exported as `-1`, rather than being silently omitted. See the
[pipeline monitoring runbook](runbooks/pipeline-monitoring.md) for the checked-in
Prometheus rules and Grafana dashboard.

`BIGNAME_PHASE_RUNNER_HEARTBEAT_STALE_AFTER_SECS` is exported for the checked-in
phase and runner-loop heartbeat alerts. It defaults to 900 seconds. Set it
above the slowest healthy batch or inter-phase transition observed in the
deployment: heartbeats record completed work opportunities between batches,
not proof that a long batch is still executing. Rebuild batches during a
planned [re-derivation boundary](glossary.md#re-derivation-boundary) have
historically exceeded eight minutes, so calibrate this threshold before the
full source re-walk rather than after its first false page. The alerts then
require the configured age to remain exceeded for another two minutes before
paging.

Point both database URLs at the writer primary. Never point the verification
URL at a replica, standby, physical basebackup clone, or a pooler that can route
it to one. Physical copies retain the system identifier, database OID, and
database name, so a lagging copy can pass the identity check and then cause a
spurious fatal mismatch because recent stored rows are absent. A logical
restore has a new identity: repoint both URLs to its primary together so both
connections observe that new identity. A mixed old/restored pair fails the
startup check, as intended.

Provision the login after `phase-runner init-schema` (substitute the database,
role, and secret through the normal secret-management path):

```sql
CREATE ROLE bigname_verify
    LOGIN PASSWORD '<secret>'
    NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION NOBYPASSRLS;
REVOKE CREATE ON DATABASE bigname FROM PUBLIC;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
GRANT CONNECT ON DATABASE bigname TO bigname_verify;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO bigname_verify;
GRANT USAGE ON SCHEMA bigname_phase TO bigname_verify;
GRANT SELECT ON ALL TABLES IN SCHEMA bigname_phase TO bigname_verify;
```

The role provisioning is an operational database grant, not schema-v2
schema-migration authority. Reapply and revalidate the SELECT grant after every
approved phase-schema rebuild or additive schema-migration that creates a
table. In particular, after applying the attestation-audit schema-migration for
the [manifest-authority marker](glossary.md#manifest-authority-marker), run the
`GRANT SELECT ON ALL TABLES` statement again before
starting the runner. Stop every old phase-runner and one-shot redo process
before applying that schema-migration, and keep them stopped until the new
binary is ready. An old binary recognizes the marker prefix but does not bind
its boolean attestation to the new generation token or write the durable audit
row. PostgreSQL does not extend an earlier
all-tables grant to tables created later. Do not reuse the writer credential in
the verification URL:
setting a writer session's default transaction to read-only does not remove
that role's write authority, and startup rejects it.

The phase runner accepts each
`BIGNAME_PHASE_RUNNER_SOURCES` entry in the form
`CHAIN:KEY:KIND:SEED_BASIS:START_BLOCK[:ROLE]=URL_ENV`; omission of `ROLE` defaults to `both`. Role tokens are exact: use `verification-only`, not `verification_only`; source-kind normalization does not apply to roles. The named
environment variable contains the provider URL. Under the ratified contract,
before Ingest can make its first provider write, the runner persists each
[intake-capable source](glossary.md#source-role)'s cursor row with its kind, seed basis,
and start block and with empty progress fields. On every chain, changing a
source's normalized kind after that row exists is a data-integrity error checked
before Ingest runs. Case-only changes, surrounding whitespace, and
hyphen/underscore spelling changes are equivalent. Before a runnable Ingest
phase contacts a provider, each row's seed basis and start block must also match
the runtime source. A restart that skips an already-completed Ingest phase still
requires every configured intake-capable source's persisted key, kind, seed basis, and start
block to match, and the configured intake-capable source-key set must exactly match the persisted cursor keys. Standalone Interpret and Project redo require the complete intake-capable descriptor set and perform that exact-key check without contacting ingest providers; in an `all` redo, Ingest performs the check before Interpret replays. Any change to a persisted identity field—source key,
normalized kind, seed basis, or start block—requires an explicitly reviewed
reset that removes the cursor and every durable Ingest output that may have come
from the source, followed by a [full source
re-walk](glossary.md#re-derivation-boundary); never relabel the row in place.
Changing only the provider endpoint is allowed because endpoints are not part
of persisted source identity and will not trigger the runtime reset guard.

### RPC chain check

Before `run` opens its database, before `redo` writes anything, and before
`source-transport` connects, every RPC endpoint the runner is given must show
that it serves the chain it is configured for. That covers each `BIGNAME_PHASE_RUNNER_SOURCES`
entry with an RPC kind, whatever its role, and each
`BIGNAME_PHASE_RUNNER_HYDRATION_RPC_URLS` entry; hydration URLs are checked and
reported under the source key `hydration`. A configured source may also use
that key; only its own endpoint's observation is recorded on its ingest cursor.
Only a source whose endpoint is a well-formed URL with a host for another
scheme, such as a fixture placeholder, is skipped; a malformed endpoint, or a
bare `host:port` without `http://`, refuses the start. Replay and rebuild never
hydrate, so `redo` checks no hydration URL, and a Project redo reads no source provider, so it checks
nothing. An Interpret redo checks its sources, because its discovery repair can
run Ingest. The endpoint must answer `eth_chainId` with the chain's EIP-155 id
and, in the default `full` mode, return block 0; a wrong chain id is refused
before block 0 is asked for. On `ethereum-mainnet` and `ethereum-sepolia` block 0's hash
must be that chain's genesis hash (`crates/domain/src/chain_identity.rs`);
`base-mainnet` has no pinned genesis hash, so it is checked by chain id plus a
readable block 0. A chain slug with no known chain id is refused. A mismatch
exits with code 1 and one error log naming the chain, source key, expected
and observed chain id, the expected genesis hash where one is pinned, and the
observed genesis hash when block 0 was read. An endpoint that cannot be read,
including one that still does not answer after the provider's usual retries,
also exits with code 1, and its error log names the chain, source key and the
error only. Neither log, nor the retry warnings before it, carries the URL's
path, key or query; an HTTP error is logged by its status only and a JSON-RPC
error by its code and that code's standard meaning, such as `-32601 (method not
found; provider message omitted)`, without the provider's response body or error
message, which can echo them.

`BIGNAME_PHASE_RUNNER_RPC_CHAIN_CHECK=chain-id-only` skips the block 0 read,
for a local node that runs a production chain id on its own genesis, such as
the end-to-end suite's Anvil chains. There is no mode that skips the check.

Ingest, Live, Verify and `source-transport` readers repeat the check before their
first request, again once five minutes have passed, and before any request on
an HTTP client rebuilt after a timeout, including a retry. On `base-mainnet`,
which has no pinned genesis hash, Ingest and Live hold each recheck to the
genesis hash the startup check observed and the cursor recorded, so an endpoint
that moves to another network with the same chain id is refused rather than
accepted on any readable block 0. A Verify reference there has no cursor, so
its rechecks are held to the hash it reported at this start: a reference that
moves mid-run is refused, but one repointed between starts is checked only for
the chain id and a readable block 0. A mismatch then stops
that chain with a configuration error, which is not retried. On an Ingest or
Live source it also sets `phase_runner_rpc_chain_mismatch` (see the
[monitoring runbook](runbooks/pipeline-monitoring.md#alerts)). The runner stays
up after a mismatch found while running, so Prometheus scrapes that gauge. A
Verify reference that fails pages through `BignamePhaseFailed`. Hydration URLs are
checked at startup only.

The API runs the same check on every `BIGNAME_API_CHAIN_RPC_URLS` endpoint at
startup, in the mode `BIGNAME_API_RPC_CHAIN_CHECK` sets. An endpoint that
answers and fails the check refuses the start. One that gives no JSON-RPC answer
counts as not reached: the connection fails, the request times out, or the
response is something else, such as a plain HTTP error. It logs a warning, and
the API starts. The API then repeats the check before each verified lookup and
each `/v1/status` network-head refresh on that chain until the endpoint passes
once. All records of a lookup share one check. Until then:

- An endpoint that still gives no JSON-RPC answer fails lookups as any
  unreachable endpoint does.
- An endpoint that serves another chain, or returns no readable chain id or no
  readable block 0 in `full` mode, answers no lookup. A JSON-RPC error answer,
  such as a rate limit, counts as unreadable. Verified records are `stale`, and
  a verified primary name returns `409 stale`.
- `network_head_status` is `unavailable`, so a chain that would be `ready` has
  `status` `degraded`. Each refresh logs a warning whose `chain_check_error`
  gives the reason the check is still open, such as the expected and observed
  chain ids or a failed request, and never the URL.

An endpoint that passes, at startup or later, is not checked again while the API
runs.

Each intake cursor records the chain id its endpoint reported and, once checked
in `full` mode, its genesis hash (`ingest_cursors.verified_chain_id` and
`verified_genesis_hash`). A later start whose endpoint reports another chain
id, or another genesis hash when both are known, is refused as a
data-integrity error before any phase runs, or, when another start created the
cursor after this start's check, when Ingest, Live or Verify next starts, before
the phase runs or reads from its endpoints (a Verify redo may already have built
its reference provider, which reads nothing until then). These columns are not source
identity: a cursor created before them fills them in on its next start, and
moving a source to another node on the same chain stays allowed.

Each chain must have exactly one block-provider intake source that Live follows; the Coinbase SQL historical source is not a block provider.
Adding a second such source is not failover configuration: before configuring
it, define how Live selects one source, because after the Ingest handoff
Interpret fails closed rather than choosing between sources.

**Endpoint-rotation gate:** never reuse an endpoint that served intake during
the retained walk as `verification-only`, even under a different key. The
stronger level covers only facts retained since the last full source re-walk
under the current endpoint-and-role configuration. A former intake endpoint
requires the reviewed affected-chain reset and full source re-walk before it can
serve as the independent reference; current endpoint inequality is not a
substitute. Record and review endpoint-rotation history outside the database,
because phase-runner does not persist it.

Retained raw facts, chain lineage, or header-audit rows block initialization of
any missing configured source row. Lineage and header rows can remain after a
range with no watched transactions, receipts, or logs, and none of this output
identifies its provider. The runner therefore cannot distinguish a safe source
addition from replacement of the source that supplied it. The
[verification-mismatch repair](#verification-mismatch-repair) section describes
the state that a reviewed repair must cover, but it is not an executable reset
authorization. For the Issue #411 source-role transition, only the
[owner-ratified rollout gate](#owner-ratified-sepolia-source-role-rollout), its
applicable reviewed reset and preservation procedure, and the owner-approved
rollback and restoration plan authorize the reset. An ordinary redo is not that
reset.
Capacity, retry, and polling controls use the
`BIGNAME_PHASE_RUNNER_*` names exposed by `phase-runner --help`.
For that rollout, [source roles](glossary.md#source-role) are `intake`, `verification-only`, and `both`; omission defaults to `both`. Only intake-capable keys receive cursors or Ingest/Live requests, and only verification-only sources earn `cross_checked` or `node_checked`; `both` falls back to `quick_synced`. The runner rejects dRPC endpoints with the same parsed URL identity and reth paths that share the configured datadir or any provider-opened storage root (`db`, `static_files`, or `rocksdb`) by filesystem device and inode, without exposing either value. This catches symlink and bind-mount aliases; a missing or inaccessible root falls back individually to canonical or lexical spelling identity. Intake-membership changes require reset. Stronger levels are downgraded after provider-trusted revalidation, while `quick_synced` is not auto-upgraded.
Sepolia's from-zero sources for the Issue #411 rollout are `ethereum-sepolia:sepolia-intake:drpc:ethereum_head:0:intake=SEPOLIA_INTAKE_RPC_URL` and `ethereum-sepolia:sepolia-verify:drpc:ethereum_head:0:verification-only=SEPOLIA_VERIFY_RPC_URL`.
A deployment never sets `BIGNAME_DEV_ALLOW_SEPOLIA_START`, which admits another start for local development only.
The server Compose file forwards `ETHEREUM_INTAKE_RPC_URL`, the optional
`RETH_DATA_DIR` source and the
hydration URL map. Its reth overlay (`docker-compose.reth-db.yml`) builds the
[direct reader's mount contract](reth-db-reader.md#mount-contract) at the same
container path: a separate writable host directory (`RETH_READER_DIR`) as the
wrapper at `RETH_DATA_DIR`, the node's `db`, `static_files` and `rocksdb`
directories read-only inside it, and the node's existing `db/mdbx.lck` file
writable. A single read-only bind of the datadir does not work: the reader must
update the MDBX lock file, and Reth creates a temporary RocksDB directory beside
`rocksdb`. The overlay also requires `RETH_READER_USER` (the numeric user that
owns the node's lock file) and `RETH_NODE_PID_NAMESPACE` (the node's PID
namespace), and accepts `RETH_NETWORK_NAME` for a node whose Docker network is
not `eth-archive-node_default`. Add any differently named provider environment variable
to the phase-runner service explicitly; `docker compose --env-file` supplies
interpolation values but does not expose arbitrary variables to a container.
Base intake requires Coinbase history
plus the target-covering dRPC at block `48,428,000`. An optional distinct
verification-only dRPC records `cross_checked` through that seam; without one,
the intake dRPC records `quick_synced`. A moved verification source start or
comparison redo above the seam is rejected before redo state is created. Base
with `reth_db` is also rejected during configuration validation:
the pinned reader uses reth's Ethereum node type and Ethereum transaction and
receipt primitives (upstream: .refs/reth/crates/ethereum/node/src/node.rs:L128 @ reth@189c0df3)
(upstream: .refs/reth/crates/ethereum/primitives/src/lib.rs:L27 @ reth@189c0df3)
(upstream: .refs/reth/crates/ethereum/primitives/src/lib.rs:L51 @ reth@189c0df3). Bigname does not
implement a separate OP Stack transaction and receipt reader.
Base-aware local database verification is tracked by
[issue #433](https://github.com/ensdomains/bigname/issues/433).
In an opt-in reader build, an explicit verification-only Ethereum Mainnet
`reth_db` records `node_checked`; intake-capable reth alone records
`quick_synced`. `ethereum-sepolia` requires exactly one `drpc` or `reth_db`
intake source at block zero. A distinct verification-only dRPC records `cross_checked`;
otherwise Verify records `quick_synced` when the intake cursor matches its
configuration and covers the finalized target. That binding and coverage are
checked when verification completes, and the returned final block-number/hash
marker must equal the frozen target before completion is recorded or Live can
run. A later reorg may orphan the retained cursor tip above that target, but
the stored parent chain must still reach the exact frozen target hash; a fork
at or below the target is rejected. The runner validates this exact Sepolia
source shape before Ingest creates the source cursor or contacts the provider.
The runner always completes a provider-trusted Verify plan before starting Live, including reference-less Base, Ethereum Mainnet, and Sepolia. A Compared Base plan remains paired unless Base is listed in `verify-before-live`; Ethereum-head intake keeps Mainnet and Sepolia serial for either plan shape. For a provider-trusted completed row, Verify
checks the current configuration and target-covering intake cursor against the
completion-time target without changing the recorded extent as Live finality
moves. A generic RPC
kind is not accepted as Base verification authority
because it does not identify the ratified independent provider.
Each completed dRPC comparison batch logs its actual request count, including
transport retries, range-splitting attempts, and target-marker checks. The count
is log-only: `chain_phase_state` does not persist it. At sweep time, copy every
structured `INFO` event with
`message="stored history verification batch matched its reference"` and fields
`chain_id`, `source_key`, `reference_kind`,
`reference_verification_level`, `reported_verification_level`, `from_block`,
`to_block`, and `reference_rpc_request_count` into the durable operational
record alongside the provider's billed volume. If those events are lost, phase
state cannot reconstruct the count. The measured dRPC cost remains a required
D3 cutover input; D1/D7 tooling must close this durable-accounting gap before
automating the evidence capture.
For every configured chain on which canonical-head hydration runs (currently
`ethereum-mainnet`), the supervised `phase-runner run` needs a `CHAIN=HTTP_URL`
entry in `BIGNAME_PHASE_RUNNER_HYDRATION_RPC_URLS`. A missing entry is a fatal
project-phase configuration error. The check runs before any Project batch
publishes, a rebuild after a fingerprint change included, so previously
hydrated values remain intact while the chain is stopped for configuration
repair. The one-shot `phase-runner redo` does not need the entry: its Project
undo and replay read no hydration RPC, and the supervised runner refreshes the
values the replay leaves empty.

Hydration reads run only on a head block, the highest readable block Project
holds, never while it catches up, replays or rebuilds
([follow-only hydration](projections.md#follow-only-hydration)). The endpoint
must therefore answer `eth_call` by block hash at the newest ingested blocks;
it needs no deep historical state for hydration. The runner gives each
hydration request a 5-second connect and 10-second total timeout, and Project
limits the time one block waits for its reads to 30 seconds. An endpoint that fails does not stop
publication. When it does not serve the block, no stored value changes. When
it answers some calls and fails others, a call that fails inside an answered
aggregate clears its own overlay, and a batch that fails as a whole removes no
reverse name and no text value that was still served: the only overlay it can
clear is a text overlay that no longer matched its selector and so was already
not served. See [follow-only hydration](projections.md#follow-only-hydration)
for the outcomes and
[Project family work](runbooks/pipeline-monitoring.md#project-family-work) for
the counters and log lines.

The retained ENS chain set is the union of chains in ENS [name
surfaces](glossary.md#surface-name-surface) and active ENS manifests. Later
`run` and `redo` synchronization allows an empty retained set only when the
incoming [deployment profile](glossary.md#deployment-profile) has zero or one
ENS chain. When retained state exists, exactly one retained ENS chain must equal
the single incoming ENS chain. Every other combination is refused before
manifest versions, contract instances, discovery rules, or normalized
`SourceManifestUpdated` events change. Multi-chain ENS deployment profiles need
an explicit contract change; this guard does not allow them.

Validation and the complete manifest-mutation transaction run on the same
PostgreSQL session that holds the startup advisory lock, so losing that session
also aborts the transaction. Concurrent runners wait and validate against the
manifests installed by the preceding synchronization. Use a separate
database/schema for the other ENS deployment.

Ordinary redo and `recompute-flags` operations do not authorize an in-place ENS
chain switch. Only the explicitly reviewed [full phase-schema replacement
procedure](#replacing-an-initialized-phase-schema) can do so when its documented
preconditions apply.

An empty retained set means that neither ENS name surfaces nor active ENS
manifests supply persisted-chain evidence to this guard. Deprecated ENS
manifests and raw facts without an active ENS manifest or ENS name surface are
outside this startup predicate.

One-shot finite phase work is available through `phase-runner redo` for
`ingest`, `interpret`, `project`, `verify`, and `recompute-flags`.
`--phase all` runs ingest through verify for each selected chain, and
`--all-chains` discovers active manifest chains before dispatching the same
per-chain path. A chain failure stops its remaining phases but does not prevent
later selected chains from running; the command still exits nonzero with the
collected failures. Interpret's effective replay range is handed to Project
through the downstream redo stamp. `--phase all` refuses a chain with any
already-pending redo rather than absorbing that work. If one of its phases
fails, the error lists every pending phase-specific recovery command in
dependency order, including a required Verify redo created by Ingest. The
operator must complete those durable markers before rerunning `--phase all`.
A completed redo restores the phase's pre-redo cursors and lifecycle, except
that a normal phase the redo found running or paused becomes `failed` and must
be resumed. When the restored status is `completed`,
`chain_phase_state.finished_at` is stamped with the redo's completion time, so
it reads as when the phase last completed; a restored `failed` status keeps its
failure time and error.
Verify redo checks its source
and SELECT-only database configuration before phase initialization, locking,
or redo-state publication.
It rechecks only a range inside the recorded verification extent: the range
end cannot exceed the current verify cursor. Each batch is additionally
constrained to finalized lineage. Blocks above the verify cursor are covered
by normal verification resume, never by redo.
Completion restores the pre-redo normal extent. A partial redo keeps the weaker of the retained full-extent level
and the level available from the current source roles, while a redo covering
the full retained extent can establish the current plan's level. An interrupted attempt keeps the normal resumable
redo marker and must be rerun with the same range.
Historical `live` redo is rejected because live follows only the current head.
Live does not advance the finite per-source ingest cursors. Interpret redo
checks each source only through its persisted finite target and separately
requires readable lineage at every height through the effective redo end. That
cursor coverage and lineage prove only the facts selected by the [watch
plan](glossary.md#watch-plan--watched-tuple) active when each block was loaded,
not facts required by a later watch plan.

The [manifest-authority marker](glossary.md#manifest-authority-marker) records
the active authority set's fingerprint.
The interpreter content hash and the manifest-authority fingerprint are independent deploy gates.
The interpreter hash covers inputs that can change
Interpret or Project output, including manifest `[[abi.events]]` declarations;
when it changes, complete the full-history Interpret redo and the stamped
Project redo before deploying the matching API. A new Project-owned table is
such a change: see [child registration events](#child-registration-events-in-name-history).
`read_features` can change the manifest-authority fingerprint while the interpreter content hash remains byte-identical.
On an initialized chain, that authority change still blocks
ordinary derived work until the token-attested Interpret redo and the
downstream stamped Project redo complete, bounded as
[Manifest-authority marker](#manifest-authority-marker) says. If it widened the
watch plan, complete the stamped Ingest redo first.
When the active Ethereum Mainnet `basenames_execution` authority changes,
Ethereum Mainnet follows the rule above and, in addition, the Base Project phase
is invalidated on its own ([cross-chain
exception](manifests.md#discovery-admission)): complete an explicit full-range
Project redo on `base-mainnet` (the runner prints the required range); it needs
no stamp, no attestation token, and no Base Interpret redo, and it does not
appear in the pending-redo listing.
An unchanged interpreter hash therefore does not waive authority-transition re-derivation.

The manifest set has no block, so a manifest change applies at every block of
the redo that adopts it ([manifest change
propagation](manifests.md#manifest-change-propagation)). A change to the
admitted ENSv2 root registry changes every `.eth` name at every block, and the
stamped Project redo recomposes every name from the first ingested block. A
declared `start_block` is a Project [work block](glossary.md#work-block): a
declared resolver is classified again there, even when no event lands on that
block. From that block it takes `read_features` from the declaration. An ENSv2
resolver proxy declared under a role other than `public_resolver_v2` or
`ensv1_mirror_resolver` takes them instead from the `resolver_implementations`
entry that matches its latest upgrade.

Admit a planned contract before it goes live. Sync its manifest while its
declared `start_block`, its first event and the first event that names its
address all lie above the published head, so its first effect lands above
every block already derived. Its own address watches then start above the
published head too, and manifest synchronization stamps no Ingest redo for a
[watch-plan](glossary.md#watch-plan--watched-tuple) widening that starts above
it. Other widenings in the same change are judged on their own:

- A watch whose declaration has no `start_block` compiles from block zero and
  stamps one. That covers a family-wide event, a resolver implementation, a
  root or a contract declared without a start. An all-emitter event always
  does.
- A widened ENSv2 registry announcement rule is stamped from its start or from
  the earliest retained `RegistryCreated` log, whichever is lower, so it can
  stamp one below the published head.
- A widened resolver discovery rule, or a widened registry announcement rule
  of another family, that starts at or below the published head makes manifest
  synchronization refuse the change.

### Manifest-authority marker

A manifest sync whose authority change keeps the interpreter content hash
records the marker, and the token-attested Interpret redo that discharges it
starts at the change's first effect where the runner can bound it. The runner
compares the manifest set the owned key families were last published under,
which the [family marker](glossary.md#family-marker) records, with the set
active at the published head. The first effect is the earliest of:

- the first retained log that matches a watch the change adds
- the first retained log that matches a watch the change removes, or that a
  watch starting later matched below its new start
- the first retained log that an address the change declares, moves or removes
  emitted
- the first discovery edge to or from an instance of such an address
- for a changed discovery rule, the persisted floor of each address its
  from-role declares, and the first edge of the rule's kind that address
  produced, live or closed. These addresses are the rule's edge sources. The
  catalog can also apply a rule to a discovered emitter that has no role. No
  manifest has that shape today.
- the declared `start_block` of every changed declaration or discovery rule, on
  either side of the change. A declaration without a start reads as block zero.

The redo runs from that block, or from a lower pending Interpret stamp such as
the one an Ingest redo leaves, or from the start of an open Project redo.
Interpret's engine resets and rewrites only from that start, so its rows below
it stay as they are. A
completed Interpret redo leaves that Project redo open until Project publishes
it, so a sync between the two halves still redoes what the first one changed.
It never runs below the first ingested block. When
no first effect lies at or below the published head, as for a contract admitted
before it goes live, the redo replays the head block alone. Run the same full
range command the fence error prints. The runner narrows it, and a requested
start above the first effect is refused with the full range and the block the
redo runs from. The stamped Project redo then runs from the Interpret redo's
start, or from Project's head when that is lower.

The redo keeps the full range, and the refusal says why after "because", when:

- the owned key families were last published under another interpreter content
  hash, or, for the Project redo only, another projection content hash
- the change edits a manifest of the ENSv2 root or registry family, whose
  declarations stored rows of every name read
- the change edits the `ens_v2_migration_l1` manifest other than by adding an
  address or moving one, as the next paragraph describes
- an address such a migration change adds or moves emitted a retained log
  below its declared `start_block`, or a retained factory `ProxyDeployed` or
  registry `LabelRegistered` log below that start names it as `sender`
- the change edits `universal_resolver_implementations` or
  `correlation_addresses`, which Interpret reads at every block
- the marker records no change of the published set, as when manifest sync
  repaired an address floor
- the family marker records no published set, as on a fresh corpus or after a
  cold restore.

An `ens_v2_migration_l1` change is bounded when the manifest stays active and
only its `[[contracts]]` entries differ. Each role whose entries differ either
gains an entry it did not declare before, or moves its one entry to another
address. Each added or moved entry has `proxy_kind = "none"`, and its role emits
none of the family's `[[abi.events]]`. Every other field must be equal. So must
the compiled watch plan, apart from the watches of the added and moved
addresses. Every reader of the family's declarations reads one at or above its
`start_block`, or where the declared contract already existed, so the redo runs
from the lowest start on either side. For an addition that is the new start.
For a move it is the lower of the two starts, normally the old one. Removing a
declaration, or editing one in place, keeps the full range. That includes a
`start_block` edit of an unchanged address.

The bound assumes each changed `start_block` is the contract's deployment block.
Interpret reads the locked migration controller as the `sender` of a factory
`ProxyDeployed` log, and both migration controllers as the `sender` of a
registry `LabelRegistered` log, by address alone. The first-effect scan cannot
search that field. A changed address that emitted a retained log below its
declared start shows the assumption is wrong, so the redo keeps the full range.
For a changed controller, on each side of a move, the redo also reads the
retained logs below that start whose `sender` topic is the controller's
address: the declared `verifiable_factory`'s `ProxyDeployed` logs for the locked
controller, and the `LabelRegistered` logs of the registry family's current
`registry` declarations for both. Each topic's position comes from the event's
indexed inputs in its manifest's `[[abi.events]]`. A hit keeps the full range,
and the refusal names the log's block.

The stamped Project redo undoes to the bound and replays from it while the bound
lies inside the [family undo journal](glossary.md#family-undo-journal). Once
the chain publishes finalized and safe blocks, each publication prunes the
journal to 256 blocks below the block it publishes, or to the finalized or safe
block when that is lower. A deeper bound makes the Project redo clear its
families and rebuild them, which costs as much as a full-range Project redo.
The Interpret redo stays bounded either way.

Retiring a family that matches events from every emitter, such as
`ens_v1_resolver_l1`, finds its first matched log near the family's start, so
it is a full pair in practice. The bound applies only while the interpreter
content hash is unchanged. A new
family file that declares `[[abi.events]]` changes that hash and still takes
the full Interpret and Project pair. A changed ENSv2 root registry reaches no
full resync only when it is admitted in a release that already pays that pair.
The Base Project redo that an Ethereum Mainnet `basenames_execution` change
requires stays the full range. A Base Interpret redo in the same sync still
starts at the first effect of the Base change, because Base Interpret does not
read `basenames_execution`.

Manifest synchronization records a [manifest-authority
marker](glossary.md#manifest-authority-marker) when its authority changes. Every
Interpret redo that would discharge that marker uses this operator flow:

1. If the change widened the watch plan, complete the [mandatory historical
   fetch for the affected
   range](manifests.md#mandatory-historical-fetch-after-watch-plan-widening).
   Otherwise, confirm that the change widened nothing.
2. Copy the invalidation token printed by the fence error and re-run the redo
   with `--attest-watch-set-coverage <token>`. For a multi-chain redo, repeat
   `--attest-watch-set-coverage <chain>=<token>` for each affected chain.

When the runner narrows the redo, it logs
`interpret redo on chain <chain> requested A..=B but runs C..=D` and names the
manifest change's first effect. A manifest sync is refused while any phase
lock of the chain is held, so it cannot land inside a running redo. A rerun after an interruption restarts the same audited
range with the same token. A sync between attempts mints a new token, the old
one is refused, and the next attempt computes the first effect again over both
changes. A crash after the Interpret redo completes leaves the stamped Project
range, so run that Project redo as recorded. An interrupted Project redo
resumes when repeated with the recorded range the runner printed, or under the
supervisor. A wider repeat runs the wider range: extra work, no wrong data.

Without the flag, the redo fails closed. With it, the runner logs an error-level
structured event from an immutable audit row containing the chain, phase, redo
range, authority fingerprint, invalidation token, runner instance ID, and
attestation time. The audit row is committed in the same transaction that
begins the marker-discharging redo and is unique for that chain, phase, and
invalidation generation. A restart re-emits it only after the locked begin
matches and commits the same active redo; rerunning the same token-valued
command is valid only for that active, audited redo. If a binary upgrade
changes the [interpreter content hash](glossary.md#interpreter-content-hash)
while that redo is interrupted, rerun the full range the fence error prints
with the same token. Interpret then runs the whole requested range, not the
audited start, because the rows below that start were derived under the prior
hash. The audit row keeps the range it attested, and the run covers at least
that range. The locked begin keeps the audit association but discards progress
written under the prior hash. Later interruptions under the new hash resume the
widened range. The locked
begin rejects a stale token, including one from an earlier transition to the
same authority. Manifest synchronization detects manifest-authored watch-plan
widening over retained Ingest coverage and stamps the exact required Ingest
range. Normal phase execution stops and prints the `ingest` redo chain, phase,
and range command prefix plus an instruction to append configured sources; it
never performs the potentially expensive historical fetch automatically.
Complete that command before the attested Interpret redo.
Until it completes, the runner also refuses the start of any explicit
Interpret, Project, or recompute-flags redo and repeats the required Ingest
command prefix and source instruction. Supplying
`--attest-watch-set-coverage` does not override this refusal: the attestation
describes retained-fact coverage, while the durable Ingest stamp records an
uncompleted historical-fetch obligation.
Narrowing, a same-set sync, and a newly admitted chain with no Ingest coverage
do not stamp Ingest. The attestation remains the operator's responsibility for
the whole authority transition. Do not edit cursors. An interpreter content hash
rotation with neither a current manifest-authority marker nor an active audited
redo remains flagless. When a full-history Interpret redo for an interpreter
content hash rotation starts at the finite ingest bounds after Live has
advanced, the runner extends Interpret
through its recorded head and stamps Project with the range its hash
adoption requires: from the first ingested block to the Ingest handoff or
Project's own recorded head, whichever is higher. That is the Interpret range
unless a crash between the two phases' live-cycle advances left Project one
block behind, in which case it ends at Project's head; when Project stood below
the handoff it still reaches the handoff. While upstream discovery repair has
installed required Ingest work, completed Ingest bounds are unavailable and the
stamp falls back to Project's head; the runner refuses Project until the repair
and the Interpret replay after it complete, and that replay widens the stamp.
Run or resume the stamped Project range exactly as recorded. Project hash adoption uses its
recorded head rather than narrowing the stamp to the older ingest handoff, and
an interrupted attempt keeps the live-extended range. When that interruption
belongs to an attested Interpret redo from the prior interpreter content hash,
restart the same audited range with its token; the range restarts from its
beginning rather than resuming the cursor written under the prior interpreter
content hash. A Project redo the prior binary started and left unfinished is
likewise invalid under the new hash and would otherwise block the new Interpret redo:
the Interpret redo that starts the new hash supersedes it in its own start
transaction, restoring the Project row as a finished redo would, provided no
runner holds the Project lock, and its completion stamps the Project redo
again. A Project redo whose row records the running binary's hash still
blocks a new Interpret redo.

The first manifest sync under the binary that adds `_bigname_compiled_watch`
rewrites every stored active payload. For every chain with existing derived
output, that rewrite mints a manifest-authority marker. Schedule the resulting
mandatory full attested Interpret redo across the already-derived fleet at the
planned walk-from-zero re-derivation boundary. A fresh or partially initialized
chain with no derived output receives no marker and derives normally; do not
supply an attestation for it. This rollout does not cause a spurious Ingest
refetch: when the prior payload lacks the compiled field, watch comparison
compiles that side from the same TOML under this binary. Once that snapshot
exists, a later binary-policy widening is detectable.

The binary that adds the manifest namespace to stored family-emitter entries
likewise enriches legacy `_bigname_compiled_watch` payloads from their enclosing
manifest. On chains with derived output, that payload rewrite mints a
manifest-authority marker and requires the same full attested Interpret redo
and downstream Project redo even when the TOML is unchanged. It stamps no
Ingest redo when namespace enrichment reveals no actual watch-plan widening.

`recompute-flags` recalculates label and name-surface normalization metadata
under the current normalizer through Interpret. It holds the Project lock while
finalizing metadata and recording any required replay, but does not run Project
or refresh primary names. Names that remain active or remain shadow complete
without replay. Names that cross between active and shadow are reported and
merged atomically into the ordinary Interpret and Project redo markers; only
that replay path may create or retract their bindings. Complete the stamped
redo before treating the changed visibility as published family state. On
completion the command writes one JSON object to standard output with the
same-class and transition counts plus every stamped phase range; this report
does not depend on `RUST_LOG`.

A normalizer-version bump (a change to the `ENS_NORMALIZER_VERSION` constant)
changes both content hashes, and a recompute waits until Interpret has adopted the
new one. Finish an interrupted recompute before you install such a release,
because the new binary refuses to resume it. All chains share their labels, so
complete each step on every chain before you begin the next step. Stop the
supervisor before every redo command:

1. Run the full-range Interpret redo that the runner asks for. It stops at the
   first [stale label flag](#stale-label-flags).
2. Run `recompute-flags` over the chain's full retained range
   (`--from-block`/`--to-block` are required and a bounded range skips labels
   whose only selection arm is range-scoped).
3. Finish the Interpret redo by steps 3 to 5 of
   [Stale label flags](#stale-label-flags).
4. Run a full-range Project redo. An earlier one can have stored names before
   another chain's recompute changed a label in them.

This is the same full-range redo the
[rainbow-table import](storage.md#rainbow-table-preimage-import) requires:
label verdicts gate what Project composes into served names, and a verdict flip
on a label with no name surface stamps no redo of its own. Only surface
visibility-class transitions stamp replay, so the full-range redo also carries
surface-less verdict changes into served names.

An interrupted recompute resumes its durable Interpret marker over the same
range. A reorg or a required Ingest redo can ask for blocks to be derived again
while a recompute is running or interrupted. The marker then covers both ranges
and stays a recompute, which derives nothing again itself. A rewind can widen
such a request while the runner can still resume the recompute. Without a
request, a `phase-runner rewind` below Interpret's cursor is refused until the
recompute completes. To recover:

1. After a reorg to a shorter chain, or such a rewind, the recorded range can
   end above the published head. A recompute is refused there with
   "is not readable". Start the supervisor first: Live fetches the missing
   blocks, then the chain stops and prints the command of the next step.
2. Rerun `recompute-flags` over the recorded range. An ordinary Interpret redo
   is refused until it completes.
3. The completed recompute records a required Interpret redo over that whole
   range and lists it under `stamped_redo_ranges`.
4. The next supervisor start runs that redo and the Project redo after it. An
   operator can also run it with `--phase interpret`.

An unrelated ordinary Project redo remains pending and unchanged unless a
visibility transition expands its demanded range. There is no preliminary
Project refresh or separate handoff marker. Recompute and bounded Project
redo/rebuild require no hydration RPC; current values are refreshed by later
Project Follow work, whose RPC configuration is
`BIGNAME_PHASE_RUNNER_HYDRATION_RPC_URLS` (or
`--hydration-rpc CHAIN=HTTP_URL`). `phase-runner rewind` moves the
published latest marker to an exact stored readable ancestor and uses normal
head publication to orphan the suffix, clear affected divergence observations,
and stamp downstream redo. It
[refuses while an unfinished Ingest or Interpret redo](chain-intake.md#redo-and-rewind)
would be left ending above the readable head, and prints the command that
finishes that redo, if there is one. It also refuses while Project has not completed and would
keep Live from fetching the rewound blocks again. If the rewind makes the end of
an uncompleted required Ingest redo unreadable, the next supervised run first uses Live intake
to publish the winning suffix and then repeats the pending command prefix and
source instruction. When
finite Ingest was interrupted before it recorded a handoff, that recovery-only
Live pass anchors at the published readable ancestor.

`phase-runner inspect block-canonicality`, `stored-lineage`, and `raw-events`
provide the three read-only bounded schema-v2 operator windows. They do not
expose API routes. No drift, cache, execution-trace, or watch-plan inspection
surface is ported to the phase runner.

Before these schema-v2 operator commands are first used, run
`phase-runner init-schema` once. The phase runner owns the `bigname_phase`
namespace in that database. Head publication atomically marks phase lineage
orphaned, clears affected resolution-divergence observations, and stamps
downstream redo within that namespace.

### Stale label flags

Interpret stops at a label or name whose normalization flag is stale. A bounded
recompute can leave such a flag: it skips a label that only an earlier block
showed, and a replaced block can show it again. A new normalizer version makes
every stored flag stale.

The error asks for `recompute-flags` and stays in the Interpret row's
`last_error`. It lists what Interpret stopped at as
`conflicting batch rows [<row>=<id>, ...]`, where an id is a label hash or a name
id.

All chains share their labels. A recompute finds a label on the chain, and at the
block, that observed it last. That can be another chain than the one that
stopped.

Stop the supervisor before every redo command in these steps, also after it has
stopped at this chain. It can still be running the other chains, and a redo
command first synchronizes the manifests, which needs the phase locks of all
chains.

1. Look up every listed id:

   ```sql
   SELECT labelhash AS id, provenance ->> 'chain_id' AS chain,
          provenance ->> 'block_number' AS block, normalized_under_version AS verdict
   FROM bigname_phase.label_preimages WHERE labelhash IN ('<id>')
   UNION ALL
   SELECT logical_name_id, chain_id, block_number::text, NULL
   FROM bigname_phase.name_surfaces WHERE logical_name_id IN ('<id>');
   ```

2. On every chain in the result, run `recompute-flags` over a range that holds its
   blocks. On a chain where an Interpret redo stopped at a stale flag, the range
   also has to cover that redo. A row without a chain comes from the
   [rainbow-table import](storage.md#rainbow-table-preimage-import). For that one,
   any range that Interpret has completed will do, on any chain.
3. Start the supervisor. It resumes a normal Interpret run, and it runs a required
   Interpret redo by itself.
4. The supervisor does not run an Interpret redo that an operator began, or one
   that needs an attestation. If the start stops at such a redo, read its range:

   ```sql
   SELECT redo_from_block_number, redo_to_block_number
   FROM bigname_phase.chain_phase_state
   WHERE chain_id = '<chain>' AND phase_name = 'interpret' AND redo_in_progress;
   ```

   Rerun the Interpret redo over exactly that range. If the runner asks for
   `--attest-watch-set-coverage`, add the token that it prints. Then start the
   supervisor again.
5. The error lists the ids of one batch, so the next attempt can stop at others.
   Repeat steps 1 to 4 until no chain stops at a flag.
6. Run the query of step 1 again for all ids. Where a label's verdict changed,
   names that Project has stored on any chain can keep the old one. Run one
   full-range Project redo on every chain then.

If no chain has completed an Interpret batch yet, `label_preimages` holds imported
rows only. Delete them with `DELETE FROM bigname_phase.label_preimages;` and run
the import again.

A recompute that covers a stopped Interpret redo takes the redo over. When it
completes, it records a required Interpret redo over its own range. That redo
replays from the first block of the range to Interpret's cursor. After a recompute
over the full retained range that is a full replay.

The runner refuses a recompute while other work on that chain has to come first.
Finish that work, and then run the recompute again:

- Ingest is not completed. Start the supervisor, which completes Ingest or prints
  the command that does.
- The range ends above the published head, as it can after a rewind. Start the
  supervisor. Live fetches the missing blocks, and the chain stops at the flag
  again.
- Another recompute was interrupted. Rerun it over exactly the range that the
  refusal names.
- An Interpret redo is unfinished that did not stop at a stale flag. The refusal
  prints its command.
- Interpret or Project records a manifest change or another content hash. The
  refusal names the redo that adopts it. Project does not count where a stale flag
  stopped Interpret or a recompute was interrupted, because Project waits for
  Interpret then.

## Verification mismatch repair

A [stored-history verification](glossary.md#stored-history-verification)
mismatch stops only the affected chain. Against an independent RPC reference
the runner fetches the same batch once more before stopping, so a single
`verification reference mismatch; fetching the same batch once more` warning
followed by normal progress needs no action; the chain stops only when the
second comparison also mismatches, and that stop is not retried. Against a
local Reth reference the first mismatch stops the chain.
`chain_phase_state.last_error` on the `verify` row records the block number,
field, stored value, and reference value. If verification was paired with live
follow, the `live` row records the same stop reason. The other configured chain
continues.

Treat the mismatch as a data-integrity incident. Preserve the recorded context
for diagnosis. Then wipe the affected chain's schema-v2 data, including its
`chain_phase_state` and `ingest_cursors` rows, ingest it again from the
configured sources, rebuild interpretation and projections, and rerun
verification from an empty verify cursor. Do not edit immutable raw rows in
place and do not mark the phase complete manually. A raw-data-only wipe is
unsafe: normal verification resumes at one block above its last successful
cursor and does not re-verify the re-ingested prefix below that cursor. If an
approved repair procedure intentionally preserves phase state, run verify redo
from the durable ingest start through the retained verified extent (the current
verify cursor). That range satisfies the full-extent condition and records the
current plan's level again. Normal verification resume then covers
the re-ingested blocks above the cursor. A mismatch in the first-ever verify
batch leaves no recorded verification extent, so no verify redo range is
expressible and a full phase-state reset is the only repair. Under the
state-preserving alternative, a failed verify redo retains its marker and is
resumed by rerunning the same redo command after repair. After a full
phase-state reset, rerun the normal pipeline instead.

## Surviving services

The API uses one `bigname_phase` request pool plus a reserved readiness
connection. `/v1/status`, snapshot selection,
[verified lookup](glossary.md#verified-lookup), and all projection reads use
phase relations. The `/v1/status` phase-runner heartbeat
threshold uses `BIGNAME_API_PHASE_HEARTBEAT_MAX_AGE_SECS` (60 seconds by
default). `BIGNAME_API_PUBLICATION_LAG_TOLERANCE_BLOCKS` (one block by default,
negative values refused at startup) sets how many blocks the family publication
may trail the stored head and still be served, beside the status thresholds
`BIGNAME_API_STATUS_MAX_BLOCK_LAG` and `BIGNAME_API_STATUS_MAX_LAG_SECS`. It is
one count for every chain, so the same value covers six times as much time on a
12-second chain as on a 2-second one. Set above the status thresholds, it lets
`/v1/status` report `stale` while the API still serves. Same-chain verified
record and primary-name calls run at the publication's block, and Basenames
calls at the Ethereum position the projected name carries, so verified answers
keep serving through the same lag. Every API path reads only, including verified records, automatic
live fallback, primary names with an omitted `source`, and diagnostics, with
one exception: the [label candidates](#api-label-candidates) below, the API's
only write.
`BIGNAME_API_DATABASE_URL` may point at a primary or a physical streaming hot
standby with the reviewed schema installed. Logical replicas are not supported:
lookup authority checks compare PostgreSQL manifest row versions, which physical
replication preserves. This does not change the phase runner's separate
verification-database requirement: that URL must still point at the writer's
same database, as described above.

The API starts a fresh repeatable-read, read-only transaction after provider
calls and revalidates the captured family publication, canonical positions and
manifest authority without row or advisory locks. Changed state keeps the
existing stale rejection; a standby replay conflict also refuses the answer.
API requests do not create, refresh or clear the diagnostic
[resolution divergence ledger](glossary.md#resolution-divergence-ledger), even
when connected to a writable primary. Existing observations remain available to
operators and may still be retired by Project or reorg handling. No serving
path reads them.

<a id="api-label-candidates"></a>
The API's first and only write path is the label candidate. A name request
whose plain label hashes to a labelhash the response serves as its placeholder
proves that label's text, and the response shows it
([name inputs](api-v1.md#name-inputs)). After the response is complete, the API
inserts each such `(labelhash, label)` pair into `bigname_phase.ens_names` on
its own connection, with conflicts ignored and a one-second statement timeout.
No serving path reads `ens_names`. Only
`phase-runner label-preimages import-ens-rainbow` reads it, and the import
proof-checks every row ([storage](storage.md#rainbow-table-preimage-import)).
So a write changes no served answer until the operator runs the import.

The write is best effort and never delays or fails a response. On a hot
standby, or for a role without `INSERT` on the table, the database refuses it.
The API then serves exactly as before and counts each refusal. It logs one
warning for the first refusal of each kind, and a warning at each doubling of
the count of other failures. A refused label is offered again by a later
request, within the same bounds, so a grant applied to a running API takes
effect without a restart. An API that always reads from a hot standby can set
`BIGNAME_API_LABEL_STAGING_PER_SECOND=0` to skip those attempts. The counter is `label_candidate_writes_total`, by `outcome`:
`staged`, `duplicate`, `throttled`, `denied`, `read_only`, `disabled`, or
`failed`. These settings bound the writes of one process:

- `BIGNAME_API_LABEL_STAGING_PER_SECOND`: writes a second, 10 by default. Zero
  stages nothing, and responses still show proven labels.
- `BIGNAME_API_LABEL_STAGING_BURST`: the writes allowed at once after a quiet
  period, 20 by default.
- `BIGNAME_API_LABEL_STAGING_MAX_IN_FLIGHT`: concurrent writes, 2 by default.
- `BIGNAME_API_LABEL_STAGING_MAX_LABELS`: labelhashes the process remembers as
  staged, so it writes each label once, 65,536 by default.

The API role needs `USAGE` on `bigname_phase`, `SELECT` on the serving relations
below, `EXECUTE` only on the fixed read-only snapshot guard below, and `INSERT`
on `bigname_phase.ens_names` for the label candidates. The snapshot guard is a
fixed-`search_path`, security-definer function owned by the schema owner. Its
installer revokes default `PUBLIC` execution. Do not grant the API role
`CREATE` on `bigname_phase` or `public`, any other write on an application
relation, or execution of the retained diagnostic ledger writer. The
nine-argument boolean core is private to the schema owner and must not be
granted to the API role.

API startup tolerates a wholly absent phase schema so `/v1/status` can return
its empty, `degraded` response. Once the phase schema exists, startup checks
every phase-schema relation, function, and type its serving paths read:
relations by name and `SELECT` privilege, the snapshot guard by exact signature
and `EXECUTE` privilege, and the `canonicality_state` type. If an object or its
required privilege is unavailable, the API refuses to start and its diagnostic
names every unavailable identity. Startup does not check the `INSERT` on
`ens_names`: the API serves without it. The child listing tables only warn:
without their `SELECT` the API starts and only the routes that read them fail
(see [the child listing family and its counts](#the-child-listing-family-and-its-counts)).

After the phase schema exists, the schema owner provisions the dedicated login
with these privileges (substitute
database, role, and secret through the normal secret-management path):

```sql
CREATE ROLE bigname_api
    LOGIN PASSWORD '<secret>'
    NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION NOBYPASSRLS;
GRANT CONNECT ON DATABASE bigname TO bigname_api;
GRANT USAGE ON SCHEMA bigname_phase TO bigname_api;
GRANT SELECT ON TABLE
    bigname_phase.chain_heads,
    bigname_phase.chain_header_audit,
    bigname_phase.chain_lineage,
    bigname_phase.chain_phase_state,
    bigname_phase.project_family_marker,
    bigname_phase.service_heartbeats,
    bigname_phase.normalized_events,
    bigname_phase.migration_event_associations,
    bigname_phase.child_registration_events,
    bigname_phase.label_preimages,
    bigname_phase.discovery_edges,
    bigname_phase.migration_discovery_associations,
    bigname_phase.name_surfaces,
    bigname_phase.name_search_documents,
    bigname_phase.name_search_postings,
    bigname_phase.resources,
    bigname_phase.surface_bindings,
    bigname_phase.token_lineages,
    bigname_phase.manifest_versions,
    bigname_phase.manifest_contract_instances,
    bigname_phase.contract_instance_addresses,
    bigname_phase.project_family_undo,
    bigname_phase.project_repair_record,
    bigname_phase.project_name_state,
    bigname_phase.project_binding_candidate,
    bigname_phase.project_lifecycle_key_state,
    bigname_phase.project_lifecycle_triple_summary,
    bigname_phase.project_lifecycle_association,
    bigname_phase.project_lifecycle_event,
    bigname_phase.project_child_registration_state,
    bigname_phase.project_wrapper_state,
    bigname_phase.project_registry_node_state,
    bigname_phase.project_registry_owner_event,
    bigname_phase.project_registry_binding_observation,
    bigname_phase.project_resolver_classification,
    bigname_phase.project_registry_pointer,
    bigname_phase.project_resource_pointer,
    bigname_phase.project_named_resource_pointer,
    bigname_phase.project_universal_resolver_proxy,
    bigname_phase.project_node_record_partition,
    bigname_phase.project_node_record_value,
    bigname_phase.project_record_id_value,
    bigname_phase.project_resolver_link,
    bigname_phase.project_grant,
    bigname_phase.project_resource_admin_aggregate,
    bigname_phase.project_account_approval,
    bigname_phase.project_ens_v2_entry_owner,
    bigname_phase.project_ens_v2_registry_parent,
    bigname_phase.project_child_edge_candidate,
    bigname_phase.project_parent_subregistry,
    bigname_phase.project_child_listing,
    bigname_phase.project_child_listing_count,
    bigname_phase.project_reverse_tuple,
    bigname_phase.project_reverse_node_claim,
    bigname_phase.project_claim_normalization,
    bigname_phase.project_address_name_fold,
    bigname_phase.project_address_controller_candidate,
    bigname_phase.project_address_name_index,
    bigname_phase.project_address_listing,
    bigname_phase.project_address_history_anchor,
    bigname_phase.project_history_source,
    bigname_phase.project_history_source_edge,
    bigname_phase.project_history_catalogue_marker,
    bigname_phase.project_event_count,
    bigname_phase.project_address_record_node_index,
    bigname_phase.project_address_record_id_index,
    bigname_phase.project_name_history,
    bigname_phase.project_name_summary,
    bigname_phase.project_lookup_name,
    bigname_phase.project_lookup_relation,
    bigname_phase.project_lookup_inventory,
    bigname_phase.project_lookup_record
TO bigname_api;
GRANT EXECUTE ON FUNCTION bigname_phase.revalidate_resolution_lookup_state_read_only(
    text, bigint, text, jsonb, jsonb, uuid, text, text
) TO bigname_api;
GRANT INSERT ON TABLE bigname_phase.ens_names TO bigname_api;
```

For an existing API role, the schema owner applies the `INSERT` grant on
`bigname_phase.ens_names` on the primary before serving the first API image
that stages label candidates. An image that runs without it serves exactly as
before and counts every candidate `denied`.

<a id="address-history-catalogue-role-upgrade"></a>
For an existing API role, after applying
`20261005170000_project_address_history_catalogue.sql`, the schema owner must apply these
additional SELECT grants before serving the new API binary. On a serving standby, wait for
the schema-migration and grants applied on the primary to replay there. The API startup check
refuses to start if any of the four catalogue relations is absent or unreadable. The list also
carries the four stored-family tables the API reads. Each is created by its own
schema-migration, which must be applied first:

- `project_child_listing` and `project_child_listing_count`, from
  `20261103120000_project_child_listing.sql`. Without the grant the API starts and logs one
  `WARN`, and the subnames and registry labels pages and `include=counts` answer
  `internal_error` (see [the child listing family](#the-child-listing-family-and-its-counts)).
- `project_address_listing`, from `20261104140000_project_address_listing.sql`. The startup
  check refuses to start without it (see [the address listing family](#the-address-listing-family)).
- `project_event_count`, from `20261104130000_project_event_count.sql`. The startup check does
  not require it (see [serving the stored event counts](#serving-the-stored-event-counts)).

```sql
GRANT SELECT ON TABLE
    bigname_phase.project_address_history_anchor,
    bigname_phase.project_history_source,
    bigname_phase.project_history_source_edge,
    bigname_phase.project_history_catalogue_marker,
    bigname_phase.project_child_listing,
    bigname_phase.project_child_listing_count,
    bigname_phase.project_address_listing,
    bigname_phase.project_event_count
TO bigname_api;
```

For an existing deployment, apply
`20260930100000_read_only_lookup_guard.sql` on the primary, wait for it to replay
on any serving standby, and grant the fixed read-only function above before
restarting the API. Existing eight-argument and writer-function grants remain
on upgrade for non-API callers; remove them specifically from the API role once
all API instances use the read-only build:

```sql
REVOKE EXECUTE ON FUNCTION bigname_phase.revalidate_resolution_lookup_state(
    text, bigint, text, jsonb, jsonb, uuid, text, text
) FROM bigname_api;
REVOKE EXECUTE ON FUNCTION bigname_phase.revalidate_resolution_lookup_state(
    text, bigint, text, jsonb, jsonb, uuid, text, text, boolean
) FROM bigname_api;
REVOKE EXECUTE ON FUNCTION bigname_phase.write_resolution_divergence(
    uuid, text, text, text, bigint, text, jsonb, text, text, text,
    text, jsonb, jsonb, boolean
) FROM bigname_api;
```

The existing non-API writer remains compatible. An older API build needs those
old grants restored and a writable primary if rolled back; it cannot serve
verified lookups on a standby. This schema-migration and API change do not alter
the interpreter content hash or require a projection rebuild.

This role cannot read raw facts, the divergence table, or unrelated operational
tables directly. Its discovery-state reads are
`contract_instance_addresses`, `discovery_edges` and
`migration_discovery_associations`: the registry overview and labels routes use
declared address intervals to recognize registry contracts at the selected
block, and the family child reader (`crates/storage/src/families/topology/children.rs`)
checks a migrated parent's migration registry against its readable
`registry_announcement` edge and `migration_registry_creation` association. The
same reader takes child labels from `label_preimages`. The grant is SELECT-only
and does not admit discovery writes.
Reapply these explicit relation and function grants after a reviewed
phase-schema replacement; do not use ownership
or schema-wide write grants as a shortcut.

The `project_*` tables are the [owned key families](glossary.md#owned-key-family)
the API composes names, records, permissions, resolver collections and primary
claims from, together with their [family marker](glossary.md#family-marker),
undo journal and repair record. Snapshot selection, the verified lookup and its
guard, and `/v1/status` read the marker. `discovery_edges`, `label_preimages`
and `migration_discovery_associations` are on the list because the family
children reader joins them. Startup (`crates/storage/src/api_preflight.rs`)
refuses a role that cannot read any of them.

`migration_event_associations` is on the list because
`GET /v1/diagnostics/events` selects the ENSv1→ENSv2 migration correlation rows
for its candidate payload; the public `GET /v1/events` path shares the same
loader but does not select from that table. The row set is Interpret
coordination state rather than a projection, so the grant is deliberately
read-only and does not widen the API's write boundary. A database provisioned
without it serves every other route and fails only that one, with a permission
error rather than an empty payload.

### Replacing an initialized phase schema

The current installer cannot upgrade a nonempty `bigname_phase` schema. When a
reviewed versioned schema-migration cannot preserve an existing initialized
database, the cutover requires an offline replacement and full pipeline walk:
This procedure is not used for
`20260814130000_surface_binding_authority_arm.sql`; that shared boundary must
preserve sequence-assigned manifest IDs and instead uses the targeted binding
reset in the production runbook.

1. Build `phase-runner` and `bigname-api` from the same commit. Stop the
   phase runner and every API process that can open the phase schema, and retain
   a database backup.
2. As the phase-schema owner, move the old namespace aside and create the empty
   target expected by the installer:

   ```sql
   BEGIN;
   ALTER SCHEMA bigname_phase RENAME TO bigname_phase_pre_c2;
   CREATE SCHEMA bigname_phase AUTHORIZATION <phase_owner>;
   COMMIT;
   ```

3. Run `sqlx migrate run --source migrations --database-url
   "$BIGNAME_DATABASE_URL"` from the deployed commit while the replacement
   namespace is empty, then run the new binary's `phase-runner init-schema`
   with the same database URL. This order lets an append-numbered schema-migration
   record its version when its phase table is absent before the fresh baseline
   creates the current table shape. Reapply the verification-role `USAGE`/`SELECT`
   grants and the exact API-role relation/function grant block above; schema
   rename and replacement do not carry those grants to the new namespace.
4. Run the configured `phase-runner run` from each admitted source's historical
   start through the current head. Wait for ingest, interpretation, projection,
   and stored-history verification to complete and for live follow to catch up.
   Do not copy phase tables from `bigname_phase_pre_c2` into the new schema.
5. Validate the rebuilt projections and grants, deploy the same-commit API, and
   only then retire the archived schema under the normal backup-retention
   policy.

The expected cost is one complete historical ingest-through-verification walk,
the associated provider traffic and projection work, and temporary storage for
both schemas. The v2 lookup writer is not admitted before this cutover, so the
old [resolution divergence ledger](glossary.md#resolution-divergence-ledger) is
expected to contain no rows and nothing from it is copied. After cutover,
ledger rows are not reconstructable from raw facts: once any row exists, a
future schema upgrade must use a separately reviewed schema-migration or lossless
export/import mechanism rather than this replacement procedure.
Schema-migration `20260831120000_retire_direct_divergences_for_null_resolver.sql` is
such an additive upgrade: it preserves the populated ledger and marks
already-active observations stale where the current ENS Mainnet exact resolver
is null. The trigger it installed went with the old exact-name table; Project now
retires those observations in the family publication transaction
([storage](storage.md#verified-lookup-storage)).

The project-at-head guard also binds the API's compiled interpreter content
hash. `bigname-api` and `phase-runner` must therefore come from the same commit.
After any interpreter content hash rotation, deploy the new phase runner and
finish its required re-walk before deploying the matching API; deploying the
API first makes all v2 snapshot-selected reads return `409 stale` until the new
project generation is published. This includes indexed reads because snapshot
selection itself requires the matching project publication before any
projection row is admitted.

The [complete-group](glossary.md#complete-group) ENSv1→ENSv2 activation is such a walk gate. Its manifest
profiles and generated watch plans do not change, so no historical fetch or
manifest-authority attestation is introduced. Deploy the new phase runner,
complete the retained-range Interpret redo under the new interpreter content
hash, and run the stamped Project range. Only after that Project range publishes
may the matching API be deployed. A Sepolia name with facts on both ENSv1 and ENSv2
and no proof follows the chain per name
([ADR 0007](adrs/0007-follow-the-chain-ens-authority.md)) and never blocks
publication. The connected
wrapped and locked publication prerequisite is recorded in
[PR #852](https://github.com/ensdomains/bigname/pull/852).
An interrupted walk resumes only from its existing exact phase
[redo-marker scope](glossary.md#redo-marker-scope). Interpret separately
validates the normalized arm-wide replay preimage, keeps its named replacement
binding closed, and reopens only the other matching bindings in that authority
arm. An activated boundary reopens only the ENSv1 bindings it closed at its
recorded predecessor position.
Activation does not create, infer, widen, or relax the phase marker or that
replay evidence.

Configure
`BIGNAME_API_CHAIN_RPC_URLS` for status and verified lookup as described in the
API docs. Verified ENS reads (`source=verified` and `source=auto` on
`/v1/names/{name}/records`, `/v1/lookup`, and ENS/60 verification on
`/v1/addresses/{address}/primary-name`) execute against the Ethereum L1 of the
deployment profile the API serves, so an API in front of a `manifests/sepolia`
projection needs an `ethereum-sepolia=<https url>` entry (an API in front of
`manifests/mainnet` needs `ethereum-mainnet=`). Without that entry the verified
routes fail closed with `409 stale` and `GET /v1/namespaces/ens` reports
`verified_records` and `verified_primary_name` as `unsupported` with
`unsupported_reason=execution_provider_not_configured` for chain `11155111`;
with it, both report `full`. The Sepolia entrypoint is the checked-in active
`manifests/sepolia/ethereum/ens/ens_execution/v3.toml`, which the normal
manifest sync installs. The request pool uses `BIGNAME_DATABASE_MAX_CONNECTIONS`; together
with the reserved readiness connection and the cancel connection described
below, one API process holds at most `BIGNAME_DATABASE_MAX_CONNECTIONS + 2`
PostgreSQL connections. The server can briefly hold one more session per
cancel that went unanswered, as described below. A current-state collection
request holds one request-pool connection while its read snapshot is open.

Before either pool hands out an idle connection, the API asks the server in one
statement whether the session is still inside a transaction. That statement
takes the place of the empty ping the database driver sends otherwise. A request
dropped while its `BEGIN` was in flight, as when its client disconnects, can
return its connection with that transaction still open. The API rolls such a
transaction back, logs a warning that it did, and then hands the connection out.
A connection the server has already ended is closed and replaced. After a
server restart this happens once per pooled connection and logs at info. A
request's shared read snapshot that still meets such a transaction when it pins
its isolation level rolls it back, logs the same warning and starts again once,
rather than failing with `500`.

Each API connection also sets `idle_in_transaction_session_timeout` to
`BIGNAME_API_REQUEST_TIMEOUT_MS` plus 5 seconds. A request never holds a
transaction past its deadline, so the server only ends a session whose
transaction was left open and that no request has taken again. The API logs a
warning with SQLSTATE `25P03` when it then replaces that connection. A
transaction left open holds its locks and, after a snapshot pin, its snapshot.
On a hot standby either can hold up WAL replay that conflicts with it, until the
standby cancels the session. The request timeout may be at most 2147478647 ms,
so that this setting stays within PostgreSQL's limit.

A request can be dropped while its statement still runs: its client
disconnects, or `BIGNAME_API_REQUEST_TIMEOUT_MS` passes and the API answers
`408`. The database driver gives that connection back to the pool only once
the statement ends, so without a cancel the statement and the connection would
stay taken until `BIGNAME_API_DB_STATEMENT_TIMEOUT_MS`. A request's read
snapshot that is dropped before it ends therefore cancels its statement with
`pg_cancel_backend`, sent through one more connection, `bigname-api-cancel`.
That connection opens on the first cancel and closes after ten idle minutes.
The cancel goes out before the request's connection returns to the pool, so it
cannot reach another request's statement. A cancelled statement costs its
connection, which the pool replaces on the next acquire. A cancel that reaches a
backend between statements, as for a request that answered without its commit,
is ignored. The cancel waits at most one second for its connection. Past that,
or on an error, the API logs a warning and the statement runs to its end, as it
would without the cancel. Once a cancel is sent, the request's connection
stays out of the pool until the server answers, since the cancel could
otherwise reach the next request on that connection. The cancel connection's
own `statement_timeout` of 5 seconds bounds that wait while the server answers.
A server that never answers, as on a dead socket, holds it for at most 20
seconds. The API then closes the request's connection and the cancel connection
rather than reuse them, since the server could still run the cancel later. No
request uses the closed connection's session again, and the session ends once
its statement does, so a late cancel reaches no other request, unless the OS has
given that pid to a new API backend in the meantime. Closing
the connection needs the pool connection itself, which the database driver's
transaction type does not expose, so a request's read snapshot runs its
transaction through the driver's own transaction calls on a connection it holds
(`crates/storage/src/read_db/owned_transaction.rs`). That copy follows sqlx-core
0.8.6, and a test fails when the locked sqlx-core version changes, so an upgrade
re-checks it. The cancel needs no privilege beyond the API role's own, and it
works on a hot standby.

The server's sessions can therefore briefly exceed the connections the API
holds. A closed connection's session ends only when its statement ends or
reaches its own `statement_timeout`, and that statement had already run for the
20 seconds the cancel waited. The cancel pool has one connection, so only one
cancel can wait on its reply at a time. Every other read dropped meanwhile
times out waiting for the cancel connection, sends nothing, and returns its
connection as usual. Outside a server stall, at most one such lingering session
exists at a time, and only briefly. During a stall that outlasts the 20
seconds, they add one per 20 seconds until the server recovers, and by then the
server is already not answering.

### Database connection budget

`BIGNAME_DATABASE_MAX_CONNECTIONS` is an API-only setting. The phase runner does
not read it; it derives its own pools from the number of configured chains, so
the two services must be budgeted separately.

For `C` configured chains, one phase-runner process opens at most:

| Pool | Size | Where |
| --- | --- | --- |
| Phase pool | `max(2C, 4)` | `apps/phase-runner/src/main.rs`, `RunnerDatabase::connect` in the `Run` arm |
| Verification pool | `max(C, 1)` | `apps/phase-runner/src/main.rs`, `VerificationDatabase::connect` in the `Run` arm |
| Advisory phase locks, peak | `3C` | see below |

Each lock is a dedicated connection outside both pools, because it holds a
session-scoped `pg_try_advisory_lock` (`PhaseLock::acquire`, `apps/phase-runner/src/phase_lock.rs`).
How many are held at once depends on where the chain is in its cycle, and the
budget has to cover the peak, not the common case:

| Situation | Locks per chain | Where |
| --- | --- | --- |
| Serial path: Verify runs before Live (`verify_before_live`) | `1` | `PhaseRunner::run_chain`, `apps/phase-runner/src/runner_chain.rs` |
| Combined path: Verify and Live polled concurrently, each holding its own lock | `2` | `apps/phase-runner/src/runner_live_follow.rs` |
| Post-Live discovery repair: a Verify fence, then an Ingest fence inside it, then one phase lock inside that | `3` | `runner_live_follow.rs:70`, `:112`, `:143` |
| `rewind` (separate operator process): the four writer-phase locks, no Verify lock | `4`, plus its own pool | `rewind::acquire_writer_locks`, `apps/phase-runner/src/rewind.rs`; `RunnerDatabase::connect` in the `Rewind` arm |

A fence is an ordinary phase lock on that phase's name, so it excludes the
phase itself rather than adding to it — the post-Live Verify fence waits for the
paired Verify to release before it is granted. Catch-up and the spine phases run
one after another and never hold two of their own locks at once.

So budget `max(2C, 4) + max(C, 1) + 3C` for the running service: a one-chain
deployment peaks at `4 + 1 + 3 = 8` connections and settles at `6` or `7`
depending on the path; three chains peak at `6 + 3 + 9 = 18`. A start that
finds phases recorded against chains no longer configured takes one lock at a
time to close them out (`settle_unconfigured_phases`, `apps/phase-runner/src/runner_chain.rs`) and does
not raise the peak.

`phase-runner rewind` is not part of that figure: it is a separate process
with its own pool of up to `2` connections (`RunnerDatabase::connect` in the `Rewind` arm)
that takes the Ingest, Interpret, Project, and Live locks for one chain and
never the Verify lock (`rewind::acquire_writer_locks`, `apps/phase-runner/src/rewind.rs`). It therefore
succeeds while the supervised runner is alive whenever that chain is not in a
writer phase — during its serial Verify phase, for instance — so the two
processes can hold connections at the same time. Either stop the supervised
runner before a rewind, or budget `6` more connections for the duration:
`14` for one chain, `24` for three. A rewind against a chain whose writer
phase is running fails on the held lock rather than waiting.

`phase-runner redo` is likewise a separate, and potentially long-running,
process: a writer pool of up to `4` (`RunnerDatabase::connect` in the `Redo` arm), a
verifier pool of `1` opened at start whenever the requested redo includes
Verify (`VerificationDatabase::connect` under `phase.requires_verify()`), and up to two locks at once — the Project
lock is held while the Interpret phase runs beneath it
(`run_recompute_interpret_with_project_lock`, `apps/phase-runner/src/runner_operator_redo.rs`), and every phase run
takes its own lock (`PhaseRunner::run_phase`, `apps/phase-runner/src/runner.rs`). The advisory locks
let a Verify-only redo run beside a supervised runner that is running Live. The
command synchronizes the manifests first and is refused if any phase lock of the
chain is held at that moment, so beside a runner it may have to be repeated. A
redo of Ingest, Interpret, Project, flag recomputation or all phases is refused
with `LockHeld` while a runner holds the Live lock and the `live` row reads
`running` or `paused`. It is refused the same way while a process runs another
phase that it cannot run beside, such as Verify for an Ingest redo. Either
stop the supervised runner before an explicit redo, or budget `7` more for its
duration.

Stopping the supervised runner first is the safe order. The Live lock refusal
has one gap. A supervisor whose Live lock connection dropped leaves the `live`
row `running` with the lock free until it retries. A redo started in that gap
runs, and the Live batch already in flight can still write for up to one live
poll interval, one second by default. Its head publication can commit later
than that when its connection stalls. A publication that replaces readable
blocks stamps a reorg repair on a running Interpret, Project or Verify redo.
An Ingest redo is not stamped. When the stamp leaves the redo's range as it
was, the redo fails and stays in progress with the repair in place. A Project
redo at completion can be an exception. The redo fails in one of two ways:

- `redo attempt superseded; progress not recorded`, at a progress write. This
  error names no command.
- `was overtaken before it completed`, at completion. This error names the
  command to rerun, or says that no command applies.

[Table ownership](storage.md#table-ownership) says what to run after each, by
phase, and what the supervisor does next. It also covers the Project rule and
a stamp that widens the redo's range.

The advisory locks do **not** serialize explicit processes against each other:
they only prevent the same phase from running twice on the same chain. A
Verify-only redo holds the Verify lock alone
(`redo_phase_only`, `apps/phase-runner/src/runner_operator_redo.rs`), rewind never takes
Verify, and lock keys are per chain, so a redo and a rewind — or two redos on
different chains — can run at the same time and each brings its own pools and
locks: up to `7` for a redo, `6` for a rewind. Run one explicit process at a
time, which is what the ceiling below assumes, or add each additional
overlapping process to the budget in full.

**The superuser reservation.** The writer login created from `POSTGRES_USER` is
a superuser; `bigname_api` and `bigname_verify` are created `NOSUPERUSER`
(the grant blocks above). PostgreSQL 16 keeps
`superuser_reserved_connections` (default `3`, set explicitly in the compose
files as `POSTGRES_SUPERUSER_RESERVED_CONNECTIONS`) usable by superusers only,
so a non-superuser connection is refused once `max_connections` minus that
reservation is in use — even though the superuser writer pool, its advisory
locks, and a redo or rewind can still connect. A ceiling set exactly to the
service sum therefore starves the API and the verifier first. Count the
reservation in the ceiling rather than relying on it as headroom.

Set the server's own ceiling explicitly with `POSTGRES_MAX_CONNECTIONS` rather
than inheriting the PostgreSQL default, and size it as the sum of:

| Term | Value |
| --- | --- |
| Supervised runner peak | `max(2C, 4) + max(C, 1) + 3C` |
| Explicit maintenance, one process at a time | `7` (a redo; a rewind needs `6`) — add `7` per additional process you intend to overlap |
| Superuser reservation | `superuser_reserved_connections`, `3` by default |
| Administrative headroom | `2` for `psql` and `sqlx migrate` |
| Each API process | `BIGNAME_DATABASE_MAX_CONNECTIONS + 2`, plus at most one lingering session outside a server stall (see the cancel on drop above) |

One chain with one API process at the default pool of `10` and one explicit
process at a time: `8 + 7 + 3 + 2 + 12 = 32`. Three chains: `18 + 7 + 3 + 2 +
12 = 42`. A redo (`7`) and a rewind (`6`) overlapping would need `38` rather than
`32`. The shipped default of `100` clears all of these; the arithmetic
matters when the ceiling is lowered to fit `work_mem`. Then budget it against `work_mem`: a single
backend can hold several `work_mem` allocations at once, so the worst case a
server commits to is roughly `max_connections x work_mem x concurrent sort or
hash nodes`, on top of `shared_buffers`.

## PostgreSQL JIT

Both compose files start PostgreSQL with `jit=off` (`POSTGRES_JIT`, default
`off`). PostgreSQL's just-in-time compiler turns a statement's expressions into
native code before running it when the planner's cost estimate crosses
`jit_above_cost`. That pays off for one long statement over millions of rows.
Bigname's statements are the opposite shape: many short statements, prepared
and re-planned per batch, whose costs the planner overestimates because JSONB
filters, partial expression indexes and temporary tables carry poor statistics.
The estimate crosses the threshold, the statement compiles for tens of
milliseconds to seconds, then touches a few dozen rows. Measured on Sepolia:
one resolver statement took 11.4 s with JIT (about 2,000 compiled functions)
and 19 ms without; the Project test suites went from more than 30 minutes to
their normal length when the test databases turned JIT off (#922).

The setting is server-wide and applies to every chain and every role. It is a
Compose command argument, so changing it means recreating the `postgres`
container with the server Compose definition and environment
(`docker compose --env-file .env.server -f docker-compose.server.yml up -d postgres`),
which restarts every session; stop the phase runner and the API first, as for
any PostgreSQL restart. To
use JIT for one deliberately heavy statement, run `SET LOCAL jit = on` inside
that transaction rather than turning it on globally.

CI keeps JIT on for the API test job on purpose: the API plan tests assert
that a page or count plan stays below the JIT threshold, which is a bound on
the plan's cost, and they can only observe it with JIT enabled. That guard is
independent of the production setting.

## Owner-ratified Sepolia source-role rollout

Do not begin this destructive rollout until the Issue #411 part-2 release
artifact, two distinct endpoint secrets, and an owner-approved rollback and
restoration procedure are available; a binary-only rollback is insufficient.
No narrower per-chain reset procedure is checked in. The only checked-in reset
broad enough to remove complete intake and source-identity state,
[Replacing an initialized phase schema](#replacing-an-initialized-phase-schema),
replaces the entire `bigname_phase` namespace and rebuilds every configured
chain, not Sepolia alone. Its authorization is limited to a reviewed
schema-migration that cannot preserve an initialized namespace; a source-role
transition does not meet that condition. It therefore does not authorize this
rollout, and using it would incorrectly give a nominally single-chain Sepolia
transition whole-schema downtime, all-chain rebuild scope, and public-identity
and audit-preservation obligations. The rollout must stop until part 3 supplies
a reviewed per-chain reset and lossless preservation procedure. Never improvise
a reset, data transfer, or rollback. Once that procedure exists, the
owner-ratified from-zero Sepolia source-role rollout is: stop old runners and
redo processes; deploy the part-2 binary and distinct secrets; configure and
validate `sepolia-intake` as intake and `sepolia-verify` as verification-only;
perform the reviewed per-chain reset; run Ingest through Verify before Live.
Confirm only the intake cursor exists, Verify reaches its frozen target with
`cross_checked`, match logs name `sepolia-verify`, and provider/operator request
accounting shows zero Ingest/Live requests for that key. Do not substitute an
ordinary redo. The required per-chain reset and preservation procedure is
part-3 work.

## Removed operational surfaces

This source tree has no command for the deleted indexer or worker planes,
including:

- old-indexer startup, live polling, or head-following
- persisted `backfill_*` job creation, leasing, advancement, or repair
- normalized-event catch-up, adapter startup synchronization, supersession, or
  coverage recovery
- the Base drop-and-rederive correction
- resolver-profile reconciliation or authority-journal draining
- old raw-code and name-normalization indexer repair commands
- legacy projection replay, hydration, migration, or inspection commands
- persisted legacy execution-cache or trace inspection

The corresponding SQL migrations remain immutable history, followed by the
append-only migration that drops their `public`-schema tables. Existing rows
are not current readiness or replay authority during the planned transition.

## API shutdown

Unix API processes accept Ctrl-C and SIGTERM through the existing Axum graceful
shutdown path. Non-Unix builds retain Ctrl-C only. Accepted signals stop fresh
connections while accepted requests finish within their configured deadlines
(defaults: 30-second request and 25-second SQL timeouts). Signal listener failures are errors, not
accepted shutdown signals. The metrics listener has no new drain guarantee.

Compose uses `BIGNAME_API_STOP_GRACE_MS` for both its stop grace and API startup
validation, defaulting to 45000 (45 seconds). Startup rejects a request timeout
that leaves less than 5000 ms of grace, before database connections or listeners.
For a 60000 ms request timeout, use at least 65000 ms of grace. Direct launches
without this optional budget retain their existing request-timeout behavior.
External stop-timeout overrides must honor the same budget. The API slice is
Part of #641. The phase runner handles SIGTERM as well as SIGINT
(`apps/phase-runner/src/shutdown.rs`), for the supervised run and explicit redo
only, observing the request at the next batch boundary so the batch in flight
commits before the loop exits; Compose sets an explicit `stop_grace_period` on
`phase-runner` (default 120s, `BIGNAME_PHASE_RUNNER_STOP_GRACE_PERIOD`). See the
runbook's [Pause and resume indexing](runbooks/production-docker.md#pause-and-resume-indexing)
for what an expired grace leaves behind. Runner heartbeat, restart, and redo
behaviour under SIGTERM are not separately verified by the container shutdown
job, which drains the API only. Neither slice authorizes production rollout or
completes the issue.

### Switching Sepolia from local RPC to direct Reth reads

This procedure requires a custom image with `phase-runner/reth-db` enabled.
The standard image currently omits the direct reader and its smoke executable.

The direct reader is compiled against Reth v2.5.0 (`crates/ingest/Cargo.toml`) and selects Reth's built-in Sepolia chain specification from the chain id; there is no chain specification to supply and no other Reth version to build against. It refuses to open a datadir whose stored genesis block hash is not Sepolia's, naming both hashes. Run it only against a Reth v2.5.0 node, and test a [bounded read-only sample](reth-db-reader.md#bounded-sample) before pausing ingestion. Supply the [direct-reader mounts](reth-db-reader.md#mount-contract) and one `reth_db` intake descriptor; keep historical state RPC separate. Pause any host automation that would restart or recreate the runner during the change (for example an image auto-update job), gracefully stop the runner, retain the cursor and phase-state evidence, and run the [same-node transport command](chain-intake.md#same-node-sepolia-transport-change), which performs the [source transport](glossary.md#source-transport) change. The command refuses, and changes nothing, when the node has pruned history that Ingest plans to read when it resumes: a direct reader whose retention floor is above block zero is refused while Ingest has catch-up work or an unstarted redo below that floor, because resumed Ingest applies the same [source-floor admission](chain-intake.md#download-range-planning). Once Ingest has handed off to live follow (including a completed extent that is awaiting completed-phase revalidation), the floor is judged where live follow resumes, the block after the highest published block the node still holds, so a node that pruned history below the handoff but retains what live follow needs is admitted. Save its receipt before resuming the existing replay range with the new intake descriptor. Do not reset the database or restart from block zero. The command may be reversed against the same node for rollback; keep the matching runtime/configuration until progress is verified.

The direct-reader container, including one-off smoke and source-transport
commands, must share the Reth node's PID namespace. The reth overlay sets the
phase runner's `pid:` from the required `RETH_NODE_PID_NAMESPACE`; for the
Sepolia deployment that is `container:bigname-sepolia-reth` (the corresponding
Docker option is `--pid=container:bigname-sepolia-reth`), and `host` for a node
that runs directly on the host. MDBX uses
`getpid()` and takes a byte-range lock at that numeric PID in the shared data
file; a writer's exclusive byte lock conflicts with a reader using the same
number. Separate container PID namespaces can therefore make unrelated
processes collide and fail opening with `Resource temporarily unavailable (11)`
(upstream: .refs/reth/crates/storage/libmdbx-rs/mdbx-sys/libmdbx/mdbx.c:L1505 @ reth@189c0df3)
(upstream: .refs/reth/crates/storage/libmdbx-rs/mdbx-sys/libmdbx/mdbx.c:L24855 @ reth@189c0df3)
(upstream: .refs/reth/crates/storage/libmdbx-rs/mdbx-sys/libmdbx/mdbx.c:L24872 @ reth@189c0df3).
Validate the final image entrypoint and PID configuration: overriding the
entrypoint for a successful smoke test can change the process's PID and hide
this collision. Keep the existing read-only data mounts and writable MDBX lock
file; do not disable MDBX locking to work around it.

This build rotates the [interpreter content hash](glossary.md#interpreter-content-hash), for every chain and whether or not direct reads are used: the Reth v2.5.0 update moves the seven Alloy crates the hash fingerprints from 1.5.7 to 1.7.3 in `Cargo.lock` (`crates/content-hash/src/lockfile.rs`), and the Rust 1.98 update edits `crates/interpret/src/recompute.rs`, a hashed source file (`crates/content-hash/src/compute.rs`). An existing deployment must therefore finish the full-history Interpret redo and the Project redo it installs, as [interpretation replay](storage.md#interpretation-replay) requires for any rotation, before the matching API serves; follow the runbook's [planned migration and fingerprint boundary](runbooks/production-docker.md#planned-migration-and-fingerprint-boundary). A full Interpret replay that is already required for another reason discharges this obligation when it runs under the new binary; it must not be bypassed. The source transport change itself neither requires nor performs that redo.

### Child registration events in name history

The build that adds name history's
[`include=child_registrations`](api-v1-routes.md#direct-child-registrations-includechild_registrations)
adds the Project-owned table
[`child_registration_events`](projections.md#child-registration-events) and
changes `crates/project/src`, so it rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every
chain. Schema-migration `20260923150000_child_registration_events.sql` creates
the empty table on an existing phase schema, and `init-schema` installs it on a
fresh one. The table fills only when Project rebuilds, so an existing
deployment applies the schema-migration, reapplies the API role's SELECT grant
above, and finishes the full-history Interpret redo and the Project redo it
installs before the matching API serves, as for any rotation. Until then the
API refuses to serve the new build's snapshots, as described above, so no
request sees an empty table as a complete answer.

### Child registration history ordered by transaction index

The build that orders history rows within a block by transaction index changes
the ordering key of
[`child_registration_events`](projections.md#child-registration-events) from
the event's transaction hash to its transaction index, or -1 when the event has
none. It changes `crates/project/src`, so it rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every
chain. Schema-migration
`20260926120000_child_registration_events_transaction_index_key.sql` converts
an existing table: it drops `child_registration_events_parent_history_idx`,
rewrites every row's `transaction_order_key` from its event in
`normalized_events` by `event_identity` (a row whose event is gone gets -1 and
is never served), changes the column to `bigint` with a `>= -1` check, and
rebuilds the index on the same columns. The column change rewrites the whole
table and, with the index rebuild, holds an exclusive lock on it until the
migration commits, so name history with `include=child_registrations` waits
for it. Apply it in the deployment's planned migration window; its running
time on the Sepolia table has not been measured yet. A fresh schema gets the
new column from `init-schema`, and a rerun on a table that already has the
`bigint` key only resets the column and index comments. The full Project
rebuild the rotation requires rewrites every row again, so the backfill only
keeps the table consistent with the new readers until that rebuild finishes.

### ENSv1 mirror ancestor gate

The build that stops deriving an
[ENSv1 mirror resolver](glossary.md#ensv1-mirror-resolver-ensv1_mirror_resolver)
name through an ancestor's resolver, and reads ENSv1 registry pointers by the
node each event addresses, changes `crates/project/src`, so it rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every
chain. It needs no manifest change, no watch-plan widening and no historical
ingest fetch. An existing deployment prebuilds
`normalized_events_project_v1_pointer_addressed_node_idx` with
[`ops/mirror-pointer-index/install.sql`](../ops/mirror-pointer-index/README.md)
while the old runner is still processing, applies
`20260924120000_normalized_events_project_v1_pointer_addressed_node_idx.sql`,
and finishes the full-history Interpret redo and the Project redo it installs
before the matching API serves, as for any rotation. Names bound to the mirror
whose nearest ENSv1 resolver is an ancestor become unsupported with
`mirrored_resolver_not_projected` when that Project redo publishes; before the
release is recorded, recount the mirror rows by support status and
`provenance.mirror.mirrored_unsupported_reason` at the published Project target,
separating inventory resources from the resources names currently serve, and
check the address-record reads for the withdrawn rows.

### ENSv2 support without a registrar event

The build that serves a selected ENSv2 registration without a registrar event
([architecture](architecture.md#ensv1ensv2-current-authority)) edits
the Project name-authority SQL, so it rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every
chain. It needs no schema-migration, no watch-plan widening and no historical
ingest fetch. It also rewords the notes of the `exact_name_profile` flag in the
Sepolia `ens_v2_registrar_l1` manifest without changing its status. That changes
the Sepolia manifest payload, so manifest synchronization records a
[manifest-authority marker](glossary.md#manifest-authority-marker) for Sepolia and its full-history Interpret redo runs with
`--attest-watch-set-coverage`, attesting that no watch-plan range widened. An
existing deployment finishes that Interpret redo and the Project redo it
installs before the matching API serves, as for any rotation. When the Project
redo publishes on Sepolia, `eth` and `reverse`, the only rows that carried
`ensv2_exact_name_profile_shadow` on 2026-09-24, become supported with no
unsupported reason; their selected authority and projected values do not
change. Before the release is recorded, confirm that no published name still
carries that reason at the published Project target.

### Name-list contains match, created_at sort and authority sets

The build that adds `match=contains` to the `q` of
[`GET /v1/addresses/{address}/names`](api-v1-routes.md#get-v1addressesaddressnames)
and [`GET /v1/names/{name}/subnames`](api-v1-routes.md#get-v1namesnamesubnames),
`sort=created_at` and `authority` sets to address names, changes only API read
paths, but some of those reads live in hashed storage sources:
`crates/storage/src/address_names/query.rs` and the family readers under
`crates/storage/src/families` (`crates/content-hash/src/compute.rs`). It
therefore rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every
chain. It needs no schema-migration, no manifest change and no historical
ingest fetch. An existing deployment runs the new binary for both the phase
runner and the API, and finishes the full-history Interpret redo and the
Project redo it installs before the matching API serves, as for any rotation;
an API upgraded alone refuses the old build's family publication with
`409 stale`. It ships inside the TYR-61 batch, whose single Interpret redo and
Project rebuild discharge this obligation. Once the matching publication is
readable, [current-state collection cursors](api-v1.md#current-state-list-cursors)
continue after their saved positions across the rebuild. While the publication
is unavailable, clients retry with the same cursor. Known legacy cursor layouts
follow the compatibility rules in that contract; the generation change itself
requires no pagination restart.

### Registry label owner filters

The build that adds `owner` and `exclude_owner` to
[`GET /v1/registries/{chain_id}/{address}/labels`](api-v1-routes.md#get-v1registrieschain_idaddresslabels)
stores the owner each name serves in the [name summary](glossary.md#name-summary),
so it needs `20260929170000_project_name_summary_owner.sql`, which adds
`project_name_summary.owner`. On a database without the column it also resets
every owned key family, including `child_registration_events`, with the
[family marker](glossary.md#family-marker), undo journal and repair records, as
the name-summary schema-migration above does, so the next family run rebuilds
them and writes every name's owner; fenced routes answer `409 stale` until that
rebuild finishes. It takes the marker table in `EXCLUSIVE` mode first and holds
it to commit, so a family run cannot create or lock a marker, for a chain with
or without one, between the reset and the new column. A run that starts
meanwhile waits; afterwards it either rebuilds with the column or, if it had
planned against a marker the reset removed, fails its generation check once and
the next run rebuilds. A run already holding its marker delays the
schema-migration until that run's transaction ends. While it runs, API requests
that read the name summary (the subname and label lists) or lock the marker
(verified lookups) wait for it rather than answer `409 stale`, up to the API's
statement and request timeouts, so apply it at a quiet moment. Apply it before starting the release: the family writer
inserts summary rows by column name, so without the column that release's
summaries silently lose their owner and the filtered label reads fail. The
composition that fills it lives in hashed storage sources
(`crates/storage/src/families`), so the build rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) and its first
family run rebuilds the families anyway; the reset adds no second rebuild when
the schema-migration is applied first. It ships inside the TYR-61 batch, whose single Interpret
redo and Project rebuild discharge this; collection cursors continue as
described above.

### Resolver set while registering a wrapped name

The build that keeps a registry resolver write that follows `NameWrapped` in a
wrapped registration transaction on the wrapper resource, instead of moving it
to the registrar resource the NameWrapper holds
([projections](projections.md#records-shared-through-resolver-links)), changes
`crates/adapters/src`, so it rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every
chain. It needs no schema-migration, no manifest change and no historical
ingest fetch. An existing deployment finishes the full-history Interpret redo
and the Project redo it installs before the matching API serves, as for any
rotation. Only that redo corrects names already registered this way: when the
Project redo publishes, a wrapped name whose registration transaction set a
resolver serves its latest resolver state rather than none, including any later
change or clear. Before the release is recorded, confirm that both redos
adopted the new hash, then compare Sepolia `taytems.eth` (registered at block
4052977) with `source=verified` at the same published block: the resolver and
the record values must agree.

### Retired resolver alias path

The build that stops interpreting the 2026-06-29 ENSv2 resolver `AliasChanged`
event ([upstream](upstream.md)) removes it from the ENSv2 resolver adapter and
the Project topology family, so it changes `crates/adapters/src` and hashed
Project and storage sources and rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every
chain. It needs `20261001100000_retire_resolver_alias_families.sql`, which drops
`project_name_alias` and `project_resolver_alias`. No admitted manifest declares
`AliasChanged`, so both are expected to be empty, but a database whose families
were built from retained June-generation events can hold rows; the
schema-migration refuses to drop a table that still has rows, so census any
such rows and decide whether to retire them before retrying. It needs no
manifest change and no historical ingest fetch.

This is a coordinated release with the old API and phase-runner supervisor
stopped, not a rolling migration: the old Project and API still read and write
both tables, and the old API preflight requires them. Follow the
[planned migration procedure](runbooks/production-docker.md#planned-migration-and-fingerprint-boundary),
steps 4 to 8: apply the schema-migration, then run the new build's
full-history Interpret redo and the matching full-history Project redo on every
configured chain whose hash rotates, then check that each chain's family
publication carries the new hash and that `/v1/status` reports ready before
serving. When it ships with the
[resolver set while registering a wrapped name](#resolver-set-while-registering-a-wrapped-name)
release, that release's single Interpret redo and Project redo discharge this
rotation too. An API upgraded alone refuses the old build's family publication
with `409 stale`. After the drop, rolling back only the binary fails, because
the old API preflight requires both tables: roll the schema back together with
it, or run forward.

No served value changes except the removed fields: the resolver overview no
longer reports an `aliases` section, `/aliases` answers like any unknown route,
lookup topology has no `alias` field, and the `set_alias` and
`admin_set_alias` powers are no longer reported.

### ENSv1 lease date on name rows

The build that serves the `ens_v1` object on name-shaped rows
([naming dictionary](api-v1.md#naming-dictionary)) keeps the BaseRegistrar
lease expiry as `registration.ens_v1_expiry` in the composed name row. Nothing
stores that value, and the build adds no schema-migration, manifest change or
historical ingest fetch, but the code that composes it lives in hashed storage
sources (`crates/storage/src/families/control/lifecycle`), so it rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every
chain. An existing deployment finishes the full-history Interpret redo and the
Project redo it installs before the matching API serves, as for any rotation;
until then the fenced name routes answer `409 stale`. It ships batched with the
TYR-116 release (the wrapped-registration resolver fix), whose single Interpret
redo and Project rebuild discharge both.

The build also moves `wrapper_state` and `wrapper_fuses` off the top level of
name-shaped rows into `ens_v1`, a breaking response change that the app
integration takes in the same release. Once the redo publishes, check on Sepolia
that `GET /v1/names/nick.eth` serves `ens_v1.expires_at` as the BaseRegistrar
lease date (`"1798608633"` at the time of writing) beside the top-level ENSv2
`expires_at` (`"1803965433"`), with `ens_v1.wrapper_state` `"emancipated"`.

### Registration time kept through the ENSv1→ENSv2 migration

The build that keeps a migrated name's `registered_at` at its ENSv1 lease's
registration time instead of the migration's block time
([naming dictionary](api-v1.md#naming-dictionary)) reads the stored migration
position the name state already holds. It adds no schema-migration, manifest
change or historical ingest fetch, but the code lives in hashed storage sources
(`crates/storage/src/families/control/lifecycle`), so it rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every
chain. An existing deployment finishes the full-history Interpret redo and the
Project redo it installs before the matching API serves, as for any rotation;
until then the fenced name routes answer `409 stale`. It ships batched with the
TYR-116 release (the wrapped-registration resolver fix), whose single Interpret
redo and Project rebuild discharge it. Once the redo publishes, check on Sepolia
that `GET /v1/names/cosmic-heron.eth` serves `registered_at` `"1779115572"`,
its May 2026 ENSv1 registration (block 10874493, tx
0x61ab3b00cf6863c2aeeea3b584d4395fed2ebd1a65420d21f59d28bee536f988), equal to
its `created_at`, while `migrated_at` stays `"1790687028"`, its
`unlocked_wrapped` migration (block 11807758, tx
0x4ed8fa96e344fc2bb29c61f6f0cce4e9f3e31a7acf5cc033917dd7ff7c39c554). Both are
read from `GET /v1/names/cosmic-heron.eth/history?include=data`: the ENSv1 time
is the `RegistrationGranted` row emitted by the ENSv1 BaseRegistrar
(`0x57f1887a8bf19b14fc0df6fd9b2acc9af147ea85`), and the migration time is the
`MigrationApplied` row (`type=migration`), which shares its block, transaction
and log with the ENSv2 `RegistrationGranted` it accompanies. Each row carries
its `block_number`, `transaction_hash` and block `timestamp`.

### Resolver set when a wrapped name is registered again

The build that lets a later registry resolver write, by block, transaction and
log position, replace a resolver pointer that an earlier write left on the
registry read resource
([projections](projections.md#records-shared-through-resolver-links)) changes
`crates/adapters/src`, so it rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every
chain. It needs no schema-migration, no manifest change and no historical
ingest fetch. It ships in the same full-history Interpret redo and Project redo
as [Resolver set while registering a wrapped name](#resolver-set-while-registering-a-wrapped-name),
and an existing deployment finishes both redos before the matching API serves, as for any rotation. Only
that redo corrects names already affected: when the Project redo publishes, a
wrapped `.eth` name whose earlier registration set its resolver through
`NameWrapper.setResolver`, and which was registered again with a resolver after
expiry and grace, serves the resolver from the new registration rather than the
earlier one, including any later change or clear. The same holds when the
registry owner left by an earlier unwrap set a resolver earlier in the block of
the new registration.
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L666-L671 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L1009-L1019 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L382-L396 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L1022-L1032 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L17-L20 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L89-L95 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L101-L104 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L130-L152 @ ens_v1@91c966f)

### Authority of registry children with no name surface

The build that serves `authority` on an ENSv1 registry child with no name
surface (a `setSubnodeOwner` or `setSubnodeRecord` node with no registrar
lease: both write the child's registry owner, emit `NewOwner` and create no
registrar lease
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L49-L58 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L75-L84 @ ens_v1@91c966f)),
from the registry generation that owns its node: `ens_v0` while the deployed
registry still answers for the node from the 2017 registry, which it does
until it holds a record of its own
(upstream: .refs/ens_v1/contracts/registry/ENSRegistryWithFallback.sol:L18-L46 @ ens_v1@91c966f),
and `ens_v1` after; on
`GET /v1/addresses/{address}/names` and `GET /v1/names/{name}/subnames`, and
lets the address-names `authority` filter match it
([api-v1-routes](api-v1-routes.md#get-v1addressesaddressnames)), changes
`crates/storage/src/families`, so it rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every
chain. It needs no schema-migration, no manifest change and no historical
ingest fetch, and it changes no projected row: the value is read from
`project_registry_node_state` at request time. It ships in the same
full-history Interpret redo and Project redo as
[Resolver set while registering a wrapped name](#resolver-set-while-registering-a-wrapped-name),
and an existing deployment finishes both redos before the matching API serves,
as for any rotation. Such a child also carries the `ens_v1` object, with a
null `expires_at` because it holds no lease. Subname rows also gain the
optional `authority` field, taken from the child's name row when it has one.
Before the release is recorded, confirm that both redos adopted the new hash.

### Capability flags without shadow

The build that removes `shadow` as a capability-flag status
([manifests](manifests.md#capability_flags)) and flips the checked-in `shadow`
flags to `supported` changes `crates/manifests/src`, so it rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every
chain, although no interpreted or projected row changes. It needs no
schema-migration and no historical ingest fetch. It changes the payloads of the
active Sepolia `ens_execution`, `ens_v1_registrar_l1` and `ens_v2_registrar_l1`
manifests and the active Mainnet `ens_v1_registrar_l1` manifest, so manifest
synchronization records a
[manifest-authority marker](glossary.md#manifest-authority-marker) for
`ethereum-sepolia` (and `ethereum-mainnet` under the Mainnet profile), and the
Interpret redo that discharges it runs with `--attest-watch-set-coverage`: a
capability flag widens no watch-plan range. The Mainnet `ens_execution` and
`basenames_execution` v1 manifests are `shadow` rollouts, so their changed
payloads record no marker and do not invalidate the Base Project phase.

Ship it with the
[resolver set while registering a wrapped name](#resolver-set-while-registering-a-wrapped-name)
release: that release's full-history Interpret redo and Project redo on every
chain discharge this rotation and the marker too, and the matching API serves
only after both redos publish, as for any rotation. Before the release is
recorded, confirm that `GET /v1/namespaces/ens` reports `name_profile` and
`name_history` as `full` and that the Sepolia `verified_records` and
`verified_primary_name` are unchanged.

### Default reverse names

The build that admits the ENSIP-19 `default.reverse` registrar and serves its
name as the coin type `60` fallback
([primary-name route](api-v1-routes.md#get-v1addressesaddressprimary-name))
adds a `default_reverse_registrar` contract and its `NameForAddrChanged` event
to the `ens_v1_reverse_l1` manifests: Sepolia
`0x4F382928805ba0e23B30cFB75fC9E848e82DFD47` from block `8579966`
(upstream: .refs/ens_v1/deployments/sepolia/DefaultReverseRegistrar.json:L2 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/deployments/sepolia/DefaultReverseRegistrar.json:L270 @ ens_v1@91c966f)
and Mainnet `0x283F227c4Bd38ecE252C4Ae7ECE650B0e913f1f9` from block `22764819`
(upstream: .refs/ens_v1/deployments/mainnet/DefaultReverseRegistrar.json:L2 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/deployments/mainnet/DefaultReverseRegistrar.json:L270 @ ens_v1@91c966f)
([manifests](manifests.md#ens-mainnet)). It also changes
`crates/adapters/src` and the family readers under
`crates/storage/src/families`, so it rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every
chain. It needs no schema-migration. The new address widens the watch plan:
manifest synchronization records a
[manifest-authority marker](glossary.md#manifest-authority-marker) and stamps a
required Ingest redo from the declared start block through the published head.
Complete that Ingest redo, then the full-history Interpret redo with
`--attest-watch-set-coverage`, then the Project redo it installs, before the
matching API serves. It may ship with the "Resolver set while registering a
wrapped name" release, whose Interpret and Project redos then run once for
both. Before the release is recorded, run the Sepolia check in the route
contract: `0x4f06fd857f8d4c6172aaa3f6a96a645b6940aacc` must answer
`evers.eth` and `0x1d84ad46f1ec91b4bb3208f645ad2fa7abec19f8` must answer
`artitest.eth` on the indexed source and `not_found` on the verified source,
and
`GET /v1/events?contract_address=0x4F382928805ba0e23B30cFB75fC9E848e82DFD47`
must list `primary_name` rows with `coin_type` `2147483648`.

### Missing sort keys sort as the smallest value

The build that makes a missing `expires_at`, `registered_at` or `created_at`
the smallest value in list sorts (first ascending, last descending) on
[`GET /v1/addresses/{address}/names`](api-v1-routes.md#get-v1addressesaddressnames),
[`GET /v1/names/{name}/subnames`](api-v1-routes.md#get-v1namesnamesubnames) and
[`GET /v1/names`](api-v1-routes.md#get-v1names) changes only API read paths,
but it rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every
chain: `crates/storage/src/address_names/query.rs` is on the content hash's
file list because the stored name summary takes its timestamps from it, and the
subname and former-registrant readers it edits sit under the hashed
`crates/storage/src/families` root. It needs no schema-migration, no manifest change and no historical
ingest fetch. An existing deployment runs the new binary for both the phase
runner and the API, and finishes the full-history Interpret redo and the
Project redo it installs before the matching API serves, as for any rotation;
an API upgraded alone refuses the old build's family publication with
`409 stale`. A cursor issued before the change on one of these sorts still
decodes and resumes after its saved row, but in the new order, which moved the
rows without the key to the other end of the list:

- Ascending (undated rows were last and are now first): a cursor saved on a
  dated row skips every undated row, and a cursor saved on an undated row
  returns every dated row a second time.
- Descending (undated rows were first and are now last): a cursor saved on an
  undated row skips every dated row, so rows with a real timestamp are lost,
  and a cursor saved on a dated row returns the undated rows already seen a
  second time at the end.

A client walking one of these sorts across the change restarts from the first
page.

### Current-state collection pages read one database snapshot

The build that reads each current-state collection page, the resolver and
registry overviews and name detail's `include=counts` on one read-only
`REPEATABLE READ` database snapshot (TYR-144) changes only API read paths, but
it rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every
chain: the readers it changes take the request's snapshot connection, and some
of them sit under the hashed `crates/storage/src/families` root. Stored rows do
not change. It needs no schema-migration, no manifest change and no historical
ingest fetch. An existing deployment runs the new binary for both the phase
runner and the API, and finishes the full-history Interpret redo and the
Project redo it installs before the matching API serves, as for any rotation;
an API upgraded alone refuses the old build's family publication with
`409 stale`.

Each such request holds one request-pool connection from its first read until
its snapshot commits, and takes no other pool connection meanwhile; admission
before it and the namespace manifest recheck after it each take a connection
briefly. `BIGNAME_DATABASE_MAX_CONNECTIONS` therefore bounds the collection
reads one API process runs at once. Responses keep their shapes, status codes and cursors; a
publication that lands while a page is read no longer turns it into
`409 stale`.

### Configurable publication lag tolerance

The build that adds `BIGNAME_API_PUBLICATION_LAG_TOLERANCE_BLOCKS` (see
[Surviving services](#surviving-services)) keeps today's behaviour at its
default of one block. It changes only API, lookup and status read paths and the
verified lookup's database guard, none of them hashed sources, so the
[interpreter content hash](glossary.md#interpreter-content-hash) does not
rotate and no redo is needed. It needs
`20261001150000_lookup_guard_configured_publication_lag.sql`, which replaces
`bigname_phase.revalidate_resolution_lookup_state` so the guard no longer fixes
its own one-block bound: it still requires the head the lookup pinned and the
exact publication the lookup captured, and the lookup applied the configured
tolerance when it captured them. The schema-migration changes no rows. Apply it
on the primary and wait for it to replay on any serving standby before raising
the tolerance; with the old guard, a verified lookup against a publication more
than one block behind is refused at revalidation. Applying it also applies any
earlier pending schema-migration, including those that build the lookahead
indexes, so on a large initialized database finish the lookahead index steps
below first.

### Verified lookups at the publication block

The build that runs verified record lookups at the captured family publication's
block, rather than the stored head, changes only lookup read paths, none of them
hashed sources, so the
[interpreter content hash](glossary.md#interpreter-content-hash) does not
rotate and no redo is needed. It adds no schema-migration: the lookup guard
still requires the head the lookup pinned and the exact publication it
captured. The lookup RPC provider must serve `eth_call` by block hash for blocks
up to the publication lag tolerance behind its newest block; a lookup whose
provider cannot serve that block is refused as `stale`, as before.

### Primary-name verification at the publication block

The build that runs ENS primary-name verification at the captured family
publication's block, rather than the stored head, changes only lookup read
paths, none of them hashed sources, so the
[interpreter content hash](glossary.md#interpreter-content-hash) does not
rotate and no redo is needed. It adds no schema-migration. While the
publication trails the head within the
[publication lag tolerance](glossary.md#publication-lag-tolerance),
`GET /v1/addresses/{address}/primary-name` with `source` omitted now answers
at the publication instead of `409 stale`, and its verified-only `meta.as_of`
reports the publication's block rather than the head. The lookup RPC provider
needs the same `eth_call`-by-hash depth as verified record lookups.

### ENSv1 registry clear on an auto records read

The build that answers a `source=auto` records read of an ENSv1 registry clear
`not_found` from the index
([records route](api-v1-routes.md#ensv1-registry-clear-on-an-auto-read))
changes only the API's records route, which is not a hashed source, so neither
the [interpreter content hash](glossary.md#interpreter-content-hash) nor the
[projection content hash](glossary.md#projection-content-hash) rotates and no
redo is needed. It adds no schema-migration and no manifest change, so an API
image swap deploys it. Those reads stop calling the RPC provider, and they
answer the same when the provider is down. `source=verified` reads of the same
names still call it.

### CCIP-Read gateway destination filter

The build that refuses CCIP-Read gateway fetches to loopback, private,
link-local and the other refused ranges
([CCIP-Read gateway transport](execution.md#ccip-read-gateway-transport))
changes only the lookup crate's gateway client and the API's startup
configuration and metrics, none of them hashed sources, so neither the
[interpreter content hash](glossary.md#interpreter-content-hash) nor the
[projection content hash](glossary.md#projection-content-hash) rotates and no
redo is needed. It adds no schema-migration and no manifest change, so an API
image swap deploys it.

It adds `BIGNAME_API_CCIP_GATEWAY_DENY_CIDRS`, an operator deny list that is
empty by default ([API request bounds](production.md#api-request-bounds)). An
API with an entry that is not a CIDR range refuses to start. A deployment whose
resolvers point at a gateway on a private or local address now serves those
records as `failed` with `failure_reason=gateway_destination_refused`. The
gateway client no longer reads `HTTP_PROXY`, `HTTPS_PROXY` or `ALL_PROXY`.
Refusals are counted in `ccip_gateway_destination_refused_total{class}`.

### Lookahead loader on Base

The build that extends the [lookahead loader](glossary.md#lookahead-loader) to
the four Basenames Base families makes `base-mainnet` choose it: Interpret no
longer restores Base's retained history when the runner starts or after a
reorg, and keeps no Base [interpreter session](glossary.md#interpreter-session)
in memory. Ethereum Sepolia keeps the full-state loader until the build in
[Lookahead loader on Sepolia](#lookahead-loader-on-sepolia). Both loaders produce
identical stored output, so no interpreted or projected row changes. The build
changes `crates/adapters/src`, so it still rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every
chain: finish the full-history Interpret redo and the Project redo it installs
before the matching API serves, as for any rotation, or ship it in a release
whose redos already run. It needs no manifest change and no historical ingest
fetch.

Schema-migration
`20261001120100_normalized_events_basenames_lookahead_indexes.sql` adds
`normalized_events_basenames_direct_node_probe_idx` and
`normalized_events_basenames_due_probe_idx`. On a large initialized database,
rerun [`ops/v1-lookahead-indexes/install.sql`](../ops/v1-lookahead-indexes/README.md)
before applying the schema-migrations and starting the release: it accepts the
existing ENSv1 pair and builds the Basenames pair concurrently. Then run
`ANALYZE bigname_phase.normalized_events` and apply the schema-migrations with
`--target-version 20261001120100`, which then only adopts and checks the prebuilt pair. The Basenames pair is needed on a
database that holds only Ethereum mainnet too: the Ethereum batches run the same
queries, whose Basenames arms would otherwise scan `normalized_events` once per
requested name. `BIGNAME_INTERPRET_FORCE_FULL_STATE_LOADER=true`
keeps the full-state loader on every chain while they build. Before the release
is recorded, confirm the runner logged `interpret chose its prior-state loader`
with `lookahead` for `base-mainnet`.

### Lookahead loader on Sepolia

The build that extends the [lookahead loader](glossary.md#lookahead-loader) to
the five ENSv2 families makes `ethereum-sepolia` choose it: Interpret no longer
restores Sepolia's retained history when the runner starts or after a reorg,
and keeps no Sepolia [interpreter session](glossary.md#interpreter-session) in
memory. Each Sepolia batch instead reads the ENSv2 history of the names and
[ENSv2 state keys](glossary.md#ensv2-state-key) it touches, then the ENSv1
history of the names those events mention, so its per-batch read grows with
what the batch touches rather than with the chain's history. Both loaders produce identical stored output, so no interpreted or
projected row changes. The build changes `crates/adapters/src`, so it rotates
the [interpreter content hash](glossary.md#interpreter-content-hash) for every
chain: finish the full-history Interpret redo and the Project redo it installs
before the matching API serves, as for any rotation, or ship it in a release
whose redos already run. It needs no manifest change and no historical ingest
fetch.

Schema-migration `20261001130000_normalized_events_v2_lookahead_indexes.sql`
adds the four `normalized_events_v2_*_probe_idx` indexes. On a large
initialized database, rerun
[`ops/v1-lookahead-indexes/install.sql`](../ops/v1-lookahead-indexes/README.md)
before applying the schema-migrations and starting the release: it accepts the
existing four indexes and builds the ENSv2 ones concurrently. Then run
`ANALYZE bigname_phase.normalized_events` and apply the schema-migrations with
`--target-version 20261001130000`, which then only adopts and checks the
prebuilt indexes. Ethereum mainnet and Base read only
the ENSv2 name index, but the schema-migration builds all four without
`CONCURRENTLY` by scanning `normalized_events`, so prebuild them on every large
database. `BIGNAME_INTERPRET_FORCE_FULL_STATE_LOADER=true` keeps the full-state loader on
every chain while it builds. Before the release is recorded, confirm the runner
logged `interpret chose its prior-state loader` with `lookahead` for
`ethereum-sepolia`.

### RPC chain check at startup

The build that adds the [RPC chain check](#rpc-chain-check) edits no file the
[interpreter content hash](glossary.md#interpreter-content-hash) covers, so it
needs no redo and no historical ingest fetch. Schema-migration
`20261001153000_ingest_cursor_verified_chain.sql` adds the nullable
`verified_chain_id` and `verified_genesis_hash` columns to `ingest_cursors` on
an existing phase schema, and `init-schema` installs them on a fresh one. An
existing deployment applies the schema-migration, then starts the new runner,
which fills both columns on every cursor whose endpoint passes; the runner
refuses to start until it is applied. Applying it also applies any earlier
pending schema-migration, including `20261001120100` and `20261001130000`: on a
large initialized database, finish the lookahead loader index steps for
[Base](#lookahead-loader-on-base) and [Sepolia](#lookahead-loader-on-sepolia)
first. Before
upgrading, confirm each configured RPC endpoint answers `eth_chainId` and
returns block 0: a provider that cannot serve block 0 refuses the start in the
default `full` mode. The API gains `BIGNAME_API_RPC_CHAIN_CHECK` with the same
two values ([production environment](production.md#api-request-bounds)). Load
the new `BignamePhaseRunnerRpcChainMismatch` rule with the runner.

### Null receipt re-requests and Ingest RPC counters

The build that re-requests `null` receipts and transactions in place (see
[the RPC settings](#phase-runner-configuration)) edits no file the
[interpreter content hash](glossary.md#interpreter-content-hash) covers and adds
no schema-migration, so it needs no redo and no historical ingest fetch. A
phase that fails with a retryable error now waits the initial restart delay
again once a later batch settles, including an idle Live poll, instead of
keeping the longer delay an earlier run of failures reached. An HTTP 400 that
says the provider cannot route the request to a node that serves it is retried
with backoff instead of stopping the chain as a data integrity fault. The runner exports three new
counters for Ingest and Live RPC traffic, described in the
[monitoring runbook](runbooks/pipeline-monitoring.md#ingest-rpc-traffic).

### Read-only family queries outside the content hash

The build that hashes only the composition part of `crates/storage/src/families`
(TYR-149, see [interpretation replay](storage.md#interpretation-replay)) changes
which files the [interpreter content hash](glossary.md#interpreter-content-hash)
reads, so it rotates the hash once for every chain although no code that runs
changes and no stored row changes. An existing deployment finishes the
full-history Interpret redo and the Project redo it installs before the matching
API serves, as for any rotation; a release batch that rotates the hash for
another change discharges both with one redo pair. It needs no schema-migration,
no manifest change and no historical ingest fetch. After it, a change to a
read-only family query (search, bound names, record, reverse, permission,
children or topology readers) no longer rotates the hash or forces a redo.

### Test modules declared inside test-only files

The build that treats every module declared inside a test-only file as test-only
(TYR-292, see [interpretation replay](storage.md#interpretation-replay)) changes
which files the [interpreter content hash](glossary.md#interpreter-content-hash)
reads. It rotates the hash once for every chain, although no code that runs
changes and no stored row changes. Three adapter test files leave the hashed
set: `crates/adapters/src/schema_v2/state_v2_expiry_tests.rs`, and
`state_v2_mount_tests.rs` and `state_v2_pointer_tests.rs` beside it. An existing
deployment finishes the full-history Interpret redo and the Project redo it
installs before the matching API serves, as for any rotation. A release batch that rotates the hash for
another change discharges both with one redo pair. It needs no schema-migration,
no manifest change and no historical ingest fetch. After it, an edit to a test
file reached only through a test-only parent no longer rotates the hash or
forces a redo.

### Verified primary names without a forward resolver

The build that answers a verified ENS primary name `not_found` when its forward
check reverts with `ResolverNotFound` for the claimed name (see
[the route contract](api-v1-routes.md#get-v1addressesaddressprimary-name))
changes only the lookup read path, none of it a hashed source, so the
[interpreter content hash](glossary.md#interpreter-content-hash) does not
rotate. It adds no schema-migration and needs no redo or historical ingest
fetch. Verified answers that were `failed` with `resolver_call_reverted` for
such names become `not_found`; indexed answers do not change. After it serves,
run the Sepolia check in [Default reverse names](#default-reverse-names).

### Universal Resolver cutover gauges and alert

The build that reports whether each chain is past the
[Universal Resolver cutover](glossary.md#universal-resolver-cutover), and
whether its client-facing Universal Resolver forwards to an implementation the
`ens_execution` manifest admits, edits no file the [interpreter content hash](glossary.md#interpreter-content-hash)
covers and adds no schema-migration, so it needs no redo and no historical
ingest fetch. The runner exports `phase_runner_universal_resolver_cut_over` and
`phase_runner_universal_resolver_unadmitted` and logs a warning when a chain's
client-facing Universal Resolver comes to end at an implementation the
`ens_execution` manifest does not admit
([monitoring runbook](runbooks/pipeline-monitoring.md#universal-resolver-cutover)).
Load the new `BignameUniversalResolverUnadmitted` rule with the runner. On a
deployment whose manifests do not admit the implementation a chain's Universal
Resolver currently points at, the rule pages once the publication is current;
that page is the re-admission to do, not a fault of the build.

### Resolver implementation start blocks

The build that lets a `resolver_implementations` entry carry an optional
`start_block` (TYR-193, see [Resolver admission by implementation
announcement](manifests.md#resolver-admission-by-implementation-announcement))
changes `crates/manifests/src` and the Sepolia `ens_v2_resolver_l1` manifest, so
it rotates the [interpreter content hash](glossary.md#interpreter-content-hash)
for every chain. It also changes the Sepolia manifest payload, so manifest
synchronization records a [manifest-authority
marker](glossary.md#manifest-authority-marker) for Sepolia and its
full-history Interpret redo runs with `--attest-watch-set-coverage`, attesting
that no watch-plan range widened. A release batch that rotates the hash for
another change, such as [read-only family queries outside the content
hash](#read-only-family-queries-outside-the-content-hash) (TYR-149),
discharges both with that one Interpret and Project redo pair; v0.3.0 runs it
for TYR-149, TYR-183 and TYR-191, so this adds no redo of its own. It sets
the start of the admitted implementation
`0x14f09fd05d4585759e54844dc9b00147131cf243` to its creation block `11709070`.
The compiled watch plan already covers that implementation from block zero, so
the later start stamps no historical ingest fetch. It adds no
schema-migration. A later implementation declared with a `start_block` stamps
its required Ingest redo from that block, clamped to the chain's ingest start,
instead of from block zero. The build also changes `crates/adapters/src`:
Interpret no longer admits a resolver from an `Upgraded` announcement before
its implementation's `start_block`, so a database that never fetched such a log
writes the same interpreted rows as one that did (the fetched log can add only
an operator diagnostic in `interpret_decode_skips`). On Sepolia this changes interpreted output only
if a log before block `11709070` names `0x14f09fd0…`; the shared full-history
Interpret redo applies the rule either way. The same release replaces that
implementation with the 2026-10-01 redeploy's `0x115eb53f…` from block
`11820406` ([Sepolia ENSv2 redeploy of 2026-10-01](#sepolia-ensv2-redeploy-of-2026-10-01)).

### Sepolia ENSv2 redeploy of 2026-10-01

The build that admits the 2026-10-01 Sepolia ENSv2 redeploy (TYR-183, see the
[deployment inventory](sepolia-deployment.md)) replaces the six Sepolia ENSv2
families (root, registry, registrar, resolver, migration and `ens_execution`)
with version 2 under `deployment_epoch = "ens_v2_sepolia_20261001"` and deletes
version 1. The 2026-09-15 deployment's contracts are dropped, not kept as
retired history. Both Universal Resolver proxies keep their addresses and start blocks.
`ens_execution` lists only the redeploy's UniversalResolverV2 `0x24e1d8e0…`.
The managed proxy moved to it at block `11821680`. That block is the Universal
Resolver proxy upgrade. It is not the Sepolia
[Universal Resolver cutover](glossary.md#universal-resolver-cutover), and the
monitoring does not report it. The
[cutover gauges](#universal-resolver-cutover-gauges-and-alert) export no block.
The proxy warning names a block only when the proxy leaves the listed
implementation.
Sepolia is cut over by the admission of the redeploy's root registry, which its
declared start block `11820291` dates
([Cutover at ENSv2 admission](#cutover-at-ensv2-admission)).
The redeploy ships as a new version file because synchronization upserts a
manifest on its namespace, family, chain, epoch and version while the stored
file path must stay unique, so a new epoch written into the same `v1.toml`
would stop the runner at startup.

The manifest change rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every
chain. It needs no schema-migration. On first start, manifest synchronization
deprecates the six version-1 rows, retires the dropped addresses at the
published head, records a
[manifest-authority marker](glossary.md#manifest-authority-marker) on Sepolia's
Interpret and Project rows and stamps a required Ingest redo from the earliest
retained `RegistryCreated` log (block `10893181` on Sepolia), clamped to the
chain's first ingest cursor, to the published head, not from the redeploy's
blocks: the new ETHRegistry's announcement rule reaches back to that log. The
redeploy's `PermissionedResolverImpl` watch starts at its creation block
`11820406` ([resolver implementation start
blocks](#resolver-implementation-start-blocks)), so it widens nothing earlier. Synchronization refuses
to retire an address before its start, so start the build only once the
recorded Sepolia head is at or past `11709095`, the latest start among the
dropped declarations (the 2026-09-15 `MigrationHelper`,
(upstream: .refs/ens_v2_sepolia_20260916/contracts/deployments/sepolia/MigrationHelper.json:L558 @ ens_v2_sepolia_20260916@366de741)),
and keep the previous release until then. Size the refetch from the stamped
range before the release. Complete that Ingest redo, then the
full-history Interpret redo with `--attest-watch-set-coverage`, then the
Project redo it installs, before the matching API serves. A release that also
rotates the hash for another change, such as "Read-only family queries outside
the content hash", runs that Interpret and Project pair once for both.

After the redo, Sepolia's ENSv2 history starts with the redeploy. Since
[Cutover at ENSv2 admission](#cutover-at-ensv2-admission), the whole retained
range reads as cut over, including the blocks before `11821680`. Name reads
still serve only the current
family publication: an `at=` below it answers `stale`, as before. The dropped registries
announced themselves with `RegistryCreated`, so like any self-announced registry
they stay on the registry routes, but nothing admitted reaches them and their
entries name no `.eth` name: check that no normalized event from the dropped
ETHRegistry `0x657ea849…` carries a logical name. An upgraded database ignores
a dropped registry's writes after the synchronization head, because the retired
declaration caps its re-announced admission there; a fresh corpus derives them
unnamed. Nothing is named on either path (TYR-195 tracks converging the two). The redeploy re-ran premigration: `nick.eth` is
reserved on the new ETHRegistry at block `11821474` with expiry `1803965433`,
so the "ENSv1 lease date on name rows" check stands as written. Also check that
an ENSv1-only `.eth` name with no entry on the new ETHRegistry serves
`unresolvable_reason` `no_live_ens_v2_entry`.

### Mainnet ENSv2 admission of 2026-10-02

The build that admits the official 2026-10-02 mainnet ENSv2 deployment (TYR-363, see
the [deployment inventory](mainnet-deployment.md)) adds the five mainnet ENSv2
families (root, registry, registrar, resolver and migration) as version 1 under
`deployment_epoch = "ens_v2_mainnet_20261002"`, and moves `ens_execution` to an
active version 2 under the same epoch. Version 1 of `ens_execution`, the shadow
manifest with the default `["ens_v1"]` arm, is deleted. Synchronization retires
only active manifests, so its row stays `shadow`, which nothing watches or
interprets. The contracts the 2026-10-13 and 2026-10-18 redeploys replaced
are declared by no manifest.

The manifests and the watch-plan compiler change, which lets an all-emitter
event carry a `start_block`, rotate the
[interpreter content hash](glossary.md#interpreter-content-hash) and the
[projection content hash](glossary.md#projection-content-hash) for every
chain. The build adds no schema-migration. On first start, manifest
synchronization records a
[manifest-authority marker](glossary.md#manifest-authority-marker) on
mainnet's Interpret and Project rows and stamps a required Ingest redo from
block `26105292`, the deployment's first block, to the published head. Every
family-wide and all-emitter event of the new registry and resolver families
starts at its family's first declaration, `26105621` and `26105292`, and every
other new entry starts at its declaration
([watch-plan widening](manifests.md#mandatory-historical-fetch-after-watch-plan-widening)).
Complete that Ingest redo, then the full-history Interpret redo with
`--attest-watch-set-coverage`, then the Project redo it installs, before the
matching API serves. Sepolia changes no manifest and its compiled watch plan is
unchanged, so it gets no marker and no Ingest redo. The hash rotation gives it
the Interpret and Project redo pair as well, with no visible change.

After the redo, mainnet is cut over for its whole retained history
([Cutover at ENSv2 admission](#cutover-at-ensv2-admission)).

- `GET /v1/namespaces/ens` serves `resolution.protocol` `ens_v2` on mainnet with
  `since_block` `26183742`, the RootRegistry's declared start block.
- `phase_runner_universal_resolver_cut_over` reads `1` on mainnet.
- `phase_runner_universal_resolver_unadmitted` reads `0` on mainnet, and
  `BignameUniversalResolverUnadmitted` does not page. Neither proxy has emitted
  `Upgraded`, so the chain has no proxy row. That `0` means no proxy event, not an
  admitted implementation. The first row appears at DAO proposal call 15 or at
  the managed proxy's upgrade to UniversalResolverV2, whichever comes first. The
  chain reads admitted once the managed proxy's `Upgraded(0x06fd…)` exists
  ([mainnet deployment](mainnet-deployment.md#resolver-and-discovery-coverage)).
- The 2026-10-13 RootRegistry `0x51bbc58b…` announced itself at block
  `26105295`, inside the redo range. The redo fetches that announcement, so like
  any self-announced registry it is indexed, but nothing admitted reaches it and
  its entries name nothing. Check that no normalized event from it carries a
  logical name.
- Check that a premigrated `.eth` name with a live ENSv1 lease serves its lease
  owner and registration time, the reservation's `expires_at` with a 28-day
  `grace_ends_at`, and the resolver its ENSv1 registry record names. Count the
  live names that serve `no_live_ens_v2_entry` with the script under
  [Cutover at ENSv2 admission](#cutover-at-ensv2-admission).

### Authority and filters on the names-by-expiry listing

The build that adds `authority` to [`GET /v1/names`](api-v1-routes.md#get-v1names)
and [`GET /v1/search`](api-v1-routes.md#get-v1search) rows and the `authority`
and `parent` filters to `GET /v1/names` changes only API and family read paths.
The storage files it edits, `crates/storage/src/families/name/list.rs`,
`crates/storage/src/name_current/expiring.rs` and
`crates/storage/src/name_current/public_authority.rs`, are read-only queries
outside the [interpreter content hash](glossary.md#interpreter-content-hash),
so the hash does not rotate. It adds no schema-migration and needs no redo or historical
ingest fetch. Rows gain one field; cursors issued before it continue unchanged,
and a cursor issued with `authority` or `parent` must be continued with the
same filters.

### Owner as the token holder

The build that serves `owner` as the token holder (TYR-191, see the
[naming dictionary](api-v1.md#naming-dictionary) and [Manager](api-v1.md#manager))
changes the composition in `crates/storage/src/families` and the address-name
index in `crates/project/src`, so it rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every chain.
Finish the full-history Interpret redo and the Project redo it installs before
the matching API serves. In v0.3.0 it shares the release's one Interpret and
Project redo pair with the other hash-rotating changes in the batch
([read-only family queries outside the content hash](#read-only-family-queries-outside-the-content-hash),
TYR-149, the [Sepolia ENSv2 redeploy of 2026-10-01](#sepolia-ensv2-redeploy-of-2026-10-01),
TYR-183, and
[resolver implementation start blocks](#resolver-implementation-start-blocks),
TYR-193): run one pair under a binary that holds all of them. It needs no schema-migration, no manifest or
environment change and no historical ingest fetch. The stored
`project_name_summary.owner`, which the registry-label `owner` and
`exclude_owner` filters read, now holds the token holder of wrapped names and
unwrapped `.eth` second-level names, and the address index drops its
`registrant` rows; the Project redo rebuilds both. It also recomposes every
released name: none keeps an owner or manager (except a surface-less released `.eth`
child without a label preimage, which still lists its registry owner as both, TYR-196, until
the build of [released registrar children](#released-registrar-children)), and
an ENSv1 lease that lapsed with
its registry record left in place now carries `lapsed_registration`, so it lists
under `relation=former_owner`. The API change is breaking
for clients of `owner`, `registrant`, `relation=registrant`,
`relation=former_registrant` and `lapsed_registration.registrant`.

### Ingest redo after a killed supervisor

The build that lets a required Ingest redo settle phases a killed supervisor
left `running` (TYR-106, see
[chain intake](chain-intake.md#implemented-phase-boundary)) edits no file
the [interpreter content hash](glossary.md#interpreter-content-hash) covers and
adds no schema-migration, so it needs no redo and no historical ingest fetch.
Before it, a supervisor killed before a deploy that widens the watch plan left
its Project or Interpret row `running`, and the
[runbook's](runbooks/production-docker.md) one-shot Ingest redo refused with
`cannot start phase ingest ... while phase project is running`. On an older
build, instead of editing `chain_phase_state` by hand, start the supervisor
once from the same image that ran the refused redo, so that its start-up
manifest synchronization installs no new required work or authority marker.
Its start-up recovery settles the row, and the chain then stops with the
required Ingest error (`manifest watch plan widened over already-ingested
blocks ...`). Compose restarts an exited supervisor and other configured chains
run their unattended work, so once that error is logged, stop the
`phase-runner` service with the runbook's `docker compose --env-file
.env.server -f docker-compose.server.yml stop phase-runner` within its grace
period, then rerun the same Ingest redo.

### Redo after a supervisor stopped during Live

The build that lets an operator redo settle a Live phase left `running`
(TYR-268, see [table ownership](storage.md#table-ownership)) edits no file the
[interpreter content hash](glossary.md#interpreter-content-hash) covers and adds
no schema-migration, so it needs no redo and no historical ingest fetch.

Before it, a supervisor stopped while Live was polling left the `live` row
`running`. A following `phase-runner redo` of Ingest, Interpret, Project, flag
recomputation or all phases refused with `cannot start phase ... while phase
live is running` until a supervisor had started again. The stop could be a
clean `docker compose stop` or a kill. Whether it hit depended on where in the
Live poll cycle the stop landed.

With this build the redo records that row `completed` itself, after its range
checks and while holding the Live advisory lock. A `--phase ingest` redo with
a required Ingest redo pending settles before its range check, as it did
before this build. Two things change for an operator:

- A redo run while a supervisor is still running Live for the chain now fails
  with `phase advisory lock is already held for chain <chain> phase live;
  refusing a second runner` (`LockHeld`). It failed with `InvalidTransition`
  before. Stop the supervisor and rerun.
- After such a redo the `live` row reads `completed` instead of `running`,
  as it does after a supervisor start.

On an older build, do not edit `chain_phase_state` by hand. A supervisor start
from the same image settles the row, but the stop that follows leaves it
`completed` only when it lands between two Live attempts. A chain that has
caught up with the chain head is inside a Live attempt nearly all the time, so
repeating the start and stop may never leave the row `completed`. The remedy
is to run the redo from this build.

### Redo after a process was killed in another phase

The build that lets an operator redo settle an Ingest, Interpret, Project or
Verify phase left `running` (TYR-275, see
[rows left by a process that ended](storage.md#rows-left-by-a-process-that-ended))
edits no file the [interpreter content hash](glossary.md#interpreter-content-hash)
covers and adds no schema-migration, so it needs no redo and no historical
ingest fetch.

Before it, a redo of any other phase was refused with `cannot start phase ...
while phase ... is running` until a supervisor had started again. A Project
redo that a reorg had stamped before its process was killed stopped the chain
until a build with another interpreter content hash was deployed: no supervisor
start and no redo got past it. A rewind below the end of an unfinished Project
redo stopped it in the same way.

What changes for an operator:

- The redo runs, and the stopped row reads `failed`, or `completed` when
  Interpret or Project had saved its last checkpoint.
- A redo of the phase directly after one that now reads `failed` is still
  refused, because that phase is not completed. So is a Verify-only redo after a
  stop in Project, whose row it leaves `running`. An all-phase redo is refused
  when it reaches that phase. Start a supervisor first. This does not apply to
  a stop in Verify.
- A redo beside a process that is still running the other phase fails at its
  manifest synchronization, as before. When that process took its phase lock only
  afterwards, the redo now fails with `LockHeld`. It failed with
  `InvalidTransition` before.
- A redo blocked by another phase's interrupted redo names the command that
  finishes that redo. For an Interpret redo that stopped at a stale label flag it
  points to [Stale label flags](#stale-label-flags) instead. While Interpret
  records another interpreter content hash, an interrupted Project redo cannot be
  finished. The refusal then asks for the Interpret redo that has to come first.
  At an interrupted flag recomputation it then names no command. When an
  Interpret redo has to run and Ingest is not completed, it asks for a supervisor
  start, which completes Ingest or prints the command that does.
- A supervisor start that stops at an interrupted Project redo after such a
  change asks for that Interpret redo too. It named the Project command before,
  which was refused.
- `recompute-flags` no longer waits for Project to adopt a manifest change or
  another content hash where a stale label flag stopped Interpret, or where a
  recompute was interrupted. Project waits for Interpret there, so nothing could
  finish either of them, and no existing database could take a new normalizer
  version.
- After a reorg or a rewind, the supervisor finishes an interrupted operator
  Project redo itself when Interpret also has to be repaired.
- An interrupted operator Verify redo no longer refuses an Ingest redo. It stays
  the operator's to finish, with any mismatch it recorded.
- A Verify redo that stopped between its last batch and its completion can be
  finished with its own command. The command failed with `verification cursor ...
  is above target ...` before.
- A Verify redo that compares with a reference starts over from its first block
  when another process reruns it, or when its range has another watch plan by
  then. Before, it went on at its checkpoint. A redo of the whole extent then got
  the level of the new reference, whatever the first process had compared with. A
  long redo that is stopped now loses its progress.
- Such a Verify redo is refused while contracts that Interpret discovered can be
  missing: beside an unfinished Interpret redo or flag recomputation that starts
  at or below the end of its range, and before Interpret has adopted a manifest
  change. An attempt that is already comparing goes on with the contracts it
  began with. Before, it could confirm a history that misses the logs of such a
  contract.
- A rewind no longer waits for a required Interpret redo whose process was
  killed. The next supervisor start returns that redo to pending.

### History record attribution indexes

The build that keys history's record attribution (TYR-168, see
[table ownership](storage.md#table-ownership)) changes `crates/storage/src/history`, the
normalized-events baseline and one schema-migration, all outside the
[interpreter content hash](glossary.md#interpreter-content-hash), so the hash does not rotate
and it needs no redo, no manifest or environment change and no historical ingest fetch. It
speeds up `GET /v1/names/{name}/history` with `scope=registration` or `scope=both` and
`GET /v1/events?registration_id=` on every chain that holds writes with
[storage model](glossary.md#storage-model) `resolver_record_id` or ENSv2 resolver pointers;
today only the Sepolia manifests admit ENSv2 sources. Responses do not change.

`20261003120000_normalized_events_record_id_attribution_indexes.sql` adds
`normalized_events_record_id_write_idx` and `normalized_events_record_id_link_idx`, partial on
`RecordChanged` and `ResolverRecordLinked` rows with storage model `resolver_record_id`. Each is
a plain `CREATE INDEX` that scans all of `normalized_events` while holding a SHARE lock on it
until the schema-migration commits, which blocks Interpret's writes. On a large initialized
database, prebuild both concurrently first, outside a transaction; the phase runner and API can
keep running while they build:

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS normalized_events_record_id_write_idx
    ON bigname_phase.normalized_events (
        chain_id,
        lower(after_state ->> 'resolver'),
        (after_state ->> 'resolver_record_id')
    )
    WHERE event_kind = 'RecordChanged'
      AND after_state ->> 'storage_model' = 'resolver_record_id'
      AND consumer_visibility = 'activated'
      AND canonicality_state IN ('canonical', 'safe', 'finalized');

CREATE INDEX CONCURRENTLY IF NOT EXISTS normalized_events_record_id_link_idx
    ON bigname_phase.normalized_events (
        chain_id,
        lower(after_state ->> 'resolver'),
        lower(after_state ->> 'node')
    )
    WHERE event_kind = 'ResolverRecordLinked'
      AND after_state ->> 'storage_model' = 'resolver_record_id'
      AND consumer_visibility = 'activated'
      AND canonicality_state IN ('canonical', 'safe', 'finalized');

ANALYZE bigname_phase.normalized_events;
```

These statements are the historical definition required by that target version. The later
`20261005170000_project_address_history_catalogue.sql` replaces the write index with the full
history order. Apply migrations in order; do not prebuild the later definition before this
historical migration has been recorded. The current walk-index installer uses the later
catalogue definition and belongs after that upgrade. The dedicated
[catalogue prebuild](../ops/address-history-catalogue-indexes/README.md) instead builds
replacement candidates after this historical version is recorded and before the catalogue
migration; its temporary names preserve the historical indexes until adoption.

Then apply the schema-migrations with `--target-version 20261003120000` and the same
`lock_timeout`, `statement_timeout` and retry procedure; it finds both indexes and skips the
build. `CREATE INDEX IF NOT EXISTS` matches the name only, so the schema-migration then checks
that each name is an index on `normalized_events` that is `indisvalid` and `indisready` with the
reviewed `pg_get_indexdef`, and fails without recording itself otherwise. To recover, drop the
named relation (an interrupted concurrent build leaves an invalid index: confirm in
`pg_stat_progress_create_index` that no build is still running, then `DROP INDEX CONCURRENTLY`
it), rebuild it with the statement above and apply the schema-migrations again. Without the
prebuild, apply the schema-migration with the phase runner and redo processes stopped. API
standbys receive the indexes through replication.

### Resolution protocol on the namespace route

The build that adds `resolution` to each network on
[`GET /v1/namespaces/{namespace}`](api-v1-routes.md#get-v1namespacesnamespace)
(TYR-184) changes only the API and `crates/storage/src/resolution_state.rs`, a
read-only query outside the
[interpreter content hash](glossary.md#interpreter-content-hash), so the hash
does not rotate. It needs no schema-migration, no manifest or environment
change, no redo and no historical ingest fetch. The field is additive. The
phase-runner's Universal Resolver warning shares the read, so its `block` now
names the latest `Upgraded` on the client-facing proxy's path rather than the
block of the row the path ends at. After deploy, with the
[Sepolia ENSv2 redeploy of 2026-10-01](#sepolia-ensv2-redeploy-of-2026-10-01)
in place, `GET /v1/namespaces/ens` on Sepolia serves `resolution` with
`protocol` `ens_v2`. Since
[Cutover at ENSv2 admission](#cutover-at-ensv2-admission), `since_block` is
the admitted root registry's declared start block, `11820291` on Sepolia, and
no longer the block of a proxy upgrade
(upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/RootRegistry.json:L2995 @ ens_v2_sepolia_20261001@07e55a05).
Until the [mainnet ENSv2 admission of 2026-10-02](#mainnet-ensv2-admission-of-2026-10-02),
mainnet's profile admitted no ENSv2 root registry, so the network served
`{"protocol": "ens_v1", "since_block": null}`.

### Parent filter on names by address

The build that adds `parent` to
[`GET /v1/addresses/{address}/names`](api-v1-routes.md#get-v1addressesaddressnames)
changes only API and read paths. The storage files it edits,
`crates/storage/src/address_names/{source,page,read,resolves_to_page,resolves_to_evm}.rs`,
`crates/storage/src/name_current.rs`,
`crates/storage/src/families/name/list.rs` (a comment only) and
`crates/storage/src/families/records/{address_names,resolves_to_serving,former_owners}.rs`,
are read-only queries outside the
[interpreter content hash](glossary.md#interpreter-content-hash), so the hash
does not rotate. It adds no schema-migration and needs no redo or historical
ingest fetch. Cursors issued before it continue unchanged, and a cursor issued
with `parent` must be continued with the same `parent`.

### Cutover at ENSv2 admission

The build that decides the
[Universal Resolver cutover](glossary.md#universal-resolver-cutover) from the
admitted ENSv2 deployment, instead of the Universal Resolver proxies'
`Upgraded` events (TYR-282), changes
`crates/storage/src/families/control/cutover.rs` and
`crates/project/src/families`. It rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every
chain.

- It changes no manifest payload, only comments. The comment edit to
  `manifests/sepolia/ethereum/ens/ens_execution/v2.toml` moves the Sepolia
  manifest-profile hash from
  `keccak256:96c0def9f08f5a0dea2eee93fb1e060bddc6d9aaa6212f835035276660507b80`
  to `keccak256:0d50281c63dad6e9b3fbafea50d82fbfa678f0b5bff70c0813c1d8f1456f7a73`,
  and the Mainnet manifest-profile hash and the manifest-authority
  fingerprint are unchanged. No
  [manifest-authority marker](glossary.md#manifest-authority-marker) is
  recorded and no Ingest redo is stamped.
- It adds the schema-migration
  `20261009130000_project_family_marker_admission.sql`. It adds the nullable
  `root_registry` and `since_block` columns to `project_family_marker`, which
  record the admission each publication was composed with. It also rewrites
  the `project_universal_resolver_proxy` table comment. No row or index
  changes, and the redo rewrites every marker.
- Five manifest reads come from the manifest set the publication recorded,
  not from the current manifests. Between a manifest sync and the redo that
  adopts it, they serve the previous publication. Stored lookup answers
  `409 stale` while the input hashes are the old epoch's. Verified lookup and
  namespace admission answer `409` if the manifests change during a read.
  Seven reads still use the current manifests (TYR-299). The
  [API reference](api-v1.md#manifest-reads-and-the-publication) lists them.
  The drained rollout stays the rule.
- An existing deployment finishes the full-history Interpret redo and the
  Project redo it installs before the matching API serves. The next
  re-derivation release's shared redo pair discharges it with the other
  rotations.
- The ENSv2 path walk for names below a `.eth` name starts at the admitted
  root registry's declared address. It no longer assumes the Sepolia address.
- A Universal Resolver upgrade now writes one proxy row and nothing else. The
  one-time recompute of every `.eth` name that an upgrade used to trigger
  while following the chain head is gone. Its cost moves into the redo pair,
  which composes every name anyway. It does not vanish.

After the redo, Sepolia reads as cut over for its whole retained history,
including the blocks before `11821680`. At the head nothing a name serves
changes.

- `GET /v1/namespaces/ens` serves `resolution.protocol` `ens_v2` with
  `since_block` `11820291`, the root registry's declared start block. Before
  this build it served `11821680`.
- `phase_runner_universal_resolver_cut_over` stays `1`.
  `phase_runner_universal_resolver_unadmitted` keeps reporting the proxies
  ([Universal Resolver cutover gauges and alert](#universal-resolver-cutover-gauges-and-alert)).
- A rollback of the proxy to an unlisted implementation still pages through
  `BignameUniversalResolverUnadmitted`, but it moves no name any more. Reload
  the rule file for the reworded annotation.
- Check that `GET /v1/names/nick.eth` still serves `expires_at` `1803965433`,
  and that an ENSv1-only `.eth` name serves `unresolvable_reason`
  `no_live_ens_v2_entry`.

Mainnet admission. [Mainnet ENSv2 admission of 2026-10-02](#mainnet-ensv2-admission-of-2026-10-02)
admits the mainnet ENSv2 manifests, and that admission is mainnet's cutover. A
`.eth` name loses resolution while it has no live ENSv2 entry, meaning no
reservation or registration on the admitted ETHRegistry. From that redo it
serves no resolver and no records, and neither does any name below it.
Premigration reserves in batches, so the window holds the `.eth` names
registered through ENSv1 after the last reservation batch and before the DAO
proposal removes the ENSv1 registrar controllers. Until the route reaches
`UniversalResolverV2` the live Universal Resolver still answers them through
ENSv1. From then the two agree
([mainnet deployment](mainnet-deployment.md#historical-intake-and-the-upgrade)).
The same window applies to expiry. A reservation carries the expiry written at
its batch, and a renewal made through ENSv1 after that batch does not move it
until a later batch does. bigname serves the reservation's expiry, so it can
show an earlier expiry than the live lease until then.

Before promoting the staging seed, count those names on the staging API, which
admits the manifests. A live name is one whose grace has not ended. The script
lists the live second-level `.eth` names that ENSv1 decides, following every
cursor page. It then reads each name's detail and counts those serving
`unresolvable_reason` `no_live_ens_v2_entry`. `/v1/names` needs a date bound,
and `grace_ends_after` is it. The retries absorb the `409 stale` a read answers
while the publication catches up with the head, and curl still prints each
retried error. Each response goes to a file and is parsed only after curl
succeeds, so a failed attempt's partial body is never counted. The script fails
rather than undercount when a read keeps failing. Each name's read runs in its
own shell and prints at most its name, so the parallel reads cannot interleave
their output. An empty listing counts 0 and makes no detail read.

```bash
set -euo pipefail
API=${API:?set API to the staging API base URL}
retry=(--retry 10 --retry-all-errors --retry-max-time 300)
now=$(date +%s)
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT
cursor=
: > live.txt
while :; do
  curl -fsSG "${retry[@]}" -o "$WORK/page.json" "$API/v1/names" \
    -d namespace=ens -d parent=eth -d authority=ens_v1 \
    -d grace_ends_after="$now" -d page_size=200 ${cursor:+-d cursor="$cursor"}
  jq -r --arg api "$API" '.data[].name | "\($api)/v1/names/\(@uri)"' "$WORK/page.json" >> live.txt
  cursor=$(jq -r '.page.next_cursor // empty' "$WORK/page.json")
  [ -n "$cursor" ] || break
done
export WORK UNRESOLVABLE='select(.data.unresolvable_reason == "no_live_ens_v2_entry") | .data.name'
xargs -r -P 8 -n 1 bash -c 'set -euo pipefail
  detail=$(mktemp "$WORK/detail.XXXXXX")
  curl -fsS --retry 10 --retry-all-errors --retry-max-time 300 -o "$detail" "$1"
  jq -r "$UNRESOLVABLE" "$detail"' _ \
  < live.txt | wc -l
```

That number is the window.

### Released registrar children

The build that stops serving an owner or manager for a released registry child with no name
row (TYR-196, see [subnames](api-v1-routes.md#get-v1namesnamesubnames) and
[names by address](api-v1-routes.md#get-v1addressesaddressnames)) changes only readers in
`crates/storage/src/families`, the API, the projections baseline and one schema-migration, all
outside the [interpreter content hash](glossary.md#interpreter-content-hash), so the hash does
not rotate and it needs no redo, no manifest or environment change and no historical ingest
fetch. Such a child's registrar lease is already projected without a name row; once it has been
released, `GET /v1/addresses/{address}/names` stops listing an ENSv1 `.eth` child for its
surviving registry owner (that route lists no Basenames child without a name row), and the
parent's subnames page serves an ENSv1 or Basenames child as `released` with no `owner` or
`manager`, omitted under `include_expired=false`.

`20261003130000_project_lifecycle_event_namehash_index.sql` adds
`project_lifecycle_event_namehash_idx` on `project_lifecycle_event (chain_id, namehash)`, which
the child reads probe for each child with no name row. It is a plain `CREATE INDEX` that holds a
SHARE lock on `project_lifecycle_event` until the schema-migration commits, blocking Project's
writes and `VACUUM` and `ANALYZE` on it. On a large initialized database, prebuild it
concurrently first, outside a transaction; the phase runner and API can keep running:

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS project_lifecycle_event_namehash_idx
    ON bigname_phase.project_lifecycle_event (chain_id, namehash);
```

Then apply the schema-migrations with `--target-version 20261003130000` and the same
`lock_timeout`, `statement_timeout` and retry procedure; it finds the index and skips the build.
Without the prebuild, apply it with the phase runner and redo processes stopped.
`CREATE INDEX IF NOT EXISTS` matches the name only, so the schema-migration then checks that the
name is an index on `project_lifecycle_event` that is `indisvalid` and `indisready` with the
reviewed `pg_get_indexdef`, `(chain_id, namehash)` with no predicate, and fails without
recording itself otherwise. To recover, drop the named relation (an interrupted concurrent
build leaves an invalid index: confirm in `pg_stat_progress_create_index` that no build is still
running, then `DROP INDEX CONCURRENTLY` it), rebuild it with the statement above and apply the
schema-migrations again. An API started before the index exists serves the same rows, only
slower. API standbys receive the index through replication.

### NameWrapper authority ends when the registry record leaves NameWrapper

The build that ends a wrapped name's NameWrapper authority once a registry
write moves its record away from NameWrapper (TYR-147 and TYR-100, see
[Manager](api-v1.md#manager)) changes the ENSv1 registry adapter in
`crates/adapters/src` and the registrant composition in
`crates/storage/src/families`, so it rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every chain.
Normalized events change for every wrapped name whose registry record was
written to an owner other than NameWrapper without a following unwrap, such as
a parent owner's `setSubnodeOwner` over a wrapped child or the Graveyard
clearing a wrapped subname. Finish the full-history Interpret redo and the
Project redo it installs before the matching API serves. Stamp no Ingest redo:
the build changes no manifest, watch set, start block, table or
schema-migration, and the adapter reads only the logs of the batch it
interprets, so no historical ingest fetch is needed. In v0.4.0 it shares the
release's one Interpret and Project redo pair with the other hash-rotating
changes in the bundle: run one pair under a binary that holds all of them.
After the redo such a name serves its registry owner as `owner` and `manager`,
or no owner when the parent set it to zero, carries no `ens_v1.wrapper_state`, and is listed under its registry owner
instead of the old token holder; a Graveyard sent a cleared subname's surviving
token is no longer listed as its manager. The Project redo also recomposes a
subname that was unwrapped and whose registry record was later given to
another owner: it now serves that registry owner as `owner`, not the holder it
was unwrapped to.

### Token holder of a lease with no name surface in the address index

The build that indexes the token holder of a `.eth` or Basenames lease with no
[name surface](glossary.md#surface-name-surface) (TYR-201) changes
`crates/project/src`, so it rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every chain.
A registrar `Transfer` of such a lease now writes its row in
`project_address_name_fold` (the per-name summary of the addresses that hold or
control a name) under the lease's `<namespace>:<namehash>` id, so the recipient, who holds the
token while the previous holder keeps the registry record until `reclaim`
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L171-L174 @ ens_v1@91c966f)
(upstream: .refs/basenames/src/L2/BaseRegistrar.sol:L319-L330 @ basenames@1809bbc),
reaches the address index beside the registry owner. Normalized events do not
change. Finish the full-history Interpret redo and the Project redo it installs
before the matching API serves; in v0.4.0 it shares the release's one Interpret
and Project redo pair with the other hash-rotating changes in the batch. Stamp no
Ingest redo: it changes no manifest, watch set, start block, table or
schema-migration, and Project reads only retained normalized events. It needs no
environment change and no historical ingest fetch. It changes no API response
until the build of
[the lease holder of a registry child with no name surface](#lease-holder-of-a-registry-child-with-no-name-surface),
which serves the token holder these rows add.

### ENSv2 registries read whole only when their suffix moves

The build that stops the lookahead loader from reading a whole ENSv2 registry
for a batch that leaves the registry's
[name suffix](glossary.md#ensv2-name-suffix-walk) unchanged (TYR-202, see
[Interpret process memory](storage.md#interpret-process-memory)) changes the
ENSv2 name refresh in `crates/adapters/src`, so it rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every
chain. Names do not change: a token whose registry's suffix walk is unchanged
keeps its name unless the batch touches it for its own reasons, such as its
expiry, release or replacement, which still refresh it, and both loaders apply
the same rule. The build also
fixes which resource is current for a name that both an ENSv1 registration and
an ENSv2 token hold, such as a name moved to ENSv2 whose ENSv1 registration is
renewed afterwards. Before, an ENSv1 event could make the ENSv1 resource current
and the ENSv2 token's resource came back only if a name refresh happened to
reach that token, which depended on batch boundaries and on unrelated registry
changes. Now the ENSv2 token's resource stays current immediately, as a full
refresh of every name elects, so the result no longer depends on how the history
was batched. No stored event reads this choice today; it keeps the state
consistent for any that will. It adds no schema-migration, table, index,
manifest or setting, so stamp no Ingest redo. In v0.4.0 it shares the release's
one Interpret and Project redo pair with the other hash-rotating changes in the
bundle. A batch that touches an ENSv2 registry without moving its name suffix
now reads only the history of the names and tokens it touches instead of the
whole registry's, so a lookahead redo no longer reads a busy registry whole on
nearly every batch. A batch whose registry suffix does move, or the
first batch with ENSv2 events on a chain, still reads the registry whole and
logs a warning; see [Verify health](runbooks/production-docker.md#verify-health).

### ENSv2 role changes filed under their token

The build that files a role change on one ENSv2 registry token under that
token's [ENSv2 state key](glossary.md#ensv2-state-key) instead of the
registry-level key (TYR-213) changes `crates/adapters/src`, so it rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every
chain. A registry builds a token's access-control resource id from the same
labelhash as its token id, replacing only the low 32 bits
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L678-L694 @ ens_v2_sepolia_20261001@07e55a05)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/utils/LibLabel.sol:L15-L17 @ ens_v2_sepolia_20261001@07e55a05),
so the role change now lands on the token's own key. Before, a token's role
changes sat under the registry-level key, so a lookahead batch touching one
token of a registry could read other tokens' role changes and then those
tokens' histories, and through their subregistries the tokens beneath them. Now such a batch reads the tokens it touches and the registry's
own rows: its creation, upgrades, parent claim and role changes on its root
resource. Stored events change only on ENSv2 registry and root registry
`PermissionChanged` rows, whose `raw_fact_ref.state_scope` and
`raw_fact_ref.interpreter_state_key` change; `/v1/diagnostics/events` shows
those two fields and no product row changes (see
[Cursors And Pagination](api-v1.md#cursors-and-pagination)). It adds no
schema-migration, table, index, manifest or setting, so stamp no Ingest redo. In v0.4.0 it shares the release's
one Interpret and Project redo pair with the other hash-rotating changes in the
bundle. The whole-registry warning now counts a token once under all of its
ids, so its token count no longer includes resource ids.

### Lease holder of a registry child with no name surface

The build that serves the holder of a `.eth` or Basenames lease as the `owner` of a
registry child with no [name surface](glossary.md#surface-name-surface) (TYR-201, see
[subnames](api-v1-routes.md#get-v1namesnamesubnames) and
[names by address](api-v1-routes.md#get-v1addressesaddressnames)) changes only readers in
`crates/storage/src/families`, `crates/storage/src/children` and
`crates/storage/src/address_names`, and the API, all outside the
[interpreter content hash](glossary.md#interpreter-content-hash), so the hash does not rotate.
It needs no schema-migration, no redo, no manifest or environment change and no historical
ingest fetch: it reads the address index rows of
[the token holder of a lease with no name surface](#token-holder-of-a-lease-with-no-name-surface-in-the-address-index)
and the registrar lease rows Project already keeps. While the registrar retains such a
child's lease, its `owner` is the lease's holder, the recipient of its latest token
`Transfer` or else its registrant, and its `manager` stays its registry owner: after a
token transfer without `reclaim`
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L171-L174 @ ens_v1@91c966f),
`GET /v1/addresses/{address}/names`, which lists ENSv1 `.eth` children only, lists the child for
the buyer under `owner` and for the seller under `manager` only, and
`relation=owner&parent=eth&dedupe=registration` counts it for the buyer and not for the
seller. The parent's subnames page serves the buyer as `owner` and the seller as `manager`,
with the same rows and counts. The change is breaking for clients that relied on the seller
counting under `owner`. A released lease, and a child the NameWrapper that named it holds,
are still served for no one.

### ENSv2 registry operator approvals and registry entries

The build that captures ENSv2 registry `ApprovalForAll` and keeps each registry
entry's current token owner (TYR-236, see
[ENSv2 registry operator approvals](manifests.md#ensv2-registry-operator-approvals)
and [ENSv2 registry entries](projections.md#ensv2-registry-entries)) changes
`crates/manifests/src`, `crates/adapters/src`, `crates/project/src` and the
Sepolia `ens_v2_registry_l1` and `ens_v2_root_l1` manifests, so it rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every
chain. Permissions exposure is unchanged: `GET /v1/permissions` still names
`ens_v2_registry_operators` as an unlisted surface. The shared product-history
reader excludes the marked tokenless expiry described below from listing and
counting before pagination; that reader change does not by itself rotate the
interpreter content hash. Besides the approval rows,
stored events gain one kind of row: an `ExpiryChanged` with no name, no resource
and `token_state_absent = true` for an `ExpiryUpdated` whose token the adapter
holds no state for, such as a renewal that revives an unregistered entry or a
renewal of an entry registered before the registry's retained history. It
updates the registry entry row and creates no named lifecycle or ownership
state. `/v1/diagnostics/events` shows it. `GET /v1/events` and the other
product history reads neither list nor count it: the shared history query
omits it before pagination (see
[`GET /v1/events`](api-v1-routes.md#get-v1events)). That reader change is
outside the interpreter content hash. The Mainnet and Base
manifests are unchanged, so those chains get the hash rotation and its
Interpret and Project redo pair and no Ingest redo.

On Sepolia the two manifest payloads change and the
[compiled watch plan](glossary.md#compiled-watch-plan) widens by the registry
family's `ApprovalForAll` entry, from block `10893181`, and by the same event at
the declared ETHRegistry and RootRegistry from their own start blocks. Roll it
out in this order:

1. Apply schema-migration `20261005140000_project_ens_v2_registry_entries.sql`.
   It adds the empty tables `project_ens_v2_entry_owner` and
   `project_ens_v2_registry_parent` with three indexes and corrects one column
   comment. It rewrites no existing row and needs no prebuild.
2. Start the build. Manifest synchronization records a
   [manifest-authority marker](glossary.md#manifest-authority-marker) on
   Sepolia's Interpret and Project rows and stamps a required Ingest redo from
   block `10893181`, clamped to the chain's first ingest cursor, to the
   published head. That is the same lower bound the
   [Sepolia ENSv2 redeploy](#sepolia-ensv2-redeploy-of-2026-10-01) stamped. The
   redo fetches the one added topic at the admitted registries; size it from
   the range `chain_phase_state` records.
3. Complete that Ingest redo, then the full-history Interpret redo with
   `--attest-watch-set-coverage`, then the Project redo it installs, before the
   matching API serves. This build targets the next hash-rotating release; when
   it ships with other rotating changes, one Interpret and Project redo pair
   discharges them all.

The floor is one value for the family, the earliest start of any admitted
registry on a database that retains Sepolia's history; the manifests document
says how to re-derive it. A deployment whose admitted registries start earlier
must lower the manifest value before it starts the build, or approvals below
the floor stay unfetched. An approval a registry emitted before its own
admission start is not fetched either way; on Sepolia every admitted registry's
first retained log is at its admission start. After the redo, check that
`project_account_approval` holds `authority_kind = 'ens_v2_registry'` rows with
an empty `effective_powers`, that `project_ens_v2_entry_owner` has a row for a
known ETHRegistry name with its current owner, and that no
`AccountPermissionChanged` row names a resolver as its authority contract.

### ENSv2 registry operators and root holders on permission reads

The build that serves ENSv2 registry operators and lists registry root holders
on a registration's permission read changes readers and the API only. It adds
no schema-migration and does not rotate the
[interpreter content hash](glossary.md#interpreter-content-hash), so it needs
no redo of its own. It reads the approval rows and the registry entry rows of
[the build above](#ensv2-registry-operator-approvals-and-registry-entries), so
it must not serve before that build's schema-migration and redo sequence has
completed on the database: until the families are rebuilt, the entry table is
empty and no ENSv2 operator is listed.

The API startup check now requires `bigname_phase.project_ens_v2_entry_owner`.
Grant the API role `SELECT` on it, as in the
[API role grant list](#surviving-services), before starting this API build; a role without
it fails startup.

What changes on `GET /v1/permissions` and `include=role_summary`
([route contract](api-v1-routes.md#get-v1permissions)):

- An ENSv2 registration gains one `grant_relation=operator` row per account,
  other than the owner itself, that its current token owner approved on the
  registry, while the owner has a served grant on the token and the entry has
  not expired: the registry adds the current owner's token roles to each
  operator that owner approved, and reports no owner once the entry's expiry
  has passed. The row has `authority_kind` `ens_v2_registry`, a value the
  account scope did not use before.
  (upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L622-L636 @ ens_v2_sepolia_20261001@07e55a05)
  (upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L350-L352 @ ens_v2_sepolia_20261001@07e55a05)
- A `name` or `registration_id` read of an ENSv2 registration gains the
  registry's root holders as `root` rows of that registration, because a
  role check on a token reads the caller's root roles together with its token
  roles. Its row count and pages change. `role_summary` does not repeat them.
  (upstream: .refs/ens_v2_sepolia_20261001/contracts/src/access-control/EnhancedAccessControl.sol:L454-L465 @ ens_v2_sepolia_20261001@07e55a05)
- A registration of a manifest-declared ENSv2 registry stops reporting
  `ens_v2_registry_operators` and reports `["resolver_approvals"]`. A
  registration of a discovered registry, a discovered registry's root and an
  address-only read keep the code.

### v0.4.0 rollout

v0.4.0 carries four hash-rotating builds: the end of NameWrapper authority
when the registry record leaves NameWrapper (TYR-147 and TYR-100), the
token-holder index for leases with no name surface (TYR-201), the ENSv2
suffix-walk reads (TYR-202) and
[ENSv2 role changes filed under their token](#ensv2-role-changes-filed-under-their-token)
(TYR-213). The last changes stored events only in two `raw_fact_ref` fields of
ENSv2 registry and root registry `PermissionChanged` rows, which
`/v1/diagnostics/events` shows; no product row changes. It also carries the builds from
[Ingest redo after a killed supervisor](#ingest-redo-after-a-killed-supervisor)
through [released registrar children](#released-registrar-children), the
lookahead loader's read-path changes and the
[lease holder of a registry child with no name surface](#lease-holder-of-a-registry-child-with-no-name-surface),
and the optional [walk index set](#walk-index-set) operator scripts (TYR-209),
none of which rotates the hash. Deploy
it with the
[planned migration and fingerprint boundary](runbooks/production-docker.md#planned-migration-and-fingerprint-boundary).
From v0.3.0:

- The [interpreter content hash](glossary.md#interpreter-content-hash) rotates
  once for every chain. Run one full-history Interpret redo and the Project redo
  it installs under the v0.4.0 binary before the API serves, and record the new
  hash in the release record. The [walk index set](#walk-index-set) scripts are an
  optional step of that redo: `drop.sql` once the Interpret redo has started,
  `install.sql` before Interpret completes, as the runbook's planned boundary
  describes.
- Stamp no Ingest redo. No build since v0.3.0 changes a manifest, watch set or
  start block, so manifest synchronization records no
  [manifest-authority marker](glossary.md#manifest-authority-marker) and no
  historical ingest fetch is needed.
- Apply two schema-migrations in step 4,
  `20261003120000_normalized_events_record_id_attribution_indexes.sql` and
  `20261003130000_project_lifecycle_event_namehash_index.sql`. On a large
  initialized database, prebuild their indexes concurrently first, as
  [history record attribution indexes](#history-record-attribution-indexes) and
  [released registrar children](#released-registrar-children) describe; without
  the prebuild, the plain builds block Interpret's and Project's writes until
  they commit. The four hash-rotating builds add no schema-migration.
- From a build before v0.3.0, the deploy also carries v0.3.0's requirements
  and every earlier section's since that build: their schema-migrations and
  index prebuilds, including the
  [retired resolver alias path](#retired-resolver-alias-path)'s refusal to drop
  a table that still has rows; the manifest-authority markers that the
  [Sepolia ENSv2 redeploy of 2026-10-01](#sepolia-ensv2-redeploy-of-2026-10-01),
  [resolver implementation start blocks](#resolver-implementation-start-blocks)
  and [default reverse names](#default-reverse-names) record; and the required
  Ingest redos the redeploy and default reverse names stamp. Complete every
  stamped Ingest redo first, sized from the ranges `chain_phase_state` records
  after the first start. One full-history Interpret redo with
  `--attest-watch-set-coverage` under the v0.4.0 binary, and the Project redo it
  installs, then discharge every rotation and marker in between.

### Walk index set

The build that adds [`ops/walk-index-set`](../ops/walk-index-set/README.md) (TYR-209, see
[walk index set](storage.md#walk-index-set)) adds two operator scripts, documentation and
tests. It changes no file the [interpreter content hash](glossary.md#interpreter-content-hash)
covers, so the hash does not rotate, and it adds no schema-migration, environment setting or
runner behavior, so it needs no redo and no historical ingest fetch. Deploying it changes
nothing until an operator runs the scripts.

The scripts are an optional step for a from-zero walk or a full-history Interpret redo:
`drop.sql` drops the 38 `normalized_events` indexes Interpret does not read, so Interpret
maintains 17 indexes on the table instead of 55, and `install.sql` rebuilds them concurrently with their
reviewed definitions and analyzes the table before Project runs. `drop.sql` refuses while any
chain on the database may be served. Rebuilding takes a pass over the table per index; on a
large database, schedule it before Project starts, as the
[production runbook](runbooks/production-docker.md#planned-migration-and-fingerprint-boundary)
describes. Without the rebuild no row changes, but Project reads more slowly and an API read
that needs a dropped index may exceed `BIGNAME_API_DB_STATEMENT_TIMEOUT_MS`.

### Registry pointing a label at itself

The build that treats a discovery pointer at its own emitter, such as a
registry pointing one of its own labels at itself as that label's subregistry,
as a pointer with no target (TYR-222, see
[discovery admission](manifests.md#discovery-admission)) changes `crates/adapters/src`, so it
rotates the [interpreter content hash](glossary.md#interpreter-content-hash)
for every chain. Before, such a `SubregistryUpdated` from a manifest-declared
registry stopped Interpret with
`SubregistryUpdated produced a non-announcement self-edge of kind subregistry`.
The 2026-10-01 Sepolia `ETHRegistry` emitted one at block 11840453 (transaction
`0xea03502e4a0eaa4a65c2021bb5d9f77bfb531c4568805e09054454c34607454e`, log 122,
pinned in the
[interpreter fixture](../crates/adapters/tests/fixtures/interpreters/v2-registry-self-subregistry.json))
and again at block 11840461 (transaction
`0xae61dbac6716e749f0d6a2f3560adc2aaa7b7a81d3ba5288809c3737b4a3793e`, log 90,
pinned in the same fixture), so every
build that admits that deployment, including v0.4.0, stops Sepolia there. Now
the pointer closes the label's previous `subregistry` edge and opens none, for
a manifest-declared or a discovery-admitted registry alike, and Interpret
continues. A name below that label walks back into the parent registry and
reads the parent's own entries (`x.label.eth` reads `x`'s entry), so its
subnames alias the parent's children rather than living under a registry of
their own; the self-pointer gives the label no canonical registry and no new
canonical suffix, and bigname models no alias subtree through it. A
discovery-admitted registry's self-pointer used to add an
operator diagnostic row in `interpret_decode_skips`; this build writes none. A
`resolver` or `proxy_implementation` pointer at its own emitter, which also
stopped Interpret for a manifest-declared emitter, now closes the previous edge
and opens none in the same way, with a logged warning and no diagnostic row.
Rows that earlier builds wrote stay, because the table is append-only and keyed
by the content hash. Normalized events do not change: the `SubregistryChanged`
event is written as before. It adds
no schema-migration, table, index, manifest or setting, so stamp no Ingest
redo.

### v0.4.1 rollout

v0.4.1 is v0.4.0 plus the
[registry pointing a label at itself](#registry-pointing-a-label-at-itself)
build. Deploy it with the
[planned migration and fingerprint boundary](runbooks/production-docker.md#planned-migration-and-fingerprint-boundary).
From v0.4.0:

- The [interpreter content hash](glossary.md#interpreter-content-hash) rotates
  once for every chain. Run one full-history Interpret redo and the Project redo
  it installs under the v0.4.1 binary before the API serves, and record the new
  hash in the release record. A bounded redo range cannot adopt a new hash. The
  [walk index set](#walk-index-set) scripts are an optional step of that redo,
  as in v0.4.0.
- Stamp no Ingest redo and apply no schema-migration.
- A Sepolia database that stopped at block 11840453 under v0.4.0 continues
  past it under v0.4.1, after that redo.
- From a build before v0.4.0, the deploy also carries the
  [v0.4.0 rollout](#v040-rollout)'s requirements. The one full-history
  Interpret redo and its Project redo under v0.4.1 discharge both rotations.

### Manifest sync index

The build that indexes the manifest sync's startup read (TYR-220, see
[walk index set](storage.md#walk-index-set)) changes the normalized-events baseline, one
schema-migration, the walk index set lists and their checks, all outside the
[interpreter content hash](glossary.md#interpreter-content-hash), so the hash does not rotate
and it needs no redo, no manifest or environment change and no historical ingest fetch. At every
start the phase runner's manifest sync reads the latest `SourceManifestUpdated` event of each
manifest. Without an index on `(source_manifest_id, event_kind)`, PostgreSQL walks the primary
key backward from the newest event, and because those events were written near the start of the
walk, each probe reads most of `normalized_events`. On a mainnet-size table (about 109 million
rows) a runner start spent over an hour in that read before doing any work; with the index it
finishes in seconds. Sepolia-size tables pay seconds without it.

`20261004120000_normalized_events_manifest_idx.sql` adds `normalized_events_manifest_idx` on
`normalized_events (source_manifest_id, event_kind, normalized_event_id DESC)`, partial on
`source_manifest_id IS NOT NULL`, the name and definition the retired public-schema baseline
gave it. It joins the [walk index set](glossary.md#walk-index-set), so `ops/walk-index-set/drop.sql`
keeps it. The schema-migration is a plain `CREATE INDEX` that scans all of `normalized_events`
while holding a SHARE lock on it until the schema-migration commits, which blocks Interpret's
writes. On a mainnet-size database the prebuild is required: build it concurrently first,
outside a transaction, while the phase runner and API keep running (on the mainnet table above
the concurrent build took about four minutes and the index is about 6 GB):

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS normalized_events_manifest_idx
    ON bigname_phase.normalized_events (source_manifest_id, event_kind, normalized_event_id DESC)
    WHERE source_manifest_id IS NOT NULL;
```

Then apply the schema-migrations with `--target-version 20261004120000` and the same
`lock_timeout`, `statement_timeout` and retry procedure; it finds the index and skips the build.
A database that already carries this index under this name and definition, for example one
prebuilt before this build, converges the same way. On a small database, such as a Sepolia one,
the plain build may instead run with the phase runner and redo processes stopped.
`CREATE INDEX IF NOT EXISTS` matches the name only, so the schema-migration then checks that the
name is an index on `normalized_events` that is `indisvalid` and `indisready` with the reviewed
`pg_get_indexdef`, and fails without recording itself otherwise. To recover, drop the named
relation (an interrupted concurrent build leaves an invalid index: confirm in
`pg_stat_progress_create_index` that no build is still running, then `DROP INDEX CONCURRENTLY`
it), rebuild it with the statement above and apply the schema-migrations again. A runner started
before the index exists behaves the same, only slower at start. API standbys receive the index
through replication.

### Registry root role changes in history

The build that serves ENSv2 registry root role changes (`RootPermissionChanged`) as `permission`
history rows (see [permission change values](api-v1-routes.md#permission-change-values))
changes the API, `crates/storage/src/history`, the normalized-events baseline, one
schema-migration, the address-history and walk index set scripts and their checks, all outside
the [interpreter content hash](glossary.md#interpreter-content-hash), so the hash does not rotate
and it needs no redo, no manifest or environment change and no historical ingest fetch. Stored
rows do not change; the API starts serving rows it already had. `GET /v1/events`, a registry's
`contract_address` history and its overview's `counts.events` gain the registry's root role
changes, and address history in `both` or `registration` scope with the `role_holder` relation
gains the address's own. Only the Sepolia manifests admit ENSv2 sources today, so responses
change only there.

`20261005120000_normalized_events_address_root_permission_idx.sql` adds
`normalized_events_address_root_permission_idx`, keyed by the lowercased subject, then the block
and log position, and partial on activated, readable `RootPermissionChanged` rows. Address
history needs it: without it every address history page and count that includes root role
changes (`both` or `registration` scope with the `role_holder` relation) scans
`normalized_events`. It
joins the walk index set's drop list. The index holds one entry per retained root role change and
none on a chain without ENSv2 sources, so its size, and the disk the build needs, follow the
number of root role changes rather than the size of `normalized_events`; check that count first
(`SELECT count(*) FROM bigname_phase.normalized_events WHERE event_kind = 'RootPermissionChanged'`,
which itself scans the table). The plain build in the schema-migration costs one scan of
`normalized_events` under a SHARE lock, which blocks Interpret's writes for that scan. The
concurrent build costs two scans plus waits for transactions open at each phase, without
blocking writes, so on a large
initialized database rerun [`ops/address-history-indexes/install.sql`](../ops/address-history-indexes/README.md)
first, outside a transaction, while the phase runner and API keep running. It finds the three
existing address-history indexes and builds only this one, concurrently, then checks all four.
Then apply the schema-migrations with `--target-version 20261005120000` and the same
`lock_timeout`, `statement_timeout` and retry procedure; it finds the index and skips the build.
On a small database the plain build may instead run with the phase runner and redo processes
stopped. The schema-migration checks that the name is an index on `normalized_events` that is
`indisvalid` and `indisready` with the reviewed `pg_get_indexdef`, and fails without recording
itself otherwise; the runbook's recovery applies. Start the new API only after the
schema-migration has applied. API standbys receive the index through replication.

### Name surfaces without raw label bytes

The build that lets a [name surface](glossary.md#surface-name-surface) exist before the raw
bytes of its labels are known changes the identity baseline, one schema-migration, the adapter
surface model and Interpret's surface writer, redo re-anchoring and flag recompute
([storage](storage.md#name-identity-and-raw-evidence)). Those sources are inside the
[interpreter content hash](glossary.md#interpreter-content-hash), so the hash rotates for
every chain. No adapter produces a surface without raw bytes yet: a re-derivation under this
build writes the same surfaces, bindings and normalized events as before, and each surface
additionally names its [preimage witness](glossary.md#preimage-witness).

`20261005130000_name_surfaces_optional_raw_evidence.sql` drops `NOT NULL` from
`name_surfaces.raw_name`, `raw_labels` and `dns_encoded_name`, adds the nullable
`preimage_event_identity` column, replaces the label-count check with
`name_surfaces_raw_evidence_check`, and fills the new column for each existing row that has
a canonical `PreimageObserved` event on a canonical block, from the earliest one. A row with
no such event keeps a NULL witness; the full-range Interpret redo below fills it if the
replay observes the name's bytes. No existing row loses a value. The
schema-migration takes an ACCESS EXCLUSIVE lock on `name_surfaces` and holds it while the
backfill and the new check's validation of every row run. The backfill is one statement: it
reads every canonical `PreimageObserved` event with a name, joins each to its
`chain_lineage` row, keeps the earliest per chain and name, and joins that result to
`name_surfaces`. Its cost follows the amount of preimage history as well as the number of
surfaces, and the plan PostgreSQL chooses has not been measured at production size; time it
on a copy of the database first. Apply it with
the phase runner, redo processes and API stopped, with the same `lock_timeout`,
`statement_timeout` and retry procedure as the other schema-migrations and `--target-version
20261005130000`; it is not a concurrent step.
A binary from before this build can still read and write the migrated table, because it
writes all three raw columns on every row.

After the schema-migration, an existing deployment finishes the full-range Interpret redo and
the stamped Project redo the rotation installs before the matching API serves, as the
[handoff](#phase-runner-configuration) describes. This build targets the next hash-rotating
release; when it ships with other rotating changes, one redo pair discharges them all.

### Expiry selector on the name summary

`20261005150000_project_name_summary_expiry_selector.sql` adds two columns to the
[name summary](glossary.md#name-summary), `project_name_summary.expiry_listable` and
`project_name_summary.public_authority`, and two partial indexes over them,
`project_name_summary_expiry_idx` on `(namespace, expires_at, logical_name_id, chain_id)` and
`project_name_summary_authority_expiry_idx` on
`(namespace, public_authority, expires_at, logical_name_id, chain_id)`, both
`WHERE expiry_listable AND expires_at IS NOT NULL`. The family step fills the columns from the
same composition as the rest of the summary.
[`GET /v1/names`](api-v1-routes.md#get-v1names) selects each page's names by them (see
[Expiry listing reads the selector](#expiry-listing-reads-the-selector)).

The composition that fills the columns lives in hashed storage sources
(`crates/storage/src/families`), so this build rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) and needs a full re-derivation.
Stop the phase runner, apply the schema-migration, then start the new build. On a database
without the columns the schema-migration resets every owned key family with the
[family marker](glossary.md#family-marker), undo journal and repair records, exactly as
[the owner column's schema-migration](#registry-label-owner-filters) does and under the same
`EXCLUSIVE` lock on the marker table, held to commit. It is a blocking maintenance
schema-migration: in one transaction it waits for the locks it needs behind any transaction
already holding them, deletes every family row, alters the summary table and builds both
indexes (on the emptied summary), so how long it runs depends on those transactions and on the
volume of family data. Run it in a maintenance window. The next family run
rebuilds the families and writes every selector; fenced routes answer `409 stale` until it
finishes. The reset adds no second rebuild, because the rotated hash rebuilds the families
anyway. Do not run the previous build against the migrated schema: its family writer inserts
summary rows by column name and fails on the new `NOT NULL` column. The reverse order does
not fail: the new build's writer run against a schema without the columns drops the two values
it has no column for and publishes summaries with no selector, so apply the schema-migration
before the new build ever starts. API requests that read the
name summary or lock the marker wait for the schema-migration, up to their timeouts.

### Expiry listing reads the selector

The build that makes [`GET /v1/names`](api-v1-routes.md#get-v1names) select its names from the
[name summary](glossary.md#name-summary)'s expiry selector changes reader sources only
(`crates/storage/src/families/name/list.rs`, `list/expiring.rs` and
`crates/storage/src/name_current`), all outside the
[interpreter content hash](glossary.md#interpreter-content-hash): it does not rotate the hash
itself and needs no redo, manifest or environment change. It depends on the selector columns
of [the previous entry](#expiry-selector-on-the-name-summary), so it ships in the same
release, after that entry's schema-migration and the re-derivation it requires. The route's
contract does not change: the same rows, order, cursors and errors. A page composes at most
`page_size + 1` names.

`20261005160000_project_families_drop_expiry_walk_indexes.sql` drops
`project_lifecycle_event_expiry_idx`, `project_lifecycle_event_inexact_expiry_idx` and
`project_wrapper_state_expiry_idx`, which only the previous reader's event walk read. No other
statement, the [walk index set](../ops/walk-index-set/README.md) and no index installer under
`ops/` names them; the `expiry_seconds` columns stay. It also rewords the comment on
`project_name_summary.public_authority`. Each `DROP INDEX` takes a brief `ACCESS EXCLUSIVE`
lock on `project_lifecycle_event` or `project_wrapper_state` and waits behind transactions
that hold the table, so apply it with the selector schema-migration while the phase runner is
stopped, with the same `lock_timeout`, `statement_timeout` and retry procedure as the other
schema-migrations. Rollout order: stop the phase runner, apply both schema-migrations, start
the new phase runner and the new API. The new API must not start before
`20261005150000` has applied: its listing reads the selector columns and fails without them.
After the schema-migrations and until the family rebuild publishes, the listing answers
`409 stale`, as every fenced route does. An API from before this build still answers the
listing after the indexes are dropped, by scanning the two tables, so it is slower there and
nowhere else; replace it rather than leave it running.


### ENSv1 registry node identity production

The producer now establishes a name identity from an admitted ENSv1 `NewOwner`
whose complete labelhash path is proven from the root or a directly witnessed
ancestor. This changes Interpret output and Project's named inputs. Rollout
requires a full Interpret re-derivation followed by full Project re-derivation
under the new interpreter content hash; a bounded replay of recent owner changes
cannot recover all historical ancestor paths or repair all older same-block
preimage witnesses. Keep the preceding compatible publication until both phases
finish and ordinary publication admission accepts the new generation.

Apply `20261005190000_name_surfaces_byte_shadow_path.sql` with the normal schema
upgrade. It narrowly permits a shadow with empty decoded text, a nonempty full
hash path and a nonempty byte witness. It neither backfills a path nor relaxes
active raw-backed or unknown-byte bundles. Full Interpret re-derivation repairs
legacy paths from the actual bytes. Witness repair uses the earliest surviving
byte observation's plain block timestamp and orders event identities separately,
including replacement within one block.

Admitted registry histories must begin at their declared deployment bounds.
Missing ancestry is not synthesized from imports, arbitrary owner/resolver logs,
or guessed `.eth` suffixes. A deployment that omits the ancestor's actual path
must restore that intake coverage before claiming complete node production.
The shared reader policies for imports, bracketed exact inputs, search fragments,
parent filters and between-page spelling changes remain as documented in
[API v1](api-v1.md). Capacity and full rebuild measurements remain separate
release gates; the schema upgrade alone does not satisfy them.

### Hydration only at the head

The build that makes [hydration](glossary.md#hydration) run only on the head
block changes `crates/project/src`, so it rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every
chain. It carries one schema-migration,
`20261005180000_project_hydration_schedule.sql`, and no manifest change,
watch-plan change or environment variable; no API response shape changes.

The schema-migration adds hydration's scheduling columns: `attempt_limit` and
`attempt_failures` on `project_reverse_tuple`, `hydration_limit` and
`hydration_failures` on `project_node_record_value`, and a copy of each
failure count on the two hydration work indexes. They are nullable and added
without a default, so no row is rewritten and no family is reset; on an empty
schema-migration database it is a no-op and `phase-runner init-schema`
installs the same columns. It takes the family marker table in `EXCLUSIVE`
mode until it commits. Apply it with the runner stopped and before the new
binary starts: hydration selection now reads these columns directly and fails
if they are absent. The generic family writer also cannot persist scheduling
fields missing from the schema. A previous binary on the new schema leaves
the columns null, which reads as no limit.

Behavior changes on `ethereum-mainnet`, the only hydrated chain
([follow-only hydration](projections.md#follow-only-hydration)):

- Project no longer calls the hydration endpoint for blocks it applies while
  catching up. Before this build every such block read up to 250 text
  selectors and up to 250 reverse tuples of the rolling refresh, plus the
  tuples it changed, at its own block hash; against an endpoint without that
  block's state each read failed, cleared the reverse name it was refreshing
  and recorded a failed attempt on the text selector.
- An RPC batch that fails as a whole no longer clears hydrated reverse names.
  A served primary name can therefore be the last one successfully observed
  rather than absent while the endpoint fails. Against an endpoint that does
  not serve the block nothing is written at all. Against one that answers
  other calls at the block, the failed batch is split, within a call and time
  limit per block, and what is still unread records only where to resume. A
  call that fails inside an answered aggregate still clears its value.
- Old waiting work receives 63 of the 250 text selection slots and a rounded-up
  quarter of each kind's call budget, before new arrivals can use that time.
  Unused shares stay available. A failed child response waits 7,200 blocks
  before retry; fresh selector evidence clears obsolete scheduling state.
  Outer failures keep the separate non-observation and split policy above.
- Seven hydration metrics and two `warn` log lines are new
  ([Project family work](runbooks/pipeline-monitoring.md#project-family-work)).
  The hydration HTTP client now has a 5-second connect and 10-second total
  timeout.

Adoption and restart plan for an existing deployment, following the
[planned migration and fingerprint boundary](runbooks/production-docker.md#planned-migration-and-fingerprint-boundary):

1. Stop the supervised phase runner. Do not run a binary of the previous hash
   against the database again once the next step has started, and do not
   alternate the two: a rebuild left part-way by one hash is not resumed by the
   other.
2. Apply the release's schema-migrations, `20261005180000` among them.
3. Under the new binary, run the full-history Interpret redo and then the
   Project redo it installs, to completion, as for any rotation. A bounded
   range cannot adopt a new hash. Neither redo needs
   `BIGNAME_PHASE_RUNNER_HYDRATION_RPC_URLS`: replay and rebuild make no
   hydration call.
4. Start the supervised phase runner with the hydration URL configured, and
   the matching API once the family publication is live.

The rebuild starts every hydrated value from the event-derived baseline: text
overlays are empty and event-silent reverse names are absent, including on the
block the rebuild ends on, which is not hydrated. Values return as new blocks
arrive after the restart, 250 text selectors per head block at most, with the
reverse tuples in rotation beside them. How long that takes depends on the
head blocks that arrive and on the endpoint, so it is not a fixed time; watch
`phase_runner_project_hydration_selectors_total`. A release that rotates the
hash for another change discharges this rotation with the same redo pair.

### WrapperRegistry permission reader upgrade

The reader additionally needs `SELECT` on
`bigname_phase.project_ens_v2_registry_parent`. Before restarting an existing
API role, apply the grant below on the primary and allow it to replay on any
serving standby. Fresh role setup above already includes it. Startup preflight
refuses an API role without the grant.

```sql
GRANT SELECT ON bigname_phase.project_ens_v2_registry_parent TO bigname_api;
```

Schema-migration `20261005200000_registry_permission_history_indexes.sql`
installs four read-only normalized-event indexes for registry origin, ordinary
announcement and upgrade-disqualifier probes, plus the parent root-grant lookup index on
`project_grant`. Each populated target table requires its corresponding indexes.
Before applying the migration on an initialized database, run
[`ops/registry-permission-indexes/install.sql`](../ops/registry-permission-indexes/install.sql)
outside a transaction. It builds missing indexes concurrently and validates the
whole set; follow its [ordered prebuild, headroom and recovery instructions](../ops/registry-permission-indexes/README.md).
The schema-migration validates every index against its actual target relation,
refuses a populated target with a missing index or any invalid definition,
then adopts a complete set without rebuilding or changing its OIDs. Empty
schemas build directly. The independent
factory-origin retention and UserRegistry implementation metadata ship in the
held content-hash rotation and require its normal full Interpret/Project
rebuild. The existing compiler also adds the migration family’s two topics at
the UserRegistry implementation address from block `11820439`; complete the
required Ingest repair first. An earlier release-wide repair boundary already
covers this start. See the [measured watch-plan change](manifests.md).
Metadata and retained origins do not replace ordinary registry
announcement admission or introduce pre-initialization approval capture.

### Wrapper expiry in the bounded names listing

The integrated expiry-selector reader attaches the stored wrapper expiry before
serving scalar or multi-window `/v1/names` pages. It uses the existing batched
reader on the page's snapshot, without loading resolution topology or expanding
the `page_size + 1` composition bound. This preserves the `ens_v1.wrapper_expires_at`
contract for backed, lapsed and unwrapped entries. The correction changes reader
sources only and does not rotate the interpreter content hash itself, add a
schema-migration or require an additional redo. It ships within the release's
existing hash rotation and schema-migration sequence described above.

### ENSv1 intermediary migration and retired registrar renewal

The migration adapter now selects the exact terminal controller-entry and
cleanup transfers while preserving earlier ordinary transfers in the same
transaction. The renewal adapter applies the existing same-lease retirement rule before
creating a new ENSv1 binding from later name readability. Actual renewal and
expiry observations remain available. This changes `crates/adapters/src` and
rotates the [interpreter content hash](glossary.md#interpreter-content-hash) for
every chain, without changing the schema, manifests or watch coverage. Deploy
matching runner and API binaries and finish the full-history Interpret redo
and the Project redo it installs before serving the new generation, following
the [planned migration and fingerprint
boundary](runbooks/production-docker.md#planned-migration-and-fingerprint-boundary).
One redo pair under the final combined release covers this correction and
other changes in that release; an earlier hash does not. Preserve raw facts
and verify that intermediary migrations publish their current ENSv2
registration with no active ENSv1 predecessor, including after a later ENSv1
renewal of that retired lease.

### Durable search derivation rollout

The durable search schema requires a full Interpret re-derivation under the
new compiled fingerprint followed by a Project rebuild. Install the schema
first, keep API readiness fenced during re-derivation, and admit the candidate
only after both phases publish complete matching state. The migration does not
backfill a plausible search payload from old summaries or mark an empty lexical
index ready. The shared field shaper, token writer, identity hooks and Project
writer participate in the interpreter fingerprint; fresh build outputs must
prove the rotation and unchanged deployment-profile hashes.

After applying `20261005210000_durable_name_search.sql`, grant the existing
API role read access to the new lexical tables before starting the new API:

```sql
GRANT SELECT ON TABLE
    bigname_phase.name_search_documents,
    bigname_phase.name_search_postings
TO bigname_api;
```

New API roles receive these privileges in the provisioning block above. Startup
preflight refuses to serve when either table is unreadable.

### Retained ENSv1 descendant resolution paths

The shared composition now follows the current ENSv2 path before serving retained
ENSv1 descendant records. The composition, its registry/mirror/identity helpers
and Project's affected-name selection are interpreter fingerprint inputs. This
rotates the compiled hash for every chain and requires a full-history Interpret
redo followed by the Project redo it installs under matching runner/API binaries.
Use the [planned fingerprint boundary](runbooks/production-docker.md#planned-migration-and-fingerprint-boundary)
and keep existing readiness fences intact. No schema-migration, watch-plan,
manifest/admission or raw-intake change is introduced by this correction. Do not
mark old rows ready under the new hash or treat a recent parent replay as a full
re-derivation. Validate retained mirror/direct paths, disconnected descendants,
wrapper rebinding/unwrap eligibility, and no-child-write expiry after publication.

### Search refresh pages by cursor

Interpret, the normalization-flag recompute and the label-preimage import
refresh the search documents of the names a write affects. Each page statement
of that refresh used to carry the whole set of affected names. A redo from a
chain's first block affects every name on the chain, so on a chain with millions
of names its first batch could not finish. The refresh now writes the affected
names once into a temporary table, and each page statement carries only a
cursor.

The stored documents and postings are the same, row for row. No schema-migration,
manifest or watch-plan change is included. The change edits
`crates/storage/src/identity_search.rs` and
`crates/storage/src/identity_search/documents.rs`. Both are inputs of the
[interpreter content hash](glossary.md#interpreter-content-hash), so the compiled
hash rotates for every chain. A database derived under the previous hash needs
the full-history Interpret redo and the Project redo it installs before the new
binaries serve it. Follow the [planned fingerprint
boundary](runbooks/production-docker.md#planned-migration-and-fingerprint-boundary).

The temporary table belongs to the database connection. The first refresh on a
connection creates it, PostgreSQL empties it at each commit, and it goes away
when the connection closes. The database role of each of those writers must be
able to create temporary tables, which PostgreSQL allows every role by default.
Creating the table runs a `DO` block, so the role also needs `USAGE` on the
`plpgsql` language, which every role has by default.
A refresh over N names writes N rows of temporary table and index on the
database host until its transaction ends. Budget about 300 bytes of disk per
affected name for a full-history redo.

### ENSv2 state key reads probe once per key

The [lookahead loader](glossary.md#lookahead-loader) reads the events filed
under each requested [ENSv2 state key](glossary.md#ensv2-state-key). That read used to test all
requested keys at once with one array overlap. The planner does not use the
statistics of a partial expression index such as
`normalized_events_v2_key_probe_idx`, so it costed the overlap by the number of
keys alone. Above a few hundred keys, a custom plan read every earlier ENSv2
event of the chain and filtered them, and batches at a dense ENSv1→ENSv2
migration range on Sepolia spent most of their time there. The read now probes
the index once per requested key.

The loaded events are the same, row for row. No schema-migration, index,
manifest or watch-plan change is included. The only product-code change is to
`crates/interpret/src/load/lookahead/events.sql`, which is not an input of the
[interpreter content hash](glossary.md#interpreter-content-hash), so the hash
does not rotate and no redo is needed. Without a valid
`normalized_events_v2_key_probe_idx` each requested key now scans
`normalized_events`. Keep `BIGNAME_INTERPRET_FORCE_FULL_STATE_LOADER=true`
while the index is missing, as
[ops/v1-lookahead-indexes/README.md](../ops/v1-lookahead-indexes/README.md)
describes.

### ENSv1 registry resolver pointer on name rows

The build that serves `ens_v1.resolver`
([naming dictionary](api-v1.md#naming-dictionary)) writes the node's ENSv1
registry pointer into the composed name row, and the stored search and lookup
rows carry it. It adds no schema-migration, manifest change or historical
ingest fetch. The composition (`crates/storage/src/families/name/compose.rs`
and `serving.rs`), the `ens_v1` object (`crates/storage/src/public_name_fields/ens_v1.rs`)
and the numeric chain ids it serves (`crates/domain/src/chain_identity.rs`)
are inputs of the [interpreter content hash](glossary.md#interpreter-content-hash),
so the compiled hash rotates for every chain. The same build moves the
record-inventory selection (`crates/storage/src/families/records/inventory_selection.rs`)
into one function that the resolver records route shares. That changes no
selected record. A database derived under the
previous hash needs the full-history Interpret redo and the Project redo it
installs before the new binaries serve it. Follow the [planned fingerprint
boundary](runbooks/production-docker.md#planned-migration-and-fingerprint-boundary).
Until the redo publishes, the fenced name routes answer `409 stale`.

Once the redo publishes, check on Sepolia that a `.eth` name whose ENSv2
reservation has lapsed while its lease is in grace serves
`unresolvable_reason: no_live_ens_v2_entry` and no top-level `resolver`, while
`ens_v1.resolver` names the resolver its ENSv1 registry record points at.

### Filter position limit for range log queries

The build that splits range log queries at a filter position limit (see
[the RPC settings](#phase-runner-configuration)) adds
`BIGNAME_INGEST_RPC_LOG_FILTER_POSITION_LIMIT`, with a default of 500. It edits
no file the [interpreter content hash](glossary.md#interpreter-content-hash)
covers and adds no schema-migration, so the hash does not rotate and no redo is
needed. A provider's refusal of an `eth_getLogs` filter that lists too many
addresses or topics in one position is now retried as a transient error. It no
longer stops the chain as a data integrity fault. Repeated retry warnings
whose `reason` field is `filter_position_cap` mean the provider's cap is below
the limit, so lower the limit. A provider with no per-position cap can take a
higher limit to avoid split queries.

### The runner refreshes `normalized_events` statistics

An Interpret redo deletes a chain's events in the redo range and writes them
again, batch by batch. When PostgreSQL analyzes `normalized_events` in between,
while none of the chain's ENSv2 events is live, it records the ENSv2 partial
indexes as holding no rows (`pg_class.reltuples` is 0) although their pages
stay allocated. Once the events are back the planner still believes those
indexes are empty. The [lookahead loader](glossary.md#lookahead-loader)'s read
of [ENSv2 state keys](glossary.md#ensv2-state-key) then stops probing
`normalized_events_v2_key_probe_idx`. For each requested key it reads every row
of another ENSv2 index and tests the key array as a filter. The plan stays
that way until the next `ANALYZE` of the table. The test
`ensv2_key_arm_recovers_its_probe_after_a_refresh` in
`crates/interpret/src/load/lookahead_query_tests.rs` reproduces both the plan
and its repair. On Sepolia, redo batches under that plan took minutes per
batch.

The phase runner now runs `ANALYZE normalized_events` itself between Interpret
batches, in a normal run and in a redo:

- after the first batch of the process that writes an ENSv2 event on the chain;
- again each time the ENSv2 events written since the last refresh reach the
  number the process had written before it, and at least 1,000;
- once when an Interpret redo completes, whatever it wrote.

A redo's first batch, which deletes the redo range, causes no refresh unless it
also writes ENSv2 events. The counts are per chain and kept in memory, so a
restarted runner refreshes again after its first batch that writes an ENSv2
event. A chain with no ENSv2 events is refreshed only when a redo completes.
That refresh sees the ENSv2 indexes empty, so it does not count as the first
one: the chain's first ENSv2 events in the same process still cause a refresh.

Each refresh runs after the batch's progress is recorded, in a transaction of
its own with a `lock_timeout` of 10 seconds and a `statement_timeout` of 120
seconds. `ANALYZE` blocks no read and no write. It waits behind another
`ANALYZE`, a `VACUUM` or an index build on the table. PostgreSQL cancels an
ordinary autovacuum worker that holds the conflicting lock. A worker that runs
to prevent transaction-id wraparound is not cancelled, and then the refresh
gives up at its 10-second lock timeout and logs the warning below.

The runner logs `interpret refreshed normalized_events statistics` for each
refresh, with `chain_id`, `mode`, `ensv2_events_since_last_refresh` and
`duration_ms`. A refresh that fails, for example on its lock wait, logs the
warning `interpret could not refresh normalized_events statistics`. The batch
and the phase run are not affected. The runner tries again after a later
batch, no sooner than 60 seconds after the failed refresh returns. If the
warning repeats, or the process that logged it was a one-shot redo that has ended, run
`ANALYZE bigname_phase.normalized_events` by hand. There is no setting and no
metric for the refresh.

A stop that arrives while a refresh is running drops the call and does not
wait for it. The statement completes on the server or ends at its 120-second
timeout. The schedule is in memory, so the next process starts again from its
first batch that writes an ENSv2 event.

A stop that arrives while a refresh is waiting skips it. When that happens
after the last batch of a `phase-runner redo`, the command reports the redo as
incomplete. Rerun it: the rerun finds no block left, completes the redo and
refreshes.

The refresh has a limit. `ANALYZE` reads a sample of the table, 30,000 rows at
the default statistics target, and records an ENSv2 index as non-empty only
when the sample holds an ENSv2 event. On a very large table a refresh therefore
helps only once ENSv2 events are a large enough share of the table to be
sampled. With 2 million rows a few thousand ENSv2 events are enough. With
hundreds of millions of rows it takes tens of thousands, and until then neither
the runner's refresh nor a manual `ANALYZE` repairs the plan.

No schema-migration, index, manifest or watch-plan change is included. The
product-code change is to `crates/interpret/src/engine.rs`,
`crates/interpret/src/engine/statistics.rs` and
`apps/phase-runner/src/interpret_phase.rs`. None is an input of the
[interpreter content hash](glossary.md#interpreter-content-hash) or the
projection content hash, so neither rotates and no redo is needed.

### An Interpret redo flushes the ENSv2 key index between batches

`normalized_events_v2_key_probe_idx` is a GIN index. PostgreSQL keeps its new
entries in an unsorted pending list, up to `gin_pending_list_limit` (4 MB by
default), and every lookup reads the whole list. The
[lookahead loader](glossary.md#lookahead-loader) makes one lookup for each
[ENSv2 state key](glossary.md#ensv2-state-key) of a batch. A redo over a range
dense with ENSv2 logs kept the list long with its own writes. On Sepolia such a
redo fell from thousands of blocks per second to 13. No derived row was wrong.

The phase runner now runs `gin_clean_pending_list` on that index after each redo
batch that writes an ENSv2 event. A normal run and a flag recomputation do not
flush.

- The flush runs after the batch's progress is recorded and before a due
  statistics refresh. It has a transaction of its own, with the refresh's
  `lock_timeout` of 10 seconds and `statement_timeout` of 120 seconds.
- A failed flush logs the warning
  `interpret could not flush the pending list of the ENSv2 key index`. The batch
  and the phase run are not affected. The runner tries again after a later redo
  batch of the chain, no sooner than 60 seconds after the failure. It gives up
  when the chain starts a batch of a normal run or of a flag recomputation.
- A flush that ran logs at debug level, with the number of pages removed.
- There is no setting and no metric. Under a login that owns the index, a lower
  `gin_pending_list_limit` for the runner's sessions, or a flush by hand, is no
  longer needed for an Interpret redo.

The runner's login must own the index, as it does when that login ran
`init-schema`. The
[check before the index rebuild](#the-phase-runner-rebuilds-the-indexes-dropsql-drops-before-project)
answers that. Under a login that does not own it, the warning says
`must be owner of index` and repeats at most once a minute during the redo,
which runs as slowly as before. Then flush by hand as the owner, and again each
time the redo slows down:

```sql
SELECT gin_clean_pending_list('bigname_phase.normalized_events_v2_key_probe_idx');
```

It adds no schema-migration, index, manifest or watch-plan change. Neither
content hash rotates, so no redo is needed.

### The runner analyzes Project's tables when they have no statistics

A new database, or one that `pg_restore` has just loaded, has no planner
statistics until autovacuum or an operator analyzes it. A restored storage
snapshot or filesystem-level backup keeps the statistics it had. Without
statistics PostgreSQL plans Project's joins from default guesses. A rebuild can
then scan a whole index of `normalized_events` again for every name.

The phase runner now runs `ANALYZE` on a table that has no statistics before
Project's batch starts. It looks at these tables:

- the Interpret tables a rebuild reads: `normalized_events`, `name_surfaces`,
  `surface_bindings`, `resources`, `token_lineages`, `label_preimages`,
  `chain_lineage`, `discovery_edges`, `contract_instances`,
  `contract_instance_addresses` and `migration_discovery_associations`;
- the Project tables the API's permission reads join: `project_grant`,
  `project_account_approval`, `project_ens_v2_entry_owner`,
  `project_ens_v2_registry_parent`, `project_registry_binding_observation`,
  `project_binding_candidate` and `project_lifecycle_key_state`.

Interpret tables that stay small, such as `chain_heads` and
`manifest_versions`, are not on the list. A rebuild analyzes the Project tables
it writes itself.

It looks before the first Project batch of each chain in a process, and before
each batch that starts a rebuild or a redo. A table counts as having no
statistics when it holds data and PostgreSQL stores no column statistics for
it. The row count in `pg_class.reltuples` is not enough, because the index
builds that end a `pg_restore` set it. A table that has statistics is left
alone, however old they are. A copy that serves the API before the runner starts
still needs its own `ANALYZE` after a `pg_restore`.

Each table has a transaction of its own with a `lock_timeout` of 10 seconds and
a `statement_timeout` of 120 seconds. The `ANALYZE` blocks no read and no write.
The batch starts when all tables have been looked at. After each table the
runner checks the phase lock and the free disk space again and moves the phase
heartbeat. Two chains of one runner that both have to look analyze one table at
a time between them. A chain that has had its look and follows the head does not
wait for them.

A stop ends the wait at once, and the batch does not start. The tables that are
done keep their statistics, and the next start looks again. PostgreSQL can
finish the statement that was running after the process has exited.

The runner logs `project analyzed a table that had no planner statistics` with
`chain_id`, `table` and `duration_ms`. A failure logs the warning
`project could not give a table planner statistics`, and the batch goes on. A
table that the runner's login may not analyze gets the same warning, because
PostgreSQL skips it. The login may analyze the tables it owns, which are all of
them when it ran `init-schema`. The
runner looks again at the next rebuild or redo, or after a restart. If the
warning appears during a rebuild, run `ANALYZE` on the table it names by hand.
There is no setting and no metric.

No schema-migration, index, manifest or watch-plan change is included. The code
is in `apps/phase-runner/src`, which is an input of neither the
[interpreter content hash](glossary.md#interpreter-content-hash) nor the
[projection content hash](glossary.md#projection-content-hash), so neither
rotates and no redo is needed.

## Published lookup state

Apply `20261007120000_project_lookup_precomputation.sql` before deploying the
matching writer and API. It adds five Project tables and their eight indexes,
checks preexisting definitions, and leaves the old publication intact. Fresh
baseline and upgrade definitions match. Apply the explicit API SELECT grants
above for name, relation, inventory and record tables; the API does not read the
dependency table. Startup checks require those four tables to be readable.

The shared producer now persists lookup name and inventory composition, so the
interpreter content hash changes. Run the normal full retained-history Interpret
rederivation followed by the full Project rebuild under the new binary. Creating
the tables, copying reader results, or changing marker hashes is not adoption.
The API refuses stored lookup while the marker or Interpret/Project input hashes
belong to the old epoch, including the manifest-sync interval before redo starts.
It admits the new state only after the normal runner publishes a complete live
family generation. Cross-chain execution declaration changes retain the ordinary
phase dependency invalidation. No new raw intake is required.

Budget rebuild time, WAL, journal space and the current name/resource/key/relation/
dependency cardinalities before rollout. The factored representation bounds
unchanged-value writes; it still adds rows, indexes and genuine dependency fanout.
Use the matched footprint evidence for the release, rather than treating the old
frozen lookup experiment as its production storage or throughput estimate.

For rollback, stop the changed writer, restore the intended prior binary and
perform its normal compatible Interpret/Project epoch adoption and full rebuild
before admitting its API. Additive tables may remain, but their existence does
not make an older binary compatible with a newer publication hash. Preserve the
ordinary retained-undo/reorg procedures; the lookup families share that journal,
reset and repair authority and have no independent cache generation.

## Registration lifecycle status

Apply `20261008120000_registration_lifecycle.sql` before deploying the matching
phase runner and API. It adds `project_name_summary.grace_ends_at`, two partial
indexes on it, and replaces the search-payload check constraint so the payload
carries `status`. Fresh baseline and upgrade definitions match.

When the schema-migration finds the earlier shape, it also deletes every row of
the Project tables in place, including the family publication markers. It does
this under an exclusive lock on the marker table, in the migration transaction.
Raw facts and Interpret's tables are untouched. The API refuses name reads until
Project publishes again. Adopt the release by a full rebuild, or by promoting a
database that was already rebuilt under the new binary. Do not apply it to a
serving database and expect the old publication to keep answering. Budget the
delete's WAL and lock time on a large database.

The [interpreter content hash](glossary.md#interpreter-content-hash) rotates.
NameWrapper mints are interpreted at the `TransferSingle` position, and the
shared lifecycle composition under
`crates/storage/src/families/control/lifecycle` changed. Every chain needs a
full-history Interpret redo, then the Project redo it installs, at a planned
[re-derivation boundary](glossary.md#re-derivation-boundary) under matching
runner and API binaries. Do not mark old rows ready under the new hash.

The manifest-authority fingerprint changes on Ethereum Mainnet and Ethereum
Sepolia. Both `ens_v1_wrapper_l1` manifests now declare the normalized events a
NameWrapper `TransferSingle` mint produces. Synchronization records a
[manifest-authority marker](glossary.md#manifest-authority-marker) on those two
chains, so each needs the token-attested full-range Interpret redo and the
downstream stamped Project redo described under [phase-runner
configuration](#phase-runner-configuration). The one redo per chain discharges
both the hash rotation and the marker. The compiled watch plan is unchanged, so
no Ingest redo is needed. The Ethereum Mainnet `basenames_execution` authority
is unchanged, so Base needs no Project redo for that reason. Base still follows
the hash rotation above.

Registrar grace for an ENSv2 `.eth` name is keyed to the one admitted Sepolia
ETHRegistry deployment. A later deployment gets no registrar grace until the
policy in `crates/storage/src/families/control/lifecycle/policy.rs` names it.

## ENSv2 name path by mount

The build that names an ENSv2 registry by its mount path when its parent claim
does not point back (TYR-277, see [ENSv2 name path](api-v1.md#ensv2-name-path))
changes the [name suffix walk](glossary.md#ensv2-name-suffix-walk) in
`crates/adapters/src` and the ENSv2 registration history reader in
`crates/storage/src/families`. It rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every chain.

What changes for names:

- A name whose registry has a live mount and a claim that does not point back is
  served under the mount path. Before, the claim move released it.
- A registry with a valid claim and one mount is unchanged.
- A registry with a valid claim and a second mount keeps its name while the claimed
  token lasts. When the claimed token expires, the name moves to the other mount.
  Before, it was released. Later renewals and unregistration of the token apply to
  the name under its new path.
- A parent token pointed away from the registry still releases its names.

These rows arrive through re-derivation, not through an in-place change. Every
chain with ENSv2 manifests needs a full-history Interpret redo, then the Project
redo it installs, at a planned
[re-derivation boundary](glossary.md#re-derivation-boundary) under matching runner
and API binaries. The change rides the next re-derivation release and shares that
release's one Interpret and Project redo pair with its other hash-rotating
changes. Do not mark old rows ready under the new hash.

Apply `20261009120000_normalized_events_v2_key_probe_subregistry.sql` before
starting the new runner. It replaces one lookahead index,
`normalized_events_v2_key_probe_idx`, and changes no row. The new definition
files an event under the registry its `subregistry` value names, so the
[lookahead loader](glossary.md#lookahead-loader) reads the tokens that point at a
registry. The in-migration rebuild blocks reads and writes of `normalized_events`
until the schema-migration commits. On a large database, replace the index
concurrently first, as
[`ops/v1-lookahead-indexes/README.md`](../ops/v1-lookahead-indexes/README.md)
describes. The fresh baseline already has the new definition.

A database where `20261001130000_normalized_events_v2_lookahead_indexes.sql` is
still pending applies the schema-migrations through it first, with that
schema-migration's own procedure in
[Lookahead loader on Sepolia](#lookahead-loader-on-sepolia). Use the
`install.sql` of v0.2.0, or of any later release that predates this change, then
apply the schema-migrations with `--target-version 20261001130000`. Then replace
the index as above. The current `install.sql` builds the new definition, which
`20261001130000` refuses, so running it first stops the upgrade at that
schema-migration. Dropping the index and rerunning the current script does not
get past that check.

It adds no table, manifest or setting. The manifest-authority fingerprint and
the compiled watch plan are unchanged, so stamp no Ingest redo.

A batch that restores an ENSv2 registry now also reads the latest state of every
token that points at it. A registry that many tokens point at loads more.

An expiry can move a name to another path, or give a path to a name that had
none, in a block with no log. Interpret writes that change at the block boundary
for every kind of token and path: registered, reserved and unlinked tokens, and
paths with a label that is not normalized, which are stored as shadow names. The
old path is released as expired and the new path is granted with
`RegistryPathExpired` as its source.

## ENSv2 alias paths on the direct read

The build that serves every resolving path of an ENSv2 name on the direct read (TYR-280,
see [Alias paths](api-v1.md#alias-paths)) changes serving only. It walks the requested
path over Project rows at request time. It adds no row, table, index, schema-migration,
manifest or setting.

- The [interpreter content hash](glossary.md#interpreter-content-hash) does not rotate.
  No Interpret or Project redo is stamped.
- The manifest-authority fingerprint and the compiled watch plan are unchanged, so no
  Ingest redo is stamped.
- It deploys on the running derivation. Replace the API binary.

`GET /v1/names/{name}` and `GET /v1/names/{name}/records` add the optional
`canonical_name` field. A name whose own row holds a current registration reads as
before. Any other read walks once, which costs one statement, then two indexed reads per
label from the admitted root registry, `eth` included. On a chain that is not cut over it
costs one.

## Retained ENSv1 names at a PermissionedResolver

The build that serves a retained ENSv1 name, an ENSv1 subname kept under a parent
that moved to ENSv2, whose ENSv1 registry resolver is an admitted
PermissionedResolver (TYR-288, see
[Expiry and grace](api-v1.md#expiry-and-grace)) changes the retained-name path
walk in `crates/storage/src/families/name`. It rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every chain.

What changes for names:

- A name whose ENSv2 path reaches the
  [ENSv1 mirror resolver](glossary.md#ensv1-mirror-resolver-ensv1_mirror_resolver),
  and whose own ENSv1 registry entry names an admitted PermissionedResolver,
  serves that resolver and its records for the node. Before, it served no resolver and reported
  `resolution_unsupported_reason: "ens_v2_path_target_not_projected"`.
- Its primary address, `resolves_to` membership and stored lookup answers follow.
- A name that reaches such a resolver only through an ancestor is unchanged.
- A name whose ENSv1 registry entry names another ENSv2 resolver, such as
  PublicResolverV2, is unchanged.

These rows arrive through re-derivation, not through an in-place change. Every
chain needs a full-history Interpret redo, then the Project redo it installs, at
a planned [re-derivation boundary](glossary.md#re-derivation-boundary) under
matching runner and API binaries. The change rides the next re-derivation
release and shares that release's one Interpret and Project redo pair with its
other hash-rotating changes. Do not mark old rows ready under the new hash.

It adds no schema-migration, table, index, manifest or setting. The
manifest-authority fingerprint and the compiled watch plan are unchanged, so
stamp no Ingest redo.

## ENSv1 resolver set after a same-transaction reservation

The build that keeps the name on ENSv1 registry writes made after a same-transaction
[ENSv2 reservation](glossary.md#premigration-reservation) (TYR-294) changes
same-transaction reconciliation in `crates/adapters/src`. It rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every chain.

What changes for names:

- A `.eth` name whose registry resolver was set after its ENSv2 reservation, in the
  transaction that registered it, serves that resolver on `GET /v1/names/{name}` and
  `GET /v1/names/{name}/records`. Before, the name route answered `resolver: null` until
  a later pointer change.
- Any other registry row written at that point that reconciliation moves to the
  registration, such as a resolver clear, keeps its name too.

These rows arrive through re-derivation, not through an in-place change. Every chain
needs a full-history Interpret redo, then the Project redo it installs, at a planned
[re-derivation boundary](glossary.md#re-derivation-boundary) under matching runner and
API binaries. The change rides the next re-derivation release and shares that release's
one Interpret and Project redo pair with its other hash-rotating changes. Do not mark old
rows ready under the new hash.

It adds no schema-migration, table, manifest or setting. The manifest-authority
fingerprint and the compiled watch plan are unchanged, so stamp no Ingest redo.

## Search locks for labels that are already stored

The build that stops an Interpret batch or a rainbow-table import from locking
names it cannot respell (TYR-310, see
[durable search data](storage.md#durable-search-data)) changes the search
writer's lock step. Before, a batch locked every `name_surfaces` row without raw
bytes whose path held a label the batch submitted, even a label already in
`label_preimages`. Nearly every batch submits `eth`, so a batch on any chain
locked every unnamed `.eth` name and rewrote none of them.
Now these writers lock their own names and the unnamed names that hold a label
they newly store. The normalizer recompute still locks the unnamed names of
every label it rewrites.

- Stored documents and postings are the same, row for row.
- It adds no schema-migration, table, index, manifest or setting. The
  manifest-authority fingerprint and the compiled watch plan are unchanged, so
  stamp no Ingest redo.
- It edits `crates/storage/src/identity_search.rs`,
  `crates/storage/src/label_preimages.rs`, `crates/interpret/src/write` and
  `crates/interpret/src/recompute/search.rs`. All are inputs of the
  [interpreter content hash](glossary.md#interpreter-content-hash), so the hash
  rotates for every chain. An existing deployment finishes the full-history
  Interpret redo and the Project redo it installs before the matching API
  serves. The change rides the next re-derivation release and shares that
  release's one Interpret and Project redo pair with its other hash-rotating
  changes.
- Writers that submit the same label still wait for each other on that label's
  lock bucket, as before.

## Released ENSv2 names serve no records

The build that stops serving records for a released ENSv2 registration (see
[Resolver record answers and values](api-v1.md#resolver-record-answers-and-values))
changes which resource a composed name row serves records through. The row
(`crates/storage/src/name_current/row.rs`) and the registration fields
(`crates/storage/src/public_name_fields`) are inputs of the
[interpreter content hash](glossary.md#interpreter-content-hash), so the hash
rotates for every chain. The stored lookup name row (`project_lookup_name`)
records no record inventory resource for a released ENSv2 registration.

- It adds no table, index, schema-migration, manifest or setting.
- The manifest-authority fingerprint and the compiled watch plan are unchanged,
  so no Ingest redo is stamped.
- These rows arrive through re-derivation, not through an in-place change. Every
  chain needs a full-history Interpret redo, then the Project redo it installs,
  at a planned [re-derivation boundary](glossary.md#re-derivation-boundary)
  under matching runner and API binaries. The change rides the next
  re-derivation release and shares its one Interpret and Project redo pair. Do
  not mark old rows ready under the new hash.

Once the redo publishes, check on Sepolia that an ENSv2 name released by expiry
answers `GET /v1/names/{name}/records?keys=addr:60` with `not_found`, and that
`/v1/names/{name}?include=counts` has no `record_count`.

## Split interpreter and projection content hashes

The build that splits the one content hash in two (TYR-276, see
[interpretation replay](storage.md#interpretation-replay)) lets a change that
only Project reads cost one Project redo instead of an Interpret redo and a
Project redo.

- The [interpreter content hash](glossary.md#interpreter-content-hash) now
  covers only what Interpret persists. Ingest, Verify and Interpret rows record
  it. The new [projection content hash](glossary.md#projection-content-hash)
  covers it plus what only Project reads. Project and Live rows, the family
  marker, the repair record and the address-history catalogue marker record it.
- `/healthz` reports `identity.projection_content_hash` beside
  `identity.interpreter_content_hash`, and `build_info` on both binaries gains
  the `projection_content_hash` label. The API serves a publication only while
  its family marker records the API's projection content hash. Deploy tooling
  that reads one hash must read the Interpret row and
  `interpreter_content_hash` for the interpreter content hash, and the Project
  row and `projection_content_hash` for the projection content hash.
- A projection-only rotation is refused with the full-range Project redo to
  run: at a normal Project start that has blocks to process, otherwise at the
  Live start that follows. The runner never starts it. Run that redo with no
  attestation, as the
  [planned migration and fingerprint boundary](runbooks/production-docker.md#planned-migration-and-fingerprint-boundary)
  describes.
- Both hashes rotate for every chain, because the interpreter content hash has a
  new format and fewer inputs. The build therefore needs the full-history
  Interpret redo and the Project redo it installs before the matching API
  serves, and it ships only in a release that rotates the interpreter content
  hash anyway. It rides the next re-derivation release and shares that release's
  one Interpret and Project redo pair.
- Schema-migration `20261011120000_split_content_hash_comments` rewrites the
  comments of `chain_phase_state.input_content_hash`,
  `project_family_marker.input_content_hash`,
  `project_repair_record.completed_input_hash` and
  `project_history_catalogue_marker.input_content_hash`. It changes no column,
  index or row.
- It adds no table, manifest or setting. The manifest-authority fingerprint and
  the compiled watch plan are unchanged, so stamp no Ingest redo.

## Path indexes for the resolution path selection

The build that makes the selection of names under a changed ENSv2 path read only
what a publication touches (see
[owned key families](projections.md#owned-key-families) and
[table ownership](storage.md#table-ownership)) changes two Project statements
and adds one schema-migration.

- `project:families.resolution_paths.prepare` read every `name_surfaces` row of
  the namespace up to three times in each publication. It now finds its rows through
  two new indexes. The names it selects are the same.
- `project:families.input.work_blocks` read every resolver discovery edge of the
  chain for each rebuild work list. It now reads the edges and addresses that
  start or stop in the requested range, through indexes that already exist. The
  blocks it returns are the same.
- Stored rows do not change. API responses do not change.
- Both statements are in `crates/project/src`, an input of the
  [projection content hash](glossary.md#projection-content-hash) only. That hash
  rotates for every chain. The
  [interpreter content hash](glossary.md#interpreter-content-hash) does not.
  Every chain needs one full-range Project redo and no Interpret redo, at a
  planned [re-derivation boundary](glossary.md#re-derivation-boundary) under
  matching runner and API binaries. The change rides the next re-derivation
  release and shares that release's Project redo.
- It adds no table, manifest or setting. The manifest-authority fingerprint and
  the compiled watch plan are unchanged, so stamp no Ingest redo.

Schema-migration `20261012120000_name_surfaces_project_path_indexes` adds the
function `entry_key_hashes(text[])`, the GIN index
`name_surfaces_project_entry_keys_idx` and the btree index
`name_surfaces_project_path_hash_idx` on `name_surfaces`. It changes no column
and no row. Apply it before the new runner starts. The statement calls
`entry_key_hashes` and fails without it.

Each `CREATE INDEX` holds a SHARE lock on `name_surfaces` until the
schema-migration commits, which blocks Interpret's writes to it. Apply the
schema-migration with the phase runner, redo processes and API stopped, with the
same `lock_timeout`, `statement_timeout` and retry procedure as the other index
schema-migrations and `--target-version 20261012120000`. On a large initialized
database, create the function and prebuild both indexes concurrently first,
outside a transaction. The phase runner and API can keep running while they
build. The schema-migration then finds them by name and skips the builds:

```sql
CREATE FUNCTION bigname_phase.entry_key_hashes(labelhashes text[])
RETURNS bigint[]
LANGUAGE sql
IMMUTABLE
STRICT
PARALLEL SAFE
AS $$
    SELECT ARRAY(SELECT pg_catalog.hashtextextended(pg_catalog."left"(pg_catalog.lower(label), 58) || '00000000', 0) FROM pg_catalog.unnest(labelhashes) AS label)
$$;
CREATE INDEX CONCURRENTLY IF NOT EXISTS name_surfaces_project_entry_keys_idx
    ON bigname_phase.name_surfaces USING gin (bigname_phase.entry_key_hashes(labelhashes));
CREATE INDEX CONCURRENTLY IF NOT EXISTS name_surfaces_project_path_hash_idx
    ON bigname_phase.name_surfaces (namespace, hash_array_extended(labelhashes, 0));
```

The schema-migration refuses a function `entry_key_hashes(text[])` whose
definition differs from this one. Drop `name_surfaces_project_entry_keys_idx`
and the function, then run the schema-migrations again.

`IF NOT EXISTS` matches the index name only. An interrupted concurrent build
leaves an invalid index. The schema-migration checks both names before its own
builds and again after them. It refuses a name that is not an index, is on
another table, is not valid and ready, or has another definition, and its error
names the index. Check the same things yourself after each concurrent build,
so the schema-migration does not stop inside the maintenance window:

```sql
SET search_path = pg_catalog;
SELECT c.relname, c.relkind, i.indrelid::regclass, i.indisvalid, i.indisready,
       pg_get_indexdef(i.indexrelid)
FROM pg_class AS c
LEFT JOIN pg_index AS i ON i.indexrelid = c.oid
WHERE c.relnamespace = 'bigname_phase'::regnamespace
  AND c.relname IN (
      'name_surfaces_project_entry_keys_idx',
      'name_surfaces_project_path_hash_idx');
RESET search_path;
```

It must return two rows. Each has `relkind` `i`, `indrelid`
`bigname_phase.name_surfaces`, and `indisvalid` and `indisready` true. The
definitions must be exactly these two lines, which are the text the
schema-migration compares:

```text
CREATE INDEX name_surfaces_project_entry_keys_idx ON bigname_phase.name_surfaces USING gin (bigname_phase.entry_key_hashes(labelhashes))
CREATE INDEX name_surfaces_project_path_hash_idx ON bigname_phase.name_surfaces USING btree (namespace, hash_array_extended(labelhashes, (0)::bigint))
```

A missing index has no row. The schema-migration then builds it under the SHARE
lock, so build it concurrently first.

Build the GIN index without storage parameters. A build with `fastupdate = off`
or any other option prints a `WITH` clause, and the schema-migration refuses it
as another definition.

The remedy depends on the refusal:

- A name that is not an index: remove or rename that relation, then build the
  index.
- An index of the name on another table, or one that is not valid and ready:
  drop it with `DROP INDEX CONCURRENTLY bigname_phase.<index name>`, then build
  it again with the statement above.
- Another definition: the error prints the definition it found and the one it
  expects. Drop the index the same way and build it again with the statement
  above.

Before any drop, confirm in `pg_stat_progress_create_index` that no build of
the index is still running. Then run the schema-migrations again.

Interpret writes one more btree entry and one GIN entry for each label when it
inserts a name surface. A batch insert into `name_surfaces` took about 20% longer
with both indexes on a synthetic table that already had the other eleven.

The GIN index keeps new entries in a pending list of up to 4 MB, and every
lookup reads the whole list. Before a Project redo, flush it:

```sql
SELECT gin_clean_pending_list('bigname_phase.name_surfaces_project_entry_keys_idx');
```

A `VACUUM` of `name_surfaces` flushes it as well. A plain `ANALYZE` does not. On
a synthetic table of 100,000 surfaces, a lookup read 352 buffers before and
after `ANALYZE`, and 4 after `VACUUM` or `gin_clean_pending_list`.

While the runner follows the chain, Interpret keeps adding to the list, so the
selection can meet a full one. At 100,000 synthetic surfaces, a publication that
touched 130 names took 176 ms with a full list and 13 ms with an empty one. One
that also changed 140 ENSv2 entries took 553 ms and 41 ms.

## Unread indexes on name surfaces and normalized events

The build that drops sixteen indexes no statement reads changes no stored row
and no answer. Every insert into `name_surfaces` or `normalized_events`
maintained them, so Interpret and live following write less per row.

- Schema-migration `20261012130000_drop_unread_indexes.sql` drops one index on
  `name_surfaces`, fifteen on `normalized_events`, and the function
  `bigname_phase.label_hashes(text[])`, which only the first of them used. The
  [preflight](#preflight-for-the-unread-indexes) query lists the sixteen names.
- It changes no table, column, row or comment, and no manifest or setting.
- Neither the [interpreter content hash](glossary.md#interpreter-content-hash)
  nor the [projection content hash](glossary.md#projection-content-hash)
  rotates. No redo is needed.
- The manifest-authority fingerprint and the compiled watch plan are unchanged,
  so stamp no Ingest redo.
- The previous build reads none of the sixteen. It runs against the migrated
  schema, so a rollback of the binaries needs no schema step.
- The [walk index set](glossary.md#walk-index-set) scripts now drop and rebuild
  30 indexes, not 45 (see [walk index set](storage.md#walk-index-set)). On a
  database where this schema-migration has not run they leave the fifteen in
  place.

### Preflight for the unread indexes

Before the release, check that PostgreSQL has counted no scan of any of the
sixteen. Run this on every server that answers queries, a serving standby
included: each server keeps its own counters.

```sql
SELECT indexrelname, idx_scan
FROM pg_stat_user_indexes
WHERE schemaname = 'bigname_phase'
  AND indexrelname IN (
      'name_surfaces_project_label_hashes_idx',
      'normalized_events_v1_subregistry_after_node_scope_idx',
      'normalized_events_v1_subregistry_before_node_scope_idx',
      'normalized_events_v1_subregistry_before_child_scope_idx',
      'normalized_events_v2_expiry_scope_idx',
      'normalized_events_resolver_alias_history_idx',
      'normalized_events_permission_after_resolver_history_idx',
      'normalized_events_permission_before_resolver_history_idx',
      'normalized_events_subregistry_registration_history_idx',
      'normalized_events_project_name_after_target_idx',
      'normalized_events_project_name_before_target_idx',
      'normalized_events_project_primary_after_idx',
      'normalized_events_project_primary_before_idx',
      'normalized_events_project_primary_after_source_idx',
      'normalized_events_project_primary_before_source_idx',
      'normalized_events_project_v1_pointer_node_idx'
  )
ORDER BY indexrelname;
```

Every `idx_scan` must be 0. The count is only evidence on a database that has
served API traffic and run Project since its counters were last reset.
`stats_reset` in `pg_stat_database` gives that time. An index that is already
absent returns no row. If a count is not 0, some statement read that index: do
not apply the schema-migration, and report the index.

### Applying the drop

The [planned migration and fingerprint boundary](runbooks/production-docker.md#planned-migration-and-fingerprint-boundary)
applies schema-migrations while the API and the phase runner are stopped.
Nothing then holds either table, and the drop takes moments whatever the index
sizes.

Applied while they run, the schema-migration behaves as follows.

- Each `DROP INDEX` takes an `ACCESS EXCLUSIVE` lock on its table and keeps it
  until the schema-migration commits. It locks `name_surfaces` first, then
  `normalized_events`.
- It waits behind every open transaction that holds the table. While it waits,
  new statements on that table wait behind it.
- It sets a five-second `lock_timeout` for itself. If a lock is not granted in
  that time it fails, records nothing and changes nothing. Run
  `sqlx migrate run` again.
- A transaction that holds one of the two tables and then asks for the other
  can deadlock with it. PostgreSQL then cancels one of the two transactions.
- It is safe for the data while an Interpret or Project redo runs, because no
  statement reads these indexes. It still waits for the batch in flight.

A database that cannot take that lock drops the indexes by hand first. Run one
statement per index, outside a transaction, for each name in the preflight
query:

```sql
DROP INDEX CONCURRENTLY IF EXISTS bigname_phase.<index name>;
```

- A concurrent drop blocks no read and no write. It waits for every open
  transaction that could still use the index, so a long transaction delays it.
- A concurrent drop that is cancelled leaves the index invalid. Run the same
  statement again.
- Record the step in the release record, then apply the schema-migration. It
  finds none of the indexes, drops the function, which takes no table lock, and
  records itself.

Run `install.sql` from `ops/walk-index-set`, `ops/project-progressive` and
`ops/project-scoped-history` only from the deployed commit. A copy from an
earlier build builds some of the sixteen again. Nothing reads them. Drop them
again with the statement above.

## Address-history membership query

The publication membership query changes how it reads historical evidence without
changing the rows Project publishes. Its Project content hash changes; the
Interpret content hash and manifest-authority fingerprint remain unchanged. A
release containing this change requires a full-range Project redo, with no
Interpret or Ingest redo and no schema-migration. An already running Project pass
uses its deployed query and does not cover a later release's changed hash.

## Names under a changed name recomposed only when their paths can move

The build that recomposes the names under a touched name only when its change
can move their resolution paths (see
[owned key families](projections.md#owned-key-families)) changes one Project
statement, `project:families.resolution_paths.prepare`. It also bounds the
ENSv1 mirror walk's surface reads by the publication's block
([projections](projections.md#records-shared-through-resolver-links)).

- A touched name still recomposes itself. It recomposes the `.eth` names under
  it only for the changes that
  [owned key families](projections.md#owned-key-families) lists. A change from
  one nonzero owner to another on a parent with many names under it now
  recomposes that parent alone.
- A name whose [name surface](glossary.md#surface-name-surface) appeared since
  the [family marker](glossary.md#family-marker)'s block also recomposes the
  `.eth` names under it.
- Which names Project recomposes in each batch changes, not what they serve.
- The mirror walk no longer reads a name surface that Interpret wrote above the
  block Project publishes. While Interpret runs ahead, three results that read
  a new surface through a mirror now change at that surface's block, not
  earlier: a name below `.eth`, the record inventory of a resource whose
  resolver is a mirror, and `GET /v1/resolvers/{chain_id}/{address}/records`
  for a mirror resolver, which walks at the servable publication. Once Project
  publishes that block, stored rows and API responses are the same as before.
- The statement is in `crates/project/src` and the mirror walk is in
  `crates/storage/src/families/records/mirror.rs`. Both are inputs of the
  [projection content hash](glossary.md#projection-content-hash) only. That hash
  rotates for every chain. The
  [interpreter content hash](glossary.md#interpreter-content-hash) does not.
  Every chain needs one full-range Project redo and no Interpret redo, at a
  planned [re-derivation boundary](glossary.md#re-derivation-boundary) under
  matching runner and API binaries. The change rides the next re-derivation
  release and shares that release's Project redo.
- Run that redo as the
  [planned migration and fingerprint boundary](runbooks/production-docker.md#planned-migration-and-fingerprint-boundary)
  describes, with no attestation. A Project redo already running under an
  earlier binary uses that binary's statement and does not discharge this
  rotation. Nothing else changes for an operator.
- It adds no table, schema-migration, manifest or setting. The
  manifest-authority fingerprint and the compiled watch plan are unchanged, so
  stamp no Ingest redo.

## Hydration retry reset in rebuild ranges

The build that makes each block of a
[rebuild range](glossary.md#rebuild-range) find its hydration keys from its own
changes reduces how much one Ethereum Mainnet rebuild reads. It does not change
what the rebuild writes (see
[follow-only hydration](projections.md#follow-only-hydration) and
[owned key families](projections.md#owned-key-families)).

- On every Ethereum Mainnet block, Project clears obsolete text and reverse-name
  [hydration](glossary.md#hydration) retry scheduling for the keys the block
  changed. Inside a rebuild range, each block read the keys of every earlier
  block of the range as well, so a range's reads grew with the square of its
  length. Each block now reads only the keys it changed. Those are the only
  keys whose retry scheduling the block can clear.
- `project:families.hydrate.text.keys` and
  `project:families.hydrate.reverse.keys` keep their text. Inside a range they
  now read the block's own changes instead of the range's.
- `project:families.hydrate.text.select` and
  `project:families.hydrate.reverse.select` keep their text and their change
  inputs, which were already the block's own. Inside a range only their key
  lists narrow, to the keys the block's own changes reach.
- A block outside a range, including every live head block, gives all four
  statements the same parameters as before.
- Stored rows do not change. API responses do not change.
- The change is in `crates/project/src`, an input of the
  [projection content hash](glossary.md#projection-content-hash) only. That hash
  rotates for every chain. The
  [interpreter content hash](glossary.md#interpreter-content-hash) does not.
  Every chain needs one full-range Project redo and no Interpret redo, at a
  planned [re-derivation boundary](glossary.md#re-derivation-boundary) under
  matching runner and API binaries. The change rides the next re-derivation
  release and shares that release's Project redo.
- It adds no table, schema-migration, manifest or setting. The
  manifest-authority fingerprint and the compiled watch plan are unchanged, so
  stamp no Ingest redo.

## Bound names read from the name summary

The build that pages [`GET /v1/resolvers/{chain_id}/{address}`](api-v1-routes.md#get-v1resolverschain_idaddress)
`bound_names` from the [name summary](glossary.md#name-summary) changes the composition Project
stores (`crates/storage/src/families/name/summary.rs` and `bound_rules.rs`) and Project's family
step. It rotates the [projection content hash](glossary.md#projection-content-hash) for every
chain and leaves the [interpreter content hash](glossary.md#interpreter-content-hash)
unchanged. It needs one full-range Project redo and no Interpret or Ingest redo. It changes no
manifest, so the manifest-authority fingerprint is unchanged.

- Schema-migration `20261014120000_project_name_summary_bound_names.sql` adds seven columns
  to `project_name_summary`: `resolver_chain_id`, `resolver_address`,
  `resolver_listing_eligible`, `resolver_support_exempt`, `raw_name`, `order_name` and
  `namehash`. It adds two partial indexes on
  `(resolver_chain_id, resolver_address, order_name, namespace, namehash)`:
  `project_name_summary_bound_order_idx`
  `WHERE resolver_listing_eligible AND octet_length(order_name) <= 2000`, which pages a
  resolver that supports binding enumeration, and `project_name_summary_bound_exempt_order_idx`
  with `AND resolver_support_exempt` added, which pages one that does not. Both are built in
  the schema-migration's transaction, after the reset, over an empty summary table.
- On a database without the columns it resets every owned key family with the
  [family marker](glossary.md#family-marker), undo journal and repair records, under the same
  `EXCLUSIVE` lock on the marker table as
  [the expiry selector's schema-migration](#expiry-selector-on-the-name-summary). It is a
  blocking maintenance schema-migration. Run it in a maintenance window with the phase runner
  stopped. Fenced routes answer `409 stale` until the next family run rebuilds the families.
  The rotated hash rebuilds them anyway, so the reset adds no second rebuild.
- Apply the schema-migration before the new build starts. The new writer run against a schema
  without the columns drops the values it has no column for and publishes summaries with no
  selector. Do not run the previous build against the migrated schema: its writer fails on the
  new `NOT NULL` columns.
- Keep every Project of the previous build stopped for the whole upgrade, from the
  schema-migration until the new build runs. It cannot write the new summary shape, so its
  family step fails rather than publish, and the chain's families stop advancing while it runs.
- A page composes at most `page_size + 1` names. `include=total_count` is new and serves the
  exact count of the whole list. It reads every listed name of the resolver, so its cost grows
  with the list.
- The order of a name whose surface stores no raw bytes changes when one of its labels is
  known only from an imported preimage. Such a label sorted by its text and now sorts as
  `[<labelhash>]`. The cursor now holds the order name, so a `bound_names` cursor issued
  before the change answers `400 invalid_input`. A client walking bound names across the
  change restarts from the first page.
- A name whose surface stores no raw bytes and whose bracketed form is longer than 2000 bytes
  sorts by its first 2000 bytes, then namespace and namehash.
- A name whose surface Interpret gives raw bytes in a block after the published one stays at
  its published position, shown with its raw name, until Project publishes that block. The
  previous build moved it at once.
- `project_named_resource_pointer_resolver_idx` and `project_registry_pointer_resolver_idx`
  stay, though the listing no longer reads them.
- A family block runs the raw-name sweep when the Interpret revision it reads, Interpret's
  input content hash and redo attempt, differs from the one its prior marker recorded. That is
  the first block after a completed Interpret redo attempt, after an interpreter content-hash
  change and after a reset, and the first block replayed after a Project undo or redo that
  restores a marker recorded under an earlier revision. It runs while the block holds its
  chain's family marker, reads every surface of the chain that stores no raw bytes, about 1.37
  million on mainnet, and checks each one's summary. Its cost at that size has not been
  measured.

Before the release is recorded, confirm that the Project redo adopted the new projection
content hash and that `GET /v1/resolvers/1/<address>?include=total_count` answers for a busy
resolver.

## ENSv1 unwrap without a lease and resolver logs kept on a batch re-run

The build that gives an unwrapped ENSv1 name with no registrar lease a registry-only
successor (TYR-334) changes the unwrap and restore paths and the batch re-run in
`crates/adapters/src`. It rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every chain. The
[projection content hash](glossary.md#projection-content-hash) moves with it.

What changes for names:

- A wrapped ENSv1 name unwrapped with no registrar lease to reactivate serves as
  active with its registry owner on `GET /v1/names/{name}`. This includes a name whose
  registry record left the NameWrapper before the unwrap, whether or not it came back. It
  also appears in that owner's address names. Before, it served as `status: unregistered`.
- Every log an ENSv2 resolver emitted earlier in a batch is kept when Interpret re-runs
  that batch, even after a later announcement in the batch replaced its
  [resolver announcement admission](glossary.md#resolver-announcement-admission). A role
  granted by `EACRolesChanged` shows on `GET /v1/resolvers/{chain_id}/{address}/roles`,
  and a text record it sets shows on `GET /v1/resolvers/{chain_id}/{address}/records`.
  Before, the expiry re-run dropped the earlier logs of a resolver whose admission was
  replaced later in that batch. Interpret makes that re-run when an old lease expires
  after an ENSv1→ENSv2 migration in the same batch.

These rows arrive through re-derivation, not through an in-place change. Every chain
needs a full-history Interpret redo, then the Project redo it installs, at a planned
[re-derivation boundary](glossary.md#re-derivation-boundary) under matching runner and
API binaries. The change rides the next re-derivation release and shares that release's
one Interpret and Project redo pair with its other hash-rotating changes. Do not mark old
rows ready under the new hash.

It adds no schema-migration, table, manifest or setting. The manifest-authority
fingerprint and the compiled watch plan are unchanged, so stamp no Ingest redo.

## Wrapping a `.eth` name opens no registry-only interval

The build that keeps a `.eth` lease bound while `wrapETH2LD`, or a direct token send to the
NameWrapper, moves it into the NameWrapper changes the BaseRegistrar transfer path in
`crates/adapters/src`. It rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every chain. The
[projection content hash](glossary.md#projection-content-hash) moves with it.

What changes for names:

- `GET /v1/events?type=permission` no longer serves a grant and a revoke of
  `registration_control` to the holder on a registry-only resource, with
  `registration_id: null`, for each such wrap.
- The name's history and the holder's and the NameWrapper's address histories lose the
  NameWrapper's second `registration_control` grant on the lease at the reclaim log. A wrap's
  permission history in name history goes from 7 rows to 6. The latest state is unchanged.
- When the registry already has a resolver, `resolver_control` on the lease moves from the
  holder to the NameWrapper at the transfer log. Before, the holder held it on a registry-only
  resource between the two logs, and the NameWrapper got it at the reclaim log.
- A transfer to the NameWrapper without the reclaim in its own transaction, such as a plain
  `transferFrom`, still opens the registry-only authority, as does any transfer to another
  holder ([upstream divergences](upstream.md#known-divergences)). A wrap while the registry
  already names an owner other than the holder is unchanged too.

These rows arrive through re-derivation, not through an in-place change. Every chain needs a
full-history Interpret redo, then the Project redo it installs, at a planned
[re-derivation boundary](glossary.md#re-derivation-boundary) under matching runner and API
binaries. The change rides the next re-derivation release and shares that release's one
Interpret and Project redo pair with its other hash-rotating changes. Do not mark old rows
ready under the new hash.

It adds no schema-migration, table, manifest or setting. The manifest-authority fingerprint
and the compiled watch plan are unchanged, so stamp no Ingest redo.

## A registry write that ends a wrapped name revokes its token approval

The build that ends the NameWrapper's per-token approval where a registry owner write ends the
NameWrapper authority changes the ENSv1 registry path in `crates/adapters/src`. It rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every chain. The
[projection content hash](glossary.md#projection-content-hash) moves with it.

What changes for names:

- When a parent's registry write gives a wrapped child to a new owner or to zero, the address
  the holder approved on the NameWrapper loses its NameWrapper powers at that write, before the
  holder's revoke. `GET /v1/events?type=permission` serves that revoke once.
- `GET /v1/permissions` no longer serves the approved address on the old NameWrapper resource
  after that write. Before, the row stayed until the old token moved or burned.
- The same holds for the Sepolia Graveyard's clear of a wrapped child. A lapsed wrapped
  `.eth` name registered again without the NameWrapper is unchanged, since the read already
  masks the lapsed approval.
- A registry write that names the NameWrapper, the holder's own unwrap and owner-wide operators
  are unchanged. An operator's NameWrapper rows are copied from the holder's served rows, which
  the same write already revoked.

These rows arrive through re-derivation, not through an in-place change. Every chain needs a
full-history Interpret redo, then the Project redo it installs, at a planned
[re-derivation boundary](glossary.md#re-derivation-boundary) under matching runner and API
binaries. The change rides the next re-derivation release and shares that release's one
Interpret and Project redo pair with its other hash-rotating changes. Do not mark old rows
ready under the new hash.

It adds no schema-migration, table, manifest or setting. The manifest-authority fingerprint
and the compiled watch plan are unchanged, so stamp no Ingest redo.

## ENSv2 transfers move the manager relation

The build that moves the `manager` relation to the recipient of an ENSv2 token
transfer (see [Manager](api-v1.md#manager)) changes `crates/project/src`,
`crates/storage/src/families/records/address_relations.rs` and
`crates/storage/src/history/address_evidence.rs`. All are inputs of the
[projection content hash](glossary.md#projection-content-hash) only. The last
also lets address history keep a former ENSv2 manager's events under
`relation=manager` once the name has moved on.

- The projection content hash rotates for every chain. The
  [interpreter content hash](glossary.md#interpreter-content-hash) does not.
  Every chain needs one full-range Project redo and no Interpret redo, under
  matching runner and API binaries.
- Project now records each ENSv2 registry transfer among the events that set a
  name's manager. An existing database holds no such record for the transfers
  it already processed, and the history and lookup relation rows it stored at
  earlier publications keep the old manager. Until the Project redo completes,
  an account that transferred an ENSv2 name away still matches
  `relation=manager` on `GET /v1/addresses/{address}/names`, in bounded
  `GET /v1/addresses/{address}/history` and in reverse `POST /v1/lookup`.
- Schema-migration
  `20261015120000_project_address_controller_candidate_transfer_comments`
  rewrites the table, `action` and `subject` comments of
  `project_address_controller_candidate` to name the ENSv2 transfer. It changes
  no column, index or row.
- It adds no table, manifest or setting. The
  manifest-authority fingerprint and the compiled watch plan are unchanged, so
  stamp no Ingest redo.

## Registry-only resource grants follow the registry owner

The build that makes a node's [registry-only resource](glossary.md#registry-only-resource)
hold its registry owner's grants, and only those, whichever authority is selected changes the
ENSv1 registry, registrar, release and restore paths in `crates/adapters/src`. It rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every chain. The
[projection content hash](glossary.md#projection-content-hash) moves with it.

What changes for names:

- An account that stops being a node's registry owner loses `registration_control` and
  `resolver_control` on its registry-only resource at that write. On Sepolia this includes an
  original child unwrapped after its parent's locked ENSv1→ENSv2 migration, then written
  again or wrapped again. Before, `GET /v1/permissions?registration_id=<resource>` and the
  old owner's `GET /v1/permissions?address=<account>` kept serving the old owner beside the
  new one.
- The registry owner's `resolver_control` on that resource moves with each registry resolver
  change, including while a lease or the NameWrapper is selected.
- On Sepolia, a registry write naming the admitted Graveyard grants it nothing there.
- A contract registrant that hands the token and the record on in its registration's
  transaction holds the resource only between the two, on every chain, and the next owner's
  write leaves the next owner as the only holder.
- When a lease on a name with no surface lapses, the registry owner becomes the holder of the
  resource, as for a name with a surface. Before, no one held it until the next registry
  write. A name has no surface when the label its registration carries does not normalize,
  which every chain's registrar controllers allow.
- `GET /v1/events?type=permission` no longer serves a second grant to an owner that already
  holds the resource: at a registrar transfer back to the registry owner, at a `registerOnly`
  registration, and at a lease release.
- Every permission row on a registry-only resource keeps its retained state under its
  subject, scope kind and resolver, so its `raw_fact_ref` changes.

These rows arrive through re-derivation, not through an in-place change. Every chain needs a
full-history Interpret redo, then the Project redo it installs, at a planned
[re-derivation boundary](glossary.md#re-derivation-boundary) under matching runner and API
binaries. The change rides the next re-derivation release and shares that release's one
Interpret and Project redo pair with its other hash-rotating changes. Do not mark old rows
ready under the new hash. Restores read the new keys only, so no restore may start from rows
made before the redo.

It adds no schema-migration, table, manifest or setting. The manifest-authority fingerprint
and the compiled watch plan are unchanged, so stamp no Ingest redo.

## A changed ENSv2 root admission composes every name again

The build that composes every name again when a chain's ENSv2 root registry
admission changes (see
[Universal Resolver cutover](glossary.md#universal-resolver-cutover)) changes
`crates/project/src`. It is an input of the
[projection content hash](glossary.md#projection-content-hash) only.

- The projection content hash rotates for every chain. The
  [interpreter content hash](glossary.md#interpreter-content-hash) does not.
  Every chain needs one full-range Project redo and no Interpret redo, under
  matching runner and API binaries. The change rides the next re-derivation
  release and shares that release's Project redo.
- The first family publication whose admission differs from the one the
  [family marker](glossary.md#family-marker) before it recorded composes every
  name again in its own transaction
  ([reorg and redo](projections.md#reorg-and-redo)). Before, a name whose own
  rows did not change kept the composition of the earlier admission. Above
  50,000 such names a followed publication is refused on every attempt, with an
  error that names the full-range Project redo to run
  (`phase-runner redo --chain <chain> --phase project`).
- A manifest sync still moves the manifest-authority fingerprint, so the runner
  asks for the attested redo before it follows again. A change to the ENSv2
  root or registry family keeps that redo the full range
  ([manifest-authority marker](#manifest-authority-marker)), so a followed
  chain meets a changed admission only inside a redo that composes every name
  anyway.
- It adds no schema-migration, table, manifest or setting. The
  manifest-authority fingerprint and the compiled watch plan are unchanged, so
  stamp no Ingest redo.

## Unnamed registrar lease events read through the primary key

The build that drops `project_lifecycle_event_unnamed_lease_idx` changes no stored row and no
answer. Project reads, for each block, the ENSv1 `.eth` registrar lease events that carry no
name yet, for the leases that block's names bind. That read is the statement tagged
`project:families.decode.unnamed_rows`. With the partial index in place, PostgreSQL judged the
index far smaller than it was. Under the generic plan the runner settles on, and under a custom
plan for 25 leases or more, each call read every unnamed lease event of the chain, then
filtered by lease. On the mainnet replay that is about 8,000 rows a call. Without the index the
read probes the primary key of
`project_lifecycle_event` once per lease, on chain, state kind and lease.

- Schema-migration `20261016120000_project_lifecycle_event_drop_unnamed_lease_index.sql` drops
  the index. No other statement reads it.
- It changes no table, column, row or comment, and no manifest or setting.
- Neither the [interpreter content hash](glossary.md#interpreter-content-hash) nor the
  [projection content hash](glossary.md#projection-content-hash) rotates. No redo is needed.
- The manifest-authority fingerprint and the compiled watch plan are unchanged, so stamp no
  Ingest redo.
- The previous build sends the same statement. It runs against the migrated schema and reads
  through the primary key too, so a rollback of the binaries needs no schema step.
- The read relies on the plan PostgreSQL gives a prepared statement under the default
  `plan_cache_mode = auto`, which is how the phase runner sends it. Do not set
  `plan_cache_mode = force_custom_plan` on the runner's connections: on the mainnet replay a
  custom plan for a few hundred leases walks `project_lifecycle_event_decoded_name_idx` instead.

### Applying the drop

The [planned migration and fingerprint boundary](runbooks/production-docker.md#planned-migration-and-fingerprint-boundary)
applies schema-migrations while the API and the phase runner are stopped. Nothing then holds
the table, and the drop takes moments.

Applied while they run, the schema-migration behaves as follows.

- `DROP INDEX` takes an `ACCESS EXCLUSIVE` lock on `project_lifecycle_event` and keeps it until
  the schema-migration commits.
- It waits behind every open transaction that holds the table. While it waits, new statements
  on the table wait behind it.
- It sets a five-second `lock_timeout` for itself. If the lock is not granted in that time it
  fails, records nothing and changes nothing. Run `sqlx migrate run` again.

A database that cannot take that lock drops the index by hand first, outside a transaction:

```sql
DROP INDEX CONCURRENTLY IF EXISTS bigname_phase.project_lifecycle_event_unnamed_lease_idx;
```

- A concurrent drop blocks no read and no write. It waits for every open transaction that could
  still use the index, so a long transaction delays it.
- A concurrent drop that is cancelled leaves the index invalid. Run the same statement again.
- Record the step in the release record, then apply the schema-migration. It finds no index and
  records itself.

## Repeated label and address observations written once per batch

The build that writes a label or a discovered address once per Interpret batch, however
often the batch observes it (TYR-362, see
[durable search data](storage.md#durable-search-data)), changes the label and
discovered-address writers in `crates/interpret/src/write`. Before, every observation of a
label ran its own `label_preimages` upsert, and every observation of an address read and
locked its `contract_instance_addresses` row and updated it again. Nearly every batch
observes `eth`, and a busy contract emits many logs in one batch.

- Stored rows are the same, row for row. Only the statement count changes.
- It adds no schema-migration, table, index, manifest or setting. The manifest-authority
  fingerprint and the compiled watch plan are unchanged, so stamp no Ingest redo.
- `crates/interpret/src/write` is an input of the
  [interpreter content hash](glossary.md#interpreter-content-hash), so the hash rotates for
  every chain, and the [projection content hash](glossary.md#projection-content-hash) moves
  with it. Every chain needs a full-history Interpret redo, then the Project redo it
  installs, at a planned [re-derivation boundary](glossary.md#re-derivation-boundary) under
  matching runner and API binaries. The change rides the next re-derivation release and
  shares that release's one Interpret and Project redo pair with its other hash-rotating
  changes. Do not mark old rows ready under the new hash.

## Address-only ENSv2 migration manifest changes redo from their first effect

The build that bounds the redo of an `ens_v2_migration_l1` change that only adds
an address or moves a role to another address
([manifest-authority marker](#manifest-authority-marker)) changes
`apps/phase-runner` only, which is an input of neither content hash.

- The [interpreter content hash](glossary.md#interpreter-content-hash) and the
  [projection content hash](glossary.md#projection-content-hash) do not rotate.
  The build needs no redo of its own and ships as an image swap.
- It adds no schema-migration, table, manifest or setting. The
  manifest-authority fingerprint and the compiled watch plan are unchanged, so
  stamp no Ingest redo.
- A later migration manifest change of that shape still records a marker and
  stamps any Ingest redo its widened watches need. Run the full range the fence
  error prints, as for any marker. The attested Interpret redo then runs from
  the lowest declared start on either side of the change, and the Project redo
  it stamps runs from there too.
- When that start lies below Project's family undo journal, the Project redo
  rebuilds its families, so it takes as long as a full-range Project redo. The
  Interpret redo stays bounded.

## A family rebuild in ranges composes once, in a composition pass

The build whose rebuild ranges compose nothing and whose
[composition pass](glossary.md#composition-pass) composes every name once
changes `crates/project/src` and adds a schema-migration. It is an input of the
[projection content hash](glossary.md#projection-content-hash) only.

- The projection content hash rotates for every chain. The
  [interpreter content hash](glossary.md#interpreter-content-hash) does not.
  Every chain needs one full-range Project redo and no Interpret redo, under
  matching runner and API binaries. The change rides the next re-derivation
  release and shares that release's Project redo.
- The schema-migration `20261016130000_project_repair_record_composing.sql`
  adds the repair record state `composing`, the columns `composed_block`,
  `compose_stream`, `compose_cursor` and `compose_chunks`, and the pass's work
  list table `project_compose_name_work`. It must run before the new runner
  binary. Every family run of the new binary reads the new record columns, so
  without the migration every family run fails, live follow included, not only
  the pass.
- Rolling the runner back mid-pass is safe. The previous binary resets the
  chain under its own projection content hash and leaves the pass columns it
  does not know, which the migration's constraint allows outside `composing`.
  The new binary clears them when it next resets.
- During the rebuild the composed tables (name summaries, lookup rows, address
  indexes and the history catalogue) read zero rows until the pass. During the
  pass the [family marker](glossary.md#family-marker) stays on one block while
  the [repair record](glossary.md#repair-record)'s `compose_stream`,
  `compose_cursor` and `compose_chunks` move
  ([pipeline monitoring](runbooks/pipeline-monitoring.md)).
- It adds no manifest or setting. Its only table is the pass's work list, which
  holds rows only while a pass runs. The manifest-authority fingerprint and the
  compiled watch plan are unchanged, so stamp no Ingest redo.

## Reviewed ENSv2 deployment tables keyed by deployment epoch

The build that lists the reviewed ENSv2 factory origins, registry implementations,
registrar grace and token ID rule per
[deployment epoch](glossary.md#deployment-epoch), with rows for the October 1 Sepolia deployment and the October 2
mainnet deployment, changes `crates/adapters/src`, the storage families' lifecycle policy,
registry support and resolution path, Project's resolution path selection, and two API
history readers. It reads the ENSv1 mirror resolver from its manifest declaration instead of
naming the Sepolia address. The PublicResolverV2 address pair rows list each reviewed
deployment's exact address with its deployment label, and a pair collapses only when the
manifest under that label declares that address. The adapter file is an
input of the [interpreter content hash](glossary.md#interpreter-content-hash). The storage
family and Project files are inputs of the
[projection content hash](glossary.md#projection-content-hash). The history readers are
inputs of neither.

- Both hashes rotate for every chain. Every chain needs a full-history Interpret redo,
  then the Project redo it installs, at a planned
  [re-derivation boundary](glossary.md#re-derivation-boundary) under matching runner and
  API binaries. The change rides the release that admits the mainnet ENSv2 manifests and
  shares that release's one Interpret and Project redo pair.
- No Sepolia result changes. The Sepolia rows keep the reviewed factory, implementations
  and ETHRegistry as before, the Sepolia manifests declare the same mirror the reader named,
  and the Sepolia PublicResolverV2 row keeps its address. A mainnet row applies only to addresses that a mainnet
  manifest under the `ens_v2_mainnet_20261002` epoch declares, so until those manifests
  are admitted it changes nothing on mainnet.
- Schema-migration `20261019120000_registry_permission_mainnet_departure_indexes.sql`
  installs two read-only sparse normalized-event indexes,
  `normalized_events_mainnet_wrapper_departure_idx` and
  `normalized_events_mainnet_user_registry_departure_idx`, the upgrade-disqualifier probes
  for the mainnet WrapperRegistry and UserRegistry implementations. A populated
  `normalized_events` requires both. Before applying the migration on an initialized
  database, run
  [`ops/registry-permission-indexes/install.sql`](../ops/registry-permission-indexes/install.sql)
  outside a transaction. It builds missing indexes concurrently and validates the whole set.
  Follow its [ordered prebuild, headroom and recovery instructions](../ops/registry-permission-indexes/README.md).
  The schema-migration validates both indexes against `normalized_events`, refuses a
  populated table with a missing index or any invalid definition, then adopts the pair
  without rebuilding or changing their OIDs. Empty schemas build directly.
  `ops/walk-index-set/drop.sql` drops both with the other Project and API indexes, and its
  `install.sql` rebuilds them.
- It adds no table, manifest or setting. The manifest-authority
  fingerprint and the compiled watch plan are unchanged, so stamp no Ingest redo.

## An ENSv1 name serves its registry's resolver

The build that reads an ENSv1 name's resolver and records through the node's ENSv1 registry
pointer when the pointer on the name's own resource names another resolver
([projections](projections.md#an-ensv1-name-serves-the-resolver-its-registry-record-holds))
changes the composition Project stores (`crates/storage/src/families/name/serving.rs`,
`records/serving.rs` and `records/inventory_selection.rs`). It rotates the
[projection content hash](glossary.md#projection-content-hash) for every chain. The
[interpreter content hash](glossary.md#interpreter-content-hash) does not rotate.

What changes for names:

- An ENSv1 name whose registry `NewResolver` reached only the node's
  [registry-only resource](glossary.md#registry-only-resource), while its registrar lease
  stayed selected, serves the new resolver and that resolver's
  records on name detail, lookup and the name records route. Before, it kept serving the
  lease's earlier resolver and records while `ens_v1.resolver` named the new one.
- `relation=resolves_to` on `GET /v1/addresses/{address}/names` lists such a name under the
  addresses the new resolver holds for it, and no longer under the earlier resolver's.
- A registry pointer cleared that way clears the served resolver and records.
- A name whose resource pointer and registry pointer agree serves the same rows as before.

These rows arrive through re-derivation. Every chain needs one full-range Project redo and no
Interpret redo, at a planned [re-derivation boundary](glossary.md#re-derivation-boundary)
under matching runner and API binaries. The change rides the next release that redoes
Project and shares that release's Project redo. Do not mark old rows ready under the new
hash. The redo writes one `RegistryNode` row in `project_lookup_dependency` for each ENSv1
resource with a pointer, so on mainnet that table grows by about the ENSv1 resource count.

It adds no schema-migration, table, manifest or setting. The manifest-authority fingerprint
and the compiled watch plan are unchanged, so stamp no Ingest redo.

Before the release is recorded, confirm that the Project redo adopted the new projection
content hash, then check on Sepolia that `GET /v1/names/phantombug01.eth` serves `resolver`
`0x8948458626811dd0c23eb25cc74291247077cc51`, equal to its `ens_v1.resolver` (registry
`NewResolver` at block 11982720), and that `GET /v1/names/phantombug01.eth/records?keys=addr:61`
finds the record.

## A registry pointer change recomposes only the names that read it

The build that narrows which names an ENSv1 registry pointer change recomposes
(see [owned key families](projections.md#owned-key-families)) changes one
Project statement, `project:families.resolution_paths.prepare`.

- A name whose only change in a publication is its registry pointer recomposes
  itself and the `.eth` names under it that read that pointer: names of three or
  more labels with no resolver of their own. Before, it recomposed every name
  under it, so a pointer change at `eth` recomposed every `.eth` name.
- One ENSv1 `ResolverChanged` of a name with a resource also changes the
  resource's pointer. That change counts as the same registry pointer change,
  so the rule applies to registered names too.
- A name that also has another change in the publication still recomposes every
  name under it.
- Which names Project recomposes in each batch changes, not what they serve.
  Stored rows and API responses are the same as before.
- The statement is in `crates/project/src`, an input of the
  [projection content hash](glossary.md#projection-content-hash) only. That hash
  rotates for every chain. The
  [interpreter content hash](glossary.md#interpreter-content-hash) does not.
  Every chain needs one full-range Project redo and no Interpret redo, at a
  planned [re-derivation boundary](glossary.md#re-derivation-boundary) under
  matching runner and API binaries. The change rides the next release that
  redoes Project and shares that release's Project redo.
- It adds no table, schema-migration, manifest or setting. The
  manifest-authority fingerprint and the compiled watch plan are unchanged, so
  stamp no Ingest redo.

## Changed registries in the resolution path selection

The build that makes a publication with a changed ENSv2 registry read only the
names under the entries that point at it (see
[owned key families](projections.md#owned-key-families) and
[table ownership](storage.md#table-ownership)) changes one Project statement
and no schema.

- `project:families.resolution_paths.prepare` read every `name_surfaces` row of
  the namespace when a publication created, upgraded or announced a registry,
  or touched a name at or under one whose ENSv1→ENSv2 migration evidence holds
  a created registry. It now finds the entries that point at the registry
  through indexes that already exist. The names it selects are the same.
- Stored rows do not change. API responses do not change.
- It adds no schema-migration, index, table, manifest or setting.
- The statement now reads `normalized_events_v2_key_probe_idx`. That index is
  in the [walk index set](storage.md#walk-index-set), so
  `ops/walk-index-set/drop.sql` does not drop it.
- The statement is in `crates/project/src`, an input of the
  [projection content hash](glossary.md#projection-content-hash) only. That hash
  rotates for every chain. The
  [interpreter content hash](glossary.md#interpreter-content-hash) does not.
  Every chain needs one full-range Project redo and no Interpret redo, at a
  planned [re-derivation boundary](glossary.md#re-derivation-boundary) under
  matching runner and API binaries. The change rides the next release that
  redoes Project and shares that release's Project redo. The
  manifest-authority fingerprint and the compiled watch plan are unchanged, so
  stamp no Ingest redo.
- The lookup by registry reads a GIN index. Flush its pending list before a
  Project redo:
  `SELECT gin_clean_pending_list('bigname_phase.normalized_events_v2_key_probe_idx');`

## Changed entries in the resolution path selection

The build that makes a changed ENSv2 entry read only the names where the walk
from the root registry can read it (see
[owned key families](projections.md#owned-key-families) and
[table ownership](storage.md#table-ownership)) changes one Project statement
and no schema.

- `project:families.resolution_paths.prepare` read every `name_surfaces` row
  that held a changed entry's label, wherever the label sat and whether or not
  anything pointed at the entry's registry. For a registry other than the root
  it now reads only the names that hold both the entry's label and the label of
  an entry that points at the registry, and keeps those that hold them
  adjacent. A registry that nothing points at reads no name. A root registry
  entry still reads every name that holds its label and keeps those whose last
  label has its key, or that hold it directly above a slot of the root. The
  names it selects are the same.
- Its last step, which reads the surfaces of the names it selects, now counts
  them first. Up to 5% of the rows of `name_surfaces` it reads each surface by
  its primary or unique key, so a high row estimate cannot turn a few names
  into a read of every surface. Beyond that it reads every row of
  `name_surfaces` once and joins the result to the names by a hash or merge
  join, never a probe per name. Either way it looks up each surface's block in
  `chain_lineage` by the block's key, once per surface. Each lookup holds only
  its key, so the access paths hold on tables with no statistics too. A
  rebuild range journals all its blocks under its last one, so a range that
  covers most registrations takes that arm.
- The bound is 5% of the planner's row count of `name_surfaces`
  (`pg_class.reltuples`), across every chain the database holds. The full join
  reads that whole table, so its cost follows that count. Until the table is
  first analyzed the statement counts its rows instead, a million at most.
- The bound follows the statistics. With autovacuum off for `name_surfaces`,
  or ANALYZE behind a bulk load, the row count lags and large selections take
  the one-pass arm. A TRUNCATE resets the count, and the bound falls back to
  the capped count until the next ANALYZE.
- Stored rows do not change. API responses do not change.
- It adds no schema-migration, index, table, manifest or setting.
- The statement now reads `normalized_events_v2_key_probe_idx` for the registry
  of each changed entry too. That index is in the
  [walk index set](storage.md#walk-index-set), so
  `ops/walk-index-set/drop.sql` does not drop it.
- The statement is in `crates/project/src`, an input of the
  [projection content hash](glossary.md#projection-content-hash) only. That hash
  rotates for every chain. The
  [interpreter content hash](glossary.md#interpreter-content-hash) does not.
  Every chain needs one full-range Project redo and no Interpret redo, at a
  planned [re-derivation boundary](glossary.md#re-derivation-boundary) under
  matching runner and API binaries. The change rides the next release that
  redoes Project and shares that release's Project redo. The
  manifest-authority fingerprint and the compiled watch plan are unchanged, so
  stamp no Ingest redo.
- The lookup by registry reads a GIN index. Flush its pending list before a
  Project redo:
  `SELECT gin_clean_pending_list('bigname_phase.normalized_events_v2_key_probe_idx');`

## Resolvers that both protocols name stay ENSv1

The build that ranks a resolver's ENSv2 candidates after its ENSv1 evidence, and lets an ENSv2
declaration take rank 0 without a resolver edge
([architecture](architecture.md#discovery-graph)), changes the resolver classification Project
stores (`crates/project/src/families/classification/sql.rs`). It also walks an ENSv1 pointer at
an ENSv1 mirror resolver as the mirror would (`crates/storage/src/families/records/mirror.rs`),
which changes the record inventories Project stores. It rotates the
[projection content hash](glossary.md#projection-content-hash) for every chain. The
[interpreter content hash](glossary.md#interpreter-content-hash) does not rotate.

What changes for names:

- A handful of undeclared resolvers that both protocols name move back to the ENSv1 family,
  unsupported before and after. Names that point at one see the coverage reason of their
  records change once, from `resolver_implementation_unknown` to `resolver_not_declared`.
- An ENSv2 registry `ResolverUpdated` that names a resolver an ENSv1 name already points at
  no longer re-files that resolver, so it recomposes nothing that reads its classification.
- A declared ENSv2 resolver that an ENSv1 name points at keeps its declaration with or without
  an ENSv2 edge to it.
- An ENSv1 name whose own resolver is a declared ENSv1 mirror resolver serves its records as
  `unsupported` with `mirrored_resolver_not_projected`, not as an empty record set
  ([projections](projections.md#resolver-and-records)).

These rows arrive through re-derivation. Every chain needs one full-range Project redo and no
Interpret redo, at a planned [re-derivation boundary](glossary.md#re-derivation-boundary)
under matching runner and API binaries. The change shares the release's Project redo. Do not
mark old rows ready under the new hash.

It adds no schema-migration, table, manifest or setting. The manifest-authority fingerprint
and the compiled watch plan are unchanged, so stamp no Ingest redo.

## History reads probe each event's lineage row by key

The build that makes history reads look up each event's `chain_lineage` row by key changes
the history source (`crates/storage/src/history/source.rs`), the registration identity and
its lookups (`registration_identity.rs`, `registry_registration.rs` and `filters.rs` beside
it), the child-registration arm (`child_arm.rs`), the resolver page arms
(`resolver_source.rs`) and the registry reads (`crates/storage/src/registries/reads.rs`).

- The history source joins each event to its block's lineage row through a correlated
  lookup that ends in `LIMIT 1`. PostgreSQL can only run it as one index probe per event.
  Before, it was a plain join, and a registration-scoped events page or count on mainnet
  could hash or walk the whole lineage table to join a few hundred events.
- Each registration lookup, the precheck of a registration handle, the child-registration
  arm, the resolver page arms and the registry reads reach their rows' lineage rows the same
  way.
- The two lookups that judge a surface binding at an event's time read that event's lineage
  row themselves, instead of the joined row.
- Stored rows and API responses are the same as before. Only the plans change.
- Other request-path lineage reads keep their plain joins, for a follow-up that measures
  each route first: the address evidence read (`address_evidence.rs`), the readable surface
  (`push_readable_surface`: attribution, mirror and address walk), the anchor loads in
  `wrapped_registrar.rs`, and the page decorations in `token_ids.rs`, `payment_values.rs`
  and `registry_handoffs.rs`.
- The fork walk of a non-canonical read in `lineage.rs` keeps its plain joins too. It is off
  the request path, because no route makes a non-canonical read.
- The address-pair lookup (`pair_lineage` in `count_contract.rs`) stays as it is, because
  outer parameters bind its key.
- The history source is an input of the
  [projection content hash](glossary.md#projection-content-hash) only, because Project's
  history-catalogue membership reads through it. That hash rotates for every chain. The
  [interpreter content hash](glossary.md#interpreter-content-hash) does not. Every chain
  needs one full-range Project redo and no Interpret redo, at a planned
  [re-derivation boundary](glossary.md#re-derivation-boundary) under matching runner and
  API binaries. The change rides the next release that redoes Project and shares that
  release's Project redo.
- It adds no table, schema-migration, manifest or setting. The manifest-authority
  fingerprint and the compiled watch plan are unchanged, so stamp no Ingest redo.

## A migrated `.eth` name serves its BaseRegistrar lease

The build that composes a `.eth` name the January 2020 registrar migration moved on its
[implied lease](glossary.md#implied-lease)
([projections](projections.md#exact-name-projection), implied lease) changes the lifecycle composition
Project stores (`crates/storage/src/families/control/lifecycle/`). It rotates the
[projection content hash](glossary.md#projection-content-hash) for every chain. The
[interpreter content hash](glossary.md#interpreter-content-hash) does not rotate.

What changes for names:

- A migrated name renewed since the migration serves its lease's `registration_id`,
  `ens_v1.expires_at` and `registered_at`, the time of the migration's own transaction. A
  lease lapsed past grace serves `released`. Before, the name served `active` with no lease.
- A `.eth` second-level name whose registry owner is zero and whose lease has a registrar row,
  migrated or not, serves that lease as registered, or released once lapsed. Its registrant is
  the lease's token holder when the lease records one. It serves no `authority` and no registry
  owner. Before, it served `unregistered`.
- A cut-over registrar lease whose premigration reservation was replaced keeps its
  `registered_at` and `registration_id`.
- A reservation already expired when written no longer supplies an ENSv1 name's expiry or
  status, and neither does the lapsed reservation it replaced. The lease's own expiry and
  grace serve until a later reservation.

These rows arrive through re-derivation. Every chain needs one full-range Project redo and no
Interpret redo, at a planned [re-derivation boundary](glossary.md#re-derivation-boundary)
under matching runner and API binaries. The change rides the next release that redoes
Project and shares that release's Project redo. Do not mark old rows ready under the new
hash.

It adds no schema-migration, table, manifest or setting. The manifest-authority fingerprint
and the compiled watch plan are unchanged, so stamp no Ingest redo.

Before the release is recorded, confirm that the Project redo adopted the new projection
content hash, then check on Ethereum Mainnet that `GET /v1/names/coathup.eth` serves a
`registered_at`, a `registration_id` and `ens_v1.expires_at`, and that
`GET /v1/names/kaaboosd.eth` serves `active` with a `registered_at`.

## Read indexes for history windows and `resolves_to`

The build that adds three read-only btree indexes changes no stored row and no response
body. Each serves an API read that otherwise scans its whole table:

- History, address-history and events pages with `from_timestamp` or `to_timestamp` map each
  bound to a block through `chain_lineage_timestamp_idx` on `chain_lineage`.
- `relation=resolves_to` on `GET /v1/addresses/{address}/names` finds its candidate
  resources through `project_resource_pointer_namehash_resolver_idx` on
  `project_resource_pointer`, and the names that reach them through
  `project_registry_pointer_resource_idx` on `project_registry_pointer`.

[Table ownership](storage.md#table-ownership) lists each index with the statement it
serves.

- Neither content hash rotates. The baselines and schema-migrations are inputs of neither
  hash. The served statements are in files that are inputs of neither, and the Rust change
  only names them for their plan tests. No redo is needed. The change ships as an image
  swap plus the schema-migration.
- It adds no table, manifest or setting. The manifest-authority fingerprint and the compiled
  watch plan are unchanged, so stamp no Ingest redo.

Schema-migration `20261028120000_serving_read_indexes.sql` installs the three indexes. An
index that already exists under its name, with the reviewed definition, is adopted without a
build and without a lock on its table. This covers an index an operator created
concurrently under the same name before the release. A missing index is built with an
ordinary `CREATE INDEX`, which holds a SHARE lock on its table until the schema-migration
commits and blocks the table's writers. Apply the schema-migration with the phase runner,
redo processes and API stopped, with the same `lock_timeout`, `statement_timeout` and retry
procedure as the other index schema-migrations.

- On a database whose newest applied version is below `20261028120000`,
  `--target-version 20261028120000` applies the versions up to it and this one last.
- On a database that already has a later version applied, pass no `--target-version`.
  `sqlx migrate run` applies every pending version in ascending order, including versions
  below the newest applied one. It refuses a `--target-version` below the newest applied
  version and applies nothing.

On a large initialized database, prebuild the missing indexes concurrently first, outside a
transaction. The phase runner and API can keep running while they build. The
schema-migration then finds them by name and skips the builds:

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS chain_lineage_timestamp_idx
    ON bigname_phase.chain_lineage (chain_id, block_timestamp, block_number);
CREATE INDEX CONCURRENTLY IF NOT EXISTS project_resource_pointer_namehash_resolver_idx
    ON bigname_phase.project_resource_pointer (chain_id, namehash, resolver_address);
CREATE INDEX CONCURRENTLY IF NOT EXISTS project_registry_pointer_resource_idx
    ON bigname_phase.project_registry_pointer (chain_id, resource_id);
```

`IF NOT EXISTS` matches the index name only. An interrupted concurrent build leaves an
invalid index. The schema-migration checks all three names before its own builds and again
after them. It refuses a name that is not an index, is on another table, is not valid and
ready, or has another definition, and its error names the index. Check the same things
yourself after each concurrent build, so the schema-migration does not stop inside the
maintenance window:

```sql
SET search_path = pg_catalog;
SELECT c.relname, c.relkind, i.indrelid::regclass, i.indisvalid, i.indisready,
       pg_get_indexdef(i.indexrelid)
FROM pg_class AS c
LEFT JOIN pg_index AS i ON i.indexrelid = c.oid
WHERE c.relnamespace = 'bigname_phase'::regnamespace
  AND c.relname IN (
      'chain_lineage_timestamp_idx',
      'project_resource_pointer_namehash_resolver_idx',
      'project_registry_pointer_resource_idx');
RESET search_path;
```

Each row has `relkind` `i`, its own table as `indrelid`, and `indisvalid` and `indisready`
true. The definitions must be exactly these lines, which are the text the schema-migration
compares:

```text
CREATE INDEX chain_lineage_timestamp_idx ON bigname_phase.chain_lineage USING btree (chain_id, block_timestamp, block_number)
CREATE INDEX project_resource_pointer_namehash_resolver_idx ON bigname_phase.project_resource_pointer USING btree (chain_id, namehash, resolver_address)
CREATE INDEX project_registry_pointer_resource_idx ON bigname_phase.project_registry_pointer USING btree (chain_id, resource_id)
```

A missing index has no row. The schema-migration then builds it under the SHARE lock, so
build it concurrently first.

The remedy depends on the refusal:

- A name that is not an index: remove or rename that relation, then build the index.
- An index of the name on another table, or one that is not valid and ready: drop it with
  `DROP INDEX CONCURRENTLY bigname_phase.<index name>`, then build it again with the
  statement above.
- Another definition: the error prints the definition it found and the one it expects.
  Drop the index the same way and build it again with the statement above.

Before any drop, confirm in `pg_stat_progress_create_index` that no build of the index is
still running. Then run the schema-migrations again.

Ingest writes one more btree entry for each block it stores. Project writes one more for
each resource pointer and registry pointer it stores. Interpret writes one more for each
readable, active name surface whose raw name is at most 2000 bytes.

## Inconsistent logs from undeclared emitters are skipped

The build that skips a well-formed ENSv2 registry log that contradicts itself or its emitter's
earlier logs, when no manifest declares the emitter
([table ownership](storage.md#table-ownership)), changes the ENSv2 registry adapter, the skip
decision and the interpretation of a block that announces a registry in `crates/adapters/src`. It rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every chain. The
[projection content hash](glossary.md#projection-content-hash) moves with it.

What changes:

- Interpret no longer stops a chain on such a log. Before, one `LabelRegistered` whose label
  did not hash to its `labelHash` from any contract that had emitted `RegistryCreated()`
  failed the Interpret phase until an operator intervened. Now the log is skipped and the
  chain keeps up.
- The skipped log writes one `interpret_decode_skips` row whose `decode_context` starts with
  `inconsistent`, logs one warning and counts in
  `phase_runner_interpret_inconsistent_log_skips_total`
  ([pipeline monitoring](runbooks/pipeline-monitoring.md#interpret-inconsistent-log-skips)).
- Served data can change only where a chain holds such a log, or in a block that admits a
  registry or a resolver (`RegistryCreated`, `ResolverCreated`, `ProxyDeployed` or `Upgraded`):
  the admitted contract's logs in the block now run in Ethereum order as if it had been
  admitted at the block's start. A manifest-declared emitter still stops on the same log.
- Every block that admits a catalog entry not already live is interpreted twice, so Interpret
  does that block's work twice. That includes a later block that announces an admitted
  contract again, such as a proxy's `Upgraded` naming a declared implementation once more.
  Every other block is interpreted once.

Every chain needs a full-history Interpret redo, then the stamped Project redo it installs,
at a planned [re-derivation boundary](glossary.md#re-derivation-boundary) under matching
runner and API binaries. The change shares the release's one Interpret and Project redo
pair with its other hash-rotating changes. Do not mark old rows ready under the new hash.

It adds no schema-migration, table, manifest or setting. The manifest-authority fingerprint
and the compiled watch plan are unchanged, so stamp no Ingest redo.

## ENSv1→ENSv2 migration of a lease with no known holder

The build that reconciles the unwrapped ENSv1→ENSv2 migration of a `.eth` lease bigname first
learned of from a legacy-controller `NameRenewed`
([storage](storage.md#ensv1ensv2-correlation-visibility)) changes the migration proof in
`crates/adapters/src`. It rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every chain. The
[projection content hash](glossary.md#projection-content-hash) moves with it.

What changes for names:

- Interpret no longer stops at such a migration with "leaves 1 ENSv1 bindings open at its
  predecessor cleanup". The name serves its ENSv2 registration after the migration block, like a
  name with a known holder.
- Such a lease records the zero address as its holder. The proof now skips only its holder
  comparison for that lease, and checks every other clause. The writer's stop is unchanged.
- A migration of such a lease that had already moved on the BaseRegistrar, or that went through
  the NameWrapper, is unchanged.
- Each unwrapped boundary that derives without the proof logs a warning,
  `unwrapped ENSv1→ENSv2 migration boundary derives without its cleanup proof`, with a
  `clause` field naming the check that refused it.

These rows arrive through re-derivation, not through an in-place change. Every chain needs a
full-history Interpret redo, then the Project redo it installs, at a planned
[re-derivation boundary](glossary.md#re-derivation-boundary) under matching runner and API
binaries. A Project redo alone does not apply it. The change rides the next re-derivation
release and shares that release's one Interpret and Project redo pair with its other
hash-rotating changes. Do not mark old rows ready under the new hash.

It adds no schema-migration, table, manifest or setting. The manifest-authority fingerprint
and the compiled watch plan are unchanged, so stamp no Ingest redo.

## Wrapper expiry from a renewal that leaves the lease expired

The build that derives a wrapped `.eth` name's NameWrapper expiry from a wrapped-controller
renewal only when the renewed lease is later than the block timestamp
([architecture](architecture.md)) changes `crates/adapters/src`. It rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every chain. The
[projection content hash](glossary.md#projection-content-hash) moves with it.

What changes for names:

- A renewal that leaves the lease expired, such as `ETHRenewerV1.syncWrapper`'s
  `renew(label, 0)` on a name in grace or a renewal in grace too short to reach the block time,
  no longer moves the stored wrapper expiry. `NameWrapper.renew` writes nothing in that case,
  because `BaseRegistrar.ownerOf` reverts unless the lease ends after the block timestamp.
  (upstream: .refs/ens_v2_sepolia_20260629/contracts/src/registrar/ETHRenewerV1.sol:L106-L112 @ ens_v2_sepolia_20260629@ccaeb58)
  (upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L318-L330 @ ens_v1@91c966f)
  (upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L71-L76 @ ens_v1@91c966f)
- An emancipated or locked name whose stored wrapper expiry has passed while its lease is in
  grace serves the lapsed-wrapper shape: no `owner` or `manager`, `ens_v1.wrapper_state`
  `lapsed`, and `ens_v1.wrapper_expires_at` equal to the NameWrapper's own stored expiry. Its
  `status` and lease dates are unchanged.
- A renewal that brings the lease back still moves the wrapper expiry to the new lease plus the
  grace period.

These rows arrive through re-derivation, not through an in-place change. Every chain needs a
full-history Interpret redo, then the Project redo it installs, at a planned
[re-derivation boundary](glossary.md#re-derivation-boundary) under matching runner and API
binaries. A Project redo alone does not apply it. The change rides the next re-derivation
release and shares that release's one Interpret and Project redo pair with its other
hash-rotating changes. Do not mark old rows ready under the new hash.

It adds no schema-migration, table, manifest or setting. The manifest-authority fingerprint
and the compiled watch plan are unchanged, so stamp no Ingest redo.

## A resolver's classification change recomposes only the names that read it

The build that narrows which names a resolver's classification change recomposes
(see [owned key families](projections.md#owned-key-families)) changes one
Project statement, `project:families.resolution_paths.prepare`.

- A name whose ENSv1 registry pointer names the changed resolver reads it as its
  own pointer. It recomposes itself and the `.eth` names under it that read
  that pointer: names of three or more labels with no resolver of their own.
  Before, it recomposed every name under it, so a change of the resolver `eth`
  points at recomposed every `.eth` name.
- The same holds for an ENSv1 resource pointer at the resolver, which one ENSv1
  `ResolverChanged` writes beside the registry pointer.
- A name whose ENSv2 resource pointer names the resolver, or that also has
  another change in the publication, still recomposes every name under it.
- Which names Project recomposes in each batch changes, not what they serve.
  Stored rows and API responses are the same as before.
- The statement is in `crates/project/src`, an input of the
  [projection content hash](glossary.md#projection-content-hash) only. That hash
  rotates for every chain. The
  [interpreter content hash](glossary.md#interpreter-content-hash) does not.
  Every chain needs one full-range Project redo and no Interpret redo, at a
  planned [re-derivation boundary](glossary.md#re-derivation-boundary) under
  matching runner and API binaries. The change rides the next release that
  redoes Project and shares that release's Project redo.
- It adds no table, schema-migration, manifest or setting. The
  manifest-authority fingerprint and the compiled watch plan are unchanged, so
  stamp no Ingest redo.

## Registry implementations read from the migration manifest

The build that reads the supported ENSv2 registry implementations from the active migration
manifest ([registry implementation declarations](manifests.md#registry-implementation-declarations))
removes the per-epoch implementation tables from `crates/adapters/src` and from the storage
families' registry support. The two implementation roles become repeatable, so a manifest
can declare several pairs, each from its own start block. The migration controllers are
read by the range that holds each transaction's block. The build moves the
`ens_v2_mainnet_20261002` pin to namechain `4f47cbcc`, which records the 2026-10-23 and
2026-10-26 mainnet redeploys, and the mainnet migration manifest declares the
2026-10-26 set ([mainnet deployment](mainnet-deployment.md)).

- Both hashes rotate for every chain. The manifest crate and the adapter files are inputs
  of the [interpreter content hash](glossary.md#interpreter-content-hash), and the manifest
  crate and storage registry support are inputs of the
  [projection content hash](glossary.md#projection-content-hash). Every chain needs a
  full-history Interpret redo, then the Project redo it installs, at a planned
  [re-derivation boundary](glossary.md#re-derivation-boundary) under matching runner and
  API binaries. The change rides the next full re-derivation release and shares its
  Interpret and Project redo pair.
- The mainnet migration manifest declares new addresses for the locked migration
  controller, the migration helper and both registry implementations. The earlier ones leave
  the manifest and are treated as never declared. Manifest synchronization records a
  [manifest-authority marker](glossary.md#manifest-authority-marker) on mainnet and stamps
  a required Ingest redo from block `26277137`, the earliest new declaration's start
  ([watch-plan widening](manifests.md#mandatory-historical-fetch-after-watch-plan-widening)).
  Complete that Ingest redo, then the full-history Interpret redo with
  `--attest-watch-set-coverage`, then the Project redo it installs, before the matching
  API serves. Sepolia changes no manifest and gets no marker and no Ingest redo.
- Schema-migration `20261027150000_registry_permission_departure_index.sql` installs one
  read-only normalized-event index, `normalized_events_registry_departure_idx`, the
  upgrade-disqualifier probe for every declared implementation. A populated
  `normalized_events` requires it. Before applying the migration on an initialized
  database, run
  [`ops/registry-permission-indexes/install.sql`](../ops/registry-permission-indexes/install.sql)
  outside a transaction, following its
  [prebuild, headroom and recovery instructions](../ops/registry-permission-indexes/README.md).
  The schema-migration validates the index, refuses a populated table without it or with
  another definition, then adopts it without a rebuild. Empty schemas build it directly.
  `ops/walk-index-set/drop.sql` drops it with the other Project and API indexes, and its
  `install.sql` rebuilds it. The four earlier per-implementation departure indexes stay
  in place and are no longer read.
- It adds no table or setting.

After the redo, check on mainnet that a registry the factory created through the declared
WrapperRegistry implementation lists its parent owner's grants on
[`GET /v1/permissions`](api-v1-routes.md#get-v1permissions).

## A `.eth` lease's holder owns the name whatever the registry owner is

The build that serves a live BaseRegistrar lease's token holder as `owner` when the name's
registry owner is zero, and that omits `owner` and `manager` whenever a name serves `status`
`released` ([projections](projections.md#exact-name-projection), ownerless registry), changes
the lifecycle composition and the name relations Project stores
(`crates/storage/src/families/control/lifecycle/`, `crates/storage/src/families/name/`,
`crates/storage/src/families/records/`, `crates/storage/src/address_names/`). It rotates the
[projection content hash](glossary.md#projection-content-hash) for every chain. The
[interpreter content hash](glossary.md#interpreter-content-hash) does not rotate.

What changes for names:

- A `.eth` second-level name whose registry owner is zero and that has an
  [implied lease](glossary.md#implied-lease) serves the lease's token holder as `owner`, its
  arm's `authority` (`ens_v1`, or `ens_v0` while only the 2017 registry records the node), and
  no `manager` or registry owner. It is listed for the holder under `owner`, in address names
  and in batch lookup, and it matches that `authority` filter. Before, it served no owner and
  no authority and was listed for nobody.
- A name the registrar schedule or a lapsed ENSv2 reservation released, while no release of its
  lease is retained, serves no `owner` or `manager` and is listed for neither. Before, it served
  `released` with the last owner.

These rows arrive through re-derivation. Every chain needs one full-range Project redo and no
Interpret redo, at a planned [re-derivation boundary](glossary.md#re-derivation-boundary)
under matching runner and API binaries. The change rides the next release that redoes
Project and shares that release's Project redo. Do not mark old rows ready under the new
hash.

## ENSv2 registry resolver edges only while reachable

The build that gates an ENSv2 registry's resolver pointers on its reachability
([architecture](architecture.md#discovery-graph)) changes `crates/adapters/src`. It rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every chain. The
[projection content hash](glossary.md#projection-content-hash) moves with it.

What changes:

- A registry that announces itself with `RegistryCreated()` and that nothing reachable mounts
  no longer opens `resolver` discovery edges. The resolvers it points at get no classification
  row, no Project work block and no name selection from it.
- When a reachable registry mounts it, each of its tokens with a resolver opens its edge in the
  mount block. The entries it held before the mount serve from there, as before.
- When it loses its last mount path, its edges close in that block, or at the start of the block
  where the expiry is first seen. When an expiry makes it reachable, because the entry its parent
  claim names expired and a reachable mount takes over, its edges open at the start of that block.
- A registry that stays reachable keeps byte-identical edges.

A later change to the ENSv2 suffix anchors, from a manifest's `[[roots]]` or a declared ENSv2
registry, does not rotate the interpreter content hash. Plan a re-derivation from the first block
the change affects. Interpret re-derives names under the new anchors, but it does not open or close
the resolver edges of registries whose reachability the change moves.

The announcement admission itself is unchanged, so the watch plan is too. Every announcement is
read from all emitters, so one Interpret pass admits all the announcements in its range, one
Ingest repair fetches their logs, and a resolver they announce adds at most one more. The
discovery repair loop's pass limit bounds those kinds of repair, not the number of admitted
addresses.

These rows arrive through re-derivation, not through an in-place change. Every chain needs a
full-history Interpret redo, then the Project redo it installs, at a planned
[re-derivation boundary](glossary.md#re-derivation-boundary) under matching runner and API
binaries. The change shares the release's one Interpret and Project redo pair with its other
hash-rotating changes. Do not mark old rows ready under the new hash.

It adds no schema-migration, table, manifest or setting. The manifest-authority fingerprint
and the compiled watch plan are unchanged, so stamp no Ingest redo.

## An ENSv1 name with no pointer on its selected resource serves its registry resolver

The build that serves the node's ENSv1 registry pointer as `resolver`, and that resolver's
records, for an `ens_v1` name whose selected resource carries no pointer of its own
([projections](projections.md#an-ensv1-name-serves-the-resolver-its-registry-record-holds)),
changes the composed resolver and the record inventory Project stores
(`crates/storage/src/families/name/serving.rs`,
`crates/storage/src/families/records/serving.rs`,
`crates/storage/src/families/records/inventory_selection.rs`). It rotates the
[projection content hash](glossary.md#projection-content-hash) for every chain. The
[interpreter content hash](glossary.md#interpreter-content-hash) does not rotate.

What changes for names:

- A name such as a legacy `.eth` name whose registry `NewResolver` sits on another resource of
  its node, or carries no name, serves the registry's resolver and its records on name detail,
  lookup, the records route and the name lists. Before, it served a null `resolver` with no
  reason while `ens_v1.resolver` named one.
- `relation=resolves_to` lists such a name under an address its registry resolver holds for
  the node.
- Such a name whose registry pointer is a clear serves a null `resolver` with the clear as its
  latest event. Before, it served no latest event.

These rows arrive through re-derivation. Every chain needs one full-range Project redo and no
Interpret redo, at a planned [re-derivation boundary](glossary.md#re-derivation-boundary)
under matching runner and API binaries. The change rides the next release that redoes
Project and shares that release's Project redo. Do not mark old rows ready under the new
hash.

It adds no schema-migration, table, manifest or setting. The manifest-authority fingerprint
and the compiled watch plan are unchanged, so stamp no Ingest redo.

## The ENSV2Resolver is declared and not projected

The mainnet ENSv2 resolver manifest declares the ENSV2Resolver
`0x3071ad643ce4ed8b3d67b289845b45db82b068a4` from block `26216293`, with role `ensv2_resolver`
([ENSV2Resolver declaration](manifests.md#ensv2resolver-declaration)). Project files the
address under that declaration as unsupported, with `composite_resolver_not_projected`. It is
the ENSv1 `eth` node's resolver, and a handful of names point at it. Their records stay
withheld, and only the reason changes, from `resolver_not_declared`. No resolution outcome
changes. The resolver's own summary moves to the ENSv2 resolver family and manifest.

- The [projection content hash](glossary.md#projection-content-hash) rotates for every chain.
  The [interpreter content hash](glossary.md#interpreter-content-hash) does not: the change
  touches no `[[abi.events]]` block and no interpret-side source. The change rides the next
  full re-derivation release and shares its Interpret and Project redo pair. A Project redo
  alone does not apply it.
- The manifest is edited in place as version 1, so it keeps its `manifest_id`, and no
  supported row is re-stamped. Manifest synchronization records a
  [manifest-authority marker](glossary.md#manifest-authority-marker) on mainnet and stamps a
  required Ingest redo from block `26216293`, the declaration's start
  ([watch-plan widening](manifests.md#mandatory-historical-fetch-after-watch-plan-widening)).
  The contract's deployed ABI declares no event, so it emits none of the family's events and
  that fetch returns no log.
  (upstream: .refs/ens_v2_mainnet_20261002/contracts/deployments/mainnet/ENSV2Resolver.json:L3-L548 @ ens_v2_mainnet_20261002@4f47cbcc)
  Complete it before the Interpret redo, as for any marker. Sepolia changes no manifest and
  gets no marker and no Ingest redo.
- Schema-migration `20261102120000_project_resolver_classification_reason_comment.sql`
  replaces the comment on `project_resolver_classification.unsupported_reason` so it names the
  new reason. It changes no column, index or row, and needs no preparation.
- It adds no table or setting.

After the redo, check on mainnet that the address's `project_resolver_classification` row is
`ens_v2_resolver_l1` / `ensv2_resolver`, `unsupported`, with `composite_resolver_not_projected`.

## Numeric BaseRegistrar lifecycle on Mainnet

The build that interprets the BaseRegistrar's own numeric `NameRegistered` and `NameRenewed` on
the Mainnet profile, except the BaseRegistrar call of an admitted controller event of the same
kind for the same node later in the transaction ([manifests](manifests.md#ens-mainnet),
[storage semantics](storage.md)) changes `crates/adapters/src` and
`manifests/mainnet/ethereum/ens/ens_v1_registrar_l1/v1.toml`. It
rotates the [interpreter content hash](glossary.md#interpreter-content-hash) for every chain.

What changes for names:

- A name the January 2020 registrar migration moved has its lease from the migration's own
  transaction, named by its namehash whether or not its label is known. A later label import or
  label-bearing event renames it on read and re-keys nothing.
- A migrated name never renewed since is `expired` in grace and `released` after it, with no
  `owner` or `manager`, like any other lapsed `.eth` name. Before, it served `active` with its
  registry owner and no expiry.
- A migrated name that is still live serves the same `owner`, `manager`, `expires_at` and
  `registered_at` as before. Its selected binding is now the lease, and its address-name history
  shows the migration contract as a registrant for the length of the migration transaction.
- A registration or renewal through a controller this profile does not admit now keeps its lease
  and expiry.
- A registration or renewal through an admitted controller is interpreted exactly as before. The
  controller's event owns it, and the numeric event in its transaction derives nothing.
- After the ENSv2 activation, a renewal through the ENSv1 renewal bridge has no admitted
  controller event, so its numeric `NameRenewed` renews the ENSv1 lease, as on Sepolia. The
  lease's rows change under a name the ENSv2 arm decides, and what that name serves does not.
- A Graveyard cleanup is still skipped and opens no lease.

The manifest-authority fingerprint changes on Ethereum Mainnet. The registrar manifest now
declares the lifecycle events of the two numeric events. Synchronization records a
[manifest-authority marker](glossary.md#manifest-authority-marker), so Mainnet needs the
token-attested full-range Interpret redo and the downstream stamped Project redo described under
[phase-runner configuration](#phase-runner-configuration). The same event signatures, emitter and
start block are watched, so the compiled watch plan is unchanged and no Ingest redo is needed.

These rows arrive through re-derivation, not through an in-place change. Every chain needs a
full-history Interpret redo, then the Project redo it installs, at a planned
[re-derivation boundary](glossary.md#re-derivation-boundary) under matching runner and API
binaries. The one redo per chain discharges both the hash rotation and the marker. The change
rides the next re-derivation release and shares that release's one Interpret and Project redo
pair with its other hash-rotating changes. Do not mark old rows ready under the new hash.

It adds no schema-migration, table or setting.

## Prefix bucket indexes for search

The build that bounds a short-prefix `GET /v1/search` by its page changes how a dense class
reads its candidates. A dense class is a [search document](storage.md#durable-search-data)
class whose postings exceed 1,024 for every term of the prefix.

- Before, such a class walked the whole name order from its first entry, or from the
  cursor, and filtered each entry by the prefix. A one- or two-character prefix read every
  name that sorts before it on the first page.
- It now reads the bucket of the first one, two or three characters of the prefix, from
  the cursor, in page order, and stops at the page limit. A longer prefix reads the
  three-character bucket and filters it. The statements are
  `storage:families.name.search_candidates.prefix1` to `prefix3`
  ([table ownership](storage.md#table-ownership)).
- Contains and exact searches, and prefixes with a term of 1,024 postings or fewer, read
  as before. Responses, their order and their cursors do not change.
- Neither content hash rotates. `crates/storage/src/families/search_dictionary.rs` and
  `search_dictionary/candidates.rs` are serving reads outside both hashes, and the baselines
  and schema-migrations are inputs of neither. No redo is needed. The change ships as an
  API image swap plus the schema-migration.
- It adds no table, manifest or setting. The manifest-authority fingerprint and the compiled
  watch plan are unchanged, so stamp no Ingest redo.

Schema-migration `20261029120000_search_prefix_bucket_indexes.sql` installs three read-only
btree indexes on `name_search_documents`. An index that already exists under its name, with
the reviewed definition, is adopted without a build and without a lock on the table. A
missing index is built with an ordinary `CREATE INDEX`, which holds a SHARE lock on
`name_search_documents` until the schema-migration commits and blocks Interpret's writes to
it. Apply the schema-migration with the phase runner, redo processes and API stopped, with
the same `lock_timeout`, `statement_timeout` and retry procedure as the other index
schema-migrations and `--target-version 20261029120000`.

On a large initialized database, prebuild the indexes concurrently first, outside a
transaction. The phase runner and API can keep running while they build, and the new API
image reads them as soon as it serves. The schema-migration then finds them by name and
skips the builds:

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS name_search_documents_prefix1_idx
    ON bigname_phase.name_search_documents
    (spelling_class, left(name, 1), name, namespace, namehash)
    WHERE spelling_class IN (0, 1);
CREATE INDEX CONCURRENTLY IF NOT EXISTS name_search_documents_prefix2_idx
    ON bigname_phase.name_search_documents
    (spelling_class, left(name, 2), name, namespace, namehash)
    WHERE spelling_class IN (0, 1);
CREATE INDEX CONCURRENTLY IF NOT EXISTS name_search_documents_prefix3_idx
    ON bigname_phase.name_search_documents
    (spelling_class, left(name, 3), name, namespace, namehash)
    WHERE spelling_class IN (0, 1);
```

Then analyze the table. An expression index has no statistics until the table is analyzed:

```sql
ANALYZE bigname_phase.name_search_documents;
```

`IF NOT EXISTS` matches the index name only. An interrupted concurrent build leaves an
invalid index. The schema-migration checks all three names before its own builds and again
after them. It refuses a name that is not an index, is on another table, is not valid and
ready, or has another definition, and its error names the index. Check the same things
yourself after each concurrent build, so the schema-migration does not stop inside the
maintenance window:

```sql
SET search_path = pg_catalog;
SELECT c.relname, c.relkind, i.indrelid::regclass, i.indisvalid, i.indisready,
       pg_get_indexdef(i.indexrelid)
FROM pg_class AS c
LEFT JOIN pg_index AS i ON i.indexrelid = c.oid
WHERE c.relnamespace = 'bigname_phase'::regnamespace
  AND c.relname IN (
      'name_search_documents_prefix1_idx',
      'name_search_documents_prefix2_idx',
      'name_search_documents_prefix3_idx');
RESET search_path;
```

It must return three rows. Each has `relkind` `i`, `indrelid`
`bigname_phase.name_search_documents`, and `indisvalid` and `indisready` true. The
definitions must be exactly these lines, which are the text the schema-migration compares:

```text
CREATE INDEX name_search_documents_prefix1_idx ON bigname_phase.name_search_documents USING btree (spelling_class, "left"(name, 1), name, namespace, namehash) WHERE (spelling_class = ANY (ARRAY[0, 1]))
CREATE INDEX name_search_documents_prefix2_idx ON bigname_phase.name_search_documents USING btree (spelling_class, "left"(name, 2), name, namespace, namehash) WHERE (spelling_class = ANY (ARRAY[0, 1]))
CREATE INDEX name_search_documents_prefix3_idx ON bigname_phase.name_search_documents USING btree (spelling_class, "left"(name, 3), name, namespace, namehash) WHERE (spelling_class = ANY (ARRAY[0, 1]))
```

A missing index has no row. The schema-migration then builds it under the SHARE lock, so
build it concurrently first.

The remedy depends on the refusal:

- A name that is not an index: remove or rename that relation, then build the index.
- An index of the name on another table, or one that is not valid and ready: drop it with
  `DROP INDEX CONCURRENTLY bigname_phase.<index name>`, then build it again with the
  statement above.
- Another definition: the error prints the definition it found and the one it expects.
  Drop the index the same way and build it again with the statement above.

Before any drop, confirm in `pg_stat_progress_create_index` that no build of the index is
still running. Then run the schema-migrations again.

Interpret and the verified label-preimage importer write three more btree entries for each
raw-backed or structural search document of at most 2000 bytes they insert or change.

## A partial index for the Transfer arm of the history handoff probe

The build that adds `normalized_events_v1_transfer_node_idx` changes how history's registry
handoff read finds a name's registry `Transfer` events. The read runs for history pages with
`include=data` ([table ownership](storage.md#table-ownership)).

- Before, its two `Transfer` arms read `normalized_events_project_name_node_idx`. Under a
  top-level node such as `eth` that index holds every second-level name's `NewOwner` events,
  none of which is a `Transfer`, so the arms read all of them. On a large database the history
  of such a node failed at the API's statement timeout.
- The arms now read the new partial index, which holds `Transfer` events only. Responses do
  not change. The statement in `crates/storage/src/history/registry_handoffs.rs` is unchanged.
- Neither content hash rotates. The baseline and the schema-migration are inputs of neither,
  and no hashed file changes. No redo is needed. The change ships as an image swap plus the
  schema-migration.
- It adds no table, manifest or setting. The manifest-authority fingerprint and the compiled
  watch plan are unchanged, so stamp no Ingest redo.

Schema-migration `20261102130000_normalized_events_v1_transfer_node_index.sql` installs the
index. Where an index of that name already exists, valid and ready, with the reviewed
definition, the schema-migration adopts it without a build and without a lock, so it is a
no-op on a database where the index was already built by hand with the statement below. An
empty `normalized_events` builds it directly. A populated table without it is refused, so on
an initialized database prebuild it concurrently first, outside a transaction. The phase
runner and API can keep running while it builds, and the API reads it as soon as it is
valid:

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS normalized_events_v1_transfer_node_idx
    ON bigname_phase.normalized_events (chain_id, (namespace || ':' || lower(after_state ->> 'node')), block_number)
    INCLUDE (normalized_event_id)
    WHERE event_kind = 'AuthorityTransferred'
      AND source_family IN ('ens_v1_registry_l1', 'basenames_base_registry')
      AND after_state ->> 'source_event' = 'Transfer'
      AND canonicality_state IN ('canonical', 'safe', 'finalized');
ANALYZE bigname_phase.normalized_events;
```

`IF NOT EXISTS` matches the index name only, and an interrupted concurrent build leaves an
invalid index. Check the index after the build:

```sql
SET search_path = pg_catalog;
SELECT c.relkind, i.indrelid::regclass, i.indisvalid, i.indisready,
       pg_get_indexdef(i.indexrelid)
FROM pg_class AS c
LEFT JOIN pg_index AS i ON i.indexrelid = c.oid
WHERE c.relnamespace = 'bigname_phase'::regnamespace
  AND c.relname = 'normalized_events_v1_transfer_node_idx';
RESET search_path;
```

It must return one row with `relkind` `i`, `indrelid` `bigname_phase.normalized_events`, and
`indisvalid` and `indisready` true. The definition must be exactly this line, which is the
text the schema-migration compares:

```text
CREATE INDEX normalized_events_v1_transfer_node_idx ON bigname_phase.normalized_events USING btree (chain_id, (((namespace || ':'::text) || lower((after_state ->> 'node'::text)))), block_number) INCLUDE (normalized_event_id) WHERE ((event_kind = 'AuthorityTransferred'::text) AND (source_family = ANY (ARRAY['ens_v1_registry_l1'::text, 'basenames_base_registry'::text])) AND ((after_state ->> 'source_event'::text) = 'Transfer'::text) AND (canonicality_state = ANY (ARRAY['canonical'::bigname_phase.canonicality_state, 'safe'::bigname_phase.canonicality_state, 'finalized'::bigname_phase.canonicality_state])))
```

The schema-migration refuses a name that is not an index, an index on another table or one
that is not valid and ready, and another definition. Its error names the index and, for
another definition, prints the definition it found and the one it expects. The recovery
steps:

- A name that is not an index: remove or rename that relation, then build the index with the
  statement above.
- Any other refusal: confirm in `pg_stat_progress_create_index` that no build of the index is
  still running, drop it with
  `DROP INDEX CONCURRENTLY bigname_phase.normalized_events_v1_transfer_node_idx`, then build
  it again with the statement above.

Then run the schema-migrations again. `ops/walk-index-set/drop.sql` drops the index with the
other Project and API indexes, and its `install.sql` rebuilds it.

## A partial index for the registry role counts

The build that adds `normalized_events_registry_roles_idx` changes how a registry's role
counts are read. The registry detail route and its labels route read them with
`include=counts` ([table ownership](storage.md#table-ownership)).

- Before, the statement in `apps/api/src/v2/registries/role_counts.rs` read
  `normalized_events_emitter_history_idx`, which holds every event a registry emitted, and
  dropped every row that was not a role change. For a registry with a long history the counts
  could fail at the API's statement timeout.
- The statement now reads the new partial index, which holds the registry role changes only.
  Responses do not change. The statement is unchanged.
- Neither content hash rotates. The baseline and the schema-migration are inputs of neither,
  and no hashed file changes. No redo is needed. The change ships as an image swap plus the
  schema-migration.
- It adds no table, manifest or setting. The manifest-authority fingerprint and the compiled
  watch plan are unchanged, so stamp no Ingest redo.

Schema-migration `20261102140000_normalized_events_registry_roles_index.sql` installs the
index. Where an index of that name already exists, valid and ready, with the reviewed
definition, the schema-migration adopts it without a build and without a lock, so it is a
no-op on a database where the index was already built by hand with the statement below. An
empty `normalized_events` builds it directly. A populated table without it is refused, so on
an initialized database prebuild it concurrently first, outside a transaction. The phase
runner and API can keep running while it builds, and the API reads it as soon as it is
valid:

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS normalized_events_registry_roles_idx
    ON bigname_phase.normalized_events (
        chain_id,
        lower(raw_fact_ref ->> 'emitting_address'),
        resource_id,
        lower(after_state ->> 'subject'),
        block_number DESC,
        transaction_index DESC NULLS LAST,
        log_index DESC NULLS LAST,
        normalized_event_id DESC
    )
    WHERE source_family IN ('ens_v2_root_l1', 'ens_v2_registry_l1')
      AND event_kind IN ('PermissionChanged', 'RootPermissionChanged')
      AND after_state ->> 'source_event' = 'EACRolesChanged'
      AND resource_id IS NOT NULL
      AND after_state ->> 'subject' IS NOT NULL
      AND consumer_visibility = 'activated'
      AND canonicality_state IN ('canonical', 'safe', 'finalized');
ANALYZE bigname_phase.normalized_events;
```

`ops/walk-index-set/install.sql` also builds it, together with any other index of the walk
index set that is missing. The statement above builds this one only.

`IF NOT EXISTS` matches the index name only, and an interrupted concurrent build leaves an
invalid index. Check the index after the build:

```sql
SET search_path = pg_catalog;
SELECT c.relkind, i.indrelid::regclass, i.indisvalid, i.indisready,
       pg_get_indexdef(i.indexrelid)
FROM pg_class AS c
LEFT JOIN pg_index AS i ON i.indexrelid = c.oid
WHERE c.relnamespace = 'bigname_phase'::regnamespace
  AND c.relname = 'normalized_events_registry_roles_idx';
RESET search_path;
```

It must return one row with `relkind` `i`, `indrelid` `bigname_phase.normalized_events`, and
`indisvalid` and `indisready` true. The definition must be exactly this line, which is the
text the schema-migration compares:

```text
CREATE INDEX normalized_events_registry_roles_idx ON bigname_phase.normalized_events USING btree (chain_id, lower((raw_fact_ref ->> 'emitting_address'::text)), resource_id, lower((after_state ->> 'subject'::text)), block_number DESC, transaction_index DESC NULLS LAST, log_index DESC NULLS LAST, normalized_event_id DESC) WHERE ((source_family = ANY (ARRAY['ens_v2_root_l1'::text, 'ens_v2_registry_l1'::text])) AND (event_kind = ANY (ARRAY['PermissionChanged'::text, 'RootPermissionChanged'::text])) AND ((after_state ->> 'source_event'::text) = 'EACRolesChanged'::text) AND (resource_id IS NOT NULL) AND ((after_state ->> 'subject'::text) IS NOT NULL) AND (consumer_visibility = 'activated'::text) AND (canonicality_state = ANY (ARRAY['canonical'::bigname_phase.canonicality_state, 'safe'::bigname_phase.canonicality_state, 'finalized'::bigname_phase.canonicality_state])))
```

The schema-migration refuses a name that is not an index, an index on another table or one
that is not valid and ready, and another definition. Its error names the index and, for
another definition, prints the definition it found and the one it expects. The recovery
steps:

- A name that is not an index: remove or rename that relation, then build the index with the
  statement above.
- Any other refusal: confirm in `pg_stat_progress_create_index` that no build of the index is
  still running, drop it with
  `DROP INDEX CONCURRENTLY bigname_phase.normalized_events_registry_roles_idx`, then build it
  again with the statement above.

Then run the schema-migrations again. `ops/walk-index-set/drop.sql` drops the index with the
other Project and API indexes, and its `install.sql` rebuilds it.

## An ordered index for the resolver links page

The build that adds `project_resolver_link_order_idx` changes how
`GET /v1/resolvers/{chain_id}/{address}/links` reads a resolver's links
([table ownership](storage.md#table-ownership)).

- Before, the statement in `crates/storage/src/families/topology/collections.rs` rendered every
  link of the resolver, with its name and link event, then sorted them all to cut one page. It
  counted the total from the same rendered rows.
- The page now walks the new index from the cursor and stops at the page size, and only the
  page's links are rendered. The total counts the resolver's links directly. Rows, order,
  cursors and totals do not change.
- Neither content hash rotates. The baseline and the schema-migration are inputs of neither,
  and the changed statement is in a serving reader, not a hashed file. No redo is needed. The
  change ships as an image swap plus the schema-migration.
- It adds no table, manifest or setting. The manifest-authority fingerprint and the compiled
  watch plan are unchanged, so stamp no Ingest redo.

Roll it out in this order:

1. Prebuild the index with the statement below.
2. Apply schema-migration `20261103130000_project_resolver_link_order_index.sql`.
3. Swap the image.

The schema-migration installs the index. Where an index of that name already exists, valid and
ready, with the reviewed definition, it adopts it without a build and without a lock, so it is
a no-op on a database where the index was already built by hand with the statement below. An
empty `project_resolver_link` builds it directly. A populated table without it is refused, so
on an initialized database prebuild it concurrently first, outside a transaction. The phase
runner and API can keep running while it builds. The previous image does not read the index,
and the family step keeps it current like the table's primary key:

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS project_resolver_link_order_idx
    ON bigname_phase.project_resolver_link
        (chain_id, resolver_address, lpad(record_id, 78, '0'), node)
    WHERE record_id <> '0';
ANALYZE bigname_phase.project_resolver_link;
```

`IF NOT EXISTS` matches the index name only, and an interrupted concurrent build leaves an
invalid index. Check the index after the build:

```sql
SET search_path = pg_catalog;
SELECT c.relkind, i.indrelid::regclass, i.indisvalid, i.indisready,
       pg_get_indexdef(i.indexrelid)
FROM pg_class AS c
LEFT JOIN pg_index AS i ON i.indexrelid = c.oid
WHERE c.relnamespace = 'bigname_phase'::regnamespace
  AND c.relname = 'project_resolver_link_order_idx';
RESET search_path;
```

It must return one row with `relkind` `i`, `indrelid` `bigname_phase.project_resolver_link`,
and `indisvalid` and `indisready` true. The definition must be exactly this line, which is the
text the schema-migration compares:

```text
CREATE INDEX project_resolver_link_order_idx ON bigname_phase.project_resolver_link USING btree (chain_id, resolver_address, lpad(record_id, 78, '0'::text), node) WHERE (record_id <> '0'::text)
```

The schema-migration refuses a name that is not an index, an index on another table or one
that is not valid and ready, and another definition. Its error names the index and, for
another definition, prints the definition it found and the one it expects. The recovery
steps:

- A name that is not an index: remove or rename that relation, then build the index with the
  statement above.
- Any other refusal: confirm in `pg_stat_progress_create_index` that no build of the index is
  still running, drop it with
  `DROP INDEX CONCURRENTLY bigname_phase.project_resolver_link_order_idx`, then build it again
  with the statement above.

Then run the schema-migrations again. An image swap without the index serves the same
responses, but each page sorts every link of the resolver first.

## The phase runner rebuilds the indexes drop.sql drops before Project

The build that has the phase runner rebuild the `normalized_events` indexes
[`ops/walk-index-set/drop.sql`](../ops/walk-index-set/README.md) drops (TYR-457, see
[walk index set](storage.md#walk-index-set)) changes the runner and adds a read of the drop
list's catalog state to `bigname-storage`.

- Before, after `drop.sql` an operator had to stop the runner or the one-shot redo while
  Interpret's last batches ran and run `install.sql`. A missed stop let Project, and the API
  after it, read without those indexes, and on a large database an API read could exceed
  `BIGNAME_API_DB_STATEMENT_TIMEOUT_MS`.
- Now, at every Project entry, the runner builds any index of the list that is missing, and
  drops and rebuilds one that is not valid and ready, before Project's first batch. It uses
  `install.sql`'s statements, one at a time with `CREATE INDEX CONCURRENTLY`, then analyzes
  the table. With every index in place it reads the catalog once and builds nothing.
- Neither content hash rotates: no hashed file changes. It adds no schema-migration, no
  manifest change and no redo. It ships as an image swap.
- It adds two optional settings for the rebuild's connection,
  `BIGNAME_PHASE_RUNNER_RESTORE_MAINTENANCE_WORK_MEM` and
  `BIGNAME_PHASE_RUNNER_RESTORE_PARALLEL_MAINTENANCE_WORKERS`. Unset, the server's
  `maintenance_work_mem` and `max_parallel_maintenance_workers` apply.

The runner's login must own `normalized_events`, as it does when that login ran
`init-schema`. Check it before the swap:

```sql
SELECT tableowner = current_user FROM pg_tables
WHERE schemaname = 'bigname_phase' AND tablename = 'normalized_events';
```

If any index of the list is missing on a database whose chains are served, run
`install.sql` by hand before the swap, with the runner still on the old image. The new runner
then finds every index in place and builds nothing, so Project and Live do not wait.

While the runner builds:

- The chain's Project, and so its Live, wait. Another chain's Project entry waits too, on the
  rebuild's lock, and then finds the indexes in place.
- Interpret on another chain keeps running, and the API keeps serving what was published.
- The runner records loop progress, so a long build does not raise the stale-loop alert.
- Each build first waits for storage capacity, with the batch loop's ceiling and floor. While
  either is breached the runner logs
  `the rebuild of the normalized_events indexes the walk index set scripts drop waits until storage capacity recovers`
  with `breach_reasons`, `database_size_bytes` and `free_disk_bytes`, and the gauge
  `phase_runner_walk_index_capacity_blocked{chain}` reads 1. A running Project row is paused
  meanwhile and resumed after. An idle or completed one records no loop progress, so a long
  wait raises the stale-loop alert. An invalid leftover is dropped before the wait, which
  frees the space it holds.

When a build fails:

- A build or drop that fails stops the chain with an error that names the index and the
  cause. The runner does not retry it in the process: another chain's Project entry stops
  with the same error instead of building again. The runner stays up until it is stopped.
- Each start drops the invalid leftover and builds it again, so fix the cause and then restart
  the runner. A cause that persists stops the chain again with the same error.
- A name held by another relation is refused and never dropped.

The [walk index set README](../ops/walk-index-set/README.md#the-phase-runners-rebuild) lists
the log lines and the recovery.

A release that adds an index to the drop list is deployed in this order:

1. The phase runner. On an initialized database it builds the new index at its first Project
   entry, and after the build logs
   `every normalized_events index the walk index set scripts drop is in place`. On a served
   chain that build holds Project and Live for its length, so prefer building the index by
   hand first with the release's statement while the runner keeps running. The runner then
   finds it in place, builds nothing and logs no build line.
2. The schema-migrations, once the runner has logged that line or the operator's build has
   finished. A schema-migration that installs such an index adopts the valid index the runner
   or the operator built, without a build. Run while the build is still going, it finds an
   invalid index under the name and fails its check.
3. The API, once every index on the list is in place. An API of a release that has the
   [startup check](#the-api-refuses-to-start-without-the-indexes-dropsql-drops) refuses to
   start before then. The API and the runner share an image, so keep the API on the previous
   image until the runner has logged that line or the operator's build has finished, or start
   it with `BIGNAME_API_WALK_INDEX_SET_CHECK=warn` and unset that after.

## The child listing family and its counts

The build that stores each parent's listed children (TYR-455) adds the child listing family,
`project_child_listing`, and its counts, `project_child_listing_count`
(see [child listing](projections.md#child-listing)). Project derives a listed child's
row from the children relation at every publication, journals it with the other families, and
keeps each parent's count and each (parent, label registry) count from the same diff. The
composition pass derives every parent's rows in a children stream after the names stream.

- It needs `20261103120000_project_child_listing.sql`. The schema-migration creates the three
  tables and their indexes, plus `project_parent_subregistry_address_idx`, which the family step's
  work list reads. It takes the family marker table in `EXCLUSIVE` mode first and builds that
  index on a populated table in its own transaction, so apply it in the redo's maintenance window.
  It resets nothing: the new tables start empty and the redo fills them.
- Each listing row keeps the label hashes its stored name still spells as `[labelhash]`
  (`unhealed_labelhashes`), with a GIN index. A preimage observation derives again, by that
  index, only the rows that hold one of its labels. Those are the labels of the observed name, or
  the one label an observation with no name carries. The adapter writes such an observation for
  a label whose full name it does not know yet, such as a label an ENSv2 registry registers before
  the registry's parent name is known. On mainnet most blocks carry a preimage observation and
  most labels are unhealed, so selecting by label instead would derive every unspelled name under
  a shared label, such as every unspelled `.eth` name, at nearly every block.
- An undo restores the listing rows and counts from the journal like the other families. It then
  derives the restored rows that still spell a label as `[labelhash]` again at the restored block,
  and writes only those it spells further, journalling nothing and moving no count. Interpret's
  redo never removes a label from `label_preimages`, so a row the undone block healed keeps its
  healed name, as a rebuild at that block spells it.
- A label first learned on another chain reaches the stored name at this chain's next block
  once the watermark below has caught up to that chain's finalized block (its safe block when
  finalized is unset). Until then each block reads about 1,000 of that chain's observations
  above the watermark, rounded up to whole blocks, so a label can wait about (the observations
  above the watermark / 1,000) blocks of this chain. A label only the rainbow-table import
  spells keeps its placeholder in the stored name until a chain observes its preimage: the
  stored spelling reads chain-observed preimages only, so deriving the row again or a rebuild
  does not spell it (TYR-339 moves it to the imported form). Served names heal at read time.
- Each chain keeps, per other chain, the highest block whose preimage observations its family step
  has read (`project_child_preimage_watermark`), journalled with its block. The watermark never
  passes the other chain's finalized block (its safe block when finalized is unset), so a reorg of
  that chain is read again. At that block, each step reads the whole unfinalized tail above it.
  After the other chain's finalized block moves, a step first catches up to it at about 1,000
  observations a step, so a label in a tail denser than that can wait those steps. The row keeps
  the other chain's Interpret revision it was read under, so an Interpret redo of that chain
  alone, such as a manifest-authority redo, sends the reading back to block 0. It catches up at
  about 1,000 observations per block of this chain, so a label only that redo revealed reaches
  this chain's stored names after about (the other chain's `PreimageObserved` rows / 1,000) blocks
  of this chain. For a large source chain this is thousands of blocks of this chain, hours rather
  than minutes, so treat a revision change as a maintenance window. Labels already stored keep
  their names, and served names heal at read meanwhile. The schema-migration creates the table
  empty. The redo's composition pass starts each watermark at the other chain's highest
  observation or its finalized block (safe when finalized is unset), whichever is lower, because
  the pass composes every row from the preimages already stored. A chain with neither block, or
  with its Interpret redo open, is not started and is read from block 0 at the first step.
- Apply it before starting the release. The family writer inserts into the new tables, so without
  them the first family block fails.
- A block that moves a parent's own facts (its migration state, its ENSv2 subregistry pointer,
  its surface, its spelling, or an address window of its subregistry) derives that parent's every
  row in one statement and journals every changed row. Above 100,000 rows the runner logs a
  `WARN` naming the chain, block, parent and row count, so a large undo journal can be traced to
  its block.
- The subnames page, the registry labels page and the child counts read the stored rows.
  Without the listing and count tables, as without their grant, the API still starts and only
  those routes fail (next item).
- The readers need `SELECT` on the listing and count tables. Before restarting an existing API
  role, apply the grant below on the primary and let it replay on any serving standby. Fresh role
  setup above already includes it. An API role without it still starts, and logs one `WARN` at
  startup naming the tables and the routes that read them: the subnames and registry labels
  pages, and `include=counts` on the name, registry and address-name routes. Until the grant is
  applied those requests answer `internal_error`, each with one `ERROR` line naming the tables,
  and every other route serves. Each such read checks the grant in its own snapshot, so applying
  it needs no restart.

  ```sql
  GRANT SELECT ON bigname_phase.project_child_listing, bigname_phase.project_child_listing_count
      TO bigname_api;
  ```
- Wire changes:
  - The `name` sort, and every tie, orders the stored name byte by byte (C collation), where
    the database collation ordered it before. Names whose byte order differs from that
    collation's, such as ones with hyphens or non-ASCII characters, can change places.
  - `order=desc` is the exact reverse of `order=asc`. Children with equal timestamps used to
    run by name ascending in a descending page, and children with equal names by child
    identity ascending. Both now run descending.
  - `q` matches the stored name. It differs from the served name for a label that the
    rainbow-table import alone spells, until a chain observes its preimage (TYR-339), and
    for one another chain observed while this chain's watermark for that chain lags behind
    its finalized block (its safe block when finalized is unset), for about (the observations
    above the watermark / 1,000) blocks of this chain. Such a child serves healed but sorts
    and matches by its placeholder.
  - A name longer than 2,000 bytes sorts by its first 500 characters, then child identity.
  - A cursor issued before the change is still accepted. It resumes at its last row's position
    in the new order, so rows the old order placed differently can be skipped or repeated, and
    one whose last row was such a long name or an import-healed name resumes from a different
    position. A client walking a list across the release restarts from the first page.
- The children relation moves from the reader sources to the composition sources, and the
  family step is in `crates/project/src`, so the build rotates the
  [projection content hash](glossary.md#projection-content-hash) for every chain. The
  [interpreter content hash](glossary.md#interpreter-content-hash) does not rotate. Every chain
  needs one full-range Project redo and no Interpret redo, at a planned
  [re-derivation boundary](glossary.md#re-derivation-boundary) under matching runner and API
  binaries. The change rides the next release that redoes Project and shares that release's
  Project redo.

The manifest-authority fingerprint and the compiled watch plan are unchanged, so stamp no
Interpret or Ingest redo.

## Stored event counts

The build that stores event counts adds the event count family, `project_event_count`
(see [event counts](projections.md#event-counts)). Project counts, per chain, anchor, namespace
and event kind, the events an emitter's or a resolver's event read counts, at every
publication, and journals the counts with the other families. The composition pass counts each
catalogue window.

- It needs `20261104130000_project_event_count.sql`. The schema-migration creates the empty
  table. It resets nothing and builds no index on a populated table. Apply it before starting
  the release: the family writer writes the table, so without it the first family block fails.
- A family step that touches more than 10,000 count keys logs a `WARN` naming the chain, block
  and key count.
- The readers serve the stored counts once the family marker is live under this build's hash.
  See [serving the stored event counts](#serving-the-stored-event-counts). Until then event
  `total_count` and the registry overview's `counts.events` count at read, exact up to 10,000
  and `null` above.
- The count statement and its shared predicate are in `crates/project/src` and in
  `crates/storage/src/history/count_contract.rs`, so the build rotates the
  [projection content hash](glossary.md#projection-content-hash) for every chain. The
  [interpreter content hash](glossary.md#interpreter-content-hash) does not rotate. Every chain
  needs one full-range Project redo and no Interpret redo, at a planned
  [re-derivation boundary](glossary.md#re-derivation-boundary) under matching runner and API
  binaries. The change rides the next release that redoes Project and shares that release's
  Project redo.
- A manifest file edited under the same version replaces that manifest's contract rows in
  place. Such an edit leaves the stored counts stale until a full-range Project redo (see
  [event counts](projections.md#event-counts)).

The manifest-authority fingerprint and the compiled watch plan are unchanged, so stamp no
Interpret or Ingest redo.

### Serving the stored event counts

The API build that reads the stored event counts serves them as `include=total_count` on
`/v1/events` reads that only an emitting contract anchors, and as the registry overview's
`counts.events` on the current position (see [event counts](projections.md#event-counts)).

- Clients see exact totals above 10,000 where they saw `null`. A read with `record_key`, a block
  or timestamp window, or a `resolver` and a different `contract_address`, and the registry
  overview at a historical `at`, still count rows: exact up to 10,000 and `null` above
  ([history collection filters](api-v1-routes.md#history-collection-filters)).
- The API role needs `SELECT` on `bigname_phase.project_event_count`. The provisioning grant
  above lists it. For an existing role, the schema owner applies it on the primary:

  ```sql
  GRANT SELECT ON TABLE bigname_phase.project_event_count TO bigname_api;
  ```

  The grant turns the stored counts on, and no restart is needed after it. Without it the API
  starts and serves as before: each read checks the privilege in its own transaction and counts
  rows instead, and startup logs one `WARN` naming the table. A missing grant never fails a
  request.
- Each read also checks, in its own transaction, that every chain's family marker is servable
  and stands at the block the read is bound to. During a Project redo, or after a publication
  between a page's capture and its count, the read counts rows. A servable marker of this
  build's projection content hash always stands over filled counts, so the reader needs no flag
  and no ordering beyond the redo that fills the table.
- The reader is in `crates/storage/src/history/` outside the hashed files and in `apps/api`, so
  neither the [interpreter content hash](glossary.md#interpreter-content-hash) nor the
  [projection content hash](glossary.md#projection-content-hash) rotates. It adds no
  schema-migration.

## The address listing family

The build that stores each address's listed names (TYR-127, part 1) adds the address listing
family, `project_address_listing` (see [owned key families](projections.md#owned-key-families)).
Project derives, at every publication, one row per (address, name) that
`GET /v1/addresses/{address}/names` lists for the token holder, effective controller or registry
role holder relation, or as a former owner, from the same composition and relation fold the route
composes with. Each row carries the relations as flags, the four sort keys, the filter columns and
the registration lead of its (address, resource) group, and is journalled with the other
families. The composition pass derives every row in the names stream.

- It needs `20261104140000_project_address_listing.sql`. The schema-migration creates the table
  and its indexes empty, after taking the family marker table in `EXCLUSIVE` mode. It resets
  nothing and builds no index on a populated table. Apply it before starting the release: the
  family writer writes the table, so without it the first family block fails.
- The API role needs `SELECT` on the new table, which the address-names readers read. An API
  on this build refuses to boot until its role has it: startup preflight
  (`crates/storage/src/api_preflight.rs`) lists the table.
- A block derives again the rows of every name its summary and lookup refreshes composed, the
  surface-less ENSv1 registry children the child listing's work list names, and the registry
  children of each parent that work list derives whole.
- The stored name is the chain-data spelling, healed as the child listing's is: a preimage
  observation derives again, by the `unhealed_labelhashes` GIN index, only the rows that still
  spell one of its labels as `[labelhash]`, from this chain or, through the same watermark
  (`project_child_preimage_watermark`), from another chain. An undo keeps a healed name, as a
  rebuild at the restored block spells it. A label only the rainbow-table import spells keeps
  its placeholder in the stored name until a chain observes its preimage, because the stored
  spelling reads chain-observed preimages only (TYR-339).
- The address-names route reads the stored listing for the ownership relations and
  `relation=former_owner`, and the address events read takes its current anchors from it. A page
  reads about as many names as it returns. The total counts stored rows, so a name a reorg has
  taken off readable lineage, or one Interpret has shadowed, leaves the page at once and stays
  counted until the next publication. Names with equal sort values list in name id order, and
  `order=desc` is exactly the reverse of `order=asc`, which changes the descending order inside
  tie groups. A descending cursor issued before this release is refused with 400. Restart the
  walk. The `q`, `match` and `parent` filters and `sort=name` use the spelling bigname had from
  chain data at the latest publication. A label or name the chain reveals later is shown at
  once, and is matched and ordered from the next publication. A label known only from an
  imported preimage is shown, and is not matched or ordered by. The reader files are outside
  every content hash root and add no rotation.
- The relation fold's storage files move from the reader sources to the composition sources, and
  the family step is in `crates/project/src`, so the build rotates the
  [projection content hash](glossary.md#projection-content-hash) for every chain. The
  [interpreter content hash](glossary.md#interpreter-content-hash) does not rotate. Every chain
  needs one full-range Project redo and no Interpret redo, at a planned
  [re-derivation boundary](glossary.md#re-derivation-boundary) under matching runner and API
  binaries. The change rides the next release that redoes Project and shares that release's
  Project redo.

The manifest-authority fingerprint and the compiled watch plan are unchanged, so stamp no
Interpret or Ingest redo.

## A hydrated name or text value with a NUL byte is a failed read

The build that treats a resolver's NUL-bearing answer as a failed read changes
`crates/lookup/src/reverse_names.rs` and `crates/lookup/src/text_records.rs`, the decoders of
Ethereum Mainnet's text and reverse-name [hydration](glossary.md#hydration) reads (see
[follow-only hydration](projections.md#follow-only-hydration)).

What changes for names and reverse records:

- A name owner can set a text record, and an address owner its reverse name, to a string
  containing a NUL byte
  (upstream: .refs/ens_v1/contracts/resolvers/profiles/TextResolver.sol:L15-L22 @ ens_v1@91c966f)
  (upstream: .refs/ens_v1/contracts/reverseRegistrar/ReverseRegistrar.sol:L105-L132 @ ens_v1@91c966f)
  (upstream: .refs/ens_v1/contracts/resolvers/profiles/NameResolver.sol:L13-L19 @ ens_v1@91c966f).
  PostgreSQL text and jsonb cannot store a NUL. Before, when the head
  block's hydration read returned such a value, the block's write was refused and that chain's
  Project stopped, once under the supervised runner and again after every restart.
- Now that read is a failed read, the same outcome as a malformed return. No value is written,
  the failure is counted in `hydration_failures` or `attempt_failures`, and the selector waits
  out the 7,200-block failed-read retry delay. The block publishes.
- The API serves the event-derived baseline for that record or reverse record, as for any
  failed read. A value without a NUL byte, an empty answer and a malformed return are read as
  before.
- Verified lookups do not change. Their record decoder is not one of these two.

Both files are inputs of the [projection content hash](glossary.md#projection-content-hash)
only, so the build rotates it for every chain. The
[interpreter content hash](glossary.md#interpreter-content-hash) does not rotate. An existing
deployment needs one full-range Project redo and no Interpret redo, at a planned
[re-derivation boundary](glossary.md#re-derivation-boundary) under matching runner and API
binaries. It finishes that Project redo before the matching API serves, as the
[handoff](#phase-runner-configuration) describes.

It adds no table, schema-migration, manifest or setting. The manifest-authority fingerprint and
the compiled watch plan are unchanged, so stamp no Interpret or Ingest redo.

## Names the ENSv2 Graveyard holds are released

The build that serves a name the admitted ENSv2 Graveyard holds as an ended registration
([Graveyard-held names](api-v1.md#graveyard-held-names)) changes the lifecycle composition
(`crates/storage/src/families/control/lifecycle/`). It rotates the
[projection content hash](glossary.md#projection-content-hash) for every chain. The
[interpreter content hash](glossary.md#interpreter-content-hash) does not rotate.

What changes for names:

- A `.eth` second-level name the Graveyard claimed, and a subname it cleared, serve `status`
  `released` with `expires_at: null` and `expires_at_reason: released`, no `grace_ends_at`, no
  `ens_v1.expires_at`, no `owner` and no `manager`. Before, such a name served `active` with no
  owner and no expiry, or `released` with its old lease expiry.
- Its `lapsed_registration` names its holder before the claim, released at the claim's block, so
  that holder lists it under `relation=former_owner`. Before, only a name with a retained
  release of its lease carried the block.
- It leaves the expiry listing of `GET /v1/names`. Its parent's subnames page left it out before
  and still does.
- A name on the `ens_v2` arm, including a label registered in ENSv2 after a claim, is unchanged.

These rows arrive through re-derivation. Every chain needs one full-range Project redo and no
Interpret redo, at a planned [re-derivation boundary](glossary.md#re-derivation-boundary)
under matching runner and API binaries. The change rides the next release that redoes
Project and shares that release's Project redo. Do not mark old rows ready under the new
hash.

The manifest-authority fingerprint and the compiled watch plan are unchanged, so stamp no
Interpret or Ingest redo. No schema-migration is included.

## The bound-name walk leaves the test build

The build that deletes the walk the bound-name listing replaced
(`crates/storage/src/families/name/bound_walk.rs`) changes no code that runs and no stored row.
The walk was compiled only for tests. Its module line is in
`crates/storage/src/families/name/mod.rs`, an input of the name summary composition. The build
also edits a comment in `crates/storage/src/families/topology/shims.rs`, an input of the child
listing composition.

- The [projection content hash](glossary.md#projection-content-hash) rotates for every chain,
  although no derived row changes. The
  [interpreter content hash](glossary.md#interpreter-content-hash) does not rotate. Every chain
  needs one full-range Project redo and no Interpret redo, at a planned
  [re-derivation boundary](glossary.md#re-derivation-boundary) under matching runner and API
  binaries. The change rides the next release that redoes Project and shares that release's
  Project redo.
- It adds no schema-migration, table or setting.

The manifest-authority fingerprint and the compiled watch plan are unchanged, so stamp no
Interpret or Ingest redo.

## Token lineage on a registered reservation

The build that carries the [token lineage](glossary.md#token-lineage) in an ENSv2 registration
that confirms an earlier reservation changes
`crates/adapters/src/schema_v2/protocol/v2_registry.rs` and
`crates/adapters/src/schema_v2/state_v2.rs`. It rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every chain, and the
projection content hash follows through it.

What changes:

- A `RegistrationGranted` from `LabelRegistered` for a label the registry had reserved carries
  the reservation's `token_lineage_id` in its `after_state`, beside the `upstream_resource` and
  `resource_id` it already carried.
- Interpret restores a token's lineage from that row. Before, the restore of such a row cleared
  the lineage the reservation row had restored. The next transfer or token regeneration for
  that token after a restore then named its resource with no lineage. The writer refused the
  row as a data-integrity error and Interpret stopped on that chain. A
  restore happens at every batch boundary under the
  [lookahead loader](glossary.md#lookahead-loader), at a process start and at a redo's first
  batch.
- A restore no longer clears a reservation's lineage when an older registration row names the
  same resource without the key, or with a null one. A row that names a different resource
  still attaches it with no lineage.
- A registry whose registration also emits `TokenResource`, as the deployed PermissionedRegistry
  does, was not affected
  (upstream: .refs/ens_v2/contracts/src/registry/PermissionedRegistry.sol:L466-L472 @ ens_v2@a971bd64).
- `/v1/diagnostics/events` shows the new key in those events' `after_state`. What the API serves
  for names and registrations is otherwise unchanged.

Rows written by an older build lack the key. They are rewritten by re-derivation, not in place.
An existing deployment finishes the full-range Interpret redo and then the stamped Project redo
it installs before the matching API serves, as the [handoff](#phase-runner-configuration)
describes, at a planned [re-derivation boundary](glossary.md#re-derivation-boundary) under
matching runner and API binaries. The change rides the next re-derivation release and shares
that release's one Interpret and Project redo pair with its other hash-rotating changes. Do not
mark old rows ready under the new hash.

The manifest-authority fingerprint and the compiled watch plan are unchanged, so stamp no Ingest
redo. It adds no schema-migration, table or setting.

## Names of more than 128 labels

The build that hashes a name and its parents in one pass, and observes no dot-separated name of
more than 128 labels ([architecture](architecture.md#normalization-and-preimage-observation),
[storage semantics](storage.md#interpret-process-memory)), changes `crates/adapters/src`. It
rotates the [interpreter content hash](glossary.md#interpreter-content-hash) for every chain.

What changes for names:

- A resolver `NameChanged`, a reverse registrar `NameForAddrChanged` or an ENSv2 resolver
  `NameUpdated` whose name has more than 128 dot-separated labels yields no preimage
  observation and no shadow name surface. Its `RecordChanged` row still carries the value.
- An ENSv2 resolver's DNS-encoded name of more than 128 labels is still observed. Lookahead
  dependency collection requests only that name's own node for it.
- A name of at most 128 labels, which every DNS-encodable name is, is interpreted exactly as
  before. So is every name a declared NameWrapper's `NameWrapped` carries.

An existing deployment finishes the full-range Interpret redo and then the stamped Project redo
it installs before the matching API serves, as the [handoff](#phase-runner-configuration)
describes, at a planned [re-derivation boundary](glossary.md#re-derivation-boundary) under
matching runner and API binaries. The change rides the next re-derivation release and shares
that release's one Interpret and Project redo pair with its other hash-rotating changes. Do not
mark old rows ready under the new hash.

The manifest-authority fingerprint and the compiled watch plan are unchanged, so stamp no Ingest
redo. It adds no schema-migration, table or setting.

## Token lineage on ENSv2 registry role changes

The build that carries the [token lineage](glossary.md#token-lineage) in ENSv2 registry role
changes changes `crates/adapters/src/schema_v2/protocol/v2_registry/transfer.rs`. It rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every chain.

What changes:

- A registry `PermissionChanged` from `EACRolesChanged` now carries its resource's
  `token_lineage_id` in its `after_state`. A `RootPermissionChanged` carries the key as null,
  since the root resource has no token lineage.
- Interpret learns which token lineages earlier batches wrote from that key when it restores its
  state. A restore happens at every batch boundary under the
  [lookahead loader](glossary.md#lookahead-loader), at a process start and at a redo's first
  batch. Before, a role change on a resource no token was linked to wrote the lineage, and the
  next role change or `TokenResource` for that resource after a restore wrote it again at a
  later block. The writer refused the second row as a data-integrity error and Interpret stopped
  on that chain.
- `/v1/diagnostics/events` shows the new key in those events' `after_state`. What the API
  serves for roles, names and registrations is otherwise unchanged.

Rows written by an older build lack the key. They are rewritten by re-derivation, not in place.
An existing deployment finishes the full-range Interpret redo, then the Project redo it installs,
before the matching API serves, at a planned
[re-derivation boundary](glossary.md#re-derivation-boundary) under matching runner and API
binaries. The change shares that release's one Interpret and Project redo pair with its other
hash-rotating changes.

The manifest-authority fingerprint and the compiled watch plan are unchanged, so stamp no Ingest
redo. It adds no schema-migration, table or setting.

## Resolver record keys longer than 2,400 bytes

The build that skips a resolver record log whose stored record key would be longer than 2,400
bytes ([architecture](architecture.md#record_inventory),
[known divergence](upstream.md#record-key-length-limit)) changes `crates/adapters/src`. It
rotates the [interpreter content hash](glossary.md#interpreter-content-hash) for every chain.
The [projection content hash](glossary.md#projection-content-hash) includes it, so that
rotates too.

What changes for names:

- A text, data or DNS record write whose stored key would be longer than 2,400 bytes yields no
  `RecordChanged`. That covers `TextChanged`, `DataChanged`, `DNSRecordChanged` and
  `DNSRecordDeleted` from an ENSv1 or Basenames resolver, `TextChanged` from a PublicResolverV2
  or any other ENSv2 resolver, and an ENSv2 record-ID resolver's `TextUpdated` and
  `DataUpdated`. Interpret logs one `WARN` naming the log, its emitter and the key's length, and
  the batch continues.
- Before this build, such a write with a key that does not compress stopped Project at its
  block.
- Every key of at most 2,400 bytes is interpreted exactly as before. The longest record key set
  on mainnet is about 2.1 KB.

An existing deployment finishes the full-range Interpret redo and then the stamped Project redo
it installs before the matching API serves, as the [handoff](#phase-runner-configuration)
describes, at a planned [re-derivation boundary](glossary.md#re-derivation-boundary) under
matching runner and API binaries. The change rides the next re-derivation release and shares
that release's one Interpret and Project redo pair with its other hash-rotating changes. Do not
mark old rows ready under the new hash.

The manifest-authority fingerprint and the compiled watch plan are unchanged, so stamp no Ingest
redo. It adds no schema-migration, table or setting.

## Token resource kept when a label follows its link

The build that keeps an ENSv2 token's resource when its label is registered after
`TokenResource` changes `crates/adapters/src/schema_v2/state_v2.rs` and
`crates/adapters/src/schema_v2/protocol/v2_registry.rs`. It rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every chain, and the
projection content hash follows through it.

What changes:

- A registry with its own bytecode can link a token to its resource with `TokenResource` before
  it registers the token's label. The registration now keeps that resource and its
  [token lineage](glossary.md#token-lineage), as a restore of the same rows already did. Before,
  a transfer in the same batch named no resource, while the same transfer after a restore named
  it. A token registered under a label other than the one it holds still drops the resource.
- The token's registration state is now the `RegistrationGranted` row the label event stored,
  which a restore installs. A `TokenResource` in a later batch therefore emits the same linked
  `RegistrationGranted` whether or not a restore came between.
- On a registration over a live reservation, the linked RegistrationGranted after_state now
  carries resource_id, matching what a restore installs.
- The deployed PermissionedRegistry emits `TokenResource` after `LabelRegistered`, in the same
  call, so a registration with no reservation emits the same rows as before
  (upstream: .refs/ens_v2/contracts/src/registry/PermissionedRegistry.sol:L464-L479 @ ens_v2@a971bd64).
- `/v1/diagnostics/events` shows the changed `after_state`. What the API serves for names and
  registrations is otherwise unchanged.

Rows written by an older build keep their old shape. They are rewritten by re-derivation, not in
place, under the same Interpret and Project redo pair as the section above, at a planned
[re-derivation boundary](glossary.md#re-derivation-boundary) under matching runner and API
binaries. Do not mark old rows ready under the new hash.

The manifest-authority fingerprint and the compiled watch plan are unchanged, so stamp no Ingest
redo. It adds no schema-migration, table or setting.

## A repeated TokenResource for a bound name

The build that stops an ENSv2 registry's repeated `TokenResource` from binding a name again
changes `crates/adapters/src/schema_v2/protocol/v2_registry/transfer.rs`. It rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every chain, and the
projection content hash follows through it.

What changes:

- A registry with its own bytecode on a named path can emit `TokenResource` for a token, and the
  resource the token is already linked to, a second time. The adapter emitted the name's surface
  binding again with the later block's start. The writer refused it as a binding with different
  identity data, and Interpret stopped on that chain, in one batch or across batches.
- A repeat now emits `TokenResourceLinked`, the resource and the name as before, but no surface
  binding, no `SurfaceBound` and no linked `RegistrationGranted`, `AuthorityTransferred` or
  `ExpiryChanged`. The name keeps the binding the first link opened.
- The token's registration state is now the linked `RegistrationGranted` row a link emits, which a
  restore installs. That row's `resource_pending: false` is what marks a later link as a repeat.
- The first link after a registration binds as before, also when the registration kept a
  reservation's resource or the token was linked before its label.
- The deployed PermissionedRegistry emits `TokenResource` once per token, in `register`, so it
  emits the same rows as before
  (upstream: .refs/ens_v2/contracts/src/registry/PermissionedRegistry.sol:L464-L472 @ ens_v2@a971bd64).
- A registry that releases a token and registers the same token id again still stops Interpret.
  That order is not changed here.

Rows written by an older build are rewritten by re-derivation, not in place, under the same
Interpret and Project redo pair as the sections above, at a planned
[re-derivation boundary](glossary.md#re-derivation-boundary) under matching runner and API
binaries. Do not mark old rows ready under the new hash.

The manifest-authority fingerprint and the compiled watch plan are unchanged, so stamp no Ingest
redo. It adds no schema-migration, table or setting.

## The API refuses to start without the indexes drop.sql drops

The build that has the API check the `normalized_events` indexes
[`ops/walk-index-set/drop.sql`](../ops/walk-index-set/README.md) drops at startup (TYR-457,
see [walk index set](storage.md#walk-index-set)) changes the API only.

- Before, an API started while one of those indexes was missing or invalid served without
  it. On a large database a read that needs it could exceed
  `BIGNAME_API_DB_STATEMENT_TIMEOUT_MS`, and nothing at startup said why.
- Now, after its schema check, the API reads the catalog of the database it connects to. When
  every index on the list is a valid, ready index on `normalized_events` it logs
  `every normalized_events index the walk index set scripts drop is in place` and starts.
  Otherwise it logs `API walk index set check refused to start` at ERROR and exits non-zero.
  The error names each index with `missing`, `not valid and ready`, or the relation that
  holds its name.
- It reads `pg_class` and `pg_index` only, so the API's login needs no grant beyond the
  schema `USAGE` in [Surviving services](#surviving-services). On a physical standby it
  checks the primary's catalog as replayed there. A build still running on the primary shows
  as `not valid and ready` until the build finishes there.
- A valid index whose definition differs from `install.sql`'s counts as in place. The API logs
  a warning with both definitions, as the phase runner does.
- Without the phase schema there is nothing to check, and the API starts as before.
- The gauge `walk_index_set_unusable` on the API's metrics listener is the number of indexes
  the check found not in place, and the `API booted` line carries `walk_index_set_check` and
  `walk_index_set_unusable`.
- Neither content hash rotates: no hashed file changes. It adds no schema-migration, no
  manifest change and no redo. It ships as an image swap.

`BIGNAME_API_WALK_INDEX_SET_CHECK` is `refuse` by default. Set to `warn`, the API starts
without the missing indexes and logs
`the API serves without normalized_events indexes the walk index set scripts drop (BIGNAME_API_WALK_INDEX_SET_CHECK=warn)`
at WARN, with the list in `unusable`, and the gauge reads their number. Reads that need them
may then exceed the statement timeout. With every index in place, `warn` still logs a warning
that it is set. Any other value refuses to parse.

The check runs only at startup, so an API already serving keeps serving when an index is
dropped. While the indexes are dropped for a from-zero walk or a full-history Interpret redo,
or while the phase runner rebuilds them, an API that starts refuses. That includes a restart
under the container's restart policy, which then shows as a restart loop with the same error.
To start one in that window on purpose, set `BIGNAME_API_WALK_INDEX_SET_CHECK=warn` for that
start and unset it once the runner logs that every index is in place.

A swap onto a database without one of them leaves no API serving: the old container has
stopped and the new one refuses. Before the swap, confirm on the database the API reads that
every index is in place. The phase runner logs
`every normalized_events index the walk index set scripts drop is in place` after a build,
and `install.sql` builds only what is missing and fails unless every index is valid, ready
and of the reviewed definition. When one is missing, let the phase runner build it or run
`install.sql` first.

## A parent key index for the names listing

The build that adds `name_surfaces_project_parent_key_idx` changes how `GET /v1/names` with
`parent` selects the names one label below the parent
([table ownership](storage.md#table-ownership)).

- Before, the statement in `crates/storage/src/families/name/list/expiring.rs` tested every
  name of the expiry window against the parent's text with `LIKE`. A parent with few names
  below it read the whole window before it could answer, and a wide window ran into the API's
  statement timeout.
- The statement now matches the parent by labelhash path, and the new index keys each surface
  by its parent's path. A parent with few names below it is read from the index. A parent
  above most names, such as `eth`, is still read in expiry order. A selection with a parent
  is planned for its own values, so the planner chooses by the parent's statistics.
- A name is now listed by its place in the tree, not by the text it is served under. A parent
  label spelled as its labelhash lists the names below that node, and a name whose middle
  label has no known text is listed under the parent spelled in text.
- Neither content hash rotates. The baseline and the schema-migration are inputs of neither,
  and the changed statements are in serving readers, not hashed files. No redo is needed. The
  change ships as an image swap plus the schema-migration.
- It adds no table, manifest or setting. The manifest-authority fingerprint and the compiled
  watch plan are unchanged, so stamp no Ingest redo.

Roll it out in this order:

1. Prebuild the index with the statements below.
2. Apply schema-migration `20261104120000_name_surfaces_project_parent_key_index.sql`.
3. Swap the image.

The schema-migration installs the index. Where an index of that name already exists, valid and
ready, with the reviewed definition, it adopts it without a build and without a lock, so it is
a no-op on a database where the index was already built by hand with the statement below. An
empty `name_surfaces` builds it directly. A populated table without it is refused, so on an
initialized database prebuild it concurrently first, outside a transaction. The phase runner
and API can keep running while it builds. The previous image does not read the index, and
Interpret keeps it current like the table's other indexes. It holds one hash and the namespace
for each surface, about the size of `name_surfaces_project_path_hash_idx`. It is not partial:
PostgreSQL estimates an expression from an index's statistics only when the index has no
predicate, and the planner needs those statistics to tell a parent with few names below it
from `eth`. The statement keeps its visibility and root-name terms as filters.

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS name_surfaces_project_parent_key_idx
    ON bigname_phase.name_surfaces
        (namespace, hash_array_extended(bigname_phase.entry_key_hashes(labelhashes[2:]), 0));
ANALYZE bigname_phase.name_surfaces;
```

The `ANALYZE` is part of the step. Until it runs, the planner has no statistics for the indexed
expression and cannot tell a parent with few names below it from `eth`.

`IF NOT EXISTS` matches the index name only, and an interrupted concurrent build leaves an
invalid index. Check the index after the build:

```sql
SET search_path = pg_catalog;
SELECT c.relkind, i.indrelid::regclass, i.indisvalid, i.indisready,
       pg_get_indexdef(i.indexrelid)
FROM pg_class AS c
LEFT JOIN pg_index AS i ON i.indexrelid = c.oid
WHERE c.relnamespace = 'bigname_phase'::regnamespace
  AND c.relname = 'name_surfaces_project_parent_key_idx';
RESET search_path;
```

It must return one row with `relkind` `i`, `indrelid` `bigname_phase.name_surfaces`, and
`indisvalid` and `indisready` true. The definition must be exactly this line, which is the text
the schema-migration compares:

```text
CREATE INDEX name_surfaces_project_parent_key_idx ON bigname_phase.name_surfaces USING btree (namespace, hash_array_extended(bigname_phase.entry_key_hashes(labelhashes[2:]), (0)::bigint))
```

The schema-migration refuses a name that is not an index, an index on another table or one
that is not valid and ready, and another definition. Its error names the index and, for
another definition, prints the definition it found and the one it expects. The recovery
steps:

- A name that is not an index: remove or rename that relation, then build the index with the
  statements above.
- Any other refusal: confirm in `pg_stat_progress_create_index` that no build of the index is
  still running, drop it with
  `DROP INDEX CONCURRENTLY bigname_phase.name_surfaces_project_parent_key_idx`, then build it
  again with the statements above.

Then run the schema-migrations again. The new image without the index gives the same
answers, but a `parent` request reads every name of its expiry window.

The index reads `bigname_phase.entry_key_hashes`, so that function can no longer be dropped
while the index exists. Where the recovery of
`20261012120000_name_surfaces_project_path_indexes.sql` drops the function, drop this index
first and build it again afterwards with the statements above.

## The narrowed children read looks each child's surface up by its id

The statement Project's family step runs for a block's touched children now reads each wanted
child's surface by its id (`name_surfaces_pkey`) instead of by namespace and node. A surface's id
is its namespace and its lowercase namehash, so the rows are the same. The lookup no longer
depends on planner statistics, which a redo's freshly rebuilt tables may not have yet.

- It rotates the projection content hash, because the statement is in a hashed composition file
  (`crates/storage/src/families/topology/children/wanted.rs`). The interpreter content hash does
  not move.
- It needs no schema-migration and no new index. `name_surfaces_project_parent_key_idx` stays as
  it is.
- The release that carries it redoes Project anyway, so it adds no redo of its own.

## Partial indexes for history pages filtered by a record key

The build that adds `normalized_events_record_key_history_idx` and
`normalized_events_record_emitter_key_history_idx` changes how `/v1/events`, name history and
address history read a page with `record_key`
([table ownership](storage.md#table-ownership)).

- Before, a page with `record_key` that no name, registration or address anchored walked the
  chain's events in page order and tested the key on every row. A rare key, an unknown key, or
  a text key sent without its `text:` prefix read the chain's whole history, and the request
  could answer `500` at the API's statement timeout.
- Such a page now reads one arm for the key's writes and one for the record-version resets per
  chain. The write arm reads one of the new partial indexes and stops after one page. The
  reset arm reads at most the chain's resets. A `resolver` or `contract_address` scope is the
  emitter equality inside both arms. The rows, their order and the cursors do not change for a
  key sent as stored.
- `include=total_count` on such a read scoped by an emitter counts through the same arms. Each
  arm returns at most the count's cap plus one row. Its scan also reads the rows the arm's own
  namespace, lineage and duplicate conditions drop, so rows read per arm are bounded by the cap
  plus one plus those, for any key. The count does not change.
- A `record_key` with no colon is now read as the text record `text:<key>`, so
  `record_key=avatar` returns the `text:avatar` writes. The keys producers store without a
  prefix, `content`, `contenthash` and `name`, stay exact. A history cursor issued before this
  release under a bare text key is refused with 400. Restart the walk.
- Neither content hash rotates. The baseline and the schema-migration are inputs of neither,
  and the changed statements are in serving readers, not hashed files. No redo is needed. The
  change ships as an image swap plus the schema-migration.
- It adds no table, manifest or setting. The manifest-authority fingerprint and the compiled
  watch plan are unchanged, so stamp no Ingest redo.

Roll it out in this order on every database the build is deployed to:

1. Build the two indexes with
   [`ops/record-history-indexes/install.sql`](../ops/record-history-indexes/README.md),
   concurrently and outside a transaction.
2. Check them with the query in that README: two valid and ready indexes with the reviewed
   definitions.
3. List the stored record keys without a colon with the query in that README. It must return
   only `content`, `contenthash` and `name`.
4. Apply schema-migration `20261111120000_normalized_events_record_history_indexes.sql`.
5. Swap the image.

The schema-migration adopts an index of the reviewed name that is valid and ready with the
reviewed definition, without a build and without a lock, so it is a no-op on a database where
the script already built both. An empty `normalized_events` builds them directly. A populated
table without either one is refused, because an ordinary build would block writes to
`normalized_events` for the whole build. The schema-migration refuses a name that is not an
index, an index on another table or one that is not valid and ready, and another definition.
Its error names the index and, for another definition, prints the definition it found and the
one it expects. The README gives the recovery steps. Then run the schema-migrations again.

The two indexes are advisory ([walk index set](storage.md#walk-index-set)). The phase runner
never builds them, and `ops/walk-index-set/drop.sql` leaves them in place. The API starts and
serves without them, with a WARN at startup naming each one that is not in place, and a page
with `record_key` then walks the chain's events as before.

## Address membership probes keyed inside a planning fence

`GET /v1/events?address=…`, `GET /v1/diagnostics/events?address=…` and the address history walker
first list the names and resources an address held in the past
([table ownership](storage.md#table-ownership)). Before this build that statement estimated every
address at PostgreSQL's default selectivity, because the planner keeps no statistics on a partial
index's expression. Against that estimate it combined the address probes with
`normalized_events_projection_idx` over every grant and transfer of the chain on each call. The
statement now reads each address key, `registrant`, `to` and `owner`, through its own subquery that
holds only the key's match and the address length of its value, and applies every other filter
afterwards. Three new
partial indexes, one per key, serve those subqueries.

- The rows are the same for every route and flag combination. No response changes.
- It rotates the [projection content hash](glossary.md#projection-content-hash), because the
  statement is built in a hashed composition file
  (`crates/storage/src/history/address_evidence.rs`). The
  [interpreter content hash](glossary.md#interpreter-content-hash) does not move.
- The rotation is formal. Project's publication statement in the same file is unchanged, so the
  full-range Project redo rewrites `project_address_history_anchor` and every other projected row
  to the same values. The release that carries the change redoes Project anyway, so it adds no
  redo of its own.
- It adds schema-migration `20261112150000_normalized_events_address_key_indexes.sql` and no
  table, manifest or setting. The manifest-authority fingerprint and the compiled watch plan are
  unchanged, so stamp no Ingest redo.

The indexes join the drop list of the [walk index set](storage.md#walk-index-set), so a redo
that drops the set builds them in its finish step, three more builds than before, and a database
promoted from that redo's seed needs no hand build. The API refuses to start without them unless
`BIGNAME_API_WALK_INDEX_SET_CHECK=warn`, because without them each probe reads
`normalized_events` sequentially, so all three must be valid on every database an API reads
before that API takes the build.

On a database that takes the build without such a redo:

1. Build the three indexes with `ops/address-key-indexes/install.sql`, as its
   [README](../ops/address-key-indexes/README.md) describes. The runner and the API keep running
   while it builds, and the previous image does not read them.
2. Apply the schema-migrations. The schema-migration adopts the prebuilt indexes by name and
   reviewed definition, and refuses a populated table without them.
3. Swap the image under the release's re-derivation boundary.

The earlier kind-partial `normalized_events_address_*_match_idx` indexes stay installed until a
later build drops them.

## Partial index for the resolvers of a role holder

The build that adds `project_grant_resolver_role_holder_idx` serves
`GET /v1/resolvers?role_holder=` ([table ownership](storage.md#table-ownership)).

- The page reads the holder's live ENSv2 EAC resolver grants through the new partial index, in
  resolver order from the cursor. It reads no derived ENSv1 or Basenames resolver authority row.
- Neither content hash rotates. The baseline and the schema-migration are inputs of neither,
  and the reader is a serving file, not a hashed one. No redo is needed. The change ships as an
  image swap plus the schema-migration.
- It adds no table, manifest or setting. The manifest-authority fingerprint and the compiled
  watch plan are unchanged, so stamp no Ingest redo.

Roll it out in this order on every database the build is deployed to:

1. Build the index with
   [`ops/resolver-role-holder-index/install.sql`](../ops/resolver-role-holder-index/README.md),
   concurrently and outside a transaction.
2. Check it with the query in that README: one valid and ready index with the reviewed
   definition.
3. Apply schema-migration `20261112140000_project_grant_resolver_role_holder_index.sql`.
4. Swap the image.

The schema-migration adopts an index of the reviewed name that is valid and ready with the
reviewed definition, without a build and without a lock, so it is a no-op on a database where
the script already built it. An empty `project_grant` builds it directly. A populated table
without it is refused, because an ordinary build would block writes to `project_grant` for the
whole build. The schema-migration refuses a name that is not an index, an index on another
table or one that is not valid and ready, and another definition. Its error names the index
and, for another definition, prints the definition it found and the one it expects. The README
gives the recovery steps. Then run the schema-migrations again.

The index is advisory. The phase runner never builds it, and no walk drops it. The API starts
and serves without it, with a WARN at startup when it is not in place, and the page then reads
every grant of the holder.

## The raw-name prefix index is dropped

`name_surfaces_name_prefix_idx` is a `text_pattern_ops` index on `name_surfaces` that an
operator may have built by hand to give a raw-name `LIKE` prefix a range. A prefix search now
reads search documents, through the [prefix bucket indexes](#prefix-bucket-indexes-for-search)
for a dense class and by id for any other. No statement reads this index, and every write to
`name_surfaces` still maintains it.

- Responses, their order and their cursors do not change.
- Neither content hash rotates. The baselines and schema-migrations are inputs of neither. No
  redo is needed.
- It adds no table, manifest or setting. The manifest-authority fingerprint and the compiled
  watch plan are unchanged, so stamp no Ingest redo.

Schema-migration `20261112160000_name_surfaces_drop_raw_prefix_index.sql` drops the index
when it has the definition below, valid or not. A database without the name passes unchanged.
The baseline does not define the index, and `20261028120000_serving_read_indexes.sql` no
longer builds it.

`DROP INDEX` takes an ACCESS EXCLUSIVE lock on `name_surfaces`. The drop only removes the
index's catalog entry and its file, so the index's size does not matter, and the lock is held
only until the schema-migration commits a moment later. To get the lock it first waits for
every transaction that holds the table, and statements on the table queue behind it while it
waits. Its own five-second `lock_timeout` bounds that wait. On a timeout it fails unrecorded,
and a rerun is safe.

Apply it with the release's other schema-migrations. With the phase runner, redo processes and
API stopped, nothing holds the table and the drop does not wait. A database promoted from a
redo's seed that already ran the schema-migration has no index left to drop. On a database that
keeps serving while the schema-migrations run, drop the index concurrently first, as below.

To drop it without that lock, read the index first, outside a transaction:

```sql
SET search_path = pg_catalog;
SELECT c.relkind, i.indrelid::regclass, pg_get_indexdef(i.indexrelid)
FROM pg_class AS c
LEFT JOIN pg_index AS i ON i.indexrelid = c.oid
WHERE c.relnamespace = 'bigname_phase'::regnamespace
  AND c.relname = 'name_surfaces_name_prefix_idx';
RESET search_path;
```

No row means there is nothing to drop. Otherwise the definition must be exactly this line, which
is the text the schema-migration compares:

```text
CREATE INDEX name_surfaces_name_prefix_idx ON bigname_phase.name_surfaces USING btree (raw_name text_pattern_ops, namespace, namehash, logical_name_id) WHERE ((visibility_state = 'active'::text) AND (canonicality_state = ANY (ARRAY['canonical'::bigname_phase.canonicality_state, 'safe'::bigname_phase.canonicality_state, 'finalized'::bigname_phase.canonicality_state])) AND (octet_length(raw_name) <= 2000))
```

Then confirm the three prefix bucket indexes are valid, and drop it. The schema-migration then
finds no name and passes:

```sql
DROP INDEX CONCURRENTLY bigname_phase.name_surfaces_name_prefix_idx;
```

The schema-migration refuses anything else under the name, and drops nothing:

- A relation that is not an index: find out what it is for, then remove or rename it.
- An index with another definition: the error prints the definition it found and the one it
  expects. Find out what the index serves, then rename it or drop it with
  `DROP INDEX CONCURRENTLY`.

Then run the schema-migrations again.

## Resolver boundary walks in the rebuild work list

The build that walks the resolver boundaries of a rebuild work list block by block changes one
Project statement, `project:families.input.work_blocks`
([table ownership](storage.md#table-ownership)).

- Before, the two sources of contract addresses that start or stop in the requested range
  asked, address by address, whether any
  [resolver edge](glossary.md#discovery-graph--discovery-edge) pointed at the address. When a
  few resolver contracts hold most resolver edges, as on mainnet, PostgreSQL could answer each
  question with a sequential scan of every resolver edge of the chain. Each address now asks
  for the lowest resolver edge destination at or above its own contract, one step of
  `project_families_discovery_edges_resolver_destination_idx`, and is kept when that is its own
  contract.
- Before, each of the four resolver boundary sources listed the distinct boundaries of the
  whole requested range and then took the lowest. PostgreSQL could read and sort every boundary
  in the range before the limit. Each source now walks its boundary index upward one block at a
  time and stops once it holds as many blocks as the limit asks for. The blocks it returns are
  the same.
- Stored rows do not change. API responses do not change.
- The statement is in `crates/project/src`, an input of the
  [projection content hash](glossary.md#projection-content-hash) only. That hash rotates for
  every chain. The [interpreter content hash](glossary.md#interpreter-content-hash) does not.
  Every chain needs one full-range Project redo and no Interpret redo, at a planned
  [re-derivation boundary](glossary.md#re-derivation-boundary) under matching runner and API
  binaries. The change rides the next re-derivation release and shares that release's Project
  redo.
- It adds no schema-migration, table, index, manifest or setting. The manifest-authority
  fingerprint and the compiled watch plan are unchanged, so stamp no Ingest redo.

## The composition pass builds the history catalogue once

The build whose [composition pass](glossary.md#composition-pass) builds the address history
catalogue once at its block, from set-based statements in partitions, and whose names stream no
longer refreshes the catalogue per chunk, changes `crates/project/src` and adds a
schema-migration. It is an input of the
[projection content hash](glossary.md#projection-content-hash) only. The served catalogue rows
are the same, row for row.

- The projection content hash rotates for every chain. The
  [interpreter content hash](glossary.md#interpreter-content-hash) does not. Every chain needs
  one full-range Project redo and no Interpret redo, under matching runner and API binaries.
  The change rides the next re-derivation release and shares that release's Project redo. A
  pass in flight under the previous binary does not resume: the rebuild starts again.
- The schema-migration `20261027120000_project_compose_history_builder.sql` adds the work
  list's `composed` and `relations` columns with the partial index over the names still to
  compose, and the build's work table `project_compose_history_work`. It must run before the
  new runner binary. Without it every family reset and every pass of the new binary fails.
- Two runner settings split the build and a third sets its memory.
  `--project-families-compose-block-spans`
  (`BIGNAME_PHASE_RUNNER_PROJECT_FAMILIES_COMPOSE_BLOCK_SPANS`, default 64, from 1 to 16384) is
  the number of block spans the event scan runs in. `--project-families-compose-key-partitions`
  (`BIGNAME_PHASE_RUNNER_PROJECT_FAMILIES_COMPOSE_KEY_PARTITIONS`, default 16, a power of two)
  is the number of key partitions of every other step. `--project-families-compose-work-mem`
  (`BIGNAME_PHASE_RUNNER_PROJECT_FAMILIES_COMPOSE_WORK_MEM`, unset by default) sets `work_mem`
  inside each build transaction only. None of them changes a served row. Changing the spans or
  partitions while a build is under way stops the run with an error naming both splits, so
  change them only between passes or put the old values back. A build continued on another
  Postgres server version is refused the same way, since key partitions hash by `hashtext`.
- Each build partition is one transaction and logs "committed a partition of the catalogue
  build" with its step, partition, rows and time. A partition that runs past the heartbeat
  threshold fires `BignamePhaseRunnerHeartbeatStale`. Raise the spans or the partitions for
  the next pass if the log shows long partitions.
- During the build the [family marker](glossary.md#family-marker) stays on one block while
  the [repair record](glossary.md#repair-record)'s `compose_stream` is 3 and its
  `compose_cursor` names the last partition committed
  ([pipeline monitoring](runbooks/pipeline-monitoring.md)).
- Rolling the runner back mid-pass is safe. The previous binary resets the chain under its
  own projection content hash. Its reset leaves the build's work table, which it never reads,
  and the new binary clears it at its next reset or pass end. The manifest-authority
  fingerprint and the compiled watch plan are unchanged, so stamp no Ingest redo.

## The composition pass composes its names stream on parallel workers

The build whose [composition pass](glossary.md#composition-pass) can compose its names stream
on several workers, and composes the lookup inventories in a stream of their own after the
record id stream, changes `crates/project/src` and adds a comment-only schema-migration. It is
an input of the [projection content hash](glossary.md#projection-content-hash) only. The served
rows are the same, row for row, whatever the worker count.

- The projection content hash rotates for every chain. The
  [interpreter content hash](glossary.md#interpreter-content-hash) does not. Every chain needs
  one full-range Project redo and no Interpret redo, under matching runner and API binaries.
  The change rides the next re-derivation release and shares that release's Project redo.
- `--project-families-compose-workers`
  (`BIGNAME_PHASE_RUNNER_PROJECT_FAMILIES_COMPOSE_WORKERS`, default 1, at least 1) is the
  number of workers composing the names stream side by side. One is the serial pass. Each
  worker holds a database connection for its chunk. `run` runs every chain at once, and
  their rebuilds may compose at the same time, so its pool is two connections a chain and at
  least four, plus one connection per worker per chain. `redo` takes its chains one after
  another, so its pool is four connections plus one per worker. A pass with more workers
  than its pool can serve beside its coordinator is refused at its start, naming both
  numbers. The workers multiply the names stream's database load: each runs the same
  statements under the server's `work_mem`, so size the count to the database's CPU and
  memory, not the runner's.
- The schema-migration `20261027130000_project_compose_stream_comments.sql` changes three
  column comments only: the repair record's `compose_stream` and `compose_cursor`, and the
  lookup name's `record_serving_resource_id`. It changes no column, index or row, and the
  runner works without it.
- During the names stream the [repair record](glossary.md#repair-record)'s `compose_cursor`
  stays empty while `compose_chunks` and the work list's `composed` rows move. The lookup
  inventories stream is `compose_stream` 4, and its cursor names the last lookup name it
  committed ([pipeline monitoring](runbooks/pipeline-monitoring.md)).
- Rolling the runner back mid-pass is safe. The previous binary resets the chain under its
  own projection content hash. The manifest-authority fingerprint and the compiled watch plan
  are unchanged, so stamp no Ingest redo.

## Redo finds lost preimage witnesses without reading every surface

An Interpret redo finds the surfaces whose raw labels lost their
[preimage witness](glossary.md#preimage-witness) twice: once to refresh their search
documents (`interpret:identity_search.redo_names`) and once to repair the witness
(`interpret:reanchor.repair_preimage_witnesses`). Both statements read every surface of the
chain, so a one-block redo after a reorg at the head cost as much as a full scan of
`name_surfaces`. They now read three small sets: surfaces without a witness, surfaces whose
witness sits on an orphaned block, and byte-oriented shadows whose witness names no readable
event ([storage](storage.md#table-ownership)). The repair also looks up each target's earlier
observations and updates the targets by name, so no plan of it joins every surface.

- No stored row changes. The statements select the same surfaces and write the same rows.
- It changes `crates/interpret/src/write/search.rs`, `reanchor.rs` and the new `witness.rs`,
  so it rotates the [interpreter content hash](glossary.md#interpreter-content-hash) for every
  chain although no stored row changes. The
  [projection content hash](glossary.md#projection-content-hash) covers the interpreter hash,
  so it rotates too. An existing deployment finishes the full-range Interpret redo and then
  the stamped Project redo it installs before the matching API serves, as the
  [handoff](#phase-runner-configuration) describes. The change rides the next release that
  redoes Interpret and shares that release's redo pair.
- `20261027140000_name_surfaces_lost_witness_indexes.sql` adds
  `name_surfaces_released_witness_idx` and `name_surfaces_byte_shadow_idx`, both on
  `name_surfaces (chain_id, logical_name_id)`. Each is a plain `CREATE INDEX` with a SHARE
  lock on `name_surfaces` until the schema-migration commits, which blocks Interpret's writes
  to it. Apply it with the phase runner, redo processes and API stopped, with the
  `lock_timeout`, `statement_timeout` and retry procedure of [Server Compose](#server-compose).
  On a database whose newest applied version is below `20261027140000`, pass
  `--target-version 20261027140000`. On a database that already has a later version applied,
  pass no `--target-version`. `sqlx migrate run` applies every pending version in ascending
  order, including versions below the newest applied one, and refuses a `--target-version`
  below the newest applied version without applying anything. On a large initialized
  database, prebuild both concurrently first, outside a transaction, so the schema-migration
  finds them and skips the builds:

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS name_surfaces_released_witness_idx
    ON bigname_phase.name_surfaces (chain_id, logical_name_id)
    WHERE raw_name IS NOT NULL AND preimage_event_identity IS NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS name_surfaces_byte_shadow_idx
    ON bigname_phase.name_surfaces (chain_id, logical_name_id)
    WHERE raw_name = '' AND visibility_state = 'shadow';
```

  Either way, confirm both indexes are `indisvalid` and `indisready` in `pg_index` and that
  `pg_get_indexdef` shows those columns and predicates. `IF NOT EXISTS` matches the name only.
  An interrupted concurrent build leaves an invalid index that must be dropped with
  `DROP INDEX CONCURRENTLY` before the build is run again.
- The three sets equal the old scan only while two counts stay zero, which the e2e reorg
  scenario asserts. On an existing database, both queries below must return 0 before the
  release redo. They read every surface and every event of the chain, so run them away from
  the serving path:

```sql
SELECT count(*) FROM bigname_phase.name_surfaces surface
WHERE surface.preimage_event_identity IS NOT NULL
  AND NOT (surface.raw_name = '' AND surface.visibility_state = 'shadow')
  AND NOT EXISTS (
      SELECT 1 FROM bigname_phase.normalized_events event
      WHERE event.event_identity = surface.preimage_event_identity);
SELECT count(*) FROM bigname_phase.normalized_events
WHERE canonicality_state NOT IN ('canonical', 'safe', 'finalized');
```

  If either count is not 0, stop and do not start the redo. The three sets would miss those
  surfaces, so their raw labels would keep a witness that names no readable event. Such a
  database needs the statements bounded by an anti-join on `preimage_event_identity` instead,
  which this release does not ship.
- It adds no table, manifest or setting. The manifest-authority fingerprint and the compiled
  watch plan are unchanged, so stamp no Ingest redo.

## Main merged into the integration branch: event counts and registration leads in their own pass streams

The build that merges main into the integration branch brings main's composition pass (the
catalogue built once at the pass block, the names stream on parallel workers and the lookup
inventories stream) together with this branch's child listing, stored event counts and
address listing. Two of this branch's families wrote inside a loop main removed, so each now
has a [composition pass](glossary.md#composition-pass) stream of its own, and the pass runs
eight streams. The change adds two schema-migrations. The served rows are the same, row for
row, as block-by-block publication gives them.

- Both content hashes rotate for every chain: the
  [interpreter content hash](glossary.md#interpreter-content-hash) through main's lost-witness
  change and the [projection content hash](glossary.md#projection-content-hash) through the
  pass. Every chain needs one full re-derivation, an Interpret redo and then a full-range
  Project redo, under matching runner and API binaries.
- The event count stream (`compose_stream` 6) builds `project_event_count` once at the pass
  block. It reads the events once, one block span a transaction, into the work table
  `project_compose_event_count_work`, then sums them per key partition. It splits as the
  catalogue build does (`BIGNAME_PHASE_RUNNER_PROJECT_FAMILIES_COMPOSE_BLOCK_SPANS` and
  `BIGNAME_PHASE_RUNNER_PROJECT_FAMILIES_COMPOSE_KEY_PARTITIONS`) and runs under its `work_mem`
  (`BIGNAME_PHASE_RUNNER_PROJECT_FAMILIES_COMPOSE_WORK_MEM`). Its span statement sorts each
  span's keys, so on a dense chain set the `work_mem` option as for the catalogue build. The
  runner logs each partition with its rows and time.
- The leads stream (`compose_stream` 7) runs right after the names stream and decides the
  address listing's `registration_lead` per key partition of the addresses. The names
  stream's workers write the listing rows and decide no lead, since one group's rows can lie
  in several workers' chunks.
- A pass stopped inside the event count or leads stream refuses to continue if
  `BIGNAME_PHASE_RUNNER_PROJECT_FAMILIES_COMPOSE_BLOCK_SPANS`,
  `BIGNAME_PHASE_RUNNER_PROJECT_FAMILIES_COMPOSE_KEY_PARTITIONS` or the PostgreSQL server
  version changed since, as the catalogue build does. Put the old values back.
- The child listing parents stream is `compose_stream` 5. The values 3 and 4 keep their
  meaning. The pass runs 0, 7, 5, 1, 2, 4, 6, then 3.
- The schema-migration `20261112120000_project_compose_stream_order_comments.sql` changes the
  repair record's `compose_stream` and `compose_cursor` comments only. The schema-migration
  `20261112130000_project_compose_event_count_work.sql` adds the event count stream's work
  table, empty. A family reset and every composition pass of this build write it, so run it
  first. The API reads neither and needs no grant.
- Before a database takes this build, `project_repair_record` must show no row in state
  `composing`. A pass an older build left is reset, never resumed, but the check keeps an
  interrupted pass from going unnoticed.
- The manifest-authority fingerprint and the compiled watch plan are unchanged, so stamp no
  Ingest redo.

## The lookahead loader restores prior events in chunks

The build that changes the [lookahead loader](glossary.md#lookahead-loader) no longer keeps
every prior event it reads for a batch, nor a copy of them. Its rounds read events only to
follow their references. Its restore reads the final set's events again in one query and
applies them in chunks of 1,024 events, in restore order. Every batch stores the same
normalized events as before, row for row.

- The [interpreter content hash](glossary.md#interpreter-content-hash) rotates, and the
  [projection content hash](glossary.md#projection-content-hash) with it: the adapter gains an
  entry point that applies one restore over several calls. The integration branch already
  rotates both, so this change adds no redo beyond the full re-derivation that branch needs.
- The adapter state for every loaded name is still held until the batch ends. A batch whose
  time span makes many registrations fall due still needs memory in proportion to them.
- Each lookahead batch reads its prior events twice: once to follow references, once to
  restore them.
- No schema-migration and no new setting.
- The manifest-authority fingerprint and the compiled watch plan are unchanged, so stamp no
  Ingest redo.

## Project binds a block's journal and rows in pieces

The build that binds Project's journal, row keys and rows in pieces runs each such statement
once per 16 MiB of JSON text, instead of once per block
([publication and resumption](projections.md#publication-and-resumption)). A block with a very
wide expiry window no longer fails on PostgreSQL's limit on one jsonb array. Every block stores
the same family rows and journal as before, row for row.

- The [projection content hash](glossary.md#projection-content-hash) rotates: the change is in
  `crates/project/src`. The [interpreter content hash](glossary.md#interpreter-content-hash)
  does not. The integration branch already rotates the projection hash, so this change adds no
  redo beyond the full re-derivation that branch needs.
- A journal call that names one family key twice now fails before any statement, as a
  data-integrity error. No caller builds such a journal.
- No schema-migration and no new setting.
- The manifest-authority fingerprint and the compiled watch plan are unchanged, so stamp no
  Ingest redo.

## Resolver record keys measured as JSON text

The build that measures the resolver record key bound on the key's JSON text changes
`crates/adapters/src/schema_v2/common.rs` ([architecture](architecture.md#record_inventory),
[known divergence](upstream.md#record-key-length-limit)). It rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every chain. The
[projection content hash](glossary.md#projection-content-hash) includes it, so that rotates too.
The integration branch already rotates both, so this change adds no redo beyond the full
re-derivation that branch needs.

What changes for names:

- Project's [undo journal](glossary.md#family-undo-journal) keys each changed record row by the
  row's primary key as JSON text. There `"`, `\` and the control characters with a short escape
  take two bytes, and every other control character takes six. A key within 2,400 bytes as UTF-8
  could still be longer than one btree index row of the journal holds.
- A text or data record write whose stored key is longer than 2,400 bytes as JSON text now yields
  no `RecordChanged`. That covers `TextChanged` and `DataChanged` from an ENSv1 or Basenames
  resolver, `TextChanged` from a PublicResolverV2 or any other ENSv2 resolver, and an ENSv2
  record-ID resolver's `TextUpdated` and `DataUpdated`. Interpret logs one `WARN` naming the log,
  its emitter, the key's length and its length as JSON text, and the batch continues.
- Before this build, such a write with a key that does not compress stopped Project at its block.
- A key without those characters is judged exactly as before. So are opaque and DNS record keys,
  which are stored in hex. The longest record key stored on mainnet is 2,126 bytes, and 2,126
  bytes as JSON text, so every stored key keeps updating under its own key.

An existing deployment finishes the full-range Interpret redo and then the stamped Project redo
it installs before the matching API serves, at a planned
[re-derivation boundary](glossary.md#re-derivation-boundary) under matching runner and API
binaries. Do not mark old rows ready under the new hash.

The manifest-authority fingerprint and the compiled watch plan are unchanged, so stamp no Ingest
redo. It adds no schema-migration, table or setting.

## Wrapped names with an empty label

The build that reads NameWrapper names as the NameWrapper reads them changes
`crates/adapters/src/schema_v2/common.rs`, `lookahead_decode.rs`, `session_wrapper.rs`,
`protocol/v1/wrapper.rs` and the new `protocol/v1/wrapper/path_identity.rs`. It rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every chain. The
[projection content hash](glossary.md#projection-content-hash) includes it, so that rotates too.
The integration branch already rotates both, so this change adds no redo beyond the full
re-derivation that branch needs.

What changes for names:

- The NameWrapper's `wrap()` accepts a name whose first label has length zero, and hashes that
  label as `bytes32(0)`
  (upstream: .refs/ens_v1/contracts/utils/BytesUtils_LEGACY.sol:L35-L47 @ ens_v1@91c966f)
  (upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L347-L377 @ ens_v1@91c966f).
  A subname created under such a name carries the zero-length label in the middle of its
  DNS-encoded name, because `setSubnodeOwner` prepends each new label to the stored name
  (upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L865-L876 @ ens_v1@91c966f).
- Bigname read any zero length byte as the end of a DNS-encoded name and treated the rest of a
  `NameWrapped` name as an error. `NameWrapped` names are now read by the NameWrapper's rule:
  only the last byte ends the name, and a zero length byte before it is an empty label hashed as
  `bytes32(0)`. The lookahead collection, live interpretation and the mint pairing all use it.
- No label text hashes to `bytes32(0)`, so such a node has no text name. It gets a
  [name surface](glossary.md#surface-name-surface) by its label-hash path and no raw name, as a
  registry `NewOwner` with a zero label already gives one, and it is served under its
  [rendered name](glossary.md#rendered-name). The empty label gets no
  [label preimage](glossary.md#preimage-observation--label-preimage). The name's other labels do,
  including labels that are not valid text.
- The wrap binds such a node to the wrap's resource, as a wrap binds any named node. Where the
  registry named the node first, the wrap closes the registry binding and opens its own, with
  `SurfaceUnbound` and `SurfaceBound`. Project serves the name from the wrap's resource and
  token. An unwrap returns the name to the registry, and a later wrap binds it again.
- The wrap's `TokenControlTransferred` carries the label-hash path under
  `name_identity_observed`, as the registry's `SubregistryChanged` does for its zero-label
  nodes. That carries the node's path past the wrap's own batch, so a later registry write
  under the node names its child by path.
- Every other DNS-encoded name is read exactly as before: ENSv2 resolver names, DNS record names
  and every `NameWrapped` name without a zero length byte before its last byte. Names that the
  NameWrapper cannot emit, such as empty bytes, a lone root byte, a truncated label or a missing
  terminator, are refused as before.

An existing deployment finishes the full-range Interpret redo and then the stamped Project redo
it installs before the matching API serves, at a planned
[re-derivation boundary](glossary.md#re-derivation-boundary) under matching runner and API
binaries. Do not mark old rows ready under the new hash.

The manifest-authority fingerprint and the compiled watch plan are unchanged, so stamp no Ingest
redo. It adds no schema-migration, table or setting.

## The current-name lookup by resource is keyed by chain

`GET /v1/permissions?address=…` and a resolver's `/roles` list name each row's resource
through one lookup: the names bound to the page's resources in `project_binding_candidate`.
Before this build it filtered on the resource id alone. Every index of that table leads with
the chain, so the lookup walked the whole of `project_binding_candidate_resource_idx` on every
request, and a page of five rows took seconds. The lookup now takes the chains of the
request's publication as the leading key, so it seeks that index.

- The rows are the same. A binding candidate is on its resource's chain, and both routes
  pass every chain of their publication. No response changes.
- It rotates the [projection content hash](glossary.md#projection-content-hash) from
  `90642c42` to `01bbd68f`. Three of its inputs change: the lookup in
  `crates/storage/src/families/name/batch.rs`, and comment-only edits in
  `crates/project/src/families/mod.rs` and `crates/project/src/families/event_counts.rs`. The
  [interpreter content hash](glossary.md#interpreter-content-hash) stays `4056df69`.
- The rotation is formal. Project never sends the lookup, and the other two edits change
  comments only, so the full-range Project redo rewrites every projected row to the same
  values. The release that carries the change redoes Project anyway, so it adds no redo of
  its own.
- It adds no schema-migration, index, table, manifest or setting. The manifest-authority
  fingerprint and the compiled watch plan are unchanged, so stamp no Ingest redo.

## `.eth` names with no registration

A `.eth` second-level name only the 2017 registry recorded, of which bigname holds no
BaseRegistrar row and no live ENSv2 entry, is served `unregistered` with no `owner`, `manager` or
`authority`. It leaves the address names of the 2017 record's owner as an owner or manager. While
the 2017 record names a resolver, the name still resolves through it, so it can stay under
`resolves_to` for the address it resolves to (see `status` and `authority` in the
[naming dictionary](api-v1.md#naming-dictionary)).

- The composition change is in `crates/storage/src/families`, so the build rotates the
  [projection content hash](glossary.md#projection-content-hash) for every chain. The
  [interpreter content hash](glossary.md#interpreter-content-hash) does not rotate. Every chain
  needs one full-range Project redo and no Interpret redo, at a planned
  [re-derivation boundary](glossary.md#re-derivation-boundary) under matching runner and API
  binaries. The change rides the next release that redoes Project and shares that release's
  Project redo.
- It needs no schema-migration. The stored summaries and address rows re-derive in the redo.

The manifest-authority fingerprint and the compiled watch plan are unchanged, so stamp no
Interpret or Ingest redo.

## The family marker reads move out of the name batch loader

The reads that decide whether a chain's family marker can be served move from the name batch
loader, `crates/storage/src/families/name/batch.rs`, into their own file,
`crates/storage/src/families/name/publication.rs`. The code moves unchanged.

- No response, stored row or schema changes.
- It rotates the [projection content hash](glossary.md#projection-content-hash) from
  `4cbdf8a5` to `a64ab28a`. Both files are hashed inputs, and the move changes their text. The
  [interpreter content hash](glossary.md#interpreter-content-hash) stays `7e3261ba`.
- Every chain needs one full-range Project redo and no Interpret redo, at a planned
  [re-derivation boundary](glossary.md#re-derivation-boundary) under matching runner and API
  binaries. The redo rewrites every projected row to the same values.
- It adds no schema-migration, index, table, manifest or setting. The manifest-authority
  fingerprint and the compiled watch plan are unchanged, so stamp no Interpret or Ingest redo.

## A handler panic answers 500, and a request timeout logs a WARN

The build that adds a catch-panic layer to the API changes what a client and an operator see
when a request fails inside the API.

- A panic in a request handler answers `500 internal_error` with `details.request_id`, and
  logs one ERROR line with the same id and the panic text. Before this build the connection
  dropped with no response and no log line, so the proxy in front answered its own `502`.
- A request that reaches `BIGNAME_API_REQUEST_TIMEOUT_MS` still answers `408 request_timeout`.
  It now also logs one WARN line with the matched route template, or `unmatched`, and the
  configured deadline as `timeout_ms`.
- Neither content hash rotates. `apps/api` is an input of neither. No redo is needed.
- It adds no schema-migration, table, manifest or setting. The manifest-authority fingerprint
  and the compiled watch plan are unchanged, so stamp no Ingest redo.
- The change ships as an image swap.

## Sepolia ENSv2 redeploy of 2026-12-07

The build that admits the 2026-12-07 Sepolia ENSv2 redeploy (TYR-560, see the
[deployment inventory](sepolia-deployment.md)) moves Sepolia's ENSv2 names to the new contracts.
What an API user sees once the redo below has run:

- `.eth` names come from the new ETHRegistry `0x8883ad83…`. A name only the 2026-10-01
  registries held serves like a name never seen, on detail, listing, search, address names and
  lookup.
- `nick.eth` serves from the redeploy's premigration reservation at block `12287373`, with
  expiry `1804458182`.
- `GET /v1/namespaces/ens` reports `resolution` `ens_v2` with `since_block` `12287094`, the new
  RootRegistry's receipt block. Before this build it served `11820291`.
- Effective powers can name `can_transfer`, the registry role at bit 28 that only the new
  registries define ([permission powers vocabulary](api-v1.md#permission-powers-vocabulary)).

What the build changes:

- The six Sepolia ENSv2 families (root, registry, registrar, resolver, migration and
  `ens_execution`) move to version 3 under `deployment_epoch = "ens_v2_sepolia_20261207"`, and
  the version 2 files are deleted. The 2026-10-01 contracts are dropped, not kept as retired
  history. A new version file is needed for the reason the
  [2026-10-01 entry](#sepolia-ensv2-redeploy-of-2026-10-01) gives.
- The locked migration controller is an EIP173 proxy. It is declared at the proxy address
  `0x9d922711…` from the proxy's receipt block `12287230`, as on mainnet
  ([controller upgrades](mainnet-deployment.md#controller-upgrades)).
- The `PermissionedResolverImpl` implementation entry moves to `0x2d686e0a…` from its creation
  block `12287168`.
- `ens_execution` lists only the redeploy's UniversalResolverV2 `0x9dbc4332…`. The managed proxy
  moved to it at block `12287625`. As before, that upgrade is monitoring only and is not the
  [Universal Resolver cutover](glossary.md#universal-resolver-cutover).
- The redeploy's `TemporaryDNSRegistrar` and `UniversalResolverV1` are not admitted. The
  inventory gives the reason for each.
- The reviewed-deployment tables in Storage gain a row for the new epoch: the ETHRegistry with
  28-day registrar grace, the epoch whose registry and implementation declarations prove code,
  the token ID rule, and the PublicResolverV2 address pair rule. The 2026-10-01 rows stay. They
  match only that deployment's deprecated manifests, which nothing admitted reaches.
- After `LabelRegistered`, the new registry emits a registration's `SubregistryUpdated` and
  `ResolverUpdated` before its `TokenResource`, role grant and mint. The 2026-10-01 registry
  emitted the mint, `TokenResource` and the role grant first, and the pointers last. Those
  pointer logs therefore come before the token has a resource, and their rows carry the name,
  shadow name or no name, but no resource. Interpret now restates each pointer the token holds,
  with the resource and that same name, at the `TokenResource` log that links the
  registration. A token with a shadow name, or with no name in a registry nothing mounts yet,
  is restated too, as the mint-first order gave its pointer rows the resource. Project serves the name's resolver from
  the restated row. The subregistry, which Project keys by name, is already written by the early
  row, and the restated row writes the same value. Contract, resolver and a name's `scope=name`
  history and the stored event counts leave the restated rows out, so each lists a change once,
  at its own log. Registration-keyed history (`registration_id`, and a name's or an address's
  `scope=registration`) cannot admit the pointer log's row, which has no resource, and lists the restated row
  instead, once, at the `TokenResource` log. History of a name or its resources (`scope=both`,
  `/v1/events?name=` and `?address=`) lists the pointer log's row only by its name, so it lists
  the restated row when it does not read that name: a token with no name, or a registration read
  under a later name after its registry is mounted somewhere else. A registry that mints
  first, as every mainnet registry does, gets no restated row, and its rows are unchanged.
- It rotates the [interpreter content hash](glossary.md#interpreter-content-hash) and the
  [projection content hash](glossary.md#projection-content-hash) for every chain. The manifest
  event blocks are hashed by path, and the registry role table, the pointer restatement, the
  grace rows, the pair rows and the history duplicate filter are hashed inputs. The new pair is the one the build's CI prints. It adds no
  schema-migration, index, table or setting.

Rollout. The release that carries this build re-derives every chain, and the Sepolia redo
joins that re-derivation:

1. On the tagged image's first start, manifest synchronization deprecates the six version-2
   rows, retires the 2026-10-01 addresses at the published head, records a
   [manifest-authority marker](glossary.md#manifest-authority-marker) on Sepolia's Interpret and
   Project rows, and stamps a required Ingest redo. The new ETHRegistry's announcement rule is a
   new watch key, so the redo starts at the earliest retained `RegistryCreated` log (block
   `10893181` on Sepolia), clamped to the chain's first ingest cursor, and runs to the
   published head. That is about 1.4 million blocks at the 2026-12-07 head, not only the
   redeploy's blocks from `12287092`. Size the refetch from the stamped range before the
   release.
2. Synchronization refuses to retire an address before its start, so start the build only once
   the recorded Sepolia head is at or past `11820455`, the latest start among the dropped
   declarations (the 2026-10-01 `MigrationHelper`,
   (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/MigrationHelper.json:L558 @ ens_v2_sepolia_20261001@07e55a05)).
3. Complete that Ingest redo, then the full-history Interpret redo with
   `--attest-watch-set-coverage`, then the Project redo it installs, before the matching API
   serves.

Checks after the redo:

- `GET /v1/namespaces/ens` reports `since_block` `12287094` for chain `11155111`.
- `GET /v1/registries/11155111/0x8883ad83d864b980e4e59616064435a3e4e13da0` names `eth` under the
  new root, with `counts.labels` above zero.
- `nick.eth` serves `expires_at` `1804458182`.
- No normalized event from the dropped ETHRegistry `0xd4ebcbbd…` carries a logical name.
- A `.eth` name registered through the new ETHRegistrar serves its owner, its resolver and its
  subregistry from the restated pointer rows. Its name history lists each pointer change once,
  at the pointer log, and its registration history once, at the `TokenResource` log.
- An `eth_call` of `ROOT_REGISTRY()` on the entrypoint proxy
  `0xeEeEEEeE14D718C2B47D9923Deab1335E144EeEe` returns `0x256e2630…`.

A served-data comparison against a deployment that still serves the 2026-10-01 set differs on
Sepolia `.eth` names by design.

## Checked activation of unwrapped and unlocked wrapped ENSv1→ENSv2 migrations

The build that checks an ENSv1→ENSv2 migration boundary before activating it
([storage](storage.md#ensv1ensv2-correlation-visibility),
[architecture](architecture.md)) changes the migration correlation and activation in
`crates/adapters/src`. It rotates the
[interpreter content hash](glossary.md#interpreter-content-hash) for every chain. The
[projection content hash](glossary.md#projection-content-hash) includes it, so that rotates too.
The integration branch already rotates both, so this change adds no redo beyond the full
re-derivation that branch needs.

What changes for names:

- A `.eth` second-level ENSv1→ENSv2 migration boundary starts only from a registration the
  manifest-declared ENSv2 `.eth` registry emitted, declared at the registration's block. A
  `.eth` second-level registration from any other registry is ordinary ENSv2 state under that
  registry's own name and starts no boundary. A `locked_child` or `emancipated_child` boundary
  starts only from a registry an ENSv1→ENSv2 migration created.
- A redeploy of the ENSv2 `.eth` registry must keep the old address declared as a closed range
  in the manifest. A full redo checks each registration against the declarations at its own
  block. An address no longer declared would start no boundary for any earlier ENSv1→ENSv2
  migration.
- An unwrapped or unlocked wrapped ENSv1→ENSv2 migration boundary activates only when it names
  the `.eth` name of its BaseRegistrar token's label and records its cleanup transfer, and, for
  the unwrapped path, only when the adapters prove the transaction's cleanup in the same pass.
- A boundary a check refuses stays a candidate, and Interpret stores one
  [activation refusal](glossary.md#activation-refusal) naming the refusing clause. The batch
  commits.
- Such a name serves its ENSv2 registration with no `migrated_at`, is not `is_migrated`, has no
  `migration` history row, keeps its ENSv1 subnames listed, and serves the ENSv2 registration's
  time as `registered_at` ([refused ENSv1→ENSv2 migrations](api-v1.md#refused-ensv1ensv2-migrations)).
- The proof also requires both registrar transfer rows of the ENSv1→ENSv2 migration to carry the
  name and the token id the boundary records.
- `phase_runner_interpret_migration_activation_refusals_total{chain,clause}` counts the refusals,
  and the warning
  `unwrapped ENSv1→ENSv2 migration boundary stays a candidate without its cleanup proof` names a
  refusing proof clause. The
  [pipeline monitoring runbook](runbooks/pipeline-monitoring.md#unproven-ensv1ensv2-migrations)
  lists the stored refusals by clause.
- A proven unwrapped ENSv1→ENSv2 migration, an unlocked wrapped one that names its label's `.eth`
  name with its cleanup, and every locked wrapped or child ENSv1→ENSv2 migration activate as
  before.
- Locked wrapped and child boundaries are not checked before activation.

An existing deployment finishes the full-range Interpret redo and then the stamped Project redo
it installs before the matching API serves, at a planned
[re-derivation boundary](glossary.md#re-derivation-boundary) under matching runner and API
binaries. Do not mark old rows ready under the new hash.

The manifest-authority fingerprint and the compiled watch plan are unchanged, so stamp no Ingest
redo. It adds no schema-migration, table or setting. It adds one phase-runner metric.

## An address's history lists a registration's first pointer change after its registry moves

An ENSv2 registration whose pointer logs come before its `TokenResource` keeps each pointer change
twice: the pointer log's row, with the name the token had then, and its restatement at
`TokenResource`, with that name and the resource. When the registry is later mounted somewhere
else, the token takes a new name, and the stored rows keep the old one.

- Before this build, `GET /v1/addresses/{address}/history?scope=both` and
  `GET /v1/events?address=` left the restatement out whenever it had a name. An address that took
  the token, or a role on it, after the move holds only the new name, so it reached the change only
  through the restatement and listed no copy of it. `scope=registration` listed it.
- The walk now keeps the restatement when its name is not one it reads the address's history by:
  the names the address held, and its current names whose binding is open at the served
  publication, under the request's relations. A binding Interpret has closed after that
  publication still counts as open, as it does for the served names. Such an address lists the
  change once, at the `TokenResource` log. An address that held the old name still lists the
  pointer log's row, once. History served from the catalogue lists the change once and counts
  it once, as the exact recount reads the page's own names. On the fallback walk, served only
  when the publication capture is inconsistent or the publication advanced during the read, the
  change can be missing from both the page and the count (TYR-570).
- Names are matched without their chain, as the walk's name reads already are. A name with
  events on two chains can be listed and counted differently on the other chain. No deployment
  has such a name (TYR-576).
- Neither content hash rotates. The change is in the address walk's reader, which is an input of
  neither. No redo is needed.
- It adds no schema-migration, index, table, manifest or setting. The manifest-authority
  fingerprint and the compiled watch plan are unchanged, so stamp no Ingest redo.
- The change ships as an image swap.

## A provider that cuts a response mid-body no longer stops the chain

Before this build, a provider that dropped the connection part-way through a response body
could stop the chain. A body that ended early, such as a chunked body cut at a chunk-size line
or one shorter than its `Content-Length`, failed the fetch as a data-integrity error on its
first attempt. A reset mid-body was already retried. A provider's complete JSON-RPC answer
`no available upstreams to process a request` was also a data-integrity error. On the head
fetch that Live and Ingest make each round, either stopped the chain. The runner stayed up with
no chain running, and the head stayed where it was until someone restarted the runner.

- Both are now transient. The provider retries them with backoff, five attempts in all. When
  those run out, the runner restarts the phase with its usual backoff, without limit. Each
  retry logs at `WARN`, as `retrying transient JSON-RPC request` for a single call and
  `retrying transient JSON-RPC batch` for a batch. Each restart logs
  `phase failed with a retryable error` at `WARN`. The logged error text is unchanged.
- A cut can depend on the answer's size, so three reads fall back to a smaller one once their
  retries run out:
  - A JSON-RPC batch is sent again as single calls.
  - A block receipt lookup reads per-transaction receipts, for a block of at most 256
    transactions. Above that, the lookup stays retryable and is retried only.
  - A wide-range log prefetch reads the window's own range when that is narrower.
- Reads with no smaller form, such as Verify's range log read, a window-sized log read, a
  single call and the head fetch, are retried until the provider answers. Before, a cut that
  ended early stopped the chain there.
- An operator redo treats a cut response like any other transient provider failure, retrying
  with a `WARN` each cycle until the provider answers or the operator interrupts, and an
  interrupted redo stays resumable.
- A complete response that is not JSON, other JSON-RPC errors and other HTTP statuses are
  still not retried.
- Neither content hash rotates. The change is in the RPC provider and the log prefetch, which
  are inputs of neither. No redo is needed.
- It adds no schema-migration, index, table, manifest or setting. The manifest-authority
  fingerprint and the compiled watch plan are unchanged, so stamp no Ingest redo.
- The change ships as an image swap.

## A newest block the provider leaves out no longer stops the chain

Before this build, a provider that announced a head and then answered a read of that block by
number with nothing could stop the chain. A gateway whose nodes are not equally far gives such
an answer, above all right after a reorganization, when one node has dropped the old block and
does not have the new one yet. One such answer was enough in two reads: Live's walk from the
published head back to a block the provider still holds, and Ingest's read of its target block
at the start of a batch. In the window reads of both phases it took three in a row. The runner
stayed up with no chain running until someone restarted it.

- A missing block above the finalized head is now transient. The runner restarts the phase with
  its usual backoff, without limit, and each attempt reads the provider's heads again. Each
  restart logs `phase failed with a retryable error` at `WARN`. The logged error text is
  unchanged, such as `failed to walk live head ancestry 101..=164: provider omitted block 164`.
- While the answer does not change, the phase row alternates between `running` and `failed`, and
  it pages like any other transient error that lasts. `BignamePhaseFailed` pages after 2 minutes
  when each attempt fails too fast for a scrape to see it run. `BignamePhaseRunnerPhaseRetrying`
  pages after 25 minutes when scrapes do see it run.
- The finalized head is the provider's own, or in Live's walk the published one when that is
  higher. A missing finalized block is lost history and still stops the chain, also when it was
  finalized while bigname was down.
- Ingest also starts over from fresh heads when a reorganization replaces its target block
  between its two reads of it. Before, the batch ended on two different hashes for that block
  and stopped the chain with `cannot complete with different current and target hashes`. The
  retry logs `ingest target block 164 changed while its window loaded`. A reorganization that
  also replaces a block from an earlier batch still stops the chain, now with `lineage gap for
  chain`. So does a finalized target that changes, and a target read first without a valid hash
  and then with one.
- A JSON-RPC answer with neither a result nor an error is now malformed for every call that
  Ingest, Live and Verify make, and a data-integrity error. Before, it counted as `null`, so a
  receipt, a transaction or a header without a result was retried without limit. An explicit
  `null` keeps its meaning. A batch with such an answer is sent again as single calls first, so
  one bad answer among good ones recovers.
- A chain check answered that way no longer counts as the wrong chain. It is a failed phase and
  pages as `BignamePhaseFailed`, without `BignamePhaseRunnerRpcChainMismatch`.
- A missing block means the same as before to an Ingest redo, Verify and the direct reader of a
  local node's database. When it is missing where they first read it, that is a data-integrity
  error, finalized or not.
- Neither content hash rotates. The change is in Ingest's and Live's provider reads, which are
  inputs of neither. No redo is needed.
- It adds no schema-migration, index, table, manifest or setting. The manifest-authority
  fingerprint and the compiled watch plan are unchanged, so stamp no Ingest redo.
- The change ships as an image swap.

## A block over the provider's log cap no longer stops Ingest

Before this build, Ingest stopped for good at a block with more logs than the provider returns in
one `eth_getLogs` answer. A log read that timed out was asked for again at the same block range,
so Ingest never got past a range the provider could not answer in time.

- A block that is refused for too many logs is now read with `eth_getBlockReceipts`, and Ingest filters
  the logs itself. Each such read logs `provider refused the logs of one block; reading its
  receipts` at `WARN`, with the block number. It also reads
  the block's header, which has to show that the receipts hold every log of the block
  ([chain intake](chain-intake.md#remote-fetch-and-stored-fact-cross-checks)).
- A provider without `eth_getBlockReceipts`, or without the block's receipts, still stops the
  chain there with the same error text as before. A warning before it says why the receipts could
  not be read.
- When the receipt read fails with a transient error, such as an outage, the phase restarts
  without limit. Such a chain stopped before. Both builds store the windows before that block.
  This one is slower there, since every window whose read ahead reaches the block tries the
  receipts again. A read ahead covers 10,000 blocks. That is about 40 windows with the default
  batch of 256 blocks, and more with a smaller one.
- A log read over more than one block that times out is halved at once. It logs `range log query
  timed out; asking for narrower block ranges` at `WARN`, with the range. Many of these mean that
  the provider is slow for wide ranges.
- When a provider times out on log reads of any width and still answers other calls, one log read
  takes longer to fail, since each narrower range times out first. That is about 15 minutes for a
  10,000-block range at the 45-second request timeout. It was about 4, or 8 when the timeouts came
  while the body was read. `BignamePhaseFailed` can page that much later.
- The runner refreshes a phase's heartbeat only between batches, and halving makes one batch
  longer. So `BignamePhaseRunnerHeartbeatStale` can page first, after 17 minutes by default. It can
  also page for a batch that is healthy but slow. A provider that answers only about 80 blocks at
  a time, in 10 seconds each, needs about 26 minutes for a 10,000-block range. Such a range failed
  before. The `range log query timed out` warnings tell this apart from a runner that hangs.
- Live and Verify use the same log reads and change the same way.
- Neither content hash rotates and no redo is needed.
- It adds no schema-migration, index, table, manifest or setting. The manifest-authority
  fingerprint and the compiled watch plan are unchanged, so stamp no Ingest redo.
- The change ships as an image swap.

## An unreachable CCIP-Read gateway no longer fails the whole request

Before this build, a verified read answered `500 internal_error` when the gateway a resolver
names refused the connection, did not resolve, failed its TLS handshake, timed out while
connecting or closed the connection early. The other requested records were lost with it.

- Such a record is now `failed` with `failure_reason=ccip_read_failed`, and the response is a
  `200` with the other records answered. This holds for ENS and Basenames records and for the
  forward check of an ENS primary name
  ([CCIP-Read gateway transport](execution.md#ccip-read-gateway-transport)).
- A read of many records waits for the dead gateway once per group of 16, or of 4 on
  `GET /v1/diagnostics/names/{name}/records`. It can now end as `408 request_timeout` where it
  failed after the first group before, and it holds its verified-execution slot for that time.
- A gateway that answers too late was already served in band, as `resolver_call_failed`. It is
  now `ccip_read_failed` too, so `resolver_call_failed` no longer covers a gateway.
- A failure of the configured JSON-RPC provider answers as before, also at the callback that
  follows a gateway.
- An API host whose own DNS or egress is down shows the same failed records and no `500`, as
  long as its JSON-RPC provider still answers.
- In `http_requests_total` these reads move from the `5xx` status class to `2xx`, and for a
  primary name `verified_execution_total` moves from `error` to `execution_failed`. The log line
  of the failed request no longer appears, and nothing else counts or logs an unreachable
  gateway.
- Neither content hash rotates. The change is in the lookup crate's gateway client, which is an
  input of neither. No redo is needed.
- It adds no schema-migration, index, table, manifest or setting. The manifest-authority
  fingerprint and the compiled watch plan are unchanged, so stamp no Ingest redo.
- The change ships as an API image swap.

## A gateway that fails inside a batched query is named as the cause

The Universal Resolver can bundle its gateway queries, and the API then sends them itself. Before
this build, a gateway that answered such a query with an error, such as a 503, gave the record
`failure_reason=resolver_call_reverted`, as if the name's resolver contract had reverted.

- Such a record is now `failed` with `failure_reason=ccip_read_failed`, as it already was for a
  query that is not bundled ([failed batch entry](execution.md#ccip-read-gateway-transport)).
- A revert of the contract itself keeps `resolver_call_reverted`.
- A client or a dashboard that counts `resolver_call_reverted` sees fewer of them.
- Neither content hash rotates and no redo is needed. The change is in the lookup crate, which is
  an input of neither.
- It adds no schema-migration, index, table, manifest or setting.
- The change ships as an API image swap.
