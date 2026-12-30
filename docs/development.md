# Development

Local development uses Docker Compose for PostgreSQL plus host-side Rust
binaries. `./scripts/dev-up` starts the API and, when
`BIGNAME_PHASE_RUNNER_CHAINS` is configured, the phase runner against the
`bigname_phase` namespace in the same PostgreSQL database.

## Bootstrap

1. Copy `.env.example` to `.env` and apply any local overrides.
2. Run `docker compose up -d --wait` so PostgreSQL passes its healthcheck before
   phase initialization.
3. Export the local environment and initialize the phase schema once, before
   starting either the API or the phase runner:

   ```sh
   set -a
   . ./.env
   set +a
   cargo phase init-schema
   ```
4. For indexing, configure the phase runner and provision the separate
   SELECT-only verification login described in
   [`deployment.md`](deployment.md#phase-runner-configuration). The sample
   configuration leaves indexing disabled and starts only the API.
5. Run `./scripts/dev-up`.

This bootstrap assumes a disposable fresh local database volume. For a retained
local volume, follow the production schema-migration order before phase-schema
initialization instead of treating the current baseline as an in-place upgrade.

The default compose stack provides PostgreSQL on `127.0.0.1:5432`. The phase
runner puts its baseline in `bigname_phase` and connects with
`search_path=bigname_phase`. Stop the local database with
`docker compose down`; add `-v` only when the local data volume should also be
removed.

Without phase-runner configuration, `dev-up` warns and runs only the API. The
API requires an initialized, current `bigname_phase` schema for indexed and
verified reads; no local indexing occurs without the phase runner.

`phase-runner init-schema` installs only into an empty `bigname_phase` schema;
it refuses every nonempty target. Reviewed versioned schema-migrations can
upgrade an initialized namespace in place when their preconditions pass; other
changes require the reviewed replacement procedure. The API reads phase
projections and verifies provider answers without database writes. The
checked-in SQLx schema-migration history remains append-only, but the deleted
worker schema-migration command is no longer a runtime entrypoint; deployment
automation applies reviewed versioned schema-migrations at the planned boundary.

## CI after a merge

Pull requests run the complete CI suite. The repository's active `main`
ruleset requires the merge queue and has no bypass actors. It also requires
`static`, `artifacts-and-smoke`, `test`, and the named test-suite aggregates to
pass. The `test` aggregate covers core, API, schema, phase-runner, e2e
(including shutdown), and site checks; static and smoke checks are required
separately. A pull request therefore passes the full validation gate before it
can be queued. The merge group then reruns only the fast gates on the merged
result: static, smoke, schema, core and site. The API, phase-runner and e2e
jobs and their aggregates are skipped there, and a skipped check satisfies the
ruleset. Two queued pull requests that pass separately but break each other in
those suites are not caught by the queue, and nothing reruns those suites on
`main`. A later pull request's full run against the updated `main` may surface
the break, in that unrelated pull request. Conditions on the ref keep the
subsequent push to `main` from running the same tests and static checks again.

The main-branch follow-up still uploads the site and refreshes the shared Cargo
and shutdown-image caches. A cache miss can compile dependencies or build an
image, but does not execute the tests again. These caches must be saved on
`main` so later pull requests can restore them. Docker images are published
only from `v*` release tags, not from this push workflow
([Release tags](#release-tags)). Revisit this event split if mandatory queue
use or any required validation gate is removed.

`scripts/test-container-shutdown --build-only` builds the image and exports its
cache without running the shutdown scenario. CI uses this only to refresh a
missing main-branch cache after the required queue validation.

## Release tags

`.github/workflows/docker.yml` publishes an image for a `v*` tag only when both
hold:

- The tagged commit is on `main` or on a `release/` branch.
- A full CI run passed on the same source tree as the tagged commit. A full run
  is a pull request's run or a push to a `ci/` branch. Pushes to `main` or
  `release/` and merge queue runs do not count, because they skip suites. Runs
  from forks do not count either.

Each full run records the tree it tested as an artifact named
`full-suite-tree-<tree>`, and the publish job finds the runs by that name. The
name alone does not count. The run must be one of `ci.yml`, and the job works
out from the run's commits that it tested the tagged tree. A push run tests the
pushed commit. A pull request's run tests GitHub's merge of the head into its
base, not the head itself. So a squash commit matches when its pull request's
last run was merged onto the commit that the squash landed on. It does not
match when the base branch moved between that run and the merge.

Without a match the job fails and names the tree. Artifacts expire after 90
days, so an older run does not match either. Push the commit to a `ci/` branch,
wait for its run to pass, then rerun the failed job. A tag pushed while the
full run is still in progress waits up to an hour for it, once that run's
`static` job has recorded the tree.

## CI without a pull request

A push to a branch whose name starts with `ci/` runs the full suite, with the
same jobs and steps as a pull request. Use it to run CI on a commit that is not
ready for review, such as a failing test pushed ahead of its fix. Its checks
report on the commit, and no pull request is needed.

- Name the branch `ci/<ticket>-<purpose>`, for example `ci/tyr442-smoke`.
- A newer push to the same branch cancels the older run.
- The run restores the caches `main` saved and saves no cache entry of its own.
  The repository's 10 GB cache limit would otherwise evict `main`'s entries.
- The Rust source size ratchet compares allowances against the commit where the
  branch left `main`, a `release/` branch or a `hotfix/` branch, whichever is
  nearest, because a push has no base branch.
- A push to a `release/` branch keeps the shape of a push to `main`: the warm
  and artifact steps run and the tests do not.
- No branch ruleset covers `ci/` branches, so they can be pushed and deleted
  freely. Delete the branch once its run has been recorded.

## Database-backed tests

Run DB-backed Rust tests through the isolated database harness:

```sh
./scripts/test-db
```

Do not run DB-backed tests directly unless `BIGNAME_DATABASE_URL` or
`DATABASE_URL` already points at a reachable local PostgreSQL server. The
harness starts or reuses `postgres:16-alpine` on `127.0.0.1:55432` with JIT off,
exports both variables, and does not source `.env`. A container created before
JIT was turned off keeps JIT on; remove it (`docker rm -f bigname-test-postgres`,
or the name set in `BIGNAME_TEST_POSTGRES_CONTAINER`) so the harness recreates
it, or the [Project](projections.md) suites, which build the served projections,
spend most of their time compiling statements.

Pass a focused command after `--`:

```sh
./scripts/test-db -- cargo nextest run -p bigname-api
```

`BIGNAME_TEST_DATABASE_URL` may instead name an existing PostgreSQL server
whose configured user can create and drop temporary test databases. The
phase-runner verification integration tests also create one shared, unprivileged
test login role; that server user therefore needs `CREATEROLE` for the full
phase-runner suite.

A test returns every connection and transaction it took from
`TestDatabase::pool()` before it calls `TestDatabase::cleanup`. Cleanup closes
the pool before it drops the database, and the close can wait for connections
that are still checked out. When the close has not finished after 10 seconds,
cleanup drops the database anyway and fails the test with a message that says
pooled connections were still checked out. A held connection does not always
delay the close, so a passing cleanup does not show that none was held.

Tests have time limits:

- `cargo nextest` kills a test that runs for 12 minutes and reports it as
  `TIMEOUT`, which fails the run. The limit is the default profile's
  `slow-timeout` in `.config/nextest.toml`.
- `cargo test` has no per-test limit. CI runs the core suite as three entries
  and gives each one's run step 20 minutes. `core-arms` runs the test in
  `crates/storage/src/history/resolver_arm_equivalence_tests.rs`. In a second
  step with a limit of 10 minutes it also runs the address history plan test
  with 6,000 names, which is ignored in every other run. `core-history` runs
  the other tests whose path contains `history::`, which are the storage
  crate's history reads and their query plans. `core` runs
  every other test except the largest locked-controller replays in
  `crates/adapters/src/schema_v2/tests/migration/locked_controller_replays.rs`.
  Those run in their own job, `test (locked-controller replays)`, on every pull
  request and in the merge queue. In the log of a run cut off at that limit, a
  test that never finished has a "has been running for over 60 seconds" line
  and no result line.

In the core suite on CI, the test `core-arms` runs takes about 5 to 8
minutes. Before `core-history` was split out, the `core` entry's `cargo test`
step took about 10 to 19 minutes, depending on the runner. The history tests
were about 5 to 9 minutes of that.

The CI jobs for the core, API and phase-runner suites record where a stalled
test stopped, before a limit ends it:

- `scripts/ci-pg-hang-watch` runs in the background. For each database with a
  client session older than 6 minutes it writes, once, the database's
  `pg_stat_activity` rows and the `pg_locks` rows that are not granted. The
  rows give each session's state, wait event, blocking sessions, start times
  and last statement. A statement that mentions a password or a URL is not
  shown. The job's "Report stalled test databases" step prints the report.
- The PostgreSQL service runs with `log_lock_waits=on`. Its log, which GitHub
  prints when the job ends, names every lock wait longer than one second with
  the sessions that hold the lock.

## Fixture logs must reach interpretation

The schema-v2 adapter drops an event log that no admitted manifest event
selects, and records nothing. A fixture log encoded under the wrong event
signature, or emitted by an address the batch never admits, would leave a test
checking a smaller batch than the one it builds. Tests therefore fail on such a
log:

- In-process batches go through `bigname_test_support::fixture_logs`
  (`interpret_checked`, `prepare_checked`) or, in the adapters crate, through
  `interpret_test_batch` and its siblings.
- Batches the Interpret engine runs against a test database are checked inside
  `Engine::run_batch`. Only test builds compile that check: `bigname-interpret`
  enables it under `cfg(test)` or its `test-support` feature, which only
  dev-dependencies turn on.
- A log that was recorded as a decode skip, for example one logged before its
  emitter's same-batch discovery admission, passes.
- A test that drops a log on purpose names it with `allow_unmatched` and gives
  the reason. That scope covers batches on the test's thread, including engine
  runs under a current-thread `#[tokio::test]`. `allow_unmatched_in` covers
  every batch the engine runs against one test database, on any thread. An
  allowance that matches no dropped log fails the test.

The check mirrors the adapter's event selection. Every adapters fixture batch
also compares the static selection with the real selector, so a change there
that the mirror misses fails CI. The admissions the adapter opens inside a
batch are mirrored by hand (`Replay::new` in
`crates/test-support/src/fixture_logs.rs`).

## Bootstrap migration hygiene

During bootstrap, bigname has no active deployments or shared production
databases that must preserve data across every intermediate schema. Before the
first stateful deployment, collapse checked-in history into a small baseline
migration set and re-audit any destructive transition. Until that explicit
operation, checked-in migrations are immutable history even when their Rust
writer has been removed.

## Stage B phase runner

Normal builds and CI use RPC intake without the optional direct Reth database
reader. Explicit local builds may enable `phase-runner/reth-db`; see
[Direct Reth reader](reth-db-reader.md). Avoid `--all-features` when exercising
the normal build, since it opts back into that reader.

The phase runner implements `ingest`, `interpret`, `project`, read-only
`verify`, and continuous `live` follow. Verification operates only on finalized
history. A distinct [verification-only](glossary.md#source-role) Base dRPC records `cross_checked` through the Coinbase-to-dRPC ingest seam, an explicit verification-only Ethereum Mainnet reth records `node_checked` in an opt-in reader build, and Ethereum Sepolia records `cross_checked` with a distinct verification-only
dRPC or `quick_synced` without one.
V2 verified name, record, and ENS/60 primary-name reads use the phase runner's
schema-v2 lookup state. Other API reads use phase projections.

Set the [deployment profile](glossary.md#deployment-profile) root and
chain/source descriptors, for example:

```sh
export BIGNAME_PHASE_RUNNER_MANIFESTS_ROOT=manifests/mainnet
export BIGNAME_PHASE_RUNNER_CHAINS=ethereum-mainnet
export BIGNAME_PHASE_RUNNER_VERIFICATION_DATABASE_URL=postgresql://bigname_verify:<secret>@127.0.0.1:5432/bigname
export ETHEREUM_INTAKE_RPC_URL=http://127.0.0.1:8545
export BIGNAME_PHASE_RUNNER_SOURCES=ethereum-mainnet:rpc:drpc:ethereum_head:0=ETHEREUM_INTAKE_RPC_URL
export BIGNAME_PHASE_RUNNER_HYDRATION_RPC_URLS=ethereum-mainnet=http://127.0.0.1:8545
```

To run Sepolia from a copy on a local test chain whose history starts after block zero,
set `BIGNAME_DEV_ALLOW_SEPOLIA_START=1` for the phase runner.
Only the exact value `1` turns it on. It admits a later start for `ethereum-sepolia` and nothing else.
A verification-only source must have the same start as the intake, and the first batch waits until
the finalized block reaches that start ([chain intake](chain-intake.md)).
A local Anvil with its default 32-slot epochs reports the finalized block 64 blocks behind the newest one, so the wait ends once the chain is 64 blocks past the start.
Mine those blocks, or choose a start at least 64 blocks behind the newest block.
Never set it in a deployment.

Then `./scripts/dev-up` launches the phase runner alongside the API. The
writer phases use `BIGNAME_DATABASE_URL`; verification uses the separately
credentialed URL and refuses a role that can write application relations. Both
use `bigname_phase`. The runner executes the initial spine
and then follows the live head until cancellation.
Initialize the phase schema once before the first bounded or supervised
invocation:

```sh
cargo phase init-schema
```

For bounded phase work, invoke an implemented phase explicitly with
`BIGNAME_DATABASE_URL` pointing at the shared PostgreSQL database:

```sh
cargo phase redo \
  --chain ethereum-mainnet \
  --phase ingest \
  --from-block 0 \
  --to-block 100 \
  --source ethereum-mainnet:rpc:drpc:ethereum_head:0=ETHEREUM_INTAKE_RPC_URL
```

After normal Mainnet Verify has completed through block 100, the same current
five-field descriptor can recheck that retained extent:

```sh
cargo phase redo \
  --chain ethereum-mainnet \
  --phase verify \
  --from-block 0 \
  --to-block 100 \
  --source ethereum-mainnet:rpc:drpc:ethereum_head:0=ETHEREUM_INTAKE_RPC_URL
```

Verify redo cannot establish a chain's first verified extent; use the normal
phase pipeline for initial verification.

Use `--phase verify` with the intake
descriptors plus a distinct verification-only `reth_db` descriptor to earn
`node_checked` for a finalized Ethereum range; without the independent
descriptor it records `quick_synced`. Verify also requires
`BIGNAME_PHASE_RUNNER_VERIFICATION_DATABASE_URL` (or
`--verification-database-url`). Base Verify uses the required target-covering
intake dRPC for `quick_synced`, or an optional distinct dRPC reference for
`cross_checked` through the fixed `48,428,000` seam. Comparison redo above that
seam is rejected before writing the redo marker. A Base
`reth_db` reference is explicitly unsupported and tracked by
[issue #433](https://github.com/ensdomains/bigname/issues/433); the operator
rationale and pinned reth evidence are in [deployment](deployment.md). A partial
redo keeps the weaker of the retained full-extent level and the level available
from the current source roles; a full-extent redo can establish the current plan's level.
Sepolia Verify redo records `cross_checked` with a distinct verification-only dRPC and otherwise records `quick_synced` without selecting intake as a reference.
The reader URL must authenticate the dedicated role directly and resolve to the
same PostgreSQL system/database identity as `BIGNAME_DATABASE_URL`.

Standalone Interpret and Project redo perform no ingest-provider I/O, but they require the complete intake-capable source descriptor set so the persisted cursor identities can prove the redo range. In an `all` redo, Interpret receives only intake-capable descriptors after Ingest validates their exact cursor-key set.
Project redo, including the automatic project cascade after
interpret redo, undoes and replays without hydration RPC and runs without
`BIGNAME_PHASE_RUNNER_HYDRATION_RPC_URLS`; the supervised `run`, which needs
it for `ethereum-mainnet`, refreshes the hydrated values the replay leaves
empty. The
`rewind` command selects an exact stored ancestor and delegates its
orphaning and downstream repair stamps to normal head publication. See
[`chain-intake.md`](chain-intake.md) for the phase boundary.

### Adaptive Interpret batches

An Interpret redo, alone or within `--phase all`, can opt into
`--interpret-adaptive`. Each batch then holds whole canonical blocks until the
next block would pass a target, instead of a fixed 500 blocks. Dense history gets
shorter batches and sparse history longer ones.

| Option | Default | Meaning |
| --- | ---: | --- |
| `--interpret-target-logs` | 200000 | Raw logs per batch |
| `--interpret-target-input-mib` | 128 | Estimated raw input MiB per batch |
| `--interpret-adaptive-max-blocks` | 131072 | Most canonical blocks one batch spans |

Other redo phases and the supervised `run` refuse the flag. The options require
`--interpret-adaptive`, and each must be positive. An explicit
`--interpret-blocks-per-batch`, or `BIGNAME_INTERPRET_BLOCKS_PER_BATCH`, caps
the block span. The implicit 500-block default does not. A block is never
split: one block over a target runs alone and is logged as oversized. Normal
Interpret batches that the redo runs after a discovery repair keep the fixed
length.

The planner reads a raw log count and an input estimate for up to the maximum
span of blocks at once, and reuses them for the following batches. The end of
that span is itself a batch boundary, so a batch that starts partway into it ends
there even when it is under its targets. Each batch
still reads its blocks again inside its own database snapshot. A chain
reorganization between planning and loading therefore fails that batch with a
retryable error before it writes anything, and the retry plans from fresh
lineage. A restarted redo plans again from its last committed block, so its
batch boundaries may differ from an uninterrupted run while its stored rows do
not.

The estimate covers raw input only. It does not bound adapter state, the prior
history the loader restores, or PostgreSQL memory.

The runner refreshes its database phase heartbeat only between batches. A long
adaptive batch can therefore make [`GET /v1/status`](api-v1-routes.md#get-v1status)
report the chain `stale` and can fire `BignamePhaseRunnerHeartbeatStale`. Before
an adaptive redo, raise `BIGNAME_API_PHASE_HEARTBEAT_MAX_AGE_SECS` on the API
and `BIGNAME_PHASE_RUNNER_HEARTBEAT_STALE_AFTER_SECS` on each scraped phase
runner above the longest expected batch, as
[phase-runner configuration](deployment.md#phase-runner-configuration)
describes, or expect the stale status and the page until the redo ends.

To compare with fixed batches,
run the same redo on the same restored database with and without the flag, and
compare the Interpret phase time, peak memory and the
`planned adaptive whole-block batch` log lines. An Interpret redo also performs
the Project work it requires, so time the completed Interpret boundary rather
than the whole process.

## Live API execution configuration

Supported verified-resolution product routes may execute an admitted selector
when the indexed inventory has no satisfying answer. Configure
`BIGNAME_API_CHAIN_RPC_URLS` for every chain expected by status and for any
route that needs provider execution:

```sh
BIGNAME_API_CHAIN_RPC_URLS=ethereum-mainnet=http://127.0.0.1:8545
```

Against a `manifests/sepolia` projection, verified ENS reads execute on Sepolia
and need `ethereum-sepolia=<url>` instead; `GET /v1/namespaces/ens` shows which
chains' verified capabilities the running configuration enables.

Missing provider configuration fails closed according to each route contract;
it does not fall back silently to an unrelated answer. Phase-runner projection
hydration separately uses `BIGNAME_PHASE_RUNNER_HYDRATION_RPC_URLS` for its
documented block-pinned calls.

## Readiness endpoint

The API serves `GET /healthz` on its normal bind address, defaulting locally to
`http://127.0.0.1:3000/healthz`. It is an unversioned operator endpoint, not a
public versioned API route.

`api_status` reflects the API's own database reachability. Aggregate status
also evaluates the phase runner's heartbeats, judged on the worst expected
chain rather than the single freshest row: an expected chain with no
phase-runner heartbeat, or whose newest heartbeat is older than
`BIGNAME_API_PHASE_HEARTBEAT_MAX_AGE_SECS`, reports `stale` even while another
chain keeps writing heartbeats. A phase runner that has written no heartbeat at
all reports `not_started`. A standalone API therefore reports
`status="degraded"` with `api_status="ready"`; current heartbeats on every
expected chain make the aggregate ready. The server compose healthcheck tests
`api_status` so API liveness does not depend on an indexing loop restart.
When the readiness query succeeds, `database.identity` is a one-way token scoped
to the currently running PostgreSQL postmaster, database OID, and server
listener used by the connection. It changes after a PostgreSQL restart or when
the connection reaches a different listener. The raw credentials, database
name, and network address are not exposed. Alternate access paths to the same
postmaster, such as a Unix socket and TCP or different listen addresses, can
produce different tokens. It is `null` when the database cannot be reached or
when bounded probes of the serving and readiness pools produce different
tokens. These audit failures do not change `api_status`; the benchmark gate
requires a populated identity and fails closed.

Expected chains are the same set `/v1/status` reports: every chain with a
stored head or any phase state. Three consequences worth knowing before paging
on this endpoint:

- The runner writes heartbeats between batches, so a batch or an inter-phase
  transition longer than the configured max age reports `stale` on that chain
  even though it is working. Raise
  `BIGNAME_API_PHASE_HEARTBEAT_MAX_AGE_SECS` above the slowest expected batch
  rather than reading the endpoint as a liveness proof for every chain.
- Nothing removes a chain from the expected set on its own. A decommissioned
  chain keeps `stale` latched until its `chain_heads` and `chain_phase_state`
  rows are deleted, which is the same removal `/v1/status` needs.
- The runner records a chain's phase state when it initializes the chain, which
  is before that chain's first heartbeat. A staged startup therefore reports
  `degraded` until every expected chain has written a heartbeat, which is the
  missing-heartbeat branch of the rule above rather than an age comparison.

When a chain is missing a heartbeat entirely, the reported `phase`,
`started_at`, `heartbeat_at`, and `heartbeat_age_seconds` are null: there is no
row to describe, and the freshest other chain's row would misreport the fault.
