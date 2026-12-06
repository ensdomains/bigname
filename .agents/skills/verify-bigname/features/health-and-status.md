# Health and status

`GET /healthz` reports whether the API can reach its database and whether the phase runner's heartbeat is fresh. `GET /v1/status` reports each indexed chain's head, indexed block, lag and readiness. An operator reads both before trusting the API.

Proven digest: 3fd717aa6653fd75a4aaf8b6240eae4cda38ea0787fd4786121938c1b9384d8b

Covers:
- apps/api/src/health.rs
- apps/api/src/main.rs
- apps/api/src/state.rs
- apps/api/src/cli.rs
- apps/api/src/v2/status.rs
- apps/api/src/v2/status
- apps/api/src/v2/support/status_freshness.rs
- apps/api/src/v2/chains.rs
- apps/api/src/v2/vocab.rs
- apps/api/src/v2/vocab
- apps/api/src/v2/strict_query.rs
- apps/api/src/openapi.rs
- apps/api/openapi.json
- crates/storage/src/phase_projection_reads/status.rs
- crates/lookup/src/rpc.rs
- crates/project/src/families/marker.rs
- apps/phase-runner/src/state_heartbeat.rs

Routes:
- GET /v1/status

## Sub-features

- `healthz-ready` answers 200 with `api_status` `ready` while the database is reachable.
- `healthz-identity` reports the API version and the [projection content hash](../../../../docs/glossary.md#projection-content-hash).
- `healthz-runner-heartbeat` reports the phase runner `running` only while its newest heartbeat is within the maximum age.
- `status-chains` lists the seed's chain with its indexed block and an unconfigured provider head.
- `healthz-db-down` answers 503 with the database unreachable after the database stops.

## How to get to it (user POV)

- `GET /healthz` (`docs/development.md` "Readiness endpoint").
- `GET /v1/status` (`docs/api-v1-routes.md` "GET /v1/status").

## Driving it with verify-bigname

Preconditions:

- Either seed. The API serves one of its kept databases.
- `doctor "$RUN"` passes.
- `kept "$RUN" <seed label>` output is at hand for the served database.

- **Ready.** `get "$RUN" health/healthz '/healthz'`. HTTP 200. `.api_status` is `ready`, `.database.reachable` is true, `.database.identity` is set.
- **Identity.** In the same body, `.identity.version` and `.identity.projection_content_hash` are set. The hash equals the `projection_content_hash` on the `API booted` line in `$RUN/evidence/api-<database>.log`.
- **Runner heartbeat.** In the same body, `.loops.phase_runner.status` is `running` exactly when `.loops.phase_runner.heartbeat_age_seconds` is at most `.loops.phase_runner.max_age_seconds`. `.status` is `ready` only when the phase runner is `running`.
- **Status.** `get "$RUN" health/status '/v1/status'`. HTTP 200. `.data.chains` is keyed by numeric chain id: `11155111` for `ensv2-normal`, `1` for `ensv1-records`. That chain's `indexed_block` equals the `project` phase block in the `kept` output. Its `network_head_status` is `unconfigured`. `.data.status` is not `ready`.
- **Status with a provider.** Needs a seed run with `exec "$RUN" --keep-chain <seed label>`. `api-down "$RUN"`, then `api-up "$RUN" <database> --anvil <the seed's chain>`. `get "$RUN" health/status-provider '/v1/status'`. The chain's `network_head_status` is `fresh` and `network_block` equals the kept chain's head.
- **API description.** `get "$RUN" health/openapi '/openapi.json'`. HTTP 200. `.paths` has `/v1/names/{name}`.
- **Database down.** Run this last. `db-stop "$RUN"`, then `get "$RUN" health/healthz-db-down '/healthz'`. HTTP 503. `.api_status` is not `ready` and `.database.reachable` is false.

## Gotchas

- No phase runner runs while the API serves a kept database. Right after a seed, the last heartbeat can still be younger than `max_age_seconds` (60 by default). Check the rule in the Runner heartbeat step, not a fixed value.
- Without `--anvil` the API has no provider. `/v1/status` then never reports `ready`, and the API log warns that status provider configuration is incomplete. Both are expected.
- `.identity.build_sha` is `unknown` unless the API was built with `BIGNAME_BUILD_SHA` set. Use `doctor` to confirm the binary is not older than the sources.
- After Database down, only `down` is left. Every other step needs the database.
