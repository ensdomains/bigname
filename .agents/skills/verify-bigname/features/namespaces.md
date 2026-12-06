# Namespaces

`GET /v1/namespaces/{namespace}` describes a public namespace: its networks and which capabilities the running configuration enables, verified reads included.

Proven digest: f1b8f6398afc9835e74fb4222b41887cbb7fed2aec3ebcba575bc43a769dabf3

Covers:
- apps/api/src/v2/namespaces.rs
- apps/api/src/v2/namespaces
- apps/api/src/v2/support/query_parsing.rs
- apps/api/src/state.rs
- apps/api/src/v2/chains.rs
- apps/api/src/v2/strict_query.rs
- apps/api/src/v2/error.rs
- crates/lookup/src/store/routes.rs
- crates/lookup/src/rpc.rs
- crates/manifests/src/lib/views/snapshot.rs
- crates/storage/src/families/name/batch.rs
- crates/storage/src/snapshot_selection/project.rs
- crates/project/src/families/marker.rs

Routes:
- GET /v1/namespaces/{namespace}

Not driven:
- `namespace-capabilities-follow-config` with a provider: the seed's local [deployment profile](../../../../docs/glossary.md#deployment-profile) declares no execution entrypoint, so verified capabilities stay `unsupported`.

## Sub-features

- `namespace-ens` describes `ens`.
- `namespace-basenames` describes `basenames`.
- `namespace-capabilities-follow-config` reports verified capabilities only for chains with a provider.
- `namespace-unknown` answers `404 not_found` for an unknown namespace.

## How to get to it (user POV)

- `GET /v1/namespaces/{namespace}` (`docs/api-v1-routes.md` "GET /v1/namespaces/{namespace}").

## Driving it with verify-bigname

Preconditions:

- Seed `cross-protocol`, run with `exec "$RUN" --keep-chain <seed label>`.
- `doctor "$RUN"` passes.

- **ENS.** With `api-up "$RUN" <database>`: `get "$RUN" namespaces/ens '/v1/namespaces/ens'`. HTTP 200. `.data.namespace` is `ens` and `.data.networks` is not empty.
- **Basenames.** `get "$RUN" namespaces/basenames '/v1/namespaces/basenames'`. HTTP 200. `.data.namespace` is `basenames`.
- **Capabilities follow configuration.** `api-down "$RUN"`, then `api-up "$RUN" <database> --anvil ethereum-mainnet`. `get "$RUN" namespaces/ens-with-provider '/v1/namespaces/ens'`. Compare `.data.capabilities` with the ENS step. The verified capabilities for `ethereum-mainnet` appear only with the provider.
- **Unknown.** `get "$RUN" namespaces/unknown '/v1/namespaces/nothing'`. HTTP 404. `.error.code` is `not_found`.

## Gotchas

- The capability list comes from the API's configuration and the stored manifests.
- On the current seed the verified capabilities stay `unsupported` with `execution_entrypoint_not_declared` even with `--anvil`. The seed's generated local [deployment profile](../../../../docs/glossary.md#deployment-profile) declares no execution entrypoint. The step is listed under `Not driven:`. Record the answers, and do not count the step as proven.
