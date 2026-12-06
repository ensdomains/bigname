# Registries

`GET /v1/registries/{chain_id}/{address}` describes one ENSv2 registry: the name it serves, its parent and counts. `/labels` lists the labels registered in it.

Proven digest: 3e7c5b6963990f0d21c4908465963fbbb6ef6186d4d5693fb17bb433b2464bc2

Covers:
- apps/api/src/v2/registries.rs
- apps/api/src/v2/registries
- apps/api/src/v2/subnames.rs
- apps/api/src/v2/name_record/ens_v1.rs
- apps/api/src/v2/resolvers.rs
- apps/api/src/v2/snapshots.rs
- apps/api/src/v2/collection_snapshot.rs
- apps/api/src/v2/error.rs
- crates/storage/src/registries
- crates/storage/src/children
- crates/storage/src/families/topology
- crates/storage/src/name_current.rs
- crates/storage/src/families/name/rendered.rs
- crates/project/src/families/topology.rs
- crates/project/src/families/ens_v2_registry.rs
- crates/project/src/families/derived/children.rs
- crates/project/src/families/derived/summary.rs

Routes:
- GET /v1/registries/{chain_id}/{address}
- GET /v1/registries/{chain_id}/{address}/labels

## Sub-features

- `registry-overview` describes a child registry and the name it serves.
- `registry-labels` lists the labels in a registry.
- `registry-unknown` answers `404 not_found` for an address that is not a registry.

## How to get to it (user POV)

- `GET /v1/registries/{chain_id}/{address}` and `GET /v1/registries/{chain_id}/{address}/labels` (`docs/api-v1-routes.md` "GET /v1/registries/{chain_id}/{address}" and its labels section).

## Driving it with verify-bigname

Preconditions:

- Seed `ensv2-normal`. The API serves its normal-intake database: the entry whose `live` row has a block number.
- `doctor "$RUN"` passes.
- The child registry is `.data.subregistry.address` from `get "$RUN" registries/trusted '/v1/names/trusted.eth'`. Call it `G` below.

- **Overview.** `get "$RUN" registries/overview '/v1/registries/11155111/G'`. HTTP 200. `.data.address` is `G` and `.data.name.name` is `trusted.eth`.
- **Labels.** `get "$RUN" registries/labels '/v1/registries/11155111/G/labels'`. HTTP 200. `[.data[].name]` is `["leaf.trusted.eth"]` and that row's `owner` is `0x3c44cdddb6a900fa2b585dd299e03d12fa4293bc`.
- **Unknown.** `get "$RUN" registries/unknown '/v1/registries/11155111/0x000000000000000000000000000000000000dead'`. HTTP 404. `.error.code` is `not_found`.

## Gotchas

- `chain_id` is numeric: 11155111 for this seed's local Sepolia chain.
- `include=counts` reads the stored child listing.
