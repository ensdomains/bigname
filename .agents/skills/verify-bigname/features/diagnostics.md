# Diagnostics

The diagnostics routes explain one name's coverage, binding, authority and records, list a namespace's admitted manifests, and list events with pipeline detail. They are the only routes that carry bigname's pipeline vocabulary.

Proven digest: 675461fac35040ffdf345cbcc2a54d83ebaf7a0c411bfb6d2656dcae4f982a95

Covers:
- apps/api/src/v2/diagnostics
- apps/api/src/v2/diag_events.rs
- apps/api/src/v2/diag_namespace_manifests.rs
- apps/api/src/v2/events.rs
- apps/api/src/v2/support/projections.rs
- apps/api/src/v2/support/projections
- apps/api/src/v2/support/snapshots.rs
- apps/api/src/v2/history.rs
- apps/api/src/v2/name_records/mod.rs
- apps/api/src/v2/name_records/build.rs
- apps/api/src/v2/support/resolution_lookup.rs
- apps/api/src/v2/support/resolution_verified.rs
- apps/api/src/v2/strict_query.rs
- crates/lookup/src/engine.rs
- crates/lookup/src/store/routes.rs
- crates/manifests/src/lib/views/snapshot.rs
- crates/storage/src/name_current/snapshot.rs
- crates/storage/src/name_current/public_authority.rs
- crates/storage/src/families/records/inventory.rs
- crates/storage/src/history/event_page.rs
- crates/project/src/families/identity.rs
- crates/project/src/families/lifecycle.rs
- crates/project/src/families/registry.rs
- crates/project/src/families/records.rs

Routes:
- GET /v1/diagnostics/names/{name}/coverage
- GET /v1/diagnostics/names/{name}/binding
- GET /v1/diagnostics/names/{name}/authority
- GET /v1/diagnostics/names/{name}/records
- GET /v1/diagnostics/namespaces/{namespace}/manifests
- GET /v1/diagnostics/events

## Sub-features

- `diag-coverage` explains a name's coverage.
- `diag-binding` explains which registry path binds a name.
- `diag-authority` explains which protocol has authority over a name.
- `diag-records` explains a name's record inventory.
- `diag-manifests` lists the namespace's admitted manifests.
- `diag-events` lists events with pipeline detail.

## How to get to it (user POV)

- `GET /v1/diagnostics/names/{name}/coverage`, `GET /v1/diagnostics/names/{name}/binding`, `GET /v1/diagnostics/names/{name}/authority` and `GET /v1/diagnostics/names/{name}/records`.
- `GET /v1/diagnostics/namespaces/{namespace}/manifests`.
- `GET /v1/diagnostics/events`.
- All in `docs/api-v1-routes.md` "Tier 3: Diagnostics".

## Driving it with verify-bigname

Preconditions:

- Seed `ensv1-records`, entry `[1]`.
- `doctor "$RUN"` passes.

- **Coverage.** `get "$RUN" diagnostics/coverage '/v1/diagnostics/names/records.eth/coverage'`. HTTP 200. `.meta.as_of_token` is set.
- **Binding.** `get "$RUN" diagnostics/binding '/v1/diagnostics/names/records.eth/binding'`. HTTP 200.
- **Authority.** `get "$RUN" diagnostics/authority '/v1/diagnostics/names/records.eth/authority'`. HTTP 200.
- **Records.** `get "$RUN" diagnostics/records '/v1/diagnostics/names/records.eth/records'`. HTTP 200. `[.data.record_inventory.selectors[].record_key]` contains `addr:0`.
- **Manifests.** `get "$RUN" diagnostics/manifests '/v1/diagnostics/namespaces/ens/manifests'`. HTTP 200. The body lists the scenario's local ENSv1 manifests. `.meta.as_of_token` is absent.
- **Events.** `get "$RUN" diagnostics/events '/v1/diagnostics/events?name=records.eth'`. HTTP 200. `.data` is not empty.
- **Absent name.** `get "$RUN" diagnostics/absent '/v1/diagnostics/names/neverregistered.eth/coverage'`. HTTP 404.

## Gotchas

- These payloads are explanations, not product data. Assert status, snapshot metadata and the named fields only.
- `GET /v1/diagnostics/names/{name}/execution` is removed and answers `404`.
