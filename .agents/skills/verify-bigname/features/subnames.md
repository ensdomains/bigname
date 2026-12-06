# Subnames

`GET /v1/names/{name}/subnames` lists the names one label below a name, from the stored child listing.

Proven digest: c327c4a9571874b69e3d07d25ac0ec98767282bd90a27713122b60a4c3b34d18

Covers:
- apps/api/src/v2/subnames.rs
- apps/api/src/v2/name_filter.rs
- apps/api/src/v2/child_count_cap.rs
- apps/api/src/v2/collection_snapshot.rs
- apps/api/src/v2/cursor.rs
- apps/api/src/v2/support/records.rs
- apps/api/src/v2/support/label_heal.rs
- apps/api/src/v2/name_record.rs
- apps/api/src/v2/name_record/ens_v1.rs
- apps/api/src/v2/registries.rs
- crates/storage/src/name_current.rs
- crates/storage/src/children
- crates/storage/src/families/topology
- crates/storage/src/families/name
- crates/storage/src/public_name_fields
- crates/project/src/families/derived/children.rs
- crates/project/src/families/derived/children
- crates/project/src/families/derived/summary.rs
- crates/project/src/families/topology.rs
- crates/project/src/families/child_registrations.rs
- crates/project/src/families/ens_v2_registry.rs
- crates/project/src/families/lifecycle.rs

Routes:
- GET /v1/names/{name}/subnames

## Sub-features

- `subnames-list` lists a registry child under its parent.
- `subnames-empty` returns an empty list for a name with no children.
- `subnames-absent-parent` answers `404 not_found` for an unregistered parent.

## How to get to it (user POV)

- `GET /v1/names/{name}/subnames` with optional `namespace`, `include_expired`, `cursor`, `page_size` (`docs/api-v1-routes.md` "GET /v1/names/{name}/subnames").

## Driving it with verify-bigname

Preconditions:

- Seed `ensv2-normal`. The API serves its normal-intake database: the entry whose `live` row has a block number.
- `doctor "$RUN"` passes.

- **List.** `get "$RUN" subnames/trusted '/v1/names/trusted.eth/subnames?namespace=ens'`. HTTP 200. `[.data[].name]` is `["leaf.trusted.eth"]` and that row's `owner` is `0x3c44cdddb6a900fa2b585dd299e03d12fa4293bc`.
- **Empty.** `get "$RUN" subnames/sale '/v1/names/sale.eth/subnames?namespace=ens'`. HTTP 200. `.data` is `[]`.
- **Absent parent.** `get "$RUN" subnames/absent '/v1/names/neverregistered.eth/subnames?namespace=ens'`. HTTP 404. `.error.code` is `not_found`.

## Gotchas

- The listing reads the stored child listing. A `500 internal_error` with a child-listing warning in the API log is a finding.
