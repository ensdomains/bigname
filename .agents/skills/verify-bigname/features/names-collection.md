# Names collection

`GET /v1/names` lists names by registration expiry or grace deadline, for expiry sweeps and parent listings. It reads current state only and pages with a cursor.

Proven digest: 091dc55cddc53427be6b963b8bee4837f7fbefa67127733a0d44aa43f3c9edfa

Covers:
- apps/api/src/v2/names.rs
- apps/api/src/v2/names
- apps/api/src/v2/search/mod.rs
- apps/api/src/v2/search/types.rs
- apps/api/src/v2/params.rs
- apps/api/src/v2/support/query_parsing.rs
- apps/api/src/v2/collection_snapshot.rs
- apps/api/src/v2/list_cursor.rs
- apps/api/src/v2/name_record.rs
- apps/api/src/v2/name_record/ens_v1.rs
- crates/storage/src/families/name
- crates/storage/src/name_current/expiring.rs
- crates/storage/src/name_current/public_authority.rs
- crates/storage/src/public_name_fields
- crates/storage/src/families/control/lifecycle
- crates/project/src/families/derived/summary.rs
- crates/project/src/families/derived.rs
- crates/project/src/families/compose.rs
- crates/project/src/families/lifecycle.rs
- crates/project/src/families/ens_v2_registry.rs
- crates/project/src/families/registry.rs
- crates/project/src/families/identity.rs

Routes:
- GET /v1/names

## Sub-features

- `names-expiry` lists names whose expiry falls in a window, ordered by expiry.
- `names-parent` lists only names one label below a parent.
- `names-namespace-required` answers `400 invalid_input` without `namespace`.
- `names-at-rejected` answers `400 invalid_input` to `at`.

## How to get to it (user POV)

- `GET /v1/names` with one date family, `namespace`, and optional `parent`, `authority`, `sort`, `order`, `cursor`, `page_size` (`docs/api-v1-routes.md` "GET /v1/names").

## Driving it with verify-bigname

Preconditions:

- Seed `ensv2-normal`. The API serves its normal-intake database: the entry whose `live` row has a block number.
- `doctor "$RUN"` passes.

- **Expiry window.** `get "$RUN" names-collection/expiry '/v1/names?namespace=ens&expires_after=0&page_size=200'`. HTTP 200. `[.data[].name]` contains `sale.eth`, `batchsaleone.eth`, `batchsaletwo.eth` and `foreign.eth`. Each row's `expires_at` is not earlier than the row before it.
- **Parent.** `get "$RUN" names-collection/parent-trusted '/v1/names?namespace=ens&expires_after=0&parent=trusted.eth'`. HTTP 200. `[.data[].name]` is `["leaf.trusted.eth"]`.
- **Namespace required.** `get "$RUN" names-collection/no-namespace '/v1/names?expires_after=0'`. HTTP 400. `.error.code` is `invalid_input`.
- **At rejected.** `get "$RUN" names-collection/at '/v1/names?namespace=ens&expires_after=0&at=1'`. HTTP 400. `.error.code` is `invalid_input`.

## Gotchas

- Expiry comes from the local chain's clock, which starts at Unix time 1750000000. Use `expires_after=0` rather than today's date.
- Names without a finite registration deadline never appear here.
