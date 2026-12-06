# Search

`GET /v1/search` finds names by text, by prefix or substring, within a namespace.

Proven digest: 06e8dd0f08a6ae0d58c44218ebd330d7527e4052175d18db8405100ab7066c9f

Covers:
- apps/api/src/v2/search
- apps/api/src/v2/name_filter.rs
- apps/api/src/name_filter.rs
- apps/api/src/v2/list_cursor.rs
- apps/api/src/v2/params.rs
- apps/api/src/v2/strict_query.rs
- apps/api/src/v2/support/snapshots.rs
- apps/api/src/v2/support/snapshot_disclosure.rs
- apps/api/src/state.rs
- crates/storage/src/families/search_dictionary.rs
- crates/storage/src/families/search_dictionary
- crates/storage/src/identity_search.rs
- crates/storage/src/identity_search
- crates/storage/src/families/name
- crates/storage/src/public_name_fields
- crates/storage/src/name_current/public_authority.rs
- crates/interpret/src/write/identity_names.rs
- crates/interpret/src/write/search.rs
- crates/interpret/src/recompute/search.rs
- crates/project/src/families/derived/summary.rs
- crates/project/src/families/compose.rs
- crates/project/src/families/lifecycle.rs
- crates/project/src/families/ens_v2_registry.rs
- crates/project/src/families/identity.rs

Routes:
- GET /v1/search

## Sub-features

- `search-prefix` finds names whose label starts with the text.
- `search-contains` finds names whose label contains the text with `match=contains`.
- `search-miss` returns an empty list for text no name has.
- `search-q-required` answers `400 invalid_input` without `q`.

## How to get to it (user POV)

- `GET /v1/search` with `q` and optional `namespace`, `match`, `cursor`, `page_size` (`docs/api-v1-routes.md` "GET /v1/search").

## Driving it with verify-bigname

Preconditions:

- Seed `ensv2-normal`. The API serves its normal-intake database: the entry whose `live` row has a block number.
- `doctor "$RUN"` passes.

- **Prefix.** `get "$RUN" search/prefix '/v1/search?q=batchsale&namespace=ens'`. HTTP 200. `[.data[].name]` contains `batchsaleone.eth` and `batchsaletwo.eth`, and not `sale.eth`.
- **Contains.** `get "$RUN" search/contains '/v1/search?q=sale&namespace=ens&match=contains'`. HTTP 200. `[.data[].name]` contains `sale.eth`, `batchsaleone.eth` and `batchsaletwo.eth`.
- **Miss.** `get "$RUN" search/miss '/v1/search?q=zzzznothing&namespace=ens'`. HTTP 200. `.data` is `[]`.
- **Q required.** `get "$RUN" search/no-q '/v1/search?namespace=ens'`. HTTP 400. `.error.code` is `invalid_input`.

## Gotchas

- Search text is normalized like a name. Upper case finds the same names.
