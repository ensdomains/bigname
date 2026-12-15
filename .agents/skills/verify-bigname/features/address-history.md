# Address history

`GET /v1/addresses/{address}/history` lists the events that concern an address across the names it touched: registrations, transfers and role changes.

Proven digest: b106add81fd47495dd853d14e30cb4595a5059773c5792a689262fc2315322db

Covers:
- apps/api/src/v2/address_history.rs
- apps/api/src/v2/address_names/storage_mapping.rs
- apps/api/src/v2/history.rs
- apps/api/src/v2/history_filters.rs
- apps/api/src/v2/history_context.rs
- apps/api/src/v2/events.rs
- apps/api/src/v2/event_data.rs
- apps/api/src/v2/collection_snapshot.rs
- apps/api/src/v2/support/query_parsing.rs
- crates/storage/src/history.rs
- crates/storage/src/history
- crates/storage/src/address_names
- crates/storage/src/snapshot_selection/project.rs
- crates/storage/src/name_current.rs
- crates/storage/src/families/name
- crates/project/src/families/history_catalogue
- crates/project/src/families/compose.rs
- crates/project/src/families/addresses.rs
- crates/project/src/families/derived/address_listing.rs
- crates/interpret/src/write/normalized.rs
- crates/adapters/src/schema_v2

Routes:
- GET /v1/addresses/{address}/history

## Sub-features

- `address-history-owner` lists events for an address that registered and received names.
- `address-history-empty` returns an empty list for an address with no events.
- `address-history-bad-address` answers `400 invalid_input` for a malformed address.

## How to get to it (user POV)

- `GET /v1/addresses/{address}/history` with optional `namespace`, `type`, `cursor`, `page_size` (`docs/api-v1-routes.md` "GET /v1/addresses/{address}/history").

## Driving it with verify-bigname

Preconditions:

- Seed `ensv2-normal`. The API serves its normal-intake database: the entry whose `live` row has a block number.
- `doctor "$RUN"` passes.

- **Owner.** `get "$RUN" address-history/bob '/v1/addresses/0x3c44cdddb6a900fa2b585dd299e03d12fa4293bc/history?namespace=ens'`. HTTP 200. `.data` is not empty and includes an event naming `sale.eth`.
- **Empty.** `get "$RUN" address-history/empty '/v1/addresses/0x000000000000000000000000000000000000dead/history?namespace=ens'`. HTTP 200. `.data` is `[]`.
- **Bad address.** `get "$RUN" address-history/bad '/v1/addresses/notanaddress/history'`. HTTP 400. `.error.code` is `invalid_input`.

## Gotchas

- The route reads the [address-history catalogue](../../../../docs/glossary.md#address-history-catalogue). Rows appear only for events Project catalogued.
