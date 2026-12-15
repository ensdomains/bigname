# Name history

`GET /v1/names/{name}/history` lists the events that changed a name, newest or oldest first: registration, transfers, resolver and record changes.

Proven digest: 7c5839f24cb9fb05e3ff151ef3ac761f63edf27cae68a69f41a4ef0a378fa9b7

Covers:
- apps/api/src/v2/history.rs
- apps/api/src/v2/history
- apps/api/src/v2/history_context.rs
- apps/api/src/v2/history_filters.rs
- apps/api/src/v2/event_data.rs
- apps/api/src/v2/vocab
- apps/api/src/v2/params.rs
- apps/api/src/v2/collection_snapshot.rs
- apps/api/src/v2/support/records.rs
- apps/api/src/v2/error.rs
- crates/storage/src/history.rs
- crates/storage/src/history
- crates/storage/src/name_current.rs
- crates/storage/src/families/name
- crates/project/src/families/compose.rs
- crates/project/src/families/identity.rs
- crates/project/src/families/identity
- crates/project/src/families/lifecycle.rs
- crates/interpret/src/write/normalized.rs
- crates/adapters/src/schema_v2
- crates/domain/src/normalization.rs

Routes:
- GET /v1/names/{name}/history

## Sub-features

- `history-records` lists the record and resolver changes of a name.
- `history-registration` lists the registration events of an ENSv2 name.
- `history-type-filter` keeps only the requested event types.
- `history-absent` answers `404 not_found` for an unregistered name.

## How to get to it (user POV)

- `GET /v1/names/{name}/history` with optional `type`, `exclude_type`, `from_block`, `to_block`, `include`, `cursor`, `page_size` (`docs/api-v1-routes.md` "GET /v1/names/{name}/history" and "History collection filters").

## Driving it with verify-bigname

Preconditions:

- `doctor "$RUN"` passes.
- The first three steps use seed `ensv1-records`, entry `[1]`. The last uses either seed.

- **Record changes.** `get "$RUN" name-history/records '/v1/names/records.eth/history?namespace=ens'`. HTTP 200. `.data` is not empty. Its `kind` or `type` values include a resolver change and record changes. Each row has `block_number`, `transaction_hash` and `log_index`.
- **Registration.** `get "$RUN" name-history/clearable '/v1/names/clearable.eth/history?namespace=ens'`. HTTP 200. `.data` holds the registration and the text record change.
- **Type filter.** Take one `type` value from the Record changes body. `get "$RUN" name-history/records-filtered '/v1/names/records.eth/history?namespace=ens&type=<that type>'`. HTTP 200. Every row has that `type`.
- **Absent.** `get "$RUN" name-history/absent '/v1/names/neverregistered.eth/history'`. HTTP 404. `.error.code` is `not_found`.

## Gotchas

- Friendly `type` names are listed in `docs/api-v1-routes.md` "History collection filters". Use one the body actually returned.
- History reads canonical events only. On the `reorg` seed it must not show the losing branch (`runner-reorg.md`).
