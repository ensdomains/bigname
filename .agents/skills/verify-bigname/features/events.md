# Events

`GET /v1/events` lists indexed events filtered by name, address, resolver, emitting contract, registration or block range.

Proven digest: be215de14bfba9d51b19b788693d7719355a9debbba6975908ab358b4ace8a5d

Covers:
- apps/api/src/v2/events.rs
- apps/api/src/v2/history.rs
- apps/api/src/v2/history_filters.rs
- apps/api/src/v2/history_context.rs
- apps/api/src/v2/event_data.rs
- apps/api/src/v2/event_data
- apps/api/src/v2/history_values.rs
- apps/api/src/v2/history_values
- apps/api/src/v2/params.rs
- apps/api/src/v2/collection_snapshot.rs
- apps/api/src/v2/support/records.rs
- apps/api/src/v2/vocab
- apps/api/src/v2/error.rs
- crates/storage/src/history.rs
- crates/storage/src/history
- crates/storage/src/name_current.rs
- crates/storage/src/families/name
- crates/interpret/src/write/normalized.rs
- crates/adapters/src/schema_v2
- crates/domain/src/normalization.rs

Routes:
- GET /v1/events

## Sub-features

- `events-by-name` lists a name's events.
- `events-by-contract` lists the events one contract emitted.
- `events-block-range` keeps events inside `from_block` and `to_block`.
- `events-at-rejected` answers `400 invalid_input` to `at`.

## How to get to it (user POV)

- `GET /v1/events` with optional `namespace`, `name`, `address`, `resolver`, `contract_address`, `registration_id`, `from_block`, `to_block`, `type`, `exclude_type` (`docs/api-v1-routes.md` "GET /v1/events").

## Driving it with verify-bigname

Preconditions:

- Seed `ensv1-records`, entry `[1]`.
- `doctor "$RUN"` passes.

- **By name.** `get "$RUN" events/records '/v1/events?name=records.eth&include=data'`. HTTP 200. `.data` is not empty and every row's `name` is `records.eth`.
- **By contract.** Take a non-null `contract_address` from a row of By name: `jq -r '[.data[].contract_address | select(. != null)][0]'`. `get "$RUN" events/contract '/v1/events?namespace=ens&contract_address=<that address>&include=data'`. HTTP 200. Every row's `contract_address` equals it, in any letter case.
- **Block range.** Take the lowest and highest `block_number` from By name. `get "$RUN" events/range '/v1/events?name=records.eth&from_block=<highest>&to_block=<highest>'`. HTTP 200. Every row's `block_number` is the highest.
- **At rejected.** `get "$RUN" events/at '/v1/events?name=records.eth&at=1'`. HTTP 400. `.error.code` is `invalid_input`.

## Gotchas

- Without `name` or `resolver`, `namespace` defaults to `ens`.
- Rows carry `contract_address` only with `include=data` (`docs/api-v1-routes.md` "History event payloads"). Without it every row's `contract_address` is null. Derived rows, such as authority and expiry rows, carry a null one even with `include=data`.
