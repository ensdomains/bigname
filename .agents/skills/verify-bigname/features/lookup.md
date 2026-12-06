# Lookup

`POST /v1/lookup` resolves a batch of names, or addresses with a coin type, in one request. It answers from indexed rows only. Each input gets its own in-band `status`, so one missing name does not fail the batch.

Proven digest: f1db566c0f90b16ef5f1b77c1bcbdee66988c60c287b9d7643098f033f565531

Covers:
- apps/api/src/v2/lookup
- apps/api/src/v2/strict_query.rs
- apps/api/src/v2/error.rs
- apps/api/src/v2/support/records.rs
- apps/api/src/v2/history.rs
- apps/api/src/v2/name_record.rs
- apps/api/src/v2/name_record
- apps/api/src/v2/record_groups.rs
- crates/domain/src/normalization.rs
- crates/domain/src/resolver_read.rs
- crates/storage/src/families/lookup
- crates/storage/src/families/name
- crates/storage/src/families/control
- crates/storage/src/public_name_fields
- crates/storage/src/snapshot_selection
- crates/project/src/families/lookup
- crates/project/src/families/compose.rs
- crates/project/src/families/identity.rs
- crates/project/src/families/lifecycle.rs
- crates/project/src/families/registry.rs
- crates/project/src/families/ens_v2_registry.rs

Routes:
- POST /v1/lookup

## Sub-features

- `lookup-batch` answers a held name `ok` and an unregistered name `not_found` in one batch, in input order.
- `lookup-detail` returns full records with `profile=detail`.
- `lookup-invalid-name` answers an unnormalizable name in-band, not as an HTTP error.
- `lookup-bad-body` answers `400 invalid_input` for a body that is not a lookup request.

## How to get to it (user POV)

- `POST /v1/lookup` with a JSON body `{inputs, profile, namespace?}` (`docs/api-v1-routes.md` "POST /v1/lookup").

## Driving it with verify-bigname

Preconditions:

- Seed `ensv2-normal`. The API serves its normal-intake database: the entry whose `live` row has a block number.
- `doctor "$RUN"` passes.

- **Batch.** `post "$RUN" lookup/batch '/v1/lookup' '{"namespace":"ens","inputs":[{"id":"held","name":"sale.eth"},{"id":"missing","name":"neverregistered.eth"}]}'`. HTTP 200. `.data[0].status` is `ok` and `.data[1].status` is `not_found`.
- **Detail.** `post "$RUN" lookup/detail '/v1/lookup' '{"namespace":"ens","profile":"detail","inputs":[{"name":"sale.eth"}]}'`. HTTP 200. `.data[0].status` is `ok` and `.data[0].record` is set.
- **Invalid name.** `post "$RUN" lookup/invalid '/v1/lookup' '{"namespace":"ens","inputs":[{"name":"a..eth"}]}'`. HTTP 200. `.data[0].status` is `invalid_name`.
- **Bad body.** `post "$RUN" lookup/bad-body '/v1/lookup' '{"names":["sale.eth"]}'`. HTTP 400. `.error.code` is `invalid_input`.

## Gotchas

- Lookup reads indexed rows only. Verified reads stay on the records and primary-name routes.
- The route takes no query parameters. A query string answers `400`.
