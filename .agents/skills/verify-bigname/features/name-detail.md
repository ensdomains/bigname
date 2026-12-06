# Name detail

`GET /v1/names/{name}` returns one name's current owner, registration status, expiry and resolver from the indexed rows. It answers `304` to a matching cache validator, `404` for a name bigname does not hold and `400` for bad input.

Proven digest: 5324f10272f5b2932fe6974e21c953ad5ba9ac2464eda4f27df6ce2f4e8415ca

Covers:
- apps/api/src/v2/name_record.rs
- apps/api/src/v2/name_record
- apps/api/src/v2/cache_headers.rs
- apps/api/src/v2/router.rs
- apps/api/src/v2/strict_query.rs
- apps/api/src/v2/support/records.rs
- apps/api/src/v2/support/alias_paths.rs
- apps/api/src/v2/support/snapshots.rs
- apps/api/src/v2/support/registry_read.rs
- apps/api/src/v2/support/label_heal.rs
- apps/api/src/v2/history.rs
- apps/api/src/v2/snapshots.rs
- apps/api/src/v2/collection_snapshot.rs
- crates/storage/src/name_current/snapshot.rs
- crates/storage/src/families/name
- crates/storage/src/families/control
- crates/storage/src/public_name_fields
- crates/storage/src/families/alias_path.rs
- crates/storage/src/snapshot_selection
- crates/storage/src/children/reads.rs
- crates/storage/src/families/topology/listing_page.rs
- crates/project/src/families/identity.rs
- crates/project/src/families/lifecycle.rs
- crates/project/src/families/registry.rs
- crates/project/src/families/ens_v2_registry.rs
- crates/project/src/families/derived/children.rs

Routes:
- GET /v1/names/{name}

## Sub-features

- `name-active` serves a registered `.eth` name with its owner and status.
- `name-child` serves a name registered in a child registry.
- `name-counts` adds the subname count with `include=counts`.
- `name-not-modified` answers `304` with no body to `If-None-Match: *`.
- `name-absent` answers `404 not_found` for an unregistered name.
- `name-bad-param` answers `400 invalid_input` for an unknown query parameter.

## How to get to it (user POV)

- `GET /v1/names/{name}`, with optional `namespace`, `finality`, `source`, `include` and `at` (`docs/api-v1-routes.md` "GET /v1/names/{name}").
- The `If-None-Match` request header on an indexed read.

## Driving it with verify-bigname

Preconditions:

- Seed `ensv2-normal`. The API serves its normal-intake database: the entry whose `live` row has a block number.
- `doctor "$RUN"` passes.

- **Active name.** `get "$RUN" name-detail/sale '/v1/names/sale.eth?namespace=ens&finality=latest&source=indexed'`. HTTP 200. `.data.name` is `sale.eth`, `.data.status` is `active`, `.data.owner` is `0x3c44cdddb6a900fa2b585dd299e03d12fa4293bc`. `.meta.as_of_token` is present and the headers carry `ETag` and `Cache-Control`.
- **Other owner.** `get "$RUN" name-detail/batchsaleone '/v1/names/batchsaleone.eth'`. HTTP 200. `.data.owner` is `0x90f79bf6eb2c4f870365e785982e1f101e93b906`.
- **Child registry name.** `get "$RUN" name-detail/leaf '/v1/names/leaf.trusted.eth'`. HTTP 200. `.data.status` is `active` and `.data.owner` is `0x3c44cdddb6a900fa2b585dd299e03d12fa4293bc`.
- **Counts.** `get "$RUN" name-detail/trusted-counts '/v1/names/trusted.eth?include=counts'`. HTTP 200. `.data.subname_count` is at least 1.
- **Not modified.** `get "$RUN" name-detail/sale-304 '/v1/names/sale.eth?source=indexed' -H 'If-None-Match: *'`. HTTP 304. The body file is empty. The headers carry `ETag` and `Cache-Control`.
- **Absent.** `get "$RUN" name-detail/absent '/v1/names/neverregistered.eth'`. HTTP 404. `.error.code` is `not_found`.
- **Bad parameter.** `get "$RUN" name-detail/bad-param '/v1/names/sale.eth?bogus=1'`. HTTP 400. `.error.code` is `invalid_input`.

## Gotchas

- The owners come from Anvil's default accounts. A different Anvil mnemonic changes them.
- The namespace is inferred from `.eth` when `namespace` is omitted.
- No name in this seed has a resolver, so `.data.resolver` is null or absent. Use the `ensv1-records` seed for a resolver.
- A `409 stale` means the stored publication trails the stored head by more than the API's one-block default. Report it. Do not raise `--publication-lag-tolerance-blocks`.
- A name request may insert label candidates into `bigname_phase.ens_names` (AGENTS.md "Boundaries"). That is not a serving change.
