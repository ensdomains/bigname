# Permissions

`GET /v1/permissions` lists current role grants: who holds which powers on a name, a registration or an ENSv2 registry, and why.

Proven digest: be8d8e19a35f3f64127e57fe035112135437fef891dcfbf47b39e265b4369110

Covers:
- apps/api/src/v2/permissions.rs
- apps/api/src/v2/permissions
- apps/api/src/v2/permission_values.rs
- apps/api/src/v2/permission_values
- apps/api/src/v2/permission_support.rs
- apps/api/src/v2/collection_snapshot.rs
- apps/api/src/v2/name_record.rs
- apps/api/src/v2/support/records.rs
- apps/api/src/v2/params.rs
- apps/api/src/v2/error.rs
- crates/storage/src/permissions.rs
- crates/storage/src/permissions
- crates/storage/src/families/control
- crates/storage/src/families/name
- crates/storage/src/name_current.rs
- crates/storage/src/registries/root.rs
- crates/storage/src/public_name_fields/registration.rs
- crates/project/src/families/permissions.rs
- crates/project/src/families/wrapper.rs
- crates/project/src/families/registry.rs
- crates/project/src/families/ens_v2_registry.rs
- crates/project/src/families/lifecycle.rs
- crates/domain/src/normalization.rs

Routes:
- GET /v1/permissions

## Sub-features

- `permissions-by-name` lists the grants on a name.
- `permissions-by-address` lists the grants an address holds.
- `permissions-anchor-required` answers `400 invalid_input` with no anchor.

## How to get to it (user POV)

- `GET /v1/permissions` with at least one of `name`, `registration_id`, `address` or `registry` (`docs/api-v1-routes.md` "GET /v1/permissions").

## Driving it with verify-bigname

Preconditions:

- Seed `ensv2-normal`. The API serves its normal-intake database: the entry whose `live` row has a block number.
- `doctor "$RUN"` passes.

- **By name.** `get "$RUN" permissions/sale '/v1/permissions?name=sale.eth&namespace=ens'`. HTTP 200. Every row's `name` is `sale.eth`. Record the rows' `address` and `powers`.
- **By address.** `get "$RUN" permissions/carol '/v1/permissions?address=0x90f79bf6eb2c4f870365e785982e1f101e93b906&namespace=ens'`. HTTP 200. Every row's `address` is `0x90f79bf6eb2c4f870365e785982e1f101e93b906`.
- **Anchor required.** `get "$RUN" permissions/no-anchor '/v1/permissions?namespace=ens'`. HTTP 400. `.error.code` is `invalid_input`.

## Gotchas

- The scenario grants Carol root registrar roles on the `.eth` registry. Use `registry=11155111:<registry address>` to list registry grants. The registry address is `.data.subregistry.address` of a second-level name's parent, read from `registries.md`.
- An empty list is a valid answer when the scenario granted no role. Report the body. Do not count it as proof of grants.
