# Resolvers

The resolver routes describe one resolver contract: the names bound to it, its records by node, and its links and roles. `GET /v1/resolvers` lists resolvers where an address holds ENSv2 roles.

Proven digest: c9dbfaeab3e9138c4be699acbf6cce56fffcf7b13c11a19849a24c1b2b2c0c36

Covers:
- apps/api/src/v2/resolvers.rs
- apps/api/src/v2/resolvers
- apps/api/src/v2/name_record.rs
- apps/api/src/v2/name_records/build.rs
- apps/api/src/v2/name_records/keys.rs
- apps/api/src/v2/name_records_inventory.rs
- apps/api/src/v2/snapshots.rs
- apps/api/src/v2/error.rs
- apps/api/src/v2/support/query_parsing.rs
- crates/storage/src/families/topology/overview.rs
- crates/storage/src/phase_projection_reads/resolver.rs
- crates/storage/src/families/name/bound.rs
- crates/storage/src/families/name/bound_rules.rs
- crates/storage/src/families/records
- crates/project/src/families/classification.rs
- crates/project/src/families/classification
- crates/project/src/families/records.rs
- crates/project/src/families/resolver.rs
- crates/project/src/families/derived/summary.rs

Routes:
- GET /v1/resolvers
- GET /v1/resolvers/{chain_id}/{address}
- GET /v1/resolvers/{chain_id}/{address}/links and /roles
- GET /v1/resolvers/{chain_id}/{address}/records

Not driven:
- `resolvers-by-role-holder` (`GET /v1/resolvers`): no seed holds an ENSv2 `PermissionedResolver` with role grants.
- `resolver-roles` (`GET /v1/resolvers/{chain_id}/{address}/roles`): no seed holds an ENSv2 `PermissionedResolver` with role grants.

## Sub-features

- `resolver-overview` describes a resolver and the names bound to it.
- `resolver-records` lists the records a resolver holds.
- `resolver-links` lists the names that point at a resolver.
- `resolver-unknown` answers `404 not_found` for an address that is not a resolver.
- `resolver-roles` lists the role grants on a resolver. Not driven.
- `resolvers-by-role-holder` lists resolvers where an address holds roles. Not driven.

## How to get to it (user POV)

- `GET /v1/resolvers/{chain_id}/{address}`, `GET /v1/resolvers/{chain_id}/{address}/records`, `GET /v1/resolvers/{chain_id}/{address}/links` and `GET /v1/resolvers/{chain_id}/{address}/roles` (`docs/api-v1-routes.md` "GET /v1/resolvers/{chain_id}/{address}" and the sections after it).
- `GET /v1/resolvers?role_holder=<address>` (`docs/api-v1-routes.md` "GET /v1/resolvers").

## Driving it with verify-bigname

Preconditions:

- Seed `ensv1-records`, entry `[1]`.
- `doctor "$RUN"` passes.
- The resolver address is `.data.resolver.address` from `get "$RUN" resolvers/name '/v1/names/records.eth/records'`. Call it `R` below.

- **Overview.** `get "$RUN" resolvers/overview '/v1/resolvers/1/R'`. HTTP 200. `.data.address` is `R`, `.data.chain_id` is 1, and `[.data.bound_names.data[].name]` contains `records.eth` and `clearable.eth`.
- **Records.** `get "$RUN" resolvers/records '/v1/resolvers/1/R/records?name=records.eth&keys=addr:0'`. HTTP 200. The `addr:0` answer is `ok` with value `0xdeadbeef`.
- **Records need a name.** `get "$RUN" resolvers/records-no-name '/v1/resolvers/1/R/records'`. HTTP 400. `.error.code` is `invalid_input`.
- **Links.** `get "$RUN" resolvers/links '/v1/resolvers/1/R/links'`. HTTP 200. `.data` is `[]` and `.meta.unsupported_reason` is `record_links_not_applicable`: an ENSv1 public resolver has no record links.
- **Unknown.** `get "$RUN" resolvers/unknown '/v1/resolvers/1/0x000000000000000000000000000000000000dead'`. HTTP 404. `.error.code` is `not_found`.

## Gotchas

- `chain_id` is numeric: 1 for this seed's chain.
- Replace `R` with the address itself in the path. Keep it lowercase.
- `resolver-roles` and `resolvers-by-role-holder` need an ENSv2 `PermissionedResolver` with role grants. No seed in the seed table has one.
