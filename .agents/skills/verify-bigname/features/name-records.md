# Name records

`GET /v1/names/{name}/records` returns the name's resolver and one answer per record key: `addr:<coin type>`, `text:<key>`, `contenthash` or `avatar`. Each answer has a `status` and, when `ok`, a `value`. Without `keys` it answers the keys the indexed record inventory lists.

Proven digest: cf0285ae7932aa41514c69497e4c45353462e5fc6ffb228a1157f9fbaf0263d4

Covers:
- apps/api/src/v2/name_records
- apps/api/src/v2/name_records_inventory.rs
- apps/api/src/v2/name_records_inventory
- apps/api/src/v2/name_record/values.rs
- apps/api/src/v2/support/resolution_verified.rs
- apps/api/src/v2/support/resolution_lookup.rs
- apps/api/src/v2/support/query_parsing.rs
- apps/api/src/v2/support/alias_paths.rs
- apps/api/src/v2/support/registry_read.rs
- apps/api/src/v2/support/record_json.rs
- apps/api/src/v2/support/label_heal.rs
- apps/api/src/v2/cache_headers.rs
- apps/api/src/v2/router.rs
- apps/api/src/v2/history.rs
- crates/domain/src/resolver_read.rs
- crates/storage/src/families/records
- crates/storage/src/families/name
- crates/storage/src/families/control/lifecycle
- crates/lookup/src/engine.rs
- crates/lookup/src/store
- crates/lookup/src/store.rs
- crates/project/src/families/records.rs
- crates/project/src/families/resolver.rs
- crates/project/src/families/classification.rs
- crates/project/src/families/classification
- crates/project/src/families/identity.rs
- crates/project/src/families/lifecycle.rs

Routes:
- GET /v1/names/{name}/records

Not driven:
- `records-verified`: the seeds' local [deployment profile](../../../../docs/glossary.md#deployment-profile)s declare no execution entrypoint, so verified reads answer `unsupported`.

## Sub-features

- `records-no-resolver` answers a name with no resolver with `resolver` null and `records` `{}`.
- `records-values` answers requested keys with the indexed values.
- `records-text` answers a text key.
- `records-default-keys` answers the inventory's keys when `keys` is omitted.
- `records-inventory` returns the inventory and `records` `{}` with `values=false`.
- `records-unset-key` answers a key the resolver never set with a status other than `ok` and no value.
- `records-after-change` stops serving the old resolver's values after the resolver changes or the records are cleared.
- `records-verified` reads the values from the chain the rows came from, with `source=verified`.

## How to get to it (user POV)

- `GET /v1/names/{name}/records`, with optional `keys`, `values`, `include=inventory`, `source`, `finality` and `at` (`docs/api-v1-routes.md` "GET /v1/names/{name}/records").

## Driving it with verify-bigname

Preconditions:

- `doctor "$RUN"` passes.
- The first step uses seed `ensv2-normal`, its `live` database. The rest use seed `ensv1-records`, entry `[1]`, and the last step entry `[2]`. Switch with `api-down "$RUN"` and `api-up "$RUN" <database>`.

- **No resolver.** On `ensv2-normal`: `get "$RUN" name-records/sale-none '/v1/names/sale.eth/records'`. HTTP 200. `.data.resolver` is null and `.data.records` is `{}`.
- **Values.** On `ensv1-records` `[1]`: `get "$RUN" name-records/records-values '/v1/names/records.eth/records?keys=addr:0,contenthash'`. HTTP 200. `.data.resolver.address` is set. `.data.records["addr:0"].status` is `ok` and its value is `0xdeadbeef`. `.data.records.contenthash.status` is `ok` and its value carries the bytes `e30101701220`.
- **Text.** `get "$RUN" name-records/clearable-text '/v1/names/clearable.eth/records?keys=text:com.twitter'`. HTTP 200. `.data.records["text:com.twitter"].status` is `ok` and `.value` is `before-clear`.
- **Default keys.** `get "$RUN" name-records/records-default '/v1/names/records.eth/records'`. HTTP 200. `.data.records` has the keys `addr:0`, `addr:2147483648` and `contenthash`.
- **Inventory.** `get "$RUN" name-records/records-inventory '/v1/names/records.eth/records?values=false'`. HTTP 200. `.data.records` is `{}` and `.data.inventory` is present.
- **Unset key.** `get "$RUN" name-records/records-unset '/v1/names/records.eth/records?keys=text:never.set'`. HTTP 200. `.data.records["text:never.set"].status` is not `ok` and the answer has no `value`.
- **After change.** On `ensv1-records` `[2]`: `get "$RUN" name-records/records-after '/v1/names/records.eth/records?keys=addr:0,contenthash'` and `get "$RUN" name-records/clearable-after '/v1/names/clearable.eth/records?keys=text:com.twitter'`. Both HTTP 200. No answer has status `ok`. `.data.resolver.address` for `records.eth` differs from the one in the Values step.

- **Verified.** Needs seed `ensv1-records` run with `exec "$RUN" --keep-chain <seed label>`. The kept chain is at the state of entry `[2]`, so serve entry `[2]`: `api-up "$RUN" <entry [2]> --anvil ethereum-mainnet`. `get "$RUN" name-records/clearable-verified '/v1/names/clearable.eth/records?keys=text:com.twitter&source=verified'` and `get "$RUN" name-records/records-verified '/v1/names/records.eth/records?keys=addr:0&source=verified'`. HTTP 200. Each answer's status agrees with the indexed answer from entry `[2]`. Any `failed` or `unsupported` status is a finding: record the reason.

## Gotchas

- On the current seeds both verified reads answer `unsupported` with `verified_records_not_supported`, and `GET /v1/namespaces/ens` reports `execution_entrypoint_not_declared`. The seeds' generated local [deployment profile](../../../../docs/glossary.md#deployment-profile)s declare no execution entrypoint. The step is listed under `Not driven:`. Record the answers, and do not count the step as proven.
- `--keep-chain` keeps the chain at its final block. Verified reads pin the publication block, so only the database whose head matches the kept chain (entry `[2]`) is a fair comparison.

- In `ensv1-records` the test, not the runner's Ingest, writes the chain's blocks, receipts and logs. The phase runner interprets and projects them.
- No end-to-end test reads record values through the production API. A failure here is a finding, not a seed problem.
- `ensv2-normal` has no resolver on any name. The local ENSv2 deployment profile declares no resolver implementation, so ENSv2 record values are `unsupported` with `resolver_implementation_unknown`.
- `addr:60` is not stored. Requesting it may return a value derived from `addr:2147483648` (ENSIP-19). Do not use it as the values proof.
- Answers serialize in byte order of the key. Compare by key, not by position.
