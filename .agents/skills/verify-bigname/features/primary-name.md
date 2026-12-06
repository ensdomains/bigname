# Primary name

`GET /v1/addresses/{address}/primary-name` returns an address's primary name for a namespace and coin type: the reverse claim bigname indexed, and, when a provider is configured, the answer read from the chain.

Proven digest: 078778369a77a6400675f9b374f6574ab62795cc6e16fb42ecf1ed7c186d0991

Covers:
- apps/api/src/v2/primary_name.rs
- apps/api/src/v2/support/primary_name_lookup.rs
- apps/api/src/v2/support/primary_name_live.rs
- apps/api/src/v2/support/primary_name_claim_gate.rs
- apps/api/src/v2/support/primary_name_response.rs
- apps/api/src/v2/support/primary_name_types.rs
- apps/api/src/v2/support/query_parsing.rs
- crates/lookup/src/engine.rs
- crates/lookup/src/primary_name.rs
- crates/lookup/src/store.rs
- crates/lookup/src/store
- crates/lookup/src/call.rs
- crates/lookup/src/abi.rs
- crates/lookup/src/ccip.rs
- crates/lookup/src/ccip
- crates/lookup/src/rpc.rs
- crates/lookup/src/lib.rs
- crates/lookup/src/reverse_names.rs
- crates/storage/src/primary_name.rs
- crates/storage/src/primary_name
- crates/storage/src/families/records/primary.rs
- crates/storage/src/families/records/reverse.rs
- crates/storage/src/families/name
- crates/project/src/families/reverse.rs
- crates/project/src/families/hydrate/reverse.rs
- crates/project/src/families/hydrate/reverse.sql
- crates/project/src/families/hydrate/reverse_keys.sql
- crates/domain/src/normalization.rs

Routes:
- GET /v1/addresses/{address}/primary-name

Not driven:
- `primary-verified`: the seed's local [deployment profile](../../../../docs/glossary.md#deployment-profile) declares no execution entrypoint, so verified reads answer `unsupported`.

## Sub-features

- `primary-ens` returns the ENS primary name for coin type 60.
- `primary-basenames` returns the Basenames primary name for Base's coin type.
- `primary-none` returns no name for an address with no reverse claim.
- `primary-verified` reads the chain the rows came from, with `source=verified`.

## How to get to it (user POV)

- `GET /v1/addresses/{address}/primary-name` with optional `namespace`, `coin_type`, `source` (`docs/api-v1-routes.md` "GET /v1/addresses/{address}/primary-name").

## Driving it with verify-bigname

Preconditions:

- Seed `cross-protocol`, run with `exec "$RUN" --keep-chain <seed label>`. Use its composed database: the `kept` entry with phase rows for both chains. The other two entries are single-chain baselines.
- Indexed steps: `api-up "$RUN" <database>`.
- Verified step: `api-up "$RUN" <database> --anvil ethereum-mainnet --anvil base-mainnet`.
- `doctor "$RUN"` passes.

- **ENS.** `get "$RUN" primary-name/ens '/v1/addresses/0x70997970c51812dc3a010c7d01b50e0d17dc79c8/primary-name?namespace=ens&coin_type=60&source=indexed'`. HTTP 200. An answer in `.data.answers` has `source` `indexed`, `status` `ok` and `name` `alice.eth`.
- **Basenames.** `get "$RUN" primary-name/basenames '/v1/addresses/0x70997970c51812dc3a010c7d01b50e0d17dc79c8/primary-name?namespace=basenames&coin_type=2147492101&source=indexed'`. HTTP 200. The indexed answer's `name` is `alicebase.base.eth`.
- **None.** `get "$RUN" primary-name/none '/v1/addresses/0x000000000000000000000000000000000000dead/primary-name?namespace=ens&coin_type=60&source=indexed'`. HTTP 200. No answer has `status` `ok`.
- **Verified.** With the kept chains: `get "$RUN" primary-name/ens-verified '/v1/addresses/0x70997970c51812dc3a010c7d01b50e0d17dc79c8/primary-name?namespace=ens&coin_type=60&source=verified'`. HTTP 200. The verified answer's `status` is `ok` with `name` `alice.eth`. Any other status is a finding: record `failure_reason` or `unsupported_reason`.

## Gotchas

- On the current seed the Verified step answers `unsupported` with `exact_name_authority_not_verifiable`, and `GET /v1/namespaces/ens` reports `execution_entrypoint_not_declared`. The seed's generated local [deployment profile](../../../../docs/glossary.md#deployment-profile) declares no execution entrypoint. The step is listed under `Not driven:`. Record the answers, and do not count the step as proven.
- `--anvil` works only while the chain from `--keep-chain` still runs. `kept` lists the kept chains.
- The ENS name lives on chain 1 and the Base name on chain 8453. Each needs its own `--anvil`.
- Base's primary coin type is `0x80000000 | 8453`, which is `2147492101`.
