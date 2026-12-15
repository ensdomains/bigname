# Real chain

Two optional modes reach beyond the local chain. The comparison mode sends one request to the local API and to the public production API, and compares the fields each answer carries. The provider mode starts the API on an empty schema with a provider the caller supplies, so status and namespace capabilities run against the real chain.

Proven digest: 0ec21091ebb1b8e78dd61e2f7edc0c73a20dd594248072c9050c564c4f564f34

Covers:
- apps/api/src/cli.rs
- apps/api/src/main.rs
- apps/api/src/startup_preflight.rs
- apps/api/src/state.rs
- crates/lookup/src/rpc.rs
- crates/lookup/src/rpc_chain_check.rs
- apps/api/src/v2/support/status_freshness.rs
- apps/api/src/v2/status.rs
- apps/api/src/v2/namespaces/verified.rs
- crates/lookup/src/store/routes.rs

Not driven:
- `provider-status`: needs `VERIFY_BIGNAME_CHAIN_RPC_URLS` supplied by a person in the environment.

## Sub-features

- `compare-shape` reports the fields only one side carries for the same route.
- `compare-error-shape` compares the error envelope for a missing name.
- `provider-status` reports the real network head in `/v1/status` with the caller's provider.
- `provider-skip` does nothing when no provider is supplied.

## How to get to it (user POV)

- The public API at `https://api.bigname.sh`, read only.
- `BIGNAME_API_CHAIN_RPC_URLS` on the API (`docs/development.md` "Live API execution configuration").

## Driving it with verify-bigname

Preconditions:

- Comparison: any seed, API up. The machine can reach `https://api.bigname.sh`.
- Provider: a run with `db-up`, `bare-up "$RUN"`, and `VERIFY_BIGNAME_CHAIN_RPC_URLS` set by the caller as `<chain>=<url>[,<chain>=<url>]`.

- **Compare a name.** `compare "$RUN" real-chain/name '/v1/names/sale.eth' '/v1/names/vitalik.eth'`. Both HTTP 200. The output lists fields only one side carries. Each listed field is a difference between this build and the released one, or between the two names' data. Report the list.
- **Compare a records read.** `compare "$RUN" real-chain/records '/v1/names/records.eth/records?keys=addr:0,contenthash' '/v1/names/vitalik.eth/records?keys=addr:60,contenthash'` on seed `ensv1-records`. Report the field differences.
- **Compare an error.** `compare "$RUN" real-chain/missing '/v1/names/neverregistered.eth' '/v1/names/neverregistered-verify-bigname.eth'`. Both HTTP 404. The field lists are equal.
- **Provider status.** `api-up "$RUN" verify_bare --provider-env`. `get "$RUN" real-chain/status '/v1/status'` and `get "$RUN" real-chain/namespace '/v1/namespaces/ens'`. The status body reports a `network_block` for each supplied chain. `api-down "$RUN"`. `$RUN/evidence/api-verify_bare.log` holds no provider address: each is `<redacted-url>`.
- **Provider skip.** Without `VERIFY_BIGNAME_CHAIN_RPC_URLS`, `api-up "$RUN" verify_bare --provider-env` prints `skipped` and starts nothing.

## Gotchas

- The public API runs released code on real chain data. The local API runs this work tree on local data. A comparison shows field shape and released behaviour, never whether this change is correct.
- `compare` stores both bodies under `$RUN/evidence/compare/`. The public body is real data from a public service.
- The provider mode refuses a database indexed from Anvil. `verify_bare` holds no chain head, so name routes answer `409 conflict` there. A real-chain seed needs a bounded `phase-runner redo --phase all` with a `--source` descriptor that names an environment variable, as in `docs/development.md` "Stage B phase runner". It is not built.
- Never print `VERIFY_BIGNAME_CHAIN_RPC_URLS`, and never pass it on a command line. Set it in the environment before the command.
