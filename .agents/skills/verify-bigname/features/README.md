# bigname verification map

This directory is the maintained list of what the `verify-bigname` skill proves. Read this index before driving the API. Then use the matching feature file as the recipe.

## Baseline preconditions

- Launch follows `../SKILL.md` "Launch": a run from `init`, its PostgreSQL from `db-up`, the three builds, the seed the feature names, and the API from `api-up` on the database the feature names.
- `doctor "$RUN"` passes.
- Never drive an API or database this run did not start.

## Seeds

Each seed is one end-to-end scenario run with `exec "$RUN" --keep-chain <seed label>`. Anvil account 1 is `0x70997970c51812dc3a010c7d01b50e0d17dc79c8`, account 2 is `0x3c44cdddb6a900fa2b585dd299e03d12fa4293bc`, account 3 is `0x90f79bf6eb2c4f870365e785982e1f101e93b906`.

| Seed label | Scenario | Chain | What it holds |
| --- | --- | --- | --- |
| `ensv2-normal` | `scenarios::ens_v2_lifecycle::reserved_labels_foreign_registrar_and_token_sale` | `ethereum-sepolia` | The runner's supervised `run` from Anvil over JSON-RPC through Live. Use the kept database whose `live` row has a block number. `sale.eth` and `leaf.trusted.eth` owned by account 2. `batchsaleone.eth`, `batchsaletwo.eth`, `foreign.eth` owned by account 3. No resolvers. |
| `ensv1-records` | `scenarios::resolver_records::records_route_values_and_version_boundaries_follow_current_resolver` | `ethereum-mainnet` | Raw facts written by the test, then `phase-runner redo`. Entry `[1]`: `records.eth` (`addr:0` `0xdeadbeef`, `addr:2147483648` the owner, `contenthash` `0xe30101701220`) and `clearable.eth` (`text:com.twitter` `before-clear`), both owned by account 1. Entry `[2]`: the same names after a resolver change and `clearRecords`. |
| `cross-protocol` | `scenarios::cross_protocol::composed_mainnet_profile_serves_both_protocols_without_leakage` | `ethereum-mainnet`, `base-mainnet` | Use the composed database, the entry with phase rows for both chains. It holds `alice.eth` with its reverse record, and the Basename `alicebase.base.eth` with its Base reverse record, both for account 1. The other two entries are single-chain baselines. |
| `reorg` | `scenarios::perturbations::rich_chain_live_reorg_converges_to_winning_branch` | `ethereum-e2e-reorg` | `perturb.eth` after a reorg, its rewind and the stamped redo, plus a control database built from the winning chain alone. |
| `resume` | `scenarios::ens_v2_lifecycle::a_replaced_subregistry_stops_serving_its_old_child` | `ethereum-sepolia` | `[1]` the first state, `[2]` the runner resumed on one database across a registry change, `[3]` a full derivation of the final chain. |

## Driving conventions

- Send every request with `get` or `post`. Keep the step names in the feature files, so the evidence paths match.
- Quote paths and bodies in single quotes. Treat every path, name and address as literal.
- Addresses in responses are lowercase hex.
- Run the steps of one feature in order. Steps that stop a service come last.

## Proof and skip reporting

- A step is proven by its saved `.request`, `.headers` and `.body` and by the fields the step names.
- Record the seed and the kept database with every result. The `.request` file carries the database and the chain provider mode.
- Report a failed step with its command, status and body. Do not weaken the step.
- Report a step that could not run with the unmet precondition.

## Feature entry contract

Each feature file starts with an H1 title and one paragraph on the user-visible behavior. Then come the blocks that `scripts/check-verify-map` reads:

- `Proven digest: <64-hex digest>`, or `Proven digest: none`: the digest of the covered code at the last pass that drove the feature. Only `$maintain-verify-bigname` writes it.
- `Covers:` followed by a list of code paths, files or directories, whose code decides the feature's answers: handlers, the readers they call, and the projection or lookup code behind them. No docs. The digest skips test files (`tests.rs`, `*_test.rs`, `*_tests.rs`, `*test_hooks.rs`, and `tests/` folders under `src/`).
- `Routes:` followed by the `docs/api-v1-routes.md` route headings the feature drives, without backticks. Optional for runner features.
- `Not driven:` followed by each sub-feature the seeds cannot reach, with the missing precondition. The check reports such a feature as partly proven, never as proven.

It then has exactly four H2 sections in this order.

1. `Sub-features` lists short IDs with one line for each behavior.
2. `How to get to it (user POV)` lists every user entry point.
3. `Driving it with verify-bigname` starts with `Preconditions:` and pairs each action with an exact command and the observable result.
4. `Gotchas` lists traps that waste or invalidate a run.

## Features: API route families

- [Lookup](./lookup.md): `POST /v1/lookup`, seed `ensv2-normal`.
- [Names collection](./names-collection.md): `GET /v1/names`, seed `ensv2-normal`.
- [Name detail](./name-detail.md): `GET /v1/names/{name}`, seed `ensv2-normal`.
- [Name records](./name-records.md): `GET /v1/names/{name}/records`, indexed and verified, seeds `ensv2-normal` and `ensv1-records`.
- [Subnames](./subnames.md): `GET /v1/names/{name}/subnames`, seed `ensv2-normal`.
- [Name history](./name-history.md): `GET /v1/names/{name}/history`, seed `ensv1-records`.
- [Permissions](./permissions.md): `GET /v1/permissions`, seed `ensv2-normal`.
- [Address names](./address-names.md): `GET /v1/addresses/{address}/names`, seed `ensv2-normal`.
- [Primary name](./primary-name.md): `GET /v1/addresses/{address}/primary-name`, indexed and verified, ENS and Basenames, seed `cross-protocol`.
- [Address history](./address-history.md): `GET /v1/addresses/{address}/history`, seed `ensv2-normal`.
- [Search](./search.md): `GET /v1/search`, seed `ensv2-normal`.
- [Events](./events.md): `GET /v1/events`, seed `ensv1-records`.
- [Resolvers](./resolvers.md): `GET /v1/resolvers/{chain_id}/{address}` with `/records` and `/links`, seed `ensv1-records`.
- [Registries](./registries.md): `GET /v1/registries/{chain_id}/{address}` and `/labels`, seed `ensv2-normal`.
- [Namespaces](./namespaces.md): `GET /v1/namespaces/{namespace}`, seed `cross-protocol`.
- [Diagnostics](./diagnostics.md): the six `GET /v1/diagnostics/...` routes, seed `ensv1-records`.
- [Health and status](./health-and-status.md): `GET /healthz`, `GET /v1/status`, `GET /openapi.json`, any seed.

## Features: phase runner

- [Runner pass](./runner-pass.md): one supervised run from an empty database through Live, seed `ensv2-normal`.
- [Runner redo](./runner-redo.md): Interpret and Project redo over stored raw facts, seed `ensv1-records`.
- [Runner resume](./runner-resume.md): a runner restarted on its own database matches a full derivation, seed `resume`.
- [Runner reorg](./runner-reorg.md): rewind and stamped redo after a reorg, compared with a clean derivation through stored state, seed `reorg`.

## Features: real chain

- [Real chain](./real-chain.md): field comparison with `https://api.bigname.sh`, and an optional caller-supplied provider.

## Not yet covered

Each item is a behavior no seed reaches, and the precondition it lacks.

- Verified reads (`source=verified` on records and primary names) and the verified namespace capabilities: the seeds' generated local [deployment profiles](../../../../docs/glossary.md#deployment-profile) declare no execution entrypoint, so these answer `unsupported` even with `--anvil`. The local profile adds the ENS execution family when its targets include `universal_resolver` (`tests/e2e/src/harness/manifests.rs:124`). No seed deploys a `UniversalResolver` on Anvil.
- The API serving a reorged chain: the `reorg` seed runs on the test chain `ethereum-e2e-reorg`, which the `ens` namespace does not read.
- `GET /v1/resolvers?role_holder=` and `GET /v1/resolvers/{chain_id}/{address}/roles`: no seed in the table holds an ENSv2 `PermissionedResolver` with role grants.
- ENSv2 record values: the local ENSv2 deployment profile declares no resolver implementation, so values answer `unsupported` with `resolver_implementation_unknown`.
- CCIP-Read and offchain names: the end-to-end suite has no local gateway, and its `ENSV1Resolver` gets a zero gateway address.
- Real chain data indexed by this build: no seed indexes a real chain. `real-chain.md` lists what is covered.
- Base reorgs: no seed in the table reorgs Base.
