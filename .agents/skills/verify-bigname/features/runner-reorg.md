# Runner reorg

When the chain reorganizes, `phase-runner rewind` marks the losing blocks orphaned, keeps their raw facts as an audit trail, and the stamped redo derives the winning branch. This feature proves the API serves the winning branch after the repair, exactly as a clean derivation of the same chain does.

Proven digest: cdc704281696eea87cf148e62d00252a4d06c25bcb2cbcaf0ba3a14d647255fb

Covers:
- apps/phase-runner/src
- migrations
- crates/ingest/src
- crates/interpret/src
- crates/project/src
- crates/storage/src
- crates/adapters/src
- crates/manifests/src
- crates/domain/src
- tests/e2e/src/harness
- crates/content-hash/src
- apps/api/src/v2/name_record.rs

Not driven:
- `reorg-winning-served`: the seed's reorg runs on the test chain `ethereum-e2e-reorg`, which no served namespace reads.

## Sub-features

- `reorg-orphaned-lineage` keeps the losing blocks as orphaned lineage.
- `reorg-equals-control` derives the same normalized events as a database built from the winning chain alone.
- `reorg-winning-served` serves the winning branch over HTTP. Not driven: see Gotchas.

## How to get to it (user POV)

- `phase-runner rewind` at the stored common ancestor, then the stamped Interpret and Project redo (`docs/chain-intake.md`).
- In this skill the reorg runs inside seed `reorg`. Anvil reverts to a snapshot (`evm_revert`) to make the competing branch.

## Driving it with verify-bigname

Preconditions:

- Seed `reorg` has run and its log has `test result: ok. 1 passed`.
- `kept "$RUN" seed-reorg` lists two databases on chain `ethereum-e2e-reorg`. The reorged one has `lineage ... orphaned` rows. The control has none.

- **Orphaned lineage.** In the `kept` output, the reorged database has at least one `orphaned` lineage row. The control has none.
- **Equal derivation.** In the `kept` output, both databases have the same `normalized_events` count and the same Interpret and Project block.
- **Winning served.** `api-up "$RUN" <reorged database>`, then `get "$RUN" runner-reorg/reorged-name '/v1/names/perturb.eth'`. Expect HTTP 200 with the winning resolver. On the current seed it answers `409 conflict`. Record the body and the API log line naming the chain. The step is listed under `Not driven:`, so do not count it as proven.

## Gotchas

- The seed's chain id `ethereum-e2e-reorg` exists for tests. The API's `ens` namespace reads `ethereum-mainnet`, so name routes answer `409 conflict` with the log line `chain ethereum-mainnet has no stored schema-v2 head`. The repair is proven only through `kept` until a reorg seed runs on `ethereum-mainnet`.
- The API never saw the losing branch. Its state before the repair is proven only by the seed test's own assertions in the seed log.
