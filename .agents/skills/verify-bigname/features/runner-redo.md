# Runner redo

`phase-runner redo` reruns one phase over a block range: Interpret rebuilds [normalized events](../../../../docs/glossary.md#normalized-event) from stored raw facts, and Project rebuilds the [projections](../../../../docs/glossary.md#projection) from them. Operators use it after a fix that changes how events are read. This feature proves a redo over stored chain data ends in rows the API serves.

Proven digest: 522a777a33b02ae4cd25e9d999bd7e386486c8753e874686fb08cf5428686f8c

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
- crates/lookup/src
- apps/api/src/v2/name_records
- apps/api/src/v2/support
- apps/api/src/v2/status.rs
- apps/api/src/v2/status

## Sub-features

- `redo-interpret-project` runs Interpret and Project redo over the whole stored range.
- `redo-phase-state` leaves Interpret and Project at the target block with no error and no redo in progress.
- `redo-served` serves the redone rows, record values included.

## How to get to it (user POV)

- `phase-runner redo --chain <chain> --phase interpret|project --from-block <n> --to-block <n> --source <descriptor> --manifests-root <root>` (`docs/development.md` "Stage B phase runner").
- In this skill the redo runs inside seed `ensv1-records`. The test writes the chain's raw facts from Anvil first.

## Driving it with verify-bigname

Preconditions:

- Seed `ensv1-records` has run and its log has `test result: ok. 1 passed`.

- **Phase state.** `kept "$RUN" seed-ensv1-records`. Entry `[1]` has `interpret` and `project` rows for `ethereum-mainnet` at the same block, each `ok`. `raw_logs` and `normalized_events` are above zero.
- **Served.** `api-up "$RUN" <entry [1]>`. Run the Values step of `name-records.md`. `get "$RUN" runner-redo/status '/v1/status'`. `.data.chains["1"].indexed_block` equals the `project` block.

## Gotchas

- The test wrote the raw facts, not the runner's Ingest. The `ingest` row records the test's intake, and the `live` row has no block number.
- The seed log and `$RUN/tmp` keep no output from the runner commands this seed runs (`run_fixture_spines_through_targets` in `tests/e2e/src/harness/pipeline.rs`). The phase rows in Phase state are the evidence that they ran.
- Entry `[2]` is a second, separate database for the later chain state. It is not a redo of entry `[1]`.
