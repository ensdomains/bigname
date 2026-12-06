# Runner pass

The phase runner (`apps/phase-runner`) ingests a chain's blocks, receipts and logs as [raw facts](../../../../docs/glossary.md#raw-facts), interprets them into [normalized events](../../../../docs/glossary.md#normalized-event), and projects those into the [projections](../../../../docs/glossary.md#projection) the API serves. Its supervised `run` keeps following the head in its Live phase. This feature proves one such pass over a local chain ends in rows the API serves, and that serving leaves them unchanged.

Proven digest: 3329d55476d80d82fe600fa48523a9450ee7adfa866f0d1b586fbe9cf1bcab47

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
- apps/api/src/v2/name_record.rs
- apps/api/src/v2/name_record
- apps/api/src/v2/status.rs
- apps/api/src/v2/status

## Sub-features

- `normal-intake` runs `phase-runner run` over JSON-RPC against a local Sepolia chain until Interpret, Project and Live reach the head.
- `phase-state` leaves Interpret, Project and Live at the same block with no error, and nonzero raw log and normalized event counts.
- `served-rows` serves the chain's names through the API, and `/v1/status` reports the projected block.
- `read-only-serving` leaves phase state and counts unchanged across the API requests.

## How to get to it (user POV)

- An operator runs `phase-runner run` with `--chain`, `--source`, `--manifests-root` and a verification database URL (`docs/development.md` "Stage B phase runner").
- In this skill the pass runs inside seed `ensv2-normal`. The shipped binary refuses a local-address deployment profile, so the scenario builds a runner for its own local deployment profile and starts it.

## Driving it with verify-bigname

Preconditions:

- Seed `ensv2-normal` has run and its log has `test result: ok. 1 passed`.
- `doctor "$RUN"` passes once the API is up.

- **Normal intake.** Read `$RUN/evidence/seed-ensv2-normal.log`. It has an `OPS producer binary` line naming the runner and the API binaries, and a `completed normal database snapshot` line. `$RUN/tmp` holds `bigname-e2e-proof-out-*-ops-normal-run-*.log` and `bigname-e2e-proof-err-*-ops-normal-run-*.log`. Quote the runner's lines for each phase reaching the head.
- **Phase state.** `kept "$RUN" seed-ensv2-normal`. The normal-intake database, whose `live` row has a block number, has `ingest`, `interpret`, `project` and `live` rows for `ethereum-sepolia` at the same block, each `ok`. `raw_logs` and `normalized_events` are above zero.
- **Served rows.** `api-up "$RUN" <that database>`. Then `get "$RUN" runner-pass/sale '/v1/names/sale.eth'`. HTTP 200 and `.data.owner` is `0x3c44cdddb6a900fa2b585dd299e03d12fa4293bc`. Then `get "$RUN" runner-pass/status '/v1/status'`. `.data.chains["11155111"].indexed_block` equals the `project` block from Phase state.
- **Read-only serving.** Copy `$RUN/evidence/kept-seed-ensv2-normal.txt` to `$RUN/evidence/kept-before-serving.txt`. Drive the other features on this database. Run `kept "$RUN" seed-ensv2-normal` again. The new `kept-seed-ensv2-normal.txt` equals `kept-before-serving.txt`.

## Gotchas

- The seed also keeps a second database, filled by the test's fixture replay. Its `live` row has no block number. It is not this pass.
- The runner stops once Live reaches the head. Nothing advances the chain afterwards. `--keep-chain` keeps it running at its final block.
- The runner's output lands in `$RUN/tmp` only because `exec` sets `TMPDIR`. A seed run without `exec` writes it to the system temporary directory and uses the shared test database.
- A name request may insert label candidates into `bigname_phase.ens_names`. The read-only check compares phase rows, raw logs and normalized events, which serving must never change.
- This pass covers a local Sepolia chain only. It does not show Mainnet intake, Base, provider faults, reorgs or verification levels.
