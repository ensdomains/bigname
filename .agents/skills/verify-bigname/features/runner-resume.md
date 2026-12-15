# Runner resume

A stopped phase runner started again on the same database continues from its stored position instead of deriving the chain again. This feature proves that a resumed runner ends with the same served answers as a full derivation of the same chain, across a change that moved a name to another registry.

Proven digest: e6b17255f978534d8b8e3f2983a7e4d2444d33a451a016100bacf5b63aed2c40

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
- apps/api/src/v2/name_record

## Sub-features

- `resume-two-runs` runs the supervised runner twice on one database, with chain changes in between.
- `resume-phase-state` leaves Interpret, Project and Live at the new head with no error.
- `resume-equals-full` serves the same answers from the resumed database as from the full derivation.

## How to get to it (user POV)

- An operator stops `phase-runner run` and starts it again with the same settings (`docs/runbooks/production-docker.md`).
- In this skill both runs happen inside seed `resume`.

## Driving it with verify-bigname

Preconditions:

- Seed `resume` has run and its log has `test result: ok. 1 passed`.
- `kept "$RUN" seed-resume` lists three databases in cleanup order: the first fixture state, the resumed runner's database, and the full derivation of the final chain. The resumed runner's database is the only one whose `live` row has a block number. The full derivation is the one listed after it.

- **Two runs.** `$RUN/tmp` holds two pairs of `bigname-e2e-proof-*-ops-normal-run-*.log` files from the seed. Quote each run's last phase lines.
- **Phase state.** In the `kept` output, the resumed runner's database has `interpret`, `project` and `live` for `ethereum-sepolia` at one block, each `ok`.
- **Resumed answers.** `api-up "$RUN" <resumed database>`. `get "$RUN" runner-resume/resumed-leaf '/v1/names/leaf.trusted.eth'` and `get "$RUN" runner-resume/resumed-orphan '/v1/names/orphan.cut.eth'`. `leaf.trusted.eth` is `active` with owner `0x90f79bf6eb2c4f870365e785982e1f101e93b906`. `orphan.cut.eth` is `released` with no `owner`.
- **Full-derivation answers.** `api-down "$RUN"`, `api-up "$RUN" <full-derivation database>`, the same two requests saved as `runner-resume/full-leaf` and `runner-resume/full-orphan`.
- **Equal.** For each name, `jq -S .data` of the resumed body equals `jq -S .data` of the full-derivation body.

## Gotchas

- Compare `.data` only. `meta` carries snapshot positions that differ between databases.
- The test's resolvers on these names are placeholder addresses with no code. Record reads answer from the resolver pointer only.
