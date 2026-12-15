# ENSv1→ENSv2 production-activation coverage

This ledger maps the canonical 65-scenario ENSv1→ENSv2 migration catalog
to production activation behavior. The source catalog is the read-only
[`worknotes/migration-catalog` commit `d110108f`](https://github.com/ensdomains/bigname/tree/d110108f2f098d1b43804c64c80d0b4588286326);
its 63 `validation/<ID>.json` files record the catalog runner's transaction
results. Those files are supporting execution evidence, not checked-in bigname tests or a
substitute for the governed `.refs/` citations below. `C-07` and `G-05` are the
two scenarios without an executed catalog result.
The folded aliases `P-01`→`U-06` and `P-10`→`U-07` are not additional catalog
scenarios and therefore do not increase the ledger from 65 to 67.

Each row has one primary disposition. It describes the scenario's focal catalog assertion unless
an otherwise valid authority boundary is `blocked`, which takes precedence; a setup boundary alone does not turn a `non-boundary` or `refused` follow-up scenario into an `activated` row.
The dispositions are:

- `activated`: the focal operation contains a [complete](glossary.md#complete-group) authority-boundary group and
  production emits its existing activated `MigrationApplied` and
  `MigrationAuthorityTransition`.
- `non-boundary`: the focal operation may retain ordinary or correlation-dependent
  effects but emits no migration authority boundary.
- `refused`: the focal transaction or call reverts, or its observed evidence fails an existing
  path gate, so no migration boundary is admitted.
- `blocked`: the catalog transaction is valid, but a known production
  Interpret defect prevents the activated boundary from being committed and
  reaching Project.

The recorded baseline classified 19 registrar-token `unwrapped` rows as blocked
by #822: U-01 through U-09, H-01, G-01, R-02, R-04, P-02, P-03, P-06,
P-07, P-08, and P-11. Their registry cleanup displaced the registrar predecessor
before the strict transition writer selected it. The table retains that baseline
disposition until each row has its required replay evidence; adding a correction
and regressions does not establish exact-prestate catalog conformance.

The adapter correction reconciles a fully proved existing-token unwrapped
transaction before retaining its block's ENSv1 state. It preserves the original
registrar interval through cleanup and removes every intervening ENSv1 opening,
including the reopening at registrar cleanup. Incomplete or ambiguous proof leaves
ordinary interpretation unchanged, and the boundary stays a candidate with an
[activation refusal](glossary.md#activation-refusal) instead of activating. Its batch
commits. Before activation, an `unwrapped` boundary needs its cleanup proof, and an
`unwrapped` or `unlocked_wrapped` boundary needs to name the `.eth` name of its token's label
with a recorded registrar cleanup. Nothing checks an `unlocked_wrapped`, `locked_wrapped` or
child boundary against its ENSv1 predecessor before activation. For those boundaries the
identity writer's predecessor check is the only one, and its stops stay reachable: the writer
rejects zero or multiple matching predecessors of an activated boundary, and on the
`unlocked_wrapped` path an ENSv1 binding still open at the recorded cleanup. The ownership and
cleanup observations remain auditable.
The controller's reclaim, registry cleanup, registrar cleanup, and injection order,
including conditional resolver/TTL logs, follows the pinned sources:
(upstream: .refs/ens_v2/contracts/src/migration/UnlockedMigrationController.sol:L111-L119 @ ens_v2@a971bd64)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L33-L41 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L174-L188 @ ens_v1@91c966f).

`faithful_unwrapped_migration_retires_all_v1_bindings` exercises the existing
wrapped-then-unwrapped predecessor through normal Interpret with ten migration
logs. `plain_unwrapped_cleanup_keeps_one_predecessor_without_v1_reopenings` and
`plain_unwrapped_cleanup_is_identical_after_cold_predecessor_restore` use a
constructed plain registration and eleven-log transaction. The connected
`plain_unwrapped_eleven_log_migration_publishes_only_v2_authority` exercises
local contracts, normal Interpret/Project, and public name/permission reads with
its controller declared in the fixture [deployment profile](glossary.md#deployment-profile) before intake. It requires zero
current ENSv1 bindings and permissions for the current name, one ENSv2 binding,
and the expected ENSv2 owner. These tests require execution evidence before a
passing claim; none of them substitutes for the complete catalog replay matrix.
`checked_in_sepolia_manifests_materialize_exactly_one_transition_predecessor`
drives the complete unwrapped migration transaction through the checked-in
Sepolia manifests and the production writer; it is a transition-materialization
test, not a publication proof.
`registry_only_handoff_migrates_the_lease_and_closes_every_v1_binding` does the
same for a lease whose token moved without `reclaim` before the migration, the
Sepolia block 11723340 shape, asserting that the boundary resolves on the lease,
that the registry-only binding closes at the registrar cleanup, and that no
ENSv1 binding stays open. The adapter test
`registry_only_handoff_cleanup_keeps_the_registrant_revocations_on_the_registry_resource`
checks the same shape's permissions: the reconciliation keeps the reclaim's
revocations of the registry owner's handoff grants on the registry-only
resource, matching ordinary interpretation, so that owner's control does not
outlive the migration in Project's latest-row permission fold.
`mainnet_declared_registrar_resolves_the_lease_of_a_wrapper_minted_registration`
does the same on the unlocked-wrapped path with the checked-in Mainnet
registrar manifest re-chained to Sepolia, for a name registered straight into
the NameWrapper: its controller grant carries no token id and its only
token-bearing event is the cleanup transfer from the NameWrapper to the
Graveyard, which the writer admits because the grant had been observed before
the transaction; a Redo pass over the migration block must reproduce the same
bindings.

| ID | Recorded baseline disposition | Pinned exact catalog result | Checked-in rule anchor |
| --- | --- | --- | --- |
| U-01 | blocked — registry `Transfer(node, Graveyard)` reaches the zero-predecessor refusal | [validation/U-01.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/U-01.json) | reduced transition-only fixture `checked_in_sepolia_manifests_materialize_exactly_one_transition_predecessor`; faithful migration retirement `faithful_unwrapped_migration_retires_all_v1_bindings`; connected plain migration `plain_unwrapped_eleven_log_migration_publishes_only_v2_authority` |
| U-02 | blocked — registry `Transfer(node, Graveyard)` reaches the zero-predecessor refusal | [validation/U-02.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/U-02.json) | exact catalog result only; adapter-level activation does not prove the production writer path (`#822`) |
| U-03 | blocked — registry `Transfer(node, Graveyard)` reaches the zero-predecessor refusal | [validation/U-03.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/U-03.json) | exact catalog result only; adapter-level activation does not prove the production writer path (`#822`) |
| U-04 | blocked — registry `Transfer(node, Graveyard)` reaches the zero-predecessor refusal | [validation/U-04.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/U-04.json) | resolver override does not change the blocking owner-transfer log; no production-writer path (`#822`) |
| U-05 | blocked — registry `Transfer(node, Graveyard)` reaches the zero-predecessor refusal | [validation/U-05.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/U-05.json) | exact catalog result only; adapter-level activation does not prove the production writer path (`#822`) |
| U-06 | blocked — registry `Transfer(node, Graveyard)` reaches the zero-predecessor refusal | [validation/U-06.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/U-06.json) | later ENSv1 residue does not change the blocking owner-transfer log (`#822`) |
| U-07 | blocked — registry `Transfer(node, Graveyard)` reaches the zero-predecessor refusal | [validation/U-07.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/U-07.json) | reverse claim is independent of the blocking owner-transfer log; no production-writer path (`#822`) |
| U-08 | blocked — registry `Transfer(node, Graveyard)` reaches the zero-predecessor refusal | [validation/U-08.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/U-08.json) | emitted [migration expiry jump](glossary.md#migration-expiry-jump) does not change the blocking owner-transfer log (`#822`) |
| U-09 | blocked — registry `Transfer(node, Graveyard)` reaches the zero-predecessor refusal | [validation/U-09.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/U-09.json) | retained contract owner does not change the blocking owner-transfer log (`#822`) |
| X-U-01 | refused — reverted transaction | [validation/X-U-01.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/X-U-01.json) | exact catalog result only; a reverted transaction supplies no production raw facts |
| X-U-02 | refused — reverted transaction | [validation/X-U-02.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/X-U-02.json) | exact catalog result only; a reverted transaction supplies no production raw facts |
| X-U-03 | refused — name/resource mismatch | [validation/X-U-03.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/X-U-03.json) | exact catalog result only; no exact checked-in scenario execution |
| X-U-04 | refused — malformed payload | [validation/X-U-04.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/X-U-04.json) | exact catalog result only; no exact checked-in scenario execution |
| X-U-05 | refused — wrong controller | [validation/X-U-05.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/X-U-05.json) | exact catalog result only; no exact checked-in scenario execution |
| X-U-06 | refused — grace-period transfer reverts | [validation/X-U-06.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/X-U-06.json) | exact catalog result only; a reverted transaction supplies no production raw facts |
| X-U-07 | refused — recipient rejection | [validation/X-U-07.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/X-U-07.json) | exact catalog result only; a reverted transaction supplies no production raw facts |
| W-01 | activated — `unlocked_wrapped` | [validation/W-01.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/W-01.json) | `unlocked_wrapped_catalog_shape_is_distinguished_per_name`; production DB path `complete_unlocked_wrapped_migration_closes_the_reactivated_registrar_at_cleanup` |
| W-02 | activated — `unlocked_wrapped` | [validation/W-02.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/W-02.json) | `unlocked_wrapped_catalog_shape_is_distinguished_per_name` |
| W-03 | activated — two exact groups | [validation/W-03.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/W-03.json) | `two_names_in_one_transaction_keep_separate_authority_boundaries` |
| X-W-01 | refused — wrong controller | [validation/X-W-01.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/X-W-01.json) | exact catalog result only; no exact checked-in scenario execution |
| X-W-02 | refused — wrong controller | [validation/X-W-02.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/X-W-02.json) | exact catalog result only; no exact checked-in scenario execution |
| X-W-03 | refused — grace-period transfer reverts | [validation/X-W-03.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/X-W-03.json) | exact catalog result only; a reverted transaction supplies no production raw facts |
| L-01 | activated — `locked_wrapped` | [validation/L-01.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/L-01.json) | `locked_migration_does_not_require_a_registrar_admission`; `assert_activated_transition` matrix |
| L-02 | activated — `locked_wrapped` | [validation/L-02.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/L-02.json) | `assert_activated_transition` matrix; optional resolver-output pins |
| L-03 | activated — `locked_wrapped` | [validation/L-03.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/L-03.json) | `assert_activated_transition` matrix; optional resolver-output pins |
| L-04 | activated — `locked_wrapped`; wrapper terminal history retained | [validation/L-04.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/L-04.json) | `assert_activated_transition` matrix; exact transition-writer tests |
| L-05 | activated — `locked_wrapped` | [validation/L-05.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/L-05.json) | `assert_activated_transition` matrix |
| L-06 | activated — `locked_wrapped` | [validation/L-06.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/L-06.json) | `assert_activated_transition` matrix |
| L-07 | activated — `locked_wrapped` | [validation/L-07.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/L-07.json) | `assert_activated_transition` matrix |
| L-08 | activated — two exact groups and registries | [validation/L-08.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/L-08.json) | `two_names_in_one_transaction_keep_separate_authority_boundaries`; `migration_registry_association_preserves_the_ordinary_announcement_edge` |
| X-L-01 | refused — transfer prohibited | [validation/X-L-01.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/X-L-01.json) | exact catalog result only; a reverted transaction supplies no production raw facts |
| X-L-02 | refused — live approval conflicts with frozen token | [validation/X-L-02.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/X-L-02.json) | exact catalog result only; a reverted transaction supplies no production raw facts |
| X-L-03 | refused — registry/name mismatch | [validation/X-L-03.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/X-L-03.json) | exact catalog result only; no exact checked-in scenario execution |
| X-L-04 | refused — wrong locked path | [validation/X-L-04.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/X-L-04.json) | exact catalog result only; no exact checked-in scenario execution |
| C-01 | activated — `locked_child` | [validation/C-01.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/C-01.json) | `locked_child_correlates_through_the_parent_migration_registry`; `the_activation_matrix_covers_the_child_catalog` |
| C-02 | activated — `emancipated_child` | [validation/C-02.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/C-02.json) | `emancipated_child_correlates_without_a_nested_registry`; `the_activation_matrix_covers_the_child_catalog` |
| C-03 | activated — child boundary plus ordinary renewal | [validation/C-03.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/C-03.json) | `self_service_child_renewal_adds_no_second_boundary`; `the_activation_matrix_covers_the_child_catalog` |
| C-04 | activated — each child has its own exact group | [validation/C-04.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/C-04.json) | `chained_child_registries_correlate_at_unbounded_depth`; `the_activation_matrix_covers_the_child_catalog` |
| C-05 | non-boundary — unmigrated child remains ENSv1-authoritative | [validation/C-05.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/C-05.json) | `unmigrated_child_proves_no_boundary`; `the_activation_matrix_covers_the_child_catalog` |
| C-06 | non-boundary — ordinary parent clobber, no child migration | [validation/C-06.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/C-06.json) | `parent_controlled_clobber_is_not_a_migration_boundary`; `the_activation_matrix_covers_the_child_catalog` |
| C-08 | non-boundary — protection/reclaim lifecycle only | [validation/C-08.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/C-08.json) | `a_self_claim_without_v1_cleanup_derives_no_boundary` |
| C-07 | refused — no direct path; folded into H-04 | non-executed [catalog.md entry](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/catalog.md) | `unmigrated_parent_leaves_no_child_evidence`; `a_child_registered_before_its_parent_registry_exists_proves_nothing` |
| H-01 | blocked — block 244 contains 47 receipt logs (flat JSON logs 38–84): registrar-token cleanup at `logIndex` 0–7 reaches the zero-predecessor refusal (`#822`), the unlocked-wrapped group at 8–17, locked group at 18–31 and locked-child group at 32–46 are decided independently, and an unproven registrar-token boundary stays a candidate with an [activation refusal](glossary.md#activation-refusal) | [validation/H-01.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/H-01.json) | `mixed_helper_batch_attributes_children_per_log` is adapter-level and contains no registry cleanup log; it does not prove the production-writer path |
| H-02 | refused — helper transaction reverts | [validation/H-02.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/H-02.json) | exact catalog result only; a reverted transaction supplies no production raw facts |
| H-03 | refused — mixed-owner helper group reverts | [validation/H-03.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/H-03.json) | exact catalog result only; a reverted transaction supplies no production raw facts |
| H-04 | refused — unmigrated parent | [validation/H-04.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/H-04.json) | `unmigrated_parent_leaves_no_child_evidence` |
| G-01 | blocked — the [ENSv1→ENSv2 migration boundary](glossary.md#migration-boundary) at block 235 (flat JSON logs 15–22) reaches the zero-predecessor refusal (`#822`); the block 236 `Graveyard.clear` rule remains non-boundary, and an unproven boundary stays a candidate with an [activation refusal](glossary.md#activation-refusal) while its batch commits | [validation/G-01.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/G-01.json) | `cross_family_registrar_cleanup_and_historical_renewal_reject_lookalikes` |
| G-02 | non-boundary — `graveyard_cleanup`, never a lease | [validation/G-02.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/G-02.json) | `graveyard_class_expiry_with_foreign_owner_is_not_cleanup_evidence`; cleanup positive fixture |
| G-03 | refused — live-name cleanup reverts | [validation/G-03.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/G-03.json) | exact catalog result only; a reverted transaction supplies no production raw facts |
| G-04 | non-boundary — wrapper cleanup history only | [validation/G-04.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/G-04.json) | `cross_family_registrar_cleanup_and_historical_renewal_reject_lookalikes` |
| G-05 | non-boundary — prehashed cleanup has the same historical class | non-executed [catalog.md entry](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/catalog.md); pinned upstream unit evidence | `cross_family_registrar_cleanup_and_historical_renewal_reject_lookalikes` |
| R-01 | non-boundary — complete synchronized-renewal effects activate | [validation/R-01.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/R-01.json) | `bulk_renewals_with_a_shared_expiry_correlate_per_name_envelopes` |
| R-02 | blocked — registry `Transfer(node, Graveyard)` reaches the zero-predecessor refusal (`#822`); the block 237 pre-boundary renewal rule is independent and is admitted whether or not the block 238 ENSv1→ENSv2 migration activates, and an unproven block 238 boundary stays a candidate with an [activation refusal](glossary.md#activation-refusal) | [validation/R-02.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/R-02.json) | `later_idempotent_expiry_update_does_not_collapse_the_renewal_envelope` |
| R-03 | refused — renewal transaction reverts | [validation/R-03.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/R-03.json) | exact catalog result only; a reverted transaction supplies no production raw facts |
| R-04 | blocked — the block 234 ENSv1→ENSv2 migration (flat JSON logs 13–20) reaches the zero-predecessor refusal (`#822`); the follow-up renewal-price read reverts before any renewal transaction, and an unproven boundary stays a candidate with an [activation refusal](glossary.md#activation-refusal) | [validation/R-04.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/R-04.json) | exact catalog result only; a reverted read supplies no production raw facts |
| R-05 | non-boundary — historical synchronization effects only | [validation/R-05.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/R-05.json) | `aligned_v1_expiry_keeps_base_renewal_out_of_v2_evidence`; `later_idempotent_expiry_update_does_not_collapse_the_renewal_envelope` |
| P-02 | blocked — the block 234 ENSv1→ENSv2 migration (flat JSON logs 13–20) reaches the zero-predecessor refusal (`#822`); the catalog records the post-boundary ENSv1 write invocations as rejected by their on-chain calls, with no successful transaction receipts, and an unproven boundary stays a candidate with an [activation refusal](glossary.md#activation-refusal) | [validation/P-02.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/P-02.json) | exact catalog result only; rejected invocations supply no production raw facts |
| P-03 | blocked — the block 235 ENSv1→ENSv2 migration (flat JSON logs 14–21) reaches the zero-predecessor refusal (`#822`); the catalog records the post-boundary ENSv1 operator write invocation as rejected by its on-chain call, with no successful transaction receipt, and an unproven boundary stays a candidate with an [activation refusal](glossary.md#activation-refusal) | [validation/P-03.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/P-03.json) | exact catalog result only; a rejected invocation supplies no production raw facts |
| P-04 | refused — post-boundary wrapper write reverts | [validation/P-04.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/P-04.json) | exact catalog result only; a reverted transaction supplies no production raw facts |
| P-05 | non-boundary — unmigrated sibling remains on ENSv1 | [validation/P-05.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/P-05.json) | `unmigrated_child_proves_no_boundary` |
| P-06 | blocked — registry `Transfer(node, Graveyard)` reaches the zero-predecessor refusal (`#822`); the renewal rule is independent. An unproven block 234 ENSv1→ENSv2 migration stays a candidate with an [activation refusal](glossary.md#activation-refusal), its batch commits, and the block 237 output reaches Project | [validation/P-06.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/P-06.json) | exact catalog result only; no exact checked-in scenario execution |
| P-07 | blocked — registry `Transfer(node, Graveyard)` reaches the zero-predecessor refusal (`#822`); the role-grant and token-regeneration rule is independent. An unproven block 234 ENSv1→ENSv2 migration stays a candidate with an [activation refusal](glossary.md#activation-refusal), its batch commits, and the block 235 output reaches Project | [validation/P-07.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/P-07.json) | `cross_family_registrar_transfer_emits_one_unwrapped_activated_boundary` retains the rule for correlated token regeneration |
| P-08 | blocked — registry `Transfer(node, Graveyard)` reaches the zero-predecessor refusal (`#822`); the transfer rule is independent. An unproven block 234 ENSv1→ENSv2 migration stays a candidate with an [activation refusal](glossary.md#activation-refusal), its batch commits, and the block 235 output reaches Project | [validation/P-08.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/P-08.json) | exact catalog result only; no exact checked-in scenario execution |
| P-09 | non-boundary — fresh ENSv2 registration after reservation lapse | [validation/P-09.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/P-09.json) | `reservation_without_claim_boundary`; reservation flood fixture |
| P-11 | blocked — registry `Transfer(node, Graveyard)` reaches the zero-predecessor refusal (`#822`); the catalog records the post-boundary unregister invocation as rejected by its on-chain call, with no successful transaction receipt, and an unproven boundary stays a candidate with an [activation refusal](glossary.md#activation-refusal) | [validation/P-11.json](https://github.com/ensdomains/bigname/blob/d110108f2f098d1b43804c64c80d0b4588286326/validation/P-11.json) | exact catalog result only; governance unregister invocation rejected |

The exact catalog outcomes above are pinned task evidence; the following
checked-in upstream sources pin the contract mechanisms behind each family.
The ENSv1 owner/operator and grace-period outcomes in the `U-*`, `W-*`, and
corresponding `X-*` rows follow the registrar's transfer authorization and
availability rules. (upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L35-L49 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L67-L103 @ ens_v1@91c966f)
Wrapped owner/operator outcomes follow the wrapper's approval and transfer
checks. (upstream: .refs/ens_v1/contracts/wrapper/ERC1155Fuse.sol:L105-L169 @ ens_v1@91c966f)
The `U-*`/`X-U-*` and `W-*`/`X-W-*` rows use the unwrapped and wrapper injection
branches of the unlocked controller. (upstream: .refs/ens_v2/contracts/src/migration/UnlockedMigrationController.sol:L85-L165 @ ens_v2@a971bd64)
The `L-*`/`X-L-*`, `C-*`, and `H-*` rows use the locked controller and receiver
branches. (upstream: .refs/ens_v2/contracts/src/migration/LockedMigrationController.sol:L81-L114 @ ens_v2@a971bd64)
(upstream: .refs/ens_v2_sepolia_20260629/contracts/src/migration/LockedWrapperReceiver.sol:L104-L207 @ ens_v2_sepolia_20260629@ccaeb58)
The helper batch owner/refusal outcomes use its explicit owner-or-approved
check. (upstream: .refs/ens_v2_sepolia_20260629/contracts/src/migration/MigrationHelper.sol:L178-L200 @ ens_v2_sepolia_20260629@ccaeb58)
The `G-*` rows use the Graveyard cleanup and self-claim rules, while the `R-*`
rows use the synchronized ENSv1 renewal bridge. (upstream: .refs/ens_v2/contracts/src/migration/Graveyard.sol:L98-L169 @ ens_v2@a971bd64)
(upstream: .refs/ens_v2_sepolia_20260629/contracts/src/registrar/ETHRenewerV1.sol:L106-L146 @ ens_v2_sepolia_20260629@ccaeb58)
R-04's price read requires renewable state and otherwise reverts before renewal. (upstream: .refs/ens_v2_sepolia_20260629/contracts/src/registrar/AbstractETHRegistrar.sol:L102-L113 @ ens_v2_sepolia_20260629@ccaeb58) (upstream: .refs/ens_v2_sepolia_20260629/contracts/src/registrar/AbstractETHRegistrar.sol:L130-L143 @ ens_v2_sepolia_20260629@ccaeb58)
The reservation and ordinary registry outcomes in the `P-*` rows follow the
batch registrar and permissioned-registry state transitions. (upstream: .refs/ens_v2/contracts/src/registrar/BatchRegistrar.sol:L43-L70 @ ens_v2@a971bd64)
(upstream: .refs/ens_v2/contracts/src/registry/PermissionedRegistry.sol:L179-L218 @ ens_v2@a971bd64)
(upstream: .refs/ens_v2/contracts/src/registry/PermissionedRegistry.sol:L410-L478 @ ens_v2@a971bd64)
P-02 and P-03 also follow the ENSv1 registry's owner-or-operator authorization. (upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L16-L20 @ ens_v1@91c966f) (upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L75-L94 @ ens_v1@91c966f)
The later P-06, P-07, and P-08 rules use registry renewal, role-driven token regeneration, and transfer-driven role movement, respectively. (upstream: .refs/ens_v2_sepolia_20260629/contracts/src/registry/PermissionedRegistry.sol:L211-L238 @ ens_v2_sepolia_20260629@ccaeb58) (upstream: .refs/ens_v2_sepolia_20260629/contracts/src/registry/PermissionedRegistry.sol:L479-L537 @ ens_v2_sepolia_20260629@ccaeb58)
