//! Replay of two ENSv1→ENSv2 migrations the unlocked migration controller made on Sepolia, from
//! the captured receipts and the names' captured ENSv1 history, as one batch: block 12,337,003
//! (bold-lemur.eth, brave-ocelot.eth) and block 12,342,983 (reurfdao.eth, reurftestdao.eth,
//! reusbt.eth and the wrapped reurf.eth). The Sepolia registry emits each registration's mint
//! after its role grant
//! (upstream: .refs/ens_v2_sepolia_20261207/contracts/src/registry/PermissionedRegistry.sol:L503-L516 @ ens_v2_sepolia_20261207@2d1a5f27).
//! The resolver proxy each transaction deploys is interpreted under the ENSv2 resolver family, and
//! the second transaction's `Linked` events supply the four names to the identity writer. The test
//! prints each name's outcome, then requires an activated boundary, so a stored refusal fails
//! naming its clause.

use super::super::sepolia_unlocked_migrations_fixture as sepolia;
use super::*;
/// The order the Sepolia registry emits a registration's events in, from the receipts
/// (upstream: .refs/ens_v2_sepolia_20261207/contracts/src/registry/PermissionedRegistry.sol:L503-L516 @ ens_v2_sepolia_20261207@2d1a5f27).
const MINT_LAST: [&str; 4] = ["registration", "link", "grant", "mint"];

/// The clauses of the name's activation refusal rows.
fn refusal_clauses(output: &BatchOutput, logical: &str) -> Vec<String> {
    output
        .migration_candidate_identity_effects
        .iter()
        .filter(|effect| {
            effect.effect_kind == "activation_refusal"
                && effect.proposed_effect["logical_name_id"] == logical
        })
        .map(|effect| {
            effect.proposed_effect["clause"]
                .as_str()
                .unwrap_or_default()
                .to_owned()
        })
        .collect()
}

/// What the name's `Linked` events give the identity writer: the log indexes of the
/// `ResolverRecordLinked` rows for its node in its migration transaction, and whether a name
/// surface with the name's own text comes from a resolver `PreimageObserved` row.
fn resolver_links(output: &BatchOutput, migration: &sepolia::Migration) -> (Vec<i64>, bool) {
    let node = migration
        .logical_name_id
        .strip_prefix("ens:")
        .unwrap_or_default();
    let links = output
        .normalized_events
        .iter()
        .filter(|event| {
            event.source_family == "ens_v2_resolver_l1"
                && event.event_kind == "ResolverRecordLinked"
                && event.after_state["node"] == node
                && event.transaction_hash.as_deref() == Some(migration.transaction.as_str())
        })
        .filter_map(|event| event.log_index)
        .collect();
    let supplied = output.name_surfaces.iter().any(|surface| {
        surface.logical_name_id == migration.logical_name_id
            && surface.raw.as_ref().is_some_and(|raw| {
                raw.raw_name == migration.name
                    && output.normalized_events.iter().any(|event| {
                        event.event_identity == raw.preimage_event_identity
                            && event.source_family == "ens_v2_resolver_l1"
                            && event.event_kind == "PreimageObserved"
                    })
            })
    });
    (links, supplied)
}

#[test]
fn replays_the_sepolia_unlocked_migrations_of_blocks_12337003_and_12342983() -> anyhow::Result<()> {
    let input = sepolia::input()?;
    let migrations = sepolia::migrations()?;
    let output = {
        // Scoped to the interpretation, and an error there panics: the guard skips its
        // unused-entry check while panicking, so it cannot replace the error.
        let _dropped = allow_unmatched(sepolia::DROPPED);
        interpret_test_batch(input.clone()).unwrap_or_else(|error| panic!("{error:#}"))
    };

    let mut report = Vec::new();
    let mut failures = Vec::new();
    for migration in &migrations {
        let name = &migration.name;
        let logical = migration.logical_name_id.as_str();
        let order = sepolia::successor_order(&input, migration);
        let kinds = order.iter().map(|(kind, _)| *kind).collect::<Vec<_>>();
        if kinds != MINT_LAST {
            failures.push(format!(
                "{name}: receipt order {order:?}, expected {MINT_LAST:?}"
            ));
        }
        let boundaries = output
            .normalized_events
            .iter()
            .filter(|event| {
                event.event_kind == "MigrationApplied"
                    && event.logical_name_id.as_deref() == Some(logical)
            })
            .collect::<Vec<_>>();
        let clauses = refusal_clauses(&output, logical);
        let outcome = match boundaries.as_slice() {
            [] => "no boundary".to_owned(),
            [boundary] => {
                let transitions = output
                    .migration_authority_transitions
                    .iter()
                    .filter(|transition| {
                        transition.boundary_event_identity == boundary.event_identity
                    })
                    .count();
                let activated = boundary.consumer_visibility == "activated"
                    && boundary.after_state["migration_path"] == migration.path.as_str()
                    && boundary.block_number == Some(migration.block)
                    && transitions == 1
                    && clauses.is_empty();
                if !activated {
                    failures.push(format!(
                        "{name}: expected one activated {} boundary at block {} with one \
                         authority transition and no refusal",
                        migration.path, migration.block
                    ));
                }
                format!(
                    "{} (path {}, block {:?}, {transitions} authority transitions, refusal clauses \
                     {clauses:?})",
                    boundary.consumer_visibility,
                    boundary.after_state["migration_path"],
                    boundary.block_number,
                )
            }
            many => format!("{} boundaries", many.len()),
        };
        if boundaries.len() != 1 {
            failures.push(format!("{name}: expected one boundary, got {outcome}"));
        }
        let expected_links = sepolia::linked(&input, migration);
        let (links, supplied) = resolver_links(&output, migration);
        if links != expected_links || supplied != !expected_links.is_empty() {
            failures.push(format!(
                "{name}: Linked logs {expected_links:?} gave ResolverRecordLinked rows {links:?}, \
                 name supplied by the resolver: {supplied}"
            ));
        }
        report.push(format!(
            "{name}\t{logical}\torder {order:?}\t{outcome}\tLinked {links:?}, name supplied by \
             the resolver: {supplied}"
        ));
    }
    let unlisted = output
        .normalized_events
        .iter()
        .filter(|event| {
            event.event_kind == "MigrationApplied"
                && !migrations.iter().any(|migration| {
                    event.logical_name_id.as_deref() == Some(migration.logical_name_id.as_str())
                })
        })
        .count();
    if unlisted != 0 {
        failures.push(format!(
            "{unlisted} boundaries for names the fixture does not list"
        ));
    }
    let report = report.join("\n");
    println!("sepolia unlocked migration replay, adapter:\n{report}");
    assert!(failures.is_empty(), "{report}\n{}", failures.join("\n"));
    Ok(())
}
