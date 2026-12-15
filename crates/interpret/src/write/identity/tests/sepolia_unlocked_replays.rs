//! The Sepolia unlocked-controller migration replays through the identity writer, batched at the
//! migration blocks as the runner met them: every block before block 12,337,003 as one batch,
//! then blocks 12,337,003 to 12,342,982, then block 12,342,983 onwards. Every batch must commit.
//! The test prints, per name, the receipt order, the adapter's outcome, the stored boundary, the
//! bindings left open and the stored name text, then requires the boundary stored as activated
//! with the boundary's ENSv2 successor as the only open binding, and each name its resolver links
//! stored with its own text. The database is removed before the test reports a failure.

use std::collections::BTreeSet;

use anyhow::{Result, bail};
use bigname_adapters::schema_v2::{BatchInput, BatchOutput, StateCacheCapacity};
use bigname_test_support::fixture_logs::{allow_unmatched, prepare_checked};
use sqlx::types::Uuid;

use super::numeric_short_lease_connected::{database, write};
use super::numeric_short_lease_fixture::range;
use super::sepolia_unlocked_migrations_fixture as sepolia;

/// A binding of a name still open after the batch: its id and authority arm.
type OpenBinding = (Uuid, String);

/// The adapter's outcome for each name a batch migrates, one line each.
fn adapter_outcomes(
    input: &BatchInput,
    output: &BatchOutput,
    migrations: &[&sepolia::Migration],
) -> Vec<String> {
    migrations
        .iter()
        .map(|migration| {
            let logical = migration.logical_name_id.as_str();
            let visibility = output
                .normalized_events
                .iter()
                .filter(|event| {
                    event.event_kind == "MigrationApplied"
                        && event.logical_name_id.as_deref() == Some(logical)
                })
                .map(|event| event.consumer_visibility.clone())
                .collect::<Vec<_>>();
            let clauses = output
                .migration_candidate_identity_effects
                .iter()
                .filter(|effect| {
                    effect.effect_kind == "activation_refusal"
                        && effect.proposed_effect["logical_name_id"] == logical
                })
                .map(|effect| effect.proposed_effect["clause"].to_string())
                .collect::<Vec<_>>();
            format!(
                "{}\t{logical}\t{}\torder {:?}\tadapter boundary {visibility:?}, refusal clauses \
                 {clauses:?}",
                migration.name,
                migration.path,
                sepolia::successor_order(input, migration),
            )
        })
        .collect()
}

#[tokio::test]
async fn writes_the_sepolia_unlocked_migrations_of_blocks_12337003_and_12342983() -> Result<()> {
    let input = sepolia::input()?;
    let migrations = sepolia::migrations()?;
    let _dropped = allow_unmatched(sepolia::DROPPED);
    let starts = migrations
        .iter()
        .map(|migration| migration.block)
        .collect::<BTreeSet<_>>();
    // The captured blocks are far apart, so only they are given lineage, with no headers
    // interpolated between them.
    let mut declarations = input.clone();
    declarations.blocks.clear();
    let database = database(&declarations).await?;
    let result: Result<()> = async {
        let pool = database.pool();
        for block in &input.blocks {
            sqlx::query("INSERT INTO chain_lineage (chain_id,block_hash,block_number,block_timestamp,canonicality_state) VALUES ($1,$2,$3,$4,$5::canonicality_state)")
                .bind(&block.chain_id).bind(&block.block_hash).bind(block.block_number)
                .bind(block.block_timestamp).bind(&block.canonicality_state).execute(pool).await?;
        }
        let mut bounds = vec![i64::MIN];
        bounds.extend(starts.iter().copied());
        bounds.push(i64::MAX);
        let mut session = None;
        let mut transitions = Vec::new();
        let mut outcomes = Vec::new();
        for window in bounds.windows(2) {
            let from = window[0];
            let to = if window[1] == i64::MAX {
                i64::MAX
            } else {
                window[1] - 1
            };
            let batch = range(&input, from, to);
            let (output, next) =
                prepare_checked(batch.clone(), session.take(), StateCacheCapacity::Unlimited)?
                    .finish(Vec::new())?;
            session = Some(next);
            let migrated = migrations
                .iter()
                .filter(|migration| (from..=to).contains(&migration.block))
                .collect::<Vec<_>>();
            let lines = adapter_outcomes(&input, &output, &migrated);
            if let Err(error) = write(pool, &batch, &output).await {
                bail!(
                    "the batch of blocks {from}..={to} did not commit, the writer stopped: \
                     {error:#}\n{}",
                    lines.join("\n")
                );
            }
            transitions.extend(output.migration_authority_transitions.iter().cloned());
            outcomes.extend(migrated.into_iter().zip(lines));
        }
        let mut report = Vec::new();
        let mut failures = Vec::new();
        for (migration, outcome) in outcomes {
            let name = &migration.name;
            let logical = &migration.logical_name_id;
            let stored: Vec<String> = sqlx::query_scalar(
                "SELECT consumer_visibility FROM normalized_events
                 WHERE logical_name_id = $1 AND event_kind = 'MigrationApplied'",
            )
            .bind(logical)
            .fetch_all(pool)
            .await?;
            let open: Vec<OpenBinding> = sqlx::query_as(
                "SELECT surface_binding_id, authority_arm FROM surface_bindings
                 WHERE logical_name_id = $1 AND active_to IS NULL
                 ORDER BY surface_binding_id",
            )
            .bind(logical)
            .fetch_all(pool)
            .await?;
            let stored_name: Option<Option<String>> =
                sqlx::query_scalar("SELECT raw_name FROM name_surfaces WHERE logical_name_id = $1")
                    .bind(logical)
                    .fetch_optional(pool)
                    .await?;
            let stored_name = stored_name.flatten();
            let linked = sepolia::linked(&input, migration);
            let successor = transitions
                .iter()
                .find(|transition| transition.logical_name_id == *logical)
                .map(|transition| transition.successor_surface_binding_id);
            report.push(format!(
                "{outcome}\tstored boundary {stored:?}\tsuccessor {successor:?}\topen bindings \
                 {open:?}\tLinked {linked:?}, stored name {stored_name:?}"
            ));
            if !linked.is_empty() && stored_name.as_deref() != Some(name.as_str()) {
                failures.push(format!(
                    "{name}: linked by its resolver at {linked:?}, stored name {stored_name:?}"
                ));
            }
            if stored != ["activated"] {
                failures.push(format!("{name}: stored boundary {stored:?}, expected activated"));
            }
            match successor {
                Some(successor) if open == [(successor, "ens_v2".to_owned())] => {}
                _ => failures.push(format!(
                    "{name}: the bindings left open are {open:?}, expected only the ENSv2 \
                     successor {successor:?}"
                )),
            }
        }
        let report = report.join("\n");
        println!("sepolia unlocked migration replay, writer (every batch committed):\n{report}");
        if !failures.is_empty() {
            bail!("{report}\n{}", failures.join("\n"));
        }
        Ok(())
    }
    .await;
    let cleaned = database.cleanup().await;
    // A panic, not an `Err`: the allowance guard reports an unused entry when a test returns
    // early, and that message would replace the report.
    if let Err(error) = result {
        panic!("{error:#}");
    }
    cleaned
}
