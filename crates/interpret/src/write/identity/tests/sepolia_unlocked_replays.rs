//! The Sepolia unlocked-controller migration replays through the identity writer, batched at the
//! migration blocks as the runner met them: every block before block 12,337,003 as one batch,
//! then blocks 12,337,003 to 12,342,982, then block 12,342,983 onwards. Every batch must commit.
//! The test prints, per name, the receipt order, the adapter's outcome, the stored boundary, the
//! bindings left open and what the resolver's `Linked` events stored, then requires the boundary
//! stored as activated with the boundary's ENSv2 successor as the only open binding. For each name
//! its resolver links, it requires one stored `ResolverRecordLinked` row and one stored resolver
//! `PreimageObserved` row carrying the name's text at each `Linked` log. Every name must be stored
//! with its text, and that text must keep its earliest preimage row, pinned by family, block and
//! log index in [`EARLIEST_TEXT`]. The database is removed before the test reports any failure,
//! a setup failure or a panic included.

use std::collections::BTreeSet;
use std::panic::AssertUnwindSafe;

use anyhow::{Result, bail};
use bigname_adapters::schema_v2::seam::{LOG_INDEX_KEY, PREIMAGE_OBSERVATION_EVENT_KIND};
use bigname_adapters::schema_v2::{BatchInput, BatchOutput, StateCacheCapacity};
use bigname_test_support::fixture_logs::{allow_unmatched, prepare_checked};
use bigname_test_support::{TestDatabase, TestDatabaseConfig};
use futures_util::FutureExt;
use sqlx::types::Uuid;

use super::numeric_short_lease_connected::{install, write};
use super::numeric_short_lease_fixture::range;
use super::sepolia_unlocked_migrations_fixture as sepolia;

/// A binding of a name still open after the batch: its id and authority arm.
type OpenBinding = (Uuid, String);
/// A stored name surface: its text, and the source family, block and log index of its preimage
/// row, with the log index of the NameWrapper completion that row names, if any.
type StoredName = (
    Option<String>,
    Option<String>,
    Option<i64>,
    Option<i64>,
    Option<i64>,
);

/// The earliest record of each name's text in the fixture, which its stored name surface must keep
/// as its preimage (`TAKES_INCOMING_EVIDENCE` in `write/identity_names.rs` takes incoming text only
/// when the stored text is missing or comes from a later block): name, source family, block, log
/// index, and the log index of the matched NameWrapper completion the row names. Pinned from the
/// fixture rather than derived from it. The wrapped reurf.eth's witness is its registration's
/// NameWrapper mint: the text comes from the `NameWrapped` completion, but the mint is interpreted
/// at its own position with that completion's name. The others first get their text from the
/// ENSv2 registry's `LabelReserved`, since the Sepolia controllers that registered them in ENSv1
/// are not declared and their ENSv1 logs carry no label. The later `LabelRegistered` (same text
/// and family) and resolver `Linked` (same text) must not replace them.
const EARLIEST_TEXT: [(&str, &str, i64, i64, Option<i64>); 6] = [
    (
        "bold-lemur.eth",
        "ens_v2_registry_l1",
        12_287_411,
        342,
        None,
    ),
    (
        "brave-ocelot.eth",
        "ens_v2_registry_l1",
        12_287_411,
        378,
        None,
    ),
    ("reurfdao.eth", "ens_v2_registry_l1", 12_287_536, 283, None),
    (
        "reurftestdao.eth",
        "ens_v2_registry_l1",
        12_287_456,
        712,
        None,
    ),
    ("reusbt.eth", "ens_v2_registry_l1", 12_287_536, 292, None),
    // The text comes from the registration's NameWrapped (log 190), but the matched NameWrapper
    // mint is interpreted at its TransferSingle position (log 189) with that completion's name,
    // so the mint's PreimageObserved is the block's earliest witness.
    ("reurf.eth", "ens_v1_wrapper_l1", 9_109_450, 189, Some(190)),
];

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
    let mut pinned = EARLIEST_TEXT.iter().map(|row| row.0).collect::<Vec<_>>();
    let mut listed = migrations
        .iter()
        .map(|migration| migration.name.as_str())
        .collect::<Vec<_>>();
    pinned.sort_unstable();
    listed.sort_unstable();
    assert_eq!(
        pinned, listed,
        "EARLIEST_TEXT pins every replayed name once"
    );
    let starts = migrations
        .iter()
        .map(|migration| migration.block)
        .collect::<BTreeSet<_>>();
    // The captured blocks are far apart, so only they are given lineage, with no headers
    // interpolated between them.
    let mut declarations = input.clone();
    declarations.blocks.clear();
    let database =
        TestDatabase::create(TestDatabaseConfig::new("sepolia_unlocked_replays")).await?;
    // Installed only now, after every fallible step that returns early: from here on an error
    // panics, and the guard skips its unused-entry check while panicking, so it cannot replace
    // the error.
    let _dropped = allow_unmatched(sepolia::DROPPED);
    // The installation runs inside, and a panic in a batch, such as an unmatched fixture log, is
    // caught, so that every failure after the database exists still removes it below.
    let result = AssertUnwindSafe(async {
        install(&database, &declarations).await?;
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
            let linked = sepolia::linked(&input, migration);
            let node = logical.strip_prefix("ens:").unwrap_or_default();
            let links: Vec<Option<i64>> = sqlx::query_scalar(
                "SELECT log_index FROM normalized_events
                 WHERE source_family = 'ens_v2_resolver_l1' AND event_kind = 'ResolverRecordLinked'
                   AND after_state ->> 'node' = $1 AND transaction_hash = $2
                 ORDER BY log_index",
            )
            .bind(node)
            .bind(&migration.transaction)
            .fetch_all(pool)
            .await?;
            let links = links.into_iter().flatten().collect::<Vec<_>>();
            let preimages: Vec<Option<i64>> = sqlx::query_scalar(
                "SELECT log_index FROM normalized_events
                 WHERE source_family = 'ens_v2_resolver_l1' AND event_kind = $1
                   AND logical_name_id = $2 AND after_state ->> 'raw_name' = $3
                   AND transaction_hash = $4
                 ORDER BY log_index",
            )
            .bind(PREIMAGE_OBSERVATION_EVENT_KIND)
            .bind(logical)
            .bind(name)
            .bind(&migration.transaction)
            .fetch_all(pool)
            .await?;
            let preimages = preimages.into_iter().flatten().collect::<Vec<_>>();
            let surface: Option<StoredName> = sqlx::query_as(
                "SELECT surface.raw_name, preimage.source_family, preimage.block_number,
                        preimage.log_index,
                        (preimage.after_state -> 'matched_wrapper_completion' ->> $2)::bigint
                 FROM name_surfaces surface
                 LEFT JOIN normalized_events preimage
                   ON preimage.event_identity = surface.preimage_event_identity
                 WHERE surface.logical_name_id = $1",
            )
            .bind(logical)
            .bind(LOG_INDEX_KEY)
            .fetch_optional(pool)
            .await?;
            let (stored_name, source, block, log, completion) = surface.unwrap_or_default();
            let preimage = (source, block, log, completion);
            let successor = transitions
                .iter()
                .find(|transition| transition.logical_name_id == *logical)
                .map(|transition| transition.successor_surface_binding_id);
            report.push(format!(
                "{outcome}\tstored boundary {stored:?}\tsuccessor {successor:?}\topen bindings \
                 {open:?}\tLinked {linked:?}, stored ResolverRecordLinked {links:?}, stored \
                 resolver PreimageObserved {preimages:?}, stored name {stored_name:?} (preimage \
                 {preimage:?})"
            ));
            let expected = EARLIEST_TEXT
                .iter()
                .find(|row| row.0 == name.as_str())
                .map(|row| (Some(row.1.to_owned()), Some(row.2), Some(row.3), row.4));
            if Some(&preimage) != expected.as_ref() {
                failures.push(format!(
                    "{name}: stored name {stored_name:?} has its preimage at (family, block, \
                     log, completion log) {preimage:?}, expected {expected:?}"
                ));
            }
            if links != linked || preimages != linked {
                failures.push(format!(
                    "{name}: Linked logs {linked:?}, stored ResolverRecordLinked {links:?} and \
                     resolver PreimageObserved {preimages:?}"
                ));
            }
            if stored_name.as_deref() != Some(name.as_str()) {
                failures.push(format!("{name}: stored name {stored_name:?}"));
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
        Ok::<_, anyhow::Error>(())
    })
    .catch_unwind()
    .await;
    let cleaned = database.cleanup().await;
    // A panic, not an `Err`, while the allowance guard is alive: it reports an unused entry when
    // a test returns early, and that message would replace the report.
    match result {
        Err(panic) => std::panic::resume_unwind(panic),
        Ok(Err(error)) => panic!("{error:#}\ndatabase cleanup: {cleaned:?}"),
        Ok(Ok(())) => cleaned,
    }
}
