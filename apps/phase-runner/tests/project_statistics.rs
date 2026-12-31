//! Planner statistics of the tables a Project batch reads, on a database that has none: a new
//! one, or one a restore filled. The fixture is the rebuild seed without its closing `ANALYZE`,
//! with autovacuum off on the tables under test, so only Project can give them statistics.
#[allow(dead_code)]
mod support;

use std::time::Duration;

use anyhow::{Context, Result, ensure};
use phase_runner::{
    heads::{BlockMarker, HeadMarkers},
    phase::{
        BeforeBatch, BlockRange, Phase, PhaseBatchOutcome, PhaseContext, PhaseName, PhaseResume,
        RunMode,
    },
    project_phase::{FamilySettings, ProjectPhase},
};
use sqlx::PgPool;
use support::{CapturedLogs, ScratchDatabase};
use tracing::instrument::WithSubscriber;

const CHAIN: &str = "ethereum-sepolia";
const HEAD: i64 = 50;
/// The Interpret tables the runner analyzes.
const INPUTS: [&str; 11] = [
    "normalized_events",
    "name_surfaces",
    "surface_bindings",
    "resources",
    "token_lineages",
    "label_preimages",
    "chain_lineage",
    "discovery_edges",
    "contract_instances",
    "contract_instance_addresses",
    "migration_discovery_associations",
];
const ANALYZED: &str = "project analyzed a table that had no planner statistics";
const NOT_ANALYZED: &str = "project could not give a table planner statistics";

async fn seeded(prefix: &str, names: u32) -> Result<ScratchDatabase> {
    let scratch = ScratchDatabase::create(prefix).await?;
    for table in INPUTS.iter().chain(&["project_grant"]) {
        sqlx::query(&format!(
            "ALTER TABLE {table} SET (autovacuum_enabled = false)"
        ))
        .execute(scratch.pool())
        .await?;
    }
    let seed = include_str!("../../../crates/project/tests/rebuild_performance/seed.sql")
        .replace("__NAMES__", &names.to_string())
        .replace("__CHAIN__", CHAIN)
        // Fewer blocks with more names in each: the names begin in blocks 1 to 10, not 1 to 250.
        .replace("(i % 250)", "(i % 10)");
    let seed = seed
        .strip_suffix("ANALYZE;\n")
        .context("the seed ends with an ANALYZE of the whole database")?;
    sqlx::raw_sql(seed).execute(scratch.pool()).await?;
    // Contracts, labels and a migration that the seed's names never reach, so that every input
    // table holds rows.
    sqlx::raw_sql(&format!(
        "INSERT INTO contract_instances (contract_instance_id, chain_id, contract_kind)
         SELECT md5('contract' || i)::uuid, '{CHAIN}', 'contract' FROM generate_series(1, 20) i;
         INSERT INTO contract_instance_addresses
             (contract_instance_id, chain_id, address, active_from_block_number)
         SELECT md5('contract' || i)::uuid, '{CHAIN}', '0x' || lpad(to_hex(4096 + i), 40, '0'), 1
         FROM generate_series(1, 20) i;
         INSERT INTO discovery_edges (chain_id, edge_kind, from_contract_instance_id,
             to_contract_instance_id, discovery_source, admission_basis, active_from_block_number,
             active_from_block_hash, canonicality_state)
         SELECT '{CHAIN}', 'proxy_implementation', md5('contract' || i)::uuid,
                md5('contract' || i + 1)::uuid, 'Upgraded', 'fixture', 1,
                '0x' || lpad('1', 64, '0'), 'canonical'
         FROM generate_series(1, 19) i;
         INSERT INTO label_preimages (labelhash, raw_label, decoded_label, normalizer_version,
             normalized_under_version, source_kind, source_priority)
         SELECT '0x' || lpad(to_hex(i), 64, '0'), convert_to('label' || i, 'UTF8'), 'label' || i,
                'fixture', true, 'fixture', 0
         FROM generate_series(1, 20) i;
         INSERT INTO migration_discovery_associations (logical_edge_identity,
             migration_correlation_id, correlation_kind, registry_contract_instance_id,
             registry_address, source_manifest_id, evidence_refs, chain_id, block_number,
             block_hash, transaction_hash, transaction_index, log_index, canonicality_state,
             consumer_visibility, interpreter_content_hash)
         SELECT 'edge', 'migration', 'migration_registry_creation', md5('contract1')::uuid,
                '0x' || lpad(to_hex(4097), 40, '0'), manifest_id, '[]', '{CHAIN}', 1,
                '0x' || lpad('1', 64, '0'), '0x' || lpad('1', 64, '0'), 0, 0, 'canonical',
                'candidate', 'fixture'
         FROM manifest_versions WHERE chain_id = '{CHAIN}' LIMIT 1;"
    ))
    .execute(scratch.pool())
    .await?;
    Ok(scratch)
}

fn marker(block: i64) -> Result<BlockMarker> {
    Ok(BlockMarker::new(block, format!("0x{block:064x}"))?)
}

fn context(head: i64, resume: Option<i64>) -> Result<PhaseContext> {
    Ok(PhaseContext {
        chain_id: CHAIN.to_owned(),
        phase: PhaseName::Project,
        mode: RunMode::Normal,
        redo_attempt: None,
        sources: Vec::new().into(),
        available_heads: Some(HeadMarkers {
            latest: marker(head)?,
            safe: None,
            finalized: None,
        }),
        live_handoff: None,
        resume: PhaseResume {
            current: resume.map(marker).transpose()?,
            ..PhaseResume::default()
        },
    })
}

fn project(pool: &PgPool) -> ProjectPhase {
    ProjectPhase::new(pool.clone()).with_family_settings(FamilySettings {
        max_blocks_per_run: 4_096,
        ..FamilySettings::default()
    })
}

/// Runs one batch as the runner does, with the work that goes ahead of it. It must complete.
/// Returns its log.
async fn batch(project: &ProjectPhase, context: PhaseContext) -> Result<String> {
    let logs = CapturedLogs::default();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_writer(logs.clone())
        .finish();
    let outcome = async {
        while project.before_batch(context.clone()).await? == BeforeBatch::Worked {}
        project.run_batch(context).await
    }
    .with_subscriber(subscriber)
    .await?;
    ensure!(
        matches!(outcome, PhaseBatchOutcome::Complete(_)),
        "{outcome:?}"
    );
    Ok(logs.text())
}

/// The tables among `tables` whose columns the planner has no statistics for.
async fn without_statistics(pool: &PgPool, tables: &[&'static str]) -> Result<Vec<&'static str>> {
    let mut missing = Vec::new();
    for &table in tables {
        let known: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_statistic WHERE starelid = to_regclass($1))",
        )
        .bind(table)
        .fetch_one(pool)
        .await?;
        if !known {
            missing.push(table);
        }
    }
    Ok(missing)
}

/// Every index entry read from the input tables so far. The phase's connections have to be closed,
/// because PostgreSQL counts a connection's reads for certain only when it ends.
async fn index_entries_read(scratch: &ScratchDatabase) -> Result<i64> {
    scratch.pool().close().await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(sqlx::query_scalar(
        "SELECT sum(idx_tup_read)::bigint FROM pg_stat_user_indexes WHERE relname = ANY($1)",
    )
    .bind(INPUTS.map(str::to_owned).to_vec())
    .fetch_one(scratch.legacy_pool())
    .await?)
}

/// The tables of more than two pages that were read so far and have no statistics.
async fn read_without_statistics(scratch: &ScratchDatabase) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar(
        "SELECT relname::text FROM pg_stat_user_tables
         WHERE seq_scan + coalesce(idx_scan, 0) > 0 AND pg_relation_size(relid) > 2 * 8192
           AND NOT EXISTS (SELECT 1 FROM pg_statistic WHERE starelid = relid)
         ORDER BY relname",
    )
    .fetch_all(scratch.legacy_pool())
    .await?)
}

#[tokio::test]
async fn a_rebuild_over_tables_never_analyzed_reads_no_more_than_over_analyzed_ones() -> Result<()>
{
    let mut read = Vec::new();
    for analyzed in [true, false] {
        let scratch = seeded("project_statistics_reads", 300).await?;
        if analyzed {
            sqlx::raw_sql("ANALYZE").execute(scratch.pool()).await?;
        }
        batch(&project(scratch.pool()), context(HEAD, None)?).await?;
        read.push(index_entries_read(&scratch).await?);
        let missing = read_without_statistics(&scratch).await?;
        ensure!(missing.is_empty(), "read without statistics: {missing:?}");
        scratch.cleanup().await?;
    }
    let [analyzed, never] = read[..] else {
        unreachable!("two rebuilds ran")
    };
    ensure!(
        never < 2 * analyzed,
        "index entries read: {analyzed} over analyzed tables, {never} over tables never analyzed"
    );
    Ok(())
}

#[tokio::test]
async fn a_rebuild_analyzes_the_input_tables_that_have_no_statistics() -> Result<()> {
    let scratch = seeded("project_statistics_inputs", 40).await?;
    sqlx::raw_sql("ANALYZE name_surfaces")
        .execute(scratch.pool())
        .await?;
    let log = batch(&project(scratch.pool()), context(HEAD, None)?).await?;
    let missing = without_statistics(scratch.pool(), &INPUTS).await?;
    ensure!(missing.is_empty(), "no statistics: {missing:?}");
    let last_analyzed: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_stat_user_tables
         WHERE relname = ANY($1) AND last_analyze IS NOT NULL",
    )
    .bind(INPUTS.map(str::to_owned).to_vec())
    .fetch_one(scratch.pool())
    .await?;
    let inputs = INPUTS.len();
    ensure!(
        last_analyzed == inputs as i64,
        "{last_analyzed} of {inputs} analyzed"
    );
    ensure!(
        log.matches(ANALYZED).count() == inputs - 1 && !log.contains("table=\"name_surfaces\""),
        "a table with statistics is left alone: {log}"
    );
    scratch.cleanup().await
}

// A restore loads the rows and then builds the indexes, which stores the table's row count
// without any column statistics.
#[tokio::test]
async fn a_restored_table_with_a_row_count_and_no_statistics_is_analyzed() -> Result<()> {
    let scratch = seeded("project_statistics_restored", 40).await?;
    sqlx::raw_sql("REINDEX TABLE normalized_events")
        .execute(scratch.pool())
        .await?;
    let rows: f32 = sqlx::query_scalar(
        "SELECT reltuples FROM pg_class WHERE oid = to_regclass('normalized_events')",
    )
    .fetch_one(scratch.pool())
    .await?;
    ensure!(rows > 0.0, "the index build stored the row count: {rows}");
    ensure!(without_statistics(scratch.pool(), &INPUTS).await? == INPUTS);
    batch(&project(scratch.pool()), context(HEAD, None)?).await?;
    let missing = without_statistics(scratch.pool(), &INPUTS).await?;
    ensure!(missing.is_empty(), "no statistics: {missing:?}");
    scratch.cleanup().await
}

// A restored copy that only follows the head: the first batch of the process looks, a later one
// does not.
#[tokio::test]
async fn the_first_batch_of_a_process_analyzes_and_a_later_one_does_not() -> Result<()> {
    let scratch = seeded("project_statistics_first_batch", 40).await?;
    let pool = scratch.pool();
    batch(&project(pool), context(30, None)?).await?;
    let clear = "DELETE FROM pg_statistic
                 WHERE starelid IN ('project_grant'::regclass, 'chain_lineage'::regclass)";
    let cleared = ["project_grant", "chain_lineage"];
    sqlx::raw_sql(clear).execute(pool).await?;

    let restarted = project(pool);
    batch(&restarted, context(31, Some(30))?).await?;
    ensure!(without_statistics(pool, &cleared).await?.is_empty());

    sqlx::raw_sql(clear).execute(pool).await?;
    let log = batch(&restarted, context(32, Some(31))?).await?;
    ensure!(!log.contains(ANALYZED), "{log}");
    ensure!(without_statistics(pool, &cleared).await? == cleared);

    // A redo in the same process looks again.
    let mut redo = context(32, Some(32))?;
    redo.mode = RunMode::Redo(BlockRange::new(0, 32)?);
    batch(&restarted, redo).await?;
    ensure!(without_statistics(pool, &cleared).await?.is_empty());
    scratch.cleanup().await
}

// Another session holds the lock `ANALYZE` needs, as an index build does: the table is given up
// after the 10-second lock wait, the others are analyzed and the rebuild completes.
#[tokio::test]
async fn a_table_locked_against_analyze_does_not_fail_the_rebuild() -> Result<()> {
    let scratch = seeded("project_statistics_locked", 40).await?;
    let mut lock = scratch.pool().begin().await?;
    sqlx::raw_sql("LOCK TABLE normalized_events IN SHARE UPDATE EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await?;
    let log = batch(&project(scratch.pool()), context(HEAD, None)?).await?;
    ensure!(log.contains(NOT_ANALYZED), "{log}");
    ensure!(log.matches(ANALYZED).count() == INPUTS.len() - 1, "{log}");
    ensure!(without_statistics(scratch.pool(), &INPUTS).await? == ["normalized_events"]);
    lock.rollback().await?;
    scratch.cleanup().await
}

#[tokio::test]
async fn an_empty_table_is_not_analyzed() -> Result<()> {
    let scratch = seeded("project_statistics_empty", 40).await?;
    sqlx::raw_sql("TRUNCATE discovery_edges")
        .execute(scratch.pool())
        .await?;
    let log = batch(&project(scratch.pool()), context(HEAD, None)?).await?;
    ensure!(log.matches(ANALYZED).count() == INPUTS.len() - 1, "{log}");
    ensure!(!log.contains("discovery_edges"), "{log}");
    scratch.cleanup().await
}
