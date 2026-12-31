#[allow(dead_code)]
mod support;

use std::{
    collections::BTreeMap,
    io::{self, Write},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use alloy_primitives::keccak256;
use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::post,
};
use bigname_ingest::{
    BASE_COINBASE_SEAM_BLOCK, VerificationBatch, VerificationLog, VerificationMarker,
    VerificationProvider, VerificationProviderKind, WatchFilter,
};
use phase_runner::{
    capacity::CapacityGuard,
    config::{
        CapacityConfig, ChainConfig, RuntimeConfig, SeedBasis, SourceConfig, SourceRole,
        TimingConfig,
    },
    database::VerificationDatabase,
    error::{ErrorKind, RunnerError, RunnerResult},
    heads::{BlockMarker, HeadMarkers, publish_heads},
    phase::{
        BlockRange, IngestCursor, LoopbackPhase, Phase, PhaseBatchOutcome, PhaseContext,
        PhaseFuture, PhaseName, PhaseProgress, PhaseSet, RunMode, SourceProgress,
        VerificationLevel,
    },
    phase_lock::PhaseLock,
    rewind::rewind_to_ancestor,
    runner::{PhaseRunner, RedoPhase},
    state::PhaseStore,
    verify_phase::{
        VerificationReferenceFuture, VerificationReferenceProvider, VerificationSource, VerifyPhase,
    },
};
use serde_json::{Value, json};
use sqlx::postgres::PgPoolOptions;
use tokio::{net::TcpListener, sync::Notify};
use tokio_util::sync::CancellationToken;
use tracing::instrument::WithSubscriber;
use tracing_subscriber::fmt::MakeWriter;
use uuid::Uuid;

use support::ScratchDatabase;

const BASE: &str = "base-mainnet";
const ETHEREUM: &str = "ethereum-mainnet";
const SEPOLIA: &str = "ethereum-sepolia";
const CONTRACT: &str = "0x00000000000000000000000000000000000000aa";
const MULTI_BATCH_VERIFY_TARGET: i64 = 131_073;
const FIRST_VERIFY_BATCH_END: i64 = 131_071;
const PHASE_COORDINATION_TEST_TIMEOUT: Duration = Duration::from_secs(60);
type FailedVerifyState = (String, Option<i64>, Option<i64>, Option<String>);

#[derive(Clone, Default)]
struct CapturedLogs(Arc<Mutex<Vec<u8>>>);

struct CapturedLogWriter(Arc<Mutex<Vec<u8>>>);

impl CapturedLogs {
    fn text(&self) -> String {
        String::from_utf8(
            self.0
                .lock()
                .expect("captured log lock must not be poisoned")
                .clone(),
        )
        .expect("structured logs must be UTF-8")
    }
}

impl<'a> MakeWriter<'a> for CapturedLogs {
    type Writer = CapturedLogWriter;

    fn make_writer(&'a self) -> Self::Writer {
        CapturedLogWriter(Arc::clone(&self.0))
    }
}

impl Write for CapturedLogWriter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.0
            .lock()
            .expect("captured log lock must not be poisoned")
            .extend_from_slice(buffer);
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn assert_role_downgrade_log(logs: &str, chain_id: &str, old_level: &str, new_level: &str) {
    for expected in [
        "\"level\":\"WARN\"".to_owned(),
        "\"event\":\"verification_level_downgraded\"".to_owned(),
        format!("\"chain_id\":\"{chain_id}\""),
        format!("\"old_verification_level\":\"{old_level}\""),
        format!("\"new_verification_level\":\"{new_level}\""),
        "\"cause\":\"current_source_role_configuration\"".to_owned(),
    ] {
        assert!(logs.contains(&expected), "missing {expected} in {logs}");
    }
}

#[tokio::test]
async fn verifier_rejects_a_database_role_with_write_privileges() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_write_role").await?;
    let writer_database = scratch.runner();
    let result = VerificationDatabase::connect_with_options(
        scratch.writer_connect_options(),
        &writer_database,
        1,
    )
    .await;
    let rejected = result
        .as_ref()
        .is_err_and(|error| error.kind() == ErrorKind::Configuration);
    drop(result);
    assert!(
        rejected,
        "verification must reject a role that can write application tables"
    );

    let assumed_role_result = VerificationDatabase::connect_with_options(
        scratch.writer_assuming_verification_role_options().await?,
        &writer_database,
        1,
    )
    .await;
    assert!(
        assumed_role_result
            .as_ref()
            .is_err_and(|error| error.kind() == ErrorKind::Configuration),
        "verification must reject a privileged session user that assumes the reader role"
    );
    drop(assumed_role_result);

    let reader_options = scratch.verification_connect_options().await?;
    let verification_database =
        VerificationDatabase::connect_with_options(reader_options.clone(), &writer_database, 1)
            .await?;
    let reader_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(reader_options)
        .await?;
    let system_identifier: String =
        sqlx::query_scalar("SELECT system_identifier::text FROM pg_control_system()")
            .fetch_one(&reader_pool)
            .await?;
    assert!(!system_identifier.is_empty());
    let write_error = sqlx::query(
        "UPDATE bigname_phase.chain_phase_state
         SET updated_at = updated_at
         WHERE false",
    )
    .execute(&reader_pool)
    .await
    .expect_err("the verification role must not be able to update phase state");
    let write_error_code = write_error
        .as_database_error()
        .and_then(|error| error.code())
        .expect("permission failure must have a PostgreSQL error code");
    assert_eq!(write_error_code.as_ref(), "42501");
    reader_pool.close().await;
    drop(verification_database);
    scratch.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn verifier_rejects_a_reader_connected_to_a_different_database() -> Result<()> {
    let writer = ScratchDatabase::create("production_verify_writer_identity").await?;
    let other = ScratchDatabase::create("production_verify_other_identity").await?;
    let writer_database = writer.runner();
    let result = VerificationDatabase::connect_with_options(
        other.verification_connect_options().await?,
        &writer_database,
        2,
    )
    .await;
    assert!(
        result
            .as_ref()
            .is_err_and(|error| error.kind() == ErrorKind::Configuration),
        "verification must reject a reader for a different cluster/database identity"
    );

    drop(result);
    writer.cleanup().await?;
    other.cleanup().await
}

#[tokio::test]
async fn sepolia_verification_only_reference_records_cross_checked() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_clean").await?;
    for chain in [BASE, ETHEREUM, SEPOLIA] {
        seed_chain(scratch.pool(), chain, 8, 7, 5, 1).await?;
    }
    let reference = Arc::new(FixtureReferences::new([
        reference_log(BASE, 1),
        reference_log(ETHEREUM, 1),
        reference_log(SEPOLIA, 1),
    ]));
    let runner = verifier_runner(&scratch, reference.clone(), Arc::new(CompleteLivePhase)).await?;
    let base = base_chain(true)?;
    assert_eq!(base.intake_sources().len(), 2);
    runner.run_chain(&base, CancellationToken::new()).await?;
    runner
        .run_chain(&ethereum_chain()?, CancellationToken::new())
        .await?;
    runner
        .run_chain(&sepolia_independent_chain()?, CancellationToken::new())
        .await?;
    let rows: Vec<(String, String, i64, i64)> = sqlx::query_as(
        "SELECT chain_id, verification_level, current_block_number, target_block_number
         FROM chain_phase_state
         WHERE chain_id = ANY($1) AND phase_name = 'verify'
         ORDER BY chain_id",
    )
    .bind(vec![BASE, ETHEREUM, SEPOLIA])
    .fetch_all(scratch.pool())
    .await?;
    assert_eq!(
        rows,
        vec![
            (BASE.to_owned(), "cross_checked".to_owned(), 5, 5),
            (ETHEREUM.to_owned(), "node_checked".to_owned(), 5, 5),
            (SEPOLIA.to_owned(), "cross_checked".to_owned(), 5, 5),
        ]
    );
    assert_eq!(
        reference.calls(),
        vec![
            ReferenceCall {
                chain_id: BASE.to_owned(),
                source_key: "drpc-reference".to_owned(),
                provider_kind: VerificationProviderKind::IndependentRpc,
                level: VerificationLevel::CrossChecked,
                from: 0,
                to: 5,
            },
            ReferenceCall {
                chain_id: ETHEREUM.to_owned(),
                source_key: "reth-reference".to_owned(),
                provider_kind: VerificationProviderKind::LocalReth,
                level: VerificationLevel::NodeChecked,
                from: 0,
                to: 5,
            },
            ReferenceCall {
                chain_id: SEPOLIA.to_owned(),
                source_key: "sepolia-verify".to_owned(),
                provider_kind: VerificationProviderKind::IndependentRpc,
                level: VerificationLevel::CrossChecked,
                from: 0,
                to: 5,
            },
        ]
    );
    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn mainnet_without_reference_records_quick_synced() -> Result<()> {
    mainnet_provider_trust_case("reth_db", "reth-intake", "/fixture/reth").await
}

#[tokio::test]
async fn mainnet_rpc_without_reference_records_quick_synced() -> Result<()> {
    mainnet_provider_trust_case("drpc", "rpc-intake", "https://intake.invalid").await
}

async fn mainnet_provider_trust_case(kind: &str, key: &str, endpoint: &str) -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_provider_trusted").await?;
    seed_chain(scratch.pool(), ETHEREUM, 8, 7, 5, 1).await?;
    sqlx::query(
        "UPDATE ingest_cursors SET next_block_number = 9, target_block_number = 8,
                last_processed_block_number = 8, last_processed_block_hash = $2,
                source_key = $3, source_kind = $4
         WHERE chain_id = $1 AND source_key = 'reth-intake'",
    )
    .bind(ETHEREUM)
    .bind(block_hash(ETHEREUM, 8))
    .bind(key)
    .bind(kind)
    .execute(scratch.pool())
    .await?;
    let runner = verifier_runner(
        &scratch,
        Arc::new(UnexpectedReferences),
        Arc::new(CompleteLivePhase),
    )
    .await?;
    let intake_only = ChainConfig::new(
        ETHEREUM,
        vec![SourceConfig::new(
            ETHEREUM,
            key,
            kind,
            SeedBasis::EthereumHead,
            0,
            endpoint,
        )?],
        false,
    )?;
    runner
        .run_chain(&intake_only, CancellationToken::new())
        .await?;
    let level: String = sqlx::query_scalar(
        "SELECT verification_level FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(ETHEREUM)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(level, "quick_synced");
    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn completed_stronger_level_downgrades_under_roleless_provider_trusted_config() -> Result<()>
{
    let scratch = ScratchDatabase::create("production_verify_sepolia").await?;
    seed_lineage_and_heads(scratch.pool(), SEPOLIA, 8, 7, 5).await?;
    seed_ingest_cursor(scratch.pool(), SEPOLIA, "drpc-intake", 8).await?;
    seed_completed_spine_prerequisites(scratch.pool(), SEPOLIA, 8).await?;
    sqlx::query(
        "UPDATE chain_phase_state SET phase_status = 'completed',
             verification_level = 'cross_checked', current_block_number = 5,
             current_block_hash = $2, target_block_number = 5, target_block_hash = $2,
             started_at = now(), finished_at = now()
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .bind(block_hash(SEPOLIA, 5))
    .execute(scratch.pool())
    .await?;
    let live_calls = Arc::new(AtomicUsize::new(0));
    let phases = PhaseSet::new([
        Arc::new(UnexpectedPhase::new(PhaseName::Ingest)) as Arc<dyn Phase>,
        Arc::new(UnexpectedPhase::new(PhaseName::Interpret)),
        Arc::new(UnexpectedPhase::new(PhaseName::Project)),
        Arc::new(VerifyPhase::with_reference_provider(
            scratch.verification_database(2).await?,
            Arc::new(UnexpectedReferences),
        )),
        Arc::new(CountingLivePhase {
            calls: Arc::clone(&live_calls),
        }),
    ])?;
    let runner = PhaseRunner::new(
        scratch.runner(),
        phases,
        CapacityGuard::system(CapacityConfig::default()),
        "production-verify-sepolia-positive",
        test_timing(),
    )?;
    let logs = CapturedLogs::default();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .without_time()
        .with_writer(logs.clone())
        .finish();
    runner
        .run_chain(&sepolia_chain()?, CancellationToken::new())
        .with_subscriber(subscriber)
        .await?;
    let state: (String, String, i64, i64) = sqlx::query_as(
        "SELECT phase_status, verification_level,
                current_block_number, target_block_number
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        state,
        ("completed".to_owned(), "quick_synced".to_owned(), 5, 5)
    );
    assert_eq!(live_calls.load(Ordering::SeqCst), 1);
    assert_role_downgrade_log(&logs.text(), SEPOLIA, "cross_checked", "quick_synced");
    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn sepolia_provider_trusted_verify_finishes_before_live_when_serial_flag_is_omitted()
-> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_sepolia_forced_serial").await?;
    seed_lineage_and_heads(scratch.pool(), SEPOLIA, 8, 7, 5).await?;
    seed_ingest_cursor(scratch.pool(), SEPOLIA, "drpc-intake", 8).await?;
    seed_completed_spine_prerequisites(scratch.pool(), SEPOLIA, 8).await?;
    let verify_gate = VerificationGate::default();
    let live_entered = Arc::new(Notify::new());
    let phases = PhaseSet::new([
        Arc::new(UnexpectedPhase::new(PhaseName::Ingest)) as Arc<dyn Phase>,
        Arc::new(UnexpectedPhase::new(PhaseName::Interpret)),
        Arc::new(UnexpectedPhase::new(PhaseName::Project)),
        Arc::new(GatedQuickSyncVerifyPhase {
            gate: verify_gate.clone(),
        }),
        Arc::new(SignalingLivePhase {
            entered: Arc::clone(&live_entered),
        }),
    ])?;
    let runner = Arc::new(PhaseRunner::new(
        scratch.runner(),
        phases,
        CapacityGuard::system(CapacityConfig::default()),
        "production-verify-sepolia-forced-serial",
        test_timing(),
    )?);
    let mut chain = ChainConfig::new(
        SEPOLIA,
        vec![SourceConfig::new(
            SEPOLIA,
            "drpc-intake",
            "drpc",
            SeedBasis::EthereumHead,
            0,
            "https://drpc.invalid",
        )?],
        false,
    )?;
    chain.verify_before_live = false;

    let task = {
        let runner = Arc::clone(&runner);
        tokio::spawn(async move { runner.run_chain(&chain, CancellationToken::new()).await })
    };
    tokio::time::timeout(Duration::from_secs(5), verify_gate.entered.notified()).await?;
    let live_started_before_verify_completed =
        tokio::time::timeout(Duration::from_millis(250), live_entered.notified())
            .await
            .is_ok();
    verify_gate.release.notify_one();
    tokio::time::timeout(Duration::from_secs(5), task).await???;

    drop(runner);
    scratch.cleanup().await?;
    assert!(
        !live_started_before_verify_completed,
        "Live started while provider-trusted Verify was still running"
    );
    Ok(())
}

#[tokio::test]
async fn base_provider_trusted_verify_freezes_before_live_publishes_new_finality() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_base_provider_trusted_serial").await?;
    let target = BASE_COINBASE_SEAM_BLOCK;
    let chain = base_provider_trusted_race_chain()?;
    seed_completed_spine_prerequisites(scratch.pool(), BASE, target).await?;
    seed_single_finalized_head(scratch.pool(), BASE, target).await?;
    for source in chain.intake_sources().iter() {
        let covers_target = source.source_key == "drpc-intake";
        sqlx::query(
            "INSERT INTO ingest_cursors (
                 chain_id, source_key, source_kind, seed_basis,
                 start_block_number, next_block_number, target_block_number,
                 last_processed_block_number, last_processed_block_hash
             ) VALUES ($1, $2, $3, $4, $5, $6, $7, $7, $8)",
        )
        .bind(BASE)
        .bind(&source.source_key)
        .bind(&source.source_kind)
        .bind(source.seed_basis.as_str())
        .bind(source.start_block_number)
        .bind(if covers_target {
            target + 1
        } else {
            source.start_block_number
        })
        .bind(covers_target.then_some(target))
        .bind(covers_target.then(|| block_hash(BASE, target)))
        .execute(scratch.pool())
        .await?;
    }

    let live_calls = Arc::new(AtomicUsize::new(0));
    let phases = PhaseSet::new([
        Arc::new(UnexpectedPhase::new(PhaseName::Ingest)) as Arc<dyn Phase>,
        Arc::new(UnexpectedPhase::new(PhaseName::Interpret)),
        Arc::new(UnexpectedPhase::new(PhaseName::Project)),
        Arc::new(VerifyPhase::with_reference_provider(
            scratch.verification_database(2).await?,
            Arc::new(UnexpectedReferences),
        )),
        Arc::new(PublishingFinalizedLivePhase {
            pool: scratch.pool().clone(),
            chain_id: BASE,
            through: target + 1,
            calls: Arc::clone(&live_calls),
        }),
    ])?;
    let verify_gate = VerificationGate::default();
    let verify_hook_calls = Arc::new(AtomicUsize::new(0));
    let runner = Arc::new(
        PhaseRunner::new(
            scratch.runner(),
            phases,
            CapacityGuard::system(CapacityConfig::default()),
            "production-verify-base-provider-trusted-serial",
            test_timing(),
        )?
        .with_before_phase_context({
            let gate = verify_gate.clone();
            let calls = Arc::clone(&verify_hook_calls);
            move |phase| {
                let gate = gate.clone();
                let calls = Arc::clone(&calls);
                async move {
                    if phase == PhaseName::Verify && calls.fetch_add(1, Ordering::SeqCst) == 0 {
                        gate.entered.notify_one();
                        gate.release.notified().await;
                    }
                }
            }
        }),
    );
    let cancellation = CancellationToken::new();
    let task = {
        let runner = Arc::clone(&runner);
        let cancellation = cancellation.clone();
        tokio::spawn(async move { runner.run_chain(&chain, cancellation).await })
    };

    tokio::time::timeout(Duration::from_secs(5), verify_gate.entered.notified()).await?;
    let live_published_while_verify_was_blocked = tokio::time::timeout(
        Duration::from_millis(250),
        wait_for_finalized_head(scratch.pool(), BASE, target + 1),
    )
    .await
    .is_ok();
    verify_gate.release.notify_one();
    if live_published_while_verify_was_blocked {
        let error = tokio::time::timeout(Duration::from_secs(5), task)
            .await??
            .expect_err("the paired provider-trusted race must reject the newer target");
        assert_eq!(error.kind(), ErrorKind::DataIntegrity);
        assert!(error.to_string().contains("finalized block"), "{error}");
        panic!(
            "Live published newer finality before provider-trusted Verify froze its target: {error}"
        );
    }

    tokio::time::timeout(
        Duration::from_secs(5),
        wait_for_finalized_head(scratch.pool(), BASE, target + 1),
    )
    .await??;
    cancellation.cancel();
    tokio::time::timeout(Duration::from_secs(5), task).await???;
    assert!(live_calls.load(Ordering::SeqCst) > 0);
    let verify: (String, String, i64, i64) = sqlx::query_as(
        "SELECT phase_status, verification_level, current_block_number, target_block_number
         FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(BASE)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        verify,
        (
            "completed".to_owned(),
            "quick_synced".to_owned(),
            target,
            target
        )
    );

    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn completed_sepolia_ingest_revalidates_source_binding_and_recovers() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_sepolia_restart").await?;
    seed_lineage_and_heads(scratch.pool(), SEPOLIA, 8, 7, 5).await?;
    seed_ingest_cursor(scratch.pool(), SEPOLIA, "drpc-intake", 8).await?;
    seed_completed_spine_prerequisites(scratch.pool(), SEPOLIA, 8).await?;

    let first_live_calls = Arc::new(AtomicUsize::new(0));
    let first_runner = sepolia_verifier_runner(&scratch, Arc::clone(&first_live_calls)).await?;
    first_runner
        .run_chain(
            &sepolia_chain_with_key("drpc-intake")?,
            CancellationToken::new(),
        )
        .await?;
    assert_eq!(first_live_calls.load(Ordering::SeqCst), 1);
    drop(first_runner);
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'running', finished_at = NULL, updated_at = now()
         WHERE chain_id = $1 AND phase_name = 'live'",
    )
    .bind(SEPOLIA)
    .execute(scratch.pool())
    .await?;

    let rotated_live_calls = Arc::new(AtomicUsize::new(0));
    let rotated_runner = sepolia_verifier_runner(&scratch, Arc::clone(&rotated_live_calls)).await?;
    let error = rotated_runner
        .run_chain(
            &sepolia_chain_with_key("rotated-drpc-intake")?,
            CancellationToken::new(),
        )
        .await
        .expect_err("completed Sepolia Ingest must revalidate the configured source key");
    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert!(error.to_string().contains("matching cursor"), "{error}");
    assert_eq!(rotated_live_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        PhaseStore::new(scratch.pool().clone())
            .status(SEPOLIA, PhaseName::Ingest)
            .await?,
        phase_runner::state::PhaseStatus::Failed
    );
    drop(rotated_runner);

    let recovered_live_calls = Arc::new(AtomicUsize::new(0));
    let recovered = sepolia_verifier_runner(&scratch, Arc::clone(&recovered_live_calls)).await?;
    recovered
        .run_chain(
            &sepolia_chain_with_key("drpc-intake")?,
            CancellationToken::new(),
        )
        .await?;
    assert_eq!(recovered_live_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        PhaseStore::new(scratch.pool().clone())
            .status(SEPOLIA, PhaseName::Ingest)
            .await?,
        phase_runner::state::PhaseStatus::Completed
    );

    drop(recovered);
    scratch.cleanup().await
}

#[tokio::test]
async fn completed_sepolia_ingest_recovery_heals_stopped_sibling_phases() -> Result<()> {
    for (sibling, stale_status) in [
        (PhaseName::Verify, "running"),
        (PhaseName::Interpret, "paused"),
    ] {
        let scratch = ScratchDatabase::create(&format!(
            "production_verify_ingest_recovery_stopped_{sibling}"
        ))
        .await?;
        seed_lineage_and_heads(scratch.pool(), SEPOLIA, 8, 7, 5).await?;
        seed_ingest_cursor(scratch.pool(), SEPOLIA, "drpc-intake", 8).await?;
        seed_completed_spine_prerequisites(scratch.pool(), SEPOLIA, 8).await?;
        sqlx::query(
            "UPDATE chain_phase_state
             SET phase_status = $3, started_at = COALESCE(started_at, now()),
                 current_block_number = NULL, current_block_hash = NULL,
                 target_block_number = NULL, target_block_hash = NULL,
                 verification_level = NULL,
                 finished_at = NULL, updated_at = now()
             WHERE chain_id = $1 AND phase_name = $2",
        )
        .bind(SEPOLIA)
        .bind(sibling.as_str())
        .bind(stale_status)
        .execute(scratch.pool())
        .await?;

        let invalid_live_calls = Arc::new(AtomicUsize::new(0));
        let invalid = sepolia_verifier_runner(&scratch, Arc::clone(&invalid_live_calls)).await?;
        let error = invalid
            .run_chain(
                &sepolia_chain_with_key("rotated-drpc-intake")?,
                CancellationToken::new(),
            )
            .await
            .expect_err("the invalid source must demote completed Ingest");
        assert_eq!(error.kind(), ErrorKind::DataIntegrity);
        assert!(error.to_string().contains("matching cursor"), "{error}");
        assert_eq!(invalid_live_calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            PhaseStore::new(scratch.pool().clone())
                .status(SEPOLIA, PhaseName::Ingest)
                .await?,
            phase_runner::state::PhaseStatus::Failed
        );
        drop(invalid);

        let recovered_live_calls = Arc::new(AtomicUsize::new(0));
        let recovered =
            sepolia_verifier_runner(&scratch, Arc::clone(&recovered_live_calls)).await?;
        recovered
            .run_chain(
                &sepolia_chain_with_key("drpc-intake")?,
                CancellationToken::new(),
            )
            .await?;
        assert_eq!(recovered_live_calls.load(Ordering::SeqCst), 1);
        for phase in [PhaseName::Ingest, sibling] {
            assert_eq!(
                PhaseStore::new(scratch.pool().clone())
                    .status(SEPOLIA, phase)
                    .await?,
                phase_runner::state::PhaseStatus::Completed
            );
        }

        drop(recovered);
        scratch.cleanup().await?;
    }
    Ok(())
}

#[tokio::test]
async fn stopped_phase_recovery_refuses_a_genuinely_held_verify_lock() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_held_stopped_phase_lock").await?;
    seed_lineage_and_heads(scratch.pool(), SEPOLIA, 8, 7, 5).await?;
    seed_ingest_cursor(scratch.pool(), SEPOLIA, "drpc-intake", 8).await?;
    seed_completed_spine_prerequisites(scratch.pool(), SEPOLIA, 8).await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'running', started_at = now(), finished_at = NULL, updated_at = now()
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .execute(scratch.pool())
    .await?;
    let live_calls = Arc::new(AtomicUsize::new(0));
    let runner = sepolia_verifier_runner(&scratch, Arc::clone(&live_calls)).await?;
    let verify_lock =
        PhaseLock::acquire(scratch.writer_connect_options(), SEPOLIA, PhaseName::Verify).await?;

    let error = runner
        .run_chain(
            &sepolia_chain_with_key("drpc-intake")?,
            CancellationToken::new(),
        )
        .await
        .expect_err("a held Verify lock must not be treated as a stopped phase");
    assert_eq!(error.kind(), ErrorKind::LockHeld);
    assert_eq!(live_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        PhaseStore::new(scratch.pool().clone())
            .status(SEPOLIA, PhaseName::Verify)
            .await?,
        phase_runner::state::PhaseStatus::Running
    );

    verify_lock.release().await?;
    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn blocked_phase_lock_readiness_correlates_the_advisory_owner() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_correlated_lock_readiness").await?;
    PhaseStore::new(scratch.pool().clone())
        .initialize_chain(SEPOLIA)
        .await?;
    let mut blocked_row = scratch.pool().begin().await?;
    sqlx::query(
        "SELECT phase_name FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify' FOR UPDATE",
    )
    .bind(SEPOLIA)
    .fetch_one(&mut *blocked_row)
    .await?;
    let deadline = tokio::time::Instant::now() + PHASE_COORDINATION_TEST_TIMEOUT;

    let mut unrelated = scratch.pool().acquire().await?;
    sqlx::query("SELECT pg_advisory_lock(9001, 9002)")
        .execute(&mut *unrelated)
        .await?;
    let mut without_advisory = scratch.pool().acquire().await?;
    let without_advisory_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *without_advisory)
        .await?;
    let without_advisory_task = tokio::spawn(async move {
        sqlx::query(
            "UPDATE chain_phase_state SET updated_at = now()
             WHERE chain_id = $1 AND phase_name = 'verify'",
        )
        .bind(SEPOLIA)
        .execute(&mut *without_advisory)
        .await
    });
    wait_for_backend_lock_wait_until(scratch.pool(), without_advisory_pid, deadline).await?;
    assert_eq!(blocked_phase_lock_pid_once(scratch.pool()).await?, None);
    let cancelled: bool = sqlx::query_scalar("SELECT pg_cancel_backend($1)")
        .bind(without_advisory_pid)
        .fetch_one(scratch.pool())
        .await?;
    assert!(cancelled);
    assert!(without_advisory_task.await?.is_err());

    let mut owner = scratch.pool().acquire().await?;
    let owner_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *owner)
        .await?;
    let lock_name = format!("phase-runner:{SEPOLIA}:verify");
    sqlx::query("SELECT pg_advisory_lock(hashtextextended($1::text, 0::bigint))")
        .bind(&lock_name)
        .execute(&mut *owner)
        .await?;
    let owner_task = tokio::spawn(async move {
        let result = sqlx::query(
            "UPDATE chain_phase_state SET updated_at = now()
             WHERE chain_id = $1 AND phase_name = 'verify'",
        )
        .bind(SEPOLIA)
        .execute(&mut *owner)
        .await;
        (result, owner)
    });
    wait_for_backend_lock_wait_until(scratch.pool(), owner_pid, deadline).await?;
    assert_eq!(
        blocked_phase_lock_pid_once(scratch.pool()).await?,
        Some(owner_pid)
    );

    blocked_row.rollback().await?;
    let (owner_update, mut owner) = owner_task.await?;
    owner_update?;
    let unlocked: bool =
        sqlx::query_scalar("SELECT pg_advisory_unlock(hashtextextended($1::text, 0::bigint))")
            .bind(lock_name)
            .fetch_one(&mut *owner)
            .await?;
    assert!(unlocked);
    let unrelated_unlocked: bool = sqlx::query_scalar("SELECT pg_advisory_unlock(9001, 9002)")
        .fetch_one(&mut *unrelated)
        .await?;
    assert!(unrelated_unlocked);
    drop(owner);
    drop(unrelated);
    scratch.cleanup().await
}

#[tokio::test]
async fn stopped_phase_recovery_stops_if_its_advisory_lock_connection_is_lost() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_stopped_recovery_lock_loss").await?;
    seed_lineage_and_heads(scratch.pool(), SEPOLIA, 8, 7, 5).await?;
    seed_ingest_cursor(scratch.pool(), SEPOLIA, "drpc-intake", 8).await?;
    seed_completed_spine_prerequisites(scratch.pool(), SEPOLIA, 8).await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'running', started_at = now(), finished_at = NULL, updated_at = now()
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .execute(scratch.pool())
    .await?;

    let mut blocked_row = scratch.pool().begin().await?;
    sqlx::query(
        "SELECT phase_name FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify' FOR UPDATE",
    )
    .bind(SEPOLIA)
    .fetch_one(&mut *blocked_row)
    .await?;

    let live_calls = Arc::new(AtomicUsize::new(0));
    let runner = sepolia_verifier_runner(&scratch, Arc::clone(&live_calls)).await?;
    let chain = sepolia_chain_with_key("drpc-intake")?;
    let deadline = tokio::time::Instant::now() + PHASE_COORDINATION_TEST_TIMEOUT;
    let mut run = tokio::spawn(async move {
        match tokio::time::timeout_at(deadline, runner.run_chain(&chain, CancellationToken::new()))
            .await
        {
            Ok(result) => result,
            Err(_) => Err(RunnerError::transient(
                "stopped-phase recovery exceeded the test deadline",
            )),
        }
    });
    let lock_pid = wait_for_blocked_phase_lock_pid_until(scratch.pool(), deadline).await?;
    let terminated: bool = tokio::time::timeout_at(
        deadline,
        sqlx::query_scalar("SELECT pg_terminate_backend($1)")
            .bind(lock_pid)
            .fetch_one(scratch.pool()),
    )
    .await
    .context("advisory-lock backend termination exceeded the test deadline")??;
    assert!(terminated);

    let stopped = tokio::time::timeout(Duration::from_millis(250), &mut run).await;
    blocked_row.rollback().await?;
    let joined = match stopped {
        Ok(joined) => joined,
        Err(_) => {
            run.abort();
            let _ = run.await;
            scratch.cleanup().await?;
            anyhow::bail!("stopped-phase recovery kept writing after its advisory lock was lost");
        }
    }?;
    let error = joined.expect_err("lock loss must stop the blocked recovery update");
    assert_eq!(error.kind(), ErrorKind::Transient);
    assert!(
        error
            .to_string()
            .contains("advisory-lock connection was lost")
    );
    assert_eq!(live_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        PhaseStore::new(scratch.pool().clone())
            .status(SEPOLIA, PhaseName::Verify)
            .await?,
        phase_runner::state::PhaseStatus::Running
    );

    scratch.cleanup().await
}

#[tokio::test]
async fn stopped_verify_at_its_final_checkpoint_completes_on_restart() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_stopped_at_final_checkpoint").await?;
    seed_lineage_and_heads(scratch.pool(), SEPOLIA, 8, 7, 5).await?;
    seed_ingest_cursor(scratch.pool(), SEPOLIA, "drpc-intake", 8).await?;
    seed_completed_spine_prerequisites(scratch.pool(), SEPOLIA, 8).await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'running', verification_level = 'quick_synced',
             current_block_number = 5, current_block_hash = $2,
             target_block_number = 5, target_block_hash = $2,
             started_at = now(), finished_at = NULL, updated_at = now()
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .bind(block_hash(SEPOLIA, 5))
    .execute(scratch.pool())
    .await?;
    let live_calls = Arc::new(AtomicUsize::new(0));
    let runner = sepolia_verifier_runner(&scratch, Arc::clone(&live_calls)).await?;

    runner
        .run_chain(
            &sepolia_chain_with_key("drpc-intake")?,
            CancellationToken::new(),
        )
        .await?;
    assert_eq!(live_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        verify_state(scratch.pool()).await?,
        ("completed".to_owned(), "quick_synced".to_owned(), 5, 5)
    );

    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn ordinary_failure_after_verify_final_checkpoint_completes_on_restart() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_failed_at_final_checkpoint").await?;
    seed_chain(scratch.pool(), BASE, 5, 5, 5, 1).await?;
    install_final_checkpoint_heartbeat_failure(scratch.pool()).await?;
    let reference = Arc::new(FixtureReferences::new([reference_log(BASE, 1)]));
    let phases = PhaseSet::new([
        Arc::new(LoopbackPhase::new(PhaseName::Ingest)) as Arc<dyn Phase>,
        Arc::new(LoopbackPhase::new(PhaseName::Interpret)),
        Arc::new(LoopbackPhase::new(PhaseName::Project)),
        Arc::new(DelayedVerifyPhase {
            inner: VerifyPhase::with_reference_provider(
                scratch.verification_database(2).await?,
                reference.clone(),
            ),
        }),
        Arc::new(CompleteLivePhase),
    ])?;
    let runner = PhaseRunner::new(
        scratch.runner(),
        phases,
        CapacityGuard::system(CapacityConfig::default()),
        "production-verify-final-checkpoint-failure",
        TimingConfig {
            initial_backoff: Duration::from_secs(10),
            maximum_backoff: Duration::from_secs(10),
            live_poll_interval: Duration::from_millis(2),
        },
    )?;
    let cancellation = CancellationToken::new();
    let run_cancellation = cancellation.clone();
    let chain = base_chain(true)?;
    let run = tokio::spawn(async move { runner.run_chain(&chain, run_cancellation).await });

    let failed_state = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let state: Option<FailedVerifyState> = sqlx::query_as(
                "SELECT phase_status, current_block_number, target_block_number, last_error
                 FROM chain_phase_state
                 WHERE chain_id = $1 AND phase_name = 'verify'",
            )
            .bind(BASE)
            .fetch_optional(scratch.pool())
            .await?;
            if state
                .as_ref()
                .is_some_and(|state| state.0 == "failed" && state.3.is_some())
            {
                return Ok::<_, sqlx::Error>(state.expect("failed state was present"));
            }
            tokio::task::yield_now().await;
        }
    })
    .await??;
    assert_eq!(failed_state.1, Some(5));
    assert_eq!(failed_state.2, Some(5));
    assert!(
        failed_state
            .3
            .as_deref()
            .is_some_and(|error| error.contains("injected ordinary failure after final checkpoint"))
    );
    cancellation.cancel();
    run.await??;
    remove_final_checkpoint_heartbeat_failure(scratch.pool()).await?;

    let mut refusals = Vec::new();
    for _ in 0..2 {
        let restart =
            verifier_runner(&scratch, reference.clone(), Arc::new(CompleteLivePhase)).await?;
        match restart
            .run_chain(&base_chain(true)?, CancellationToken::new())
            .await
        {
            Ok(()) => break,
            Err(error) => {
                assert_eq!(error.kind(), ErrorKind::DataIntegrity);
                assert!(
                    error
                        .to_string()
                        .contains("verification cursor 6 for chain base-mainnet is above target 5"),
                    "{error}"
                );
                refusals.push(error.to_string());
            }
        }
    }
    if !refusals.is_empty() {
        anyhow::bail!(
            "Verify did not recover; consecutive restart refusals: first={:?}; second={:?}",
            refusals.first(),
            refusals.get(1)
        );
    }
    let state: (String, String, i64, i64) = sqlx::query_as(
        "SELECT phase_status, verification_level, current_block_number, target_block_number
         FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(BASE)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        state,
        ("completed".to_owned(), "cross_checked".to_owned(), 5, 5)
    );

    scratch.cleanup().await
}

#[tokio::test]
async fn failed_verify_final_checkpoint_without_matching_evidence_still_refuses() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_corrupt_final_checkpoint").await?;
    seed_chain(scratch.pool(), BASE, 5, 5, 5, 1).await?;
    let reference = Arc::new(FixtureReferences::new([reference_log(BASE, 1)]));
    verifier_runner(&scratch, reference.clone(), Arc::new(CompleteLivePhase))
        .await?
        .run_chain(&base_chain(true)?, CancellationToken::new())
        .await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'failed', current_block_hash = 'corrupt-final-checkpoint',
             last_error = 'ordinary failure after final checkpoint'
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(BASE)
    .execute(scratch.pool())
    .await?;

    let error = verifier_runner(&scratch, reference, Arc::new(CompleteLivePhase))
        .await?
        .run_chain(&base_chain(true)?, CancellationToken::new())
        .await
        .expect_err("mismatched retained markers must not authorize Verify completion");
    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert!(
        error
            .to_string()
            .contains("verification cursor 6 for chain base-mainnet is above target 5"),
        "{error}"
    );

    scratch.cleanup().await
}

#[tokio::test]
async fn failed_verify_with_target_hash_but_number_before_target_still_refuses() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_mismatched_retained_number").await?;
    let current = BASE_COINBASE_SEAM_BLOCK;
    let target = current + 1;
    seed_ingest_identities(scratch.pool(), BASE).await?;
    for number in [current, target] {
        sqlx::query(
            "INSERT INTO chain_lineage (
                 chain_id, block_hash, parent_hash, block_number,
                 block_timestamp, canonicality_state
             ) VALUES ($1, $2, $3, $4, to_timestamp($4), 'finalized')",
        )
        .bind(BASE)
        .bind(block_hash(BASE, number))
        .bind(block_hash(BASE, number - 1))
        .bind(number)
        .execute(scratch.pool())
        .await?;
    }
    seed_completed_spine_prerequisites(scratch.pool(), BASE, target).await?;
    let target_hash = block_hash(BASE, target);
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'failed', verification_level = 'cross_checked',
             current_block_number = $2, current_block_hash = $4,
             target_block_number = $3, target_block_hash = $4,
             last_error = 'ordinary failure with mismatched retained number',
             started_at = now(), finished_at = now()
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(BASE)
    .bind(current)
    .bind(target)
    .bind(target_hash)
    .execute(scratch.pool())
    .await?;
    let runner = verifier_runner(
        &scratch,
        Arc::new(FixtureReferences::new([])),
        Arc::new(CompleteLivePhase),
    )
    .await?;

    let result = runner
        .run_chain(&base_chain(true)?, CancellationToken::new())
        .await;
    let state: (String, i64, i64) = sqlx::query_as(
        "SELECT phase_status, current_block_number, target_block_number
         FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(BASE)
    .fetch_one(scratch.pool())
    .await?;
    drop(runner);
    scratch.cleanup().await?;

    let error = result.expect_err("a mismatched retained number must not authorize recovery");
    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert!(
        error.to_string().contains(&format!(
            "verification cursor {target} for chain {BASE} is above target {current}"
        )),
        "{error}"
    );
    assert_eq!(state, ("failed".to_owned(), current, target));
    Ok(())
}

#[tokio::test]
async fn failed_verify_without_retained_level_still_refuses() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_missing_retained_level").await?;
    seed_chain(scratch.pool(), BASE, 5, 5, 5, 1).await?;
    seed_completed_spine_prerequisites(scratch.pool(), BASE, 5).await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'failed', verification_level = NULL,
             current_block_number = 5, current_block_hash = $2,
             target_block_number = 5, target_block_hash = $2,
             last_error = 'ordinary failure without a retained verification level',
             started_at = now(), finished_at = now()
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(BASE)
    .bind(block_hash(BASE, 5))
    .execute(scratch.pool())
    .await?;
    let runner = verifier_runner(
        &scratch,
        Arc::new(FixtureReferences::new([])),
        Arc::new(CompleteLivePhase),
    )
    .await?;

    // The retained-level conjunct is defense in depth ahead of validate_reported_level.
    let result = runner
        .run_chain(&base_chain(true)?, CancellationToken::new())
        .await;
    let state: (String, Option<String>) = sqlx::query_as(
        "SELECT phase_status, verification_level
         FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(BASE)
    .fetch_one(scratch.pool())
    .await?;
    drop(runner);
    scratch.cleanup().await?;

    let error = result.expect_err("a missing retained level must not authorize recovery");
    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert!(
        error
            .to_string()
            .contains("verification cursor 6 for chain base-mainnet is above target 5"),
        "{error}"
    );
    assert_eq!(state, ("failed".to_owned(), None));
    Ok(())
}

#[tokio::test]
async fn stopped_verify_checkpoint_stays_failed_until_current_config_is_revalidated() -> Result<()>
{
    let scratch =
        ScratchDatabase::create("production_verify_stopped_checkpoint_revalidation").await?;
    seed_lineage_and_heads(scratch.pool(), SEPOLIA, 8, 7, 5).await?;
    seed_ingest_cursor(scratch.pool(), SEPOLIA, "drpc-intake", 8).await?;
    seed_completed_spine_prerequisites(scratch.pool(), SEPOLIA, 8).await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'running', verification_level = 'quick_synced',
             current_block_number = 5, current_block_hash = $2,
             target_block_number = 5, target_block_hash = $2,
             started_at = now(), finished_at = NULL, updated_at = now()
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .bind(block_hash(SEPOLIA, 5))
    .execute(scratch.pool())
    .await?;

    let mut blocked_ingest = scratch.pool().begin().await?;
    sqlx::query(
        "SELECT phase_name FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'ingest' FOR UPDATE",
    )
    .bind(SEPOLIA)
    .fetch_one(&mut *blocked_ingest)
    .await?;
    let live_calls = Arc::new(AtomicUsize::new(0));
    let runner = sepolia_verifier_runner(&scratch, Arc::clone(&live_calls)).await?;
    let invalid_chain = sepolia_chain_with_key("rotated-drpc-intake")?;
    let run = tokio::spawn(async move {
        runner
            .run_chain(&invalid_chain, CancellationToken::new())
            .await
    });

    let recovered_status = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let status = PhaseStore::new(scratch.pool().clone())
                .status(SEPOLIA, PhaseName::Verify)
                .await?;
            if status != phase_runner::state::PhaseStatus::Running {
                return Ok::<_, phase_runner::error::RunnerError>(status);
            }
            tokio::task::yield_now().await;
        }
    })
    .await??;
    blocked_ingest.rollback().await?;
    let error = run
        .await?
        .expect_err("the rotated source must fail completed-Ingest validation");
    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert_eq!(live_calls.load(Ordering::SeqCst), 0);

    scratch.cleanup().await?;
    assert_eq!(
        recovered_status,
        phase_runner::state::PhaseStatus::Failed,
        "Verify must stay non-ready until current source configuration is revalidated"
    );
    Ok(())
}

#[tokio::test]
async fn completed_sepolia_verify_survives_live_finality_past_ingest_cursor() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_sepolia_live_restart").await?;
    seed_lineage_and_heads(scratch.pool(), SEPOLIA, 8, 7, 5).await?;
    seed_ingest_cursor(scratch.pool(), SEPOLIA, "drpc-intake", 8).await?;
    seed_completed_spine_prerequisites(scratch.pool(), SEPOLIA, 8).await?;

    let live_calls = Arc::new(AtomicUsize::new(0));
    let first_runner = sepolia_verifier_runner_with_live(
        &scratch,
        Arc::new(AdvancingLivePhase {
            pool: scratch.pool().clone(),
            from: 9,
            through: 12,
            calls: Arc::clone(&live_calls),
        }),
    )
    .await?;
    first_runner
        .run_chain(
            &sepolia_chain_with_key("drpc-intake")?,
            CancellationToken::new(),
        )
        .await?;
    assert_eq!(live_calls.load(Ordering::SeqCst), 1);
    drop(first_runner);

    assert_eq!(
        verify_state(scratch.pool()).await?,
        ("completed".to_owned(), "quick_synced".to_owned(), 5, 5)
    );
    let cursor = ingest_cursor_row(scratch.pool(), "drpc-intake").await?;
    assert_eq!(
        cursor,
        (
            "drpc".to_owned(),
            "ethereum_head".to_owned(),
            0,
            9,
            Some(8),
            Some(8),
            Some(block_hash(SEPOLIA, 8)),
        )
    );
    let highest_finalized: i64 = sqlx::query_scalar(
        "SELECT max(block_number) FROM chain_lineage
         WHERE chain_id = $1 AND canonicality_state = 'finalized'",
    )
    .bind(SEPOLIA)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(highest_finalized, 12);

    for attempt in 1..=2 {
        let restart_live_calls = Arc::new(AtomicUsize::new(0));
        let restarted = sepolia_verifier_runner(&scratch, Arc::clone(&restart_live_calls)).await?;
        restarted
            .run_chain(
                &sepolia_chain_with_key("drpc-intake")?,
                CancellationToken::new(),
            )
            .await
            .unwrap_or_else(|error| {
                panic!("restart {attempt} must reach Live without extending Verify: {error}")
            });
        assert_eq!(restart_live_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            verify_state(scratch.pool()).await?,
            ("completed".to_owned(), "quick_synced".to_owned(), 5, 5)
        );
        assert_eq!(
            ingest_cursor_row(scratch.pool(), "drpc-intake").await?,
            cursor
        );
        drop(restarted);
    }

    let rotated_live_calls = Arc::new(AtomicUsize::new(0));
    let rotated = sepolia_verifier_runner(&scratch, Arc::clone(&rotated_live_calls)).await?;
    let error = rotated
        .run_chain(
            &sepolia_chain_with_key("rotated-drpc-intake")?,
            CancellationToken::new(),
        )
        .await
        .expect_err("a rotated source without a durable cursor must still fail closed");
    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert!(error.to_string().contains("matching cursor"), "{error}");
    assert_eq!(rotated_live_calls.load(Ordering::SeqCst), 0);

    drop(rotated);
    scratch.cleanup().await
}

#[tokio::test]
async fn completed_sepolia_verify_survives_a_reorg_of_the_frozen_ingest_tip() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_sepolia_reorged_ingest_tip").await?;
    seed_lineage_and_heads(scratch.pool(), SEPOLIA, 8, 7, 5).await?;
    seed_ingest_cursor(scratch.pool(), SEPOLIA, "drpc-intake", 8).await?;
    seed_completed_spine_prerequisites(scratch.pool(), SEPOLIA, 8).await?;

    let first_live_calls = Arc::new(AtomicUsize::new(0));
    let first_runner = sepolia_verifier_runner(&scratch, Arc::clone(&first_live_calls)).await?;
    first_runner
        .run_chain(
            &sepolia_chain_with_key("drpc-intake")?,
            CancellationToken::new(),
        )
        .await?;
    assert_eq!(first_live_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        verify_state(scratch.pool()).await?,
        ("completed".to_owned(), "quick_synced".to_owned(), 5, 5)
    );
    drop(first_runner);

    let replacement_tip = format!("{SEPOLIA}-winning-block-8");
    sqlx::query(
        "UPDATE chain_heads
         SET latest_block_number = 7, latest_block_hash = $2
         WHERE chain_id = $1",
    )
    .bind(SEPOLIA)
    .bind(block_hash(SEPOLIA, 7))
    .execute(scratch.pool())
    .await?;
    sqlx::query(
        "UPDATE chain_lineage
         SET canonicality_state = 'orphaned'
         WHERE chain_id = $1 AND block_hash = $2",
    )
    .bind(SEPOLIA)
    .bind(block_hash(SEPOLIA, 8))
    .execute(scratch.pool())
    .await?;
    sqlx::query(
        "INSERT INTO chain_lineage (
             chain_id, block_hash, parent_hash, block_number,
             block_timestamp, canonicality_state
         ) VALUES ($1, $2, $3, 8, to_timestamp(8), 'canonical')",
    )
    .bind(SEPOLIA)
    .bind(&replacement_tip)
    .bind(block_hash(SEPOLIA, 7))
    .execute(scratch.pool())
    .await?;
    sqlx::query(
        "UPDATE chain_heads
         SET latest_block_number = 8, latest_block_hash = $2,
             lineage_orphaning_epoch = lineage_orphaning_epoch + 1
         WHERE chain_id = $1",
    )
    .bind(SEPOLIA)
    .bind(&replacement_tip)
    .execute(scratch.pool())
    .await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET current_block_hash = $2, target_block_hash = $2
         WHERE chain_id = $1 AND phase_name IN ('interpret', 'project')",
    )
    .bind(SEPOLIA)
    .bind(&replacement_tip)
    .execute(scratch.pool())
    .await?;

    let restarted_live_calls = Arc::new(AtomicUsize::new(0));
    let restarted = sepolia_verifier_runner(&scratch, Arc::clone(&restarted_live_calls)).await?;
    restarted
        .run_chain(
            &sepolia_chain_with_key("drpc-intake")?,
            CancellationToken::new(),
        )
        .await?;
    assert_eq!(restarted_live_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        verify_state(scratch.pool()).await?,
        ("completed".to_owned(), "quick_synced".to_owned(), 5, 5)
    );

    drop(restarted);
    scratch.cleanup().await
}

#[tokio::test]
async fn provider_trusted_restart_reverifies_a_demoted_raw_extent() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_demoted_restart").await?;
    seed_lineage_and_heads(scratch.pool(), SEPOLIA, 8, 7, 5).await?;
    seed_ingest_cursor(scratch.pool(), SEPOLIA, "drpc-intake", 8).await?;
    seed_completed_spine_prerequisites(scratch.pool(), SEPOLIA, 8).await?;
    seed_watch_manifest(scratch.pool(), SEPOLIA).await?;
    let chain = sepolia_chain()?;

    let first_live_calls = Arc::new(AtomicUsize::new(0));
    let first_runner = sepolia_verifier_runner(&scratch, Arc::clone(&first_live_calls)).await?;
    first_runner
        .run_chain(&chain, CancellationToken::new())
        .await?;
    assert_eq!(first_live_calls.load(Ordering::SeqCst), 1);
    let generation_before_demotion: i64 = sqlx::query_scalar(
        "SELECT redo_attempt_generation FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .fetch_one(scratch.pool())
    .await?;
    drop(first_runner);
    let redo_runner = PhaseRunner::new(
        scratch.runner(),
        PhaseSet::loopback(),
        CapacityGuard::system(CapacityConfig::default()),
        "production-verify-demoting-ingest-redo",
        test_timing(),
    )?;
    redo_runner
        .redo(
            &chain,
            RedoPhase::Phase(PhaseName::Ingest),
            BlockRange::new(2, 3)?,
            CancellationToken::new(),
        )
        .await?;
    drop(redo_runner);
    let restarted_live_calls = Arc::new(AtomicUsize::new(0));
    let restarted = sepolia_verifier_runner(&scratch, Arc::clone(&restarted_live_calls)).await?;
    restarted
        .run_chain(&chain, CancellationToken::new())
        .await?;
    let verify: (String, Option<String>, bool, i64) = sqlx::query_as(
        "SELECT phase_status, verification_level, redo_in_progress,
                redo_attempt_generation
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(verify.0, "completed");
    assert_eq!(verify.1.as_deref(), Some("quick_synced"));
    assert!(!verify.2);
    assert!(
        verify.3 > generation_before_demotion,
        "restart must execute a newer Verify redo attempt instead of content-blind completed-state revalidation"
    );
    assert_eq!(restarted_live_calls.load(Ordering::SeqCst), 1);
    drop(restarted);
    scratch.cleanup().await
}

#[tokio::test]
async fn failed_completed_sepolia_revalidation_records_failure_and_recovers() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_corrupt_completion_target").await?;
    seed_lineage_and_heads(scratch.pool(), SEPOLIA, 8, 7, 5).await?;
    seed_ingest_cursor(scratch.pool(), SEPOLIA, "drpc-intake", 8).await?;
    seed_completed_spine_prerequisites(scratch.pool(), SEPOLIA, 8).await?;

    let first_live_calls = Arc::new(AtomicUsize::new(0));
    let first_runner = sepolia_verifier_runner(&scratch, Arc::clone(&first_live_calls)).await?;
    first_runner
        .run_chain(
            &sepolia_chain_with_key("drpc-intake")?,
            CancellationToken::new(),
        )
        .await?;
    assert_eq!(first_live_calls.load(Ordering::SeqCst), 1);
    drop(first_runner);

    sqlx::query(
        "UPDATE chain_phase_state
         SET current_block_hash = 'corrupted-completion-target',
             target_block_hash = 'corrupted-completion-target',
             settled_while_unconfigured = TRUE
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .execute(scratch.pool())
    .await?;

    let restart_live_calls = Arc::new(AtomicUsize::new(0));
    let restarted = sepolia_verifier_runner(&scratch, Arc::clone(&restart_live_calls)).await?;
    let error = restarted
        .run_chain(
            &sepolia_chain_with_key("drpc-intake")?,
            CancellationToken::new(),
        )
        .await
        .expect_err("completed Verify must retain its finalized target identity");
    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert_eq!(restart_live_calls.load(Ordering::SeqCst), 0);
    drop(restarted);
    let failed_state: (
        String,
        String,
        i64,
        String,
        i64,
        String,
        Option<bool>,
        Option<String>,
    ) = sqlx::query_as(
        "SELECT phase_status, verification_level,
                current_block_number, current_block_hash,
                target_block_number, target_block_hash,
                settled_while_unconfigured, last_error
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(failed_state.0, "failed");
    assert_eq!(failed_state.1, "quick_synced");
    assert_eq!((failed_state.2, failed_state.4), (5, 5));
    assert_eq!(failed_state.3, "corrupted-completion-target");
    assert_eq!(failed_state.5, "corrupted-completion-target");
    assert_eq!(
        failed_state.6,
        Some(true),
        "failed completed-state validation must retain settlement provenance"
    );
    assert!(
        failed_state.7.as_deref().is_some_and(|error| {
            error.starts_with("completed phase validation failed: ")
                && error.contains("finalized lineage")
        }),
        "failed revalidation must retain its cause: {failed_state:?}"
    );

    sqlx::query(
        "UPDATE chain_phase_state
         SET current_block_hash = $2, target_block_hash = $2
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .bind(block_hash(SEPOLIA, 5))
    .execute(scratch.pool())
    .await?;

    let recovered_live_calls = Arc::new(AtomicUsize::new(0));
    let recovered = sepolia_verifier_runner(&scratch, Arc::clone(&recovered_live_calls)).await?;
    recovered
        .run_chain(
            &sepolia_chain_with_key("drpc-intake")?,
            CancellationToken::new(),
        )
        .await?;
    assert_eq!(recovered_live_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        verify_state(scratch.pool()).await?,
        ("completed".to_owned(), "quick_synced".to_owned(), 5, 5)
    );
    let recovered_settlement: Option<bool> = sqlx::query_scalar(
        "SELECT settled_while_unconfigured
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        recovered_settlement, None,
        "accepted completed-state recovery must clear settlement provenance"
    );

    drop(recovered);
    scratch.cleanup().await
}

#[tokio::test]
async fn verify_completion_rejects_a_changed_frozen_target_identity() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_frozen_target_identity").await?;
    seed_sparse_verify_boundaries(scratch.pool()).await?;
    seed_ingest_cursor(
        scratch.pool(),
        SEPOLIA,
        "drpc-intake",
        MULTI_BATCH_VERIFY_TARGET,
    )
    .await?;
    seed_completed_spine_prerequisites(scratch.pool(), SEPOLIA, MULTI_BATCH_VERIFY_TARGET).await?;

    run_first_verify_batch(&scratch).await?;
    let after_first = verify_marker_state(scratch.pool()).await?;
    assert_eq!(
        after_first,
        (
            "failed".to_owned(),
            Some(FIRST_VERIFY_BATCH_END),
            Some(block_hash(SEPOLIA, FIRST_VERIFY_BATCH_END)),
            Some(MULTI_BATCH_VERIFY_TARGET),
            Some(block_hash(SEPOLIA, MULTI_BATCH_VERIFY_TARGET)),
        )
    );

    sqlx::query(
        "UPDATE chain_phase_state
         SET target_block_hash = 'changed-frozen-target'
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .execute(scratch.pool())
    .await?;

    let live_calls = Arc::new(AtomicUsize::new(0));
    let runner = sepolia_verifier_runner(&scratch, Arc::clone(&live_calls)).await?;
    let error = runner
        .run_chain(
            &sepolia_chain_with_key("drpc-intake")?,
            CancellationToken::new(),
        )
        .await
        .expect_err("Verify must reject a final marker that differs from its frozen target");
    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert!(error.to_string().contains("frozen target"), "{error}");
    assert_eq!(live_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        verify_marker_state(scratch.pool()).await?,
        (
            "failed".to_owned(),
            Some(FIRST_VERIFY_BATCH_END),
            Some(block_hash(SEPOLIA, FIRST_VERIFY_BATCH_END)),
            Some(MULTI_BATCH_VERIFY_TARGET),
            Some("changed-frozen-target".to_owned()),
        ),
        "the rejected final batch must not record completion progress"
    );

    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn verify_completion_accepts_an_intact_multi_batch_target() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_intact_multi_batch_target").await?;
    seed_sparse_verify_boundaries(scratch.pool()).await?;
    seed_ingest_cursor(
        scratch.pool(),
        SEPOLIA,
        "drpc-intake",
        MULTI_BATCH_VERIFY_TARGET,
    )
    .await?;
    seed_completed_spine_prerequisites(scratch.pool(), SEPOLIA, MULTI_BATCH_VERIFY_TARGET).await?;

    run_first_verify_batch(&scratch).await?;
    let live_calls = Arc::new(AtomicUsize::new(0));
    let runner = sepolia_verifier_runner(&scratch, Arc::clone(&live_calls)).await?;
    runner
        .run_chain(
            &sepolia_chain_with_key("drpc-intake")?,
            CancellationToken::new(),
        )
        .await?;
    assert_eq!(live_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        verify_marker_state(scratch.pool()).await?,
        (
            "completed".to_owned(),
            Some(MULTI_BATCH_VERIFY_TARGET),
            Some(block_hash(SEPOLIA, MULTI_BATCH_VERIFY_TARGET)),
            Some(MULTI_BATCH_VERIFY_TARGET),
            Some(block_hash(SEPOLIA, MULTI_BATCH_VERIFY_TARGET)),
        )
    );

    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn progressed_ingest_cursor_rejects_source_kind_change_before_verify() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_source_kind_restart").await?;
    let original_chain = sepolia_chain_with_kind("intake", "drpc")?;
    PhaseStore::new(scratch.pool().clone())
        .ensure_ingest_sources(SEPOLIA, &original_chain.sources)
        .await?;
    seed_lineage_and_heads(scratch.pool(), SEPOLIA, 8, 7, 5).await?;

    let stage_a_live_calls = Arc::new(AtomicUsize::new(0));
    let stage_a = PhaseSet::new([
        Arc::new(PartialThenStopIngestPhase {
            batches: AtomicUsize::new(0),
        }) as Arc<dyn Phase>,
        Arc::new(UnexpectedPhase::new(PhaseName::Interpret)),
        Arc::new(UnexpectedPhase::new(PhaseName::Project)),
        Arc::new(VerifyPhase::with_reference_provider(
            scratch.verification_database(2).await?,
            Arc::new(UnexpectedReferences),
        )),
        Arc::new(CountingLivePhase {
            calls: Arc::clone(&stage_a_live_calls),
        }),
    ])?;
    let stage_a_runner = PhaseRunner::new(
        scratch.runner(),
        stage_a,
        CapacityGuard::system(CapacityConfig::default()),
        "production-verify-source-kind-stage-a",
        test_timing(),
    )?;
    let stage_a_error = stage_a_runner
        .run_chain(&original_chain, CancellationToken::new())
        .await
        .expect_err("the fixture must stop after persisting the dRPC prefix");
    assert_eq!(stage_a_error.kind(), ErrorKind::DataIntegrity);
    assert_eq!(stage_a_live_calls.load(Ordering::SeqCst), 0);
    drop(stage_a_runner);

    let before = ingest_cursor_row(scratch.pool(), "intake").await?;
    let phase_before = ingest_phase_state(scratch.pool()).await?;
    assert_eq!(
        before,
        (
            "drpc".to_owned(),
            "ethereum_head".to_owned(),
            0,
            5,
            Some(8),
            Some(4),
            Some(block_hash(SEPOLIA, 4)),
        )
    );

    let observed_resume = Arc::new(Mutex::new(Vec::new()));
    let resumed_ingest_calls = Arc::new(AtomicUsize::new(0));
    let stage_b_live_calls = Arc::new(AtomicUsize::new(0));
    let stage_b = PhaseSet::new([
        Arc::new(ResumingIngestPhase {
            observed_resume: Arc::clone(&observed_resume),
            calls: Arc::clone(&resumed_ingest_calls),
        }) as Arc<dyn Phase>,
        Arc::new(LoopbackPhase::new(PhaseName::Interpret)),
        Arc::new(LoopbackPhase::new(PhaseName::Project)),
        Arc::new(VerifyPhase::with_reference_provider(
            scratch.verification_database(2).await?,
            Arc::new(UnexpectedReferences),
        )),
        Arc::new(CountingLivePhase {
            calls: Arc::clone(&stage_b_live_calls),
        }),
    ])?;
    let stage_b_runner = PhaseRunner::new(
        scratch.runner(),
        stage_b,
        CapacityGuard::system(CapacityConfig::default()),
        "production-verify-source-kind-stage-b",
        test_timing(),
    )?;
    let result = stage_b_runner
        .run_chain(
            &sepolia_chain_with_kind("intake", "rpc")?,
            CancellationToken::new(),
        )
        .await;
    let after = ingest_cursor_row(scratch.pool(), "intake").await?;
    let verify = verify_state_optional(scratch.pool()).await?;
    assert!(
        result
            .as_ref()
            .is_err_and(|error| error.kind() == ErrorKind::DataIntegrity),
        "source kind change must fail closed; result={result:?}, cursor={after:?}, verify={verify:?}, live_calls={}",
        stage_b_live_calls.load(Ordering::SeqCst),
    );
    assert_eq!(
        after, before,
        "the rejected resume must not mutate its cursor"
    );
    assert_eq!(
        resumed_ingest_calls.load(Ordering::SeqCst),
        0,
        "source compatibility must fail before resumed Ingest runs"
    );
    assert_eq!(
        ingest_phase_state(scratch.pool()).await?,
        phase_before,
        "source compatibility must fail before phase progress changes"
    );
    assert_eq!(stage_b_live_calls.load(Ordering::SeqCst), 0);
    assert!(
        verify.as_ref().is_none_or(
            |state| state.0 != "completed" || state.1.as_deref() != Some("quick_synced")
        ),
        "the rejected mixed-provenance cursor must not earn quick_synced"
    );
    assert!(
        observed_resume
            .lock()
            .expect("resume observation lock")
            .is_empty(),
        "the incompatible cursor must not be handed to Ingest"
    );

    drop(stage_b_runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn completed_sepolia_ingest_rejects_unreviewed_source_shape_before_interpret() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_completed_ingest_shape").await?;
    seed_lineage_and_heads(scratch.pool(), SEPOLIA, 8, 7, 5).await?;
    seed_ingest_cursor_with_kind(scratch.pool(), SEPOLIA, "rpc-intake", "rpc", 8).await?;
    seed_completed_spine_prerequisites(scratch.pool(), SEPOLIA, 8).await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'idle',
             current_block_number = NULL, current_block_hash = NULL,
             target_block_number = NULL, target_block_hash = NULL,
             input_content_hash = NULL, started_at = NULL, finished_at = NULL
         WHERE chain_id = $1 AND phase_name IN ('interpret', 'project')",
    )
    .bind(SEPOLIA)
    .execute(scratch.pool())
    .await?;

    let interpret_calls = Arc::new(AtomicUsize::new(0));
    let project_calls = Arc::new(AtomicUsize::new(0));
    let phases = PhaseSet::new([
        Arc::new(UnexpectedPhase::new(PhaseName::Ingest)) as Arc<dyn Phase>,
        Arc::new(CountingCompletePhase {
            name: PhaseName::Interpret,
            calls: Arc::clone(&interpret_calls),
        }),
        Arc::new(CountingCompletePhase {
            name: PhaseName::Project,
            calls: Arc::clone(&project_calls),
        }),
        Arc::new(VerifyPhase::with_reference_provider(
            scratch.verification_database(2).await?,
            Arc::new(UnexpectedReferences),
        )),
        Arc::new(UnexpectedPhase::new(PhaseName::Live)),
    ])?;
    let runner = PhaseRunner::new(
        scratch.runner(),
        phases,
        CapacityGuard::system(CapacityConfig::default()),
        "production-verify-completed-ingest-shape",
        test_timing(),
    )?;
    let error = runner
        .run_chain(
            &sepolia_chain_with_kind("rpc-intake", "rpc")?,
            CancellationToken::new(),
        )
        .await
        .expect_err("completed Sepolia Ingest must reject an unreviewed source shape");
    let observed_calls = (
        interpret_calls.load(Ordering::SeqCst),
        project_calls.load(Ordering::SeqCst),
    );
    let ingest_status = PhaseStore::new(scratch.pool().clone())
        .status(SEPOLIA, PhaseName::Ingest)
        .await?;

    drop(runner);
    scratch.cleanup().await?;
    assert_eq!(error.kind(), ErrorKind::Configuration);
    assert_eq!(
        error.to_string(),
        "chain ethereum-sepolia intake descriptors [ethereum-sepolia:rpc-intake] violate the \
         required shape: exactly one dRPC or Reth DB intake-capable source with ethereum_head seed basis \
         and start block 0"
    );
    assert_eq!(
        observed_calls,
        (0, 0),
        "source-shape validation must run before Interpret or Project"
    );
    assert_eq!(ingest_status, phase_runner::state::PhaseStatus::Failed);
    Ok(())
}

#[tokio::test]
async fn completed_compared_verify_remains_attested_across_endpoint_rotation() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_compared_restart").await?;
    seed_chain(scratch.pool(), BASE, 5, 5, 5, 1).await?;
    let reference = Arc::new(FixtureReferences::new([reference_log(BASE, 1)]));
    let first_runner =
        verifier_runner(&scratch, reference.clone(), Arc::new(CompleteLivePhase)).await?;
    first_runner
        .run_chain(&base_chain(true)?, CancellationToken::new())
        .await?;
    assert_eq!(reference.calls().len(), 1);
    drop(first_runner);
    reference.clear_calls();

    let restarted_runner =
        verifier_runner(&scratch, reference.clone(), Arc::new(CompleteLivePhase)).await?;
    restarted_runner
        .run_chain(&base_chain_with_endpoints()?, CancellationToken::new())
        .await?;
    assert!(
        reference.calls().is_empty(),
        "completed compared verification must not rescan after endpoint rotation"
    );
    let state: (String, String, i64) = sqlx::query_as(
        "SELECT phase_status, verification_level, current_block_number
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(BASE)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        state,
        ("completed".to_owned(), "cross_checked".to_owned(), 5)
    );

    drop(restarted_runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn completed_verify_rejects_a_level_stronger_than_the_current_reference_can_earn()
-> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_completed_level_cap").await?;
    seed_chain(scratch.pool(), BASE, 5, 5, 5, 1).await?;
    seed_completed_spine_prerequisites(scratch.pool(), BASE, 5).await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'completed', verification_level = 'node_checked',
             current_block_number = 5, current_block_hash = $2,
             target_block_number = 5, target_block_hash = $2,
             started_at = now(), finished_at = now()
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(BASE)
    .bind(block_hash(BASE, 5))
    .execute(scratch.pool())
    .await?;
    let live_calls = Arc::new(AtomicUsize::new(0));
    let runner = verifier_runner(
        &scratch,
        Arc::new(FixtureReferences::new([])),
        Arc::new(CountingLivePhase {
            calls: Arc::clone(&live_calls),
        }),
    )
    .await?;

    let result = runner
        .run_chain(&base_chain(true)?, CancellationToken::new())
        .await;
    let observed_live_calls = live_calls.load(Ordering::SeqCst);

    drop(runner);
    scratch.cleanup().await?;
    let error = result.expect_err("completed Verify must re-cap its retained trust level");
    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert!(
        error.to_string().contains("earns at most cross_checked"),
        "{error}"
    );
    assert_eq!(observed_live_calls, 0);
    Ok(())
}

#[tokio::test]
async fn completed_verify_rejects_a_missing_retained_verification_level() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_completed_missing_level").await?;
    seed_chain(scratch.pool(), BASE, 5, 5, 5, 1).await?;
    seed_completed_spine_prerequisites(scratch.pool(), BASE, 5).await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'completed', verification_level = NULL,
             current_block_number = 5, current_block_hash = $2,
             target_block_number = 5, target_block_hash = $2,
             started_at = now(), finished_at = now()
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(BASE)
    .bind(block_hash(BASE, 5))
    .execute(scratch.pool())
    .await?;
    let live_calls = Arc::new(AtomicUsize::new(0));
    let runner = verifier_runner(
        &scratch,
        Arc::new(FixtureReferences::new([])),
        Arc::new(CountingLivePhase {
            calls: Arc::clone(&live_calls),
        }),
    )
    .await?;

    let result = runner
        .run_chain(&base_chain(true)?, CancellationToken::new())
        .await;
    let observed_live_calls = live_calls.load(Ordering::SeqCst);

    drop(runner);
    scratch.cleanup().await?;
    let error = result.expect_err("completed Verify must retain its verification level");
    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert!(error.to_string().contains("verification level"), "{error}");
    assert_eq!(observed_live_calls, 0);
    Ok(())
}

#[tokio::test]
async fn verify_settlement_marker_distinguishes_resume_from_completed_validation() -> Result<()> {
    let settled = ScratchDatabase::create("production_verify_marked_settlement").await?;
    seed_incomplete_completed_verify(settled.pool(), true).await?;
    let settled_live_calls = Arc::new(AtomicUsize::new(0));
    let settled_runner = sepolia_verifier_runner(&settled, Arc::clone(&settled_live_calls)).await?;
    settled_runner
        .run_chain(&sepolia_chain()?, CancellationToken::new())
        .await?;
    let settled_state: (
        String,
        Option<String>,
        i64,
        i64,
        Option<bool>,
        Option<String>,
    ) = sqlx::query_as(
        "SELECT phase_status, verification_level,
                    current_block_number, target_block_number,
                    settled_while_unconfigured, last_error
             FROM chain_phase_state
             WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .fetch_one(settled.pool())
    .await?;
    assert_eq!(
        settled_state,
        (
            "completed".to_owned(),
            Some("quick_synced".to_owned()),
            5,
            5,
            None,
            None,
        ),
        "successful Verify resume must clear its settlement marker"
    );
    assert_eq!(settled_live_calls.load(Ordering::SeqCst), 1);
    drop(settled_runner);
    settled.cleanup().await?;

    let ordinary = ScratchDatabase::create("production_verify_unmarked_incomplete").await?;
    seed_incomplete_completed_verify(ordinary.pool(), false).await?;
    let ordinary_live_calls = Arc::new(AtomicUsize::new(0));
    let ordinary_runner =
        sepolia_verifier_runner(&ordinary, Arc::clone(&ordinary_live_calls)).await?;
    let error = ordinary_runner
        .run_chain(&sepolia_chain()?, CancellationToken::new())
        .await
        .expect_err("an unmarked incomplete completion must be diagnosed, not resumed");
    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert!(error.to_string().contains("frozen target"), "{error}");
    let ordinary_state: (
        String,
        Option<String>,
        i64,
        i64,
        Option<bool>,
        Option<String>,
    ) = sqlx::query_as(
        "SELECT phase_status, verification_level,
                    current_block_number, target_block_number,
                    settled_while_unconfigured, last_error
             FROM chain_phase_state
             WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .fetch_one(ordinary.pool())
    .await?;
    assert_eq!(ordinary_state.0, "failed");
    assert_eq!(ordinary_state.1.as_deref(), Some("quick_synced"));
    assert_eq!((ordinary_state.2, ordinary_state.3), (4, 5));
    assert_eq!(ordinary_state.4, None);
    assert!(
        ordinary_state.5.as_deref().is_some_and(|reason| reason
            .starts_with("completed phase validation failed: ")
            && reason.contains("frozen target")),
        "unmarked completion must retain its diagnosis: {ordinary_state:?}"
    );
    assert_eq!(ordinary_live_calls.load(Ordering::SeqCst), 0);
    drop(ordinary_runner);
    ordinary.cleanup().await
}

#[tokio::test]
async fn sepolia_requires_its_configured_intake_cursor_through_finality() -> Result<()> {
    for (prefix, cursor_key, cursor_through, message) in [
        ("changed_key", "previous-drpc-intake", 8, "matching cursor"),
        ("below_finality", "drpc-intake", 4, "durable ingest cursor"),
    ] {
        let scratch =
            ScratchDatabase::create(&format!("production_verify_sepolia_cursor_{prefix}")).await?;
        seed_lineage_and_heads(scratch.pool(), SEPOLIA, 8, 7, 5).await?;
        seed_ingest_cursor(scratch.pool(), SEPOLIA, cursor_key, cursor_through).await?;
        seed_completed_spine_prerequisites(scratch.pool(), SEPOLIA, 8).await?;
        let live_calls = Arc::new(AtomicUsize::new(0));
        let phases = PhaseSet::new([
            Arc::new(UnexpectedPhase::new(PhaseName::Ingest)) as Arc<dyn Phase>,
            Arc::new(UnexpectedPhase::new(PhaseName::Interpret)),
            Arc::new(UnexpectedPhase::new(PhaseName::Project)),
            Arc::new(VerifyPhase::with_reference_provider(
                scratch.verification_database(2).await?,
                Arc::new(UnexpectedReferences),
            )),
            Arc::new(CountingLivePhase {
                calls: Arc::clone(&live_calls),
            }),
        ])?;
        let runner = PhaseRunner::new(
            scratch.runner(),
            phases,
            CapacityGuard::system(CapacityConfig::default()),
            format!("production-verify-sepolia-cursor-{prefix}"),
            test_timing(),
        )?;

        let error = runner
            .run_chain(&sepolia_chain()?, CancellationToken::new())
            .await
            .expect_err("Sepolia verification must be bound to covered configured intake");
        assert_eq!(error.kind(), ErrorKind::DataIntegrity, "{prefix}");
        assert!(error.to_string().contains(message), "{error}");
        assert_eq!(live_calls.load(Ordering::SeqCst), 0, "{prefix}");

        drop(runner);
        scratch.cleanup().await?;
    }
    Ok(())
}

#[tokio::test]
async fn sepolia_rejects_a_cursor_whose_numeric_extent_ends_below_finality() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_sepolia_inconsistent_cursor").await?;
    seed_lineage_and_heads(scratch.pool(), SEPOLIA, 8, 7, 5).await?;
    seed_ingest_cursor(scratch.pool(), SEPOLIA, "drpc-intake", 8).await?;
    sqlx::query(
        "UPDATE ingest_cursors
         SET target_block_number = 4,
             last_processed_block_number = 4,
             last_processed_block_hash = $2
         WHERE chain_id = $1 AND source_key = 'drpc-intake'",
    )
    .bind(SEPOLIA)
    .bind(block_hash(SEPOLIA, 4))
    .execute(scratch.pool())
    .await?;
    seed_completed_spine_prerequisites(scratch.pool(), SEPOLIA, 8).await?;
    let live_calls = Arc::new(AtomicUsize::new(0));
    let runner = sepolia_verifier_runner(&scratch, Arc::clone(&live_calls)).await?;

    let error = runner
        .run_chain(&sepolia_chain()?, CancellationToken::new())
        .await
        .expect_err("Sepolia verification must reject cursor extent below finality");
    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert!(
        error.to_string().contains("durable ingest cursor"),
        "{error}"
    );
    assert_eq!(live_calls.load(Ordering::SeqCst), 0);

    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn sepolia_rejects_a_cursor_whose_tip_diverged_below_finality() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_sepolia_divergent_cursor").await?;
    seed_lineage_and_heads(scratch.pool(), SEPOLIA, 8, 7, 5).await?;
    seed_ingest_cursor(scratch.pool(), SEPOLIA, "drpc-intake", 8).await?;
    let mut parent_hash = block_hash(SEPOLIA, 4);
    for number in 5..=8 {
        let fork_hash = format!("{SEPOLIA}-losing-block-{number}");
        sqlx::query(
            "INSERT INTO chain_lineage (
                 chain_id, block_hash, parent_hash, block_number,
                 block_timestamp, canonicality_state
             ) VALUES ($1, $2, $3, $4, to_timestamp($4), 'orphaned')",
        )
        .bind(SEPOLIA)
        .bind(&fork_hash)
        .bind(&parent_hash)
        .bind(number)
        .execute(scratch.pool())
        .await?;
        parent_hash = fork_hash;
    }
    sqlx::query(
        "UPDATE ingest_cursors
         SET last_processed_block_hash = $2
         WHERE chain_id = $1 AND source_key = 'drpc-intake'",
    )
    .bind(SEPOLIA)
    .bind(parent_hash)
    .execute(scratch.pool())
    .await?;
    seed_completed_spine_prerequisites(scratch.pool(), SEPOLIA, 8).await?;
    let live_calls = Arc::new(AtomicUsize::new(0));
    let runner = sepolia_verifier_runner(&scratch, Arc::clone(&live_calls)).await?;

    let error = runner
        .run_chain(&sepolia_chain()?, CancellationToken::new())
        .await
        .expect_err("Sepolia verification must reject a tip that forked below finality");
    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert!(
        error.to_string().contains("durable ingest cursor"),
        "{error}"
    );
    assert_eq!(live_calls.load(Ordering::SeqCst), 0);

    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn sepolia_rejects_an_observed_cursor_tip() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_sepolia_observed_cursor").await?;
    seed_lineage_and_heads(scratch.pool(), SEPOLIA, 8, 7, 5).await?;
    seed_ingest_cursor(scratch.pool(), SEPOLIA, "drpc-intake", 8).await?;
    let observed_tip = format!("{SEPOLIA}-observed-block-8");
    sqlx::query(
        "INSERT INTO chain_lineage (
             chain_id, block_hash, parent_hash, block_number,
             block_timestamp, canonicality_state
         ) VALUES ($1, $2, $3, 8, to_timestamp(8), 'observed')",
    )
    .bind(SEPOLIA)
    .bind(&observed_tip)
    .bind(block_hash(SEPOLIA, 7))
    .execute(scratch.pool())
    .await?;
    sqlx::query(
        "UPDATE ingest_cursors
         SET last_processed_block_hash = $2
         WHERE chain_id = $1 AND source_key = 'drpc-intake'",
    )
    .bind(SEPOLIA)
    .bind(observed_tip)
    .execute(scratch.pool())
    .await?;
    seed_completed_spine_prerequisites(scratch.pool(), SEPOLIA, 8).await?;
    let live_calls = Arc::new(AtomicUsize::new(0));
    let runner = sepolia_verifier_runner(&scratch, Arc::clone(&live_calls)).await?;

    let error = runner
        .run_chain(&sepolia_chain()?, CancellationToken::new())
        .await
        .expect_err("Sepolia verification must reject an observed-only cursor tip");
    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert!(
        error.to_string().contains("durable ingest cursor"),
        "{error}"
    );
    assert_eq!(live_calls.load(Ordering::SeqCst), 0);

    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn sepolia_rejects_unreviewed_intake_source_shapes_before_verification() -> Result<()> {
    const NAME: &str = "sepolia_rejects_unreviewed_intake_source_shapes_before_verification";
    // Its starts of 1 are refused only while the dev switch is off.
    if phase_runner::dev_sepolia_start::dev_sepolia_start_allowed() {
        return support::rerun_with_dev_sepolia_start(NAME, None);
    }
    let scratch = ScratchDatabase::create("production_verify_sepolia_source_shape").await?;
    let phase = VerifyPhase::with_reference_provider(
        scratch.verification_database(1).await?,
        Arc::new(UnexpectedReferences),
    );
    for (label, sources) in [
        ("empty", vec![]),
        (
            "wrong kind",
            vec![SourceConfig::new(
                SEPOLIA,
                "rpc-intake",
                "rpc",
                SeedBasis::EthereumHead,
                0,
                "https://rpc.invalid",
            )?],
        ),
        (
            "wrong start",
            vec![SourceConfig::new(
                SEPOLIA,
                "drpc-intake",
                "drpc",
                SeedBasis::EthereumHead,
                1,
                "https://drpc.invalid",
            )?],
        ),
        (
            "wrong seed basis",
            vec![SourceConfig::new(
                SEPOLIA,
                "drpc-intake",
                "drpc",
                SeedBasis::NewSignatureRange,
                0,
                "https://drpc.invalid",
            )?],
        ),
        (
            "multiple",
            vec![
                SourceConfig::new(
                    SEPOLIA,
                    "drpc-one",
                    "drpc",
                    SeedBasis::EthereumHead,
                    0,
                    "https://one.invalid",
                )?,
                SourceConfig::new(
                    SEPOLIA,
                    "drpc-two",
                    "drpc",
                    SeedBasis::EthereumHead,
                    0,
                    "https://two.invalid",
                )?,
            ],
        ),
    ] {
        let error = phase
            .preflight(SEPOLIA, &sources, &phase_runner::phase::RunMode::Normal)
            .expect_err(label);
        assert_eq!(error.kind(), ErrorKind::Configuration, "{label}");
    }

    let sources = vec![
        SourceConfig::new_with_role(
            SEPOLIA,
            "drpc-intake",
            "drpc",
            SeedBasis::EthereumHead,
            0,
            SourceRole::Intake,
            "https://intake.invalid",
        )?,
        SourceConfig::new_with_role(
            SEPOLIA,
            "drpc-verify",
            "drpc",
            SeedBasis::EthereumHead,
            1,
            SourceRole::VerificationOnly,
            "https://verify.invalid",
        )?,
    ];
    let error = phase
        .preflight(SEPOLIA, &sources, &phase_runner::phase::RunMode::Normal)
        .expect_err("invalid verification-only shape must be labeled as verification-only");
    assert_eq!(error.kind(), ErrorKind::Configuration);
    assert_eq!(
        error.to_string(),
        "chain ethereum-sepolia verification-only descriptors [ethereum-sepolia:drpc-verify] \
         violate the required shape: exactly one dRPC verification-only source with \
         ethereum_head seed basis and start block 0"
    );
    drop(phase);
    scratch.cleanup().await
}

#[tokio::test]
async fn resumed_normal_verification_retains_the_weaker_extent_level() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_resumed_level").await?;
    seed_chain(scratch.pool(), BASE, 5, 5, 5, 1).await?;
    let reference = Arc::new(FixtureReferences::new([reference_log(BASE, 1)]));
    let runner = verifier_runner(&scratch, reference.clone(), Arc::new(CompleteLivePhase)).await?;
    runner
        .run_chain(&base_chain(true)?, CancellationToken::new())
        .await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'failed',
             current_block_number = 2,
             current_block_hash = $2,
             target_block_number = 5,
             target_block_hash = $3,
             verification_level = 'quick_synced',
             last_error = 'fixture interruption'
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(BASE)
    .bind(block_hash(BASE, 2))
    .bind(block_hash(BASE, 5))
    .execute(scratch.pool())
    .await?;
    drop(runner);
    reference.clear_calls();

    let runner = verifier_runner(&scratch, reference.clone(), Arc::new(CompleteLivePhase)).await?;
    runner
        .run_chain(&base_chain(true)?, CancellationToken::new())
        .await?;
    let state: (String, String, i64) = sqlx::query_as(
        "SELECT phase_status, verification_level, current_block_number
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(BASE)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        state,
        ("completed".to_owned(), "quick_synced".to_owned(), 5)
    );
    assert_eq!(
        reference.calls(),
        vec![ReferenceCall {
            chain_id: BASE.to_owned(),
            source_key: "drpc-reference".to_owned(),
            provider_kind: VerificationProviderKind::IndependentRpc,
            level: VerificationLevel::CrossChecked,
            from: 3,
            to: 5,
        }]
    );

    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn completed_ingest_rejects_a_moved_start_before_verification() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_durable_start").await?;
    seed_chain(scratch.pool(), ETHEREUM, 5, 5, 5, 1).await?;
    let reference = Arc::new(FixtureReferences::new([reference_log(ETHEREUM, 1)]));
    let runner = verifier_runner(&scratch, reference.clone(), Arc::new(CompleteLivePhase)).await?;
    runner
        .run_chain(&ethereum_chain()?, CancellationToken::new())
        .await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'idle',
             current_block_number = NULL,
             current_block_hash = NULL,
             target_block_number = NULL,
             target_block_hash = NULL,
             verification_level = NULL,
             started_at = NULL,
             finished_at = NULL,
             last_error = NULL
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(ETHEREUM)
    .execute(scratch.pool())
    .await?;
    drop(runner);
    reference.clear_calls();
    reference.set_log_data(ETHEREUM, 2);

    let runner = verifier_runner(&scratch, reference.clone(), Arc::new(CompleteLivePhase)).await?;
    let error = runner
        .run_chain(&ethereum_chain_with_start(5)?, CancellationToken::new())
        .await
        .expect_err("completed Ingest must reject a moved source start");
    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert!(error.to_string().contains("seed configuration"), "{error}");
    assert!(
        reference.calls().is_empty(),
        "Verify must not run after completed Ingest rejects source drift"
    );

    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn drpc_query_count_matches_actual_rpc_requests() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_drpc_query_count").await?;
    seed_watch_manifest(scratch.pool(), BASE).await?;
    let filter = bigname_ingest::load_watch_filter(scratch.pool(), BASE, 0, 5).await?;
    let (endpoint, requests, server) = spawn_verification_rpc(0).await?;
    let provider = VerificationProvider::new(BASE, "drpc", &endpoint)?;

    let batch = provider.fetch(filter.clone(), 0, 5).await?;
    let actual_requests = requests.load(Ordering::SeqCst);
    assert_eq!(actual_requests, 3);
    assert_eq!(batch.rpc_request_count, actual_requests);
    server.abort();

    let (endpoint, requests, server) = spawn_verification_rpc(1).await?;
    let provider = VerificationProvider::new(BASE, "drpc", &endpoint)?;
    let batch = provider.fetch(filter, 0, 5).await?;
    let actual_requests = requests.load(Ordering::SeqCst);
    assert_eq!(actual_requests, 4);
    assert_eq!(batch.rpc_request_count, actual_requests);
    server.abort();

    scratch.cleanup().await
}

#[tokio::test]
async fn base_cross_check_stops_at_the_drpc_ingest_seam() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_base_seam_cap").await?;
    seed_chain(scratch.pool(), BASE, 8, 7, 5, 1).await?;
    let reference = Arc::new(FixtureReferences::new([reference_log(BASE, 1)]));
    let runner = verifier_runner(&scratch, reference.clone(), Arc::new(CompleteLivePhase)).await?;

    runner
        .run_chain(&base_chain(true)?, CancellationToken::new())
        .await?;

    let state: (String, i64, i64) = sqlx::query_as(
        "SELECT verification_level, current_block_number, target_block_number
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(BASE)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(state, ("cross_checked".to_owned(), 5, 5));
    assert_eq!(reference.calls()[0].to, 5);
    let error = runner
        .redo(
            &base_chain(true)?,
            RedoPhase::Phase(PhaseName::Verify),
            BlockRange::new(BASE_COINBASE_SEAM_BLOCK, BASE_COINBASE_SEAM_BLOCK + 1)?,
            CancellationToken::new(),
        )
        .await
        .expect_err("a dRPC redo must not claim independent evidence after the ingest seam");
    assert_eq!(error.kind(), ErrorKind::Configuration);
    let redo_in_progress: bool = sqlx::query_scalar(
        "SELECT redo_in_progress
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(BASE)
    .fetch_one(scratch.pool())
    .await?;
    assert!(!redo_in_progress);

    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn base_drpc_seam_cannot_be_moved_by_verify_redo_configuration() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_base_fixed_seam").await?;
    seed_chain(scratch.pool(), BASE, 8, 7, 5, 1).await?;
    let reference = Arc::new(FixtureReferences::new([reference_log(BASE, 1)]));
    let runner = verifier_runner(&scratch, reference, Arc::new(CompleteLivePhase)).await?;

    runner
        .run_chain(&base_chain(true)?, CancellationToken::new())
        .await?;
    let error = runner
        .redo(
            &base_chain_with_drpc_start(true, BASE_COINBASE_SEAM_BLOCK + 1)?,
            RedoPhase::Phase(PhaseName::Verify),
            BlockRange::new(2, 3)?,
            CancellationToken::new(),
        )
        .await
        .expect_err("verify redo must not accept a caller-moved Base dRPC seam");
    assert_eq!(error.kind(), ErrorKind::Configuration);
    let redo_in_progress: bool = sqlx::query_scalar(
        "SELECT redo_in_progress
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(BASE)
    .fetch_one(scratch.pool())
    .await?;
    assert!(!redo_in_progress);

    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn rpc_index_mismatch_retries_once_and_advances_only_after_a_match() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_transient_index").await?;
    seed_chain(scratch.pool(), BASE, 5, 5, 5, 1).await?;
    let reference = Arc::new(FixtureReferences::new([reference_log(BASE, 1)]));
    reference
        .state
        .lock()
        .expect("fixture state lock")
        .first_log_index = Some(9);
    let runner = verifier_runner(&scratch, reference.clone(), Arc::new(CompleteLivePhase)).await?;
    runner
        .run_chain(&base_chain(true)?, CancellationToken::new())
        .await?;
    let calls = reference.calls();
    assert_eq!(calls.len(), 2);
    assert_eq!(
        calls[0], calls[1],
        "retry must preserve source and frozen range"
    );
    let state: (String, Option<i64>, Option<String>) = sqlx::query_as(
        "SELECT phase_status, current_block_number, last_error FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(BASE)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(state, ("completed".to_owned(), Some(5), None));
    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn mismatch_is_fatal_durable_and_restartable_after_wipe_and_resync() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_mismatch").await?;
    seed_chain(scratch.pool(), BASE, 5, 5, 5, 1).await?;
    let reference = Arc::new(FixtureReferences::new([reference_log(BASE, 2)]));
    let runner = verifier_runner(&scratch, reference.clone(), Arc::new(CompleteLivePhase)).await?;
    let chain = base_chain(true)?;

    let error = runner
        .run_chain(&chain, CancellationToken::new())
        .await
        .expect_err("different stored and reference log bytes must stop verification");
    assert_eq!(
        reference.calls().len(),
        2,
        "persistent mismatch gets exactly one retry"
    );
    assert_eq!(error.kind(), ErrorKind::VerificationMismatch);
    assert!(!error.is_retryable());
    for context in ["block 2", "raw_logs[0].data", "ours=0x01", "reference=0x02"] {
        assert!(
            error.to_string().contains(context),
            "missing mismatch context {context:?}: {error}"
        );
    }
    let failed: (String, Option<i64>, Option<String>) = sqlx::query_as(
        "SELECT phase_status, current_block_number, last_error
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(BASE)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(failed.0, "failed");
    assert_eq!(failed.1, None, "a mismatching batch must not advance");
    let durable = failed.2.expect("fatal mismatch context must be durable");
    assert!(durable.starts_with("verification mismatch: "));
    assert!(durable.contains("block 2 field raw_logs[0].data"));

    wipe_and_resync_log(scratch.pool(), BASE, 2).await?;
    runner.run_chain(&chain, CancellationToken::new()).await?;
    let repaired: (String, String, i64, Option<String>) = sqlx::query_as(
        "SELECT phase_status, verification_level, current_block_number, last_error
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(BASE)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        repaired,
        ("completed".to_owned(), "cross_checked".to_owned(), 5, None,)
    );

    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn mismatch_marks_a_caught_up_live_phase_failed() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_completed_live_mismatch").await?;
    seed_chain(scratch.pool(), BASE, 5, 5, 5, 1).await?;
    let gate = VerificationGate::default();
    let reference = Arc::new(FixtureReferences::gated(
        [reference_log(BASE, 2)],
        gate.clone(),
    ));
    let database = scratch.runner();
    let verification_database = scratch.verification_database(2).await?;
    let phases = PhaseSet::with_ingest_interpret_project_and_live(
        Arc::new(LoopbackPhase::new(PhaseName::Ingest)),
        Arc::new(LoopbackPhase::new(PhaseName::Interpret)),
        Arc::new(LoopbackPhase::new(PhaseName::Project)),
        Arc::new(VerifyPhase::with_reference_provider(
            verification_database,
            reference,
        )),
        Arc::new(CompleteLivePhase),
    )?;
    let runner = Arc::new(PhaseRunner::new(
        database,
        phases,
        CapacityGuard::system(CapacityConfig::default()),
        "production-verify-completed-live-mismatch",
        TimingConfig {
            live_poll_interval: Duration::from_secs(1),
            ..test_timing()
        },
    )?);
    let task = {
        let runner = Arc::clone(&runner);
        tokio::spawn(async move {
            runner
                .run_chain(&base_chain(false)?, CancellationToken::new())
                .await
        })
    };

    tokio::time::timeout(Duration::from_secs(5), gate.entered.notified()).await?;
    wait_for_phase_position(scratch.pool(), BASE, PhaseName::Live, "completed", None).await?;
    tokio::time::sleep(Duration::from_millis(50)).await;
    gate.release.notify_one();

    let error = tokio::time::timeout(Duration::from_secs(5), task)
        .await??
        .expect_err("the verification mismatch must stop the chain");
    assert_eq!(error.kind(), ErrorKind::VerificationMismatch);
    let state: (String, Option<String>) = sqlx::query_as(
        "SELECT phase_status, last_error
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'live'",
    )
    .bind(BASE)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(state.0, "failed");
    assert!(
        state
            .1
            .as_deref()
            .is_some_and(|reason| reason.contains("block 2 field raw_logs[0].data"))
    );

    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn mismatch_finishing_after_live_still_records_the_live_stop() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_live_first_mismatch").await?;
    seed_chain(scratch.pool(), BASE, 5, 5, 5, 1).await?;
    let gate = VerificationGate::default();
    let reference = Arc::new(FixtureReferences::gated(
        [reference_log(BASE, 2)],
        gate.clone(),
    ));
    let runner = Arc::new(verifier_runner(&scratch, reference, Arc::new(CompleteLivePhase)).await?);
    let task = {
        let runner = Arc::clone(&runner);
        tokio::spawn(async move {
            runner
                .run_chain(&base_chain(false)?, CancellationToken::new())
                .await
        })
    };

    tokio::time::timeout(Duration::from_secs(5), gate.entered.notified()).await?;
    wait_for_phase_position(scratch.pool(), BASE, PhaseName::Live, "completed", None).await?;
    tokio::time::sleep(Duration::from_millis(50)).await;
    gate.release.notify_one();

    let error = tokio::time::timeout(Duration::from_secs(5), task)
        .await??
        .expect_err("the late verification mismatch must stop the chain");
    assert_eq!(error.kind(), ErrorKind::VerificationMismatch);
    let state: (String, Option<String>) = sqlx::query_as(
        "SELECT phase_status, last_error
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'live'",
    )
    .bind(BASE)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(state.0, "failed");
    assert!(
        state
            .1
            .as_deref()
            .is_some_and(|reason| reason.contains("block 2 field raw_logs[0].data"))
    );

    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn mismatch_finishing_after_live_error_remains_the_fatal_context() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_live_error_mismatch").await?;
    seed_chain(scratch.pool(), BASE, 5, 5, 5, 1).await?;
    let gate = VerificationGate::default();
    let live_gate = LiveFailureGate::default();
    let reference = Arc::new(FixtureReferences::gated(
        [reference_log(BASE, 2)],
        gate.clone(),
    ));
    let runner = Arc::new(
        verifier_runner(
            &scratch,
            reference,
            Arc::new(GatedFailingLivePhase {
                gate: live_gate.clone(),
            }),
        )
        .await?,
    );
    let verify_entered = gate.entered.notified();
    let live_entered = live_gate.entered.notified();
    let deadline = tokio::time::Instant::now() + PHASE_COORDINATION_TEST_TIMEOUT;
    let task = {
        let runner = Arc::clone(&runner);
        tokio::spawn(async move {
            runner
                .run_chain(&base_chain(false)?, CancellationToken::new())
                .await
        })
    };

    tokio::time::timeout_at(deadline, verify_entered)
        .await
        .context("Verify did not reach its comparison gate")?;
    tokio::time::timeout_at(deadline, live_entered)
        .await
        .context("Live did not reach its failure gate")?;
    live_gate.release.notify_one();
    wait_for_phase_position_until(
        scratch.pool(),
        BASE,
        PhaseName::Live.as_str(),
        "failed",
        deadline,
    )
    .await?;
    gate.release.notify_one();

    let error = tokio::time::timeout_at(deadline, task)
        .await
        .context("Verify did not preserve its late mismatch after Live failed")??
        .expect_err("a late mismatch must remain the fatal chain error");
    assert_eq!(error.kind(), ErrorKind::VerificationMismatch);
    assert!(error.to_string().contains("fixture live failed first"));
    let last_error: String = sqlx::query_scalar(
        "SELECT last_error
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'live'",
    )
    .bind(BASE)
    .fetch_one(scratch.pool())
    .await?;
    assert!(last_error.contains("block 2 field raw_logs[0].data"));

    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn drpc_backed_base_cannot_persist_node_checked() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_label_cap").await?;
    seed_ingest_identities(scratch.pool(), BASE).await?;
    seed_lineage_and_heads(scratch.pool(), BASE, 5, 5, 5).await?;
    let phases = PhaseSet::new([
        Arc::new(LoopbackPhase::new(PhaseName::Ingest)) as Arc<dyn Phase>,
        Arc::new(LoopbackPhase::new(PhaseName::Interpret)),
        Arc::new(LoopbackPhase::new(PhaseName::Project)),
        Arc::new(ClaimingVerifyPhase {
            level: VerificationLevel::NodeChecked,
        }),
        Arc::new(CompleteLivePhase),
    ])?;
    let runner = PhaseRunner::new(
        scratch.runner(),
        phases,
        CapacityGuard::system(CapacityConfig::default()),
        "production-verify-label-cap",
        test_timing(),
    )?;

    let error = runner
        .run_chain(&base_chain(true)?, CancellationToken::new())
        .await
        .expect_err("the persistence boundary must reject a dRPC node-check claim");
    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert!(
        error
            .to_string()
            .contains("chain-specific verification path earns at most cross_checked")
    );
    let state: (String, Option<String>, Option<i64>) = sqlx::query_as(
        "SELECT phase_status, verification_level, current_block_number
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(BASE)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(state, ("failed".to_owned(), None, None));

    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn sepolia_no_comparison_cannot_report_cross_checked_or_enter_live() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_sepolia_level_guard").await?;
    seed_ingest_cursor(scratch.pool(), SEPOLIA, "drpc-intake", 5).await?;
    seed_lineage_and_heads(scratch.pool(), SEPOLIA, 5, 5, 5).await?;
    let live_calls = Arc::new(AtomicUsize::new(0));
    let phases = PhaseSet::new([
        Arc::new(LoopbackPhase::new(PhaseName::Ingest)) as Arc<dyn Phase>,
        Arc::new(LoopbackPhase::new(PhaseName::Interpret)),
        Arc::new(LoopbackPhase::new(PhaseName::Project)),
        Arc::new(ClaimingVerifyPhase {
            level: VerificationLevel::CrossChecked,
        }),
        Arc::new(CountingLivePhase {
            calls: Arc::clone(&live_calls),
        }),
    ])?;
    let runner = PhaseRunner::new(
        scratch.runner(),
        phases,
        CapacityGuard::system(CapacityConfig::default()),
        "production-verify-sepolia-level-guard",
        test_timing(),
    )?;

    let error = runner
        .run_chain(&sepolia_chain()?, CancellationToken::new())
        .await
        .expect_err("a provider-trusted Sepolia pass cannot claim an independent comparison");
    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert!(
        error
            .to_string()
            .contains("chain-specific verification path earns at most quick_synced")
    );
    assert_eq!(live_calls.load(Ordering::SeqCst), 0);
    let state: (String, Option<String>, Option<i64>) = sqlx::query_as(
        "SELECT phase_status, verification_level, current_block_number
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(state, ("failed".to_owned(), None, None));

    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn verify_redo_rechecks_the_requested_range_and_persists_its_level() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_redo").await?;
    seed_chain(scratch.pool(), BASE, 5, 5, 5, 1).await?;
    let reference = Arc::new(FixtureReferences::new([reference_log(BASE, 1)]));
    let runner = verifier_runner(&scratch, reference.clone(), Arc::new(CompleteLivePhase)).await?;
    let chain = base_chain(true)?;
    runner.run_chain(&chain, CancellationToken::new()).await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET verification_level = 'quick_synced'
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(BASE)
    .execute(scratch.pool())
    .await?;
    reference.clear_calls();
    reference.set_log_data(BASE, 2);

    let mismatch = runner
        .redo(
            &chain,
            RedoPhase::Phase(PhaseName::Verify),
            BlockRange::new(2, 3)?,
            CancellationToken::new(),
        )
        .await
        .expect_err("a redo mismatch must retain resumable redo state");
    assert_eq!(mismatch.kind(), ErrorKind::VerificationMismatch);
    let failed_redo: (bool, Option<i64>, Option<String>) = sqlx::query_as(
        "SELECT redo_in_progress, redo_current_block_number, last_error
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(BASE)
    .fetch_one(scratch.pool())
    .await?;
    assert!(failed_redo.0);
    assert_eq!(failed_redo.1, None);
    assert!(
        failed_redo
            .2
            .as_deref()
            .is_some_and(|error| error.contains("block 2 field raw_logs[0].data"))
    );

    wipe_and_resync_log(scratch.pool(), BASE, 2).await?;

    runner
        .redo(
            &chain,
            RedoPhase::Phase(PhaseName::Verify),
            BlockRange::new(2, 3)?,
            CancellationToken::new(),
        )
        .await?;

    assert_eq!(
        reference.calls(),
        vec![
            ReferenceCall {
                chain_id: BASE.to_owned(),
                source_key: "drpc-reference".to_owned(),
                provider_kind: VerificationProviderKind::IndependentRpc,
                level: VerificationLevel::CrossChecked,
                from: 2,
                to: 3,
            },
            ReferenceCall {
                chain_id: BASE.to_owned(),
                source_key: "drpc-reference".to_owned(),
                provider_kind: VerificationProviderKind::IndependentRpc,
                level: VerificationLevel::CrossChecked,
                from: 2,
                to: 3,
            },
            ReferenceCall {
                chain_id: BASE.to_owned(),
                source_key: "drpc-reference".to_owned(),
                provider_kind: VerificationProviderKind::IndependentRpc,
                level: VerificationLevel::CrossChecked,
                from: 2,
                to: 3,
            },
        ]
    );
    let state: (String, String, i64, bool) = sqlx::query_as(
        "SELECT phase_status, verification_level, current_block_number, redo_in_progress
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(BASE)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        state,
        ("completed".to_owned(), "quick_synced".to_owned(), 5, false)
    );

    drop(runner);
    scratch.cleanup().await
}

// The redo's last batch is recorded and the write that completes the redo fails once. A process
// that ends between the two leaves the same row for the next run of the command.
#[tokio::test]
async fn verify_redo_is_completed_after_a_failure_that_follows_its_last_batch() -> Result<()> {
    // This process compared the range itself, so its retry compares only the last block again.
    assert_eq!(
        compared_when_completion_fails_once(false).await?,
        [(2, 3), (3, 3)]
    );
    // By the time of the retry, a manifest sync has another event watched over the range.
    assert_eq!(
        compared_when_completion_fails_once(true).await?,
        [(2, 3), (2, 3)]
    );
    Ok(())
}

async fn compared_when_completion_fails_once(watches_more: bool) -> Result<Vec<(i64, i64)>> {
    let scratch = ScratchDatabase::create("production_verify_redo_last_batch").await?;
    seed_chain(scratch.pool(), BASE, 5, 5, 5, 1).await?;
    let reference = Arc::new(FixtureReferences::new([reference_log(BASE, 1)]));
    let attempts = Arc::new(AtomicUsize::new(0));
    let runner = verifier_runner(&scratch, reference.clone(), Arc::new(CompleteLivePhase))
        .await?
        .with_before_phase_context({
            let (pool, attempts) = (scratch.pool().clone(), Arc::clone(&attempts));
            move |phase| {
                let (pool, attempts) = (pool.clone(), Arc::clone(&attempts));
                async move {
                    if phase == PhaseName::Verify
                        && attempts.fetch_add(1, Ordering::SeqCst) == 1
                        && watches_more
                    {
                        watch_another_event(&pool, BASE)
                            .await
                            .expect("the manifest takes another event");
                    }
                }
            }
        });
    let chain = base_chain(true)?;
    runner.run_chain(&chain, CancellationToken::new()).await?;
    // A sequence keeps its value when the failed write rolls back.
    sqlx::raw_sql(
        "CREATE SEQUENCE bigname_phase.redo_completions;
         CREATE FUNCTION bigname_phase.refuse_first_redo_completion() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN
             IF nextval('bigname_phase.redo_completions') = 1 THEN
                 RAISE EXCEPTION 'injected failure of the completion';
             END IF;
             RETURN NEW;
         END $$;
         CREATE TRIGGER refuse_first_redo_completion BEFORE UPDATE ON chain_phase_state
         FOR EACH ROW
         WHEN (OLD.phase_name = 'verify' AND OLD.redo_in_progress AND NOT NEW.redo_in_progress)
         EXECUTE FUNCTION bigname_phase.refuse_first_redo_completion()",
    )
    .execute(scratch.pool())
    .await?;
    reference.clear_calls();
    attempts.store(0, Ordering::SeqCst);

    runner
        .redo(
            &chain,
            RedoPhase::Phase(PhaseName::Verify),
            BlockRange::new(2, 3)?,
            CancellationToken::new(),
        )
        .await?;

    let completions: i64 =
        sqlx::query_scalar("SELECT last_value FROM bigname_phase.redo_completions")
            .fetch_one(scratch.pool())
            .await?;
    assert_eq!(completions, 2);
    let ranges = reference
        .calls()
        .iter()
        .map(|call| (call.from, call.to))
        .collect();
    let state: (String, bool, i64) = sqlx::query_as(
        "SELECT phase_status, redo_in_progress, current_block_number
         FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(BASE)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(state, ("completed".to_owned(), false, 5));

    drop(runner);
    scratch.cleanup().await?;
    Ok(ranges)
}

async fn watch_another_event(pool: &sqlx::PgPool, chain_id: &str) -> Result<()> {
    let approval = json!([{
        "name": "Approval",
        "fragment": "event Approval(address indexed owner,address indexed spender,uint256 value)",
        "emitter_roles": [],
        "normalized_events": []
    }]);
    sqlx::query(
        "UPDATE manifest_versions
         SET manifest_payload = jsonb_set(
             manifest_payload, '{abi,events}', manifest_payload->'abi'->'events' || $2)
         WHERE chain_id = $1",
    )
    .bind(chain_id)
    .bind(approval)
    .execute(pool)
    .await?;
    Ok(())
}

/// The rewind leaves Project work of its own. A runner that finished the redo with it would accept
/// from the intake alone what the reference contradicts.
#[tokio::test]
async fn a_verify_redo_mismatch_outlives_a_rewind_and_a_start_without_the_reference() -> Result<()>
{
    let scratch = ScratchDatabase::create("production_verify_redo_mismatch_rewind").await?;
    let pool = scratch.pool();
    seed_lineage_and_heads(pool, SEPOLIA, 8, 7, 5).await?;
    seed_ingest_cursor(pool, SEPOLIA, "drpc-intake", 8).await?;
    seed_watch_manifest(pool, SEPOLIA).await?;
    insert_log(pool, SEPOLIA, 1).await?;
    seed_completed_spine_prerequisites(pool, SEPOLIA, 8).await?;
    let reference = Arc::new(FixtureReferences::new([reference_log(SEPOLIA, 1)]));
    let runner = verifier_runner(&scratch, reference.clone(), Arc::new(CompleteLivePhase)).await?;
    let independent = sepolia_independent_chain()?;
    runner
        .run_chain(&independent, CancellationToken::new())
        .await?;
    reference.set_log_data(SEPOLIA, 2);
    runner
        .redo(
            &independent,
            RedoPhase::Phase(PhaseName::Verify),
            BlockRange::new(0, 5)?,
            CancellationToken::new(),
        )
        .await
        .expect_err("the reference holds another log");
    let verify_row = "SELECT redo_in_progress, last_error, verification_level
         FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'verify'";
    let recorded: (bool, String, String) = sqlx::query_as(verify_row)
        .bind(SEPOLIA)
        .fetch_one(pool)
        .await?;
    assert!(
        recorded.0 && recorded.1.ends_with("ours=0x01, reference=0x02"),
        "{recorded:?}"
    );

    let ancestor = BlockMarker::new(7, block_hash(SEPOLIA, 7))?;
    rewind_to_ancestor(&scratch.runner(), SEPOLIA, ancestor.clone()).await?;
    // Live fetches the rewound block again.
    publish_heads(
        pool,
        SEPOLIA,
        &HeadMarkers {
            latest: BlockMarker::new(8, block_hash(SEPOLIA, 8))?,
            safe: Some(ancestor),
            finalized: Some(BlockMarker::new(5, block_hash(SEPOLIA, 5))?),
        },
    )
    .await?;
    let stopped = runner
        .run_chain(&sepolia_chain()?, CancellationToken::new())
        .await
        .expect_err("the redo is the operator's to finish");
    assert!(
        stopped
            .to_string()
            .contains("--phase verify --from-block 0 --to-block 5"),
        "{stopped}"
    );
    let retained: (bool, String, String) = sqlx::query_as(verify_row)
        .bind(SEPOLIA)
        .fetch_one(pool)
        .await?;
    assert_eq!(retained, recorded);

    reference.set_log_data(SEPOLIA, 1);
    runner
        .redo(
            &independent,
            RedoPhase::Phase(PhaseName::Verify),
            BlockRange::new(0, 5)?,
            CancellationToken::new(),
        )
        .await?;
    let status: String = sqlx::query_scalar(
        "SELECT phase_status FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .fetch_one(pool)
    .await?;
    assert_eq!(status, "completed");

    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn successful_verify_redo_clears_unconfigured_settlement_without_normal_pass() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_redo_clears_settlement").await?;
    seed_lineage_and_heads(scratch.pool(), SEPOLIA, 8, 7, 5).await?;
    seed_ingest_cursor(scratch.pool(), SEPOLIA, "drpc-intake", 8).await?;
    seed_completed_spine_prerequisites(scratch.pool(), SEPOLIA, 8).await?;
    let live_calls = Arc::new(AtomicUsize::new(0));
    let runner = sepolia_verifier_runner(&scratch, Arc::clone(&live_calls)).await?;
    let chain = sepolia_chain()?;
    runner.run_chain(&chain, CancellationToken::new()).await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'running', started_at = now(), finished_at = NULL, updated_at = now()
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .execute(scratch.pool())
    .await?;

    let runtime = RuntimeConfig::new(
        "production-verify-redo-settlement",
        vec![base_chain(false)?],
        CapacityConfig::default(),
        test_timing(),
    )?;
    let cancellation = CancellationToken::new();
    cancellation.cancel();
    Arc::new(runner.clone()).run(&runtime, cancellation).await?;
    let settled: (String, Option<bool>) = sqlx::query_as(
        "SELECT phase_status, settled_while_unconfigured
         FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(settled, ("completed".to_owned(), Some(true)));

    runner
        .redo(
            &chain,
            RedoPhase::Phase(PhaseName::Verify),
            BlockRange::new(0, 5)?,
            CancellationToken::new(),
        )
        .await?;
    let completed: (String, Option<bool>, bool, Option<String>) = sqlx::query_as(
        "SELECT phase_status, settled_while_unconfigured,
                redo_in_progress, verification_level
         FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        completed,
        (
            "completed".to_owned(),
            None,
            false,
            Some("quick_synced".to_owned()),
        ),
        "successful Verify redo must clear settlement provenance atomically"
    );
    let status = bigname_storage::load_phase_indexing_status(
        scratch.pool(),
        bigname_storage::PROJECT_PUBLICATION_LAG_TOLERANCE_BLOCKS,
    )
    .await?;
    let sepolia = status
        .chains
        .iter()
        .find(|row| row.chain_id == SEPOLIA)
        .expect("Sepolia status row");
    assert!(!sepolia.any_phase_settled_while_unconfigured);

    runner.run_chain(&chain, CancellationToken::new()).await?;
    let after_restart: (String, Option<bool>, bool, Option<String>) = sqlx::query_as(
        "SELECT phase_status, settled_while_unconfigured,
                redo_in_progress, verification_level
         FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        after_restart, completed,
        "ordinary phase start must accept the cleared, revalidated Verify completion"
    );

    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn verify_redo_finalization_uses_the_phase_lock_connection() -> Result<()> {
    const FINISH_BLOCK_LOCK_CLASS: i32 = 427;
    const FINISH_BLOCK_LOCK_ID: i32 = 3;
    let scratch = ScratchDatabase::create("production_verify_redo_settlement_lock_loss").await?;
    seed_lineage_and_heads(scratch.pool(), SEPOLIA, 8, 7, 5).await?;
    seed_ingest_cursor(scratch.pool(), SEPOLIA, "drpc-intake", 8).await?;
    seed_completed_spine_prerequisites(scratch.pool(), SEPOLIA, 8).await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'completed', verification_level = 'quick_synced',
             current_block_number = 5, current_block_hash = $2,
             target_block_number = 5, target_block_hash = $2,
             settled_while_unconfigured = TRUE,
             started_at = now(), finished_at = now()
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .bind(block_hash(SEPOLIA, 5))
    .execute(scratch.pool())
    .await?;
    let phases = PhaseSet::new([
        Arc::new(LoopbackPhase::new(PhaseName::Ingest)) as Arc<dyn Phase>,
        Arc::new(LoopbackPhase::new(PhaseName::Interpret)),
        Arc::new(LoopbackPhase::new(PhaseName::Project)),
        Arc::new(FixedQuickSyncVerifyPhase),
        Arc::new(LoopbackPhase::new(PhaseName::Live)),
    ])?;
    let runner = PhaseRunner::new(
        scratch.runner(),
        phases,
        CapacityGuard::system(CapacityConfig::default()),
        "production-verify-redo-settlement-lock-loss",
        test_timing(),
    )?;
    let chain = sepolia_chain()?;
    sqlx::query(
        "CREATE FUNCTION test_block_verify_redo_finish() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN
             IF OLD.chain_id = 'ethereum-sepolia'
                AND OLD.phase_name = 'verify'
                AND OLD.redo_in_progress
                AND NOT NEW.redo_in_progress THEN
                 PERFORM pg_advisory_lock(427, 3);
             END IF;
             RETURN NEW;
         END
         $$",
    )
    .execute(scratch.pool())
    .await?;
    sqlx::query(
        "CREATE TRIGGER test_block_verify_redo_finish
         BEFORE UPDATE ON chain_phase_state
         FOR EACH ROW EXECUTE FUNCTION test_block_verify_redo_finish()",
    )
    .execute(scratch.pool())
    .await?;
    let mut finish_blocker = scratch.pool().acquire().await?;
    sqlx::query("SELECT pg_advisory_lock($1, $2)")
        .bind(FINISH_BLOCK_LOCK_CLASS)
        .bind(FINISH_BLOCK_LOCK_ID)
        .execute(&mut *finish_blocker)
        .await?;

    let redo_runner = Arc::new(runner.clone());
    let mut redo = tokio::spawn(async move {
        redo_runner
            .redo(
                &chain,
                RedoPhase::Phase(PhaseName::Verify),
                BlockRange::new(0, 5)?,
                CancellationToken::new(),
            )
            .await
    });
    tokio::select! {
        result = &mut redo => {
            let result = result?;
            anyhow::bail!("redo finished before its finalization write was blocked: {result:?}");
        }
        waiting = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let waiting: bool = sqlx::query_scalar(
                    "SELECT EXISTS (
                         SELECT 1 FROM pg_locks
                         WHERE locktype = 'advisory'
                           AND NOT granted
                           AND classid = 427
                           AND objid = 3
                           AND objsubid = 2
                     )",
                )
                .fetch_one(scratch.pool())
                .await?;
                if waiting {
                    return Ok::<(), anyhow::Error>(());
                }
                tokio::task::yield_now().await;
            }
        }) => waiting??,
    }
    let phase_lock_pid: i32 = sqlx::query_scalar(
        "SELECT pid FROM pg_locks
         WHERE locktype = 'advisory' AND NOT granted
           AND classid = 427 AND objid = 3 AND objsubid = 2
         LIMIT 1",
    )
    .fetch_one(scratch.pool())
    .await?;
    let finalizer_holds_phase_lock: bool = sqlx::query_scalar(
        "SELECT EXISTS (
             SELECT 1 FROM pg_locks
             WHERE pid = $1
               AND locktype = 'advisory'
               AND granted
         )",
    )
    .bind(phase_lock_pid)
    .fetch_one(scratch.pool())
    .await?;
    assert!(
        finalizer_holds_phase_lock,
        "the blocked redo finalizer must be the advisory-lock owner"
    );
    let unlocked: bool = sqlx::query_scalar("SELECT pg_advisory_unlock($1, $2)")
        .bind(FINISH_BLOCK_LOCK_CLASS)
        .bind(FINISH_BLOCK_LOCK_ID)
        .fetch_one(&mut *finish_blocker)
        .await?;
    assert!(unlocked);
    drop(finish_blocker);

    tokio::time::timeout(Duration::from_secs(2), redo).await???;
    let completed: (String, Option<bool>, bool) = sqlx::query_as(
        "SELECT phase_status, settled_while_unconfigured, redo_in_progress
         FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        completed,
        ("completed".to_owned(), None, false),
        "successful finalization on the lock connection must clear the marker atomically"
    );

    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn partial_verify_redo_keeps_unconfigured_settlement_until_normal_resume() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_partial_redo_settlement").await?;
    seed_incomplete_completed_verify(scratch.pool(), true).await?;
    let live_calls = Arc::new(AtomicUsize::new(0));
    let runner = sepolia_verifier_runner(&scratch, Arc::clone(&live_calls)).await?;
    let chain = sepolia_chain()?;

    runner
        .redo(
            &chain,
            RedoPhase::Phase(PhaseName::Verify),
            BlockRange::new(0, 4)?,
            CancellationToken::new(),
        )
        .await?;
    let after_partial_redo: (String, Option<bool>, i64, i64, Option<String>) = sqlx::query_as(
        "SELECT phase_status, settled_while_unconfigured,
                    current_block_number, target_block_number, verification_level
             FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        after_partial_redo,
        (
            "completed".to_owned(),
            Some(true),
            4,
            5,
            Some("quick_synced".to_owned()),
        ),
        "redoing an already-processed prefix must retain evidence that Verify is incomplete"
    );
    let status_after_partial_redo = bigname_storage::load_phase_indexing_status(
        scratch.pool(),
        bigname_storage::PROJECT_PUBLICATION_LAG_TOLERANCE_BLOCKS,
    )
    .await?;
    let sepolia_after_partial_redo = status_after_partial_redo
        .chains
        .iter()
        .find(|row| row.chain_id == SEPOLIA)
        .expect("Sepolia status row after partial redo");
    assert!(sepolia_after_partial_redo.any_phase_settled_while_unconfigured);

    runner.run_chain(&chain, CancellationToken::new()).await?;
    let after_resume: (String, Option<bool>, i64, i64, Option<String>) = sqlx::query_as(
        "SELECT phase_status, settled_while_unconfigured,
                current_block_number, target_block_number, verification_level
         FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        after_resume,
        (
            "completed".to_owned(),
            None,
            5,
            5,
            Some("quick_synced".to_owned()),
        ),
        "the next normal pass must resume Verify and clear settlement evidence only at completion"
    );
    assert_eq!(live_calls.load(Ordering::SeqCst), 1);
    let status_after_resume = bigname_storage::load_phase_indexing_status(
        scratch.pool(),
        bigname_storage::PROJECT_PUBLICATION_LAG_TOLERANCE_BLOCKS,
    )
    .await?;
    let sepolia_after_resume = status_after_resume
        .chains
        .iter()
        .find(|row| row.chain_id == SEPOLIA)
        .expect("Sepolia status row after resume");
    assert!(!sepolia_after_resume.any_phase_settled_while_unconfigured);

    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn sepolia_verify_redo_rejects_an_extra_persisted_ingest_source() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_redo_extra_ingest_source").await?;
    seed_lineage_and_heads(scratch.pool(), SEPOLIA, 8, 7, 5).await?;
    seed_ingest_cursor(scratch.pool(), SEPOLIA, "drpc-intake", 8).await?;
    seed_completed_spine_prerequisites(scratch.pool(), SEPOLIA, 8).await?;
    let live_calls = Arc::new(AtomicUsize::new(0));
    let runner = sepolia_verifier_runner(&scratch, Arc::clone(&live_calls)).await?;
    let chain = sepolia_chain_with_key("drpc-intake")?;
    runner.run_chain(&chain, CancellationToken::new()).await?;
    assert_eq!(live_calls.load(Ordering::SeqCst), 1);

    seed_ingest_cursor(scratch.pool(), SEPOLIA, "retired-drpc-intake", 8).await?;
    let result = runner
        .redo(
            &chain,
            RedoPhase::Phase(PhaseName::Verify),
            BlockRange::new(0, 5)?,
            CancellationToken::new(),
        )
        .await;

    let error = result.expect_err("Verify redo must reject an extra persisted intake source");
    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert!(
        error.to_string().contains("persisted ingest source keys"),
        "{error}"
    );

    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn partial_sepolia_verify_redo_revalidates_the_retained_completion_target() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_partial_redo_retained_target").await?;
    seed_lineage_and_heads(scratch.pool(), SEPOLIA, 8, 7, 5).await?;
    seed_ingest_cursor(scratch.pool(), SEPOLIA, "drpc-intake", 8).await?;
    seed_completed_spine_prerequisites(scratch.pool(), SEPOLIA, 8).await?;
    let live_calls = Arc::new(AtomicUsize::new(0));
    let runner = sepolia_verifier_runner(&scratch, Arc::clone(&live_calls)).await?;
    let chain = sepolia_chain()?;
    runner.run_chain(&chain, CancellationToken::new()).await?;

    let mut parent_hash = block_hash(SEPOLIA, 3);
    for number in 4..=8 {
        let fork_hash = format!("{SEPOLIA}-partial-redo-fork-{number}");
        sqlx::query(
            "INSERT INTO chain_lineage (
                 chain_id, block_hash, parent_hash, block_number,
                 block_timestamp, canonicality_state
             ) VALUES ($1, $2, $3, $4, to_timestamp($4), 'orphaned')",
        )
        .bind(SEPOLIA)
        .bind(&fork_hash)
        .bind(&parent_hash)
        .bind(number)
        .execute(scratch.pool())
        .await?;
        parent_hash = fork_hash;
    }
    sqlx::query(
        "UPDATE ingest_cursors
         SET last_processed_block_hash = $2
         WHERE chain_id = $1 AND source_key = 'drpc-intake'",
    )
    .bind(SEPOLIA)
    .bind(parent_hash)
    .execute(scratch.pool())
    .await?;

    let error = runner
        .redo(
            &chain,
            RedoPhase::Phase(PhaseName::Verify),
            BlockRange::new(0, 3)?,
            CancellationToken::new(),
        )
        .await
        .expect_err("a partial redo must revalidate the retained full Verify target");
    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert!(error.to_string().contains("finalized block 5"), "{error}");
    let redo_in_progress: bool = sqlx::query_scalar(
        "SELECT redo_in_progress
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .fetch_one(scratch.pool())
    .await?;
    assert!(redo_in_progress);

    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn full_verify_redo_updates_the_full_extent_level() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_full_redo_level").await?;
    seed_chain(scratch.pool(), BASE, 5, 5, 5, 1).await?;
    let reference = Arc::new(FixtureReferences::new([reference_log(BASE, 1)]));
    let runner = verifier_runner(&scratch, reference, Arc::new(CompleteLivePhase)).await?;
    let chain = base_chain(true)?;
    runner.run_chain(&chain, CancellationToken::new()).await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET verification_level = 'quick_synced'
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(BASE)
    .execute(scratch.pool())
    .await?;

    runner
        .redo(
            &chain,
            RedoPhase::Phase(PhaseName::Verify),
            BlockRange::new(0, 5)?,
            CancellationToken::new(),
        )
        .await?;

    let state: (String, i64, bool) = sqlx::query_as(
        "SELECT verification_level, current_block_number, redo_in_progress
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(BASE)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(state, ("cross_checked".to_owned(), 5, false));

    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn partial_verify_redo_persists_the_weaker_current_role_level() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_partial_redo_weaker_level").await?;
    seed_lineage_and_heads(scratch.pool(), SEPOLIA, 8, 7, 5).await?;
    seed_ingest_cursor(scratch.pool(), SEPOLIA, "drpc-intake", 8).await?;
    seed_completed_spine_prerequisites(scratch.pool(), SEPOLIA, 8).await?;
    sqlx::query(
        "UPDATE chain_phase_state SET phase_status = 'completed',
             verification_level = 'cross_checked', current_block_number = 5,
             current_block_hash = $2, target_block_number = 5, target_block_hash = $2,
             started_at = now(), finished_at = now()
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .bind(block_hash(SEPOLIA, 5))
    .execute(scratch.pool())
    .await?;
    let runner = sepolia_verifier_runner(&scratch, Arc::new(AtomicUsize::new(0))).await?;

    let logs = CapturedLogs::default();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .without_time()
        .with_writer(logs.clone())
        .finish();
    runner
        .redo(
            &sepolia_chain()?,
            RedoPhase::Phase(PhaseName::Verify),
            BlockRange::new(0, 4)?,
            CancellationToken::new(),
        )
        .with_subscriber(subscriber)
        .await?;

    let level: String = sqlx::query_scalar(
        "SELECT verification_level FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(level, "quick_synced");
    assert_role_downgrade_log(&logs.text(), SEPOLIA, "cross_checked", "quick_synced");

    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn failed_partial_verify_redo_does_not_log_an_unpersisted_downgrade() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_failed_partial_redo_level").await?;
    seed_sparse_verify_boundaries(scratch.pool()).await?;
    sqlx::query(
        "INSERT INTO chain_lineage (
             chain_id, block_hash, parent_hash, block_number,
             block_timestamp, canonicality_state
         ) VALUES ($1, $2, $3, $4, to_timestamp($4), 'finalized')",
    )
    .bind(SEPOLIA)
    .bind(block_hash(SEPOLIA, FIRST_VERIFY_BATCH_END + 1))
    .bind(block_hash(SEPOLIA, FIRST_VERIFY_BATCH_END))
    .bind(FIRST_VERIFY_BATCH_END + 1)
    .execute(scratch.pool())
    .await?;
    seed_ingest_cursor(
        scratch.pool(),
        SEPOLIA,
        "drpc-intake",
        MULTI_BATCH_VERIFY_TARGET + 1,
    )
    .await?;
    seed_completed_spine_prerequisites(scratch.pool(), SEPOLIA, MULTI_BATCH_VERIFY_TARGET).await?;
    sqlx::query(
        "UPDATE chain_phase_state SET phase_status = 'completed',
             verification_level = 'cross_checked', current_block_number = $2,
             current_block_hash = $3, target_block_number = $2, target_block_hash = $3,
             started_at = now(), finished_at = now()
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .bind(MULTI_BATCH_VERIFY_TARGET)
    .bind(block_hash(SEPOLIA, MULTI_BATCH_VERIFY_TARGET))
    .execute(scratch.pool())
    .await?;
    let cancellation = CancellationToken::new();
    let hook_cancellation = cancellation.clone();
    let runner = sepolia_verifier_runner(&scratch, Arc::new(AtomicUsize::new(0)))
        .await?
        .with_before_redo_progress_write(move || {
            let hook_cancellation = hook_cancellation.clone();
            async move {
                hook_cancellation.cancel();
            }
        });
    let logs = CapturedLogs::default();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .without_time()
        .with_writer(logs.clone())
        .finish();

    let error = runner
        .redo(
            &sepolia_chain()?,
            RedoPhase::Phase(PhaseName::Verify),
            BlockRange::new(0, FIRST_VERIFY_BATCH_END + 1)?,
            cancellation,
        )
        .with_subscriber(subscriber)
        .await
        .expect_err("cancellation after the first batch must leave the partial redo incomplete");
    let level: String = sqlx::query_scalar(
        "SELECT verification_level FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .fetch_one(scratch.pool())
    .await?;

    assert_eq!(error.kind(), ErrorKind::InvalidTransition);
    assert_eq!(level, "cross_checked");
    assert!(!logs.text().contains("verification_level_downgraded"));

    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn more_than_one_verification_only_source_is_rejected_loudly() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_multiple_references").await?;
    let reference = Arc::new(FixtureReferences::new([]));
    let phase = VerifyPhase::with_reference_provider(
        scratch.verification_database(2).await?,
        reference.clone(),
    );
    let chain = ChainConfig::new(
        SEPOLIA,
        vec![
            SourceConfig::new_with_role(
                SEPOLIA,
                "sepolia-intake",
                "drpc",
                SeedBasis::EthereumHead,
                0,
                SourceRole::Intake,
                "https://sepolia-intake.invalid",
            )?,
            SourceConfig::new_with_role(
                SEPOLIA,
                "sepolia-verify-a",
                "drpc",
                SeedBasis::EthereumHead,
                0,
                SourceRole::VerificationOnly,
                "https://sepolia-verify-a.invalid",
            )?,
            SourceConfig::new_with_role(
                SEPOLIA,
                "sepolia-verify-b",
                "drpc",
                SeedBasis::EthereumHead,
                0,
                SourceRole::VerificationOnly,
                "https://sepolia-verify-b.invalid",
            )?,
        ],
        true,
    )?;

    let error = phase
        .preflight(&chain.chain_id, &chain.sources, &RunMode::Normal)
        .expect_err("multiple verification-only sources must fail before provider preflight");
    assert_eq!(error.kind(), ErrorKind::Configuration);
    assert_eq!(
        error.to_string(),
        "chain ethereum-sepolia configures more than one verification-only source: \
         sepolia-verify-a, sepolia-verify-b"
    );
    assert_eq!(reference.preflights(), 0);

    drop(phase);
    scratch.cleanup().await
}

#[tokio::test]
async fn verification_only_endpoint_equal_to_intake_is_rejected() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_base_reth_unsupported").await?;
    seed_chain(scratch.pool(), BASE, 5, 5, 5, 1).await?;
    let reference = Arc::new(FixtureReferences::new([reference_log(BASE, 1)]));
    let runner = verifier_runner(&scratch, reference.clone(), Arc::new(CompleteLivePhase)).await?;
    runner
        .run_chain(&base_chain(true)?, CancellationToken::new())
        .await?;
    reference.clear_calls();
    reference.clear_preflights();
    let error = runner
        .redo(
            &base_chain_with_reth_reference()?,
            RedoPhase::Phase(PhaseName::Verify),
            BlockRange::new(0, 5)?,
            CancellationToken::new(),
        )
        .await
        .expect_err("Base local-reth verification must fail during configuration validation");
    assert_eq!(error.kind(), ErrorKind::Configuration);
    assert!(
        error.to_string().contains("base-mainnet with reth_db"),
        "{error}"
    );
    assert!(
        error.to_string().contains("OP Stack") && error.to_string().contains("Ethereum-primitives"),
        "{error}"
    );
    assert!(reference.calls().is_empty());
    let state: (String, String, bool) = sqlx::query_as(
        "SELECT phase_status, verification_level, redo_in_progress
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(BASE)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        state,
        ("completed".to_owned(), "cross_checked".to_owned(), false)
    );
    let shared_endpoint = "https://shared-secret.invalid";
    let error = runner
        .redo(
            &sepolia_role_chain(shared_endpoint, shared_endpoint)?,
            RedoPhase::Phase(PhaseName::Verify),
            BlockRange::new(0, 0)?,
            CancellationToken::new(),
        )
        .await
        .expect_err("same-endpoint source roles must fail before Verify redo state");
    assert_eq!(error.kind(), ErrorKind::Configuration);
    assert!(error.to_string().contains("drpc-intake"));
    assert!(error.to_string().contains("sepolia-verify"));
    assert!(!error.to_string().contains(shared_endpoint));
    assert_eq!(reference.preflights(), 0);
    assert!(reference.calls().is_empty());
    let state_rows: i64 =
        sqlx::query_scalar("SELECT count(*) FROM chain_phase_state WHERE chain_id = $1")
            .bind(SEPOLIA)
            .fetch_one(scratch.pool())
            .await?;
    assert_eq!(state_rows, 0);
    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn verification_endpoint_trailing_slash_alias_is_rejected() -> Result<()> {
    assert_endpoint_alias_rejected(
        "production_verify_endpoint_trailing_slash_alias",
        "https://rpc.example",
        "https://rpc.example/",
    )
    .await
}

#[tokio::test]
async fn verification_endpoint_non_root_trailing_slash_alias_is_rejected() -> Result<()> {
    assert_endpoint_alias_rejected(
        "production_verify_endpoint_non_root_trailing_alias",
        "https://rpc.example/rpc",
        "https://rpc.example/rpc/",
    )
    .await
}

#[tokio::test]
async fn verification_endpoint_default_port_alias_is_rejected() -> Result<()> {
    assert_endpoint_alias_rejected(
        "production_verify_endpoint_default_port_alias",
        "https://rpc.example:443/",
        "https://rpc.example/",
    )
    .await
}

#[tokio::test]
async fn verification_endpoint_case_and_percent_encoding_alias_is_rejected() -> Result<()> {
    assert_endpoint_alias_rejected(
        "production_verify_endpoint_percent_alias",
        "https://RPC.EXAMPLE/%7eservice",
        "https://rpc.example/~service",
    )
    .await
}

#[tokio::test]
async fn verification_endpoint_distinct_non_root_paths_remain_independent() -> Result<()> {
    assert_endpoint_pair_is_independent(
        "production_verify_endpoint_distinct_non_root_paths",
        "https://rpc.example/rpc",
        "https://rpc.example/rpc2",
    )
    .await
}

#[tokio::test]
async fn verification_endpoint_double_trailing_slash_remains_independent() -> Result<()> {
    assert_endpoint_pair_is_independent(
        "production_verify_endpoint_double_trailing_slash",
        "https://rpc.example/rpc",
        "https://rpc.example/rpc//",
    )
    .await
}

#[tokio::test]
async fn verification_endpoint_root_double_slash_remains_independent() -> Result<()> {
    assert_endpoint_pair_is_independent(
        "production_verify_endpoint_root_double_slash",
        "https://rpc.example/",
        "https://rpc.example//",
    )
    .await
}

async fn assert_endpoint_alias_rejected(
    database_name: &str,
    intake_endpoint: &str,
    verification_endpoint: &str,
) -> Result<()> {
    let scratch = ScratchDatabase::create(database_name).await?;
    let reference = Arc::new(FixtureReferences::new([]));
    let phase = VerifyPhase::with_reference_provider(
        scratch.verification_database(2).await?,
        reference.clone(),
    );
    let chain = sepolia_role_chain(intake_endpoint, verification_endpoint)?;

    let error = phase
        .preflight(&chain.chain_id, &chain.sources, &RunMode::Normal)
        .expect_err("parsed aliases of one RPC endpoint must fail independence validation");

    assert_eq!(error.kind(), ErrorKind::Configuration);
    assert!(error.to_string().contains("drpc-intake"));
    assert!(error.to_string().contains("sepolia-verify"));
    assert!(!error.to_string().contains(intake_endpoint));
    assert!(!error.to_string().contains(verification_endpoint));
    assert_eq!(reference.preflights(), 0);
    drop(phase);
    scratch.cleanup().await
}

async fn assert_endpoint_pair_is_independent(
    database_name: &str,
    intake_endpoint: &str,
    verification_endpoint: &str,
) -> Result<()> {
    let scratch = ScratchDatabase::create(database_name).await?;
    let reference = Arc::new(FixtureReferences::new([]));
    let phase = VerifyPhase::with_reference_provider(
        scratch.verification_database(2).await?,
        reference.clone(),
    );
    let chain = sepolia_role_chain(intake_endpoint, verification_endpoint)?;

    phase
        .preflight(&chain.chain_id, &chain.sources, &RunMode::Normal)
        .expect("genuinely different RPC paths must remain independent");

    assert_eq!(reference.preflights(), 1);
    drop(phase);
    scratch.cleanup().await
}

#[tokio::test]
async fn verification_reth_dot_segment_alias_is_rejected() -> Result<()> {
    assert_reth_path_alias_rejected(
        "production_verify_reth_dot_segment_alias",
        "/data/reth",
        "/data/./reth",
    )
    .await
}

#[tokio::test]
async fn verification_reth_trailing_separator_alias_is_rejected() -> Result<()> {
    assert_reth_path_alias_rejected(
        "production_verify_reth_trailing_separator_alias",
        "/data/reth",
        "/data/reth/",
    )
    .await
}

#[tokio::test]
async fn verification_reth_parent_segment_alias_is_rejected() -> Result<()> {
    assert_reth_path_alias_rejected(
        "production_verify_reth_parent_segment_alias",
        "/data/reth",
        "/data/unused/../reth",
    )
    .await
}

#[tokio::test]
async fn verification_reth_relative_alias_is_rejected() -> Result<()> {
    let relative = "target/reth-alias-fixture";
    let absolute = std::env::current_dir()?.join(relative);
    assert_reth_path_alias_rejected(
        "production_verify_reth_relative_alias",
        absolute.to_string_lossy().as_ref(),
        relative,
    )
    .await
}

#[cfg(unix)]
#[tokio::test]
async fn verification_reth_symlink_alias_is_rejected() -> Result<()> {
    let root = std::env::temp_dir().join(format!("bigname-reth-alias-{}", Uuid::new_v4()));
    let datadir = root.join("reth");
    let alias = root.join("reth-link");
    std::fs::create_dir_all(&datadir)?;
    std::os::unix::fs::symlink(&datadir, &alias)?;
    let result = assert_reth_path_alias_rejected(
        "production_verify_reth_symlink_alias",
        datadir.to_string_lossy().as_ref(),
        alias.to_string_lossy().as_ref(),
    )
    .await;
    std::fs::remove_dir_all(root)?;
    result
}

async fn assert_reth_path_alias_rejected(
    database_name: &str,
    intake_path: &str,
    verification_path: &str,
) -> Result<()> {
    let scratch = ScratchDatabase::create(database_name).await?;
    let reference = Arc::new(FixtureReferences::new([]));
    let phase = VerifyPhase::with_reference_provider(
        scratch.verification_database(2).await?,
        reference.clone(),
    );
    let chain = ChainConfig::new(
        ETHEREUM,
        vec![
            SourceConfig::new_with_role(
                ETHEREUM,
                "reth-intake",
                "reth_db",
                SeedBasis::EthereumHead,
                0,
                SourceRole::Intake,
                intake_path,
            )?,
            SourceConfig::new_with_role(
                ETHEREUM,
                "reth-reference",
                "reth_db",
                SeedBasis::EthereumHead,
                0,
                SourceRole::VerificationOnly,
                verification_path,
            )?,
        ],
        false,
    )?;

    let error = phase
        .preflight(&chain.chain_id, &chain.sources, &RunMode::Normal)
        .expect_err("filesystem aliases of one reth datadir must fail independence validation");

    assert_eq!(error.kind(), ErrorKind::Configuration);
    assert_eq!(
        error.to_string(),
        "verification-only source ethereum-mainnet:reth-reference opened object configured \
         datadir resolves to the same provider location as intake source \
         ethereum-mainnet:reth-intake opened object configured datadir"
    );
    assert!(!error.to_string().contains(intake_path));
    assert!(!error.to_string().contains(verification_path));
    assert_eq!(reference.preflights(), 0);
    drop(phase);
    scratch.cleanup().await
}

#[tokio::test]
async fn verify_stays_at_finality_while_live_advances_to_head() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_live_pair").await?;
    seed_chain(scratch.pool(), BASE, 10, 7, 5, 1).await?;
    let gate = VerificationGate::default();
    let reference = Arc::new(FixtureReferences::gated(
        [reference_log(BASE, 1)],
        gate.clone(),
    ));
    let live_advanced = Arc::new(Notify::new());
    let runner = Arc::new(
        verifier_runner(
            &scratch,
            reference.clone(),
            Arc::new(HeadFollowingLivePhase {
                advanced: Arc::clone(&live_advanced),
            }),
        )
        .await?,
    );
    let cancellation = CancellationToken::new();
    let chain = base_chain(false)?;
    let task = {
        let runner = Arc::clone(&runner);
        let cancellation = cancellation.clone();
        tokio::spawn(async move { runner.run_chain(&chain, cancellation).await })
    };

    tokio::time::timeout(Duration::from_secs(5), gate.entered.notified()).await?;
    tokio::time::timeout(Duration::from_secs(5), live_advanced.notified()).await?;
    wait_for_phase_position(scratch.pool(), BASE, PhaseName::Live, "running", Some(10)).await?;
    let during_verify: (String, Option<i64>) = sqlx::query_as(
        "SELECT phase_status, current_block_number
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(BASE)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(during_verify, ("running".to_owned(), None));

    gate.release.notify_one();
    wait_for_phase_position(
        scratch.pool(),
        BASE,
        PhaseName::Verify,
        "completed",
        Some(5),
    )
    .await?;
    let live_position: i64 = sqlx::query_scalar(
        "SELECT current_block_number
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'live'",
    )
    .bind(BASE)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(live_position, 10);
    assert_eq!(reference.calls()[0].to, 5);

    cancellation.cancel();
    tokio::time::timeout(Duration::from_secs(5), task).await???;
    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn frozen_finality_fences_an_in_flight_verify_batch_from_reorg() -> Result<()> {
    let scratch = ScratchDatabase::create("production_verify_in_flight_reorg_probe").await?;
    seed_chain(scratch.pool(), BASE, 5, 5, 5, 1).await?;
    let compared = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let phases = PhaseSet::new([
        Arc::new(LoopbackPhase::new(PhaseName::Ingest)) as Arc<dyn Phase>,
        Arc::new(LoopbackPhase::new(PhaseName::Interpret)),
        Arc::new(LoopbackPhase::new(PhaseName::Project)),
        Arc::new(PauseAfterComparedVerifyBatch {
            inner: VerifyPhase::with_reference_provider(
                scratch.verification_database(2).await?,
                Arc::new(FixtureReferences::new([reference_log(BASE, 1)])),
            ),
            compared: Arc::clone(&compared),
            release: Arc::clone(&release),
        }),
        Arc::new(CompleteLivePhase),
    ])?;
    let runner = PhaseRunner::new(
        scratch.runner(),
        phases,
        CapacityGuard::system(CapacityConfig::default()),
        "production-verify-in-flight-reorg-probe",
        test_timing(),
    )?;
    let task = tokio::spawn(async move {
        runner
            .run_chain(&base_chain(true)?, CancellationToken::new())
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), compared.notified()).await?;
    let before_publication: (String, Option<i64>, bool) = sqlx::query_as(
        "SELECT phase_status, current_block_number, redo_in_progress
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(BASE)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(before_publication, ("running".to_owned(), None, false));

    for number in 2..=6 {
        sqlx::query(
            "INSERT INTO chain_lineage (
                 chain_id, block_hash, parent_hash, block_number,
                 block_timestamp, canonicality_state
             ) VALUES ($1, $2, $3, $4, to_timestamp($4), 'observed')",
        )
        .bind(BASE)
        .bind(format!("{BASE}-fork-{number}"))
        .bind(if number == 2 {
            block_hash(BASE, 1)
        } else {
            format!("{BASE}-fork-{}", number - 1)
        })
        .bind(number)
        .execute(scratch.pool())
        .await?;
    }
    let publication = publish_heads(
        scratch.pool(),
        BASE,
        &HeadMarkers {
            latest: BlockMarker::new(6, format!("{BASE}-fork-6"))?,
            safe: Some(BlockMarker::new(6, format!("{BASE}-fork-6"))?),
            finalized: Some(BlockMarker::new(6, format!("{BASE}-fork-6"))?),
        },
    )
    .await;
    let publication_error = publication.expect_err(
        "head publication must not displace facts already compared under frozen finality",
    );
    assert_eq!(publication_error.kind(), ErrorKind::DataIntegrity);
    assert!(
        publication_error
            .to_string()
            .contains("before reaching required boundary block 5"),
        "{publication_error}"
    );
    let fenced: (Option<i64>, bool, String, String) = sqlx::query_as(
        "SELECT verify.current_block_number, verify.redo_in_progress,
                old.canonicality_state::text, fork.canonicality_state::text
         FROM chain_phase_state AS verify
         JOIN chain_lineage AS old
           ON old.chain_id = verify.chain_id
          AND old.block_hash = $2
         JOIN chain_lineage AS fork
           ON fork.chain_id = verify.chain_id
          AND fork.block_hash = $3
         WHERE verify.chain_id = $1 AND verify.phase_name = 'verify'",
    )
    .bind(BASE)
    .bind(block_hash(BASE, 2))
    .bind(format!("{BASE}-fork-2"))
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        fenced,
        (None, false, "finalized".to_owned(), "observed".to_owned()),
        "the finality refusal must precede orphaning and redo stamping"
    );
    release.notify_one();
    tokio::time::timeout(Duration::from_secs(5), task).await???;
    let completed: (String, Option<String>, Option<i64>, bool) = sqlx::query_as(
        "SELECT phase_status, verification_level, current_block_number, redo_in_progress
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(BASE)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        completed,
        (
            "completed".to_owned(),
            Some("cross_checked".to_owned()),
            Some(5),
            false,
        )
    );
    scratch.cleanup().await?;
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct ReferenceCall {
    chain_id: String,
    source_key: String,
    provider_kind: VerificationProviderKind,
    level: VerificationLevel,
    from: i64,
    to: i64,
}

#[derive(Clone, Default)]
struct VerificationGate {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

#[derive(Clone, Default)]
struct LiveFailureGate {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

#[derive(Default)]
struct FixtureState {
    logs: BTreeMap<String, Vec<VerificationLog>>,
    preflights: usize,
    calls: Vec<ReferenceCall>,
    first_log_index: Option<i64>,
}

struct FixtureReferences {
    state: Mutex<FixtureState>,
    gate: Option<VerificationGate>,
}

impl FixtureReferences {
    fn new(logs: impl IntoIterator<Item = VerificationLog>) -> Self {
        Self::with_gate(logs, None)
    }

    fn gated(logs: impl IntoIterator<Item = VerificationLog>, gate: VerificationGate) -> Self {
        Self::with_gate(logs, Some(gate))
    }

    fn with_gate(
        logs: impl IntoIterator<Item = VerificationLog>,
        gate: Option<VerificationGate>,
    ) -> Self {
        let mut state = FixtureState::default();
        for log in logs {
            state
                .logs
                .entry(chain_from_hash(&log.block_hash).to_owned())
                .or_default()
                .push(log);
        }
        Self {
            state: Mutex::new(state),
            gate,
        }
    }

    fn calls(&self) -> Vec<ReferenceCall> {
        self.state.lock().expect("fixture state lock").calls.clone()
    }

    fn preflights(&self) -> usize {
        self.state.lock().expect("fixture state lock").preflights
    }
    fn clear_calls(&self) {
        self.state.lock().expect("fixture state lock").calls.clear();
    }

    fn clear_preflights(&self) {
        self.state.lock().expect("fixture state lock").preflights = 0;
    }
    fn set_log_data(&self, chain_id: &str, data: u8) {
        for log in self
            .state
            .lock()
            .expect("fixture state lock")
            .logs
            .get_mut(chain_id)
            .expect("fixture chain logs")
        {
            log.data = vec![data];
        }
    }
}

impl VerificationReferenceProvider for FixtureReferences {
    fn preflight(&self, source: &VerificationSource) -> RunnerResult<()> {
        self.state.lock().expect("fixture state lock").preflights += 1;
        match (source.provider_kind(), source.verification_level()) {
            (VerificationProviderKind::IndependentRpc, VerificationLevel::CrossChecked)
            | (VerificationProviderKind::LocalReth, VerificationLevel::NodeChecked) => Ok(()),
            (kind, level) => Err(RunnerError::data_integrity(format!(
                "fixture observed incoherent verification mapping {kind:?} => {level:?}"
            ))),
        }
    }

    fn fetch<'a>(
        &'a self,
        source: &'a VerificationSource,
        filter: WatchFilter,
        from_block: i64,
        to_block: i64,
    ) -> VerificationReferenceFuture<'a> {
        let chain_id = source.chain_id().to_owned();
        let (logs, gate) = {
            let mut state = self.state.lock().expect("fixture state lock");
            state.calls.push(ReferenceCall {
                chain_id: chain_id.clone(),
                source_key: source.source_key().to_owned(),
                provider_kind: source.provider_kind(),
                level: source.verification_level(),
                from: from_block,
                to: to_block,
            });
            let mut logs: Vec<_> = state
                .logs
                .get(&chain_id)
                .into_iter()
                .flatten()
                .filter(|log| (from_block..=to_block).contains(&log.block_number))
                .filter(|log| filter.includes_log(&log.address, &log.topics, log.block_number))
                .cloned()
                .collect();
            if state.calls.len() == 1 {
                if let Some(index) = state.first_log_index {
                    for log in &mut logs {
                        log.log_index = index;
                    }
                }
                (logs, self.gate.clone())
            } else {
                // The gate models the initial in-flight request, not its retry.
                (logs, None)
            }
        };
        Box::pin(async move {
            if let Some(gate) = gate {
                gate.entered.notify_one();
                gate.release.notified().await;
            }
            Ok(VerificationBatch {
                end: VerificationMarker {
                    number: to_block,
                    hash: block_hash(&chain_id, to_block),
                },
                logs,
                rpc_request_count: 0,
            })
        })
    }
}

struct UnexpectedReferences;

impl VerificationReferenceProvider for UnexpectedReferences {
    fn preflight(&self, _source: &VerificationSource) -> RunnerResult<()> {
        Err(RunnerError::data_integrity(
            "Sepolia provider-trusted verification selected a reference during preflight",
        ))
    }

    fn fetch<'a>(
        &'a self,
        _source: &'a VerificationSource,
        _filter: WatchFilter,
        _from_block: i64,
        _to_block: i64,
    ) -> VerificationReferenceFuture<'a> {
        Box::pin(async {
            Err(RunnerError::data_integrity(
                "Sepolia provider-trusted verification fetched an independent reference",
            ))
        })
    }
}

struct CompleteLivePhase;

impl Phase for CompleteLivePhase {
    fn name(&self) -> PhaseName {
        PhaseName::Live
    }

    fn run_batch(&self, _context: PhaseContext) -> PhaseFuture<'_> {
        Box::pin(async { Ok(PhaseBatchOutcome::Complete(PhaseProgress::default())) })
    }
}

struct DelayedVerifyPhase {
    inner: VerifyPhase,
}

impl Phase for DelayedVerifyPhase {
    fn name(&self) -> PhaseName {
        PhaseName::Verify
    }

    fn preflight(
        &self,
        chain_id: &str,
        sources: &[SourceConfig],
        mode: &phase_runner::phase::RunMode,
    ) -> RunnerResult<()> {
        self.inner.preflight(chain_id, sources, mode)
    }

    fn run_batch(&self, context: PhaseContext) -> PhaseFuture<'_> {
        let batch = self.inner.run_batch(context);
        Box::pin(async move {
            let outcome = batch.await?;
            tokio::time::sleep(Duration::from_millis(5_100)).await;
            Ok(outcome)
        })
    }
}

struct PauseAfterComparedVerifyBatch {
    inner: VerifyPhase,
    compared: Arc<Notify>,
    release: Arc<Notify>,
}

impl Phase for PauseAfterComparedVerifyBatch {
    fn name(&self) -> PhaseName {
        PhaseName::Verify
    }

    fn preflight(
        &self,
        chain_id: &str,
        sources: &[SourceConfig],
        mode: &phase_runner::phase::RunMode,
    ) -> RunnerResult<()> {
        self.inner.preflight(chain_id, sources, mode)
    }

    fn run_batch(&self, context: PhaseContext) -> PhaseFuture<'_> {
        let batch = self.inner.run_batch(context);
        Box::pin(async move {
            let outcome = batch.await?;
            self.compared.notify_one();
            self.release.notified().await;
            Ok(outcome)
        })
    }
}

struct UnexpectedPhase {
    name: PhaseName,
}

impl UnexpectedPhase {
    const fn new(name: PhaseName) -> Self {
        Self { name }
    }
}

impl Phase for UnexpectedPhase {
    fn name(&self) -> PhaseName {
        self.name
    }

    fn run_batch(&self, _context: PhaseContext) -> PhaseFuture<'_> {
        Box::pin(async move {
            Err(RunnerError::data_integrity(format!(
                "completed prerequisite phase {} unexpectedly ran",
                self.name
            )))
        })
    }
}

struct CountingLivePhase {
    calls: Arc<AtomicUsize>,
}

struct CountingCompletePhase {
    name: PhaseName,
    calls: Arc<AtomicUsize>,
}

impl Phase for CountingCompletePhase {
    fn name(&self) -> PhaseName {
        self.name
    }

    fn run_batch(&self, _context: PhaseContext) -> PhaseFuture<'_> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(PhaseBatchOutcome::Complete(PhaseProgress::default()))
        })
    }
}

impl Phase for CountingLivePhase {
    fn name(&self) -> PhaseName {
        PhaseName::Live
    }

    fn run_batch(&self, _context: PhaseContext) -> PhaseFuture<'_> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(PhaseBatchOutcome::Complete(PhaseProgress::default()))
        })
    }
}

struct GatedQuickSyncVerifyPhase {
    gate: VerificationGate,
}

impl Phase for GatedQuickSyncVerifyPhase {
    fn name(&self) -> PhaseName {
        PhaseName::Verify
    }

    fn run_batch(&self, context: PhaseContext) -> PhaseFuture<'_> {
        Box::pin(async move {
            self.gate.entered.notify_one();
            self.gate.release.notified().await;
            let marker = context
                .available_heads
                .as_ref()
                .and_then(|heads| heads.finalized.clone())
                .ok_or_else(|| RunnerError::data_integrity("verify fixture has no finality"))?;
            Ok(PhaseBatchOutcome::Complete(PhaseProgress {
                current: Some(marker.clone()),
                target: Some(marker),
                verification_level: Some(VerificationLevel::QuickSynced),
                ..PhaseProgress::default()
            }))
        })
    }
}

struct SignalingLivePhase {
    entered: Arc<Notify>,
}

impl Phase for SignalingLivePhase {
    fn name(&self) -> PhaseName {
        PhaseName::Live
    }

    fn run_batch(&self, _context: PhaseContext) -> PhaseFuture<'_> {
        Box::pin(async move {
            self.entered.notify_one();
            Ok(PhaseBatchOutcome::Complete(PhaseProgress::default()))
        })
    }
}

struct StopAfterFirstVerifyBatch {
    inner: VerifyPhase,
    batches: AtomicUsize,
}

impl Phase for StopAfterFirstVerifyBatch {
    fn name(&self) -> PhaseName {
        PhaseName::Verify
    }

    fn preflight(
        &self,
        chain_id: &str,
        sources: &[SourceConfig],
        mode: &phase_runner::phase::RunMode,
    ) -> RunnerResult<()> {
        self.inner.preflight(chain_id, sources, mode)
    }

    fn run_batch(&self, context: PhaseContext) -> PhaseFuture<'_> {
        if self.batches.fetch_add(1, Ordering::SeqCst) > 0 {
            return Box::pin(async {
                Err(RunnerError::data_integrity(
                    "fixture stop between Verify batches",
                ))
            });
        }
        self.inner.run_batch(context)
    }
}

struct AdvancingLivePhase {
    pool: sqlx::PgPool,
    from: i64,
    through: i64,
    calls: Arc<AtomicUsize>,
}

struct PublishingFinalizedLivePhase {
    pool: sqlx::PgPool,
    chain_id: &'static str,
    through: i64,
    calls: Arc<AtomicUsize>,
}

impl Phase for PublishingFinalizedLivePhase {
    fn name(&self) -> PhaseName {
        PhaseName::Live
    }

    fn run_batch(&self, _context: PhaseContext) -> PhaseFuture<'_> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            sqlx::query(
                "INSERT INTO chain_lineage (
                     chain_id, block_hash, parent_hash, block_number,
                     block_timestamp, canonicality_state
                 ) VALUES ($1, $2, $3, $4, to_timestamp($4), 'observed')
                 ON CONFLICT (chain_id, block_hash) DO NOTHING",
            )
            .bind(self.chain_id)
            .bind(block_hash(self.chain_id, self.through))
            .bind(block_hash(self.chain_id, self.through - 1))
            .bind(self.through)
            .execute(&self.pool)
            .await
            .map_err(|error| {
                RunnerError::data_integrity(format!(
                    "live fixture failed to store finalized lineage: {error}"
                ))
            })?;
            let marker = BlockMarker::new(self.through, block_hash(self.chain_id, self.through))?;
            Ok(PhaseBatchOutcome::Idle(PhaseProgress {
                current: Some(marker.clone()),
                target: Some(marker.clone()),
                heads: Some(HeadMarkers {
                    latest: marker.clone(),
                    safe: Some(marker.clone()),
                    finalized: Some(marker),
                }),
                ..PhaseProgress::default()
            }))
        })
    }
}

impl Phase for AdvancingLivePhase {
    fn name(&self) -> PhaseName {
        PhaseName::Live
    }

    fn run_batch(&self, _context: PhaseContext) -> PhaseFuture<'_> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            for number in self.from..=self.through {
                sqlx::query(
                    "INSERT INTO chain_lineage (
                         chain_id, block_hash, parent_hash, block_number, block_timestamp
                     ) VALUES ($1, $2, $3, $4, to_timestamp($4))
                     ON CONFLICT (chain_id, block_hash) DO NOTHING",
                )
                .bind(SEPOLIA)
                .bind(block_hash(SEPOLIA, number))
                .bind(block_hash(SEPOLIA, number - 1))
                .bind(number)
                .execute(&self.pool)
                .await
                .map_err(|error| {
                    RunnerError::data_integrity(format!(
                        "live fixture failed to store lineage: {error}"
                    ))
                })?;
            }
            let marker = BlockMarker::new(self.through, block_hash(SEPOLIA, self.through))?;
            Ok(PhaseBatchOutcome::Complete(PhaseProgress {
                current: Some(marker.clone()),
                target: Some(marker.clone()),
                heads: Some(HeadMarkers {
                    latest: marker.clone(),
                    safe: Some(marker.clone()),
                    finalized: Some(marker),
                }),
                ..PhaseProgress::default()
            }))
        })
    }
}

struct PartialThenStopIngestPhase {
    batches: AtomicUsize,
}

impl Phase for PartialThenStopIngestPhase {
    fn name(&self) -> PhaseName {
        PhaseName::Ingest
    }

    fn run_batch(&self, context: PhaseContext) -> PhaseFuture<'_> {
        Box::pin(async move {
            if self.batches.fetch_add(1, Ordering::SeqCst) > 0 {
                return Err(RunnerError::data_integrity("fixture stop mid-ingest"));
            }
            let current = BlockMarker::new(4, block_hash(SEPOLIA, 4))?;
            let target = BlockMarker::new(8, block_hash(SEPOLIA, 8))?;
            Ok(PhaseBatchOutcome::Continue(PhaseProgress {
                current: Some(current.clone()),
                target: Some(target.clone()),
                source_progress: vec![SourceProgress {
                    source_key: context.sources[0].source_key.clone(),
                    current: Some(current),
                    target: Some(target),
                    redo_loaded_boundary: None,
                }],
                ..PhaseProgress::default()
            }))
        })
    }
}

struct ResumingIngestPhase {
    observed_resume: Arc<Mutex<Vec<IngestCursor>>>,
    calls: Arc<AtomicUsize>,
}

impl Phase for ResumingIngestPhase {
    fn name(&self) -> PhaseName {
        PhaseName::Ingest
    }

    fn run_batch(&self, context: PhaseContext) -> PhaseFuture<'_> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            *self
                .observed_resume
                .lock()
                .expect("resume observation lock") = context.resume.ingest_cursors.to_vec();
            let end = BlockMarker::new(8, block_hash(SEPOLIA, 8))?;
            Ok(PhaseBatchOutcome::Complete(PhaseProgress {
                current: Some(end.clone()),
                target: Some(end.clone()),
                live_handoff: Some(end.clone()),
                source_progress: vec![SourceProgress {
                    source_key: context.sources[0].source_key.clone(),
                    current: Some(end.clone()),
                    target: Some(end),
                    redo_loaded_boundary: None,
                }],
                ..PhaseProgress::default()
            }))
        })
    }
}

struct GatedFailingLivePhase {
    gate: LiveFailureGate,
}

impl Phase for GatedFailingLivePhase {
    fn name(&self) -> PhaseName {
        PhaseName::Live
    }

    fn run_batch(&self, _context: PhaseContext) -> PhaseFuture<'_> {
        Box::pin(async {
            self.gate.entered.notify_one();
            self.gate.release.notified().await;
            Err(RunnerError::data_integrity("fixture live failed first"))
        })
    }
}

struct HeadFollowingLivePhase {
    advanced: Arc<Notify>,
}

impl Phase for HeadFollowingLivePhase {
    fn name(&self) -> PhaseName {
        PhaseName::Live
    }

    fn run_batch(&self, context: PhaseContext) -> PhaseFuture<'_> {
        Box::pin(async move {
            let marker = context
                .available_heads
                .as_ref()
                .map(|heads| heads.latest.clone())
                .ok_or_else(|| RunnerError::data_integrity("live fixture has no head"))?;
            self.advanced.notify_one();
            Ok(PhaseBatchOutcome::Idle(PhaseProgress {
                current: Some(marker.clone()),
                target: Some(marker),
                ..PhaseProgress::default()
            }))
        })
    }
}

struct ClaimingVerifyPhase {
    level: VerificationLevel,
}

struct FixedQuickSyncVerifyPhase;

impl Phase for FixedQuickSyncVerifyPhase {
    fn name(&self) -> PhaseName {
        PhaseName::Verify
    }

    fn run_batch(&self, _context: PhaseContext) -> PhaseFuture<'_> {
        Box::pin(async move {
            let marker = BlockMarker::new(5, block_hash(SEPOLIA, 5))?;
            Ok(PhaseBatchOutcome::Complete(PhaseProgress {
                current: Some(marker.clone()),
                target: Some(marker),
                verification_level: Some(VerificationLevel::QuickSynced),
                ..PhaseProgress::default()
            }))
        })
    }
}

impl Phase for ClaimingVerifyPhase {
    fn name(&self) -> PhaseName {
        PhaseName::Verify
    }

    fn run_batch(&self, context: PhaseContext) -> PhaseFuture<'_> {
        Box::pin(async move {
            let marker = context
                .available_heads
                .as_ref()
                .and_then(|heads| heads.finalized.clone())
                .ok_or_else(|| RunnerError::data_integrity("verify fixture has no finality"))?;
            Ok(PhaseBatchOutcome::Complete(PhaseProgress {
                current: Some(marker.clone()),
                target: Some(marker),
                verification_level: Some(self.level),
                ..PhaseProgress::default()
            }))
        })
    }
}

async fn verifier_runner(
    scratch: &ScratchDatabase,
    reference: Arc<dyn VerificationReferenceProvider>,
    live: Arc<dyn Phase>,
) -> Result<PhaseRunner> {
    let database = scratch.runner();
    let verification_database = scratch.verification_database(2).await?;
    let phases = PhaseSet::new([
        Arc::new(LoopbackPhase::new(PhaseName::Ingest)) as Arc<dyn Phase>,
        Arc::new(LoopbackPhase::new(PhaseName::Interpret)),
        Arc::new(LoopbackPhase::new(PhaseName::Project)),
        Arc::new(VerifyPhase::with_reference_provider(
            verification_database,
            reference,
        )),
        live,
    ])?;
    Ok(PhaseRunner::new(
        database,
        phases,
        CapacityGuard::system(CapacityConfig::default()),
        "production-verifier",
        test_timing(),
    )?)
}

async fn sepolia_verifier_runner(
    scratch: &ScratchDatabase,
    live_calls: Arc<AtomicUsize>,
) -> Result<PhaseRunner> {
    sepolia_verifier_runner_with_live(scratch, Arc::new(CountingLivePhase { calls: live_calls }))
        .await
}

async fn sepolia_verifier_runner_with_live(
    scratch: &ScratchDatabase,
    live: Arc<dyn Phase>,
) -> Result<PhaseRunner> {
    let phases = PhaseSet::new([
        Arc::new(UnexpectedPhase::new(PhaseName::Ingest)) as Arc<dyn Phase>,
        Arc::new(LoopbackPhase::new(PhaseName::Interpret)),
        Arc::new(LoopbackPhase::new(PhaseName::Project)),
        Arc::new(VerifyPhase::with_reference_provider(
            scratch.verification_database(2).await?,
            Arc::new(UnexpectedReferences),
        )),
        live,
    ])?;
    Ok(PhaseRunner::new(
        scratch.runner(),
        phases,
        CapacityGuard::system(CapacityConfig::default()),
        "production-verifier-sepolia-restart",
        test_timing(),
    )?)
}

async fn run_first_verify_batch(scratch: &ScratchDatabase) -> Result<()> {
    let live_calls = Arc::new(AtomicUsize::new(0));
    let phases = PhaseSet::new([
        Arc::new(UnexpectedPhase::new(PhaseName::Ingest)) as Arc<dyn Phase>,
        Arc::new(LoopbackPhase::new(PhaseName::Interpret)),
        Arc::new(LoopbackPhase::new(PhaseName::Project)),
        Arc::new(StopAfterFirstVerifyBatch {
            inner: VerifyPhase::with_reference_provider(
                scratch.verification_database(2).await?,
                Arc::new(UnexpectedReferences),
            ),
            batches: AtomicUsize::new(0),
        }),
        Arc::new(CountingLivePhase {
            calls: Arc::clone(&live_calls),
        }),
    ])?;
    let runner = PhaseRunner::new(
        scratch.runner(),
        phases,
        CapacityGuard::system(CapacityConfig::default()),
        "production-verifier-first-multi-batch",
        test_timing(),
    )?;
    let error = runner
        .run_chain(
            &sepolia_chain_with_key("drpc-intake")?,
            CancellationToken::new(),
        )
        .await
        .expect_err("the fixture must stop between Verify batches");
    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert_eq!(live_calls.load(Ordering::SeqCst), 0);
    Ok(())
}

fn test_timing() -> TimingConfig {
    TimingConfig {
        initial_backoff: Duration::from_millis(1),
        maximum_backoff: Duration::from_millis(4),
        live_poll_interval: Duration::from_millis(2),
    }
}

fn base_chain(verify_before_live: bool) -> RunnerResult<ChainConfig> {
    base_chain_with_drpc_start(verify_before_live, BASE_COINBASE_SEAM_BLOCK)
}

fn base_provider_trusted_race_chain() -> RunnerResult<ChainConfig> {
    ChainConfig::new(
        BASE,
        vec![
            SourceConfig::new_with_role(
                BASE,
                "coinbase-history",
                "coinbase_sql",
                SeedBasis::BaseSeam,
                BASE_COINBASE_SEAM_BLOCK,
                SourceRole::Intake,
                "https://coinbase.invalid",
            )?,
            SourceConfig::new_with_role(
                BASE,
                "drpc-intake",
                "drpc",
                SeedBasis::BaseSeam,
                BASE_COINBASE_SEAM_BLOCK,
                SourceRole::Intake,
                "https://drpc-intake.invalid",
            )?,
        ],
        false,
    )
}

fn base_chain_with_drpc_start(
    verify_before_live: bool,
    drpc_start: i64,
) -> RunnerResult<ChainConfig> {
    ChainConfig::new(
        BASE,
        vec![
            SourceConfig::new_with_role(
                BASE,
                "coinbase-history",
                "coinbase_sql",
                SeedBasis::BaseSeam,
                0,
                SourceRole::Intake,
                "https://coinbase.invalid",
            )?,
            SourceConfig::new_with_role(
                BASE,
                "drpc-intake",
                "drpc",
                SeedBasis::BaseSeam,
                BASE_COINBASE_SEAM_BLOCK,
                SourceRole::Intake,
                "https://drpc-intake.invalid",
            )?,
            SourceConfig::new_with_role(
                BASE,
                "drpc-reference",
                "drpc",
                SeedBasis::BaseSeam,
                drpc_start,
                SourceRole::VerificationOnly,
                "https://drpc.invalid",
            )?,
        ],
        verify_before_live,
    )
}

fn base_chain_with_endpoints() -> RunnerResult<ChainConfig> {
    ChainConfig::new(
        BASE,
        vec![
            SourceConfig::new_with_role(
                BASE,
                "coinbase-history",
                "coinbase_sql",
                SeedBasis::BaseSeam,
                0,
                SourceRole::Intake,
                "https://rotated-coinbase.invalid",
            )?,
            SourceConfig::new_with_role(
                BASE,
                "drpc-intake",
                "drpc",
                SeedBasis::BaseSeam,
                BASE_COINBASE_SEAM_BLOCK,
                SourceRole::Intake,
                "https://rotated-drpc-intake.invalid",
            )?,
            SourceConfig::new_with_role(
                BASE,
                "drpc-reference",
                "drpc",
                SeedBasis::BaseSeam,
                BASE_COINBASE_SEAM_BLOCK,
                SourceRole::VerificationOnly,
                "https://rotated-drpc.invalid",
            )?,
        ],
        true,
    )
}

fn base_chain_with_reth_reference() -> RunnerResult<ChainConfig> {
    ChainConfig::new(
        BASE,
        vec![
            SourceConfig::new_with_role(
                BASE,
                "coinbase-history",
                "coinbase_sql",
                SeedBasis::BaseSeam,
                0,
                SourceRole::Intake,
                "https://coinbase.invalid",
            )?,
            SourceConfig::new_with_role(
                BASE,
                "drpc-intake",
                "drpc",
                SeedBasis::BaseSeam,
                BASE_COINBASE_SEAM_BLOCK,
                SourceRole::Intake,
                "https://drpc-intake.invalid",
            )?,
            SourceConfig::new_with_role(
                BASE,
                "reth-reference",
                "reth_db",
                SeedBasis::BaseSeam,
                0,
                SourceRole::VerificationOnly,
                "/fixture/reth",
            )?,
        ],
        true,
    )
}

fn ethereum_chain() -> RunnerResult<ChainConfig> {
    ethereum_chain_with_start(0)
}

fn ethereum_chain_with_start(start: i64) -> RunnerResult<ChainConfig> {
    ChainConfig::new(
        ETHEREUM,
        vec![
            SourceConfig::new_with_role(
                ETHEREUM,
                "reth-intake",
                "reth_db",
                SeedBasis::EthereumHead,
                start,
                SourceRole::Intake,
                "/fixture/reth-intake",
            )?,
            SourceConfig::new_with_role(
                ETHEREUM,
                "reth-reference",
                "reth_db",
                SeedBasis::EthereumHead,
                0,
                SourceRole::VerificationOnly,
                "/fixture/reth-reference",
            )?,
        ],
        false,
    )
}

fn sepolia_chain() -> RunnerResult<ChainConfig> {
    sepolia_chain_with_key("drpc-intake")
}

fn sepolia_independent_chain() -> RunnerResult<ChainConfig> {
    sepolia_role_chain(
        "https://sepolia-intake.invalid",
        "https://sepolia-verify.invalid",
    )
}
fn sepolia_role_chain(intake_endpoint: &str, verify_endpoint: &str) -> RunnerResult<ChainConfig> {
    ChainConfig::new(
        SEPOLIA,
        vec![
            SourceConfig::new_with_role(
                SEPOLIA,
                "drpc-intake",
                "drpc",
                SeedBasis::EthereumHead,
                0,
                SourceRole::Intake,
                intake_endpoint,
            )?,
            SourceConfig::new_with_role(
                SEPOLIA,
                "sepolia-verify",
                "drpc",
                SeedBasis::EthereumHead,
                0,
                SourceRole::VerificationOnly,
                verify_endpoint,
            )?,
        ],
        true,
    )
}
fn sepolia_chain_with_key(source_key: &str) -> RunnerResult<ChainConfig> {
    sepolia_chain_with_kind(source_key, "drpc")
}

fn sepolia_chain_with_kind(source_key: &str, source_kind: &str) -> RunnerResult<ChainConfig> {
    ChainConfig::new(
        SEPOLIA,
        vec![SourceConfig::new(
            SEPOLIA,
            source_key,
            source_kind,
            SeedBasis::EthereumHead,
            0,
            "https://drpc.invalid",
        )?],
        true,
    )
}

async fn seed_ingest_cursor(
    pool: &sqlx::PgPool,
    chain_id: &str,
    source_key: &str,
    through: i64,
) -> Result<()> {
    seed_ingest_cursor_with_kind(pool, chain_id, source_key, "drpc", through).await
}

async fn install_final_checkpoint_heartbeat_failure(pool: &sqlx::PgPool) -> Result<()> {
    sqlx::query(
        "CREATE FUNCTION bigname_phase.fail_verify_final_checkpoint_heartbeat()
         RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             RAISE EXCEPTION 'injected ordinary failure after final checkpoint';
         END
         $$",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "CREATE TRIGGER fail_verify_final_checkpoint_heartbeat
         BEFORE UPDATE ON service_heartbeats
         FOR EACH ROW
         WHEN (OLD.chain_id = 'base-mainnet' AND OLD.phase_name = 'verify')
         EXECUTE FUNCTION bigname_phase.fail_verify_final_checkpoint_heartbeat()",
    )
    .execute(pool)
    .await?;
    Ok(())
}

async fn remove_final_checkpoint_heartbeat_failure(pool: &sqlx::PgPool) -> Result<()> {
    sqlx::query("DROP TRIGGER fail_verify_final_checkpoint_heartbeat ON service_heartbeats")
        .execute(pool)
        .await?;
    sqlx::query("DROP FUNCTION bigname_phase.fail_verify_final_checkpoint_heartbeat()")
        .execute(pool)
        .await?;
    Ok(())
}

async fn seed_ingest_cursor_with_kind(
    pool: &sqlx::PgPool,
    chain_id: &str,
    source_key: &str,
    source_kind: &str,
    through: i64,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO ingest_cursors (
             chain_id, source_key, source_kind, seed_basis,
             start_block_number, next_block_number, target_block_number,
             last_processed_block_number, last_processed_block_hash
         ) VALUES ($1, $2, $3, 'ethereum_head', 0, $4 + 1, $4, $4, $5)",
    )
    .bind(chain_id)
    .bind(source_key)
    .bind(source_kind)
    .bind(through)
    .bind(block_hash(chain_id, through))
    .execute(pool)
    .await?;
    Ok(())
}

type IngestCursorRow = (
    String,
    String,
    i64,
    i64,
    Option<i64>,
    Option<i64>,
    Option<String>,
);

async fn ingest_cursor_row(pool: &sqlx::PgPool, source_key: &str) -> Result<IngestCursorRow> {
    Ok(sqlx::query_as(
        "SELECT source_kind, seed_basis, start_block_number, next_block_number,
                target_block_number, last_processed_block_number, last_processed_block_hash
         FROM ingest_cursors WHERE chain_id = $1 AND source_key = $2",
    )
    .bind(SEPOLIA)
    .bind(source_key)
    .fetch_one(pool)
    .await?)
}

async fn verify_state(pool: &sqlx::PgPool) -> Result<(String, String, i64, i64)> {
    Ok(sqlx::query_as(
        "SELECT phase_status, verification_level, current_block_number, target_block_number
         FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .fetch_one(pool)
    .await?)
}

async fn verify_state_optional(
    pool: &sqlx::PgPool,
) -> Result<Option<(String, Option<String>, Option<i64>, Option<i64>)>> {
    Ok(sqlx::query_as(
        "SELECT phase_status, verification_level, current_block_number, target_block_number
         FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .fetch_optional(pool)
    .await?)
}

async fn ingest_phase_state(
    pool: &sqlx::PgPool,
) -> Result<(
    String,
    Option<i64>,
    Option<String>,
    Option<i64>,
    Option<String>,
    Option<String>,
)> {
    Ok(sqlx::query_as(
        "SELECT phase_status, current_block_number, current_block_hash,
                target_block_number, target_block_hash, last_error
         FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'ingest'",
    )
    .bind(SEPOLIA)
    .fetch_one(pool)
    .await?)
}

type VerifyMarkerState = (
    String,
    Option<i64>,
    Option<String>,
    Option<i64>,
    Option<String>,
);

async fn verify_marker_state(pool: &sqlx::PgPool) -> Result<VerifyMarkerState> {
    Ok(sqlx::query_as(
        "SELECT phase_status, current_block_number, current_block_hash,
                target_block_number, target_block_hash
         FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .fetch_one(pool)
    .await?)
}

async fn seed_sparse_verify_boundaries(pool: &sqlx::PgPool) -> Result<()> {
    for number in [FIRST_VERIFY_BATCH_END, MULTI_BATCH_VERIFY_TARGET] {
        sqlx::query(
            "INSERT INTO chain_lineage (
                 chain_id, block_hash, parent_hash, block_number,
                 block_timestamp, canonicality_state
             ) VALUES ($1, $2, $3, $4, to_timestamp($4), 'finalized')",
        )
        .bind(SEPOLIA)
        .bind(block_hash(SEPOLIA, number))
        .bind(block_hash(SEPOLIA, number - 1))
        .bind(number)
        .execute(pool)
        .await?;
    }
    sqlx::query(
        "INSERT INTO chain_heads (
             chain_id, latest_block_hash, latest_block_number,
             safe_block_hash, safe_block_number,
             finalized_block_hash, finalized_block_number
         ) VALUES ($1, $2, $3, $2, $3, $2, $3)",
    )
    .bind(SEPOLIA)
    .bind(block_hash(SEPOLIA, MULTI_BATCH_VERIFY_TARGET))
    .bind(MULTI_BATCH_VERIFY_TARGET)
    .execute(pool)
    .await?;
    Ok(())
}

async fn seed_completed_spine_prerequisites(
    pool: &sqlx::PgPool,
    chain_id: &str,
    through: i64,
) -> Result<()> {
    let store = PhaseStore::new(pool.clone());
    store.initialize_chain(chain_id).await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'completed',
             current_block_number = $2,
             current_block_hash = $3,
             target_block_number = $2,
             target_block_hash = $3,
             input_content_hash = CASE WHEN phase_name = 'project' THEN $5 ELSE $4 END,
             live_handoff_block_number = CASE
                 WHEN phase_name = 'ingest' THEN $2 ELSE NULL
             END,
             live_handoff_block_hash = CASE
                 WHEN phase_name = 'ingest' THEN $3 ELSE NULL
             END,
             started_at = now(),
             finished_at = now()
         WHERE chain_id = $1
           AND phase_name IN ('ingest', 'interpret', 'project')",
    )
    .bind(chain_id)
    .bind(through)
    .bind(block_hash(chain_id, through))
    .bind(phase_runner::INTERPRETER_CONTENT_HASH)
    .bind(phase_runner::PROJECTION_CONTENT_HASH)
    .execute(pool)
    .await?;
    Ok(())
}

async fn seed_incomplete_completed_verify(pool: &sqlx::PgPool, settled: bool) -> Result<()> {
    seed_lineage_and_heads(pool, SEPOLIA, 8, 7, 5).await?;
    seed_ingest_cursor(pool, SEPOLIA, "drpc-intake", 8).await?;
    seed_completed_spine_prerequisites(pool, SEPOLIA, 8).await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'completed', verification_level = 'quick_synced',
             current_block_number = 4, current_block_hash = $2,
             target_block_number = 5, target_block_hash = $3,
             settled_while_unconfigured = CASE WHEN $4 THEN TRUE ELSE NULL END,
             started_at = now(), finished_at = now(), last_error = NULL
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .bind(block_hash(SEPOLIA, 4))
    .bind(block_hash(SEPOLIA, 5))
    .bind(settled)
    .execute(pool)
    .await?;
    Ok(())
}

async fn seed_chain(
    pool: &sqlx::PgPool,
    chain_id: &str,
    latest: i64,
    safe: i64,
    finalized: i64,
    log_data: u8,
) -> Result<()> {
    seed_ingest_identities(pool, chain_id).await?;
    seed_lineage_and_heads(pool, chain_id, latest, safe, finalized).await?;
    seed_watch_manifest(pool, chain_id).await?;
    insert_log(pool, chain_id, log_data).await
}

async fn seed_ingest_identities(pool: &sqlx::PgPool, chain_id: &str) -> Result<()> {
    let sources = match chain_id {
        BASE => vec![
            ("coinbase-history", "coinbase_sql", "base_seam", 0),
            ("drpc-intake", "drpc", "base_seam", BASE_COINBASE_SEAM_BLOCK),
        ],
        ETHEREUM => vec![("reth-intake", "reth_db", "ethereum_head", 0)],
        SEPOLIA => vec![("drpc-intake", "drpc", "ethereum_head", 0)],
        _ => Vec::new(),
    };
    for (source_key, source_kind, seed_basis, start) in sources {
        sqlx::query(
            "INSERT INTO ingest_cursors (
                 chain_id, source_key, source_kind, seed_basis,
                 start_block_number, next_block_number
             ) VALUES ($1, $2, $3, $4, $5, $5)",
        )
        .bind(chain_id)
        .bind(source_key)
        .bind(source_kind)
        .bind(seed_basis)
        .bind(start)
        .execute(pool)
        .await?;
    }
    Ok(())
}

async fn seed_lineage_and_heads(
    pool: &sqlx::PgPool,
    chain_id: &str,
    latest: i64,
    safe: i64,
    finalized: i64,
) -> Result<()> {
    for number in 0..=latest {
        let state = if number <= finalized {
            "finalized"
        } else if number <= safe {
            "safe"
        } else {
            "canonical"
        };
        sqlx::query(
            "INSERT INTO chain_lineage (
                 chain_id, block_hash, parent_hash, block_number,
                 block_timestamp, canonicality_state
             )
             VALUES ($1, $2, $3, $4, to_timestamp($4), $5::canonicality_state)",
        )
        .bind(chain_id)
        .bind(block_hash(chain_id, number))
        .bind((number > 0).then(|| block_hash(chain_id, number - 1)))
        .bind(number)
        .bind(state)
        .execute(pool)
        .await?;
    }
    sqlx::query(
        "INSERT INTO chain_heads (
             chain_id, latest_block_hash, latest_block_number,
             safe_block_hash, safe_block_number,
             finalized_block_hash, finalized_block_number
         )
         VALUES ($1, $2, $3, $4, $5, $6, $7)",
    )
    .bind(chain_id)
    .bind(block_hash(chain_id, latest))
    .bind(latest)
    .bind(block_hash(chain_id, safe))
    .bind(safe)
    .bind(block_hash(chain_id, finalized))
    .bind(finalized)
    .execute(pool)
    .await?;
    Ok(())
}

async fn seed_single_finalized_head(
    pool: &sqlx::PgPool,
    chain_id: &str,
    number: i64,
) -> Result<()> {
    let hash = block_hash(chain_id, number);
    sqlx::query(
        "INSERT INTO chain_lineage (
             chain_id, block_hash, parent_hash, block_number,
             block_timestamp, canonicality_state
         ) VALUES ($1, $2, $3, $4, to_timestamp($4), 'finalized')",
    )
    .bind(chain_id)
    .bind(&hash)
    .bind(block_hash(chain_id, number - 1))
    .bind(number)
    .execute(pool)
    .await?;
    sqlx::query(
        "INSERT INTO chain_heads (
             chain_id, latest_block_hash, latest_block_number,
             safe_block_hash, safe_block_number,
             finalized_block_hash, finalized_block_number
         ) VALUES ($1, $2, $3, $2, $3, $2, $3)",
    )
    .bind(chain_id)
    .bind(hash)
    .bind(number)
    .execute(pool)
    .await?;
    Ok(())
}

async fn wait_for_finalized_head(pool: &sqlx::PgPool, chain_id: &str, expected: i64) -> Result<()> {
    loop {
        let finalized: Option<i64> = sqlx::query_scalar(
            "SELECT finalized_block_number FROM chain_heads WHERE chain_id = $1",
        )
        .bind(chain_id)
        .fetch_optional(pool)
        .await?
        .flatten();
        if finalized.is_some_and(|number| number >= expected) {
            return Ok(());
        }
        tokio::task::yield_now().await;
    }
}

async fn seed_watch_manifest(pool: &sqlx::PgPool, chain_id: &str) -> Result<()> {
    let contract_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO contract_instances (
             contract_instance_id, chain_id, contract_kind, provenance
         )
         VALUES ($1, $2, 'contract', '{}'::jsonb)",
    )
    .bind(contract_id)
    .bind(chain_id)
    .execute(pool)
    .await?;
    let payload = json!({
        "manifest_version": 1,
        "namespace": "test",
        "source_family": "test_events",
        "chain": chain_id,
        "deployment_epoch": "test",
        "rollout_status": "active",
        "normalizer_version": "test",
        "capability_flags": {},
        "roots": [],
        "contracts": [],
        "discovery_rules": [],
        "abi": { "events": [{
            "name": "Transfer",
            "fragment": "event Transfer(address indexed from,address indexed to,uint256 value)",
            "emitter_roles": [],
            "normalized_events": []
        }]}
    });
    let manifest_id: i64 = sqlx::query_scalar(
        "INSERT INTO manifest_versions (
             manifest_version, namespace, source_family, chain_id,
             deployment_label, rollout_status, normalizer_version,
             file_path, manifest_payload
         )
         VALUES (1, 'test', 'test_events', $1, 'test', 'active', 'test', $2, $3)
         RETURNING manifest_id",
    )
    .bind(chain_id)
    .bind(format!("tests/verify-{chain_id}.toml"))
    .bind(payload)
    .fetch_one(pool)
    .await?;
    sqlx::query(
        "INSERT INTO manifest_contract_instances (
             manifest_id, chain_id, declaration_kind, declaration_name,
             contract_instance_id, declared_address, role, proxy_kind,
             start_block_number
         )
         VALUES ($1, $2, 'contract', 'test', $3, $4, 'test', 'none', 0)",
    )
    .bind(manifest_id)
    .bind(chain_id)
    .bind(contract_id)
    .bind(CONTRACT)
    .execute(pool)
    .await?;
    sqlx::query(
        "INSERT INTO contract_instance_addresses (
             contract_instance_id, chain_id, address,
             active_from_block_number, source_manifest_id, provenance
         )
         VALUES ($1, $2, $3, 0, $4, '{}'::jsonb)",
    )
    .bind(contract_id)
    .bind(chain_id)
    .bind(CONTRACT)
    .bind(manifest_id)
    .execute(pool)
    .await?;
    Ok(())
}

async fn insert_log(pool: &sqlx::PgPool, chain_id: &str, data: u8) -> Result<()> {
    let transaction_hash = transaction_hash(chain_id);
    sqlx::query(
        "INSERT INTO raw_transactions (
             chain_id, block_hash, block_number, transaction_hash,
             transaction_index, from_address
         )
         VALUES ($1, $2, 2, $3, 0, $4)",
    )
    .bind(chain_id)
    .bind(block_hash(chain_id, 2))
    .bind(&transaction_hash)
    .bind("0x0000000000000000000000000000000000000001")
    .execute(pool)
    .await?;
    sqlx::query(
        "INSERT INTO raw_logs (
             chain_id, block_hash, block_number, transaction_hash,
             transaction_index, log_index, emitting_address, topics, data
         )
         VALUES ($1, $2, 2, $3, 0, 0, $4, $5, $6)",
    )
    .bind(chain_id)
    .bind(block_hash(chain_id, 2))
    .bind(transaction_hash)
    .bind(CONTRACT)
    .bind(vec![transfer_topic0()])
    .bind(vec![data])
    .execute(pool)
    .await?;
    Ok(())
}

async fn wipe_and_resync_log(pool: &sqlx::PgPool, chain_id: &str, data: u8) -> Result<()> {
    sqlx::query("DELETE FROM raw_logs WHERE chain_id = $1")
        .bind(chain_id)
        .execute(pool)
        .await?;
    sqlx::query("DELETE FROM raw_transactions WHERE chain_id = $1")
        .bind(chain_id)
        .execute(pool)
        .await?;
    insert_log(pool, chain_id, data).await
}

fn reference_log(chain_id: &str, data: u8) -> VerificationLog {
    VerificationLog {
        block_hash: block_hash(chain_id, 2),
        block_number: 2,
        transaction_hash: transaction_hash(chain_id),
        transaction_index: 0,
        log_index: 0,
        address: CONTRACT.to_owned(),
        topics: vec![transfer_topic0()],
        data: vec![data],
    }
}

fn block_hash(chain_id: &str, number: i64) -> String {
    format!("{chain_id}-block-{number}")
}

fn transaction_hash(chain_id: &str) -> String {
    format!("{chain_id}-transaction-2")
}

fn chain_from_hash(hash: &str) -> &str {
    let (chain, _number) = hash
        .rsplit_once("-block-")
        .expect("fixture block hash must end in its block number");
    chain
}

fn transfer_topic0() -> String {
    format!("{:#x}", keccak256("Transfer(address,address,uint256)"))
}

#[derive(Clone)]
struct VerificationRpcState {
    requests: Arc<AtomicUsize>,
    transient_failures: Arc<AtomicUsize>,
}

async fn spawn_verification_rpc(
    transient_failures: usize,
) -> Result<(String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let requests = Arc::new(AtomicUsize::new(0));
    let state = VerificationRpcState {
        requests: Arc::clone(&requests),
        transient_failures: Arc::new(AtomicUsize::new(transient_failures)),
    };
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            Router::new()
                .route("/", post(verification_rpc))
                .with_state(state),
        )
        .await
        .expect("verification query-count RPC server");
    });
    Ok((format!("http://{address}/"), requests, server))
}

async fn verification_rpc(
    State(state): State<VerificationRpcState>,
    Json(request): Json<Value>,
) -> Response {
    state.requests.fetch_add(1, Ordering::SeqCst);
    if state
        .transient_failures
        .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| {
            remaining.checked_sub(1)
        })
        .is_ok()
    {
        return (StatusCode::SERVICE_UNAVAILABLE, "retry fixture").into_response();
    }
    if let Some(batch) = request.as_array() {
        return Json(Value::Array(
            batch.iter().map(verification_rpc_response).collect(),
        ))
        .into_response();
    }
    Json(verification_rpc_response(&request)).into_response()
}

fn verification_rpc_response(request: &Value) -> Value {
    let id = request.get("id").cloned().unwrap_or(json!(1));
    let result = match request["method"].as_str().unwrap_or_default() {
        "eth_getBlockByNumber" => json!({
            "hash": format!("0x{:064x}", 6),
            "parentHash": format!("0x{:064x}", 5),
            "number": "0x5",
            "timestamp": "0x5"
        }),
        "eth_getLogs" => json!([]),
        method => panic!("unexpected verification RPC method {method}"),
    };
    json!({"jsonrpc": "2.0", "id": id, "result": result})
}

async fn wait_for_phase_position(
    pool: &sqlx::PgPool,
    chain_id: &str,
    phase: PhaseName,
    expected_status: &str,
    expected_current: Option<i64>,
) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state: Option<(String, Option<i64>)> = sqlx::query_as(
                "SELECT phase_status, current_block_number
                 FROM chain_phase_state
                 WHERE chain_id = $1 AND phase_name = $2",
            )
            .bind(chain_id)
            .bind(phase.as_str())
            .fetch_optional(pool)
            .await?;
            if state
                .as_ref()
                .is_some_and(|state| state.0 == expected_status && state.1 == expected_current)
            {
                return Ok::<_, sqlx::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await??;
    Ok(())
}

async fn wait_for_phase_position_until(
    pool: &sqlx::PgPool,
    chain: &str,
    phase: &str,
    expected: &str,
    deadline: tokio::time::Instant,
) -> Result<()> {
    tokio::time::timeout_at(deadline, async {
        loop {
            let status: Option<String> = sqlx::query_scalar(
                "SELECT phase_status FROM chain_phase_state
                 WHERE chain_id = $1 AND phase_name = $2",
            )
            .bind(chain)
            .bind(phase)
            .fetch_optional(pool)
            .await?;
            if status.as_deref() == Some(expected) {
                return Ok::<_, sqlx::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .with_context(|| format!("{phase} did not reach {expected} before the test deadline"))??;
    Ok(())
}

async fn blocked_phase_lock_pid_once(pool: &sqlx::PgPool) -> Result<Option<i32>> {
    Ok(sqlx::query_scalar(
        "SELECT advisory.pid
         FROM pg_locks advisory
         JOIN pg_stat_activity activity
           ON activity.pid = advisory.pid
         WHERE advisory.locktype = 'advisory'
           AND advisory.granted
           AND advisory.database = (
               SELECT oid FROM pg_database WHERE datname = current_database()
           )
           AND activity.datname = current_database()
           AND activity.wait_event_type = 'Lock'
           AND activity.query LIKE 'UPDATE chain_phase_state%'
         LIMIT 1",
    )
    .fetch_optional(pool)
    .await?)
}

async fn wait_for_blocked_phase_lock_pid_until(
    pool: &sqlx::PgPool,
    deadline: tokio::time::Instant,
) -> Result<i32> {
    tokio::time::timeout_at(deadline, async {
        loop {
            if let Some(pid) = blocked_phase_lock_pid_once(pool).await? {
                return Ok::<_, anyhow::Error>(pid);
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .context("phase-lock owner did not block before the test deadline")?
}

async fn wait_for_backend_lock_wait_until(
    pool: &sqlx::PgPool,
    pid: i32,
    deadline: tokio::time::Instant,
) -> Result<()> {
    tokio::time::timeout_at(deadline, async {
        loop {
            let blocked: bool = sqlx::query_scalar(
                "SELECT EXISTS (
                     SELECT 1 FROM pg_stat_activity
                     WHERE pid = $1 AND datname = current_database()
                       AND wait_event_type = 'Lock'
                       AND query LIKE 'UPDATE chain_phase_state%'
                 )",
            )
            .bind(pid)
            .fetch_one(pool)
            .await?;
            if blocked {
                return Ok::<_, sqlx::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .context("phase-state update did not block before the test deadline")??;
    Ok(())
}

#[tokio::test]
async fn a_verify_redo_started_without_the_reference_is_compared_from_its_first_block() -> Result<()>
{
    let scratch = ScratchDatabase::create("production_verify_redo_mid_range").await?;
    let pool = scratch.pool();
    seed_lineage_and_heads(pool, SEPOLIA, 8, 7, 5).await?;
    seed_ingest_cursor(pool, SEPOLIA, "drpc-intake", 8).await?;
    seed_watch_manifest(pool, SEPOLIA).await?;
    insert_log(pool, SEPOLIA, 1).await?;
    seed_completed_spine_prerequisites(pool, SEPOLIA, 8).await?;
    let reference = Arc::new(FixtureReferences::new([reference_log(SEPOLIA, 1)]));
    let runner = verifier_runner(&scratch, reference.clone(), Arc::new(CompleteLivePhase)).await?;
    runner
        .run_chain(&sepolia_chain()?, CancellationToken::new())
        .await?;
    let level = "SELECT verification_level FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'verify'";
    // A redo without a reference saved its checkpoint at block 3 of 5 and was killed.
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'running', redo_in_progress = true, redo_mode = 'redo',
             redo_previous_phase_status = 'completed', redo_previous_started_at = started_at,
             redo_previous_finished_at = finished_at, finished_at = NULL,
             redo_attempt_generation = redo_attempt_generation + 1,
             redo_from_block_number = 0, redo_to_block_number = 5,
             redo_current_block_number = 3, redo_current_block_hash = $2,
             redo_target_block_number = 5, redo_target_block_hash = $3
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .bind(block_hash(SEPOLIA, 3))
    .bind(block_hash(SEPOLIA, 5))
    .execute(pool)
    .await?;
    reference.set_log_data(SEPOLIA, 2);
    reference.clear_calls();
    let error = runner
        .redo(
            &sepolia_independent_chain()?,
            RedoPhase::Phase(PhaseName::Verify),
            BlockRange::new(0, 5)?,
            CancellationToken::new(),
        )
        .await
        .expect_err("the reference contradicts a block below the checkpoint");
    assert!(
        error.to_string().contains("ours=0x01, reference=0x02"),
        "{error}"
    );
    let retained: Option<String> = sqlx::query_scalar(level)
        .bind(SEPOLIA)
        .fetch_one(pool)
        .await?;
    assert_eq!(retained.as_deref(), Some("quick_synced"));
    drop(runner);
    scratch.cleanup().await
}

#[tokio::test]
async fn a_verify_redo_compares_a_contract_that_interpret_takes_back_meanwhile() -> Result<()> {
    // The redo has read what it watches, so its second batch still finds the difference.
    let beside = verify_redo_beside_an_interpret_redo(Some(2), "redo", None).await?;
    let kind = beside.error.kind();
    assert_eq!(kind, ErrorKind::VerificationMismatch, "{}", beside.error);
    assert_eq!(beside.compared[0], (0, FIRST_VERIFY_BATCH_END));
    let second = (FIRST_VERIFY_BATCH_END + 1, MULTI_BATCH_VERIFY_TARGET);
    assert!(beside.compared[1..].iter().all(|batch| *batch == second));
    assert!(beside.unfinished);
    Ok(())
}

#[tokio::test]
async fn an_unfinished_interpret_redo_refuses_a_verify_redo_with_a_reference() -> Result<()> {
    let stale_flag = format!(
        "label hashes are already bound to different raw bytes or normalization state; \
         conflicting batch rows [0={STALE_LABEL}]; {}",
        bigname_interpret::NORMALIZATION_STATE_REPAIR_REASON
    );
    let taken_over = format!("required downstream redo active: {stale_flag}");
    for (mode, last_error, command) in [
        (
            "redo",
            None,
            "rerun `phase-runner redo --chain CHAIN --phase interpret RANGE`",
        ),
        // A rerun would stop at the same label, so the flag recomputation comes first.
        (
            "redo",
            Some(stale_flag.as_str()),
            "run `phase-runner redo --chain CHAIN --phase recompute-flags RANGE`; that redo \
             stopped at a stale label flag",
        ),
        // The recomputation took over a redo that had not found all of its contracts again.
        (
            "recompute_flags",
            Some(taken_over.as_str()),
            "rerun `phase-runner redo --chain CHAIN --phase recompute-flags RANGE`",
        ),
    ] {
        let range = format!("--from-block 0 --to-block {MULTI_BATCH_VERIFY_TARGET}");
        let way_out = format!(
            "while phase interpret is running; its redo is unfinished, so if no process is \
             running it, finish it first: {}",
            command.replace("CHAIN", SEPOLIA).replace("RANGE", &range)
        );
        // It is refused at its start, or by the retry when the other work begins a moment later.
        for (before_batch, unfinished) in [(None, false), (Some(1), true)] {
            let beside =
                verify_redo_beside_an_interpret_redo(before_batch, mode, last_error).await?;
            let error = &beside.error;
            assert_eq!(error.kind(), ErrorKind::InvalidTransition, "{error}");
            assert!(error.to_string().contains(&way_out), "{error}");
            assert!(beside.compared.is_empty(), "{:?}", beside.compared);
            assert_eq!(beside.unfinished, unfinished);
        }
    }
    Ok(())
}

struct BesideInterpretRedo {
    error: RunnerError,
    compared: Vec<(i64, i64)>,
    /// Whether the Verify redo is left unfinished.
    unfinished: bool,
}

/// Runs a Verify redo of two batches. The reference has a log of a discovered contract in the
/// second one that is not stored. An Interpret redo of the same blocks has taken the contract back.
/// Its row looks like this before the given batch, or else before the Verify redo.
async fn verify_redo_beside_an_interpret_redo(
    before_batch: Option<usize>,
    mode: &'static str,
    last_error: Option<&str>,
) -> Result<BesideInterpretRedo> {
    let scratch = ScratchDatabase::create("production_verify_redo_beside_interpret").await?;
    let pool = scratch.pool();
    let target = MULTI_BATCH_VERIFY_TARGET;
    seed_sparse_verify_boundaries(pool).await?;
    seed_ingest_cursor(pool, SEPOLIA, "drpc-intake", target).await?;
    seed_watch_manifest(pool, SEPOLIA).await?;
    seed_discovered_contract(pool, SEPOLIA).await?;
    sqlx::query(
        "INSERT INTO label_preimages (
             labelhash, raw_label, decoded_label, normalizer_version, normalized_under_version,
             normalization_error, source_kind, source_priority, provenance
         )
         VALUES ($1, 'alice', 'alice', 'stale-version', false, 'stale flag', 'test', 100,
                 jsonb_build_object('chain_id', $2::text, 'block_number', 5))",
    )
    .bind(STALE_LABEL)
    .bind(SEPOLIA)
    .execute(pool)
    .await?;
    seed_completed_spine_prerequisites(pool, SEPOLIA, target).await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'completed', verification_level = 'quick_synced',
             current_block_number = $2, current_block_hash = $3,
             target_block_number = $2, target_block_hash = $3,
             started_at = now(), finished_at = now()
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .bind(target)
    .bind(block_hash(SEPOLIA, target))
    .execute(pool)
    .await?;
    let reference = Arc::new(FixtureReferences::new([VerificationLog {
        block_hash: block_hash(SEPOLIA, target),
        block_number: target,
        address: DISCOVERED_CONTRACT.to_owned(),
        ..reference_log(SEPOLIA, 1)
    }]));
    let batches = Arc::new(AtomicUsize::new(0));
    let runner = verifier_runner(&scratch, reference.clone(), Arc::new(CompleteLivePhase))
        .await?
        .with_before_phase_context({
            let (pool, last_error) = (pool.clone(), last_error.map(str::to_owned));
            move |phase| {
                let (pool, batches) = (pool.clone(), Arc::clone(&batches));
                let last_error = last_error.clone();
                async move {
                    if phase == PhaseName::Verify
                        && Some(batches.fetch_add(1, Ordering::SeqCst) + 1) == before_batch
                    {
                        leave_interpret_redo(&pool, SEPOLIA, mode, last_error.as_deref())
                            .await
                            .expect("the Interpret redo begins");
                    }
                }
            }
        });
    if before_batch.is_none() {
        leave_interpret_redo(pool, SEPOLIA, mode, last_error).await?;
    }
    let error = runner
        .redo(
            &sepolia_independent_chain()?,
            RedoPhase::Phase(PhaseName::Verify),
            BlockRange::new(0, target)?,
            CancellationToken::new(),
        )
        .await
        .expect_err("the redo must not confirm a history that misses a log");
    let (level, unfinished): (String, bool) = sqlx::query_as(
        "SELECT verification_level, redo_in_progress FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(SEPOLIA)
    .fetch_one(pool)
    .await?;
    assert_eq!(level, "quick_synced");
    let compared = reference
        .calls()
        .iter()
        .map(|call| (call.from, call.to))
        .collect();
    drop(runner);
    scratch.cleanup().await?;
    Ok(BesideInterpretRedo {
        error,
        compared,
        unfinished,
    })
}

const DISCOVERED_CONTRACT: &str = "0x00000000000000000000000000000000000000d1";
const STALE_LABEL: &str = "0xa11ce";

/// A contract that Interpret found on the chain in block 1, watched like the declared one.
async fn seed_discovered_contract(pool: &sqlx::PgPool, chain_id: &str) -> Result<()> {
    let contract_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO contract_instances (
             contract_instance_id, chain_id, contract_kind, provenance
         )
         VALUES ($1, $2, 'contract', '{}'::jsonb)",
    )
    .bind(contract_id)
    .bind(chain_id)
    .execute(pool)
    .await?;
    sqlx::query(
        "INSERT INTO contract_instance_addresses (
             contract_instance_id, chain_id, address,
             active_from_block_number, source_manifest_id, provenance
         )
         SELECT $1, $2, $3, 1, manifest_id, '{}'::jsonb
         FROM manifest_versions WHERE chain_id = $2",
    )
    .bind(contract_id)
    .bind(chain_id)
    .bind(DISCOVERED_CONTRACT)
    .execute(pool)
    .await?;
    sqlx::query(
        "INSERT INTO discovery_edges (
             chain_id, edge_kind, from_contract_instance_id, to_contract_instance_id,
             discovery_source, admission_basis, source_manifest_id,
             active_from_block_number, active_from_block_hash, canonicality_state
         )
         SELECT $2, 'registry_announcement', $1, $1, 'test', 'test', manifest_id, 1, $3, 'finalized'
         FROM manifest_versions WHERE chain_id = $2",
    )
    .bind(contract_id)
    .bind(chain_id)
    .bind(block_hash(chain_id, 1))
    .execute(pool)
    .await?;
    Ok(())
}

/// What an Interpret redo leaves after its first batch: it is on record, and the contracts
/// discovered in its range are taken back until it reaches their blocks again.
async fn leave_interpret_redo(
    pool: &sqlx::PgPool,
    chain_id: &str,
    mode: &str,
    last_error: Option<&str>,
) -> Result<()> {
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'running', redo_in_progress = true, redo_mode = $2, last_error = $3,
             redo_previous_phase_status = 'completed', redo_previous_started_at = started_at,
             redo_previous_finished_at = finished_at, finished_at = NULL,
             redo_attempt_generation = redo_attempt_generation + 1,
             redo_from_block_number = 0, redo_to_block_number = current_block_number
         WHERE chain_id = $1 AND phase_name = 'interpret'",
    )
    .bind(chain_id)
    .bind(mode)
    .bind(last_error)
    .execute(pool)
    .await?;
    sqlx::query(
        "UPDATE discovery_edges
         SET canonicality_state = 'orphaned', deactivated_at = now()
         WHERE chain_id = $1",
    )
    .bind(chain_id)
    .execute(pool)
    .await?;
    Ok(())
}
