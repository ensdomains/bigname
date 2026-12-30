#[allow(dead_code)]
mod support;

#[path = "spine/chain_retries.rs"]
mod chain_retries;
#[path = "spine/recompute_stamped_by_reorg.rs"]
mod recompute_stamped_by_reorg;
#[path = "spine/redo_overtaken_by_reorg.rs"]
mod redo_overtaken_by_reorg;
#[path = "spine/redo_stopped_finite_phase.rs"]
mod redo_stopped_finite_phase;
#[path = "spine/redo_stopped_recovery.rs"]
mod redo_stopped_recovery;
#[path = "spine/stamped_running_row.rs"]
mod stamped_running_row;
#[path = "spine/terminal_stop.rs"]
mod terminal_stop;
#[path = "spine/walk_index_restore.rs"]
mod walk_index_restore;

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result};
use phase_runner::{
    RunnerPhaseProgress,
    capacity::{CapacityFuture, CapacityGuard, CapacityMeasurement, CapacityProbe},
    cli::resolve_all_redo_chains,
    config::{CapacityConfig, ChainConfig, RuntimeConfig, SeedBasis, SourceConfig, TimingConfig},
    error::{ErrorKind, RunnerError, RunnerResult},
    heads::{BlockMarker, HeadMarkers, publish_heads},
    metrics::{RunnerLoopHeartbeat, RunnerMetricsFeed},
    phase::{
        BlockRange, LoopbackPhase, Phase, PhaseBatchOutcome, PhaseContext, PhaseFuture, PhaseName,
        PhaseProgress, PhaseSet, RedoAttemptFence, RunMode, SourceProgress, VerificationLevel,
    },
    phase_lock::PhaseLock,
    runner::{PhaseRunner, RedoPhase},
    state::{PhaseStatus, PhaseStore, StartDisposition},
};
use serde_json::json;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use support::{ScratchDatabase, assert_connection_hash_stamp, seed_lineage};

#[tokio::test]
async fn phase_transitions_are_legal_and_persisted() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_transitions").await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    let chain = "transition-chain";
    store.initialize_chain(chain).await?;

    let error = store
        .start_phase(chain, PhaseName::Interpret, &RunMode::Normal)
        .await
        .expect_err("interpret must wait for ingest");
    assert_eq!(error.kind(), ErrorKind::InvalidTransition);
    let error = complete_phase_with_lock(
        &scratch,
        &store,
        chain,
        PhaseName::Verify,
        &PhaseProgress::default(),
    )
    .await
    .expect_err("an idle phase cannot complete");
    assert_eq!(error.kind(), ErrorKind::InvalidTransition);

    let marker = BlockMarker::new(7, "transition-block-7")?;
    let ingest_progress = PhaseProgress {
        current: Some(marker.clone()),
        target: Some(marker.clone()),
        live_handoff: Some(marker),
        ..PhaseProgress::default()
    };
    assert_eq!(
        store
            .start_phase(chain, PhaseName::Ingest, &RunMode::Normal)
            .await?,
        StartDisposition::Started
    );
    store.pause_phase(chain, PhaseName::Ingest).await?;
    assert_eq!(
        store.status(chain, PhaseName::Ingest).await?,
        PhaseStatus::Paused
    );
    store.resume_phase(chain, PhaseName::Ingest).await?;
    complete_phase_with_lock(&scratch, &store, chain, PhaseName::Ingest, &ingest_progress).await?;

    for phase in [PhaseName::Interpret, PhaseName::Project] {
        store.start_phase(chain, phase, &RunMode::Normal).await?;
        complete_phase_with_lock(&scratch, &store, chain, phase, &PhaseProgress::default()).await?;
    }
    store
        .start_phase(chain, PhaseName::Verify, &RunMode::Normal)
        .await?;
    store
        .start_phase(chain, PhaseName::Live, &RunMode::Normal)
        .await?;
    assert_eq!(
        store.status(chain, PhaseName::Verify).await?,
        PhaseStatus::Running
    );
    assert_eq!(
        store.status(chain, PhaseName::Live).await?,
        PhaseStatus::Running
    );
    complete_phase_with_lock(
        &scratch,
        &store,
        chain,
        PhaseName::Verify,
        &PhaseProgress {
            verification_level: Some(VerificationLevel::QuickSynced),
            ..PhaseProgress::default()
        },
    )
    .await?;
    complete_phase_with_lock(
        &scratch,
        &store,
        chain,
        PhaseName::Live,
        &PhaseProgress::default(),
    )
    .await?;

    let error = store
        .fail_phase(chain, PhaseName::Project, "late generic failure")
        .await
        .expect_err("the general failure path cannot demote a completed Project");
    assert_eq!(error.kind(), ErrorKind::InvalidTransition);

    assert_eq!(
        store
            .start_phase(chain, PhaseName::Project, &RunMode::Normal)
            .await?,
        StartDisposition::AlreadyCompleted
    );
    let error = store
        .start_phase(
            chain,
            PhaseName::Project,
            &RunMode::Redo(BlockRange::new(1, 2)?),
        )
        .await
        .expect_err("redo transitions must use the runner so prior state can be restored");
    assert_eq!(error.kind(), ErrorKind::Configuration);
    scratch.cleanup().await
}

#[tokio::test]
async fn completed_project_cannot_enter_ingest_verify_retained_recovery() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_recovery_marker_collision").await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    let chain_id = "recovery-marker-collision";
    store.initialize_chain(chain_id).await?;
    mark_completed(scratch.pool(), chain_id, PhaseName::Ingest, None).await?;
    mark_completed(
        scratch.pool(),
        chain_id,
        PhaseName::Interpret,
        Some(phase_runner::INTERPRETER_CONTENT_HASH),
    )
    .await?;
    mark_completed(
        scratch.pool(),
        chain_id,
        PhaseName::Project,
        Some(phase_runner::PROJECTION_CONTENT_HASH),
    )
    .await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'failed',
             last_error = 'completed phase validation failed: ordinary project failure',
             current_block_number = 42, current_block_hash = 'project-block-42',
             target_block_number = 42, target_block_hash = 'project-block-42',
             started_at = now(), finished_at = now(), updated_at = now()
         WHERE chain_id = $1 AND phase_name = 'project'",
    )
    .bind(chain_id)
    .execute(scratch.pool())
    .await?;
    assert_eq!(
        store
            .start_phase(chain_id, PhaseName::Project, &RunMode::Normal)
            .await?,
        StartDisposition::Started,
        "a completed-looking Project must not enter Ingest/Verify retained-completion recovery"
    );
    scratch.cleanup().await
}

#[tokio::test]
async fn failure_prefix_without_structural_evidence_cannot_authorize_ingest_recovery() -> Result<()>
{
    let scratch = ScratchDatabase::create("phase_runner_recovery_prefix_without_evidence").await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    let chain_id = "recovery-prefix-without-evidence";
    store.initialize_chain(chain_id).await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'failed',
             last_error = 'completed phase validation failed: text without retained evidence',
             current_block_number = NULL, current_block_hash = NULL,
             target_block_number = NULL, target_block_hash = NULL,
             live_handoff_block_number = NULL, live_handoff_block_hash = NULL,
             started_at = now(), finished_at = now(), updated_at = now()
         WHERE chain_id = $1 AND phase_name = 'ingest'",
    )
    .bind(chain_id)
    .execute(scratch.pool())
    .await?;

    assert_eq!(
        store
            .start_phase(chain_id, PhaseName::Ingest, &RunMode::Normal)
            .await?,
        StartDisposition::Started,
        "the completed-validation prefix cannot replace retained Ingest evidence"
    );
    assert_eq!(
        store.status(chain_id, PhaseName::Ingest).await?,
        PhaseStatus::Running,
        "the failed Ingest row must take the ordinary restart path"
    );
    scratch.cleanup().await
}

#[tokio::test]
async fn second_runner_fails_loudly_when_phase_lock_is_held() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_lock").await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    store.initialize_chain("lock-chain").await?;
    mark_completed(scratch.pool(), "lock-chain", PhaseName::Ingest, None).await?;
    mark_completed(
        scratch.pool(),
        "lock-chain",
        PhaseName::Interpret,
        Some(phase_runner::INTERPRETER_CONTENT_HASH),
    )
    .await?;
    set_phase_extent(scratch.pool(), "lock-chain", PhaseName::Interpret, 0).await?;
    seed_interpret_redo_presence(scratch.pool(), "lock-chain", 0).await?;
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let blocking = Arc::new(BlockingPhase {
        name: PhaseName::Interpret,
        entered: Arc::clone(&entered),
        release: Arc::clone(&release),
    });
    let first = runner(
        scratch.runner(),
        phase_set_replacing(PhaseName::Interpret, blocking)?,
        available_capacity(),
        "lock-holder",
    )?;
    let second = runner(
        scratch.runner(),
        PhaseSet::loopback(),
        available_capacity(),
        "lock-contender",
    )?;
    let chain = chain("lock-chain")?;
    let first_chain = chain.clone();
    let first_task = tokio::spawn(async move {
        first
            .redo(
                &first_chain,
                RedoPhase::Phase(PhaseName::Interpret),
                BlockRange::new(0, 0).expect("fixed range"),
                CancellationToken::new(),
            )
            .await
    });
    entered.notified().await;

    let error = second
        .redo(
            &chain,
            RedoPhase::Phase(PhaseName::Interpret),
            BlockRange::new(0, 0)?,
            CancellationToken::new(),
        )
        .await
        .expect_err("a second runner must not share one phase lock");
    assert_eq!(error.kind(), ErrorKind::LockHeld);
    assert!(error.to_string().contains("refusing a second runner"));

    release.notify_one();
    first_task.await??;
    scratch.cleanup().await
}

#[tokio::test]
async fn derived_write_refuses_a_recorded_content_hash_mismatch() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_hash").await?;
    assert_connection_hash_stamp(&scratch.runner()).await?;
    let chain_id = "hash-chain";
    let store = PhaseStore::new(scratch.runner().pool().clone());
    store.initialize_chain(chain_id).await?;
    seed_readable_lineage(scratch.pool(), chain_id, 1).await?;
    sqlx::query(
        "
        UPDATE chain_phase_state
        SET phase_status = 'completed',
            input_content_hash = 'keccak256:older-binary',
            started_at = now(),
            finished_at = now(),
            updated_at = now()
        WHERE chain_id = $1
          AND phase_name = 'interpret'
        ",
    )
    .bind(chain_id)
    .execute(scratch.pool())
    .await?;
    let runner = runner(
        scratch.runner(),
        PhaseSet::loopback(),
        available_capacity(),
        "hash-runner",
    )?;
    let error = runner
        .redo(
            &chain(chain_id)?,
            RedoPhase::Phase(PhaseName::Project),
            BlockRange::new(0, 1)?,
            CancellationToken::new(),
        )
        .await
        .expect_err("a mismatched binary must not start derived writes");
    assert_eq!(error.kind(), ErrorKind::ContentHashMismatch);
    assert!(error.to_string().contains("refusing derived writes"));
    assert!(error.to_string().contains("keccak256:older-binary"));
    assert_eq!(
        store.status(chain_id, PhaseName::Project).await?,
        PhaseStatus::Idle
    );
    scratch.cleanup().await
}

#[tokio::test]
async fn a_stop_while_the_capacity_probe_is_stalled_returns_without_it() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_stalled_capacity_probe").await?;
    let chain_id = "stalled-capacity-probe-chain";
    seed_identified_lineage(scratch.pool(), chain_id, 3).await?;
    // The probe never answers, which is what a stalled database looks like from
    // the batch prelude; the phase has already started by the time it is asked.
    let runner = runner(
        scratch.runner(),
        complete_phase_set(None),
        CapacityGuard::new(CapacityConfig::default(), Arc::new(NeverAnswers)),
        "stalled-capacity-probe-runner",
    )?;
    let chain = chain(chain_id)?;
    let cancellation = CancellationToken::new();
    let run_cancellation = cancellation.clone();
    let task = tokio::spawn(async move { runner.run_chain(&chain, run_cancellation).await });

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let status: Option<String> = sqlx::query_scalar(
                "SELECT phase_status FROM chain_phase_state
                 WHERE chain_id = $1 AND phase_name = 'ingest'",
            )
            .bind(chain_id)
            .fetch_optional(scratch.pool())
            .await?;
            if status.as_deref() == Some("running") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;

    cancellation.cancel();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .map_err(|_| anyhow::anyhow!("the stop was held by the stalled capacity probe"))???;
    scratch.cleanup().await
}

#[tokio::test]
async fn a_stop_while_phase_start_waits_on_a_held_row_returns_without_it() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_start_waits_on_row").await?;
    let chain_id = "start-waits-on-row-chain";
    seed_identified_lineage(scratch.pool(), chain_id, 3).await?;
    PhaseStore::new(scratch.runner().pool().clone())
        .initialize_chain(chain_id)
        .await?;
    // Another session holds the Ingest row, so `start_phase` blocks on its
    // `FOR UPDATE` with no lock timeout. The hold outlives the whole test.
    let mut holder = scratch.pool().begin().await?;
    sqlx::query(
        "SELECT 1 FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'ingest' FOR UPDATE",
    )
    .bind(chain_id)
    .execute(&mut *holder)
    .await?;

    let runner = runner(
        scratch.runner(),
        complete_phase_set(None),
        available_capacity(),
        "start-waits-on-row-runner",
    )?;
    let chain = chain(chain_id)?;
    let cancellation = CancellationToken::new();
    let run_cancellation = cancellation.clone();
    let task = tokio::spawn(async move { runner.run_chain(&chain, run_cancellation).await });

    // Wait until the runner is really parked on the row before stopping it.
    let holder_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *holder)
        .await?;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let waiting: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_stat_activity
                 WHERE datname = current_database() AND wait_event_type = 'Lock'
                   AND $1 = ANY(pg_blocking_pids(pid))",
            )
            .bind(holder_pid)
            .fetch_one(scratch.pool())
            .await?;
            if waiting >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;

    cancellation.cancel();
    let outcome = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .map_err(|_| anyhow::anyhow!("the stop was held by the phase start's row wait"))??;
    outcome?;
    holder.rollback().await?;
    scratch.cleanup().await
}

#[tokio::test]
async fn a_stop_while_post_batch_settlement_waits_on_a_held_row_is_bounded() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_settlement_waits_on_row").await?;
    let chain_id = "settlement-waits-on-row-chain";
    seed_identified_lineage(scratch.pool(), chain_id, 3).await?;
    PhaseStore::new(scratch.runner().pool().clone())
        .initialize_chain(chain_id)
        .await?;
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let blocking = Arc::new(BlockingIngestPhase {
        heads: HeadMarkers {
            latest: BlockMarker::new(3, format!("{chain_id}-block-3"))?,
            safe: Some(BlockMarker::new(2, format!("{chain_id}-block-2"))?),
            finalized: Some(BlockMarker::new(1, format!("{chain_id}-block-1"))?),
        },
        entered: Arc::clone(&entered),
        release: Arc::clone(&release),
    });
    let runner = runner(
        scratch.runner(),
        phase_set_replacing(PhaseName::Ingest, blocking)?,
        available_capacity(),
        "settlement-waits-on-row-runner",
    )?
    .with_stop_deadline(Duration::from_millis(200));
    let chain = chain(chain_id)?;
    let cancellation = CancellationToken::new();
    let run_cancellation = cancellation.clone();
    let task = tokio::spawn(async move { runner.run_chain(&chain, run_cancellation).await });

    // The batch is running, so its start has committed and the row is free to
    // hold. The progress write that follows the batch then blocks on it.
    entered.notified().await;
    let mut holder = scratch.pool().begin().await?;
    sqlx::query(
        "SELECT 1 FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'ingest' FOR UPDATE",
    )
    .bind(chain_id)
    .execute(&mut *holder)
    .await?;
    release.notify_one();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let waiting: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_stat_activity
                 WHERE datname = current_database() AND wait_event_type = 'Lock'
                   AND query LIKE '%chain_phase_state%'",
            )
            .fetch_one(scratch.pool())
            .await?;
            if waiting >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;

    cancellation.cancel();
    let outcome = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .map_err(|_| anyhow::anyhow!("the stop was held by the post-batch settlement"))??;
    let error = outcome.expect_err("a settlement that outran the stop's deadline is reported");
    let message = error.to_string();
    assert!(message.contains("post-batch settlement"), "{message}");
    assert!(message.contains("did not finish within"), "{message}");
    assert!(message.contains(chain_id), "{message}");
    holder.rollback().await?;
    scratch.cleanup().await
}

#[tokio::test]
async fn runner_writes_transitions_cursors_heads_and_heartbeats() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_writes").await?;
    let chain_id = "write-chain";
    seed_identified_lineage(scratch.pool(), chain_id, 3).await?;
    let heads = HeadMarkers {
        latest: BlockMarker::new(3, format!("{chain_id}-block-3"))?,
        safe: Some(BlockMarker::new(2, format!("{chain_id}-block-2"))?),
        finalized: Some(BlockMarker::new(1, format!("{chain_id}-block-1"))?),
    };
    let phases = complete_phase_set(Some(heads));
    let loop_heartbeat = RunnerLoopHeartbeat::default();
    loop_heartbeat.record_progress(chain_id);
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    assert!(
        loop_heartbeat
            .age_seconds(chain_id)
            .is_some_and(|age| age >= 1)
    );
    let runner = runner(
        scratch.runner(),
        phases,
        available_capacity(),
        "write-runner",
    )?
    .with_loop_heartbeat(loop_heartbeat.clone());
    let mut chain = chain(chain_id)?;
    chain.verify_before_live = true;
    runner.run_chain(&chain, CancellationToken::new()).await?;
    assert_eq!(loop_heartbeat.age_seconds(chain_id), Some(0));

    let stored_heads: (i64, String, Option<i64>, Option<i64>) = sqlx::query_as(
        "
        SELECT latest_block_number, latest_block_hash,
               safe_block_number, finalized_block_number
        FROM chain_heads
        WHERE chain_id = $1
        ",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        stored_heads,
        (3, format!("{chain_id}-block-3"), Some(2), Some(1))
    );
    let states: Vec<(i64, String)> = sqlx::query_as(
        "
        SELECT block_number, canonicality_state::text
        FROM chain_lineage
        WHERE chain_id = $1
        ORDER BY block_number
        ",
    )
    .bind(chain_id)
    .fetch_all(scratch.pool())
    .await?;
    assert_eq!(
        states,
        vec![
            (0, "finalized".to_owned()),
            (1, "finalized".to_owned()),
            (2, "safe".to_owned()),
            (3, "canonical".to_owned()),
        ]
    );
    let cursor: (i64, Option<i64>, Option<String>) = sqlx::query_as(
        "
        SELECT next_block_number, last_processed_block_number,
               last_processed_block_hash
        FROM ingest_cursors
        WHERE chain_id = $1
          AND source_key = 'source'
        ",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(cursor, (4, Some(3), Some(format!("{chain_id}-block-3"))));
    let heartbeats: i64 = sqlx::query_scalar(
        "
        SELECT count(*)
        FROM service_heartbeats
        WHERE service_name = 'phase-runner'
          AND instance_id = 'write-runner'
          AND chain_id = $1
        ",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(heartbeats, 5);
    let stamped_rows: i64 = sqlx::query_scalar(
        "
        SELECT count(*)
        FROM chain_phase_state
        WHERE chain_id = $1
          AND phase_status = 'completed'
          AND input_content_hash = CASE
              WHEN phase_name IN ('project', 'live') THEN $3
              ELSE $2
          END
        ",
    )
    .bind(chain_id)
    .bind(phase_runner::INTERPRETER_CONTENT_HASH)
    .bind(phase_runner::PROJECTION_CONTENT_HASH)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(stamped_rows, 5);
    scratch.cleanup().await
}

#[tokio::test]
async fn settled_batches_wake_the_metrics_feed_only_when_it_is_wired() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_metrics_feed").await?;
    for (chain_id, wired) in [("feed-wired-chain", true), ("feed-unwired-chain", false)] {
        seed_identified_lineage(scratch.pool(), chain_id, 1).await?;
        let heads = HeadMarkers {
            latest: BlockMarker::new(1, format!("{chain_id}-block-1"))?,
            safe: None,
            finalized: None,
        };
        let feed = RunnerMetricsFeed::default();
        let mut runner = runner(
            scratch.runner(),
            complete_phase_set(Some(heads)),
            available_capacity(),
            "metrics-feed-runner",
        )?;
        if wired {
            runner = runner.with_metrics_feed(feed.clone());
        }
        runner
            .run_chain(&chain(chain_id)?, CancellationToken::new())
            .await?;
        let woken = tokio::time::timeout(Duration::from_millis(200), feed.committed())
            .await
            .is_ok();
        assert_eq!(
            woken, wired,
            "a settled Ingest or Project batch wakes the served-lag refresh only through the wired feed"
        );
    }
    scratch.cleanup().await
}

#[tokio::test]
async fn runner_loop_heartbeat_refreshes_across_completed_live_follow_passes() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_live_follow_heartbeat").await?;
    let chain_id = "live-follow-heartbeat-chain";
    seed_identified_lineage(scratch.pool(), chain_id, 1).await?;
    let heads = HeadMarkers {
        latest: BlockMarker::new(1, format!("{chain_id}-block-1"))?,
        safe: None,
        finalized: None,
    };
    let live_calls = Arc::new(AtomicUsize::new(0));
    let phases = continuous_complete_phase_set(heads, Arc::clone(&live_calls))?;
    let loop_heartbeat = RunnerLoopHeartbeat::default();
    loop_heartbeat.record_progress(chain_id);
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    assert!(
        loop_heartbeat
            .age_seconds(chain_id)
            .is_some_and(|age| age >= 1)
    );

    let mut timing = test_timing();
    timing.live_poll_interval = Duration::from_millis(600);
    let runner = PhaseRunner::new(
        scratch.runner(),
        phases,
        available_capacity(),
        "live-follow-heartbeat-runner",
        timing,
    )?
    .with_loop_heartbeat(loop_heartbeat.clone());
    let mut chain = chain(chain_id)?;
    chain.verify_before_live = true;
    let cancellation = CancellationToken::new();
    let run_cancellation = cancellation.clone();
    let task = tokio::spawn(async move { runner.run_chain(&chain, run_cancellation).await });

    tokio::time::timeout(Duration::from_secs(5), async {
        while live_calls.load(Ordering::SeqCst) < 3 {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    assert_eq!(loop_heartbeat.age_seconds(chain_id), Some(0));

    cancellation.cancel();
    task.await??;
    scratch.cleanup().await
}

#[tokio::test]
async fn discovery_repair_converges_after_reinterpret_adds_further_coverage() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_second_level_discovery_repair").await?;
    let chain_id = "second-level-discovery-repair-chain";
    seed_identified_lineage(scratch.pool(), chain_id, 1).await?;
    sqlx::query(
        "UPDATE ingest_cursors
         SET next_block_number = 2, target_block_number = 1,
             last_processed_block_number = 1,
             last_processed_block_hash = $2
         WHERE chain_id = $1 AND source_key = 'source'",
    )
    .bind(chain_id)
    .bind(format!("{chain_id}-block-1"))
    .execute(scratch.pool())
    .await?;
    let heads = HeadMarkers {
        latest: BlockMarker::new(1, format!("{chain_id}-block-1"))?,
        safe: None,
        finalized: None,
    };
    publish_heads(scratch.pool(), chain_id, &heads).await?;
    let sequence = Arc::new(Mutex::new(Vec::new()));
    let interpret_calls = Arc::new(AtomicUsize::new(0));
    let phases = PhaseSet::new([
        Arc::new(RecordedCompletePhase::new(
            PhaseName::Ingest,
            Some(heads.clone()),
            Arc::clone(&sequence),
        )),
        Arc::new(SecondLevelDiscoveryStampInterpretPhase {
            pool: scratch.pool().clone(),
            calls: Arc::clone(&interpret_calls),
            stamp_limit: 2,
            sequence: Arc::clone(&sequence),
        }),
        Arc::new(RecordedCompletePhase::new(
            PhaseName::Project,
            None,
            Arc::clone(&sequence),
        )),
        complete_phase(PhaseName::Verify, None),
        Arc::new(RecordedCompletePhase::new(
            PhaseName::Live,
            Some(heads),
            Arc::clone(&sequence),
        )),
    ])?;
    let mut configured_chain = chain(chain_id)?;
    configured_chain.verify_before_live = true;
    runner(
        scratch.runner(),
        phases,
        available_capacity(),
        "second-level-discovery-repair-runner",
    )?
    .run_chain(&configured_chain, CancellationToken::new())
    .await?;

    assert_eq!(interpret_calls.load(Ordering::SeqCst), 3);
    assert_subsequence(
        &sequence.lock().expect("phase sequence lock"),
        &[
            "ingest:normal",
            "interpret:normal",
            "ingest:redo",
            "interpret:redo",
            "ingest:redo",
            "interpret:redo",
            "project:normal",
        ],
    );
    let ingest: (bool, i64) = sqlx::query_as(
        "SELECT redo_in_progress, redo_attempt_generation
         FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'ingest'",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(ingest, (false, 4));
    scratch.cleanup().await
}

#[tokio::test]
async fn attested_operator_interpret_redo_repairs_discovery_before_project() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_operator_discovery_repair").await?;
    let chain_id = "operator-discovery-repair-chain";
    let authority_generation = "operator-discovery-repair-generation";
    let store = PhaseStore::new(scratch.pool().clone());
    store.initialize_chain(chain_id).await?;
    seed_interpret_redo_presence(scratch.pool(), chain_id, 1).await?;
    for (phase, content_hash) in [
        (PhaseName::Ingest, None),
        (
            PhaseName::Interpret,
            Some(phase_runner::INTERPRETER_CONTENT_HASH),
        ),
        (
            PhaseName::Project,
            Some(phase_runner::PROJECTION_CONTENT_HASH),
        ),
    ] {
        mark_completed(scratch.pool(), chain_id, phase, content_hash).await?;
        set_phase_extent(scratch.pool(), chain_id, phase, 1).await?;
    }
    let heads = HeadMarkers {
        latest: BlockMarker::new(1, format!("{chain_id}-block-1"))?,
        safe: None,
        finalized: None,
    };
    publish_heads(scratch.pool(), chain_id, &heads).await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET live_handoff_block_number = 1,
             live_handoff_block_hash = $2
         WHERE chain_id = $1 AND phase_name = 'ingest'",
    )
    .bind(chain_id)
    .bind(format!("{chain_id}-block-1"))
    .execute(scratch.pool())
    .await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET input_content_hash = $2
         WHERE chain_id = $1 AND phase_name = 'interpret'",
    )
    .bind(chain_id)
    .bind(format!(
        "manifest-authority:{}:{authority_generation}",
        "a".repeat(64)
    ))
    .execute(scratch.pool())
    .await?;
    let sequence = Arc::new(Mutex::new(Vec::new()));
    let phases = PhaseSet::new([
        Arc::new(RecordedCompletePhase::new(
            PhaseName::Ingest,
            Some(heads.clone()),
            Arc::clone(&sequence),
        )),
        Arc::new(SecondLevelDiscoveryStampInterpretPhase {
            pool: scratch.pool().clone(),
            calls: Arc::new(AtomicUsize::new(0)),
            stamp_limit: 1,
            sequence: Arc::clone(&sequence),
        }),
        Arc::new(PendingGuardProjectPhase {
            pool: scratch.pool().clone(),
            calls: AtomicUsize::new(0),
            repaired: Arc::new(Notify::new()),
            sequence: Arc::clone(&sequence),
        }),
        complete_phase(PhaseName::Verify, None),
        Arc::new(RecordedCompletePhase::new(
            PhaseName::Live,
            Some(heads),
            Arc::clone(&sequence),
        )),
    ])?;

    runner(
        scratch.runner(),
        phases,
        available_capacity(),
        "operator-discovery-repair-runner",
    )?
    .with_watch_set_coverage_attestation(chain_id, authority_generation)
    .redo(
        &chain(chain_id)?,
        RedoPhase::Phase(PhaseName::Interpret),
        BlockRange::new(0, 1)?,
        CancellationToken::new(),
    )
    .await?;

    assert_subsequence(
        &sequence.lock().expect("phase sequence lock"),
        &[
            "interpret:redo",
            "ingest:redo",
            "interpret:redo",
            "project:redo",
        ],
    );
    let pending_ingest: bool = sqlx::query_scalar(
        "SELECT redo_in_progress FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'ingest'",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?;
    assert!(!pending_ingest);
    let attestation_rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM manifest_authority_attestations
         WHERE chain_id = $1 AND phase_name = 'interpret'",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(attestation_rows, 1);
    scratch.cleanup().await
}

#[tokio::test]
async fn all_phase_redo_repairs_discovery_before_project() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_all_discovery_repair").await?;
    let chain_id = "all-discovery-repair-chain";
    let store = PhaseStore::new(scratch.pool().clone());
    store.initialize_chain(chain_id).await?;
    seed_interpret_redo_presence(scratch.pool(), chain_id, 1).await?;
    for (phase, content_hash) in [
        (PhaseName::Ingest, None),
        (
            PhaseName::Interpret,
            Some(phase_runner::INTERPRETER_CONTENT_HASH),
        ),
        (
            PhaseName::Project,
            Some(phase_runner::PROJECTION_CONTENT_HASH),
        ),
        (PhaseName::Verify, None),
    ] {
        mark_completed(scratch.pool(), chain_id, phase, content_hash).await?;
        set_phase_extent(scratch.pool(), chain_id, phase, 1).await?;
    }
    let heads = HeadMarkers {
        latest: BlockMarker::new(1, format!("{chain_id}-block-1"))?,
        safe: None,
        finalized: None,
    };
    publish_heads(scratch.pool(), chain_id, &heads).await?;
    let sequence = Arc::new(Mutex::new(Vec::new()));
    let phases = PhaseSet::new([
        Arc::new(RecordedCompletePhase::new(
            PhaseName::Ingest,
            Some(heads.clone()),
            Arc::clone(&sequence),
        )),
        Arc::new(SecondLevelDiscoveryStampInterpretPhase {
            pool: scratch.pool().clone(),
            calls: Arc::new(AtomicUsize::new(0)),
            stamp_limit: 1,
            sequence: Arc::clone(&sequence),
        }),
        Arc::new(PendingGuardProjectPhase {
            pool: scratch.pool().clone(),
            calls: AtomicUsize::new(0),
            repaired: Arc::new(Notify::new()),
            sequence: Arc::clone(&sequence),
        }),
        complete_phase(PhaseName::Verify, None),
        Arc::new(RecordedCompletePhase::new(
            PhaseName::Live,
            Some(heads),
            Arc::clone(&sequence),
        )),
    ])?;

    runner(
        scratch.runner(),
        phases,
        available_capacity(),
        "all-discovery-repair-runner",
    )?
    .redo(
        &chain(chain_id)?,
        RedoPhase::All,
        BlockRange::new(0, 0)?,
        CancellationToken::new(),
    )
    .await?;

    assert_subsequence(
        &sequence.lock().expect("phase sequence lock"),
        &[
            "interpret:redo",
            "ingest:redo",
            "interpret:redo",
            "project:redo",
        ],
    );
    let pending_ingest: bool = sqlx::query_scalar(
        "SELECT redo_in_progress FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'ingest'",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?;
    assert!(!pending_ingest);
    scratch.cleanup().await
}

#[tokio::test]
async fn cancelled_discovery_repair_keeps_pending_work_without_exhaustion_error() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_cancelled_discovery_repair").await?;
    let chain_id = "cancelled-discovery-repair-chain";
    seed_identified_lineage(scratch.pool(), chain_id, 1).await?;
    PhaseStore::new(scratch.pool().clone())
        .initialize_chain(chain_id)
        .await?;
    mark_completed(scratch.pool(), chain_id, PhaseName::Ingest, None).await?;
    set_phase_extent(scratch.pool(), chain_id, PhaseName::Ingest, 1).await?;
    sqlx::query(
        "UPDATE ingest_cursors
         SET next_block_number = 2,
             target_block_number = 1,
             last_processed_block_number = 1,
             last_processed_block_hash = $2
         WHERE chain_id = $1 AND source_key = 'source'",
    )
    .bind(chain_id)
    .bind(format!("{chain_id}-block-1"))
    .execute(scratch.pool())
    .await?;
    let mut transaction = scratch.pool().begin().await?;
    bigname_manifests::install_required_ingest(
        &mut transaction,
        chain_id,
        0,
        bigname_manifests::RequiredIngestCause::DiscoveryWatchAdmission,
    )
    .await?;
    transaction.commit().await?;

    let cancellation = CancellationToken::new();
    cancellation.cancel();
    runner(
        scratch.runner(),
        complete_phase_set(None),
        available_capacity(),
        "cancelled-discovery-repair-runner",
    )?
    .run_chain(&chain(chain_id)?, cancellation)
    .await?;

    let pending_ingest: bool = sqlx::query_scalar(
        "SELECT redo_in_progress FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'ingest'",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?;
    assert!(pending_ingest);
    scratch.cleanup().await
}

#[tokio::test]
async fn discovery_repair_runaway_stops_at_operator_bound() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_discovery_repair_bound").await?;
    let chain_id = "discovery-repair-bound-chain";
    seed_identified_lineage(scratch.pool(), chain_id, 1).await?;
    sqlx::query(
        "UPDATE ingest_cursors
         SET next_block_number = 2, target_block_number = 1,
             last_processed_block_number = 1,
             last_processed_block_hash = $2
         WHERE chain_id = $1 AND source_key = 'source'",
    )
    .bind(chain_id)
    .bind(format!("{chain_id}-block-1"))
    .execute(scratch.pool())
    .await?;
    let heads = HeadMarkers {
        latest: BlockMarker::new(1, format!("{chain_id}-block-1"))?,
        safe: None,
        finalized: None,
    };
    publish_heads(scratch.pool(), chain_id, &heads).await?;
    let sequence = Arc::new(Mutex::new(Vec::new()));
    let interpret_calls = Arc::new(AtomicUsize::new(0));
    let phases = PhaseSet::new([
        Arc::new(RecordedCompletePhase::new(
            PhaseName::Ingest,
            Some(heads.clone()),
            Arc::clone(&sequence),
        )),
        Arc::new(SecondLevelDiscoveryStampInterpretPhase {
            pool: scratch.pool().clone(),
            calls: Arc::clone(&interpret_calls),
            stamp_limit: usize::MAX,
            sequence: Arc::clone(&sequence),
        }),
        Arc::new(RecordedCompletePhase::new(
            PhaseName::Project,
            None,
            Arc::clone(&sequence),
        )),
        complete_phase(PhaseName::Verify, None),
        Arc::new(RecordedCompletePhase::new(
            PhaseName::Live,
            Some(heads),
            Arc::clone(&sequence),
        )),
    ])?;
    let error = runner(
        scratch.runner(),
        phases,
        available_capacity(),
        "discovery-repair-bound-runner",
    )?
    .run_chain(&chain(chain_id)?, CancellationToken::new())
    .await
    .expect_err("non-monotonic discovery work must stop at the operator bound");

    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert!(
        error
            .to_string()
            .contains("did not converge after 8 passes")
    );
    assert!(error.to_string().contains("keep serving disabled"));
    assert!(error.to_string().contains("discovery_watch_admissions"));
    assert!(error.to_string().contains("chain_phase_state"));
    assert_eq!(interpret_calls.load(Ordering::SeqCst), 8);
    assert!(
        !sequence
            .lock()
            .expect("phase sequence lock")
            .iter()
            .any(|event| event.starts_with("project:")),
        "Project must remain fenced when repair does not converge"
    );
    scratch.cleanup().await
}

#[tokio::test]
async fn post_live_discovery_repair_runaway_stops_at_operator_bound() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_post_live_discovery_repair_bound").await?;
    let chain_id = "post-live-discovery-repair-bound-chain";
    seed_identified_lineage(scratch.pool(), chain_id, 1).await?;
    sqlx::query(
        "WITH manifest AS (
             INSERT INTO manifest_versions (
                 manifest_version, namespace, source_family, chain_id,
                 deployment_label, rollout_status, normalizer_version,
                 file_path, manifest_payload
             ) VALUES (1, 'fixture', 'repair_bound_source', $1,
                       'fixture', 'active', 'fixture', $2, '{}'::jsonb)
             RETURNING manifest_id
         )
         INSERT INTO manifest_discovery_rules (
             manifest_id, edge_kind, admission, rule_payload
         )
         SELECT manifest_id, 'resolver', 'fixture', '{}'::jsonb FROM manifest",
    )
    .bind(chain_id)
    .bind(format!("fixtures/{chain_id}.toml"))
    .execute(scratch.pool())
    .await?;
    sqlx::query(
        "UPDATE ingest_cursors
         SET next_block_number = 1, target_block_number = 0,
             last_processed_block_number = 0,
             last_processed_block_hash = $2
         WHERE chain_id = $1 AND source_key = 'source'",
    )
    .bind(chain_id)
    .bind(format!("{chain_id}-block-0"))
    .execute(scratch.pool())
    .await?;
    let initial_heads = HeadMarkers {
        latest: BlockMarker::new(0, format!("{chain_id}-block-0"))?,
        safe: None,
        finalized: None,
    };
    let live_heads = HeadMarkers {
        latest: BlockMarker::new(1, format!("{chain_id}-block-1"))?,
        safe: None,
        finalized: None,
    };
    publish_heads(scratch.pool(), chain_id, &initial_heads).await?;
    let sequence = Arc::new(Mutex::new(Vec::new()));
    let interpret_calls = Arc::new(AtomicUsize::new(0));
    let phases = PhaseSet::with_ingest_interpret_project_and_live(
        Arc::new(RecordedCompletePhase::new(
            PhaseName::Ingest,
            Some(initial_heads),
            Arc::clone(&sequence),
        )),
        Arc::new(PostLiveRunawayDiscoveryStampInterpretPhase {
            pool: scratch.pool().clone(),
            calls: Arc::clone(&interpret_calls),
            sequence: Arc::clone(&sequence),
            cancel_on_call: None,
        }),
        Arc::new(RecordedCompletePhase::new(
            PhaseName::Project,
            None,
            Arc::clone(&sequence),
        )),
        complete_phase(PhaseName::Verify, None),
        Arc::new(RecordedCompletePhase::new(
            PhaseName::Live,
            Some(live_heads),
            Arc::clone(&sequence),
        )),
    )?;
    let mut configured_chain = chain(chain_id)?;
    configured_chain.verify_before_live = true;
    let phase_runner = runner(
        scratch.runner(),
        phases,
        available_capacity(),
        "post-live-discovery-repair-bound-runner",
    )?;
    let task = tokio::spawn(async move {
        phase_runner
            .run_chain(&configured_chain, CancellationToken::new())
            .await
    });
    let result = tokio::time::timeout(Duration::from_secs(15), task)
        .await
        .context("post-Live discovery repair did not stop at its operator bound")?;
    let error = result?.expect_err("non-monotonic post-Live repair must fail loudly");

    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert!(
        error
            .to_string()
            .contains("did not converge after 9 passes")
    );
    assert_eq!(interpret_calls.load(Ordering::SeqCst), 10);
    let sequence = sequence.lock().expect("phase sequence lock").clone();
    let live_position = sequence
        .iter()
        .position(|event| event == "live:normal")
        .expect("the runaway must begin only after Live");
    let project_positions = sequence
        .iter()
        .enumerate()
        .filter_map(|(position, event)| event.starts_with("project:").then_some(position))
        .collect::<Vec<_>>();
    assert_eq!(
        project_positions.len(),
        1,
        "only the startup Project pass may run when post-Live repair does not converge: {sequence:?}"
    );
    assert!(
        project_positions[0] < live_position,
        "Project must remain fenced after Live when repair does not converge: {sequence:?}"
    );
    scratch.cleanup().await
}

#[tokio::test]
async fn post_live_cancelled_discovery_repair_keeps_pending_work_without_exhaustion_error()
-> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_post_live_cancelled_repair").await?;
    let chain_id = "post-live-cancelled-discovery-repair-chain";
    seed_identified_lineage(scratch.pool(), chain_id, 1).await?;
    sqlx::query(
        "WITH manifest AS (
             INSERT INTO manifest_versions (
                 manifest_version, namespace, source_family, chain_id,
                 deployment_label, rollout_status, normalizer_version,
                 file_path, manifest_payload
             ) VALUES (1, 'fixture', 'cancelled_repair_source', $1,
                       'fixture', 'active', 'fixture', $2, '{}'::jsonb)
             RETURNING manifest_id
         )
         INSERT INTO manifest_discovery_rules (
             manifest_id, edge_kind, admission, rule_payload
         )
         SELECT manifest_id, 'resolver', 'fixture', '{}'::jsonb FROM manifest",
    )
    .bind(chain_id)
    .bind(format!("fixtures/{chain_id}.toml"))
    .execute(scratch.pool())
    .await?;
    sqlx::query(
        "UPDATE ingest_cursors
         SET next_block_number = 1, target_block_number = 0,
             last_processed_block_number = 0,
             last_processed_block_hash = $2
         WHERE chain_id = $1 AND source_key = 'source'",
    )
    .bind(chain_id)
    .bind(format!("{chain_id}-block-0"))
    .execute(scratch.pool())
    .await?;
    let initial_heads = HeadMarkers {
        latest: BlockMarker::new(0, format!("{chain_id}-block-0"))?,
        safe: None,
        finalized: None,
    };
    let live_heads = HeadMarkers {
        latest: BlockMarker::new(1, format!("{chain_id}-block-1"))?,
        safe: None,
        finalized: None,
    };
    publish_heads(scratch.pool(), chain_id, &initial_heads).await?;
    let cancellation = CancellationToken::new();
    let sequence = Arc::new(Mutex::new(Vec::new()));
    let interpret_calls = Arc::new(AtomicUsize::new(0));
    let phases = PhaseSet::with_ingest_interpret_project_and_live(
        Arc::new(RecordedCompletePhase::new(
            PhaseName::Ingest,
            Some(initial_heads),
            Arc::clone(&sequence),
        )),
        Arc::new(PostLiveRunawayDiscoveryStampInterpretPhase {
            pool: scratch.pool().clone(),
            calls: Arc::clone(&interpret_calls),
            sequence: Arc::clone(&sequence),
            cancel_on_call: Some((9, cancellation.clone())),
        }),
        Arc::new(RecordedCompletePhase::new(
            PhaseName::Project,
            None,
            Arc::clone(&sequence),
        )),
        complete_phase(PhaseName::Verify, None),
        Arc::new(RecordedCompletePhase::new(
            PhaseName::Live,
            Some(live_heads),
            Arc::clone(&sequence),
        )),
    )?;
    let mut configured_chain = chain(chain_id)?;
    configured_chain.verify_before_live = true;

    runner(
        scratch.runner(),
        phases,
        available_capacity(),
        "post-live-cancelled-discovery-repair-runner",
    )?
    .run_chain(&configured_chain, cancellation.clone())
    .await?;

    assert!(cancellation.is_cancelled());
    assert_eq!(interpret_calls.load(Ordering::SeqCst), 10);
    let pending_ingest: bool = sqlx::query_scalar(
        "SELECT redo_in_progress FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'ingest'",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?;
    assert!(
        pending_ingest,
        "cancellation must preserve required Ingest work"
    );
    let sequence = sequence.lock().expect("phase sequence lock").clone();
    let live_position = sequence
        .iter()
        .position(|event| event == "live:normal")
        .expect("the cancelled repair must begin only after Live");
    assert!(
        sequence[live_position + 1..]
            .iter()
            .all(|event| !event.starts_with("project:")),
        "Project must remain fenced after post-Live repair cancellation: {sequence:?}"
    );
    scratch.cleanup().await
}

#[tokio::test]
async fn post_live_discovery_repair_precedes_project() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_post_live_discovery_repair").await?;
    let chain_id = "post-live-discovery-repair-chain";
    seed_identified_lineage(scratch.pool(), chain_id, 1).await?;
    sqlx::query(
        "UPDATE ingest_cursors
         SET next_block_number = 1, target_block_number = 0,
             last_processed_block_number = 0,
             last_processed_block_hash = $2
         WHERE chain_id = $1 AND source_key = 'source'",
    )
    .bind(chain_id)
    .bind(format!("{chain_id}-block-0"))
    .execute(scratch.pool())
    .await?;
    let initial_heads = HeadMarkers {
        latest: BlockMarker::new(0, format!("{chain_id}-block-0"))?,
        safe: None,
        finalized: None,
    };
    let live_heads = HeadMarkers {
        latest: BlockMarker::new(1, format!("{chain_id}-block-1"))?,
        safe: None,
        finalized: None,
    };
    publish_heads(scratch.pool(), chain_id, &initial_heads).await?;
    let sequence = Arc::new(Mutex::new(Vec::new()));
    let repaired_project = Arc::new(Notify::new());
    let phases = PhaseSet::with_ingest_interpret_project_and_live(
        Arc::new(RecordedCompletePhase::new(
            PhaseName::Ingest,
            Some(initial_heads),
            Arc::clone(&sequence),
        )),
        Arc::new(DiscoveryStampInterpretPhase {
            pool: scratch.pool().clone(),
            calls: AtomicUsize::new(0),
            sequence: Arc::clone(&sequence),
        }),
        Arc::new(PendingGuardProjectPhase {
            pool: scratch.pool().clone(),
            calls: AtomicUsize::new(0),
            repaired: Arc::clone(&repaired_project),
            sequence: Arc::clone(&sequence),
        }),
        complete_phase(PhaseName::Verify, None),
        Arc::new(RecordedCompletePhase::new(
            PhaseName::Live,
            Some(live_heads),
            Arc::clone(&sequence),
        )),
    )?;
    let runner = PhaseRunner::new(
        scratch.runner(),
        phases,
        available_capacity(),
        "post-live-discovery-repair-runner",
        test_timing(),
    )?;
    let mut configured_chain = chain(chain_id)?;
    configured_chain.verify_before_live = true;
    let cancellation = CancellationToken::new();
    let run_cancellation = cancellation.clone();
    let mut task =
        tokio::spawn(async move { runner.run_chain(&configured_chain, run_cancellation).await });
    let wait = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::select! {
            () = repaired_project.notified() => Ok(()),
            result = &mut task => result.map_err(anyhow::Error::from)?.map_err(anyhow::Error::from),
        }
    })
    .await;
    if let Err(error) = wait {
        panic!(
            "post-Live repair did not reach Project: {error}; sequence={:?}",
            sequence.lock().expect("phase sequence lock")
        );
    }
    wait??;
    cancellation.cancel();
    if !task.is_finished() {
        task.await??;
    }

    let sequence = sequence.lock().expect("phase sequence lock").clone();
    let live = sequence
        .iter()
        .position(|event| event == "live:normal")
        .expect("Live must run before its downstream repair");
    let suffix = &sequence[live..];
    assert_subsequence(
        suffix,
        &[
            "live:normal",
            "interpret:normal",
            "ingest:redo",
            "interpret:redo",
            "project:redo",
        ],
    );
    scratch.cleanup().await
}

#[tokio::test]
async fn combined_verify_waits_for_post_live_discovery_repair_and_redoes_verify() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_combined_verify_discovery_repair").await?;
    let chain_id = "combined-verify-discovery-repair-chain";
    seed_identified_lineage(scratch.pool(), chain_id, 1).await?;
    sqlx::query(
        "UPDATE ingest_cursors
         SET next_block_number = 1, target_block_number = 0,
             last_processed_block_number = 0,
             last_processed_block_hash = $2
         WHERE chain_id = $1 AND source_key = 'source'",
    )
    .bind(chain_id)
    .bind(format!("{chain_id}-block-0"))
    .execute(scratch.pool())
    .await?;
    let initial_heads = HeadMarkers {
        latest: BlockMarker::new(0, format!("{chain_id}-block-0"))?,
        safe: None,
        finalized: None,
    };
    let live_heads = HeadMarkers {
        latest: BlockMarker::new(1, format!("{chain_id}-block-1"))?,
        safe: None,
        finalized: None,
    };
    publish_heads(scratch.pool(), chain_id, &initial_heads).await?;
    let sequence = Arc::new(Mutex::new(Vec::new()));
    let verify_started = Arc::new(Notify::new());
    let release_verify = Arc::new(Notify::new());
    let repaired_project = Arc::new(Notify::new());
    let phases = PhaseSet::with_ingest_interpret_project_and_live(
        Arc::new(RecordedCompletePhase::new(
            PhaseName::Ingest,
            Some(initial_heads),
            Arc::clone(&sequence),
        )),
        Arc::new(DiscoveryStampInterpretPhase {
            pool: scratch.pool().clone(),
            calls: AtomicUsize::new(0),
            sequence: Arc::clone(&sequence),
        }),
        Arc::new(PendingGuardProjectPhase {
            pool: scratch.pool().clone(),
            calls: AtomicUsize::new(0),
            repaired: Arc::clone(&repaired_project),
            sequence: Arc::clone(&sequence),
        }),
        Arc::new(GatedVerifyPhase {
            calls: AtomicUsize::new(0),
            started: Arc::clone(&verify_started),
            release: Arc::clone(&release_verify),
            sequence: Arc::clone(&sequence),
        }),
        Arc::new(RecordedCompletePhase::new(
            PhaseName::Live,
            Some(live_heads),
            Arc::clone(&sequence),
        )),
    )?;
    let runner = PhaseRunner::new(
        scratch.runner(),
        phases,
        available_capacity(),
        "combined-verify-discovery-repair-runner",
        test_timing(),
    )?;
    let mut configured_chain = chain(chain_id)?;
    configured_chain.verify_before_live = false;
    let cancellation = CancellationToken::new();
    let run_cancellation = cancellation.clone();
    let mut task =
        tokio::spawn(async move { runner.run_chain(&configured_chain, run_cancellation).await });

    tokio::time::timeout(Duration::from_secs(10), verify_started.notified()).await?;
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::select! {
            result = &mut task => {
                panic!("combined Verify/Live stopped before Live ran: {result:?}; sequence={:?}",
                    sequence.lock().expect("phase sequence lock"));
            }
            () = async {
                loop {
                    if sequence
                        .lock()
                        .expect("phase sequence lock")
                        .iter()
                        .any(|event| event == "live:normal")
                    {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            } => {}
        }
    })
    .await?;
    assert_eq!(
        sequence
            .lock()
            .expect("phase sequence lock")
            .iter()
            .filter(|event| event.as_str() == "interpret:normal")
            .count(),
        1,
        "post-Live Interpret must wait until paired normal Verify releases its lock"
    );

    release_verify.notify_one();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let complete = {
                let sequence = sequence.lock().expect("phase sequence lock");
                sequence.iter().any(|event| event == "project:redo")
                    && sequence.iter().any(|event| event == "verify:redo")
            };
            if complete {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await?;
    cancellation.cancel();
    task.await??;

    let sequence = sequence.lock().expect("phase sequence lock").clone();
    let verify_normal = sequence
        .iter()
        .position(|event| event == "verify:normal")
        .expect("paired normal Verify must run");
    let post_live_interpret = sequence
        .iter()
        .enumerate()
        .filter(|(_, event)| event.as_str() == "interpret:normal")
        .nth(1)
        .map(|(position, _)| position)
        .expect("post-Live Interpret must run");
    assert!(
        verify_normal < post_live_interpret,
        "post-Live Interpret must wait for paired normal Verify"
    );
    assert_subsequence(
        &sequence,
        &[
            "live:normal",
            "interpret:normal",
            "ingest:redo",
            "interpret:redo",
            "project:redo",
            "verify:redo",
        ],
    );
    scratch.cleanup().await
}

#[tokio::test]
async fn repeated_batches_with_a_pinned_durable_cursor_are_observable_for_every_phase() -> Result<()>
{
    let scratch = ScratchDatabase::create("phase_runner_pinned_interpret").await?;
    let chain_id = "pinned-interpret-chain";
    seed_identified_lineage(scratch.pool(), chain_id, 1).await?;
    let calls = PhaseName::ALL.map(|_| Arc::new(AtomicUsize::new(0)));
    let phase_progress = RunnerPhaseProgress::default();
    let head = BlockMarker::new(1, format!("{chain_id}-block-1"))?;
    let phases = PhaseName::ALL.map(|phase| {
        Arc::new(FunctionPhase {
            name: phase,
            handler: {
                let calls = Arc::clone(&calls[phase as usize]);
                let head = head.clone();
                let phase_progress = phase_progress.clone();
                Arc::new(move |_| {
                    let call = calls.fetch_add(1, Ordering::SeqCst) + 1;
                    if call == 4 {
                        let (count, age) =
                            phase_progress.observation(chain_id, phase, &RunMode::Normal);
                        assert_eq!(count, 3);
                        assert_eq!(age, age.max(0));
                    }
                    let current = (call >= 4).then(|| head.clone());
                    let progress = PhaseProgress {
                        current: current.clone(),
                        target: current.clone(),
                        live_handoff: (phase == PhaseName::Ingest)
                            .then_some(current.clone())
                            .flatten(),
                        heads: (phase == PhaseName::Ingest && call >= 4).then(|| HeadMarkers {
                            latest: head.clone(),
                            safe: None,
                            finalized: None,
                        }),
                        verification_level: (phase == PhaseName::Verify && call == 4)
                            .then_some(VerificationLevel::QuickSynced),
                        ..PhaseProgress::default()
                    };
                    Ok(if call < 4 {
                        PhaseBatchOutcome::Continue(progress)
                    } else {
                        PhaseBatchOutcome::Complete(progress)
                    })
                })
            },
        }) as Arc<dyn Phase>
    });
    let runner = runner(
        scratch.runner(),
        PhaseSet::new(phases)?,
        available_capacity(),
        "pinned-interpret-runner",
    )?
    .with_phase_progress(phase_progress.clone());

    runner
        .run_chain(&chain(chain_id)?, CancellationToken::new())
        .await?;
    for (phase, calls) in PhaseName::ALL.into_iter().zip(calls) {
        assert_eq!(calls.load(Ordering::SeqCst), 4);
        assert_eq!(
            phase_progress.observation(chain_id, phase, &RunMode::Normal),
            (0, 0)
        );
    }
    scratch.cleanup().await
}

#[tokio::test]
async fn pinned_completions_accumulate_across_completed_phase_restarts() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_pinned_completion_restart").await?;
    let chain_id = "pinned-completion-restart-chain";
    seed_identified_lineage(scratch.pool(), chain_id, 2).await?;
    let head = BlockMarker::new(2, format!("{chain_id}-block-2"))?;
    runner(
        scratch.runner(),
        complete_phase_set(Some(HeadMarkers {
            latest: head.clone(),
            safe: None,
            finalized: None,
        })),
        available_capacity(),
        "pinned-completion-setup",
    )?
    .run_chain(&chain(chain_id)?, CancellationToken::new())
    .await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET current_block_number = 1,
             current_block_hash = $2,
             target_block_number = 2,
             target_block_hash = $3
         WHERE chain_id = $1 AND phase_name = 'interpret'",
    )
    .bind(chain_id)
    .bind(format!("{chain_id}-block-1"))
    .bind(&head.hash)
    .execute(scratch.pool())
    .await?;

    let calls = Arc::new(AtomicUsize::new(0));
    let phase_progress = RunnerPhaseProgress::default();
    let interpret = Arc::new(FunctionPhase {
        name: PhaseName::Interpret,
        handler: {
            let calls = Arc::clone(&calls);
            let phase_progress = phase_progress.clone();
            Arc::new(move |_| {
                let call = calls.fetch_add(1, Ordering::SeqCst) + 1;
                if call == 4 {
                    let (count, age) = phase_progress.observation(
                        chain_id,
                        PhaseName::Interpret,
                        &RunMode::Normal,
                    );
                    assert_eq!(count, 3);
                    assert_eq!(age, age.max(0));
                }
                Ok(PhaseBatchOutcome::Complete(PhaseProgress {
                    current: Some(BlockMarker::new(1, format!("{chain_id}-block-1"))?),
                    target: Some(BlockMarker::new(2, format!("{chain_id}-block-2"))?),
                    ..PhaseProgress::default()
                }))
            })
        },
    });
    let phases = PhaseName::ALL.map(|phase| {
        if phase == PhaseName::Interpret {
            Arc::clone(&interpret) as Arc<dyn Phase>
        } else {
            complete_phase(phase, None)
        }
    });
    let runner = runner(
        scratch.runner(),
        PhaseSet::new(phases)?,
        available_capacity(),
        "pinned-completion-runner",
    )?
    .with_phase_progress(phase_progress);
    for _ in 0..2 {
        runner
            .run_chain(&chain(chain_id)?, CancellationToken::new())
            .await?;
    }
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    scratch.cleanup().await
}

#[tokio::test]
async fn capacity_breach_pauses_and_then_resumes_the_phase() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_capacity").await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    store.initialize_chain("capacity-chain").await?;
    seed_readable_lineage(scratch.pool(), "capacity-chain", 0).await?;
    mark_completed(
        scratch.pool(),
        "capacity-chain",
        PhaseName::Project,
        Some(phase_runner::PROJECTION_CONTENT_HASH),
    )
    .await?;
    sqlx::query(
        "
        UPDATE chain_phase_state
        SET current_block_number = 0,
            current_block_hash = 'capacity-chain-block-0',
            target_block_number = 0,
            target_block_hash = 'capacity-chain-block-0'
        WHERE chain_id = 'capacity-chain'
          AND phase_name = 'verify'
        ",
    )
    .execute(scratch.pool())
    .await?;
    let probe = Arc::new(GatedCapacityProbe::default());
    let loop_heartbeat = RunnerLoopHeartbeat::default();
    let capacity = CapacityGuard::new(
        CapacityConfig {
            ingest: bigname_ingest::IngestConfig::default(),
            interpret_blocks_per_batch: bigname_interpret::DEFAULT_INTERPRET_BLOCKS_PER_BATCH,
            interpret_force_full_state_loader: false,
            interpret_lookahead_statement_timeout_secs: None,
            database_max_bytes: None,
            minimum_free_disk_bytes: 1,
            writable_path: ".".into(),
            poll_interval: Duration::from_millis(1),
            interpreter_state_cache_entries:
                bigname_interpret::DEFAULT_INTERPRETER_STATE_CACHE_ENTRIES,
        },
        probe.clone(),
    );
    let runner = runner(
        scratch.runner(),
        PhaseSet::loopback(),
        capacity,
        "capacity-runner",
    )?
    .with_loop_heartbeat(loop_heartbeat.clone());
    let chain = chain("capacity-chain")?;
    let task = tokio::spawn(async move {
        runner
            .redo(
                &chain,
                RedoPhase::Phase(PhaseName::Verify),
                BlockRange::new(0, 0).expect("fixed range"),
                CancellationToken::new(),
            )
            .await
    });
    probe.breached.notified().await;

    wait_for_phase_status(
        scratch.pool(),
        "capacity-chain",
        PhaseName::Verify,
        "paused",
    )
    .await?;
    let initial_heartbeat: f64 = sqlx::query_scalar(
        "
        SELECT extract(epoch FROM heartbeat_at)::double precision
        FROM service_heartbeats
        WHERE chain_id = 'capacity-chain'
          AND phase_name = 'verify'
        ",
    )
    .fetch_one(scratch.pool())
    .await?;
    // The runner records every five seconds; a fixed 5.2s sleep leaves only 200ms for
    // CI scheduling and the database write. Wait for the actual commit with a hard bound.
    let refreshed_heartbeat = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let heartbeat: f64 = sqlx::query_scalar(
                "
                SELECT extract(epoch FROM heartbeat_at)::double precision
                FROM service_heartbeats
                WHERE chain_id = 'capacity-chain'
                  AND phase_name = 'verify'
                ",
            )
            .fetch_one(scratch.pool())
            .await?;
            if heartbeat > initial_heartbeat {
                return Result::<f64>::Ok(heartbeat);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .context("capacity pause heartbeat did not advance within 15 seconds")??;
    assert!(refreshed_heartbeat > initial_heartbeat);
    assert!(
        loop_heartbeat
            .age_seconds("capacity-chain")
            .is_some_and(|age| age <= 1)
    );
    assert_eq!(
        store.status("capacity-chain", PhaseName::Verify).await?,
        PhaseStatus::Paused
    );

    probe.released.store(true, Ordering::SeqCst);
    task.await??;
    let status: String = sqlx::query_scalar(
        "
        SELECT phase_status
        FROM chain_phase_state
        WHERE chain_id = 'capacity-chain'
          AND phase_name = 'verify'
        ",
    )
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(status, "idle");
    scratch.cleanup().await
}

// A batch prelude measures storage afresh rather than reuse a reading taken before the last batch:
// that reading does not count the batch's own writes. The runner's capacity clock is held fixed,
// so the first prelude's reading stays within the poll interval at the second prelude however
// long the machine takes; only the pause's own polling sleeps in real time. The first batch grows
// the database past its ceiling, so the second prelude must measure, see the breach and pause
// before the second batch; once storage clears the second batch runs.
#[tokio::test]
async fn a_batch_prelude_measures_afresh_after_a_batch_consumed_the_headroom() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(60), async {
        let chain_id = "capacity-prelude-chain";
        let scratch = ScratchDatabase::create("phase_runner_capacity_prelude").await?;
        let store = PhaseStore::new(scratch.runner().pool().clone());
        store.initialize_chain(chain_id).await?;
        seed_readable_lineage(scratch.pool(), chain_id, 0).await?;
        mark_completed(
            scratch.pool(),
            chain_id,
            PhaseName::Project,
            Some(phase_runner::PROJECTION_CONTENT_HASH),
        )
        .await?;
        sqlx::query(
            "UPDATE chain_phase_state
             SET current_block_number = 0, current_block_hash = $1 || '-block-0',
                 target_block_number = 0, target_block_hash = $1 || '-block-0'
             WHERE chain_id = $1 AND phase_name = 'verify'",
        )
        .bind(chain_id)
        .execute(scratch.pool())
        .await?;
        let probe = Arc::new(GrowingDatabaseProbe::default());
        let capacity = CapacityGuard::new(
            CapacityConfig {
                database_max_bytes: Some(100),
                poll_interval: Duration::from_secs(1),
                ..CapacityConfig::default()
            },
            probe.clone(),
        );
        let batches = Arc::new(AtomicUsize::new(0));
        let verify = Arc::new(FunctionPhase {
            name: PhaseName::Verify,
            handler: {
                let batches = Arc::clone(&batches);
                let probe = Arc::clone(&probe);
                Arc::new(move |_| {
                    if batches.fetch_add(1, Ordering::SeqCst) == 0 {
                        probe.database_size_bytes.store(150, Ordering::SeqCst);
                        Ok(PhaseBatchOutcome::Continue(PhaseProgress::default()))
                    } else {
                        Ok(PhaseBatchOutcome::Complete(PhaseProgress {
                            verification_level: Some(VerificationLevel::QuickSynced),
                            ..PhaseProgress::default()
                        }))
                    }
                })
            },
        });
        let runner = runner(
            scratch.runner(),
            phase_set_replacing(PhaseName::Verify, verify)?,
            capacity,
            "capacity-prelude-runner",
        )?
        .with_capacity_clock({
            let fixed = std::time::Instant::now();
            move || fixed
        });
        let chain = chain(chain_id)?;
        let mut task = tokio::spawn(async move {
            runner
                .redo(
                    &chain,
                    RedoPhase::Phase(PhaseName::Verify),
                    BlockRange::new(0, 0).expect("fixed range"),
                    CancellationToken::new(),
                )
                .await
        });
        tokio::select! {
            () = probe.breached.notified() => {}
            finished = &mut task => {
                finished??;
                anyhow::bail!(
                    "the second batch ran on the reading from before the first: {} batches",
                    batches.load(Ordering::SeqCst)
                );
            }
        }
        wait_for_phase_status(scratch.pool(), chain_id, PhaseName::Verify, "paused").await?;
        assert_eq!(
            batches.load(Ordering::SeqCst),
            1,
            "the second batch waited for storage"
        );
        probe.database_size_bytes.store(0, Ordering::SeqCst);
        task.await??;
        assert_eq!(batches.load(Ordering::SeqCst), 2);
        scratch.cleanup().await
    })
    .await
    .map_err(|_| anyhow::anyhow!("the case did not finish within 60 s"))?
}

/// Reports whatever database size the test sets, notifying when it is over 100 bytes.
#[derive(Default)]
struct GrowingDatabaseProbe {
    database_size_bytes: std::sync::atomic::AtomicU64,
    breached: Notify,
}

impl CapacityProbe for GrowingDatabaseProbe {
    fn measure<'a>(
        &'a self,
        _pool: &'a sqlx::PgPool,
        _writable_path: &'a std::path::Path,
    ) -> CapacityFuture<'a> {
        Box::pin(async move {
            let database_size_bytes = self.database_size_bytes.load(Ordering::SeqCst);
            if database_size_bytes > 100 {
                self.breached.notify_one();
            }
            Ok(CapacityMeasurement {
                database_size_bytes,
                free_disk_bytes: u64::MAX,
            })
        })
    }
}

#[tokio::test]
async fn transient_phase_error_restarts_with_backoff() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_restart").await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    store.initialize_chain("restart-chain").await?;
    seed_readable_lineage(scratch.pool(), "restart-chain", 0).await?;
    mark_completed(
        scratch.pool(),
        "restart-chain",
        PhaseName::Project,
        Some(phase_runner::PROJECTION_CONTENT_HASH),
    )
    .await?;
    mark_completed(scratch.pool(), "restart-chain", PhaseName::Verify, None).await?;
    let calls = Arc::new(AtomicUsize::new(0));
    let phase_progress = RunnerPhaseProgress::default();
    let flaky = Arc::new(FunctionPhase {
        name: PhaseName::Verify,
        handler: {
            let calls = Arc::clone(&calls);
            let phase_progress = phase_progress.clone();
            Arc::new(move |_| {
                let call = calls.fetch_add(1, Ordering::SeqCst) + 1;
                if call <= 2 {
                    Ok(PhaseBatchOutcome::Continue(PhaseProgress::default()))
                } else if call == 3 {
                    Err(RunnerError::transient("temporary provider outage"))
                } else {
                    assert_eq!(
                        phase_progress.observation(
                            "restart-chain",
                            PhaseName::Verify,
                            &RunMode::Redo(BlockRange::new(0, 0)?),
                        ),
                        (2, 0)
                    );
                    Ok(PhaseBatchOutcome::Complete(PhaseProgress {
                        verification_level: Some(VerificationLevel::QuickSynced),
                        ..PhaseProgress::default()
                    }))
                }
            })
        },
    });
    let runner = runner(
        scratch.runner(),
        phase_set_replacing(PhaseName::Verify, flaky)?,
        available_capacity(),
        "restart-runner",
    )?
    .with_phase_progress(phase_progress);
    runner
        .redo(
            &chain("restart-chain")?,
            RedoPhase::Phase(PhaseName::Verify),
            BlockRange::new(0, 0)?,
            CancellationToken::new(),
        )
        .await?;
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    scratch.cleanup().await
}

#[tokio::test]
async fn a_settled_batch_resets_the_restart_backoff() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_backoff_reset").await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    store.initialize_chain("backoff-chain").await?;
    seed_readable_lineage(scratch.pool(), "backoff-chain", 0).await?;
    mark_completed(
        scratch.pool(),
        "backoff-chain",
        PhaseName::Project,
        Some(phase_runner::PROJECTION_CONTENT_HASH),
    )
    .await?;
    mark_completed(scratch.pool(), "backoff-chain", PhaseName::Verify, None).await?;
    let calls = Arc::new(Mutex::new(Vec::new()));
    // Five failures grow the delay to 320 ms; one settled batch, then a failure, then done.
    let flaky = Arc::new(FunctionPhase {
        name: PhaseName::Verify,
        handler: {
            let calls = Arc::clone(&calls);
            Arc::new(move |_| {
                let mut calls = calls.lock().expect("call log");
                calls.push(std::time::Instant::now());
                match calls.len() {
                    1..=5 | 7 => Err(RunnerError::transient("provider omitted receipt")),
                    6 => Ok(PhaseBatchOutcome::Continue(PhaseProgress::default())),
                    _ => Ok(PhaseBatchOutcome::Complete(PhaseProgress {
                        verification_level: Some(VerificationLevel::QuickSynced),
                        ..PhaseProgress::default()
                    })),
                }
            })
        },
    });
    let runner = PhaseRunner::new(
        scratch.runner(),
        phase_set_replacing(PhaseName::Verify, flaky)?,
        available_capacity(),
        "backoff-runner",
        TimingConfig {
            initial_backoff: Duration::from_millis(20),
            maximum_backoff: Duration::from_secs(5),
            live_poll_interval: Duration::from_millis(1),
        },
    )?;
    runner
        .redo(
            &chain("backoff-chain")?,
            RedoPhase::Phase(PhaseName::Verify),
            BlockRange::new(0, 0)?,
            CancellationToken::new(),
        )
        .await?;
    let calls = calls.lock().expect("call log").clone();
    assert_eq!(calls.len(), 8);
    assert!(calls[5] - calls[4] >= Duration::from_millis(320));
    assert!(
        calls[7] - calls[6] < calls[5] - calls[4],
        "the failure after a settled batch waited {:?}, not the initial delay",
        calls[7] - calls[6]
    );
    scratch.cleanup().await
}

#[tokio::test]
async fn fatal_error_stops_only_its_chain_supervisor() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_isolation").await?;
    seed_identified_lineage(scratch.pool(), "good-chain", 0).await?;
    let good_live = Arc::new(Notify::new());
    let phases = routing_phase_set(Arc::clone(&good_live))?;
    let runner = Arc::new(runner(
        scratch.runner(),
        phases,
        available_capacity(),
        "isolation-runner",
    )?);
    let chains = vec![chain("bad-chain")?, chain("good-chain")?];
    let runtime = RuntimeConfig::new(
        "isolation-runner",
        chains,
        CapacityConfig::default(),
        test_timing(),
    )?;
    let cancellation = CancellationToken::new();
    let run_cancellation = cancellation.clone();
    let task = tokio::spawn(async move { runner.run(&runtime, run_cancellation).await });
    good_live.notified().await;
    cancellation.cancel();
    let report = task.await??;

    assert_eq!(report.stopped_chains.len(), 1);
    assert_eq!(report.stopped_chains[0].0, "bad-chain");
    assert_eq!(report.stopped_chains[0].1.kind(), ErrorKind::DataIntegrity);
    let good_status: String = sqlx::query_scalar(
        "
        SELECT phase_status
        FROM chain_phase_state
        WHERE chain_id = 'good-chain'
          AND phase_name = 'live'
        ",
    )
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(good_status, "running");
    scratch.cleanup().await
}

#[tokio::test]
async fn startup_settles_active_phase_for_unconfigured_chain() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_unconfigured_recovery").await?;
    let removed_chain = "removed-chain";
    let store = PhaseStore::new(scratch.runner().pool().clone());
    store.initialize_chain(removed_chain).await?;
    sqlx::query(
        "
        UPDATE chain_phase_state
        SET phase_status = 'running',
            started_at = now(),
            finished_at = NULL,
            updated_at = now()
        WHERE chain_id = $1
          AND phase_name = 'live'
        ",
    )
    .bind(removed_chain)
    .execute(scratch.pool())
    .await?;

    let runtime = RuntimeConfig::new(
        "unconfigured-recovery-runner",
        vec![chain("retained-chain")?],
        CapacityConfig::default(),
        test_timing(),
    )?;
    let cancellation = CancellationToken::new();
    cancellation.cancel();
    Arc::new(runner(
        scratch.runner(),
        complete_phase_set(None),
        available_capacity(),
        "unconfigured-recovery-runner",
    )?)
    .run(&runtime, cancellation)
    .await?;

    assert_eq!(
        store.status(removed_chain, PhaseName::Live).await?,
        PhaseStatus::Completed
    );
    let settlement: Option<bool> = sqlx::query_scalar(
        "SELECT settled_while_unconfigured
         FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'live'",
    )
    .bind(removed_chain)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(settlement, Some(true));
    scratch.cleanup().await
}

#[tokio::test]
async fn startup_marks_every_phase_it_settles_for_unconfigured_chains() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_all_phase_settlement_markers").await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    for phase in PhaseName::ALL {
        let chain_id = format!("removed-{phase}-chain");
        store.initialize_chain(&chain_id).await?;
        sqlx::query(
            "UPDATE chain_phase_state
             SET phase_status = 'running', started_at = now(),
                 finished_at = NULL, updated_at = now()
             WHERE chain_id = $1 AND phase_name = $2",
        )
        .bind(&chain_id)
        .bind(phase.as_str())
        .execute(scratch.pool())
        .await?;
    }

    let runtime = RuntimeConfig::new(
        "all-phase-settlement-marker-runner",
        vec![chain("retained-chain")?],
        CapacityConfig::default(),
        test_timing(),
    )?;
    let cancellation = CancellationToken::new();
    cancellation.cancel();
    Arc::new(runner(
        scratch.runner(),
        complete_phase_set(None),
        available_capacity(),
        "all-phase-settlement-marker-runner",
    )?)
    .run(&runtime, cancellation)
    .await?;

    let settled_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM chain_phase_state
         WHERE chain_id LIKE 'removed-%-chain'
           AND phase_status = 'completed'
           AND settled_while_unconfigured IS TRUE",
    )
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(settled_count, PhaseName::ALL.len() as i64);
    scratch.cleanup().await
}

#[tokio::test]
async fn configured_restart_preserves_a_settled_live_marker_until_real_completion() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_preserves_live_settlement_marker").await?;
    let chain_id = "readded-live-chain";
    let store = PhaseStore::new(scratch.runner().pool().clone());
    store.initialize_chain(chain_id).await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'running', settled_while_unconfigured = TRUE,
             started_at = now(), finished_at = NULL, updated_at = now()
         WHERE chain_id = $1 AND phase_name = 'live'",
    )
    .bind(chain_id)
    .execute(scratch.pool())
    .await?;

    let cancellation = CancellationToken::new();
    cancellation.cancel();
    runner(
        scratch.runner(),
        complete_phase_set(None),
        available_capacity(),
        "readded-live-marker-runner",
    )?
    .run_chain(&chain(chain_id)?, cancellation)
    .await?;

    let recovered: (String, Option<bool>) = sqlx::query_as(
        "SELECT phase_status, settled_while_unconfigured
         FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'live'",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        recovered,
        ("completed".to_owned(), Some(true)),
        "stopped-phase recovery must preserve settlement provenance until a real Live completion"
    );
    scratch.cleanup().await
}

#[tokio::test]
async fn readding_chain_preserves_settled_derived_phase_without_a_canonical_head() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_settled_derived_without_head").await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());

    for phase in [PhaseName::Interpret, PhaseName::Project] {
        let chain_id = format!("settled-{phase}-without-head");
        store.initialize_chain(&chain_id).await?;
        mark_completed(scratch.pool(), &chain_id, PhaseName::Ingest, None).await?;
        mark_completed(
            scratch.pool(),
            &chain_id,
            PhaseName::Interpret,
            Some(phase_runner::INTERPRETER_CONTENT_HASH),
        )
        .await?;
        if phase == PhaseName::Project {
            mark_completed(
                scratch.pool(),
                &chain_id,
                PhaseName::Project,
                Some(phase_runner::PROJECTION_CONTENT_HASH),
            )
            .await?;
        }
        sqlx::query(
            "UPDATE chain_phase_state SET settled_while_unconfigured = TRUE
             WHERE chain_id = $1 AND phase_name = $2",
        )
        .bind(&chain_id)
        .bind(phase.as_str())
        .execute(scratch.pool())
        .await?;

        let error = store
            .start_phase(&chain_id, phase, &RunMode::Normal)
            .await
            .expect_err("a settled phase cannot be revalidated without a canonical head");
        assert_eq!(error.kind(), ErrorKind::DataIntegrity);
        assert!(
            error.to_string().contains("without a canonical head"),
            "{error}"
        );
        let state: (String, Option<bool>, Option<i64>) = sqlx::query_as(
            "SELECT phase_status, settled_while_unconfigured, current_block_number
             FROM chain_phase_state WHERE chain_id = $1 AND phase_name = $2",
        )
        .bind(&chain_id)
        .bind(phase.as_str())
        .fetch_one(scratch.pool())
        .await?;
        assert_eq!(state, ("completed".to_owned(), Some(true), Some(100)));
    }

    scratch.cleanup().await
}

#[tokio::test]
async fn unconfigured_settlement_stops_without_writing_after_lock_connection_loss() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_unconfigured_settlement_lock_loss").await?;
    let removed_chain = "removed-chain-lock-loss";
    let store = PhaseStore::new(scratch.runner().pool().clone());
    store.initialize_chain(removed_chain).await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'running', started_at = now(), finished_at = NULL, updated_at = now()
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(removed_chain)
    .execute(scratch.pool())
    .await?;

    let mut blocked_row = scratch.pool().begin().await?;
    sqlx::query(
        "SELECT phase_name FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify' FOR UPDATE",
    )
    .bind(removed_chain)
    .fetch_one(&mut *blocked_row)
    .await?;
    let runtime = RuntimeConfig::new(
        "unconfigured-settlement-lock-loss-runner",
        vec![chain("retained-chain")?],
        CapacityConfig::default(),
        test_timing(),
    )?;
    let cancellation = CancellationToken::new();
    cancellation.cancel();
    let settlement_runner = Arc::new(runner(
        scratch.runner(),
        complete_phase_set(None),
        available_capacity(),
        "unconfigured-settlement-lock-loss-runner",
    )?);
    let mut run = tokio::spawn(async move { settlement_runner.run(&runtime, cancellation).await });

    let lock_pid = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let pid: Option<i32> = sqlx::query_scalar(
                "SELECT advisory.pid
                 FROM pg_locks advisory
                 WHERE advisory.locktype = 'advisory'
                   AND advisory.granted
                   AND advisory.database = (
                       SELECT oid FROM pg_database WHERE datname = current_database()
                   )
                   AND EXISTS (
                       SELECT 1 FROM pg_stat_activity activity
                       WHERE activity.datname = current_database()
                         AND activity.wait_event_type = 'Lock'
                         AND activity.query LIKE '%UPDATE chain_phase_state%'
                   )
                 LIMIT 1",
            )
            .fetch_optional(scratch.pool())
            .await?;
            if let Some(pid) = pid {
                return Ok::<i32, anyhow::Error>(pid);
            }
            tokio::task::yield_now().await;
        }
    })
    .await??;
    let terminated: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(lock_pid)
        .fetch_one(scratch.pool())
        .await?;
    assert!(terminated);
    blocked_row.rollback().await?;

    let error = tokio::time::timeout(Duration::from_secs(2), &mut run)
        .await??
        .expect_err("losing the settlement lock connection must fail startup");
    assert!(
        error.to_string().contains("settle stopped phase")
            || error.to_string().contains("advisory lock"),
        "{error}"
    );
    let state: (String, Option<bool>) = sqlx::query_as(
        "SELECT phase_status, settled_while_unconfigured
         FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(removed_chain)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        state,
        ("running".to_owned(), None),
        "a stale settlement attempt must not change the row after losing its lock"
    );
    scratch.cleanup().await
}

#[tokio::test]
async fn unconfigured_settlement_refuses_a_phase_changed_after_discovery() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_unconfigured_settlement_revision").await?;
    let removed_chain = "removed-chain-revision";
    let store = PhaseStore::new(scratch.runner().pool().clone());
    store.initialize_chain(removed_chain).await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'running', started_at = now(), finished_at = NULL, updated_at = now()
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(removed_chain)
    .execute(scratch.pool())
    .await?;

    let mut blocked_row = scratch.pool().begin().await?;
    sqlx::query(
        "SELECT phase_name FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify' FOR UPDATE",
    )
    .bind(removed_chain)
    .fetch_one(&mut *blocked_row)
    .await?;
    let runtime = RuntimeConfig::new(
        "unconfigured-settlement-revision-runner",
        vec![chain("retained-chain")?],
        CapacityConfig::default(),
        test_timing(),
    )?;
    let cancellation = CancellationToken::new();
    cancellation.cancel();
    let settlement_runner = Arc::new(runner(
        scratch.runner(),
        complete_phase_set(None),
        available_capacity(),
        "unconfigured-settlement-revision-runner",
    )?);
    let run = tokio::spawn(async move { settlement_runner.run(&runtime, cancellation).await });

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS (
                     SELECT 1 FROM pg_stat_activity
                     WHERE datname = current_database()
                       AND wait_event_type = 'Lock'
                       AND query LIKE '%UPDATE chain_phase_state%'
                 )",
            )
            .fetch_one(scratch.pool())
            .await?;
            if waiting {
                return Ok::<(), anyhow::Error>(());
            }
            tokio::task::yield_now().await;
        }
    })
    .await??;
    sqlx::query(
        "UPDATE chain_phase_state
         SET updated_at = updated_at + interval '1 second'
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(removed_chain)
    .execute(&mut *blocked_row)
    .await?;
    blocked_row.commit().await?;
    let error = run
        .await?
        .expect_err("startup must report a phase changed after settlement discovery");
    assert_eq!(error.kind(), ErrorKind::Transient);
    assert!(
        error
            .to_string()
            .contains("changed after startup discovery"),
        "{error}"
    );

    let state: (String, Option<bool>) = sqlx::query_as(
        "SELECT phase_status, settled_while_unconfigured
         FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(removed_chain)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        state,
        ("running".to_owned(), None),
        "settlement must refuse a row changed after the startup scan"
    );
    scratch.cleanup().await
}

#[tokio::test]
async fn readding_chain_restarts_ingest_settled_before_handoff() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_readd_partial_ingest").await?;
    let chain_id = "readded-ingest-chain";
    let configured_chain = chain(chain_id)?;
    seed_identified_lineage(scratch.pool(), chain_id, 3).await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    store.initialize_chain(chain_id).await?;
    store
        .start_phase(chain_id, PhaseName::Ingest, &RunMode::Normal)
        .await?;
    let partial = PhaseProgress {
        current: Some(BlockMarker::new(1, format!("{chain_id}-block-1"))?),
        target: Some(BlockMarker::new(3, format!("{chain_id}-block-3"))?),
        source_progress: vec![SourceProgress {
            source_key: "source".to_owned(),
            current: Some(BlockMarker::new(1, format!("{chain_id}-block-1"))?),
            target: Some(BlockMarker::new(3, format!("{chain_id}-block-3"))?),
            redo_loaded_boundary: None,
        }],
        ..PhaseProgress::default()
    };
    store
        .record_progress(
            chain_id,
            PhaseName::Ingest,
            &RunMode::Normal,
            None,
            &partial,
        )
        .await?;
    store
        .update_ingest_cursors(&configured_chain.sources, &partial)
        .await?;

    settle_active_rows_for_removed_chain(&scratch).await?;
    assert_eq!(
        store.status(chain_id, PhaseName::Ingest).await?,
        PhaseStatus::Completed
    );
    let settled: Option<bool> = sqlx::query_scalar(
        "SELECT settled_while_unconfigured
         FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'ingest'",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(settled, Some(true));

    let calls = Arc::new(Mutex::new(Vec::new()));
    let cancellation = CancellationToken::new();
    let phases = PhaseName::ALL.map(|name| {
        let calls = Arc::clone(&calls);
        let cancellation = cancellation.clone();
        Arc::new(FunctionPhase {
            name,
            handler: Arc::new(move |context| {
                calls.lock().expect("phase calls lock").push(name);
                let progress = match name {
                    PhaseName::Ingest => {
                        assert_eq!(
                            context.resume.current.as_ref().map(|marker| marker.number),
                            Some(1)
                        );
                        assert_eq!(
                            context.resume.target.as_ref().map(|marker| marker.number),
                            Some(3)
                        );
                        assert_eq!(context.resume.ingest_cursors.len(), 1);
                        assert_eq!(context.resume.ingest_cursors[0].next_block_number, 2);
                        let marker = BlockMarker::new(3, format!("{chain_id}-block-3"))?;
                        PhaseProgress {
                            current: Some(marker.clone()),
                            target: Some(marker.clone()),
                            live_handoff: Some(marker.clone()),
                            heads: Some(HeadMarkers {
                                latest: marker.clone(),
                                safe: None,
                                finalized: None,
                            }),
                            source_progress: vec![SourceProgress {
                                source_key: "source".to_owned(),
                                current: Some(marker.clone()),
                                target: Some(marker),
                                redo_loaded_boundary: None,
                            }],
                            ..PhaseProgress::default()
                        }
                    }
                    PhaseName::Verify => PhaseProgress {
                        verification_level: Some(VerificationLevel::QuickSynced),
                        ..PhaseProgress::default()
                    },
                    PhaseName::Live => {
                        cancellation.cancel();
                        return Ok(PhaseBatchOutcome::Idle(PhaseProgress::default()));
                    }
                    PhaseName::Interpret | PhaseName::Project => PhaseProgress::default(),
                };
                Ok(PhaseBatchOutcome::Complete(progress))
            }),
        }) as Arc<dyn Phase>
    });
    let mut configured_chain = configured_chain;
    configured_chain.verify_before_live = true;
    let result = runner(
        scratch.runner(),
        PhaseSet::new(phases)?,
        available_capacity(),
        "readded-ingest-runner",
    )?
    .run_chain(&configured_chain, cancellation)
    .await;
    let observed_calls = calls.lock().expect("phase calls lock").clone();
    assert!(
        result.is_ok(),
        "re-added chain failed after phase calls {observed_calls:?}: {result:?}"
    );
    assert_eq!(
        observed_calls,
        vec![
            PhaseName::Ingest,
            PhaseName::Interpret,
            PhaseName::Project,
            PhaseName::Verify,
            PhaseName::Live,
        ]
    );
    let ingest: (String, Option<i64>, Option<i64>, Option<i64>, Option<bool>) = sqlx::query_as(
        "SELECT phase_status, current_block_number, target_block_number,
                live_handoff_block_number, settled_while_unconfigured
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'ingest'",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        ingest,
        ("completed".to_owned(), Some(3), Some(3), Some(3), None)
    );
    scratch.cleanup().await
}

#[tokio::test]
async fn readding_chain_restarts_ingest_settled_with_wrong_handoff() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_readd_wrong_ingest_handoff").await?;
    let chain_id = "readded-wrong-ingest-handoff-chain";
    seed_identified_lineage(scratch.pool(), chain_id, 3).await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    store.initialize_chain(chain_id).await?;
    store
        .start_phase(chain_id, PhaseName::Ingest, &RunMode::Normal)
        .await?;
    let target = BlockMarker::new(3, format!("{chain_id}-block-3"))?;
    store
        .record_progress(
            chain_id,
            PhaseName::Ingest,
            &RunMode::Normal,
            None,
            &PhaseProgress {
                current: Some(target.clone()),
                target: Some(target),
                live_handoff: Some(BlockMarker::new(2, format!("{chain_id}-block-2"))?),
                ..PhaseProgress::default()
            },
        )
        .await?;

    settle_active_rows_for_removed_chain(&scratch).await?;
    assert_eq!(
        store
            .start_phase(chain_id, PhaseName::Ingest, &RunMode::Normal)
            .await?,
        StartDisposition::Started,
        "a settled Ingest handoff that differs from its target must resume on re-add"
    );
    scratch.cleanup().await
}

#[tokio::test]
async fn readding_chain_restarts_after_legacy_torn_ingest_progress() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_readd_torn_ingest_progress").await?;
    let chain_id = "readded-torn-ingest-chain";
    let configured_chain = chain(chain_id)?;
    seed_identified_lineage(scratch.pool(), chain_id, 3).await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    store.initialize_chain(chain_id).await?;
    store
        .start_phase(chain_id, PhaseName::Ingest, &RunMode::Normal)
        .await?;
    let partial = PhaseProgress {
        current: Some(BlockMarker::new(1, format!("{chain_id}-block-1"))?),
        target: Some(BlockMarker::new(3, format!("{chain_id}-block-3"))?),
        source_progress: vec![SourceProgress {
            source_key: "source".to_owned(),
            current: Some(BlockMarker::new(1, format!("{chain_id}-block-1"))?),
            target: Some(BlockMarker::new(3, format!("{chain_id}-block-3"))?),
            redo_loaded_boundary: None,
        }],
        ..PhaseProgress::default()
    };
    store
        .update_ingest_cursors(&configured_chain.sources, &partial)
        .await?;
    let target = BlockMarker::new(3, format!("{chain_id}-block-3"))?;
    store
        .record_progress(
            chain_id,
            PhaseName::Ingest,
            &RunMode::Normal,
            None,
            &PhaseProgress {
                current: Some(target.clone()),
                target: Some(target.clone()),
                live_handoff: Some(target),
                ..PhaseProgress::default()
            },
        )
        .await?;

    settle_active_rows_for_removed_chain(&scratch).await?;
    let handoff: Option<i64> = sqlx::query_scalar(
        "SELECT live_handoff_block_number
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'ingest'",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(handoff, None, "settlement must invalidate the handoff");
    assert_eq!(
        store
            .start_phase(chain_id, PhaseName::Ingest, &RunMode::Normal)
            .await?,
        StartDisposition::Started
    );
    let resume = store
        .phase_resume(chain_id, PhaseName::Ingest, &RunMode::Normal)
        .await?;
    assert_eq!(resume.ingest_cursors.len(), 1);
    assert_eq!(resume.ingest_cursors[0].next_block_number, 2);
    scratch.cleanup().await
}

#[tokio::test]
async fn readding_chain_restarts_ingest_settled_without_block_extent() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_readd_ingest_without_extent").await?;
    let chain_id = "readded-ingest-without-extent-chain";
    let store = PhaseStore::new(scratch.runner().pool().clone());
    store.initialize_chain(chain_id).await?;
    store
        .start_phase(chain_id, PhaseName::Ingest, &RunMode::Normal)
        .await?;

    settle_active_rows_for_removed_chain(&scratch).await?;
    assert_eq!(
        store
            .start_phase(chain_id, PhaseName::Ingest, &RunMode::Normal)
            .await?,
        StartDisposition::Started,
        "a settled Ingest phase without a live handoff must resume on re-add"
    );
    scratch.cleanup().await
}

#[tokio::test]
async fn readding_chain_restarts_verify_settled_without_level() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_readd_partial_verify").await?;
    let chain_id = "readded-verify-chain";
    let configured_chain = chain(chain_id)?;
    seed_identified_lineage(scratch.pool(), chain_id, 0).await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    store.initialize_chain(chain_id).await?;
    let marker = BlockMarker::new(0, format!("{chain_id}-block-0"))?;
    let ingest_progress = PhaseProgress {
        current: Some(marker.clone()),
        target: Some(marker.clone()),
        live_handoff: Some(marker.clone()),
        source_progress: vec![SourceProgress {
            source_key: "source".to_owned(),
            current: Some(marker.clone()),
            target: Some(marker.clone()),
            redo_loaded_boundary: None,
        }],
        ..PhaseProgress::default()
    };
    store
        .start_phase(chain_id, PhaseName::Ingest, &RunMode::Normal)
        .await?;
    store
        .update_ingest_cursors(&configured_chain.sources, &ingest_progress)
        .await?;
    complete_phase_with_lock(
        &scratch,
        &store,
        chain_id,
        PhaseName::Ingest,
        &ingest_progress,
    )
    .await?;
    publish_heads(
        scratch.pool(),
        chain_id,
        &HeadMarkers {
            latest: marker.clone(),
            safe: None,
            finalized: None,
        },
    )
    .await?;
    for phase in [PhaseName::Interpret, PhaseName::Project] {
        store.start_phase(chain_id, phase, &RunMode::Normal).await?;
        complete_phase_with_lock(
            &scratch,
            &store,
            chain_id,
            phase,
            &PhaseProgress {
                current: Some(marker.clone()),
                target: Some(marker.clone()),
                ..PhaseProgress::default()
            },
        )
        .await?;
    }
    store
        .start_phase(chain_id, PhaseName::Verify, &RunMode::Normal)
        .await?;

    settle_active_rows_for_removed_chain(&scratch).await?;
    assert_eq!(
        store.status(chain_id, PhaseName::Verify).await?,
        PhaseStatus::Completed
    );

    let calls = Arc::new(Mutex::new(Vec::new()));
    let cancellation = CancellationToken::new();
    let phases = PhaseName::ALL.map(|name| {
        let calls = Arc::clone(&calls);
        let cancellation = cancellation.clone();
        Arc::new(FunctionPhase {
            name,
            handler: Arc::new(move |_| {
                calls.lock().expect("phase calls lock").push(name);
                if name == PhaseName::Live {
                    cancellation.cancel();
                    return Ok(PhaseBatchOutcome::Idle(PhaseProgress::default()));
                }
                let progress = PhaseProgress {
                    verification_level: (name == PhaseName::Verify)
                        .then_some(VerificationLevel::QuickSynced),
                    ..PhaseProgress::default()
                };
                Ok(PhaseBatchOutcome::Complete(progress))
            }),
        }) as Arc<dyn Phase>
    });
    let mut configured_chain = configured_chain;
    configured_chain.verify_before_live = true;
    runner(
        scratch.runner(),
        PhaseSet::new(phases)?,
        available_capacity(),
        "readded-verify-runner",
    )?
    .run_chain(&configured_chain, cancellation)
    .await?;

    let observed_calls = calls.lock().expect("phase calls lock").clone();
    let verification_level: Option<String> = sqlx::query_scalar(
        "SELECT verification_level
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'verify'",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        observed_calls,
        vec![PhaseName::Verify, PhaseName::Live],
        "Live must not start before a fabricated Verify completion is rerun"
    );
    assert_eq!(verification_level.as_deref(), Some("quick_synced"));
    scratch.cleanup().await
}

#[tokio::test]
async fn readding_chain_restarts_verify_settled_without_block_extent() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_readd_verify_without_extent").await?;
    let chain_id = "readded-verify-without-extent-chain";
    let store = PhaseStore::new(scratch.runner().pool().clone());
    store.initialize_chain(chain_id).await?;
    for phase in [PhaseName::Ingest, PhaseName::Interpret, PhaseName::Project] {
        mark_completed(scratch.pool(), chain_id, phase, None).await?;
    }
    store
        .start_phase(chain_id, PhaseName::Verify, &RunMode::Normal)
        .await?;
    store
        .record_progress(
            chain_id,
            PhaseName::Verify,
            &RunMode::Normal,
            None,
            &PhaseProgress {
                verification_level: Some(VerificationLevel::QuickSynced),
                ..PhaseProgress::default()
            },
        )
        .await?;

    settle_active_rows_for_removed_chain(&scratch).await?;
    assert_eq!(
        store
            .start_phase(chain_id, PhaseName::Verify, &RunMode::Normal)
            .await?,
        StartDisposition::Started,
        "a settled Verify level without a block extent must resume on re-add"
    );
    scratch.cleanup().await
}

#[tokio::test]
async fn readding_chain_restarts_verify_settled_before_target_with_level() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_readd_partial_verify_with_level").await?;
    let chain_id = "readded-partial-verify-chain";
    let configured_chain = chain(chain_id)?;
    seed_identified_lineage(scratch.pool(), chain_id, 3).await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    store.initialize_chain(chain_id).await?;
    let target = BlockMarker::new(3, format!("{chain_id}-block-3"))?;
    let ingest_progress = PhaseProgress {
        current: Some(target.clone()),
        target: Some(target.clone()),
        live_handoff: Some(target.clone()),
        source_progress: vec![SourceProgress {
            source_key: "source".to_owned(),
            current: Some(target.clone()),
            target: Some(target.clone()),
            redo_loaded_boundary: None,
        }],
        ..PhaseProgress::default()
    };
    store
        .start_phase(chain_id, PhaseName::Ingest, &RunMode::Normal)
        .await?;
    store
        .update_ingest_cursors(&configured_chain.sources, &ingest_progress)
        .await?;
    complete_phase_with_lock(
        &scratch,
        &store,
        chain_id,
        PhaseName::Ingest,
        &ingest_progress,
    )
    .await?;
    publish_heads(
        scratch.pool(),
        chain_id,
        &HeadMarkers {
            latest: target.clone(),
            safe: None,
            finalized: None,
        },
    )
    .await?;
    for phase in [PhaseName::Interpret, PhaseName::Project] {
        store.start_phase(chain_id, phase, &RunMode::Normal).await?;
        complete_phase_with_lock(
            &scratch,
            &store,
            chain_id,
            phase,
            &PhaseProgress {
                current: Some(target.clone()),
                target: Some(target.clone()),
                ..PhaseProgress::default()
            },
        )
        .await?;
    }
    store
        .start_phase(chain_id, PhaseName::Verify, &RunMode::Normal)
        .await?;
    let partial = PhaseProgress {
        current: Some(BlockMarker::new(1, format!("{chain_id}-block-1"))?),
        target: Some(target),
        verification_level: Some(VerificationLevel::QuickSynced),
        ..PhaseProgress::default()
    };
    store
        .record_progress(
            chain_id,
            PhaseName::Verify,
            &RunMode::Normal,
            None,
            &partial,
        )
        .await?;

    settle_active_rows_for_removed_chain(&scratch).await?;
    assert_eq!(
        store.status(chain_id, PhaseName::Verify).await?,
        PhaseStatus::Completed
    );
    assert_eq!(
        store
            .start_phase(chain_id, PhaseName::Verify, &RunMode::Normal)
            .await?,
        StartDisposition::Started,
        "a settled Verify cursor before its target must resume on re-add"
    );
    let resume = store
        .phase_resume(chain_id, PhaseName::Verify, &RunMode::Normal)
        .await?;
    assert_eq!(resume.current.as_ref().map(|marker| marker.number), Some(1));
    assert_eq!(resume.target.as_ref().map(|marker| marker.number), Some(3));
    assert_eq!(
        resume.verification_level,
        Some(VerificationLevel::QuickSynced)
    );
    scratch.cleanup().await
}

#[tokio::test]
async fn panicking_phase_stops_only_its_chain_supervisor() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_panic_isolation").await?;
    seed_identified_lineage(scratch.pool(), "good-panic-chain", 0).await?;
    let good_live = Arc::new(Notify::new());
    let panic_trigger = Arc::new(Notify::new());
    let phases = panic_routing_phase_set(Arc::clone(&good_live), panic_trigger)?;
    let runner = Arc::new(runner(
        scratch.runner(),
        phases,
        available_capacity(),
        "panic-isolation-runner",
    )?);
    let chains = vec![chain("bad-chain")?, chain("good-panic-chain")?];
    let runtime = RuntimeConfig::new(
        "panic-isolation-runner",
        chains,
        CapacityConfig::default(),
        test_timing(),
    )?;
    let cancellation = CancellationToken::new();
    let run_cancellation = cancellation.clone();
    let task = tokio::spawn(async move { runner.run(&runtime, run_cancellation).await });
    good_live.notified().await;
    cancellation.cancel();
    let report = task.await??;

    assert_eq!(report.stopped_chains.len(), 1);
    assert_eq!(report.stopped_chains[0].0, "bad-chain");
    assert!(report.stopped_chains[0].1.to_string().contains("panicked"));
    let good_status: String = sqlx::query_scalar(
        "
        SELECT phase_status
        FROM chain_phase_state
        WHERE chain_id = 'good-panic-chain'
          AND phase_name = 'live'
        ",
    )
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(good_status, "running");
    scratch.cleanup().await
}

#[tokio::test]
async fn cancellation_keeps_partial_phase_progress_restartable() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_cancel_resume").await?;
    let entered = Arc::new(Notify::new());
    let phase = Arc::new(FunctionPhase {
        name: PhaseName::Ingest,
        handler: {
            let entered = Arc::clone(&entered);
            Arc::new(move |_| {
                entered.notify_one();
                let marker = BlockMarker::new(4, "cancel-chain-block-4")?;
                Ok(PhaseBatchOutcome::Continue(PhaseProgress {
                    current: Some(marker.clone()),
                    target: Some(marker.clone()),
                    live_handoff: Some(marker),
                    ..PhaseProgress::default()
                }))
            })
        },
    });
    let first_runner = runner(
        scratch.runner(),
        phase_set_replacing(PhaseName::Ingest, phase)?,
        available_capacity(),
        "cancel-runner",
    )?;
    let cancellation = CancellationToken::new();
    let run_cancellation = cancellation.clone();
    let task = tokio::spawn(async move {
        first_runner
            .run_chain(&chain("cancel-chain")?, run_cancellation)
            .await
    });
    entered.notified().await;
    cancellation.cancel();
    task.await??;

    let state: (String, Option<i64>, Option<String>) = sqlx::query_as(
        "
        SELECT phase_status, current_block_number, current_block_hash
        FROM chain_phase_state
        WHERE chain_id = 'cancel-chain'
          AND phase_name = 'ingest'
        ",
    )
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        state,
        (
            "running".to_owned(),
            Some(4),
            Some("cancel-chain-block-4".to_owned())
        )
    );

    let resumed = Arc::new(AtomicUsize::new(0));
    let phase = Arc::new(FunctionPhase {
        name: PhaseName::Ingest,
        handler: {
            let resumed = Arc::clone(&resumed);
            Arc::new(move |context| {
                let current =
                    context.resume.current.as_ref().ok_or_else(|| {
                        RunnerError::data_integrity("missing phase resume position")
                    })?;
                if current.number != 4
                    || context.resume.ingest_cursors.len() != 1
                    || context.resume.ingest_cursors[0].next_block_number != 5
                {
                    return Err(RunnerError::data_integrity(
                        "phase resumed from the wrong ingest position",
                    ));
                }
                resumed.fetch_add(1, Ordering::SeqCst);
                Ok(PhaseBatchOutcome::Complete(PhaseProgress {
                    current: Some(current.clone()),
                    target: Some(current.clone()),
                    live_handoff: Some(current.clone()),
                    ..PhaseProgress::default()
                }))
            })
        },
    });
    runner(
        scratch.runner(),
        phase_set_replacing(PhaseName::Ingest, phase)?,
        available_capacity(),
        "resume-runner",
    )?
    .run_chain(&chain("cancel-chain")?, CancellationToken::new())
    .await?;
    assert_eq!(resumed.load(Ordering::SeqCst), 1);
    scratch.cleanup().await
}

#[tokio::test]
async fn redo_restores_the_full_phase_lifecycle_state() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_redo_state").await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    let chain_id = "redo-state-chain";
    store.initialize_chain(chain_id).await?;
    seed_interpret_redo_presence(scratch.pool(), chain_id, 3).await?;
    mark_completed(scratch.pool(), chain_id, PhaseName::Ingest, None).await?;
    mark_completed(
        scratch.pool(),
        chain_id,
        PhaseName::Interpret,
        Some(phase_runner::INTERPRETER_CONTENT_HASH),
    )
    .await?;
    mark_completed(
        scratch.pool(),
        chain_id,
        PhaseName::Project,
        Some(phase_runner::PROJECTION_CONTENT_HASH),
    )
    .await?;
    sqlx::query(
        "
        UPDATE chain_phase_state
        SET current_block_number = 7,
            current_block_hash = 'redo-state-block-7',
            target_block_number = 9,
            target_block_hash = 'redo-state-block-9',
            started_at = '2026-09-18 09:00:00Z',
            finished_at = '2026-09-18 09:23:10Z'
        WHERE chain_id = $1
          AND phase_name = 'project'
        ",
    )
    .bind(chain_id)
    .execute(scratch.pool())
    .await?;
    let redo_started: String = sqlx::query_scalar("SELECT clock_timestamp()::text")
        .fetch_one(scratch.pool())
        .await?;

    runner(
        scratch.runner(),
        PhaseSet::loopback(),
        available_capacity(),
        "redo-state-runner",
    )?
    .redo(
        &chain(chain_id)?,
        RedoPhase::Phase(PhaseName::Project),
        BlockRange::new(2, 3)?,
        CancellationToken::new(),
    )
    .await?;

    let state: (
        String,
        Option<i64>,
        Option<String>,
        Option<i64>,
        Option<String>,
    ) = sqlx::query_as(
        "
            SELECT phase_status,
                   current_block_number,
                   current_block_hash,
                   target_block_number,
                   target_block_hash
            FROM chain_phase_state
            WHERE chain_id = $1
              AND phase_name = 'project'
            ",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        state,
        (
            "completed".to_owned(),
            Some(7),
            Some("redo-state-block-7".to_owned()),
            Some(9),
            Some("redo-state-block-9".to_owned())
        )
    );
    let (started_at_kept, finished_after_redo_start, finished_at): (bool, bool, String) =
        sqlx::query_as(
            "SELECT started_at = '2026-09-18 09:00:00Z'::timestamptz,
                    finished_at >= $2::timestamptz,
                    finished_at::text
             FROM chain_phase_state
             WHERE chain_id = $1
               AND phase_name = 'project'",
        )
        .bind(chain_id)
        .bind(&redo_started)
        .fetch_one(scratch.pool())
        .await?;
    assert!(started_at_kept);
    assert!(
        finished_after_redo_start,
        "redo completion must stamp finished_at ({finished_at}) at or after the redo start ({redo_started})"
    );
    scratch.cleanup().await
}

#[tokio::test]
async fn recompute_flags_stopped_during_interpret_says_to_rerun_recompute_flags() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_recompute_stop_during_interpret").await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    let chain_id = "recompute-stop-during-interpret-chain";
    store.initialize_chain(chain_id).await?;
    seed_interpret_redo_presence(scratch.pool(), chain_id, 1).await?;
    for (phase, hash) in [
        (PhaseName::Ingest, None),
        (
            PhaseName::Interpret,
            Some(phase_runner::INTERPRETER_CONTENT_HASH),
        ),
        (
            PhaseName::Project,
            Some(phase_runner::PROJECTION_CONTENT_HASH),
        ),
        (PhaseName::Verify, None),
    ] {
        mark_completed(scratch.pool(), chain_id, phase, hash).await?;
        set_phase_extent(scratch.pool(), chain_id, phase, 1).await?;
    }

    // A stop during normalization keeps its Interpret redo marker and the exact rerun command.
    let cancellation = CancellationToken::new();
    let stop = cancellation.clone();
    let interpret = Arc::new(FunctionPhase {
        name: PhaseName::Interpret,
        handler: Arc::new(move |_| {
            stop.cancel();
            Ok(PhaseBatchOutcome::Continue(PhaseProgress::default()))
        }),
    }) as Arc<dyn Phase>;
    let phase_runner = runner(
        scratch.runner(),
        phase_set_replacing(PhaseName::Interpret, interpret)?,
        available_capacity(),
        "recompute-stop-during-interpret-runner",
    )?;
    let error = phase_runner
        .redo(
            &chain(chain_id)?,
            RedoPhase::RecomputeFlags,
            BlockRange::new(0, 1)?,
            cancellation,
        )
        .await
        .expect_err("a stop during normalization must not read as a finished recompute");
    let message = error.to_string();
    assert_eq!(error.kind(), ErrorKind::InvalidTransition, "{message}");
    assert!(
        message.contains("--phase recompute-flags --from-block 0 --to-block 1"),
        "{message}"
    );
    assert!(!message.contains("--phase project"), "{message}");
    scratch.cleanup().await
}

#[tokio::test]
async fn all_phase_redo_stopped_between_phases_keeps_the_all_phase_instruction() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_redo_stop_between_phases").await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    let chain_id = "redo-stop-between-phases-chain";
    store.initialize_chain(chain_id).await?;
    seed_interpret_redo_presence(scratch.pool(), chain_id, 1).await?;
    for (phase, hash) in [
        (PhaseName::Ingest, None),
        (
            PhaseName::Interpret,
            Some(phase_runner::INTERPRETER_CONTENT_HASH),
        ),
        (
            PhaseName::Project,
            Some(phase_runner::PROJECTION_CONTENT_HASH),
        ),
        (PhaseName::Verify, None),
    ] {
        mark_completed(scratch.pool(), chain_id, phase, hash).await?;
        set_phase_extent(scratch.pool(), chain_id, phase, 1).await?;
    }

    // The stop lands inside Interpret's last batch, so it is observed before
    // Project starts. Interpret's redo has already stamped Project and Verify as
    // required, which is what lets the error carry the all-phase recovery.
    let cancellation = CancellationToken::new();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let phases = PhaseName::ALL.map(|name| {
        Arc::new(StoppingRedoPhase {
            name,
            calls: Arc::clone(&calls),
            stop_at: (
                chain_id.to_owned(),
                PhaseName::Interpret,
                cancellation.clone(),
            ),
        }) as Arc<dyn Phase>
    });
    let phase_runner = runner(
        scratch.runner(),
        PhaseSet::new(phases)?,
        available_capacity(),
        "redo-stop-between-phases-runner",
    )?;
    let report = phase_runner
        .redo_chains(
            &[chain(chain_id)?],
            RedoPhase::All,
            BlockRange::new(0, 0)?,
            cancellation,
        )
        .await?;

    assert_eq!(
        report.stopped_chains.len(),
        1,
        "{:?}",
        report.stopped_chains
    );
    let (stopped, error) = &report.stopped_chains[0];
    assert_eq!(stopped, chain_id);
    assert_eq!(error.kind(), ErrorKind::InvalidTransition);
    let message = error.to_string();
    assert!(message.contains("phase project is incomplete"), "{message}");
    assert!(
        message.contains(
            "then rerun `phase-runner redo --chain redo-stop-between-phases-chain --phase all \
             --from-block 0 --to-block 0`"
        ),
        "{message}"
    );
    assert_eq!(
        *calls.lock().expect("recorded calls lock"),
        [
            (chain_id.into(), PhaseName::Ingest),
            (chain_id.into(), PhaseName::Interpret),
        ]
    );
    scratch.cleanup().await
}

#[tokio::test]
async fn all_phase_redo_stopped_between_chains_reports_the_chains_it_never_started() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_redo_stop_between_chains").await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    let first = "redo-stop-first-chain";
    let second = "redo-stop-second-chain";
    for chain_id in [first, second] {
        store.initialize_chain(chain_id).await?;
        seed_interpret_redo_presence(scratch.pool(), chain_id, 1).await?;
        for (phase, hash) in [
            (PhaseName::Ingest, None),
            (
                PhaseName::Interpret,
                Some(phase_runner::INTERPRETER_CONTENT_HASH),
            ),
            (
                PhaseName::Project,
                Some(phase_runner::PROJECTION_CONTENT_HASH),
            ),
            (PhaseName::Verify, None),
        ] {
            mark_completed(scratch.pool(), chain_id, phase, hash).await?;
            set_phase_extent(scratch.pool(), chain_id, phase, 1).await?;
        }
    }

    // The stop lands inside the first chain's last batch, so it is observed
    // between the two chains: too late to abandon the first, before the second.
    let cancellation = CancellationToken::new();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let phases = PhaseName::ALL.map(|name| {
        Arc::new(StoppingRedoPhase {
            name,
            calls: Arc::clone(&calls),
            stop_at: (first.to_owned(), PhaseName::Verify, cancellation.clone()),
        }) as Arc<dyn Phase>
    });
    let phase_runner = runner(
        scratch.runner(),
        PhaseSet::new(phases)?,
        available_capacity(),
        "redo-stop-between-chains-runner",
    )?;
    let report = phase_runner
        .redo_chains(
            &[chain(first)?, chain(second)?],
            RedoPhase::All,
            BlockRange::new(0, 0)?,
            cancellation,
        )
        .await?;

    let stopped = report
        .stopped_chains
        .iter()
        .map(|(chain_id, error)| (chain_id.as_str(), error.kind(), error.to_string()))
        .collect::<Vec<_>>();
    let (chain_id, kind, message) = stopped
        .iter()
        .find(|(chain_id, _, _)| *chain_id == second)
        .unwrap_or_else(|| panic!("the undispatched chain must be reported, got {stopped:?}"));
    assert_eq!(*chain_id, second);
    assert_eq!(*kind, ErrorKind::InvalidTransition);
    assert!(message.contains("was not started"), "{message}");
    assert!(
        calls
            .lock()
            .expect("recorded calls lock")
            .iter()
            .all(|(chain_id, _)| chain_id == first),
        "no batch may run for the second chain"
    );
    scratch.cleanup().await
}

#[tokio::test]
async fn all_phase_redo_stops_the_failed_chain_and_continues_remaining_chains() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_redo_all_phases").await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    let failed_chain = "redo-all-failed-chain";
    let completed_chain = "redo-all-completed-chain";
    for chain_id in [failed_chain, completed_chain] {
        store.initialize_chain(chain_id).await?;
        seed_interpret_redo_presence(scratch.pool(), chain_id, 1).await?;
        for (phase, hash) in [
            (PhaseName::Ingest, None),
            (
                PhaseName::Interpret,
                Some(phase_runner::INTERPRETER_CONTENT_HASH),
            ),
            (
                PhaseName::Project,
                Some(phase_runner::PROJECTION_CONTENT_HASH),
            ),
            (PhaseName::Verify, None),
        ] {
            mark_completed(scratch.pool(), chain_id, phase, hash).await?;
            set_phase_extent(scratch.pool(), chain_id, phase, 1).await?;
        }
    }
    set_phase_extent(scratch.pool(), failed_chain, PhaseName::Verify, 0).await?;

    let calls = Arc::new(Mutex::new(Vec::new()));
    let phases = PhaseName::ALL.map(|name| {
        Arc::new(RecordingRedoPhase {
            name,
            calls: Arc::clone(&calls),
            fail_chain: (name == PhaseName::Interpret).then(|| failed_chain.to_owned()),
        }) as Arc<dyn Phase>
    });
    let loop_heartbeat = RunnerLoopHeartbeat::default();
    let phase_runner = runner(
        scratch.runner(),
        PhaseSet::new(phases)?,
        available_capacity(),
        "redo-all-phases-runner",
    )?
    .with_loop_heartbeat(loop_heartbeat.clone());
    let mut sources = chain(completed_chain)?.sources.to_vec();
    let mut reference = sources[0].clone();
    reference.source_key = "reference".into();
    reference.role = phase_runner::config::SourceRole::VerificationOnly;
    sources.push(reference);
    let completed_config = ChainConfig::new(completed_chain, sources, false)?;
    let report = phase_runner
        .redo_chains(
            &[chain(failed_chain)?, completed_config],
            RedoPhase::All,
            BlockRange::new(0, 0)?,
            CancellationToken::new(),
        )
        .await?;

    assert_eq!(report.stopped_chains.len(), 1);
    assert_eq!(loop_heartbeat.age_seconds(failed_chain), None);
    assert_eq!(loop_heartbeat.age_seconds(completed_chain), None);
    assert_eq!(report.stopped_chains[0].0, failed_chain);
    assert!(
        report.stopped_chains[0]
            .1
            .to_string()
            .contains("fixture failed during all-phase interpret redo")
    );
    let failure = report.stopped_chains[0].1.to_string();
    let interpret_recovery = failure
        .find(
            "phase-runner redo --chain redo-all-failed-chain --phase interpret --from-block 0 \
             --to-block 1",
        )
        .expect("Interpret recovery command");
    let verify_recovery = failure
        .find(
            "phase-runner redo --chain redo-all-failed-chain --phase verify --from-block 0 \
             --to-block 0",
        )
        .expect("Verify recovery command");
    let all_recovery = failure
        .find(
            "phase-runner redo --chain redo-all-failed-chain --phase all --from-block 0 \
             --to-block 0",
        )
        .expect("all-phase recovery command");
    assert!(interpret_recovery < verify_recovery);
    assert!(verify_recovery < all_recovery);
    assert_eq!(
        *calls.lock().expect("recorded calls lock"),
        [
            (failed_chain.into(), PhaseName::Ingest),
            (failed_chain.into(), PhaseName::Interpret),
            (completed_chain.into(), PhaseName::Ingest),
            (completed_chain.into(), PhaseName::Interpret),
            (completed_chain.into(), PhaseName::Project),
            (completed_chain.into(), PhaseName::Verify),
        ]
    );

    let failed_states: Vec<(String, String, bool)> = sqlx::query_as(
        "SELECT phase_name, phase_status, redo_in_progress
         FROM chain_phase_state
         WHERE chain_id = $1
           AND phase_name IN ('ingest', 'interpret', 'project', 'verify')
         ORDER BY array_position(ARRAY['ingest','interpret','project','verify'], phase_name)",
    )
    .bind(failed_chain)
    .fetch_all(scratch.pool())
    .await?;
    assert_eq!(
        failed_states,
        [
            ("ingest".into(), "completed".into(), false),
            ("interpret".into(), "running".into(), true),
            ("project".into(), "completed".into(), false),
            ("verify".into(), "running".into(), true),
        ]
    );

    let recovery_calls = Arc::new(Mutex::new(Vec::new()));
    let recovery_phases = PhaseName::ALL.map(|name| {
        Arc::new(RecordingRedoPhase {
            name,
            calls: Arc::clone(&recovery_calls),
            fail_chain: None,
        }) as Arc<dyn Phase>
    });
    let recovery_runner = runner(
        scratch.runner(),
        PhaseSet::new(recovery_phases)?,
        available_capacity(),
        "redo-all-phases-recovery-runner",
    )?;
    recovery_runner
        .redo(
            &chain(failed_chain)?,
            RedoPhase::Phase(PhaseName::Interpret),
            BlockRange::new(0, 1)?,
            CancellationToken::new(),
        )
        .await?;
    let verify_refusal = recovery_runner
        .redo(
            &chain(failed_chain)?,
            RedoPhase::All,
            BlockRange::new(0, 0)?,
            CancellationToken::new(),
        )
        .await
        .expect_err("all phases must refuse the required Verify redo");
    assert!(verify_refusal.to_string().contains(
        "phase-runner redo --chain redo-all-failed-chain --phase verify --from-block 0 \
         --to-block 0"
    ));
    recovery_runner
        .redo(
            &chain(failed_chain)?,
            RedoPhase::Phase(PhaseName::Verify),
            BlockRange::new(0, 0)?,
            CancellationToken::new(),
        )
        .await?;
    recovery_runner
        .redo(
            &chain(failed_chain)?,
            RedoPhase::All,
            BlockRange::new(0, 0)?,
            CancellationToken::new(),
        )
        .await?;
    assert_eq!(
        *recovery_calls.lock().expect("recovery calls lock"),
        [
            (failed_chain.into(), PhaseName::Interpret),
            (failed_chain.into(), PhaseName::Project),
            (failed_chain.into(), PhaseName::Verify),
            (failed_chain.into(), PhaseName::Ingest),
            (failed_chain.into(), PhaseName::Interpret),
            (failed_chain.into(), PhaseName::Project),
            (failed_chain.into(), PhaseName::Verify),
        ]
    );
    let recovered_verify: (String, bool, Option<String>, Option<i64>, Option<i64>) =
        sqlx::query_as(
            "SELECT phase_status, redo_in_progress, redo_mode,
                    redo_from_block_number, redo_to_block_number
             FROM chain_phase_state
             WHERE chain_id = $1 AND phase_name = 'verify'",
        )
        .bind(failed_chain)
        .fetch_one(scratch.pool())
        .await?;
    assert_eq!(
        recovered_verify,
        ("completed".into(), false, None, None, None)
    );

    let remaining_active: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM chain_phase_state
         WHERE chain_id = $1 AND redo_in_progress",
    )
    .bind(completed_chain)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(remaining_active, 0);
    scratch.cleanup().await
}

#[tokio::test]
async fn all_phase_redo_refuses_a_range_beyond_the_verify_extent() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_redo_all_verify_extent").await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    let chain_id = "redo-all-verify-extent-chain";
    store.initialize_chain(chain_id).await?;
    seed_interpret_redo_presence(scratch.pool(), chain_id, 1).await?;
    for (phase, hash, through) in [
        (PhaseName::Ingest, None, 1),
        (
            PhaseName::Interpret,
            Some(phase_runner::INTERPRETER_CONTENT_HASH),
            1,
        ),
        (
            PhaseName::Project,
            Some(phase_runner::PROJECTION_CONTENT_HASH),
            1,
        ),
        (PhaseName::Verify, None, 0),
    ] {
        mark_completed(scratch.pool(), chain_id, phase, hash).await?;
        set_phase_extent(scratch.pool(), chain_id, phase, through).await?;
    }
    let calls = Arc::new(Mutex::new(Vec::new()));
    let phases = PhaseName::ALL.map(|name| {
        Arc::new(RecordingRedoPhase {
            name,
            calls: Arc::clone(&calls),
            fail_chain: None,
        }) as Arc<dyn Phase>
    });
    let phase_runner = runner(
        scratch.runner(),
        PhaseSet::new(phases)?,
        available_capacity(),
        "redo-all-verify-extent-runner",
    )?;
    let error = phase_runner
        .redo(
            &chain(chain_id)?,
            RedoPhase::All,
            BlockRange::new(0, 1)?,
            CancellationToken::new(),
        )
        .await
        .expect_err("all-phase redo must not silently clip its Verify range");
    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert!(
        error
            .to_string()
            .contains("beyond Verify's recorded extent")
    );
    assert!(calls.lock().expect("recorded calls lock").is_empty());
    scratch.cleanup().await
}

#[tokio::test]
async fn all_phase_project_failure_keeps_the_original_range_in_recovery() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_redo_all_project_recovery").await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    let chain_id = "redo-all-project-recovery-chain";
    store.initialize_chain(chain_id).await?;
    seed_interpret_redo_presence(scratch.pool(), chain_id, 1).await?;
    for (phase, hash, through) in [
        (PhaseName::Ingest, None, 1),
        (
            PhaseName::Interpret,
            Some(phase_runner::INTERPRETER_CONTENT_HASH),
            1,
        ),
        (
            PhaseName::Project,
            Some(phase_runner::PROJECTION_CONTENT_HASH),
            1,
        ),
        (PhaseName::Verify, None, 0),
    ] {
        mark_completed(scratch.pool(), chain_id, phase, hash).await?;
        set_phase_extent(scratch.pool(), chain_id, phase, through).await?;
    }

    let calls = Arc::new(Mutex::new(Vec::new()));
    let phases = PhaseName::ALL.map(|name| {
        Arc::new(RecordingRedoPhase {
            name,
            calls: Arc::clone(&calls),
            fail_chain: (name == PhaseName::Project).then(|| chain_id.to_owned()),
        }) as Arc<dyn Phase>
    });
    let error = runner(
        scratch.runner(),
        PhaseSet::new(phases)?,
        available_capacity(),
        "redo-all-project-recovery-runner",
    )?
    .redo(
        &chain(chain_id)?,
        RedoPhase::All,
        BlockRange::new(0, 0)?,
        CancellationToken::new(),
    )
    .await
    .expect_err("Project fixture must leave executable all-phase recovery");

    let failure = error.to_string();
    assert!(failure.contains(
        "phase-runner redo --chain redo-all-project-recovery-chain --phase project \
         --from-block 0 --to-block 1"
    ));
    assert!(failure.contains(
        "phase-runner redo --chain redo-all-project-recovery-chain --phase verify \
         --from-block 0 --to-block 0"
    ));
    assert!(failure.contains(
        "phase-runner redo --chain redo-all-project-recovery-chain --phase all \
         --from-block 0 --to-block 0"
    ));
    assert!(!failure.contains(
        "phase-runner redo --chain redo-all-project-recovery-chain --phase all \
         --from-block 0 --to-block 1"
    ));
    assert_eq!(
        *calls.lock().expect("recorded calls lock"),
        [
            (chain_id.into(), PhaseName::Ingest),
            (chain_id.into(), PhaseName::Interpret),
            (chain_id.into(), PhaseName::Project),
        ]
    );
    scratch.cleanup().await
}

#[tokio::test]
async fn all_phase_redo_refuses_to_absorb_a_pending_project_redo() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_redo_all_pending_project").await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    let chain_id = "redo-all-pending-project-chain";
    store.initialize_chain(chain_id).await?;
    seed_interpret_redo_presence(scratch.pool(), chain_id, 1).await?;
    mark_completed(
        scratch.pool(),
        chain_id,
        PhaseName::Project,
        Some(phase_runner::PROJECTION_CONTENT_HASH),
    )
    .await?;
    set_phase_extent(scratch.pool(), chain_id, PhaseName::Project, 1).await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'running',
             redo_in_progress = true,
             redo_mode = 'redo',
             redo_previous_phase_status = 'completed',
             redo_previous_last_error = NULL,
             redo_previous_started_at = started_at,
             redo_previous_finished_at = finished_at,
             redo_from_block_number = 0,
             redo_to_block_number = 1,
             last_error = 'operator project redo interrupted',
             started_at = now(),
             finished_at = NULL,
             updated_at = now()
         WHERE chain_id = $1
           AND phase_name = 'project'",
    )
    .bind(chain_id)
    .execute(scratch.pool())
    .await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'running',
             redo_in_progress = true,
             redo_mode = 'redo',
             redo_previous_phase_status = phase_status,
             redo_previous_last_error = last_error,
             redo_previous_started_at = started_at,
             redo_previous_finished_at = finished_at,
             redo_from_block_number = 0,
             redo_to_block_number = 1,
             last_error = 'required downstream redo: verify fixture',
             started_at = now(),
             finished_at = NULL,
             updated_at = now()
         WHERE chain_id = $1
           AND phase_name = 'verify'",
    )
    .bind(chain_id)
    .execute(scratch.pool())
    .await?;

    let before: (
        String,
        bool,
        Option<String>,
        Option<i64>,
        Option<i64>,
        Option<String>,
    ) = sqlx::query_as(
        "SELECT phase_status, redo_in_progress, redo_mode,
                    redo_from_block_number, redo_to_block_number, last_error
             FROM chain_phase_state
             WHERE chain_id = $1
               AND phase_name = 'project'",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?;
    let calls = Arc::new(Mutex::new(Vec::new()));
    let phases = PhaseName::ALL.map(|name| {
        Arc::new(RecordingRedoPhase {
            name,
            calls: Arc::clone(&calls),
            fail_chain: None,
        }) as Arc<dyn Phase>
    });
    let error = runner(
        scratch.runner(),
        PhaseSet::new(phases)?,
        available_capacity(),
        "redo-all-pending-project-runner",
    )?
    .redo(
        &chain(chain_id)?,
        RedoPhase::All,
        BlockRange::new(0, 0)?,
        CancellationToken::new(),
    )
    .await
    .expect_err("all phases must not absorb an existing project redo");

    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert!(error.to_string().contains("pending project redo"));
    assert!(!error.to_string().contains("--phase verify"));
    assert!(calls.lock().expect("recorded calls lock").is_empty());
    let after: (
        String,
        bool,
        Option<String>,
        Option<i64>,
        Option<i64>,
        Option<String>,
    ) = sqlx::query_as(
        "SELECT phase_status, redo_in_progress, redo_mode,
                    redo_from_block_number, redo_to_block_number, last_error
             FROM chain_phase_state
             WHERE chain_id = $1
               AND phase_name = 'project'",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(after, before);
    scratch.cleanup().await
}

#[tokio::test]
async fn all_chains_redo_discovers_only_active_manifest_chains_in_stable_order() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_redo_all_chains").await?;
    for (chain_id, rollout_status) in [
        ("redo-chain-b", "active"),
        ("redo-chain-retired", "deprecated"),
        ("redo-chain-a", "active"),
    ] {
        sqlx::query(
            "INSERT INTO manifest_versions (
                 manifest_version, namespace, source_family, chain_id,
                 deployment_label, rollout_status, normalizer_version,
                 file_path, manifest_payload
             ) VALUES (1, 'ens', 'fixture', $1, 'fixture', $2,
                       'fixture-normalizer', $3, '{}'::jsonb)",
        )
        .bind(chain_id)
        .bind(rollout_status)
        .bind(format!("tests/{chain_id}.toml"))
        .execute(scratch.pool())
        .await?;
    }

    let chains = resolve_all_redo_chains(scratch.pool(), Vec::new(), false).await?;
    assert_eq!(
        chains
            .iter()
            .map(|chain| chain.chain_id.as_str())
            .collect::<Vec<_>>(),
        ["redo-chain-a", "redo-chain-b"]
    );
    assert!(chains.iter().all(|chain| chain.sources.is_empty()));
    scratch.cleanup().await
}

#[tokio::test]
async fn redo_after_an_interrupted_phase_requires_normal_resume() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_redo_interrupted").await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    let chain_id = "redo-interrupted-chain";
    store.initialize_chain(chain_id).await?;
    mark_completed(scratch.pool(), chain_id, PhaseName::Ingest, None).await?;
    sqlx::query(
        "
        UPDATE chain_phase_state
        SET phase_status = 'running',
            current_block_number = 4,
            current_block_hash = 'redo-interrupted-block-4',
            input_content_hash = $2,
            started_at = now(),
            finished_at = NULL,
            updated_at = now()
        WHERE chain_id = $1
          AND phase_name = 'interpret'
        ",
    )
    .bind(chain_id)
    .bind(phase_runner::INTERPRETER_CONTENT_HASH)
    .execute(scratch.pool())
    .await?;
    mark_completed(
        scratch.pool(),
        chain_id,
        PhaseName::Project,
        Some("keccak256:older-binary"),
    )
    .await?;
    seed_interpret_redo_presence(scratch.pool(), chain_id, 4).await?;

    runner(
        scratch.runner(),
        PhaseSet::loopback(),
        available_capacity(),
        "redo-interrupted-runner",
    )?
    .redo(
        &chain(chain_id)?,
        RedoPhase::Phase(PhaseName::Interpret),
        BlockRange::new(2, 3)?,
        CancellationToken::new(),
    )
    .await?;

    assert_eq!(
        store.status(chain_id, PhaseName::Interpret).await?,
        PhaseStatus::Failed
    );
    assert_eq!(
        store
            .start_phase(chain_id, PhaseName::Interpret, &RunMode::Normal)
            .await?,
        StartDisposition::Started
    );
    let resumed = store
        .phase_resume(chain_id, PhaseName::Interpret, &RunMode::Normal)
        .await?;
    assert_eq!(resumed.current.map(|marker| marker.number), Some(4));
    scratch.cleanup().await
}

#[tokio::test]
async fn redo_interpret_can_start_a_new_content_hash_epoch() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_hash_redo").await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    let chain_id = "hash-redo-chain";
    store.initialize_chain(chain_id).await?;
    mark_completed(scratch.pool(), chain_id, PhaseName::Ingest, None).await?;
    mark_completed(
        scratch.pool(),
        chain_id,
        PhaseName::Interpret,
        Some("keccak256:older-binary"),
    )
    .await?;
    mark_completed(
        scratch.pool(),
        chain_id,
        PhaseName::Project,
        Some("keccak256:older-binary"),
    )
    .await?;
    set_phase_extent(scratch.pool(), chain_id, PhaseName::Interpret, 9).await?;
    set_phase_extent(scratch.pool(), chain_id, PhaseName::Project, 9).await?;
    sqlx::query(
        "
        UPDATE chain_phase_state
        SET live_handoff_block_number = 9,
            live_handoff_block_hash = 'hash-redo-block-9'
        WHERE chain_id = $1
          AND phase_name = 'ingest'
        ",
    )
    .bind(chain_id)
    .execute(scratch.pool())
    .await?;
    sqlx::query(
        "
        INSERT INTO ingest_cursors (
            chain_id,
            source_key,
            source_kind,
            seed_basis,
            start_block_number,
            next_block_number,
            target_block_number,
            last_processed_block_number,
            last_processed_block_hash
        )
        VALUES ($1, 'source', 'test', 'ethereum_head', 0, 10, 9, 9, 'hash-redo-block-9')
        ",
    )
    .bind(chain_id)
    .execute(scratch.pool())
    .await?;
    seed_interpret_redo_presence(scratch.pool(), chain_id, 9).await?;
    let runner = runner(
        scratch.runner(),
        PhaseSet::loopback(),
        available_capacity(),
        "hash-redo-runner",
    )?;

    let error = runner
        .redo(
            &chain(chain_id)?,
            RedoPhase::Phase(PhaseName::Interpret),
            BlockRange::new(0, 1)?,
            CancellationToken::new(),
        )
        .await
        .expect_err("a partial redo cannot adopt a new content hash");
    assert_eq!(error.kind(), ErrorKind::ContentHashMismatch);
    assert!(error.to_string().contains("full range 0..=9"));

    runner
        .redo(
            &chain(chain_id)?,
            RedoPhase::Phase(PhaseName::Interpret),
            BlockRange::new(0, 9)?,
            CancellationToken::new(),
        )
        .await?;
    runner
        .redo(
            &chain(chain_id)?,
            RedoPhase::Phase(PhaseName::Project),
            BlockRange::new(0, 9)?,
            CancellationToken::new(),
        )
        .await?;

    let hashes: Vec<(String, Option<String>)> = sqlx::query_as(
        "
        SELECT phase_name, input_content_hash
        FROM chain_phase_state
        WHERE chain_id = $1
          AND phase_name IN ('interpret', 'project')
        ORDER BY phase_name
        ",
    )
    .bind(chain_id)
    .fetch_all(scratch.pool())
    .await?;
    assert_eq!(
        hashes,
        vec![
            (
                "interpret".to_owned(),
                Some(phase_runner::INTERPRETER_CONTENT_HASH.to_owned())
            ),
            (
                "project".to_owned(),
                Some(phase_runner::PROJECTION_CONTENT_HASH.to_owned())
            ),
        ]
    );
    scratch.cleanup().await
}

#[tokio::test]
async fn partial_redo_cannot_adopt_hash_after_failed_interpret() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_failed_hash_redo").await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    let chain_id = "failed-hash-redo-chain";
    store.initialize_chain(chain_id).await?;
    mark_completed(scratch.pool(), chain_id, PhaseName::Ingest, None).await?;
    mark_completed(
        scratch.pool(),
        chain_id,
        PhaseName::Interpret,
        Some("keccak256:older-binary"),
    )
    .await?;
    sqlx::query(
        "
        UPDATE chain_phase_state
        SET phase_status = 'failed',
            current_block_number = 4,
            current_block_hash = 'failed-hash-redo-block-4',
            target_block_number = 9,
            target_block_hash = 'failed-hash-redo-block-9',
            last_error = 'interrupted old interpreter'
        WHERE chain_id = $1
          AND phase_name = 'interpret'
        ",
    )
    .bind(chain_id)
    .execute(scratch.pool())
    .await?;
    sqlx::query(
        "
        UPDATE chain_phase_state
        SET live_handoff_block_number = 9,
            live_handoff_block_hash = 'failed-hash-redo-block-9'
        WHERE chain_id = $1
          AND phase_name = 'ingest'
        ",
    )
    .bind(chain_id)
    .execute(scratch.pool())
    .await?;
    sqlx::query(
        "
        INSERT INTO ingest_cursors (
            chain_id,
            source_key,
            source_kind,
            seed_basis,
            start_block_number,
            next_block_number,
            target_block_number,
            last_processed_block_number,
            last_processed_block_hash
        )
        VALUES (
            $1, 'source', 'test', 'ethereum_head', 0, 10, 9, 9,
            'failed-hash-redo-block-9'
        )
        ",
    )
    .bind(chain_id)
    .execute(scratch.pool())
    .await?;
    seed_interpret_redo_presence(scratch.pool(), chain_id, 9).await?;

    let error = runner(
        scratch.runner(),
        PhaseSet::loopback(),
        available_capacity(),
        "failed-hash-redo-runner",
    )?
    .redo(
        &chain(chain_id)?,
        RedoPhase::Phase(PhaseName::Interpret),
        BlockRange::new(5, 9)?,
        CancellationToken::new(),
    )
    .await
    .expect_err("a partial redo cannot replace a failed phase's old content hash");
    assert_eq!(error.kind(), ErrorKind::ContentHashMismatch);
    assert!(error.to_string().contains("full range 0..=9"));

    let stored: (String, Option<String>) = sqlx::query_as(
        "
        SELECT phase_status::text, input_content_hash
        FROM chain_phase_state
        WHERE chain_id = $1
          AND phase_name = 'interpret'
        ",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        stored,
        (
            "failed".to_owned(),
            Some("keccak256:older-binary".to_owned())
        )
    );

    let replay_head = Arc::new(AtomicUsize::new(usize::MAX));
    let phase_replay_head = Arc::clone(&replay_head);
    let recovery_phase = Arc::new(FunctionPhase {
        name: PhaseName::Interpret,
        handler: Arc::new(move |context| {
            phase_replay_head.store(
                usize::try_from(
                    context
                        .available_heads
                        .expect("hash redo needs the processed interpret head")
                        .latest
                        .number,
                )
                .expect("test block number is nonnegative"),
                Ordering::SeqCst,
            );
            Ok(PhaseBatchOutcome::Complete(PhaseProgress::default()))
        }),
    });
    runner(
        scratch.runner(),
        phase_set_replacing(PhaseName::Interpret, recovery_phase)?,
        available_capacity(),
        "failed-hash-full-redo-runner",
    )?
    .redo(
        &chain(chain_id)?,
        RedoPhase::Phase(PhaseName::Interpret),
        BlockRange::new(0, 9)?,
        CancellationToken::new(),
    )
    .await?;
    assert_eq!(replay_head.load(Ordering::SeqCst), 4);
    let recovered_hash: Option<String> = sqlx::query_scalar(
        "
        SELECT input_content_hash
        FROM chain_phase_state
        WHERE chain_id = $1
          AND phase_name = 'interpret'
        ",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        recovered_hash,
        Some(phase_runner::INTERPRETER_CONTENT_HASH.to_owned())
    );
    scratch.cleanup().await
}

#[tokio::test]
async fn head_publication_atomically_replaces_a_readable_fork() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_head_fork").await?;
    let chain_id = "head-fork-chain";
    seed_lineage(scratch.pool(), chain_id, 2).await?;
    publish_heads(
        scratch.pool(),
        chain_id,
        &HeadMarkers {
            latest: BlockMarker::new(2, format!("{chain_id}-block-2"))?,
            safe: None,
            finalized: None,
        },
    )
    .await?;
    let initial_orphaning_epoch: i64 =
        sqlx::query_scalar("SELECT lineage_orphaning_epoch FROM chain_heads WHERE chain_id = $1")
            .bind(chain_id)
            .fetch_one(scratch.pool())
            .await?;
    assert_eq!(initial_orphaning_epoch, 0);
    let store = PhaseStore::new(scratch.pool().clone());
    store.initialize_chain(chain_id).await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'completed', current_block_number = 2,
             current_block_hash = $2, target_block_number = 2,
             target_block_hash = $2,
             verification_level = CASE
                 WHEN phase_name = 'verify' THEN 'cross_checked'
             END,
             started_at = now(), finished_at = now()
         WHERE chain_id = $1
           AND phase_name IN ('interpret', 'project', 'verify')",
    )
    .bind(chain_id)
    .bind(format!("{chain_id}-block-2"))
    .execute(scratch.pool())
    .await?;
    for (number, hash, parent) in [
        (1_i64, "head-fork-new-1", format!("{chain_id}-block-0")),
        (2_i64, "head-fork-new-2", "head-fork-new-1".to_owned()),
    ] {
        sqlx::query(
            "
            INSERT INTO chain_lineage (
                chain_id,
                block_hash,
                parent_hash,
                block_number,
                block_timestamp,
                canonicality_state
            )
            VALUES ($1, $2, $3, $4, to_timestamp($4), 'observed')
            ",
        )
        .bind(chain_id)
        .bind(hash)
        .bind(parent)
        .bind(number)
        .execute(scratch.pool())
        .await?;
    }

    publish_heads(
        scratch.pool(),
        chain_id,
        &HeadMarkers {
            latest: BlockMarker::new(2, "head-fork-new-2")?,
            safe: None,
            finalized: None,
        },
    )
    .await?;

    type RedoStampState = (String, String, bool, Option<i64>, Option<i64>);
    let stamped: Vec<RedoStampState> = sqlx::query_as(
        "SELECT phase_name, phase_status, redo_in_progress,
                redo_from_block_number, redo_to_block_number
         FROM chain_phase_state
         WHERE chain_id = $1
           AND phase_name IN ('interpret', 'project', 'verify')
         ORDER BY phase_name",
    )
    .bind(chain_id)
    .fetch_all(scratch.pool())
    .await?;
    let expected = ["interpret", "project", "verify"]
        .map(|phase| (phase.into(), "running".into(), true, Some(1), Some(2)))
        .to_vec();
    assert_eq!(
        stamped, expected,
        "orphaning a completed Verify extent must demote its attestation with the derived phases"
    );

    let orphaning_epoch: i64 =
        sqlx::query_scalar("SELECT lineage_orphaning_epoch FROM chain_heads WHERE chain_id = $1")
            .bind(chain_id)
            .fetch_one(scratch.pool())
            .await?;
    assert_eq!(orphaning_epoch, 1);
    publish_heads(
        scratch.pool(),
        chain_id,
        &HeadMarkers {
            latest: BlockMarker::new(2, "head-fork-new-2")?,
            safe: None,
            finalized: None,
        },
    )
    .await?;
    let unchanged_orphaning_epoch: i64 =
        sqlx::query_scalar("SELECT lineage_orphaning_epoch FROM chain_heads WHERE chain_id = $1")
            .bind(chain_id)
            .fetch_one(scratch.pool())
            .await?;
    assert_eq!(unchanged_orphaning_epoch, 1);

    let states: Vec<(String, String)> = sqlx::query_as(
        "
        SELECT block_hash, canonicality_state::text
        FROM chain_lineage
        WHERE chain_id = $1
          AND block_number > 0
        ORDER BY block_hash
        ",
    )
    .bind(chain_id)
    .fetch_all(scratch.pool())
    .await?;
    assert_eq!(
        states,
        vec![
            (format!("{chain_id}-block-1"), "orphaned".to_owned()),
            (format!("{chain_id}-block-2"), "orphaned".to_owned()),
            ("head-fork-new-1".to_owned(), "canonical".to_owned()),
            ("head-fork-new-2".to_owned(), "canonical".to_owned()),
        ]
    );
    let latest: String =
        sqlx::query_scalar("SELECT latest_block_hash FROM chain_heads WHERE chain_id = $1")
            .bind(chain_id)
            .fetch_one(scratch.pool())
            .await?;
    assert_eq!(latest, "head-fork-new-2");
    scratch.cleanup().await
}

#[tokio::test]
async fn head_publication_refuses_to_drop_finality_markers() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_head_monotonic").await?;
    let chain_id = "head-monotonic-chain";
    seed_lineage(scratch.pool(), chain_id, 3).await?;
    let original = HeadMarkers {
        latest: BlockMarker::new(3, format!("{chain_id}-block-3"))?,
        safe: Some(BlockMarker::new(2, format!("{chain_id}-block-2"))?),
        finalized: Some(BlockMarker::new(1, format!("{chain_id}-block-1"))?),
    };
    publish_heads(scratch.pool(), chain_id, &original).await?;

    let error = publish_heads(
        scratch.pool(),
        chain_id,
        &HeadMarkers {
            latest: original.latest.clone(),
            safe: None,
            finalized: None,
        },
    )
    .await
    .expect_err("safe and finalized markers cannot disappear");
    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert!(error.to_string().contains("safe head marker"));

    let stored: (Option<i64>, Option<i64>) = sqlx::query_as(
        "
        SELECT safe_block_number, finalized_block_number
        FROM chain_heads
        WHERE chain_id = $1
        ",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(stored, (Some(2), Some(1)));
    scratch.cleanup().await
}

#[tokio::test]
async fn different_writer_phases_cannot_overlap_on_one_chain() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_cross_phase").await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    let chain_id = "cross-phase-chain";
    store.initialize_chain(chain_id).await?;
    mark_completed(scratch.pool(), chain_id, PhaseName::Ingest, None).await?;
    mark_completed(
        scratch.pool(),
        chain_id,
        PhaseName::Interpret,
        Some(phase_runner::INTERPRETER_CONTENT_HASH),
    )
    .await?;
    set_phase_extent(scratch.pool(), chain_id, PhaseName::Interpret, 1).await?;
    seed_interpret_redo_presence(scratch.pool(), chain_id, 1).await?;
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let blocking = Arc::new(BlockingPhase {
        name: PhaseName::Interpret,
        entered: Arc::clone(&entered),
        release: Arc::clone(&release),
    });
    let first = runner(
        scratch.runner(),
        phase_set_replacing(PhaseName::Interpret, blocking)?,
        available_capacity(),
        "cross-phase-first",
    )?;
    let second = runner(
        scratch.runner(),
        PhaseSet::loopback(),
        available_capacity(),
        "cross-phase-second",
    )?;
    let first_chain = chain(chain_id)?;
    let first_task = tokio::spawn(async move {
        first
            .redo(
                &first_chain,
                RedoPhase::Phase(PhaseName::Interpret),
                BlockRange::new(0, 1).expect("fixed range"),
                CancellationToken::new(),
            )
            .await
    });
    entered.notified().await;

    let error = second
        .redo(
            &chain(chain_id)?,
            RedoPhase::Phase(PhaseName::Project),
            BlockRange::new(0, 1)?,
            CancellationToken::new(),
        )
        .await
        .expect_err("different writer phases must not overlap");
    assert_eq!(error.kind(), ErrorKind::LockHeld, "{error}");

    release.notify_one();
    first_task.await??;
    scratch.cleanup().await
}

#[tokio::test]
async fn redo_progress_refuses_a_range_widened_while_the_phase_is_running() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_redo_concurrent_widening").await?;
    let chain_id = "redo-concurrent-widening-chain";
    let store = PhaseStore::new(scratch.runner().pool().clone());
    store.initialize_chain(chain_id).await?;
    seed_interpret_redo_presence(scratch.pool(), chain_id, 2).await?;
    for phase in [PhaseName::Ingest, PhaseName::Interpret, PhaseName::Project] {
        mark_completed(
            scratch.pool(),
            chain_id,
            phase,
            phase
                .writes_derived_data()
                .then(|| phase_runner::expected_content_hash(phase)),
        )
        .await?;
        set_phase_extent(scratch.pool(), chain_id, phase, 2).await?;
    }

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let blocking = Arc::new(BlockingPhase {
        name: PhaseName::Project,
        entered: Arc::clone(&entered),
        release: Arc::clone(&release),
    });
    let phase_runner = runner(
        scratch.runner(),
        phase_set_replacing(PhaseName::Project, blocking)?,
        available_capacity(),
        "redo-concurrent-widening-runner",
    )?;
    let configured_chain = chain(chain_id)?;
    let task = tokio::spawn(async move {
        phase_runner
            .redo(
                &configured_chain,
                RedoPhase::Phase(PhaseName::Project),
                BlockRange::new(1, 1).expect("fixed range"),
                CancellationToken::new(),
            )
            .await
    });
    entered.notified().await;

    sqlx::query(
        "UPDATE chain_phase_state
         SET redo_from_block_number = 0,
             redo_to_block_number = 2,
             redo_current_block_number = NULL,
             redo_current_block_hash = NULL,
             redo_target_block_number = NULL,
             redo_target_block_hash = NULL,
             updated_at = now()
         WHERE chain_id = $1 AND phase_name = 'project' AND redo_in_progress",
    )
    .bind(chain_id)
    .execute(scratch.pool())
    .await?;
    release.notify_one();
    let error = task
        .await?
        .expect_err("the batch must not write progress into the widened redo range");
    assert!(
        error
            .to_string()
            .contains("redo attempt superseded; progress not recorded"),
        "{error}"
    );

    let marker: (bool, Option<i64>, Option<i64>) = sqlx::query_as(
        "SELECT redo_in_progress, redo_from_block_number, redo_to_block_number
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'project'",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(marker, (true, Some(0), Some(2)));
    scratch.cleanup().await
}

#[tokio::test]
async fn ingest_cursor_records_the_distinct_source_target() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_cursor_target").await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    let configured_chain = chain("cursor-target-chain")?;
    store
        .update_ingest_cursors(
            configured_chain.sources.as_ref(),
            &PhaseProgress {
                current: Some(BlockMarker::new(1, "cursor-target-block-1")?),
                target: Some(BlockMarker::new(3, "cursor-target-block-3")?),
                ..PhaseProgress::default()
            },
        )
        .await?;

    let cursor: (i64, Option<i64>, Option<i64>) = sqlx::query_as(
        "
        SELECT next_block_number,
               target_block_number,
               last_processed_block_number
        FROM ingest_cursors
        WHERE chain_id = 'cursor-target-chain'
          AND source_key = 'source'
        ",
    )
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(cursor, (2, Some(3), Some(1)));
    scratch.cleanup().await
}

#[tokio::test]
async fn intermediate_ingest_redo_persists_its_loaded_source_boundary() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_redo_loaded_source_boundary").await?;
    let chain_id = "redo-loaded-source-boundary-chain";
    let configured_chain = chain(chain_id)?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    store.initialize_chain(chain_id).await?;
    store
        .ensure_ingest_sources(chain_id, &configured_chain.sources)
        .await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'running', redo_in_progress = true, redo_mode = 'redo',
             redo_previous_phase_status = 'idle',
             redo_from_block_number = 0, redo_to_block_number = 300,
             redo_manifest_authority_fingerprint = (
                 SELECT encode(
                     public.digest(
                         COALESCE(
                             jsonb_agg(
                                 manifest_payload - 'normalizer_version'
                                 ORDER BY namespace, source_family
                             )::text,
                             '[]'
                         ),
                         'sha256'
                     ),
                     'hex'
                 )
                 FROM manifest_versions
                 WHERE chain_id = $1 AND rollout_status = 'active'
             ),
             started_at = now(), finished_at = NULL, updated_at = now()
         WHERE chain_id = $1 AND phase_name = 'ingest'",
    )
    .bind(chain_id)
    .execute(scratch.pool())
    .await?;
    let loaded = BlockMarker::new(255, format!("{chain_id}-loaded-block-255"))?;
    let summary = BlockMarker::new(255, format!("{chain_id}-summary-block-255"))?;
    let target = BlockMarker::new(300, format!("{chain_id}-block-300"))?;
    store
        .record_progress(
            chain_id,
            PhaseName::Ingest,
            &RunMode::Redo(BlockRange::new(0, 300)?),
            Some(RedoAttemptFence {
                generation: 0,
                execution_range: BlockRange::new(0, 300)?,
                resumes_interrupted: false,
            }),
            &PhaseProgress {
                current: Some(summary),
                target: Some(target.clone()),
                source_progress: vec![SourceProgress {
                    source_key: "source".to_owned(),
                    current: Some(loaded.clone()),
                    target: Some(loaded.clone()),
                    redo_loaded_boundary: Some(loaded.clone()),
                }],
                ..PhaseProgress::default()
            },
        )
        .await?;

    let stored: Option<serde_json::Value> = sqlx::query_scalar(
        "SELECT redo_source_boundary_markers
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'ingest'",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        stored,
        Some(json!({
            "source": {"number": loaded.number, "hash": loaded.hash}
        })),
        "the load-derived source boundary must be committed with intermediate redo progress"
    );
    let resume = store
        .phase_resume(
            chain_id,
            PhaseName::Ingest,
            &RunMode::Redo(BlockRange::new(0, 300)?),
        )
        .await?;
    assert_eq!(resume.ingest_cursors[0].redo_loaded_boundary, Some(loaded));
    assert_eq!(resume.target, Some(target));
    scratch.cleanup().await
}

#[tokio::test]
async fn missing_mid_run_ingest_cursor_is_not_recreated_over_durable_data() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_missing_mid_run_cursor").await?;
    let chain_id = "missing-mid-run-cursor-chain";
    let configured_chain = chain(chain_id)?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    store.initialize_chain(chain_id).await?;
    store
        .ensure_ingest_sources(chain_id, &configured_chain.sources)
        .await?;
    assert_eq!(
        store
            .start_phase(chain_id, PhaseName::Ingest, &RunMode::Normal)
            .await?,
        StartDisposition::Started
    );
    seed_lineage(scratch.pool(), chain_id, 1).await?;
    sqlx::query("DELETE FROM ingest_cursors WHERE chain_id = $1 AND source_key = 'source'")
        .bind(chain_id)
        .execute(scratch.pool())
        .await?;

    let marker = BlockMarker::new(1, format!("{chain_id}-block-1"))?;
    let error = store
        .record_ingest_progress(
            chain_id,
            &configured_chain.sources,
            &PhaseProgress {
                current: Some(marker.clone()),
                target: Some(marker),
                ..PhaseProgress::default()
            },
        )
        .await
        .expect_err("a vanished cursor must not be recreated over durable ingest data");
    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert!(error.to_string().contains("durable ingest data"), "{error}");
    let cursor_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM ingest_cursors WHERE chain_id = $1")
            .bind(chain_id)
            .fetch_one(scratch.pool())
            .await?;
    assert_eq!(
        cursor_count, 0,
        "the rejected transaction must stay rolled back"
    );
    let phase_state: (String, Option<i64>, Option<i64>) = sqlx::query_as(
        "SELECT phase_status, current_block_number, target_block_number
         FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'ingest'",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        phase_state,
        ("running".to_owned(), None, None),
        "the folded guard must roll back the production phase-state update with the cursor write"
    );
    scratch.cleanup().await
}

#[tokio::test]
async fn ingest_redo_does_not_rewrite_a_cursor_past_its_range() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_redo_cursor_past_range").await?;
    let chain_id = "redo-cursor-past-range-chain";
    let configured_chain = chain(chain_id)?;
    let block_2 = BlockMarker::new(2, format!("{chain_id}-block-2"))?;
    seed_completed_ingest_cursor(
        &scratch,
        &configured_chain,
        block_2.clone(),
        block_2.clone(),
        block_2,
    )
    .await?;

    let redo_boundary = BlockMarker::new(1, format!("{chain_id}-replacement-block-1"))?;
    seed_alternative_lineage_marker(scratch.pool(), chain_id, &redo_boundary).await?;
    let redo_progress = PhaseProgress {
        current: Some(redo_boundary.clone()),
        target: Some(redo_boundary.clone()),
        source_progress: vec![SourceProgress {
            source_key: "source".to_owned(),
            current: Some(redo_boundary.clone()),
            target: Some(redo_boundary),
            redo_loaded_boundary: None,
        }],
        ..PhaseProgress::default()
    };
    runner(
        scratch.runner(),
        phase_set_replacing(
            PhaseName::Ingest,
            Arc::new(FunctionPhase {
                name: PhaseName::Ingest,
                handler: Arc::new(move |_| Ok(PhaseBatchOutcome::Complete(redo_progress.clone()))),
            }),
        )?,
        available_capacity(),
        "redo-cursor-past-range-runner",
    )?
    .redo(
        &configured_chain,
        RedoPhase::Phase(PhaseName::Ingest),
        BlockRange::new(1, 1)?,
        CancellationToken::new(),
    )
    .await?;

    let cursor: (i64, Option<i64>, Option<i64>, Option<String>) = sqlx::query_as(
        "SELECT next_block_number, target_block_number,
                last_processed_block_number, last_processed_block_hash
         FROM ingest_cursors
         WHERE chain_id = $1 AND source_key = 'source'",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        cursor,
        (3, Some(2), Some(2), Some(format!("{chain_id}-block-2")),),
        "redoing block 1 must not pair its replacement hash with the cursor at block 2"
    );
    scratch.cleanup().await
}

#[tokio::test]
async fn ingest_redo_does_not_reconcile_incomplete_source_progress() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_redo_incomplete_source_cursor").await?;
    let chain_id = "redo-incomplete-source-cursor-chain";
    let configured_chain = chain(chain_id)?;
    let block_1 = BlockMarker::new(1, format!("{chain_id}-block-1"))?;
    let block_2 = BlockMarker::new(2, format!("{chain_id}-block-2"))?;
    seed_completed_ingest_cursor(
        &scratch,
        &configured_chain,
        block_2.clone(),
        block_1.clone(),
        block_2.clone(),
    )
    .await?;

    let unverified_block_1 =
        BlockMarker::new(1, format!("{chain_id}-unverified-replacement-block-1"))?;
    seed_alternative_lineage_marker(scratch.pool(), chain_id, &unverified_block_1).await?;
    let redo_progress = PhaseProgress {
        current: Some(block_2.clone()),
        target: Some(block_2.clone()),
        source_progress: vec![SourceProgress {
            source_key: "source".to_owned(),
            current: Some(unverified_block_1),
            target: Some(block_2),
            redo_loaded_boundary: None,
        }],
        ..PhaseProgress::default()
    };
    runner(
        scratch.runner(),
        phase_set_replacing(
            PhaseName::Ingest,
            Arc::new(FunctionPhase {
                name: PhaseName::Ingest,
                handler: Arc::new(move |_| Ok(PhaseBatchOutcome::Complete(redo_progress.clone()))),
            }),
        )?,
        available_capacity(),
        "redo-incomplete-source-cursor-runner",
    )?
    .redo(
        &configured_chain,
        RedoPhase::Phase(PhaseName::Ingest),
        BlockRange::new(1, 2)?,
        CancellationToken::new(),
    )
    .await?;

    let cursor: (i64, Option<i64>, Option<i64>, Option<String>) = sqlx::query_as(
        "SELECT next_block_number, target_block_number,
                last_processed_block_number, last_processed_block_hash
         FROM ingest_cursors
         WHERE chain_id = $1 AND source_key = 'source'",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(
        cursor,
        (2, Some(2), Some(1), Some(format!("{chain_id}-block-1")),),
        "incomplete redo progress must not replace the cursor's proven boundary hash"
    );
    scratch.cleanup().await
}

async fn seed_completed_ingest_cursor(
    scratch: &ScratchDatabase,
    chain: &ChainConfig,
    summary: BlockMarker,
    source_current: BlockMarker,
    source_target: BlockMarker,
) -> Result<()> {
    let store = PhaseStore::new(scratch.runner().pool().clone());
    store.initialize_chain(&chain.chain_id).await?;
    store
        .ensure_ingest_sources(&chain.chain_id, &chain.sources)
        .await?;
    seed_readable_lineage(scratch.pool(), &chain.chain_id, summary.number).await?;
    store
        .start_phase(&chain.chain_id, PhaseName::Ingest, &RunMode::Normal)
        .await?;
    let progress = PhaseProgress {
        current: Some(summary.clone()),
        target: Some(summary.clone()),
        live_handoff: Some(summary),
        source_progress: vec![SourceProgress {
            source_key: "source".to_owned(),
            current: Some(source_current),
            target: Some(source_target),
            redo_loaded_boundary: None,
        }],
        ..PhaseProgress::default()
    };
    store
        .record_ingest_progress(&chain.chain_id, &chain.sources, &progress)
        .await?;
    complete_phase_with_lock(
        scratch,
        &store,
        &chain.chain_id,
        PhaseName::Ingest,
        &progress,
    )
    .await?;
    Ok(())
}

async fn seed_alternative_lineage_marker(
    pool: &sqlx::PgPool,
    chain_id: &str,
    marker: &BlockMarker,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO chain_lineage (
             chain_id, block_hash, parent_hash, block_number,
             block_timestamp, canonicality_state
         )
         VALUES ($1, $2, $3, $4, to_timestamp($4), 'observed')",
    )
    .bind(chain_id)
    .bind(&marker.hash)
    .bind(format!("{chain_id}-block-0"))
    .bind(marker.number)
    .execute(pool)
    .await?;
    Ok(())
}

#[tokio::test]
async fn ingest_cursors_record_independent_source_progress() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_source_cursors").await?;
    let chain = ChainConfig::new(
        "source-cursors-chain",
        vec![
            SourceConfig::new(
                "source-cursors-chain",
                "bulk",
                "test-bulk",
                SeedBasis::BaseSeam,
                0,
                "http://bulk.invalid",
            )?,
            SourceConfig::new(
                "source-cursors-chain",
                "rpc",
                "test-rpc",
                SeedBasis::NewSignatureRange,
                0,
                "http://rpc.invalid",
            )?,
        ],
        true,
    )?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    store
        .update_ingest_cursors(
            chain.sources.as_ref(),
            &PhaseProgress {
                current: Some(BlockMarker::new(3, "source-cursors-block-3")?),
                target: Some(BlockMarker::new(9, "source-cursors-block-9")?),
                source_progress: vec![
                    SourceProgress {
                        source_key: "bulk".to_owned(),
                        current: Some(BlockMarker::new(1, "source-cursors-block-1")?),
                        target: Some(BlockMarker::new(5, "source-cursors-block-5")?),
                        redo_loaded_boundary: None,
                    },
                    SourceProgress {
                        source_key: "rpc".to_owned(),
                        current: Some(BlockMarker::new(3, "source-cursors-block-3")?),
                        target: Some(BlockMarker::new(9, "source-cursors-block-9")?),
                        redo_loaded_boundary: None,
                    },
                ],
                ..PhaseProgress::default()
            },
        )
        .await?;

    let cursors: Vec<(String, i64, Option<i64>, Option<i64>)> = sqlx::query_as(
        "
        SELECT source_key,
               next_block_number,
               target_block_number,
               last_processed_block_number
        FROM ingest_cursors
        WHERE chain_id = 'source-cursors-chain'
        ORDER BY source_key
        ",
    )
    .fetch_all(scratch.pool())
    .await?;
    assert_eq!(
        cursors,
        vec![
            ("bulk".to_owned(), 2, Some(5), Some(1)),
            ("rpc".to_owned(), 4, Some(9), Some(3)),
        ]
    );
    scratch.cleanup().await
}

#[tokio::test]
async fn changed_ingest_seed_configuration_fails_loudly() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_cursor_seed").await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    let original = SourceConfig::new(
        "cursor-seed-chain",
        "source",
        "test",
        SeedBasis::BaseSeam,
        0,
        "http://source.invalid",
    )?;
    store
        .update_ingest_cursors(&[original], &PhaseProgress::default())
        .await?;
    let changed = SourceConfig::new(
        "cursor-seed-chain",
        "source",
        "test",
        SeedBasis::NewSignatureRange,
        10,
        "http://source.invalid",
    )?;

    let error = store
        .update_ingest_cursors(&[changed], &PhaseProgress::default())
        .await
        .expect_err("a source key cannot silently change its persisted seed");
    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert!(error.to_string().contains("seed configuration"));
    scratch.cleanup().await
}

#[tokio::test]
async fn progress_free_ingest_cursor_rejects_source_kind_change() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_cursor_progress_free_kind").await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    let original = SourceConfig::new(
        "cursor-kind-chain",
        "source",
        "rpc",
        SeedBasis::EthereumHead,
        0,
        "http://source.invalid",
    )?;
    store
        .update_ingest_cursors(&[original], &PhaseProgress::default())
        .await?;
    let changed = SourceConfig::new(
        "cursor-kind-chain",
        "source",
        "drpc",
        SeedBasis::EthereumHead,
        0,
        "http://source.invalid",
    )?;
    let error = store
        .update_ingest_cursors(&[changed], &PhaseProgress::default())
        .await
        .expect_err("a progress-free cursor still carries immutable source provenance");
    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert!(error.to_string().contains("explicit reset"), "{error}");

    let row: (String, i64, Option<i64>) = sqlx::query_as(
        "SELECT source_kind, next_block_number, last_processed_block_number
         FROM ingest_cursors
         WHERE chain_id = 'cursor-kind-chain' AND source_key = 'source'",
    )
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(row, ("rpc".to_owned(), 0, None));
    scratch.cleanup().await
}

#[tokio::test]
async fn interpret_redo_accepts_a_normalized_equivalent_source_kind() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_redo_normalized_source_kind").await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    let chain_id = "redo-normalized-source-kind-chain";
    store.initialize_chain(chain_id).await?;
    mark_completed(scratch.pool(), chain_id, PhaseName::Ingest, None).await?;
    mark_completed(
        scratch.pool(),
        chain_id,
        PhaseName::Interpret,
        Some(phase_runner::INTERPRETER_CONTENT_HASH),
    )
    .await?;
    set_phase_extent(scratch.pool(), chain_id, PhaseName::Interpret, 1).await?;
    seed_interpret_redo_presence(scratch.pool(), chain_id, 1).await?;
    let configured = ChainConfig::new(
        chain_id,
        vec![SourceConfig::new(
            chain_id,
            "source",
            "TEST",
            SeedBasis::EthereumHead,
            0,
            "http://source.invalid",
        )?],
        false,
    )?;

    runner(
        scratch.runner(),
        PhaseSet::loopback(),
        available_capacity(),
        "redo-normalized-source-kind-runner",
    )?
    .redo(
        &configured,
        RedoPhase::Phase(PhaseName::Interpret),
        BlockRange::new(0, 1)?,
        CancellationToken::new(),
    )
    .await?;

    scratch.cleanup().await
}

#[tokio::test]
async fn project_redo_rejects_an_incomplete_intake_source_set_before_its_marker() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_project_redo_source_identity").await?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    let chain_id = "project-redo-source-identity-chain";
    store.initialize_chain(chain_id).await?;
    for phase in [PhaseName::Ingest, PhaseName::Interpret, PhaseName::Project] {
        mark_completed(
            scratch.pool(),
            chain_id,
            phase,
            phase
                .writes_derived_data()
                .then(|| phase_runner::expected_content_hash(phase)),
        )
        .await?;
    }
    set_phase_extent(scratch.pool(), chain_id, PhaseName::Project, 1).await?;
    seed_interpret_redo_presence(scratch.pool(), chain_id, 1).await?;
    let configured = ChainConfig::new(
        chain_id,
        vec![SourceConfig::new(
            chain_id,
            "replacement-source",
            "test",
            SeedBasis::EthereumHead,
            0,
            "http://replacement.invalid",
        )?],
        false,
    )?;

    let error = runner(
        scratch.runner(),
        PhaseSet::loopback(),
        available_capacity(),
        "project-redo-source-identity-runner",
    )?
    .redo(
        &configured,
        RedoPhase::Phase(PhaseName::Project),
        BlockRange::new(0, 1)?,
        CancellationToken::new(),
    )
    .await
    .expect_err("Project redo must reject an incomplete intake source set");
    let redo_in_progress: bool = sqlx::query_scalar(
        "SELECT redo_in_progress FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'project'",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?;

    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert!(
        error.to_string().contains("has no matching cursor"),
        "{error}"
    );
    assert!(!redo_in_progress);
    scratch.cleanup().await
}

#[tokio::test]
async fn ingest_summary_rolls_back_when_cursor_persistence_fails() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_atomic_ingest_progress").await?;
    let chain_id = "atomic-ingest-progress-chain";
    let configured_chain = chain(chain_id)?;
    let store = PhaseStore::new(scratch.runner().pool().clone());
    store.initialize_chain(chain_id).await?;
    store
        .start_phase(chain_id, PhaseName::Ingest, &RunMode::Normal)
        .await?;
    sqlx::raw_sql(
        "
        CREATE FUNCTION reject_atomic_ingest_cursor()
        RETURNS trigger
        LANGUAGE plpgsql
        AS $$
        BEGIN
            RAISE EXCEPTION 'forced cursor persistence failure'
                USING ERRCODE = '23514';
        END
        $$;
        CREATE TRIGGER reject_atomic_ingest_cursor
        BEFORE INSERT OR UPDATE ON ingest_cursors
        FOR EACH ROW
        EXECUTE FUNCTION reject_atomic_ingest_cursor();
        ",
    )
    .execute(scratch.pool())
    .await?;
    let current = BlockMarker::new(1, format!("{chain_id}-block-1"))?;
    let target = BlockMarker::new(3, format!("{chain_id}-block-3"))?;
    let progress = PhaseProgress {
        current: Some(current.clone()),
        target: Some(target.clone()),
        source_progress: vec![SourceProgress {
            source_key: "source".to_owned(),
            current: Some(current),
            target: Some(target),
            redo_loaded_boundary: None,
        }],
        ..PhaseProgress::default()
    };
    store
        .record_ingest_progress(chain_id, &configured_chain.sources, &progress)
        .await
        .expect_err("cursor failure must roll back the ingest summary");

    let position: (Option<i64>, Option<i64>, Option<i64>) = sqlx::query_as(
        "SELECT current_block_number, target_block_number, live_handoff_block_number
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'ingest'",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(position, (None, None, None));
    let cursor_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM ingest_cursors WHERE chain_id = $1")
            .bind(chain_id)
            .fetch_one(scratch.pool())
            .await?;
    assert_eq!(cursor_count, 0);
    scratch.cleanup().await
}

#[tokio::test]
async fn verify_phase_records_its_trust_level() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_verify_level").await?;
    let phases = PhaseName::ALL.map(|name| {
        Arc::new(FunctionPhase {
            name,
            handler: Arc::new(move |_| {
                let progress = match name {
                    PhaseName::Ingest => {
                        let marker = BlockMarker::new(0, "verify-level-block-0")?;
                        PhaseProgress {
                            current: Some(marker.clone()),
                            target: Some(marker.clone()),
                            live_handoff: Some(marker),
                            ..PhaseProgress::default()
                        }
                    }
                    PhaseName::Verify => PhaseProgress {
                        verification_level: Some(VerificationLevel::NodeChecked),
                        ..PhaseProgress::default()
                    },
                    _ => PhaseProgress::default(),
                };
                Ok(PhaseBatchOutcome::Complete(progress))
            }),
        }) as Arc<dyn Phase>
    });
    runner(
        scratch.runner(),
        PhaseSet::new(phases)?,
        available_capacity(),
        "verify-level-runner",
    )?
    .run_chain(&chain("verify-level-chain")?, CancellationToken::new())
    .await?;

    let level: Option<String> = sqlx::query_scalar(
        "
        SELECT verification_level
        FROM chain_phase_state
        WHERE chain_id = 'verify-level-chain'
          AND phase_name = 'verify'
        ",
    )
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(level.as_deref(), Some("node_checked"));
    scratch.cleanup().await
}

#[tokio::test]
async fn verify_phase_cannot_publish_chain_heads() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_verify_heads").await?;
    let chain_id = "verify-heads-chain";
    seed_identified_lineage(scratch.pool(), chain_id, 2).await?;
    let ingest_heads = HeadMarkers {
        latest: BlockMarker::new(1, format!("{chain_id}-block-1"))?,
        safe: None,
        finalized: None,
    };
    let verify_heads = HeadMarkers {
        latest: BlockMarker::new(2, format!("{chain_id}-block-2"))?,
        safe: None,
        finalized: None,
    };
    let phases = PhaseName::ALL.map(|name| {
        let ingest_heads = ingest_heads.clone();
        let verify_heads = verify_heads.clone();
        Arc::new(FunctionPhase {
            name,
            handler: Arc::new(move |_| {
                let progress = match name {
                    PhaseName::Ingest => PhaseProgress {
                        current: Some(ingest_heads.latest.clone()),
                        target: Some(ingest_heads.latest.clone()),
                        live_handoff: Some(ingest_heads.latest.clone()),
                        heads: Some(ingest_heads.clone()),
                        ..PhaseProgress::default()
                    },
                    PhaseName::Verify => PhaseProgress {
                        heads: Some(verify_heads.clone()),
                        verification_level: Some(VerificationLevel::QuickSynced),
                        ..PhaseProgress::default()
                    },
                    _ => PhaseProgress::default(),
                };
                Ok(PhaseBatchOutcome::Complete(progress))
            }),
        }) as Arc<dyn Phase>
    });

    let error = runner(
        scratch.runner(),
        PhaseSet::new(phases)?,
        available_capacity(),
        "verify-heads-runner",
    )?
    .run_chain(&chain(chain_id)?, CancellationToken::new())
    .await
    .expect_err("verify must not have a chain-head write path");
    assert_eq!(error.kind(), ErrorKind::DataIntegrity);
    assert!(error.to_string().contains("cannot publish chain heads"));

    let latest: (i64, String) = sqlx::query_as(
        "
        SELECT latest_block_number, latest_block_hash
        FROM chain_heads
        WHERE chain_id = $1
        ",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(latest, (1, format!("{chain_id}-block-1")));
    scratch.cleanup().await
}

fn runner(
    database: phase_runner::database::RunnerDatabase,
    phases: PhaseSet,
    capacity: CapacityGuard,
    instance_id: &str,
) -> RunnerResult<PhaseRunner> {
    PhaseRunner::new(database, phases, capacity, instance_id, test_timing())
}

async fn complete_phase_with_lock(
    scratch: &ScratchDatabase,
    store: &PhaseStore,
    chain_id: &str,
    phase: PhaseName,
    progress: &PhaseProgress,
) -> RunnerResult<()> {
    let mut phase_lock =
        PhaseLock::acquire(scratch.writer_connect_options(), chain_id, phase).await?;
    let result = store
        .complete_phase_with_lock(&mut phase_lock, chain_id, phase, progress)
        .await;
    let release = phase_lock.release().await;
    match (result, release) {
        (Ok(()), Ok(())) => Ok(()),
        (Ok(()), Err(error)) | (Err(error), Ok(())) => Err(error),
        (Err(error), Err(_release_error)) => Err(error),
    }
}

fn test_timing() -> TimingConfig {
    TimingConfig {
        initial_backoff: Duration::from_millis(1),
        maximum_backoff: Duration::from_millis(4),
        live_poll_interval: Duration::from_millis(1),
    }
}

fn chain(chain_id: &str) -> RunnerResult<ChainConfig> {
    ChainConfig::new(
        chain_id,
        vec![SourceConfig::new(
            chain_id,
            "source",
            "test",
            SeedBasis::EthereumHead,
            0,
            "http://source.invalid",
        )?],
        false,
    )
}

async fn seed_identified_lineage(pool: &sqlx::PgPool, chain_id: &str, through: i64) -> Result<()> {
    let configured_chain = chain(chain_id)?;
    PhaseStore::new(pool.clone())
        .ensure_ingest_sources(chain_id, &configured_chain.sources)
        .await?;
    seed_lineage(pool, chain_id, through).await
}

fn available_capacity() -> CapacityGuard {
    CapacityGuard::new(CapacityConfig::default(), Arc::new(AlwaysAvailable))
}

async fn settle_active_rows_for_removed_chain(scratch: &ScratchDatabase) -> Result<()> {
    let runtime = RuntimeConfig::new(
        "removed-chain-settlement-runner",
        vec![chain("retained-chain")?],
        CapacityConfig::default(),
        test_timing(),
    )?;
    let cancellation = CancellationToken::new();
    cancellation.cancel();
    Arc::new(runner(
        scratch.runner(),
        complete_phase_set(None),
        available_capacity(),
        "removed-chain-settlement-runner",
    )?)
    .run(&runtime, cancellation)
    .await?;
    Ok(())
}

struct NeverAnswers;

impl CapacityProbe for NeverAnswers {
    fn measure<'a>(
        &'a self,
        _pool: &'a sqlx::PgPool,
        _writable_path: &'a std::path::Path,
    ) -> CapacityFuture<'a> {
        Box::pin(std::future::pending())
    }
}

struct AlwaysAvailable;

impl CapacityProbe for AlwaysAvailable {
    fn measure<'a>(
        &'a self,
        _pool: &'a sqlx::PgPool,
        _writable_path: &'a std::path::Path,
    ) -> CapacityFuture<'a> {
        Box::pin(async {
            Ok(CapacityMeasurement {
                database_size_bytes: 0,
                free_disk_bytes: u64::MAX,
            })
        })
    }
}

#[derive(Default)]
struct GatedCapacityProbe {
    calls: AtomicUsize,
    breached: Notify,
    released: AtomicBool,
}

impl CapacityProbe for GatedCapacityProbe {
    fn measure<'a>(
        &'a self,
        _pool: &'a sqlx::PgPool,
        _writable_path: &'a std::path::Path,
    ) -> CapacityFuture<'a> {
        Box::pin(async move {
            if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                self.breached.notify_one();
            }
            let free_disk_bytes = if self.released.load(Ordering::SeqCst) {
                u64::MAX
            } else {
                0
            };
            Ok(CapacityMeasurement {
                database_size_bytes: 0,
                free_disk_bytes,
            })
        })
    }
}

struct FunctionPhase {
    name: PhaseName,
    handler: Arc<dyn Fn(PhaseContext) -> RunnerResult<PhaseBatchOutcome> + Send + Sync>,
}

struct RecordedCompletePhase {
    name: PhaseName,
    heads: Option<HeadMarkers>,
    sequence: Arc<Mutex<Vec<String>>>,
}

impl RecordedCompletePhase {
    fn new(name: PhaseName, heads: Option<HeadMarkers>, sequence: Arc<Mutex<Vec<String>>>) -> Self {
        Self {
            name,
            heads,
            sequence,
        }
    }
}

impl Phase for RecordedCompletePhase {
    fn name(&self) -> PhaseName {
        self.name
    }

    fn run_batch(&self, context: PhaseContext) -> PhaseFuture<'_> {
        self.sequence
            .lock()
            .expect("phase sequence lock")
            .push(format!(
                "{}:{}",
                self.name,
                if context.mode.is_redo() {
                    "redo"
                } else {
                    "normal"
                }
            ));
        let heads = if context.mode.is_redo() {
            context.available_heads.clone().or(self.heads.clone())
        } else {
            self.heads.clone().or(context.available_heads.clone())
        };
        let marker = heads.as_ref().map(|heads| heads.latest.clone());
        let progress = if matches!(self.name, PhaseName::Ingest | PhaseName::Live) {
            PhaseProgress {
                current: marker.clone(),
                target: marker.clone(),
                live_handoff: (self.name == PhaseName::Ingest)
                    .then_some(marker.clone())
                    .flatten(),
                heads,
                source_progress: (self.name == PhaseName::Ingest && context.mode.is_redo())
                    .then(|| SourceProgress {
                        source_key: "source".to_owned(),
                        current: marker.clone(),
                        target: marker.clone(),
                        redo_loaded_boundary: marker,
                    })
                    .into_iter()
                    .collect(),
                ..PhaseProgress::default()
            }
        } else {
            PhaseProgress::default()
        };
        Box::pin(async move { Ok(PhaseBatchOutcome::Complete(progress)) })
    }
}

struct DiscoveryStampInterpretPhase {
    pool: sqlx::PgPool,
    calls: AtomicUsize,
    sequence: Arc<Mutex<Vec<String>>>,
}

struct SecondLevelDiscoveryStampInterpretPhase {
    pool: sqlx::PgPool,
    calls: Arc<AtomicUsize>,
    stamp_limit: usize,
    sequence: Arc<Mutex<Vec<String>>>,
}

struct PostLiveRunawayDiscoveryStampInterpretPhase {
    pool: sqlx::PgPool,
    calls: Arc<AtomicUsize>,
    sequence: Arc<Mutex<Vec<String>>>,
    cancel_on_call: Option<(usize, CancellationToken)>,
}

impl Phase for PostLiveRunawayDiscoveryStampInterpretPhase {
    fn name(&self) -> PhaseName {
        PhaseName::Interpret
    }

    fn run_batch(&self, context: PhaseContext) -> PhaseFuture<'_> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        self.sequence
            .lock()
            .expect("phase sequence lock")
            .push(format!(
                "interpret:{}",
                if context.mode.is_redo() {
                    "redo"
                } else {
                    "normal"
                }
            ));
        let pool = self.pool.clone();
        let cancel_on_call = self.cancel_on_call.clone();
        Box::pin(async move {
            if call > 0 {
                let mut transaction = pool.begin().await.map_err(|error| {
                    RunnerError::data_integrity(format!(
                        "failed to begin post-Live runaway stamp fixture: {error}"
                    ))
                })?;
                bigname_manifests::install_required_ingest(
                    &mut transaction,
                    &context.chain_id,
                    0,
                    bigname_manifests::RequiredIngestCause::DiscoveryWatchAdmission,
                )
                .await
                .map_err(|error| {
                    RunnerError::data_integrity(format!(
                        "failed to install post-Live runaway stamp fixture: {error:#}"
                    ))
                })?;
                transaction.commit().await.map_err(|error| {
                    RunnerError::data_integrity(format!(
                        "failed to commit post-Live runaway stamp fixture: {error}"
                    ))
                })?;
            }
            if let Some((cancel_call, cancellation)) = cancel_on_call
                && call == cancel_call
            {
                cancellation.cancel();
            }
            LoopbackPhase::new(PhaseName::Interpret)
                .run_batch(context)
                .await
        })
    }
}

impl Phase for SecondLevelDiscoveryStampInterpretPhase {
    fn name(&self) -> PhaseName {
        PhaseName::Interpret
    }

    fn run_batch(&self, context: PhaseContext) -> PhaseFuture<'_> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        self.sequence
            .lock()
            .expect("phase sequence lock")
            .push(format!(
                "interpret:{}",
                if context.mode.is_redo() {
                    "redo"
                } else {
                    "normal"
                }
            ));
        let pool = self.pool.clone();
        let stamp_limit = self.stamp_limit;
        Box::pin(async move {
            if call < stamp_limit {
                let mut transaction = pool.begin().await.map_err(|error| {
                    RunnerError::data_integrity(format!(
                        "failed to begin second-level discovery stamp fixture: {error}"
                    ))
                })?;
                bigname_manifests::install_required_ingest(
                    &mut transaction,
                    &context.chain_id,
                    if call == 0 { 1 } else { 0 },
                    bigname_manifests::RequiredIngestCause::DiscoveryWatchAdmission,
                )
                .await
                .map_err(|error| {
                    RunnerError::data_integrity(format!(
                        "failed to install second-level discovery stamp fixture: {error:#}"
                    ))
                })?;
                transaction.commit().await.map_err(|error| {
                    RunnerError::data_integrity(format!(
                        "failed to commit second-level discovery stamp fixture: {error}"
                    ))
                })?;
            }
            LoopbackPhase::new(PhaseName::Interpret)
                .run_batch(context)
                .await
        })
    }
}

impl Phase for DiscoveryStampInterpretPhase {
    fn name(&self) -> PhaseName {
        PhaseName::Interpret
    }

    fn run_batch(&self, context: PhaseContext) -> PhaseFuture<'_> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        self.sequence
            .lock()
            .expect("phase sequence lock")
            .push(format!(
                "interpret:{}",
                if context.mode.is_redo() {
                    "redo"
                } else {
                    "normal"
                }
            ));
        let pool = self.pool.clone();
        Box::pin(async move {
            if call == 1 {
                let mut transaction = pool.begin().await.map_err(|error| {
                    RunnerError::data_integrity(format!(
                        "failed to begin discovery stamp fixture: {error}"
                    ))
                })?;
                bigname_manifests::install_required_ingest(
                    &mut transaction,
                    &context.chain_id,
                    0,
                    bigname_manifests::RequiredIngestCause::DiscoveryWatchAdmission,
                )
                .await
                .map_err(|error| {
                    RunnerError::data_integrity(format!(
                        "failed to install discovery stamp fixture: {error:#}"
                    ))
                })?;
                transaction.commit().await.map_err(|error| {
                    RunnerError::data_integrity(format!(
                        "failed to commit discovery stamp fixture: {error}"
                    ))
                })?;
            }
            LoopbackPhase::new(PhaseName::Interpret)
                .run_batch(context)
                .await
        })
    }
}

struct PendingGuardProjectPhase {
    pool: sqlx::PgPool,
    calls: AtomicUsize,
    repaired: Arc<Notify>,
    sequence: Arc<Mutex<Vec<String>>>,
}

struct GatedVerifyPhase {
    calls: AtomicUsize,
    started: Arc<Notify>,
    release: Arc<Notify>,
    sequence: Arc<Mutex<Vec<String>>>,
}

impl Phase for GatedVerifyPhase {
    fn name(&self) -> PhaseName {
        PhaseName::Verify
    }

    fn run_batch(&self, context: PhaseContext) -> PhaseFuture<'_> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        self.sequence
            .lock()
            .expect("phase sequence lock")
            .push(format!(
                "verify:{}",
                if context.mode.is_redo() {
                    "redo"
                } else {
                    "normal"
                }
            ));
        let started = Arc::clone(&self.started);
        let release = Arc::clone(&self.release);
        Box::pin(async move {
            if call == 0 && !context.mode.is_redo() {
                started.notify_one();
                release.notified().await;
            }
            LoopbackPhase::new(PhaseName::Verify)
                .run_batch(context)
                .await
        })
    }
}

impl Phase for PendingGuardProjectPhase {
    fn name(&self) -> PhaseName {
        PhaseName::Project
    }

    fn run_batch(&self, context: PhaseContext) -> PhaseFuture<'_> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        self.sequence
            .lock()
            .expect("phase sequence lock")
            .push(format!(
                "project:{}",
                if context.mode.is_redo() {
                    "redo"
                } else {
                    "normal"
                }
            ));
        let pool = self.pool.clone();
        Box::pin(async move {
            let pending: bool = sqlx::query_scalar(
                "SELECT redo_in_progress FROM chain_phase_state
                 WHERE chain_id = $1 AND phase_name = 'ingest'",
            )
            .bind(&context.chain_id)
            .fetch_one(&pool)
            .await
            .map_err(|error| {
                RunnerError::data_integrity(format!(
                    "failed to inspect Project prerequisite fixture: {error}"
                ))
            })?;
            if pending {
                return Err(RunnerError::data_integrity(
                    "Project ran before discovery-owned Ingest repair",
                ));
            }
            if call > 0 {
                self.repaired.notify_one();
            }
            LoopbackPhase::new(PhaseName::Project)
                .run_batch(context)
                .await
        })
    }
}

fn assert_subsequence(actual: &[String], expected: &[&str]) {
    let mut next = 0;
    for event in actual {
        if expected.get(next).is_some_and(|expected| event == expected) {
            next += 1;
        }
    }
    assert_eq!(
        next,
        expected.len(),
        "missing phase subsequence in {actual:?}"
    );
}

impl Phase for FunctionPhase {
    fn name(&self) -> PhaseName {
        self.name
    }

    fn run_batch(&self, context: PhaseContext) -> PhaseFuture<'_> {
        let result = (self.handler)(context);
        Box::pin(async move { result })
    }
}

struct RecordingRedoPhase {
    name: PhaseName,
    calls: Arc<Mutex<Vec<(String, PhaseName)>>>,
    fail_chain: Option<String>,
}

impl Phase for RecordingRedoPhase {
    fn name(&self) -> PhaseName {
        self.name
    }

    fn run_batch(&self, context: PhaseContext) -> PhaseFuture<'_> {
        Box::pin(async move {
            self.calls
                .lock()
                .expect("recorded calls lock")
                .push((context.chain_id.clone(), self.name));
            if context.chain_id == "redo-all-completed-chain" {
                let count = context.sources.len();
                assert_eq!(count, (self.name == PhaseName::Verify) as usize + 1);
            }
            if self.fail_chain.as_deref() == Some(context.chain_id.as_str()) {
                return Err(RunnerError::data_integrity(
                    "fixture failed during all-phase interpret redo",
                ));
            }
            LoopbackPhase::new(self.name).run_batch(context).await
        })
    }
}

struct StoppingRedoPhase {
    name: PhaseName,
    calls: Arc<Mutex<Vec<(String, PhaseName)>>>,
    stop_at: (String, PhaseName, CancellationToken),
}

impl Phase for StoppingRedoPhase {
    fn name(&self) -> PhaseName {
        self.name
    }

    fn run_batch(&self, context: PhaseContext) -> PhaseFuture<'_> {
        Box::pin(async move {
            self.calls
                .lock()
                .expect("recorded calls lock")
                .push((context.chain_id.clone(), self.name));
            let (chain_id, phase, cancellation) = &self.stop_at;
            if *chain_id == context.chain_id && *phase == self.name {
                cancellation.cancel();
            }
            LoopbackPhase::new(self.name).run_batch(context).await
        })
    }
}

struct BlockingPhase {
    name: PhaseName,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl Phase for BlockingPhase {
    fn name(&self) -> PhaseName {
        self.name
    }

    fn run_batch(&self, _context: PhaseContext) -> PhaseFuture<'_> {
        Box::pin(async move {
            self.entered.notify_one();
            self.release.notified().await;
            Ok(PhaseBatchOutcome::Complete(PhaseProgress::default()))
        })
    }
}

/// A blocking Ingest batch that completes with a real head, so the settlement
/// that follows it -- head publication, progress -- runs for real.
struct BlockingIngestPhase {
    heads: HeadMarkers,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl Phase for BlockingIngestPhase {
    fn name(&self) -> PhaseName {
        PhaseName::Ingest
    }

    fn run_batch(&self, _context: PhaseContext) -> PhaseFuture<'_> {
        Box::pin(async move {
            self.entered.notify_one();
            self.release.notified().await;
            let marker = Some(self.heads.latest.clone());
            Ok(PhaseBatchOutcome::Complete(PhaseProgress {
                current: marker.clone(),
                target: marker.clone(),
                live_handoff: marker,
                heads: Some(self.heads.clone()),
                ..PhaseProgress::default()
            }))
        })
    }
}

fn phase_set_replacing(name: PhaseName, replacement: Arc<dyn Phase>) -> RunnerResult<PhaseSet> {
    let phases = PhaseName::ALL.map(|phase| {
        if phase == name {
            Arc::clone(&replacement)
        } else {
            Arc::new(FunctionPhase {
                name: phase,
                handler: Arc::new(move |_| {
                    Ok(PhaseBatchOutcome::Complete(PhaseProgress {
                        verification_level: (phase == PhaseName::Verify)
                            .then_some(VerificationLevel::QuickSynced),
                        ..PhaseProgress::default()
                    }))
                }),
            }) as Arc<dyn Phase>
        }
    });
    PhaseSet::new(phases)
}

fn complete_phase_set(ingest_heads: Option<HeadMarkers>) -> PhaseSet {
    let phases = PhaseName::ALL.map(|name| complete_phase(name, ingest_heads.clone()));
    PhaseSet::new(phases).expect("phase names are ordered")
}

fn continuous_complete_phase_set(
    heads: HeadMarkers,
    live_calls: Arc<AtomicUsize>,
) -> RunnerResult<PhaseSet> {
    let live = Arc::new(FunctionPhase {
        name: PhaseName::Live,
        handler: Arc::new(move |context| {
            live_calls.fetch_add(1, Ordering::SeqCst);
            let marker = context
                .available_heads
                .as_ref()
                .map(|heads| heads.latest.clone());
            Ok(PhaseBatchOutcome::Complete(PhaseProgress {
                current: marker.clone(),
                target: marker,
                heads: context.available_heads,
                ..PhaseProgress::default()
            }))
        }),
    });
    PhaseSet::with_ingest_interpret_project_and_live(
        complete_phase(PhaseName::Ingest, Some(heads)),
        complete_phase(PhaseName::Interpret, None),
        complete_phase(PhaseName::Project, None),
        complete_phase(PhaseName::Verify, None),
        live,
    )
}

fn complete_phase(name: PhaseName, heads: Option<HeadMarkers>) -> Arc<dyn Phase> {
    Arc::new(FunctionPhase {
        name,
        handler: Arc::new(move |_| {
            let progress = match name {
                PhaseName::Ingest => {
                    let marker = heads.as_ref().map(|heads| heads.latest.clone());
                    PhaseProgress {
                        current: marker.clone(),
                        target: marker.clone(),
                        live_handoff: marker,
                        heads: heads.clone(),
                        estimated_write_bytes: 0,
                        ..PhaseProgress::default()
                    }
                }
                PhaseName::Verify => PhaseProgress {
                    verification_level: Some(VerificationLevel::QuickSynced),
                    ..PhaseProgress::default()
                },
                _ => PhaseProgress::default(),
            };
            Ok(PhaseBatchOutcome::Complete(progress))
        }),
    })
}

fn routing_phase_set(good_live: Arc<Notify>) -> RunnerResult<PhaseSet> {
    let phases = PhaseName::ALL.map(|name| {
        let good_live = Arc::clone(&good_live);
        Arc::new(FunctionPhase {
            name,
            handler: Arc::new(move |context| {
                if context.chain_id == "bad-chain" && name == PhaseName::Ingest {
                    return Err(RunnerError::data_integrity("bad source count"));
                }
                let marker = BlockMarker {
                    number: 0,
                    hash: format!("{}-block-0", context.chain_id),
                };
                let progress = match name {
                    PhaseName::Ingest => PhaseProgress {
                        current: Some(marker.clone()),
                        target: Some(marker.clone()),
                        live_handoff: Some(marker.clone()),
                        heads: Some(HeadMarkers {
                            latest: marker,
                            safe: None,
                            finalized: None,
                        }),
                        estimated_write_bytes: 0,
                        ..PhaseProgress::default()
                    },
                    PhaseName::Verify => PhaseProgress {
                        verification_level: Some(VerificationLevel::QuickSynced),
                        ..PhaseProgress::default()
                    },
                    _ => PhaseProgress::default(),
                };
                if name == PhaseName::Live {
                    good_live.notify_one();
                    Ok(PhaseBatchOutcome::Idle(progress))
                } else {
                    Ok(PhaseBatchOutcome::Complete(progress))
                }
            }),
        }) as Arc<dyn Phase>
    });
    PhaseSet::new(phases)
}

fn panic_routing_phase_set(
    good_live: Arc<Notify>,
    panic_trigger: Arc<Notify>,
) -> RunnerResult<PhaseSet> {
    let phases = PhaseName::ALL.map(|name| {
        if name == PhaseName::Ingest {
            return Arc::new(PanicAfterGoodLiveIngest {
                panic_trigger: Arc::clone(&panic_trigger),
            }) as Arc<dyn Phase>;
        }
        let good_live = Arc::clone(&good_live);
        let panic_trigger = Arc::clone(&panic_trigger);
        Arc::new(FunctionPhase {
            name,
            handler: Arc::new(move |_| {
                if name == PhaseName::Live {
                    panic_trigger.notify_one();
                    good_live.notify_one();
                    Ok(PhaseBatchOutcome::Idle(PhaseProgress::default()))
                } else if name == PhaseName::Verify {
                    Ok(PhaseBatchOutcome::Complete(PhaseProgress {
                        verification_level: Some(VerificationLevel::QuickSynced),
                        ..PhaseProgress::default()
                    }))
                } else {
                    Ok(PhaseBatchOutcome::Complete(PhaseProgress::default()))
                }
            }),
        }) as Arc<dyn Phase>
    });
    PhaseSet::new(phases)
}

struct PanicAfterGoodLiveIngest {
    panic_trigger: Arc<Notify>,
}

impl Phase for PanicAfterGoodLiveIngest {
    fn name(&self) -> PhaseName {
        PhaseName::Ingest
    }

    fn run_batch(&self, context: PhaseContext) -> PhaseFuture<'_> {
        Box::pin(async move {
            if context.chain_id == "bad-chain" {
                self.panic_trigger.notified().await;
                panic!("bad chain phase panic");
            }
            let marker = BlockMarker::new(0, format!("{}-block-0", context.chain_id))?;
            Ok(PhaseBatchOutcome::Complete(PhaseProgress {
                current: Some(marker.clone()),
                target: Some(marker.clone()),
                live_handoff: Some(marker.clone()),
                heads: Some(HeadMarkers {
                    latest: marker,
                    safe: None,
                    finalized: None,
                }),
                ..PhaseProgress::default()
            }))
        })
    }
}

async fn wait_for_phase_status(
    pool: &sqlx::PgPool,
    chain_id: &str,
    phase: PhaseName,
    expected: &str,
) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let status: Option<String> = sqlx::query_scalar(
                "
                SELECT phase_status
                FROM chain_phase_state
                WHERE chain_id = $1
                  AND phase_name = $2
                ",
            )
            .bind(chain_id)
            .bind(phase.as_str())
            .fetch_optional(pool)
            .await?;
            if status.as_deref() == Some(expected) {
                return Result::<()>::Ok(());
            }
            tokio::task::yield_now().await;
        }
    })
    .await??;
    Ok(())
}

async fn mark_completed(
    pool: &sqlx::PgPool,
    chain_id: &str,
    phase: PhaseName,
    content_hash: Option<&str>,
) -> Result<()> {
    sqlx::query(
        "
        UPDATE chain_phase_state
        SET phase_status = 'completed',
            input_content_hash = $3,
            current_block_number = COALESCE(current_block_number, 100),
            current_block_hash = COALESCE(current_block_hash, 'test-extent-block-100'),
            target_block_number = COALESCE(target_block_number, 100),
            target_block_hash = COALESCE(target_block_hash, 'test-extent-block-100'),
            started_at = now(),
            finished_at = now(),
            updated_at = now()
        WHERE chain_id = $1
          AND phase_name = $2
        ",
    )
    .bind(chain_id)
    .bind(phase.as_str())
    .bind(content_hash)
    .execute(pool)
    .await?;
    Ok(())
}

async fn set_phase_extent(
    pool: &sqlx::PgPool,
    chain_id: &str,
    phase: PhaseName,
    through: i64,
) -> Result<()> {
    sqlx::query(
        "
        UPDATE chain_phase_state
        SET current_block_number = $3,
            current_block_hash = $4,
            target_block_number = $3,
            target_block_hash = $4
        WHERE chain_id = $1
          AND phase_name = $2
        ",
    )
    .bind(chain_id)
    .bind(phase.as_str())
    .bind(through)
    .bind(format!("{chain_id}-block-{through}"))
    .execute(pool)
    .await?;
    Ok(())
}

async fn seed_interpret_redo_presence(
    pool: &sqlx::PgPool,
    chain_id: &str,
    through: i64,
) -> Result<()> {
    seed_readable_lineage(pool, chain_id, through).await?;
    sqlx::query(
        "
        INSERT INTO ingest_cursors (
            chain_id, source_key, source_kind, seed_basis,
            start_block_number, next_block_number, target_block_number,
            last_processed_block_number, last_processed_block_hash
        )
        VALUES ($1, 'source', 'test', 'ethereum_head', 0, $2 + 1, $2, $2, $3)
        ON CONFLICT (chain_id, source_key) DO UPDATE
        SET source_kind = EXCLUDED.source_kind,
            seed_basis = EXCLUDED.seed_basis,
            start_block_number = EXCLUDED.start_block_number,
            next_block_number = EXCLUDED.next_block_number,
            target_block_number = EXCLUDED.target_block_number,
            last_processed_block_number = EXCLUDED.last_processed_block_number,
            last_processed_block_hash = EXCLUDED.last_processed_block_hash
        ",
    )
    .bind(chain_id)
    .bind(through)
    .bind(format!("{chain_id}-block-{through}"))
    .execute(pool)
    .await?;
    Ok(())
}

async fn seed_readable_lineage(pool: &sqlx::PgPool, chain_id: &str, through: i64) -> Result<()> {
    seed_lineage(pool, chain_id, through).await?;
    sqlx::query("UPDATE chain_lineage SET canonicality_state = 'canonical' WHERE chain_id = $1")
        .bind(chain_id)
        .execute(pool)
        .await?;
    Ok(())
}

// A release that changes the interpreter content hash can land while the prior release's Project
// redo is stopped mid-way (`required downstream redo active`). That redo's progress is invalid
// under the new hash, so the Interpret redo that starts the interpreter content-hash rotation
// supersedes it, and the Project redo it stamps then runs under the new hash.
const PRIOR_RELEASE_HASH: &str = "keccak256:prior-release";

#[tokio::test]
async fn a_new_hash_interpret_redo_supersedes_a_prior_hash_project_redo() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_supersede_prior_project").await?;
    let chain_id = "supersede-prior-project";
    seed_hash_epoch(scratch.pool(), chain_id, PRIOR_RELEASE_HASH).await?;
    leave_project_redo_active(scratch.pool(), chain_id, PRIOR_RELEASE_HASH).await?;
    let runner = runner(
        scratch.runner(),
        PhaseSet::loopback(),
        available_capacity(),
        "supersede-prior-project-runner",
    )?;

    runner
        .redo(
            &chain(chain_id)?,
            RedoPhase::Phase(PhaseName::Interpret),
            BlockRange::new(0, 9)?,
            CancellationToken::new(),
        )
        .await?;

    let rows: Vec<(String, String, bool, Option<String>)> = sqlx::query_as(
        "SELECT phase_name, phase_status, redo_in_progress, input_content_hash
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name IN ('interpret', 'project')
         ORDER BY phase_name",
    )
    .bind(chain_id)
    .fetch_all(scratch.pool())
    .await?;
    assert_eq!(
        rows,
        vec![
            (
                "interpret".into(),
                "completed".into(),
                false,
                Some(phase_runner::INTERPRETER_CONTENT_HASH.to_owned())
            ),
            (
                "project".into(),
                "completed".into(),
                false,
                Some(phase_runner::PROJECTION_CONTENT_HASH.to_owned())
            ),
        ],
        "the interpreter content-hash rotation ran Interpret and the stamped Project redo"
    );
    scratch.cleanup().await
}

// A Project redo from this binary's own hash is live work: a new Interpret redo still waits for it.
#[tokio::test]
async fn a_same_hash_active_project_redo_still_blocks_interpret_redo() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_same_hash_project_redo").await?;
    let chain_id = "same-hash-project-redo";
    seed_hash_epoch(
        scratch.pool(),
        chain_id,
        phase_runner::INTERPRETER_CONTENT_HASH,
    )
    .await?;
    sqlx::query(
        "UPDATE chain_phase_state SET input_content_hash = $2
         WHERE chain_id = $1 AND phase_name = 'project'",
    )
    .bind(chain_id)
    .bind(phase_runner::PROJECTION_CONTENT_HASH)
    .execute(scratch.pool())
    .await?;
    leave_project_redo_active(
        scratch.pool(),
        chain_id,
        phase_runner::PROJECTION_CONTENT_HASH,
    )
    .await?;
    let before = active_project_redo(scratch.pool(), chain_id).await?;
    let runner = runner(
        scratch.runner(),
        PhaseSet::loopback(),
        available_capacity(),
        "same-hash-project-redo-runner",
    )?;

    let error = runner
        .redo(
            &chain(chain_id)?,
            RedoPhase::Phase(PhaseName::Interpret),
            BlockRange::new(0, 9)?,
            CancellationToken::new(),
        )
        .await
        .expect_err("a same-hash Project redo keeps blocking Interpret");
    assert_eq!(error.kind(), ErrorKind::InvalidTransition);
    assert!(
        error.to_string().contains("while phase project is running"),
        "{error}"
    );
    assert_eq!(active_project_redo(scratch.pool(), chain_id).await?, before);
    scratch.cleanup().await
}

// A prior-hash Project redo whose writer still holds the Project lock is not superseded: the new
// Interpret redo refuses and changes nothing.
#[tokio::test]
async fn a_prior_hash_project_redo_with_a_live_writer_is_not_superseded() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_supersede_live_writer").await?;
    let chain_id = "supersede-live-writer";
    seed_hash_epoch(scratch.pool(), chain_id, PRIOR_RELEASE_HASH).await?;
    leave_project_redo_active(scratch.pool(), chain_id, PRIOR_RELEASE_HASH).await?;
    let before = active_project_redo(scratch.pool(), chain_id).await?;
    let project_lock = PhaseLock::acquire(
        scratch.writer_connect_options(),
        chain_id,
        PhaseName::Project,
    )
    .await?;
    let runner = runner(
        scratch.runner(),
        PhaseSet::loopback(),
        available_capacity(),
        "supersede-live-writer-runner",
    )?;

    let error = runner
        .redo(
            &chain(chain_id)?,
            RedoPhase::Phase(PhaseName::Interpret),
            BlockRange::new(0, 9)?,
            CancellationToken::new(),
        )
        .await
        .expect_err("a running Project writer keeps its redo");
    project_lock.release().await?;
    assert_eq!(error.kind(), ErrorKind::LockHeld, "{error}");
    assert_eq!(active_project_redo(scratch.pool(), chain_id).await?, before);
    let interpret: (bool, Option<String>) = sqlx::query_as(
        "SELECT redo_in_progress, input_content_hash FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'interpret'",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(interpret, (false, Some(PRIOR_RELEASE_HASH.to_owned())));
    scratch.cleanup().await
}

// The supersede commits with the Interpret redo start or not at all: a new-hash Interpret redo
// refused for its range leaves the prior Project redo exactly as it was.
#[tokio::test]
async fn a_refused_new_hash_interpret_redo_keeps_the_prior_project_redo() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_supersede_refused").await?;
    let chain_id = "supersede-refused";
    seed_hash_epoch(scratch.pool(), chain_id, PRIOR_RELEASE_HASH).await?;
    leave_project_redo_active(scratch.pool(), chain_id, PRIOR_RELEASE_HASH).await?;
    let before = active_project_redo(scratch.pool(), chain_id).await?;
    let runner = runner(
        scratch.runner(),
        PhaseSet::loopback(),
        available_capacity(),
        "supersede-refused-runner",
    )?;

    let error = runner
        .redo(
            &chain(chain_id)?,
            RedoPhase::Phase(PhaseName::Interpret),
            BlockRange::new(0, 1)?,
            CancellationToken::new(),
        )
        .await
        .expect_err("a partial range cannot start an interpreter content-hash rotation");
    assert_eq!(error.kind(), ErrorKind::ContentHashMismatch, "{error}");
    assert!(error.to_string().contains("full range 0..=9"), "{error}");
    assert_eq!(active_project_redo(scratch.pool(), chain_id).await?, before);
    scratch.cleanup().await
}

// A stamped Project redo that never began, or whose stop was recorded, already lets Interpret
// start. It is not superseded, so it needs no Project lock: Interpret runs even while a Project
// runner holds it, and its completion keeps the stamp for the new hash's Project redo.
#[tokio::test]
async fn a_pending_prior_hash_project_stamp_is_left_to_the_interpret_redo() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_supersede_pending").await?;
    let chain_id = "supersede-pending";
    seed_hash_epoch(scratch.pool(), chain_id, PRIOR_RELEASE_HASH).await?;
    leave_project_redo_active(scratch.pool(), chain_id, PRIOR_RELEASE_HASH).await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET last_error = 'required downstream redo: interpret redo completed'
         WHERE chain_id = $1 AND phase_name = 'project'",
    )
    .bind(chain_id)
    .execute(scratch.pool())
    .await?;
    let project_lock = PhaseLock::acquire(
        scratch.writer_connect_options(),
        chain_id,
        PhaseName::Project,
    )
    .await?;
    let runner = runner(
        scratch.runner(),
        PhaseSet::loopback(),
        available_capacity(),
        "supersede-pending-runner",
    )?;

    let error = runner
        .redo(
            &chain(chain_id)?,
            RedoPhase::Phase(PhaseName::Interpret),
            BlockRange::new(0, 9)?,
            CancellationToken::new(),
        )
        .await
        .expect_err("the follow-on Project redo waits for the held lock");
    project_lock.release().await?;
    assert_eq!(error.kind(), ErrorKind::LockHeld, "{error}");
    let rows: Vec<(String, String, bool, Option<String>)> = sqlx::query_as(
        "SELECT phase_name, phase_status, redo_in_progress, input_content_hash
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name IN ('interpret', 'project')
         ORDER BY phase_name",
    )
    .bind(chain_id)
    .fetch_all(scratch.pool())
    .await?;
    assert_eq!(
        rows,
        vec![
            (
                "interpret".into(),
                "completed".into(),
                false,
                Some(phase_runner::INTERPRETER_CONTENT_HASH.to_owned())
            ),
            (
                "project".into(),
                "running".into(),
                true,
                Some(PRIOR_RELEASE_HASH.to_owned())
            ),
        ],
        "Interpret ran under the new hash and the Project stamp is kept"
    );
    scratch.cleanup().await
}

// Project can stand below the Ingest handoff when the release lands (Live advanced Interpret, and
// Project had not caught up). Adopting the new hash needs a Project redo through the handoff, so
// the stamp the new-hash Interpret redo leaves must cover it, or the follow-on Project redo is
// refused for its range. Superseded variant: a killed prior-hash Project redo over 0..=5.
#[tokio::test]
async fn a_superseded_short_project_redo_is_restamped_through_the_ingest_handoff() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_supersede_short").await?;
    let chain_id = "supersede-short";
    leave_short_project_redo(scratch.pool(), chain_id, false).await?;
    let runner = runner(
        scratch.runner(),
        PhaseSet::loopback(),
        available_capacity(),
        "supersede-short-runner",
    )?;

    runner
        .redo(
            &chain(chain_id)?,
            RedoPhase::Phase(PhaseName::Interpret),
            BlockRange::new(0, 9)?,
            CancellationToken::new(),
        )
        .await?;
    assert_new_hash_epoch_completed(scratch.pool(), chain_id).await?;
    scratch.cleanup().await
}

// Pending variant: the prior binary's stamped Project redo over 0..=5 was stopped gracefully, so
// the new Interpret redo widens it rather than superseding it. The widened stamp must reach the
// Ingest handoff too.
#[tokio::test]
async fn a_pending_short_project_stamp_is_widened_through_the_ingest_handoff() -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_pending_short").await?;
    let chain_id = "pending-short";
    leave_short_project_redo(scratch.pool(), chain_id, true).await?;
    let runner = runner(
        scratch.runner(),
        PhaseSet::loopback(),
        available_capacity(),
        "pending-short-runner",
    )?;

    runner
        .redo(
            &chain(chain_id)?,
            RedoPhase::Phase(PhaseName::Interpret),
            BlockRange::new(0, 9)?,
            CancellationToken::new(),
        )
        .await?;
    assert_new_hash_epoch_completed(scratch.pool(), chain_id).await?;
    scratch.cleanup().await
}

/// A chain derived under the prior hash, with Ingest and Interpret through block 9 and Project at
/// block 5 inside a prior-hash Project redo over 0..=5: active (a kill) or pending (a recorded
/// stop).
async fn leave_short_project_redo(
    pool: &sqlx::PgPool,
    chain_id: &str,
    pending: bool,
) -> Result<()> {
    seed_hash_epoch(pool, chain_id, PRIOR_RELEASE_HASH).await?;
    set_phase_extent(pool, chain_id, PhaseName::Project, 5).await?;
    leave_project_redo_active(pool, chain_id, PRIOR_RELEASE_HASH).await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET redo_to_block_number = 5,
             redo_current_block_number = CASE WHEN $2 THEN NULL ELSE 3 END,
             redo_current_block_hash = CASE WHEN $2 THEN NULL ELSE $3 END,
             redo_target_block_number = CASE WHEN $2 THEN NULL ELSE 5 END,
             redo_target_block_hash = CASE WHEN $2 THEN NULL ELSE $4 END,
             last_error = CASE
                 WHEN $2 THEN 'required downstream redo: interpret redo completed'
                 ELSE last_error
             END
         WHERE chain_id = $1 AND phase_name = 'project'",
    )
    .bind(chain_id)
    .bind(pending)
    .bind(format!("{chain_id}-block-3"))
    .bind(format!("{chain_id}-block-5"))
    .execute(pool)
    .await?;
    Ok(())
}

async fn assert_new_hash_epoch_completed(pool: &sqlx::PgPool, chain_id: &str) -> Result<()> {
    let rows: Vec<(String, String, bool, Option<String>)> = sqlx::query_as(
        "SELECT phase_name, phase_status, redo_in_progress, input_content_hash
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name IN ('interpret', 'project')
         ORDER BY phase_name",
    )
    .bind(chain_id)
    .fetch_all(pool)
    .await?;
    assert_eq!(
        rows,
        vec![
            (
                "interpret".into(),
                "completed".into(),
                false,
                Some(phase_runner::INTERPRETER_CONTENT_HASH.to_owned())
            ),
            (
                "project".into(),
                "completed".into(),
                false,
                Some(phase_runner::PROJECTION_CONTENT_HASH.to_owned())
            ),
        ],
        "the interpreter content-hash rotation ran Interpret and the stamped Project redo"
    );
    Ok(())
}

/// Ingest completed through block 9; Interpret and Project completed at block 9 under `hash`.
async fn seed_hash_epoch(pool: &sqlx::PgPool, chain_id: &str, hash: &str) -> Result<()> {
    PhaseStore::new(pool.clone())
        .initialize_chain(chain_id)
        .await?;
    mark_completed(pool, chain_id, PhaseName::Ingest, None).await?;
    mark_completed(pool, chain_id, PhaseName::Interpret, Some(hash)).await?;
    mark_completed(pool, chain_id, PhaseName::Project, Some(hash)).await?;
    set_phase_extent(pool, chain_id, PhaseName::Interpret, 9).await?;
    set_phase_extent(pool, chain_id, PhaseName::Project, 9).await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET live_handoff_block_number = 9, live_handoff_block_hash = $2
         WHERE chain_id = $1 AND phase_name = 'ingest'",
    )
    .bind(chain_id)
    .bind(format!("{chain_id}-block-9"))
    .execute(pool)
    .await?;
    seed_interpret_redo_presence(pool, chain_id, 9).await
}

/// The Project row as a stamped Project redo leaves it when its binary stops mid-way without
/// recording the stop (a kill): active marker, saved progress, attempt generation 74.
async fn leave_project_redo_active(pool: &sqlx::PgPool, chain_id: &str, hash: &str) -> Result<()> {
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'running', redo_in_progress = true, redo_mode = 'redo',
             redo_attempt_generation = 74,
             redo_previous_phase_status = phase_status,
             redo_previous_last_error = last_error,
             redo_previous_started_at = started_at,
             redo_previous_finished_at = finished_at,
             redo_from_block_number = 0, redo_to_block_number = 9,
             redo_current_block_number = 5, redo_current_block_hash = $3,
             redo_target_block_number = 9, redo_target_block_hash = $4,
             input_content_hash = $2,
             last_error = 'required downstream redo active: interpret redo completed',
             started_at = now(), finished_at = NULL
         WHERE chain_id = $1 AND phase_name = 'project'",
    )
    .bind(chain_id)
    .bind(hash)
    .bind(format!("{chain_id}-block-5"))
    .bind(format!("{chain_id}-block-9"))
    .execute(pool)
    .await?;
    Ok(())
}

type ProjectRedoRow = (
    String,
    bool,
    i64,
    Option<i64>,
    Option<i64>,
    Option<String>,
    Option<String>,
);

async fn active_project_redo(pool: &sqlx::PgPool, chain_id: &str) -> Result<ProjectRedoRow> {
    let row: ProjectRedoRow = sqlx::query_as(
        "SELECT phase_status, redo_in_progress, redo_attempt_generation,
                redo_to_block_number, redo_current_block_number, input_content_hash, last_error
         FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'project'",
    )
    .bind(chain_id)
    .fetch_one(pool)
    .await?;
    anyhow::ensure!(row.1 && row.2 == 74, "the Project redo is active: {row:?}");
    Ok(row)
}
