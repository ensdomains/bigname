//! The permanent Project batch publishes through the family loop. These cases retain
//! progress, bounded work, cancellation, retry and redo behavior at the actual runner boundary.
#[allow(dead_code)]
mod support;

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use alloy_primitives::{hex, keccak256};
use anyhow::{Result, ensure};
use phase_runner::{
    INTERPRETER_CONTENT_HASH, PROJECTION_CONTENT_HASH,
    capacity::CapacityGuard,
    config::{CapacityConfig, ChainConfig, SeedBasis, SourceConfig, TimingConfig},
    heads::{BlockMarker, HeadMarkers},
    phase::{
        BlockRange, LoopbackPhase, Phase, PhaseBatchOutcome, PhaseContext, PhaseFuture, PhaseName,
        PhaseResume, PhaseSet, RunMode,
    },
    project_phase::{FamilySettings, ProjectPhase},
    runner::{PhaseRunner, RedoPhase},
    state::PhaseStore,
};
use tokio_util::sync::CancellationToken;

use support::{ScratchDatabase, seed_lineage};

const CHAIN: &str = "families-runner";
const HEAD: i64 = 30;

// A normal batch: the families rebuild to the head in one run, and the batch completes with the
// family marker as its progress.
#[tokio::test]
async fn a_project_batch_advances_the_family_marker_to_the_head() -> Result<()> {
    let scratch = ready("families_batch").await?;
    let head = head_marker(&scratch, HEAD).await?;
    let project = ProjectPhase::new(scratch.pool().clone());

    let outcome = project.run_batch(context(&head, None)).await?;
    let PhaseBatchOutcome::Complete(progress) = outcome else {
        anyhow::bail!("the family batch did not complete: {outcome:?}");
    };
    ensure!(
        progress.current.as_ref() == Some(&head) && progress.target.as_ref() == Some(&head),
        "the progress is the family marker at the head: {progress:?}"
    );
    ensure!(
        marker_row(&scratch).await? == (Some(HEAD), Some(head.hash.clone()), "live".to_owned()),
        "the family marker is live at the head"
    );
    ensure!(
        !project.has_after_progress_work(CHAIN),
        "nothing follows the recorded progress"
    );

    // The next batch follows from the recorded marker in normal mode.
    let next = head_marker(&scratch, HEAD).await?;
    let outcome = project.run_batch(context(&next, Some(&head))).await?;
    ensure!(
        matches!(outcome, PhaseBatchOutcome::Complete(_)),
        "{outcome:?}"
    );
    scratch.cleanup().await
}

// A family rebuild longer than one run's budget: each batch spends its budget and answers
// Continue with the marker it reached, and the next batch resumes the rebuild rather than
// starting it again, until the families reach the head.
#[tokio::test]
async fn a_budgeted_family_batch_continues_the_rebuild_from_its_marker() -> Result<()> {
    let scratch = ready("families_budget").await?;
    let head = head_marker(&scratch, HEAD).await?;
    let project = ProjectPhase::new(scratch.pool().clone()).with_family_settings(FamilySettings {
        max_blocks_per_run: 10,
        ..FamilySettings::default()
    });
    let mut resume: Option<BlockMarker> = None;
    let mut continued = 0;
    loop {
        let outcome = project.run_batch(context(&head, resume.as_ref())).await?;
        let progress = outcome.progress().clone();
        ensure!(progress.target.as_ref() == Some(&head), "{progress:?}");
        resume = progress.current.clone();
        match outcome {
            PhaseBatchOutcome::Continue(_) => {
                continued += 1;
                ensure!(continued < 10, "the rebuild never finished");
                ensure!(
                    marker(&scratch).await? == resume.as_ref().map(|marker| marker.number),
                    "the progress is the family marker"
                );
            }
            PhaseBatchOutcome::Complete(_) => break,
            PhaseBatchOutcome::Idle(_) => anyhow::bail!("a family batch is never idle"),
        }
    }
    ensure!(
        continued >= 2,
        "the rebuild spanned several budgets: {continued}"
    );
    ensure!(resume.as_ref() == Some(&head));
    ensure!(marker(&scratch).await? == Some(HEAD));
    scratch.cleanup().await
}

// The one-shot redo through the runner, with a budget shorter than the redo: the redo's batches
// continue until the families reach the Project row's block, and the redo completes there.
#[tokio::test]
async fn a_one_shot_redo_replays_the_families_to_the_project_block() -> Result<()> {
    let scratch = ready("families_redo").await?;
    let settings = FamilySettings {
        max_blocks_per_run: 10,
        retry_family_failures: false,
        ..FamilySettings::default()
    };
    redo(&scratch, settings).await?;
    ensure!(
        project_state(&scratch).await? == ("completed".into(), Some(HEAD), false),
        "the redo completed at the head"
    );
    ensure!(marker(&scratch).await? == Some(HEAD));
    ensure!(
        repair_completed(&scratch).await?,
        "the repair record completed"
    );
    // A second redo undoes and replays from the live families.
    redo(&scratch, settings).await?;
    ensure!(marker(&scratch).await? == Some(HEAD));
    ensure!(repair_completed(&scratch).await?);
    scratch.cleanup().await
}

// A full-history Project redo stopped part-way through its family rebuild (a graceful stop after
// one batch) and rerun with the same range under the same binary resumes the rebuild from its
// family marker: the reset the first attempt recorded is the only one.
#[tokio::test]
async fn a_stopped_full_history_project_redo_resumes_its_rebuild() -> Result<()> {
    let scratch = ready("families_redo_resume").await?;
    let range = BlockRange::new(0, HEAD)?;
    let reset = stop_after_one_batch(&scratch, range).await?;

    redo_range(&scratch, budgeted(), range).await?;
    ensure!(
        project_state(&scratch).await? == ("completed".into(), Some(HEAD), false),
        "the rerun completed the redo at the head"
    );
    ensure!(marker(&scratch).await? == Some(HEAD));
    ensure!(repair_completed(&scratch).await?);
    let (state, after) = rebuild_record(&scratch).await?;
    ensure!(
        state == "complete" && after == reset,
        "the rerun reset the rebuild again instead of resuming it: reset generation {reset:?} \
         became {after:?}"
    );
    scratch.cleanup().await
}

// A rerun over a different range starts the rebuild again, even though the first attempt left one.
#[tokio::test]
async fn a_project_redo_rerun_over_another_range_rebuilds_from_the_start() -> Result<()> {
    let scratch = ready("families_redo_other_range").await?;
    let reset = stop_after_one_batch(&scratch, BlockRange::new(0, 20)?).await?;

    redo_range(&scratch, budgeted(), BlockRange::new(0, HEAD)?).await?;
    ensure!(project_state(&scratch).await? == ("completed".into(), Some(HEAD), false));
    let (state, after) = rebuild_record(&scratch).await?;
    ensure!(
        state == "complete" && after.is_some() && after != reset,
        "a different range resets: {reset:?} then {after:?}"
    );
    scratch.cleanup().await
}

// A rerun after the Interpret input revision moved (a recompute-flags pass queued behind the
// stopped Project redo) starts the rebuild again: the rebuilt prefix read another input.
#[tokio::test]
async fn a_project_redo_rerun_after_an_interpret_revision_change_rebuilds() -> Result<()> {
    let scratch = ready("families_redo_revision").await?;
    let range = BlockRange::new(0, HEAD)?;
    let reset = stop_after_one_batch(&scratch, range).await?;
    sqlx::query(
        "UPDATE chain_phase_state SET redo_attempt_generation = redo_attempt_generation + 1
         WHERE chain_id = $1 AND phase_name = 'interpret'",
    )
    .bind(CHAIN)
    .execute(scratch.pool())
    .await?;

    redo_range(&scratch, budgeted(), range).await?;
    ensure!(project_state(&scratch).await? == ("completed".into(), Some(HEAD), false));
    let (state, after) = rebuild_record(&scratch).await?;
    ensure!(
        state == "complete" && after.is_some() && after != reset,
        "a changed input revision resets: {reset:?} then {after:?}"
    );
    scratch.cleanup().await
}

fn budgeted() -> FamilySettings {
    FamilySettings {
        max_blocks_per_run: 10,
        retry_family_failures: false,
        ..FamilySettings::default()
    }
}

/// Run the Project redo over `range` and stop it after its first family batch, the way a
/// graceful `docker stop` lands between two batches. Returns the reset generation of the
/// rebuild the stopped attempt left.
async fn stop_after_one_batch(scratch: &ScratchDatabase, range: BlockRange) -> Result<Option<i64>> {
    let stop = CancellationToken::new();
    let project: Arc<dyn Phase> = Arc::new(StopAfterBatches {
        inner: ProjectPhase::new(scratch.pool().clone()).with_family_settings(budgeted()),
        stop: stop.clone(),
        left: AtomicUsize::new(1),
    });
    let stopped = run_redo(scratch, project, range, stop).await?;
    ensure!(
        stopped.is_err(),
        "the stopped redo reports itself incomplete"
    );
    let (status, _, in_redo) = project_state(scratch).await?;
    ensure!(
        status == "running" && in_redo,
        "the stopped redo stays active"
    );
    let reached = marker(scratch).await?;
    ensure!(
        reached.is_some_and(|number| number < range.to),
        "the rebuild stopped part-way: {reached:?}"
    );
    let (state, reset) = rebuild_record(scratch).await?;
    ensure!(
        state == "rebuilding" && reset.is_some(),
        "{state} {reset:?}"
    );
    Ok(reset)
}

/// Project, stopping the redo once `left` batches have run.
struct StopAfterBatches {
    inner: ProjectPhase,
    stop: CancellationToken,
    left: AtomicUsize,
}

impl Phase for StopAfterBatches {
    fn name(&self) -> PhaseName {
        PhaseName::Project
    }

    fn run_batch(&self, context: PhaseContext) -> PhaseFuture<'_> {
        Box::pin(async move {
            let outcome = self.inner.run_batch(context).await;
            if self.left.fetch_sub(1, Ordering::SeqCst) == 1 {
                self.stop.cancel();
            }
            outcome
        })
    }
}

/// The repair record's state and the family generation its rebuild's reset wrote.
async fn rebuild_record(scratch: &ScratchDatabase) -> Result<(String, Option<i64>)> {
    Ok(sqlx::query_as(
        "SELECT state, reset_sequence FROM project_repair_record WHERE chain_id = $1",
    )
    .bind(CHAIN)
    .fetch_one(scratch.pool())
    .await?)
}

async fn redo(scratch: &ScratchDatabase, settings: FamilySettings) -> Result<()> {
    redo_range(scratch, settings, BlockRange::new(0, HEAD)?).await
}

async fn redo_range(
    scratch: &ScratchDatabase,
    settings: FamilySettings,
    range: BlockRange,
) -> Result<()> {
    let project: Arc<dyn Phase> =
        Arc::new(ProjectPhase::new(scratch.pool().clone()).with_family_settings(settings));
    let stop = CancellationToken::new();
    run_redo(scratch, project, range, stop).await??;
    Ok(())
}

/// Run the one-shot Project redo over `range` with `project`, within two minutes; the inner
/// result is the redo command's.
async fn run_redo(
    scratch: &ScratchDatabase,
    project: Arc<dyn Phase>,
    range: BlockRange,
    stop: CancellationToken,
) -> Result<phase_runner::error::RunnerResult<()>> {
    // A failing batch is retried as a transient failure, so the redo is bounded.
    let timed_out = Arc::new(AtomicBool::new(false));
    let deadline = {
        let stop = stop.clone();
        let timed_out = Arc::clone(&timed_out);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(120)).await;
            timed_out.store(true, Ordering::SeqCst);
            stop.cancel();
        })
    };
    let result = PhaseRunner::new(
        scratch.runner(),
        PhaseSet::with_ingest_interpret_and_project(
            Arc::new(LoopbackPhase::new(PhaseName::Ingest)),
            Arc::new(LoopbackPhase::new(PhaseName::Interpret)),
            project,
        )?,
        CapacityGuard::system(CapacityConfig::default()),
        "families-runner",
        TimingConfig {
            initial_backoff: Duration::from_millis(1),
            maximum_backoff: Duration::from_millis(4),
            live_poll_interval: Duration::from_millis(1),
        },
    )?
    .redo(
        &chain_config()?,
        RedoPhase::Phase(PhaseName::Project),
        range,
        stop.clone(),
    )
    .await;
    deadline.abort();
    ensure!(
        !timed_out.load(Ordering::SeqCst),
        "the redo did not finish within two minutes"
    );
    Ok(result)
}

// The swept-name cap's refusal (crates/project/src/families/derived.rs) on the supervised runner.
// Two names are published through block 10, then an ENSv2 root is admitted with no block. The
// next publication would compose both again, above a cap of one: Project refuses it, and the
// runner reports a data-integrity error that is not retried, retry policy or not, so the chain
// stops once instead of retrying. Under the default cap the publication goes through. The
// refusal is the real one, so a change of its wording fails here (TYR-356).
#[tokio::test]
async fn the_sweep_cap_refusal_is_not_retried_under_supervision() -> Result<()> {
    let scratch = ready("families_sweep_cap").await?;
    for label in ["alpha", "beta"] {
        let namehash = format!(
            "0x{:064x}",
            label.len() * 1_000 + usize::from(label.as_bytes()[0])
        );
        sqlx::query(
            "INSERT INTO name_surfaces (logical_name_id, namespace, namehash, labelhashes,
                 normalizer_version, visibility_state, chain_id, block_hash, block_number,
                 canonicality_state)
             VALUES ('ens:' || $1, 'ens', $1, ARRAY[$1], 'fixture', 'active', $2,
                 $2 || '-block-1', 1, 'canonical')",
        )
        .bind(&namehash)
        .bind(CHAIN)
        .execute(scratch.pool())
        .await?;
    }
    let published = head_marker(&scratch, 10).await?;
    let supervised = ProjectPhase::new(scratch.pool().clone());
    supervised.run_batch(context(&published, None)).await?;
    ensure!(marker(&scratch).await? == Some(10));
    let payload = serde_json::json!({
        "manifest_version": 1, "namespace": "ens", "source_family": "ens_v2_root_l1",
        "chain": CHAIN, "rollout_status": "active",
        "contracts": [{"role": "root_registry", "proxy_kind": "none", "start_block": 0,
            "address": "0x00000000000000000000000000000000000000b4"}],
    });
    let manifest_id: i64 = sqlx::query_scalar(
        "INSERT INTO manifest_versions (manifest_version, namespace, source_family, chain_id,
             deployment_label, rollout_status, normalizer_version, file_path, manifest_payload)
         VALUES (1, 'ens', 'ens_v2_root_l1', $1, 'fixture', 'active', 'fixture',
             'fixture/root.toml', $2)
         RETURNING manifest_id",
    )
    .bind(CHAIN)
    .bind(&payload)
    .fetch_one(scratch.pool())
    .await?;
    sqlx::query(
        "INSERT INTO normalized_events (event_identity, namespace, event_kind, source_family,
             manifest_version, source_manifest_id, chain_id, derivation_kind,
             canonicality_state, after_state)
         VALUES ('fixture:root', 'ens', 'SourceManifestUpdated', 'ens_v2_root_l1', 1, $1, $2,
             'manifest_sync', 'finalized',
             jsonb_build_object('rollout_status', 'active', 'manifest_payload', $3::jsonb))",
    )
    .bind(manifest_id)
    .bind(CHAIN)
    .bind(&payload)
    .execute(scratch.pool())
    .await?;
    let head = head_marker(&scratch, HEAD).await?;
    for retry_family_failures in [true, false] {
        let capped =
            ProjectPhase::new(scratch.pool().clone()).with_family_settings(FamilySettings {
                retry_family_failures,
                max_admission_sweep_names: 1,
                ..FamilySettings::default()
            });
        let error = match capped.run_batch(context(&head, Some(&published))).await {
            Ok(outcome) => anyhow::bail!("the sweep above the cap published: {outcome:?}"),
            Err(error) => error,
        };
        let message = error.to_string();
        ensure!(
            error.kind() == phase_runner::error::ErrorKind::DataIntegrity
                && !error.is_retryable()
                && message.contains("above the cap of 1")
                && message.contains("redo the full range of phase project alone"),
            "retry {retry_family_failures}: {:?} retryable {}: {message}",
            error.kind(),
            error.is_retryable()
        );
        ensure!(
            marker(&scratch).await? == Some(10),
            "the refusal published nothing"
        );
    }
    let outcome = supervised
        .run_batch(context(&head, Some(&published)))
        .await?;
    ensure!(
        matches!(outcome, PhaseBatchOutcome::Complete(_)),
        "under the default cap the sweep publishes: {outcome:?}"
    );
    ensure!(marker(&scratch).await? == Some(HEAD));
    scratch.cleanup().await
}

// A record key of about 4,000 bytes, longer than a btree index row may be. PostgreSQL refuses
// the block's write and the transaction rolls back, so every retry would meet the same key at the
// same head. The refusal is PostgreSQL's own, so a change of its wording fails here.
#[tokio::test]
async fn a_record_key_over_the_btree_row_limit_is_not_retried() -> Result<()> {
    let message = refused_record_key("families_long_key", 63).await?;
    ensure!(
        message.contains("error returned from database: index row size ")
            && message.contains(" exceeds btree version 4 maximum "),
        "{message}"
    );
    Ok(())
}

// A record key of about 9,000 bytes, longer than any index row may be, which PostgreSQL refuses
// before the btree limit is checked.
#[tokio::test]
async fn a_record_key_over_the_index_row_limit_is_not_retried() -> Result<()> {
    let message = refused_record_key("families_longer_key", 141).await?;
    ensure!(
        message.contains("error returned from database: index row requires ")
            && message.contains(" bytes, maximum size is 8191"),
        "{message}"
    );
    Ok(())
}

/// Publish through block 10, then file a text record at block 11 whose key is `hashes` keccak
/// hashes in hex, which PostgreSQL cannot compress below either limit. Running Project to the
/// head must fail with a data-integrity error that is not retried, retry policy or not, and leave
/// the family marker on block 10. Returns the error's message.
async fn refused_record_key(prefix: &str, hashes: u64) -> Result<String> {
    let scratch = ready(prefix).await?;
    let published = head_marker(&scratch, 10).await?;
    let supervised = ProjectPhase::new(scratch.pool().clone());
    supervised.run_batch(context(&published, None)).await?;
    ensure!(marker(&scratch).await? == Some(10));
    let key: String = (0..hashes)
        .map(|seed| hex::encode(keccak256(seed.to_be_bytes())))
        .collect();
    let after = serde_json::json!({
        "node": "0x1111111111111111111111111111111111111111111111111111111111111111",
        "resolver": "0x00000000000000000000000000000000000000c1",
        "record_family": "text",
        "record_key": format!("text:{key}"),
        "selector_key": key,
        "source_event": "TextChanged",
    });
    sqlx::query(
        "INSERT INTO normalized_events (event_identity, namespace, event_kind, source_family,
             manifest_version, chain_id, block_number, block_hash, derivation_kind,
             canonicality_state, after_state)
         VALUES ('fixture:long-key', 'ens', 'RecordChanged', 'ens_v1_resolver_l1', 1, $1, 11,
             $1 || '-block-11', 'ens_v1_unwrapped_authority', 'canonical', $2)",
    )
    .bind(CHAIN)
    .bind(&after)
    .execute(scratch.pool())
    .await?;
    let head = head_marker(&scratch, HEAD).await?;
    let mut message = String::new();
    for retry_family_failures in [true, false] {
        let project =
            ProjectPhase::new(scratch.pool().clone()).with_family_settings(FamilySettings {
                retry_family_failures,
                ..FamilySettings::default()
            });
        let error = match project.run_batch(context(&head, Some(&published))).await {
            Ok(outcome) => anyhow::bail!("the oversized key published: {outcome:?}"),
            Err(error) => error,
        };
        message = error.to_string();
        ensure!(
            error.kind() == phase_runner::error::ErrorKind::DataIntegrity && !error.is_retryable(),
            "retry {retry_family_failures}: {:?} retryable {}: {message}",
            error.kind(),
            error.is_retryable()
        );
        ensure!(
            marker(&scratch).await? == Some(10),
            "the refused block published nothing"
        );
    }
    scratch.cleanup().await?;
    Ok(message)
}

const MAINNET: &str = "ethereum-mainnet";
/// The ENSv2 resolver manifest of the node-keyed writes below. Its three digits make the guarded
/// arm identity `{node}|ens_v2_resolver_l1|ens|101` 93 bytes, the longest in use.
const GUARDED_MANIFEST: i64 = 101;
const GUARDED_RESOLVER: &str = "0x00000000000000000000000000000000000000c2";
/// The record-ID resolver manifest. The adapter reads a manifest that declares `Linked` as a
/// record-ID resolver, so the two writes need their own manifests and resolvers.
const RECORD_ID_MANIFEST: i64 = 102;
const RECORD_ID_RESOLVER: &str = "0x00000000000000000000000000000000000000c3";

alloy_sol_types::sol! {
    event TextChanged(bytes32 indexed node, string indexed indexedKey, string key, string value);
    event TextUpdated(uint256 indexed recordId, string indexed keyHash, string key, string value);
}

// A text record key of at most 2,400 bytes as UTF-8 that is longer as JSON text: hex, which
// PostgreSQL cannot compress, with 20 control characters that JSON writes as six bytes each
// (2,500 bytes as JSON text), or with 70 quotes (2,465). Project's undo journal keys each changed
// row by its primary key as JSON text. Under the guarded arm on ethereum-mainnet the node record
// row's journal row carries 246 bytes besides the key, so neither key fits PostgreSQL's 2,704-byte
// btree index row. The schema-v2 adapter skips each key's writes, by node and by record id, and
// Project publishes the block with no record row.
#[tokio::test]
async fn a_record_key_over_the_cap_as_json_text_is_skipped_before_project() -> Result<()> {
    use anyhow::Context as _;

    for (prefix, key) in [
        (
            "families_escaped_controls",
            hex_with(2_375, &six_byte_controls()),
        ),
        ("families_escaped_quotes", hex_with(2_320, &['"'; 70])),
    ] {
        let record_key = format!("text:{key}");
        let lengths = (record_key.len(), json_text_len(&record_key));
        ensure!(
            lengths == (2_400, 2_500) || lengths == (2_395, 2_465),
            "{prefix}: {lengths:?}"
        );
        let (scratch, published) = guarded_resolver_at_block_10(prefix).await?;
        let written = interpret_guarded_text_writes(&scratch, &key).await?;
        let head = head_marker_on(&scratch, MAINNET, HEAD).await?;
        let outcome = ProjectPhase::new(scratch.pool().clone())
            .run_batch(context_on(MAINNET, &head, Some(&published)))
            .await
            .with_context(|| format!("{prefix}: Project publishes the block"))?;
        ensure!(
            matches!(outcome, PhaseBatchOutcome::Complete(_)),
            "{prefix}: {outcome:?}"
        );
        ensure!(written == 0, "{prefix}: Interpret wrote {written} records");
        ensure!(
            guarded_record_rows(&scratch).await? == (0, 0),
            "{prefix}: no record row"
        );
        scratch.cleanup().await?;
    }
    Ok(())
}

// The widest key Interpret admits: 2,400 bytes as JSON text, hex with 50 quotes, 2,350 bytes as
// UTF-8. Interpret writes it by node and by record id through the schema-v2 adapter, and Project
// stores both rows and journals them on ethereum-mainnet, the node record row under the guarded
// arm. That row's journal key is 2,574 bytes, so its index row is 2,648 bytes of PostgreSQL's
// 2,704.
#[tokio::test]
async fn the_widest_record_key_as_json_text_is_stored_and_journalled() -> Result<()> {
    use anyhow::Context as _;

    let key = hex_with(2_295, &['"'; 50]);
    let record_key = format!("text:{key}");
    ensure!((record_key.len(), json_text_len(&record_key)) == (2_350, 2_400));
    let (scratch, published) = guarded_resolver_at_block_10("families_escaped_widest").await?;
    let written = interpret_guarded_text_writes(&scratch, &key).await?;
    ensure!(written == 2, "Interpret wrote {written} records");
    let head = head_marker_on(&scratch, MAINNET, HEAD).await?;
    let outcome = ProjectPhase::new(scratch.pool().clone())
        .run_batch(context_on(MAINNET, &head, Some(&published)))
        .await
        .context("Project stores the widest key")?;
    ensure!(
        matches!(outcome, PhaseBatchOutcome::Complete(_)),
        "{outcome:?}"
    );
    ensure!(marker_on(&scratch, MAINNET).await? == Some(HEAD));

    let stored: (String, i32, i32) = sqlx::query_as(
        "SELECT arm, octet_length(arm_identity), octet_length(record_key)
         FROM project_node_record_value WHERE chain_id = $1 AND resolver_address = $2",
    )
    .bind(MAINNET)
    .bind(GUARDED_RESOLVER)
    .fetch_one(scratch.pool())
    .await?;
    ensure!(stored == ("guarded".to_owned(), 93, 2_350), "{stored:?}");
    let stored: (i32, i32) = sqlx::query_as(
        "SELECT octet_length(record_id), octet_length(record_key)
         FROM project_record_id_value WHERE chain_id = $1 AND resolver_address = $2",
    )
    .bind(MAINNET)
    .bind(RECORD_ID_RESOLVER)
    .fetch_one(scratch.pool())
    .await?;
    ensure!(stored == (78, 2_350), "{stored:?}");
    let journal: Vec<(String, i32)> = sqlx::query_as(
        "SELECT family, octet_length(key) FROM project_family_undo
         WHERE chain_id = $1 AND block_number = 11
           AND (family = 'project_node_record_value' AND strpos(key, $2) > 0
             OR family = 'project_record_id_value' AND strpos(key, $3) > 0)
         ORDER BY family",
    )
    .bind(MAINNET)
    .bind(GUARDED_RESOLVER)
    .bind(RECORD_ID_RESOLVER)
    .fetch_all(scratch.pool())
    .await?;
    ensure!(
        journal
            == vec![
                ("project_node_record_value".to_owned(), 2_574),
                ("project_record_id_value".to_owned(), 2_549),
            ],
        "{journal:?}"
    );
    scratch.cleanup().await
}

// A record key over the cap as JSON text that reaches Project anyway, filed by hand past
// Interpret: the 2,500-byte key above under the guarded arm on ethereum-mainnet. PostgreSQL refuses
// the journal row, and Project stops once with a data-integrity error, retry policy or not.
#[tokio::test]
async fn a_journal_key_over_the_btree_row_limit_is_not_retried() -> Result<()> {
    let key = hex_with(2_375, &six_byte_controls());
    let (scratch, published) = guarded_resolver_at_block_10("families_escaped_journal").await?;
    let node = format!("0x{}", hex::encode(keccak256(b"escaped record key node")));
    let after = serde_json::json!({
        "node": node,
        "resolver": GUARDED_RESOLVER,
        "record_family": "text",
        "record_key": format!("text:{key}"),
        "selector_key": key,
        "source_event": "TextChanged",
        "value": "value",
    });
    sqlx::query(
        "INSERT INTO normalized_events (event_identity, namespace, event_kind, source_family,
             manifest_version, source_manifest_id, chain_id, block_number, block_hash,
             derivation_kind, canonicality_state, after_state)
         VALUES ('fixture:escaped-key', 'ens', 'RecordChanged', 'ens_v2_resolver_l1', 1, $1, $2,
             11, $2 || '-block-11', 'ens_v2_resolver', 'canonical', $3)",
    )
    .bind(GUARDED_MANIFEST)
    .bind(MAINNET)
    .bind(&after)
    .execute(scratch.pool())
    .await?;
    let head = head_marker_on(&scratch, MAINNET, HEAD).await?;
    for retry_family_failures in [true, false] {
        let project =
            ProjectPhase::new(scratch.pool().clone()).with_family_settings(FamilySettings {
                retry_family_failures,
                ..FamilySettings::default()
            });
        let error = match project
            .run_batch(context_on(MAINNET, &head, Some(&published)))
            .await
        {
            Ok(outcome) => anyhow::bail!("the unjournalable key published: {outcome:?}"),
            Err(error) => error,
        };
        let message = error.to_string();
        ensure!(
            error.kind() == phase_runner::error::ErrorKind::DataIntegrity
                && !error.is_retryable()
                && message.contains(" exceeds btree version 4 maximum 2704 ")
                && message.contains("\"project_family_undo_pkey\""),
            "retry {retry_family_failures}: {:?} retryable {}: {message}",
            error.kind(),
            error.is_retryable()
        );
        ensure!(
            marker_on(&scratch, MAINNET).await? == Some(10),
            "the refused block published nothing"
        );
    }
    scratch.cleanup().await
}

/// The bytes `text` takes as a JSON string without its quotes, the form of the journal key.
fn json_text_len(text: &str) -> usize {
    serde_json::to_string(text).map_or(0, |json| json.len() - 2)
}

/// Twenty of the control characters JSON writes as six-byte `\u00xx` escapes, NUL aside.
fn six_byte_controls() -> Vec<char> {
    (0x01_u8..0x20)
        .filter(|byte| !matches!(byte, 0x08..=0x0a | 0x0c | 0x0d))
        .take(20)
        .map(char::from)
        .collect()
}

/// `digits` characters of keccak hashes in hex, which PostgreSQL cannot compress, with each of
/// `inserted` placed before an evenly spaced digit.
fn hex_with(digits: usize, inserted: &[char]) -> String {
    let hashes: String = (0_u64..)
        .map(|seed| hex::encode(keccak256(seed.to_be_bytes())))
        .take(digits.div_ceil(64))
        .collect();
    let step = digits / inserted.len();
    let mut text = String::with_capacity(digits + inserted.len());
    for (index, digit) in hashes[..digits].chars().enumerate() {
        if index % step == 0
            && let Some(character) = inserted.get(index / step)
        {
            text.push(*character);
        }
        text.push(digit);
    }
    text
}

/// Lineage on ethereum-mainnet with the families published through block 10, and the two ENSv2
/// resolver manifests. Returns the database and the published marker.
async fn guarded_resolver_at_block_10(prefix: &str) -> Result<(ScratchDatabase, BlockMarker)> {
    let scratch = ready_on(prefix, MAINNET).await?;
    let published = head_marker_on(&scratch, MAINNET, 10).await?;
    ProjectPhase::new(scratch.pool().clone())
        .run_batch(context_on(MAINNET, &published, None))
        .await?;
    ensure!(marker_on(&scratch, MAINNET).await? == Some(10));
    // The rows serve the foreign key from normalized_events. A chain holds one row per
    // namespace, source family, deployment label and version, and one active row per namespace
    // and source family, so the record-ID manifest takes its own label and is a shadow.
    for (manifest_id, deployment_label, rollout_status) in [
        (GUARDED_MANIFEST, "fixture", "active"),
        (RECORD_ID_MANIFEST, "fixture-record-id", "shadow"),
    ] {
        sqlx::query(
            "INSERT INTO manifest_versions (manifest_id, manifest_version, namespace,
                 source_family, chain_id, deployment_label, rollout_status, normalizer_version,
                 file_path, manifest_payload)
             OVERRIDING SYSTEM VALUE
             VALUES ($1, 1, 'ens', 'ens_v2_resolver_l1', $2, $3, $4, 'fixture',
                 'fixture/resolver-' || $1::text || '.toml', '{\"contracts\":[]}'::jsonb)",
        )
        .bind(manifest_id)
        .bind(MAINNET)
        .bind(deployment_label)
        .bind(rollout_status)
        .execute(scratch.pool())
        .await?;
    }
    Ok((scratch, published))
}

/// Interpret a `TextChanged` of `key` from the guarded resolver and a `TextUpdated` of `key` from
/// the record-ID resolver, both at block 11 of ethereum-mainnet, through the schema-v2 adapter,
/// and file every event it emits as Interpret stores it. Returns how many `RecordChanged` events
/// it filed.
async fn interpret_guarded_text_writes(scratch: &ScratchDatabase, key: &str) -> Result<usize> {
    use alloy_sol_types::SolEvent as _;
    use bigname_adapters::schema_v2::{
        AddressAdmissionInput, BatchInput, ManifestInput, RawBlockInput, RawLogInput,
    };

    let manifest = |manifest_id: i64, events: serde_json::Value| ManifestInput {
        manifest_id,
        manifest_version: 1,
        namespace: "ens".to_owned(),
        source_family: "ens_v2_resolver_l1".to_owned(),
        chain_id: MAINNET.to_owned(),
        deployment_label: "fixture".to_owned(),
        normalizer_version: "ensip15@ens-normalize-0.1.1".to_owned(),
        payload_json: serde_json::json!({ "abi": { "events": events } }).to_string(),
    };
    let admission = |manifest_id: i64, address: &str| AddressAdmissionInput {
        address: address.to_owned(),
        contract_instance_id: uuid::Uuid::from_u128(u128::try_from(manifest_id).unwrap_or(0)),
        source_manifest_id: Some(manifest_id),
        role: Some("resolver".to_owned()),
        discovery_edge_kind: None,
        discovery_from_contract_instance_id: None,
        discovery_observation_key: None,
        active_from_block: Some(0),
        active_to_block: None,
    };
    let node_events = serde_json::json!([{
        "name": "TextChanged",
        "fragment": "event TextChanged(bytes32 indexed node, string indexed indexedKey, string key, string value)",
        "emitter_roles": ["resolver"],
        "normalized_events": ["RecordChanged"],
    }]);
    let record_id_events = serde_json::json!([
        {
            "name": "Linked",
            "fragment": "event Linked(uint256 indexed recordId, bytes32 indexed node, bytes name)",
            "emitter_roles": ["resolver"],
            "normalized_events": ["ResolverRecordLinked", "PreimageObserved"],
        },
        {
            "name": "TextUpdated",
            "fragment": "event TextUpdated(uint256 indexed recordId, string indexed keyHash, string key, string value)",
            "emitter_roles": ["resolver"],
            "normalized_events": ["RecordChanged"],
        },
    ]);
    let logs = [
        (
            GUARDED_RESOLVER,
            TextChanged {
                node: keccak256(b"escaped record key node"),
                indexedKey: keccak256(key.as_bytes()),
                key: key.to_owned(),
                value: "value".to_owned(),
            }
            .encode_log_data(),
        ),
        (
            RECORD_ID_RESOLVER,
            TextUpdated {
                recordId: alloy_primitives::U256::MAX,
                keyHash: keccak256(key.as_bytes()),
                key: key.to_owned(),
                value: "value".to_owned(),
            }
            .encode_log_data(),
        ),
    ];
    let block_hash = format!("{MAINNET}-block-11");
    let block_timestamp = sqlx::types::time::OffsetDateTime::from_unix_timestamp(11)?;
    let output = bigname_adapters::interpret_schema_v2_batch(BatchInput {
        chain_id: MAINNET.to_owned(),
        manifests: vec![
            manifest(GUARDED_MANIFEST, node_events),
            manifest(RECORD_ID_MANIFEST, record_id_events),
        ],
        discovery_rules: Vec::new(),
        admissions: vec![
            admission(GUARDED_MANIFEST, GUARDED_RESOLVER),
            admission(RECORD_ID_MANIFEST, RECORD_ID_RESOLVER),
        ],
        prior_events: Vec::new(),
        blocks: vec![RawBlockInput {
            chain_id: MAINNET.to_owned(),
            block_hash: block_hash.clone(),
            block_number: 11,
            block_timestamp,
            canonicality_state: "canonical".to_owned(),
        }],
        raw_logs: logs
            .into_iter()
            .zip(0_i64..)
            .map(|((emitter, log), log_index)| RawLogInput {
                chain_id: MAINNET.to_owned(),
                block_hash: block_hash.clone(),
                block_number: 11,
                block_timestamp,
                canonicality_state: "canonical".to_owned(),
                transaction_hash: format!("{MAINNET}-transaction-11"),
                transaction_index: 0,
                log_index,
                emitting_address: emitter.to_owned(),
                topics: log
                    .topics()
                    .iter()
                    .map(|topic| format!("{topic:#x}"))
                    .collect(),
                data: log.data.to_vec(),
            })
            .collect(),
    })?;
    for event in &output.normalized_events {
        sqlx::query(
            "INSERT INTO normalized_events (event_identity, namespace, logical_name_id,
                 event_kind, source_family, manifest_version, source_manifest_id, chain_id,
                 block_number, block_hash, derivation_kind, canonicality_state, after_state)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, 'canonical', $12)",
        )
        .bind(&event.event_identity)
        .bind(&event.namespace)
        .bind(&event.logical_name_id)
        .bind(&event.event_kind)
        .bind(&event.source_family)
        .bind(event.manifest_version)
        .bind(event.source_manifest_id)
        .bind(&event.chain_id)
        .bind(event.block_number)
        .bind(&event.block_hash)
        .bind(&event.derivation_kind)
        .bind(&event.after_state)
        .execute(scratch.pool())
        .await?;
    }
    Ok(output
        .normalized_events
        .iter()
        .filter(|event| event.event_kind == "RecordChanged")
        .count())
}

/// The guarded resolver's node record rows and the record-ID resolver's rows on ethereum-mainnet.
async fn guarded_record_rows(scratch: &ScratchDatabase) -> Result<(i64, i64)> {
    Ok(sqlx::query_as(
        "SELECT (SELECT count(*) FROM project_node_record_value
                 WHERE chain_id = $1 AND resolver_address = $2),
                (SELECT count(*) FROM project_record_id_value
                 WHERE chain_id = $1 AND resolver_address = $3)",
    )
    .bind(MAINNET)
    .bind(GUARDED_RESOLVER)
    .bind(RECORD_ID_RESOLVER)
    .fetch_one(scratch.pool())
    .await?)
}

// The runner also matches PostgreSQL's refusal of a NUL in a text value. No Project write binds a
// string as text, so this binds one directly to pin the wording a real server uses.
#[tokio::test]
async fn postgresql_words_a_nul_in_text_as_the_runner_matches() -> Result<()> {
    const NUL_IN_TEXT: &str =
        "error returned from database: invalid byte sequence for encoding \"UTF8\": 0x00";
    let scratch = ScratchDatabase::create("families_nul_text").await?;
    let Err(error) = sqlx::query("SELECT $1::text")
        .bind("a\0b")
        .execute(scratch.pool())
        .await
    else {
        anyhow::bail!("PostgreSQL accepted a NUL in text");
    };
    let error = bigname_project::ProjectError::database("failed to write rows", error);
    let message = error.to_string();
    ensure!(message.ends_with(NUL_IN_TEXT), "{message}");
    scratch.cleanup().await
}

// The runner also matches PostgreSQL's refusal of a NUL in a jsonb value. Hydration reads that
// return a NUL are failed reads and never reach a write, so this binds one directly to pin the
// wording a real server uses.
#[tokio::test]
async fn postgresql_words_a_nul_in_jsonb_as_the_runner_matches() -> Result<()> {
    const NUL_IN_JSONB: &str = "error returned from database: unsupported Unicode escape sequence";
    let scratch = ScratchDatabase::create("families_nul_jsonb").await?;
    let Err(error) = sqlx::query("SELECT $1::text::jsonb")
        .bind("\"a\\u0000b\"")
        .execute(scratch.pool())
        .await
    else {
        anyhow::bail!("PostgreSQL accepted a NUL in jsonb");
    };
    let error = bigname_project::ProjectError::database("failed to write rows", error);
    let message = error.to_string();
    ensure!(message.ends_with(NUL_IN_JSONB), "{message}");
    scratch.cleanup().await
}

fn context(head: &BlockMarker, resume: Option<&BlockMarker>) -> PhaseContext {
    context_on(CHAIN, head, resume)
}

fn context_on(chain: &str, head: &BlockMarker, resume: Option<&BlockMarker>) -> PhaseContext {
    PhaseContext {
        chain_id: chain.to_owned(),
        phase: PhaseName::Project,
        mode: RunMode::Normal,
        redo_attempt: None,
        sources: Vec::new().into(),
        available_heads: Some(HeadMarkers {
            latest: head.clone(),
            safe: None,
            finalized: None,
        }),
        live_handoff: None,
        resume: PhaseResume {
            current: resume.cloned(),
            ..PhaseResume::default()
        },
    }
}

async fn head_marker(scratch: &ScratchDatabase, number: i64) -> Result<BlockMarker> {
    head_marker_on(scratch, CHAIN, number).await
}

async fn head_marker_on(
    scratch: &ScratchDatabase,
    chain: &str,
    number: i64,
) -> Result<BlockMarker> {
    let hash: String = sqlx::query_scalar(
        "SELECT block_hash FROM chain_lineage WHERE chain_id = $1 AND block_number = $2",
    )
    .bind(chain)
    .bind(number)
    .fetch_one(scratch.pool())
    .await?;
    Ok(BlockMarker::new(number, hash)?)
}

async fn repair_completed(scratch: &ScratchDatabase) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS (
             SELECT 1 FROM project_repair_record record
             JOIN chain_phase_state project
               ON project.chain_id = record.chain_id AND project.phase_name = 'project'
             JOIN project_family_marker marker ON marker.chain_id = record.chain_id
             WHERE record.chain_id = $1 AND record.state = 'complete'
               AND record.attempt = project.redo_attempt_generation
               AND record.completed_sequence = marker.sequence
               AND marker.current_block_number = project.current_block_number
               AND marker.current_block_hash = project.current_block_hash)",
    )
    .bind(CHAIN)
    .fetch_one(scratch.pool())
    .await?)
}

async fn marker_row(scratch: &ScratchDatabase) -> Result<(Option<i64>, Option<String>, String)> {
    Ok(sqlx::query_as(
        "SELECT current_block_number, current_block_hash, state
         FROM project_family_marker WHERE chain_id = $1",
    )
    .bind(CHAIN)
    .fetch_one(scratch.pool())
    .await?)
}

async fn marker(scratch: &ScratchDatabase) -> Result<Option<i64>> {
    marker_on(scratch, CHAIN).await
}

async fn marker_on(scratch: &ScratchDatabase, chain: &str) -> Result<Option<i64>> {
    Ok(sqlx::query_scalar(
        "SELECT current_block_number FROM project_family_marker WHERE chain_id = $1",
    )
    .bind(chain)
    .fetch_optional(scratch.pool())
    .await?
    .flatten())
}

async fn project_state(scratch: &ScratchDatabase) -> Result<(String, Option<i64>, bool)> {
    Ok(sqlx::query_as(
        "SELECT phase_status, current_block_number, redo_in_progress
         FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'project'",
    )
    .bind(CHAIN)
    .fetch_one(scratch.pool())
    .await?)
}

async fn ready(prefix: &str) -> Result<ScratchDatabase> {
    ready_on(prefix, CHAIN).await
}

/// Lineage, the other phases complete through the head, Project at the head, and one event per
/// block so a family rebuild has thirty blocks of work.
async fn ready_on(prefix: &str, chain: &str) -> Result<ScratchDatabase> {
    let scratch = ScratchDatabase::create(prefix).await?;
    seed_lineage(scratch.pool(), chain, HEAD).await?;
    sqlx::query("UPDATE chain_lineage SET canonicality_state = 'canonical' WHERE chain_id = $1")
        .bind(chain)
        .execute(scratch.pool())
        .await?;
    PhaseStore::new(scratch.pool().clone())
        .initialize_chain(chain)
        .await?;
    let hash = format!("{chain}-block-{HEAD}");
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'completed',
             current_block_number = $2, current_block_hash = $3,
             target_block_number = $2, target_block_hash = $3,
             live_handoff_block_number = CASE WHEN phase_name = 'ingest' THEN $2 END,
             live_handoff_block_hash = CASE WHEN phase_name = 'ingest' THEN $3 END,
             input_content_hash = CASE phase_name WHEN 'project' THEN $5
                 WHEN 'interpret' THEN $4 END,
             started_at = now(), finished_at = now()
         WHERE chain_id = $1 AND phase_name IN ('ingest', 'interpret', 'project')",
    )
    .bind(chain)
    .bind(HEAD)
    .bind(&hash)
    .bind(INTERPRETER_CONTENT_HASH)
    .bind(PROJECTION_CONTENT_HASH)
    .execute(scratch.pool())
    .await?;
    sqlx::query(
        "INSERT INTO ingest_cursors (
             chain_id, source_key, source_kind, seed_basis, start_block_number,
             next_block_number, target_block_number, last_processed_block_number,
             last_processed_block_hash
         ) VALUES ($1, 'source', 'test', 'new_signature_range', 0, $2, $3, $3, $4)",
    )
    .bind(chain)
    .bind(HEAD + 1)
    .bind(HEAD)
    .bind(hash)
    .execute(scratch.pool())
    .await?;
    sqlx::query(
        "INSERT INTO normalized_events (event_identity, namespace, event_kind, source_family,
             manifest_version, chain_id, block_number, block_hash, derivation_kind,
             canonicality_state, after_state)
         SELECT 'budget:' || block, 'ens', 'PreimageObserved', 'budget_probe', 1, $1, block,
                $1 || '-block-' || block, 'ens_v2_registry_resource_surface', 'canonical', '{}'
         FROM generate_series(1, $2) block",
    )
    .bind(chain)
    .bind(HEAD)
    .execute(scratch.pool())
    .await?;
    Ok(scratch)
}

fn chain_config() -> phase_runner::error::RunnerResult<ChainConfig> {
    ChainConfig::new(
        CHAIN,
        vec![SourceConfig::new(
            CHAIN,
            "source",
            "test",
            SeedBasis::NewSignatureRange,
            0,
            "http://source.invalid",
        )?],
        false,
    )
}
