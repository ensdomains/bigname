//! A rewind that would leave an unfinished Interpret redo ending above the readable head. Live
//! brings that end back only for required work that no writer was stopped in the middle of, so
//! every other Interpret redo has to finish before the rewind.
use super::*;

const HEAD: i64 = 3;

async fn ready(label: &str) -> Result<(ScratchDatabase, RpcFixture, String)> {
    let scratch = ScratchDatabase::create(label).await?;
    let chain = label.replace('_', "-");
    seed_branch(scratch.pool(), &chain, 1, HEAD, None).await?;
    publish(scratch.pool(), &chain, 1, HEAD, 0, 0).await?;
    seed_completed_spine(scratch.pool(), &chain, HEAD, &block_hash(1, HEAD)).await?;
    seed_empty_watch_manifest(scratch.pool(), &chain).await?;
    let fixture = RpcFixture::spawn(1, HEAD).await?;
    Ok((scratch, fixture, chain))
}

async fn rewind(
    scratch: &ScratchDatabase,
    chain: &str,
    ancestor: i64,
) -> phase_runner::error::RunnerResult<()> {
    let ancestor = BlockMarker::new(ancestor, block_hash(1, ancestor))?;
    rewind_to_ancestor(&scratch.runner(), chain, ancestor)
        .await
        .map(|_| ())
}

/// The rewind, an Ingest redo and a supervisor start all stop at the Interpret redo and name one
/// command, which finishes it.
async fn refused_until_finished(
    scratch: &ScratchDatabase,
    chain: &str,
    configured: &ChainConfig,
    ancestor: i64,
    (selection, range): (RedoPhase, BlockRange),
    (command, caution): (&str, &str),
    token: Option<&str>,
) -> Result<()> {
    let before = rewind_snapshot(scratch.pool(), chain).await?;
    let refused = rewind(scratch, chain, ancestor)
        .await
        .expect_err("the rewind must not leave the Interpret redo ending above the head");
    assert_eq!(refused.kind(), ErrorKind::DataIntegrity);
    let refused = refused.to_string();
    assert!(!refused.contains("let the runner complete"), "{refused}");
    let blocked = loopback_runner(scratch, "ingest-beside-the-interpret-redo")?
        .redo(
            configured,
            RedoPhase::Phase(PhaseName::Ingest),
            BlockRange::new(0, HEAD)?,
            CancellationToken::new(),
        )
        .await
        .expect_err("the unfinished Interpret redo refuses an Ingest redo")
        .to_string();
    assert_eq!(rewind_snapshot(scratch.pool(), chain).await?, before);
    let stopped = supervised_run_recovers(scratch, chain, configured)
        .await
        .expect_err("the supervisor stops at the operator's redo");
    for refusal in [refused, blocked, format!("{stopped:#}")] {
        assert!(refusal.contains(command), "{refusal}");
        assert!(refusal.contains(caution), "{refusal}");
    }

    let mut runner = loopback_runner(scratch, "rewind-after-finished-redo")?;
    if let Some(token) = token {
        runner = runner.with_watch_set_coverage_attestation(chain, token);
    }
    runner
        .redo(configured, selection, range, CancellationToken::new())
        .await
        .context("the reported command must finish the redo")?;
    rewind(scratch, chain, ancestor).await?;
    Ok(())
}

/// The next supervised run refills the rewound suffix and derives it again.
async fn supervised_run_recovers(
    scratch: &ScratchDatabase,
    chain: &str,
    configured: &ChainConfig,
) -> Result<()> {
    let engine = Arc::new(Engine::new(scratch.pool().clone()));
    let runner = production_runner(scratch, engine, chain)?;
    let stop = CancellationToken::new();
    let (run_stop, run_chain) = (stop.clone(), configured.clone());
    let mut task = tokio::spawn(async move { runner.run_chain(&run_chain, run_stop).await });
    wait_for_rederived_or_runner_stop(scratch.pool(), chain, HEAD, &block_hash(1, HEAD), &mut task)
        .await?;
    stop.cancel();
    task.await??;
    Ok(())
}

/// Rewinds, then lets a supervised run refill the suffix and reach the required redo.
async fn interrupt_required_redo(
    scratch: &ScratchDatabase,
    chain: &str,
    configured: &ChainConfig,
    interpret: Arc<dyn Phase>,
) -> Result<std::result::Result<phase_runner::error::RunnerResult<()>, tokio::task::JoinError>> {
    rewind(scratch, chain, 2).await?;
    let database = scratch.separate_runner().await?;
    let engine = Arc::new(Engine::new(database.pool().clone()));
    let phases = PhaseSet::with_ingest_interpret_project_and_live(
        Arc::new(IngestPhase::with_engine(Arc::clone(&engine))),
        interpret,
        Arc::new(LoopbackPhase::new(PhaseName::Project)),
        Arc::new(LoopbackPhase::new(PhaseName::Verify)),
        Arc::new(LivePhase::with_engine(engine)),
    )?;
    let runner = PhaseRunner::new(
        database,
        phases,
        CapacityGuard::system(CapacityConfig::default()),
        "rewind-interrupted-required-redo",
        fast_timing(),
    )?;
    let run_chain = configured.clone();
    let ended =
        tokio::spawn(async move { runner.run_chain(&run_chain, CancellationToken::new()).await })
            .await;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0::bigint))")
        .bind(format!("phase-runner:{chain}:interpret"))
        .execute(scratch.pool())
        .await?;
    Ok(ended)
}

/// Runs a redo in a process that dies in Interpret.
async fn kill_in_interpret(
    scratch: &ScratchDatabase,
    configured: &ChainConfig,
    (selection, range): (RedoPhase, BlockRange),
) -> Result<()> {
    let phases = PhaseSet::with_ingest_interpret_project_and_live(
        Arc::new(LoopbackPhase::new(PhaseName::Ingest)),
        Arc::new(PanickingInterpretPhase),
        Arc::new(LoopbackPhase::new(PhaseName::Project)),
        Arc::new(LoopbackPhase::new(PhaseName::Verify)),
        Arc::new(LoopbackPhase::new(PhaseName::Live)),
    )?;
    let runner = PhaseRunner::new(
        scratch.separate_runner().await?,
        phases,
        CapacityGuard::system(CapacityConfig::default()),
        "killed",
        fast_timing(),
    )?;
    let configured = configured.clone();
    tokio::spawn(async move {
        runner
            .redo(&configured, selection, range, CancellationToken::new())
            .await
    })
    .await
    .expect_err("the fixture must die inside the redo");
    Ok(())
}

/// Only a redo of the whole ingested range adopts another interpreter content hash.
#[tokio::test]
async fn rewind_waits_for_an_interrupted_operator_interpret_redo() -> Result<()> {
    for (label, another_binary, from, command) in [
        (
            "rewind_operator_interpret_redo",
            false,
            1,
            "--phase interpret --from-block 1 --to-block 3",
        ),
        (
            "rewind_interpret_redo_of_another_binary",
            true,
            0,
            "--phase interpret --from-block 0 --to-block 3",
        ),
    ] {
        let (scratch, fixture, chain) = ready(label).await?;
        let configured = live_chain(&chain, &fixture.endpoint)?;
        let interpret = RedoPhase::Phase(PhaseName::Interpret);
        runner_with_interpret_phase(&scratch, "operator", Arc::new(FailingInterpretPhase))?
            .redo(
                &configured,
                interpret,
                BlockRange::new(1, HEAD)?,
                CancellationToken::new(),
            )
            .await
            .expect_err("the fixture must leave the redo unfinished");
        if another_binary {
            sqlx::query(
                "UPDATE chain_phase_state SET input_content_hash = 'another-binary'
                 WHERE chain_id = $1 AND phase_name = 'interpret'",
            )
            .bind(&chain)
            .execute(scratch.pool())
            .await?;
        }

        refused_until_finished(
            &scratch,
            &chain,
            &configured,
            1,
            (interpret, BlockRange::new(from, HEAD)?),
            (command, ""),
            None,
        )
        .await?;
        supervised_run_recovers(&scratch, &chain, &configured).await?;
        fixture.server.abort();
        scratch.cleanup().await?;
    }
    Ok(())
}

/// What a manifest sync leaves on the phases that have derived something.
async fn record_marker(scratch: &ScratchDatabase, chain: &str, token: &str) -> Result<()> {
    sqlx::query(
        "UPDATE chain_phase_state SET input_content_hash = $2
         WHERE chain_id = $1 AND phase_name IN ('interpret', 'project')
           AND input_content_hash IS NOT NULL",
    )
    .bind(chain)
    .bind(manifest_authority_marker(token))
    .execute(scratch.pool())
    .await?;
    Ok(())
}

/// The runner takes the token of a recorded marker, or else the one the redo was begun with.
#[tokio::test]
async fn rewind_names_the_token_that_an_interrupted_interpret_redo_needs() -> Result<()> {
    for (label, begun_with, recorded_since) in [
        ("rewind_audited", Some("first-token"), None),
        (
            "rewind_audited_twice",
            Some("first-token"),
            Some("later-token"),
        ),
        ("rewind_audited_since", None, Some("later-token")),
    ] {
        let (scratch, fixture, chain) = ready(label).await?;
        let configured = live_chain(&chain, &fixture.endpoint)?;
        let redo = (
            RedoPhase::Phase(PhaseName::Interpret),
            BlockRange::new(0, HEAD)?,
        );
        let mut runner =
            runner_with_interpret_phase(&scratch, "audited", Arc::new(FailingInterpretPhase))?;
        if let Some(token) = begun_with {
            record_marker(&scratch, &chain, token).await?;
            runner = runner.with_watch_set_coverage_attestation(&chain, token);
        }
        runner
            .redo(&configured, redo.0, redo.1, CancellationToken::new())
            .await
            .expect_err("the fixture must leave the redo unfinished");
        let mut caution = "";
        if let Some(token) = recorded_since {
            record_marker(&scratch, &chain, token).await?;
            caution = "; the manifest authority changed, so review the watch-set coverage";
        }

        let token = recorded_since.or(begun_with).context("one is set")?;
        refused_until_finished(
            &scratch,
            &chain,
            &configured,
            1,
            redo,
            (
                &format!(
                    "--phase interpret --from-block 0 --to-block 3` with the chain's configured \
                     sources as --source options and --attest-watch-set-coverage {token}"
                ),
                caution,
            ),
            Some(token),
        )
        .await?;
        supervised_run_recovers(&scratch, &chain, &configured).await?;
        fixture.server.abort();
        scratch.cleanup().await?;
    }
    Ok(())
}

/// The recomputation ends below the ancestor, but the rewind stamp would widen it through the
/// recorded Interpret head.
#[tokio::test]
async fn rewind_waits_for_an_interrupted_recompute_below_the_ancestor() -> Result<()> {
    let (scratch, fixture, chain) = ready("rewind_interrupted_recompute").await?;
    let configured = live_chain(&chain, &fixture.endpoint)?;
    let redo = (RedoPhase::RecomputeFlags, BlockRange::new(0, 1)?);
    runner_with_interpret_phase(&scratch, "recompute", Arc::new(FailingInterpretPhase))?
        .redo(&configured, redo.0, redo.1, CancellationToken::new())
        .await
        .expect_err("the fixture must leave the recomputation unfinished");

    refused_until_finished(
        &scratch,
        &chain,
        &configured,
        2,
        redo,
        ("--phase recompute-flags --from-block 0 --to-block 1", ""),
        None,
    )
    .await?;
    supervised_run_recovers(&scratch, &chain, &configured).await?;
    fixture.server.abort();
    scratch.cleanup().await
}

/// A manifest change asks for blocks 2 and 3 again, and their Ingest redo stamps a required redo
/// onto the interrupted recomputation.
async fn stamp_the_recompute(
    scratch: &ScratchDatabase,
    chain: &str,
    configured: &ChainConfig,
) -> Result<()> {
    let mut transaction = scratch.pool().begin().await?;
    bigname_manifests::install_required_ingest(
        &mut transaction,
        chain,
        2,
        bigname_manifests::RequiredIngestCause::ManifestWatchWidening,
    )
    .await?;
    transaction.commit().await?;
    leave_required_interpret_redo(scratch, configured, 2).await
}

#[tokio::test]
async fn rewind_names_no_command_for_a_recompute_that_cannot_resume() -> Result<()> {
    recompute_that_cannot_resume("rewind_cut_off_recompute", false).await
}

/// Its required redo is pending, but Live would only fill blocks for a redo that nothing finishes.
#[tokio::test]
async fn rewind_names_no_command_for_a_stamped_recompute_that_cannot_resume() -> Result<()> {
    recompute_that_cannot_resume("rewind_cut_off_stamped_recompute", true).await
}

async fn recompute_that_cannot_resume(label: &str, stamped: bool) -> Result<()> {
    let (scratch, fixture, chain) = ready(label).await?;
    let configured = live_chain(&chain, &fixture.endpoint)?;
    let mut range = BlockRange::new(0, 1)?;
    runner_with_interpret_phase(&scratch, "recompute", Arc::new(FailingInterpretPhase))?
        .redo(
            &configured,
            RedoPhase::RecomputeFlags,
            range,
            CancellationToken::new(),
        )
        .await
        .expect_err("the fixture must leave the recomputation unfinished");
    if stamped {
        stamp_the_recompute(&scratch, &chain, &configured).await?;
        range = BlockRange::new(0, HEAD)?;
    }
    record_marker(&scratch, &chain, "later-token").await?;
    let before = rewind_snapshot(scratch.pool(), &chain).await?;

    let refused = rewind(&scratch, &chain, 1)
        .await
        .expect_err("the rewind must not leave the recomputation ending above the head")
        .to_string();
    assert!(
        refused.contains("refuses to resume that flag recomputation, because phase interpret"),
        "{refused}"
    );
    assert!(!refused.contains("rerun"), "{refused}");
    assert_eq!(rewind_snapshot(scratch.pool(), &chain).await?, before);
    if !stamped {
        let stopped = supervised_run_recovers(&scratch, &chain, &configured)
            .await
            .expect_err("the supervisor stops at the operator's recomputation");
        assert!(
            format!("{stopped:#}")
                .contains("interrupted; this binary refuses to resume that flag recomputation"),
            "{stopped:#}"
        );
    }
    let resumed = loopback_runner(&scratch, "rewind-cut-off-recompute")?
        .redo(
            &configured,
            RedoPhase::RecomputeFlags,
            range,
            CancellationToken::new(),
        )
        .await
        .expect_err("the runner refuses it for the marker");
    assert_eq!(resumed.kind(), ErrorKind::ContentHashMismatch);
    fixture.server.abort();
    scratch.cleanup().await
}

/// A killed runner leaves the required redo marked active. The next supervisor start hands it back
/// before Live starts, so the rewind does not wait for it.
async fn killed_required_redo_recovers(label: &str, failed_ingest_check: bool) -> Result<()> {
    let (scratch, fixture, chain) = ready(label).await?;
    let configured = live_chain(&chain, &fixture.endpoint)?;
    interrupt_required_redo(
        &scratch,
        &chain,
        &configured,
        Arc::new(PanickingInterpretPhase),
    )
    .await?
    .expect_err("the fixture must die inside the required redo");
    if failed_ingest_check {
        start_with_another_source(&scratch, &chain, &configured).await?;
    }

    rewind(&scratch, &chain, 1).await?;
    supervised_run_recovers(&scratch, &chain, &configured).await?;
    fixture.server.abort();
    scratch.cleanup().await
}

#[tokio::test]
async fn a_required_interpret_redo_its_runner_was_killed_in_recovers_from_a_rewind() -> Result<()> {
    killed_required_redo_recovers("rewind_killed_required_interpret", false).await
}

/// The runner checks Ingest again before it reaches the redo.
#[tokio::test]
async fn a_killed_required_redo_beside_a_failed_ingest_check_recovers_from_a_rewind() -> Result<()>
{
    killed_required_redo_recovers("rewind_failed_check_required", true).await
}

#[tokio::test]
async fn a_required_interpret_redo_recovers_from_a_rewind_below_its_end() -> Result<()> {
    let (scratch, fixture, chain) = ready("rewind_required_interpret").await?;
    let configured = live_chain(&chain, &fixture.endpoint)?;
    interrupt_required_redo(
        &scratch,
        &chain,
        &configured,
        Arc::new(FailingInterpretPhase),
    )
    .await?
    .context("the runner must report the failure")?
    .expect_err("the fixture must fail the required redo");

    rewind(&scratch, &chain, 1).await?;
    supervised_run_recovers(&scratch, &chain, &configured).await?;
    fixture.server.abort();
    scratch.cleanup().await
}

/// A chain whose Project phase stopped at `current`, with a required Interpret redo or without one.
async fn project_stopped_at(
    label: &str,
    status: &str,
    current: Option<i64>,
    pending_interpret_redo: bool,
) -> Result<(ScratchDatabase, RpcFixture, String, ChainConfig)> {
    let (scratch, fixture, chain) = ready(label).await?;
    let configured = live_chain(&chain, &fixture.endpoint)?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = $2, current_block_number = $3, current_block_hash = $4,
             last_error = CASE WHEN $2 = 'failed' THEN 'stopped before completion' END,
             started_at = CASE WHEN $2 <> 'idle' THEN started_at END,
             finished_at = CASE WHEN $2 <> 'idle' THEN finished_at END,
             input_content_hash = CASE WHEN $2 <> 'idle' THEN input_content_hash END
         WHERE chain_id = $1 AND phase_name = 'project'",
    )
    .bind(&chain)
    .bind(status)
    .bind(current)
    .bind(current.map(|number| block_hash(1, number)))
    .execute(scratch.pool())
    .await?;
    if pending_interpret_redo {
        leave_required_interpret_redo(&scratch, &configured, 2).await?;
    }
    Ok((scratch, fixture, chain, configured))
}

async fn leave_required_interpret_redo(
    scratch: &ScratchDatabase,
    configured: &ChainConfig,
    from: i64,
) -> Result<()> {
    loopback_runner(scratch, "rewind-pending-interpret")?
        .redo(
            configured,
            RedoPhase::Phase(PhaseName::Ingest),
            BlockRange::new(from, HEAD)?,
            CancellationToken::new(),
        )
        .await?;
    Ok(())
}

/// For a required Ingest redo Live starts ahead of Project, so the blocks come back even before
/// Project's first run. The redo itself stays the operator's decision.
#[tokio::test]
async fn rewind_beside_a_required_ingest_redo_does_not_wait_for_project() -> Result<()> {
    let (scratch, fixture, chain, configured) =
        project_stopped_at("rewind_required_ingest", "idle", None, false).await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'running', redo_in_progress = true, redo_mode = 'redo',
             redo_previous_phase_status = phase_status, redo_previous_started_at = started_at,
             redo_previous_finished_at = finished_at,
             redo_from_block_number = 0, redo_to_block_number = $2,
             last_error = 'required downstream redo: rewind fixture', finished_at = NULL
         WHERE chain_id = $1 AND phase_name = 'ingest'",
    )
    .bind(&chain)
    .bind(HEAD)
    .execute(scratch.pool())
    .await?;

    rewind(&scratch, &chain, 1).await?;
    let stopped = supervised_run_recovers(&scratch, &chain, &configured)
        .await
        .expect_err("the historical fetch stays the operator's decision");
    assert!(
        format!("{stopped:#}").contains("--phase ingest --from-block 0 --to-block 3"),
        "{stopped:#}"
    );
    loopback_runner(&scratch, "rewind-required-ingest")?
        .redo(
            &configured,
            RedoPhase::Phase(PhaseName::Ingest),
            BlockRange::new(0, HEAD)?,
            CancellationToken::new(),
        )
        .await?;
    supervised_run_recovers(&scratch, &chain, &configured).await?;
    fixture.server.abort();
    scratch.cleanup().await
}

/// The rewind leaves Interpret a required redo, whose blocks only Live fetches again. Live starts
/// after Project, unless the rewind marks Project too, which takes a Project that reached them.
#[tokio::test]
async fn rewind_waits_for_a_project_that_would_keep_live_from_starting() -> Result<()> {
    for (label, status, current, pending_interpret_redo) in [
        ("rewind_before_project", "idle", None, true),
        ("rewind_above_project", "failed", Some(1), false),
    ] {
        let (scratch, fixture, chain, configured) =
            project_stopped_at(label, status, current, pending_interpret_redo).await?;
        let before = rewind_snapshot(scratch.pool(), &chain).await?;
        let refused = rewind(&scratch, &chain, 1)
            .await
            .expect_err("the rewind must not leave blocks that Live cannot fetch again");
        assert_eq!(refused.kind(), ErrorKind::DataIntegrity);
        assert!(
            refused.to_string().contains("before Project has completed"),
            "{refused}"
        );
        assert_eq!(rewind_snapshot(scratch.pool(), &chain).await?, before);

        supervised_run_recovers(&scratch, &chain, &configured).await?;
        rewind(&scratch, &chain, 1).await?;
        supervised_run_recovers(&scratch, &chain, &configured).await?;
        fixture.server.abort();
        scratch.cleanup().await?;
    }
    Ok(())
}

/// The runner attests nothing, so it stops at such a required redo before it reaches Project.
#[tokio::test]
async fn rewind_names_an_audited_required_redo_ahead_of_project() -> Result<()> {
    let token = "first-token";
    let (scratch, fixture, chain, configured) =
        project_stopped_at("rewind_audited_required", "idle", None, false).await?;
    record_marker(&scratch, &chain, token).await?;
    leave_required_interpret_redo(&scratch, &configured, 0).await?;
    let interpret = RedoPhase::Phase(PhaseName::Interpret);
    let range = BlockRange::new(0, HEAD)?;
    runner_with_interpret_phase(&scratch, "audited", Arc::new(FailingInterpretPhase))?
        .with_watch_set_coverage_attestation(&chain, token)
        .redo(&configured, interpret, range, CancellationToken::new())
        .await
        .expect_err("the fixture must fail the required redo");

    let refused = rewind(&scratch, &chain, 1)
        .await
        .expect_err("the rewind must not leave blocks that Live cannot fetch again")
        .to_string();
    assert!(
        refused.contains(
            "--from-block 0 --to-block 3` with the chain's configured sources as --source options \
             and --attest-watch-set-coverage first-token and then let the runner complete Project"
        ),
        "{refused}"
    );
    supervised_run_recovers(&scratch, &chain, &configured)
        .await
        .expect_err("the runner alone stops at the redo that has to be attested");
    loopback_runner(&scratch, "rewind-audited-required")?
        .with_watch_set_coverage_attestation(&chain, token)
        .redo(&configured, interpret, range, CancellationToken::new())
        .await?;
    supervised_run_recovers(&scratch, &chain, &configured).await?;
    rewind(&scratch, &chain, 1).await?;
    supervised_run_recovers(&scratch, &chain, &configured).await?;
    fixture.server.abort();
    scratch.cleanup().await
}

/// A start with one source too many records the completed Ingest as failed, and an Interpret redo
/// waits for a completed Ingest.
async fn start_with_another_source(
    scratch: &ScratchDatabase,
    chain: &str,
    configured: &ChainConfig,
) -> Result<()> {
    let mut sources = configured.sources.to_vec();
    let mut second = sources[0].clone();
    second.source_key = "second".to_owned();
    sources.push(second);
    let too_many = ChainConfig::new(chain, sources, configured.verify_before_live)?;
    let stopped = supervised_run_recovers(scratch, chain, &too_many)
        .await
        .expect_err("a completed Ingest has no cursor for another source");
    assert!(
        format!("{stopped:#}").contains("has no matching cursor"),
        "{stopped:#}"
    );
    Ok(())
}

/// The runner checks Ingest again although the operator's redo was cut off, and stops at that redo.
#[tokio::test]
async fn rewind_sends_a_failed_ingest_check_to_the_runner_first() -> Result<()> {
    let (scratch, fixture, chain) = ready("rewind_failed_ingest_check").await?;
    let configured = live_chain(&chain, &fixture.endpoint)?;
    let redo = (
        RedoPhase::Phase(PhaseName::Interpret),
        BlockRange::new(1, HEAD)?,
    );
    kill_in_interpret(&scratch, &configured, redo).await?;
    start_with_another_source(&scratch, &chain, &configured).await?;

    let refused = rewind(&scratch, &chain, 1)
        .await
        .expect_err("the rewind must not leave the Interpret redo ending above the head")
        .to_string();
    assert!(
        refused.contains("let the runner complete Ingest, then rerun `phase-runner redo"),
        "{refused}"
    );
    let stopped = supervised_run_recovers(&scratch, &chain, &configured)
        .await
        .expect_err("the runner stops at the operator's redo");
    assert!(
        format!("{stopped:#}").contains("an explicit redo was interrupted"),
        "{stopped:#}"
    );
    refused_until_finished(
        &scratch,
        &chain,
        &configured,
        1,
        redo,
        ("--phase interpret --from-block 1 --to-block 3", ""),
        None,
    )
    .await?;
    supervised_run_recovers(&scratch, &chain, &configured).await?;
    fixture.server.abort();
    scratch.cleanup().await
}

/// The runner fills the blocks of a stamped flag recomputation, then stops: its rerun is the
/// operator's.
#[tokio::test]
async fn a_killed_stamped_recompute_beside_a_failed_ingest_check_recovers_from_a_rewind()
-> Result<()> {
    let (scratch, fixture, chain) = ready("rewind_failed_check_recompute").await?;
    let configured = live_chain(&chain, &fixture.endpoint)?;
    runner_with_interpret_phase(&scratch, "recompute", Arc::new(FailingInterpretPhase))?
        .redo(
            &configured,
            RedoPhase::RecomputeFlags,
            BlockRange::new(0, 1)?,
            CancellationToken::new(),
        )
        .await
        .expect_err("the fixture must leave the recomputation unfinished");
    stamp_the_recompute(&scratch, &chain, &configured).await?;
    let stamped = BlockRange::new(0, HEAD)?;
    kill_in_interpret(&scratch, &configured, (RedoPhase::RecomputeFlags, stamped)).await?;
    start_with_another_source(&scratch, &chain, &configured).await?;

    rewind(&scratch, &chain, 1).await?;
    let stopped = supervised_run_recovers(&scratch, &chain, &configured)
        .await
        .expect_err("the runner stops at the recomputation");
    assert!(
        format!("{stopped:#}").contains("--phase recompute-flags --from-block 0 --to-block 3"),
        "{stopped:#}"
    );
    loopback_runner(&scratch, "rewind-failed-check-recompute")?
        .redo(
            &configured,
            RedoPhase::RecomputeFlags,
            stamped,
            CancellationToken::new(),
        )
        .await?;
    supervised_run_recovers(&scratch, &chain, &configured).await?;
    fixture.server.abort();
    scratch.cleanup().await
}

/// The runner checks Ingest again and stops at a redo that has to attest. Its error names the token
/// and no range, so the refusal prints the whole command.
#[tokio::test]
async fn rewind_names_an_audited_required_redo_beside_a_failed_ingest_check() -> Result<()> {
    let token = "first-token";
    let (scratch, fixture, chain, configured) =
        project_stopped_at("rewind_failed_check_audited", "idle", None, false).await?;
    record_marker(&scratch, &chain, token).await?;
    leave_required_interpret_redo(&scratch, &configured, 0).await?;
    let interpret = RedoPhase::Phase(PhaseName::Interpret);
    let range = BlockRange::new(0, HEAD)?;
    runner_with_interpret_phase(&scratch, "audited", Arc::new(FailingInterpretPhase))?
        .with_watch_set_coverage_attestation(&chain, token)
        .redo(&configured, interpret, range, CancellationToken::new())
        .await
        .expect_err("the fixture must fail the required redo");
    start_with_another_source(&scratch, &chain, &configured).await?;

    let refused = rewind(&scratch, &chain, 1)
        .await
        .expect_err("the rewind must not leave blocks that Live cannot fetch again")
        .to_string();
    for named in [
        format!(
            "let the runner complete Ingest, then rerun `phase-runner redo --chain {chain} \
             --phase interpret --from-block 0 --to-block 3`"
        ),
        "--attest-watch-set-coverage first-token and then let the runner complete Project"
            .to_owned(),
    ] {
        assert!(refused.contains(&named), "{named}: {refused}");
    }
    let stopped = supervised_run_recovers(&scratch, &chain, &configured)
        .await
        .expect_err("the runner stops at the redo that has to attest");
    assert!(format!("{stopped:#}").contains(token), "{stopped:#}");
    loopback_runner(&scratch, "rewind-failed-check-audited")?
        .with_watch_set_coverage_attestation(&chain, token)
        .redo(&configured, interpret, range, CancellationToken::new())
        .await?;
    supervised_run_recovers(&scratch, &chain, &configured).await?;
    rewind(&scratch, &chain, 1).await?;
    supervised_run_recovers(&scratch, &chain, &configured).await?;
    fixture.server.abort();
    scratch.cleanup().await
}

struct FailingIngestPhase;

impl Phase for FailingIngestPhase {
    fn name(&self) -> PhaseName {
        PhaseName::Ingest
    }

    fn run_batch(&self, _context: PhaseContext) -> PhaseFuture<'_> {
        Box::pin(async { Err(RunnerError::data_integrity("forced Ingest redo failure")) })
    }
}

/// Nothing starts beside an unfinished operator Ingest redo, also one that ends at the ancestor.
#[tokio::test]
async fn rewind_names_an_interrupted_ingest_redo_first() -> Result<()> {
    let token = "first-token";
    let (scratch, fixture, chain, configured) =
        project_stopped_at("rewind_ingest_first", "idle", None, false).await?;
    record_marker(&scratch, &chain, token).await?;
    let ingest = (RedoPhase::Phase(PhaseName::Ingest), BlockRange::new(0, 1)?);
    let phases = PhaseSet::with_ingest_interpret_project_and_live(
        Arc::new(FailingIngestPhase),
        Arc::new(LoopbackPhase::new(PhaseName::Interpret)),
        Arc::new(LoopbackPhase::new(PhaseName::Project)),
        Arc::new(LoopbackPhase::new(PhaseName::Verify)),
        Arc::new(LoopbackPhase::new(PhaseName::Live)),
    )?;
    PhaseRunner::new(
        scratch.runner(),
        phases,
        CapacityGuard::system(CapacityConfig::default()),
        "rewind-interrupted-ingest",
        fast_timing(),
    )?
    .redo(&configured, ingest.0, ingest.1, CancellationToken::new())
    .await
    .expect_err("the fixture must leave the Ingest redo unfinished");

    // The Ingest redo asks for Interpret's over the same blocks, which the marker widens.
    let interpret = (
        RedoPhase::Phase(PhaseName::Interpret),
        BlockRange::new(0, HEAD)?,
    );
    for (named, redo) in [
        (
            "interrupted ingest redo 0..1 has to finish before the other work",
            ingest,
        ),
        (
            "--attest-watch-set-coverage first-token and then let the runner complete Project",
            interpret,
        ),
    ] {
        let refused = rewind(&scratch, &chain, 1)
            .await
            .expect_err("the rewind must not leave blocks that Live cannot fetch again")
            .to_string();
        assert!(refused.contains(named), "{refused}");
        let mut runner = loopback_runner(&scratch, "rewind-ingest-first")?;
        if redo == interpret {
            runner = runner.with_watch_set_coverage_attestation(&chain, token);
        }
        runner
            .redo(&configured, redo.0, redo.1, CancellationToken::new())
            .await?;
    }
    supervised_run_recovers(&scratch, &chain, &configured).await?;
    rewind(&scratch, &chain, 1).await?;
    supervised_run_recovers(&scratch, &chain, &configured).await?;
    fixture.server.abort();
    scratch.cleanup().await
}

/// A stop during a capacity wait leaves the Project redo that the runner runs itself paused, and a
/// kill leaves it begun. Live has to start beside both.
#[tokio::test]
async fn rewind_recovers_beside_a_required_project_redo_that_a_process_left() -> Result<()> {
    for (label, status, owner) in [
        (
            "rewind_paused_project",
            "paused",
            "required downstream redo: an earlier reorg",
        ),
        (
            "rewind_killed_project",
            "running",
            "required downstream redo active: an earlier reorg",
        ),
    ] {
        let (scratch, fixture, chain) = ready(label).await?;
        let configured = live_chain(&chain, &fixture.endpoint)?;
        leave_required_interpret_redo(&scratch, &configured, 2).await?;
        sqlx::query(
            "UPDATE chain_phase_state
             SET phase_status = $2, redo_in_progress = true, redo_mode = 'redo',
                 redo_attempt_generation = 1, redo_previous_phase_status = 'completed',
                 redo_previous_started_at = started_at, redo_previous_finished_at = finished_at,
                 redo_from_block_number = 2, redo_to_block_number = $3,
                 redo_requested_from_block_number = 2, redo_requested_to_block_number = $3,
                 last_error = $4, started_at = now(), finished_at = NULL
             WHERE chain_id = $1 AND phase_name = 'project'",
        )
        .bind(&chain)
        .bind(status)
        .bind(HEAD)
        .bind(owner)
        .execute(scratch.pool())
        .await?;

        rewind(&scratch, &chain, 1).await?;
        supervised_run_recovers(&scratch, &chain, &configured).await?;
        fixture.server.abort();
        scratch.cleanup().await?;
    }
    Ok(())
}

#[tokio::test]
async fn rewind_is_accepted_beside_a_project_that_lets_live_start() -> Result<()> {
    for (label, status, current, pending_interpret_redo) in [
        ("rewind_into_project", "failed", Some(2), true),
        ("rewind_above_done_project", "completed", Some(1), false),
    ] {
        let (scratch, fixture, chain, configured) =
            project_stopped_at(label, status, current, pending_interpret_redo).await?;
        rewind(&scratch, &chain, 1).await?;
        supervised_run_recovers(&scratch, &chain, &configured).await?;
        fixture.server.abort();
        scratch.cleanup().await?;
    }
    Ok(())
}
