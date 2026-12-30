use super::*;

async fn tampered(pool: &PgPool, chain: &str) -> Result<i64> {
    Ok(sqlx::query_scalar(
        "SELECT count(*) FROM normalized_events
         WHERE chain_id = $1 AND block_number = 1 AND after_state ? 'tampered'",
    )
    .bind(chain)
    .fetch_one(pool)
    .await?)
}

/// An Ingest redo of blocks 1 and 2 begins while a flag recomputation of block 2 is recorded as
/// interrupted. A changed `after_state` on block 1 stands for the rows the redo has to derive
/// again. The label of block 1 has a stale flag, which an Interpret redo refuses until flags are
/// recomputed.
#[tokio::test]
async fn blocks_stamped_onto_an_interrupted_recompute_are_derived_again() -> Result<()> {
    let scratch = ScratchDatabase::create("production_interpret_stamped_recompute").await?;
    let pool = scratch.pool();
    let chain = "interpret-stamped-recompute";
    seed_fixture(pool, chain, &[(1, "alice"), (2, "bob")]).await?;
    run_engine(pool, chain, 0, 2, InterpretRunMode::Normal).await?;
    initialize_completed_recompute_extent(pool, chain, 2).await?;
    PhaseRunner::new(
        scratch.runner(),
        PhaseSet::with_ingest_interpret_and_project(
            Arc::new(LoopbackPhase::new(PhaseName::Ingest)),
            Arc::new(InterruptAfterRecomputePhase {
                engine: Engine::new(pool.clone()),
            }),
            Arc::new(ProjectPhase::new(pool.clone())),
        )?,
        CapacityGuard::system(CapacityConfig::default()),
        "stamped-recompute-interrupted",
        test_timing(),
    )?
    .redo(
        &chain_config(chain)?,
        RedoPhase::RecomputeFlags,
        BlockRange::new(2, 2)?,
        CancellationToken::new(),
    )
    .await
    .expect_err("the test interpret phase must interrupt recompute after its write");

    let mut transaction = pool.begin().await?;
    assert!(
        bigname_manifests::install_required_ingest(
            &mut transaction,
            chain,
            1,
            bigname_manifests::RequiredIngestCause::ManifestWatchWidening,
        )
        .await?,
        "the widened watch set must record an Ingest redo"
    );
    transaction.commit().await?;
    let runner = recompute_runner(&scratch, chain, "stamped-recompute-runner")?;
    let configured = chain_config(chain)?;
    let redo = |phase| {
        runner.redo(
            &configured,
            phase,
            BlockRange::new(1, 2).expect("fixed range"),
            CancellationToken::new(),
        )
    };
    redo(RedoPhase::Phase(PhaseName::Ingest)).await?;

    sqlx::query(
        "UPDATE normalized_events
         SET after_state = COALESCE(after_state, '{}'::jsonb) || '{\"tampered\": true}'::jsonb
         WHERE chain_id = $1 AND block_number = 1",
    )
    .bind(chain)
    .execute(pool)
    .await?;
    assert!(tampered(pool, chain).await? > 0, "block 1 holds no events");
    sqlx::query(
        "UPDATE label_preimages
         SET normalizer_version = 'stale-version', normalized_under_version = false,
             normalization_error = 'stale flag'
         WHERE decoded_label = 'alice'",
    )
    .execute(pool)
    .await?;

    redo(RedoPhase::RecomputeFlags).await?;
    let marker: (Option<String>, Option<i64>, Option<i64>) = sqlx::query_as(
        "SELECT redo_mode, redo_from_block_number, redo_to_block_number
         FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'interpret'",
    )
    .bind(chain)
    .fetch_one(pool)
    .await?;
    assert_eq!(
        (marker, tampered(pool, chain).await? > 0),
        ((Some("redo".to_owned()), Some(1), Some(2)), true),
        "the completed recompute must leave a redo of the stamped blocks"
    );

    redo(RedoPhase::Phase(PhaseName::Interpret)).await?;
    assert_eq!(tampered(pool, chain).await?, 0);
    assert_no_interpret_project_redo(pool, chain).await?;
    scratch.cleanup().await
}
