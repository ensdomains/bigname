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

/// A block that was loaded again can show a label whose flag is stale and whose first block a
/// bounded recomputation left out. The Interpret redo of that block then asks for a recomputation,
/// which has to take the redo over: neither can complete without the other.
#[tokio::test]
async fn a_recompute_takes_over_the_interpret_redo_that_a_stale_label_stopped() -> Result<()> {
    for (kind, required) in [("required", true), ("operator", false)] {
        let scratch =
            ScratchDatabase::create(&format!("production_interpret_stale_label_{kind}")).await?;
        let pool = scratch.pool();
        let chain = format!("interpret-stale-label-{kind}");
        let chain = chain.as_str();
        seed_fixture(pool, chain, &[(1, "alice"), (2, "bob")]).await?;
        run_engine(pool, chain, 0, 2, InterpretRunMode::Normal).await?;
        initialize_completed_recompute_extent(pool, chain, 2).await?;
        sqlx::query(
            "UPDATE label_preimages
             SET normalizer_version = 'stale-version', normalized_under_version = false,
                 normalization_error = 'stale flag'
             WHERE decoded_label = 'alice'",
        )
        .execute(pool)
        .await?;
        replace_registered_label(pool, chain, 2, "alice").await?;
        let runner = recompute_runner(&scratch, chain, "stale-label-runner")?;
        let configured = chain_config(chain)?;
        let redo = |phase, from, to| {
            runner.redo(
                &configured,
                phase,
                BlockRange::new(from, to).expect("fixed range"),
                CancellationToken::new(),
            )
        };
        let interpret = RedoPhase::Phase(PhaseName::Interpret);
        if required {
            redo(RedoPhase::Phase(PhaseName::Ingest), 2, 2).await?;
            let refused = redo(RedoPhase::RecomputeFlags, 0, 2)
                .await
                .expect_err("the runner's own redo has not stopped at a label");
            assert!(
                refused
                    .to_string()
                    .contains("--phase interpret --from-block 2 --to-block 2"),
                "{kind}: {refused}"
            );
        }

        let stopped = redo(interpret, 2, 2)
            .await
            .expect_err("the label of block 1 has a stale flag");
        assert!(
            stopped
                .to_string()
                .contains(bigname_interpret::NORMALIZATION_STATE_REPAIR_REASON),
            "{kind}: {stopped}"
        );
        if !required {
            // What waits for the stopped redo names the chain and the blocks that hold the flag.
            let current = bigname_domain::normalization::ENS_NORMALIZER_VERSION;
            for (version, observed_on, block, first) in [
                (
                    "stale-version",
                    "chain-b",
                    7,
                    "chain-b --phase recompute-flags --from-block 7 --to-block 7`; that redo \
                     stopped at a stale label flag that this other chain observed last, so rerun \
                     it afterwards",
                ),
                (current, chain, 1, "CHAIN --phase interpret --from-block 2"),
                (
                    "stale-version",
                    chain,
                    1,
                    "CHAIN --phase recompute-flags --from-block 1 --to-block 2`; that redo \
                     stopped at a stale label flag, and the recomputation takes it over",
                ),
            ] {
                sqlx::query(
                    "UPDATE label_preimages
                     SET normalizer_version = $1,
                         provenance = jsonb_build_object('chain_id', $2::text, 'block_number', $3::bigint)
                     WHERE decoded_label = 'alice'",
                )
                .bind(version)
                .bind(observed_on)
                .bind(i64::from(block))
                .execute(pool)
                .await?;
                let blocked = redo(RedoPhase::Phase(PhaseName::Ingest), 2, 2)
                    .await
                    .expect_err("the stopped redo blocks an Ingest redo");
                let first = format!(
                    "run `phase-runner redo --chain {}",
                    first.replace("CHAIN", chain)
                );
                assert!(blocked.to_string().contains(&first), "{blocked}");
            }
        }
        let short = redo(RedoPhase::RecomputeFlags, 0, 1)
            .await
            .expect_err("a shorter recomputation would drop a part of the redo");
        assert!(
            short.to_string().contains("over a range that covers 2..=2"),
            "{kind}: {short}"
        );
        redo(RedoPhase::RecomputeFlags, 1, 2).await?;
        let marker: (Option<String>, Option<i64>, Option<i64>, bool) = sqlx::query_as(
            "SELECT redo_mode, redo_from_block_number, redo_to_block_number,
                    COALESCE(last_error LIKE 'required downstream redo: %', false)
             FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'interpret'",
        )
        .bind(chain)
        .fetch_one(pool)
        .await?;
        assert_eq!(
            marker,
            (Some("redo".to_owned()), Some(1), Some(2), true),
            "{kind}: the completed recompute must record the redo again"
        );

        redo(interpret, 1, 2).await?;
        assert_no_interpret_project_redo(pool, chain).await?;
        let derived: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM normalized_events
             WHERE chain_id = $1 AND block_number = 2 AND canonicality_state = 'canonical'",
        )
        .bind(chain)
        .fetch_one(pool)
        .await?;
        assert!(derived > 0, "{kind}: block 2 has no derived event");
        scratch.cleanup().await?;
    }
    Ok(())
}
