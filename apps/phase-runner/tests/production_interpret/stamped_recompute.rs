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
            let blocked = redo(RedoPhase::Phase(PhaseName::Ingest), 2, 2)
                .await
                .expect_err("the stopped redo blocks an Ingest redo");
            let first = format!(
                "finish it first: recompute label flags as docs/deployment.md § Stale label flags \
                 describes, because that redo stopped at a stale one, and then rerun \
                 `phase-runner redo --chain {chain} --phase interpret --from-block 2 --to-block 2`"
            );
            assert!(blocked.to_string().contains(&first), "{blocked}");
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

/// All chains share their labels, so another chain can be the one that observed a stale label last.
/// Only its own recomputation finds the label then.
#[tokio::test]
async fn the_documented_steps_repair_the_stale_labels_of_every_chain() -> Result<()> {
    let documented = include_str!("../../../../docs/deployment.md")
        .split_once("### Stale label flags\n")
        .and_then(|(_, section)| section.split_once("```sql\n")?.1.split_once("```"))
        .expect("the section has a query")
        .0;
    let (chain, other) = ("interpret-stale-labels", "interpret-other-chain");
    for own_label_too in [false, true] {
        let scratch = ScratchDatabase::create("production_interpret_stale_labels").await?;
        let pool = scratch.pool();
        seed_fixture(pool, chain, &[(1, "bob"), (2, "carol"), (3, "dave")]).await?;
        seed_fixture(pool, other, &[(1, "erin")]).await?;
        for (chain, head) in [(chain, 3), (other, 1)] {
            run_engine(pool, chain, 0, head, InterpretRunMode::Normal).await?;
            initialize_completed_recompute_extent(pool, chain, head).await?;
        }
        sqlx::query(
            "INSERT INTO label_preimages (
                 labelhash, raw_label, decoded_label, normalizer_version, normalized_under_version,
                 normalization_error, source_kind, source_priority, provenance
             )
             VALUES ($1, 'alice', 'alice', 'stale-version', false, 'stale flag', 'test', 100,
                     jsonb_build_object('chain_id', $2::text, 'block_number', 1))",
        )
        .bind(format!("{:#x}", keccak256(b"alice")))
        .bind(other)
        .execute(pool)
        .await?;
        if own_label_too {
            sqlx::query(
                "UPDATE label_preimages
                 SET normalizer_version = 'stale-version', normalized_under_version = false,
                     normalization_error = 'stale flag'
                 WHERE decoded_label = 'bob'",
            )
            .execute(pool)
            .await?;
        }
        replace_registered_label(pool, chain, 2, "alice").await?;
        replace_registered_label(pool, chain, 3, "bob").await?;
        let runner = recompute_runner(&scratch, chain, "stale-labels-runner")?;
        let redo = async |chain, phase, from, to| {
            let range = BlockRange::new(from, to).expect("fixed range");
            let configured = chain_config(chain)?;
            let stop = CancellationToken::new();
            runner.redo(&configured, phase, range, stop).await
        };
        let interpret = RedoPhase::Phase(PhaseName::Interpret);

        let stopped = redo(chain, interpret, 2, 3)
            .await
            .expect_err("a label that the redo observes has a stale flag")
            .to_string();
        let ids = stopped
            .split_once("conflicting batch rows [")
            .and_then(|(_, rest)| rest.split_once(']'))
            .expect("the error lists what it stopped at")
            .0
            .split(", ")
            .map(|row| format!("'{}'", row.split_once('=').expect("a row and an id").1))
            .collect::<Vec<_>>();
        let mut observed: Vec<(String, String)> =
            sqlx::query_as(&documented.replace("'<id>'", &ids.join(", ")))
                .fetch_all(pool)
                .await?;
        observed.sort();
        let on = |chain: &str| (chain.to_owned(), "1".to_owned());
        if own_label_too {
            assert_eq!(observed, [on(other), on(chain)]);
            redo(other, RedoPhase::RecomputeFlags, 1, 1).await?;
            redo(chain, RedoPhase::RecomputeFlags, 1, 3).await?;
            redo(chain, interpret, 1, 3).await?;
        } else {
            assert_eq!(observed, [on(other)]);
            redo(other, RedoPhase::RecomputeFlags, 1, 1).await?;
            redo(chain, interpret, 2, 3).await?;
        }
        assert_no_interpret_project_redo(pool, chain).await?;
        let stale: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM label_preimages WHERE normalizer_version = 'stale-version'",
        )
        .fetch_one(pool)
        .await?;
        assert_eq!(stale, 0);
        scratch.cleanup().await?;
    }
    Ok(())
}
