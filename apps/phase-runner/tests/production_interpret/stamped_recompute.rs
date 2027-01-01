use phase_runner::phase::{PhaseBatchOutcome, PhaseProgress};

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
            let first = "while phase interpret is running; the Interpret redo stopped at a stale \
                         label flag, and docs/deployment.md § Stale label flags says how to repair \
                         the flag and finish the redo";
            assert!(blocked.to_string().contains(first), "{blocked}");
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

/// What makes the repair of a stale label flag more than one recomputation. The other chain observed
/// one of the labels last, except where only the stopped chain did.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Stopped {
    AtTheOtherChainsLabel,
    AtLabelsOfBothChains,
    AfterAttestingAManifestChange,
    BesideAnInterruptedRecompute,
    UnderAnotherProjectHash,
    UnderANewNormalizer,
}

const OTHER_HASH: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";

#[tokio::test]
async fn a_stale_label_of_another_chain_is_repaired_as_documented() -> Result<()> {
    repair_as_documented(Stopped::AtTheOtherChainsLabel).await
}

#[tokio::test]
async fn stale_labels_of_two_chains_are_repaired_as_documented() -> Result<()> {
    repair_as_documented(Stopped::AtLabelsOfBothChains).await
}

#[tokio::test]
async fn an_attested_redo_at_a_stale_label_is_finished_as_documented() -> Result<()> {
    repair_as_documented(Stopped::AfterAttestingAManifestChange).await
}

#[tokio::test]
async fn a_stale_label_is_repaired_as_documented_beside_an_interrupted_recompute() -> Result<()> {
    repair_as_documented(Stopped::BesideAnInterruptedRecompute).await
}

#[tokio::test]
async fn a_stale_label_is_repaired_as_documented_under_another_projection_hash() -> Result<()> {
    repair_as_documented(Stopped::UnderAnotherProjectHash).await
}

#[tokio::test]
async fn a_new_normalizer_is_adopted_as_documented() -> Result<()> {
    repair_as_documented(Stopped::UnderANewNormalizer).await
}

const CHAIN: &str = "interpret-stale-labels";
const OTHER: &str = "interpret-other-chain";
const INTERPRET: RedoPhase = RedoPhase::Phase(PhaseName::Interpret);
const PROJECT: RedoPhase = RedoPhase::Phase(PhaseName::Project);

fn head(chain: &str) -> i64 {
    if chain == CHAIN { 3 } else { 2 }
}

async fn run(
    scratch: &ScratchDatabase,
    chain: &str,
    phase: RedoPhase,
    (from, to): (i64, i64),
    token: Option<&str>,
) -> phase_runner::error::RunnerResult<()> {
    let mut runner =
        recompute_runner(scratch, chain, "stale-labels-runner").expect("the runner is configured");
    if let Some(token) = token {
        runner = runner.with_watch_set_coverage_attestation(chain, token);
    }
    let range = BlockRange::new(from, to).expect("a range");
    runner
        .redo(
            &chain_config(chain)?,
            phase,
            range,
            CancellationToken::new(),
        )
        .await
}

/// Two chains whose stored labels are stale as `stopped` says. Interpret is not stopped yet.
async fn seed_stale_labels(stopped: Stopped) -> Result<ScratchDatabase> {
    let scratch = ScratchDatabase::create("production_interpret_stale_labels").await?;
    let pool = scratch.pool();
    seed_fixture(pool, CHAIN, &[(1, "bob"), (2, "carol"), (3, "dave")]).await?;
    seed_fixture(pool, OTHER, &[(1, "erin"), (2, "frank")]).await?;
    for chain in [CHAIN, OTHER] {
        let head = head(chain);
        run_engine(pool, chain, 0, head, InterpretRunMode::Normal).await?;
        initialize_completed_recompute_extent(pool, chain, head).await?;
        // Without a published head, a start runs Live before a required redo.
        sqlx::query(
            "INSERT INTO chain_heads (chain_id, latest_block_hash, latest_block_number)
             VALUES ($1, $2, $3)",
        )
        .bind(chain)
        .bind(block_hash(chain, head))
        .bind(head)
        .execute(pool)
        .await?;
    }
    if stopped != Stopped::UnderAnotherProjectHash {
        // The chains share the label, not the name.
        sqlx::query(
            "INSERT INTO label_preimages (
                 labelhash, raw_label, decoded_label, normalizer_version, normalized_under_version,
                 source_kind, source_priority, provenance
             )
             SELECT $1, 'alice', 'alice', normalizer_version, true, source_kind, source_priority,
                    provenance
             FROM label_preimages WHERE decoded_label = 'erin'",
        )
        .bind(format!("{:#x}", keccak256(b"alice")))
        .execute(pool)
        .await?;
    }
    let stale: &[&str] = match stopped {
        Stopped::AtLabelsOfBothChains => &["alice", "bob"],
        Stopped::UnderAnotherProjectHash => &["bob"],
        Stopped::UnderANewNormalizer => &["alice", "bob", "carol", "dave", "erin", "frank"],
        _ => &["alice"],
    };
    sqlx::query(
        "UPDATE label_preimages
         SET normalizer_version = 'stale-version', normalized_under_version = false,
             normalization_error = 'stale flag'
         WHERE decoded_label = ANY($1)",
    )
    .bind(stale)
    .execute(pool)
    .await?;
    replace_registered_label(pool, CHAIN, 2, "alice").await?;
    replace_registered_label(pool, CHAIN, 3, "bob").await?;
    let marker = format!("manifest-authority:{}:the-token", "b".repeat(64));
    let hashes: &[(&str, &str, &str)] = match stopped {
        Stopped::AfterAttestingAManifestChange => {
            &[(CHAIN, "interpret", &marker), (CHAIN, "project", &marker)]
        }
        Stopped::UnderAnotherProjectHash => &[(CHAIN, "project", OTHER_HASH)],
        Stopped::BesideAnInterruptedRecompute => &[(OTHER, "project", OTHER_HASH)],
        Stopped::UnderANewNormalizer => &[
            (CHAIN, "interpret", OTHER_HASH),
            (CHAIN, "project", OTHER_HASH),
            (OTHER, "interpret", OTHER_HASH),
            (OTHER, "project", OTHER_HASH),
        ],
        _ => &[],
    };
    for (chain, phase, hash) in hashes {
        sqlx::query(
            "UPDATE chain_phase_state SET input_content_hash = $3
             WHERE chain_id = $1 AND phase_name = $2",
        )
        .bind(chain)
        .bind(phase)
        .bind(hash)
        .execute(pool)
        .await?;
    }
    if stopped == Stopped::BesideAnInterruptedRecompute {
        sqlx::query(
            "UPDATE chain_phase_state
             SET phase_status = 'running', redo_in_progress = true, redo_mode = 'recompute_flags',
                 redo_previous_phase_status = 'completed', redo_previous_started_at = started_at,
                 redo_previous_finished_at = finished_at, finished_at = NULL,
                 redo_attempt_generation = redo_attempt_generation + 1,
                 redo_from_block_number = 2, redo_to_block_number = 2
             WHERE chain_id = $1 AND phase_name = 'interpret'",
        )
        .bind(OTHER)
        .execute(pool)
        .await?;
    }
    Ok(scratch)
}

/// Follows docs/deployment.md § Stale label flags word for word, with the queries that it prints.
async fn repair_as_documented(stopped: Stopped) -> Result<()> {
    let scratch = seed_stale_labels(stopped).await?;
    let pool = scratch.pool();
    if stopped == Stopped::UnderAnotherProjectHash {
        let refused = run(&scratch, CHAIN, RedoPhase::RecomputeFlags, (0, 3), None).await;
        let refused = refused.expect_err("no flag has stopped Interpret, so Project comes first");
        assert!(refused.to_string().contains("--phase project"), "{refused}");
    }
    let adopts = [
        Stopped::AfterAttestingAManifestChange,
        Stopped::UnderAnotherProjectHash,
        Stopped::UnderANewNormalizer,
    ];
    let from = if adopts.contains(&stopped) { 0 } else { 2 };
    let token = (stopped == Stopped::AfterAttestingAManifestChange).then_some("the-token");
    run(&scratch, CHAIN, INTERPRET, (from, 3), token)
        .await
        .expect_err("a label that the redo observes has a stale flag");
    let blocked = run(
        &scratch,
        CHAIN,
        RedoPhase::Phase(PhaseName::Ingest),
        (2, 2),
        None,
    )
    .await
    .expect_err("the stopped redo blocks an Ingest redo")
    .to_string();
    assert!(
        blocked.contains("docs/deployment.md § Stale label flags"),
        "{blocked}"
    );
    assert!(!blocked.contains("phase-runner redo"), "{blocked}");

    let documented = include_str!("../../../../docs/deployment.md")
        .split_once("### Stale label flags\n")
        .expect("the section")
        .1;
    let mut queries = documented.split("```sql\n").skip(1);
    let mut query = || {
        Some(
            queries
                .next()?
                .split_once("```")?
                .0
                .trim_end()
                .trim_end_matches(';'),
        )
    };
    let (observers, unfinished) = (query().expect("step 1"), query().expect("step 4"));
    let unfinished = unfinished.replace("<chain>", CHAIN);
    let mut changed = false;
    for _ in 0..3 {
        let error: Option<String> = sqlx::query_scalar(
            "SELECT last_error FROM chain_phase_state
             WHERE chain_id = $1 AND phase_name = 'interpret' AND redo_in_progress",
        )
        .bind(CHAIN)
        .fetch_optional(pool)
        .await?
        .flatten();
        let Some(error) = error else { break };
        let ids = error
            .split_once("conflicting batch rows [")
            .and_then(|(_, rest)| rest.split_once(']'))
            .context("the row lists what it stopped at")?
            .0
            .split(", ")
            .filter_map(|row| row.split_once('='))
            .map(|(_, id)| format!("'{id}'"))
            .collect::<Vec<_>>()
            .join(", ");
        let observers = observers.replace("'<id>'", &ids);
        let observed: Vec<Observed> = sqlx::query_as(&observers).fetch_all(pool).await?;
        for chain in [OTHER, CHAIN] {
            let blocks = observed
                .iter()
                .filter(|(_, observer, ..)| observer == chain);
            let blocks = blocks.map(|(_, _, block, _)| block.parse::<i64>());
            let mut blocks = blocks.collect::<std::result::Result<Vec<_>, _>>()?;
            if blocks.is_empty() {
                continue;
            }
            for _ in 0..3 {
                let stopped_redo: Option<(i64, i64)> = sqlx::query_as(
                    "SELECT redo_from_block_number, redo_to_block_number FROM chain_phase_state
                     WHERE chain_id = $1 AND phase_name = 'interpret' AND redo_mode = 'redo'",
                )
                .bind(chain)
                .fetch_optional(pool)
                .await?;
                blocks.extend(stopped_redo.into_iter().flat_map(|(from, to)| [from, to]));
                let range = (*blocks.iter().min().unwrap(), *blocks.iter().max().unwrap());
                let recompute = run(&scratch, chain, RedoPhase::RecomputeFlags, range, None).await;
                let Err(refused) = recompute else { break };
                let refused = refused.to_string();
                if let Some((_, exact)) = refused.split_once("rerun the exact persisted range ") {
                    let (from, to) = exact.split_once("..=").context("a range")?;
                    let range = (from.parse()?, to.parse()?);
                    run(&scratch, chain, RedoPhase::RecomputeFlags, range, None).await?;
                } else if refused.contains("a full-range Interpret redo") {
                    run(&scratch, chain, INTERPRET, (0, head(chain)), None)
                        .await
                        .expect_err("it adopts the new hash and stops at a stale flag");
                } else {
                    assert!(refused.contains("--phase project"), "{refused}");
                    run(&scratch, chain, PROJECT, (0, head(chain)), None).await?;
                }
            }
        }
        start_supervisor(&scratch, OTHER).await?;
        let started = start_supervisor(&scratch, CHAIN).await;
        let range: Option<(i64, i64)> = sqlx::query_as(&unfinished).fetch_optional(pool).await?;
        if let Some(range) = range {
            let started = started
                .expect_err("the start stops at the operator's redo")
                .to_string();
            assert!(
                started.contains("an explicit redo was interrupted"),
                "{started}"
            );
            if let Err(refused) = run(&scratch, CHAIN, INTERPRET, range, None).await {
                let refused = refused.to_string();
                let token = refused.split_once("--attest-watch-set-coverage ");
                let token = token.map(|(_, rest)| rest.split(' ').next().unwrap_or(rest));
                if token.is_some() {
                    run(&scratch, CHAIN, INTERPRET, range, token).await?;
                }
            }
        }
        let now: Vec<Observed> = sqlx::query_as(&observers).fetch_all(pool).await?;
        changed |= observed.iter().any(|(id, .., verdict)| {
            now.iter()
                .any(|(same, .., new)| same == id && new != verdict)
        });
    }
    let unfinished: Option<Option<String>> = sqlx::query_scalar(
        "SELECT last_error FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'interpret' AND redo_in_progress",
    )
    .bind(CHAIN)
    .fetch_optional(pool)
    .await?;
    assert_eq!(unfinished, None, "{stopped:?}");
    assert!(changed, "the fixture stores the other verdict");
    for chain in [CHAIN, OTHER] {
        start_supervisor(&scratch, chain).await?;
        run(&scratch, chain, PROJECT, (0, head(chain)), None).await?;
        assert_no_interpret_project_redo(pool, chain).await?;
    }
    let stale: Vec<String> = sqlx::query_scalar(
        "SELECT decoded_label FROM label_preimages
         WHERE normalizer_version = 'stale-version' AND decoded_label = ANY($1)",
    )
    .bind(["alice", "bob"])
    .fetch_all(pool)
    .await?;
    assert!(stale.is_empty(), "{stale:?}");
    scratch.cleanup().await
}

/// The id, chain, block and verdict of a label or a name, as step 1 prints them.
type Observed = (String, String, String, Option<bool>);

/// Follows the steps that docs/deployment.md gives for a normalizer-version bump.
#[tokio::test]
async fn a_new_normalizer_is_adopted_step_by_step_on_every_chain() -> Result<()> {
    let scratch = seed_stale_labels(Stopped::UnderANewNormalizer).await?;
    for chain in [CHAIN, OTHER] {
        let stopped = run(&scratch, chain, INTERPRET, (0, head(chain)), None).await;
        let stopped = stopped.expect_err("every stored flag is stale").to_string();
        assert!(
            stopped.contains(bigname_interpret::NORMALIZATION_STATE_REPAIR_REASON),
            "{stopped}"
        );
    }
    for chain in [CHAIN, OTHER] {
        run(
            &scratch,
            chain,
            RedoPhase::RecomputeFlags,
            (0, head(chain)),
            None,
        )
        .await?;
    }
    for chain in [CHAIN, OTHER] {
        start_supervisor(&scratch, chain).await?;
    }
    for chain in [CHAIN, OTHER] {
        run(&scratch, chain, PROJECT, (0, head(chain)), None).await?;
        assert_no_interpret_project_redo(scratch.pool(), chain).await?;
    }
    let stale: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM label_preimages WHERE normalizer_version = 'stale-version'",
    )
    .fetch_one(scratch.pool())
    .await?;
    assert_eq!(stale, 0);
    scratch.cleanup().await
}

/// Starts the supervisor with the real Interpret and Project. Its Live ends at once.
async fn start_supervisor(
    scratch: &ScratchDatabase,
    chain: &str,
) -> phase_runner::error::RunnerResult<()> {
    struct EndedLive;
    impl Phase for EndedLive {
        fn name(&self) -> PhaseName {
            PhaseName::Live
        }
        fn run_batch(&self, _context: PhaseContext) -> PhaseFuture<'_> {
            Box::pin(async { Ok(PhaseBatchOutcome::Complete(PhaseProgress::default())) })
        }
    }
    let phases = PhaseSet::new([
        Arc::new(LoopbackPhase::new(PhaseName::Ingest)) as Arc<dyn Phase>,
        Arc::new(InterpretPhase::new(scratch.pool().clone())),
        Arc::new(ProjectPhase::new(scratch.pool().clone())),
        Arc::new(LoopbackPhase::new(PhaseName::Verify)),
        Arc::new(EndedLive),
    ])?;
    let mut configured = chain_config(chain)?;
    configured.verify_before_live = true;
    let supervisor = PhaseRunner::new(
        scratch.runner(),
        phases,
        CapacityGuard::system(CapacityConfig::default()),
        "stale-labels-supervisor",
        test_timing(),
    )?;
    let started = supervisor.run_chain(&configured, CancellationToken::new());
    tokio::time::timeout(Duration::from_secs(120), started)
        .await
        .expect("the start does not end")
}
