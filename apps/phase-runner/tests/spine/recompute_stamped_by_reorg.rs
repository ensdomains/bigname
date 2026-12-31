//! A flag recomputation (`--phase recompute-flags`) that a reorg stamps. The recomputation derives
//! nothing again, so the replaced blocks need an Interpret redo once it has completed.
//!
//! Every row runs with the fork published during the recomputation's batch and after its last
//! progress write, and each of those with and without an interrupted Project redo beside it, an
//! operator's or a required one. The fork replaces blocks 1 and 2.
//!
//! | Recomputed range | First replaced block |
//! | --- | --- |
//! | 2..=2 | below the range |
//! | 0..=2 | inside the range |
//! | 0..=0 | above the range |
//!
//! `a_rewind_over_an_interrupted_recompute_is_filled_by_live` covers a stamp that ends above the
//! published head.

use super::redo_overtaken_by_reorg::{
    Publish, TIP, chain_settled_by_supervisor_start, fork_hash, run_supervisor_once,
};
use super::*;

/// An Interpret phase that reports the readable block at the end of its range, and publishes the
/// competing fork as told.
struct RecomputePhase {
    pool: sqlx::PgPool,
    chain_id: String,
    publish: Publish,
    published: AtomicBool,
}

impl RecomputePhase {
    async fn publish_fork(&self) -> RunnerResult<()> {
        self.published.store(true, Ordering::SeqCst);
        publish_heads(
            &self.pool,
            &self.chain_id,
            &HeadMarkers {
                latest: BlockMarker::new(TIP, fork_hash(&self.chain_id, TIP))?,
                safe: None,
                finalized: None,
            },
        )
        .await
    }
}

impl Phase for RecomputePhase {
    fn name(&self) -> PhaseName {
        PhaseName::Interpret
    }

    fn run_batch(&self, context: PhaseContext) -> PhaseFuture<'_> {
        Box::pin(async move {
            let end = context.mode.range().expect("a bounded recomputation").to;
            let hash: String = sqlx::query_scalar(
                "SELECT block_hash FROM chain_lineage
                 WHERE chain_id = $1 AND block_number = $2
                   AND canonicality_state IN ('canonical', 'safe', 'finalized')",
            )
            .bind(&self.chain_id)
            .bind(end)
            .fetch_one(&self.pool)
            .await
            .expect("the range end is readable");
            if self.publish == Publish::DuringBatch {
                self.publish_fork().await?;
            }
            let marker = BlockMarker::new(end, hash)?;
            Ok(PhaseBatchOutcome::Complete(PhaseProgress {
                current: Some(marker.clone()),
                target: Some(marker),
                ..PhaseProgress::default()
            }))
        })
    }

    fn has_after_progress_work(&self, _chain_id: &str) -> bool {
        self.publish == Publish::AfterProgress && !self.published.load(Ordering::SeqCst)
    }

    fn after_progress_recorded(
        &self,
        _chain_id: &str,
    ) -> phase_runner::phase::AfterProgressFuture<'_> {
        Box::pin(async move {
            self.publish_fork().await?;
            Ok(phase_runner::phase::AfterProgress::Done)
        })
    }
}

async fn recompute(
    scratch: &ScratchDatabase,
    chain_id: &str,
    range: BlockRange,
    publish: Publish,
) -> Result<RunnerResult<()>> {
    let interpret = Arc::new(RecomputePhase {
        pool: scratch.pool().clone(),
        chain_id: chain_id.to_owned(),
        publish,
        published: AtomicBool::new(false),
    });
    Ok(runner(
        scratch.runner(),
        phase_set_replacing(PhaseName::Interpret, interpret)?,
        available_capacity(),
        "stamped-recompute",
    )?
    .redo(
        &chain(chain_id)?,
        RedoPhase::RecomputeFlags,
        range,
        CancellationToken::new(),
    )
    .await)
}

/// An operator Project redo that failed and stays recorded.
async fn leave_operator_project_redo(scratch: &ScratchDatabase, chain_id: &str) -> Result<()> {
    let project = Arc::new(FunctionPhase {
        name: PhaseName::Project,
        handler: Arc::new(|_| Err(RunnerError::data_integrity("project redo interrupted"))),
    });
    runner(
        scratch.runner(),
        phase_set_replacing(PhaseName::Project, project)?,
        available_capacity(),
        "stamped-recompute-project",
    )?
    .redo(
        &chain(chain_id)?,
        RedoPhase::Phase(PhaseName::Project),
        BlockRange::new(0, TIP)?,
        CancellationToken::new(),
    )
    .await
    .expect_err("the Project redo fails");
    Ok(())
}

/// The Project redo that an Interpret redo asks for, left by a process that was killed in it or by
/// an attempt that failed. The failure returns the redo to pending, the kill leaves it begun.
async fn leave_required_project_redo(
    scratch: &ScratchDatabase,
    chain_id: &str,
    killed: bool,
) -> Result<()> {
    let project = Arc::new(FunctionPhase {
        name: PhaseName::Project,
        handler: Arc::new(move |_| {
            assert!(!killed, "killed in the required Project redo");
            Err(RunnerError::data_integrity("project redo interrupted"))
        }),
    });
    let phases = PhaseSet::new(PhaseName::ALL.map(|name| {
        if name == PhaseName::Project {
            Arc::clone(&project) as Arc<dyn Phase>
        } else {
            Arc::new(LoopbackPhase::new(name)) as Arc<dyn Phase>
        }
    }))?;
    let runner = runner(
        scratch.separate_runner().await?,
        phases,
        available_capacity(),
        "stamped-recompute-required-project",
    )?;
    let redo_chain = chain(chain_id)?;
    let range = BlockRange::new(0, TIP)?;
    let ended = tokio::spawn(async move {
        runner
            .redo(
                &redo_chain,
                RedoPhase::Phase(PhaseName::Interpret),
                range,
                CancellationToken::new(),
            )
            .await
    })
    .await;
    assert_eq!(ended.is_err(), killed, "{ended:?}");
    // The server frees the lock of a dead process once it sees the closed connection.
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0::bigint))")
        .bind(format!("phase-runner:{chain_id}:project"))
        .execute(scratch.pool())
        .await?;
    Ok(())
}

/// What an earlier run left on Project when the recomputation starts.
#[derive(Clone, Copy, PartialEq)]
enum Beside {
    Nothing,
    OperatorProjectRedo,
    KilledRequiredProjectRedo,
}

type Marker = (Option<String>, Option<i64>, Option<i64>, bool);

/// Interpret's redo marker: mode, first block, last block, owned by the runner.
async fn interpret_marker(scratch: &ScratchDatabase, chain_id: &str) -> Result<Marker> {
    Ok(sqlx::query_as(
        "SELECT redo_mode, redo_from_block_number, redo_to_block_number,
                COALESCE(last_error LIKE 'required downstream redo%', false)
         FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'interpret'",
    )
    .bind(chain_id)
    .fetch_one(scratch.pool())
    .await?)
}

async fn assert_healed(scratch: &ScratchDatabase, chain_id: &str, row: &str) -> Result<()> {
    let unhealed: Vec<String> = sqlx::query_scalar(
        "SELECT phase_name FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name IN ('interpret', 'project', 'verify')
           AND (phase_status <> 'completed' OR redo_in_progress OR current_block_hash <> $2)",
    )
    .bind(chain_id)
    .bind(fork_hash(chain_id, TIP))
    .fetch_all(scratch.pool())
    .await?;
    assert_eq!(unhealed, Vec::<String>::new(), "{row}");
    Ok(())
}

async fn assert_replaced_blocks_are_derived_again(
    row: &str,
    range: BlockRange,
    publish: Publish,
    beside: Beside,
) -> Result<()> {
    let chain_id = format!("recompute-stamped-{row}");
    let chain_id = chain_id.as_str();
    let scratch = chain_settled_by_supervisor_start(chain_id).await?;
    match beside {
        Beside::Nothing => {}
        Beside::OperatorProjectRedo => leave_operator_project_redo(&scratch, chain_id).await?,
        Beside::KilledRequiredProjectRedo => {
            leave_required_project_redo(&scratch, chain_id, true).await?;
        }
    }
    let merged = BlockRange::new(range.from.min(1), TIP)?;
    let rerun = format!(
        "rerun `phase-runner redo --chain {chain_id} --phase recompute-flags --from-block {} \
         --to-block {TIP}`",
        merged.from
    );

    let stamped = recompute(&scratch, chain_id, range, publish).await?;
    match (publish, range == merged) {
        (Publish::DuringBatch, _) => {
            let error = stamped.expect_err("progress on the replaced fork is refused");
            assert!(
                error
                    .to_string()
                    .contains("redo attempt superseded; progress not recorded"),
                "{row}: {error}"
            );
        }
        (_, true) => {
            let error = stamped.expect_err("the overtaken recomputation is refused");
            assert!(error.to_string().contains(&rerun), "{row}: {error}");
        }
        (_, false) => stamped?,
    }
    assert_eq!(
        interpret_marker(&scratch, chain_id).await?,
        (
            Some("recompute_flags".to_owned()),
            Some(merged.from),
            Some(TIP),
            true
        ),
        "{row}: the stamp stays recorded on the recomputation"
    );
    // A supervisor start and the completed recomputation each return a killed Project redo to
    // pending. Each does so once without the other.
    let operator_repairs =
        beside == Beside::KilledRequiredProjectRedo && publish == Publish::AfterProgress;
    if beside != Beside::OperatorProjectRedo && !operator_repairs {
        let refused = run_supervisor_once(&scratch, chain_id)
            .await
            .expect_err("a supervisor start waits for the recomputation");
        assert!(refused.to_string().contains(&rerun), "{row}: {refused}");
    }

    recompute(&scratch, chain_id, merged, Publish::Never).await??;
    assert_eq!(
        interpret_marker(&scratch, chain_id).await?,
        (Some("redo".to_owned()), Some(merged.from), Some(TIP), true),
        "{row}: the completed recomputation leaves the redo of the replaced blocks"
    );

    if operator_repairs {
        runner(
            scratch.runner(),
            PhaseSet::loopback(),
            available_capacity(),
            "stamped-recompute-operator-repair",
        )?
        .redo(
            &chain(chain_id)?,
            RedoPhase::Phase(PhaseName::Interpret),
            merged,
            CancellationToken::new(),
        )
        .await?;
    }
    if beside == Beside::OperatorProjectRedo {
        // As after any reorg: Interpret's repair waits for the operator's Project redo.
        let refused = run_supervisor_once(&scratch, chain_id)
            .await
            .expect_err("the recorded Project redo blocks the start");
        assert!(
            refused.to_string().contains("while phase project is"),
            "{row}: {refused}"
        );
        return scratch.cleanup().await;
    }
    run_supervisor_once(&scratch, chain_id).await?;
    assert_healed(&scratch, chain_id, row).await?;
    scratch.cleanup().await
}

async fn assert_every_range(ordering: &str, publish: Publish, beside: Beside) -> Result<()> {
    for (position, from, to) in [("below", TIP, TIP), ("inside", 0, TIP), ("above", 0, 0)] {
        assert_replaced_blocks_are_derived_again(
            &format!("{ordering}-{position}"),
            BlockRange::new(from, to)?,
            publish,
            beside,
        )
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_fork_during_a_recompute_batch_is_derived_again() -> Result<()> {
    assert_every_range("batch", Publish::DuringBatch, Beside::Nothing).await
}

#[tokio::test]
async fn a_fork_after_the_last_recompute_progress_is_derived_again() -> Result<()> {
    assert_every_range("progress", Publish::AfterProgress, Beside::Nothing).await
}

#[tokio::test]
async fn a_fork_during_a_recompute_batch_beside_a_project_redo_keeps_the_repair() -> Result<()> {
    assert_every_range(
        "batch-project",
        Publish::DuringBatch,
        Beside::OperatorProjectRedo,
    )
    .await
}

#[tokio::test]
async fn a_fork_after_the_last_recompute_progress_beside_a_project_redo_keeps_the_repair()
-> Result<()> {
    assert_every_range(
        "progress-project",
        Publish::AfterProgress,
        Beside::OperatorProjectRedo,
    )
    .await
}

/// The redo a killed process had begun would keep the Interpret redo from starting, and waits for
/// it itself.
#[tokio::test]
async fn a_fork_during_a_recompute_beside_a_killed_required_project_redo_is_derived_again()
-> Result<()> {
    for (ordering, publish) in [
        ("batch-killed", Publish::DuringBatch),
        ("progress-killed", Publish::AfterProgress),
    ] {
        assert_every_range(ordering, publish, Beside::KilledRequiredProjectRedo).await?;
    }
    Ok(())
}

/// A rewind over a recomputation that a reorg has stamped leaves the merged range ending above the
/// published head, where a rerun is refused. Only Live can fetch the missing block, so the stamp
/// must let a supervisor start run it. Without a stamp the rewind itself is refused. A stop during
/// a capacity wait leaves a required Project redo beside it paused, and a kill leaves one begun.
#[tokio::test]
async fn a_rewind_over_an_interrupted_recompute_is_filled_by_live() -> Result<()> {
    let stamped = "required downstream redo: an earlier reorg";
    for (row, left_text, project) in [
        ("stamped", stamped, None),
        (
            "stamped-failed",
            "required downstream redo: an earlier reorg; last attempt failed: recompute interrupted",
            None,
        ),
        ("paused-project", stamped, Some((false, "paused"))),
        ("killed-project", stamped, Some((true, "running"))),
    ] {
        let chain_id = format!("rewind-recompute-{row}");
        let chain_id = chain_id.as_str();
        let scratch = chain_settled_by_supervisor_start(chain_id).await?;
        if let Some((killed, status)) = project {
            leave_required_project_redo(&scratch, chain_id, killed).await?;
            sqlx::query(
                "UPDATE chain_phase_state SET phase_status = $2
                 WHERE chain_id = $1 AND phase_name = 'project' AND redo_in_progress",
            )
            .bind(chain_id)
            .bind(status)
            .execute(scratch.pool())
            .await?;
        }
        let interpret = Arc::new(FunctionPhase {
            name: PhaseName::Interpret,
            handler: Arc::new(|_| Err(RunnerError::data_integrity("recompute interrupted"))),
        });
        runner(
            scratch.runner(),
            phase_set_replacing(PhaseName::Interpret, interpret)?,
            available_capacity(),
            "rewind-recompute-interrupted",
        )?
        .redo(
            &chain(chain_id)?,
            RedoPhase::RecomputeFlags,
            BlockRange::new(0, 0)?,
            CancellationToken::new(),
        )
        .await
        .expect_err("the recomputation is interrupted");
        sqlx::query(
            "UPDATE chain_phase_state SET last_error = $2
             WHERE chain_id = $1 AND phase_name = 'interpret'",
        )
        .bind(chain_id)
        .bind(left_text)
        .execute(scratch.pool())
        .await?;

        phase_runner::rewind::rewind_to_ancestor(
            &scratch.runner(),
            chain_id,
            BlockMarker::new(TIP - 1, format!("{chain_id}-block-{}", TIP - 1))?,
        )
        .await?;
        let merged = BlockRange::new(0, TIP)?;
        let unreadable = recompute(&scratch, chain_id, merged, Publish::Never)
            .await?
            .expect_err("the range end is above the published head");
        assert!(
            unreadable.to_string().contains("is not readable"),
            "{row}: {unreadable}"
        );

        let live = Arc::new(LivePublishingFork {
            pool: scratch.pool().clone(),
            chain_id: chain_id.to_owned(),
        });
        let phases = PhaseSet::new(PhaseName::ALL.map(|name| {
            if name == PhaseName::Live {
                Arc::clone(&live) as Arc<dyn Phase>
            } else {
                Arc::new(LoopbackPhase::new(name)) as Arc<dyn Phase>
            }
        }))?;
        let refused = runner(
            scratch.runner(),
            phases,
            available_capacity(),
            "rewind-recompute-live",
        )?
        .run_chain(&chain(chain_id)?, CancellationToken::new())
        .await
        .expect_err("the start waits for the recomputation once Live has fetched the block");
        assert!(
            refused.to_string().contains(&format!(
                "rerun `phase-runner redo --chain {chain_id} --phase recompute-flags \
                 --from-block 0 --to-block {TIP}`"
            )),
            "{row}: {refused}"
        );

        recompute(&scratch, chain_id, merged, Publish::Never).await??;
        run_supervisor_once(&scratch, chain_id).await?;
        assert_healed(&scratch, chain_id, row).await?;
        scratch.cleanup().await?;
    }
    Ok(())
}

/// A Live phase that fetches the competing fork and publishes it.
struct LivePublishingFork {
    pool: sqlx::PgPool,
    chain_id: String,
}

impl Phase for LivePublishingFork {
    fn name(&self) -> PhaseName {
        PhaseName::Live
    }

    fn run_batch(&self, _context: PhaseContext) -> PhaseFuture<'_> {
        Box::pin(async move {
            let tip = BlockMarker::new(TIP, fork_hash(&self.chain_id, TIP))?;
            publish_heads(
                &self.pool,
                &self.chain_id,
                &HeadMarkers {
                    latest: tip.clone(),
                    safe: None,
                    finalized: None,
                },
            )
            .await?;
            Ok(PhaseBatchOutcome::Complete(PhaseProgress {
                current: Some(tip.clone()),
                target: Some(tip),
                ..PhaseProgress::default()
            }))
        })
    }
}
