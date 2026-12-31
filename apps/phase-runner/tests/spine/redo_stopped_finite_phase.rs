//! An operator redo after a process died inside another phase than Live. Every
//! phase holds its advisory lock for as long as a process runs it, so a free lock
//! is the evidence that a `running` row is stale. `redo_stopped_recovery.rs`
//! holds the same orderings for Live.
//!
//! | Row | Ordering | Expected | Test |
//! | --- | --- | --- | --- |
//! | 1 | Supervisor killed in Verify, `running` or `paused`, then an Ingest redo | Redo runs, Verify `failed` with the stop as its error | `an_ingest_redo_runs_after_the_supervisor_was_killed_in_verify` |
//! | 2 | Supervisor killed in Ingest, then a Project redo | Redo runs, Ingest `failed`, the next supervisor start resumes it | `a_project_redo_runs_after_the_supervisor_was_killed_in_ingest` |
//! | 3 | Supervisor killed in Interpret, Project or Verify, then an all-phase redo | Redo runs | `an_all_phase_redo_runs_after_the_supervisor_was_killed_in_a_later_phase` |
//! | 4 | Supervisor killed in Project, then an Interpret redo or a flag recomputation | Redo runs | `an_interpret_redo_runs_after_the_supervisor_was_killed_in_project` |
//! | 4b | Supervisor killed in Ingest, then an all-phase redo | Unchanged: Ingest is redone, Interpret refused until a supervisor start has completed Ingest | `an_all_phase_redo_after_a_kill_in_ingest_waits_for_a_supervisor_start` |
//! | 4c | Supervisor killed in Interpret or Project below its target, then a redo of the next phase or an all-phase redo | Unchanged: refused at the next phase until a supervisor start has completed the stopped one | `a_redo_of_the_next_phase_waits_for_a_supervisor_start` |
//! | 5 | Supervisor running Verify, then an Ingest redo | `LockHeld`, nothing changed | `a_redo_is_refused_while_a_supervisor_is_running_another_phase` |
//! | 6 | Project redo running, then an Interpret redo; Verify redo running, then an Ingest redo | `LockHeld`, nothing changed | `a_redo_is_refused_while_another_redo_is_running` |
//! | 6b | Verify redo running, then an Interpret redo that discovers a contract and so starts an Ingest redo of its own | Both run, and the Verify redo starts over | `an_ingest_redo_for_a_discovery_overtakes_a_running_verify_redo` |
//! | 7 | Supervisor stopped in Live, then a Verify-only redo | Unchanged: redo runs, Live stays `running` | `a_verify_redo_leaves_a_stopped_live_as_it_was` |
//! | 8 | Row 1 with a range past the readable head | `DataIntegrity`, Verify stays `running` | `a_redo_refused_for_its_range_leaves_the_stopped_phase_as_it_was` |
//! | 9 | Project redo stamped by a reorg, then killed; then an Interpret redo or a supervisor start | Both run, every phase ends on the new fork | `a_project_redo_killed_after_a_reorg_stamped_it_no_longer_blocks_interpret` |
//! | 10 | Row 9 with the Project redo a required one | As row 9 | `a_required_project_redo_killed_after_a_reorg_no_longer_blocks_interpret` |
//! | 10b | Rows 9 and 10 with a rewind below the Project redo's end in place of the reorg | The next supervisor start fetches the block through Live, then runs both redos | `a_rewind_beside_a_killed_project_redo_recovers_through_live` |
//! | 11 | Required Verify redo killed, watch plan widened, then the required Ingest redo | Redo runs, Verify's redo is pending again | `a_required_ingest_redo_runs_after_a_required_verify_redo_was_killed` |
//! | 12 | Operator Project redo killed, then an operator Ingest redo | `InvalidTransition` naming the Project redo's command, which clears the way | `a_redo_blocked_by_an_interrupted_operator_redo_names_its_command` |
//! | 12a | Operator Interpret redo killed, then a start with another source list, then an Ingest redo | `InvalidTransition` naming no command. The next supervisor start checks Ingest and stops at the Interpret redo | `a_redo_beside_an_interpret_redo_that_waits_for_ingest_names_the_supervisor` |
//! | 12b | Operator Project redo killed, then a supervisor start whose discovery repair asks for Interpret work | `InvalidTransition` naming no command. The next supervisor start runs both redos | `a_supervisor_that_meets_a_project_redo_behind_its_own_repair_names_the_next_start` |
//! | 13 | Operator Verify redo stopped on a mismatch, then an operator Ingest redo | Redo runs. The Verify redo stays the operator's, starts over and keeps the mismatch. The next supervisor start stops at it and names its command | `an_ingest_redo_runs_beside_an_unfinished_operator_verify_redo` |
//! | 13b | Row 13 with the watch plan widened, so the Ingest redo is a required one | As row 13 | the same |
//! | 13c | Row 13b with an operator Project redo killed beside the Verify redo | As row 13, and that supervisor start has redone Project | the same |
//! | 13d | Row 13b with the Verify redo stamped by a reorg | As row 13, on the new fork | the same |

use super::recompute_stamped_by_reorg::LivePublishingFork;
use super::redo_overtaken_by_reorg::{
    chain_settled_by_supervisor_start, fork_hash, run_supervisor_once,
};
use super::*;

const TIP: i64 = 2;
const STOPPED: &str =
    "phase stopped before completion; its advisory lock was free at runner restart";

struct Blocked {
    task: tokio::task::JoinHandle<RunnerResult<()>>,
}

impl Blocked {
    /// Dropping the task closes the lock's connection without an unlock or a
    /// status write, which is all a killed process leaves behind.
    async fn kill(self, scratch: &ScratchDatabase, chain_id: &str, phase: PhaseName) -> Result<()> {
        self.task.abort();
        assert!(self.task.await.is_err_and(|error| error.is_cancelled()));
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match PhaseLock::acquire(scratch.writer_connect_options(), chain_id, phase).await {
                    Ok(lock) => return lock.release().await,
                    Err(error) if error.kind() == ErrorKind::LockHeld => {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    Err(error) => return Err(error),
                }
            }
        })
        .await??;
        Ok(())
    }
}

/// Run `work` with `phase` blocking in its batch, and return once it is there.
async fn blocked_in<F, Fut>(scratch: &ScratchDatabase, phase: PhaseName, work: F) -> Result<Blocked>
where
    F: FnOnce(PhaseRunner) -> Fut,
    Fut: std::future::Future<Output = RunnerResult<()>> + Send + 'static,
{
    let entered = Arc::new(Notify::new());
    let phases = PhaseSet::new(PhaseName::ALL.map(|name| {
        if name == phase {
            Arc::new(BlockingPhase {
                name,
                entered: Arc::clone(&entered),
                release: Arc::new(Notify::new()),
            }) as Arc<dyn Phase>
        } else {
            Arc::new(LoopbackPhase::new(name)) as Arc<dyn Phase>
        }
    }))?;
    let runner = runner(
        scratch.separate_runner().await?,
        phases,
        available_capacity(),
        "stopped-finite-phase",
    )?;
    let mut task = tokio::spawn(work(runner));
    tokio::select! {
        () = entered.notified() => Ok(Blocked { task }),
        result = &mut task => anyhow::bail!("ended before {phase} blocked: {result:?}"),
    }
}

/// A completed chain whose supervisor is inside a batch of `phase`.
async fn supervisor_blocked_in(
    chain_id: &str,
    phase: PhaseName,
) -> Result<(ScratchDatabase, Blocked)> {
    let scratch = chain_settled_by_supervisor_start(chain_id).await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'failed', last_error = 'an earlier attempt failed'
         WHERE chain_id = $1 AND phase_name = $2",
    )
    .bind(chain_id)
    .bind(phase.as_str())
    .execute(scratch.pool())
    .await?;
    let mut supervised = chain(chain_id)?;
    supervised.verify_before_live = true;
    let blocked = blocked_in(&scratch, phase, |runner| async move {
        runner
            .run_chain(&supervised, CancellationToken::new())
            .await
    })
    .await?;
    assert_eq!(
        status(&scratch, chain_id, phase).await?,
        PhaseStatus::Running
    );
    Ok((scratch, blocked))
}

async fn supervisor_killed_in(chain_id: &str, phase: PhaseName) -> Result<ScratchDatabase> {
    let (scratch, blocked) = supervisor_blocked_in(chain_id, phase).await?;
    blocked.kill(&scratch, chain_id, phase).await?;
    Ok(scratch)
}

/// Begin an operator redo of `phase` and hold it inside its batch.
async fn redo_blocked_in(
    scratch: &ScratchDatabase,
    chain_id: &str,
    phase: PhaseName,
) -> Result<Blocked> {
    let chain = chain(chain_id)?;
    blocked_in(scratch, phase, |runner| async move {
        runner
            .redo(
                &chain,
                RedoPhase::Phase(phase),
                BlockRange::new(0, TIP)?,
                CancellationToken::new(),
            )
            .await
    })
    .await
}

async fn redo_through(
    scratch: &ScratchDatabase,
    chain_id: &str,
    selection: RedoPhase,
    through: i64,
) -> RunnerResult<()> {
    runner(
        scratch.runner(),
        PhaseSet::loopback(),
        available_capacity(),
        "redo-after-stop",
    )?
    .redo(
        &chain(chain_id)?,
        selection,
        BlockRange::new(0, through)?,
        CancellationToken::new(),
    )
    .await
}

async fn redo(scratch: &ScratchDatabase, chain_id: &str, selection: RedoPhase) -> RunnerResult<()> {
    redo_through(scratch, chain_id, selection, TIP).await
}

async fn status(
    scratch: &ScratchDatabase,
    chain_id: &str,
    phase: PhaseName,
) -> Result<PhaseStatus> {
    Ok(PhaseStore::new(scratch.pool().clone())
        .status(chain_id, phase)
        .await?)
}

/// The phase's row without the columns a heartbeat or a clock moves.
async fn row(
    scratch: &ScratchDatabase,
    chain_id: &str,
    phase: PhaseName,
) -> Result<serde_json::Value> {
    Ok(sqlx::query_scalar(
        "SELECT to_jsonb(state) - 'updated_at' FROM chain_phase_state state
         WHERE chain_id = $1 AND phase_name = $2",
    )
    .bind(chain_id)
    .bind(phase.as_str())
    .fetch_one(scratch.pool())
    .await?)
}

async fn publish_fork(scratch: &ScratchDatabase, chain_id: &str) -> Result<()> {
    publish_heads(
        scratch.pool(),
        chain_id,
        &HeadMarkers {
            latest: BlockMarker::new(TIP, fork_hash(chain_id, TIP))?,
            safe: None,
            finalized: None,
        },
    )
    .await?;
    Ok(())
}

/// What manifest sync writes when a wider watch plan covers ingested blocks.
async fn widen_watch_plan(scratch: &ScratchDatabase, chain_id: &str) -> Result<()> {
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'running', redo_in_progress = true, redo_mode = 'redo',
             redo_attempt_generation = redo_attempt_generation + 1,
             redo_previous_phase_status = phase_status,
             redo_previous_last_error = last_error,
             redo_previous_started_at = started_at,
             redo_previous_finished_at = finished_at,
             redo_from_block_number = 0, redo_to_block_number = $2,
             last_error = 'required downstream redo: manifest watch plan widened',
             started_at = now(), finished_at = NULL
         WHERE chain_id = $1 AND phase_name = 'ingest'",
    )
    .bind(chain_id)
    .bind(TIP)
    .execute(scratch.pool())
    .await?;
    Ok(())
}

/// An Interpret redo leaves the Project redo it requires, which blocks in its batch.
async fn required_project_redo_blocked(
    scratch: &ScratchDatabase,
    chain_id: &str,
) -> Result<Blocked> {
    let chain = chain(chain_id)?;
    blocked_in(scratch, PhaseName::Project, |runner| async move {
        runner
            .redo(
                &chain,
                RedoPhase::Phase(PhaseName::Interpret),
                BlockRange::new(0, TIP)?,
                CancellationToken::new(),
            )
            .await
    })
    .await
}

async fn assert_every_phase_completed(
    scratch: &ScratchDatabase,
    chain_id: &str,
    tip_hash: &str,
) -> Result<()> {
    for phase in [
        PhaseName::Ingest,
        PhaseName::Interpret,
        PhaseName::Project,
        PhaseName::Verify,
    ] {
        let row = row(scratch, chain_id, phase).await?;
        assert_eq!(row["phase_status"], "completed", "{row}");
        assert_eq!(row["redo_in_progress"], false, "{row}");
        if phase != PhaseName::Ingest {
            assert_eq!(row["current_block_hash"], tip_hash, "{row}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn an_ingest_redo_runs_after_the_supervisor_was_killed_in_verify() -> Result<()> {
    for paused in [false, true] {
        let chain_id = if paused {
            "stopped-verify-paused"
        } else {
            "stopped-verify"
        };
        let scratch = supervisor_killed_in(chain_id, PhaseName::Verify).await?;
        if paused {
            PhaseStore::new(scratch.pool().clone())
                .pause_phase(chain_id, PhaseName::Verify)
                .await?;
        }
        redo(&scratch, chain_id, RedoPhase::Phase(PhaseName::Ingest)).await?;
        assert_eq!(
            status(&scratch, chain_id, PhaseName::Ingest).await?,
            PhaseStatus::Completed
        );
        // The finished Ingest redo stamped the Verify redo it owes over the settled row.
        let verify = row(&scratch, chain_id, PhaseName::Verify).await?;
        assert_eq!(verify["redo_previous_phase_status"], "failed", "{verify}");
        assert_eq!(verify["redo_previous_last_error"], STOPPED, "{verify}");
        scratch.cleanup().await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_project_redo_runs_after_the_supervisor_was_killed_in_ingest() -> Result<()> {
    let chain_id = "stopped-ingest";
    let scratch = supervisor_killed_in(chain_id, PhaseName::Ingest).await?;
    redo(&scratch, chain_id, RedoPhase::Phase(PhaseName::Project)).await?;
    assert_eq!(
        status(&scratch, chain_id, PhaseName::Project).await?,
        PhaseStatus::Completed
    );
    let ingest = row(&scratch, chain_id, PhaseName::Ingest).await?;
    assert_eq!(ingest["phase_status"], "failed", "{ingest}");
    assert_eq!(ingest["last_error"], STOPPED, "{ingest}");

    run_supervisor_once(&scratch, chain_id).await?;
    assert_every_phase_completed(&scratch, chain_id, &format!("{chain_id}-block-{TIP}")).await?;
    scratch.cleanup().await
}

#[tokio::test]
async fn an_all_phase_redo_runs_after_the_supervisor_was_killed_in_a_later_phase() -> Result<()> {
    for phase in [PhaseName::Interpret, PhaseName::Project, PhaseName::Verify] {
        let chain_id = format!("stopped-all-{phase}");
        let scratch = supervisor_killed_in(&chain_id, phase).await?;
        redo(&scratch, &chain_id, RedoPhase::All).await?;
        run_supervisor_once(&scratch, &chain_id).await?;
        assert_every_phase_completed(&scratch, &chain_id, &format!("{chain_id}-block-{TIP}"))
            .await?;
        scratch.cleanup().await?;
    }
    Ok(())
}

#[tokio::test]
async fn an_interpret_redo_runs_after_the_supervisor_was_killed_in_project() -> Result<()> {
    for (chain_id, selection) in [
        (
            "stopped-project-interpret",
            RedoPhase::Phase(PhaseName::Interpret),
        ),
        ("stopped-project-recompute", RedoPhase::RecomputeFlags),
    ] {
        let scratch = supervisor_killed_in(chain_id, PhaseName::Project).await?;
        redo(&scratch, chain_id, selection).await?;
        for phase in [PhaseName::Interpret, PhaseName::Project] {
            assert_eq!(
                status(&scratch, chain_id, phase).await?,
                PhaseStatus::Completed,
                "{selection:?} {phase}"
            );
        }
        scratch.cleanup().await?;
    }
    Ok(())
}

#[tokio::test]
async fn an_all_phase_redo_after_a_kill_in_ingest_waits_for_a_supervisor_start() -> Result<()> {
    let chain_id = "stopped-ingest-all";
    let scratch = supervisor_killed_in(chain_id, PhaseName::Ingest).await?;
    let error = redo(&scratch, chain_id, RedoPhase::All)
        .await
        .expect_err("a redo does not complete the normal Ingest run");
    assert!(
        error
            .to_string()
            .contains("prerequisite ingest is not completed"),
        "{error}"
    );
    run_supervisor_once(&scratch, chain_id).await?;
    assert_every_phase_completed(&scratch, chain_id, &format!("{chain_id}-block-{TIP}")).await?;
    scratch.cleanup().await
}

#[tokio::test]
async fn a_redo_of_the_next_phase_waits_for_a_supervisor_start() -> Result<()> {
    for (stopped, selection) in [
        (PhaseName::Interpret, RedoPhase::Phase(PhaseName::Project)),
        (PhaseName::Interpret, RedoPhase::All),
        (PhaseName::Project, RedoPhase::Phase(PhaseName::Verify)),
        (PhaseName::Project, RedoPhase::All),
    ] {
        let all = matches!(selection, RedoPhase::All);
        let chain_id = format!("stopped-below-target-{stopped}-{all}");
        let scratch = supervisor_killed_in(&chain_id, stopped).await?;
        sqlx::query(
            "UPDATE chain_phase_state
             SET current_block_number = $3, current_block_hash = $4
             WHERE chain_id = $1 AND phase_name = $2",
        )
        .bind(&chain_id)
        .bind(stopped.as_str())
        .bind(TIP - 1)
        .bind(format!("{chain_id}-block-{}", TIP - 1))
        .execute(scratch.pool())
        .await?;
        let error = redo_through(&scratch, &chain_id, selection, TIP - 1)
            .await
            .expect_err("a redo does not complete the stopped normal run");
        assert!(
            error
                .to_string()
                .contains(&format!("prerequisite {stopped} is not completed")),
            "{stopped} {selection:?}: {error}"
        );
        run_supervisor_once(&scratch, &chain_id).await?;
        redo(&scratch, &chain_id, selection).await?;
        scratch.cleanup().await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_redo_is_refused_while_a_supervisor_is_running_another_phase() -> Result<()> {
    let chain_id = "running-verify";
    let (scratch, supervisor) = supervisor_blocked_in(chain_id, PhaseName::Verify).await?;
    let before = row(&scratch, chain_id, PhaseName::Verify).await?;
    let error = redo(&scratch, chain_id, RedoPhase::Phase(PhaseName::Ingest))
        .await
        .expect_err("a redo must not run beside a supervisor that is running Verify");
    assert_eq!(error.kind(), ErrorKind::LockHeld, "{error}");
    assert!(error.to_string().contains("phase verify"), "{error}");
    assert_eq!(before, row(&scratch, chain_id, PhaseName::Verify).await?);
    let ingest = row(&scratch, chain_id, PhaseName::Ingest).await?;
    assert_eq!(ingest["redo_in_progress"], false, "{ingest}");
    supervisor
        .kill(&scratch, chain_id, PhaseName::Verify)
        .await?;
    scratch.cleanup().await
}

#[tokio::test]
async fn a_redo_is_refused_while_another_redo_is_running() -> Result<()> {
    for (running, refused) in [
        (PhaseName::Project, PhaseName::Interpret),
        (PhaseName::Verify, PhaseName::Ingest),
    ] {
        let chain_id = format!("running-{running}-redo");
        let scratch = chain_settled_by_supervisor_start(&chain_id).await?;
        let blocked = redo_blocked_in(&scratch, &chain_id, running).await?;
        let before = row(&scratch, &chain_id, running).await?;
        let error = redo(&scratch, &chain_id, RedoPhase::Phase(refused))
            .await
            .expect_err("a redo must not run beside a running redo of this phase");
        assert_eq!(error.kind(), ErrorKind::LockHeld, "{error}");
        assert!(
            error.to_string().contains(&format!("phase {running}")),
            "{error}"
        );
        assert_eq!(before, row(&scratch, &chain_id, running).await?);
        blocked.kill(&scratch, &chain_id, running).await?;
        scratch.cleanup().await?;
    }
    Ok(())
}

#[tokio::test]
async fn an_ingest_redo_for_a_discovery_overtakes_a_running_verify_redo() -> Result<()> {
    let chain_id = "running-verify-discovery";
    let scratch = chain_settled_by_supervisor_start(chain_id).await?;
    let verify = redo_blocked_in(&scratch, chain_id, PhaseName::Verify).await?;
    let before = row(&scratch, chain_id, PhaseName::Verify).await?;
    let sequence = Arc::new(Mutex::new(Vec::new()));
    let interpret = Arc::new(DiscoveryStampInterpretPhase {
        pool: scratch.pool().clone(),
        calls: AtomicUsize::new(1),
        sequence: Arc::clone(&sequence),
    });
    let phases = PhaseSet::new(PhaseName::ALL.map(|name| match name {
        PhaseName::Interpret => Arc::clone(&interpret) as Arc<dyn Phase>,
        _ => Arc::new(LoopbackPhase::new(name)) as Arc<dyn Phase>,
    }))?;
    runner(
        scratch.separate_runner().await?,
        phases,
        available_capacity(),
        "discovery-beside-verify",
    )?
    .redo(
        &chain(chain_id)?,
        RedoPhase::Phase(PhaseName::Interpret),
        BlockRange::new(0, TIP)?,
        CancellationToken::new(),
    )
    .await?;
    assert_eq!(
        *sequence.lock().expect("phase sequence lock"),
        ["interpret:redo", "interpret:redo"]
    );
    let after = row(&scratch, chain_id, PhaseName::Verify).await?;
    assert_eq!(after["redo_in_progress"], true, "{after}");
    assert_eq!(after["last_error"], serde_json::Value::Null, "{after}");
    assert_eq!(
        after["redo_attempt_generation"].as_i64(),
        before["redo_attempt_generation"]
            .as_i64()
            .map(|generation| generation + 1),
        "{after}"
    );
    verify.kill(&scratch, chain_id, PhaseName::Verify).await?;
    scratch.cleanup().await
}

#[tokio::test]
async fn a_verify_redo_leaves_a_stopped_live_as_it_was() -> Result<()> {
    let chain_id = "stopped-live-verify-only";
    let scratch =
        redo_stopped_recovery::stopped_during_live(chain_id, redo_stopped_recovery::Stop::Killed)
            .await?;
    redo(&scratch, chain_id, RedoPhase::Phase(PhaseName::Verify)).await?;
    assert_eq!(
        status(&scratch, chain_id, PhaseName::Live).await?,
        PhaseStatus::Running
    );
    scratch.cleanup().await
}

#[tokio::test]
async fn a_redo_refused_for_its_range_leaves_the_stopped_phase_as_it_was() -> Result<()> {
    let chain_id = "stopped-verify-range";
    let scratch = supervisor_killed_in(chain_id, PhaseName::Verify).await?;
    let before = row(&scratch, chain_id, PhaseName::Verify).await?;
    let error = redo_through(
        &scratch,
        chain_id,
        RedoPhase::Phase(PhaseName::Ingest),
        TIP + 5,
    )
    .await
    .expect_err("a range that ends past the readable head is refused");
    assert_eq!(error.kind(), ErrorKind::DataIntegrity, "{error}");
    assert_eq!(before, row(&scratch, chain_id, PhaseName::Verify).await?);
    scratch.cleanup().await
}

#[tokio::test]
async fn a_project_redo_killed_after_a_reorg_stamped_it_no_longer_blocks_interpret() -> Result<()> {
    for interpret_first in [false, true] {
        let chain_id = format!("stamped-project-redo-{interpret_first}");
        let scratch = chain_settled_by_supervisor_start(&chain_id).await?;
        let project = redo_blocked_in(&scratch, &chain_id, PhaseName::Project).await?;
        publish_fork(&scratch, &chain_id).await?;
        project
            .kill(&scratch, &chain_id, PhaseName::Project)
            .await?;

        if interpret_first {
            // Interpret's own completion stamps Project, and the command runs that too.
            redo(&scratch, &chain_id, RedoPhase::Phase(PhaseName::Interpret)).await?;
            let project = row(&scratch, &chain_id, PhaseName::Project).await?;
            assert_eq!(project["redo_in_progress"], false, "{project}");
        }
        run_supervisor_once(&scratch, &chain_id).await?;
        assert_every_phase_completed(&scratch, &chain_id, &fork_hash(&chain_id, TIP)).await?;
        scratch.cleanup().await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_required_project_redo_killed_after_a_reorg_no_longer_blocks_interpret() -> Result<()> {
    for interpret_first in [false, true] {
        let chain_id = format!("stamped-required-project-{interpret_first}");
        let scratch = chain_settled_by_supervisor_start(&chain_id).await?;
        let project = required_project_redo_blocked(&scratch, &chain_id).await?;
        let active = row(&scratch, &chain_id, PhaseName::Project).await?;
        assert!(
            active["last_error"]
                .as_str()
                .is_some_and(|error| error.starts_with("required downstream redo active: ")),
            "{active}"
        );
        publish_fork(&scratch, &chain_id).await?;
        project
            .kill(&scratch, &chain_id, PhaseName::Project)
            .await?;

        if interpret_first {
            redo(&scratch, &chain_id, RedoPhase::Phase(PhaseName::Interpret)).await?;
        }
        run_supervisor_once(&scratch, &chain_id).await?;
        assert_every_phase_completed(&scratch, &chain_id, &fork_hash(&chain_id, TIP)).await?;
        scratch.cleanup().await?;
    }
    Ok(())
}

/// The rewind leaves the Project redo ending above the published head, where no redo can run until
/// Live has fetched the block again.
#[tokio::test]
async fn a_rewind_beside_a_killed_project_redo_recovers_through_live() -> Result<()> {
    for required in [false, true] {
        let chain_id = format!("rewind-project-redo-{required}");
        let chain_id = chain_id.as_str();
        let scratch = chain_settled_by_supervisor_start(chain_id).await?;
        let project = if required {
            required_project_redo_blocked(&scratch, chain_id).await?
        } else {
            redo_blocked_in(&scratch, chain_id, PhaseName::Project).await?
        };
        project.kill(&scratch, chain_id, PhaseName::Project).await?;
        phase_runner::rewind::rewind_to_ancestor(
            &scratch.runner(),
            chain_id,
            BlockMarker::new(TIP - 1, format!("{chain_id}-block-{}", TIP - 1))?,
        )
        .await?;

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
        runner(
            scratch.runner(),
            phases,
            available_capacity(),
            "rewind-project-live",
        )?
        .run_chain(&chain(chain_id)?, CancellationToken::new())
        .await?;
        assert_every_phase_completed(&scratch, chain_id, &fork_hash(chain_id, TIP)).await?;
        scratch.cleanup().await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_required_ingest_redo_runs_after_a_required_verify_redo_was_killed() -> Result<()> {
    let chain_id = "stopped-required-verify";
    let scratch = chain_settled_by_supervisor_start(chain_id).await?;
    // An Ingest redo leaves the Verify redo it requires; the supervisor is killed in it.
    redo(&scratch, chain_id, RedoPhase::Phase(PhaseName::Ingest)).await?;
    let mut supervised = chain(chain_id)?;
    supervised.verify_before_live = true;
    blocked_in(&scratch, PhaseName::Verify, |runner| async move {
        runner
            .run_chain(&supervised, CancellationToken::new())
            .await
    })
    .await?
    .kill(&scratch, chain_id, PhaseName::Verify)
    .await?;
    let active = row(&scratch, chain_id, PhaseName::Verify).await?;
    assert_eq!(
        active["last_error"],
        "required downstream redo active: ingest redo may change the raw-fact extent"
    );
    widen_watch_plan(&scratch, chain_id).await?;

    redo(&scratch, chain_id, RedoPhase::Phase(PhaseName::Ingest)).await?;
    let verify = row(&scratch, chain_id, PhaseName::Verify).await?;
    assert_eq!(
        verify["last_error"],
        "required downstream redo: ingest redo may change the raw-fact extent"
    );
    run_supervisor_once(&scratch, chain_id).await?;
    assert_every_phase_completed(&scratch, chain_id, &format!("{chain_id}-block-{TIP}")).await?;
    scratch.cleanup().await
}

#[tokio::test]
async fn a_redo_blocked_by_an_interrupted_operator_redo_names_its_command() -> Result<()> {
    let chain_id = "stopped-operator-project";
    let scratch = chain_settled_by_supervisor_start(chain_id).await?;
    redo_blocked_in(&scratch, chain_id, PhaseName::Project)
        .await?
        .kill(&scratch, chain_id, PhaseName::Project)
        .await?;

    let error = redo(&scratch, chain_id, RedoPhase::Phase(PhaseName::Ingest))
        .await
        .expect_err("an interrupted operator redo is finished by the operator");
    assert_eq!(error.kind(), ErrorKind::InvalidTransition, "{error}");
    assert!(
        error.to_string().contains(&format!(
            "while phase project is running; its redo is unfinished, so if no process is running \
             it, finish it first: rerun `phase-runner redo --chain {chain_id} --phase project \
             --from-block 0 --to-block {TIP}`"
        )),
        "{error}"
    );

    redo(&scratch, chain_id, RedoPhase::Phase(PhaseName::Project)).await?;
    redo(&scratch, chain_id, RedoPhase::Phase(PhaseName::Ingest)).await?;
    scratch.cleanup().await
}

#[tokio::test]
async fn a_redo_blocked_by_a_project_redo_of_another_interpreter_asks_for_its_redo() -> Result<()> {
    let chain_id = "stopped-project-interpreter";
    let scratch = chain_settled_by_supervisor_start(chain_id).await?;
    redo_blocked_in(&scratch, chain_id, PhaseName::Project)
        .await?
        .kill(&scratch, chain_id, PhaseName::Project)
        .await?;
    sqlx::query(
        "UPDATE chain_phase_state SET input_content_hash = 'another-interpreter'
         WHERE chain_id = $1 AND phase_name IN ('interpret', 'project')",
    )
    .bind(chain_id)
    .execute(scratch.pool())
    .await?;

    let refused = redo(&scratch, chain_id, RedoPhase::Phase(PhaseName::Ingest))
        .await
        .expect_err("the interrupted Project redo blocks an Ingest redo")
        .to_string();
    assert!(
        refused.contains("while phase project is running; refusing derived writes for chain")
            && refused.contains("full-range Interpret redo"),
        "{refused}"
    );

    // That redo needs a completed Ingest, which only a supervisor start checks again.
    sqlx::query(
        "UPDATE chain_phase_state SET phase_status = 'failed', last_error = $2
         WHERE chain_id = $1 AND phase_name = 'ingest'",
    )
    .bind(chain_id)
    .bind("completed phase validation failed: the configured sources differ")
    .execute(scratch.pool())
    .await?;
    let refused = redo(&scratch, chain_id, RedoPhase::Phase(PhaseName::Ingest))
        .await
        .expect_err("the interrupted Project redo still blocks an Ingest redo")
        .to_string();
    assert!(
        refused.contains("waits for a completed Ingest, so let a supervisor start check Ingest"),
        "{refused}"
    );
    scratch.cleanup().await
}

/// The command would be refused, because its prerequisite Interpret is not completed.
#[tokio::test]
async fn a_supervisor_that_meets_a_project_redo_behind_its_own_repair_names_the_next_start()
-> Result<()> {
    let chain_id = "stopped-project-discovery";
    let scratch = chain_settled_by_supervisor_start(chain_id).await?;
    redo_blocked_in(&scratch, chain_id, PhaseName::Project)
        .await?
        .kill(&scratch, chain_id, PhaseName::Project)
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

    let error = run_supervisor_once(&scratch, chain_id)
        .await
        .expect_err("the interrupted Project redo blocks the Interpret repair");
    assert!(
        error.to_string().contains(
            "while phase project is running; its redo waits for the required Interpret redo, so \
             let a supervisor start run both"
        ),
        "{error}"
    );
    run_supervisor_once(&scratch, chain_id).await?;
    assert_every_phase_completed(&scratch, chain_id, &format!("{chain_id}-block-{TIP}")).await?;
    scratch.cleanup().await
}

/// A start with another source list records the completed Ingest as failed, and the Interpret redo
/// cannot be finished before a supervisor start has checked Ingest again.
#[tokio::test]
async fn a_redo_beside_an_interpret_redo_that_waits_for_ingest_names_the_supervisor() -> Result<()>
{
    let chain_id = "stopped-interpret-failed-ingest";
    let scratch = chain_settled_by_supervisor_start(chain_id).await?;
    // A real Ingest records where it handed over to Live. The loopback one does not.
    sqlx::query(
        "UPDATE chain_phase_state
         SET live_handoff_block_number = target_block_number,
             live_handoff_block_hash = target_block_hash
         WHERE chain_id = $1 AND phase_name = 'ingest'",
    )
    .bind(chain_id)
    .execute(scratch.pool())
    .await?;
    redo_blocked_in(&scratch, chain_id, PhaseName::Interpret)
        .await?
        .kill(&scratch, chain_id, PhaseName::Interpret)
        .await?;
    let mut sources = chain(chain_id)?.sources.to_vec();
    let mut second = sources[0].clone();
    second.source_key = "second".to_owned();
    sources.push(second);
    runner(
        scratch.runner(),
        PhaseSet::loopback(),
        available_capacity(),
        "another-source-list",
    )?
    .run_chain(
        &ChainConfig::new(chain_id, sources, true)?,
        CancellationToken::new(),
    )
    .await
    .expect_err("a completed Ingest has no cursor for another source");
    assert_eq!(
        status(&scratch, chain_id, PhaseName::Ingest).await?,
        PhaseStatus::Failed
    );

    let error = redo(&scratch, chain_id, RedoPhase::Phase(PhaseName::Ingest))
        .await
        .expect_err("the interrupted Interpret redo blocks the Ingest redo");
    assert_eq!(error.kind(), ErrorKind::InvalidTransition, "{error}");
    assert!(
        error
            .to_string()
            .contains("waits for a completed Ingest, so let a supervisor start check Ingest first"),
        "{error}"
    );
    assert!(!error.to_string().contains("rerun"), "{error}");

    let error = run_supervisor_once(&scratch, chain_id)
        .await
        .expect_err("the supervisor stops at the operator's redo");
    assert!(error.to_string().contains("--phase interpret"), "{error}");
    assert_eq!(
        status(&scratch, chain_id, PhaseName::Ingest).await?,
        PhaseStatus::Completed
    );
    redo(&scratch, chain_id, RedoPhase::Phase(PhaseName::Interpret)).await?;
    run_supervisor_once(&scratch, chain_id).await?;
    assert_every_phase_completed(&scratch, chain_id, &format!("{chain_id}-block-{TIP}")).await?;
    scratch.cleanup().await
}

/// The logs that this redo compares again are the ones the Ingest redo fetches, so waiting for it
/// could leave both unfinished.
#[tokio::test]
async fn an_ingest_redo_runs_beside_an_unfinished_operator_verify_redo() -> Result<()> {
    const MISMATCH: &str = "block 1 field raw_logs[0].data: ours=0x01, reference=0x02";
    for (chain_id, widened, project_too, reorg) in [
        ("mismatched-verify", false, false, false),
        ("mismatched-verify-widened", true, false, false),
        ("mismatched-verify-project", true, true, false),
        ("mismatched-verify-reorg", true, false, true),
    ] {
        let scratch = chain_settled_by_supervisor_start(chain_id).await?;
        let verify = redo_blocked_in(&scratch, chain_id, PhaseName::Verify).await?;
        if project_too {
            redo_blocked_in(&scratch, chain_id, PhaseName::Project)
                .await?
                .kill(&scratch, chain_id, PhaseName::Project)
                .await?;
        }
        verify.kill(&scratch, chain_id, PhaseName::Verify).await?;
        sqlx::query(
            "UPDATE chain_phase_state
             SET last_error = $2, redo_from_block_number = 1,
                 redo_current_block_number = 1, redo_current_block_hash = $3,
                 redo_target_block_number = $4, redo_target_block_hash = $5
             WHERE chain_id = $1 AND phase_name = 'verify'",
        )
        .bind(chain_id)
        .bind(MISMATCH)
        .bind(format!("{chain_id}-block-1"))
        .bind(TIP)
        .bind(format!("{chain_id}-block-{TIP}"))
        .execute(scratch.pool())
        .await?;
        if widened {
            widen_watch_plan(&scratch, chain_id).await?;
        }
        if reorg {
            publish_fork(&scratch, chain_id).await?;
        }

        redo(&scratch, chain_id, RedoPhase::Phase(PhaseName::Ingest)).await?;
        let verify = row(&scratch, chain_id, PhaseName::Verify).await?;
        for (column, expected) in [
            ("redo_in_progress", serde_json::json!(true)),
            ("last_error", serde_json::json!(MISMATCH)),
            ("redo_from_block_number", serde_json::json!(0)),
            ("redo_to_block_number", serde_json::json!(TIP)),
            ("redo_current_block_number", serde_json::Value::Null),
        ] {
            assert_eq!(verify[column], expected, "{chain_id} {column}: {verify}");
        }
        let stopped = run_supervisor_once(&scratch, chain_id)
            .await
            .expect_err("the supervisor stops at the operator's Verify redo");
        assert!(
            stopped.to_string().contains(&format!(
                "an explicit redo was interrupted; rerun `phase-runner redo --chain {chain_id} \
                 --phase verify --from-block 0 --to-block {TIP}`"
            )),
            "{stopped}"
        );

        redo(&scratch, chain_id, RedoPhase::Phase(PhaseName::Verify)).await?;
        run_supervisor_once(&scratch, chain_id).await?;
        let tip_hash = if reorg {
            fork_hash(chain_id, TIP)
        } else {
            format!("{chain_id}-block-{TIP}")
        };
        assert_every_phase_completed(&scratch, chain_id, &tip_hash).await?;
        scratch.cleanup().await?;
    }
    Ok(())
}
