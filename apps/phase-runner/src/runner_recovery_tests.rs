//! `docs/phase-state.md` § Transitions, T13, T14 and T26: `resolve_stopped_phase`, which runs
//! while the phase's advisory lock is held.
use anyhow::{Result, ensure};
use serde_json::{Value, json};

use crate::{
    phase::PhaseName,
    phase_state_table_tests::{
        ACTIVE, PENDING, Row, Scratch, State, completed, expect_state, expect_unchanged,
        operator_redo, paused, read, required_active, required_pending, running, seed,
        unchanged_except, writes,
    },
};

const STOPPED: &str =
    "phase stopped before completion; its advisory lock was free at runner restart";

fn caught_up(row: Row) -> Row {
    row.set("current_block_number", json!(100))
        .set("current_block_hash", json!("h100"))
}

async fn resolve(scratch: &Scratch, chain: &str, phase: PhaseName) -> Result<(Value, Value)> {
    resolve_for(scratch, chain, phase, false).await
}

async fn resolve_for(
    scratch: &Scratch,
    chain: &str,
    phase: PhaseName,
    settle_ingest_run: bool,
) -> Result<(Value, Value)> {
    let before = read(scratch.pool(), chain, phase).await?;
    let mut connection = scratch.pool().acquire().await?;
    super::resolve_stopped_phase(&mut connection, chain, phase, settle_ingest_run).await?;
    drop(connection);
    Ok((before, read(scratch.pool(), chain, phase).await?))
}

#[tokio::test]
async fn a_required_project_redo_stays_active_unless_interpret_owes_one() -> Result<()> {
    let scratch = Scratch::create("phase_state_recovery_project").await?;
    let pool = scratch.pool();
    let interpret = PhaseName::Interpret;
    for (chain, interpret_row, expected) in [
        (
            "project-active-completed",
            completed("project-active-completed", interpret),
            State::RequiredActive,
        ),
        (
            "project-active-operator",
            operator_redo("project-active-operator", interpret),
            State::RequiredActive,
        ),
        (
            "project-active-owed",
            required_pending("project-active-owed", interpret),
            State::RequiredPending,
        ),
    ] {
        let rows = [interpret_row, required_active(chain, PhaseName::Project)];
        seed(pool, chain, &rows).await?;
        let (before, after) = resolve(&scratch, chain, PhaseName::Project).await?;
        expect_state(&after, expected)?;
        unchanged_except(&before, &after, writes::RECOVERY_REDO_OWNER)?;
    }
    scratch.cleanup().await
}

#[tokio::test]
async fn recovery_settles_stopped_runs_and_returns_active_ingest_work_to_pending() -> Result<()> {
    let scratch = Scratch::create("phase_state_recovery").await?;
    let pool = scratch.pool();
    let ingest = PhaseName::Ingest;

    // An active required redo moves back to pending with its range and progress.
    for (chain, row, error) in [
        (
            "recovery-ingest-active",
            required_active("recovery-ingest-active", ingest),
            PENDING.to_owned(),
        ),
        (
            "recovery-ingest-active-failed",
            required_active("recovery-ingest-active-failed", ingest).set(
                "last_error",
                json!(format!("{ACTIVE}; last attempt failed: rpc timeout")),
            ),
            format!("{PENDING}; last attempt failed: rpc timeout"),
        ),
        (
            "recovery-interpret-active",
            required_active("recovery-interpret-active", PhaseName::Interpret),
            PENDING.to_owned(),
        ),
        (
            "recovery-verify-active",
            required_active("recovery-verify-active", PhaseName::Verify),
            PENDING.to_owned(),
        ),
    ] {
        let phase: PhaseName = row.get("phase_name").as_str().unwrap_or_default().parse()?;
        seed(pool, chain, &[row]).await?;
        let (before, after) = resolve(&scratch, chain, phase).await?;
        expect_state(&after, State::RequiredPending)?;
        ensure!(after["last_error"] == json!(error), "{chain}: {after}");
        unchanged_except(&before, &after, writes::RECOVERY_REDO_OWNER)?;
    }
    // A supervisor start leaves a normal Ingest run, which it resumes itself.
    for (chain, row) in [
        (
            "recovery-ingest-pending",
            required_pending("recovery-ingest-pending", ingest),
        ),
        (
            "recovery-ingest-running",
            running("recovery-ingest-running", ingest),
        ),
        (
            "recovery-ingest-operator",
            operator_redo("recovery-ingest-operator", ingest),
        ),
    ] {
        seed(pool, chain, &[row]).await?;
        let (before, after) = resolve(&scratch, chain, ingest).await?;
        expect_unchanged(&before, &after)?;
    }

    // The other finite phases: completed when the cursor reached the target, else failed.
    // Verify is never completed here; a final checkpoint becomes a retained completion.
    let verify = PhaseName::Verify;
    for (chain, row, expected, error) in [
        (
            "recovery-interpret-caught-up",
            caught_up(running(
                "recovery-interpret-caught-up",
                PhaseName::Interpret,
            )),
            State::Completed,
            Value::Null,
        ),
        (
            "recovery-interpret-behind",
            running("recovery-interpret-behind", PhaseName::Interpret),
            State::Failed,
            json!(STOPPED),
        ),
        (
            "recovery-project-paused",
            caught_up(paused("recovery-project-paused", PhaseName::Project)),
            State::Completed,
            Value::Null,
        ),
        (
            "recovery-verify-checkpoint",
            caught_up(running("recovery-verify-checkpoint", verify))
                .set("verification_level", json!("quick_synced")),
            State::RetainedCompletion,
            json!(format!(
                "{}runner stopped after Verify saved its final checkpoint; revalidate retained \
                 verification before completion",
                crate::error::COMPLETED_VALIDATION_FAILURE_PREFIX
            )),
        ),
        (
            "recovery-verify-no-level",
            caught_up(running("recovery-verify-no-level", verify)),
            State::Failed,
            json!(STOPPED),
        ),
    ] {
        let phase: PhaseName = row.get("phase_name").as_str().unwrap_or_default().parse()?;
        seed(pool, chain, &[row]).await?;
        let (before, after) = resolve(&scratch, chain, phase).await?;
        expect_state(&after, expected)?;
        ensure!(after["last_error"] == error, "{chain}: {after}");
        unchanged_except(&before, &after, writes::RECOVERY)?;
    }
    // An operator redo that can be rerun and a finished row stay as they are.
    for (chain, row) in [
        (
            "recovery-interpret-redo",
            operator_redo("recovery-interpret-redo", PhaseName::Interpret),
        ),
        (
            "recovery-completed",
            completed("recovery-completed", PhaseName::Interpret),
        ),
    ] {
        seed(pool, chain, &[row]).await?;
        let (before, after) = resolve(&scratch, chain, PhaseName::Interpret).await?;
        expect_unchanged(&before, &after)?;
    }
    scratch.cleanup().await
}

#[tokio::test]
async fn a_redo_of_another_phase_settles_a_stopped_ingest_run_as_failed() -> Result<()> {
    let scratch = Scratch::create("phase_state_recovery_ingest").await?;
    let ingest = PhaseName::Ingest;
    // A cursor at the target does not show that Ingest wrote its handoff.
    for (chain, row) in [
        (
            "settle-ingest-behind",
            running("settle-ingest-behind", ingest),
        ),
        (
            "settle-ingest-caught-up",
            caught_up(running("settle-ingest-caught-up", ingest)),
        ),
    ] {
        seed(scratch.pool(), chain, &[row]).await?;
        let (before, after) = resolve_for(&scratch, chain, ingest, true).await?;
        expect_state(&after, State::Failed)?;
        ensure!(after["last_error"] == json!(STOPPED), "{chain}: {after}");
        unchanged_except(&before, &after, writes::RECOVERY)?;
    }
    scratch.cleanup().await
}

#[tokio::test]
async fn an_operator_project_redo_behind_a_required_interpret_redo_becomes_required() -> Result<()>
{
    let scratch = Scratch::create("phase_state_recovery_blocked").await?;
    let pool = scratch.pool();
    let (interpret, project) = (PhaseName::Interpret, PhaseName::Project);
    let reason = "required downstream redo: an operator's redo stopped while interpret had a \
                  required redo";
    for (chain, error, expected) in [
        ("blocked-silent", Value::Null, reason.to_owned()),
        (
            "blocked-failed",
            json!("rpc timeout"),
            format!("{reason}; last attempt failed: rpc timeout"),
        ),
    ] {
        let rows = [
            operator_redo(chain, project).set("last_error", error),
            required_pending(chain, interpret),
        ];
        seed(pool, chain, &rows).await?;
        let (before, after) = resolve(&scratch, chain, project).await?;
        expect_state(&after, State::RequiredPending)?;
        ensure!(after["last_error"] == json!(expected), "{chain}: {after}");
        unchanged_except(&before, &after, writes::RECOVERY_REDO_OWNER)?;
    }
    // Without required work before it, the operator can rerun it.
    for (chain, interpret_row) in [
        ("free-completed", completed("free-completed", interpret)),
        ("free-operator", operator_redo("free-operator", interpret)),
    ] {
        seed(pool, chain, &[operator_redo(chain, project), interpret_row]).await?;
        let (before, after) = resolve(&scratch, chain, project).await?;
        expect_unchanged(&before, &after)?;
    }
    scratch.cleanup().await
}

/// The runner would drop a recorded mismatch, or give the level of its own sources to blocks that
/// the operator's redo compared with others.
#[tokio::test]
async fn an_operator_verify_redo_stays_the_operators() -> Result<()> {
    let scratch = Scratch::create("phase_state_recovery_verify").await?;
    let verify = PhaseName::Verify;
    for (chain, error) in [
        ("verify-interrupted", Value::Null),
        (
            "verify-mismatch",
            json!("block 3 field raw_logs[0].data: ours=0x01, reference=0x02"),
        ),
    ] {
        let rows = [
            required_pending(chain, PhaseName::Interpret),
            required_pending(chain, PhaseName::Project),
            operator_redo(chain, verify).set("last_error", error),
        ];
        seed(scratch.pool(), chain, &rows).await?;
        let (before, after) = resolve(&scratch, chain, verify).await?;
        expect_unchanged(&before, &after)?;
    }
    scratch.cleanup().await
}
