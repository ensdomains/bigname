use sqlx::{Postgres, Transaction};

use crate::{
    error::{RunnerError, RunnerResult},
    phase::{BlockRange, PhaseName, RunMode},
    redo_rerun::{InterpretRerun, interpret_rerun},
    transitions::{PhaseStateRow, redo_rerun_instruction, row_for},
};

pub(crate) async fn require_recorded_extent(
    transaction: &mut Transaction<'_, Postgres>,
    chain_id: &str,
    phase: PhaseName,
    previous: &PhaseStateRow,
    range: BlockRange,
    full_hash_adoption_validated: bool,
) -> RunnerResult<()> {
    let mut to = previous.current_block_number.ok_or_else(|| {
        RunnerError::data_integrity(format!(
            "cannot redo chain {chain_id} phase {phase}: the phase has no recorded processed extent"
        ))
    })?;
    if phase == PhaseName::Ingest {
        let latest: Option<i64> =
            sqlx::query_scalar("SELECT latest_block_number FROM chain_heads WHERE chain_id = $1")
                .bind(chain_id)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(|error| {
                    RunnerError::database(
                        format!("failed to load the latest ingested head for chain {chain_id}"),
                        error,
                    )
                })?;
        to = latest.unwrap_or(to).max(to);
    }
    let from: Option<i64> = sqlx::query_scalar(
        "
        SELECT min(start_block_number)
        FROM ingest_cursors
        WHERE chain_id = $1
        ",
    )
    .bind(chain_id)
    .fetch_one(&mut **transaction)
    .await
    .map_err(|error| {
        RunnerError::database(
            format!("failed to load recorded redo extent for chain {chain_id} phase {phase}"),
            error,
        )
    })?;
    if (!full_hash_adoption_validated && range.to > to)
        || from.is_some_and(|from| range.from < from)
    {
        let from = from.unwrap_or(0);
        return Err(RunnerError::data_integrity(format!(
            "redo range {}..={} is outside the recorded extent {from}..={to} for chain \
             {chain_id} phase {phase}",
            range.from, range.to
        )));
    }
    Ok(())
}

/// Whether Interpret cannot go on without a flag recomputation: a stale label flag stopped it, or the
/// recomputation itself was interrupted.
pub(crate) fn waits_for_a_recompute(interpret: &PhaseStateRow) -> bool {
    interpret.redo_mode.as_deref() == Some("recompute_flags") || names_a_stale_flag(interpret)
}

fn names_a_stale_flag(interpret: &PhaseStateRow) -> bool {
    interpret
        .last_error
        .as_deref()
        .is_some_and(|error| error.contains(bigname_interpret::NORMALIZATION_STATE_REPAIR_REASON))
}

/// Whether the last failure on an Interpret redo's row is a stale label flag, at which a rerun would
/// stop again. A required redo's row keeps its earlier failures too.
pub(crate) fn stopped_at_a_stale_flag(interpret: &PhaseStateRow) -> bool {
    let last_failure = interpret
        .last_error
        .as_deref()
        .and_then(|error| error.rsplit("last attempt failed: ").next());
    interpret.redo_mode.as_deref() == Some("redo")
        && last_failure.is_some_and(|error| {
            error.contains(bigname_interpret::NORMALIZATION_STATE_REPAIR_REASON)
        })
}

/// Whether this is a flag recomputation over an Interpret redo that stopped at a stale label flag.
/// That redo asks for it, so the recomputation takes the redo over, and records it as required work
/// when it completes.
pub(crate) fn recompute_takes_over(mode: &RunMode, previous: &PhaseStateRow) -> bool {
    matches!(mode, RunMode::RecomputeFlags(_))
        && previous.redo_mode.as_deref() == Some("redo")
        && names_a_stale_flag(previous)
}

pub(crate) async fn require_interrupted_redo_coverage(
    transaction: &mut Transaction<'_, Postgres>,
    rows: &[PhaseStateRow],
    chain_id: &str,
    phase: PhaseName,
    redo_mode: &str,
    takes_over: bool,
    range: BlockRange,
) -> RunnerResult<()> {
    let previous = row_for(rows, phase)?;
    if !previous.redo_in_progress {
        return Ok(());
    }
    let interrupted = previous.requested_redo_range();
    let covered = interrupted
        .is_some_and(|interrupted| range.from <= interrupted.from && range.to >= interrupted.to);
    if covered && (takes_over || previous.redo_mode.as_deref() == Some(redo_mode)) {
        return Ok(());
    }
    let then = " before starting a different redo";
    let instruction = match interrupted {
        Some(BlockRange { from, to }) if takes_over => {
            format!("run recompute-flags over a range that covers {from}..={to}{then}")
        }
        _ if phase == PhaseName::Interpret => {
            match interpret_rerun(transaction, chain_id, rows, previous).await? {
                InterpretRerun::Command { text, caution, .. } => format!("{text}{then}{caution}"),
                InterpretRerun::Refused(reason) => reason,
            }
        }
        _ => {
            let mode = previous.redo_mode.as_deref();
            redo_rerun_instruction(chain_id, phase, mode, interrupted) + then
        }
    };
    Err(RunnerError::data_integrity(format!(
        "chain {chain_id} phase {phase} has an interrupted redo; {instruction}"
    )))
}
