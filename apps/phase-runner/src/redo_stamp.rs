use sqlx::{PgConnection, PgPool, Postgres, Transaction};

use crate::{
    error::{RunnerError, RunnerResult},
    phase::{BlockRange, PhaseName},
};

pub const REQUIRED_REDO_PREFIX: &str = "required downstream redo: ";
pub(crate) const REQUIRED_REDO_ACTIVE_PREFIX: &str = "required downstream redo active: ";
const REQUIRED_REDO_OWNER_PREFIX: &str = "required downstream redo";

/// The statement that stamps a required redo on a phase row with none in progress: `$1` the
/// chain, `$2` the phase, `$3..=$4` the range and `$5` the error text, which starts with
/// `REQUIRED_REDO_PREFIX`.
#[doc(hidden)]
pub const CREATE_STAMP: &str = "UPDATE chain_phase_state
     SET redo_attempt_generation = redo_attempt_generation + 1,
         phase_status = 'running', redo_in_progress = true, redo_mode = 'redo',
         redo_previous_phase_status = phase_status,
         redo_previous_last_error = last_error,
         redo_previous_started_at = started_at,
         redo_previous_finished_at = finished_at,
         redo_from_block_number = $3, redo_to_block_number = $4,
         redo_requested_from_block_number = CASE WHEN phase_name = 'project' THEN $3 END,
         redo_requested_to_block_number = CASE WHEN phase_name = 'project' THEN $4 END,
         redo_current_block_number = NULL, redo_current_block_hash = NULL,
         redo_target_block_number = NULL, redo_target_block_hash = NULL,
         redo_source_boundary_markers = NULL,
         redo_manifest_authority_fingerprint = NULL,
         last_error = $5, started_at = now(), finished_at = NULL, updated_at = now()
     WHERE chain_id = $1 AND phase_name = $2
       AND current_block_number >= $3 AND NOT redo_in_progress";

/// The statement that merges a required redo into the one in progress on a phase row: `$1` the
/// chain, `$2` the phase, `$3..=$4` the merged range, `$5..=$6` the requested range and `$7` the
/// error text, which starts with `REQUIRED_REDO_PREFIX`.
///
/// A flag recomputation keeps its mode, because an Interpret redo refuses labels whose flags are
/// stale. The text records that the merged range still needs an Interpret redo, which the
/// recomputation's completion stamps. It is the pending text, also over an active one: a reorg to
/// a shorter chain, or a rewind, can leave the merged range ending above the published head, and
/// Live, which has to fetch those blocks, starts beside a pending redo only.
#[doc(hidden)]
pub const EXTEND_STAMP: &str = "UPDATE chain_phase_state
     SET redo_attempt_generation = redo_attempt_generation + 1,
         redo_requested_from_block_number = CASE WHEN phase_name = 'project'
             THEN LEAST(COALESCE(redo_requested_from_block_number, redo_from_block_number), $5) END,
         redo_requested_to_block_number = CASE WHEN phase_name = 'project'
             THEN GREATEST(COALESCE(redo_requested_to_block_number, redo_to_block_number), $6) END,
         redo_from_block_number = $3, redo_to_block_number = $4,
         redo_current_block_number = NULL, redo_current_block_hash = NULL,
         redo_target_block_number = NULL, redo_target_block_hash = NULL,
         redo_source_boundary_markers = NULL,
         redo_manifest_authority_fingerprint = NULL,
         last_error = CASE
             WHEN redo_mode <> 'recompute_flags' THEN last_error
             WHEN last_error LIKE 'required downstream redo%'
                 THEN replace(last_error, 'required downstream redo active: ',
                              'required downstream redo: ')
             ELSE $7 || COALESCE('; last attempt failed: ' || last_error, '')
         END,
         updated_at = now()
     WHERE chain_id = $1 AND phase_name = $2 AND redo_in_progress";

pub(crate) fn owns_required_redo(message: &str) -> bool {
    message.starts_with(REQUIRED_REDO_OWNER_PREFIX)
}

pub(crate) fn required_redo_owner_pattern() -> String {
    format!("{REQUIRED_REDO_OWNER_PREFIX}%")
}

type RedoStampRow = (Option<i64>, bool, Option<i64>, Option<i64>);

pub(crate) async fn required_range(
    pool: &PgPool,
    chain_id: &str,
    phase: PhaseName,
) -> RunnerResult<Option<BlockRange>> {
    let row: Option<(i64, i64)> = sqlx::query_as(
        "SELECT COALESCE(redo_requested_from_block_number, redo_from_block_number),
                COALESCE(redo_requested_to_block_number, redo_to_block_number)
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = $2 AND redo_in_progress
           AND last_error LIKE $3",
    )
    .bind(chain_id)
    .bind(phase.as_str())
    .bind(required_redo_owner_pattern())
    .fetch_optional(pool)
    .await
    .map_err(|error| {
        RunnerError::database(
            format!("failed to load required redo for chain {chain_id} phase {phase}"),
            error,
        )
    })?;
    row.map(|(from, to)| BlockRange::new(from, to)).transpose()
}

/// Returns a required redo that a process had begun to pending. The caller holds the phase's lock,
/// so that process has ended. A Project one stays as it is unless Interpret has a required redo
/// too: it would keep that redo from starting, and cannot run before it.
pub(crate) async fn return_to_pending(
    connection: &mut PgConnection,
    chain_id: &str,
    phase: PhaseName,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE chain_phase_state
         SET last_error = $3 || substring(last_error FROM char_length($4) + 1),
             updated_at = now()
         WHERE chain_id = $1 AND phase_name = $2 AND redo_in_progress
           AND last_error LIKE $5
           AND (phase_name <> 'project' OR EXISTS (
               SELECT 1 FROM chain_phase_state interpret
               WHERE interpret.chain_id = $1 AND interpret.phase_name = 'interpret'
                 AND interpret.redo_in_progress AND interpret.last_error LIKE $6
           ))",
    )
    .bind(chain_id)
    .bind(phase.as_str())
    .bind(REQUIRED_REDO_PREFIX)
    .bind(REQUIRED_REDO_ACTIVE_PREFIX)
    .bind(format!("{REQUIRED_REDO_ACTIVE_PREFIX}%"))
    .bind(required_redo_owner_pattern())
    .execute(connection)
    .await
    .map(|_| ())
}

pub(crate) async fn stamp_orphaned_suffix(
    transaction: &mut Transaction<'_, Postgres>,
    chain_id: &str,
    from: i64,
) -> RunnerResult<()> {
    let range = BlockRange::new(from, i64::MAX)?;
    for phase in [PhaseName::Interpret, PhaseName::Project, PhaseName::Verify] {
        stamp_required_in_transaction(
            transaction,
            chain_id,
            phase,
            range,
            "canonical head publication orphaned previously readable blocks",
        )
        .await?;
    }
    Ok(())
}

pub(crate) async fn stamp_ingest_redo_dependents(
    transaction: &mut Transaction<'_, Postgres>,
    chain_id: &str,
    range: BlockRange,
) -> RunnerResult<()> {
    for phase in [PhaseName::Interpret, PhaseName::Verify] {
        stamp_required_in_transaction(
            transaction,
            chain_id,
            phase,
            range,
            "ingest redo may change the raw-fact extent",
        )
        .await?;
    }
    Ok(())
}

pub(crate) async fn stamp_required_in_transaction(
    transaction: &mut Transaction<'_, Postgres>,
    chain_id: &str,
    phase: PhaseName,
    requested: BlockRange,
    reason: &str,
) -> RunnerResult<bool> {
    stamp(transaction, chain_id, phase, requested, reason, true).await
}

/// Stamp `requested` without clipping its end to the phase's recorded head: a hash-adopting redo
/// must reach the Ingest handoff even when the phase stands below it.
pub(crate) async fn stamp_unclipped_in_transaction(
    transaction: &mut Transaction<'_, Postgres>,
    chain_id: &str,
    phase: PhaseName,
    requested: BlockRange,
    reason: &str,
) -> RunnerResult<bool> {
    stamp(transaction, chain_id, phase, requested, reason, false).await
}

async fn stamp(
    transaction: &mut Transaction<'_, Postgres>,
    chain_id: &str,
    phase: PhaseName,
    requested: BlockRange,
    reason: &str,
    clip_to_head: bool,
) -> RunnerResult<bool> {
    if !matches!(
        phase,
        PhaseName::Interpret | PhaseName::Project | PhaseName::Verify
    ) {
        return Err(RunnerError::data_integrity(format!(
            "required downstream redo cannot target phase {phase}"
        )));
    }
    let row: Option<RedoStampRow> = sqlx::query_as(
        "SELECT current_block_number, redo_in_progress,
                    redo_from_block_number, redo_to_block_number
             FROM chain_phase_state
             WHERE chain_id = $1 AND phase_name = $2
             FOR UPDATE",
    )
    .bind(chain_id)
    .bind(phase.as_str())
    .fetch_optional(&mut **transaction)
    .await
    .map_err(|error| {
        RunnerError::database(
            format!("failed to lock redo stamp for chain {chain_id} phase {phase}"),
            error,
        )
    })?;
    let Some((Some(current), active, active_from, active_to)) = row else {
        return Ok(false);
    };
    if current < requested.from {
        return Ok(false);
    }
    let through = if clip_to_head {
        current.min(requested.to)
    } else {
        requested.to
    };
    if active {
        extend_active(
            transaction,
            chain_id,
            phase,
            requested.from,
            through,
            active_from,
            active_to,
            reason,
        )
        .await?;
        return Ok(true);
    }
    create_stamp(
        transaction,
        chain_id,
        phase,
        requested.from,
        through,
        reason,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn extend_active(
    transaction: &mut Transaction<'_, Postgres>,
    chain_id: &str,
    phase: PhaseName,
    requested_from: i64,
    through: i64,
    active_from: Option<i64>,
    active_to: Option<i64>,
    reason: &str,
) -> RunnerResult<()> {
    let from = active_from
        .ok_or_else(|| RunnerError::data_integrity("active redo is missing its start block"))?
        .min(requested_from);
    let to = active_to
        .ok_or_else(|| RunnerError::data_integrity("active redo is missing its end block"))?
        .max(through);
    sqlx::query(EXTEND_STAMP)
        .bind(chain_id)
        .bind(phase.as_str())
        .bind(from)
        .bind(to)
        .bind(requested_from)
        .bind(through)
        .bind(format!("{REQUIRED_REDO_PREFIX}{reason}"))
        .execute(&mut **transaction)
        .await
        .map_err(|error| {
            RunnerError::database(
                format!("failed to extend redo stamp for chain {chain_id} phase {phase}"),
                error,
            )
        })?;
    Ok(())
}

async fn create_stamp(
    transaction: &mut Transaction<'_, Postgres>,
    chain_id: &str,
    phase: PhaseName,
    from: i64,
    to: i64,
    reason: &str,
) -> RunnerResult<bool> {
    let result = sqlx::query(CREATE_STAMP)
        .bind(chain_id)
        .bind(phase.as_str())
        .bind(from)
        .bind(to)
        .bind(format!("{REQUIRED_REDO_PREFIX}{reason}"))
        .execute(&mut **transaction)
        .await
        .map_err(|error| {
            RunnerError::database(
                format!("failed to stamp required redo for chain {chain_id} phase {phase}"),
                error,
            )
        })?;
    Ok(result.rows_affected() == 1)
}
