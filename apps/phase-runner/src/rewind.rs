use sqlx::PgPool;

use crate::{
    database::RunnerDatabase,
    error::{RunnerError, RunnerResult},
    heads::{BlockMarker, HeadMarkers, publish_heads},
    phase::{BlockRange, PhaseName, RunMode},
    phase_lock::PhaseLock,
    redo_manifest_attestation::{has_marker_prefix, token_to_attest},
    redo_stamp::{REQUIRED_REDO_PREFIX, owns_required_redo},
    state::PhaseStatus,
    transitions::{
        PhaseStateRow, expected_content_hash, lock_chain_phase_state, redo_rerun_instruction,
        row_for, stale_content_hash,
    },
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RewindOutcome {
    pub previous: BlockMarker,
    pub ancestor: BlockMarker,
}

pub async fn rewind_to_ancestor(
    database: &RunnerDatabase,
    chain_id: &str,
    ancestor: BlockMarker,
) -> RunnerResult<RewindOutcome> {
    let locks = acquire_writer_locks(database, chain_id).await?;
    let result = rewind_with_lock(database.pool(), chain_id, ancestor).await;
    let release = release_writer_locks(locks).await;
    match (result, release) {
        (Ok(outcome), Ok(())) => Ok(outcome),
        (Ok(_), Err(error)) => Err(error),
        (Err(error), Ok(())) => Err(error),
        (Err(error), Err(release_error)) => {
            Err(error.with_secondary("release phase locks after rewind", release_error))
        }
    }
}

async fn acquire_writer_locks(
    database: &RunnerDatabase,
    chain_id: &str,
) -> RunnerResult<Vec<PhaseLock>> {
    let mut locks = Vec::new();
    for phase in [
        PhaseName::Ingest,
        PhaseName::Interpret,
        PhaseName::Project,
        PhaseName::Live,
    ] {
        match PhaseLock::acquire(database.connect_options(), chain_id, phase).await {
            Ok(lock) => locks.push(lock),
            Err(error) => {
                return match release_writer_locks(locks).await {
                    Ok(()) => Err(error),
                    Err(release_error) => Err(error.with_secondary(
                        "release acquired phase locks after rewind was refused",
                        release_error,
                    )),
                };
            }
        }
    }
    Ok(locks)
}

async fn release_writer_locks(mut locks: Vec<PhaseLock>) -> RunnerResult<()> {
    let mut failure: Option<RunnerError> = None;
    while let Some(lock) = locks.pop() {
        if let Err(error) = lock.release().await {
            failure = Some(match failure {
                None => error,
                Some(previous) => previous.with_secondary("release another rewind lock", error),
            });
        }
    }
    failure.map_or(Ok(()), Err)
}

async fn rewind_with_lock(
    pool: &PgPool,
    chain_id: &str,
    ancestor: BlockMarker,
) -> RunnerResult<RewindOutcome> {
    let stored: Option<(String, String)> = sqlx::query_as(
        "
        SELECT block_hash, canonicality_state::text
        FROM chain_lineage
        WHERE chain_id = $1
          AND block_number = $2
          AND block_hash = $3
        ",
    )
    .bind(chain_id)
    .bind(ancestor.number)
    .bind(&ancestor.hash)
    .fetch_optional(pool)
    .await
    .map_err(|error| {
        RunnerError::database(
            format!("failed to load rewind ancestor for chain {chain_id}"),
            error,
        )
    })?;
    match stored.as_ref().map(|(_, state)| state.as_str()) {
        Some("canonical" | "safe" | "finalized") => {}
        Some(state) => {
            return Err(RunnerError::data_integrity(format!(
                "rewind ancestor {} at block {} for chain {chain_id} is {state}, not on the \
                 readable path",
                ancestor.hash, ancestor.number
            )));
        }
        None => {
            return Err(RunnerError::data_integrity(format!(
                "rewind ancestor {} at block {} is not stored for chain {chain_id}",
                ancestor.hash, ancestor.number
            )));
        }
    }

    type HeadRow = (
        i64,
        String,
        Option<i64>,
        Option<String>,
        Option<i64>,
        Option<String>,
    );
    let row: Option<HeadRow> = sqlx::query_as(
        "
        SELECT latest_block_number,
               latest_block_hash,
               safe_block_number,
               safe_block_hash,
               finalized_block_number,
               finalized_block_hash
        FROM chain_heads
        WHERE chain_id = $1
        ",
    )
    .bind(chain_id)
    .fetch_optional(pool)
    .await
    .map_err(|error| {
        RunnerError::database(
            format!("failed to load current head before rewinding chain {chain_id}"),
            error,
        )
    })?;
    let (latest_number, latest_hash, safe_number, safe_hash, finalized_number, finalized_hash) =
        row.ok_or_else(|| {
            RunnerError::data_integrity(format!(
                "cannot rewind chain {chain_id} without published head markers"
            ))
        })?;
    let previous = BlockMarker::new(latest_number, latest_hash)?;
    if ancestor.number >= previous.number {
        return Err(RunnerError::data_integrity(format!(
            "rewind ancestor block {} must be below current head {} for chain {chain_id}",
            ancestor.number, previous.number
        )));
    }
    let safe = paired_marker(safe_number, safe_hash, "safe")?;
    let finalized = paired_marker(finalized_number, finalized_hash, "finalized")?;
    if safe
        .as_ref()
        .is_some_and(|marker| marker.number > ancestor.number)
    {
        return Err(RunnerError::data_integrity(format!(
            "cannot rewind chain {chain_id} below safe block {}",
            safe.as_ref().expect("checked safe marker").number
        )));
    }
    require_recoverable_rewind(pool, chain_id, ancestor.number).await?;
    publish_heads(
        pool,
        chain_id,
        &HeadMarkers {
            latest: ancestor.clone(),
            safe,
            finalized,
        },
    )
    .await?;
    Ok(RewindOutcome { previous, ancestor })
}

/// Refuses a rewind that would leave a redo ending above the readable head with nothing to bring
/// that end back. Only Live fetches rewound blocks again.
async fn require_recoverable_rewind(
    pool: &PgPool,
    chain_id: &str,
    ancestor: i64,
) -> RunnerResult<()> {
    let rows = load_phase_state(pool, chain_id).await?;
    let ingest = row_for(&rows, PhaseName::Ingest)?;
    // Required Ingest work can recover its readable suffix through Live intake, whatever
    // Interpret and Project hold.
    if ingest.redo_in_progress && ingest.last_error.as_deref().is_some_and(owns_required_redo) {
        return Ok(());
    }
    let mut reason = unrecoverable_interpret(pool, chain_id, &rows, ancestor).await?;
    if ingest.redo_in_progress {
        let range = retained_range(chain_id, ingest)?;
        let above = range.to > ancestor;
        // No other redo and no supervised run gets past an unfinished operator Ingest redo.
        if above || reason.is_some() {
            reason = Some(format!(
                "interrupted ingest redo {}..{} {}; {} to complete it before rewinding",
                range.from,
                range.to,
                if above {
                    "would be left ending above the readable head"
                } else {
                    "has to finish before the other work that this rewind waits for"
                },
                redo_rerun_instruction(chain_id, PhaseName::Ingest, None, Some(range))
            ));
        }
    }
    reason.map_or(Ok(()), |reason| {
        Err(RunnerError::data_integrity(format!(
            "cannot rewind chain {chain_id} to ancestor block {ancestor}: {reason}"
        )))
    })
}

/// Why the rewind would leave Interpret work that nothing finishes, with the way out.
async fn unrecoverable_interpret(
    pool: &PgPool,
    chain_id: &str,
    rows: &[PhaseStateRow],
    ancestor: i64,
) -> RunnerResult<Option<String>> {
    let interpret = row_for(rows, PhaseName::Interpret)?;
    let project = row_for(rows, PhaseName::Project)?;
    // The rewind stamp widens an Interpret redo through Interpret's recorded head.
    if interpret
        .redo_to_block_number
        .max(interpret.current_block_number)
        <= Some(ancestor)
    {
        return Ok(None);
    }
    // An Interpret redo starts only beside a completed Ingest, which a start with other sources
    // marks as failed until the runner has checked it again.
    let ingest_completed = row_for(rows, PhaseName::Ingest)?.status()? == PhaseStatus::Completed;
    let ingest_first = if ingest_completed {
        ""
    } else {
        "let the runner complete Ingest, then "
    };
    let rerun = if interpret.redo_in_progress {
        Some(interpret_rerun(pool, chain_id, rows, interpret).await?)
    } else {
        None
    };
    // For a required Interpret redo, Live starts only while it is pending.
    let pending = interpret
        .last_error
        .as_deref()
        .is_some_and(|owner| owner.starts_with(REQUIRED_REDO_PREFIX));
    // Nothing finishes a recomputation that this binary refuses to resume, pending or not.
    if let Some(rerun) = rerun
        .as_ref()
        .filter(|rerun| !pending || matches!(rerun, InterpretRerun::Refused(_)))
    {
        let range = retained_range(chain_id, interpret)?;
        // The operator reruns a flag recomputation, also one that a required redo was stamped onto.
        let required = interpret.redo_mode.as_deref() == Some("redo")
            && interpret
                .last_error
                .as_deref()
                .is_some_and(owns_required_redo);
        return Ok(Some(format!(
            "interrupted interpret redo {}..{} would be left ending above the readable head{}",
            range.from,
            range.to,
            match rerun {
                // A supervised run resumes its own redo once Ingest is completed. A rerun after
                // that would derive the range twice.
                InterpretRerun::Command { attests: false, .. } if required && !ingest_completed =>
                    "; the runner finishes it itself, so let it complete Project, after any redo \
                     that it asks for, stop it, then rewind"
                        .to_owned(),
                InterpretRerun::Command { text, caution, .. } =>
                    format!("; {ingest_first}{text} to complete it before rewinding{caution}"),
                InterpretRerun::Refused(reason) => format!(", and {reason}"),
            }
        )));
    }
    // Live starts beside a completed Project or one with a pending required redo, and the rewind
    // records that redo only on a Project that has reached the rewound blocks.
    if project.status()? == PhaseStatus::Completed
        || project.redo_in_progress
        || project.current_block_number > Some(ancestor)
    {
        return Ok(None);
    }
    let (first, caution) = match &rerun {
        // The runner runs the pending redo itself, but it attests nothing.
        Some(InterpretRerun::Command {
            text,
            attests: true,
            caution,
        }) => (format!("{ingest_first}{text} and then "), *caution),
        _ => (String::new(), ""),
    };
    Ok(Some(format!(
        "Interpret has read past it, and Live cannot fetch the blocks above it again before \
         Project has completed; {first}let the runner complete Project, after any redo that it \
         asks for, stop it, then rewind{caution}"
    )))
}

async fn load_phase_state(pool: &PgPool, chain_id: &str) -> RunnerResult<Vec<PhaseStateRow>> {
    let failed = |error| {
        RunnerError::database(
            format!("failed to load the phases before rewinding chain {chain_id}"),
            error,
        )
    };
    let mut transaction = pool.begin().await.map_err(failed)?;
    let rows = lock_chain_phase_state(&mut transaction, chain_id).await?;
    transaction.rollback().await.map_err(failed)?;
    Ok(rows)
}

fn retained_range(chain_id: &str, row: &PhaseStateRow) -> RunnerResult<BlockRange> {
    row.requested_redo_range().ok_or_else(|| {
        RunnerError::data_integrity(format!(
            "retained {} redo for chain {chain_id} is missing its range before rewind",
            row.phase_name
        ))
    })
}

/// How the runner would take a rerun of the Interpret redo recorded on its row now. A manifest
/// sync or another binary since the redo began can ask for more than the redo began with.
enum InterpretRerun {
    Command {
        text: String,
        attests: bool,
        caution: &'static str,
    },
    Refused(String),
}

async fn interpret_rerun(
    pool: &PgPool,
    chain_id: &str,
    rows: &[PhaseStateRow],
    interpret: &PhaseStateRow,
) -> RunnerResult<InterpretRerun> {
    let range = retained_range(chain_id, interpret)?;
    let redo_mode = interpret.redo_mode.as_deref();
    let text = redo_rerun_instruction(chain_id, PhaseName::Interpret, redo_mode, Some(range));
    if redo_mode == Some("recompute_flags") {
        let mode = RunMode::RecomputeFlags(range);
        let Some(stale) = stale_content_hash(rows, PhaseName::Interpret, &mode)? else {
            return Ok(InterpretRerun::Command {
                text,
                attests: false,
                caution: "",
            });
        };
        return Ok(InterpretRerun::Refused(format!(
            "this binary refuses to resume that flag recomputation, because phase {} records {}",
            stale.recorded_phase,
            stale.recorded.as_deref().unwrap_or("no content hash")
        )));
    }
    let recorded = interpret.input_content_hash.as_deref();
    let caution = if recorded.is_some_and(has_marker_prefix) {
        "; the manifest authority changed, so review the watch-set coverage before attesting it; \
         if that range is refused, the refusal names the full range to redo"
    } else if recorded != Some(expected_content_hash(PhaseName::Interpret)) {
        "; if that range is refused, the refusal names the full range to redo"
    } else {
        ""
    };
    let token = token_to_attest(pool, chain_id, recorded).await?;
    Ok(InterpretRerun::Command {
        attests: token.is_some(),
        text: match token {
            Some(token) => format!("{text} and --attest-watch-set-coverage {token}"),
            None => text,
        },
        caution,
    })
}

fn paired_marker(
    number: Option<i64>,
    hash: Option<String>,
    label: &str,
) -> RunnerResult<Option<BlockMarker>> {
    match (number, hash) {
        (Some(number), Some(hash)) => BlockMarker::new(number, hash).map(Some),
        (None, None) => Ok(None),
        _ => Err(RunnerError::data_integrity(format!(
            "stored {label} head has only a number or only a hash"
        ))),
    }
}
