//! The command that finishes an interrupted Interpret redo, for the starts and the rewind that wait
//! for it.
use sqlx::{Postgres, Transaction};

use crate::{
    error::{RunnerError, RunnerResult},
    phase::{BlockRange, PhaseName, RunMode},
    redo_extent::stopped_at_a_stale_flag,
    redo_hash_adoption::full_hash_range,
    redo_manifest_attestation::{has_marker_prefix, token_to_attest},
    transitions::{
        PhaseStateRow, expected_content_hash, redo_rerun_instruction, stale_content_hash,
    },
};

/// How the runner would take a rerun of the Interpret redo recorded on its row now. A manifest
/// sync or another binary since the redo began can ask for more than the redo began with.
pub(crate) enum InterpretRerun {
    Command {
        text: String,
        attests: bool,
        caution: &'static str,
    },
    Refused(String),
}

pub(crate) async fn interpret_rerun(
    transaction: &mut Transaction<'_, Postgres>,
    chain_id: &str,
    rows: &[PhaseStateRow],
    interpret: &PhaseStateRow,
) -> RunnerResult<InterpretRerun> {
    let recorded_range = retained_range(chain_id, interpret)?;
    let redo_mode = interpret.redo_mode.as_deref();
    let command =
        |range| redo_rerun_instruction(chain_id, PhaseName::Interpret, redo_mode, Some(range));
    let mode = RunMode::RecomputeFlags(recorded_range);
    if stopped_at_a_stale_flag(interpret) {
        let BlockRange { from, to } = recorded_range;
        match stale_content_hash(rows, PhaseName::Interpret, &mode)? {
            None => {
                return Ok(InterpretRerun::Command {
                    text: format!(
                        "run `phase-runner redo --chain {chain_id} --phase recompute-flags \
                         --from-block {from} --to-block {to}`"
                    ),
                    attests: false,
                    caution: "; that redo stopped at a stale label flag, so the range must also \
                              reach the block that first showed the label",
                });
            }
            // The redo adopts this binary's hash first, and stops there again.
            Some(stale) if stale.recorded_phase == PhaseName::Interpret => {}
            Some(stale) => {
                return Ok(InterpretRerun::Refused(format!(
                    "it stopped at a stale label flag, and this binary refuses the flag \
                     recomputation that it needs, because phase {} records {}",
                    stale.recorded_phase,
                    stale.recorded.as_deref().unwrap_or("no content hash")
                )));
            }
        }
    }
    if redo_mode == Some("recompute_flags") {
        let Some(stale) = stale_content_hash(rows, PhaseName::Interpret, &mode)? else {
            return Ok(InterpretRerun::Command {
                text: command(recorded_range),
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
    let recorded_hash = interpret.input_content_hash.as_deref();
    let (range, caution) = if recorded_hash.is_some_and(has_marker_prefix) {
        (
            recorded_range,
            "; the manifest authority changed, so review the watch-set coverage before attesting \
             it; if that range is refused, the refusal names the full range to redo",
        )
    } else if recorded_hash == Some(expected_content_hash(PhaseName::Interpret)) {
        (recorded_range, "")
    } else {
        // Only the full range adopts another content hash.
        let head = interpret.current_block_number;
        match full_hash_range(transaction, chain_id, PhaseName::Interpret, head, true).await? {
            Some(full) => (full, ""),
            None => (
                recorded_range,
                "; if that range is refused, the refusal names the full range to redo",
            ),
        }
    };
    let token = token_to_attest(transaction, chain_id, recorded_hash).await?;
    let text = command(range);
    Ok(InterpretRerun::Command {
        attests: token.is_some(),
        text: match token {
            Some(token) => format!("{text} and --attest-watch-set-coverage {token}"),
            None => text,
        },
        caution,
    })
}

pub(crate) fn retained_range(chain_id: &str, row: &PhaseStateRow) -> RunnerResult<BlockRange> {
    row.requested_redo_range().ok_or_else(|| {
        RunnerError::data_integrity(format!(
            "retained {} redo for chain {chain_id} is missing its range",
            row.phase_name
        ))
    })
}
