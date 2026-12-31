//! The flag recomputation that has to come first when an Interpret redo stopped at a stale label
//! flag, at which a rerun would stop again.
use bigname_domain::normalization::ENS_NORMALIZER_VERSION;
use sqlx::{Postgres, Transaction};

use crate::{
    error::{RunnerError, RunnerResult},
    phase::{BlockRange, PhaseName, RunMode},
    redo_rerun::InterpretRerun,
    transitions::{PhaseStateRow, stale_content_hash},
};

/// The recomputation, or None while no flag is stale at which the redo stopped.
pub(crate) async fn recomputation(
    transaction: &mut Transaction<'_, Postgres>,
    chain_id: &str,
    rows: &[PhaseStateRow],
    interpret: &PhaseStateRow,
    recorded: BlockRange,
) -> RunnerResult<Option<InterpretRerun>> {
    let named = named_by_the_failure(interpret);
    if named.is_empty() {
        return Ok(None);
    }
    let command = |chain: &str, from: i64, to: i64, caution| InterpretRerun::Command {
        text: format!(
            "run `phase-runner redo --chain {chain} --phase recompute-flags --from-block {from} \
             --to-block {to}`"
        ),
        attests: false,
        caution,
    };
    let stale = stale_flags(transaction, chain_id, &named).await?;
    let elsewhere = stale.iter().find(|(chain, ..)| chain != chain_id);
    if let Some((chain, Some(first), Some(last))) = elsewhere {
        let caution = "; that redo stopped at a stale label flag that this other chain observed \
                       last, so rerun it afterwards";
        return Ok(Some(command(chain, *first, *last, caution)));
    }
    let Some((_, first, last)) = stale.first() else {
        return Ok(None);
    };
    let mode = RunMode::RecomputeFlags(recorded);
    match stale_content_hash(rows, PhaseName::Interpret, &mode)? {
        None => Ok(Some(command(
            chain_id,
            first.map_or(recorded.from, |first| first.min(recorded.from)),
            last.map_or(recorded.to, |last| last.max(recorded.to)),
            "; that redo stopped at a stale label flag, and the recomputation takes it over",
        ))),
        // The redo adopts this binary's hash first, and stops there again.
        Some(changed) if changed.recorded_phase == PhaseName::Interpret => Ok(None),
        Some(changed) => Ok(Some(InterpretRerun::Refused(format!(
            "it stopped at a stale label flag, and this binary refuses the flag recomputation \
             that it needs, because phase {} records {}",
            changed.recorded_phase,
            changed.recorded.as_deref().unwrap_or("no content hash")
        )))),
    }
}

/// The label hashes or name ids in the last failure on the redo's row, if that was a stale flag. A
/// required redo's row keeps its earlier failures too.
fn named_by_the_failure(interpret: &PhaseStateRow) -> Vec<&str> {
    interpret
        .last_error
        .as_deref()
        .filter(|_| interpret.redo_mode.as_deref() == Some("redo"))
        .and_then(|error| error.rsplit("last attempt failed: ").next())
        .filter(|error| error.contains(bigname_interpret::NORMALIZATION_STATE_REPAIR_REASON))
        .and_then(|error| {
            error
                .split_once("conflicting batch rows [")?
                .1
                .split_once(']')
        })
        .map(|(named, _)| {
            named
                .split(", ")
                .filter_map(|row| Some(row.split_once('=')?.1))
        })
        .map_or_else(Vec::new, Iterator::collect)
}

/// For each chain, the blocks over which a recomputation finds those of the named flags that are
/// stale. All chains share their labels. An imported label has no chain, and any one finds it.
async fn stale_flags(
    transaction: &mut Transaction<'_, Postgres>,
    chain_id: &str,
    named: &[&str],
) -> RunnerResult<Vec<(String, Option<i64>, Option<i64>)>> {
    sqlx::query_as(
        "SELECT COALESCE(chain_id, $2), min(block_number), max(block_number)
         FROM (
             SELECT provenance ->> 'chain_id' AS chain_id,
                    (provenance ->> 'block_number')::bigint AS block_number
             FROM label_preimages
             WHERE labelhash = ANY($1) AND normalizer_version <> $3
             UNION ALL
             SELECT chain_id, block_number
             FROM name_surfaces
             WHERE logical_name_id = ANY($1) AND chain_id = $2 AND normalizer_version <> $3
         ) stale
         GROUP BY 1
         ORDER BY 1",
    )
    .bind(named)
    .bind(chain_id)
    .bind(ENS_NORMALIZER_VERSION)
    .fetch_all(&mut **transaction)
    .await
    .map_err(|error| {
        RunnerError::database(
            format!("failed to find the stale label flags that stopped chain {chain_id}"),
            error,
        )
    })
}
