//! When a Verify redo with a reference can begin. It compares the logs of every contract that
//! Interpret has discovered, so none of them may be missing at that time.
use sqlx::{Postgres, Transaction};

use crate::{
    config::{SourceConfig, SourceRole},
    error::{ErrorKind, RunnerError, RunnerResult},
    phase::{BlockRange, PhaseName, RunMode},
    redo_manifest_attestation::has_marker_prefix,
    state::PhaseStatus,
    transitions::{INGEST_FIRST, PhaseStateRow, blocked_by, row_for, stale_content_hash},
};

pub(crate) async fn require_discovered_contracts(
    transaction: &mut Transaction<'_, Postgres>,
    rows: &[PhaseStateRow],
    chain_id: &str,
    range: BlockRange,
    sources: &[SourceConfig],
) -> RunnerResult<()> {
    let has_reference = |source: &SourceConfig| source.role == SourceRole::VerificationOnly;
    if !sources.iter().any(has_reference) {
        return Ok(());
    }
    let interpret = row_for(rows, PhaseName::Interpret)?;
    // An Interpret redo starts by taking back the contracts in its range, and a flag recomputation
    // can take over what it left.
    if interpret
        .redo_from_block_number
        .is_some_and(|from| from <= range.to)
    {
        return Err(blocked_by(transaction, rows, chain_id, PhaseName::Verify, interpret).await?);
    }
    // A contract is watched while the manifest version that discovered it is active.
    let marked = stale_content_hash(rows, PhaseName::Interpret, &RunMode::Normal)?
        .filter(|stale| stale.recorded.as_deref().is_some_and(has_marker_prefix));
    let Some(marked) = marked else {
        return Ok(());
    };
    let interpret = PhaseName::Interpret;
    // Interpret cannot adopt the change before the logs that it added to the watch plan are loaded.
    let next = if row_for(rows, PhaseName::Ingest)?.status()? == PhaseStatus::Completed {
        crate::content_hash_refusal::refusal(transaction, rows, chain_id, interpret, marked)
            .await?
            .to_string()
    } else {
        INGEST_FIRST.to_owned()
    };
    Err(RunnerError::new(
        ErrorKind::InvalidTransition,
        format!(
            "cannot start phase verify for chain {chain_id} before Interpret has adopted the \
             manifest change, because contracts that it discovered can be missing; {next}"
        ),
    ))
}
