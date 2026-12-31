use sqlx::{PgPool, Postgres, Transaction};

use crate::{
    error::{ErrorKind, RunnerError, RunnerResult},
    phase::{BlockRange, PhaseName},
    redo_manifest_attestation::AttestedManifestAuthority,
    transitions::PhaseStateRow,
};

type AuditRow = (String, String, String, String, i64, i64, String, String);

// An active redo matches its audit when its range covers the audited one: a resume after a
// deploy with another interpreter content hash widens the run to the full range and keeps the
// audit row's attested range (`record_or_resume`).
// PostgreSQL `now()` is the transaction timestamp, so `audit.attested_at` equals
// `phase.started_at` because the audit insert and redo begin share one transaction.
// No writer may change `started_at` while `redo_in_progress` remains true, including an
// interpreter content hash rotation (docs/glossary.md#interpreter-content-hash) that
// resets redo progress. If that changes, resume can skip the token gate and replay
// telemetry; the raw-data coverage check still runs. A flag recomputation that takes a
// stopped redo over is the exception: the audited redo ends there, and the one that its
// completion records covers the same blocks without the token.
const PENDING_GENERATION_QUERY: &str = "SELECT audit.generation_token
     FROM manifest_authority_attestations audit
     JOIN chain_phase_state phase
       ON phase.chain_id = audit.chain_id
      AND phase.phase_name = audit.phase_name
      AND phase.redo_in_progress
      AND phase.redo_from_block_number <= audit.redo_from_block_number
      AND phase.redo_to_block_number >= audit.redo_to_block_number
      AND phase.started_at = audit.attested_at
     WHERE audit.chain_id = $1
     ORDER BY audit.attested_at DESC, audit.generation_token
     LIMIT 1";

pub(crate) fn matches_active_redo(
    previous: &PhaseStateRow,
    redo_mode: &str,
    range: BlockRange,
) -> bool {
    previous.redo_in_progress
        && previous.redo_mode.as_deref() == Some(redo_mode)
        && previous.redo_from_block_number == Some(range.from)
        && previous.redo_to_block_number == Some(range.to)
}

pub(crate) struct ManifestAuthorityAttestationAudit {
    chain_id: String,
    phase_name: String,
    generation_token: String,
    authority_fingerprint: String,
    redo_from_block_number: i64,
    redo_to_block_number: i64,
    attested_by: String,
    attested_at: String,
    replayed: bool,
}

impl ManifestAuthorityAttestationAudit {
    pub(crate) const fn replayed(&self) -> bool {
        self.replayed
    }

    pub(crate) fn generation_token(&self) -> &str {
        &self.generation_token
    }

    pub(crate) const fn range(&self) -> BlockRange {
        BlockRange {
            from: self.redo_from_block_number,
            to: self.redo_to_block_number,
        }
    }

    pub(crate) fn emit(&self) {
        tracing::error!(
            event = "manifest_authority_watch_set_coverage_attested",
            chain_id = self.chain_id,
            phase = self.phase_name,
            redo_from_block = self.redo_from_block_number,
            redo_to_block = self.redo_to_block_number,
            authority_fingerprint = self.authority_fingerprint,
            generation_token = self.generation_token,
            attested_by = self.attested_by,
            attested_at = self.attested_at,
            replayed = self.replayed,
            "OPERATOR ATTESTATION: manifest-authority redo began after watch-set coverage review"
        );
    }
}

pub(crate) async fn persist(
    transaction: &mut Transaction<'_, Postgres>,
    chain_id: &str,
    attestation: AttestedManifestAuthority,
    attested_by: &str,
) -> RunnerResult<ManifestAuthorityAttestationAudit> {
    let row: AuditRow = sqlx::query_as(
        "INSERT INTO manifest_authority_attestations (
             chain_id, phase_name, generation_token, authority_fingerprint,
             redo_from_block_number, redo_to_block_number, attested_by
         ) VALUES ($1, 'interpret', $2, $3, $4, $5, $6)
         RETURNING chain_id, phase_name, generation_token, authority_fingerprint,
                   redo_from_block_number, redo_to_block_number, attested_by,
                   attested_at::text",
    )
    .bind(chain_id)
    .bind(attestation.generation_token)
    .bind(attestation.authority_fingerprint)
    .bind(attestation.range.from)
    .bind(attestation.range.to)
    .bind(attested_by)
    .fetch_one(&mut **transaction)
    .await
    .map_err(|error| {
        RunnerError::database(
            format!(
                "failed to record manifest-authority attestation for chain {chain_id} phase {}",
                PhaseName::Interpret
            ),
            error,
        )
    })?;
    Ok(from_row(row, false))
}

pub(crate) async fn record_or_resume(
    transaction: &mut Transaction<'_, Postgres>,
    chain_id: &str,
    attestation: Option<AttestedManifestAuthority>,
    requested_range: BlockRange,
    same_active_redo: bool,
    supplied_generation: Option<&str>,
    attested_by: &str,
) -> RunnerResult<Option<ManifestAuthorityAttestationAudit>> {
    if let Some(attestation) = attestation {
        return persist(transaction, chain_id, attestation, attested_by)
            .await
            .map(Some);
    }
    let Some(generation) = supplied_generation else {
        return Ok(None);
    };
    let audit = pending_for_restart_locked(transaction, chain_id, generation)
        .await?
        .ok_or_else(|| {
            RunnerError::data_integrity(format!(
                "active manifest-authority attestation {generation} for chain {chain_id} \
                 disappeared during locked redo begin"
            ))
        })?;
    let covers = requested_range.from <= audit.redo_from_block_number
        && requested_range.to >= audit.redo_to_block_number;
    if !same_active_redo && !(covers && interpreter_rotated(transaction, chain_id).await?) {
        return Err(RunnerError::new(
            ErrorKind::Configuration,
            format!(
                "--attest-watch-set-coverage invalidation token {generation} for chain \
                 {chain_id} belongs to active audited Interpret redo range {}..={}, but this \
                 command resolves to {}..={}; re-run the exact active audited range",
                audit.redo_from_block_number,
                audit.redo_to_block_number,
                requested_range.from,
                requested_range.to
            ),
        ));
    }
    Ok(Some(audit))
}

/// Whether the Interpret row records another interpreter content hash than this binary's, not a
/// marker: the redo resumes under a new binary, which runs the full range over the audited one.
async fn interpreter_rotated(
    transaction: &mut Transaction<'_, Postgres>,
    chain_id: &str,
) -> RunnerResult<bool> {
    let recorded: Option<Option<String>> = sqlx::query_scalar(
        "SELECT input_content_hash FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'interpret'",
    )
    .bind(chain_id)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(|error| {
        RunnerError::database(
            format!("failed to read the Interpret content hash of chain {chain_id}"),
            error,
        )
    })?;
    Ok(recorded.flatten().is_some_and(|hash| {
        !crate::redo_manifest_attestation::has_marker_prefix(&hash)
            && hash != crate::transitions::expected_content_hash(PhaseName::Interpret)
    }))
}

pub(crate) async fn pending_for_restart_locked(
    transaction: &mut Transaction<'_, Postgres>,
    chain_id: &str,
    generation_token: &str,
) -> RunnerResult<Option<ManifestAuthorityAttestationAudit>> {
    let row: Option<AuditRow> = sqlx::query_as(
        "SELECT audit.chain_id, audit.phase_name, audit.generation_token,
                audit.authority_fingerprint, audit.redo_from_block_number,
                audit.redo_to_block_number, audit.attested_by, audit.attested_at::text
         FROM manifest_authority_attestations audit
         JOIN chain_phase_state phase
           ON phase.chain_id = audit.chain_id
          AND phase.phase_name = audit.phase_name
          AND phase.redo_in_progress
          AND phase.redo_from_block_number <= audit.redo_from_block_number
          AND phase.redo_to_block_number >= audit.redo_to_block_number
          AND phase.started_at = audit.attested_at
         WHERE audit.chain_id = $1
           AND audit.generation_token = $2",
    )
    .bind(chain_id)
    .bind(generation_token)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(|error| {
        RunnerError::database(
            format!("failed to load durable manifest-authority attestation for chain {chain_id}"),
            error,
        )
    })?;
    Ok(row.map(|row| from_row(row, true)))
}

/// The range the Interpret redo that discharged invalidation token `generation_token` attested.
pub(crate) async fn attested_range(
    transaction: &mut Transaction<'_, Postgres>,
    chain_id: &str,
    generation_token: &str,
) -> RunnerResult<Option<BlockRange>> {
    let row: Option<(i64, i64)> = sqlx::query_as(
        "SELECT redo_from_block_number, redo_to_block_number
         FROM manifest_authority_attestations
         WHERE chain_id = $1 AND phase_name = 'interpret' AND generation_token = $2",
    )
    .bind(chain_id)
    .bind(generation_token)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(|error| {
        RunnerError::database(
            format!("failed to load the attested manifest-authority range for chain {chain_id}"),
            error,
        )
    })?;
    row.map(|(from, to)| BlockRange::new(from, to)).transpose()
}

pub(crate) async fn pending_generation(
    pool: &PgPool,
    chain_id: &str,
) -> RunnerResult<Option<String>> {
    sqlx::query_scalar(PENDING_GENERATION_QUERY)
        .bind(chain_id)
        .fetch_optional(pool)
        .await
        .map_err(|error| {
            RunnerError::database(
                format!(
                    "failed to load active manifest-authority attestation for chain {chain_id}"
                ),
                error,
            )
        })
}

pub(crate) async fn pending_generation_locked(
    transaction: &mut Transaction<'_, Postgres>,
    chain_id: &str,
) -> RunnerResult<Option<String>> {
    sqlx::query_scalar(PENDING_GENERATION_QUERY)
        .bind(chain_id)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(|error| {
            RunnerError::database(
                format!(
                    "failed to recheck active manifest-authority attestation for chain {chain_id}"
                ),
                error,
            )
        })
}

fn from_row(row: AuditRow, replayed: bool) -> ManifestAuthorityAttestationAudit {
    ManifestAuthorityAttestationAudit {
        chain_id: row.0,
        phase_name: row.1,
        generation_token: row.2,
        authority_fingerprint: row.3,
        redo_from_block_number: row.4,
        redo_to_block_number: row.5,
        attested_by: row.6,
        attested_at: row.7,
        replayed,
    }
}
