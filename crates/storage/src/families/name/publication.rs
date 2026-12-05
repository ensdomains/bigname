//! The family marker a composed read describes: whether a chain's publication is servable, and
//! its block and admission when it is.
use anyhow::{Context, Result};
use sqlx::{PgConnection, PgPool, Row, types::time::OffsetDateTime};

use super::{FamilyPublication, FamilyPublicationUnavailable};
use crate::{ReadDb, families::control::cutover::Admission};

/// The family marker of `chain_id`, the publication a composed row describes, when it is
/// servable: `live`, written by this build's interpreter, on the readable lineage, and not
/// overlapped by pending Interpret/Project redo (snapshot_selection/project.rs). None otherwise.
pub async fn load_family_publication(
    pool: &PgPool,
    chain_id: &str,
) -> Result<Option<FamilyPublication>> {
    let mut conn = pool
        .acquire()
        .await
        .context("failed to acquire a connection for the family marker")?;
    publication(&mut conn, chain_id).await
}

/// The publication of `chain_id` read on `conn`, or [`FamilyPublicationUnavailable`] when its
/// marker is not servable. A family read that is not keyed by a name (the address and record
/// readers) checks its chains with it.
pub(crate) async fn servable_publication(
    conn: &mut PgConnection,
    chain_id: &str,
) -> Result<FamilyPublication> {
    match publication(conn, chain_id).await? {
        Some(publication) => Ok(publication),
        None => Err(FamilyPublicationUnavailable {
            chain_id: chain_id.to_owned(),
        }
        .into()),
    }
}

/// Every chain's publication, or [`FamilyPublicationUnavailable`] for the first chain whose
/// marker is not servable (or `none` when no marker exists): an address read that found no rows
/// cannot tell an empty answer from families still being built otherwise.
pub(crate) async fn all_servable_publications(
    conn: &mut PgConnection,
) -> Result<Vec<FamilyPublication>> {
    let chains: Vec<String> = sqlx::query_scalar(
        "/* storage:families.name.marker_chains */
         SELECT chain_id FROM bigname_phase.project_family_marker ORDER BY chain_id",
    )
    .fetch_all(&mut *conn)
    .await
    .context("failed to list the family markers")?;
    if chains.is_empty() {
        return Err(FamilyPublicationUnavailable {
            chain_id: "none".to_owned(),
        }
        .into());
    }
    let mut out = Vec::with_capacity(chains.len());
    for chain_id in chains {
        out.push(servable_publication(conn, &chain_id).await?);
    }
    Ok(out)
}

/// The servable publications of `chain_ids`, refusing with [`FamilyPublicationUnavailable`]
/// unless every chain has one. A read that may find no name to compose (an empty walk, a name
/// with no surface) checks the chains it was asked about with it, so a rebuild answers stale
/// rather than an empty or missing result.
pub(crate) async fn ensure_published(
    conn: &mut PgConnection,
    chain_ids: &[String],
) -> Result<Vec<FamilyPublication>> {
    let mut out = Vec::with_capacity(chain_ids.len());
    for chain_id in chain_ids {
        let Some(publication) = publication(conn, chain_id).await? else {
            return Err(FamilyPublicationUnavailable {
                chain_id: chain_id.clone(),
            }
            .into());
        };
        out.push(publication);
    }
    Ok(out)
}

/// [`ensure_published`] on the caller's snapshot, or on its own for a pool.
pub async fn ensure_family_publications(
    db: impl Into<ReadDb<'_>>,
    chain_ids: &[String],
) -> Result<Vec<FamilyPublication>> {
    let mut snapshot = db.into().snapshot().await?;
    let publications = ensure_published(&mut snapshot, chain_ids).await?;
    snapshot.close().await?;
    Ok(publications)
}

/// The chain's servable marker, by the fence's rule (`servable_family_marker`).
pub(crate) async fn publication(
    conn: &mut PgConnection,
    chain_id: &str,
) -> Result<Option<FamilyPublication>> {
    let row = sqlx::query(concat!(
        "/* storage:families.name.publication */
         SELECT marker.chain_id, marker.current_block_number, marker.current_block_hash,
                marker.block_timestamp, to_jsonb(marker.block_timestamp) AS block_timestamp_json,
                marker.root_registry, marker.since_block, marker.admission_manifests",
        crate::snapshot_selection::servable_family_marker!(),
        crate::snapshot_selection::family_inputs_not_in_redo!()
    ))
    .bind(chain_id)
    .bind(bigname_content_hash::PROJECTION_CONTENT_HASH)
    .fetch_optional(conn)
    .await
    .with_context(|| format!("failed to load the family marker of {chain_id}"))?;
    row.map(|row| {
        Ok(FamilyPublication {
            chain_id: row.try_get("chain_id")?,
            block_number: row.try_get("current_block_number")?,
            block_hash: row.try_get("current_block_hash")?,
            block_timestamp: row.try_get::<OffsetDateTime, _>("block_timestamp")?,
            block_timestamp_json: row.try_get("block_timestamp_json")?,
            admission: row
                .try_get::<Option<String>, _>("root_registry")?
                .map(|root_registry| -> Result<Admission> {
                    Ok(Admission {
                        root_registry,
                        since_block: row.try_get("since_block")?,
                    })
                })
                .transpose()?,
            admission_manifests: row.try_get("admission_manifests")?,
        })
    })
    .transpose()
}
