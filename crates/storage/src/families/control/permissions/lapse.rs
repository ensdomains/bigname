//! Which registrations serve no permission rows because they expired.
//!
//! Interpret writes the same path-expiry release when an ENSv2 entry's own expiry passes and
//! when an ancestor of its name expires. The registry honours the roles on a token until the
//! entry's own expiry, whatever happens to the name above it, so a path-expiry release drops the
//! rows of a resource only while its F16 entry is not a registered, unexpired one.
//! (upstream: .refs/ens_v2_sepolia_20261207/contracts/src/registry/PermissionedRegistry.sol:L352-L354 @ ens_v2_sepolia_20261207@2d1a5f27)
//! (upstream: .refs/ens_v2_sepolia_20261207/contracts/src/registry/PermissionedRegistry.sol:L669-L680 @ ens_v2_sepolia_20261207@2d1a5f27)
use std::collections::BTreeSet;

use anyhow::{Context, Result};
use sqlx::PgConnection;

use super::rows_for;
use crate::families::control::{
    lifecycle::{Clock, view::registration_lapsed},
    rows::{Maxima, text},
};

/// The resources of `ids` whose registration lapsed at the publication `clock` describes.
pub(super) async fn lapsed_registrations(
    conn: &mut PgConnection,
    chain_id: &str,
    clock: &Clock,
    ids: &[String],
) -> Result<BTreeSet<String>> {
    let mut lapsed: BTreeSet<String> = rows_for(
        conn,
        "/* storage:families.control.permissions.key_states */ SELECT to_jsonb(state)
         FROM bigname_phase.project_lifecycle_key_state state
         WHERE state.chain_id = $1 AND state.resource_id = ANY($2::uuid[])",
        chain_id,
        ids,
    )
    .await?
    .iter()
    .filter(|row| registration_lapsed(&Maxima::from_row(row)))
    .filter_map(|row| text(row, "resource_id"))
    .collect();
    if lapsed.is_empty() {
        return Ok(lapsed);
    }
    let released: Vec<&String> = lapsed.iter().collect();
    let live: Vec<String> = sqlx::query_scalar(
        "/* storage:families.control.permissions.live_entries */ SELECT entry.resource_id::text
         FROM bigname_phase.project_ens_v2_entry_owner entry
         WHERE entry.chain_id = $1 AND entry.resource_id = ANY($2::uuid[])
           AND entry.status = 'registered' AND entry.expiry > $3::numeric",
    )
    .bind(chain_id)
    .bind(&released)
    .bind(clock.timestamp_seconds)
    .fetch_all(&mut *conn)
    .await
    .context("failed to load the live registry entries of released registrations")?;
    for resource in &live {
        lapsed.remove(resource);
    }
    Ok(lapsed)
}
