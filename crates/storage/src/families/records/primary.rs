//! Primary-name claims over the families at the family publication:
//! the reverse claim of each (address, namespace, coin type) tuple from F12 (`reverse.rs`) at
//! the family publication, overlaid with the tuple's hydration from the F12 hydration columns
//! (`project_reverse_tuple.hydrated_name`, `attempt_block`, `attempt_hash`): a hydration
//! whose attempt block is no longer on canonical lineage is
//! not read, and the pre-hydration claim is served.
//!
//! Hydration is applied only while its prepared reverse node and resolver still match the
//! current claim and its attempt block remains canonical. Replay can preserve hydration
//! columns while changing a pointer, so attempt lineage alone does not establish that match.
//!
//! A coin type 60 read whose `addr.reverse` node has no nonzero resolver serves the namespace's
//! `default.reverse` claim (coin type 2147483648) when that tuple exists. A nonzero resolver
//! answers alone, whatever name the projection holds for it.
//!
//! The public tuple has no chain; the stored family tuple has one. A namespace's tuples live on one
//! chain, which the read takes from the family rows.
use std::collections::BTreeMap;

use anyhow::{Context, Result};
use serde_json::{Value, json};
use sqlx::{PgConnection, Row};

use super::reverse::{load_family_reverse_claim_on, node_resolver};
use crate::{
    PrimaryNameClaimStatus, PrimaryNameCurrentSnapshot,
    families::name::{FamilyPublication, servable_publication},
};

const HYDRATION: &str = "canonical_head_multicall_hydration";
/// ENSIP-19 `default.reverse` coin type.
/// (upstream: .refs/ens_v1/contracts/utils/ENSIP19.sol:L10 @ ens_v1@91c966f)
const DEFAULT_COIN_TYPE: &str = "2147483648";
const ZERO_ADDRESS: &str = "0x0000000000000000000000000000000000000000";

#[path = "primary/batch.rs"]
pub(super) mod batch;

#[cfg(test)]
#[path = "primary/batch_tests.rs"]
mod batch_tests;

/// `load_primary_name_current_snapshot` over the families.
pub async fn load_family_primary_name_snapshot(
    db: impl Into<crate::ReadDb<'_>>,
    address: &str,
    namespace: &str,
    coin_type: &str,
) -> Result<Option<PrimaryNameCurrentSnapshot>> {
    let keys = [(namespace.to_owned(), coin_type.to_owned())];
    Ok(load_family_primary_name_snapshots(db, address, &keys)
        .await?
        .remove(&keys[0]))
}

/// `load_primary_name_current_snapshots` over the families, read in one snapshot.
pub async fn load_family_primary_name_snapshots(
    db: impl Into<crate::ReadDb<'_>>,
    address: &str,
    keys: &[(String, String)],
) -> Result<BTreeMap<(String, String), PrimaryNameCurrentSnapshot>> {
    let mut snapshot = db.into().snapshot().await?;
    let out = load_family_primary_name_snapshots_on(&mut snapshot, address, keys, None).await?;
    snapshot.close().await?;
    Ok(out)
}

/// The same tuple read on a caller's family snapshot, shared by reverse pagination.
pub(crate) async fn load_family_primary_name_snapshots_on(
    conn: &mut PgConnection,
    address: &str,
    keys: &[(String, String)],
    selected_chains: Option<&[String]>,
) -> Result<BTreeMap<(String, String), PrimaryNameCurrentSnapshot>> {
    let mut out = BTreeMap::new();
    if keys.is_empty() {
        return Ok(out);
    }
    let address = address.to_ascii_lowercase();
    let mut publications: BTreeMap<String, FamilyPublication> = BTreeMap::new();
    for (namespace, coin_type) in keys {
        let loaded = load_tuple(
            conn,
            &mut publications,
            &address,
            namespace,
            coin_type,
            selected_chains,
        )
        .await?;
        // The ENSv2 Universal Resolver's reverse order: a nonzero resolver on the `addr.reverse`
        // node answers alone, so the `default.reverse` name is served only without one.
        // (upstream: .refs/ens_v1/contracts/universalResolver/RegistryUtils.sol:L33-L37 @ ens_v1@91c966f)
        // (upstream: .refs/ens_v2_sepolia_20261001/contracts/src/universalResolver/AbstractNormalizedUniversalResolver.sol:L247-L249 @ ens_v2_sepolia_20261001@07e55a05)
        let addr_tuple = loaded.is_some();
        let mut claim = loaded;
        if coin_type == "60" && !claim.as_ref().is_some_and(has_resolver) {
            let fallback = load_tuple(
                conn,
                &mut publications,
                &address,
                namespace,
                DEFAULT_COIN_TYPE,
                selected_chains,
            )
            .await?;
            // Without a projected tuple (a node claimed through a registrar no manifest
            // admits), the registry projection still holds the node's resolver.
            if let Some(mut fallback) = fallback
                && (addr_tuple
                    || !addr_reverse_has_resolver(conn, &fallback, &address, namespace).await?)
            {
                fallback.row.coin_type = coin_type.clone();
                claim = Some(fallback);
            }
        }
        if let Some(claim) = claim {
            out.insert((namespace.clone(), coin_type.clone()), claim);
        }
    }
    Ok(out)
}

/// The claim of one stored tuple, stamped and hydrated. `None` when the tuple is absent.
async fn load_tuple(
    conn: &mut PgConnection,
    publications: &mut BTreeMap<String, FamilyPublication>,
    address: &str,
    namespace: &str,
    coin_type: &str,
    selected_chains: Option<&[String]>,
) -> Result<Option<PrimaryNameCurrentSnapshot>> {
    let chains: Vec<String> = sqlx::query_scalar(
        "/* storage:families.records.primary_tuple_chains */
         SELECT chain_id FROM bigname_phase.project_reverse_tuple
         WHERE address = $1 AND namespace = $2 AND coin_type = $3
           AND reverse_position IS NOT NULL
           AND ($4::text[] IS NULL OR chain_id = ANY($4))
         ORDER BY chain_id",
    )
    .bind(address)
    .bind(namespace)
    .bind(coin_type)
    .bind(selected_chains)
    .fetch_all(&mut *conn)
    .await
    .context("failed to find the chain of a reverse tuple")?;
    let Some(chain_id) = chains.first() else {
        // The caller's namespace publication fence covers an absent tuple. Requiring
        // unrelated chains here would reject a healthy, explicitly scoped request.
        return Ok(None);
    };
    if !publications.contains_key(chain_id) {
        let publication = servable_publication(&mut *conn, chain_id).await?;
        publications.insert(chain_id.clone(), publication);
    }
    let Some(claim) =
        load_family_reverse_claim_on(&mut *conn, chain_id, address, namespace, coin_type).await?
    else {
        return Ok(None);
    };
    let mut claim = claim.snapshot;
    stamp(&mut claim, &publications[chain_id]);
    hydrate(&mut *conn, chain_id, &mut claim).await?;
    Ok(Some(claim))
}

/// Whether the projected registry or resource pointer of `<address>.addr.reverse`, on the chain of
/// `claim`, names a nonzero resolver.
async fn addr_reverse_has_resolver(
    conn: &mut PgConnection,
    claim: &PrimaryNameCurrentSnapshot,
    address: &str,
    namespace: &str,
) -> Result<bool> {
    let Some(chain_id) = claim
        .row
        .claim_provenance
        .get("chain_id")
        .and_then(Value::as_str)
    else {
        return Ok(false);
    };
    let label = address.strip_prefix("0x").unwrap_or(address);
    let node = format!(
        "{:#x}",
        crate::ens_namehash_label_bytes(&[label.as_bytes(), b"addr", b"reverse"])
    );
    Ok(node_resolver(conn, chain_id, namespace, &node)
        .await?
        .is_some_and(|resolver| !resolver.is_empty() && resolver != ZERO_ADDRESS))
}

/// Whether the claim's reverse node has a nonzero resolver.
fn has_resolver(claim: &PrimaryNameCurrentSnapshot) -> bool {
    claim
        .row
        .claim_provenance
        .get("resolver_address")
        .and_then(Value::as_str)
        .is_some_and(|resolver| !resolver.is_empty() && resolver != ZERO_ADDRESS)
}

/// The publication target the served claim provenance carries (and its read filter checks).
fn stamp(claim: &mut PrimaryNameCurrentSnapshot, publication: &FamilyPublication) {
    if let Value::Object(provenance) = &mut claim.row.claim_provenance {
        provenance.insert(
            "target_block_number".into(),
            json!(publication.block_number),
        );
        provenance.insert("target_block_hash".into(), json!(publication.block_hash));
    }
}

/// Overlay the tuple's hydrated name when its attempt block is on canonical lineage.
async fn hydrate(
    conn: &mut PgConnection,
    chain_id: &str,
    claim: &mut PrimaryNameCurrentSnapshot,
) -> Result<()> {
    let row = sqlx::query(
        "/* storage:families.records.primary_hydration */
         SELECT CASE WHEN octet_length(tuple.hydrated_name) <= $7 THEN tuple.hydrated_name END
                    AS hydrated_name,
                octet_length(tuple.hydrated_name) > $7 AS hydrated_name_over_bound,
                tuple.attempt_block, tuple.attempt_hash, tuple.baseline
         FROM bigname_phase.project_reverse_tuple tuple
         WHERE tuple.address = $1 AND tuple.namespace = $2 AND tuple.coin_type = $3
           AND tuple.chain_id = $4 AND tuple.hydrated_name IS NOT NULL
           AND tuple.baseline IS NOT NULL
           AND (tuple.baseline ->> 'reverse_node') IS NOT DISTINCT FROM $5::text
           AND (tuple.baseline ->> 'resolver_address') IS NOT DISTINCT FROM $6::text
           AND EXISTS (
               SELECT 1 FROM bigname_phase.chain_lineage lineage
               WHERE lineage.chain_id = tuple.chain_id
                 AND lineage.block_number = tuple.attempt_block
                 AND lineage.block_hash = tuple.attempt_hash
                 AND lineage.canonicality_state IN ('canonical', 'safe', 'finalized')
           )",
    )
    .bind(&claim.row.address)
    .bind(&claim.row.namespace)
    .bind(&claim.row.coin_type)
    .bind(chain_id)
    .bind(
        claim
            .row
            .claim_provenance
            .get("reverse_node")
            .and_then(Value::as_str),
    )
    .bind(
        claim
            .row
            .claim_provenance
            .get("resolver_address")
            .and_then(Value::as_str),
    )
    .bind(MAX_HYDRATED_NAME_BYTES)
    .fetch_optional(&mut *conn)
    .await
    .context("failed to load the reverse tuple hydration")?;
    match row {
        Some(row) => apply_hydration(chain_id, claim, &row),
        None => Ok(()),
    }
}

/// A hydrated name over the name input bound is not loaded: both hydration statements select it as
/// null and flag it, and it is served as an invalid claim with no raw name.
pub(super) const MAX_HYDRATED_NAME_BYTES: i32 =
    bigname_domain::name_input::MAX_NAME_INPUT_BYTES as i32;

fn apply_hydration(
    chain_id: &str,
    claim: &mut PrimaryNameCurrentSnapshot,
    row: &sqlx::postgres::PgRow,
) -> Result<()> {
    let over_bound: bool = row.try_get("hydrated_name_over_bound")?;
    let name: Option<String> = if over_bound {
        None
    } else {
        Some(row.try_get("hydrated_name")?)
    };
    let block: i64 = row.try_get("attempt_block")?;
    let hash: String = row.try_get("attempt_hash")?;
    let prepared_baseline: Value = row.try_get("baseline")?;
    let baseline = json!({
        "claim_status": claim.row.claim_status.as_str(),
        "raw_claim_name": claim.row.raw_claim_name,
        "claim_name_is_normalized": claim.claim_name_is_normalized,
        "unsupported_reason": prepared_baseline.get("unsupported_reason").cloned().unwrap_or(Value::Null),
    });
    // The served classification of a hydrated name.
    let (status, raw, normalized) = match name {
        None => (PrimaryNameClaimStatus::InvalidName, None, false),
        Some(name) if name.trim().is_empty() => (PrimaryNameClaimStatus::NotFound, None, false),
        Some(name) => match bigname_domain::normalization::normalize_name(&name) {
            Ok(normalized) => {
                let exact = normalized.normalized_name.as_bytes() == name.as_bytes();
                (PrimaryNameClaimStatus::Success, Some(name), exact)
            }
            Err(_) => (PrimaryNameClaimStatus::InvalidName, Some(name), false),
        },
    };
    claim.row.claim_status = status;
    claim.row.raw_claim_name = raw;
    claim.claim_name_is_normalized = normalized;
    claim.normalized_claim_name =
        crate::normalized_claim_name(status, normalized, claim.row.raw_claim_name.as_deref());
    if let Value::Object(provenance) = &mut claim.row.claim_provenance {
        provenance.insert(
            HYDRATION.into(),
            json!({
                "source": "multicall_at_canonical_head",
                "chain_id": chain_id,
                "block_number": block,
                "block_hash": hash,
                "resolver_address": prepared_baseline.get("resolver_address"),
                "reverse_node": prepared_baseline.get("reverse_node"),
                "baseline": baseline,
            }),
        );
    }
    Ok(())
}
