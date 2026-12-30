use std::collections::BTreeMap;

#[cfg(test)]
#[path = "resolvers/generation_test_hooks.rs"]
pub(crate) mod generation_test_hooks;

#[path = "resolvers/collections.rs"]
mod collections;
pub(crate) use collections::{get_resolver_links, get_resolver_roles};

#[path = "resolvers/records.rs"]
mod records;
pub(crate) use records::get_resolver_records;

#[path = "resolvers/role_holder.rs"]
mod role_holder;
pub(crate) use role_holder::get_resolvers;

use axum::{
    Json,
    extract::{Path, State},
};
use bigname_storage::{
    NameCurrentListCursor, NameCurrentListCursorValue, NameCurrentListRow, ResolverCurrentRow,
    SelectedSnapshot, SnapshotPositionRequirement, SnapshotSelectionScope,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tracing::error;

use super::support::parse_evm_address;
use crate::AppState;

#[path = "resolvers/bound_names_cursor.rs"]
mod bound_names_cursor;
pub(crate) use bound_names_cursor::{
    BoundNamesCursorBinding, bound_names_next_cursor, bound_names_storage_cursor,
    check_bound_names_cursor_shape,
};

#[path = "resolvers/link_items.rs"]
mod link_items;

#[path = "resolvers/role_grants.rs"]
mod role_grants;

#[path = "resolvers/snapshot_checks.rs"]
mod snapshot_checks;
use snapshot_checks::{
    require_phase_name_snapshot, require_phase_target_snapshot, revalidate_project_generations,
};

use super::{
    Envelope, NameRecord, PRODUCT_PIPELINE_TERMS, Page, QueryParamAllowlist, SnapshotReadResource,
    StrictQueryParams, V2Error, V2Result, api_error_to_v2, build_name_record,
    contains_boundary_vocabulary, encode_at_token, numeric_to_slug, resolve_v2_snapshot_for,
    snapshot_meta, snapshot_slot_for_slug,
    vocab::{Completeness, Resolver, Status},
};

const BOUND_NAMES_SORT_TOKEN: &str = "name_asc";

#[cfg(test)]
tokio::task_local! {
    static BOUND_COUNT_CAP: u64;
}

/// Runs `future` with `cap` in place of [`RESOLVER_BOUND_COUNT_CAP`].
#[cfg(test)]
pub(crate) async fn with_bound_count_cap<F: std::future::Future>(cap: u64, future: F) -> F::Output {
    BOUND_COUNT_CAP.scope(cap, future).await
}

/// `include=total_count` on the resolver overview counts at most this many bound names and
/// reports `bound_names.page.total_count=null` above it. The largest resolvers bind millions of
/// names, and the count reads one summary row and runs one surface probe for each name it
/// counts, as a page does for each row. It matches the `/v1/events` emitter opt-in cap.
const RESOLVER_BOUND_COUNT_CAP: u64 = 100_000;

fn bound_count_cap() -> u64 {
    #[cfg(test)]
    if let Ok(cap) = BOUND_COUNT_CAP.try_with(|cap| *cap) {
        return cap;
    }
    RESOLVER_BOUND_COUNT_CAP
}

pub(crate) struct ResolverQueryParams;

impl QueryParamAllowlist for ResolverQueryParams {
    const ALLOWED: &'static [&'static str] = &["at", "finality", "cursor", "page_size", "include"];
}

pub(crate) type ResolverQuery = StrictQueryParams<ResolverQueryParams>;

/// The resolver overview: its identity, its mirror declaration and the names bound to it. It
/// carries no section counts or samples; the `/links` and `/roles` collections page
/// those rows with exact totals (docs/api-v1-routes.md, the resolver overview).
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub(crate) struct ResolverOverview {
    pub(crate) chain_id: u64,
    pub(crate) address: String,
    /// Present only for a declared ENSv1 mirror resolver: the ENSv1 registry it reads.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) mirror: Option<ResolverMirror>,
    pub(crate) bound_names: BoundNames,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub(crate) struct ResolverMirror {
    pub(crate) kind: String,
    pub(crate) registry: Resolver,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub(crate) struct BoundNames {
    pub(crate) data: Vec<NameRecord>,
    pub(crate) page: Page,
}

pub(crate) async fn get_resolver(
    Path((chain_id, address)): Path<(String, String)>,
    params: ResolverQuery,
    State(state): State<AppState>,
) -> V2Result<Json<Envelope<ResolverOverview>>> {
    let params = params.into_inner();
    let (numeric_chain_id, chain_id_slug) = parse_numeric_chain_id(&chain_id)?;
    let total_count = bound_names_include(&params.include)?;
    let normalized_address = parse_evm_address(&address, "address").map_err(api_error_to_v2)?;
    // A cursor this list could not have written is refused before anything is read; only its
    // `at` pin, which needs the selected snapshot, is compared once the snapshot is selected.
    check_bound_names_cursor_shape(
        params.cursor.as_deref(),
        &BoundNamesCursorBinding {
            chain_id: numeric_chain_id,
            resolver_address: &normalized_address,
            namespace: params.namespace.as_deref(),
            sort: BOUND_NAMES_SORT_TOKEN,
            at: None,
        },
        params.at.is_some(),
    )?;
    // Admitted without the cursor: a bound-names cursor binds no publication (`list_cursor`), so
    // only a publication during this read refuses it, with a retry.
    let mut publication = super::collection_snapshot::CollectionSnapshot::capture_for_namespace(
        &state,
        None,
        Some(resolver_namespace(chain_id_slug)?),
    )
    .await?;

    let scope = resolver_snapshot_scope(chain_id_slug)?;
    // Family bound names describe only their publication, including an empty page. A served
    // resolver row can retain an older target, so checking returned rows alone is insufficient.
    let require_selected_head = true;
    let selected_snapshot = resolve_v2_snapshot_for(
        &state.pool,
        &scope,
        params.at.as_ref(),
        params.finality,
        SnapshotReadResource::Resolver,
    )
    .await?;
    // The cursor binds `at` only when the request pinned it; a latest continuation reads the
    // publication current when it runs.
    let at_token = params
        .at
        .is_some()
        .then(|| encode_at_token(&selected_snapshot));
    let cursor_binding = BoundNamesCursorBinding {
        chain_id: numeric_chain_id,
        resolver_address: &normalized_address,
        namespace: params.namespace.as_deref(),
        sort: BOUND_NAMES_SORT_TOKEN,
        at: at_token.as_deref(),
    };
    let storage_cursor = params
        .cursor
        .as_deref()
        .map(|cursor| bound_names_storage_cursor(cursor, &cursor_binding))
        .transpose()?;
    // A cursor pinned to `at` is tied to that block: once a later block is published,
    // the continuation is stale, whatever rows the later block changed. A same-block rebuild is
    // not detected; the cursor holds no generation (`list_cursor`).
    if storage_cursor.is_some() && params.at.is_some() {
        let published = publication.block_bounds().get(chain_id_slug).copied();
        let pinned = selected_snapshot
            .chain_positions
            .as_map()
            .values()
            .find(|position| position.chain_id == chain_id_slug)
            .map(|position| position.block_number);
        if published
            .zip(pinned)
            .is_none_or(|(published, pinned)| published > pinned)
        {
            return Err(V2Error::stale(
                "resolver data is unavailable at the selected historical position",
            ));
        }
    }

    let project_generations =
        load_resolver_project_generations(&state.pool, &selected_snapshot, require_selected_head)
            .await?;
    revalidate_project_generations(
        &state,
        &mut publication,
        &selected_snapshot,
        &project_generations,
        params.at.is_some(),
        "served resolver data changed while the request was being read",
    )
    .await?;
    let row = bigname_storage::load_phase_resolver_current(
        publication.conn().await?,
        chain_id_slug,
        &normalized_address,
    )
    .await
    .map_err(super::name_rows_error(SnapshotReadResource::Resolver, |_| {
        V2Error::internal_error(format!(
            "failed to load resolver data for chain_id {chain_id_slug} address {normalized_address}"
        ))
    }))?;
    let Some(row) = row else {
        if !require_selected_head {
            return Err(V2Error::stale(
                "resolver data is unavailable at the selected historical position",
            ));
        }
        return Err(V2Error::not_found(format!(
            "resolver {normalized_address} was not found on chain {numeric_chain_id}"
        )));
    };
    require_phase_target_snapshot(&row.chain_positions, &row.chain_id, &selected_snapshot)?;
    let (bound_name_rows, storage_next_cursor, bound_names_total) = load_bound_name_rows(
        publication.conn().await?,
        chain_id_slug,
        params.namespace.as_deref(),
        storage_cursor.as_ref(),
        params.page_size,
        numeric_chain_id,
        &normalized_address,
        total_count,
    )
    .await?;
    for bound_name_row in &bound_name_rows {
        require_phase_name_snapshot(bound_name_row, &selected_snapshot)?;
    }

    let next_cursor = storage_next_cursor
        .as_ref()
        .map(|cursor| bound_names_next_cursor(cursor, &cursor_binding));
    let has_more = next_cursor.is_some();
    let mut bound_name_records = bound_name_rows
        .iter()
        .map(|row| build_bound_name_record(row, numeric_chain_id))
        .collect::<V2Result<Vec<_>>>()?;
    super::name_record::fill_wrapper_expiries(
        publication.conn().await?,
        bound_name_records
            .iter_mut()
            .filter_map(|record| record.ens_v1.as_mut()),
    )
    .await?;
    super::name_record::tokens::apply_records(
        publication.conn().await?,
        &mut bound_name_records,
        &selected_snapshot,
    )
    .await?;
    let bound_names = BoundNames {
        data: bound_name_records,
        page: Page {
            cursor: params.cursor.clone(),
            next_cursor,
            page_size: params.page_size,
            total_count: bound_names_total,
            has_more,
        },
    };
    let mut meta = snapshot_meta(&selected_snapshot)?;
    if let Some(reason) = unsupported_section_reason(&row.declared_summary, "bindings")? {
        // The names with a current registration are listed all the same.
        meta.completeness = Some(Completeness::Partial);
        meta.unsupported_fields = Some(vec!["bound_names".to_owned()]);
        meta.unsupported_reason = Some(reason);
    }
    let data = build_resolver_overview(row, numeric_chain_id, bound_names);
    publication.finish(&state).await?;

    Ok(Json(Envelope {
        data,
        page: None,
        meta,
    }))
}

async fn load_resolver_project_generations(
    pool: &sqlx::PgPool,
    selected: &SelectedSnapshot,
    require_selected_head: bool,
) -> V2Result<BTreeMap<String, String>> {
    if require_selected_head {
        super::lookup::head::load_selected_project_generations(pool, selected).await
    } else {
        super::lookup::head::load_project_generations(pool, selected).await
    }
}

pub(crate) fn build_resolver_overview(
    row: ResolverCurrentRow,
    chain_id: u64,
    bound_names: BoundNames,
) -> ResolverOverview {
    let mirror = resolver_mirror(&row.declared_summary, chain_id);
    ResolverOverview {
        chain_id,
        address: row.resolver_address,
        mirror,
        bound_names,
    }
}

fn resolver_mirror(declared_summary: &Value, chain_id: u64) -> Option<ResolverMirror> {
    let mirror = declared_summary.get("classification")?.get("mirror")?;
    let address = mirror.get("mirrored_registry_address")?.as_str()?;
    Some(ResolverMirror {
        kind: "ensv1_registry".to_owned(),
        registry: Resolver {
            chain_id,
            address: address.to_ascii_lowercase(),
        },
    })
}

pub(crate) fn build_bound_name_record(
    row: &NameCurrentListRow,
    chain_id: u64,
) -> V2Result<NameRecord> {
    build_name_record(&row.row, None, Some(chain_id), Status::Ok)
}

/// Whether the request asks for `page.total_count`, the only expansion the overview serves.
fn bound_names_include(include: &[String]) -> V2Result<bool> {
    let mut total_count = false;
    for value in include {
        match value.as_str() {
            "total_count" => total_count = true,
            _ => {
                return Err(V2Error::invalid_input(
                    "include must contain only total_count",
                ));
            }
        }
    }
    Ok(total_count)
}

#[allow(clippy::too_many_arguments)]
async fn load_bound_name_rows(
    conn: &mut sqlx::PgConnection,
    chain_id_slug: &str,
    namespace: Option<&str>,
    cursor: Option<&NameCurrentListCursor>,
    page_size: u64,
    chain_id: u64,
    resolver_address: &str,
    total_count: bool,
) -> V2Result<(
    Vec<NameCurrentListRow>,
    Option<NameCurrentListCursor>,
    Option<u64>,
)> {
    let limit = page_size.saturating_add(1) as i64;
    let cap = bound_count_cap();
    let loaded = bigname_storage::families::name::load_family_bound_names(
        conn,
        chain_id_slug,
        resolver_address,
        namespace,
        cursor,
        limit,
        total_count,
        Some(cap),
    )
    .await
    .map_err(crate::v2::name_rows_error(
        SnapshotReadResource::Resolver,
        |_| {
            V2Error::internal_error(format!(
                "failed to load bound names for resolver {resolver_address} on chain {chain_id}"
            ))
        },
    ))?;
    // A count above the cap read `cap + 1` names, not the whole list.
    let total = loaded.total_count.filter(|count| *count <= cap);
    let mut rows = loaded
        .rows
        .into_iter()
        .map(|bound| {
            let order_name = bound.order_name;
            let row = NameCurrentListRow {
                row: bound.row,
                labelhash: None,
                token_id: None,
                owner: None,
                created_at: None,
                registration_date: None,
                expiry_date: None,
                resolver_address: Some(resolver_address.to_owned()),
            };
            (row, order_name)
        })
        .collect::<Vec<_>>();
    let target_len = page_size as usize;
    let has_more = rows.len() > target_len;
    rows.truncate(target_len);
    let next_cursor = has_more
        .then(|| {
            rows.last()
                .map(|(row, order_name)| bound_name_cursor_after(row, order_name))
        })
        .flatten();
    Ok((
        rows.into_iter().map(|(row, _)| row).collect(),
        next_cursor,
        total,
    ))
}

/// The cursor after `row`: the listing continues from its order name, which can differ from
/// the name it is shown under.
fn bound_name_cursor_after(row: &NameCurrentListRow, order_name: &str) -> NameCurrentListCursor {
    NameCurrentListCursor {
        sort_value: NameCurrentListCursorValue::Name(row.row.canonical_display_name.clone()),
        namespace: row.row.namespace.clone(),
        normalized_name: order_name.to_owned(),
        namehash: row.row.namehash.clone(),
    }
}

pub(crate) fn parse_numeric_chain_id(value: &str) -> V2Result<(u64, &'static str)> {
    let value = value.trim();
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(invalid_chain_id());
    }

    let chain_id = value.parse::<u64>().map_err(|_| invalid_chain_id())?;
    let slug = numeric_to_slug(chain_id).ok_or_else(invalid_chain_id)?;

    Ok((chain_id, slug))
}

fn resolver_namespace(chain_id_slug: &str) -> V2Result<&'static str> {
    match chain_id_slug {
        "ethereum-mainnet" | "ethereum-sepolia" => Ok("ens"),
        "base-mainnet" | "base-sepolia" => Ok("basenames"),
        _ => Err(invalid_chain_id()),
    }
}

fn invalid_chain_id() -> V2Error {
    V2Error::invalid_input("chain_id must be a supported numeric EVM chain id")
}

pub(crate) fn resolver_snapshot_scope(chain_id_slug: &str) -> V2Result<SnapshotSelectionScope> {
    let slot = snapshot_slot_for_slug(chain_id_slug).ok_or_else(|| {
        error!(
            service = "api",
            chain_id = %chain_id_slug,
            "failed to map resolver snapshot slot"
        );
        V2Error::internal_error("failed to build resolver snapshot scope")
    })?;
    SnapshotSelectionScope::new(
        vec![SnapshotPositionRequirement::new(
            slot.to_owned(),
            chain_id_slug.to_owned(),
        )],
        Some(slot.to_owned()),
    )
    .map_err(|error| {
        error!(
            service = "api",
            chain_id = %chain_id_slug,
            slot = %slot,
            message = %error.message(),
            "failed to build resolver snapshot scope"
        );
        V2Error::internal_error("failed to build resolver snapshot scope")
    })
}

/// Why the stored summary does not support `section`; none when it does.
fn unsupported_section_reason(declared_summary: &Value, section: &str) -> V2Result<Option<String>> {
    let summary = declared_summary.get(section);
    let field = |key| summary?.get(key)?.as_str();
    if field("status") == Some("supported") {
        return Ok(None);
    }
    field("unsupported_reason")
        .map_or_else(
            || Ok("resolver_overview_not_supported".to_owned()),
            product_resolver_reason,
        )
        .map(Some)
}

fn product_resolver_reason(reason: &str) -> V2Result<String> {
    match reason {
        "resolver_binding_enumeration_not_projected" => {
            Ok("binding_enumeration_not_supported".to_owned())
        }
        _ if contains_boundary_vocabulary(reason, PRODUCT_PIPELINE_TERMS) => {
            error!(%reason, "rejected resolver reason containing pipeline vocabulary");
            Err(V2Error::internal_error(
                "failed to map resolver reason vocabulary",
            ))
        }
        _ => Ok(reason.to_owned()),
    }
}
