use std::collections::{BTreeMap, BTreeSet};

use axum::{Json, extract::State};
use bigname_storage::{
    EventHistoryAddressFilter, EventHistoryFilter, EventHistoryResolverFilter, HistoryCursor,
    HistoryEvent as StorageHistoryEvent, HistoryOrder, HistorySummaryMode,
};
use serde::{Deserialize, Serialize};
use sqlx::types::Uuid;

use crate::AppState;

use super::cursor::{cursor_value, invalid_cursor_error};
use super::history_context::HistoryRowContext;
use super::history_keyset;
use super::support::normalize_inferred_route_name;
use super::{
    CursorPayload, Envelope, EventDetail, HistoryEventType, HistoryInclude, Page,
    QueryParamAllowlist, QueryParams, StrictQueryParams, V2Error, V2Result, build_event_detail,
    decode, encode, format_timestamp, history_event_type, history_include, history_sort_token,
    history_storage_order, insert_history_filter_keys, map_history_page_error, raw_event_kind,
    resolve_history_block_window, validate_latest_collection_selectors,
};

const NAMESPACE_FILTER_KEY: &str = "namespace";
const NAME_FILTER_KEY: &str = "name";
const ADDRESS_FILTER_KEY: &str = "address";
const RESOLVER_FILTER_KEY: &str = "resolver";
const CONTRACT_ADDRESS_FILTER_KEY: &str = "contract_address";
const REGISTRATION_ID_FILTER_KEY: &str = "registration_id";
const FROM_BLOCK_FILTER_KEY: &str = "from_block";
const TO_BLOCK_FILTER_KEY: &str = "to_block";
const NORMALIZED_EVENT_ID_CURSOR_KEY: &str = "normalized_event_id";
const EVENT_IDENTITY_CURSOR_KEY: &str = "event_identity";

pub(crate) struct EventsQueryParams;

impl QueryParamAllowlist for EventsQueryParams {
    const ALLOWED: &'static [&'static str] = &[
        "namespace",
        "name",
        "address",
        "resolver",
        "contract_address",
        "registration_id",
        "type",
        "exclude_type",
        "kind",
        "record_key",
        "from_block",
        "to_block",
        "from_timestamp",
        "to_timestamp",
        "order",
        "include",
        "at",
        "finality",
        "cursor",
        "page_size",
    ];
}

pub(crate) type EventsQuery = StrictQueryParams<EventsQueryParams>;

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub(crate) struct Event {
    pub(crate) id: String,
    #[serde(rename = "type")]
    pub(crate) event_type: HistoryEventType,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) name: Option<String>,
    pub(crate) namespace: String,
    pub(crate) registration_id: Option<String>,
    pub(crate) block_number: Option<i64>,
    pub(crate) timestamp: Option<String>,
    pub(crate) transaction_hash: Option<String>,
    pub(crate) log_index: Option<i64>,
    /// Present only with `include=data`: `contract_address`, `data`.
    #[serde(flatten)]
    pub(crate) detail: Option<EventDetail>,
    /// Present only with `include=raw`: the raw storage event kind.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) kind: Option<String>,
}

#[derive(Debug)]
pub(crate) struct ParsedEventsFilter {
    pub(crate) storage_filter: EventHistoryFilter,
    pub(crate) cursor_filters: BTreeMap<String, String>,
    /// Whether a name, registration, address, or resolver anchor bounds the read.
    /// `include=total_count` counts such a read, as `events_summary_mode` decides.
    pub(crate) anchored: bool,
}

/// `namespace` defaults to the name's inferred namespace when `name` is provided
/// and `namespace` is omitted; otherwise defaults to `ens`, except that a
/// `resolver` filter alone reads every namespace the resolver contract serves.
pub(crate) async fn get_events(
    params: EventsQuery,
    State(state): State<AppState>,
) -> V2Result<Json<Envelope<Vec<Event>>>> {
    let params = params.into_inner();
    validate_latest_collection_selectors(params.at.as_ref(), params.finality)?;
    let include = history_include(&params.include)?;
    let namespace = resolve_events_namespace(&params)?;
    let mut parsed = parse_events_filter(&params, namespace.as_deref())?;
    if let Some((address, namespace)) = walked_address(&params, namespace.as_deref()) {
        return super::events_address::get_address_events(
            &state,
            &params,
            address,
            namespace,
            include,
            parsed.cursor_filters,
        )
        .await;
    }
    let kinds = super::history_filters::event_kinds(&params);
    parsed.storage_filter.match_no_events = kinds.is_empty();
    parsed.storage_filter.event_kinds = kinds;
    let order = parsed.storage_filter.order;

    let (snapshot, request_cursor) =
        super::collection_snapshot::CollectionSnapshot::capture_history(
            &state,
            namespace.as_deref(),
            || {
                params
                    .cursor
                    .as_deref()
                    .map(|cursor| {
                        history_keyset::decode_cursor(
                            &decode(cursor)?,
                            history_sort_token(order),
                            &parsed.cursor_filters,
                        )
                    })
                    .transpose()
            },
        )
        .await?;
    let storage_cursor = match request_cursor {
        Some(cursor) => Some(history_keyset::resolve(&state, cursor).await?),
        None => None,
    };
    parsed.storage_filter.block_window = Some(super::history::bound_history_block_window(
        resolve_history_block_window(&state.pool, &params).await?,
        &snapshot.block_bounds(),
    ));
    parsed.storage_filter.publication_block_bounds = Some(snapshot.block_bounds());
    let summary_mode = events_summary_mode(&params, parsed.anchored);

    let storage_page = bigname_storage::load_event_history_page_with_redo_policy(
        &state.pool,
        parsed.storage_filter,
        true,
        storage_cursor.as_ref(),
        params.page_size,
        summary_mode,
        false,
        true,
    )
    .await
    .map_err(|error| map_history_page_error(error, "failed to load events"))?;

    #[cfg(test)]
    bigname_storage::history_anchor_read_test_hooks::run(
        &state.pool,
        bigname_storage::history_anchor_read_test_hooks::HistoryReadHookPoint::AfterPage,
    )
    .await
    .map_err(|_| V2Error::internal_error("failed to run history read test hook"))?;

    let (data, page) = events_page(
        &state,
        &params,
        include,
        &parsed.cursor_filters,
        &storage_page,
        &snapshot.block_bounds(),
    )
    .await?;
    Ok(Json(Envelope {
        data,
        page: Some(page),
        meta: snapshot.finish_history(&state).await?,
    }))
}

/// The address of a read that `address` alone anchors, with its namespace. Such a read pages
/// through the address-history walk; a name, registration or resolver anchor keeps the SQL page.
fn walked_address<'a>(
    params: &'a QueryParams,
    namespace: Option<&'a str>,
) -> Option<(&'a str, &'a str)> {
    #[cfg(test)]
    if ADDRESS_SQL_PAGE.try_with(|_| ()).is_ok() {
        return None;
    }
    if params.name.is_some() || params.registration_id.is_some() || params.resolver.is_some() {
        return None;
    }
    Some((params.address.as_deref()?, namespace?))
}

/// The rows and page fields of one `/v1/events` page, with each row's name and context read on
/// the pool.
pub(super) async fn events_page(
    state: &AppState,
    params: &QueryParams,
    include: HistoryInclude,
    cursor_filters: &BTreeMap<String, String>,
    storage_page: &bigname_storage::HistoryPage,
    block_bounds: &BTreeMap<String, i64>,
) -> V2Result<(Vec<Event>, Page)> {
    let order = history_storage_order(params.order);
    let next_cursor = storage_page.next_cursor.as_ref().map(|cursor| {
        encode(&history_keyset::cursor_payload(
            cursor,
            history_sort_token(order),
            cursor_filters.clone(),
        ))
    });
    let has_more = next_cursor.is_some();
    // A capped count above its cap means the exact count was not computed.
    let total_count = storage_page
        .summary
        .as_ref()
        .filter(|summary| {
            summary
                .count_cap
                .is_none_or(|cap| summary.total_count <= cap)
        })
        .map(|summary| summary.total_count);
    let context = super::history_context::load_history_row_context(
        &state.pool,
        &storage_page.rows,
        include,
        block_bounds,
        storage_page.interpret_redo_fence.as_ref(),
    )
    .await?;
    let logical_name_ids = storage_page
        .rows
        .iter()
        .filter_map(|row| row.logical_name_id.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let names = bigname_storage::load_name_current_by_logical_name_ids(
        &state.pool,
        &logical_name_ids,
    )
    .await
    .map_err(super::name_rows_error(
        super::SnapshotReadResource::Resource,
        |error| {
            tracing::error!(error = ?error, "failed to load event names from phase projections");
            V2Error::internal_error("failed to load events")
        },
    ))?;
    if let Some(fence) = storage_page.interpret_redo_fence.as_ref() {
        bigname_storage::revalidate_interpret_redo_fence(&state.pool, fence)
            .await
            .map_err(|error| map_history_page_error(error, "failed to load events"))?;
    }
    let data = storage_page
        .rows
        .iter()
        .filter_map(|row| {
            let name = row
                .logical_name_id
                .as_ref()
                .and_then(|logical_name_id| names.get(logical_name_id))
                .map(|row| row.normalized_name.as_str());
            build_event(row, name, include, &context)
        })
        .collect();
    Ok((
        data,
        Page {
            cursor: params.cursor.clone(),
            next_cursor,
            page_size: params.page_size,
            total_count,
            has_more,
        },
    ))
}

pub(crate) fn build_event(
    row: &StorageHistoryEvent,
    name: Option<&str>,
    include: HistoryInclude,
    context: &HistoryRowContext,
) -> Option<Event> {
    let event_type = history_event_type(&row.event_kind)?;

    let account_or_contract = matches!(
        row.event_kind.as_str(),
        "AccountPermissionChanged"
            | "ReverseChanged"
            | "RegistryCreated"
            | "ParentChanged"
            | "Upgraded"
    );
    Some(Event {
        id: super::history_event_id(row),
        event_type,
        // A registry root role change belongs to no name, even when a nonconforming registry
        // tied one to its root resource.
        name: name
            .filter(|_| row.event_kind != "RootPermissionChanged" && !account_or_contract)
            .map(str::to_owned),
        namespace: row.namespace.clone(),
        registration_id: row
            .registration_id
            .filter(|_| !account_or_contract)
            .map(|registration_id| registration_id.to_string()),
        block_number: row.block_number,
        timestamp: row.block_timestamp.map(format_timestamp),
        transaction_hash: row.transaction_hash.clone(),
        log_index: row.log_index,
        detail: include
            .data
            .then(|| build_event_detail(row, event_type, context)),
        kind: raw_event_kind(row, include),
    })
}

/// The anchor cursor of `/v1/diagnostics/events`, which names its anchor row.
pub(crate) fn events_cursor_payload(
    cursor: &HistoryCursor,
    filters: &BTreeMap<String, String>,
    order: HistoryOrder,
) -> CursorPayload {
    CursorPayload::new(
        history_sort_token(order),
        filters.clone(),
        BTreeMap::from([
            (
                NORMALIZED_EVENT_ID_CURSOR_KEY.to_owned(),
                // Every cursor this layout encodes comes from a storage page, whose next cursor
                // always names its row (`history_cursor_from_row`), or from this decoder, which
                // requires the id; a `None` here cannot occur.
                cursor.normalized_event_id.unwrap_or_default().to_string(),
            ),
            (
                EVENT_IDENTITY_CURSOR_KEY.to_owned(),
                cursor.event_identity.clone(),
            ),
        ]),
        None,
    )
}

pub(crate) fn events_storage_cursor(
    payload: &CursorPayload,
    expected_filters: &BTreeMap<String, String>,
    order: HistoryOrder,
) -> V2Result<HistoryCursor> {
    if payload.sort != history_sort_token(order) {
        return Err(invalid_cursor_error());
    }
    if &payload.filters != expected_filters {
        return Err(invalid_cursor_error());
    }
    if payload.last_item.len() != 2 {
        return Err(invalid_cursor_error());
    }

    let normalized_event_id = cursor_value(
        payload,
        NORMALIZED_EVENT_ID_CURSOR_KEY,
        invalid_cursor_error,
    )?
    .parse::<i64>()
    .map_err(|_| invalid_cursor_error())?;
    let event_identity = cursor_value(payload, EVENT_IDENTITY_CURSOR_KEY, invalid_cursor_error)?;

    Ok(HistoryCursor {
        normalized_event_id: Some(normalized_event_id),
        event_identity,
        position: None,
    })
}

#[cfg(test)]
tokio::task_local! {
    static EMITTER_EXACT_COUNT_CAP: u64;
    static ROW_COUNTS_ONLY: ();
    static ADDRESS_SQL_PAGE: ();
}

/// Runs `future` with every emitter-anchored count read from the rows, as before the stored
/// event counts served, so a test can compare the two.
#[cfg(test)]
pub(crate) async fn with_row_counts_only<F: std::future::Future>(future: F) -> F::Output {
    ROW_COUNTS_ONLY.scope((), future).await
}

/// Whether an emitter-anchored count may be served from the stored event counts.
pub(crate) fn stored_event_counts_served() -> bool {
    #[cfg(test)]
    if ROW_COUNTS_ONLY.try_with(|_| ()).is_ok() {
        return false;
    }
    true
}

/// Runs `future` with every address-only read on the SQL page that served it before the
/// address-history walk, so a test can compare the two.
#[cfg(test)]
pub(crate) async fn with_address_sql_page<F: std::future::Future>(future: F) -> F::Output {
    ADDRESS_SQL_PAGE.scope((), future).await
}

/// Runs `future` with `cap` in place of the opt-in count cap on emitter-anchored reads.
#[cfg(test)]
pub(crate) async fn with_emitter_count_cap<F: std::future::Future>(
    cap: u64,
    future: F,
) -> F::Output {
    EMITTER_EXACT_COUNT_CAP.scope(cap, future).await
}

/// `include=total_count` on a `/v1/events` read that only an emitting contract anchors
/// (`resolver` or `contract_address`, with no `name`, `registration_id` or `address`) and that
/// the stored event counts cannot serve counts at most this many rows and reports
/// `total_count=null` above it. Such a contract can emit more rows than an exact count reads
/// inside the request deadline. The registry overview's `counts.events` uses the same cap. The
/// cap bounds rows, not time, and each counted row also pays for the duplicate and lineage
/// filters. On the heaviest contracts a cap of 100,000 rows reached the request deadline. Sized
/// from staging timings, 2026-11-03.
const EVENTS_EMITTER_EXACT_COUNT_CAP: u64 = 10_000;

pub(crate) fn emitter_exact_count_cap() -> u64 {
    #[cfg(test)]
    if let Ok(cap) = EMITTER_EXACT_COUNT_CAP.try_with(|cap| *cap) {
        return cap;
    }
    EVENTS_EMITTER_EXACT_COUNT_CAP
}

/// The summary a `/v1/events` read runs for its anchors and `include=total_count`.
pub(crate) fn events_summary_mode(params: &QueryParams, anchored: bool) -> HistorySummaryMode {
    let exact_count = params.include.iter().any(|v| v == "total_count");
    let emitter_only = params.name.is_none()
        && params.registration_id.is_none()
        && params.address.is_none()
        && (params.resolver.is_some() || params.contract_address.is_some());
    // The stored counts hold no record key and no block or time window. A resolver with another
    // contract_address is left to storage, which reads the parsed addresses.
    let key_filters_only = params.history_filters.record_key.is_none()
        && params.from_block.is_none()
        && params.to_block.is_none()
        && params.from_timestamp.is_none()
        && params.to_timestamp.is_none();
    if exact_count && emitter_only && key_filters_only && stored_event_counts_served() {
        HistorySummaryMode::StoredOrCapped(emitter_exact_count_cap())
    } else if exact_count && emitter_only {
        HistorySummaryMode::CappedCount(emitter_exact_count_cap())
    } else if exact_count && anchored {
        HistorySummaryMode::Count
    } else {
        HistorySummaryMode::None
    }
}

pub(crate) fn resolve_events_namespace(params: &QueryParams) -> V2Result<Option<String>> {
    match (params.namespace.as_deref(), params.name.as_deref()) {
        (Some(namespace), _) => Ok(Some(namespace.to_owned())),
        (None, Some(name)) => normalize_inferred_route_name(name)
            .map(|normalized| Some(normalized.namespace.to_owned()))
            .map_err(|error| V2Error::invalid_input(error.message)),
        (None, None) if params.resolver.is_some() => Ok(None),
        (None, None) => Ok(Some("ens".to_owned())),
    }
}

pub(crate) fn parse_events_filter(
    params: &QueryParams,
    namespace: Option<&str>,
) -> V2Result<ParsedEventsFilter> {
    if matches!(
        (params.from_block, params.to_block),
        (Some(from_block), Some(to_block)) if from_block > to_block
    ) {
        return Err(V2Error::invalid_input(
            "from_block must be less than or equal to to_block",
        ));
    }

    let logical_name_id = params
        .name
        .as_deref()
        .map(|name| {
            let normalized = normalize_inferred_route_name(name)
                .map_err(|error| V2Error::invalid_input(error.message))?;
            Ok::<_, V2Error>(normalized.logical_name_id(namespace.unwrap_or(normalized.namespace)))
        })
        .transpose()?;
    let resource_id = params
        .registration_id
        .as_deref()
        .map(|registration_id| {
            Uuid::parse_str(registration_id)
                .map_err(|_| V2Error::invalid_input("registration_id must be a UUID"))
        })
        .transpose()?;
    let event_kinds = params
        .event_types
        .as_ref()
        .map(|event_types| event_types.storage_event_kinds())
        .unwrap_or_default();

    let anchored = logical_name_id.is_some()
        || resource_id.is_some()
        || params.address.is_some()
        || params.resolver.is_some();
    let mut cursor_filters = BTreeMap::new();
    if let Some(namespace) = namespace {
        cursor_filters.insert(NAMESPACE_FILTER_KEY.to_owned(), namespace.to_owned());
    }
    if let Some(resolver) = params.resolver.as_ref() {
        cursor_filters.insert(RESOLVER_FILTER_KEY.to_owned(), resolver.canonical());
    }
    if let Some(logical_name_id) = logical_name_id.as_ref() {
        cursor_filters.insert(NAME_FILTER_KEY.to_owned(), logical_name_id.clone());
    }
    if let Some(address) = params.address.as_ref() {
        cursor_filters.insert(ADDRESS_FILTER_KEY.to_owned(), address.clone());
    }
    if let Some(contract_address) = params.contract_address.as_ref() {
        cursor_filters.insert(
            CONTRACT_ADDRESS_FILTER_KEY.to_owned(),
            contract_address.clone(),
        );
    }
    if let Some(registration_id) = params.registration_id.as_ref() {
        cursor_filters.insert(
            REGISTRATION_ID_FILTER_KEY.to_owned(),
            registration_id.clone(),
        );
    }
    insert_history_filter_keys(&mut cursor_filters, params);
    if let Some(from_block) = params.from_block {
        cursor_filters.insert(FROM_BLOCK_FILTER_KEY.to_owned(), from_block.to_string());
    }
    if let Some(to_block) = params.to_block {
        cursor_filters.insert(TO_BLOCK_FILTER_KEY.to_owned(), to_block.to_string());
    }

    Ok(ParsedEventsFilter {
        storage_filter: EventHistoryFilter {
            publication_block_bounds: None,
            namespace: namespace.map(str::to_owned),
            logical_name_id,
            resource_id,
            address: params
                .address
                .as_ref()
                .map(|address| EventHistoryAddressFilter {
                    address: address.clone(),
                    relation: None,
                }),
            resolver: params
                .resolver
                .as_ref()
                .map(|resolver| EventHistoryResolverFilter {
                    chain_id: resolver.chain_slug.to_owned(),
                    address: resolver.address.clone(),
                }),
            contract_address: params.contract_address.clone(),
            event_kinds,
            match_no_events: false,
            record_key: params.history_filters.record_key.clone(),
            bind_cursor_anchor_to_event_kinds: params.event_types.is_some()
                || params.history_filters.is_explicit(),
            from_block: params.from_block,
            to_block: params.to_block,
            order: history_storage_order(params.order),
            block_window: None,
        },
        cursor_filters,
        anchored,
    })
}

#[cfg(test)]
mod tests;
