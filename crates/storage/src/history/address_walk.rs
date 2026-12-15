//! Bounded address-history reads. Candidate keys and witnesses stay in a SQL cursor; current
//! membership and record attribution are validated in fixed batches on the same snapshot.

mod catalogue;
mod catalogue_count;
#[cfg(test)]
mod catalogue_count_plans;
#[cfg(test)]
mod catalogue_count_tests;
mod catalogue_direct_count;
mod catalogue_fence;
#[cfg(test)]
mod catalogue_fence_tests;
#[cfg(test)]
mod catalogue_layout_tests;
#[cfg(test)]
mod catalogue_plans;
mod catalogue_source;
#[cfg(test)]
mod catalogue_tests;
#[cfg(test)]
mod direct_account_tests;
mod duplicates;
mod entry;
pub use entry::{
    load_address_history_page_for_relations, load_address_history_page_for_relations_on,
};
mod matches;
#[cfg(test)]
mod plan_tests;
#[cfg(test)]
mod restatement_tests;
pub(crate) mod seams;
mod source;
mod walk;

use std::collections::BTreeMap;

use sqlx::FromRow;
use uuid::Uuid;

use super::{HistoryCursor, HistoryScope};
use crate::AddressNameRelation;

#[derive(Clone, Copy)]
struct AddressRead<'a> {
    address: &'a str,
    namespace: Option<&'a str>,
    relations: Option<&'a [AddressNameRelation]>,
    scope: HistoryScope,
    canonical_only: bool,
    published: Option<&'a BTreeMap<String, i64>>,
    catalogue: bool,
    /// An authoritative walk whose restatement rule reads the catalogue's name set
    /// (`duplicates.rs` `WalkNames::Catalogue`): the exact recount of a catalogue page.
    catalogue_names: bool,
}

impl AddressRead<'_> {
    /// The read that recounts a catalogue page's exact `total_count`: the authoritative walk,
    /// whose events and validation are exact, with the page's own name set, so the count leaves
    /// out exactly the restatements the page leaves out.
    fn exact_recount(self) -> Self {
        Self {
            catalogue: false,
            catalogue_names: true,
            ..self
        }
    }
}

/// A single possible reason an event belongs to an address. This carries no event payload,
/// composed summary, or complete list of the event's possible witnesses.
#[derive(Debug, FromRow)]
struct Witness {
    normalized_event_id: i64,
    event_identity: String,
    chain_id: Option<String>,
    block_number: Option<i64>,
    block_hash: Option<String>,
    transaction_index: Option<i64>,
    log_index: Option<i64>,
    node: Option<String>,
    witness_kind: i32,
    current_chain: Option<String>,
    current_name: Option<String>,
    witness_resource: Option<Uuid>,
}

impl Witness {
    fn cursor(&self) -> HistoryCursor {
        HistoryCursor {
            normalized_event_id: Some(self.normalized_event_id),
            event_identity: self.event_identity.clone(),
            position: Some(super::HistoryPosition {
                chain_id: self.chain_id.clone(),
                block_number: self.block_number,
                block_hash: self.block_hash.clone(),
                transaction_index: self.transaction_index,
                log_index: self.log_index,
                transaction_hash: None,
            }),
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn load_page(
    pool: &sqlx::PgPool,
    address: &str,
    namespace: Option<&str>,
    relations: Option<&[AddressNameRelation]>,
    scope: HistoryScope,
    cursor: Option<&HistoryCursor>,
    page_size: u64,
    summary_mode: super::HistorySummaryMode,
    options: &super::HistoryPageOptions,
    fence: Option<&super::InterpretRedoFence>,
) -> anyhow::Result<super::HistoryPage> {
    let mut transaction = super::paging::begin_history_snapshot(pool, "address page").await?;
    let page = load_page_on(
        &mut transaction,
        address,
        namespace,
        relations,
        scope,
        cursor,
        page_size,
        summary_mode,
        options,
        fence,
    )
    .await?;
    transaction.commit().await?;
    Ok(page)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn load_page_on(
    transaction: &mut sqlx::PgConnection,
    address: &str,
    namespace: Option<&str>,
    relations: Option<&[AddressNameRelation]>,
    scope: HistoryScope,
    cursor: Option<&HistoryCursor>,
    page_size: u64,
    summary_mode: super::HistorySummaryMode,
    options: &super::HistoryPageOptions,
    fence: Option<&super::InterpretRedoFence>,
) -> anyhow::Result<super::HistoryPage> {
    use super::{EventHistoryReadFilter, HistorySummaryMode, keyset::HistoryKeyset};
    use crate::projection_helpers::{checked_page_limit_i64_from_usize, checked_page_size_usize};
    use anyhow::Context;

    let _timer = seams::Timer::new("address_history_read_micros");
    if let Some(fence) = fence {
        super::redo::ensure_interpret_redo_fence(transaction, fence).await?;
    }
    let catalogue = catalogue::select_source(transaction, options).await?;
    #[cfg(any(test, feature = "test-support"))]
    super::history_anchor_read_test_hooks::run_on(
        transaction,
        super::history_anchor_read_test_hooks::HistoryReadHookPoint::AfterPublicationCheck,
    )
    .await?;
    let read = AddressRead {
        address,
        namespace,
        // An empty relation list filters nothing, as `None` does, for every reader below.
        relations: relations.filter(|relations| !relations.is_empty()),
        scope,
        canonical_only: true,
        published: options.publication_block_bounds.as_ref(),
        catalogue,
        catalogue_names: false,
    };
    let filter = EventHistoryReadFilter::default().with_page_options(options);
    let mut membership = matches::Membership::new();
    // Position cursors remain usable after their row disappears. A legacy row-only cursor
    // still has to identify an eligible, unsuppressed member of this exact collection.
    let keyset = if let Some(cursor) = cursor {
        let block_number = if let Some(position) = &cursor.position {
            position.block_number
        } else {
            let mut cursor_filter = filter.clone();
            if !cursor_filter.bind_cursor_anchor_to_event_kinds {
                cursor_filter.event_kinds.clear();
            }
            let mut anchor = walk::Accumulator::new(1, Some(0));
            walk::collect(
                transaction,
                &read,
                &cursor_filter,
                None,
                Some(&cursor.event_identity),
                &mut membership,
                &mut anchor,
            )
            .await?;
            let id = anchor.ids.first().ok_or(super::InvalidHistoryCursor)?;
            sqlx::query_scalar::<_, Option<i64>>(
                "SELECT block_number FROM normalized_events WHERE normalized_event_id = $1",
            )
            .bind(id)
            .fetch_one(&mut *transaction)
            .await?
        };
        Some(HistoryKeyset {
            cursor,
            block_number,
        })
    } else {
        None
    };
    let size = checked_page_size_usize(
        page_size,
        "history page_size must be positive",
        "history page_size does not fit in usize",
    )?;
    let page_limit = checked_page_limit_i64_from_usize(
        size,
        "history page_size is too large",
        "history page_size exceeds SQL limit",
    )? as usize;
    let count_limit = match summary_mode {
        HistorySummaryMode::None => Some(0),
        HistorySummaryMode::Count => None,
        HistorySummaryMode::CappedCount(cap) | HistorySummaryMode::StoredOrCapped(cap) => {
            Some(u64::try_from(
                i64::try_from(cap.saturating_add(1))
                    .context("history total_count cap exceeds SQL limit")?,
            )?)
        }
        HistorySummaryMode::Full => {
            anyhow::bail!("bounded address history requires count-only summary")
        }
    };
    // Every probe tests the emitter on its rows, so a contract that emitted nothing would read the
    // address's whole history to find no row. One probe of the emitter's own index settles it.
    let emitter_silent = match filter.contract_address.as_deref() {
        Some(contract) => !emitter_has_events(transaction, contract).await?,
        None => false,
    };
    let count_outcome = if emitter_silent {
        catalogue_count::CountOutcome::Exact(0)
    } else if catalogue {
        catalogue_count::count(transaction, &read, &filter, summary_mode).await?
    } else {
        catalogue_count::CountOutcome::Unknown
    };
    let proved_count = count_outcome.value();
    let authoritative_count = catalogue
        && summary_mode == HistorySummaryMode::Count
        && count_outcome == catalogue_count::CountOutcome::Unknown;
    let mut output = walk::Accumulator::new(
        page_limit,
        if keyset.is_some() || proved_count.is_some() || authoritative_count {
            Some(0)
        } else {
            count_limit
        },
    );
    let page_timer = seams::Timer::new("address_history_page_walk_micros");
    if !emitter_silent {
        walk::collect(
            transaction,
            &read,
            &filter,
            keyset.as_ref(),
            None,
            &mut membership,
            &mut output,
        )
        .await?;
    }
    drop(page_timer);
    let total = if let Some(count) = proved_count {
        count
    } else if authoritative_count {
        // Mixed exact counts must exhaust eligibility. The existing authoritative cursor
        // enumerates it once, avoiding a new planned portal for every catalogue prefix.
        // Its filters, publication bounds and validation share this repeatable-read snapshot,
        // and it reads the page's name set, so it leaves out the restatements the page does.
        let _timer = seams::Timer::new("address_history_exact_cursor_micros");
        let authoritative = read.exact_recount();
        let mut count = walk::Accumulator::new(0, None);
        walk::collect(
            transaction,
            &authoritative,
            &filter,
            None,
            None,
            &mut membership,
            &mut count,
        )
        .await?;
        count.count
    } else if keyset.is_some() && summary_mode != HistorySummaryMode::None {
        let _timer = seams::Timer::new("address_history_count_walk_micros");
        let mut count = walk::Accumulator::new(0, count_limit);
        walk::collect(
            transaction,
            &read,
            &filter,
            None,
            None,
            &mut membership,
            &mut count,
        )
        .await?;
        count.count
    } else {
        output.count
    };
    let mut query = sqlx::QueryBuilder::<sqlx::Postgres>::new("");
    let resolver_source =
        super::columns::push_history_select(&mut query, &filter, true, false, false);
    // An address walk carries no resolver, so its select is never the resolver arms and no
    // resolver condition is owed.
    debug_assert!(resolver_source == super::resolver_source::ResolverSource::Condition);
    let has_more = output.ids.len() > size;
    let page_ids = &output.ids[..output.ids.len().min(size)];
    query
        .push(" AND ne.normalized_event_id = ANY(")
        .push_bind(page_ids)
        .push("::bigint[])");
    super::paging::push_history_order(&mut query, filter.order);
    let rows = query.build().fetch_all(&mut *transaction).await?;
    let _payloads = seams::Live::new("page_payloads", rows.len());
    let rows = rows
        .into_iter()
        .map(super::decoders::decode_history_event)
        .collect::<anyhow::Result<Vec<_>>>()?;
    let next_cursor = has_more
        .then(|| rows.last().map(super::keyset::history_cursor_from_row))
        .flatten();
    Ok(super::HistoryPage {
        rows,
        next_cursor,
        summary: (summary_mode != HistorySummaryMode::None).then_some(super::HistorySummary {
            total_count: total,
            normalized_event_ids: Vec::new(),
            raw_fact_refs: Vec::new(),
            manifest_versions: Vec::new(),
            chain_position_samples: Vec::new(),
            last_updated: None,
            count_cap: summary_mode.cap(),
        }),
        interpret_redo_fence: fence.cloned(),
    })
}

/// Whether `contract` emitted any readable event, by the leading key of
/// `normalized_events_emitter_history_idx` and the terms that index is partial on. The walk's
/// filters imply all three, so `false` means no row of any page can match.
async fn emitter_has_events(
    connection: &mut sqlx::PgConnection,
    contract: &str,
) -> anyhow::Result<bool> {
    use anyhow::Context;

    let emitted = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM normalized_events ne
         WHERE lower(ne.raw_fact_ref ->> 'emitting_address') = $1
           AND ne.raw_fact_ref ->> 'emitting_address' IS NOT NULL
           AND ne.canonicality_state IN ('canonical', 'safe', 'finalized'))",
    )
    .bind(contract)
    .persistent(false)
    .fetch_one(connection)
    .await
    .context("failed to probe the requested contract's events")?;
    if !emitted {
        seams::count("contract_without_events", 1);
    }
    Ok(emitted)
}
