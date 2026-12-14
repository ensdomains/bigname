use sqlx::{Postgres, QueryBuilder};

use super::{
    EventHistoryReadFilter, HistoryScope, count_contract, paging::push_history_filters,
    resolver_source::push_history_source_for_filter, selectors::HistorySelector,
};

pub(super) fn push_product_history_duplicate_filter<'a>(
    builder: &mut QueryBuilder<'a, Postgres>,
    filter: &'a EventHistoryReadFilter,
    canonical_only: bool,
) {
    push_product_history_duplicate_filter_for_alias(builder, filter, canonical_only, "ne");
}

/// The same filter for a row aliased `row_alias`. The handoff subquery keeps
/// its own inner `ne`, so only the outer row references change.
pub(super) fn push_product_history_duplicate_filter_for_alias<'a>(
    builder: &mut QueryBuilder<'a, Postgres>,
    filter: &'a EventHistoryReadFilter,
    canonical_only: bool,
    row_alias: &str,
) {
    count_contract::push_fixed_duplicate_filter(builder, row_alias);
    restatement_rule(filter).push(builder, row_alias);
    // Retain the sole clear in a resource-scoped request and keep selection before paging.
    count_contract::push_handoff_head(builder, row_alias, "");
    let resolver_source =
        push_history_source_for_filter(builder, filter, canonical_only, false, false);
    count_contract::push_handoff_group(builder);
    push_history_filters(builder, filter, canonical_only, resolver_source);
    builder.push("))");
}

/// Duplicate rules independent of the selected anchor set. Handoff copies require exact
/// address membership first, so the address walk applies that part after bounded matching.
/// The walk's `scope=registration` probes resources only, so, like a registration-keyed read, it
/// keeps the pointer restatement. Its `scope=both` also probes resources, so it keeps a nameless
/// restatement, as a name-or-resource read does. It leaves a named one out: its name set is the
/// address's witnesses, which this residual condition does not read.
pub(super) fn push_fixed_product_history_duplicate_filter(
    builder: &mut QueryBuilder<'_, Postgres>,
    scope: HistoryScope,
) {
    count_contract::push_fixed_duplicate_filter(builder, "ne");
    let rule = match scope {
        HistoryScope::Resource => RestatementRule::Keep,
        HistoryScope::Both => RestatementRule::KeepUnselected(Vec::new()),
        HistoryScope::Surface => RestatementRule::Strict,
    };
    rule.push(builder, "ne");
}

/// What a read does with an ENSv2 pointer restated at its token's `TokenResource`
/// (adapters `v2_registry/transfer/pointer_link.rs`). The restatement carries the name the
/// pointer log's own row carries, the token's name or shadow name at registration, or none, and
/// the resource, which that row lacks. A read of names or resources lists that row only through
/// its name.
enum RestatementRule<'a> {
    /// Leave every restatement out: the read lists the pointer log's row of every restatement
    /// it matches, or lists no copy of the change at all.
    Strict,
    /// Keep a restatement with no name, or whose name is missing from one of these name sets,
    /// and leave the rest out. Each set is the names one of the read's selectors reads, and the
    /// selectors combine with AND, so the read lists the pointer log's row only when every set
    /// holds its name. With no set, only a nameless restatement is kept.
    KeepUnselected(Vec<&'a [String]>),
    /// Keep every restatement: the read selects by registration or by resources only, and no
    /// pointer log row of a pointer-first registration has a resource.
    Keep,
}

impl<'a> RestatementRule<'a> {
    fn push(self, builder: &mut QueryBuilder<'a, Postgres>, row_alias: &str) {
        match self {
            Self::Strict => count_contract::push_pointer_restatement_filter(builder, row_alias),
            Self::KeepUnselected(name_sets) => {
                builder.push(format!(
                    " AND ({row_alias}.event_identity NOT LIKE '%Changed:linked-restatement:%' \
                       OR {row_alias}.logical_name_id IS NULL"
                ));
                for names in name_sets {
                    builder.push(format!(" OR {row_alias}.logical_name_id <> ALL("));
                    builder.push_bind(names);
                    builder.push("::text[])");
                }
                builder.push(")");
            }
            Self::Keep => {}
        }
    }
}

/// The rule of a read, from its selectors. A `registration_id` read keeps every restatement.
fn restatement_rule(filter: &EventHistoryReadFilter) -> RestatementRule<'_> {
    if filter.registration_id.is_some() {
        return RestatementRule::Keep;
    }
    let mut name_sets = Vec::new();
    for selector in &filter.selectors {
        match listed_pointer_rows(selector) {
            PointerRows::All => {}
            PointerRows::Named([]) => return RestatementRule::Keep,
            PointerRows::Named(names) => name_sets.push(names),
        }
    }
    if name_sets.is_empty() {
        RestatementRule::Strict
    } else {
        RestatementRule::KeepUnselected(name_sets)
    }
}

/// Which pointer log rows a selector lists, of the restatements it matches.
enum PointerRows<'a> {
    /// Every one: the selector matches a restatement only by the name the pointer log's row
    /// carries too.
    All,
    /// Those whose name is one of these. An empty set lists none.
    Named(&'a [String]),
}

/// An address read wraps its anchors with the address's own role and participant rows. Those
/// rows are never pointer changes, so the anchors decide.
fn listed_pointer_rows(selector: &HistorySelector) -> PointerRows<'_> {
    match selector {
        // A name's `scope=registration` history, or an address read whose anchors have resources
        // only. Neither can list a pointer log row, which has no resource.
        HistorySelector::Resources(_) => PointerRows::Named(&[]),
        // A `registration_id` read, which also sets `registration_id`.
        HistorySelector::ProductRegistration { .. } => PointerRows::Named(&[]),
        // A name's `scope=both` history, `/v1/events?name=`, and an address read's anchors. A
        // restatement matched through a resource under another name, a later one or none, has a
        // pointer log row the read cannot list.
        HistorySelector::LogicalNamesOrResources {
            logical_name_ids, ..
        } => PointerRows::Named(logical_name_ids),
        HistorySelector::OrRootPermissionSubject { anchors, .. }
        | HistorySelector::OrAccountParticipants { anchors, .. } => listed_pointer_rows(anchors),
        // A name's `scope=name` history, which keeps the strict clause.
        HistorySelector::LogicalNames(_) | HistorySelector::None => PointerRows::All,
    }
}

// The address walk's tests read statements' clauses with this module's parser.
#[cfg(test)]
#[path = "duplicates_tests.rs"]
pub(super) mod tests;
