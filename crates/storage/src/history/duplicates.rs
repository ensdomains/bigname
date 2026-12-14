use std::collections::BTreeMap;

use sqlx::{Postgres, QueryBuilder};

use super::{
    EventHistoryReadFilter, HistoryScope, count_contract, filters::push_publication_bound,
    paging::push_history_filters, resolver_source::push_history_source_for_filter,
    selectors::HistorySelector,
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
/// keeps the pointer restatement. Its `scope=both` probes names and resources, and lists a
/// pointer log row only by its name, so it keeps a restatement whose name is not one of `names`,
/// as a name-or-resource read does with its selector's names.
pub(super) fn push_fixed_product_history_duplicate_filter<'a>(
    builder: &mut QueryBuilder<'a, Postgres>,
    scope: HistoryScope,
    names: WalkNames<'a>,
) {
    count_contract::push_fixed_duplicate_filter(builder, "ne");
    let rule = match scope {
        HistoryScope::Resource => RestatementRule::Keep,
        HistoryScope::Both => RestatementRule::KeepUnlisted(names),
        HistoryScope::Surface => RestatementRule::Strict,
    };
    rule.push(builder, "ne");
}

/// The names the address walk lists a pointer log row by, read where the statement being built
/// holds them. Each set reads the address under the read's namespace and relations, and none
/// reads the chain, as the walk's name probes do not.
#[derive(Clone, Copy)]
pub(super) enum WalkNames<'a> {
    /// The authoritative statement's `address_historical` and `address_current_names` CTEs
    /// (`address_walk/source.rs`). A current name counts only while a readable binding of it is
    /// open at the publication. For a role candidate the binding must point to the role's own
    /// resource: a role holder's current names include every binding candidate of the resource,
    /// and the composer keeps a holder on a name only while that resource is the name's selected
    /// resource (`families/records/address_roles.rs`). A name its registration has lost is out,
    /// even while another registration holds it. An indexed name is a hint, a superset of the
    /// composed relations (Project lists every address the name's lifecycle events, token fold,
    /// controller candidates or registry-node owners name, under both `token_holder` and
    /// `effective_controller`), and counts with any open binding. So this
    /// set can hold a name the composer gives the address no relation on, and the walk then lists
    /// no copy of that name's restated change. A catalogue page's exact recount does not read
    /// this set: it reads `Catalogue`, the page's own names (`AddressRead::exact_recount`).
    ///
    /// Open is judged as the composer judges it (`BindingCandidate::open_at`,
    /// `families/control/rows.rs`), at a cutoff one second after the published block: the
    /// binding starts before the cutoff and is not closed before it. Project owns the selected
    /// binding, and Interpret can close a binding before the next publication, so the field
    /// alone is not the publication's answer (`address_names.rs`, the current read filter). The
    /// catalogue's current anchors are Project's composed relations, so they follow the same rule.
    Ctes {
        canonical_only: bool,
        published: Option<&'a BTreeMap<String, i64>>,
    },
    /// The catalogue statement's `catalogue_anchors` CTE (`address_walk/catalogue_source.rs`): the
    /// address's anchors of the bucket the statement reads, which hold every name anchor whose
    /// rows the statement can list.
    CatalogueAnchors,
    /// The address's name anchors in `project_address_history_anchor` under the read's relation
    /// mask, for a catalogue statement without `catalogue_anchors` and for the exact recount of a
    /// catalogue page.
    Catalogue {
        address: &'a str,
        namespace: Option<&'a str>,
        relation_mask: i16,
    },
}

impl<'a> WalkNames<'a> {
    /// The set's `SELECT`, for a `NOT IN`. The `IS NOT NULL` terms keep a resource-only holding
    /// out of the set: one NULL would make every `NOT IN` test NULL.
    fn push(self, builder: &mut QueryBuilder<'a, Postgres>) {
        match self {
            Self::Ctes {
                canonical_only,
                published,
            } => {
                builder.push(
                    "SELECT historical.logical_name_id FROM address_historical historical \
                     WHERE historical.logical_name_id IS NOT NULL UNION SELECT \
                     current_name.logical_name_id FROM address_current_names current_name \
                     JOIN bigname_phase.surface_bindings binding \
                     ON binding.chain_id = current_name.chain_id \
                     AND binding.logical_name_id = current_name.logical_name_id \
                     AND (current_name.role_resource_id IS NULL \
                     OR binding.resource_id = current_name.role_resource_id)",
                );
                // Each chain's cutoff, read once for the set from the published block's lineage
                // row, as Project's current-resource read does (`project` `families/registry.rs`).
                let bounds = published.filter(|bounds| !bounds.is_empty());
                if let Some(bounds) = bounds {
                    builder.push(
                        " JOIN (SELECT lineage.chain_id, \
                         lineage.block_timestamp + interval '1 second' AS cutoff \
                         FROM bigname_phase.chain_lineage lineage \
                         WHERE lineage.canonicality_state IN ('canonical', 'safe', 'finalized') \
                         AND (",
                    );
                    for (index, (chain, block)) in bounds.iter().enumerate() {
                        if index > 0 {
                            builder.push(" OR ");
                        }
                        builder
                            .push("(lineage.chain_id = ")
                            .push_bind(chain.as_str())
                            .push(" AND lineage.block_number = ")
                            .push_bind(*block)
                            .push(")");
                    }
                    builder.push(")) publication ON publication.chain_id = binding.chain_id");
                }
                builder.push(" WHERE current_name.logical_name_id IS NOT NULL");
                if bounds.is_some() {
                    builder.push(
                        " AND binding.active_from < publication.cutoff \
                         AND (binding.active_to IS NULL \
                         OR binding.active_to >= publication.cutoff)",
                    );
                } else if published.is_none() {
                    // A read with no publication bound, which no served route makes, reads the
                    // bindings not yet closed. An empty bound reads nothing: the binding bound
                    // below is `AND FALSE`.
                    builder.push(" AND binding.active_to IS NULL");
                }
                if canonical_only {
                    builder.push(
                        " AND binding.canonicality_state IN ('canonical', 'safe', 'finalized')",
                    );
                }
                push_publication_bound(builder, "binding", published);
            }
            Self::CatalogueAnchors => {
                builder.push(
                    "SELECT listed.anchor_id FROM catalogue_anchors listed \
                     WHERE listed.anchor_kind = 0",
                );
            }
            Self::Catalogue {
                address,
                namespace,
                relation_mask,
            } => {
                builder.push(
                    "SELECT listed.anchor_id FROM bigname_phase.project_address_history_anchor \
                     listed WHERE listed.address = ",
                );
                builder.push_bind(address);
                if let Some(namespace) = namespace {
                    builder
                        .push(" AND listed.namespace = ")
                        .push_bind(namespace);
                }
                builder.push(
                    " AND listed.anchor_kind = 0 \
                     AND ((listed.current_mask | listed.historical_mask) & ",
                );
                builder.push_bind(relation_mask).push("::smallint) <> 0");
            }
        }
    }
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
    /// Keep a restatement with no name, or whose name is not one of these: the address walk's
    /// `scope=both`, which lists the pointer log's row only by one of them.
    KeepUnlisted(WalkNames<'a>),
    /// Keep every restatement: the read selects by registration or by resources only, and no
    /// pointer log row of a pointer-first registration has a resource.
    Keep,
}

impl<'a> RestatementRule<'a> {
    fn push(self, builder: &mut QueryBuilder<'a, Postgres>, row_alias: &str) {
        match self {
            Self::Strict => count_contract::push_pointer_restatement_filter(builder, row_alias),
            Self::KeepUnselected(name_sets) => {
                push_nameless_head(builder, row_alias);
                for names in name_sets {
                    builder.push(format!(" OR {row_alias}.logical_name_id <> ALL("));
                    builder.push_bind(names);
                    builder.push("::text[])");
                }
                builder.push(")");
            }
            Self::KeepUnlisted(names) => {
                push_nameless_head(builder, row_alias);
                builder.push(format!(" OR {row_alias}.logical_name_id NOT IN ("));
                names.push(builder);
                builder.push("))");
            }
            Self::Keep => {}
        }
    }
}

/// The opening of a rule that keeps some restatements: every row but a restatement, and a
/// restatement with no name. The caller pushes its further terms and the closing parenthesis.
fn push_nameless_head(builder: &mut QueryBuilder<'_, Postgres>, row_alias: &str) {
    builder.push(format!(
        " AND ({row_alias}.event_identity NOT LIKE '%Changed:linked-restatement:%' \
           OR {row_alias}.logical_name_id IS NULL"
    ));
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
