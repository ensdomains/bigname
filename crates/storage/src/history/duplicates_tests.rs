use anyhow::Result;
use bigname_test_support::{TestDatabase, TestDatabaseConfig};
use serde_json::Value;
use sqlx::{PgConnection, Postgres, QueryBuilder};

use super::super::{
    EventHistoryReadFilter, duplicates::push_product_history_duplicate_filter,
    paging::push_history_filters, resolver_source::ResolverSource, selectors::HistorySelector,
    source::push_history_source_for_filter,
};

#[tokio::test]
async fn handoff_representatives_use_indexed_origin_bounds() -> Result<()> {
    let database =
        TestDatabase::create(TestDatabaseConfig::new("handoff_plan").pool_max_connections(1))
            .await?;
    let result = {
        let mut connection = database.pool().acquire().await?;
        exercise_plan(&mut connection).await
    };
    database.cleanup().await?;
    result
}

async fn exercise_plan(connection: &mut PgConnection) -> Result<()> {
    sqlx::raw_sql("CREATE SCHEMA bigname_phase; SET search_path TO bigname_phase, public")
        .execute(&mut *connection)
        .await?;
    for baseline in [
        include_str!("../../schema/baseline/01_chain.sql"),
        include_str!("../../schema/baseline/02_raw_facts.sql"),
        include_str!("../../schema/baseline/03_identity.sql"),
        include_str!("../../schema/baseline/04_manifests.sql"),
        include_str!("../../schema/baseline/05_normalized_events.sql"),
    ] {
        sqlx::raw_sql(baseline).execute(&mut *connection).await?;
    }
    // Keep the complete plan population while bounding each insert's foreign-key trigger queue.
    for start in (1..=100_050).step_by(1_000) {
        let end = (start + 999).min(100_050);
        sqlx::raw_sql(&format!(
            r#"
        INSERT INTO chain_lineage
            (chain_id, block_hash, block_number, block_timestamp, canonicality_state)
        SELECT 'ethereum-mainnet', 'block-' || n, n, to_timestamp(n), 'canonical'
        FROM generate_series({start}, {end}) n;
        INSERT INTO normalized_events
            (event_identity, namespace, event_kind, source_family, manifest_version,
             chain_id, block_hash, block_number, transaction_hash, transaction_index,
             log_index, derivation_kind, canonicality_state, after_state)
        SELECT 'ens_v1_unwrapped_authority:1:ethereum-mainnet:block-' || n ||
                   ':tx-' || n || ':0:' ||
                   CASE WHEN n <= 100000 THEN 'ResolverChanged:0'
                        ELSE 'ResolverChanged:registry-fallback-handoff:node-' ||
                             n || ':resource-' || copy || ':resolver:0' END,
               'ens', 'ResolverChanged', 'ens_v1_registry_l1', 1,
               'ethereum-mainnet', 'block-' || n, n, 'tx-' || n, 0, 0,
               'ens_v1_unwrapped_authority', 'canonical',
               jsonb_build_object('node', 'node-' || n)
        FROM generate_series({start}, {end}) n
        CROSS JOIN generate_series(1, 2) copy WHERE n > 100000 OR copy = 1;
    "#,
        ))
        .execute(&mut *connection)
        .await?;
    }
    sqlx::raw_sql("ANALYZE normalized_events; ANALYZE chain_lineage")
        .execute(&mut *connection)
        .await?;
    let filter = EventHistoryReadFilter::default();
    let mut query = QueryBuilder::<Postgres>::new("SELECT count(*)::bigint");
    push_history_source_for_filter(&mut query, &filter, true, false, false);
    push_history_filters(&mut query, &filter, true, ResolverSource::Condition);
    push_product_history_duplicate_filter(&mut query, &filter, true);
    let sql = query.sql().to_owned();
    let plan: Value = sqlx::query_scalar(&format!("EXPLAIN (FORMAT JSON) {sql}"))
        .fetch_one(&mut *connection)
        .await?;
    eprintln!("planned global count: {plan}");
    assert_no_unbounded_nested_loop_scan(&plan[0]["Plan"], false);
    let mut candidates = Vec::new();
    candidate_scans(&plan[0]["Plan"], false, &mut candidates);
    assert!(
        !candidates.is_empty(),
        "the production query must exercise a handoff lookup"
    );
    for scan in candidates {
        let bound = format!("{} {}", scan["Index Cond"], scan["Recheck Cond"]);
        assert!(
            bound.contains("chain_id")
                && (bound.contains("block_number") || bound.contains("block_hash")),
            "handoff candidate scan lacks indexed origin bounds: {scan}"
        );
    }
    // Execute only after the structural assertion: a bad plan fails deterministically,
    // without making a wall-clock timeout the regression contract.
    let actual: Value = sqlx::query_scalar(&format!(
        "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) {sql}"
    ))
    .fetch_one(&mut *connection)
    .await?;
    let mut scans = Vec::new();
    candidate_scans(&actual[0]["Plan"], false, &mut scans);
    for scan in scans {
        let visited = scan["Actual Rows"].as_f64().unwrap_or(0.0)
            + scan["Rows Removed by Filter"].as_f64().unwrap_or(0.0);
        assert!(
            visited <= 2.0,
            "unrelated history reached the handoff search: {scan}"
        );
        eprintln!("handoff scan: {scan}");
    }
    assert_eq!(
        sqlx::query_scalar::<_, i64>(&sql)
            .fetch_one(&mut *connection)
            .await?,
        100050
    );
    eprintln!("global handoff count plan: {actual}");
    Ok(())
}

fn candidate_scans<'a>(node: &'a Value, in_subplan: bool, output: &mut Vec<&'a Value>) {
    let in_subplan = in_subplan || node["Parent Relationship"] == "SubPlan";
    if in_subplan && node["Relation Name"] == "normalized_events" {
        output.push(node);
    }
    if let Some(children) = node["Plans"].as_array() {
        for child in children {
            candidate_scans(child, in_subplan, output);
        }
    }
}

fn assert_no_unbounded_nested_loop_scan(node: &Value, repeated: bool) {
    assert!(
        !(repeated && node["Node Type"] == "Seq Scan"),
        "global history plan repeats an unbounded table scan: {node}"
    );
    if let Some(children) = node["Plans"].as_array() {
        for child in children {
            let repeated = repeated
                || (node["Node Type"] == "Nested Loop" && child["Parent Relationship"] == "Inner");
            assert_no_unbounded_nested_loop_scan(child, repeated);
        }
    }
}

#[tokio::test]
async fn expanded_history_selectors_fit_postgres_bind_limit() -> Result<()> {
    let database =
        TestDatabase::create(TestDatabaseConfig::new("history_binds").pool_max_connections(1))
            .await?;
    let result = async {
        let mut connection = database.pool().acquire().await?;
        sqlx::raw_sql("CREATE SCHEMA bigname_phase; SET search_path TO bigname_phase, public")
            .execute(&mut *connection)
            .await?;
        for baseline in [
            include_str!("../../schema/baseline/01_chain.sql"),
            include_str!("../../schema/baseline/02_raw_facts.sql"),
            include_str!("../../schema/baseline/03_identity.sql"),
            include_str!("../../schema/baseline/04_manifests.sql"),
            include_str!("../../schema/baseline/05_normalized_events.sql"),
            // Resource-scoped selectors read pointer-attributed record ids from the record
            // inventory projection.
            include_str!("../../schema/baseline/06_projections.sql"),
        ] {
            sqlx::raw_sql(baseline).execute(&mut *connection).await?;
        }
        // Address expansion has no anchor count limit. Execute the production
        // outer filter and representative subquery with more than 32,768 anchors.
        // Empty history is sufficient: PostgreSQL rejects oversized bind lists
        // before row execution, independently of whether any anchor matches.
        let names: Vec<String> = (0..34000).map(|n| format!("ens:0x{n:064x}")).collect();
        let resources: Vec<uuid::Uuid> = (0..34000).map(uuid::Uuid::from_u128).collect();
        for selector in [
            HistorySelector::ProductRegistration {
                logical_name_ids: names.clone(),
                resource_ids: resources.clone(),
            },
            HistorySelector::logical_names(names.clone()),
            HistorySelector::resources(resources.clone()),
            HistorySelector::logical_names_or_resources(
                names[..17000].to_vec(),
                resources[..17000].to_vec(),
            ),
        ] {
            let filter = EventHistoryReadFilter {
                selectors: vec![selector],
                ..Default::default()
            };
            let mut query = QueryBuilder::<Postgres>::new("SELECT count(*)::bigint");
            push_history_source_for_filter(&mut query, &filter, true, false, false);
            push_history_filters(&mut query, &filter, true, ResolverSource::Condition);
            push_product_history_duplicate_filter(&mut query, &filter, true);
            assert_eq!(
                query
                    .build_query_scalar::<i64>()
                    .fetch_one(&mut *connection)
                    .await?,
                0
            );
        }
        Ok(())
    }
    .await;
    database.cleanup().await?;
    result
}

#[tokio::test]
async fn registrar_snapshots_are_omitted_before_product_paging_but_remain_in_diagnostics()
-> Result<()> {
    use super::super::{
        EventHistoryFilter, HistoryCursor, HistorySummaryMode, InvalidHistoryCursor,
        load_event_history_page,
    };
    use serde_json::json;
    let database = TestDatabase::create(
        TestDatabaseConfig::new("registrar_snapshot_history").pool_max_connections(1),
    )
    .await?;
    let result = async {
        let pool = database.pool();
        let mut connection = pool.acquire().await?;
        sqlx::raw_sql("CREATE SCHEMA bigname_phase; SET search_path TO bigname_phase, public").execute(&mut *connection).await?;
        for baseline in [
            include_str!("../../schema/baseline/01_chain.sql"),
            include_str!("../../schema/baseline/02_raw_facts.sql"),
            include_str!("../../schema/baseline/03_identity.sql"),
            include_str!("../../schema/baseline/04_manifests.sql"),
            include_str!("../../schema/baseline/05_normalized_events.sql"),
        ] { sqlx::raw_sql(baseline).execute(&mut *connection).await?; }
        sqlx::raw_sql("INSERT INTO chain_lineage (chain_id,block_hash,block_number,block_timestamp,canonicality_state) SELECT 'ethereum-sepolia','block-'||n,n,to_timestamp(n),'canonical' FROM generate_series(1,8) n; INSERT INTO resources (resource_id,chain_id,block_hash,block_number,canonicality_state) VALUES ('70000000-0000-0000-0000-000000000001','ethereum-sepolia','block-1',1,'canonical')").execute(&mut *connection).await?;
        let states = [
            json!({}),
            json!({"registrar_surface_snapshot":true}),
            json!({"state_derived":true}),
            json!({"state_derived":null,"registrar_surface_snapshot":true}),
            json!({"state_derived":true,"registrar_surface_snapshot":null}),
            json!({"state_derived":false,"registrar_surface_snapshot":true}),
            json!({"state_derived":true,"registrar_surface_snapshot":true}),
            json!({"state_derived":true,"registrar_surface_snapshot":false}),
        ];
        for (index,state) in states.iter().enumerate() {
            let n=index as i64+1;
            sqlx::query("INSERT INTO normalized_events (event_identity,namespace,resource_id,event_kind,source_family,manifest_version,chain_id,block_hash,block_number,transaction_hash,transaction_index,log_index,derivation_kind,canonicality_state,after_state) VALUES ($1,'ens','70000000-0000-0000-0000-000000000001','RegistrationGranted','ens_v1_registrar_l1',1,'ethereum-sepolia',$2,$3,$4,0,0,'ens_v1_unwrapped_authority','canonical',$5)")
                .bind(format!("history-{n}")).bind(format!("block-{n}")).bind(n).bind(format!("tx-{n}")).bind(state)
                .execute(&mut *connection).await?;
        }
        drop(connection);
        let mut cursor=None;
        let mut seen=Vec::new();
        loop {
            let page=load_event_history_page(pool,EventHistoryFilter::default(),true,cursor.as_ref(),1,HistorySummaryMode::Count,false).await?;
            assert_eq!(page.summary.as_ref().unwrap().total_count,7);
            assert_eq!(page.rows.len(),1,"a marked row at a page boundary shortened the page");
            seen.push(page.rows[0].event_identity.clone());
            assert_ne!(page.rows[0].after_state,states[6]);
            match page.next_cursor { Some(next)=>cursor=Some(next), None=>break }
        }
        assert_eq!(seen,[8,6,5,4,3,2,1].map(|n|format!("history-{n}")).to_vec());
        let diagnostic=load_event_history_page(pool,EventHistoryFilter::default(),true,None,20,HistorySummaryMode::None,true).await?;
        assert_eq!(diagnostic.rows.len(),8);
        let snapshot=diagnostic.rows.iter().find(|row|row.event_identity=="history-7").unwrap();
        assert_eq!(snapshot.after_state,states[6]);
        let marked_cursor=HistoryCursor {normalized_event_id:Some(snapshot.normalized_event_id),event_identity:snapshot.event_identity.clone(),position:None};
        let error=load_event_history_page(pool,EventHistoryFilter::default(),true,Some(&marked_cursor),1,HistorySummaryMode::None,false).await.unwrap_err();
        assert!(error.downcast_ref::<InvalidHistoryCursor>().is_some(),"marked snapshot became a product cursor: {error:#}");
        let original=diagnostic.rows.iter().find(|row|row.event_identity=="history-1").unwrap();
        assert!(original.logical_name_id.is_none());
        assert!(original.resource_id.is_some());
        assert_eq!(original.after_state,json!({}),"history selection changed the original resource-only grant");
        Ok(())
    }.await;
    database.cleanup().await?;
    result
}

/// The SQL of a history read built from `filter`, as the product page builds it.
fn product_read_sql(filter: &EventHistoryReadFilter) -> String {
    let mut query = QueryBuilder::<Postgres>::new("SELECT count(*)::bigint");
    push_history_source_for_filter(&mut query, filter, true, false, false);
    push_history_filters(&mut query, filter, true, ResolverSource::Condition);
    push_product_history_duplicate_filter(&mut query, filter, true);
    query.sql().to_owned()
}

/// The pointer-restatement clause a statement applies to rows aliased `alias`, by its exact text.
#[derive(Clone, Debug, PartialEq)]
pub(in crate::history) enum Clause {
    /// No clause: the read keeps every restatement.
    None,
    /// `NOT LIKE` alone: the read leaves every restatement out.
    Strict,
    /// `NOT LIKE ... OR logical_name_id IS NULL`: the read keeps a nameless restatement only.
    KeepUnnamed,
    /// `NOT LIKE ... OR logical_name_id IS NULL OR logical_name_id <> ALL($n::text[]) ...`, with
    /// this many name sets: the read keeps a restatement whose name one of its selectors does not
    /// select.
    KeepUnselected(usize),
    /// `NOT LIKE ... OR logical_name_id IS NULL OR logical_name_id NOT IN (...)`: the address walk
    /// keeps a restatement whose name is not one it lists pointer log rows by, from these names.
    KeepUnlisted(Names),
}

/// The set a `KeepUnlisted` clause reads, by the exact text of its subquery.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(in crate::history) enum Names {
    /// The authoritative statement's `address_historical` and `address_current_names`, a current
    /// name counted only while a readable binding of it is open at the publication's cutoff, to
    /// the role's own resource for a role candidate. The canonicality term is optional, and the
    /// bound decides the shape (`listed_names`).
    Ctes,
    /// The catalogue statement's `catalogue_anchors`, with no bind.
    CatalogueAnchors,
    /// The address's name anchors in `project_address_history_anchor` under the relation mask,
    /// with a bind for the address, an optional one for the namespace, and one for the mask.
    Catalogue,
}

const CTES_SET: &str = "SELECT historical.logical_name_id FROM address_historical historical \
    WHERE historical.logical_name_id IS NOT NULL UNION SELECT current_name.logical_name_id \
    FROM address_current_names current_name JOIN bigname_phase.surface_bindings binding \
    ON binding.chain_id = current_name.chain_id \
    AND binding.logical_name_id = current_name.logical_name_id \
    AND (current_name.role_resource_id IS NULL \
    OR binding.resource_id = current_name.role_resource_id)";
const CUTOFF_HEAD: &str = " JOIN (SELECT lineage.chain_id, \
    lineage.block_timestamp + interval '1 second' AS cutoff FROM bigname_phase.chain_lineage lineage \
    WHERE lineage.canonicality_state IN ('canonical', 'safe', 'finalized') AND (";
const CUTOFF_CHAIN: &str = "(lineage.chain_id = $ AND lineage.block_number = $)";
const CUTOFF_TAIL: &str = ")) publication ON publication.chain_id = binding.chain_id";
const NAMED_CURRENT: &str = " WHERE current_name.logical_name_id IS NOT NULL";
const OPEN_AT_CUTOFF: &str = " AND binding.active_from < publication.cutoff \
    AND (binding.active_to IS NULL OR binding.active_to >= publication.cutoff)";
const OPEN_UNBOUNDED: &str = " AND binding.active_to IS NULL";
const READABLE_BINDING: &str =
    " AND binding.canonicality_state IN ('canonical', 'safe', 'finalized')";
const BOUND_CHAIN: &str = "(binding.chain_id = $ AND binding.block_number <= $)";
const ANCHORS_SET: &str =
    "SELECT listed.anchor_id FROM catalogue_anchors listed WHERE listed.anchor_kind = 0";
const TABLE_SET: &str = "SELECT listed.anchor_id \
    FROM bigname_phase.project_address_history_anchor listed WHERE listed.address = $";
const TABLE_NAMESPACE: &str = " AND listed.namespace = $";
const TABLE_MASK: &str = " AND listed.anchor_kind = 0 \
    AND ((listed.current_mask | listed.historical_mask) & $::smallint) <> 0";

/// `rest` after one `$n` bind.
fn strip_bind(rest: &str) -> Option<&str> {
    let digits = rest.strip_prefix('$')?;
    let count = digits.len()
        - digits
            .trim_start_matches(|c: char| c.is_ascii_digit())
            .len();
    (count > 0).then(|| &digits[count..])
}

/// `rest` after `template`, each `$` of which stands for one `$n` bind.
fn strip_template<'s>(rest: &'s str, template: &str) -> Option<&'s str> {
    let mut parts = template.split('$');
    let mut rest = rest.strip_prefix(parts.next()?)?;
    for part in parts {
        rest = strip_bind(rest)?.strip_prefix(part)?;
    }
    Some(rest)
}

/// `rest` after one or more `template`s joined by ` OR `.
fn strip_alternatives<'s>(mut rest: &'s str, template: &str) -> Option<&'s str> {
    loop {
        rest = strip_template(rest, template)?;
        match rest.strip_prefix(" OR ") {
            Some(next) => rest = next,
            None => return Some(rest),
        }
    }
}

/// The set a `NOT IN (` opens, and the text after the set's closing parenthesis. The `Ctes`
/// set takes one of three shapes, by the read's publication bound: with a bound, the cutoff join
/// and the open-at-cutoff terms, then the binding bound on each chain; with an empty bound, no
/// openness term and `AND FALSE`; with none, the open-binding term alone.
fn listed_names(set: &str) -> Option<(Names, &str)> {
    if let Some(rest) = set.strip_prefix(CTES_SET) {
        let (rest, cutoff) = match rest.strip_prefix(CUTOFF_HEAD) {
            Some(chains) => (
                strip_alternatives(chains, CUTOFF_CHAIN)?.strip_prefix(CUTOFF_TAIL)?,
                true,
            ),
            None => (rest, false),
        };
        let rest = rest.strip_prefix(NAMED_CURRENT)?;
        let (rest, unbounded) = if cutoff {
            (rest.strip_prefix(OPEN_AT_CUTOFF)?, false)
        } else {
            match rest.strip_prefix(OPEN_UNBOUNDED) {
                Some(rest) => (rest, true),
                None => (rest, false),
            }
        };
        let rest = rest.strip_prefix(READABLE_BINDING).unwrap_or(rest);
        let rest = if cutoff {
            strip_alternatives(rest.strip_prefix(" AND (")?, BOUND_CHAIN)?.strip_prefix(')')?
        } else if unbounded {
            rest
        } else {
            rest.strip_prefix(" AND FALSE")?
        };
        return Some((Names::Ctes, rest.strip_prefix(')')?));
    }
    if let Some(rest) = set.strip_prefix(ANCHORS_SET) {
        return Some((Names::CatalogueAnchors, rest.strip_prefix(')')?));
    }
    let rest = strip_template(set, TABLE_SET)?;
    let rest = strip_template(rest, TABLE_NAMESPACE).unwrap_or(rest);
    let rest = strip_template(rest, TABLE_MASK)?;
    Some((Names::Catalogue, rest.strip_prefix(')')?))
}

/// The clause of `sql` for rows aliased `alias`, which may repeat it, as the resolver arms do.
/// Any other text around the marker, or two different clauses for one alias, fails, so a changed
/// clause cannot pass as one of these.
pub(in crate::history) fn restatement_clause(sql: &str, alias: &str) -> Clause {
    let marker = format!("{alias}.event_identity NOT LIKE '%Changed:linked-restatement:%'");
    let unnamed = format!(" OR {alias}.logical_name_id IS NULL");
    let unselected = format!(" OR {alias}.logical_name_id <> ALL($");
    let unlisted = format!(" OR {alias}.logical_name_id NOT IN (");
    let mut clauses = Vec::new();
    for (at, _) in sql.match_indices(&marker) {
        let (before, after) = (&sql[..at], &sql[at + marker.len()..]);
        let clause = if before.ends_with(" AND (") {
            let mut rest = after
                .strip_prefix(unnamed.as_str())
                .unwrap_or_else(|| panic!("a restatement clause for {alias} in other text: {sql}"));
            let mut sets = 0;
            let mut listed = None;
            if let Some(set) = rest.strip_prefix(unlisted.as_str()) {
                let (names, tail) = listed_names(set)
                    .unwrap_or_else(|| panic!("a listed-name set in other text: {sql}"));
                listed = Some(names);
                rest = tail;
            }
            while let Some(bind) = rest.strip_prefix(unselected.as_str()) {
                let digits =
                    bind.len() - bind.trim_start_matches(|c: char| c.is_ascii_digit()).len();
                assert!(digits > 0, "a name set with no bind: {sql}");
                rest = bind[digits..]
                    .strip_prefix("::text[])")
                    .unwrap_or_else(|| panic!("a name set in other text: {sql}"));
                sets += 1;
            }
            assert!(
                rest.starts_with(')'),
                "a restatement clause for {alias} in other text: {sql}"
            );
            match (listed, sets) {
                (Some(names), 0) => Clause::KeepUnlisted(names),
                (Some(_), _) => panic!("a listed-name set with selector sets: {sql}"),
                (None, 0) => Clause::KeepUnnamed,
                (None, sets) => Clause::KeepUnselected(sets),
            }
        } else if before.ends_with(" AND ") {
            Clause::Strict
        } else {
            panic!("a restatement clause for {alias} in other text: {sql}")
        };
        clauses.push(clause);
    }
    clauses.dedup();
    match clauses.as_slice() {
        [] => Clause::None,
        [clause] => clause.clone(),
        _ => panic!("different restatement clauses for {alias}: {sql}"),
    }
}

/// Each form of the walk's listed-name set parses to its own `Names`, binds and optional terms
/// included, and the parser fails on any other text, so a test reading a statement's clause
/// tells the forms apart exactly.
#[test]
fn the_listed_name_sets_parse_exactly() {
    let clause = |set: &str| {
        format!(
            "SELECT 1 FROM normalized_events ne WHERE TRUE AND (ne.event_identity NOT LIKE \
             '%Changed:linked-restatement:%' OR ne.logical_name_id IS NULL OR ne.logical_name_id \
             NOT IN ({set}))"
        )
    };
    let cutoff = " JOIN (SELECT lineage.chain_id, lineage.block_timestamp + interval '1 second' \
                  AS cutoff FROM bigname_phase.chain_lineage lineage WHERE \
                  lineage.canonicality_state IN ('canonical', 'safe', 'finalized') AND \
                  ((lineage.chain_id = $1 AND lineage.block_number = $2) OR \
                  (lineage.chain_id = $3 AND lineage.block_number = $4))) publication \
                  ON publication.chain_id = binding.chain_id";
    let bound = " AND ((binding.chain_id = $5 AND binding.block_number <= $6) OR \
                 (binding.chain_id = $7 AND binding.block_number <= $8))";
    for (set, names) in [
        (
            format!("{CTES_SET}{NAMED_CURRENT}{OPEN_UNBOUNDED}"),
            Names::Ctes,
        ),
        (
            format!("{CTES_SET}{NAMED_CURRENT}{READABLE_BINDING} AND FALSE"),
            Names::Ctes,
        ),
        (
            format!("{CTES_SET}{cutoff}{NAMED_CURRENT}{OPEN_AT_CUTOFF}{READABLE_BINDING}{bound}"),
            Names::Ctes,
        ),
        (
            format!("{CTES_SET}{cutoff}{NAMED_CURRENT}{OPEN_AT_CUTOFF}{bound}"),
            Names::Ctes,
        ),
        (ANCHORS_SET.to_owned(), Names::CatalogueAnchors),
        (
            "SELECT listed.anchor_id FROM bigname_phase.project_address_history_anchor listed \
             WHERE listed.address = $1 AND listed.namespace = $2 AND listed.anchor_kind = 0 \
             AND ((listed.current_mask | listed.historical_mask) & $3::smallint) <> 0"
                .to_owned(),
            Names::Catalogue,
        ),
        (
            "SELECT listed.anchor_id FROM bigname_phase.project_address_history_anchor listed \
             WHERE listed.address = $1 AND listed.anchor_kind = 0 \
             AND ((listed.current_mask | listed.historical_mask) & $2::smallint) <> 0"
                .to_owned(),
            Names::Catalogue,
        ),
    ] {
        assert_eq!(
            restatement_clause(&clause(&set), "ne"),
            Clause::KeepUnlisted(names),
            "{set}"
        );
    }
    for set in [
        CTES_SET.to_owned(),
        // A bound read that judges openness by the field alone, not at the publication's cutoff.
        format!("{CTES_SET}{NAMED_CURRENT}{OPEN_UNBOUNDED}{READABLE_BINDING}{bound}"),
        format!("{CTES_SET}{cutoff}{NAMED_CURRENT}{OPEN_UNBOUNDED}{bound}"),
        format!("{CTES_SET}{NAMED_CURRENT}"),
        format!("{ANCHORS_SET} AND listed.chain_id = $1"),
        "SELECT listed.anchor_id FROM bigname_phase.project_address_history_anchor listed \
         WHERE listed.address = $1 AND listed.anchor_kind = 0"
            .to_owned(),
    ] {
        let sql = clause(&set);
        assert!(
            std::panic::catch_unwind(|| restatement_clause(&sql, "ne")).is_err(),
            "parsed other text: {set}"
        );
    }
}

/// A pointer-first ENSv2 registration's pointer rows have no resource, and a token in a registry
/// nothing mounts has no name, so its pointer rows have neither. Registration-keyed reads cannot
/// list any pointer log row and keep every restatement at `TokenResource`. Reads of a name or its
/// resources list a pointer log row only by its name, so they leave a restatement out only when
/// they select its name: they keep a nameless one, and one carrying a name the registration no
/// longer has. The address walk's `scope=both` does the same with the names it lists by.
/// An address read whose anchors are resources only cannot list any pointer log row either, and
/// keeps every restatement. Every other read and the stored event counts list the pointer log's
/// row, or no copy, and leave every restatement out.
#[test]
fn only_registration_keyed_reads_keep_the_pointer_restatement() {
    use super::super::{
        EventHistoryResolverFilter, HistoryScope,
        count_contract::block_event_counts_sql,
        duplicates::{WalkNames, push_fixed_product_history_duplicate_filter},
        resolver_source,
        selectors::product_registration_history_selector,
    };
    const OWNER: &str = "0x00000000000000000000000000000000000000a7";
    let resource = uuid::Uuid::from_u128(0x560);
    let name = "ens:fresh.eth".to_owned();
    let selected = |selector| EventHistoryReadFilter {
        selectors: vec![selector],
        ..Default::default()
    };
    // An address read by anchors (`/v1/events?address=` with another anchor) wraps the address's
    // anchors with its root role and participant rows.
    let address = |anchors| {
        selected(HistorySelector::OrAccountParticipants {
            anchors: Box::new(HistorySelector::OrRootPermissionSubject {
                anchors: Box::new(anchors),
                subject: OWNER.to_owned(),
                namespace: Some("ens".to_owned()),
            }),
            address: OWNER.to_owned(),
            namespace: Some("ens".to_owned()),
            relations: None,
        })
    };
    let resolver = EventHistoryReadFilter {
        resolver: Some(EventHistoryResolverFilter {
            chain_id: "ethereum-sepolia".to_owned(),
            address: "0x742391c65d06e5d98e78164e34a573f8bc15572f".to_owned(),
        }),
        ..Default::default()
    };
    let reads = [
        (
            "registration_id",
            EventHistoryReadFilter {
                registration_id: Some(resource),
                registration_id_is_public: true,
                selectors: vec![product_registration_history_selector(
                    vec![resource],
                    vec![name.clone()],
                )],
                ..Default::default()
            },
            Clause::None,
        ),
        (
            "name scope=registration",
            selected(HistorySelector::resources(vec![resource])),
            Clause::None,
        ),
        (
            "name scope=both and ?name=",
            selected(HistorySelector::logical_names_or_resources(
                vec![name.clone()],
                vec![resource],
            )),
            Clause::KeepUnselected(1),
        ),
        (
            "?address=",
            address(HistorySelector::logical_names_or_resources(
                vec![name.clone()],
                vec![resource],
            )),
            Clause::KeepUnselected(1),
        ),
        (
            "?address= with no name anchor",
            address(HistorySelector::resources(vec![resource])),
            Clause::None,
        ),
        (
            "name scope=name",
            selected(HistorySelector::logical_names(vec![name.clone()])),
            Clause::Strict,
        ),
        (
            "contract_address",
            EventHistoryReadFilter {
                contract_address: Some("0x8883ad83d864b980e4e59616064435a3e4e13da0".to_owned()),
                ..Default::default()
            },
            Clause::Strict,
        ),
        ("resolver", resolver.clone(), Clause::Strict),
        (
            "unanchored",
            EventHistoryReadFilter::default(),
            Clause::Strict,
        ),
    ];
    for (read, filter, clause) in &reads {
        assert_eq!(
            restatement_clause(&product_read_sql(filter), "ne"),
            *clause,
            "{read}"
        );
    }
    // A resolver read takes its rows from its own arms. Without a page bound the arms have no
    // limit and their union, aliased `ne`, takes the outer filter. A page read bounds each arm,
    // so each arm also filters its own `candidate` rows before its limit.
    for bound in [
        None,
        Some(resolver_source::ResolverPageBound {
            order: resolver.order,
            limit: 51,
            has_cursor: false,
            cursor_block: None,
        }),
    ] {
        let mut arms = QueryBuilder::<Postgres>::new("SELECT count(*)::bigint");
        let source = resolver_source::push_history_source_for_page(
            &mut arms, &resolver, true, false, false, bound,
        );
        push_history_filters(&mut arms, &resolver, true, source);
        push_product_history_duplicate_filter(&mut arms, &resolver, true);
        let sql = arms.sql();
        let union = sql.find(") ne ").expect("the resolver arms' union");
        assert!(
            sql.find(" AND ne.event_identity NOT LIKE '%Changed:linked-restatement:%'")
                .is_some_and(|outer| outer > union),
            "resolver arms, page bound {}: {sql}",
            bound.is_some()
        );
        assert_eq!(restatement_clause(sql, "ne"), Clause::Strict);
        assert_eq!(
            restatement_clause(sql, "candidate"),
            if bound.is_some() {
                Clause::Strict
            } else {
                Clause::None
            },
            "resolver arms, page bound {}: {sql}",
            bound.is_some()
        );
    }
    // The walk's `scope=both` keeps a restatement whose name is not one it lists by, read from
    // the set of the statement's mode. Its other scopes read no set.
    let bounds = std::collections::BTreeMap::from([("ethereum-sepolia".to_owned(), 10_i64)]);
    for (names, listed) in [
        (
            WalkNames::Ctes {
                canonical_only: true,
                published: Some(&bounds),
            },
            Names::Ctes,
        ),
        (WalkNames::CatalogueAnchors, Names::CatalogueAnchors),
        (
            WalkNames::Catalogue {
                address: OWNER,
                namespace: Some("ens"),
                relation_mask: 7,
            },
            Names::Catalogue,
        ),
    ] {
        for (scope, clause) in [
            (HistoryScope::Surface, Clause::Strict),
            (HistoryScope::Both, Clause::KeepUnlisted(listed)),
            (HistoryScope::Resource, Clause::None),
        ] {
            let mut walk =
                QueryBuilder::<Postgres>::new("SELECT 1 FROM normalized_events ne WHERE TRUE");
            push_fixed_product_history_duplicate_filter(&mut walk, scope, names);
            assert_eq!(
                restatement_clause(walk.sql(), "ne"),
                clause,
                "address walk scope={} {listed:?}",
                scope.as_str()
            );
        }
    }
    assert_eq!(
        restatement_clause(&block_event_counts_sql(), "ne"),
        Clause::Strict,
        "stored counts"
    );
}

/// Three rows: a named token's pointer log row (its name, no resource), its restatement (the
/// name and the resource R), and the restatement of a token with no name (R only), as a token
/// registered pointer first in a registry nothing mounts leaves it. A second name stands for the
/// name R is read under once its registry is mounted somewhere else. Each read lists, and counts,
/// one copy of each change its selector reaches. The `registration_id` read stands for a
/// registration that was never mounted: it reaches the nameless restatement through R alone.
#[tokio::test]
async fn name_or_resource_reads_keep_a_nameless_pointer_restatement() -> Result<()> {
    use std::collections::BTreeSet;

    use super::super::{
        HistorySummaryMode, paging::load_history_page,
        selectors::product_registration_history_selector,
    };
    const NAMEHASH: &str = "0x0000000000000000000000000000000000000000000000000000000000000560";
    const LATER_HASH: &str = "0x0000000000000000000000000000000000000000000000000000000000000561";
    const OWNER: &str = "0x00000000000000000000000000000000000000a7";
    const POINTER_LOG: &str = "pointer-log:SubregistryChanged";
    const NAMED: &str = "named:SubregistryChanged:linked-restatement:0x0b";
    const NAMELESS: &str = "nameless:SubregistryChanged:linked-restatement:0x0a";
    let name = format!("ens:{NAMEHASH}");
    // The name the registration is read under after its registry is mounted somewhere else.
    let later = format!("ens:{LATER_HASH}");
    let resource = uuid::Uuid::from_u128(0x560);
    let database = TestDatabase::create(
        TestDatabaseConfig::new("pointer_restatement_rows").pool_max_connections(1),
    )
    .await?;
    let result = async {
        let pool = database.pool();
        let mut connection = pool.acquire().await?;
        sqlx::raw_sql("CREATE SCHEMA bigname_phase; SET search_path TO bigname_phase, public")
            .execute(&mut *connection)
            .await?;
        for baseline in [
            include_str!("../../schema/baseline/01_chain.sql"),
            include_str!("../../schema/baseline/02_raw_facts.sql"),
            include_str!("../../schema/baseline/03_identity.sql"),
            include_str!("../../schema/baseline/04_manifests.sql"),
            include_str!("../../schema/baseline/05_normalized_events.sql"),
            // Resource selectors load pointer-attributed record writes from the projections.
            include_str!("../../schema/baseline/06_projections.sql"),
        ] {
            sqlx::raw_sql(baseline).execute(&mut *connection).await?;
        }
        sqlx::raw_sql(&format!(
            r#"
            INSERT INTO chain_lineage
                (chain_id, block_hash, block_number, block_timestamp, canonicality_state)
            SELECT 'ethereum-sepolia', 'block-' || n, n, to_timestamp(n), 'canonical'
            FROM generate_series(1, 2) n;
            INSERT INTO name_surfaces
                (logical_name_id, namespace, raw_name, raw_labels, dns_encoded_name, namehash,
                 labelhashes, normalizer_version, visibility_state, chain_id, block_hash,
                 block_number, canonicality_state)
            VALUES ('{name}', 'ens', 'fresh.eth', ARRAY['fresh', 'eth'], '\x00'::bytea,
                    '{NAMEHASH}', ARRAY['{NAMEHASH}', 'eth'], 'test', 'active',
                    'ethereum-sepolia', 'block-1', 1, 'canonical');
            INSERT INTO name_surfaces
                (logical_name_id, namespace, raw_name, raw_labels, dns_encoded_name, namehash,
                 labelhashes, normalizer_version, visibility_state, chain_id, block_hash,
                 block_number, canonicality_state)
            VALUES ('{later}', 'ens', 'later.eth', ARRAY['later', 'eth'], '\x00'::bytea,
                    '{LATER_HASH}', ARRAY['{LATER_HASH}', 'eth'], 'test', 'active',
                    'ethereum-sepolia', 'block-2', 2, 'canonical');
            INSERT INTO resources
                (resource_id, chain_id, block_hash, block_number, canonicality_state)
            VALUES ('{resource}', 'ethereum-sepolia', 'block-1', 1, 'canonical');
            "#
        ))
        .execute(&mut *connection)
        .await?;
        // A subregistry change, so no row is a resolver pointer that record attribution reads.
        for (identity, named, with_resource, block, log) in [
            (POINTER_LOG, true, false, 1_i64, 1_i64),
            (NAMED, true, true, 1, 2),
            (NAMELESS, false, true, 2, 2),
        ] {
            sqlx::query(
                "INSERT INTO normalized_events
                     (event_identity, namespace, logical_name_id, resource_id, event_kind,
                      source_family, manifest_version, chain_id, block_hash, block_number,
                      transaction_hash, transaction_index, log_index, derivation_kind,
                      canonicality_state, after_state)
                 VALUES ($1, 'ens', $2, $3, 'SubregistryChanged', 'ens_v2_registry_l1', 1,
                         'ethereum-sepolia', $4, $5, $6, 0, $7,
                         'ens_v2_registry_resource_surface', 'canonical', $8)",
            )
            .bind(identity)
            .bind(named.then(|| name.clone()))
            .bind(with_resource.then_some(resource))
            .bind(format!("block-{block}"))
            .bind(block)
            .bind(format!("tx-{block}"))
            .bind(log)
            .bind(serde_json::json!({"subregistry": "0x00000000000000000000000000000000000000d7"}))
            .execute(&mut *connection)
            .await?;
        }
        drop(connection);

        let both = HistorySelector::logical_names_or_resources(vec![name.clone()], vec![resource]);
        let selected = |selector| EventHistoryReadFilter {
            selectors: vec![selector],
            ..Default::default()
        };
        // An address read by anchors wraps them with the address's root role and participant rows.
        let address = |anchors| {
            selected(HistorySelector::OrAccountParticipants {
                anchors: Box::new(HistorySelector::OrRootPermissionSubject {
                    anchors: Box::new(anchors),
                    subject: OWNER.to_owned(),
                    namespace: Some("ens".to_owned()),
                }),
                address: OWNER.to_owned(),
                namespace: Some("ens".to_owned()),
                relations: None,
            })
        };
        let reads: [(&str, EventHistoryReadFilter, &[&str]); 8] = [
            (
                "name scope=both and ?name=",
                selected(both.clone()),
                &[POINTER_LOG, NAMELESS],
            ),
            // The registration read under a later name: it selects that name or R, so it cannot
            // list the pointer log row, which carries the first name, and keeps the restatement.
            (
                "name scope=both under a later name",
                selected(HistorySelector::logical_names_or_resources(
                    vec![later.clone()],
                    vec![resource],
                )),
                &[NAMED, NAMELESS],
            ),
            ("?address=", address(both), &[POINTER_LOG, NAMELESS]),
            // `/v1/events?address=X&resolver=Z` for an address whose anchors have no name: no
            // pointer log row has a resource, so the read keeps both restatements.
            (
                "?address= with no name anchor",
                address(HistorySelector::resources(vec![resource])),
                &[NAMED, NAMELESS],
            ),
            (
                "name scope=name",
                selected(HistorySelector::logical_names(vec![name.clone()])),
                &[POINTER_LOG],
            ),
            (
                "name scope=registration",
                selected(HistorySelector::resources(vec![resource])),
                &[NAMED, NAMELESS],
            ),
            (
                "registration_id",
                EventHistoryReadFilter {
                    registration_id: Some(resource),
                    registration_id_is_public: true,
                    selectors: vec![product_registration_history_selector(
                        vec![resource],
                        Vec::new(),
                    )],
                    ..Default::default()
                },
                &[NAMED, NAMELESS],
            ),
            (
                "unanchored",
                EventHistoryReadFilter::default(),
                &[POINTER_LOG],
            ),
        ];
        for (read, filter, expected) in reads {
            let page = load_history_page(
                pool,
                filter,
                true,
                None,
                50,
                HistorySummaryMode::Count,
                false,
                None,
            )
            .await?;
            let listed: BTreeSet<&str> = page
                .rows
                .iter()
                .map(|row| row.event_identity.as_str())
                .collect();
            assert_eq!(
                listed,
                expected.iter().copied().collect::<BTreeSet<_>>(),
                "{read}"
            );
            assert_eq!(
                page.summary.as_ref().map(|summary| summary.total_count),
                Some(expected.len() as u64),
                "{read} total_count"
            );
        }
        Ok(())
    }
    .await;
    database.cleanup().await?;
    result
}
