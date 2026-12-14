//! A registration's first pointer change, whose rows carry the name it had before its registry
//! was remounted, through the address walk in both modes. An ENSv2 registry that emits a pointer
//! before `TokenResource` leaves two rows: the pointer log's row, with the name and no resource,
//! and its restatement at `TokenResource`, with the name and the resource. The walk's
//! `scope=both` lists the pointer log's row only by its name, so it keeps the restatement exactly
//! when that name is not one it lists by. Hand-shaped rows, as in `direct_account_tests.rs`: they
//! test the reader's SQL, not Project's producers. The route test in the API suite publishes the
//! same classes through Project.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::Result;
use bigname_test_support::{TestDatabase, TestDatabaseConfig};
use serde_json::{Value, json};
use sqlx::{PgConnection, Postgres, QueryBuilder};
use uuid::Uuid;

use super::{
    AddressRead, Witness, catalogue_count, catalogue_direct_count, catalogue_source,
    matches::Membership, source, walk,
};
use crate::{
    AddressNameRelation,
    history::{
        EventHistoryReadFilter, HistoryScope,
        duplicates::tests::{Clause, Names, restatement_clause},
    },
};

/// One read case: label, address, the relations it reads, and the rows it should list.
type Case<'a> = (
    &'a str,
    &'a str,
    Option<&'a [AddressNameRelation]>,
    Vec<&'a str>,
);

/// One seeded event: kind, identity, name, resource, block, log index and after state.
type SeedEvent<'a> = (
    &'a str,
    &'a str,
    Option<String>,
    Option<Uuid>,
    i64,
    i64,
    Value,
);

const CHAIN: &str = "ethereum-sepolia";
/// The registrant: it holds the first name from the registration's grant, and the second from the
/// remount's.
const OWNER: &str = "0x00000000000000000000000000000000000567a1";
/// Took the token before the first registry let it go, and still holds it, with its roles.
const HOLDER_BOTH: &str = "0x00000000000000000000000000000000000567b1";
/// Took the token, with its roles, after the remount: its only names are the second name.
const TRANSFEREE: &str = "0x00000000000000000000000000000000000567c1";
/// Granted a role on the resource after the remount.
const ROLE_HOLDER: &str = "0x00000000000000000000000000000000000567d1";
/// Granted a role on the resource before the remount, still holding it.
const ROLE_HOLDER_BEFORE: &str = "0x00000000000000000000000000000000000567d2";
/// Granted a role on the resource and revoked before the remount.
const ROLE_HOLDER_REVOKED: &str = "0x00000000000000000000000000000000000567d3";
/// Holds a role on a registration that was never remounted.
const ROLE_HOLDER_UNMOVED: &str = "0x00000000000000000000000000000000000567d4";
/// Holds nothing.
const EMPTY: &str = "0x00000000000000000000000000000000000567e1";
/// Granted a role on the resource before the remount, and read at a publication before the first
/// registry let the registry go, while Interpret has already closed the first name's binding.
const ROLE_HOLDER_WINDOW: &str = "0x00000000000000000000000000000000000567d5";
/// Took a token with no name, and holds a role on it. Its binding was recorded at a published
/// block but starts after the publication's cutoff.
const LATE_START_HOLDER: &str = "0x00000000000000000000000000000000000567d6";
/// The registrant of the never-remounted registration.
const OTHER_OWNER: &str = "0x00000000000000000000000000000000000567f1";
const RESOLVER: &str = "0x00000000000000000000000000000000000000e7";
const SUBREGISTRY: &str = "0x00000000000000000000000000000000000000f7";

/// `x.alpha.eth`, the token's name when it registered.
const FIRST: &str = "ens:0x0000000000000000000000000000000000000000000000000000000000005671";
/// `x.beta.eth`, its name once `beta.eth` mounts the registry `alpha.eth` let go.
const LATER: &str = "ens:0x0000000000000000000000000000000000000000000000000000000000005672";
/// `z.gamma.eth`, a pointer-first registration whose registry was never remounted.
const UNMOVED: &str = "ens:0x0000000000000000000000000000000000000000000000000000000000005678";
/// `m.delta.eth`, a name whose binding starts after the publication it is read at.
const LATE: &str = "ens:0x0000000000000000000000000000000000000000000000000000000000005679";

const GRANTED: &str = "x:RegistrationGranted";
const POINTER_RESOLVER: &str = "x:ResolverChanged";
const POINTER_SUBREGISTRY: &str = "x:SubregistryChanged";
const RESTATED_RESOLVER: &str = "x:ResolverChanged:linked-restatement:0x567";
const RESTATED_SUBREGISTRY: &str = "x:SubregistryChanged:linked-restatement:0x567";
const HELD: &str = "x:TokenControlTransferred:holder-both";
const REGRANTED: &str = "x:RegistrationGranted:topology:0x00d9:0x567";
const REMOUNT_RESOLVER: &str = "x:ResolverChanged:topology:0x00d9:0x567";
const REMOUNT_SUBREGISTRY: &str = "x:SubregistryChanged:topology:0x00d9:0x567";
const TRANSFERRED: &str = "x:TokenControlTransferred:transferee";
const UNMOVED_GRANTED: &str = "z:RegistrationGranted";
const UNMOVED_POINTER: &str = "z:ResolverChanged";
const UNMOVED_RESTATED: &str = "z:ResolverChanged:linked-restatement:0x568";
const LATE_POINTER: &str = "m:ResolverChanged";
const LATE_RESTATED: &str = "m:ResolverChanged:linked-restatement:0x569";
const LATE_TRANSFERRED: &str = "m:TokenControlTransferred:late-start-holder";

/// Every change of `x` but its first pointer changes, which each read lists once, by one row.
const X_REST: [&str; 6] = [
    GRANTED,
    HELD,
    REGRANTED,
    REMOUNT_RESOLVER,
    REMOUNT_SUBREGISTRY,
    TRANSFERRED,
];

fn resource() -> Uuid {
    Uuid::from_u128(0x567)
}

fn unmoved_resource() -> Uuid {
    Uuid::from_u128(0x568)
}

fn late_resource() -> Uuid {
    Uuid::from_u128(0x569)
}

/// The registration that takes `x.alpha.eth` once `x` has left it.
fn retaken_resource() -> Uuid {
    Uuid::from_u128(0x56a)
}

/// The walk's statements pick the form of the listed-name set by the read's mode and by whether
/// the statement holds `catalogue_anchors`. The authoritative statements read their own CTEs.
/// The catalogue page and the bucket seek after a bucket read `catalogue_anchors`, so the walk's
/// hot path scans nothing more. The first seek, the handoff winners, the over-cap proof and the
/// direct count, which have no `catalogue_anchors`, read the anchor table.
#[test]
fn each_walk_statement_reads_the_names_of_its_own_mode() {
    let bounds = BTreeMap::from([(CHAIN.to_owned(), 10_i64)]);
    let no_bounds = BTreeMap::new();
    let filter = EventHistoryReadFilter::default();
    let kinds = EventHistoryReadFilter {
        event_kinds: vec!["SubregistryChanged".into()],
        ..Default::default()
    };
    let groups = json!([]);
    let names = vec![FIRST.to_owned()];
    for (published, canonical_only, namespace) in [
        (Some(&bounds), true, Some("ens")),
        (Some(&no_bounds), true, None),
        (None, false, Some("ens")),
    ] {
        let authoritative = AddressRead {
            address: TRANSFEREE,
            namespace,
            relations: None,
            scope: HistoryScope::Both,
            canonical_only,
            published,
            catalogue: false,
        };
        let catalogue = AddressRead {
            catalogue: true,
            ..authoritative
        };
        let mut statements: Vec<(&str, QueryBuilder<'_, Postgres>, Names)> = Vec::new();
        let mut query = QueryBuilder::new("");
        source::push_candidate_query(&mut query, &authoritative, &filter, None);
        statements.push(("authoritative candidates", query, Names::Ctes));
        let mut query = QueryBuilder::new("");
        source::push_handoff_query(&mut query, &authoritative, &filter, &groups);
        statements.push(("authoritative handoff winners", query, Names::Ctes));
        let mut query = QueryBuilder::new("");
        catalogue_source::push_candidate_query(&mut query, &catalogue, &filter, None, 0, None, 2);
        statements.push(("catalogue page", query, Names::CatalogueAnchors));
        let mut query = QueryBuilder::new("");
        catalogue_source::push_seek_query(&mut query, &catalogue, &filter, Some(0));
        statements.push((
            "catalogue seek after a bucket",
            query,
            Names::CatalogueAnchors,
        ));
        let mut query = QueryBuilder::new("");
        catalogue_source::push_seek_query(&mut query, &catalogue, &filter, None);
        statements.push(("catalogue first seek", query, Names::Catalogue));
        let mut query = QueryBuilder::new("");
        source::push_handoff_query(&mut query, &catalogue, &filter, &groups);
        statements.push(("catalogue handoff winners", query, Names::Catalogue));
        let mut query = QueryBuilder::new("");
        catalogue_count::push_proof_query(&mut query, &catalogue, &filter, &names, 3);
        statements.push(("catalogue over-cap proof", query, Names::Catalogue));
        let mut query = QueryBuilder::new("");
        catalogue_direct_count::push_query(&mut query, &catalogue, &kinds, None);
        statements.push(("catalogue direct count", query, Names::Catalogue));
        for (label, query, names) in &statements {
            assert_eq!(
                restatement_clause(query.sql(), "ne"),
                Clause::KeepUnlisted(*names),
                "{label}, bound {published:?}, canonical only {canonical_only}, namespace \
                 {namespace:?}"
            );
        }
    }
}

/// One copy of each pointer change per read, the same rows in both modes, and a count equal to
/// the rows, for every class of holder of a registration whose registry was remounted. The
/// restatement carries the first name. Each address's evidence is shaped on its own, so one
/// fixture holds every class.
#[tokio::test]
async fn a_remounted_registration_lists_its_first_pointer_change_once_in_both_modes() -> Result<()>
{
    let database = TestDatabase::create(
        TestDatabaseConfig::new("history_walk_restatement").pool_max_connections(1),
    )
    .await?;
    let result = async {
        let mut conn = database.pool().acquire().await?;
        install(&mut conn).await?;
        let bounds = BTreeMap::from([(CHAIN.to_owned(), 10_i64)]);
        let filter = EventHistoryReadFilter::default();
        let restated = [RESTATED_RESOLVER, RESTATED_SUBREGISTRY];
        let by_pointer_log = [POINTER_RESOLVER, POINTER_SUBREGISTRY];
        let role_holder = [AddressNameRelation::RoleHolder];
        let token_holder = [AddressNameRelation::TokenHolder];
        let cases: [Case<'_>; 11] = [
            // The address reaches the resource and holds only the later name, so no read of it
            // lists the pointer log's row. Its stale role candidate of the first name is open
            // only to the registration that took the name since, not to the role's resource.
            ("transferee", TRANSFEREE, None, with(&X_REST, &restated)),
            // A role on R granted after the remount, while another registration holds the first
            // name: the role reaches the first name through R, where its binding is closed.
            (
                "role holder after the remount",
                ROLE_HOLDER,
                None,
                with(&X_REST, &restated),
            ),
            (
                "role holder before the remount",
                ROLE_HOLDER_BEFORE,
                None,
                with(&X_REST, &restated),
            ),
            // The read lists by the first name, so the restatement stays out: not two copies.
            (
                "holder of both names",
                HOLDER_BOTH,
                None,
                with(&X_REST, &by_pointer_log),
            ),
            ("registrant", OWNER, None, with(&X_REST, &by_pointer_log)),
            // The listed names follow the read's relations: under `role_holder` alone the first
            // name, held as a token holder, is not one the read lists by.
            (
                "holder of both names, role_holder",
                HOLDER_BOTH,
                Some(&role_holder),
                with(&X_REST, &restated),
            ),
            (
                "holder of both names, token_holder",
                HOLDER_BOTH,
                Some(&token_holder),
                with(&X_REST, &by_pointer_log),
            ),
            (
                "role holder revoked before the remount",
                ROLE_HOLDER_REVOKED,
                None,
                Vec::new(),
            ),
            ("nothing held", EMPTY, None, Vec::new()),
            // Never remounted: the name still selects the resource, so the read lists the pointer
            // log's row by it.
            (
                "role holder of an unmoved registration",
                ROLE_HOLDER_UNMOVED,
                None,
                vec![UNMOVED_GRANTED, UNMOVED_POINTER],
            ),
            (
                "transferee, any namespace",
                TRANSFEREE,
                None,
                with(&X_REST, &restated),
            ),
        ];
        for (index, (label, address, relations, expected)) in cases.iter().enumerate() {
            let authoritative = AddressRead {
                address,
                namespace: (index + 1 < cases.len()).then_some("ens"),
                relations: *relations,
                scope: HistoryScope::Both,
                canonical_only: true,
                published: Some(&bounds),
                catalogue: false,
            };
            both_modes(&mut conn, label, &authoritative, &filter, expected).await?;
        }

        // The publication is block 2. Interpret has already closed the first name's binding at
        // block 3, the unmount, and Project has not published it. The composer and the
        // catalogue judge the binding open at the publication's cutoff, so the read lists the
        // pointer log's row by the first name and leaves the restatement out: once, in both
        // modes. The routes bound the events by the publication, and so does this read.
        let unpublished = BTreeMap::from([(CHAIN.to_owned(), 2_i64)]);
        let window = AddressRead {
            address: ROLE_HOLDER_WINDOW,
            namespace: Some("ens"),
            relations: None,
            scope: HistoryScope::Both,
            canonical_only: true,
            published: Some(&unpublished),
            catalogue: false,
        };
        let to_publication = EventHistoryReadFilter {
            to_block: Some(2),
            ..Default::default()
        };
        both_modes(
            &mut conn,
            "role holder before the unmount, read before it is published",
            &window,
            &to_publication,
            &[GRANTED, POINTER_RESOLVER, POINTER_SUBREGISTRY, HELD],
        )
        .await?;
        // A binding recorded at a published block whose start is after the publication's cutoff
        // is not open there, as the composer reads it, so its name is not one the read lists by.
        let late = AddressRead {
            address: LATE_START_HOLDER,
            ..window
        };
        both_modes(
            &mut conn,
            "binding starting after the publication",
            &AddressRead {
                published: Some(&bounds),
                ..late
            },
            &filter,
            &[LATE_RESTATED, LATE_TRANSFERRED],
        )
        .await?;

        // `scope=registration` keeps every restatement: the same change, by the same row.
        let read = AddressRead {
            address: TRANSFEREE,
            namespace: Some("ens"),
            relations: None,
            scope: HistoryScope::Resource,
            canonical_only: true,
            published: Some(&bounds),
            catalogue: false,
        };
        let expected: BTreeSet<&str> = with(&X_REST, &restated).into_iter().collect();
        assert_eq!(
            authoritative_listing(&mut conn, &read, &filter).await?,
            expected,
            "transferee scope=registration: authoritative"
        );
        let catalogue = AddressRead {
            catalogue: true,
            ..read
        };
        assert_eq!(
            catalogue_walk(&mut conn, &catalogue, &filter).await?.0,
            expected,
            "transferee scope=registration: catalogue"
        );

        // A direct-only kind is counted by the catalogue's scalar count. Its resource arm counts
        // the restatement, which no name anchor of the address covers.
        let kinds = EventHistoryReadFilter {
            event_kinds: vec!["SubregistryChanged".into()],
            ..Default::default()
        };
        let read = AddressRead {
            address: TRANSFEREE,
            namespace: Some("ens"),
            relations: None,
            scope: HistoryScope::Both,
            canonical_only: true,
            published: Some(&bounds),
            catalogue: true,
        };
        let expected = BTreeSet::from([RESTATED_SUBREGISTRY, REMOUNT_SUBREGISTRY]);
        assert_eq!(
            catalogue_direct_count::count(&mut conn, &read, &kinds, None).await?,
            2,
            "transferee kind=SubregistryChanged: direct count"
        );
        assert_eq!(
            catalogue_walk(&mut conn, &read, &kinds).await?.0,
            expected,
            "transferee kind=SubregistryChanged: catalogue"
        );
        assert_eq!(
            authoritative_listing(
                &mut conn,
                &AddressRead {
                    catalogue: false,
                    ..read
                },
                &kinds
            )
            .await?,
            expected,
            "transferee kind=SubregistryChanged: authoritative"
        );

        // The statements without `catalogue_anchors` run their anchor-table form. The proof
        // counts the first name's changes, its restatements left out, past a cap of 3.
        let holder = AddressRead {
            address: HOLDER_BOTH,
            ..read
        };
        assert_eq!(
            catalogue_count::prove_over_cap(&mut conn, &holder, &filter, 3).await?,
            Some(4)
        );
        let groups =
            json!([{"chain":CHAIN,"block":1,"hash":"block-1","node":"none","origin":"none"}]);
        for read in [
            holder,
            AddressRead {
                catalogue: false,
                ..holder
            },
        ] {
            let mut query = QueryBuilder::<Postgres>::new("");
            source::push_handoff_query(&mut query, &read, &filter, &groups);
            let peers: Vec<Witness> = query.build_query_as().fetch_all(&mut *conn).await?;
            assert!(peers.is_empty(), "catalogue {}", read.catalogue);
        }
        Ok(())
    }
    .await;
    database.cleanup().await?;
    result
}

/// `read` lists exactly `expected` in its authoritative mode and in its catalogue mode, and the
/// catalogue walk counts exactly those rows.
async fn both_modes(
    conn: &mut PgConnection,
    label: &str,
    read: &AddressRead<'_>,
    filter: &EventHistoryReadFilter,
    expected: &[&str],
) -> Result<()> {
    let expected: BTreeSet<&str> = expected.iter().copied().collect();
    let catalogue = AddressRead {
        catalogue: true,
        ..*read
    };
    let (listed, count) = catalogue_walk(conn, &catalogue, filter).await?;
    assert_eq!(
        authoritative_listing(conn, read, filter).await?,
        expected,
        "{label}: authoritative"
    );
    assert_eq!(listed, expected, "{label}: catalogue");
    assert_eq!(count, expected.len() as u64, "{label}: catalogue count");
    Ok(())
}

/// `rest` with `pointer_rows`, the one copy of each first pointer change a read lists.
fn with<'a>(rest: &[&'a str], pointer_rows: &[&'a str]) -> Vec<&'a str> {
    rest.iter().chain(pointer_rows).copied().collect()
}

/// The authoritative candidates a composition would accept. A historical witness (kind 0) is
/// accepted outright. A current-name witness needs the name among the address's composed
/// relations under the read's relations, which this fixture keeps in
/// `project_address_name_index` as Project persists them, and a binding of that name open at the
/// publication. Kind 1 needs only that, and kind 2 needs that binding's resource to be the
/// witness's. Open is the composer's `BindingCandidate::open_at` (`families/control/rows.rs`):
/// recorded at or below the published block, starting before the cutoff one second after that
/// block, and not closed before it. That stands in for the composer of `matches.rs`, which needs
/// composed names this fixture does not publish. The API test runs the composer itself.
async fn authoritative_listing(
    conn: &mut PgConnection,
    read: &AddressRead<'_>,
    filter: &EventHistoryReadFilter,
) -> Result<BTreeSet<&'static str>> {
    let published = read
        .published
        .and_then(|bounds| bounds.get(CHAIN))
        .copied()
        .expect("every read of this fixture is bound on its chain");
    let relations: Option<Vec<String>> = read
        .relations
        .filter(|relations| !relations.is_empty())
        .map(|relations| {
            relations
                .iter()
                .map(|relation| relation.as_str().to_owned())
                .collect()
        });
    let current: BTreeSet<(String, Uuid)> = sqlx::query_as(
        "SELECT DISTINCT indexed.logical_name_id, binding.resource_id
         FROM project_address_name_index indexed
         JOIN surface_bindings binding
           ON binding.chain_id = indexed.chain_id
          AND binding.logical_name_id = indexed.logical_name_id
         JOIN chain_lineage lineage
           ON lineage.chain_id = binding.chain_id AND lineage.block_number = $2
         WHERE indexed.address = $3 AND ($4::text[] IS NULL OR indexed.relation = ANY($4))
           AND binding.chain_id = $1 AND binding.block_number <= $2
           AND binding.active_from < lineage.block_timestamp + interval '1 second'
           AND (binding.active_to IS NULL
                OR binding.active_to >= lineage.block_timestamp + interval '1 second')",
    )
    .bind(CHAIN)
    .bind(published)
    .bind(read.address)
    .bind(relations)
    .fetch_all(&mut *conn)
    .await?
    .into_iter()
    .collect();
    let mut query = QueryBuilder::<Postgres>::new("");
    source::push_candidate_query(&mut query, read, filter, None);
    let witnesses: Vec<Witness> = query.build_query_as().fetch_all(&mut *conn).await?;
    Ok(witnesses
        .iter()
        .filter(|witness| match witness.witness_kind {
            0 => true,
            1 => current
                .iter()
                .any(|(name, _)| Some(name) == witness.current_name.as_ref()),
            2 => witness.current_name.as_ref().is_some_and(|name| {
                witness
                    .witness_resource
                    .is_some_and(|resource| current.contains(&(name.clone(), resource)))
            }),
            kind => panic!("no record attribution in this fixture: witness kind {kind}"),
        })
        .map(|witness| identity(&witness.event_identity))
        .collect())
}

/// The catalogue walk's accepted rows and count, through its seek and page statements.
async fn catalogue_walk(
    conn: &mut PgConnection,
    read: &AddressRead<'_>,
    filter: &EventHistoryReadFilter,
) -> Result<(BTreeSet<&'static str>, u64)> {
    sqlx::raw_sql("BEGIN READ ONLY").execute(&mut *conn).await?;
    let mut output = walk::Accumulator::new(256, None);
    walk::collect(
        conn,
        read,
        filter,
        None,
        None,
        &mut Membership::new(),
        &mut output,
    )
    .await?;
    sqlx::raw_sql("ROLLBACK").execute(&mut *conn).await?;
    let identities: Vec<String> = sqlx::query_scalar(
        "SELECT event_identity FROM normalized_events WHERE normalized_event_id = ANY($1)",
    )
    .bind(&output.ids)
    .fetch_all(&mut *conn)
    .await?;
    assert_eq!(
        identities.len(),
        output.ids.len(),
        "an accepted row listed twice"
    );
    Ok((
        identities.iter().map(|value| identity(value)).collect(),
        output.count,
    ))
}

/// The fixture's constant for a stored identity.
fn identity(value: &str) -> &'static str {
    [
        GRANTED,
        POINTER_RESOLVER,
        POINTER_SUBREGISTRY,
        RESTATED_RESOLVER,
        RESTATED_SUBREGISTRY,
        HELD,
        REGRANTED,
        REMOUNT_RESOLVER,
        REMOUNT_SUBREGISTRY,
        TRANSFERRED,
        UNMOVED_GRANTED,
        UNMOVED_POINTER,
        UNMOVED_RESTATED,
        LATE_POINTER,
        LATE_RESTATED,
        LATE_TRANSFERRED,
    ]
    .into_iter()
    .find(|known| *known == value)
    .unwrap_or_else(|| panic!("an identity outside the fixture: {value}"))
}

/// `x` registers pointer first as `x.alpha.eth` at block 1, its token moves to `HOLDER_BOTH` at
/// block 2, `alpha.eth` lets its registry go at block 3, `beta.eth` mounts it at block 4, which
/// restates the pointers under `x.beta.eth`, and the token moves to `TRANSFEREE` at block 5. `z`
/// registers pointer first at block 6 and keeps its name. Another registration, R2, takes
/// `x.alpha.eth` at block 6, so the first name has an open binding again, to R2. `m` registers pointer first at block 7
/// under a binding whose start is dated after block 10, and moves with no name at block 8.
async fn install(conn: &mut PgConnection) -> Result<()> {
    sqlx::raw_sql("CREATE SCHEMA bigname_phase; SET search_path TO bigname_phase, public")
        .execute(&mut *conn)
        .await?;
    for baseline in [
        include_str!("../../../schema/baseline/01_chain.sql"),
        include_str!("../../../schema/baseline/02_raw_facts.sql"),
        include_str!("../../../schema/baseline/03_identity.sql"),
        include_str!("../../../schema/baseline/04_manifests.sql"),
        include_str!("../../../schema/baseline/05_normalized_events.sql"),
        include_str!("../../../schema/baseline/06_projections.sql"),
    ] {
        sqlx::raw_sql(baseline).execute(&mut *conn).await?;
    }
    let (r, r8, rl, r2) = (
        resource(),
        unmoved_resource(),
        late_resource(),
        retaken_resource(),
    );
    sqlx::raw_sql(&format!(
        r#"
        INSERT INTO chain_lineage
            (chain_id, block_hash, block_number, block_timestamp, canonicality_state)
        SELECT '{CHAIN}', 'block-' || n, n, to_timestamp(n), 'canonical'
        FROM generate_series(1, 10) n;
        INSERT INTO name_surfaces
            (logical_name_id, namespace, raw_name, raw_labels, dns_encoded_name, namehash,
             labelhashes, normalizer_version, visibility_state, chain_id, block_hash,
             block_number, canonicality_state)
        VALUES
            ('{FIRST}', 'ens', 'x.alpha.eth', ARRAY['x', 'alpha', 'eth'], '\x00'::bytea,
             '{first_hash}', ARRAY['x', 'alpha', 'eth'], 'test', 'active', '{CHAIN}', 'block-1', 1,
             'canonical'),
            ('{LATER}', 'ens', 'x.beta.eth', ARRAY['x', 'beta', 'eth'], '\x00'::bytea,
             '{later_hash}', ARRAY['x', 'beta', 'eth'], 'test', 'active', '{CHAIN}', 'block-4', 4,
             'canonical'),
            ('{UNMOVED}', 'ens', 'z.gamma.eth', ARRAY['z', 'gamma', 'eth'], '\x00'::bytea,
             '{unmoved_hash}', ARRAY['z', 'gamma', 'eth'], 'test', 'active', '{CHAIN}', 'block-6', 6,
             'canonical'),
            ('{LATE}', 'ens', 'm.delta.eth', ARRAY['m', 'delta', 'eth'], '\x00'::bytea,
             '{late_hash}', ARRAY['m', 'delta', 'eth'], 'test', 'active', '{CHAIN}', 'block-7', 7,
             'canonical');
        INSERT INTO resources (resource_id, chain_id, block_hash, block_number, canonicality_state)
        VALUES ('{r}', '{CHAIN}', 'block-1', 1, 'canonical'),
               ('{r8}', '{CHAIN}', 'block-6', 6, 'canonical'),
               ('{rl}', '{CHAIN}', 'block-7', 7, 'canonical'),
               ('{r2}', '{CHAIN}', 'block-6', 6, 'canonical');
        -- The first name's binding closed when `alpha.eth` let the registry go, at block 3. The
        -- late name's binding is recorded at block 7 and starts after block 10's cutoff. R2 takes
        -- the first name at block 6.
        INSERT INTO surface_bindings
            (surface_binding_id, logical_name_id, resource_id, binding_kind, authority_arm,
             active_from, active_to, chain_id, block_hash, block_number, canonicality_state)
        VALUES
            ('00000000-0000-0000-0000-000000005671', '{FIRST}', '{r}', 'declared_registry_path',
             'ens_v2', to_timestamp(1), to_timestamp(3), '{CHAIN}', 'block-1', 1, 'canonical'),
            ('00000000-0000-0000-0000-000000005672', '{LATER}', '{r}', 'declared_registry_path',
             'ens_v2', to_timestamp(4), NULL, '{CHAIN}', 'block-4', 4, 'canonical'),
            ('00000000-0000-0000-0000-000000005678', '{UNMOVED}', '{r8}',
             'declared_registry_path', 'ens_v2', to_timestamp(6), NULL, '{CHAIN}', 'block-6', 6,
             'canonical'),
            ('00000000-0000-0000-0000-000000005679', '{LATE}', '{rl}', 'declared_registry_path',
             'ens_v2', to_timestamp(20), NULL, '{CHAIN}', 'block-7', 7, 'canonical'),
            ('00000000-0000-0000-0000-00000000567a', '{FIRST}', '{r2}', 'declared_registry_path',
             'ens_v2', to_timestamp(6), NULL, '{CHAIN}', 'block-6', 6, 'canonical');
        -- Project keeps every binding candidate of a resource, the closed one included.
        INSERT INTO project_binding_candidate
            (surface_binding_id, logical_name_id, namespace, chain_id, authority_arm, resource_id,
             binding_kind, canonicality_state, block_number, event_identity)
        VALUES
            ('00000000-0000-0000-0000-000000005671', '{FIRST}', 'ens', '{CHAIN}', 'ens_v2', '{r}',
             'declared_registry_path', 'canonical', 1, 'binding:first'),
            ('00000000-0000-0000-0000-000000005672', '{LATER}', 'ens', '{CHAIN}', 'ens_v2', '{r}',
             'declared_registry_path', 'canonical', 4, 'binding:later'),
            ('00000000-0000-0000-0000-000000005678', '{UNMOVED}', 'ens', '{CHAIN}', 'ens_v2',
             '{r8}', 'declared_registry_path', 'canonical', 6, 'binding:unmoved'),
            ('00000000-0000-0000-0000-000000005679', '{LATE}', 'ens', '{CHAIN}', 'ens_v2', '{rl}',
             'declared_registry_path', 'canonical', 7, 'binding:late');
        INSERT INTO project_grant
            (chain_id, resource_id, subject, scope, block_number, event_identity, event_kind,
             scope_kind, effective_powers, revoked)
        SELECT '{CHAIN}', resource_id::uuid, subject, 'registry', block_number,
               'grant:' || subject, 'PermissionChanged', 'registry', powers::jsonb, revoked
        FROM (VALUES
            ('{r}', '{HOLDER_BOTH}', 2, '["set_resolver"]', false),
            ('{r}', '{TRANSFEREE}', 5, '["set_resolver"]', false),
            ('{r}', '{ROLE_HOLDER}', 7, '["set_resolver"]', false),
            ('{r}', '{ROLE_HOLDER_BEFORE}', 2, '["set_resolver"]', false),
            ('{r}', '{ROLE_HOLDER_REVOKED}', 2, '[]', true),
            ('{r8}', '{ROLE_HOLDER_UNMOVED}', 7, '["set_resolver"]', false),
            ('{r}', '{ROLE_HOLDER_WINDOW}', 1, '["set_resolver"]', false),
            ('{rl}', '{LATE_START_HOLDER}', 8, '["set_resolver"]', false)
        ) grants(resource_id, subject, block_number, powers, revoked);
        INSERT INTO project_address_name_index (address, logical_name_id, relation, chain_id)
        VALUES
            ('{HOLDER_BOTH}', '{LATER}', 'token_holder', '{CHAIN}'),
            ('{HOLDER_BOTH}', '{LATER}', 'role_holder', '{CHAIN}'),
            ('{TRANSFEREE}', '{LATER}', 'token_holder', '{CHAIN}'),
            ('{TRANSFEREE}', '{LATER}', 'role_holder', '{CHAIN}'),
            ('{ROLE_HOLDER}', '{LATER}', 'role_holder', '{CHAIN}'),
            ('{ROLE_HOLDER_BEFORE}', '{LATER}', 'role_holder', '{CHAIN}'),
            ('{ROLE_HOLDER_UNMOVED}', '{UNMOVED}', 'role_holder', '{CHAIN}'),
            -- Project composed this address at block 2, when the first name still selected R.
            ('{ROLE_HOLDER_WINDOW}', '{FIRST}', 'role_holder', '{CHAIN}');
        "#,
        first_hash = &FIRST[4..],
        later_hash = &LATER[4..],
        unmoved_hash = &UNMOVED[4..],
        late_hash = &LATE[4..],
    ))
    .execute(&mut *conn)
    .await?;
    let named = |name: &str| Some(name.to_owned());
    let events: [SeedEvent<'_>; 16] = [
        (
            GRANTED,
            "RegistrationGranted",
            named(FIRST),
            Some(r),
            1,
            0,
            json!({"registrant": OWNER}),
        ),
        (
            POINTER_RESOLVER,
            "ResolverChanged",
            named(FIRST),
            None,
            1,
            1,
            json!({"resolver": RESOLVER}),
        ),
        (
            POINTER_SUBREGISTRY,
            "SubregistryChanged",
            named(FIRST),
            None,
            1,
            2,
            json!({"subregistry": SUBREGISTRY}),
        ),
        (
            RESTATED_RESOLVER,
            "ResolverChanged",
            named(FIRST),
            Some(r),
            1,
            3,
            json!({"resolver": RESOLVER}),
        ),
        (
            RESTATED_SUBREGISTRY,
            "SubregistryChanged",
            named(FIRST),
            Some(r),
            1,
            4,
            json!({"subregistry": SUBREGISTRY}),
        ),
        (
            HELD,
            "TokenControlTransferred",
            named(FIRST),
            Some(r),
            2,
            0,
            json!({"to": HOLDER_BOTH}),
        ),
        (
            REGRANTED,
            "RegistrationGranted",
            named(LATER),
            Some(r),
            4,
            0,
            json!({"registrant": OWNER}),
        ),
        (
            REMOUNT_RESOLVER,
            "ResolverChanged",
            named(LATER),
            Some(r),
            4,
            1,
            json!({"resolver": RESOLVER}),
        ),
        (
            REMOUNT_SUBREGISTRY,
            "SubregistryChanged",
            named(LATER),
            Some(r),
            4,
            2,
            json!({"subregistry": SUBREGISTRY}),
        ),
        (
            TRANSFERRED,
            "TokenControlTransferred",
            named(LATER),
            Some(r),
            5,
            0,
            json!({"to": TRANSFEREE}),
        ),
        (
            UNMOVED_GRANTED,
            "RegistrationGranted",
            named(UNMOVED),
            Some(r8),
            6,
            0,
            json!({"registrant": OTHER_OWNER}),
        ),
        (
            UNMOVED_POINTER,
            "ResolverChanged",
            named(UNMOVED),
            None,
            6,
            1,
            json!({"resolver": RESOLVER}),
        ),
        (
            UNMOVED_RESTATED,
            "ResolverChanged",
            named(UNMOVED),
            Some(r8),
            6,
            2,
            json!({"resolver": RESOLVER}),
        ),
        (
            LATE_POINTER,
            "ResolverChanged",
            named(LATE),
            None,
            7,
            1,
            json!({"resolver": RESOLVER}),
        ),
        (
            LATE_RESTATED,
            "ResolverChanged",
            named(LATE),
            Some(rl),
            7,
            2,
            json!({"resolver": RESOLVER}),
        ),
        (
            LATE_TRANSFERRED,
            "TokenControlTransferred",
            None,
            Some(rl),
            8,
            0,
            json!({"to": LATE_START_HOLDER}),
        ),
    ];
    for (identity, kind, name, resource, block, log, after) in events {
        sqlx::query(
            "INSERT INTO normalized_events
                 (event_identity, namespace, logical_name_id, resource_id, event_kind,
                  source_family, manifest_version, chain_id, block_hash, block_number,
                  transaction_hash, transaction_index, log_index, derivation_kind,
                  canonicality_state, after_state)
             VALUES ($1, 'ens', $2, $3, $4, 'ens_v2_registry_l1', 1, $5, $6, $7, $8, 0, $9,
                     'ens_v2_registry_resource_surface', 'canonical', $10)",
        )
        .bind(identity)
        .bind(name)
        .bind(resource)
        .bind(kind)
        .bind(CHAIN)
        .bind(format!("block-{block}"))
        .bind(block)
        .bind(format!("tx-{block}"))
        .bind(log)
        .bind(after)
        .execute(&mut *conn)
        .await?;
    }
    // One source per name and resource, and each address's anchors with the masks Project
    // writes: historical from grants and transfers, current from the composed relations (token
    // holder 1, role holder 4). Only the address read before the unmount is published has a
    // current anchor of the first name.
    sqlx::raw_sql(&format!(
        r#"
        INSERT INTO project_history_source
            (chain_id, source_kind, source_key, first_bucket, last_bucket, bucket_range,
             event_mask, key_bloom)
        SELECT chain_id, kind, key, min(block_number / 256), max(block_number / 256),
               int8range(min(block_number / 256), max(block_number / 256) + 1),
               9223372036854775807, ~B'0'::bit(256)
        FROM (SELECT chain_id, 0::smallint AS kind, logical_name_id AS key, block_number
              FROM normalized_events WHERE logical_name_id IS NOT NULL
              UNION ALL
              SELECT chain_id, 1::smallint, resource_id::text, block_number
              FROM normalized_events WHERE resource_id IS NOT NULL) sources
        GROUP BY chain_id, kind, key;
        INSERT INTO project_address_history_anchor
            (chain_id, address, namespace, anchor_kind, anchor_id, current_mask, historical_mask,
             first_bucket, last_bucket, bucket_range, event_mask, key_bloom)
        SELECT source.chain_id, anchor.address, 'ens', source.source_kind, source.source_key,
               anchor.current_mask, anchor.historical_mask, source.first_bucket,
               source.last_bucket, source.bucket_range, source.event_mask, source.key_bloom
        FROM (VALUES
            ('{OWNER}', 0, '{FIRST}', 0, 1),
            ('{OWNER}', 0, '{LATER}', 0, 1),
            ('{OWNER}', 1, '{r}', 0, 1),
            ('{HOLDER_BOTH}', 0, '{FIRST}', 0, 1),
            ('{HOLDER_BOTH}', 0, '{LATER}', 5, 0),
            ('{HOLDER_BOTH}', 1, '{r}', 5, 1),
            ('{TRANSFEREE}', 0, '{LATER}', 5, 1),
            ('{TRANSFEREE}', 1, '{r}', 5, 1),
            ('{ROLE_HOLDER}', 0, '{LATER}', 4, 0),
            ('{ROLE_HOLDER}', 1, '{r}', 4, 0),
            ('{ROLE_HOLDER_BEFORE}', 0, '{LATER}', 4, 0),
            ('{ROLE_HOLDER_BEFORE}', 1, '{r}', 4, 0),
            ('{ROLE_HOLDER_UNMOVED}', 0, '{UNMOVED}', 4, 0),
            ('{ROLE_HOLDER_UNMOVED}', 1, '{r8}', 4, 0),
            ('{ROLE_HOLDER_WINDOW}', 0, '{FIRST}', 4, 0),
            ('{ROLE_HOLDER_WINDOW}', 1, '{r}', 4, 0),
            ('{LATE_START_HOLDER}', 1, '{rl}', 0, 1)
        ) anchor(address, anchor_kind, anchor_id, current_mask, historical_mask)
        JOIN project_history_source source
          ON source.chain_id = '{CHAIN}' AND source.source_kind = anchor.anchor_kind::smallint
         AND source.source_key = anchor.anchor_id AND source.resolver_address = '';
        ANALYZE;
        "#
    ))
    .execute(&mut *conn)
    .await?;
    Ok(())
}
