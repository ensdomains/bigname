//! F5's named resource keys retain each name's own latest pointer through clears, unnamed
//! pointer changes, undo and rebuild. These are owned event facts, not proof of a live binding.
mod families_support;

use anyhow::Result;
use bigname_project::families::{FamilyMode, FamilyOptions};
use families_support::{CONTENT_HASH, Event, FAMILY_TABLES, Fixture, uuid};
use serde_json::{Value, json};
use sqlx::raw_sql;

const TABLE: &str = "project_named_resource_pointer";
const R1: &str = "0x00000000000000000000000000000000000000a1";
const R2: &str = "0x00000000000000000000000000000000000000a2";
const ZERO: &str = "0x0000000000000000000000000000000000000000";
const MIGRATION: &str =
    include_str!("../../../migrations/20260929140000_named_resource_pointer.sql");

async fn seed(fixture: &Fixture) -> Result<()> {
    let resource = uuid(1);
    fixture.resource(&resource).await?;
    let first = format!("ens:0x{:064x}", 1);
    let second = format!("ens:0x{:064x}", 2);
    for name in [&first, &second] {
        fixture
            .surface(name, name.strip_prefix("ens:").unwrap())
            .await?;
    }
    // Insert ordinal 10 before ordinal 9: canonical emission order, not generated ID or
    // lexicographic identity order, must leave the ordinal-10 pointer in the row.
    for (identity, block, name, resolver) in [
        ("initial:0", 10, Some(first.as_str()), Some(R1)),
        ("same-log:10", 11, Some(first.as_str()), Some(R2)),
        ("same-log:9", 11, Some(first.as_str()), Some(R1)),
        ("clear:0", 12, Some(first.as_str()), Some(ZERO)),
        ("unnamed:1", 12, None, Some(R1)),
        ("new-name:0", 13, Some(second.as_str()), Some(R2)),
        ("null-clear:0", 14, Some(second.as_str()), None),
    ] {
        let mut event = Event::new(identity, block, 0, "ResolverChanged", "ens_v2_registry_l1")
            .resource(&resource)
            .after(json!({"resolver": resolver}));
        event.name = name;
        fixture.event(event).await?;
    }
    Ok(())
}

#[tokio::test]
async fn named_keys_keep_clears_and_canonical_order_through_undo_reset_and_rebuild() -> Result<()> {
    let fixture = Fixture::new("families_named_pointer_replay", 14).await?;
    seed(&fixture).await?;
    for block in [10, 11] {
        let outcome = fixture.apply(block, FamilyMode::Normal).await?;
        assert_eq!(
            outcome.marker.as_ref().map(|marker| marker.number),
            Some(block),
            "{outcome:?}"
        );
    }
    let named = fixture.rows(TABLE).await?;
    assert_eq!(named.len(), 1);
    assert_eq!(named[0]["resolver_address"], R2);
    assert_eq!(named[0]["event_identity"], "same-log:10");

    fixture.assert_undo_restores(12).await?;
    assert_eq!(fixture.rows(TABLE).await?[0]["resolver_address"], ZERO);
    assert_eq!(
        fixture.rows("project_resource_pointer").await?[0]["resolver_address"],
        R1
    );
    fixture.assert_undo_restores(13).await?;
    assert_eq!(
        fixture.rows(TABLE).await?.len(),
        2,
        "undo restores an absent key too"
    );
    fixture.assert_undo_restores(14).await?;
    let named = fixture.rows(TABLE).await?;
    assert!(named.iter().any(|row| row["event_identity"] == "null-clear:0"
        && row["resolver_address"].is_null()));
    fixture.assert_rebuild_equal(14).await?;

    let published = fixture.snapshot().await?;
    let mut options = FamilyOptions::new(CONTENT_HASH);
    options.max_blocks_per_run = 0;
    fixture
        .apply_with(14, FamilyMode::Rebuild, &options)
        .await?;
    assert!(fixture.marker().await?.0.is_none());
    for table in FAMILY_TABLES {
        assert!(fixture.rows(table).await?.is_empty(), "reset kept {table}");
    }
    let replayed = fixture.apply(14, FamilyMode::Normal).await?;
    assert_eq!(
        replayed.marker.as_ref().map(|marker| marker.number),
        Some(14),
        "{replayed:?}"
    );
    assert_eq!(fixture.snapshot().await?, published);
    fixture.cleanup().await
}

/// Compare the migrated table's columns, constraints, indexes and comments to the baseline.
async fn shape(fixture: &Fixture) -> Result<Vec<Value>> {
    Ok(sqlx::query_scalar(
        "SELECT to_jsonb(shape) FROM (
             SELECT 'column' AS kind, attname::text AS name,
                    format_type(atttypid, atttypmod) || CASE WHEN attnotnull THEN ' not null' ELSE '' END
                        AS definition
             FROM pg_attribute WHERE attrelid = 'project_named_resource_pointer'::regclass
               AND attnum > 0 AND NOT attisdropped
             UNION ALL
             SELECT 'constraint', conname::text, pg_get_constraintdef(oid)
             FROM pg_constraint WHERE conrelid = 'project_named_resource_pointer'::regclass
             UNION ALL
             SELECT 'index', indexrelid::regclass::text, pg_get_indexdef(indexrelid)
             FROM pg_index WHERE indrelid = 'project_named_resource_pointer'::regclass
             UNION ALL
             SELECT 'comment', objsubid::text, description FROM pg_description
             WHERE classoid = 'pg_class'::regclass AND objoid = 'project_named_resource_pointer'::regclass
         ) shape ORDER BY kind, name",
    ).fetch_all(&fixture.pool).await?)
}

#[tokio::test]
async fn migration_matches_baseline_resets_old_publication_and_is_idempotent() -> Result<()> {
    let fixture = Fixture::new("families_named_pointer_migration", 14).await?;
    // This historical upgrade starts from the real installed pre-removal schema, whose child
    // registration history still carries its maintenance stamps.
    raw_sql("DROP TABLE child_registration_events")
        .execute(&fixture.pool)
        .await?;
    raw_sql(include_str!(
        "../../storage/schema/fixtures/pre-7c/06_projections.sql"
    ))
    .execute(&fixture.pool)
    .await?;
    seed(&fixture).await?;
    let outcome = fixture.apply(14, FamilyMode::Normal).await?;
    assert_eq!(
        outcome.marker.as_ref().map(|marker| marker.number),
        Some(14),
        "{outcome:?}"
    );
    let baseline = shape(&fixture).await?;
    let published = fixture.snapshot().await?;
    assert_eq!(fixture.rows(TABLE).await?.len(), 2);
    // Recreate the historical predecessor: lookup families were introduced afterwards.
    raw_sql(
        "DROP TABLE project_lookup_relation, project_lookup_record,
         project_lookup_dependency, project_lookup_name, project_lookup_inventory",
    )
    .execute(&fixture.pool)
    .await?;
    raw_sql("DROP TABLE project_named_resource_pointer")
        .execute(&fixture.pool)
        .await?;
    raw_sql(MIGRATION).execute(&fixture.pool).await?;
    assert_eq!(shape(&fixture).await?, baseline);
    for table in FAMILY_TABLES
        .iter()
        .copied()
        .filter(|table| {
            !matches!(
                *table,
                "project_lookup_name"
                    | "project_lookup_relation"
                    | "project_lookup_inventory"
                    | "project_lookup_record"
                    | "project_lookup_dependency"
            )
        })
        .chain([
            "project_family_marker",
            "project_family_undo",
            "project_repair_record",
        ])
    {
        assert!(
            fixture.rows(table).await?.is_empty(),
            "migration kept {table}"
        );
    }
    raw_sql(include_str!(
        "../../../migrations/20261007120000_project_lookup_precomputation.sql"
    ))
    .execute(&fixture.pool)
    .await?;
    let rebuilt = fixture.apply(14, FamilyMode::Normal).await?;
    assert_eq!(
        rebuilt.marker.as_ref().map(|marker| marker.number),
        Some(14),
        "{rebuilt:?}"
    );
    assert_eq!(
        fixture.snapshot().await?,
        published,
        "input survived the upgrade"
    );
    let before_rerun = fixture.exact().await?;
    raw_sql(MIGRATION).execute(&fixture.pool).await?;
    assert_eq!(
        fixture.exact().await?,
        before_rerun,
        "rerun must not reset publication"
    );
    fixture.cleanup().await
}

/// A pointer-first ENSv2 registration of a token with no name: the pointer log's row has
/// neither a name nor a resource, and its restatement at `TokenResource` has the resource only.
/// F5 serves the resource's resolver from the restatement, with no named key. A later mount
/// restates the pointer with the name, which moves the resource's pointer to the mount log and
/// gives the name its key.
#[tokio::test]
async fn a_nameless_restated_resolver_is_the_resources_pointer_until_a_mount_names_it() -> Result<()>
{
    let fixture = Fixture::new("families_nameless_restated_pointer", 11).await?;
    let resource = uuid(1);
    fixture.resource(&resource).await?;
    let name = format!("ens:0x{:064x}", 1);
    fixture
        .surface(&name, name.strip_prefix("ens:").unwrap())
        .await?;
    fixture
        .event(
            Event::new(
                "pointer-log",
                10,
                2,
                "ResolverChanged",
                "ens_v2_registry_l1",
            )
            .after(json!({"source_event": "ResolverUpdated", "resolver": R1})),
        )
        .await?;
    fixture
        .event(
            Event::new(
                "ResolverChanged:linked-restatement:0x01",
                10,
                3,
                "ResolverChanged",
                "ens_v2_registry_l1",
            )
            .resource(&resource)
            .after(json!({"source_event": "TokenResource", "resolver": R1})),
        )
        .await?;
    fixture
        .event(
            Event::new(
                "ResolverChanged:topology:0x01",
                11,
                0,
                "ResolverChanged",
                "ens_v2_registry_l1",
            )
            .resource(&resource)
            .name(&name)
            .after(json!({"source_event": "SubregistryUpdated", "resolver": R1})),
        )
        .await?;

    fixture.apply(10, FamilyMode::Normal).await?;
    let pointers = fixture.rows("project_resource_pointer").await?;
    assert_eq!(pointers.len(), 1, "{pointers:#?}");
    assert_eq!(pointers[0]["resolver_address"], R1);
    assert_eq!(pointers[0]["pointer_position"]["block_number"], 10);
    assert_eq!(pointers[0]["pointer_position"]["log_index"], 3);
    assert!(
        fixture.rows(TABLE).await?.is_empty(),
        "no name, no named key"
    );

    fixture.apply(11, FamilyMode::Normal).await?;
    let pointers = fixture.rows("project_resource_pointer").await?;
    assert_eq!(pointers.len(), 1, "{pointers:#?}");
    assert_eq!(pointers[0]["resolver_address"], R1);
    assert_eq!(pointers[0]["pointer_position"]["block_number"], 11);
    let named = fixture.rows(TABLE).await?;
    assert_eq!(named.len(), 1, "{named:#?}");
    assert_eq!(named[0]["resolver_address"], R1);
    fixture.cleanup().await
}
