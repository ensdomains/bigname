//! The replays of the locked migration controller's mainnet transactions, through the identity
//! writer. Every block before the first replayed migration is written as one batch, then the
//! rest, with each child transaction, as a second. The second batch must write, and every
//! migration it carries must be stored in the state the adapter replays name: activated, or for
//! an unwrapped unlocked name the candidate its stored refusal leaves. For a locked name, a child
//! and a wrapped unlocked name the only binding left open is the boundary's ENSv2 successor: the
//! close left no ENSv1 binding, NameWrapper or other, and no second ENSv2 binding.

use anyhow::Result;
use bigname_adapters::schema_v2::{BatchInput, BatchOutput, StateCacheCapacity};
use bigname_test_support::fixture_logs::{allow_unmatched, prepare_checked, unmatched};
use sqlx::types::Uuid;

use super::locked_controller_migrations_fixture as real;
use super::numeric_short_lease_connected::{database, write};
use super::numeric_short_lease_fixture::range;

bigname_test_support::fixture_log_views!(BatchInput, BatchOutput);

const UNDECLARED: &str = "captured on-chain receipt; production drops this emitter identically";

/// A binding of a name still open after the batch: its id and authority arm.
type OpenBinding = (Uuid, String);

/// Wrapped unlocked names whose lease before their first wrap is constructed, as each fixture's
/// `provenance` says, so the bindings the writer's lease close leaves depend on that construction.
/// Their stored boundary is pinned and their open bindings are not. Every other wrapped unlocked
/// name was registered straight into the NameWrapper, so its lease history is captured whole.
const CONSTRUCTED_LEASE_RIDERS: &[&str] = &[
    "husker.eth",
    "zmlee.eth",
    "kevins.eth",
    "borndao.eth",
    "digital-nation.eth",
    "mentalcode.eth",
];

/// The visibility of the name's boundary in `output`.
fn visibility(output: &BatchOutput, logical: &str) -> Option<String> {
    output
        .normalized_events
        .iter()
        .find(|event| {
            event.event_kind == "MigrationApplied"
                && event.logical_name_id.as_deref() == Some(logical)
        })
        .map(|event| event.consumer_visibility.clone())
}

async fn replay(parts: &[&str]) -> Result<()> {
    let input = real::input(parts)?;
    let migrations = real::migrations(parts)?;
    let unchecked = bigname_adapters::interpret_schema_v2_batch(input.clone())?;
    let emitters = real::dropped_emitters(
        &unmatched(&fixture_batch(&input), &fixture_outcome(&unchecked)),
        &migrations,
    )?;
    let entries = emitters
        .iter()
        .map(|emitter| (emitter.as_str(), UNDECLARED))
        .collect::<Vec<_>>();
    let _dropped = (!entries.is_empty()).then(|| allow_unmatched(&entries));
    let first = migrations
        .iter()
        .map(|migration| migration.block)
        .min()
        .expect("a replayed migration");
    // The captured blocks are far apart, so only they are given lineage, with no headers
    // interpolated between them.
    let mut declarations = input.clone();
    declarations.blocks.clear();
    let database = database(&declarations).await?;
    let result = async {
        let pool = database.pool();
        for block in &input.blocks {
            sqlx::query("INSERT INTO chain_lineage (chain_id,block_hash,block_number,block_timestamp,canonicality_state) VALUES ($1,$2,$3,$4,$5::canonicality_state)")
                .bind(&block.chain_id).bind(&block.block_hash).bind(block.block_number)
                .bind(block.block_timestamp).bind(&block.canonicality_state).execute(pool).await?;
        }
        let history = range(&input, i64::MIN, first - 1);
        let (output, session) =
            prepare_checked(history.clone(), None, StateCacheCapacity::Unlimited)?
                .finish(Vec::new())?;
        write(pool, &history, &output).await?;
        let migrated = range(&input, first, i64::MAX);
        let (output, _) =
            prepare_checked(migrated.clone(), Some(session), StateCacheCapacity::Unlimited)?
                .finish(Vec::new())?;
        write(pool, &migrated, &output).await?;
        for migration in &migrations {
            let name = &migration.name;
            let logical = &migration.logical_name_id;
            let expected = if migration.path == "unwrapped" {
                visibility(&output, logical).unwrap_or_default()
            } else {
                "activated".to_owned()
            };
            let stored: Vec<String> = sqlx::query_scalar(
                "SELECT consumer_visibility FROM normalized_events
                 WHERE logical_name_id = $1 AND event_kind = 'MigrationApplied'",
            )
            .bind(logical)
            .fetch_all(pool)
            .await?;
            assert_eq!(
                stored,
                [expected],
                "{name} ({}, {:?} fuses)",
                migration.path,
                migration.fuses
            );
            let pinned = match migration.path.as_str() {
                "locked_wrapped" | "locked_child" | "emancipated_child" => true,
                "unlocked_wrapped" => !CONSTRUCTED_LEASE_RIDERS.contains(&name.as_str()),
                _ => false,
            };
            if pinned {
                let successor = output
                    .migration_authority_transitions
                    .iter()
                    .find(|transition| transition.logical_name_id == *logical)
                    .map(|transition| transition.successor_surface_binding_id)
                    .unwrap_or_else(|| panic!("{name}: no authority transition"));
                let open: Vec<OpenBinding> = sqlx::query_as(
                    "SELECT surface_binding_id, authority_arm FROM surface_bindings
                     WHERE logical_name_id = $1 AND active_to IS NULL
                     ORDER BY surface_binding_id",
                )
                .bind(logical)
                .fetch_all(pool)
                .await?;
                assert_eq!(
                    open,
                    [(successor, "ens_v2".to_owned())],
                    "{name} ({}): the bindings left open",
                    migration.path
                );
            }
        }
        Ok(())
    }
    .await;
    database.cleanup().await?;
    result
}

#[tokio::test]
async fn writes_the_fae_eth_migration() -> Result<()> {
    replay(&["fae"]).await
}

#[tokio::test]
async fn writes_the_kevindot_eth_migration() -> Result<()> {
    replay(&["kevindot"]).await
}

#[tokio::test]
async fn writes_the_leonh_eth_migration() -> Result<()> {
    replay(&["leonh"]).await
}

#[tokio::test]
async fn writes_the_five_locked_names_migration() -> Result<()> {
    replay(&["five_names", "five_names_children"]).await
}

#[tokio::test]
async fn writes_the_hotelengine_eth_migration() -> Result<()> {
    replay(&["hotelengine"]).await
}

#[tokio::test]
async fn writes_the_etherethereal_eth_migration() -> Result<()> {
    replay(&["etherethereal"]).await
}

#[tokio::test]
async fn writes_the_email_emoji_eth_migration() -> Result<()> {
    replay(&["email", "email_children"]).await
}

#[tokio::test]
async fn writes_the_madeiradao_eth_migration() -> Result<()> {
    replay(&["madeiradao"]).await
}

#[tokio::test]
async fn writes_the_egk1981_eth_migration() -> Result<()> {
    replay(&["egk1981"]).await
}

#[tokio::test]
async fn writes_the_showcasing_and_smells_eth_migration() -> Result<()> {
    replay(&["showcasing_smells"]).await
}

#[tokio::test]
async fn writes_the_obyrne_eth_migration() -> Result<()> {
    replay(&["obyrne"]).await
}

#[tokio::test]
async fn writes_the_four_locked_names_migration() -> Result<()> {
    replay(&["four_names"]).await
}

#[tokio::test]
async fn writes_the_chiefaiofficer_eth_migration() -> Result<()> {
    replay(&["chiefaiofficer", "chiefaiofficer_children"]).await
}

#[tokio::test]
async fn writes_the_krasovsky_eth_migration() -> Result<()> {
    replay(&["krasovsky"]).await
}

#[tokio::test]
async fn writes_the_pissflaps_eth_migration() -> Result<()> {
    replay(&["pissflaps", "pissflaps_children"]).await
}

#[tokio::test]
async fn writes_the_liberty_emoji_eth_migration() -> Result<()> {
    replay(&["liberty", "liberty_children"]).await
}

#[tokio::test]
async fn writes_the_testass_eth_migration() -> Result<()> {
    replay(&["testass"]).await
}

#[tokio::test]
async fn writes_the_eternium_eth_migration() -> Result<()> {
    replay(&["eternium"]).await
}

#[tokio::test]
async fn writes_the_hotwlt_eth_migration() -> Result<()> {
    replay(&["hotwlt"]).await
}

#[tokio::test]
async fn writes_the_bluedurag_eth_migration() -> Result<()> {
    replay(&["bluedurag"]).await
}

#[tokio::test]
async fn writes_the_menaskop_eth_migration() -> Result<()> {
    replay(&["menaskop"]).await
}

#[tokio::test]
async fn writes_the_payflick_eth_migration() -> Result<()> {
    replay(&["payflick", "payflick_children"]).await
}

#[tokio::test]
async fn writes_the_toovey_eth_migration() -> Result<()> {
    replay(&["payflick", "payflick_children", "toovey"]).await
}

#[tokio::test]
async fn writes_the_influenceurs_eth_migration() -> Result<()> {
    replay(&["influenceurs"]).await
}

#[tokio::test]
async fn writes_every_email_emoji_eth_child_migration() -> Result<()> {
    replay(&[
        "email",
        "email_children",
        "email_children_26296681",
        "email_children_26345977",
        "email_children_26346066",
        "email_children_26346474",
        "email_children_26347056",
        "email_children_26347097",
        "email_children_26364534",
        "email_children_26364566",
        "email_children_26364765",
        "email_children_26364983",
        "email_children_26365174",
        "email_children_26365349",
        "email_children_26367155",
        "email_children_26367275",
        "email_children_26367304",
        "email_children_26367325",
        "email_children_26367340",
    ])
    .await
}

#[tokio::test]
async fn writes_every_liberty_emoji_eth_child_migration() -> Result<()> {
    replay(&[
        "liberty",
        "liberty_children",
        "liberty_children_26370112",
        "liberty_children_26370299",
        "liberty_children_26370403",
        "liberty_children_26370741",
        "liberty_children_26370891",
        "liberty_children_26371085",
        "liberty_children_26371276",
        "liberty_children_26371354",
        "liberty_children_26372351",
        "liberty_children_26372441",
        "liberty_children_26372670",
        "liberty_children_26375321",
        "liberty_children_26375520",
        "liberty_children_26375683",
        "liberty_children_26375703",
    ])
    .await
}

#[tokio::test]
async fn writes_every_payflick_eth_child_migration() -> Result<()> {
    replay(&[
        "payflick",
        "payflick_children",
        "toovey",
        "payflick_children_26627842",
    ])
    .await
}
