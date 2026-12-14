//! Replays of every ENSv1→ENSv2 migration the locked migration controller made on Ethereum
//! mainnet from its declaration block to block 26,566,192, one test per transaction, from the
//! captured receipts. A transaction whose new registries went on to migrate children replays a
//! child transaction in the same batch. Each name the batch migrates must leave its expected
//! state: an activated boundary for a locked name, a child and a wrapped unlocked name, and for
//! an unwrapped unlocked name either an activated boundary or one stored activation refusal.

use super::super::locked_controller_migrations_fixture as real;
use super::*;
use bigname_test_support::fixture_logs::unmatched;

const UNDECLARED: &str = "captured on-chain receipt; production drops this emitter identically";

const FAE: &[&str] = &["fae"];
const KEVINDOT: &[&str] = &["kevindot"];
const LEONH: &[&str] = &["leonh"];
const FIVE_NAMES: &[&str] = &["five_names", "five_names_children"];
const HOTELENGINE: &[&str] = &["hotelengine"];
const ETHERETHEREAL: &[&str] = &["etherethereal"];
const EMAIL: &[&str] = &["email", "email_children"];
const MADEIRADAO: &[&str] = &["madeiradao"];
const EGK1981: &[&str] = &["egk1981"];
const SHOWCASING_SMELLS: &[&str] = &["showcasing_smells"];
const OBYRNE: &[&str] = &["obyrne"];
const FOUR_NAMES: &[&str] = &["four_names"];
const CHIEFAIOFFICER: &[&str] = &["chiefaiofficer", "chiefaiofficer_children"];
const KRASOVSKY: &[&str] = &["krasovsky"];
const PISSFLAPS: &[&str] = &["pissflaps", "pissflaps_children"];
const LIBERTY: &[&str] = &["liberty", "liberty_children"];
const TESTASS: &[&str] = &["testass"];
const ETERNIUM: &[&str] = &["eternium"];
const HOTWLT: &[&str] = &["hotwlt"];
const BLUEDURAG: &[&str] = &["bluedurag"];
const MENASKOP: &[&str] = &["menaskop"];
const PAYFLICK: &[&str] = &["payflick", "payflick_children"];
const TOOVEY: &[&str] = &["payflick", "payflick_children", "toovey"];
const INFLUENCEURS: &[&str] = &["influenceurs"];
/// Every child-only transaction of the email-emoji name's registry, after its own migration.
const EVERY_EMAIL_CHILD: &[&str] = &[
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
];
/// Every child-only transaction of the liberty-emoji name's registry, after its own migration.
const EVERY_LIBERTY_CHILD: &[&str] = &[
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
];
/// Every transaction in which payflick.eth's registry migrated a child.
const EVERY_PAYFLICK_CHILD: &[&str] = &[
    "payflick",
    "payflick_children",
    "toovey",
    "payflick_children_26627842",
];

/// Every replay, in block order of its locked migration.
const REPLAYS: [&[&str]; 24] = [
    FAE,
    KEVINDOT,
    LEONH,
    FIVE_NAMES,
    HOTELENGINE,
    ETHERETHEREAL,
    EMAIL,
    MADEIRADAO,
    EGK1981,
    SHOWCASING_SMELLS,
    OBYRNE,
    FOUR_NAMES,
    CHIEFAIOFFICER,
    KRASOVSKY,
    PISSFLAPS,
    LIBERTY,
    TESTASS,
    ETERNIUM,
    HOTWLT,
    BLUEDURAG,
    MENASKOP,
    PAYFLICK,
    TOOVEY,
    INFLUENCEURS,
];

/// `interpret_test_batch` on the replay, with the emitters production drops allowed by name.
fn interpret_replay(
    input: BatchInput,
    migrations: &[real::Migration],
) -> anyhow::Result<BatchOutput> {
    let unchecked = crate::schema_v2::interpret_schema_v2_batch(input.clone())?;
    let emitters = real::dropped_emitters(
        &unmatched(&fixture_batch(&input), &fixture_outcome(&unchecked)),
        migrations,
    )?;
    let entries = emitters
        .iter()
        .map(|emitter| (emitter.as_str(), UNDECLARED))
        .collect::<Vec<_>>();
    let _dropped = (!entries.is_empty()).then(|| allow_unmatched(&entries));
    interpret_test_batch(input)
}

/// The clauses of the name's activation refusal rows.
fn refusals(output: &BatchOutput, logical: &str) -> Vec<String> {
    output
        .migration_candidate_identity_effects
        .iter()
        .filter(|effect| {
            effect.effect_kind == "activation_refusal"
                && effect.proposed_effect["logical_name_id"] == logical
        })
        .map(|effect| {
            effect.proposed_effect["clause"]
                .as_str()
                .unwrap_or_default()
                .to_owned()
        })
        .collect()
}

/// Interprets the replay as one batch and checks every migration it carries: one boundary on
/// the expected path, activated with one authority transition, or for an unwrapped unlocked
/// name a candidate with one stored refusal. A locked name's and a child's migration registry
/// is admitted in the batch. No other boundary is derived.
fn replay(parts: &[&str]) -> anyhow::Result<()> {
    let migrations = real::migrations(parts)?;
    let output = interpret_replay(real::input(parts)?, &migrations)?;
    for migration in &migrations {
        let name = &migration.name;
        let boundaries = output
            .normalized_events
            .iter()
            .filter(|event| {
                event.event_kind == "MigrationApplied"
                    && event.logical_name_id.as_deref() == Some(migration.logical_name_id.as_str())
            })
            .collect::<Vec<_>>();
        let [boundary] = boundaries.as_slice() else {
            panic!("{name}: expected one boundary, got {boundaries:?}");
        };
        assert_eq!(
            boundary.after_state["migration_path"], migration.path,
            "{name}"
        );
        assert_eq!(boundary.block_number, Some(migration.block), "{name}");
        let transitions = output
            .migration_authority_transitions
            .iter()
            .filter(|transition| transition.boundary_event_identity == boundary.event_identity)
            .count();
        let refused = refusals(&output, &migration.logical_name_id);
        if migration.path == "unwrapped" && boundary.consumer_visibility == "candidate" {
            assert_eq!(transitions, 0, "{name}");
            assert_eq!(refused.len(), 1, "{name}: {refused:?}");
        } else {
            assert_eq!(
                boundary.consumer_visibility, "activated",
                "{name} ({:?} fuses): {refused:?}",
                migration.fuses
            );
            assert_eq!(boundary.after_state["consumer_visibility"], "activated");
            assert_eq!(transitions, 1, "{name}");
            assert_eq!(refused, Vec::<String>::new(), "{name}");
        }
        if let Some(registry) = &migration.registry {
            assert!(
                output
                    .migration_discovery_associations
                    .iter()
                    .any(|association| association.registry_address == *registry),
                "{name}: migration registry {registry} not admitted"
            );
        }
    }
    let unlisted = output
        .normalized_events
        .iter()
        .filter(|event| {
            event.event_kind == "MigrationApplied"
                && !migrations.iter().any(|migration| {
                    event.logical_name_id.as_deref() == Some(migration.logical_name_id.as_str())
                })
        })
        .collect::<Vec<_>>();
    assert!(unlisted.is_empty(), "unlisted boundaries: {unlisted:?}");
    Ok(())
}

/// The replays cover the 32 second-level names of the 24 transactions and all four fuse values
/// those names carried before their migration.
#[test]
fn the_replays_cover_every_locked_name_and_fuse_value() -> anyhow::Result<()> {
    let mut locked = BTreeSet::new();
    let mut fuses = BTreeSet::new();
    let mut children = BTreeSet::new();
    for parts in REPLAYS {
        for migration in real::migrations(parts)? {
            match migration.path.as_str() {
                "locked_wrapped" => {
                    fuses.insert(migration.fuses.expect("locked name fuses"));
                    locked.insert(migration.logical_name_id);
                }
                "locked_child" | "emancipated_child" => {
                    children.insert((migration.path.clone(), migration.logical_name_id));
                }
                _ => {}
            }
        }
    }
    assert_eq!(locked.len(), 32);
    assert_eq!(
        fuses.into_iter().collect::<Vec<_>>(),
        [196_609, 196_611, 196_641, 196_673]
    );
    assert!(children.iter().any(|(path, _)| path == "locked_child"));
    assert!(children.iter().any(|(path, _)| path == "emancipated_child"));
    Ok(())
}

/// Block 26,284,884: fae.eth, with ten unwrapped unlocked migrations.
#[test]
fn replays_the_fae_eth_migration() -> anyhow::Result<()> {
    replay(FAE)
}

/// Block 26,285,319: kevindot.eth (fuses 196611), with 46 unlocked migrations.
#[test]
fn replays_the_kevindot_eth_migration() -> anyhow::Result<()> {
    replay(KEVINDOT)
}

/// Block 26,285,733: leonh.eth and one emancipated child in the same transaction.
#[test]
fn replays_the_leonh_eth_migration() -> anyhow::Result<()> {
    replay(LEONH)
}

/// Block 26,287,335: five locked names, six of their children and 19 unlocked migrations, then
/// a later child of thedissident.eth at block 26,292,909.
#[test]
fn replays_the_five_locked_names_migration() -> anyhow::Result<()> {
    replay(FIVE_NAMES)
}

/// Block 26,288,382: hotelengine.eth.
#[test]
fn replays_the_hotelengine_eth_migration() -> anyhow::Result<()> {
    replay(HOTELENGINE)
}

/// Block 26,288,472: etherethereal.eth.
#[test]
fn replays_the_etherethereal_eth_migration() -> anyhow::Result<()> {
    replay(ETHERETHEREAL)
}

/// Block 26,289,209: the email-emoji .eth name and 77 emancipated children, then one more child
/// at block 26,343,027.
#[test]
fn replays_the_email_emoji_eth_migration() -> anyhow::Result<()> {
    replay(EMAIL)
}

/// Block 26,292,838: madeiradao.eth, one child and 20 unlocked migrations.
#[test]
fn replays_the_madeiradao_eth_migration() -> anyhow::Result<()> {
    replay(MADEIRADAO)
}

/// Block 26,293,719: egk1981.eth.
#[test]
fn replays_the_egk1981_eth_migration() -> anyhow::Result<()> {
    replay(EGK1981)
}

/// Block 26,296,518: showcasing.eth and smells.eth, with 32 unlocked migrations.
#[test]
fn replays_the_showcasing_and_smells_eth_migration() -> anyhow::Result<()> {
    replay(SHOWCASING_SMELLS)
}

/// Block 26,300,262: obyrne.eth.
#[test]
fn replays_the_obyrne_eth_migration() -> anyhow::Result<()> {
    replay(OBYRNE)
}

/// Block 26,308,608: four locked names, with 33 unlocked migrations.
#[test]
fn replays_the_four_locked_names_migration() -> anyhow::Result<()> {
    replay(FOUR_NAMES)
}

/// Block 26,322,707: chiefaiofficer.eth and five locked children that each get a registry, then a
/// sixth at block 26,322,887.
#[test]
fn replays_the_chiefaiofficer_eth_migration() -> anyhow::Result<()> {
    replay(CHIEFAIOFFICER)
}

/// Block 26,330,457: krasovsky.eth.
#[test]
fn replays_the_krasovsky_eth_migration() -> anyhow::Result<()> {
    replay(KRASOVSKY)
}

/// Block 26,358,356: pissflaps.eth and 57 children, then eight more at block 26,358,382.
#[test]
fn replays_the_pissflaps_eth_migration() -> anyhow::Result<()> {
    replay(PISSFLAPS)
}

/// Block 26,369,782: the liberty-emoji .eth name and 66 children, then five more at block
/// 26,375,711.
#[test]
fn replays_the_liberty_emoji_eth_migration() -> anyhow::Result<()> {
    replay(LIBERTY)
}

/// Block 26,384,970: testass.eth and one child.
#[test]
fn replays_the_testass_eth_migration() -> anyhow::Result<()> {
    replay(TESTASS)
}

/// Block 26,414,984: eternium.eth (fuses 196673), with eight unlocked migrations.
#[test]
fn replays_the_eternium_eth_migration() -> anyhow::Result<()> {
    replay(ETERNIUM)
}

/// Block 26,419,474: hotwlt.eth, with three unlocked migrations.
#[test]
fn replays_the_hotwlt_eth_migration() -> anyhow::Result<()> {
    replay(HOTWLT)
}

/// Block 26,477,956: bluedurag.eth, with one wrapped unlocked migration.
#[test]
fn replays_the_bluedurag_eth_migration() -> anyhow::Result<()> {
    replay(BLUEDURAG)
}

/// Block 26,494,269: menaskop.eth (fuses 196641).
#[test]
fn replays_the_menaskop_eth_migration() -> anyhow::Result<()> {
    replay(MENASKOP)
}

/// Block 26,516,024: payflick.eth, 62 emancipated children and one locked child, then 68 more
/// children and two children of that locked child at block 26,516,063.
#[test]
fn replays_the_payflick_eth_migration() -> anyhow::Result<()> {
    replay(PAYFLICK)
}

/// Block 26,516,070: toovey.eth, in a transaction that also migrates 35 payflick.eth children,
/// after the payflick.eth transactions.
#[test]
fn replays_the_toovey_eth_migration() -> anyhow::Result<()> {
    replay(TOOVEY)
}

/// Block 26,566,192: influenceurs.eth, with 62 unlocked migrations.
#[test]
fn replays_the_influenceurs_eth_migration() -> anyhow::Result<()> {
    replay(INFLUENCEURS)
}

/// The per-transaction replays and the three below cover all 2675 child migrations the locked
/// controller's registries made up to block 26,629,400.
#[test]
fn the_full_replays_cover_every_child_migration() -> anyhow::Result<()> {
    let mut children = BTreeSet::new();
    let mut locked = BTreeSet::new();
    for parts in
        REPLAYS
            .into_iter()
            .chain([EVERY_EMAIL_CHILD, EVERY_LIBERTY_CHILD, EVERY_PAYFLICK_CHILD])
    {
        for migration in real::migrations(parts)? {
            match migration.path.as_str() {
                "emancipated_child" => {
                    children.insert(migration.logical_name_id);
                }
                "locked_child" => {
                    locked.insert(migration.logical_name_id.clone());
                    children.insert(migration.logical_name_id);
                }
                _ => {}
            }
        }
    }
    assert_eq!(children.len(), 2675);
    assert_eq!(locked.len(), 7);
    Ok(())
}

/// Every child migration of the email-emoji name, its own migration first: 1335 children in 19
/// transactions.
#[test]
fn replays_every_email_emoji_eth_child_migration() -> anyhow::Result<()> {
    replay(EVERY_EMAIL_CHILD)
}

/// Every child migration of the liberty-emoji name, its own migration first: 1090 children in 17
/// transactions.
#[test]
fn replays_every_liberty_emoji_eth_child_migration() -> anyhow::Result<()> {
    replay(EVERY_LIBERTY_CHILD)
}

/// Every child migration of payflick.eth, its own migration first: 167 children in 4 transactions,
/// and the two children of its locked child.
#[test]
fn replays_every_payflick_eth_child_migration() -> anyhow::Result<()> {
    replay(EVERY_PAYFLICK_CHILD)
}

/// Prints what each unlocked-controller migration in the 24 transactions ended as: activated, or a
/// candidate with its stored refusal's clause. CI runs it with `--nocapture` on this branch, so the
/// table shows in the log of a passing run.
#[test]
fn reports_the_unlocked_controller_migrations() -> anyhow::Result<()> {
    let mut seen = BTreeSet::new();
    println!("replay\tname\tpath\toutcome\tclause");
    for parts in REPLAYS {
        let migrations = real::migrations(parts)?;
        let output = interpret_replay(real::input(parts)?, &migrations)?;
        for migration in migrations
            .iter()
            .filter(|migration| matches!(migration.path.as_str(), "unwrapped" | "unlocked_wrapped"))
        {
            if !seen.insert(migration.logical_name_id.clone()) {
                continue;
            }
            let outcome = output
                .normalized_events
                .iter()
                .find(|event| {
                    event.event_kind == "MigrationApplied"
                        && event.logical_name_id.as_deref()
                            == Some(migration.logical_name_id.as_str())
                })
                .map_or("no boundary", |event| event.consumer_visibility.as_str());
            let clauses = refusals(&output, &migration.logical_name_id).join("; ");
            println!(
                "{}\t{}\t{}\t{outcome}\t{clauses}",
                parts.join("+"),
                migration.name,
                migration.path
            );
        }
    }
    println!("unlocked-controller migrations reported: {}", seen.len());
    Ok(())
}
