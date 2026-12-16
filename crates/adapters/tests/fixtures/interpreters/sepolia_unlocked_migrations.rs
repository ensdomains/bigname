//! Shared raw input for the adapter and Interpret identity-writer replays of two ENSv1→ENSv2
//! migrations the unlocked migration controller made on Sepolia: transaction
//! 0xf5d100d72dd0e65e3cd5113f05b5e10e42c0bd81db912f3ac6fcda39bfa612ce in block 12,337,003
//! (bold-lemur.eth and brave-ocelot.eth, both unwrapped) and transaction
//! 0x6eaaaba3b5a9af53043f9213b22486a92da495d558be48a57aa7db00534184d6 in block 12,342,983
//! (reurfdao.eth, reurftestdao.eth and reusbt.eth unwrapped, reurf.eth wrapped).
//! `sepolia-unlocked-migrations.json` holds the captured receipts, whole, and every earlier log
//! the declared ENSv1 and ENSv2 contracts emitted for these names, as its `provenance` records.
//! Each receipt deploys the resolver proxy its names are pointed at, announced through a declared
//! resolver implementation, and the second links all four names in that resolver. Nothing is
//! constructed.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use alloy_primitives::{hex, keccak256};
use anyhow::{Context, bail};
use serde_json::Value;
use time::OffsetDateTime;

use super::adapter_api::{
    AddressAdmissionInput, BatchInput, DiscoveryRuleInput, ManifestInput, RawBlockInput,
    RawLogInput,
};

const CHAIN: &str = "ethereum-sepolia";
/// The families the replayed logs belong to, from the checked-in Sepolia manifests: the five an
/// unlocked-controller migration reads, the ENSv1 resolvers the names were first set to, and the
/// ENSv2 resolver family that declares the implementation each migration's resolver proxy
/// announces.
const FAMILIES: &[&str] = &[
    "ens_v1_registrar_l1",
    "ens_v1_registry_l1",
    "ens_v1_resolver_l1",
    "ens_v1_wrapper_l1",
    "ens_v2_migration_l1",
    "ens_v2_registry_l1",
    "ens_v2_resolver_l1",
];
/// The Sepolia ENSv2 `.eth` registry.
const ETH_REGISTRY: &str = "0x8883ad83d864b980e4e59616064435a3e4e13da0";
/// The only replayed logs no loaded manifest selects, by event, each with why production drops it
/// the same way. Every other log, the resolver proxies' included, must be interpreted.
pub const DROPPED: &[(&str, &str)] = &[
    (
        "Initialized(uint64)",
        "initializer event of each resolver proxy the migrations deploy (logs 183 and 360); the \
         ens_v2_resolver_l1 manifest declares no such event",
    ),
    (
        "NameRegistered(string,bytes32,address,uint256,uint256,uint256)",
        "reurf.eth's registration event from the wrapped registrar controller at block 9,109,450; \
         the ens_v1_registrar_l1 manifest declares only that controller's NameRenewed",
    ),
];

/// One name a replayed transaction migrates.
#[derive(Clone, Debug)]
pub struct Migration {
    pub name: String,
    pub label: String,
    pub logical_name_id: String,
    /// `unwrapped` or `unlocked_wrapped`.
    pub path: String,
    pub block: i64,
    pub transaction: String,
}

fn fixture() -> anyhow::Result<Value> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../adapters/tests/fixtures/interpreters/sepolia-unlocked-migrations.json");
    let text =
        std::fs::read_to_string(&path).with_context(|| format!("fixture {}", path.display()))?;
    Ok(serde_json::from_str(&text)?)
}

fn rows<'a>(value: &'a Value, field: &str) -> anyhow::Result<&'a Vec<Value>> {
    value[field]
        .as_array()
        .with_context(|| format!("fixture {field}"))
}

fn text<'a>(value: &'a Value, field: &str) -> anyhow::Result<&'a str> {
    value[field]
        .as_str()
        .with_context(|| format!("fixture {field}"))
}

fn quantity(value: &Value, field: &str) -> anyhow::Result<i64> {
    let text = text(value, field)?;
    Ok(i64::from_str_radix(
        text.strip_prefix("0x").unwrap_or(text),
        16,
    )?)
}

/// The names the replayed transactions migrate, in block and receipt order.
pub fn migrations() -> anyhow::Result<Vec<Migration>> {
    rows(&fixture()?, "names")?
        .iter()
        .map(|name| {
            Ok(Migration {
                name: text(name, "name")?.to_owned(),
                label: text(name, "label")?.to_owned(),
                logical_name_id: format!("ens:{}", text(name, "namehash")?),
                path: text(name, "path")?.to_owned(),
                block: name["block"].as_i64().context("fixture block")?,
                transaction: text(name, "transaction")?.to_owned(),
            })
        })
        .collect()
}

/// The checked-in Sepolia manifests of [`FAMILIES`], with one admission per declared contract at
/// its own address and start block.
fn declarations() -> anyhow::Result<(
    Vec<ManifestInput>,
    Vec<AddressAdmissionInput>,
    Vec<DiscoveryRuleInput>,
)> {
    let repository = bigname_manifests::load_repository(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../manifests/sepolia"),
    )?;
    let mut manifests = Vec::new();
    let mut admissions = Vec::new();
    let mut discovery_rules = Vec::new();
    for (index, family) in FAMILIES.iter().enumerate() {
        let source = &repository
            .manifests()
            .iter()
            .find(|loaded| {
                loaded.manifest.chain == CHAIN
                    && loaded.manifest.source_family == *family
                    && loaded.manifest.rollout_status.is_active()
            })
            .with_context(|| format!("active Sepolia manifest {family}"))?
            .manifest;
        let manifest_id = 900 + i64::try_from(index)?;
        for (contract_index, contract) in source.contracts.iter().enumerate() {
            admissions.push(AddressAdmissionInput {
                address: contract.address.to_ascii_lowercase(),
                contract_instance_id: format!(
                    "00000000-0000-0000-0000-{:012x}",
                    manifest_id * 100 + i64::try_from(contract_index)?,
                )
                .parse()?,
                source_manifest_id: Some(manifest_id),
                role: Some(contract.role.clone()),
                discovery_edge_kind: None,
                discovery_from_contract_instance_id: None,
                discovery_observation_key: None,
                active_from_block: Some(i64::try_from(contract.start_block.unwrap_or(0))?),
                active_to_block: None,
            });
        }
        discovery_rules.extend(
            source
                .discovery_rules
                .iter()
                .map(|rule| DiscoveryRuleInput {
                    manifest_id,
                    edge_kind: rule.edge_kind.clone(),
                    from_role: Some(rule.from_role.clone()),
                    admission: rule.admission.clone(),
                }),
        );
        manifests.push(ManifestInput {
            manifest_id,
            manifest_version: i64::try_from(source.manifest_version)?,
            namespace: source.namespace.clone(),
            source_family: source.source_family.clone(),
            chain_id: CHAIN.to_owned(),
            deployment_label: source.deployment_epoch.clone(),
            normalizer_version: source.normalizer_version.clone(),
            payload_json: serde_json::to_string(source)?,
        });
    }
    Ok((manifests, admissions, discovery_rules))
}

/// Adds one captured log, with its block header, which every log naming the block must agree on.
fn push_log(
    blocks: &mut BTreeMap<i64, RawBlockInput>,
    raw_logs: &mut Vec<RawLogInput>,
    seen: &mut BTreeSet<(String, i64)>,
    log: &Value,
    transaction_index: i64,
) -> anyhow::Result<()> {
    let number = quantity(log, "blockNumber")?;
    let header = RawBlockInput {
        chain_id: CHAIN.to_owned(),
        block_hash: text(log, "blockHash")?.to_owned(),
        block_number: number,
        block_timestamp: OffsetDateTime::from_unix_timestamp(quantity(log, "blockTimestamp")?)?,
        canonicality_state: "canonical".to_owned(),
    };
    match blocks.get(&number) {
        Some(known)
            if known.block_hash != header.block_hash
                || known.block_timestamp != header.block_timestamp =>
        {
            bail!("block {number} is captured with two headers")
        }
        Some(_) => {}
        None => {
            blocks.insert(number, header.clone());
        }
    }
    let transaction_hash = text(log, "transactionHash")?.to_owned();
    let log_index = quantity(log, "logIndex")?;
    if !seen.insert((transaction_hash.clone(), log_index)) {
        return Ok(());
    }
    raw_logs.push(RawLogInput {
        chain_id: CHAIN.to_owned(),
        block_hash: header.block_hash,
        block_number: number,
        block_timestamp: header.block_timestamp,
        canonicality_state: "canonical".to_owned(),
        transaction_hash,
        transaction_index,
        log_index,
        emitting_address: text(log, "address")?.to_ascii_lowercase(),
        topics: rows(log, "topics")?
            .iter()
            .map(|topic| topic.as_str().context("topic").map(str::to_owned))
            .collect::<anyhow::Result<_>>()?,
        data: hex::decode(text(log, "data")?)?,
    });
    Ok(())
}

/// The captured history and migration receipts under the checked-in Sepolia manifests.
pub fn input() -> anyhow::Result<BatchInput> {
    let fixture = fixture()?;
    let (manifests, admissions, discovery_rules) = declarations()?;
    let mut blocks = BTreeMap::new();
    let mut raw_logs = Vec::new();
    let mut seen = BTreeSet::new();
    for log in rows(&fixture, "history_logs")? {
        let index = quantity(log, "transactionIndex")?;
        push_log(&mut blocks, &mut raw_logs, &mut seen, log, index)?;
    }
    for receipt in rows(&fixture, "receipts")? {
        let index = quantity(receipt, "transactionIndex")?;
        for log in rows(receipt, "logs")? {
            push_log(&mut blocks, &mut raw_logs, &mut seen, log, index)?;
        }
    }
    raw_logs.sort_by_key(|raw| (raw.block_number, raw.transaction_index, raw.log_index));
    Ok(BatchInput {
        chain_id: CHAIN.to_owned(),
        manifests,
        admissions,
        discovery_rules,
        prior_events: Vec::new(),
        blocks: blocks.into_values().collect(),
        raw_logs,
    })
}

fn topic(raw: &RawLogInput, index: usize) -> Option<&str> {
    raw.topics.get(index).map(String::as_str)
}

fn signature(text: &str) -> String {
    format!("{:#x}", keccak256(text.as_bytes()))
}

/// The positions of the name's ENSv2 registration, its token's link to its resource
/// (`TokenResource`), the owner's role grant (`EACRolesChanged`) and the mint
/// (`TransferSingle` from the zero address) in its migration transaction, ordered by log index.
pub fn successor_order(input: &BatchInput, migration: &Migration) -> Vec<(&'static str, i64)> {
    let registered = signature("LabelRegistered(uint256,bytes32,string,address,uint64,address)");
    let linked = signature("TokenResource(uint256,uint256)");
    let granted = signature("EACRolesChanged(uint256,address,uint256,uint256)");
    let transferred = signature("TransferSingle(address,address,address,uint256,uint256)");
    let labelhash = format!("{:#x}", keccak256(migration.label.as_bytes()));
    let zero_topic = format!("0x{}", "0".repeat(64));
    let in_registry = input
        .raw_logs
        .iter()
        .filter(|raw| {
            raw.transaction_hash == migration.transaction && raw.emitting_address == ETH_REGISTRY
        })
        .collect::<Vec<_>>();
    let Some(token) = in_registry
        .iter()
        .find(|raw| {
            topic(raw, 0) == Some(registered.as_str()) && topic(raw, 2) == Some(labelhash.as_str())
        })
        .and_then(|raw| topic(raw, 1))
        .map(str::to_owned)
    else {
        return Vec::new();
    };
    let token_word = token
        .strip_prefix("0x")
        .and_then(|word| hex::decode(word).ok())
        .unwrap_or_default();
    let mut order = Vec::new();
    for raw in in_registry {
        let (Some(event), on_token) = (topic(raw, 0), topic(raw, 1) == Some(token.as_str())) else {
            continue;
        };
        let kind = if event == registered && on_token {
            "registration"
        } else if event == linked && on_token {
            "link"
        } else if event == granted && on_token {
            "grant"
        } else if event == transferred
            && topic(raw, 2) == Some(zero_topic.as_str())
            && raw.data.get(..32) == Some(token_word.as_slice())
        {
            "mint"
        } else {
            continue;
        };
        order.push((kind, raw.log_index));
    }
    order
}

/// The log indexes of the `Linked` events in the name's migration transaction that link a
/// resolver record to its node.
pub fn linked(input: &BatchInput, migration: &Migration) -> Vec<i64> {
    let linked = signature("Linked(uint256,bytes32,bytes)");
    let node = migration
        .logical_name_id
        .strip_prefix("ens:")
        .unwrap_or_default();
    input
        .raw_logs
        .iter()
        .filter(|raw| {
            raw.transaction_hash == migration.transaction
                && topic(raw, 0) == Some(linked.as_str())
                && topic(raw, 2) == Some(node)
        })
        .map(|raw| raw.log_index)
        .collect()
}
