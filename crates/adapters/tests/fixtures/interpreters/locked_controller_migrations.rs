//! Shared raw input for the adapter and Interpret identity-writer replays of every ENSv1→ENSv2
//! migration the locked migration controller made on Ethereum mainnet, with the child migrations
//! the migrated names' registries made. Each file under `locked-controller-migrations/` is one
//! part: captured receipts, captured NameWrapper logs and the constructed leases the public
//! history floor leaves out, as its `provenance` records. A replay joins one or more parts.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use alloy_primitives::{U256, hex, keccak256};
use alloy_sol_types::{SolEvent, sol};
use anyhow::{Context, bail};
use bigname_test_support::fixture_logs::Unmatched;
use serde_json::Value;
use time::OffsetDateTime;

use super::adapter_api::{
    AddressAdmissionInput, BatchInput, DiscoveryRuleInput, ManifestInput, RawBlockInput,
    RawLogInput,
};

const CHAIN: &str = "ethereum-mainnet";
/// The families a wrapped or child migration reads, from the checked-in mainnet manifests.
const FAMILIES: &[&str] = &[
    "ens_v1_registrar_l1",
    "ens_v1_registry_l1",
    "ens_v1_wrapper_l1",
    "ens_v2_migration_l1",
    "ens_v2_registry_l1",
];
/// The `legacy_registrar_controller` of the mainnet `ens_v1_registrar_l1` manifest.
const LEGACY_CONTROLLER: &str = "0x283af0b28c62c092c9727f1ee09c02ca627eb7f5";
/// The declared contracts whose logs every replayed migration is read from: the NameWrapper,
/// the BaseRegistrar, the ENSv1 registry, the ENSv2 `.eth` registry, the VerifiableFactory and the
/// two registrar controllers.
const READ_EMITTERS: &[&str] = &[
    "0xd4416b13d2b3a9abae7acd5d6c2bbdbe25686401",
    "0x57f1887a8bf19b14fc0df6fd9b2acc9af147ea85",
    "0x00000000000c2e074ec69a0dfb2997ba6c7d2e1e",
    "0xf60aba43e1f7f3dab1186ff03b561401c9df85e2",
    "0x77510ba162dfea3d8989e3f0928a691b345730d2",
    LEGACY_CONTROLLER,
    "0x253553366da8546fc250f225fe3d25d0c782303b",
];
/// Events a migration registry emits that a child boundary is derived from.
const READ_REGISTRY_EVENTS: &[&str] = &[
    "RegistryCreated()",
    "LabelRegistered(uint256,bytes32,string,address,uint64,address)",
    "TokenResource(uint256,uint256)",
    "SubregistryUpdated(uint256,address,address)",
];

sol! {
    event NameRegistered(string name, bytes32 indexed label, address indexed owner, uint256 cost, uint256 expires);
}

/// One ENSv1→ENSv2 migration a part carries.
#[derive(Clone, Debug)]
pub struct Migration {
    /// The name as it reads, for messages.
    pub name: String,
    pub logical_name_id: String,
    /// `locked_wrapped`, `locked_child`, `emancipated_child`, `unwrapped` or `unlocked_wrapped`.
    pub path: String,
    /// The block of the migration's ENSv2 registration.
    pub block: i64,
    /// The NameWrapper fuses before the migration, for a wrapped name.
    pub fuses: Option<u64>,
    /// The registry the migration created (a locked name) or registered into (a child).
    pub registry: Option<String>,
}

fn part(key: &str) -> anyhow::Result<Value> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../adapters/tests/fixtures/interpreters/locked-controller-migrations")
        .join(format!("{key}.json"));
    let text = std::fs::read_to_string(&path)
        .with_context(|| format!("fixture part {}", path.display()))?;
    Ok(serde_json::from_str(&text)?)
}

fn rows<'a>(part: &'a Value, field: &str) -> anyhow::Result<&'a Vec<Value>> {
    part[field]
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

fn integer(value: &Value, field: &str) -> anyhow::Result<i64> {
    value[field]
        .as_i64()
        .with_context(|| format!("fixture {field}"))
}

/// The migrations `parts` carry, each once, in the order the parts list them.
pub fn migrations(parts: &[&str]) -> anyhow::Result<Vec<Migration>> {
    let mut migrations = Vec::<Migration>::new();
    for key in parts {
        for name in rows(&part(key)?, "names")? {
            let logical_name_id = format!("ens:{}", text(name, "namehash")?);
            if migrations
                .iter()
                .any(|known| known.logical_name_id == logical_name_id)
            {
                continue;
            }
            migrations.push(Migration {
                name: text(name, "name")?.to_owned(),
                logical_name_id,
                path: text(name, "path")?.to_owned(),
                block: integer(name, "block")?,
                fuses: name["fuses"].as_u64(),
                registry: name["registry"].as_str().map(str::to_owned),
            });
        }
    }
    Ok(migrations)
}

fn block(number: i64, hash: &str, timestamp: i64) -> anyhow::Result<RawBlockInput> {
    Ok(RawBlockInput {
        chain_id: CHAIN.to_owned(),
        block_hash: hash.to_owned(),
        block_number: number,
        block_timestamp: OffsetDateTime::from_unix_timestamp(timestamp)?,
        canonicality_state: "canonical".to_owned(),
    })
}

/// Records a captured block, which every source naming it must agree on.
fn captured_block(
    blocks: &mut BTreeMap<i64, RawBlockInput>,
    number: i64,
    hash: &str,
    timestamp: i64,
) -> anyhow::Result<()> {
    let header = block(number, hash, timestamp)?;
    match blocks.get(&number) {
        Some(known)
            if known.block_hash != header.block_hash
                || known.block_timestamp != header.block_timestamp =>
        {
            bail!("block {number} is captured with two headers")
        }
        Some(_) => {}
        None => {
            blocks.insert(number, header);
        }
    }
    Ok(())
}

fn raw_log(
    header: &RawBlockInput,
    transaction_hash: &str,
    transaction_index: i64,
    log_index: i64,
    emitter: &str,
    topics: Vec<String>,
    data: Vec<u8>,
) -> RawLogInput {
    RawLogInput {
        chain_id: CHAIN.to_owned(),
        block_hash: header.block_hash.clone(),
        block_number: header.block_number,
        block_timestamp: header.block_timestamp,
        canonicality_state: "canonical".to_owned(),
        transaction_hash: transaction_hash.to_owned(),
        transaction_index,
        log_index,
        emitting_address: emitter.to_ascii_lowercase(),
        topics,
        data,
    }
}

fn topics(log: &Value) -> anyhow::Result<Vec<String>> {
    rows(log, "topics")?
        .iter()
        .map(|topic| topic.as_str().context("topic").map(str::to_owned))
        .collect()
}

/// The checked-in mainnet manifests of [`FAMILIES`], with one admission per declared contract at
/// its own address and start block.
fn declarations() -> anyhow::Result<(
    Vec<ManifestInput>,
    Vec<AddressAdmissionInput>,
    Vec<DiscoveryRuleInput>,
)> {
    let repository = bigname_manifests::load_repository(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../manifests/mainnet"),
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
            .with_context(|| format!("active mainnet manifest {family}"))?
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

/// The captured logs of `parts`, each once, under the checked-in mainnet manifests, with the
/// constructed leases. A constructed lease is one legacy-controller `NameRegistered` to its
/// holder in the block before `before_block`, 12 seconds earlier, as the parts' provenance
/// describes. That block must not be a captured one.
pub fn input(parts: &[&str]) -> anyhow::Result<BatchInput> {
    let (manifests, admissions, discovery_rules) = declarations()?;
    let mut blocks = BTreeMap::new();
    let mut raw_logs = Vec::new();
    let mut seen = BTreeSet::new();
    let mut leases = BTreeMap::<i64, Vec<Value>>::new();
    for key in parts {
        let part = part(key)?;
        for receipt in rows(&part, "receipts")? {
            let number = quantity(receipt, "blockNumber")?;
            let hash = text(receipt, "blockHash")?;
            captured_block(
                &mut blocks,
                number,
                hash,
                quantity(receipt, "blockTimestamp")?,
            )?;
            let header = blocks[&number].clone();
            let transaction = text(receipt, "transactionHash")?;
            let transaction_index = quantity(receipt, "transactionIndex")?;
            for log in rows(receipt, "logs")? {
                let log_index = quantity(log, "logIndex")?;
                if seen.insert((transaction.to_owned(), log_index)) {
                    raw_logs.push(raw_log(
                        &header,
                        transaction,
                        transaction_index,
                        log_index,
                        text(log, "address")?,
                        topics(log)?,
                        hex::decode(text(log, "data")?)?,
                    ));
                }
            }
        }
        for log in rows(&part, "wrapper_logs")? {
            let number = quantity(log, "blockNumber")?;
            captured_block(
                &mut blocks,
                number,
                text(log, "blockHash")?,
                quantity(log, "blockTimestamp")?,
            )?;
            let header = blocks[&number].clone();
            let transaction = text(log, "transactionHash")?;
            let log_index = quantity(log, "logIndex")?;
            if seen.insert((transaction.to_owned(), log_index)) {
                raw_logs.push(raw_log(
                    &header,
                    transaction,
                    quantity(log, "transactionIndex")?,
                    log_index,
                    text(log, "address")?,
                    topics(log)?,
                    hex::decode(text(log, "data")?)?,
                ));
            }
        }
        for lease in rows(&part, "leases")? {
            let at = integer(lease, "before_block")? - 1;
            let constructed = leases.entry(at).or_default();
            if !constructed
                .iter()
                .any(|known| known["label"] == lease["label"])
            {
                constructed.push(lease.clone());
            }
        }
    }
    // Constructed, not captured: see each part's provenance.
    for (number, leases) in leases {
        if blocks.contains_key(&number) {
            bail!("constructed lease block {number} is a captured block");
        }
        let following = blocks
            .get(&(number + 1))
            .with_context(|| {
                format!("constructed lease block {number} precedes no captured block")
            })?
            .block_timestamp
            .unix_timestamp();
        let header = block(number, &format!("0x{number:064x}"), following - 12)?;
        for (log_index, lease) in leases.iter().enumerate() {
            let label = text(lease, "label")?;
            let log = NameRegistered {
                name: label.to_owned(),
                label: keccak256(label.as_bytes()),
                owner: text(lease, "holder")?.parse()?,
                cost: U256::ZERO,
                expires: U256::from(lease["expires"].as_u64().context("fixture lease expiry")?),
            }
            .encode_log_data();
            raw_logs.push(raw_log(
                &header,
                &format!("0x{:064x}", number << 8),
                0,
                i64::try_from(log_index)?,
                LEGACY_CONTROLLER,
                log.topics()
                    .iter()
                    .map(|topic| format!("{topic:#x}"))
                    .collect(),
                log.data.to_vec(),
            ));
        }
        blocks.insert(number, header);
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

/// The emitters of the logs a replay drops, which production drops the same way: contracts no
/// declared manifest or in-batch discovery admits, such as resolvers and wallets in the same
/// transactions. Fails when a dropped log is one the replayed migrations are read from.
pub fn dropped_emitters(
    dropped: &[Unmatched],
    migrations: &[Migration],
) -> anyhow::Result<Vec<String>> {
    let registries = migrations
        .iter()
        .filter_map(|migration| migration.registry.as_deref())
        .collect::<BTreeSet<_>>();
    let read_topics = READ_REGISTRY_EVENTS
        .iter()
        .map(|signature| format!("{:#x}", keccak256(signature.as_bytes())))
        .collect::<Vec<_>>();
    let mut emitters = BTreeSet::new();
    for unmatched in dropped {
        let emitter = unmatched.log.emitting_address.to_ascii_lowercase();
        let topic = unmatched
            .log
            .topics
            .first()
            .map(|topic| topic.to_ascii_lowercase());
        if READ_EMITTERS.contains(&emitter.as_str())
            || (registries.contains(emitter.as_str())
                && topic.is_some_and(|topic| read_topics.contains(&topic)))
        {
            bail!("a log the replay reads was dropped: {unmatched:?}");
        }
        emitters.insert(emitter);
    }
    Ok(emitters.into_iter().collect())
}
