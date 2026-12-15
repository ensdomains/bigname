//! Shared raw input for the adapter and Interpret identity-writer tests of an unwrapped
//! ENSv1→ENSv2 migration of a `.eth` lease with no known holder. The migration receipts are
//! captured from Ethereum mainnet. Each name's earlier history is one constructed
//! legacy-controller renewal, as `zero-owner-migration.json` records under `provenance`.
//! [`registered`] gives the same names a known holder instead, for comparison.

use std::collections::BTreeMap;

use alloy_primitives::{Address, B256, U256, hex, keccak256};
use alloy_sol_types::{SolEvent, sol};
use anyhow::Context;
use serde_json::Value;
use time::OffsetDateTime;

use super::adapter_api::{
    AddressAdmissionInput, BatchInput, DiscoveryRuleInput, ManifestInput, RawBlockInput,
    RawLogInput,
};

const CHAIN: &str = "ethereum-mainnet";
/// The families an unwrapped migration reads, from the checked-in mainnet manifests.
const FAMILIES: &[&str] = &[
    "ens_v1_registrar_l1",
    "ens_v1_registry_l1",
    "ens_v1_wrapper_l1",
    "ens_v2_migration_l1",
    "ens_v2_registry_l1",
];
/// The `legacy_registrar_controller` of the mainnet `ens_v1_registrar_l1` manifest.
const LEGACY_CONTROLLER: &str = "0x283af0b28c62c092c9727f1ee09c02ca627eb7f5";

sol! {
    event NameRegistered(string name, bytes32 indexed label, address indexed owner, uint256 cost, uint256 expires);
    event NameRenewed(string name, bytes32 indexed label, uint256 cost, uint256 expires);
}

pub fn fixture() -> anyhow::Result<Value> {
    Ok(serde_json::from_str(include_str!(
        "zero-owner-migration.json"
    ))?)
}

fn quantity(value: &Value) -> anyhow::Result<i64> {
    let text = value.as_str().context("fixture quantity")?;
    Ok(i64::from_str_radix(
        text.strip_prefix("0x").unwrap_or(text),
        16,
    )?)
}

fn block(number: i64, hash: String, timestamp: i64) -> anyhow::Result<RawBlockInput> {
    Ok(RawBlockInput {
        chain_id: CHAIN.to_owned(),
        block_hash: hash,
        block_number: number,
        block_timestamp: OffsetDateTime::from_unix_timestamp(timestamp)?,
        canonicality_state: "canonical".to_owned(),
    })
}

/// The captured receipts named in `receipts`, under the checked-in mainnet manifests at their own
/// addresses and start blocks. The block before each receipt's block is constructed: it holds one
/// legacy-controller `NameRenewed` per name the receipt migrates, in the fixture's name order.
pub fn input(receipts: &[&str]) -> anyhow::Result<BatchInput> {
    build(receipts, false)
}

/// As [`input`], but each name's constructed history is a legacy-controller `NameRegistered` to
/// the holder that migrates it, at the same position, so its lease has a known holder.
pub fn registered(receipts: &[&str]) -> anyhow::Result<BatchInput> {
    build(receipts, true)
}

fn build(receipts: &[&str], registered: bool) -> anyhow::Result<BatchInput> {
    let fixture = fixture()?;
    let repository = bigname_manifests::load_repository(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../manifests/mainnet"),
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
    let mut blocks = BTreeMap::new();
    let mut raw_logs = Vec::new();
    for key in receipts {
        let receipt = &fixture["receipts"][*key];
        let number = quantity(&receipt["blockNumber"])?;
        let timestamp = quantity(&receipt["blockTimestamp"])?;
        blocks.insert(
            number,
            block(
                number,
                receipt["blockHash"]
                    .as_str()
                    .context("block hash")?
                    .to_owned(),
                timestamp,
            )?,
        );
        for log in receipt["logs"].as_array().context("receipt logs")? {
            raw_logs.push(RawLogInput {
                chain_id: CHAIN.to_owned(),
                block_hash: log["blockHash"]
                    .as_str()
                    .context("log block hash")?
                    .to_owned(),
                block_number: quantity(&log["blockNumber"])?,
                block_timestamp: OffsetDateTime::from_unix_timestamp(quantity(
                    &log["blockTimestamp"],
                )?)?,
                canonicality_state: "canonical".to_owned(),
                transaction_hash: log["transactionHash"]
                    .as_str()
                    .context("transaction hash")?
                    .to_owned(),
                transaction_index: quantity(&log["transactionIndex"])?,
                log_index: quantity(&log["logIndex"])?,
                emitting_address: log["address"].as_str().context("emitter")?.to_owned(),
                topics: log["topics"]
                    .as_array()
                    .context("topics")?
                    .iter()
                    .map(|topic| topic.as_str().context("topic").map(str::to_owned))
                    .collect::<anyhow::Result<_>>()?,
                data: hex::decode(log["data"].as_str().context("log data")?)?,
            });
        }
        // Constructed, not captured: see the fixture's provenance.
        let history = number - 1;
        let history_block = block(history, format!("0x{history:064x}"), timestamp - 12)?;
        let names = fixture["names"].as_array().context("fixture names")?;
        for (log_index, name) in names
            .iter()
            .filter(|name| name["receipt"] == *key)
            .enumerate()
        {
            let label = name["label"].as_str().context("label")?;
            let expires = U256::from(name["v2_expiry"].as_u64().context("expiry")?);
            let history_log = if registered {
                NameRegistered {
                    name: label.to_owned(),
                    label: keccak256(label.as_bytes()),
                    owner: name["holder"].as_str().context("holder")?.parse()?,
                    cost: U256::ZERO,
                    expires,
                }
                .encode_log_data()
            } else {
                NameRenewed {
                    name: label.to_owned(),
                    label: keccak256(label.as_bytes()),
                    cost: U256::ZERO,
                    expires,
                }
                .encode_log_data()
            };
            raw_logs.push(RawLogInput {
                chain_id: CHAIN.to_owned(),
                block_hash: history_block.block_hash.clone(),
                block_number: history,
                block_timestamp: history_block.block_timestamp,
                canonicality_state: "canonical".to_owned(),
                transaction_hash: format!("0x{:064x}", history << 8),
                transaction_index: 0,
                log_index: i64::try_from(log_index)?,
                emitting_address: LEGACY_CONTROLLER.to_owned(),
                topics: history_log
                    .topics()
                    .iter()
                    .map(|topic| format!("{topic:#x}"))
                    .collect(),
                data: history_log.data.to_vec(),
            });
        }
        blocks.insert(history, history_block);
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

mod registry {
    alloy_sol_types::sol! {
        event NewOwner(bytes32 indexed node, bytes32 indexed label, address owner);
        event Transfer(bytes32 indexed node, address owner);
        event NewResolver(bytes32 indexed node, address resolver);
    }
}

mod base_registrar {
    alloy_sol_types::sol! {
        event Transfer(address indexed from, address indexed to, uint256 indexed tokenId);
        event NameRegistered(uint256 indexed id, address indexed owner, uint256 expires);
        event NameRenewed(uint256 indexed id, uint256 expires);
    }
}

mod v2_registry {
    alloy_sol_types::sol! {
        event LabelReserved(uint256 indexed tokenId, bytes32 indexed labelHash, string label, uint64 expiry, address indexed sender);
    }
}

const LABEL: &str = "debut";
/// A registry manager that is not the lease holder.
const MANAGER: Address = Address::new([0x61; 20]);
/// A second registry manager.
const SECOND_MANAGER: Address = Address::new([0x62; 20]);
/// An account that is neither the holder nor a manager.
pub const STRANGER: Address = Address::new([0x77; 20]);

/// debut.eth's namehash.
pub fn debut_node() -> B256 {
    let eth = keccak256([[0_u8; 32], keccak256(b"eth").0].concat());
    keccak256([eth.0, keccak256(LABEL.as_bytes()).0].concat())
}

fn debut_token() -> U256 {
    U256::from_be_bytes(keccak256(LABEL.as_bytes()).0)
}

fn debut_expiry() -> anyhow::Result<U256> {
    Ok(U256::from(
        fixture()?["names"][0]["v2_expiry"]
            .as_u64()
            .context("expiry")?,
    ))
}

pub fn migration_block(input: &BatchInput) -> i64 {
    input
        .raw_logs
        .iter()
        .map(|raw| raw.block_number)
        .max()
        .expect("migration logs")
}

/// The emitter of the migration block's log at `log_index`.
pub fn migration_emitter(input: &BatchInput, log_index: i64) -> String {
    let block = migration_block(input);
    input
        .raw_logs
        .iter()
        .find(|raw| raw.block_number == block && raw.log_index == log_index)
        .expect("captured log")
        .emitting_address
        .clone()
}

/// `log` at `block`, transaction `transaction_index`, log `log_index`, from `emitter`. The block
/// is constructed 12 seconds per block before the migration block when the input lacks it.
pub fn push_log(
    input: &mut BatchInput,
    position: (i64, i64, i64),
    emitter: &str,
    log: alloy_primitives::LogData,
) -> anyhow::Result<()> {
    let (number, transaction_index, log_index) = position;
    let migration = input
        .blocks
        .iter()
        .max_by_key(|block| block.block_number)
        .context("migration block")?
        .clone();
    let block = match input
        .blocks
        .iter()
        .find(|block| block.block_number == number)
    {
        Some(block) => block.clone(),
        None => {
            let block = block(
                number,
                format!("0x{number:064x}"),
                migration.block_timestamp.unix_timestamp() - 12 * (migration.block_number - number),
            )?;
            input.blocks.push(block.clone());
            input.blocks.sort_by_key(|block| block.block_number);
            block
        }
    };
    input.raw_logs.push(RawLogInput {
        chain_id: CHAIN.to_owned(),
        block_hash: block.block_hash,
        block_number: number,
        block_timestamp: block.block_timestamp,
        canonicality_state: "canonical".to_owned(),
        transaction_hash: format!("0x{:064x}", (number << 8) + transaction_index),
        transaction_index,
        log_index,
        emitting_address: emitter.to_owned(),
        topics: log
            .topics()
            .iter()
            .map(|topic| format!("{topic:#x}"))
            .collect(),
        data: log.data.to_vec(),
    });
    input
        .raw_logs
        .sort_by_key(|raw| (raw.block_number, raw.transaction_index, raw.log_index));
    Ok(())
}

/// debut.eth with its history as a legacy-controller registration to `owner`, who need not be
/// the account that migrates it.
pub fn registered_to(owner: Address) -> anyhow::Result<BatchInput> {
    let mut input = input(&["debut"])?;
    let history = migration_block(&input) - 1;
    input.raw_logs.retain(|raw| raw.block_number != history);
    let log = NameRegistered {
        name: LABEL.to_owned(),
        label: keccak256(LABEL.as_bytes()),
        owner,
        cost: U256::ZERO,
        expires: debut_expiry()?,
    }
    .encode_log_data();
    push_log(&mut input, (history, 0, 0), LEGACY_CONTROLLER, log)?;
    Ok(input)
}

/// debut.eth with a resolver set by the current registry before the migration, which the
/// migration does not clear: its `NewResolver(node, 0)` is removed.
pub fn resolver_left_set(registered: bool) -> anyhow::Result<BatchInput> {
    let mut input = if registered {
        self::registered(&["debut"])?
    } else {
        input(&["debut"])?
    };
    let migration = migration_block(&input);
    let registry = migration_emitter(&input, 471);
    input
        .raw_logs
        .retain(|raw| raw.block_number != migration || raw.log_index != 473);
    let log = registry::NewResolver {
        node: debut_node(),
        resolver: STRANGER,
    }
    .encode_log_data();
    push_log(&mut input, (migration - 1, 1, 1), &registry, log)?;
    Ok(input)
}

/// debut.eth whose current-registry owner moved to a manager and then to the zero address
/// before the migration.
pub fn registry_owner_cleared(registered: bool) -> anyhow::Result<BatchInput> {
    let mut input = if registered {
        self::registered(&["debut"])?
    } else {
        input(&["debut"])?
    };
    let migration = migration_block(&input);
    let registry = migration_emitter(&input, 471);
    let holder: Address = fixture()?["names"][0]["holder"]
        .as_str()
        .context("holder")?
        .parse()?;
    let record = registry::NewOwner {
        node: keccak256([[0_u8; 32], keccak256(b"eth").0].concat()),
        label: keccak256(LABEL.as_bytes()),
        owner: holder,
    }
    .encode_log_data();
    push_log(&mut input, (migration - 2, 0, 0), &registry, record)?;
    for (transaction, owner) in [(1, MANAGER), (2, Address::ZERO)] {
        let log = registry::Transfer {
            node: debut_node(),
            owner,
        }
        .encode_log_data();
        push_log(&mut input, (migration - 1, transaction, 0), &registry, log)?;
    }
    Ok(input)
}

/// debut.eth whose only history is a numeric BaseRegistrar renewal, so neither the lease nor
/// the name is known by label before the migration.
pub fn unknown_label() -> anyhow::Result<BatchInput> {
    let mut input = input(&["debut"])?;
    let migration = migration_block(&input);
    let base = migration_emitter(&input, 470);
    input
        .raw_logs
        .retain(|raw| raw.block_number != migration - 1);
    let log = base_registrar::NameRenewed {
        id: debut_token(),
        expires: debut_expiry()?,
    }
    .encode_log_data();
    push_log(&mut input, (migration - 1, 0, 0), &base, log)?;
    Ok(input)
}

/// debut.eth registered by number on the BaseRegistrar, its registry record moved to a manager,
/// its label then disclosed by the ENSv2 reservation, and its record moved again. The registry
/// binding is named and the lease is not.
pub fn unnamed_lease_under_named_registry_binding() -> anyhow::Result<BatchInput> {
    let mut input = input(&["debut"])?;
    let migration = migration_block(&input);
    let holder: Address = fixture()?["names"][0]["holder"]
        .as_str()
        .context("holder")?
        .parse()?;
    let (base, registry, v2_registry) = (
        migration_emitter(&input, 470),
        migration_emitter(&input, 471),
        migration_emitter(&input, 475),
    );
    let reserved_token = input
        .raw_logs
        .iter()
        .find(|raw| raw.block_number == migration && raw.log_index == 475)
        .context("captured registration")?
        .topics[1]
        .parse::<U256>()?;
    input
        .raw_logs
        .retain(|raw| raw.block_number != migration - 1);
    let expires = debut_expiry()?;
    let mint = base_registrar::Transfer {
        from: Address::ZERO,
        to: holder,
        tokenId: debut_token(),
    }
    .encode_log_data();
    push_log(&mut input, (migration - 4, 0, 0), &base, mint)?;
    let registration = base_registrar::NameRegistered {
        id: debut_token(),
        owner: holder,
        expires,
    }
    .encode_log_data();
    push_log(&mut input, (migration - 4, 0, 1), &base, registration)?;
    let first_move = registry::Transfer {
        node: debut_node(),
        owner: MANAGER,
    }
    .encode_log_data();
    push_log(&mut input, (migration - 3, 0, 0), &registry, first_move)?;
    let reservation = v2_registry::LabelReserved {
        tokenId: reserved_token,
        labelHash: keccak256(LABEL.as_bytes()),
        label: LABEL.to_owned(),
        expiry: u64::try_from(expires)?,
        sender: STRANGER,
    }
    .encode_log_data();
    push_log(&mut input, (migration - 2, 0, 0), &v2_registry, reservation)?;
    let second_move = registry::Transfer {
        node: debut_node(),
        owner: SECOND_MANAGER,
    }
    .encode_log_data();
    push_log(&mut input, (migration - 1, 0, 0), &registry, second_move)?;
    Ok(input)
}

mod mounted_registry {
    alloy_sol_types::sol! {
        event LabelRegistered(uint256 indexed tokenId, bytes32 indexed labelHash, string label, address owner, uint64 expiry, address indexed sender);
        event TokenResource(uint256 indexed tokenId, uint256 indexed resource);
        event SubregistryUpdated(uint256 indexed tokenId, address indexed subregistry, address indexed sender);
        event RegistryCreated();
    }
}

/// The label of a name in the ENSv2 `.eth` registry whose subregistry is `MOUNTED_REGISTRY`.
const MOUNT_LABEL: &str = "mount";
/// A registry the `.eth` registry points at, with no code this fixture knows.
pub const MOUNTED_REGISTRY: &str = "0xa7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7";
const MOUNT_OWNER: Address = Address::new([0xa1; 20]);

/// Who sends the BaseRegistrar transfer of debut's token to the Graveyard that shares the transaction with
/// the mounted registry's registration of `debut`.
#[derive(Clone, Copy)]
pub enum GraveyardTransfer {
    /// From the lease holder.
    Holder,
    /// From the NameWrapper, beside the `.eth` registry's own registration of debut.eth by the
    /// unlocked controller.
    NameWrapper,
    /// From the unlocked migration controller.
    UnlockedController,
}

/// The `sender` the mounted registry's `LabelRegistered` of `debut` reports.
#[derive(Clone, Copy)]
pub enum ReportedSender {
    UnlockedController,
    LockedController,
    /// The mounted registry itself, as a child migration's receiving registry reports.
    MountedRegistry,
}

/// An ENSv2 token id: the label hash with its low 32 bits cleared.
fn v2_token(label: &str) -> U256 {
    let mut bytes = keccak256(label.as_bytes()).0;
    bytes[28..].fill(0);
    U256::from_be_bytes(bytes)
}

/// debut's name under the mounted registry: `debut.mount.eth`.
pub fn mounted_debut_name() -> String {
    let eth = keccak256([[0_u8; 32], keccak256(b"eth").0].concat());
    let mount = keccak256([eth.0, keccak256(MOUNT_LABEL.as_bytes()).0].concat());
    format!(
        "ens:{:#x}",
        keccak256([mount.0, keccak256(LABEL.as_bytes()).0].concat())
    )
}

/// debut.eth's lease history, then a block holding only two transactions. In the first,
/// `MOUNTED_REGISTRY` announces itself with `RegistryCreated`, and the `.eth` registry registers
/// `mount` and points it at `MOUNTED_REGISTRY`. The second holds a BaseRegistrar transfer of
/// debut's token to the Graveyard, sent as `transfer` says, and the mounted registry's
/// `LabelRegistered` of `debut` reporting `sender`, with its `TokenResource`.
pub fn mounted_registration(
    transfer: GraveyardTransfer,
    sender: ReportedSender,
) -> anyhow::Result<BatchInput> {
    let mut input = input(&["debut"])?;
    let migration = migration_block(&input);
    let (base, controller, graveyard, eth_registry, v2_registration) = {
        let captured = |log_index: i64| {
            input
                .raw_logs
                .iter()
                .find(|raw| raw.block_number == migration && raw.log_index == log_index)
                .expect("captured log")
                .clone()
        };
        let incoming = captured(470);
        let cleanup = captured(474);
        (
            incoming.emitting_address.clone(),
            format!("0x{}", &incoming.topics[2][26..]).parse::<Address>()?,
            format!("0x{}", &cleanup.topics[2][26..]).parse::<Address>()?,
            captured(475).emitting_address,
            captured(475),
        )
    };
    let holder: Address = fixture()?["names"][0]["holder"]
        .as_str()
        .context("holder")?
        .parse()?;
    let name_wrapper: Address = "0xd4416b13d2b3a9abae7acd5d6c2bbdbe25686401".parse()?;
    let expiry = u64::try_from(debut_expiry()?)?;
    input.raw_logs.retain(|raw| raw.block_number != migration);
    let created = mounted_registry::RegistryCreated {}.encode_log_data();
    push_log(&mut input, (migration, 0, 0), MOUNTED_REGISTRY, created)?;
    let mount = mounted_registry::LabelRegistered {
        tokenId: v2_token(MOUNT_LABEL),
        labelHash: keccak256(MOUNT_LABEL.as_bytes()),
        label: MOUNT_LABEL.to_owned(),
        owner: MOUNT_OWNER,
        expiry,
        sender: MOUNT_OWNER,
    }
    .encode_log_data();
    push_log(&mut input, (migration, 0, 1), &eth_registry, mount)?;
    let pointer = mounted_registry::SubregistryUpdated {
        tokenId: v2_token(MOUNT_LABEL),
        subregistry: MOUNTED_REGISTRY.parse()?,
        sender: MOUNT_OWNER,
    }
    .encode_log_data();
    push_log(&mut input, (migration, 0, 2), &eth_registry, pointer)?;
    let from = match transfer {
        GraveyardTransfer::Holder => holder,
        GraveyardTransfer::NameWrapper => name_wrapper,
        GraveyardTransfer::UnlockedController => controller,
    };
    let to_graveyard = base_registrar::Transfer {
        from,
        to: graveyard,
        tokenId: debut_token(),
    }
    .encode_log_data();
    push_log(&mut input, (migration, 1, 3), &base, to_graveyard)?;
    let registration = mounted_registry::LabelRegistered {
        tokenId: v2_token(LABEL),
        labelHash: keccak256(LABEL.as_bytes()),
        label: LABEL.to_owned(),
        owner: MOUNT_OWNER,
        expiry,
        sender: match sender {
            ReportedSender::UnlockedController => controller,
            ReportedSender::LockedController => {
                "0x3cea18620883a69ed349b23328a3b6302598e51a".parse()?
            }
            ReportedSender::MountedRegistry => MOUNTED_REGISTRY.parse()?,
        },
    }
    .encode_log_data();
    push_log(
        &mut input,
        (migration, 1, 4),
        MOUNTED_REGISTRY,
        registration,
    )?;
    let link = mounted_registry::TokenResource {
        tokenId: v2_token(LABEL),
        resource: v2_token(LABEL),
    }
    .encode_log_data();
    push_log(&mut input, (migration, 1, 5), MOUNTED_REGISTRY, link)?;
    if matches!(transfer, GraveyardTransfer::NameWrapper) {
        let registration = alloy_primitives::LogData::new_unchecked(
            v2_registration
                .topics
                .iter()
                .map(|topic| topic.parse())
                .collect::<Result<_, _>>()?,
            v2_registration.data.clone().into(),
        );
        push_log(&mut input, (migration, 1, 6), &eth_registry, registration)?;
        let link = mounted_registry::TokenResource {
            tokenId: v2_registration.topics[1].parse()?,
            resource: v2_registration.topics[1].parse()?,
        }
        .encode_log_data();
        push_log(&mut input, (migration, 1, 7), &eth_registry, link)?;
    }
    Ok(input)
}

/// The `.eth` names the seven-name `batch` receipt migrates, in fixture order.
pub fn batch_names() -> anyhow::Result<Vec<String>> {
    let eth = keccak256([[0_u8; 32], keccak256(b"eth").0].concat());
    Ok(fixture()?["names"]
        .as_array()
        .context("fixture names")?
        .iter()
        .filter(|name| name["receipt"] == "batch")
        .filter_map(|name| name["label"].as_str())
        .map(|label| {
            format!(
                "ens:{:#x}",
                keccak256([eth.0, keccak256(label.as_bytes()).0].concat())
            )
        })
        .collect())
}

/// The seven-name `batch` receipt with the first name's registry transfer sent to `STRANGER`
/// instead of the Graveyard, so that one name's cleanup is not proven and the other six are.
pub fn batch_with_one_unproven() -> anyhow::Result<BatchInput> {
    let mut input = input(&["batch"])?;
    let migration = migration_block(&input);
    let first_log = fixture()?["names"]
        .as_array()
        .context("fixture names")?
        .iter()
        .find(|name| name["receipt"] == "batch")
        .and_then(|name| name["first_log"].as_i64())
        .context("first batch name")?;
    let transfer = input
        .raw_logs
        .iter_mut()
        .find(|raw| raw.block_number == migration && raw.log_index == first_log + 2)
        .context("registry transfer")?;
    transfer.data[12..].copy_from_slice(STRANGER.as_slice());
    Ok(input)
}

/// Adds an ENSv1 subname of debut.eth, created by the current registry in the block before the
/// migration.
pub fn with_v1_subname(mut input: BatchInput) -> anyhow::Result<BatchInput> {
    let migration = migration_block(&input);
    let registry = migration_emitter(&input, 471);
    let log = registry::NewOwner {
        node: debut_node(),
        label: keccak256(b"sub"),
        owner: MANAGER,
    }
    .encode_log_data();
    push_log(&mut input, (migration - 1, 3, 0), &registry, log)?;
    Ok(input)
}

/// The ENSv1 registry of 2017, which the mainnet registry manifest admits as `registry_old`.
const REGISTRY_2017: &str = "0x314159265dd8dbb310642f98f50c066173c1259b";

/// debut.eth owned in the 2017 registry by its holder, who set a resolver there, with no record
/// of the name in the current registry before the migration. The migration's `setRecord` stores
/// the zero resolver over an empty record and emits no `NewResolver`.
pub fn resolver_only_in_2017_registry() -> anyhow::Result<BatchInput> {
    let mut input = input(&["debut"])?;
    let migration = migration_block(&input);
    let holder: Address = fixture()?["names"][0]["holder"]
        .as_str()
        .context("holder")?
        .parse()?;
    input
        .raw_logs
        .retain(|raw| raw.block_number != migration || raw.log_index != 473);
    let owner = registry::NewOwner {
        node: keccak256([[0_u8; 32], keccak256(b"eth").0].concat()),
        label: keccak256(LABEL.as_bytes()),
        owner: holder,
    }
    .encode_log_data();
    push_log(&mut input, (migration - 1, 1, 0), REGISTRY_2017, owner)?;
    let log = registry::NewResolver {
        node: debut_node(),
        resolver: Address::new([0x52; 20]),
    }
    .encode_log_data();
    push_log(&mut input, (migration - 1, 1, 1), REGISTRY_2017, log)?;
    Ok(input)
}
