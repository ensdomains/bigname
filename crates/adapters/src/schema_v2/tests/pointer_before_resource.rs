//! A registration whose pointer logs come before its `TokenResource`, as the 2026-12-07 Sepolia
//! registries emit it, under the checked-in Sepolia registry manifest. The pointers are restated
//! with the resource the marker links. The order earlier registries emit, mint and resource
//! first, restates nothing.
//! (upstream: .refs/ens_v2_sepolia_20261207/contracts/src/registry/PermissionedRegistry.sol:L500-L518 @ ens_v2_sepolia_20261207@2d1a5f27)
//! (upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L500-L513 @ ens_v2_sepolia_20261001@07e55a05)
//! (upstream: .refs/ens_v2_sepolia_20261207/contracts/src/registry/PermissionedRegistry.sol:L226-L239 @ ens_v2_sepolia_20261207@2d1a5f27)

use super::*;

const REGISTRY_MANIFEST: i64 = 7701;
const ETH_REGISTRY: &str = "0x8883ad83d864b980e4e59616064435a3e4e13da0";
const REGISTRAR: &str = "0xcb652d346b20cddeccae9083bcf4b3a0a7999e4c";
const OWNER: &str = "0x00000000000000000000000000000000000000a1";
const RESOLVER: &str = "0x00000000000000000000000000000000000000b1";
const OTHER_RESOLVER: &str = "0x00000000000000000000000000000000000000b2";
const SUBREGISTRY: &str = "0x00000000000000000000000000000000000000c1";
const LABEL: &str = "fresh";
const RESTATED: &str = "Changed:linked-restatement:";

fn sepolia_registry_manifest() -> ManifestInput {
    let repository = bigname_manifests::load_repository(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../manifests/sepolia"),
    )
    .unwrap();
    let manifest = &repository
        .manifests()
        .iter()
        .find(|loaded| loaded.manifest.source_family == "ens_v2_registry_l1")
        .unwrap()
        .manifest;
    ManifestInput {
        manifest_id: REGISTRY_MANIFEST,
        manifest_version: i64::try_from(manifest.manifest_version).unwrap(),
        namespace: manifest.namespace.clone(),
        source_family: "ens_v2_registry_l1".to_owned(),
        chain_id: CHAIN.to_owned(),
        deployment_label: manifest.deployment_epoch.clone(),
        normalizer_version: manifest.normalizer_version.clone(),
        payload_json: serde_json::to_string(manifest).unwrap(),
    }
}

fn input(
    raw_logs: Vec<RawLogInput>,
    blocks: std::ops::RangeInclusive<i64>,
    prior_events: Vec<PriorEventInput>,
) -> BatchInput {
    let rule = |edge_kind: &str| DiscoveryRuleInput {
        manifest_id: REGISTRY_MANIFEST,
        edge_kind: edge_kind.to_owned(),
        from_role: Some("registry".to_owned()),
        admission: "reachable_from_root".to_owned(),
    };
    BatchInput {
        chain_id: CHAIN.to_owned(),
        manifests: vec![sepolia_registry_manifest()],
        discovery_rules: vec![
            rule("subregistry"),
            rule("resolver"),
            rule("registry_announcement"),
        ],
        admissions: vec![AddressAdmissionInput {
            address: ETH_REGISTRY.to_owned(),
            contract_instance_id: crate::schema_v2::common::contract_id(CHAIN, ETH_REGISTRY),
            source_manifest_id: Some(REGISTRY_MANIFEST),
            role: Some("registry".to_owned()),
            discovery_edge_kind: None,
            discovery_from_contract_instance_id: None,
            discovery_observation_key: None,
            active_from_block: Some(0),
            active_to_block: None,
        }],
        prior_events,
        blocks: blocks
            .map(|number| RawBlockInput {
                chain_id: CHAIN.to_owned(),
                block_hash: format!("block-{number}"),
                block_number: number,
                block_timestamp: OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(number),
                canonicality_state: "canonical".to_owned(),
            })
            .collect(),
        raw_logs,
    }
}

/// The logs of one `register` call with an owner, in emission order.
#[derive(Clone, Copy)]
enum Order {
    /// The 2026-12-07 registry: pointers, `TokenResource`, the role grant, then the mint.
    PointersFirst,
    /// Earlier registries: the mint, `TokenResource`, the role grant, then the pointers.
    MintFirst,
}

struct Registration<'a> {
    block: i64,
    version: u32,
    expiry: u64,
    resolver: Option<&'a str>,
    subregistry: Option<&'a str>,
    order: Order,
}

fn register(registration: &Registration<'_>) -> Vec<RawLogInput> {
    let token = versioned_token(LABEL, registration.version);
    let owner: Address = OWNER.parse().unwrap();
    let sender: Address = REGISTRAR.parse().unwrap();
    let label = v2_registry::LabelRegistered {
        tokenId: token,
        labelHash: keccak256(LABEL.as_bytes()),
        label: LABEL.to_owned(),
        owner,
        expiry: registration.expiry,
        sender,
    }
    .encode_log_data();
    let mut pointers = Vec::new();
    if let Some(subregistry) = registration.subregistry {
        pointers.push(
            v2_registry::SubregistryUpdated {
                tokenId: token,
                subregistry: subregistry.parse().unwrap(),
                sender,
            }
            .encode_log_data(),
        );
    }
    if let Some(resolver) = registration.resolver {
        pointers.push(
            v2_registry::ResolverUpdated {
                tokenId: token,
                resolver: resolver.parse().unwrap(),
                sender,
            }
            .encode_log_data(),
        );
    }
    let linked = [
        v2_registry::TokenResource {
            tokenId: token,
            resource: token,
        }
        .encode_log_data(),
        v2_resolver::EACRolesChanged {
            resource: token,
            account: owner,
            oldRoleBitmap: U256::ZERO,
            newRoleBitmap: [20_usize, 24, 148, 152, 156]
                .into_iter()
                .fold(U256::ZERO, |bitmap, bit| bitmap | (U256::from(1) << bit)),
        }
        .encode_log_data(),
    ];
    let mint = v2_registry::TransferSingle {
        operator: sender,
        from: Address::ZERO,
        to: owner,
        id: token,
        value: U256::from(1),
    }
    .encode_log_data();
    let logs: Vec<_> = match registration.order {
        Order::PointersFirst => std::iter::once(label)
            .chain(pointers)
            .chain(linked)
            .chain(std::iter::once(mint))
            .collect(),
        Order::MintFirst => [label, mint]
            .into_iter()
            .chain(linked)
            .chain(pointers)
            .collect(),
    };
    logs.into_iter()
        .zip(0..)
        .map(|(log, index)| raw_at(log, registration.block, index, ETH_REGISTRY))
        .collect()
}

fn unregister(block: i64, version: u32) -> RawLogInput {
    raw_at(
        v2_registry::LabelUnregistered {
            tokenId: versioned_token(LABEL, version),
            sender: REGISTRAR.parse().unwrap(),
        }
        .encode_log_data(),
        block,
        0,
        ETH_REGISTRY,
    )
}

fn new_order(block: i64, version: u32, resolver: &str) -> Vec<RawLogInput> {
    register(&Registration {
        block,
        version,
        expiry: 1_000,
        resolver: Some(resolver),
        subregistry: Some(SUBREGISTRY),
        order: Order::PointersFirst,
    })
}

/// The resource the `TokenResource` log at `block` linked.
fn linked_resource(output: &BatchOutput, block: i64) -> Uuid {
    output
        .normalized_events
        .iter()
        .find(|event| {
            event.event_kind == "TokenResourceLinked" && event.block_number == Some(block)
        })
        .and_then(|event| event.resource_id)
        .expect("the registration links its resource")
}

fn restated<'a>(output: &'a BatchOutput, block: i64, event_kind: &str) -> Vec<&'a NormalizedEvent> {
    output
        .normalized_events
        .iter()
        .filter(|event| {
            event.event_kind == event_kind
                && event.block_number == Some(block)
                && event.event_identity.contains(RESTATED)
        })
        .collect()
}

fn registration_name(output: &BatchOutput) -> String {
    output
        .normalized_events
        .iter()
        .find(|event| event.event_kind == "RegistrationGranted")
        .and_then(|event| event.logical_name_id.clone())
        .expect("fresh.eth is named under the declared ETHRegistry")
}

/// Row (a): pointers set before the resource are restated with it, once each, on the name.
#[test]
fn pointers_before_the_resource_are_restated_with_it() -> anyhow::Result<()> {
    let output = interpret_test_batch(input(new_order(1, 0, RESOLVER), 1..=1, Vec::new()))?;
    let resource = linked_resource(&output, 1);
    let name = registration_name(&output);
    for (event_kind, field, target) in [
        ("ResolverChanged", "resolver", RESOLVER),
        ("SubregistryChanged", "subregistry", SUBREGISTRY),
    ] {
        let early = output
            .normalized_events
            .iter()
            .find(|event| {
                event.event_kind == event_kind && !event.event_identity.contains(RESTATED)
            })
            .expect("the pointer log writes its row");
        assert_eq!(
            early.resource_id, None,
            "{event_kind} came before the resource"
        );
        let rows = restated(&output, 1, event_kind);
        assert_eq!(rows.len(), 1, "{event_kind}: {rows:#?}");
        let row = rows[0];
        assert_eq!(row.resource_id, Some(resource));
        assert_eq!(row.logical_name_id.as_deref(), Some(name.as_str()));
        assert_eq!(row.after_state[field], target);
        assert_eq!(row.after_state["source_event"], "TokenResource");
        assert!(row.after_state.get("sender").is_none());
        assert_eq!(row.log_index, Some(3), "restated at the TokenResource log");
    }
    Ok(())
}

/// Row (b): the mint-first order restates nothing, and its `TokenResource` log writes the rows
/// it wrote before this change. The pointers carry the resource from their own logs.
#[test]
fn the_mint_first_order_restates_nothing() -> anyhow::Result<()> {
    let output = interpret_test_batch(input(
        register(&Registration {
            block: 1,
            version: 0,
            expiry: 1_000,
            resolver: Some(RESOLVER),
            subregistry: Some(SUBREGISTRY),
            order: Order::MintFirst,
        }),
        1..=1,
        Vec::new(),
    ))?;
    assert!(
        output
            .normalized_events
            .iter()
            .all(|event| !event.event_identity.contains(RESTATED))
    );
    let linked: Vec<_> = output
        .normalized_events
        .iter()
        .filter(|event| event.log_index == Some(2))
        .map(|event| event.event_kind.as_str())
        .collect();
    assert_eq!(
        linked,
        [
            "TokenResourceLinked",
            "SurfaceBound",
            "RegistrationGranted",
            "AuthorityTransferred",
            "ExpiryChanged"
        ]
    );
    let resource = linked_resource(&output, 1);
    for event_kind in ["ResolverChanged", "SubregistryChanged"] {
        let rows: Vec<_> = output
            .normalized_events
            .iter()
            .filter(|event| event.event_kind == event_kind)
            .collect();
        assert_eq!(rows.len(), 1, "{event_kind}: {rows:#?}");
        assert_eq!(rows[0].resource_id, Some(resource));
    }
    Ok(())
}

/// Row (c): an expired name registered again restates the new registration's pointer with the
/// new resource. The burn of the expired token comes first, as `_register` emits it.
#[test]
fn a_re_registration_restates_with_its_own_resource() -> anyhow::Result<()> {
    let owner: Address = OWNER.parse().unwrap();
    let mut logs = register(&Registration {
        block: 1,
        version: 0,
        expiry: 10,
        resolver: Some(RESOLVER),
        subregistry: None,
        order: Order::PointersFirst,
    });
    logs.push(raw_at(
        v2_registry::TransferSingle {
            operator: REGISTRAR.parse()?,
            from: owner,
            to: Address::ZERO,
            id: versioned_token(LABEL, 0),
            value: U256::from(1),
        }
        .encode_log_data(),
        20,
        0,
        ETH_REGISTRY,
    ));
    let again = register(&Registration {
        block: 20,
        version: 1,
        expiry: 1_000,
        resolver: Some(OTHER_RESOLVER),
        subregistry: None,
        order: Order::PointersFirst,
    });
    logs.extend(again.into_iter().map(|mut log| {
        log.log_index += 1;
        log
    }));
    let output = interpret_test_batch(input(logs, 1..=20, Vec::new()))?;
    let (first, second) = (linked_resource(&output, 1), linked_resource(&output, 20));
    assert_ne!(first, second);
    let rows = restated(&output, 20, "ResolverChanged");
    assert_eq!(rows.len(), 1, "{rows:#?}");
    assert_eq!(rows[0].resource_id, Some(second));
    assert_eq!(rows[0].after_state["resolver"], OTHER_RESOLVER);
    assert!(restated(&output, 20, "SubregistryChanged").is_empty());
    Ok(())
}

/// Row (d): an unregister clears the token's pointers on its resource, and a later registration
/// restates only the pointers it set itself. The cleared subregistry does not come back.
#[test]
fn a_registration_after_unregister_restates_only_its_own_pointers() -> anyhow::Result<()> {
    let mut logs = new_order(1, 0, RESOLVER);
    logs.push(unregister(2, 0));
    logs.extend(register(&Registration {
        block: 3,
        version: 1,
        expiry: 1_000,
        resolver: Some(OTHER_RESOLVER),
        subregistry: None,
        order: Order::PointersFirst,
    }));
    let output = interpret_test_batch(input(logs, 1..=3, Vec::new()))?;
    let first = linked_resource(&output, 1);
    for (event_kind, field) in [
        ("ResolverChanged", "resolver"),
        ("SubregistryChanged", "subregistry"),
    ] {
        let cleared: Vec<_> = output
            .normalized_events
            .iter()
            .filter(|event| {
                event.event_kind == event_kind
                    && event.block_number == Some(2)
                    && event.resource_id == Some(first)
            })
            .collect();
        assert!(!cleared.is_empty(), "{event_kind} is cleared on unregister");
        assert!(
            cleared
                .iter()
                .all(|event| event.after_state[field].is_null()),
            "{cleared:#?}"
        );
    }
    let rows = restated(&output, 3, "ResolverChanged");
    assert_eq!(rows.len(), 1, "{rows:#?}");
    assert_eq!(rows[0].resource_id, Some(linked_resource(&output, 3)));
    assert_eq!(rows[0].after_state["resolver"], OTHER_RESOLVER);
    assert!(restated(&output, 3, "SubregistryChanged").is_empty());
    Ok(())
}

/// The rows of `block` that a restore must reproduce, without the manifest-local ids.
fn block_rows(output: &BatchOutput, block: i64) -> Vec<serde_json::Value> {
    output
        .normalized_events
        .iter()
        .filter(|event| event.block_number == Some(block))
        .map(|event| {
            serde_json::json!({
                "identity": event.event_identity,
                "kind": event.event_kind,
                "name": event.logical_name_id,
                "resource": event.resource_id,
                "before": event.before_state,
                "after": event.after_state,
            })
        })
        .collect()
}

/// Row (e): state restored from the registration's rows, restatements included, interprets the
/// next block exactly as the live session does.
#[test]
fn a_restored_session_matches_the_live_one_after_a_restatement() -> anyhow::Result<()> {
    let registration = new_order(1, 0, RESOLVER);
    let later = vec![
        raw_at(
            v2_registry::ResolverUpdated {
                tokenId: versioned_token(LABEL, 0),
                resolver: OTHER_RESOLVER.parse()?,
                sender: REGISTRAR.parse()?,
            }
            .encode_log_data(),
            2,
            0,
            ETH_REGISTRY,
        ),
        unregister(3, 0),
    ];
    let live = interpret_test_batch(input(
        registration.iter().cloned().chain(later.clone()).collect(),
        1..=3,
        Vec::new(),
    ))?;
    let first = interpret_test_batch(input(registration, 1..=1, Vec::new()))?;
    let prior = first.normalized_events.iter().map(prior_event).collect();
    let restored = interpret_test_batch(input(later, 2..=3, prior))?;
    for block in [2, 3] {
        assert_eq!(
            block_rows(&restored, block),
            block_rows(&live, block),
            "block {block}"
        );
    }
    let replaced = restored
        .normalized_events
        .iter()
        .find(|event| event.event_kind == "ResolverChanged" && event.block_number == Some(2))
        .expect("the later resolver write");
    assert_eq!(replaced.resource_id, Some(linked_resource(&first, 1)));
    assert_eq!(replaced.before_state["resolver"], RESOLVER);
    Ok(())
}
