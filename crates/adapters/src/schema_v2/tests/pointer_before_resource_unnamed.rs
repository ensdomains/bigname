//! Pointer-first registrations of tokens with no normalized name. A label that does not
//! normalize gives a mounted token a shadow name only, and a registry nothing mounts gives its
//! tokens no name. In the mint-first order their pointer logs carry the resource either way,
//! because `TokenResource` comes before them. In the pointer-first order the pointer logs come
//! first, so the resource arrives only with a restatement at `TokenResource`.
//!
//! The comparator holds the invariant for every row: each resource-keyed row the mint-first
//! order emits is also emitted in the pointer-first order. A row is compared by kind, name,
//! resource and the pointer it sets, not by its log. The mint is the one resource-keyed row the
//! orders do not share the other way: in the pointer-first order it follows `TokenResource`, so
//! it carries the resource, and in the mint-first order it does not.
use std::collections::BTreeMap;

use super::*;

/// A registry no manifest declares. It announces itself at block 1, and only `mount` makes it
/// reachable, at `MOUNT`.
const CHILD: &str = "0x00000000000000000000000000000000000000c7";
/// A label `admitted_label` refuses, since it is not in normalized form. A token with it has a
/// shadow name only, under a mounted registry.
const UNNORMALIZED: &str = "Fresh";
const PARENT_LABEL: &str = "parent";
const MOUNT: i64 = 30;

#[derive(Clone, Copy, Debug)]
enum Token {
    /// `fresh` in the declared ETHRegistry.
    Named,
    /// `Fresh` in the declared ETHRegistry.
    Shadow,
    /// `fresh` in `CHILD`: no name until `CHILD` is mounted, then `fresh.parent.eth`.
    NamelessThenNamed,
    /// `Fresh` in `CHILD`: no name until `CHILD` is mounted, then a shadow name.
    NamelessThenShadow,
}

impl Token {
    fn registry(self) -> &'static str {
        match self {
            Self::Named | Self::Shadow => ETH_REGISTRY,
            Self::NamelessThenNamed | Self::NamelessThenShadow => CHILD,
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Named | Self::NamelessThenNamed => LABEL,
            Self::Shadow | Self::NamelessThenShadow => UNNORMALIZED,
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Route {
    /// A registration at block 2.
    Plain,
    /// A reservation at block 2, then the registration at block 3.
    Reserved,
    /// A registration at block 2 that expires at block 10, then the burn of its token and a
    /// registration of the next version at block 20.
    Reregistered,
}

/// The logs of one `register` call with an owner for version `version` of `token`, from log
/// `first`. `LabelRegistered` comes first in both orders.
fn registration(
    token: Token,
    version: u32,
    (block, first): (i64, i64),
    expiry: u64,
    order: Order,
) -> Vec<RawLogInput> {
    let label = token.label();
    let token_id = versioned_token(label, version);
    let owner: Address = OWNER.parse().unwrap();
    let sender: Address = REGISTRAR.parse().unwrap();
    let registered = v2_registry::LabelRegistered {
        tokenId: token_id,
        labelHash: keccak256(label.as_bytes()),
        label: label.to_owned(),
        owner,
        expiry,
        sender,
    }
    .encode_log_data();
    let pointers = [
        v2_registry::SubregistryUpdated {
            tokenId: token_id,
            subregistry: SUBREGISTRY.parse().unwrap(),
            sender,
        }
        .encode_log_data(),
        v2_registry::ResolverUpdated {
            tokenId: token_id,
            resolver: RESOLVER.parse().unwrap(),
            sender,
        }
        .encode_log_data(),
    ];
    let link = v2_registry::TokenResource {
        tokenId: token_id,
        resource: token_id,
    }
    .encode_log_data();
    let mint = v2_registry::TransferSingle {
        operator: sender,
        from: Address::ZERO,
        to: owner,
        id: token_id,
        value: U256::from(1),
    }
    .encode_log_data();
    let logs: Vec<_> = match order {
        Order::PointersFirst => std::iter::once(registered)
            .chain(pointers)
            .chain([link, mint])
            .collect(),
        Order::MintFirst => [registered, mint, link]
            .into_iter()
            .chain(pointers)
            .collect(),
    };
    logs.into_iter()
        .zip(first..)
        .map(|(log, index)| raw_at(log, block, index, token.registry()))
        .collect()
}

/// `parent.eth` registered in the ETHRegistry at `MOUNT`, with its subregistry set to `CHILD`.
fn mount() -> Vec<RawLogInput> {
    let token_id = versioned_token(PARENT_LABEL, 0);
    let owner: Address = OWNER.parse().unwrap();
    let sender: Address = REGISTRAR.parse().unwrap();
    [
        v2_registry::LabelRegistered {
            tokenId: token_id,
            labelHash: keccak256(PARENT_LABEL.as_bytes()),
            label: PARENT_LABEL.to_owned(),
            owner,
            expiry: 1_000,
            sender,
        }
        .encode_log_data(),
        v2_registry::TokenResource {
            tokenId: token_id,
            resource: token_id,
        }
        .encode_log_data(),
        v2_registry::SubregistryUpdated {
            tokenId: token_id,
            subregistry: CHILD.parse().unwrap(),
            sender,
        }
        .encode_log_data(),
    ]
    .into_iter()
    .zip(0..)
    .map(|(log, index)| raw_at(log, MOUNT, index, ETH_REGISTRY))
    .collect()
}

fn logs(token: Token, route: Route, order: Order, mounted: bool) -> Vec<RawLogInput> {
    let mut logs = vec![raw_at(RegistryCreated {}.encode_log_data(), 1, 0, CHILD)];
    match route {
        Route::Plain => logs.extend(registration(token, 0, (2, 0), 1_000, order)),
        Route::Reserved => {
            logs.push(raw_at(
                v2_registry::LabelReserved {
                    tokenId: versioned_token(token.label(), 0),
                    labelHash: keccak256(token.label().as_bytes()),
                    label: token.label().to_owned(),
                    expiry: 1_000,
                    sender: REGISTRAR.parse().unwrap(),
                }
                .encode_log_data(),
                2,
                0,
                token.registry(),
            ));
            logs.extend(registration(token, 0, (3, 0), 1_000, order));
        }
        Route::Reregistered => {
            logs.extend(registration(token, 0, (2, 0), 10, order));
            logs.push(raw_at(
                v2_registry::TransferSingle {
                    operator: REGISTRAR.parse().unwrap(),
                    from: OWNER.parse().unwrap(),
                    to: Address::ZERO,
                    id: versioned_token(token.label(), 0),
                    value: U256::from(1),
                }
                .encode_log_data(),
                20,
                0,
                token.registry(),
            ));
            logs.extend(registration(token, 1, (20, 1), 1_000, order));
        }
    }
    if mounted {
        logs.extend(mount());
    }
    logs
}

fn interpret(
    token: Token,
    route: Route,
    order: Order,
    mounted: bool,
) -> anyhow::Result<BatchOutput> {
    interpret_test_batch(input(
        logs(token, route, order, mounted),
        1..=MOUNT,
        Vec::new(),
    ))
}

/// Each resource-keyed row by kind, name, resource and the pointer it sets, with its count.
fn resource_keyed(output: &BatchOutput) -> BTreeMap<String, usize> {
    let mut rows = BTreeMap::new();
    for event in &output.normalized_events {
        let Some(resource) = event.resource_id else {
            continue;
        };
        let target = match event.event_kind.as_str() {
            "ResolverChanged" => event.after_state["resolver"].to_string(),
            "SubregistryChanged" => event.after_state["subregistry"].to_string(),
            _ => String::new(),
        };
        let key = format!(
            "{} name={:?} resource={resource} target={target}",
            event.event_kind, event.logical_name_id
        );
        *rows.entry(key).or_default() += 1;
    }
    rows
}

/// The resource-keyed rows the mint-first order emits more often than the pointer-first order.
fn missing_from_the_pointer_first_order(
    token: Token,
    route: Route,
    mounted: bool,
) -> anyhow::Result<Vec<String>> {
    let pointer_first = resource_keyed(&interpret(token, route, Order::PointersFirst, mounted)?);
    let mint_first = resource_keyed(&interpret(token, route, Order::MintFirst, mounted)?);
    Ok(mint_first
        .into_iter()
        .filter(|(key, count)| pointer_first.get(key).copied().unwrap_or(0) < *count)
        .map(|(key, count)| format!("{key} x{count}"))
        .collect())
}

/// Every row: each resource-keyed row of the mint-first order is in the pointer-first order,
/// before `CHILD` is mounted and with the mount at `MOUNT`.
macro_rules! rows {
    ($($test:ident: $token:expr, $route:expr;)*) => {$(
        #[test]
        fn $test() -> anyhow::Result<()> {
            for mounted in [false, true] {
                let missing = missing_from_the_pointer_first_order($token, $route, mounted)?;
                assert!(missing.is_empty(), "mounted {mounted}: {missing:#?}");
            }
            Ok(())
        }
    )*};
}

rows! {
    a_named_registration_keeps_every_mint_first_row: Token::Named, Route::Plain;
    a_named_reservation_keeps_every_mint_first_row: Token::Named, Route::Reserved;
    a_named_re_registration_keeps_every_mint_first_row: Token::Named, Route::Reregistered;
    a_shadow_named_registration_keeps_every_mint_first_row: Token::Shadow, Route::Plain;
    a_shadow_named_reservation_keeps_every_mint_first_row: Token::Shadow, Route::Reserved;
    a_shadow_named_re_registration_keeps_every_mint_first_row: Token::Shadow, Route::Reregistered;
    a_nameless_registration_keeps_every_mint_first_row: Token::NamelessThenNamed, Route::Plain;
    a_nameless_reservation_keeps_every_mint_first_row: Token::NamelessThenNamed, Route::Reserved;
    a_nameless_re_registration_keeps_every_mint_first_row:
        Token::NamelessThenNamed, Route::Reregistered;
    a_nameless_unnormalized_registration_keeps_every_mint_first_row:
        Token::NamelessThenShadow, Route::Plain;
    a_nameless_unnormalized_reservation_keeps_every_mint_first_row:
        Token::NamelessThenShadow, Route::Reserved;
    a_nameless_unnormalized_re_registration_keeps_every_mint_first_row:
        Token::NamelessThenShadow, Route::Reregistered;
}

/// The pointer rows of `block` that are not restatements, by kind.
fn pointer_log_row<'a>(
    output: &'a BatchOutput,
    block: i64,
    event_kind: &str,
) -> &'a NormalizedEvent {
    output
        .normalized_events
        .iter()
        .find(|event| {
            event.event_kind == event_kind
                && event.block_number == Some(block)
                && !event.event_identity.contains(RESTATED)
        })
        .expect("the pointer log writes its row")
}

/// A shadow-named and a nameless token restate each pointer once at `TokenResource` (log 3),
/// with the resource and the name the pointer log's own row has: the shadow name, or none.
#[test]
fn an_unnamed_token_restates_each_pointer_with_the_pointer_logs_name() -> anyhow::Result<()> {
    for token in [Token::Shadow, Token::NamelessThenNamed] {
        let output = interpret(token, Route::Plain, Order::PointersFirst, false)?;
        let resource = linked_resource(&output, 2);
        for (event_kind, field, target) in [
            ("ResolverChanged", "resolver", RESOLVER),
            ("SubregistryChanged", "subregistry", SUBREGISTRY),
        ] {
            let early = pointer_log_row(&output, 2, event_kind);
            assert_eq!(early.resource_id, None, "{token:?} {event_kind}");
            match token {
                Token::Shadow => assert!(early.logical_name_id.is_some(), "{token:?}"),
                _ => assert_eq!(early.logical_name_id, None, "{token:?}"),
            }
            let rows = restated(&output, 2, event_kind);
            assert_eq!(rows.len(), 1, "{token:?} {event_kind}: {rows:#?}");
            assert_eq!(rows[0].resource_id, Some(resource), "{token:?}");
            assert_eq!(rows[0].logical_name_id, early.logical_name_id, "{token:?}");
            assert_eq!(rows[0].after_state[field], target, "{token:?}");
            assert_eq!(rows[0].log_index, Some(3), "{token:?}");
        }
    }
    Ok(())
}

/// A later mount names the token and restates its pointers once more, with the name, at the
/// mount log. It adds no second restatement at `TokenResource`.
#[test]
fn a_later_mount_names_the_restated_pointers_once() -> anyhow::Result<()> {
    let output = interpret(
        Token::NamelessThenNamed,
        Route::Plain,
        Order::PointersFirst,
        true,
    )?;
    let resource = linked_resource(&output, 2);
    for event_kind in ["ResolverChanged", "SubregistryChanged"] {
        let restatements: Vec<_> = output
            .normalized_events
            .iter()
            .filter(|event| {
                event.event_kind == event_kind && event.event_identity.contains(RESTATED)
            })
            .collect();
        assert_eq!(restatements.len(), 1, "{event_kind}: {restatements:#?}");
        assert_eq!(restatements[0].block_number, Some(2));
        let mounted: Vec<_> = output
            .normalized_events
            .iter()
            .filter(|event| {
                event.event_kind == event_kind
                    && event.block_number == Some(MOUNT)
                    && event.resource_id == Some(resource)
            })
            .collect();
        assert_eq!(mounted.len(), 1, "{event_kind}: {mounted:#?}");
        assert!(mounted[0].logical_name_id.is_some(), "{mounted:#?}");
        assert!(
            mounted[0].event_identity.contains(":topology:"),
            "{mounted:#?}"
        );
    }
    Ok(())
}

/// A shadow-named token in a mounted registry gets no later transition: after its block no
/// row names its resource.
#[test]
fn a_shadow_named_token_in_a_mounted_registry_has_no_later_rows() -> anyhow::Result<()> {
    for order in [Order::PointersFirst, Order::MintFirst] {
        let output = interpret(Token::Shadow, Route::Plain, order, true)?;
        let resource = linked_resource(&output, 2);
        let later: Vec<_> = output
            .normalized_events
            .iter()
            .filter(|event| event.resource_id == Some(resource) && event.block_number > Some(2))
            .collect();
        assert!(later.is_empty(), "{later:#?}");
    }
    Ok(())
}

/// The admission `CHILD`'s announcement at block 1 leaves for a later batch.
fn announced_child() -> AddressAdmissionInput {
    let instance = crate::schema_v2::common::contract_id(CHAIN, CHILD);
    AddressAdmissionInput {
        address: CHILD.to_owned(),
        contract_instance_id: instance,
        source_manifest_id: Some(REGISTRY_MANIFEST),
        role: None,
        discovery_edge_kind: Some("registry_announcement".to_owned()),
        discovery_from_contract_instance_id: Some(instance),
        discovery_observation_key: Some(format!("registry-announcement:{CHILD}")),
        active_from_block: Some(1),
        active_to_block: None,
    }
}

/// State restored from an unnamed token's rows, its restatements included, interprets the next
/// blocks exactly as the live session does.
#[test]
fn a_restored_session_matches_the_live_one_for_an_unnamed_token() -> anyhow::Result<()> {
    for token in [Token::Shadow, Token::NamelessThenNamed] {
        let registration = logs(token, Route::Plain, Order::PointersFirst, false);
        let token_id = versioned_token(token.label(), 0);
        let later = vec![
            raw_at(
                v2_registry::ResolverUpdated {
                    tokenId: token_id,
                    resolver: OTHER_RESOLVER.parse()?,
                    sender: REGISTRAR.parse()?,
                }
                .encode_log_data(),
                3,
                0,
                token.registry(),
            ),
            raw_at(
                v2_registry::LabelUnregistered {
                    tokenId: token_id,
                    sender: REGISTRAR.parse()?,
                }
                .encode_log_data(),
                4,
                0,
                token.registry(),
            ),
        ];
        let live = interpret_test_batch(input(
            registration.iter().cloned().chain(later.clone()).collect(),
            1..=4,
            Vec::new(),
        ))?;
        let first = interpret_test_batch(input(registration, 1..=2, Vec::new()))?;
        let prior = first.normalized_events.iter().map(prior_event).collect();
        let mut later_input = input(later, 3..=4, prior);
        later_input.admissions.push(announced_child());
        let restored = interpret_test_batch(later_input)?;
        for block in [3, 4] {
            assert_eq!(
                block_rows(&restored, block),
                block_rows(&live, block),
                "{token:?} block {block}"
            );
        }
        let replaced = restored
            .normalized_events
            .iter()
            .find(|event| event.event_kind == "ResolverChanged" && event.block_number == Some(3))
            .expect("the later resolver write");
        assert_eq!(replaced.resource_id, Some(linked_resource(&first, 2)));
        assert_eq!(replaced.before_state["resolver"], RESOLVER);
    }
    Ok(())
}

/// The mint follows `TokenResource` in the pointer-first order, so its transfer carries the
/// resource. In the mint-first order it comes before the link and carries none. Both stay so.
#[test]
fn the_mint_carries_the_resource_only_in_the_pointer_first_order() -> anyhow::Result<()> {
    for (order, mint_log, carries) in [
        (Order::PointersFirst, 4, true),
        (Order::MintFirst, 1, false),
    ] {
        let output = interpret(Token::Named, Route::Plain, order, false)?;
        let resource = linked_resource(&output, 2);
        let mints: Vec<_> = output
            .normalized_events
            .iter()
            .filter(|event| {
                event.event_kind == "TokenControlTransferred" && event.block_number == Some(2)
            })
            .collect();
        assert_eq!(mints.len(), 1, "{mints:#?}");
        assert_eq!(mints[0].log_index, Some(mint_log));
        assert_eq!(
            mints[0].resource_id,
            carries.then_some(resource),
            "{mints:#?}"
        );
    }
    Ok(())
}
