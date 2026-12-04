//! The NameWrapper reads a name with its own byte library, where a zero length byte is a label
//! of length zero whose label hash is `bytes32(0)`. Only the last byte ends the name. `wrap()`
//! accepts such a label first (`00 05alice 03eth 00`), and `setSubnodeOwner` prepends labels to
//! the stored name, so a subname carries the empty label in the middle
//! (`05child 00 05alice 03eth 00`). No label text hashes to `bytes32(0)`, so such a node has no
//! text name: it is identified by its label-hash path, as a registry `NewOwner` with a zero
//! label is.
//! (upstream: .refs/ens_v1/contracts/utils/BytesUtils_LEGACY.sol:L35-L47 @ ens_v1@91c966f)
//! (upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L347-L377 @ ens_v1@91c966f)
//! (upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L865-L876 @ ens_v1@91c966f)
//!
//! `Z` is `00 05alice 03eth 00`, node `N0 = keccak(alice.eth ‖ 0)`. `ZC` is
//! `05child 00 05alice 03eth 00`, node `N1 = keccak(N0 ‖ keccak("child"))`.
//!
//! | row | input | path | expected | test |
//! |---|---|---|---|---|
//! | A | `Z` | lookahead | the root, `eth`, `alice.eth` and `N0` | `empty_first_label_requests_every_parent_by_the_wrapper_hash` |
//! | A-live | registry path, then `Z` | live | wrapped `N0`, path-only surface, path on the wrap's token event, no empty-label preimage | `empty_first_label_wrap_is_named_by_its_label_hash_path` |
//! | A-nopath | `Z` alone | live | the path comes from the name bytes | `empty_first_label_wrap_without_registry_history_carries_its_path` |
//! | A-mint | same-transaction mint, then `Z` | mint pairing | the mint consumes the completion | `empty_first_label_wrap_pairs_with_its_mint` |
//! | B | `00 00` | both | one empty label under the root | `only_label_empty_is_one_zero_label_under_the_root` |
//! | C | `ZC` | lookahead | the root, `eth`, `alice.eth`, `N0` and `N1` | `empty_middle_label_requests_every_parent_by_the_wrapper_hash` |
//! | C-live | `Z`, the registry write, `ZC` | live | `N1` by path, `child` a preimage | `subname_under_an_empty_label_is_named_by_its_label_hash_path` |
//! | D | `03sub` + `ZC` | both | one more label | `sub_subname_under_an_empty_label_requests_and_names_every_level` |
//! | E | `ExpiryExtended`, `FusesSet` on `N0` | live | applied to the wrapped name | `node_keyed_wrapper_events_apply_to_an_empty_label_wrap` |
//! | E2 | `ZC` wrapped again after its expiry | live | the same path both times | `rewrap_of_an_expired_subname_keeps_its_path` |
//! | U | unwrap, then `Z` again | live | the same path both times, the wrapper holds it again | `unwrap_and_rewrap_of_an_empty_label_keep_its_path` |
//! | R | `Z`, a restart, then the registry write and `ZC` | restore | the restored session gives the live output | `restart_after_an_empty_label_wrap_restores_its_path` |
//! | R-transfer | `Z`, a transfer, a restart, then a transfer back and `ZC` | restore | as R | `restart_after_a_wrap_and_a_transfer_matches_live` |
//! | R-rewrap | `Z`, unwrap, `Z` again, a restart, then fuses and `ZC` | restore | as R | `restart_after_an_unwrap_and_rewrap_matches_live` |
//! | R-expiry | `ZC` until its expiry, a transfer of `N0`, `ZC` again, a restart, then an extension and subnames under `N1` and `N0` | restore | as R | `restart_after_an_expired_subname_is_recreated_matches_live` |
//! | RU | `Z`, a restart, then the registry write and the unwrap | restore | as R, and the name returns to the registry | `restart_then_unwrap_returns_the_name_to_the_registry` |
//! | SW | `05Alice 03eth 00` after the registry named the node | live | a shadow name with no binding and no closure, as before | `shadow_wrap_after_a_registry_write_stays_unbound` |
//! | PR | `01ff 00 05alice 03eth 00` | live | named by path and bound, the `ff` label a refused preimage | `refused_label_beside_an_empty_label_is_still_named_by_path` |
//! | TE | `01x 00 00`, `x` under the root owner's `00 00` | both | the root, `keccak(0 ‖ 0)` and the node, path `[keccak(x), 0x0]` | `trailing_empty_label_is_read_as_the_wrapper_reads_it` |
//! | F | empty bytes | both | refused, as before | `empty_name_bytes_stay_refused` |
//! | G | `00` | both | refused as root-only, as before | `root_only_name_stays_refused` |
//! | H | truncated label | lookahead | refused, as before | `wrapped_name_with_a_truncated_label_fails_collection_as_before` (`lookahead_name_cap.rs`) |
//! | I | no terminator | both | refused | `unterminated_name_stays_refused` |
//! | J | a byte after the terminator | both | refused | `byte_after_the_terminator_stays_refused` |
//! | K | `00 00 05alice 03eth 00` | both | decoded, and refused when the node differs | `two_empty_labels_hash_to_their_node`, `name_that_does_not_hash_to_its_node_is_refused` |
//! | L | 1,000 labels with one empty, and a 255-byte label | lookahead | every parent, under 5 s | `long_name_with_an_empty_label_collects_in_linear_time` |
//! | L1 | registry `NewOwner` with a zero label | live | path-only surface, as before | `registry_zero_label_keeps_its_path_identity` |
//! | M | `05alice 03eth 00`, `05Alice 03eth 00` | live | a text name and a shadow name, as before | `names_without_an_empty_label_keep_their_text_route` |
//! | T3 | `a..eth` as text | live | shadow name hashed with `keccak256("")`, as before | `dotted_name_at_or_below_the_label_cap_is_a_shadow_name_with_every_parent_requested` (`lookahead_name_cap.rs`) |
//! | T4 | `Z` in ENSv2 resolver `Linked` and `NamedResource` | both | no name observed, as before | `resolver_names_with_an_empty_label_stay_unobserved` |
//! | T1 | every byte string up to 6 bytes over `00 01 02 61`, and the shapes above | unit | without a zero length byte before the last byte, both decoders give the same labels or both refuse | `wrapper_decoder_agrees_with_the_dns_decoder_without_an_empty_label` |
//! | T2 | the root, `eth`, `foo.eth`, `Z`, `ZC`, `00 00` | unit | the EIP-137 values, and `keccak(parent ‖ 0)` for the empty label. Text names keep `keccak256("")` | `wrapper_namehash_matches_the_contract` |
use std::time::{Duration, Instant};

use super::*;
use crate::schema_v2::common::{
    decode_dns_labels, decode_wrapper_name, namehash_raw, namehash_wire, wire_child_namehash,
    wire_labelhash,
};
use crate::schema_v2::seam::{
    NAME_IDENTITY_OBSERVED_KEY, SURFACE_BOUND_EVENT_KIND, SURFACE_UNBOUND_EVENT_KIND,
    fold_prior_events,
};

mod events {
    alloy_sol_types::sol! {
        event TransferSingle(address indexed operator, address indexed from, address indexed to, uint256 id, uint256 value);
        event Linked(uint256 indexed recordId, bytes32 indexed node, bytes name);
    }
}

const REGISTRY_MANIFEST: i64 = 3_801;
const WRAPPER_MANIFEST: i64 = 3_802;
const V2_RESOLVER_MANIFEST: i64 = 3_803;
const REGISTRY: &str = "0x0000000000000000000000000000000000000e01";
const WRAPPER: &str = "0x0000000000000000000000000000000000000e02";
const OWNER: &str = "0x0000000000000000000000000000000000000e03";
const OTHER: &str = "0x0000000000000000000000000000000000000e04";
const UNDECLARED: &str = "0x0000000000000000000000000000000000000099";

const ZERO_FIRST: &[u8] = b"\x00\x05alice\x03eth\x00";
const ZERO_MIDDLE: &[u8] = b"\x05child\x00\x05alice\x03eth\x00";

const REGISTRY_EVENTS: &[&str] = &[
    "SubregistryChanged",
    "AuthorityTransferred",
    "PermissionChanged",
    "SurfaceBound",
    "SurfaceUnbound",
    "AuthorityEpochChanged",
    "ResolverChanged",
];
const WRAP_EVENTS: &[&str] = &[
    "TokenControlTransferred",
    "ExpiryChanged",
    "PermissionScopeChanged",
    "PermissionChanged",
    "SurfaceUnbound",
    "SurfaceBound",
    "AuthorityEpochChanged",
    "ResolverChanged",
    "PreimageObserved",
];

fn registry() -> ManifestInput {
    manifest_with_events(
        REGISTRY_MANIFEST,
        "ens",
        "ens_v1_registry_l1",
        &[
            (
                "NewOwner",
                "event NewOwner(bytes32 indexed node, bytes32 indexed label, address owner)",
                &["registry"],
                REGISTRY_EVENTS,
            ),
            (
                "Transfer",
                "event Transfer(bytes32 indexed node, address owner)",
                &["registry"],
                REGISTRY_EVENTS,
            ),
        ],
    )
}

/// The events and normalized kinds the mainnet NameWrapper manifest declares.
fn wrapper() -> ManifestInput {
    manifest_with_events(
        WRAPPER_MANIFEST,
        "ens",
        "ens_v1_wrapper_l1",
        &[
            (
                "NameWrapped",
                "event NameWrapped(bytes32 indexed node, bytes name, address owner, uint32 fuses, uint64 expiry)",
                &["name_wrapper"],
                WRAP_EVENTS,
            ),
            (
                "NameUnwrapped",
                "event NameUnwrapped(bytes32 indexed node, address owner)",
                &["name_wrapper"],
                &[
                    "SurfaceUnbound",
                    "SurfaceBound",
                    "AuthorityEpochChanged",
                    "ResolverChanged",
                    "PermissionChanged",
                ],
            ),
            (
                "FusesSet",
                "event FusesSet(bytes32 indexed node, uint32 fuses)",
                &["name_wrapper"],
                &["PermissionScopeChanged"],
            ),
            (
                "ExpiryExtended",
                "event ExpiryExtended(bytes32 indexed node, uint64 expiry)",
                &["name_wrapper"],
                &["ExpiryChanged"],
            ),
            (
                "TransferSingle",
                "event TransferSingle(address indexed operator, address indexed from, address indexed to, uint256 id, uint256 value)",
                &["name_wrapper"],
                WRAP_EVENTS,
            ),
        ],
    )
}

fn declared(manifest_id: i64, role: &str, address: &str) -> AddressAdmissionInput {
    let mut row = admission(manifest_id, role);
    row.address = address.to_owned();
    row
}

/// `logs` under the declared registry and NameWrapper.
fn batch(logs: Vec<RawLogInput>) -> BatchInput {
    input(
        vec![registry(), wrapper()],
        vec![
            declared(REGISTRY_MANIFEST, "registry", REGISTRY),
            declared(WRAPPER_MANIFEST, "name_wrapper", WRAPPER),
        ],
        logs,
    )
}

fn address(value: &str) -> Address {
    value.parse().expect("address")
}

fn new_owner(parent: B256, labelhash: B256, owner: &str, block: i64, index: i64) -> RawLogInput {
    raw_at(
        v1_registry::NewOwner {
            node: parent,
            label: labelhash,
            owner: address(owner),
        }
        .encode_log_data(),
        block,
        index,
        REGISTRY,
    )
}

fn registry_transfer(node: B256, owner: &str, block: i64, index: i64) -> RawLogInput {
    raw_at(
        v1_registry::Transfer {
            node,
            owner: address(owner),
        }
        .encode_log_data(),
        block,
        index,
        REGISTRY,
    )
}

fn wrap_until(node: B256, name: &[u8], expiry: u64, block: i64, index: i64) -> RawLogInput {
    raw_at(
        NameWrapped {
            node,
            name: name.to_vec().into(),
            owner: address(OWNER),
            fuses: 0,
            expiry,
        }
        .encode_log_data(),
        block,
        index,
        WRAPPER,
    )
}

/// The declared NameWrapper's `NameWrapped` for `node` with the name bytes `name`.
fn wrapped(node: B256, name: &[u8], block: i64, index: i64) -> RawLogInput {
    wrap_until(node, name, 2_000_000, block, index)
}

/// The ERC-1155 mint `_wrap` emits before its `NameWrapped`.
fn minted(node: B256, block: i64, index: i64) -> RawLogInput {
    raw_at(
        events::TransferSingle {
            operator: address(OWNER),
            from: Address::ZERO,
            to: address(OWNER),
            id: U256::from_be_bytes(node.0),
            value: U256::from(1),
        }
        .encode_log_data(),
        block,
        index,
        WRAPPER,
    )
}

fn unwrapped(node: B256, block: i64, index: i64) -> RawLogInput {
    raw_at(
        NameUnwrapped {
            node,
            owner: address(OWNER),
        }
        .encode_log_data(),
        block,
        index,
        WRAPPER,
    )
}

/// A plain ERC-1155 transfer of the wrapped `node`.
fn transferred(node: B256, from: &str, to: &str, block: i64, index: i64) -> RawLogInput {
    raw_at(
        events::TransferSingle {
            operator: address(from),
            from: address(from),
            to: address(to),
            id: U256::from_be_bytes(node.0),
            value: U256::from(1),
        }
        .encode_log_data(),
        block,
        index,
        WRAPPER,
    )
}

fn fuses_set(node: B256, fuses: u32, block: i64, index: i64) -> RawLogInput {
    raw_at(
        FusesSet { node, fuses }.encode_log_data(),
        block,
        index,
        WRAPPER,
    )
}

fn expiry_extended(node: B256, expiry: u64, block: i64, index: i64) -> RawLogInput {
    raw_at(
        ExpiryExtended { node, expiry }.encode_log_data(),
        block,
        index,
        WRAPPER,
    )
}

/// `_makeNode(parent, labelhash)`.
fn under(parent: B256, labelhash: B256) -> B256 {
    keccak256([parent.as_slice(), labelhash.as_slice()].concat())
}

fn eth() -> B256 {
    under(B256::ZERO, keccak256(b"eth"))
}

fn alice() -> B256 {
    under(eth(), keccak256(b"alice"))
}

/// The node `wrap()` gives `ZERO_FIRST`: its first label hashes to `bytes32(0)`.
fn n0() -> B256 {
    under(alice(), B256::ZERO)
}

fn n1() -> B256 {
    under(n0(), keccak256(b"child"))
}

/// Label hashes leaf first, as `name_surfaces.labelhashes` stores them.
fn n0_path() -> Vec<B256> {
    vec![B256::ZERO, keccak256(b"alice"), keccak256(b"eth")]
}

fn n1_path() -> Vec<B256> {
    vec![
        keccak256(b"child"),
        B256::ZERO,
        keccak256(b"alice"),
        keccak256(b"eth"),
    ]
}

fn words(path: &[B256]) -> Vec<String> {
    path.iter().map(|word| format!("{word:#x}")).collect()
}

fn id(node: B256) -> String {
    format!("ens:{node:#x}")
}

fn dns(labels: &[&[u8]]) -> Vec<u8> {
    let mut encoded = Vec::new();
    for label in labels {
        encoded.push(u8::try_from(label.len()).expect("a DNS label is at most 255 bytes"));
        encoded.extend_from_slice(label);
    }
    encoded.push(0);
    encoded
}

fn collect(input: &BatchInput) -> anyhow::Result<V1BatchDependencies> {
    collect_v1_batch_dependencies(input, &input.manifests)
}

fn requests(nodes: impl IntoIterator<Item = B256>) -> BTreeSet<V1NodeRequest> {
    nodes
        .into_iter()
        .map(|node| V1NodeRequest {
            namespace: "ens".to_owned(),
            node: format!("{node:#x}"),
        })
        .collect()
}

/// Every surface row of `node` names it by `path` alone and is active.
fn assert_path_only(output: &BatchOutput, node: B256, path: &[B256]) {
    let rows = output
        .name_surfaces
        .iter()
        .filter(|row| row.logical_name_id == id(node))
        .collect::<Vec<_>>();
    assert!(!rows.is_empty(), "no surface for {node:#x}");
    for row in rows {
        assert!(row.raw.is_none(), "{row:?}");
        assert_eq!(row.labelhashes, words(path), "{node:#x}");
        assert_eq!(row.visibility_state, "active", "{node:#x}");
    }
}

/// The wrap's token events of `node` that carry its label-hash path.
fn path_events(output: &BatchOutput, node: B256) -> Vec<&NormalizedEvent> {
    output
        .normalized_events
        .iter()
        .filter(|event| {
            event.event_kind == "TokenControlTransferred"
                && event.logical_name_id.as_deref() == Some(id(node).as_str())
                && event.after_state[NAME_IDENTITY_OBSERVED_KEY] == true
        })
        .collect()
}

/// The wrap's token event carries `path` under the identity flag, so a restore and a redo find
/// it, and keeps the adapter's wrapper scope.
fn assert_wrap_carries_path(output: &BatchOutput, node: B256, path: &[B256]) {
    let events = path_events(output, node);
    assert!(!events.is_empty(), "no wrap of {node:#x} carries its path");
    for event in events {
        assert_eq!(event.after_state["labelhashes"], json!(words(path)));
        assert_eq!(event.after_state["surface_known"], true);
        assert_eq!(event.after_state["authority_kind"], "wrapper");
        assert_wrapper_scope(event, node);
    }
}

/// The `kind` events (`SurfaceBound` or `SurfaceUnbound`) of `node` whose authority kind is
/// `authority`.
fn surface_events<'a>(
    output: &'a BatchOutput,
    node: B256,
    kind: &str,
    authority: &str,
) -> Vec<&'a NormalizedEvent> {
    output
        .normalized_events
        .iter()
        .filter(|event| {
            event.event_kind == kind
                && event.logical_name_id.as_deref() == Some(id(node).as_str())
                && event.after_state["authority_kind"] == authority
        })
        .collect()
}

/// Every wrap of `node` that carries its path binds the node to the wrap's resource: a
/// `surface_bindings` row and a wrapper `SurfaceBound` on that resource.
fn assert_wraps_bound(output: &BatchOutput, node: B256) {
    let wraps = path_events(output, node);
    assert!(!wraps.is_empty(), "no wrap of {node:#x} carries its path");
    let bound = surface_events(output, node, SURFACE_BOUND_EVENT_KIND, "wrapper");
    for wrap in wraps {
        let resource = wrap.resource_id.expect("the wrap's resource");
        assert!(
            output
                .surface_bindings
                .iter()
                .any(|binding| binding.logical_name_id == id(node)
                    && binding.resource_id == resource),
            "no binding of {node:#x} to the wrap's resource"
        );
        assert!(
            bound
                .iter()
                .any(|event| event.resource_id == Some(resource)),
            "no SurfaceBound of {node:#x} on the wrap's resource"
        );
    }
}

/// A wrap's token event keeps the scope the adapter fills for every wrapper-state event it
/// leaves unscoped: emitter, node, token, subject, then the `wrapper` selector.
fn assert_wrapper_scope(event: &NormalizedEvent, node: B256) {
    let scope = event.raw_fact_ref["state_scope"]
        .as_str()
        .expect("the token event's state scope");
    assert_eq!(scope, format!("{WRAPPER}:{node:#x}:-:-:wrapper"));
    assert!(!scope.contains(":name-identity:"), "{scope}");
}

/// No preimage is recorded for the empty label, and no text name for `node`.
fn assert_no_empty_label_preimage(output: &BatchOutput, node: B256) {
    let empty = format!("{:#x}", keccak256(b""));
    let zero = format!("{:#x}", B256::ZERO);
    for preimage in &output.label_preimages {
        assert!(!preimage.raw_label.is_empty(), "{preimage:?}");
        assert_ne!(preimage.labelhash, empty);
        assert_ne!(preimage.labelhash, zero);
    }
    assert!(
        !output
            .normalized_events
            .iter()
            .any(|event| event.event_kind == "PreimageObserved"
                && event.logical_name_id.as_deref() == Some(id(node).as_str())),
        "{node:#x} has no text name to observe"
    );
}

fn assert_preimage(output: &BatchOutput, label: &[u8]) {
    assert!(
        output
            .label_preimages
            .iter()
            .any(|preimage| preimage.raw_label == label),
        "no preimage for {}",
        String::from_utf8_lossy(label)
    );
}

#[test]
fn empty_first_label_requests_every_parent_by_the_wrapper_hash() -> anyhow::Result<()> {
    let batch = batch(vec![wrapped(n0(), ZERO_FIRST, 1, 0)]);
    assert_eq!(
        collect(&batch)?.nodes,
        requests([B256::ZERO, eth(), alice(), n0()])
    );
    Ok(())
}

#[test]
fn empty_first_label_wrap_is_named_by_its_label_hash_path() -> anyhow::Result<()> {
    let output = interpret_test_batch(batch(vec![
        new_owner(B256::ZERO, keccak256(b"eth"), OWNER, 1, 0),
        new_owner(eth(), keccak256(b"alice"), OWNER, 1, 1),
        new_owner(alice(), B256::ZERO, OWNER, 1, 2),
        wrapped(n0(), ZERO_FIRST, 1, 3),
    ]))?;
    assert_eq!(last_scoped_attempts(), 1);
    for kind in [
        "TokenControlTransferred",
        "ExpiryChanged",
        "PermissionScopeChanged",
    ] {
        assert!(
            output.normalized_events.iter().any(|event| {
                event.event_kind == kind
                    && event.logical_name_id.as_deref() == Some(id(n0()).as_str())
                    && event.after_state["source_event"] == "NameWrapped"
            }),
            "{kind}"
        );
    }
    assert_wrap_carries_path(&output, n0(), &n0_path());
    assert_path_only(&output, n0(), &n0_path());
    assert_no_empty_label_preimage(&output, n0());
    assert_preimage(&output, b"alice");
    assert_preimage(&output, b"eth");
    // The wrap moves the registry's binding to the wrap's resource.
    assert_wraps_bound(&output, n0());
    let wrap = path_events(&output, n0())[0].resource_id;
    let unbound = surface_events(&output, n0(), SURFACE_UNBOUND_EVENT_KIND, "registry_only");
    assert_eq!(unbound.len(), 1, "{unbound:#?}");
    assert_ne!(unbound[0].resource_id, wrap);
    assert!(
        output.binding_closures.iter().any(|closure| {
            closure.logical_name_id == id(n0()) && closure.except_surface_binding_id.is_some()
        }),
        "the registry binding closes for the wrap's binding"
    );
    Ok(())
}

#[test]
fn empty_first_label_wrap_without_registry_history_carries_its_path() -> anyhow::Result<()> {
    let output = interpret_test_batch(batch(vec![wrapped(n0(), ZERO_FIRST, 1, 0)]))?;
    assert_eq!(last_scoped_attempts(), 1);
    assert_wrap_carries_path(&output, n0(), &n0_path());
    assert_path_only(&output, n0(), &n0_path());
    assert_no_empty_label_preimage(&output, n0());
    assert_wraps_bound(&output, n0());
    assert!(
        !output
            .normalized_events
            .iter()
            .any(|event| event.event_kind == SURFACE_UNBOUND_EVENT_KIND),
        "nothing was bound before the wrap"
    );
    Ok(())
}

#[test]
fn empty_first_label_wrap_pairs_with_its_mint() -> anyhow::Result<()> {
    let output = interpret_test_batch(batch(vec![
        minted(n0(), 1, 0),
        wrapped(n0(), ZERO_FIRST, 1, 1),
    ]))?;
    let transfers = output
        .normalized_events
        .iter()
        .filter(|event| {
            event.event_kind == "TokenControlTransferred"
                && event.logical_name_id.as_deref() == Some(id(n0()).as_str())
        })
        .collect::<Vec<_>>();
    assert_eq!(transfers.len(), 1, "{transfers:#?}");
    assert_eq!(transfers[0].after_state["wrapper_mint"], true);
    assert_eq!(transfers[0].log_index, Some(0));
    assert!(transfers[0].after_state["matched_wrapper_completion"].is_object());
    assert_wrap_carries_path(&output, n0(), &n0_path());
    assert_path_only(&output, n0(), &n0_path());
    assert_no_empty_label_preimage(&output, n0());
    assert_wraps_bound(&output, n0());
    let bound = surface_events(&output, n0(), SURFACE_BOUND_EVENT_KIND, "wrapper");
    assert_eq!(bound.len(), 1, "{bound:#?}");
    assert_eq!(bound[0].log_index, Some(0), "the mint binds the name");
    Ok(())
}

#[test]
fn only_label_empty_is_one_zero_label_under_the_root() -> anyhow::Result<()> {
    let node = under(B256::ZERO, B256::ZERO);
    let batch = batch(vec![wrapped(node, b"\x00\x00", 1, 0)]);
    assert_eq!(collect(&batch)?.nodes, requests([B256::ZERO, node]));
    let output = interpret_test_batch(batch)?;
    assert_eq!(last_scoped_attempts(), 1);
    assert_wrap_carries_path(&output, node, &[B256::ZERO]);
    assert_path_only(&output, node, &[B256::ZERO]);
    assert!(
        output.label_preimages.is_empty(),
        "{:?}",
        output.label_preimages
    );
    Ok(())
}

#[test]
fn empty_middle_label_requests_every_parent_by_the_wrapper_hash() -> anyhow::Result<()> {
    let batch = batch(vec![wrapped(n1(), ZERO_MIDDLE, 1, 0)]);
    assert_eq!(
        collect(&batch)?.nodes,
        requests([B256::ZERO, eth(), alice(), n0(), n1()])
    );
    Ok(())
}

#[test]
fn subname_under_an_empty_label_is_named_by_its_label_hash_path() -> anyhow::Result<()> {
    let output = interpret_test_batch(batch(vec![
        wrapped(n0(), ZERO_FIRST, 1, 0),
        new_owner(n0(), keccak256(b"child"), WRAPPER, 1, 1),
        wrapped(n1(), ZERO_MIDDLE, 1, 2),
    ]))?;
    assert_eq!(last_scoped_attempts(), 1);
    assert_wrap_carries_path(&output, n1(), &n1_path());
    assert_path_only(&output, n1(), &n1_path());
    assert_no_empty_label_preimage(&output, n1());
    assert_preimage(&output, b"child");
    assert!(
        output.normalized_events.iter().any(|event| {
            event.event_kind == "SubregistryChanged"
                && event.logical_name_id.as_deref() == Some(id(n1()).as_str())
                && event.after_state[NAME_IDENTITY_OBSERVED_KEY] == true
        }),
        "the registry write under the wrapped node names its child by path"
    );
    Ok(())
}

#[test]
fn sub_subname_under_an_empty_label_requests_and_names_every_level() -> anyhow::Result<()> {
    let node = under(n1(), keccak256(b"sub"));
    let name = [b"\x03sub".as_slice(), ZERO_MIDDLE].concat();
    let batch = batch(vec![wrapped(node, &name, 1, 0)]);
    assert_eq!(
        collect(&batch)?.nodes,
        requests([B256::ZERO, eth(), alice(), n0(), n1(), node])
    );
    let output = interpret_test_batch(batch)?;
    assert_eq!(last_scoped_attempts(), 1);
    let mut path = n1_path();
    path.insert(0, keccak256(b"sub"));
    assert_wrap_carries_path(&output, node, &path);
    assert_path_only(&output, node, &path);
    assert_preimage(&output, b"sub");
    Ok(())
}

#[test]
fn node_keyed_wrapper_events_apply_to_an_empty_label_wrap() -> anyhow::Result<()> {
    let output = interpret_test_batch(batch(vec![
        wrapped(n0(), ZERO_FIRST, 1, 0),
        raw_at(
            ExpiryExtended {
                node: n0(),
                expiry: 3_000_000,
            }
            .encode_log_data(),
            2,
            0,
            WRAPPER,
        ),
        raw_at(
            FusesSet {
                node: n0(),
                fuses: 4,
            }
            .encode_log_data(),
            2,
            1,
            WRAPPER,
        ),
    ]))?;
    assert_eq!(last_scoped_attempts(), 1);
    let applied = |kind: &str, source_event: &str| {
        output
            .normalized_events
            .iter()
            .find(|event| {
                event.event_kind == kind && event.after_state["source_event"] == source_event
            })
            .unwrap_or_else(|| panic!("no {kind} from {source_event}"))
    };
    let expiry = applied("ExpiryChanged", "ExpiryExtended");
    assert_eq!(expiry.logical_name_id.as_deref(), Some(id(n0()).as_str()));
    assert_eq!(expiry.after_state["expiry"], 3_000_000);
    let fuses = applied("PermissionScopeChanged", "FusesSet");
    assert_eq!(fuses.logical_name_id.as_deref(), Some(id(n0()).as_str()));
    assert_eq!(fuses.after_state["fuses"], 4);
    Ok(())
}

#[test]
fn rewrap_of_an_expired_subname_keeps_its_path() -> anyhow::Result<()> {
    let output = interpret_test_batch(batch(vec![
        wrapped(n0(), ZERO_FIRST, 1, 0),
        wrap_until(n1(), ZERO_MIDDLE, 100, 1, 1),
        wrap_until(n1(), ZERO_MIDDLE, 5_000_000, 200, 0),
    ]))?;
    assert_eq!(last_scoped_attempts(), 1);
    assert_eq!(path_events(&output, n1()).len(), 2);
    assert_wrap_carries_path(&output, n1(), &n1_path());
    assert_path_only(&output, n1(), &n1_path());
    Ok(())
}

#[test]
fn unwrap_and_rewrap_of_an_empty_label_keep_its_path() -> anyhow::Result<()> {
    let logs = vec![
        wrapped(n0(), ZERO_FIRST, 1, 0),
        registry_transfer(n0(), OWNER, 2, 0),
        unwrapped(n0(), 2, 1),
        registry_transfer(n0(), WRAPPER, 3, 0),
        wrapped(n0(), ZERO_FIRST, 3, 1),
    ];
    let output = interpret_test_batch(batch(logs.clone()))?;
    assert_eq!(last_scoped_attempts(), 1);
    assert!(
        output.normalized_events.iter().any(|event| {
            event.after_state["source_event"] == "NameUnwrapped"
                && event.after_state["node"] == format!("{:#x}", n0())
        }),
        "the unwrap applies to the wrapped node"
    );
    assert_eq!(path_events(&output, n0()).len(), 2);
    assert_wrap_carries_path(&output, n0(), &n0_path());
    assert_path_only(&output, n0(), &n0_path());
    assert_wraps_bound(&output, n0());
    let at = |kind: &str, authority: &str, block: i64| {
        surface_events(&output, n0(), kind, authority)
            .into_iter()
            .filter(|event| event.block_number == Some(block))
            .collect::<Vec<_>>()
    };
    // The unwrap returns the name to the registry, and the rewrap binds a new wrapper resource.
    assert!(!at(SURFACE_UNBOUND_EVENT_KIND, "wrapper", 2).is_empty());
    assert!(!at(SURFACE_BOUND_EVENT_KIND, "registry_only", 2).is_empty());
    assert!(!at(SURFACE_UNBOUND_EVENT_KIND, "registry_only", 3).is_empty());
    let first = at(SURFACE_BOUND_EVENT_KIND, "wrapper", 1);
    let again = at(SURFACE_BOUND_EVENT_KIND, "wrapper", 3);
    assert_eq!((first.len(), again.len()), (1, 1));
    assert_ne!(first[0].resource_id, again[0].resource_id);
    let (_, live) = interpret_test_batch_incremental(batch(logs), None)?;
    assert_eq!(
        live.v1_name("ens", &format!("{:#x}", n0()))
            .expect("the wrapped name")
            .authority_source_family,
        "ens_v1_wrapper_l1"
    );
    Ok(())
}

#[test]
fn restart_after_an_empty_label_wrap_restores_its_path() -> anyhow::Result<()> {
    let first = batch(vec![wrapped(n0(), ZERO_FIRST, 1, 0)]);
    let (output, live) = interpret_test_batch_incremental(first.clone(), None)?;
    let next = batch(vec![
        new_owner(n0(), keccak256(b"child"), WRAPPER, 2, 0),
        wrapped(n1(), ZERO_MIDDLE, 2, 1),
    ]);
    let (continued, _) = interpret_test_batch_incremental(next.clone(), Some(live))?;
    assert!(
        continued.normalized_events.iter().any(|event| {
            event.event_kind == "SubregistryChanged"
                && event.logical_name_id.as_deref() == Some(id(n1()).as_str())
                && event.after_state[NAME_IDENTITY_OBSERVED_KEY] == true
        }),
        "the registry write under the wrapped node names its child by path"
    );
    let mut cold = next;
    cold.prior_events = fold_prior_events(Vec::new(), &output.normalized_events, &first.blocks)?;
    assert_eq!(continued, interpret_test_batch(cold)?);
    Ok(())
}

/// Interprets `first`, restarts from its compacted events, and interprets `next` both in the
/// live session and in the restored one. The two outputs must be equal. Returns the live one.
fn restarted(first: Vec<RawLogInput>, next: Vec<RawLogInput>) -> anyhow::Result<BatchOutput> {
    let first = batch(first);
    let (output, live) = interpret_test_batch_incremental(first.clone(), None)?;
    let next = batch(next);
    let (continued, _) = interpret_test_batch_incremental(next.clone(), Some(live))?;
    let mut cold = next;
    cold.prior_events = fold_prior_events(Vec::new(), &output.normalized_events, &first.blocks)?;
    assert_eq!(continued, interpret_test_batch(cold)?);
    Ok(continued)
}

/// The registry names `node` by its path, which it can only do once the parent's path is known.
fn assert_registry_names_by_path(output: &BatchOutput, node: B256) {
    assert!(
        output.normalized_events.iter().any(|event| {
            event.event_kind == "SubregistryChanged"
                && event.logical_name_id.as_deref() == Some(id(node).as_str())
                && event.after_state[NAME_IDENTITY_OBSERVED_KEY] == true
        }),
        "the registry write names {node:#x} by path"
    );
}

#[test]
fn restart_then_unwrap_returns_the_name_to_the_registry() -> anyhow::Result<()> {
    let continued = restarted(
        vec![wrapped(n0(), ZERO_FIRST, 1, 0)],
        vec![registry_transfer(n0(), OWNER, 2, 0), unwrapped(n0(), 2, 1)],
    )?;
    assert!(!surface_events(&continued, n0(), SURFACE_UNBOUND_EVENT_KIND, "wrapper").is_empty());
    assert!(
        !surface_events(&continued, n0(), SURFACE_BOUND_EVENT_KIND, "registry_only").is_empty()
    );
    Ok(())
}

#[test]
fn shadow_wrap_after_a_registry_write_stays_unbound() -> anyhow::Result<()> {
    // `Alice` is not normalized, so the wrap is a shadow name. The registry has already named
    // the node by path. The wrap opens no binding and closes none, as before.
    let shadow = under(eth(), keccak256(b"Alice"));
    let output = interpret_test_batch(batch(vec![
        new_owner(B256::ZERO, keccak256(b"eth"), OWNER, 1, 0),
        new_owner(eth(), keccak256(b"Alice"), OWNER, 1, 1),
        wrapped(shadow, b"\x05Alice\x03eth\x00", 1, 2),
    ]))?;
    let token = output
        .normalized_events
        .iter()
        .find(|event| {
            event.event_kind == "TokenControlTransferred"
                && event.after_state["node"] == format!("{shadow:#x}")
        })
        .expect("the wrap's token event");
    assert_eq!(token.after_state["surface_known"], false);
    let resource = token.resource_id.expect("the wrap's resource");
    assert!(
        !output
            .surface_bindings
            .iter()
            .any(|binding| binding.resource_id == resource)
    );
    assert!(
        !output
            .binding_closures
            .iter()
            .any(|closure| closure.log_index == 2)
    );
    assert!(
        !output
            .normalized_events
            .iter()
            .any(|event| event.event_kind == SURFACE_BOUND_EVENT_KIND && event.log_index == Some(2))
    );
    assert!(
        output
            .name_surfaces
            .iter()
            .any(|row| row.logical_name_id == id(shadow) && row.visibility_state == "shadow")
    );
    Ok(())
}

#[test]
fn refused_label_beside_an_empty_label_is_still_named_by_path() -> anyhow::Result<()> {
    // `ff` is not UTF-8, so the label is refused as text. The empty label still names the node
    // by path, and it is bound like any other such wrap.
    let node = under(n0(), keccak256([0xff_u8]));
    let output = interpret_test_batch(batch(vec![wrapped(
        node,
        b"\x01\xff\x00\x05alice\x03eth\x00",
        1,
        0,
    )]))?;
    assert_eq!(last_scoped_attempts(), 1);
    let mut path = n0_path();
    path.insert(0, keccak256([0xff_u8]));
    assert_wrap_carries_path(&output, node, &path);
    assert_path_only(&output, node, &path);
    assert_wraps_bound(&output, node);
    assert!(
        output
            .label_preimages
            .iter()
            .any(|preimage| preimage.raw_label == [0xff_u8] && preimage.decoded_label.is_none()),
        "{:?}",
        output.label_preimages
    );
    assert!(
        !output
            .name_surfaces
            .iter()
            .any(|row| row.logical_name_id == id(node) && row.visibility_state == "shadow")
    );
    Ok(())
}

#[test]
fn restart_after_a_wrap_and_a_transfer_matches_live() -> anyhow::Result<()> {
    let continued = restarted(
        vec![
            wrapped(n0(), ZERO_FIRST, 1, 0),
            transferred(n0(), OWNER, OTHER, 2, 0),
        ],
        vec![
            transferred(n0(), OTHER, OWNER, 3, 0),
            new_owner(n0(), keccak256(b"child"), WRAPPER, 3, 1),
            wrapped(n1(), ZERO_MIDDLE, 3, 2),
        ],
    )?;
    assert_registry_names_by_path(&continued, n1());
    assert_path_only(&continued, n1(), &n1_path());
    Ok(())
}

#[test]
fn restart_after_an_unwrap_and_rewrap_matches_live() -> anyhow::Result<()> {
    let continued = restarted(
        vec![
            wrapped(n0(), ZERO_FIRST, 1, 0),
            registry_transfer(n0(), OWNER, 2, 0),
            unwrapped(n0(), 2, 1),
            registry_transfer(n0(), WRAPPER, 3, 0),
            wrapped(n0(), ZERO_FIRST, 3, 1),
        ],
        vec![
            fuses_set(n0(), 4, 4, 0),
            new_owner(n0(), keccak256(b"child"), WRAPPER, 4, 1),
            wrapped(n1(), ZERO_MIDDLE, 4, 2),
        ],
    )?;
    let fuses = continued
        .normalized_events
        .iter()
        .find(|event| {
            event.event_kind == "PermissionScopeChanged"
                && event.after_state["source_event"] == "FusesSet"
        })
        .expect("the fuses change");
    assert_eq!(fuses.logical_name_id.as_deref(), Some(id(n0()).as_str()));
    assert_registry_names_by_path(&continued, n1());
    Ok(())
}

#[test]
fn restart_after_an_expired_subname_is_recreated_matches_live() -> anyhow::Result<()> {
    let sub = under(n1(), keccak256(b"sub"));
    let other = under(n0(), keccak256(b"other"));
    // The registry names N1 itself, so the write under N0 is the one that reads N0's path, which
    // only the wrap's token event carries. A later transfer of N0 must not drop it.
    let continued = restarted(
        vec![
            wrapped(n0(), ZERO_FIRST, 1, 0),
            new_owner(n0(), keccak256(b"child"), WRAPPER, 1, 1),
            wrap_until(n1(), ZERO_MIDDLE, 100, 1, 2),
            transferred(n0(), OWNER, OTHER, 2, 0),
            new_owner(n0(), keccak256(b"child"), WRAPPER, 200, 0),
            wrap_until(n1(), ZERO_MIDDLE, 5_000_000, 200, 1),
        ],
        vec![
            expiry_extended(n1(), 6_000_000, 201, 0),
            new_owner(n1(), keccak256(b"sub"), WRAPPER, 201, 1),
            new_owner(n0(), keccak256(b"other"), WRAPPER, 201, 2),
        ],
    )?;
    assert_registry_names_by_path(&continued, other);
    let expiry = continued
        .normalized_events
        .iter()
        .find(|event| {
            event.event_kind == "ExpiryChanged"
                && event.after_state["source_event"] == "ExpiryExtended"
        })
        .expect("the extension");
    assert_eq!(expiry.logical_name_id.as_deref(), Some(id(n1()).as_str()));
    assert_registry_names_by_path(&continued, sub);
    let mut path = n1_path();
    path.insert(0, keccak256(b"sub"));
    assert_path_only(&continued, sub, &path);
    Ok(())
}

#[test]
fn trailing_empty_label_is_read_as_the_wrapper_reads_it() -> anyhow::Result<()> {
    // The root owner wraps `00 00`, then `setSubnodeOwner` prepends `x` to that stored name.
    let parent = under(B256::ZERO, B256::ZERO);
    let node = under(parent, keccak256(b"x"));
    let batch = batch(vec![wrapped(node, b"\x01x\x00\x00", 1, 0)]);
    assert_eq!(collect(&batch)?.nodes, requests([B256::ZERO, parent, node]));
    let output = interpret_test_batch(batch)?;
    assert_eq!(last_scoped_attempts(), 1);
    let path = [keccak256(b"x"), B256::ZERO];
    assert_wrap_carries_path(&output, node, &path);
    assert_path_only(&output, node, &path);
    assert_no_empty_label_preimage(&output, node);
    assert_preimage(&output, b"x");
    Ok(())
}

/// Collection and interpretation both refuse `name`, which the NameWrapper cannot emit. Returns
/// the collection error.
fn refused(name: &[u8], node: B256) -> String {
    let batch = batch(vec![wrapped(node, name, 1, 0)]);
    let error = collect(&batch).expect_err("collection refuses the name");
    interpret_test_batch(batch).expect_err("interpretation refuses the name");
    format!("{error:#}")
}

#[test]
fn empty_name_bytes_stay_refused() {
    let error = refused(b"", n0());
    assert!(error.contains("missing its root terminator"), "{error}");
}

#[test]
fn root_only_name_stays_refused() {
    let error = refused(b"\x00", B256::ZERO);
    assert!(error.contains("root-only"), "{error}");
}

#[test]
fn unterminated_name_stays_refused() {
    let error = refused(b"\x05alice\x03eth", alice());
    assert!(error.contains("missing its root terminator"), "{error}");
}

#[test]
fn byte_after_the_terminator_stays_refused() {
    refused(b"\x05alice\x03eth\x00\xff", alice());
}

#[test]
fn two_empty_labels_hash_to_their_node() -> anyhow::Result<()> {
    let node = under(n0(), B256::ZERO);
    let name = b"\x00\x00\x05alice\x03eth\x00";
    let batch = batch(vec![wrapped(node, name, 1, 0)]);
    assert_eq!(
        collect(&batch)?.nodes,
        requests([B256::ZERO, eth(), alice(), n0(), node])
    );
    let output = interpret_test_batch(batch)?;
    let mut path = n0_path();
    path.insert(0, B256::ZERO);
    assert_wrap_carries_path(&output, node, &path);
    assert_path_only(&output, node, &path);
    Ok(())
}

#[test]
fn name_that_does_not_hash_to_its_node_is_refused() {
    let batch = batch(vec![wrapped(n0(), b"\x00\x00\x05alice\x03eth\x00", 1, 0)]);
    interpret_test_batch(batch).expect_err("a name must hash to the node it is wrapped as");
}

#[test]
fn long_name_with_an_empty_label_collects_in_linear_time() -> anyhow::Result<()> {
    // The NameWrapper hashes an empty label as `bytes32(0)` and any other as its keccak256.
    let word = |label: &[u8]| {
        if label.is_empty() {
            B256::ZERO
        } else {
            keccak256(label)
        }
    };
    let long_label = [b'x'; 255];
    let mut thousand = vec![b"a".as_slice(); 1_000];
    thousand[499] = &[];
    for labels in [
        thousand,
        vec![
            long_label.as_slice(),
            b"".as_slice(),
            b"alice".as_slice(),
            b"eth".as_slice(),
        ],
    ] {
        let node = labels
            .iter()
            .rev()
            .fold(B256::ZERO, |node, label| under(node, word(*label)));
        let batch = batch(vec![wrapped(node, &dns(&labels), 1, 0)]);
        let started = Instant::now();
        let dependencies = collect(&batch)?;
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_secs(5),
            "collecting a {}-label name took {elapsed:?}",
            labels.len()
        );
        assert_eq!(dependencies.nodes.len(), labels.len() + 1);
        assert!(dependencies.nodes.is_superset(&requests([node])));
    }
    Ok(())
}

#[test]
fn registry_zero_label_keeps_its_path_identity() -> anyhow::Result<()> {
    let output = interpret_test_batch(batch(vec![
        new_owner(B256::ZERO, keccak256(b"eth"), OWNER, 1, 0),
        new_owner(eth(), keccak256(b"alice"), OWNER, 1, 1),
        new_owner(alice(), B256::ZERO, OWNER, 1, 2),
    ]))?;
    assert_path_only(&output, n0(), &n0_path());
    assert!(output.normalized_events.iter().any(|event| {
        event.event_kind == "SubregistryChanged"
            && event.logical_name_id.as_deref() == Some(id(n0()).as_str())
            && event.after_state["labelhashes"] == json!(words(&n0_path()))
    }));
    Ok(())
}

#[test]
fn names_without_an_empty_label_keep_their_text_route() -> anyhow::Result<()> {
    let shadow = under(eth(), keccak256(b"Alice"));
    let output = interpret_test_batch(batch(vec![
        wrapped(alice(), b"\x05alice\x03eth\x00", 1, 0),
        wrapped(shadow, b"\x05Alice\x03eth\x00", 1, 1),
    ]))?;
    for (node, visibility) in [(alice(), "active"), (shadow, "shadow")] {
        let surface = output
            .name_surfaces
            .iter()
            .find(|row| row.logical_name_id == id(node))
            .unwrap_or_else(|| panic!("no surface for {node:#x}"));
        assert!(surface.raw.is_some(), "{surface:?}");
        assert_eq!(surface.visibility_state, visibility);
        let token = output
            .normalized_events
            .iter()
            .find(|event| {
                event.event_kind == "TokenControlTransferred"
                    && event.after_state["node"] == format!("{node:#x}")
            })
            .expect("the wrap's token event");
        assert!(token.after_state.get(NAME_IDENTITY_OBSERVED_KEY).is_none());
        assert_wrapper_scope(token, node);
    }
    Ok(())
}

#[test]
fn resolver_names_with_an_empty_label_stay_unobserved() -> anyhow::Result<()> {
    let linked = input(
        vec![manifest(
            V2_RESOLVER_MANIFEST,
            "ens_v2_resolver_l1",
            "Linked",
            "event Linked(uint256 indexed recordId, bytes32 indexed node, bytes name)",
            &["resolver"],
            &["ResolverRecordLinked", "PreimageObserved"],
        )],
        vec![],
        vec![raw_at(
            events::Linked {
                recordId: U256::from(1),
                node: n0(),
                name: ZERO_FIRST.to_vec().into(),
            }
            .encode_log_data(),
            1,
            0,
            UNDECLARED,
        )],
    );
    assert!(collect(&linked)?.nodes.is_empty());
    let named = input(
        vec![manifest(
            V2_RESOLVER_MANIFEST,
            "ens_v2_resolver_l1",
            "NamedResource",
            "event NamedResource(uint256 indexed resource, bytes name)",
            &[],
            &["PreimageObserved"],
        )],
        vec![],
        vec![raw_at(
            super::super::v2_resolver::NamedResource {
                resource: U256::from(1),
                name: ZERO_FIRST.to_vec().into(),
            }
            .encode_log_data(),
            1,
            0,
            UNDECLARED,
        )],
    );
    assert!(collect(&named)?.nodes.is_empty());
    let output = interpret_test_batch(named)?;
    assert!(
        output.name_surfaces.is_empty(),
        "{:?}",
        output.name_surfaces
    );
    assert!(
        output.label_preimages.is_empty(),
        "{:?}",
        output.label_preimages
    );
    Ok(())
}

/// Whether a label of `bytes`, read from the first byte, starts with a zero length byte before the
/// last byte. That is the one place the two decoders read differently. A name whose last byte is
/// not zero is refused by both.
fn zero_length_before_last(bytes: &[u8]) -> bool {
    let Some((&0, body)) = bytes.split_last() else {
        return false;
    };
    let mut cursor = 0;
    while let Some(&length) = body.get(cursor) {
        if length == 0 {
            return true;
        }
        cursor += 1 + usize::from(length);
    }
    false
}

#[test]
fn wrapper_decoder_agrees_with_the_dns_decoder_without_an_empty_label() -> anyhow::Result<()> {
    let mut corpus = vec![Vec::new()];
    let mut frontier = vec![Vec::new()];
    for _ in 0..6 {
        frontier = frontier
            .iter()
            .flat_map(|prefix: &Vec<u8>| {
                [0x00, 0x01, 0x02, b'a'].map(|byte| [prefix.as_slice(), [byte].as_slice()].concat())
            })
            .collect();
        corpus.extend(frontier.iter().cloned());
    }
    assert_eq!(corpus.len(), 5_461);
    for shape in [
        b"\x05alice\x03eth\x00".as_slice(),
        ZERO_FIRST,
        ZERO_MIDDLE,
        b"\x00\x00".as_slice(),
        b"\x00".as_slice(),
        b"\x00\x03eth\x00".as_slice(),
        b"\x00\x00\x05alice\x03eth\x00".as_slice(),
        b"\x05alice\x00\x03eth\x00".as_slice(),
        b"\x05alice\x03eth\x00\xff".as_slice(),
        b"\x05ali".as_slice(),
        b"\x05alice\x03eth".as_slice(),
        b"".as_slice(),
        b"\x01x\x00\x00".as_slice(),
    ] {
        corpus.push(shape.to_vec());
    }
    // A label whose one byte is a zero is not an empty label: both decoders read it.
    assert!(!zero_length_before_last(b"\x01\x00\x00"));
    assert_eq!(decode_wrapper_name(b"\x01\x00\x00")?, vec![vec![0u8]]);
    assert_eq!(decode_dns_labels(b"\x01\x00\x00")?, vec![vec![0u8]]);
    for bytes in &corpus {
        if !zero_length_before_last(bytes) {
            assert_eq!(
                decode_wrapper_name(bytes).ok(),
                decode_dns_labels(bytes).ok(),
                "{bytes:02x?}"
            );
        }
    }
    for (bytes, labels) in [
        (
            ZERO_FIRST,
            vec![b"".to_vec(), b"alice".to_vec(), b"eth".to_vec()],
        ),
        (
            ZERO_MIDDLE,
            vec![
                b"child".to_vec(),
                Vec::new(),
                b"alice".to_vec(),
                b"eth".to_vec(),
            ],
        ),
        (b"\x00\x00".as_slice(), vec![Vec::new()]),
    ] {
        assert_eq!(decode_wrapper_name(bytes)?, labels, "{bytes:02x?}");
        assert!(decode_dns_labels(bytes).is_err(), "{bytes:02x?}");
    }
    Ok(())
}

#[test]
fn wrapper_namehash_matches_the_contract() {
    const ROOT: &str = "0x0000000000000000000000000000000000000000000000000000000000000000";
    const ETH: &str = "0x93cdeb708b7545dc668eb9280176169d1c33cfd8ed6f04690a0bcc88a93fc4ae";
    const FOO_ETH: &str = "0xde9b09fd7c5f901e23a3f19fecc54828e9c848539801e86591bd9801b019f84f";
    assert_eq!(namehash_wire(std::iter::empty()), ROOT);
    assert_eq!(namehash_wire([b"eth".as_slice()].into_iter()), ETH);
    assert_eq!(
        namehash_wire([b"foo".as_slice(), b"eth".as_slice()].into_iter()),
        FOO_ETH
    );
    assert_eq!(wire_labelhash(b""), B256::ZERO);
    assert_eq!(wire_labelhash(b"eth"), keccak256(b"eth"));
    assert_eq!(wire_child_namehash(alice(), b""), n0());
    for (name, node) in [
        (ZERO_FIRST, n0()),
        (ZERO_MIDDLE, n1()),
        (b"\x00\x00".as_slice(), under(B256::ZERO, B256::ZERO)),
    ] {
        let labels = decode_wrapper_name(name).expect("a name the NameWrapper emits");
        assert_eq!(
            namehash_wire(labels.iter().map(Vec::as_slice)),
            format!("{node:#x}")
        );
    }
    // A dot-separated text name keeps EIP-137's text rule: an empty segment is keccak256("").
    assert_eq!(
        namehash_raw([b"".as_slice(), b"eth".as_slice()].into_iter()),
        format!("{:#x}", under(eth(), keccak256(b"")))
    );
}
