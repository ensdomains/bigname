use alloy_primitives::{B256, keccak256};
use anyhow::{Context, bail};
use bigname_domain::normalization::normalized_label_verdict;
use serde_json::{Value, json};
use time::OffsetDateTime;
use uuid::Uuid;

use super::{catalog::Selected, model::RawLogInput};

pub(super) fn stable_uuid(seed: &str) -> Uuid {
    let hash = keccak256(seed.as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&hash[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x50;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}

pub(super) fn ens_v2_registry_resource_id(
    chain_id: &str,
    contract_instance_id: Uuid,
    upstream_resource: &str,
) -> Uuid {
    stable_uuid(&format!(
        "ens-v2-resource:{chain_id}:{contract_instance_id}:{upstream_resource}"
    ))
}

pub(super) fn ens_v2_registry_token_lineage_id(
    chain_id: &str,
    contract_instance_id: Uuid,
    upstream_resource: &str,
) -> Uuid {
    stable_uuid(&format!(
        "ens-v2-token-lineage:{chain_id}:{contract_instance_id}:{upstream_resource}"
    ))
}

pub(super) fn ens_v2_resolver_resource_id(
    chain_id: &str,
    contract_instance_id: Uuid,
    upstream_resource: &str,
) -> Uuid {
    stable_uuid(&format!(
        "ens-v2-resolver-resource:{chain_id}:{contract_instance_id}:{upstream_resource}"
    ))
}

pub(super) fn contract_id(chain_id: &str, address: &str) -> Uuid {
    stable_uuid(&format!(
        "contract:{chain_id}:{}",
        address.to_ascii_lowercase()
    ))
}

pub(super) fn hash_hex(bytes: &[u8]) -> String {
    format!("{:#x}", keccak256(bytes))
}

pub(super) fn namehash(labels: &[String]) -> String {
    namehash_raw(labels.iter().map(String::as_bytes))
}

pub(super) fn namehash_raw<'a>(labels: impl DoubleEndedIterator<Item = &'a [u8]>) -> String {
    let node = labels
        .rev()
        .fold(B256::ZERO, |node, label| child_namehash(node, label));
    format!("{node:#x}")
}

/// The node of the name with `label` under the name whose node is `parent`.
pub(super) fn child_namehash(parent: B256, label: &[u8]) -> B256 {
    let mut input = [0u8; 64];
    input[..32].copy_from_slice(parent.as_slice());
    input[32..].copy_from_slice(keccak256(label).as_slice());
    keccak256(input)
}

/// Our limit on the labels of a name read from a log, set at the DNS wire bound: a DNS-encoded
/// name fits in 255 bytes, so it has at most 127 labels, and 128 is the next power of two. The
/// longest real names are far below it. A dot-separated name over the limit gets no name
/// observation (`raw_name_observation`), and its event keeps the value. Interpreting it reads no
/// name state, so dependency collection requests none. For an ENSv2 resolver's DNS-encoded name
/// over the limit, collection requests the name's own node and none of its parents.
pub(super) const MAX_NAME_SEGMENTS: usize = 128;

/// Whether `raw_name` has more than `MAX_NAME_SEGMENTS` dot-separated segments. Every dot
/// starts a segment, so an empty label between two dots counts too.
pub(super) fn exceeds_name_segment_cap(raw_name: &[u8]) -> bool {
    raw_name.iter().filter(|byte| **byte == b'.').count() >= MAX_NAME_SEGMENTS
}

pub(super) fn dns_encode(labels: &[String]) -> anyhow::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    for label in labels {
        require_label(label)?;
        bytes.push(u8::try_from(label.len()).context("raw DNS label exceeds 255 bytes")?);
        bytes.extend_from_slice(label.as_bytes());
    }
    bytes.push(0);
    Ok(bytes)
}

pub(super) fn decode_dns_labels(bytes: &[u8]) -> anyhow::Result<Vec<Vec<u8>>> {
    let mut labels = Vec::new();
    let mut cursor = 0usize;
    loop {
        let length = usize::from(
            *bytes
                .get(cursor)
                .context("DNS name is missing its root terminator")?,
        );
        cursor += 1;
        if length == 0 {
            if cursor != bytes.len() {
                bail!("DNS name has trailing bytes after its root terminator");
            }
            break;
        }
        let end = cursor
            .checked_add(length)
            .context("DNS label length overflow")?;
        let raw = bytes.get(cursor..end).context("DNS label is truncated")?;
        labels.push(raw.to_vec());
        cursor = end;
    }
    if labels.is_empty() {
        bail!("root-only DNS names do not identify a name surface");
    }
    Ok(labels)
}

/// Reads a name from a NameWrapper log as the NameWrapper's byte library reads it. The last
/// byte is the root terminator, and a zero length byte before it is a label of length zero.
/// `wrap()` accepts one as the first label, and `setSubnodeOwner` keeps it when it prepends a
/// label to the parent's stored name. Every other DNS-encoded name keeps [`decode_dns_labels`].
/// (upstream: .refs/ens_v1/contracts/utils/BytesUtils_LEGACY.sol:L35-L47 @ ens_v1@91c966f)
/// (upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L347-L377 @ ens_v1@91c966f)
/// (upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L865-L876 @ ens_v1@91c966f)
pub(super) fn decode_wrapper_name(bytes: &[u8]) -> anyhow::Result<Vec<Vec<u8>>> {
    let Some((&0, body)) = bytes.split_last() else {
        bail!("DNS name is missing its root terminator");
    };
    let mut labels = Vec::new();
    let mut cursor = 0;
    while let Some(&length) = body.get(cursor) {
        let start = cursor + 1;
        let end = start + usize::from(length);
        let raw = body.get(start..end).context("DNS label is truncated")?;
        labels.push(raw.to_vec());
        cursor = end;
    }
    if labels.is_empty() {
        bail!("root-only DNS names do not identify a name surface");
    }
    Ok(labels)
}

/// The label hash the NameWrapper gives a label it reads from a name: `bytes32(0)` for a label
/// of length zero, the keccak256 of its bytes otherwise.
/// (upstream: .refs/ens_v1/contracts/utils/BytesUtils_LEGACY.sol:L41-L44 @ ens_v1@91c966f)
pub(super) fn wire_labelhash(label: &[u8]) -> B256 {
    if label.is_empty() {
        B256::ZERO
    } else {
        keccak256(label)
    }
}

/// [`child_namehash`] with the NameWrapper's label hash.
pub(super) fn wire_child_namehash(parent: B256, label: &[u8]) -> B256 {
    let mut input = [0u8; 64];
    input[..32].copy_from_slice(parent.as_slice());
    input[32..].copy_from_slice(wire_labelhash(label).as_slice());
    keccak256(input)
}

/// [`namehash_raw`] with the NameWrapper's label hash.
pub(super) fn namehash_wire<'a>(labels: impl DoubleEndedIterator<Item = &'a [u8]>) -> String {
    let node = labels.rev().fold(B256::ZERO, wire_child_namehash);
    format!("{node:#x}")
}

pub(super) fn surface_labels(raw_labels: &[Vec<u8>]) -> Option<Vec<String>> {
    raw_labels.iter().map(|raw| admitted_label(raw)).collect()
}

pub(super) fn decoded_label(raw_label: &[u8]) -> Option<String> {
    std::str::from_utf8(raw_label)
        .ok()
        .filter(|label| !label.contains('\0'))
        .map(str::to_owned)
}

pub(super) fn event_string_value(raw_value: &[u8]) -> Value {
    decoded_label(raw_value).map_or_else(
        || {
            json!({
                "encoding": "hex",
                "bytes": crate::evm_abi::hex_string(raw_value),
            })
        },
        Value::String,
    )
}

pub(super) fn event_string_has_content(raw_value: &[u8]) -> bool {
    !raw_value.is_empty()
}

pub(super) struct EventStringSelector {
    pub record_key: String,
    pub record_family: String,
    pub selector_key: Value,
    pub raw_selector_key: Option<Value>,
}

impl EventStringSelector {
    pub fn retain_raw_selector(&self, after_state: &mut Value) {
        if let (Some(after_state), Some(raw_selector_key)) =
            (after_state.as_object_mut(), self.raw_selector_key.as_ref())
        {
            after_state.insert("raw_selector_key".to_owned(), raw_selector_key.clone());
        }
    }
}

/// The longest record key, in bytes of JSON text, that a resolver record event may carry. Project
/// stores the key in the primary keys of its record tables and in the text hydration order index,
/// and its undo journal keys each changed row by the row's primary key as compact JSON text
/// (`key_text` in `crates/project/src/families/store.rs`). A PostgreSQL btree index row holds at
/// most 2,704 bytes, and the widest of those rows, the journal row of a guarded-arm record on
/// `ethereum-mainnet`, carries 246 bytes besides the key, so a longer key that does not compress
/// cannot be stored.
///
/// The bound applies to the formatted key as it is stored (`text:{key}`, `text_opaque:0x{hex}`,
/// `data:{key}`, `dns:{resource}:0x{hex}`), not to the raw key in the log: an opaque key is
/// stored as hex and doubles in length. It counts the key's JSON text without its quotes
/// ([`json_escaped_len`]), which is never shorter than its UTF-8. The longest record key set on
/// mainnet is 2,126 bytes, and 2,126 as JSON text, so every key in use keeps updating under its
/// own key.
pub(super) const MAX_RECORD_KEY_BYTES: usize = 2_400;

/// The bytes `text` takes as a JSON string without its quotes, as serde_json writes it: two for
/// `"`, `\` and the controls with a short escape (`\b`, `\t`, `\n`, `\f`, `\r`), six for every
/// other control (`\u00xx`), and its UTF-8 bytes for everything else.
pub(super) fn json_escaped_len(text: &str) -> usize {
    text.len()
        + text
            .bytes()
            .map(|byte| match byte {
                b'"' | b'\\' | 0x08 | 0x09 | 0x0a | 0x0c | 0x0d => 1,
                0x00..=0x1f => 5,
                _ => 0,
            })
            .sum::<usize>()
}

/// Whether `record_key` is longer than [`MAX_RECORD_KEY_BYTES`] as JSON text, logging one warning
/// when it is. The caller then skips the log as it skips one whose indexed key is not the hash of
/// its key: no record event, no substitute key and no row.
pub(super) fn record_key_over_cap(
    selected: &Selected,
    raw: &RawLogInput,
    record_family: &str,
    record_key: &str,
) -> bool {
    let escaped_bytes = json_escaped_len(record_key);
    if escaped_bytes <= MAX_RECORD_KEY_BYTES {
        return false;
    }
    tracing::warn!(
        chain_id = %raw.chain_id,
        block_number = raw.block_number,
        block_hash = %raw.block_hash,
        transaction_hash = %raw.transaction_hash,
        log_index = raw.log_index,
        emitting_address = %raw.emitting_address,
        source_family = %selected.source.source_family,
        event = %selected.event.name,
        record_family = %record_family,
        record_key_bytes = record_key.len(),
        record_key_escaped_bytes = escaped_bytes,
        "resolver record key is longer than 2400 bytes as JSON text; log skipped, no record written"
    );
    true
}

pub(super) fn event_string_selector(record_family: &str, raw_key: &[u8]) -> EventStringSelector {
    if let Some(selector_key) = decoded_label(raw_key)
        && !selector_key.trim().is_empty()
    {
        return EventStringSelector {
            record_key: format!("{record_family}:{selector_key}"),
            record_family: record_family.to_owned(),
            selector_key: Value::String(selector_key),
            raw_selector_key: None,
        };
    }

    let record_family = format!("{record_family}_opaque");
    let selector_key = crate::evm_abi::hex_string(raw_key);
    EventStringSelector {
        record_key: format!("{record_family}:{selector_key}"),
        record_family,
        selector_key: Value::String(selector_key),
        raw_selector_key: Some(event_string_value(raw_key)),
    }
}

pub(super) fn admitted_label(raw_label: &[u8]) -> Option<String> {
    let label = decoded_label(raw_label)?;
    require_label(&label).ok()?;
    normalization_flag(Some(&label)).normalized.then_some(label)
}

pub(super) struct NormalizationFlag {
    pub normalized: bool,
    pub error: Option<String>,
}

pub(super) fn normalization_flag(raw_label: Option<&str>) -> NormalizationFlag {
    let Some(raw_label) = raw_label else {
        return NormalizationFlag {
            normalized: false,
            error: Some("raw label has no PostgreSQL-safe UTF-8 decoding".to_owned()),
        };
    };
    let error = normalized_label_verdict(raw_label)
        .err()
        .map(|error| error.to_string());
    NormalizationFlag {
        normalized: error.is_none(),
        error,
    }
}

pub(super) fn require_label(label: &str) -> anyhow::Result<()> {
    if label.is_empty() || label.contains('.') || label.contains('\0') {
        bail!("raw name contains an invalid DNS label");
    }
    if label.len() > usize::from(u8::MAX) {
        bail!("raw DNS label exceeds 255 bytes");
    }
    Ok(())
}

pub(super) fn normalize_address(address: &str) -> anyhow::Result<String> {
    let address = address.to_ascii_lowercase();
    if address.len() != 42 || !address.starts_with("0x") {
        bail!("invalid EVM address {address}");
    }
    Ok(address)
}

pub(super) fn raw_fact_ref(raw: &RawLogInput) -> Value {
    json!({
        "kind": "raw_log",
        "chain_id": raw.chain_id,
        "block_hash": raw.block_hash,
        "block_number": raw.block_number,
        "transaction_hash": raw.transaction_hash,
        "transaction_index": raw.transaction_index,
        "log_index": raw.log_index,
        "emitting_address": raw.emitting_address,
    })
}

pub(super) fn provenance(raw: &RawLogInput, source_event: &str, manifest_id: i64) -> Value {
    json!({
        "source": "raw_log",
        "source_event": source_event,
        "source_manifest_id": manifest_id,
        "chain_id": raw.chain_id,
        "block_hash": raw.block_hash,
        "block_number": raw.block_number,
        "transaction_hash": raw.transaction_hash,
        "transaction_index": raw.transaction_index,
        "log_index": raw.log_index,
        "emitting_address": raw.emitting_address,
    })
}

pub(super) fn event_time(raw: &RawLogInput) -> OffsetDateTime {
    super::seam::event_time(raw.block_timestamp, raw.log_index)
}

pub(super) fn derivation_kind(source_family: &str, event_kind: &str) -> &'static str {
    if event_kind == "AccountPermissionChanged" {
        "standard_approval"
    } else if source_family == "ens_v2_migration_l1" {
        "ens_v2_migration"
    } else if event_kind == "Upgraded" {
        "proxy_upgrade"
    } else if event_kind == "PreimageObserved" {
        "raw_log_preimage_observation"
    } else if source_family == "ens_v1_reverse_l1" || source_family == "basenames_base_primary" {
        "ens_v1_reverse_claim"
    } else if source_family == "ens_v2_resolver_l1" {
        if event_kind == "PermissionChanged" {
            "ens_v2_permissions"
        } else {
            "ens_v2_resolver"
        }
    } else if source_family == "ens_v2_registrar_l1" {
        "ens_v2_registrar"
    } else if matches!(source_family, "ens_v2_registry_l1" | "ens_v2_root_l1") {
        if matches!(event_kind, "PermissionChanged" | "RootPermissionChanged") {
            "ens_v2_permissions"
        } else {
            "ens_v2_registry_resource_surface"
        }
    } else {
        "ens_v1_unwrapped_authority"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn whitespace_record_key_is_retained_as_opaque() {
        // ENSv1 stores the supplied text key without validation.
        // (upstream: .refs/ens_v1/contracts/resolvers/profiles/TextResolver.sol:L20 @ ens_v1@91c966f)
        assert!(event_string_has_content(b" "));
        let selector = event_string_selector("text", b" ");
        assert_eq!(selector.record_family, "text_opaque");
        assert_eq!(selector.selector_key, Value::String("0x20".to_owned()));
        assert!(selector.raw_selector_key.is_some());
    }
}
