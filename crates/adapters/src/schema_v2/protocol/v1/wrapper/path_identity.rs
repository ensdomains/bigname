//! A wrapped name with a label of length zero has no text name: the NameWrapper hashes that
//! label as `bytes32(0)`, and no label text hashes to it. Its node is identified by its
//! label-hash path, as a registry `NewOwner` with a zero label is, and the bytes of its other
//! labels are recorded as preimages.
//! (upstream: .refs/ens_v1/contracts/utils/BytesUtils_LEGACY.sol:L35-L47 @ ens_v1@91c966f)

use std::collections::BTreeSet;

use serde_json::json;

use crate::schema_v2::{
    common::wire_labelhash,
    identity::NodeIdentityDraft,
    model::RawLogInput,
    protocol::{Interpreted, LabelDraft, ShadowNameDraft},
    seam::NAME_IDENTITY_OBSERVED_KEY,
};

/// Records a wrapped name that has no admitted text name. A name with an empty label is
/// identified by its label-hash path. Any other keeps its raw labels as a shadow name.
pub(super) fn observe_unnamed(
    output: &mut Interpreted,
    raw: &RawLogInput,
    raw_labels: Vec<Vec<u8>>,
    namehash: String,
) {
    if !raw_labels.iter().any(Vec::is_empty) {
        output.shadow_names.push(ShadowNameDraft {
            raw_labels,
            namehash,
            source_kind: "NameWrapped_name".to_owned(),
        });
        return;
    }
    let path = NodeIdentityDraft {
        labelhashes: raw_labels
            .iter()
            .map(|label| format!("{:#x}", wire_labelhash(label)))
            .collect(),
        namehash,
    };
    // The wrap's token event, when this log emitted one, carries the path under a state scope
    // only this node's path observations write, so a restore and a redo find it, as the
    // registry's `NewOwner` does.
    if let Some(event) = output
        .events
        .iter_mut()
        .find(|event| event.event_kind == "TokenControlTransferred")
    {
        event.after_state[NAME_IDENTITY_OBSERVED_KEY] = json!(true);
        event.after_state["labelhashes"] = json!(path.labelhashes);
        event.state_scope = format!(
            "{}:name-identity:{}",
            raw.emitting_address.to_ascii_lowercase(),
            path.namehash
        );
    }
    let mut seen = BTreeSet::new();
    for label in &raw_labels {
        if !label.is_empty() && seen.insert(label.as_slice()) {
            output.labels.push(LabelDraft {
                raw_label: label.clone(),
                source_kind: "NameWrapped_name".to_owned(),
                explicit_preimage_observed: false,
            });
        }
    }
    output.node_identities.push(path);
}
