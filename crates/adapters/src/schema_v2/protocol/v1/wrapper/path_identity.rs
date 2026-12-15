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

/// Whether a wrapped name is identified by its label-hash path: it has an empty label, so it has
/// no text name and its path is its identity. Such a name is a known surface, and the wrap binds
/// it to the wrap's resource as any other wrap binds its name.
pub(super) fn identified_by_path(raw_labels: &[Vec<u8>]) -> bool {
    raw_labels.iter().any(Vec::is_empty)
}

/// Records a wrapped name that has no admitted text name. A name identified by its label-hash
/// path gets a path identity. Any other keeps its raw labels as a shadow name.
pub(super) fn observe_unnamed(
    output: &mut Interpreted,
    _raw: &RawLogInput,
    raw_labels: Vec<Vec<u8>>,
    namehash: String,
) {
    if !identified_by_path(&raw_labels) {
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
    // The wrap's token event, when this log emitted one, carries the path in its after-state
    // under the identity flag, as the registry's `NewOwner` does. A restore reads the path from
    // there, and a redo reanchors the surface on that event. It keeps the scope the adapter
    // fills for wrapper events. No later token event of the same resource has that scope, so
    // compaction keeps it.
    if let Some(event) = output
        .events
        .iter_mut()
        .find(|event| event.event_kind == "TokenControlTransferred")
    {
        event.after_state[NAME_IDENTITY_OBSERVED_KEY] = json!(true);
        event.after_state["labelhashes"] = json!(path.labelhashes);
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
