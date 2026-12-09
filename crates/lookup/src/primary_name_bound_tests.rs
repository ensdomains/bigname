// Byte bounds on the live reverse name, checked before it is normalized. Kept out of the
// in-file test module so the production file stays under the size gate.

use bigname_domain::name_input::{MAX_NAME_INPUT_BYTES, MAX_NAME_INPUT_LABEL_BYTES};

use super::{ReverseClaimNormalization, normalized_reverse_claim};

/// A valid ASCII name of exactly `len` bytes: 63-letter labels under `eth`.
fn ascii_name_of_len(len: usize) -> String {
    let mut name = (0..len - ".eth".len())
        .map(|index| if index % 64 == 63 { '.' } else { 'a' })
        .collect::<String>();
    name.push_str(".eth");
    name
}

#[test]
fn byte_bound_on_reverse_claims() {
    let at_bound = ascii_name_of_len(MAX_NAME_INPUT_BYTES);
    assert_eq!(at_bound.len(), MAX_NAME_INPUT_BYTES);
    assert_eq!(
        normalized_reverse_claim(&at_bound),
        ReverseClaimNormalization::Ready(at_bound.clone())
    );

    let over_bound = ascii_name_of_len(MAX_NAME_INPUT_BYTES + 1);
    assert_eq!(over_bound.len(), MAX_NAME_INPUT_BYTES + 1);
    assert_eq!(
        normalized_reverse_claim(&over_bound),
        ReverseClaimNormalization::Invalid {
            normalized_name: None,
            failure_reason: "claim_name_not_normalizable",
        }
    );
}

/// An input label of exactly `len` bytes that normalizes to at most 255 bytes: U+1D41A maps
/// to `a` and U+00AD is ignored.
fn mapped_label(len: usize) -> String {
    let mut label = "\u{1D41A}".repeat((len / 4).min(254));
    while label.len() + 2 <= len {
        label.push('\u{AD}');
    }
    if label.len() < len {
        label.push('a');
    }
    assert_eq!(label.len(), len);
    label
}

#[test]
fn label_bound_on_reverse_claims() {
    let at_bound = format!("{}.eth", mapped_label(MAX_NAME_INPUT_LABEL_BYTES));
    assert_eq!(
        normalized_reverse_claim(&at_bound),
        ReverseClaimNormalization::Invalid {
            normalized_name: Some(format!("{}.eth", "a".repeat(254))),
            failure_reason: "claim_not_normalized",
        }
    );

    let over_bound = format!("{}.eth", mapped_label(MAX_NAME_INPUT_LABEL_BYTES + 1));
    assert_eq!(
        normalized_reverse_claim(&over_bound),
        ReverseClaimNormalization::Invalid {
            normalized_name: None,
            failure_reason: "claim_name_not_normalizable",
        }
    );
}
