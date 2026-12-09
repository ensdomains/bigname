use super::*;
// One parser for the bracketed spelling, shared with the readers that render it.
use bigname_storage::rendered_name::{bracketed_label, label_hash};

/// A route's normalized name. A label of it spelled as a bracketed labelhash stands for that
/// labelhash: the normalizer rejects `[` and `]`, so the spelling is unambiguous in the text.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct NormalizedRouteNameInput {
    pub(crate) namespace: &'static str,
    pub(crate) normalized_name: String,
    pub(crate) corrected_input_normalization: bool,
}

impl NormalizedRouteNameInput {
    pub(crate) fn logical_name_id(&self, namespace: &str) -> String {
        route_logical_name_id(namespace, &self.normalized_name)
    }

    pub(crate) fn has_hashed_label(&self) -> bool {
        self.normalized_name
            .split('.')
            .any(|label| bracketed_label(label).is_some())
    }
}

/// [`bigname_storage::logical_name_id_for_name`] of a route's normalized name, hashing a
/// bracketed label as the labelhash it spells.
pub(crate) fn route_logical_name_id(namespace: &str, name: &str) -> String {
    if !name
        .split('.')
        .any(|label| bracketed_label(label).is_some())
    {
        return bigname_storage::logical_name_id_for_name(namespace, name);
    }
    let node = name.split('.').rev().fold([0u8; 32], |node, label| {
        alloy_primitives::keccak256([node, label_hash(label)].concat()).0
    });
    format!("{namespace}:0x{}", alloy_primitives::hex::encode(node))
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct RouteNameNormalizationError {
    pub(crate) message: String,
}

fn infer_resolution_namespace(name: &str) -> &'static str {
    if name == "base.eth" {
        return bigname_storage::ENS_NAMESPACE;
    }

    if name
        .strip_suffix(".base.eth")
        .is_some_and(|prefix| !prefix.is_empty())
    {
        BASENAMES_NAMESPACE
    } else {
        bigname_storage::ENS_NAMESPACE
    }
}

pub(crate) fn normalize_inferred_route_name(
    name: &str,
) -> Result<NormalizedRouteNameInput, RouteNameNormalizationError> {
    if name.is_empty() {
        return Err(RouteNameNormalizationError {
            message: "name must not be empty".to_owned(),
        });
    }
    if let Some(bound) = bigname_domain::name_input::exceeded_name_input_bound(name) {
        return Err(RouteNameNormalizationError {
            message: bound.message().to_owned(),
        });
    }
    if name
        .split('.')
        .any(|label| bracketed_label(label).is_some())
    {
        return normalize_bracketed_route_name(name);
    }
    let normalized = bigname_domain::normalization::normalize_name(name).map_err(|error| {
        RouteNameNormalizationError {
            message: error.message().to_owned(),
        }
    })?;
    Ok(NormalizedRouteNameInput {
        namespace: infer_resolution_namespace(&normalized.normalized_name),
        corrected_input_normalization: name != normalized.normalized_name,
        normalized_name: normalized.normalized_name,
    })
}

/// A name with at least one bracketed labelhash, which is kept; the other labels are normalized
/// one by one.
fn normalize_bracketed_route_name(
    name: &str,
) -> Result<NormalizedRouteNameInput, RouteNameNormalizationError> {
    let mut labels = Vec::new();
    for label in name.split('.') {
        if let Some(hex) = bracketed_label(label) {
            if hex.bytes().any(|byte| byte.is_ascii_uppercase()) {
                return Err(RouteNameNormalizationError {
                    message: format!("bracketed labelhash {label} must be lowercase hex"),
                });
            }
            let labelhash = label_hash(label);
            // Namespace inference reads `eth` and `base` as text, so they are spelled out.
            let known = ["eth", "base"]
                .into_iter()
                .find(|text| alloy_primitives::keccak256(text.as_bytes()).0 == labelhash);
            labels.push(known.map_or_else(|| label.to_owned(), str::to_owned));
            continue;
        }
        let normalized = bigname_domain::normalization::normalize_label_under_suffix(label, &[])
            .map_err(|error| RouteNameNormalizationError {
                message: error.message().to_owned(),
            })?;
        labels.push(normalized.normalized_name);
    }
    let normalized_name = labels.join(".");
    Ok(NormalizedRouteNameInput {
        namespace: infer_resolution_namespace(&normalized_name),
        corrected_input_normalization: name != normalized_name,
        normalized_name,
    })
}

pub(crate) const PROFILE_FALLBACK_RECORD_KEYS: &[&str] = &[
    "addr:60",
    "avatar",
    "contenthash",
    "text:description",
    "text:url",
    "text:email",
];

#[cfg(test)]
mod tests {
    use super::*;
    use bigname_domain::name_input::{MAX_NAME_INPUT_BYTES, MAX_NAME_INPUT_LABEL_BYTES};

    fn bracketed(label: &str) -> String {
        format!(
            "[{}]",
            alloy_primitives::hex::encode(alloy_primitives::keccak256(label.as_bytes()))
        )
    }

    #[test]
    fn a_bracketed_label_addresses_its_node() {
        let input = normalize_inferred_route_name(&format!("{}.Alpha.eth", bracketed("x")))
            .expect("bracketed name parses");
        assert_eq!(input.namespace, bigname_storage::ENS_NAMESPACE);
        assert_eq!(
            input.normalized_name,
            format!("{}.alpha.eth", bracketed("x"))
        );
        assert!(input.corrected_input_normalization);
        assert_eq!(
            input.logical_name_id("ens"),
            bigname_storage::logical_name_id_for_name("ens", "x.alpha.eth")
        );
    }

    #[test]
    fn a_bracketed_suffix_label_is_read_as_its_text() {
        let input = normalize_inferred_route_name(&format!(
            "alice.{}.{}",
            bracketed("base"),
            bracketed("eth")
        ))
        .expect("bracketed name parses");
        assert_eq!(input.namespace, BASENAMES_NAMESPACE);
        assert_eq!(input.normalized_name, "alice.base.eth");

        let input =
            normalize_inferred_route_name(&format!("{}.{}.eth", bracketed("x"), bracketed("base")))
                .expect("bracketed name parses");
        assert_eq!(input.namespace, BASENAMES_NAMESPACE);
        assert_eq!(
            input.logical_name_id("basenames"),
            bigname_storage::logical_name_id_for_name("basenames", "x.base.eth")
        );
    }

    /// A valid name of exactly `len` bytes under `eth`: labels of `unit` up to 63 bytes, the
    /// last one padded with `a` to the exact length.
    fn name_of_len(len: usize, unit: char) -> String {
        let body_len = len - ".eth".len();
        let mut name = String::with_capacity(len);
        let mut label_len = 0;
        while name.len() + unit.len_utf8() <= body_len {
            if label_len + unit.len_utf8() > 63 {
                name.push('.');
                label_len = 0;
                continue;
            }
            name.push(unit);
            label_len += unit.len_utf8();
        }
        while name.len() < body_len {
            name.push('a');
        }
        name.push_str(".eth");
        assert_eq!(name.len(), len);
        assert!(
            !name.contains(".."),
            "{len} bytes of {unit} leave an empty label"
        );
        name
    }

    #[test]
    fn byte_bound_on_route_names() {
        let bound_message = format!("name must be at most {MAX_NAME_INPUT_BYTES} bytes");

        for unit in ['a', 'é'] {
            let at_bound = name_of_len(MAX_NAME_INPUT_BYTES, unit);
            let input = normalize_inferred_route_name(&at_bound).expect("a name at the bound");
            assert_eq!(input.normalized_name, at_bound);
            assert!(!input.corrected_input_normalization);
        }

        let over_bound = name_of_len(MAX_NAME_INPUT_BYTES + 1, 'a');
        assert_eq!(
            normalize_inferred_route_name(&over_bound),
            Err(RouteNameNormalizationError {
                message: bound_message.clone(),
            })
        );

        // The bound comes before the bracketed-label branch.
        let label = bracketed("x");
        let over_bound = format!(
            "{label}.{}",
            name_of_len(MAX_NAME_INPUT_BYTES - label.len(), 'a')
        );
        assert_eq!(over_bound.len(), MAX_NAME_INPUT_BYTES + 1);
        assert_eq!(
            normalize_inferred_route_name(&over_bound),
            Err(RouteNameNormalizationError {
                message: bound_message,
            })
        );

        assert_eq!(
            normalize_inferred_route_name(""),
            Err(RouteNameNormalizationError {
                message: "name must not be empty".to_owned(),
            })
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
    fn label_bound_on_route_names() {
        let label_message =
            format!("name label must be at most {MAX_NAME_INPUT_LABEL_BYTES} bytes");

        let at_bound = format!("{}.eth", mapped_label(MAX_NAME_INPUT_LABEL_BYTES));
        let input = normalize_inferred_route_name(&at_bound).expect("a label at the bound");
        assert_eq!(input.normalized_name, format!("{}.eth", "a".repeat(254)));
        assert!(input.corrected_input_normalization);

        // An ASCII label at the bound reaches the normalizer and fails the DNS label length.
        let ascii = format!("{}.eth", "a".repeat(MAX_NAME_INPUT_LABEL_BYTES));
        assert_eq!(
            normalize_inferred_route_name(&ascii),
            Err(RouteNameNormalizationError {
                message: "name label exceeds DNS length".to_owned(),
            })
        );

        let over_bound = format!("{}.eth", mapped_label(MAX_NAME_INPUT_LABEL_BYTES + 1));
        assert_eq!(
            normalize_inferred_route_name(&over_bound),
            Err(RouteNameNormalizationError {
                message: label_message.clone(),
            })
        );
        let over_bound = format!(
            "{}.{}.eth",
            bracketed("x"),
            mapped_label(MAX_NAME_INPUT_LABEL_BYTES + 1)
        );
        assert_eq!(
            normalize_inferred_route_name(&over_bound),
            Err(RouteNameNormalizationError {
                message: label_message,
            })
        );

        // Every label under the label bound, the whole name over the name bound.
        let label = mapped_label(1000);
        let over_total = format!("{}.eth", [label.as_str(); 5].join("."));
        assert!(over_total.len() > MAX_NAME_INPUT_BYTES);
        assert_eq!(
            normalize_inferred_route_name(&over_total),
            Err(RouteNameNormalizationError {
                message: format!("name must be at most {MAX_NAME_INPUT_BYTES} bytes"),
            })
        );

        // Only `.` separates labels. Another full stop is a disallowed character.
        let error = normalize_inferred_route_name("alpha\u{3002}eth").expect_err("disallowed");
        assert!(!error.message.contains("at most"), "{}", error.message);
    }
}
