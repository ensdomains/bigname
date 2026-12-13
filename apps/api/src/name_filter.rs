pub(crate) fn normalize_name_prefix(prefix: &str) -> bigname_domain::normalization::Result<String> {
    refuse_over_bound(prefix)?;
    let (normalization_input, append_label_boundary) = prefix
        .strip_suffix('.')
        .filter(|prefix_without_dot| {
            !prefix_without_dot.is_empty() && !prefix_without_dot.ends_with('.')
        })
        .map_or((prefix, false), |prefix_without_dot| {
            (prefix_without_dot, true)
        });
    let mut normalized_prefix =
        bigname_domain::normalization::normalize_name(normalization_input)?.normalized_name;
    if append_label_boundary {
        normalized_prefix.push('.');
    }
    Ok(normalized_prefix)
}

pub(crate) fn normalize_name_contains(
    fragment: &str,
) -> bigname_domain::normalization::Result<String> {
    refuse_over_bound(fragment)?;
    let (normalization_input, prepend_label_boundary) = fragment
        .strip_prefix('.')
        .filter(|fragment_without_dot| {
            !fragment_without_dot.is_empty() && !fragment_without_dot.starts_with('.')
        })
        .map_or((fragment, false), |fragment_without_dot| {
            (fragment_without_dot, true)
        });
    let mut normalized_fragment = normalize_name_prefix(normalization_input)?;
    if prepend_label_boundary {
        normalized_fragment.insert(0, '.');
    }
    Ok(normalized_fragment)
}

fn refuse_over_bound(input: &str) -> bigname_domain::normalization::Result<()> {
    match bigname_domain::name_input::exceeded_name_input_bound(input) {
        Some(bound) => {
            Err(bigname_domain::normalization::EnsNameNormalizationError::new(bound.message()))
        }
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::{normalize_name_contains, normalize_name_prefix};
    use bigname_domain::name_input::{MAX_NAME_INPUT_BYTES, MAX_NAME_INPUT_LABEL_BYTES};

    /// A valid ASCII name of exactly `len` bytes: 63-letter labels under `eth`.
    fn ascii_name_of_len(len: usize) -> String {
        let mut name = (0..len - ".eth".len())
            .map(|index| if index % 64 == 63 { '.' } else { 'a' })
            .collect::<String>();
        name.push_str(".eth");
        name
    }

    #[test]
    fn byte_bound_on_name_query_fragments() {
        let at_bound = ascii_name_of_len(MAX_NAME_INPUT_BYTES);
        assert_eq!(at_bound.len(), MAX_NAME_INPUT_BYTES);
        let over_bound = ascii_name_of_len(MAX_NAME_INPUT_BYTES + 1);
        assert_eq!(over_bound.len(), MAX_NAME_INPUT_BYTES + 1);
        let bound_text = format!("at most {MAX_NAME_INPUT_BYTES} bytes");

        for normalize in [normalize_name_prefix, normalize_name_contains] {
            assert_eq!(
                normalize(&at_bound).expect("a fragment at the bound"),
                at_bound
            );
            let error = normalize(&over_bound).expect_err("a fragment over the bound");
            assert!(error.message().contains(&bound_text), "{}", error.message());
        }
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
    fn label_bound_on_name_query_fragments() {
        let at_bound = format!("{}.eth", mapped_label(MAX_NAME_INPUT_LABEL_BYTES));
        let over_bound = format!("{}.eth", mapped_label(MAX_NAME_INPUT_LABEL_BYTES + 1));
        let bound_text = format!("at most {MAX_NAME_INPUT_LABEL_BYTES} bytes");

        for normalize in [normalize_name_prefix, normalize_name_contains] {
            assert_eq!(
                normalize(&at_bound).expect("a label at the bound"),
                format!("{}.eth", "a".repeat(254))
            );
            let error = normalize(&over_bound).expect_err("a label over the bound");
            assert!(error.message().contains(&bound_text), "{}", error.message());
        }
    }

    // A contains fragment is normalized as a name, so it must be valid on its own. Some
    // substrings of valid names are therefore not admissible queries, while a valid fragment
    // matches wherever its bytes occur, including inside a longer emoji sequence.
    #[test]
    fn contains_fragments_must_be_valid_names_on_their_own() {
        for name in ["नमस्ते.eth", "👨\u{200d}💻.eth", "👍🏽.eth"] {
            let normalized = bigname_domain::normalization::normalize_name(name)
                .expect("the indexed name is valid")
                .normalized_name;
            assert_eq!(normalized, name, "{name} is stored as written");
        }
        for (fragment, inside) in [
            // Ends with the virama combining mark; the mark stays attached to its base.
            ("स\u{94d}", "नमस्ते.eth"),
            ("ते", "नमस्ते.eth"),
            // Each emoji of a ZWJ sequence, and the base of a skin-tone sequence.
            ("👨", "👨\u{200d}💻.eth"),
            ("💻", "👨\u{200d}💻.eth"),
            ("👍", "👍🏽.eth"),
        ] {
            let normalized = normalize_name_contains(fragment).expect("admissible fragment");
            assert_eq!(normalized, fragment);
            assert!(inside.contains(&normalized), "{fragment} inside {inside}");
        }
        for (fragment, inside) in [
            // A leading combining mark cannot start a name.
            ("\u{94d}ते", "नमस्ते.eth"),
            ("\u{94d}", "नमस्ते.eth"),
            // A joiner or a lone skin-tone modifier is not a valid name.
            ("\u{200d}", "👨\u{200d}💻.eth"),
            ("👨\u{200d}", "👨\u{200d}💻.eth"),
            ("\u{200d}💻", "👨\u{200d}💻.eth"),
            ("🏽", "👍🏽.eth"),
        ] {
            assert!(
                inside.contains(fragment),
                "{fragment:?} is a substring of {inside}"
            );
            assert!(
                normalize_name_contains(fragment).is_err(),
                "{fragment:?} is not an admissible fragment"
            );
        }
    }
}
