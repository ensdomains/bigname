use bigname_domain::name_input::MAX_NAME_INPUT_BYTES;

use super::types::PrimaryNameClaimStatus;

/// The projection stores the raw claim spelling plus a marker for whether those bytes were already
/// normalized; it stores no normalized column. When the marker is set the stored bytes are the
/// normalized form and are returned as published, so a later normalizer revision cannot silently
/// restate an already-published name. Otherwise a successful claim normalizes by construction — the
/// projection classifies anything else `invalid_name` — so derive it once here rather than leaving
/// each reader to repair a null or re-derive the rule.
///
/// A successful claim that no longer normalizes is possible only while a normalizer revision is
/// mid-re-derivation, and it is one row's defect. It reads as "no normalized name" so a single row
/// cannot fail a whole page; readers that must state a status report it as `invalid_name`.
pub fn normalized_claim_name(
    claim_status: PrimaryNameClaimStatus,
    claim_name_is_normalized: bool,
    raw_claim_name: Option<&str>,
) -> Option<String> {
    if claim_status != PrimaryNameClaimStatus::Success {
        return None;
    }
    if claim_name_is_normalized {
        return raw_claim_name.map(str::to_owned);
    }
    raw_claim_name
        .filter(|raw_claim_name| raw_claim_name.len() <= MAX_NAME_INPUT_BYTES)
        .and_then(|raw_claim_name| {
            bigname_domain::normalization::normalize_name(raw_claim_name).ok()
        })
        .map(|normalized| normalized.normalized_name)
}

#[cfg(test)]
mod tests {
    use super::{MAX_NAME_INPUT_BYTES, PrimaryNameClaimStatus, normalized_claim_name};

    /// A valid ASCII name of exactly `len` bytes that is not its own normalized form: 63-letter
    /// labels under `eth`, the first letter uppercase.
    fn uppercase_name_of_len(len: usize) -> String {
        let mut name = (0..len - ".eth".len())
            .map(|index| if index % 64 == 63 { '.' } else { 'a' })
            .collect::<String>();
        name.replace_range(0..1, "A");
        name.push_str(".eth");
        assert_eq!(name.len(), len);
        name
    }

    #[test]
    fn byte_bound_on_stored_claim_names() {
        let at_bound = uppercase_name_of_len(MAX_NAME_INPUT_BYTES);
        assert_eq!(
            normalized_claim_name(PrimaryNameClaimStatus::Success, false, Some(&at_bound)),
            Some(at_bound.to_ascii_lowercase())
        );

        let over_bound = uppercase_name_of_len(MAX_NAME_INPUT_BYTES + 1);
        assert_eq!(
            normalized_claim_name(PrimaryNameClaimStatus::Success, false, Some(&over_bound)),
            None
        );
    }
}
