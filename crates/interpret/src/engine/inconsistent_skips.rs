//! The event logs a committed batch skipped because they contradict themselves or their
//! emitter's own earlier logs. Each gets one warning, and the batch outcome counts them by the
//! check that failed. The outcome also counts the ENSv1→ENSv2 migration boundaries the batch
//! kept as candidates, by the clause that refused them.
use std::collections::BTreeMap;

use bigname_adapters::schema_v2::{DecodeSkip, MigrationCandidateEffect};

pub(super) fn refusals(effects: &[MigrationCandidateEffect]) -> BTreeMap<String, u64> {
    let mut counts = BTreeMap::new();
    for effect in effects
        .iter()
        .filter(|effect| effect.effect_kind == "activation_refusal")
    {
        let clause = effect.proposed_effect["clause"]
            .as_str()
            .unwrap_or_default();
        *counts.entry(clause.to_owned()).or_default() += 1;
    }
    counts
}

pub(super) fn report(chain_id: &str, skips: &[DecodeSkip]) -> BTreeMap<&'static str, u64> {
    let mut counts = BTreeMap::new();
    for skip in skips {
        let Some(site) = skip.inconsistency_site else {
            continue;
        };
        tracing::warn!(
            chain_id,
            block_number = skip.block_number,
            block_hash = %skip.block_hash,
            transaction_hash = %skip.transaction_hash,
            log_index = skip.log_index,
            emitting_address = %skip.emitting_address,
            source_family = %skip.source_family,
            site,
            decode_context = %skip.decode_context,
            "skipped an inconsistent event log from an emitter no manifest declares"
        );
        *counts.entry(site).or_default() += 1;
    }
    counts
}

#[cfg(test)]
mod tests {
    use super::*;

    fn skip(log_index: i64, inconsistency_site: Option<&'static str>) -> DecodeSkip {
        DecodeSkip {
            chain_id: "test-chain".to_owned(),
            block_hash: "block-1".to_owned(),
            block_number: 1,
            transaction_hash: "transaction-1".to_owned(),
            log_index,
            emitting_address: "0x0000000000000000000000000000000000000042".to_owned(),
            source_family: "ens_v2_registry_l1".to_owned(),
            selection_topic0: "0x01".to_owned(),
            match_all: false,
            decode_context: "context".to_owned(),
            inconsistency_site,
        }
    }

    #[test]
    fn counts_only_activation_refusals_by_clause() {
        let effect = |kind: &str, clause: &str| MigrationCandidateEffect {
            effect_identity: format!("{kind}:{clause}"),
            migration_correlation_ids: vec!["correlation".to_owned()],
            correlation_kind: "authority_transition".to_owned(),
            effect_kind: kind.to_owned(),
            proposed_effect: serde_json::json!({"clause": clause}),
            evidence_refs: serde_json::json!([]),
            chain_id: "test-chain".to_owned(),
            block_number: 1,
            block_hash: "block-1".to_owned(),
            transaction_hash: "transaction-1".to_owned(),
            transaction_index: 0,
            log_index: 0,
            canonicality_state: "canonical".to_owned(),
            consumer_visibility: "candidate".to_owned(),
        };
        let counts = refusals(&[
            effect("activation_refusal", "a"),
            effect("surface_binding_transition", "a"),
            effect("activation_refusal", "b"),
            effect("activation_refusal", "a"),
        ]);
        assert_eq!(
            counts,
            BTreeMap::from([("a".to_owned(), 2), ("b".to_owned(), 1)])
        );
    }

    #[test]
    fn counts_only_inconsistent_skips_by_site() {
        let counts = report(
            "test-chain",
            &[
                skip(0, None),
                skip(1, Some("label_hash_mismatch")),
                skip(2, Some("token_resource_conflict")),
                skip(3, Some("label_hash_mismatch")),
            ],
        );
        assert_eq!(
            counts,
            BTreeMap::from([("label_hash_mismatch", 2), ("token_resource_conflict", 1)])
        );
    }
}
