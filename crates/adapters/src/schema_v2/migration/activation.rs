use std::collections::BTreeSet;

use alloy_primitives::{B256, keccak256};
use anyhow::Context;
use serde_json::json;

use super::UnwrappedVerdict;
use crate::schema_v2::{
    BatchOutput, MigrationAuthorityTransition, MigrationCandidateEffect, NormalizedEvent,
};

const ACTIVATED: &str = "activated";
const CANDIDATE: &str = "candidate";
const AUTHORITY_TRANSITION: &str = "authority_transition";
const SURFACE_BINDING_TRANSITION: &str = "surface_binding_transition";
const ACTIVATION_REFUSAL: &str = "activation_refusal";
const NO_VERDICT: &str = "cleanup proof evaluated for the boundary";
const ETH_NAME_AND_CLEANUP: &str = "registration of the label's .eth name with a recorded cleanup";

/// Stores one activation refusal for each unlocked-controller boundary that does not name the
/// `.eth` name of its token's label with a recorded cleanup, and for each unwrapped boundary
/// whose cleanup the same pass did not prove, so its group stays a candidate.
pub(in crate::schema_v2) fn refuse_unproven_unlocked(
    boundaries: &[NormalizedEvent],
    verdicts: &[UnwrappedVerdict],
    output: &mut BatchOutput,
) -> anyhow::Result<()> {
    for boundary in boundaries {
        let path = boundary.after_state["migration_path"]
            .as_str()
            .unwrap_or_default();
        if !matches!(path, "unwrapped" | "unlocked_wrapped") {
            continue;
        }
        let (clause, refusal) = if !names_label_with_cleanup(boundary) {
            (ETH_NAME_AND_CLEANUP, "unlocked_registration_unmatched")
        } else if path == "unwrapped" {
            let verdict = verdicts.iter().find(|verdict| {
                boundary.block_hash.as_deref() == Some(&verdict.block_hash)
                    && boundary.transaction_hash.as_deref() == Some(&verdict.transaction_hash)
                    && boundary.logical_name_id.as_deref() == Some(&verdict.logical_name_id)
                    && boundary.after_state["predecessor_binding"]["predecessor_cleanup"]
                        ["log_index"]
                        .as_i64()
                        == verdict.cleanup_log
            });
            let Some(clause) = verdict.map_or(Some(NO_VERDICT), |verdict| verdict.refusal) else {
                continue;
            };
            (clause, "unwrapped_cleanup_unproven")
        } else {
            continue;
        };
        let [id] = boundary.migration_correlation_ids.as_slice() else {
            continue;
        };
        output
            .migration_candidate_identity_effects
            .push(MigrationCandidateEffect {
                effect_identity: format!("migration-activation-refusal:{id}:{clause}"),
                migration_correlation_ids: vec![id.clone()],
                correlation_kind: AUTHORITY_TRANSITION.to_owned(),
                effect_kind: ACTIVATION_REFUSAL.to_owned(),
                proposed_effect: json!({
                    "logical_name_id": boundary.logical_name_id,
                    "boundary_event_identity": boundary.event_identity,
                    "migration_path": path,
                    "refusal": refusal,
                    "clause": clause,
                }),
                evidence_refs: boundary.after_state["evidence"].clone(),
                chain_id: boundary.chain_id.clone(),
                block_number: boundary.block_number.context("boundary has no block")?,
                block_hash: boundary
                    .block_hash
                    .clone()
                    .context("boundary has no block hash")?,
                transaction_hash: boundary
                    .transaction_hash
                    .clone()
                    .context("boundary has no transaction")?,
                transaction_index: boundary
                    .transaction_index
                    .context("boundary has no transaction index")?,
                log_index: boundary.log_index.context("boundary has no log index")?,
                canonicality_state: boundary.canonicality_state.clone(),
                consumer_visibility: CANDIDATE.to_owned(),
            });
    }
    Ok(())
}

/// Materializes visibility only after every correlation path has finished assembling the batch.
/// The public test seam below deliberately calls this exact implementation again, which makes
/// production/seam byte equality an idempotence check instead of a second activation path.
pub(super) fn activate_complete_groups(output: &mut BatchOutput) {
    let authority_ids = authority_correlation_ids(output);
    let mut complete_ids = all_correlation_ids(output);
    for id in &authority_ids {
        complete_ids.remove(id);
    }

    let mut transitions = Vec::new();
    for id in authority_ids {
        if let Some(transition) = complete_authority_transition(output, &id) {
            complete_ids.insert(id);
            transitions.push(transition);
        }
    }
    transitions.sort_by(|left, right| {
        (
            &left.chain_id,
            left.block_number,
            left.transaction_index,
            left.log_index,
            &left.migration_correlation_id,
        )
            .cmp(&(
                &right.chain_id,
                right.block_number,
                right.transaction_index,
                right.log_index,
                &right.migration_correlation_id,
            ))
    });

    for event in &mut output.normalized_events {
        if !event.migration_correlation_ids.is_empty()
            && all_complete(&event.migration_correlation_ids, &complete_ids)
        {
            event.consumer_visibility = ACTIVATED.to_owned();
            if event.event_kind == "MigrationApplied" {
                event.after_state["consumer_visibility"] = ACTIVATED.into();
                event.after_state["candidate_authority_transition"] = false.into();
            }
        }
    }
    for association in &mut output.migration_event_associations {
        if complete_ids.contains(&association.migration_correlation_id) {
            association.consumer_visibility = ACTIVATED.to_owned();
        }
    }
    for association in &mut output.migration_discovery_associations {
        if complete_ids.contains(&association.migration_correlation_id) {
            association.consumer_visibility = ACTIVATED.to_owned();
        }
    }
    // Candidate-effect tables are diagnostic evidence and their storage contract is
    // candidate-only. Activated normalized rows and associations carry visibility; the effect
    // payload remains the deterministic source from which the transition is materialized.
    output.migration_authority_transitions = transitions;
}

/// Whether the boundary names `<label>.eth` for its predecessor token's label and records the
/// registrar cleanup.
fn names_label_with_cleanup(boundary: &NormalizedEvent) -> bool {
    let predecessor = &boundary.after_state["predecessor_binding"];
    let eth = keccak256([[0_u8; 32], keccak256(b"eth").0].concat());
    predecessor["predecessor_cleanup"].is_object()
        && predecessor["resource"]["labelhash"]
            .as_str()
            .and_then(|label| label.parse::<B256>().ok())
            .is_some_and(|label| {
                boundary.logical_name_id.as_deref()
                    == Some(&format!("ens:{:#x}", keccak256([eth.0, label.0].concat())))
            })
}

fn authority_correlation_ids(output: &BatchOutput) -> BTreeSet<String> {
    output
        .migration_candidate_identity_effects
        .iter()
        .filter(|effect| effect.correlation_kind == AUTHORITY_TRANSITION)
        .flat_map(|effect| effect.migration_correlation_ids.iter().cloned())
        .chain(
            output
                .migration_event_associations
                .iter()
                .filter(|association| association.correlation_kind == AUTHORITY_TRANSITION)
                .map(|association| association.migration_correlation_id.clone()),
        )
        .chain(
            output
                .normalized_events
                .iter()
                .filter(|event| event.event_kind == "MigrationApplied")
                .flat_map(|event| event.migration_correlation_ids.iter().cloned()),
        )
        .collect()
}

fn all_correlation_ids(output: &BatchOutput) -> BTreeSet<String> {
    output
        .normalized_events
        .iter()
        .flat_map(|event| event.migration_correlation_ids.iter().cloned())
        .chain(
            output
                .migration_event_associations
                .iter()
                .map(|association| association.migration_correlation_id.clone()),
        )
        .chain(
            output
                .migration_discovery_associations
                .iter()
                .map(|association| association.migration_correlation_id.clone()),
        )
        .chain(
            output
                .migration_candidate_identity_effects
                .iter()
                .chain(&output.migration_candidate_discovery_effects)
                .flat_map(|effect| effect.migration_correlation_ids.iter().cloned()),
        )
        .collect()
}

fn complete_authority_transition(
    output: &BatchOutput,
    correlation_id: &str,
) -> Option<MigrationAuthorityTransition> {
    if output
        .migration_candidate_identity_effects
        .iter()
        .any(|effect| {
            effect.effect_kind == ACTIVATION_REFUSAL
                && effect
                    .migration_correlation_ids
                    .iter()
                    .any(|id| id == correlation_id)
        })
    {
        return None;
    }
    let effects = output
        .migration_candidate_identity_effects
        .iter()
        .filter(|effect| {
            effect.correlation_kind == AUTHORITY_TRANSITION
                && effect.effect_kind == SURFACE_BINDING_TRANSITION
                && effect.migration_correlation_ids == [correlation_id]
        })
        .collect::<Vec<_>>();
    let [effect] = effects.as_slice() else {
        return None;
    };
    let boundaries = output
        .normalized_events
        .iter()
        .filter(|event| {
            event.event_kind == "MigrationApplied"
                && event.migration_correlation_ids == [correlation_id]
        })
        .collect::<Vec<_>>();
    let [boundary] = boundaries.as_slice() else {
        return None;
    };
    let mut candidate_boundary_payload = boundary.after_state.clone();
    if boundary.consumer_visibility == ACTIVATED {
        candidate_boundary_payload["consumer_visibility"] = CANDIDATE.into();
        candidate_boundary_payload["candidate_authority_transition"] = true.into();
    }
    if effect.proposed_effect != candidate_boundary_payload {
        return None;
    }

    let proposed = &effect.proposed_effect;
    let logical_name_id = proposed.get("logical_name_id")?.as_str()?;
    let predecessor = proposed.get("predecessor_binding")?;
    let successor = proposed.get("successor_binding")?;
    let successor_binding_id = successor.get("binding_id")?.as_str()?.parse().ok()?;
    let successor_resource_id = successor.get("resource_id")?.as_str()?.parse().ok()?;
    let successor_arm = successor.get("authority_epoch")?.as_str()?;
    let matching_successors = output
        .surface_bindings
        .iter()
        .filter(|binding| {
            binding.surface_binding_id == successor_binding_id
                && binding.resource_id == successor_resource_id
                && binding.logical_name_id == logical_name_id
                && binding.authority_arm == successor_arm
        })
        .count();
    if matching_successors != 1 {
        return None;
    }

    Some(MigrationAuthorityTransition {
        boundary_event_identity: boundary.event_identity.clone(),
        migration_correlation_id: correlation_id.to_owned(),
        logical_name_id: logical_name_id.to_owned(),
        predecessor_selector: predecessor.clone(),
        expected_predecessor_arm: predecessor.get("authority_epoch")?.as_str()?.to_owned(),
        successor_surface_binding_id: successor_binding_id,
        successor_resource_id,
        successor_arm: successor_arm.to_owned(),
        chain_id: effect.chain_id.clone(),
        block_number: effect.block_number,
        transaction_index: effect.transaction_index,
        log_index: effect.log_index,
    })
}

fn all_complete(ids: &[String], complete: &BTreeSet<String>) -> bool {
    ids.iter().all(|id| complete.contains(id))
}

#[cfg(any(test, feature = "test-activation"))]
pub fn inject_activated_transition_for_test(output: &mut BatchOutput) -> anyhow::Result<()> {
    activate_complete_groups(output);
    Ok(())
}
