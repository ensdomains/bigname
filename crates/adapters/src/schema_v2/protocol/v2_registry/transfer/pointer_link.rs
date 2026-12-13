//! The pointers a registration set before its token had a resource, restated at the
//! `TokenResource` log that links it.
//!
//! After `LabelRegistered`, a registry built at 2026-12-07 contracts-v2 emits a registration's
//! `SubregistryUpdated` and `ResolverUpdated` before its `TokenResource`, role grant and mint.
//! Earlier registries emitted the mint, `TokenResource` and the role grant first, so their
//! pointer logs already carried the resource.
//! (upstream: .refs/ens_v2_sepolia_20261207/contracts/src/registry/PermissionedRegistry.sol:L500-L518 @ ens_v2_sepolia_20261207@2d1a5f27)
//! (upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L500-L513 @ ens_v2_sepolia_20261001@07e55a05)
//! The early pointer rows keep their name, or shadow name, but have no resource, and Project
//! keys a pointer by resource. When the link gives a pending registration its resource, each
//! pointer the token holds is restated with the resource, as a name transition restates them.
//! The restatement takes the name the pointer log's own row took: the token's name, else its
//! shadow name, else none, for a token in a registry nothing mounts. The restated row carries
//! no `sender`, so a restore treats it as a restatement, not as a write of the resolver link.
//! It is scoped like the pointer log it restates, so a later write of that pointer on the
//! resource reads it as its before-state, as it reads the pointer log in the mint-first order.
//! History read by registration (`registration_id`, or a name's or an address's
//! `scope=registration`) cannot admit the pointer log's row, which has no resource, and lists
//! this row instead. History read by a name or its resources (`scope=both`, `/v1/events?name=`
//! and `?address=`) lists the pointer log's row only by its name, so it lists this row when it
//! does not read that name: for a token with no name, or for a registration read under a later
//! name once its registry is mounted somewhere else. An address walk's `scope=both` keeps this row
//! for a token with no name only. History read by contract or resolver lists the pointer log's
//! row and leaves this row out, as do a name's `scope=name` history and the stored event counts.
use serde_json::json;

use crate::{
    evm_abi::{decode_event_log, u256_word_hex},
    schema_v2::{
        catalog::Selected,
        model::RawLogInput,
        protocol::{EventDraft, Interpreted},
        state::State,
    },
};

use super::super::TokenResource;

/// The identity marker of a restated pointer. `crates/storage/src/history/count_contract.rs`
/// repeats it to leave the row out of product history.
const POINTER_RESTATEMENT: &str = "linked-restatement";

pub(in super::super) fn token_resource(
    selected: &Selected,
    raw: &RawLogInput,
    state: &mut State,
) -> anyhow::Result<Interpreted> {
    let event = decode_event_log::<TokenResource>(
        &raw.topics,
        &raw.data,
        "TokenResource log is malformed",
    )?;
    let token_id = u256_word_hex(event.tokenId);
    let pending = state
        .v2_token(&raw.emitting_address, &token_id)
        .is_some_and(|token| token.resource_id.is_none());
    let mut output = super::token_resource(selected, raw, state)?;
    if pending {
        restate_pointers(&mut output, state, raw, &token_id);
    }
    Ok(output)
}

fn restate_pointers(output: &mut Interpreted, state: &State, raw: &RawLogInput, token_id: &str) {
    let Some(token) = state.v2_token(&raw.emitting_address, token_id) else {
        return;
    };
    if token.registration.is_none() {
        return;
    }
    let resource_id = token.resource_id;
    let logical_name_id = token
        .name
        .map(|name| name.logical_name_id)
        .or_else(|| token.shadow_name.map(|name| name.logical_name_id));
    let emitter = raw.emitting_address.to_ascii_lowercase();
    for (event_kind, field, target, pointer_log) in [
        (
            "ResolverChanged",
            "resolver",
            token.resolver,
            "ResolverUpdated",
        ),
        (
            "SubregistryChanged",
            "subregistry",
            token.subregistry,
            "SubregistryUpdated",
        ),
    ] {
        let Some(target) = target else { continue };
        output.events.push(EventDraft {
            event_kind: event_kind.to_owned(),
            logical_name_id: logical_name_id.clone(),
            resource_id,
            identity_suffix: format!("{event_kind}:{POINTER_RESTATEMENT}:{token_id}"),
            explicit_before: Some(json!({})),
            after_state: json!({"source_event":"TokenResource","token_id":token_id,(field):target}),
            state_scope: format!("{emitter}:-:{token_id}:-:{pointer_log}"),
        });
    }
}
