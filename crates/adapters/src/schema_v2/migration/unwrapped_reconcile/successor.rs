use alloy_primitives::{Address, U256};
use alloy_sol_types::{SolEvent, sol};
use uuid::Uuid;

use super::*;

sol! {
    event TransferSingle(address indexed operator, address indexed from, address indexed to, uint256 id, uint256 value);
    event EACRolesChanged(uint256 indexed resource, address indexed account, uint256 oldRoleBitmap, uint256 newRoleBitmap);
}

pub(super) fn complete_successor(
    boundary: &NormalizedEvent,
    output: &BatchOutput,
    raws: &[RawLogInput],
    controller: &str,
) -> bool {
    let proof = || -> Option<()> {
        let registration = output.normalized_events.iter().find(|event| {
            event.source_family == "ens_v2_registry_l1"
                && event.event_kind == "RegistrationGranted"
                && event.logical_name_id == boundary.logical_name_id
                && event.block_hash == boundary.block_hash
                && event.transaction_hash == boundary.transaction_hash
                && event.log_index == boundary.log_index
        })?;
        let token = registration.after_state["token_id"]
            .as_str()?
            .parse::<U256>()
            .ok()?;
        let owner = registration.after_state["registrant"]
            .as_str()?
            .parse::<Address>()
            .ok()?;
        let controller = controller.parse::<Address>().ok()?;
        let emitter = registration.raw_fact_ref["emitting_address"].as_str()?;
        let resource = boundary.after_state["successor_binding"]["resource_id"]
            .as_str()?
            .parse::<Uuid>()
            .ok()?;
        let mut mints = Vec::new();
        let mut grants = Vec::new();
        let mut successor_raws = raws
            .iter()
            .filter(|raw| {
                raw.chain_id == boundary.chain_id
                    && same_transaction(boundary, raw)
                    && raw.emitting_address.eq_ignore_ascii_case(emitter)
                    && Some(raw.log_index) > registration.log_index
            })
            .collect::<Vec<_>>();
        successor_raws.sort_by_key(|raw| raw.log_index);
        for raw in successor_raws {
            if let Some(mint) = decode::<TransferSingle>(raw).ok()? {
                if mint.id == token {
                    if mint.operator != controller
                        || mint.from != Address::ZERO
                        || mint.to != owner
                        || mint.value != U256::from(1)
                    {
                        return None;
                    }
                    mints.push(raw.log_index);
                }
            } else if let Some(grant) = decode::<EACRolesChanged>(raw).ok()?
                && grant.resource == token
            {
                if grant.account != owner
                    || grant.oldRoleBitmap != U256::ZERO
                    || grant.newRoleBitmap == U256::ZERO
                {
                    return None;
                }
                if !output.normalized_events.iter().any(|event| {
                    event.source_family == "ens_v2_registry_l1"
                        && event.event_kind == "PermissionChanged"
                        && event.resource_id == Some(resource)
                        && same_position(event, raw)
                }) {
                    return None;
                }
                grants.push(raw.log_index);
            }
            if !mints.is_empty() && !grants.is_empty() {
                break;
            }
        }
        let ([mint], [grant]) = (mints.as_slice(), grants.as_slice()) else {
            return None;
        };
        // A registration mints before it links the token to its resource
        // (upstream: .refs/ens_v2_mainnet_20261002/contracts/src/registry/PermissionedRegistry.sol:L501-L506 @ ens_v2_mainnet_20261002@4f47cbcc)
        // or after the role grant
        // (upstream: .refs/ens_v2_sepolia_20261207/contracts/src/registry/PermissionedRegistry.sol:L503-L516 @ ens_v2_sepolia_20261207@2d1a5f27).
        // Both emit one `TokenResource` per registration, so the proof counts the resource's
        // links from the registration to the end of its transaction, past its last required
        // event, and then checks the one link's position.
        let links = output
            .normalized_events
            .iter()
            .filter(|event| {
                event.source_family == "ens_v2_registry_l1"
                    && event.event_kind == "TokenResourceLinked"
                    && event.resource_id == Some(resource)
                    && event.block_hash == boundary.block_hash
                    && event.transaction_hash == boundary.transaction_hash
                    && event
                        .log_index
                        .is_some_and(|log| Some(log) > registration.log_index)
            })
            .collect::<Vec<_>>();
        let [link] = links.as_slice() else {
            return None;
        };
        // The link precedes the grant, and follows the mint when the mint comes first.
        let linked = link.log_index?;
        if linked >= *grant || (mint < grant && linked <= *mint) {
            return None;
        }
        (link.after_state["token_id"]
            .as_str()?
            .parse::<U256>()
            .ok()?
            == token)
            .then_some(())
    };
    proof().is_some()
}

pub(super) fn decode<T: SolEvent>(raw: &RawLogInput) -> Result<Option<T>, ()> {
    if raw
        .topics
        .first()
        .is_none_or(|topic| topic != &format!("{:#x}", T::SIGNATURE_HASH))
    {
        return Ok(None);
    }
    crate::evm_abi::decode_event_log::<T>(&raw.topics, &raw.data, "unwrapped cleanup proof")
        .map(Some)
        .map_err(|_| ())
}
