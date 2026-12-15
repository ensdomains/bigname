//! The unwrapped ENSv1→ENSv2 migration of a `.eth` lease whose first observed registrar event
//! was a legacy-controller `NameRenewed`, so its holder is recorded as the zero address. It must
//! reconcile exactly like the same migration of a lease with a known holder when every other
//! clause of the proof holds, and a transfer that is not the migration must still be refused.
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use super::super::zero_owner_migration_fixture as real;
use super::*;

const PROOF_WARNING: &str =
    "unwrapped ENSv1→ENSv2 migration boundary stays a candidate without its cleanup proof";
const PREDECESSOR_CLAUSE: &str = "incoming transfer from the registrar owner";
const EXPIRY_CLAUSE: &str = "lease live at the migration";
const CONTROLLER_CLAUSE: &str =
    "registrar transfers into the controller and from it to the Graveyard, in order";
const REGISTRY_CLAUSE: &str = "ENSv1 registry reclaim, transfer to the Graveyard and record clears";
const NAME_CLAUSE: &str = "ENSv1 predecessor and registrar lease of the name";
const SUCCESSOR_CLAUSE: &str = "complete ENSv2 successor";
const TRANSFER_PAIR_CLAUSE: &str = "incoming and cleanup registrar transfers of the label";
const TERMINAL_PAIR_CLAUSE: &str = "terminal transfer pair ending at the selected cleanup";
const NAMED_TRANSFERS_CLAUSE: &str = "registrar transfers of the lease carry the name and token id";
const ACTIVATION_REFUSAL: &str = "activation_refusal";
/// The controller `unwrapped_input` admits with the `registrar_controller` role.
const CATALOG_CONTROLLER: &str = "0x0000000000000000000000000000000000000098";
/// The ENSv1 registry `unwrapped_input` admits.
const CATALOG_REGISTRY: &str = "0x0000000000000000000000000000000000000099";
const CATALOG_UNWRAPPED_HOLDER: [u8; 20] = [0x51; 20];
const CATALOG_WRAPPED_HOLDER: [u8; 20] = [0x11; 20];
const EARLIER_HOLDER: [u8; 20] = [0x50; 20];
const STRANGER: [u8; 20] = [0x77; 20];
/// The resolver the constructed registry history sets for debut.eth.
const PRIOR_RESOLVER: [u8; 20] = [0x52; 20];
const GRACE_PERIOD: u64 = 90 * 24 * 60 * 60;

/// Every warning logged on the test's thread, as its recorded fields.
#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<BTreeMap<String, String>>>>);

#[derive(Default)]
struct Fields(BTreeMap<String, String>);

impl tracing::field::Visit for Fields {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().to_owned(), value.to_owned());
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name().to_owned(), format!("{value:?}"));
    }
}

impl tracing::Subscriber for Warnings {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::WARN
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        self.0.lock().expect("warning lock").push(fields.0);
    }

    fn enter(&self, _: &tracing::span::Id) {}

    fn exit(&self, _: &tracing::span::Id) {}
}

impl Warnings {
    /// The clauses of every missing-proof warning, for every name.
    fn all(&self) -> Vec<String> {
        self.0
            .lock()
            .expect("warning lock")
            .iter()
            .filter(|fields| fields.get("message").map(String::as_str) == Some(PROOF_WARNING))
            .map(|fields| fields.get("clause").cloned().unwrap_or_default())
            .collect()
    }

    /// The clauses of the missing-proof warnings for one name.
    fn clauses(&self, logical_name_id: &str) -> Vec<String> {
        let name = format!("{:?}", Some(logical_name_id));
        self.0
            .lock()
            .expect("warning lock")
            .iter()
            .filter(|fields| {
                fields.get("message").map(String::as_str) == Some(PROOF_WARNING)
                    && fields.get("logical_name_id") == Some(&name)
            })
            .map(|fields| fields.get("clause").cloned().unwrap_or_default())
            .collect()
    }
}

fn interpret_with_warnings(input: BatchInput) -> anyhow::Result<(BatchOutput, Warnings)> {
    let warnings = Warnings::default();
    let output =
        tracing::subscriber::with_default(warnings.clone(), || interpret_test_batch(input))?;
    Ok((output, warnings))
}

fn eth_name(label: &str) -> String {
    let eth = keccak256([[0_u8; 32], keccak256(b"eth").0].concat());
    format!(
        "ens:{:#x}",
        keccak256([eth.0, keccak256(label.as_bytes()).0].concat())
    )
}

/// The resource of the name's ENSv1 registrar lease.
fn lease(output: &BatchOutput, logical_name_id: &str) -> Uuid {
    output
        .normalized_events
        .iter()
        .find(|event| {
            event.source_family == "ens_v1_registrar_l1"
                && event.event_kind == "RegistrationGranted"
                && event.logical_name_id.as_deref() == Some(logical_name_id)
        })
        .and_then(|event| event.resource_id)
        .unwrap_or_else(|| panic!("{logical_name_id}: no registrar lease"))
}

/// The name's lease was granted with no known holder: its first observed registrar event was a
/// controller renewal.
fn assert_no_known_holder(output: &BatchOutput, logical_name_id: &str) {
    let grant = output
        .normalized_events
        .iter()
        .find(|event| {
            event.event_kind == "RegistrationGranted"
                && event.source_family == "ens_v1_registrar_l1"
                && event.logical_name_id.as_deref() == Some(logical_name_id)
        })
        .unwrap_or_else(|| panic!("{logical_name_id}: no synthetic grant"));
    assert_eq!(
        grant.after_state["authority_owner"], ZERO_ADDRESS,
        "{logical_name_id}: the grant records no holder"
    );
}

/// The migration in `block` reconciled for this name: one activated boundary, no ENSv1 binding
/// opened or closed inside it, both registrar transfers kept on the lease, the registry cleanup
/// observations moved onto the lease, and no missing-proof warning.
fn assert_reconciled(output: &BatchOutput, warnings: &Warnings, block: i64, logical: &str) {
    assert_eq!(
        output
            .migration_authority_transitions
            .iter()
            .filter(|transition| transition.logical_name_id == logical)
            .count(),
        1,
        "{logical}: one activated boundary"
    );
    let opened = output
        .surface_bindings
        .iter()
        .filter(|binding| {
            binding.logical_name_id == logical
                && binding.authority_arm == "ens_v1"
                && binding.block_number == block
        })
        .collect::<Vec<_>>();
    assert!(
        opened.is_empty(),
        "{logical}: ENSv1 bindings open inside the migration: {opened:?}"
    );
    let closed = output
        .binding_closures
        .iter()
        .filter(|closure| {
            closure.logical_name_id == logical
                && closure.authority_arm == "ens_v1"
                && closure.block_number == block
        })
        .collect::<Vec<_>>();
    assert!(
        closed.is_empty(),
        "{logical}: ENSv1 bindings closed inside the migration: {closed:?}"
    );
    assert_eq!(
        warnings.clauses(logical),
        Vec::<String>::new(),
        "{logical}: the boundary derived without its proof"
    );
    assert_eq!(
        refusals(output, logical),
        Vec::<String>::new(),
        "{logical}: a proven boundary has no activation refusal"
    );
    let lease = lease(output, logical);
    let migrated = output
        .normalized_events
        .iter()
        .filter(|event| event.block_number == Some(block))
        .collect::<Vec<_>>();
    assert_eq!(
        migrated
            .iter()
            .filter(|event| {
                event.source_family == "ens_v1_registrar_l1"
                    && event.event_kind == "TokenControlTransferred"
                    && event.resource_id == Some(lease)
            })
            .count(),
        2,
        "{logical}: both registrar transfers stay on the lease"
    );
    assert!(
        migrated
            .iter()
            .filter(|event| {
                event.source_family == "ens_v1_registry_l1"
                    && event.event_kind != "PermissionChanged"
                    && event.logical_name_id.as_deref() == Some(logical)
            })
            .all(|event| event.resource_id == Some(lease)),
        "{logical}: registry cleanup observations sit on the lease"
    );
    assert!(
        !migrated.iter().any(|event| {
            event.source_family.starts_with("ens_v1_")
                && event.logical_name_id.as_deref() == Some(logical)
                && matches!(
                    event.event_kind.as_str(),
                    "SurfaceBound" | "SurfaceUnbound" | "AuthorityEpochChanged"
                )
        }),
        "{logical}: no ENSv1 authority change inside the migration"
    );
}

/// The ENSv1 bindings, the effect a missing proof leaves to ordinary interpretation.
fn v1_bindings(output: &BatchOutput) -> Vec<&SurfaceBinding> {
    output
        .surface_bindings
        .iter()
        .filter(|binding| binding.authority_arm == "ens_v1")
        .collect()
}

/// `input` without the ENSv1→ENSv2 migration family, so with nothing to reconcile.
fn without_migration(input: &BatchInput) -> BatchInput {
    let mut ordinary = input.clone();
    let migration = ordinary
        .manifests
        .iter()
        .filter(|manifest| manifest.source_family == "ens_v2_migration_l1")
        .map(|manifest| manifest.manifest_id)
        .collect::<Vec<_>>();
    ordinary
        .manifests
        .retain(|manifest| !migration.contains(&manifest.manifest_id));
    ordinary.admissions.retain(|admission| {
        admission
            .source_manifest_id
            .is_none_or(|id| !migration.contains(&id))
    });
    ordinary
}

/// The proof refused `input` with `clause` and left its ENSv1 bindings to ordinary
/// interpretation.
fn assert_refused(input: BatchInput, logical: &str, clause: &str) -> anyhow::Result<()> {
    let ordinary = interpret_test_batch(without_migration(&input))?;
    let (output, warnings) = interpret_with_warnings(input)?;
    let clauses = warnings.clauses(logical);
    assert!(
        !clauses.is_empty() && clauses.iter().all(|refused| refused == clause),
        "{logical}: expected the missing-proof warning to name {clause:?}, got {clauses:?}"
    );
    assert_eq!(
        v1_bindings(&output),
        v1_bindings(&ordinary),
        "{logical}: a refused proof must leave ordinary interpretation"
    );
    assert_candidate(&output, logical, clause);
    Ok(())
}

/// The clauses of the name's activation refusal rows.
fn refusals(output: &BatchOutput, logical: &str) -> Vec<String> {
    output
        .migration_candidate_identity_effects
        .iter()
        .filter(|effect| {
            effect.effect_kind == ACTIVATION_REFUSAL
                && effect.proposed_effect["logical_name_id"] == logical
        })
        .map(|effect| {
            effect.proposed_effect["clause"]
                .as_str()
                .unwrap_or_default()
                .to_owned()
        })
        .collect()
}

/// The name's boundary stays a candidate with no transition, and one activation refusal row
/// records `clause`.
fn assert_candidate(output: &BatchOutput, logical: &str, clause: &str) {
    let boundaries = output
        .normalized_events
        .iter()
        .filter(|event| {
            event.event_kind == "MigrationApplied"
                && event.logical_name_id.as_deref() == Some(logical)
        })
        .collect::<Vec<_>>();
    let [boundary] = boundaries.as_slice() else {
        panic!("{logical}: expected one boundary, got {boundaries:?}");
    };
    assert_eq!(
        boundary.consumer_visibility, "candidate",
        "{logical}: the boundary activated"
    );
    assert_eq!(boundary.after_state["consumer_visibility"], "candidate");
    assert!(
        output
            .migration_authority_transitions
            .iter()
            .all(|transition| transition.logical_name_id != logical),
        "{logical}: a refused boundary has no transition"
    );
    assert_eq!(
        refusals(output, logical),
        vec![clause.to_owned()],
        "{logical}: one activation refusal naming the clause"
    );
    let refusal = output
        .migration_candidate_identity_effects
        .iter()
        .find(|effect| {
            effect.effect_kind == ACTIVATION_REFUSAL
                && effect.proposed_effect["logical_name_id"] == logical
        })
        .expect("refusal row");
    assert_eq!(
        refusal.migration_correlation_ids,
        boundary.migration_correlation_ids
    );
    assert_eq!(refusal.correlation_kind, "authority_transition");
    assert_eq!(refusal.consumer_visibility, "candidate");
    assert_eq!(
        refusal.effect_identity,
        format!(
            "migration-activation-refusal:{}:{clause}",
            boundary.migration_correlation_ids[0]
        )
    );
    assert_eq!(
        refusal.proposed_effect,
        json!({
            "logical_name_id": logical,
            "boundary_event_identity": boundary.event_identity,
            "migration_path": "unwrapped",
            "refusal": "unwrapped_cleanup_unproven",
            "clause": clause,
        })
    );
    assert_eq!(refusal.evidence_refs, boundary.after_state["evidence"]);
    assert_eq!(
        (
            Some(refusal.block_number),
            Some(refusal.transaction_index),
            Some(refusal.log_index),
            Some(&refusal.block_hash),
            Some(&refusal.transaction_hash),
            &refusal.canonicality_state,
        ),
        (
            boundary.block_number,
            boundary.transaction_index,
            boundary.log_index,
            boundary.block_hash.as_ref(),
            boundary.transaction_hash.as_ref(),
            &boundary.canonicality_state,
        )
    );
}

fn replace_log(raw: &mut RawLogInput, log: alloy_primitives::LogData) {
    raw.topics = log
        .topics()
        .iter()
        .map(|topic| format!("{topic:#x}"))
        .collect();
    raw.data = log.data.to_vec();
}

struct Name {
    label: String,
    logical: String,
    first_log: i64,
    log_count: i64,
}

fn names(receipt: &str) -> anyhow::Result<Vec<Name>> {
    let fixture = real::fixture()?;
    Ok(fixture["names"]
        .as_array()
        .expect("fixture names")
        .iter()
        .filter(|name| name["receipt"] == receipt)
        .map(|name| {
            let label = name["label"].as_str().expect("label").to_owned();
            Name {
                logical: eth_name(&label),
                label,
                first_log: name["first_log"].as_i64().expect("first log"),
                log_count: name["log_count"].as_i64().expect("log count"),
            }
        })
        .collect())
}

fn migration_block(input: &BatchInput) -> i64 {
    input
        .raw_logs
        .iter()
        .map(|raw| raw.block_number)
        .max()
        .expect("migration logs")
}

fn owns(name: &Name, raw: &RawLogInput, block: i64) -> bool {
    raw.block_number == block
        && (name.first_log..name.first_log + name.log_count).contains(&raw.log_index)
}

/// The debut.eth receipt, with its log at `log_index` taken out for `edit`.
fn debut_with(edit: impl FnOnce(&mut RawLogInput), log_index: i64) -> anyhow::Result<BatchInput> {
    let mut input = real::input(&["debut"])?;
    let block = migration_block(&input);
    edit(
        input
            .raw_logs
            .iter_mut()
            .find(|raw| raw.block_number == block && raw.log_index == log_index)
            .expect("captured log"),
    );
    input
        .raw_logs
        .sort_by_key(|raw| (raw.block_number, raw.transaction_index, raw.log_index));
    Ok(input)
}

/// debut.eth's constructed history log.
fn debut_history(input: &mut BatchInput) -> &mut RawLogInput {
    let block = migration_block(input) - 1;
    input
        .raw_logs
        .iter_mut()
        .find(|raw| raw.block_number == block)
        .expect("constructed renewal")
}

fn debut_holder() -> anyhow::Result<Address> {
    Ok(real::fixture()?["names"][0]["holder"]
        .as_str()
        .expect("holder")
        .parse()?)
}

/// `value` with every string equal to `holder` replaced by the zero address.
fn holder_as_zero(value: &Value, holder: &str) -> Value {
    match value {
        Value::String(text) if text.eq_ignore_ascii_case(holder) => {
            Value::String(ZERO_ADDRESS.to_owned())
        }
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|item| holder_as_zero(item, holder))
                .collect(),
        ),
        Value::Object(fields) => Value::Object(
            fields
                .iter()
                .map(|(key, item)| (key.clone(), holder_as_zero(item, holder)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// Where the name's events carry the state of its history block's lease event.
const LEASE_EVIDENCE: &str = "/registrar_surface_evidence/lease/state";

/// The lease evidence states the name's migration-block events carry.
fn lease_evidence(output: &BatchOutput, block: i64, logical: &str) -> Vec<Value> {
    name_events(output, block, logical)
        .into_iter()
        .filter_map(|event| event.after_state.pointer(LEASE_EVIDENCE).cloned())
        .collect()
}

/// The name's events in its migration block, whole but for their identities, interpreter state
/// keys and log indexes, with `holder` read as the zero address. A before state chained from an
/// earlier event is left out, because it is the state of the history event under the same key,
/// and the two histories are a registration and a renewal.
///
/// Two fields of the carried lease evidence are left out for the same reason. The evidence is
/// the after state of the history block's own lease event, copied unchanged into later events of
/// the name. One history is a renewal and the other a registration, so its `source_event`
/// differs. Only the grant's draft records `authority_owner`, and a renewal's grant is followed
/// in the same log by its `RegistrationRenewed`, which replaces the lease entry without one.
fn migration_events(output: &BatchOutput, block: i64, logical: &str, holder: &str) -> Vec<Value> {
    name_events(output, block, logical)
        .into_iter()
        .map(|event| {
            let mut raw_fact_ref = event.raw_fact_ref.clone();
            if let Some(fields) = raw_fact_ref.as_object_mut() {
                for key in ["interpreter_state_key", "state_scope", "log_index"] {
                    fields.remove(key);
                }
            }
            let mut after_state = event.after_state.clone();
            if let Some(lease) = after_state
                .pointer_mut(LEASE_EVIDENCE)
                .and_then(Value::as_object_mut)
            {
                lease.remove("source_event");
                lease.remove("authority_owner");
            }
            holder_as_zero(
                &json!({
                    "namespace": event.namespace,
                    "logical_name_id": event.logical_name_id,
                    "resource_id": event.resource_id.map(|id| id.to_string()),
                    "event_kind": event.event_kind,
                    "source_family": event.source_family,
                    "manifest_version": event.manifest_version,
                    "source_manifest_id": event.source_manifest_id,
                    "chain_id": event.chain_id,
                    "block_number": event.block_number,
                    "block_hash": event.block_hash,
                    "transaction_hash": event.transaction_hash,
                    "transaction_index": event.transaction_index,
                    "raw_fact_ref": raw_fact_ref,
                    "derivation_kind": event.derivation_kind,
                    "canonicality_state": event.canonicality_state,
                    "before_state": event
                        .before_state_explicit
                        .then(|| event.before_state.clone()),
                    "after_state": after_state,
                    "migration_correlation_ids": event.migration_correlation_ids,
                    "consumer_visibility": event.consumer_visibility,
                }),
                holder,
            )
        })
        .collect()
}

type Opened = (
    String,
    Uuid,
    String,
    Uuid,
    time::OffsetDateTime,
    i64,
    Option<i64>,
    Option<i64>,
);
type Closed = (String, i64, i64, i64);

/// Every ENSv1 or ENSv2 binding the run opens and closes for the name, as (arm, resource, kind,
/// binding id, active from, block, transaction, log) and (arm, block, transaction, log).
fn name_bindings(output: &BatchOutput, logical: &str) -> (Vec<Opened>, Vec<Closed>) {
    let mut opened = output
        .surface_bindings
        .iter()
        .filter(|binding| binding.logical_name_id == logical)
        .map(|binding| {
            (
                binding.authority_arm.clone(),
                binding.resource_id,
                binding.binding_kind.clone(),
                binding.surface_binding_id,
                binding.active_from,
                binding.block_number,
                binding.provenance["transaction_index"].as_i64(),
                binding.provenance["log_index"].as_i64(),
            )
        })
        .collect::<Vec<_>>();
    let mut closed = output
        .binding_closures
        .iter()
        .filter(|closure| closure.logical_name_id == logical)
        .map(|closure| {
            (
                closure.authority_arm.clone(),
                closure.block_number,
                closure.transaction_index,
                closure.log_index,
            )
        })
        .collect::<Vec<_>>();
    opened.sort();
    closed.sort();
    (opened, closed)
}

/// Mainnet block 26,289,806: debut.eth's lease never moved on the BaseRegistrar before the
/// migration, and no holder was ever recorded for it. Its migration block must read exactly as
/// the same migration of a lease whose registration names the holder, except where one records
/// the holder and the other the zero address. Both runs open and close the same bindings.
#[test]
fn a_lease_with_no_known_holder_migrates_like_one_with_a_holder() -> anyhow::Result<()> {
    let input = real::input(&["debut"])?;
    let block = migration_block(&input);
    let debut = eth_name("debut");
    let holder = format!("{:#x}", debut_holder()?);
    let (output, warnings) = interpret_with_warnings(input)?;
    assert_no_known_holder(&output, &debut);
    let known = interpret_test_batch(real::registered(&["debut"])?)?;
    // The two lease evidence fields the comparison leaves out hold exactly what the histories
    // differ by: a renewal with no recorded holder, and a registration to the holder.
    let unknown_leases = lease_evidence(&output, block, &debut);
    assert!(
        !unknown_leases.is_empty()
            && unknown_leases.iter().all(|lease| {
                lease["source_event"] == "NameRenewed" && lease.get("authority_owner").is_none()
            }),
        "{unknown_leases:?}"
    );
    let known_leases = lease_evidence(&known, block, &debut);
    assert!(
        !known_leases.is_empty()
            && known_leases.iter().all(|lease| {
                lease["source_event"] == "NameRegistered"
                    && lease["authority_owner"]
                        .as_str()
                        .is_some_and(|owner| owner.eq_ignore_ascii_case(&holder))
            }),
        "{known_leases:?}"
    );
    assert_eq!(
        migration_events(&output, block, &debut, &holder),
        migration_events(&known, block, &debut, &holder),
        "the migration of a lease with no known holder reads unlike one with a holder"
    );
    assert_eq!(
        name_bindings(&output, &debut),
        name_bindings(&known, &debut),
        "the two migrations leave different bindings"
    );
    assert_reconciled(&output, &warnings, block, &debut);
    assert!(warnings.all().is_empty(), "{:?}", warnings.all());
    Ok(())
}

/// The history a legacy `renew` leaves when the registry records came before the indexed range:
/// the registry's `NewOwner` and `NewResolver` for debut.eth in an earlier block, then the
/// BaseRegistrar `NameRenewed` and the controller `NameRenewed` of one renewal. The captured
/// `NewResolver(node, 0)` of the migration only fires on a value change, so debut.eth had a
/// resolver set. The registry logs and the BaseRegistrar renewal are constructed.
/// (upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L167 @ ens_v1@91c966f)
/// (upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L179-L182 @ ens_v1@91c966f)
fn debut_with_registry_records() -> anyhow::Result<BatchInput> {
    let mut input = real::input(&["debut"])?;
    let block = migration_block(&input);
    let captured = |log_index: i64| {
        input
            .raw_logs
            .iter()
            .find(|raw| raw.block_number == block && raw.log_index == log_index)
            .expect("captured log")
            .clone()
    };
    let (base, registry) = (captured(470), captured(471));
    let renewal = debut_history(&mut input);
    renewal.log_index = 1;
    let renewal = renewal.clone();
    let expires = U256::from(
        real::fixture()?["names"][0]["v2_expiry"]
            .as_u64()
            .expect("expiry"),
    );
    let mut base_renewal = RawLogInput {
        emitting_address: base.emitting_address,
        log_index: 0,
        ..renewal.clone()
    };
    replace_log(
        &mut base_renewal,
        with_topic0(
            BaseNameRenewed {
                id: U256::from_be_slice(keccak256(b"debut").as_slice()),
                expires,
            }
            .encode_log_data(),
            keccak256(b"NameRenewed(uint256,uint256)"),
        ),
    );
    let records = renewal.block_number - 1;
    let history_block = input
        .blocks
        .iter()
        .find(|history| history.block_number == renewal.block_number)
        .expect("history block")
        .clone();
    input.blocks.push(RawBlockInput {
        block_hash: format!("0x{records:064x}"),
        block_number: records,
        block_timestamp: history_block.block_timestamp - time::Duration::seconds(12),
        ..history_block
    });
    let at_records = |log_index: i64, log: alloy_primitives::LogData| {
        let mut raw = RawLogInput {
            block_hash: format!("0x{records:064x}"),
            block_number: records,
            block_timestamp: renewal.block_timestamp - time::Duration::seconds(12),
            transaction_hash: format!("0x{:064x}", records << 8),
            transaction_index: 0,
            log_index,
            emitting_address: registry.emitting_address.clone(),
            ..renewal.clone()
        };
        replace_log(&mut raw, log);
        raw
    };
    let node: B256 = eth_name("debut")
        .strip_prefix("ens:")
        .expect("namehash")
        .parse()?;
    let registry_logs = [
        at_records(
            0,
            super::super::v1_registry::NewOwner {
                node: super::super::common::namehash(&["eth".to_owned()]).parse()?,
                label: keccak256(b"debut"),
                owner: debut_holder()?,
            }
            .encode_log_data(),
        ),
        at_records(
            1,
            super::super::v1_registry::NewResolver {
                node,
                resolver: Address::from(PRIOR_RESOLVER),
            }
            .encode_log_data(),
        ),
    ];
    input.raw_logs.push(base_renewal);
    input.raw_logs.extend(registry_logs);
    input
        .raw_logs
        .sort_by_key(|raw| (raw.block_number, raw.transaction_index, raw.log_index));
    input.blocks.sort_by_key(|block| block.block_number);
    Ok(input)
}

/// debut.eth with registry records and a resolver from before its renewal, so the predecessor
/// carries ENSv1 resolver state, and still no known holder.
#[test]
fn a_lease_with_no_known_holder_and_a_resolver_reconciles() -> anyhow::Result<()> {
    let input = debut_with_registry_records()?;
    let block = migration_block(&input);
    let chain = input.chain_id.clone();
    let debut = eth_name("debut");
    let (output, warnings) = interpret_with_warnings(input)?;
    assert_no_known_holder(&output, &debut);
    assert!(
        output.normalized_events.iter().any(|event| {
            event.source_family == "ens_v1_registry_l1"
                && event.event_kind == "ResolverChanged"
                && event.block_number == Some(block - 2)
        }),
        "the constructed history sets a resolver"
    );
    // The registry's `NewOwner` carries only the labelhash, so no binding opens until the
    // controller renewal names the label. That renewal opens the binding on the registry-only
    // resource and leaves the lease unbound, so the proof's predecessor is the registry-only one.
    let node = debut.strip_prefix("ens:").expect("namehash");
    let registry_only = (
        "ens_v1".to_owned(),
        super::super::common::stable_uuid(&format!("resource:registry-only:{chain}:{node}")),
        "declared_registry_path".to_owned(),
        block - 1,
        Some(0_i64),
        Some(1_i64),
    );
    let (opened, _) = name_bindings(&output, &debut);
    let before = opened
        .into_iter()
        .filter(|(arm, _, _, _, _, opened_at, _, _)| arm == "ens_v1" && *opened_at < block)
        .map(|(arm, resource, kind, _, _, opened_at, transaction, log)| {
            (arm, resource, kind, opened_at, transaction, log)
        })
        .collect::<Vec<_>>();
    assert_eq!(
        before,
        vec![registry_only],
        "the renewal opens the registry-only binding and nothing else before the migration"
    );
    assert_reconciled(&output, &warnings, block, &debut);
    assert!(warnings.all().is_empty(), "{:?}", warnings.all());
    Ok(())
}

/// The same migration of a lease whose legacy-controller registration names the holder, the
/// shape that already reconciled.
#[test]
fn a_lease_with_a_known_holder_migrates_as_before() -> anyhow::Result<()> {
    let input = real::registered(&["debut"])?;
    let block = migration_block(&input);
    let debut = eth_name("debut");
    let (output, warnings) = interpret_with_warnings(input)?;
    assert_reconciled(&output, &warnings, block, &debut);
    Ok(())
}

/// The owner comparison still refuses a known holder that did not send the token.
#[test]
fn a_known_holder_that_did_not_send_the_token_is_still_refused() -> anyhow::Result<()> {
    assert_refused(
        real::registered_to(Address::from(STRANGER))?,
        &eth_name("debut"),
        PREDECESSOR_CLAUSE,
    )
}

/// A transfer of the holderless lease to anyone but the controller is not the migration, even
/// inside a migration transaction.
#[test]
fn a_transfer_of_a_lease_with_no_known_holder_to_another_address_is_refused() -> anyhow::Result<()>
{
    let stranger = format!("{:#x}", B256::left_padding_from(&STRANGER));
    assert_refused(
        debut_with(|raw| raw.topics[2] = stranger, 470)?,
        &eth_name("debut"),
        CONTROLLER_CLAUSE,
    )
}

#[test]
fn a_lease_with_no_known_holder_that_expired_is_refused() -> anyhow::Result<()> {
    let mut input = real::input(&["debut"])?;
    let migrated_at = input
        .blocks
        .iter()
        .map(|block| block.block_timestamp.unix_timestamp())
        .max()
        .expect("migration block");
    let history = debut_history(&mut input);
    replace_log(
        history,
        super::super::wrapped_controller::NameRenewed {
            name: "debut".to_owned(),
            label: keccak256(b"debut"),
            cost: U256::ZERO,
            expires: U256::from(u64::try_from(migrated_at - 1)?),
        }
        .encode_log_data(),
    );
    assert_refused(input, &eth_name("debut"), EXPIRY_CLAUSE)
}

#[test]
fn a_registry_transfer_not_to_the_graveyard_is_refused() -> anyhow::Result<()> {
    assert_refused(
        debut_with(|raw| raw.data[12..].copy_from_slice(&STRANGER), 472)?,
        &eth_name("debut"),
        REGISTRY_CLAUSE,
    )
}

#[test]
fn a_registry_reclaim_not_to_the_controller_is_refused() -> anyhow::Result<()> {
    assert_refused(
        debut_with(|raw| raw.data[12..].copy_from_slice(&STRANGER), 471)?,
        &eth_name("debut"),
        REGISTRY_CLAUSE,
    )
}

/// The registry transfer to the Graveyard ahead of the reclaim.
#[test]
fn registry_cleanup_out_of_order_is_refused() -> anyhow::Result<()> {
    let mut input = real::input(&["debut"])?;
    let block = migration_block(&input);
    for raw in input
        .raw_logs
        .iter_mut()
        .filter(|raw| raw.block_number == block)
    {
        raw.log_index = match raw.log_index {
            471 => 472,
            472 => 471,
            index => index,
        };
    }
    input
        .raw_logs
        .sort_by_key(|raw| (raw.block_number, raw.transaction_index, raw.log_index));
    assert_refused(input, &eth_name("debut"), REGISTRY_CLAUSE)
}

/// A resolver set before the migration that the transaction does not clear.
#[test]
fn a_resolver_left_set_is_refused() -> anyhow::Result<()> {
    let mut input = real::input(&["debut"])?;
    let block = migration_block(&input);
    let registry = input
        .raw_logs
        .iter()
        .find(|raw| raw.block_number == block && raw.log_index == 471)
        .expect("reclaim")
        .emitting_address
        .clone();
    input
        .raw_logs
        .retain(|raw| raw.block_number != block || raw.log_index != 473);
    let mut resolver = debut_history(&mut input).clone();
    resolver.transaction_index = 1;
    resolver.transaction_hash = format!("{}01", resolver.transaction_hash);
    resolver.emitting_address = registry;
    replace_log(
        &mut resolver,
        super::super::v1_registry::NewResolver {
            node: eth_name("debut")
                .strip_prefix("ens:")
                .expect("namehash")
                .parse()?,
            resolver: Address::from(STRANGER),
        }
        .encode_log_data(),
    );
    input.raw_logs.push(resolver);
    input
        .raw_logs
        .sort_by_key(|raw| (raw.block_number, raw.transaction_index, raw.log_index));
    assert_refused(input, &eth_name("debut"), REGISTRY_CLAUSE)
}

#[test]
fn a_lease_with_a_known_holder_that_expired_is_refused() -> anyhow::Result<()> {
    let mut input = real::registered(&["debut"])?;
    let migrated_at = input
        .blocks
        .iter()
        .map(|block| block.block_timestamp.unix_timestamp())
        .max()
        .expect("migration block");
    let history = debut_history(&mut input);
    replace_log(
        history,
        super::super::cost_controller::NameRegistered {
            name: "debut".to_owned(),
            label: keccak256(b"debut"),
            owner: debut_holder()?,
            cost: U256::ZERO,
            expires: U256::from(u64::try_from(migrated_at - 1)?),
        }
        .encode_log_data(),
    );
    assert_refused(input, &eth_name("debut"), EXPIRY_CLAUSE)
}

#[test]
fn a_resolver_left_set_for_a_known_holder_is_refused() -> anyhow::Result<()> {
    assert_refused(
        real::resolver_left_set(true)?,
        &eth_name("debut"),
        REGISTRY_CLAUSE,
    )
}

/// A resolver the 2017 registry set, with no record of the name in the current registry before
/// the migration. The current registry's `setRecord` stores the zero resolver over its own empty
/// record, so it emits no `NewResolver`, and the migration is proven without one.
/// (upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L174-L188 @ ens_v1@91c966f)
/// (upstream: .refs/ens_v1/contracts/registry/ENSRegistryWithFallback.sol:L18-L24 @ ens_v1@91c966f)
#[test]
fn a_resolver_held_only_by_the_2017_registry_is_proven() -> anyhow::Result<()> {
    let input = real::resolver_only_in_2017_registry()?;
    let block = migration_block(&input);
    let (output, warnings) = interpret_with_warnings(input)?;
    assert_reconciled(&output, &warnings, block, &eth_name("debut"));
    Ok(())
}

#[test]
fn a_role_grant_to_another_account_is_refused() -> anyhow::Result<()> {
    let stranger = format!("{:#x}", B256::left_padding_from(&STRANGER));
    assert_refused(
        debut_with(|raw| raw.topics[2] = stranger, 478)?,
        &eth_name("debut"),
        SUCCESSOR_CLAUSE,
    )
}

/// debut.eth's registry logs 475 to 479, captured as registration, mint, `TokenResource`, role
/// grant and pointer update. Log `475 + i` takes the topics and data of captured log `order[i]`.
/// A sixth entry adds log 480 to the same transaction, after the receipt's last log.
fn registry_logs<const N: usize>(mut input: BatchInput, order: [i64; N]) -> BatchInput {
    let block = migration_block(&input);
    let position = |input: &BatchInput, log_index: i64| {
        input
            .raw_logs
            .iter()
            .position(|raw| raw.block_number == block && raw.log_index == log_index)
    };
    let captured = order.map(|log_index| {
        let raw = &input.raw_logs[position(&input, log_index).expect("captured log")];
        (raw.topics.clone(), raw.data.clone())
    });
    for (log_index, (topics, data)) in (475..).zip(captured) {
        let raw = match position(&input, log_index) {
            Some(raw) => raw,
            None => {
                let previous = position(&input, log_index - 1).expect("previous log");
                let mut added = input.raw_logs[previous].clone();
                added.log_index = log_index;
                input.raw_logs.push(added);
                input.raw_logs.len() - 1
            }
        };
        input.raw_logs[raw].topics = topics;
        input.raw_logs[raw].data = data;
    }
    input
        .raw_logs
        .sort_by_key(|raw| (raw.block_number, raw.transaction_index, raw.log_index));
    input
}

/// The order the 2026-12-07 registry emits: registration, pointer update, `TokenResource`, role
/// grant, mint.
/// (upstream: .refs/ens_v2_sepolia_20261207/contracts/src/registry/PermissionedRegistry.sol:L503-L516 @ ens_v2_sepolia_20261207@2d1a5f27)
const MINT_LAST: [i64; 5] = [475, 479, 477, 478, 476];

#[test]
fn a_registration_that_mints_after_its_role_grant_migrates() -> anyhow::Result<()> {
    for input in [real::input(&["debut"])?, real::registered(&["debut"])?] {
        let input = registry_logs(input, MINT_LAST);
        let block = migration_block(&input);
        let debut = eth_name("debut");
        let (output, warnings) = interpret_with_warnings(input)?;
        assert_reconciled(&output, &warnings, block, &debut);
    }
    Ok(())
}

#[test]
fn a_role_grant_to_another_account_before_the_mint_is_refused() -> anyhow::Result<()> {
    let stranger = format!("{:#x}", B256::left_padding_from(&STRANGER));
    assert_refused(
        registry_logs(debut_with(|raw| raw.topics[2] = stranger, 478)?, MINT_LAST),
        &eth_name("debut"),
        SUCCESSOR_CLAUSE,
    )
}

#[test]
fn a_mint_to_another_account_after_the_role_grant_is_refused() -> anyhow::Result<()> {
    let stranger = format!("{:#x}", B256::left_padding_from(&STRANGER));
    assert_refused(
        registry_logs(debut_with(|raw| raw.topics[3] = stranger, 476)?, MINT_LAST),
        &eth_name("debut"),
        SUCCESSOR_CLAUSE,
    )
}

/// Neither registry mints between `TokenResource` and the role grant.
#[test]
fn a_mint_between_the_link_and_the_role_grant_is_refused() -> anyhow::Result<()> {
    assert_refused(
        registry_logs(real::input(&["debut"])?, [475, 477, 476, 478, 479]),
        &eth_name("debut"),
        SUCCESSOR_CLAUSE,
    )
}

#[test]
fn a_second_role_change_before_the_mint_is_refused() -> anyhow::Result<()> {
    assert_refused(
        registry_logs(real::input(&["debut"])?, [475, 477, 478, 478, 476]),
        &eth_name("debut"),
        SUCCESSOR_CLAUSE,
    )
}

/// Each registry emits one `TokenResource` per registration, so the successor proof counts the
/// resource's links from the registration to the end of its transaction. The orders it proves,
/// mint last and mint first, are pinned by
/// `a_registration_that_mints_after_its_role_grant_migrates` and by the captured receipt.
/// (upstream: .refs/ens_v2_mainnet_20261002/contracts/src/registry/PermissionedRegistry.sol:L501-L506 @ ens_v2_mainnet_20261002@4f47cbcc)
/// (upstream: .refs/ens_v2_sepolia_20261207/contracts/src/registry/PermissionedRegistry.sol:L503-L516 @ ens_v2_sepolia_20261207@2d1a5f27)
#[test]
fn a_second_link_between_the_role_grant_and_the_mint_is_refused() -> anyhow::Result<()> {
    assert_refused(
        registry_logs(real::input(&["debut"])?, [475, 479, 477, 478, 477, 476]),
        &eth_name("debut"),
        SUCCESSOR_CLAUSE,
    )
}

#[test]
fn a_second_link_after_the_role_grant_when_minting_first_is_refused() -> anyhow::Result<()> {
    assert_refused(
        registry_logs(real::input(&["debut"])?, [475, 476, 477, 478, 477, 479]),
        &eth_name("debut"),
        SUCCESSOR_CLAUSE,
    )
}

#[test]
fn a_second_link_before_the_role_grant_is_refused() -> anyhow::Result<()> {
    assert_refused(
        registry_logs(real::input(&["debut"])?, [475, 479, 477, 477, 478, 476]),
        &eth_name("debut"),
        SUCCESSOR_CLAUSE,
    )
}

/// The registry owner moved the record to another address, which then set the zero owner,
/// before the holder migrated the lease. A lease with no recorded holder leaves the name with no
/// ENSv1 predecessor and is refused. A lease with a recorded holder is the predecessor again and
/// reconciles.
#[test]
fn a_name_whose_registry_owner_was_cleared_is_refused() -> anyhow::Result<()> {
    let debut = eth_name("debut");
    assert_refused(real::registry_owner_cleared(false)?, &debut, NAME_CLAUSE)?;
    let input = real::registry_owner_cleared(true)?;
    let block = migration_block(&input);
    let (output, warnings) = interpret_with_warnings(input)?;
    assert_reconciled(&output, &warnings, block, &debut);
    Ok(())
}

#[test]
fn a_lease_with_no_known_label_is_refused() -> anyhow::Result<()> {
    assert_refused(real::unknown_label()?, &eth_name("debut"), NAME_CLAUSE)
}

#[test]
fn an_unnamed_lease_under_a_named_registry_binding_is_refused() -> anyhow::Result<()> {
    assert_refused(
        real::unnamed_lease_under_named_registry_binding()?,
        &eth_name("debut"),
        NAMED_TRANSFERS_CLAUSE,
    )
}

#[test]
fn a_cleanup_with_no_incoming_transfer_is_refused() -> anyhow::Result<()> {
    let mut input = real::input(&["debut"])?;
    let block = migration_block(&input);
    input
        .raw_logs
        .retain(|raw| raw.block_number != block || raw.log_index != 470);
    assert_refused(input, &eth_name("debut"), TRANSFER_PAIR_CLAUSE)
}

#[test]
fn a_registrar_transfer_after_the_cleanup_is_refused() -> anyhow::Result<()> {
    let mut input = real::input(&["debut"])?;
    let block = migration_block(&input);
    let mut later = input
        .raw_logs
        .iter()
        .find(|raw| raw.block_number == block && raw.log_index == 474)
        .expect("cleanup")
        .clone();
    later.log_index = 480;
    input.raw_logs.push(later);
    assert_refused(input, &eth_name("debut"), TERMINAL_PAIR_CLAUSE)
}

/// A refusal row stored beside a complete group keeps the boundary a candidate when the batch
/// passes through the activation test seam again.
#[test]
fn a_boundary_with_a_stored_refusal_stays_a_candidate_under_the_activation_seam()
-> anyhow::Result<()> {
    let debut = eth_name("debut");
    let mut output = interpret_test_batch(real::input(&["debut"])?)?;
    let boundary = output
        .normalized_events
        .iter_mut()
        .find(|event| {
            event.event_kind == "MigrationApplied"
                && event.logical_name_id.as_deref() == Some(&debut)
        })
        .expect("boundary");
    boundary.consumer_visibility = "candidate".to_owned();
    boundary.after_state["consumer_visibility"] = "candidate".into();
    boundary.after_state["candidate_authority_transition"] = true.into();
    let boundary = boundary.clone();
    output.migration_authority_transitions.clear();
    let id = boundary.migration_correlation_ids[0].clone();
    output
        .migration_candidate_identity_effects
        .push(MigrationCandidateEffect {
            effect_identity: format!("migration-activation-refusal:{id}:{REGISTRY_CLAUSE}"),
            migration_correlation_ids: vec![id],
            correlation_kind: "authority_transition".to_owned(),
            effect_kind: ACTIVATION_REFUSAL.to_owned(),
            proposed_effect: json!({
                "logical_name_id": debut,
                "boundary_event_identity": boundary.event_identity,
                "migration_path": "unwrapped",
                "refusal": "unwrapped_cleanup_unproven",
                "clause": REGISTRY_CLAUSE,
            }),
            evidence_refs: boundary.after_state["evidence"].clone(),
            chain_id: boundary.chain_id.clone(),
            block_number: boundary.block_number.expect("block"),
            block_hash: boundary.block_hash.clone().expect("block hash"),
            transaction_hash: boundary.transaction_hash.clone().expect("transaction"),
            transaction_index: boundary.transaction_index.expect("transaction index"),
            log_index: boundary.log_index.expect("log index"),
            canonicality_state: boundary.canonicality_state.clone(),
            consumer_visibility: "candidate".to_owned(),
        });
    crate::schema_v2::migration::inject_activated_transition_for_test(&mut output)?;
    assert_candidate(&output, &debut, REGISTRY_CLAUSE);
    Ok(())
}

/// An unwrapped boundary that reaches activation with no proof verdict for its transaction.
#[test]
fn an_unwrapped_boundary_with_no_verdict_stays_a_candidate() -> anyhow::Result<()> {
    let debut = eth_name("debut");
    let proven = interpret_test_batch(real::input(&["debut"])?)?;
    let mut boundary = proven
        .normalized_events
        .iter()
        .find(|event| {
            event.event_kind == "MigrationApplied"
                && event.logical_name_id.as_deref() == Some(&debut)
        })
        .expect("boundary")
        .clone();
    boundary.consumer_visibility = "candidate".to_owned();
    boundary.after_state["consumer_visibility"] = "candidate".into();
    boundary.after_state["candidate_authority_transition"] = true.into();
    let mut output = BatchOutput::default();
    crate::schema_v2::migration::refuse_unproven_unlocked(
        std::slice::from_ref(&boundary),
        &[],
        &mut output,
    )?;
    output.normalized_events.push(boundary);
    output.migration_candidate_identity_effects.extend(
        proven
            .migration_candidate_identity_effects
            .iter()
            .filter(|effect| effect.effect_kind != ACTIVATION_REFUSAL)
            .cloned(),
    );
    output.surface_bindings = proven.surface_bindings.clone();
    crate::schema_v2::migration::inject_activated_transition_for_test(&mut output)?;
    assert_candidate(&output, &debut, "cleanup proof evaluated for the boundary");
    Ok(())
}

/// Mainnet block 26,294,386: one transaction migrates seven holderless leases of one holder,
/// each in its own run of nine logs.
#[test]
fn seven_holderless_leases_in_one_transaction_each_reconcile() -> anyhow::Result<()> {
    let input = real::input(&["batch"])?;
    let block = migration_block(&input);
    let (output, warnings) = interpret_with_warnings(input)?;
    let names = names("batch")?;
    assert_eq!(names.len(), 7);
    for name in &names {
        assert_no_known_holder(&output, &name.logical);
        assert_reconciled(&output, &warnings, block, &name.logical);
    }
    assert!(warnings.all().is_empty(), "{:?}", warnings.all());
    Ok(())
}

/// The name's events in its migration block: those naming it and those on its resources.
fn name_events<'a>(output: &'a BatchOutput, block: i64, logical: &str) -> Vec<&'a NormalizedEvent> {
    let resources = output
        .normalized_events
        .iter()
        .filter(|event| event.logical_name_id.as_deref() == Some(logical))
        .filter_map(|event| event.resource_id)
        .collect::<BTreeSet<_>>();
    output
        .normalized_events
        .iter()
        .filter(|event| {
            event.block_number == Some(block)
                && (event.logical_name_id.as_deref() == Some(logical)
                    || event
                        .resource_id
                        .is_some_and(|resource| resources.contains(&resource)))
        })
        .collect()
}

/// Each name's rows in its migration block, by family, kind and whether they sit on its lease.
fn name_rows(output: &BatchOutput, block: i64, logical: &str) -> Vec<(String, String, bool)> {
    let lease = lease(output, logical);
    let mut rows = name_events(output, block, logical)
        .into_iter()
        .map(|event| {
            (
                event.source_family.clone(),
                event.event_kind.clone(),
                event.resource_id == Some(lease),
            )
        })
        .collect::<Vec<_>>();
    rows.sort();
    rows
}

/// The seven-name transaction cut to `kept` names, each name's logs moved by `place`.
fn batch_of(
    kept: usize,
    place: impl Fn(usize, &Name, &mut RawLogInput),
) -> anyhow::Result<(BatchInput, Vec<Name>)> {
    let mut input = real::input(&["batch"])?;
    let block = migration_block(&input);
    let mut names = names("batch")?;
    names.truncate(kept);
    input
        .raw_logs
        .retain(|raw| raw.block_number != block || names.iter().any(|name| owns(name, raw, block)));
    for raw in &mut input.raw_logs {
        if let Some((index, name)) = names
            .iter()
            .enumerate()
            .find(|(_, name)| owns(name, raw, block))
        {
            place(index, name, raw);
        }
    }
    input
        .raw_logs
        .sort_by_key(|raw| (raw.block_number, raw.transaction_index, raw.log_index));
    Ok((input, names))
}

/// Three names' migrations interleaved log by log in one transaction, so each name's window from
/// its first registrar transfer to its cleanup holds the other names' rows. Every name reconciles
/// and keeps exactly the rows it has when it migrates alone. No chain has this shape, since each
/// migration's receiver completes before the next transfer starts. The constructed shape shows
/// each name's window is read per name.
#[test]
fn interleaved_migrations_in_one_transaction_reconcile_per_name() -> anyhow::Result<()> {
    const KEPT: usize = 3;
    let (input, names) = batch_of(KEPT, |index, name, raw| {
        let step = raw.log_index - name.first_log;
        raw.log_index = 313 + step * KEPT as i64 + index as i64;
    })?;
    let block = migration_block(&input);
    let incoming = |name: &Name| {
        input
            .raw_logs
            .iter()
            .filter(|raw| raw.block_number == block)
            .filter(|raw| {
                raw.topics.get(3) == Some(&format!("{:#x}", keccak256(name.label.as_bytes())))
            })
            .map(|raw| raw.log_index)
            .collect::<Vec<_>>()
    };
    let (first, second) = (incoming(&names[0]), incoming(&names[1]));
    assert!(
        first[0] < second[0] && second[0] < first[1],
        "the second name's registrar transfers fall inside the first name's window"
    );
    let (output, warnings) = interpret_with_warnings(input)?;
    for name in &names {
        assert_reconciled(&output, &warnings, block, &name.logical);
        let (mut alone, _) = batch_of(KEPT, |_, _, _| {})?;
        alone.raw_logs.retain(|raw| {
            raw.block_number != block
                || owns(name, raw, block)
                || !names.iter().any(|other| owns(other, raw, block))
        });
        let alone = interpret_test_batch(alone)?;
        assert_eq!(
            name_rows(&output, block, &name.logical),
            name_rows(&alone, block, &name.logical),
            "{}: interleaving changed the name's rows",
            name.logical
        );
    }
    Ok(())
}

/// The seven names in seven transactions of the same block.
#[test]
fn migrations_in_separate_transactions_of_one_block_each_reconcile() -> anyhow::Result<()> {
    let (input, names) = batch_of(7, |index, _, raw| {
        raw.transaction_index += index as i64;
        raw.transaction_hash = format!("0x{:064x}", index + 1);
    })?;
    let block = migration_block(&input);
    let (output, warnings) = interpret_with_warnings(input)?;
    for name in &names {
        assert_reconciled(&output, &warnings, block, &name.logical);
    }
    Ok(())
}

/// One holder migrates a holderless lease in one block and another in the next.
#[test]
fn the_same_holder_migrating_twice_reconciles_both() -> anyhow::Result<()> {
    let (mut input, names) = batch_of(2, |index, _, raw| {
        if index == 1 {
            raw.block_number += 1;
            raw.block_hash = format!("0x{:064x}", raw.block_number);
            raw.transaction_hash = format!("0x{:064x}", (raw.block_number << 8) | 1);
            raw.block_timestamp += time::Duration::seconds(12);
        }
    })?;
    let second = migration_block(&input);
    let first = input
        .blocks
        .iter()
        .find(|block| block.block_number == second - 1)
        .expect("captured block")
        .clone();
    input.blocks.push(RawBlockInput {
        block_hash: format!("0x{second:064x}"),
        block_number: second,
        block_timestamp: first.block_timestamp + time::Duration::seconds(12),
        ..first
    });
    let (output, warnings) = interpret_with_warnings(input)?;
    assert_reconciled(&output, &warnings, second - 1, &names[0].logical);
    assert_reconciled(&output, &warnings, second, &names[1].logical);
    Ok(())
}

/// The catalog fixture's ENSv1 registrar manifest, admitting the legacy-controller renewal that
/// grants a lease with no known holder.
fn admit_controller_renewal(input: &mut BatchInput) -> anyhow::Result<()> {
    let manifest = input
        .manifests
        .iter_mut()
        .find(|manifest| manifest.manifest_id == V1_REGISTRAR_MANIFEST_ID)
        .expect("registrar manifest");
    let mut payload: Value = serde_json::from_str(&manifest.payload_json)?;
    payload["abi"]["events"]
        .as_array_mut()
        .expect("ABI events")
        .push(json!({
            "name": "NameRenewed",
            "fragment": "event NameRenewed(string name, bytes32 indexed label, uint256 expires)",
            "emitter_roles": ["registrar_controller"],
            "normalized_events": [
                "RegistrationGranted",
                "RegistrationRenewed",
                "ExpiryChanged",
                "SurfaceUnbound",
                "SurfaceBound",
                "AuthorityEpochChanged",
                "ResolverChanged",
                "PreimageObserved"
            ],
        }));
    manifest.payload_json = payload.to_string();
    Ok(())
}

fn catalog_renewal(scenario: &Value, block: i64) -> RawLogInput {
    let label = scenario["label"].as_str().expect("label");
    raw_at_transaction(
        super::super::NameRenewed {
            name: label.to_owned(),
            label: keccak256(label.as_bytes()),
            expires: U256::from(scenario["stored_expiry"].as_u64().expect("expiry")),
        }
        .encode_log_data(),
        block,
        0,
        0,
        CATALOG_CONTROLLER,
    )
}

fn name_wrapped(
    scenario: &Value,
    owner: Address,
    block: i64,
    log: i64,
) -> anyhow::Result<RawLogInput> {
    let fixture = fixture()?;
    let label = scenario["label"].as_str().expect("label");
    let mut dns_name = vec![u8::try_from(label.len())?];
    dns_name.extend_from_slice(label.as_bytes());
    dns_name.extend_from_slice(b"\x03eth\0");
    Ok(raw_at_transaction(
        super::super::NameWrapped {
            node: scenario["namehash"].as_str().expect("namehash").parse()?,
            name: dns_name.into(),
            owner,
            fuses: 0,
            expiry: scenario["stored_expiry"].as_u64().expect("expiry") + GRACE_PERIOD,
        }
        .encode_log_data(),
        block,
        0,
        log,
        fixture["addresses"]["name_wrapper"]
            .as_str()
            .expect("NameWrapper"),
    ))
}

/// `holder` sends the token into the NameWrapper and the NameWrapper reclaims the registry
/// record, as `wrapETH2LD` does.
fn wrap(scenario: &Value, holder: Address, block: i64) -> anyhow::Result<Vec<RawLogInput>> {
    let fixture = fixture()?;
    let addresses = &fixture["addresses"];
    let labelhash = keccak256(scenario["label"].as_str().expect("label").as_bytes());
    let wrapper = address(addresses, "name_wrapper")?;
    Ok(vec![
        registrar_transfer_at(
            holder,
            wrapper,
            labelhash,
            block,
            0,
            addresses["base_registrar"].as_str().expect("BaseRegistrar"),
        ),
        raw_at_transaction(
            super::super::v1_registry::NewOwner {
                node: super::super::common::namehash(&["eth".to_owned()]).parse()?,
                label: labelhash,
                owner: wrapper,
            }
            .encode_log_data(),
            block,
            0,
            1,
            CATALOG_REGISTRY,
        ),
        name_wrapped(scenario, holder, block, 2)?,
    ])
}

/// U-01's unwrapped migration transaction, after a controller renewal four blocks earlier and
/// then `moves`.
fn catalog_unwrapped(moves: Vec<RawLogInput>) -> anyhow::Result<(BatchInput, i64, String)> {
    let fixture = fixture()?;
    let scenario = &fixture["scenarios"]["U-01"];
    let block = scenario["migration_block"].as_i64().expect("block");
    let mut input = unwrapped_input(None)?;
    input.raw_logs.retain(|raw| raw.block_number == block);
    input.raw_logs.push(catalog_renewal(scenario, block - 4));
    input.raw_logs.extend(moves);
    input
        .raw_logs
        .sort_by_key(|raw| (raw.block_number, raw.transaction_index, raw.log_index));
    admit_controller_renewal(&mut input)?;
    let logical = format!("ens:{}", scenario["namehash"].as_str().expect("namehash"));
    Ok((input, block, logical))
}

/// W-01's unlocked-wrapped migration transaction, after a controller renewal three blocks
/// earlier and then `moves`.
fn catalog_wrapped(moves: Vec<RawLogInput>) -> anyhow::Result<(BatchInput, String)> {
    let fixture = fixture()?;
    let addresses = &fixture["addresses"];
    let scenario = &fixture["scenarios"]["W-01"];
    let block = scenario["migration_block"].as_i64().expect("block");
    let v2_token = decimal_u256(&scenario["v2_token_id"])?;
    let label = scenario["label"].as_str().expect("label");
    let mut input = unwrapped_input(None)?;
    input.raw_logs = vec![
        raw_at_transaction(
            super::super::NameUnwrapped {
                node: scenario["namehash"].as_str().expect("namehash").parse()?,
                owner: address(addresses, "graveyard")?,
            }
            .encode_log_data(),
            block,
            0,
            scenario["name_unwrapped_log_index"].as_i64().expect("log"),
            addresses["name_wrapper"].as_str().expect("NameWrapper"),
        ),
        registrar_transfer_at(
            address(addresses, "name_wrapper")?,
            address(addresses, "graveyard")?,
            keccak256(label.as_bytes()),
            block,
            scenario["graveyard_transfer_log_index"]
                .as_i64()
                .expect("log"),
            addresses["base_registrar"].as_str().expect("BaseRegistrar"),
        ),
        raw_at_transaction(
            super::super::v2_registry::LabelRegistered {
                tokenId: v2_token,
                labelHash: keccak256(label.as_bytes()),
                label: label.to_owned(),
                owner: Address::from(CATALOG_WRAPPED_HOLDER),
                expiry: scenario["stored_expiry"].as_u64().expect("expiry"),
                sender: address(addresses, "unlocked_controller")?,
            }
            .encode_log_data(),
            block,
            0,
            scenario["v2_registration_log_index"].as_i64().expect("log"),
            addresses["eth_registry"].as_str().expect("ETHRegistry"),
        ),
        raw_at_transaction(
            super::super::v2_registry::TokenResource {
                tokenId: v2_token,
                resource: v2_token,
            }
            .encode_log_data(),
            block,
            0,
            scenario["v2_registration_log_index"].as_i64().expect("log") + 2,
            addresses["eth_registry"].as_str().expect("ETHRegistry"),
        ),
        catalog_renewal(scenario, block - 3),
    ];
    input.raw_logs.extend(moves);
    input
        .raw_logs
        .sort_by_key(|raw| (raw.block_number, raw.transaction_index, raw.log_index));
    admit_controller_renewal(&mut input)?;
    let logical = format!("ens:{}", scenario["namehash"].as_str().expect("namehash"));
    Ok((input, logical))
}

fn catalog_scenario(key: &str) -> anyhow::Result<Value> {
    Ok(fixture()?["scenarios"][key].clone())
}

/// The unlocked-wrapped boundary derives and the unwrapped proof is never consulted.
fn assert_wrapped_boundary(input: BatchInput, logical: &str) -> anyhow::Result<()> {
    let (output, warnings) = interpret_with_warnings(input)?;
    let boundaries = output
        .normalized_events
        .iter()
        .filter(|event| {
            event.event_kind == "MigrationApplied"
                && event.logical_name_id.as_deref() == Some(logical)
        })
        .collect::<Vec<_>>();
    assert_eq!(boundaries.len(), 1, "{logical}: one boundary");
    assert_eq!(
        boundaries[0].after_state["migration_path"],
        "unlocked_wrapped"
    );
    assert!(warnings.all().is_empty(), "{:?}", warnings.all());
    Ok(())
}

/// Never moved, migrated unwrapped, so no holder is recorded for the lease.
#[test]
fn catalog_lease_never_moved_migrated_unwrapped_reconciles() -> anyhow::Result<()> {
    let (input, block, logical) = catalog_unwrapped(Vec::new())?;
    let (output, warnings) = interpret_with_warnings(input)?;
    assert_no_known_holder(&output, &logical);
    assert_reconciled(&output, &warnings, block, &logical);
    Ok(())
}

/// Moved between holders on the BaseRegistrar, then migrated unwrapped. The transfer records the
/// holder.
#[test]
fn catalog_lease_moved_unwrapped_migrated_unwrapped_reconciles() -> anyhow::Result<()> {
    let scenario = catalog_scenario("U-01")?;
    let fixture = fixture()?;
    let block = scenario["migration_block"].as_i64().expect("block");
    let (input, block, logical) = catalog_unwrapped(vec![registrar_transfer_at(
        Address::from(EARLIER_HOLDER),
        Address::from(CATALOG_UNWRAPPED_HOLDER),
        keccak256(b"u01"),
        block - 2,
        0,
        fixture["addresses"]["base_registrar"]
            .as_str()
            .expect("BaseRegistrar"),
    )])?;
    let (output, warnings) = interpret_with_warnings(input)?;
    assert_reconciled(&output, &warnings, block, &logical);
    Ok(())
}

/// Wrapped and unwrapped again, then migrated unwrapped. The unwrap's token transfer records the
/// holder.
#[test]
fn catalog_lease_moved_wrapped_migrated_unwrapped_reconciles() -> anyhow::Result<()> {
    let scenario = catalog_scenario("U-01")?;
    let fixture = fixture()?;
    let addresses = &fixture["addresses"];
    let block = scenario["migration_block"].as_i64().expect("block");
    let holder = Address::from(CATALOG_UNWRAPPED_HOLDER);
    let node: B256 = scenario["namehash"].as_str().expect("namehash").parse()?;
    let mut moves = wrap(&scenario, holder, block - 3)?;
    moves.extend([
        raw_at_transaction(
            super::super::v1_registry::Transfer {
                node,
                owner: holder,
            }
            .encode_log_data(),
            block - 2,
            0,
            0,
            CATALOG_REGISTRY,
        ),
        raw_at_transaction(
            super::super::NameUnwrapped {
                node,
                owner: holder,
            }
            .encode_log_data(),
            block - 2,
            0,
            1,
            addresses["name_wrapper"].as_str().expect("NameWrapper"),
        ),
        registrar_transfer_at(
            address(addresses, "name_wrapper")?,
            holder,
            keccak256(b"u01"),
            block - 2,
            2,
            addresses["base_registrar"].as_str().expect("BaseRegistrar"),
        ),
    ]);
    let (input, block, logical) = catalog_unwrapped(moves)?;
    let (output, warnings) = interpret_with_warnings(input)?;
    assert_reconciled(&output, &warnings, block, &logical);
    Ok(())
}

/// Never moved on the BaseRegistrar, migrated wrapped. No chain has this history, since
/// wrapping moves the token into the NameWrapper. The constructed shape shows the proof is not
/// consulted.
#[test]
fn catalog_lease_never_moved_migrated_wrapped_is_not_proved() -> anyhow::Result<()> {
    let scenario = catalog_scenario("W-01")?;
    let block = scenario["migration_block"].as_i64().expect("block");
    let (input, logical) = catalog_wrapped(vec![name_wrapped(
        &scenario,
        Address::from(CATALOG_WRAPPED_HOLDER),
        block - 1,
        0,
    )?])?;
    assert_wrapped_boundary(input, &logical)
}

/// Moved between holders on the BaseRegistrar, migrated wrapped. The proof is not consulted.
#[test]
fn catalog_lease_moved_unwrapped_migrated_wrapped_is_not_proved() -> anyhow::Result<()> {
    let scenario = catalog_scenario("W-01")?;
    let fixture = fixture()?;
    let block = scenario["migration_block"].as_i64().expect("block");
    let (input, logical) = catalog_wrapped(vec![
        registrar_transfer_at(
            Address::from(EARLIER_HOLDER),
            Address::from(CATALOG_WRAPPED_HOLDER),
            keccak256(b"w01"),
            block - 2,
            0,
            fixture["addresses"]["base_registrar"]
                .as_str()
                .expect("BaseRegistrar"),
        ),
        name_wrapped(
            &scenario,
            Address::from(CATALOG_WRAPPED_HOLDER),
            block - 1,
            0,
        )?,
    ])?;
    assert_wrapped_boundary(input, &logical)
}

/// Wrapped with `wrapETH2LD`, migrated wrapped. The proof is not consulted.
#[test]
fn catalog_lease_moved_wrapped_migrated_wrapped_is_not_proved() -> anyhow::Result<()> {
    let scenario = catalog_scenario("W-01")?;
    let block = scenario["migration_block"].as_i64().expect("block");
    let (input, logical) = catalog_wrapped(wrap(
        &scenario,
        Address::from(CATALOG_WRAPPED_HOLDER),
        block - 1,
    )?)?;
    assert_wrapped_boundary(input, &logical)
}

/// A registry mounted under a `.eth` name registers `debut`, reporting `sender`, in a transaction
/// where debut's BaseRegistrar token goes to the Graveyard. No boundary derives for
/// `debut.mount.eth`, no refusal row is stored, and its registration stays ordinary ENSv2
/// state.
fn assert_mounted_registration_starts_no_boundary(
    transfer: real::GraveyardTransfer,
    sender: real::ReportedSender,
) -> anyhow::Result<()> {
    let mounted = real::mounted_debut_name();
    let output = interpret_test_batch(real::mounted_registration(transfer, sender)?)?;
    let named = |kind: &str| {
        output
            .normalized_events
            .iter()
            .filter(|event| {
                event.event_kind == kind && event.logical_name_id.as_deref() == Some(&mounted)
            })
            .count()
    };
    assert_eq!(
        named("MigrationApplied"),
        0,
        "{mounted}: a boundary derived"
    );
    assert!(
        named("RegistrationGranted") > 0,
        "{mounted}: the registration is ordinary state"
    );
    assert!(
        output
            .migration_authority_transitions
            .iter()
            .all(|transition| transition.logical_name_id != mounted)
    );
    assert_eq!(refusals(&output, &mounted), Vec::<String>::new());
    assert!(
        output
            .migration_event_associations
            .iter()
            .all(|association| output.normalized_events.iter().all(|event| {
                event.event_identity != association.event_identity
                    || event.logical_name_id.as_deref() != Some(&mounted)
            })),
        "{mounted}: its events joined a migration group"
    );
    Ok(())
}

#[test]
fn a_mounted_registry_registration_beside_a_holder_transfer_starts_no_boundary()
-> anyhow::Result<()> {
    assert_mounted_registration_starts_no_boundary(
        real::GraveyardTransfer::Holder,
        real::ReportedSender::UnlockedController,
    )
}

#[test]
fn a_mounted_registry_registration_beside_a_name_wrapper_transfer_starts_no_boundary()
-> anyhow::Result<()> {
    assert_mounted_registration_starts_no_boundary(
        real::GraveyardTransfer::NameWrapper,
        real::ReportedSender::UnlockedController,
    )
}

#[test]
fn a_mounted_registry_registration_beside_an_unlocked_controller_transfer_starts_no_boundary()
-> anyhow::Result<()> {
    assert_mounted_registration_starts_no_boundary(
        real::GraveyardTransfer::UnlockedController,
        real::ReportedSender::UnlockedController,
    )
}

#[test]
fn a_mounted_registry_registration_reporting_the_locked_controller_starts_no_boundary()
-> anyhow::Result<()> {
    assert_mounted_registration_starts_no_boundary(
        real::GraveyardTransfer::NameWrapper,
        real::ReportedSender::LockedController,
    )
}

/// A child migration's receiving registry registers the child into itself. A registry that no
/// ENSv1→ENSv2 migration created doing the same starts no child boundary.
#[test]
fn a_mounted_registry_registering_into_itself_starts_no_child_boundary() -> anyhow::Result<()> {
    assert_mounted_registration_starts_no_boundary(
        real::GraveyardTransfer::NameWrapper,
        real::ReportedSender::MountedRegistry,
    )
}

/// The seven-name transaction with one unproven migration, then an empty block past every
/// lease's grace period. The batch crosses a migrated lease's expiry, so it is interpreted again
/// with the proven boundaries remembered. The re-run keeps the same six transitions and the one
/// refusal.
#[test]
fn a_re_run_for_a_crossed_expiry_keeps_the_unproven_boundary_a_candidate() -> anyhow::Result<()> {
    let mut input = real::batch_with_one_unproven()?;
    let migration = migration_block(&input);
    let last_expiry = real::fixture()?["names"]
        .as_array()
        .expect("fixture names")
        .iter()
        .filter_map(|name| name["v2_expiry"].as_i64())
        .max()
        .expect("expiry");
    let block = input
        .blocks
        .iter()
        .find(|block| block.block_number == migration)
        .expect("migration block")
        .clone();
    input.blocks.push(RawBlockInput {
        block_hash: format!("0x{:064x}", migration + 1),
        block_number: migration + 1,
        block_timestamp: time::OffsetDateTime::from_unix_timestamp(
            last_expiry + GRACE_PERIOD as i64 + 1,
        )?,
        ..block
    });
    let names = real::batch_names()?;
    let (output, _) = interpret_with_warnings(input)?;
    assert!(
        output.normalized_events.iter().any(|event| {
            event.event_kind == "RegistrationReleased"
                && event.raw_fact_ref["kind"] == "raw_block"
                && names[1..]
                    .iter()
                    .any(|name| event.logical_name_id.as_deref() == Some(name))
        }),
        "the batch crosses a migrated lease's expiry"
    );
    assert_candidate(&output, &names[0], REGISTRY_CLAUSE);
    assert_eq!(output.migration_authority_transitions.len(), 6);
    Ok(())
}

/// The `.eth` registry's own registration by the unlocked controller, beside a transfer of the
/// lease to the Graveyard by its holder and none from the controller or the NameWrapper. The
/// boundary is unlocked wrapped with no recorded cleanup, and it is refused before activation.
#[test]
fn an_unlocked_controller_registration_with_no_recorded_cleanup_is_refused() -> anyhow::Result<()> {
    let holder = format!("{:#x}", B256::left_padding_from(debut_holder()?.as_slice()));
    let mut input = debut_with(|raw| raw.topics[1] = holder, 474)?;
    let block = migration_block(&input);
    input
        .raw_logs
        .retain(|raw| raw.block_number != block || raw.log_index != 470);
    let debut = eth_name("debut");
    let output = interpret_test_batch(input)?;
    let refusals = output
        .migration_candidate_identity_effects
        .iter()
        .filter(|effect| {
            effect.effect_kind == ACTIVATION_REFUSAL
                && effect.proposed_effect["logical_name_id"] == debut
        })
        .map(|effect| {
            (
                effect.proposed_effect["migration_path"].clone(),
                effect.proposed_effect["refusal"].clone(),
                effect.proposed_effect["clause"].clone(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        refusals,
        [(
            json!("unlocked_wrapped"),
            json!("unlocked_registration_unmatched"),
            json!("registration of the label's .eth name with a recorded cleanup"),
        )]
    );
    assert!(
        output
            .migration_authority_transitions
            .iter()
            .all(|transition| transition.logical_name_id != debut)
    );
    Ok(())
}

/// A migration refused beside an ENSv1 subname of the name stays a candidate. The served listing
/// of that subname is pinned through the identity writer and Project.
#[test]
fn a_refused_migration_with_an_ensv1_subname_stays_a_candidate() -> anyhow::Result<()> {
    let output = interpret_test_batch(real::with_v1_subname(real::resolver_left_set(false)?)?)?;
    assert_candidate(&output, &eth_name("debut"), REGISTRY_CLAUSE);
    Ok(())
}
