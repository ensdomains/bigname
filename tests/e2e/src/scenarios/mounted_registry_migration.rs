//! A registry the scenario deploys and mounts under a `.eth` name emits a `LabelRegistered` that
//! reports the unlocked migration controller as `sender`, in the transaction that moves the
//! matching ENSv1 `.eth` token to the Graveyard. The registration is stored as ordinary ENSv2
//! state under the mounted name with no ENSv1→ENSv2 migration boundary, and the phase runner
//! serves through that block.
use alloy_primitives::{Address, B256, U256, keccak256};
use anyhow::Result;

use super::support;
use crate::harness::{ens_v1, ens_v2, ens_v2_migration};

const YEAR: u64 = 365 * 24 * 60 * 60;

/// The registry's code. Its constructor emits `RegistryCreated()`. A call with calldata returns
/// one zero word. A call without calldata sends the contract's BaseRegistrar token for `label` to
/// the Graveyard and then emits `LabelRegistered` and `TokenResource` for `label`, the order the
/// unlocked controller's own migration has.
fn mounted_registry_initcode(
    label: &str,
    owner: Address,
    sender: Address,
    base_registrar: Address,
    graveyard: Address,
) -> Vec<u8> {
    let label_hash = keccak256(label.as_bytes());
    let mut token = label_hash.0;
    token[28..].fill(0);
    let v2_token = B256::from(token);
    let ens_v1_token = label_hash;
    let mut data = Vec::new();
    data.extend(U256::from(0x60).to_be_bytes::<32>());
    data.extend(B256::left_padding_from(owner.as_slice()));
    data.extend(U256::from(u64::MAX).to_be_bytes::<32>());
    data.extend(U256::from(label.len()).to_be_bytes::<32>());
    let mut padded = label.as_bytes().to_vec();
    padded.resize(label.len().div_ceil(32) * 32, 0);
    data.extend(padded);
    let push32 = |code: &mut Vec<u8>, word: &[u8]| {
        code.push(0x7f);
        code.extend_from_slice(word);
    };
    let push2 = |code: &mut Vec<u8>, value: usize| {
        code.push(0x61);
        code.extend_from_slice(&u16::try_from(value).expect("small").to_be_bytes());
    };
    // The prefix has a fixed length, so the jump targets and the data offset are known
    // before the code is assembled.
    let assemble = |data_offset: usize, returns: usize, reverts: usize| {
        let mut code = vec![0x36]; // CALLDATASIZE
        push2(&mut code, returns);
        code.push(0x57); // JUMPI
        code.extend([0x63, 0x23, 0xb8, 0x72, 0xdd, 0x60, 0xe0, 0x1b]); // selector << 224
        code.extend([0x60, 0x00, 0x52]); // MSTORE at 0
        code.extend([0x30, 0x60, 0x04, 0x52]); // ADDRESS, MSTORE at 4
        push32(
            &mut code,
            B256::left_padding_from(graveyard.as_slice()).as_slice(),
        );
        code.extend([0x60, 0x24, 0x52]); // MSTORE at 0x24
        push32(&mut code, ens_v1_token.as_slice());
        code.extend([0x60, 0x44, 0x52]); // MSTORE at 0x44
        code.extend([0x60, 0x00, 0x60, 0x00, 0x60, 0x64, 0x60, 0x00, 0x60, 0x00]);
        code.push(0x73); // PUSH20
        code.extend_from_slice(base_registrar.as_slice());
        code.extend([0x5a, 0xf1, 0x15]); // GAS, CALL, ISZERO
        push2(&mut code, reverts);
        code.push(0x57); // JUMPI
        push2(&mut code, data.len());
        push2(&mut code, data_offset);
        code.extend([0x60, 0x00, 0x39]); // PUSH1 0, CODECOPY
        push32(
            &mut code,
            B256::left_padding_from(sender.as_slice()).as_slice(),
        );
        push32(&mut code, label_hash.as_slice());
        push32(&mut code, v2_token.as_slice());
        push32(
            &mut code,
            keccak256(b"LabelRegistered(uint256,bytes32,string,address,uint64,address)").as_slice(),
        );
        push2(&mut code, data.len());
        code.extend([0x60, 0x00, 0xa4]); // PUSH1 0, LOG4
        push32(&mut code, v2_token.as_slice());
        push32(&mut code, v2_token.as_slice());
        push32(
            &mut code,
            keccak256(b"TokenResource(uint256,uint256)").as_slice(),
        );
        code.extend([0x60, 0x00, 0x60, 0x00, 0xa3, 0x00]); // size 0, offset 0, LOG3, STOP
        code
    };
    let probe = assemble(0, 0, 0);
    let returns = probe.len();
    let reverts = returns + 6;
    let data_offset = reverts + 5;
    let mut runtime = assemble(data_offset, returns, reverts);
    runtime.extend([0x5b, 0x60, 0x20, 0x60, 0x00, 0xf3]); // JUMPDEST, return one zero word
    runtime.extend([0x5b, 0x60, 0x00, 0x80, 0xfd]); // JUMPDEST, revert
    assert_eq!(runtime.len(), data_offset);
    runtime.extend(&data);
    let mut initcode = Vec::new();
    push32(&mut initcode, keccak256(b"RegistryCreated()").as_slice());
    initcode.extend([0x60, 0x00, 0x60, 0x00, 0xa1]); // LOG1
    let constructor_len = initcode.len() + 3 + 1 + 3 + 2 + 1 + 2 + 1;
    push2(&mut initcode, runtime.len());
    initcode.push(0x80); // DUP1
    push2(&mut initcode, constructor_len);
    initcode.extend([0x60, 0x00, 0x39, 0x60, 0x00, 0xf3]); // CODECOPY, RETURN
    assert_eq!(initcode.len(), constructor_len);
    initcode.extend(runtime);
    initcode
}

#[tokio::test]
async fn a_mounted_registry_registration_beside_a_graveyard_transfer_is_ordinary_ensv2_state()
-> Result<()> {
    const LABEL: &str = "plain-migration";
    const NAME: &str = "plain-migration.eth";
    const MOUNTED_LEASE: &str = "mounted-lease";
    let harness = support::deploy_connected_migration_harness().await?;
    let rpc = harness.anvil.client();
    let accounts = rpc.accounts().await?;
    let (owner, mounter) = (accounts[1], accounts[2]);
    for (label, holder) in [(LABEL, owner), (MOUNTED_LEASE, mounter)] {
        ens_v1::register_eth_name(
            &rpc,
            &harness.ens_v1,
            label,
            holder,
            YEAR,
            harness.ens_v1.public_resolver.address,
        )
        .await?;
    }
    rpc.increase_time(1).await?;
    let expiry = ens_v1::eth_name_expiry(&rpc, &harness.ens_v1, LABEL).await?;
    ens_v2_migration::reserve_eth_label(&rpc, &harness.ens_v2, LABEL, expiry).await?;
    ens_v2_migration::migrate_unwrapped(&rpc, &harness.ens_v1, &harness.migration, owner, LABEL)
        .await?;
    let initcode = mounted_registry_initcode(
        MOUNTED_LEASE,
        mounter,
        harness.migration.unlocked_migration_controller.address,
        harness.ens_v1.base_registrar.address,
        harness.migration.graveyard.address,
    );
    let created = rpc
        .send_transaction(mounter, None, &initcode, U256::ZERO)
        .await?;
    anyhow::ensure!(
        created.status_ok,
        "the mounted registry's constructor reverted"
    );
    let registry = created
        .contract_address
        .ok_or_else(|| anyhow::anyhow!("the mounted registry was not created"))?;
    ens_v2::register_eth_name(
        &rpc,
        &harness.ens_v2,
        ens_v2::RegisterEthName {
            from: mounter,
            label: "mount",
            owner: mounter,
            duration_secs: YEAR,
            subregistry: registry,
            resolver: Address::ZERO,
        },
    )
    .await?;
    ens_v1::transfer_eth_name_without_reclaim(
        &rpc,
        &harness.ens_v1,
        mounter,
        registry,
        MOUNTED_LEASE,
    )
    .await?;
    let receipt = rpc
        .send_checked(
            mounter,
            registry,
            &[],
            U256::ZERO,
            "the mounted registration",
        )
        .await?;
    let body = rpc
        .call(
            "eth_getTransactionReceipt",
            serde_json::json!([receipt.tx_hash]),
        )
        .await?;
    let order = body["logs"]
        .as_array()
        .map(|logs| {
            logs.iter()
                .map(|log| {
                    (
                        log["address"]
                            .as_str()
                            .unwrap_or_default()
                            .to_ascii_lowercase(),
                        log["topics"][0].as_str().unwrap_or_default().to_owned(),
                    )
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let expected = vec![
        (
            format!("{:#x}", harness.ens_v1.base_registrar.address),
            format!("{:#x}", keccak256(b"Transfer(address,address,uint256)")),
        ),
        (
            format!("{registry:#x}"),
            format!(
                "{:#x}",
                keccak256(b"LabelRegistered(uint256,bytes32,string,address,uint64,address)")
            ),
        ),
        (
            format!("{registry:#x}"),
            format!("{:#x}", keccak256(b"TokenResource(uint256,uint256)")),
        ),
    ];
    anyhow::ensure!(
        order == expected,
        "expected the BaseRegistrar Transfer, then LabelRegistered and TokenResource, got {body}"
    );
    let db = support::prove_plain_migration_http_keeping_db(&harness, NAME, owner).await?;
    let eth = keccak256([[0_u8; 32], keccak256(b"eth").0].concat());
    let mount = keccak256([eth.0, keccak256(b"mount").0].concat());
    let mounted = format!(
        "ens:{:#x}",
        keccak256([mount.0, keccak256(MOUNTED_LEASE.as_bytes()).0].concat())
    );
    let count = |sql: &'static str| {
        let (pool, mounted, registry) = (&db.pool, mounted.clone(), format!("{registry:#x}"));
        async move {
            sqlx::query_scalar::<_, i64>(sql)
                .bind(mounted)
                .bind(registry)
                .fetch_one(pool)
                .await
        }
    };
    let registrations = count(
        "SELECT count(*) FROM normalized_events WHERE logical_name_id = $1
           AND source_family = 'ens_v2_registry_l1' AND event_kind = 'RegistrationGranted'
           AND lower(raw_fact_ref ->> 'emitting_address') = $2",
    )
    .await?;
    let ens_v2_bindings = count(
        "SELECT count(*) FROM surface_bindings WHERE logical_name_id = $1
           AND authority_arm = 'ens_v2' AND active_to IS NULL AND $2 <> ''",
    )
    .await?;
    let boundaries = count(
        "SELECT count(*) FROM normalized_events WHERE logical_name_id = $1
           AND event_kind = 'MigrationApplied' AND $2 <> ''",
    )
    .await?;
    let refusals = count(
        "SELECT count(*) FROM migration_candidate_identity_effects
         WHERE effect_kind = 'activation_refusal'
           AND (proposed_effect ->> 'logical_name_id' = $1 OR $2 = '')",
    )
    .await?;
    let failed_phases: i64 =
        sqlx::query_scalar("SELECT count(*) FROM chain_phase_state WHERE phase_status = 'failed'")
            .fetch_one(&db.pool)
            .await?;
    db.cleanup().await?;
    anyhow::ensure!(
        registrations > 0,
        "the mounted registry's registration of {mounted} was not interpreted"
    );
    anyhow::ensure!(
        ens_v2_bindings > 0,
        "the mounted registry's registration bound no ENSv2 binding for {mounted}"
    );
    anyhow::ensure!(boundaries == 0, "{mounted} has a migration boundary");
    anyhow::ensure!(refusals == 0, "{mounted} has an activation refusal");
    anyhow::ensure!(failed_phases == 0, "a phase failed");
    Ok(())
}
