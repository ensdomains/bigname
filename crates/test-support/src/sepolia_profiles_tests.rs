//! The redeploy table against the pinned deployment artifacts each row cites.
use std::path::Path;

use anyhow::{Context, Result, ensure};
use serde_json::Value;

use super::REDEPLOYED;

const CURRENT_PIN: &str = "ens_v2_sepolia_20261207";
const PREVIOUS_PIN: &str = "ens_v2_sepolia_20261001";

/// Each row's (2026-12-07 artifact, 2026-10-01 artifact), in table order, as the row cites them.
const ARTIFACTS: [(&str, &str); 16] = [
    ("RootRegistry", "RootRegistry"),
    ("ETHRegistry", "ETHRegistry"),
    ("ETHRegistrar", "ETHRegistrar"),
    ("ENSV1Resolver", "ENSV1Resolver"),
    ("PublicResolverV2", "PublicResolverV2"),
    ("UnlockedMigrationController", "UnlockedMigrationController"),
    (
        "LockedMigrationController_Proxy",
        "LockedMigrationController",
    ),
    ("Graveyard", "Graveyard"),
    ("BatchRegistrar", "BatchRegistrar"),
    ("ETHRenewerV1", "ETHRenewerV1"),
    ("VerifiableFactory", "VerifiableFactory"),
    ("MigrationHelper", "MigrationHelper"),
    ("WrapperRegistryImpl", "WrapperRegistryImpl"),
    ("UserRegistryImpl", "UserRegistryImpl"),
    ("PermissionedResolverImpl", "PermissionedResolverImpl"),
    ("UniversalResolverV2", "UniversalResolverV2"),
];

/// A pinned artifact. A missing file is an error, so an absent pin fails the test.
fn artifact(pin: &str, name: &str) -> Result<Value> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../.refs")
        .join(pin)
        .join("contracts/deployments/sepolia")
        .join(format!("{name}.json"));
    let bytes = std::fs::read(&path)
        .with_context(|| format!("pinned artifact {} is missing", path.display()))?;
    serde_json::from_slice(&bytes).with_context(|| path.display().to_string())
}

fn check(pin: &str, name: &str, address: &str, start: Option<u64>) -> Result<()> {
    let deployed = artifact(pin, name)?;
    let cited = deployed["address"]
        .as_str()
        .with_context(|| format!("{pin} {name} has no address"))?;
    ensure!(
        cited.eq_ignore_ascii_case(address),
        "{pin} {name}: the artifact has {cited}, the table {address}"
    );
    if let Some(start) = start {
        let block = deployed["receipt"]["blockNumber"]
            .as_str()
            .with_context(|| format!("{pin} {name} has no receipt block"))?;
        let block = u64::from_str_radix(block.trim_start_matches("0x"), 16)?;
        ensure!(
            block == start,
            "{pin} {name}: the receipt is at {block}, the table says {start}"
        );
    }
    Ok(())
}

#[test]
fn every_redeployed_pair_matches_the_artifacts_it_cites() -> Result<()> {
    for ((current, previous, current_start, previous_start), (current_name, previous_name)) in
        REDEPLOYED.into_iter().zip(ARTIFACTS)
    {
        check(CURRENT_PIN, current_name, current, current_start)?;
        check(PREVIOUS_PIN, previous_name, previous, previous_start)?;
    }
    Ok(())
}
