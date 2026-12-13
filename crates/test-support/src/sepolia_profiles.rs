//! The checked-in Sepolia profile and the 2026-10-01 ENSv2 deployment it replaced.
//!
//! The 2026-12-07 redeploy replaced the six Sepolia ENSv2 families of the 2026-10-01 deployment
//! (docs/sepolia-deployment.md). A test that replays the dropped deployment's history rebuilds
//! its profile from the checked-in one by mapping each redeployed contract back to its 2026-10-01
//! address and receipt block.
use std::path::{Path, PathBuf};

use anyhow::Result;

/// The deployment epoch the checked-in Sepolia ENSv2 manifests declare.
pub const CURRENT_EPOCH: &str = "ens_v2_sepolia_20261207";
/// The dropped deployment's epoch, which only a rebuilt previous profile declares.
pub const PREVIOUS_EPOCH: &str = "ens_v2_sepolia_20261001";

/// (2026-12-07 address, 2026-10-01 address, 2026-12-07 start, 2026-10-01 start), each from the
/// two pins' deployment artifacts: the artifact's address and its receipt block, cited per row and
/// checked against the pins by this module's tests. The locked controller row maps the 2026-12-07
/// EIP173 proxy to the 2026-10-01 controller, the two addresses the manifests declare for that
/// role.
pub const REDEPLOYED: [(&str, &str, Option<u64>, Option<u64>); 16] = [
    // RootRegistry
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/RootRegistry.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/RootRegistry.json:L2995 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/RootRegistry.json:L2 @ ens_v2_sepolia_20261001@07e55a05)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/RootRegistry.json:L2995 @ ens_v2_sepolia_20261001@07e55a05)
    (
        "0x256e2630f8d137066320be9c5cd8fa9766e428f0",
        "0xb458d6a3a77919449d03e7a6903c26827c1ec43f",
        Some(12_287_094),
        Some(11_820_291),
    ),
    // ETHRegistry
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/ETHRegistry.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/ETHRegistry.json:L2995 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/ETHRegistry.json:L2 @ ens_v2_sepolia_20261001@07e55a05)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/ETHRegistry.json:L2995 @ ens_v2_sepolia_20261001@07e55a05)
    (
        "0x8883ad83d864b980e4e59616064435a3e4e13da0",
        "0xd4ebcbbdf463c9c45784603db0ddd499bc44a8b4",
        Some(12_287_164),
        Some(11_820_399),
    ),
    // ETHRegistrar
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/ETHRegistrar.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/ETHRegistrar.json:L1427 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/ETHRegistrar.json:L2 @ ens_v2_sepolia_20261001@07e55a05)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/ETHRegistrar.json:L1427 @ ens_v2_sepolia_20261001@07e55a05)
    (
        "0xcb652d346b20cddeccae9083bcf4b3a0a7999e4c",
        "0xf633e7fc17e2bbe0d0965d18ec1821dcb754a3d3",
        Some(12_287_218),
        Some(11_820_440),
    ),
    // ENSV1Resolver
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/ENSV1Resolver.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/ENSV1Resolver.json:L772 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/ENSV1Resolver.json:L2 @ ens_v2_sepolia_20261001@07e55a05)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/ENSV1Resolver.json:L757 @ ens_v2_sepolia_20261001@07e55a05)
    (
        "0x551480f1492c616526badad2c84ae3e13524c9f6",
        "0x322b7581ca210a69c6d0e0d7c88a7688d2789cb0",
        Some(12_287_092),
        Some(11_820_288),
    ),
    // PublicResolverV2
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/PublicResolverV2.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/PublicResolverV2.json:L2183 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/PublicResolverV2.json:L2 @ ens_v2_sepolia_20261001@07e55a05)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/PublicResolverV2.json:L2157 @ ens_v2_sepolia_20261001@07e55a05)
    (
        "0x744da9061f3bfb2e4fbfbc76d312b590126b471c",
        "0xdc4a563d00f5c3012b699794eb9e13a561be386f",
        Some(12_287_225),
        Some(11_820_448),
    ),
    // UnlockedMigrationController
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/UnlockedMigrationController.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/UnlockedMigrationController.json:L632 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/UnlockedMigrationController.json:L2 @ ens_v2_sepolia_20261001@07e55a05)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/UnlockedMigrationController.json:L632 @ ens_v2_sepolia_20261001@07e55a05)
    (
        "0x2ef97622168416501795149d14ca7c7ae9f5bd47",
        "0x2a35b94df22cc7354570be2284655e2cdc0e64a2",
        Some(12_287_215),
        Some(11_820_436),
    ),
    // LockedMigrationController
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/LockedMigrationController_Proxy.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/LockedMigrationController_Proxy.json:L201 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/LockedMigrationController.json:L2 @ ens_v2_sepolia_20261001@07e55a05)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/LockedMigrationController.json:L752 @ ens_v2_sepolia_20261001@07e55a05)
    (
        "0x9d922711a70a824c56aeebf23cee08b016779d7f",
        "0x6029a063d69b09d23c52a754a90e4fe43adac3a8",
        Some(12_287_230),
        Some(11_820_452),
    ),
    // Graveyard
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/Graveyard.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/Graveyard.json:L440 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/Graveyard.json:L2 @ ens_v2_sepolia_20261001@07e55a05)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/Graveyard.json:L439 @ ens_v2_sepolia_20261001@07e55a05)
    (
        "0x561645a7a1a12da2224fcafbce6f53ba12aa38d6",
        "0xb58a90a39d13cce1d0e192b5da5c47640855b04d",
        Some(12_287_213),
        Some(11_820_435),
    ),
    // BatchRegistrar
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/BatchRegistrar.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/BatchRegistrar.json:L280 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/BatchRegistrar.json:L2 @ ens_v2_sepolia_20261001@07e55a05)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/BatchRegistrar.json:L280 @ ens_v2_sepolia_20261001@07e55a05)
    (
        "0xd8b9a9238df9b3624089dec79ddd2ebe43f668b9",
        "0x4a4c8b7cdab6b19dc2cdb417cdb53a2ccbaf5322",
        Some(12_287_227),
        Some(11_820_450),
    ),
    // ETHRenewerV1
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/ETHRenewerV1.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/ETHRenewerV1.json:L957 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/ETHRenewerV1.json:L2 @ ens_v2_sepolia_20261001@07e55a05)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/ETHRenewerV1.json:L957 @ ens_v2_sepolia_20261001@07e55a05)
    (
        "0x1deb5c9fbaeeaf507a812c955c62f456f439561c",
        "0xf2ece44980778966b8a0fccb3a9e339440f6e045",
        Some(12_287_219),
        Some(11_820_442),
    ),
    // VerifiableFactory
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/VerifiableFactory.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/VerifiableFactory.json:L259 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/VerifiableFactory.json:L2 @ ens_v2_sepolia_20261001@07e55a05)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/VerifiableFactory.json:L230 @ ens_v2_sepolia_20261001@07e55a05)
    (
        "0x85dd30ad2f0ab38a1e30512ca086f2b64c37ec2e",
        "0xda70306c98e97ece36f997a21368e53298572991",
        Some(12_287_099),
        Some(11_820_318),
    ),
    // MigrationHelper
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/MigrationHelper.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/MigrationHelper.json:L584 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/MigrationHelper.json:L2 @ ens_v2_sepolia_20261001@07e55a05)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/MigrationHelper.json:L558 @ ens_v2_sepolia_20261001@07e55a05)
    (
        "0x20abfac81b953bf291422e167bd30de978c9a0af",
        "0xa8f86ee5cdd28703bd876f3a8c10b1de70f36899",
        Some(12_287_231),
        Some(11_820_455),
    ),
    // WrapperRegistryImpl
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/WrapperRegistryImpl.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/WrapperRegistryImpl.json:L3942 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/WrapperRegistryImpl.json:L2 @ ens_v2_sepolia_20261001@07e55a05)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/WrapperRegistryImpl.json:L3936 @ ens_v2_sepolia_20261001@07e55a05)
    (
        "0x5e3f47539c2f3792a8ebf71e420f957ddf07f5dc",
        "0xbe768b63e5fbbfbb0ae97e9064e0002df8001880",
        Some(12_287_226),
        Some(11_820_449),
    ),
    // UserRegistryImpl
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/UserRegistryImpl.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/UserRegistryImpl.json:L3345 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/UserRegistryImpl.json:L2 @ ens_v2_sepolia_20261001@07e55a05)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/UserRegistryImpl.json:L3269 @ ens_v2_sepolia_20261001@07e55a05)
    (
        "0xfbf40d9eb1938c88609144c0307343a0ff42d1f1",
        "0x9bd8a88719068d09ecee662f36c0e3856708366a",
        Some(12_287_217),
        Some(11_820_439),
    ),
    // PermissionedResolverImpl
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/PermissionedResolverImpl.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/PermissionedResolverImpl.json:L2250 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/PermissionedResolverImpl.json:L2 @ ens_v2_sepolia_20261001@07e55a05)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/PermissionedResolverImpl.json:L2250 @ ens_v2_sepolia_20261001@07e55a05)
    (
        "0x2d686e0a740e7bae291e2ebb342f0222a1ccfe9c",
        "0x115eb53f0c60696633855f90b138178fb40b2b2c",
        Some(12_287_168),
        Some(11_820_406),
    ),
    // UniversalResolverV2, listed without a start block.
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/UniversalResolverV2.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27)
    // (upstream: .refs/ens_v2_sepolia_20261001/contracts/deployments/sepolia/UniversalResolverV2.json:L2 @ ens_v2_sepolia_20261001@07e55a05)
    (
        "0x9dbc433205fb8611bd8a31d1b7d851e29a3e02ee",
        "0x24e1d8e068620b647ca097f961a61055f4f42d72",
        None,
        None,
    ),
];

/// The families the redeploy replaced, each `v3.toml` in the checked-in profile.
pub const REDEPLOYED_FAMILIES: [&str; 6] = [
    "ens_v2_root_l1",
    "ens_v2_registry_l1",
    "ens_v2_registrar_l1",
    "ens_v2_resolver_l1",
    "ens_v2_migration_l1",
    "ens_execution",
];

/// The 2026-12-07 address that replaced a 2026-10-01 address.
pub fn current_address(previous: &str) -> Option<&'static str> {
    REDEPLOYED
        .iter()
        .find(|(_, old, ..)| old.eq_ignore_ascii_case(previous))
        .map(|(new, ..)| *new)
}

pub fn checked_in_profile() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../manifests/sepolia")
}

/// A temporary copy of the checked-in profile with the six redeployed families rewritten as
/// version 2 of the 2026-10-01 deployment. The caller removes the directory.
pub fn previous_profile() -> Result<PathBuf> {
    let root =
        std::env::temp_dir().join(format!("bigname-sepolia-20261001-{}", uuid::Uuid::new_v4()));
    copy_dir(&checked_in_profile(), &root)?;
    for family in REDEPLOYED_FAMILIES {
        let directory = root.join("ethereum/ens").join(family);
        let mut manifest = std::fs::read_to_string(directory.join("v3.toml"))?
            .replacen("manifest_version = 3", "manifest_version = 2", 1)
            .replacen(
                &format!("deployment_epoch = \"{CURRENT_EPOCH}\""),
                &format!("deployment_epoch = \"{PREVIOUS_EPOCH}\""),
                1,
            );
        for (new, old, new_start, old_start) in REDEPLOYED {
            manifest = manifest.replace(new, old);
            if let (Some(new_start), Some(old_start)) = (new_start, old_start) {
                manifest = manifest.replace(
                    &format!("start_block = {new_start}"),
                    &format!("start_block = {old_start}"),
                );
            }
        }
        std::fs::remove_file(directory.join("v3.toml"))?;
        std::fs::write(directory.join("v2.toml"), manifest)?;
    }
    Ok(root)
}

pub fn copy_dir(source: &Path, target: &Path) -> Result<()> {
    std::fs::create_dir_all(target)?;
    for entry in std::fs::read_dir(source)? {
        let entry = entry?;
        let path = entry.path();
        if path.is_dir() {
            copy_dir(&path, &target.join(entry.file_name()))?;
        } else {
            std::fs::copy(&path, target.join(entry.file_name()))?;
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "sepolia_profiles_tests.rs"]
mod tests;
