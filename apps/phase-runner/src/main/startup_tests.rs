use super::*;
use phase_runner::config::{ChainConfig, SeedBasis, SourceConfig, SourceRole};

#[test]
fn runtime_manifest_startup_admits_official_sepolia_and_preserves_source_identity() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../manifests/sepolia");
    let source = SourceConfig::new(
        "ethereum-sepolia",
        "sepolia-staging-reth",
        "drpc",
        SeedBasis::EthereumHead,
        0,
        "https://rpc.invalid",
    )
    .unwrap();
    let mut chains = vec![ChainConfig::new("ethereum-sepolia", vec![source], false).unwrap()];
    let (_, profile) = prepare_runtime_manifests(&root, &mut chains).unwrap();
    assert_eq!(profile, "sepolia");
    let source = &chains[0].sources[0];
    assert_eq!(source.source_key, "sepolia-staging-reth");
    assert_eq!(source.start_block_number, 0);
    assert_eq!(source.endpoint(), "https://rpc.invalid");
    assert_eq!(chains[0].intake_sources()[0].source_key, source.source_key);
    assert_eq!(
        chains[0].intake_sources()[0].start_block_number,
        source.start_block_number
    );
}

#[test]
fn runtime_manifest_startup_rejects_nonzero_floor_for_other_approved_profile() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../manifests/sepolia");
    let source = SourceConfig::new(
        "ethereum-sepolia",
        "sepolia-staging-reth",
        "drpc",
        SeedBasis::EthereumHead,
        11_626_442,
        "https://rpc.invalid",
    )
    .unwrap();
    let mut chains = vec![ChainConfig::new("ethereum-sepolia", vec![source], false).unwrap()];
    let error = prepare_runtime_manifests_with(&root, &mut chains, false).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Sepolia intake must start at block zero")
    );
    assert_eq!(chains[0].sources[0].start_block_number, 11_626_442);
}

#[test]
fn runtime_manifest_startup_admits_a_later_sepolia_start_only_with_the_dev_switch_on() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../manifests/sepolia");
    for (switch_on, admitted) in [(false, false), (true, true)] {
        let source = SourceConfig::new(
            "ethereum-sepolia",
            "sepolia-staging-reth",
            "drpc",
            SeedBasis::EthereumHead,
            11_626_442,
            "https://rpc.invalid",
        )
        .unwrap();
        let mut chains = vec![ChainConfig::new("ethereum-sepolia", vec![source], false).unwrap()];
        let result = prepare_runtime_manifests_with(&root, &mut chains, switch_on);
        assert_eq!(result.is_ok(), admitted);
        if !admitted {
            assert_eq!(
                result.unwrap_err().to_string(),
                "Sepolia intake must start at block zero"
            );
        }
        assert_eq!(chains[0].sources[0].start_block_number, 11_626_442);
    }
}

#[test]
fn runtime_manifest_startup_refuses_a_sepolia_reference_that_starts_after_the_intake() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../manifests/sepolia");
    let chain = |reference_start| {
        let source = |key, role, start| {
            SourceConfig::new_with_role(
                "ethereum-sepolia",
                key,
                "drpc",
                SeedBasis::EthereumHead,
                start,
                role,
                "https://rpc.invalid",
            )
            .unwrap()
        };
        ChainConfig::new(
            "ethereum-sepolia",
            vec![
                source("intake", SourceRole::Intake, 11_600_000),
                source("reference", SourceRole::VerificationOnly, reference_start),
            ],
            false,
        )
        .unwrap()
    };
    let mut chains = vec![chain(11_800_000)];
    let message = prepare_runtime_manifests_with(&root, &mut chains, true)
        .unwrap_err()
        .to_string();
    assert!(message.contains("starts at block 11800000"), "{message}");
    assert!(message.contains("starts at block 11600000"), "{message}");
    let mut chains = vec![chain(11_600_000)];
    prepare_runtime_manifests_with(&root, &mut chains, true).unwrap();
}
