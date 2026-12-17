use crate::config::{ChainConfig, SourceRole};

/// Dev-only switch for a local chain forked from Sepolia: set to `1`, a Sepolia source may start
/// at a block other than zero. Unset, or set to anything else, keeps the start-at-zero rule.
pub const DEV_ALLOW_SEPOLIA_START_ENV: &str = "BIGNAME_DEV_ALLOW_SEPOLIA_START";

/// Whether the dev-only Sepolia start switch is on in this process's environment.
pub fn dev_sepolia_start_allowed() -> bool {
    dev_sepolia_start_allowed_from(std::env::var(DEV_ALLOW_SEPOLIA_START_ENV).ok().as_deref())
}

/// Only the exact value `1` turns the switch on. The environment read is kept out of this
/// function so the rule can be tested without mutating the process environment.
pub fn dev_sepolia_start_allowed_from(value: Option<&str>) -> bool {
    value == Some("1")
}

/// With the switch on, a Sepolia reference source must start where the intake source starts.
/// Verification plans its windows from the intake cursor, so a reference that starts later is
/// asked for blocks below its own start. The message names both starts.
pub fn mismatched_sepolia_starts(chain: &ChainConfig) -> Option<String> {
    if chain.chain_id != "ethereum-sepolia" {
        return None;
    }
    let intake = chain
        .sources
        .iter()
        .find(|source| source.role.serves_intake())?;
    let reference = chain
        .sources
        .iter()
        .find(|source| source.role == SourceRole::VerificationOnly)?;
    (intake.start_block_number != reference.start_block_number).then(|| {
        format!(
            "Sepolia verification-only source {} starts at block {} but intake source {} starts \
             at block {}: the two starts must match",
            reference.source_key,
            reference.start_block_number,
            intake.source_key,
            intake.start_block_number
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::SeedBasis;
    use crate::config::SourceConfig;

    #[test]
    fn dev_sepolia_start_switch_is_on_only_for_exactly_one() {
        assert!(
            !dev_sepolia_start_allowed_from(None),
            "unset turned the switch on"
        );
        for value in ["", " ", "0", "true", "yes", "on", " 1", "1 ", "01", "11"] {
            assert!(
                !dev_sepolia_start_allowed_from(Some(value)),
                "{value:?} turned the switch on"
            );
        }
        assert!(dev_sepolia_start_allowed_from(Some("1")));
    }

    fn sepolia_chain(intake_start: i64, reference_start: i64) -> ChainConfig {
        let source = |key: &str, start, role| {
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
                source("intake", intake_start, SourceRole::Intake),
                source("reference", reference_start, SourceRole::VerificationOnly),
            ],
            false,
        )
        .unwrap()
    }

    #[test]
    fn a_reference_that_starts_elsewhere_than_the_intake_is_refused_naming_both_starts() {
        let message = mismatched_sepolia_starts(&sepolia_chain(11_600_000, 11_800_000))
            .expect("different starts");
        assert!(message.contains("starts at block 11800000"), "{message}");
        assert!(message.contains("starts at block 11600000"), "{message}");
        assert_eq!(
            mismatched_sepolia_starts(&sepolia_chain(11_600_000, 11_600_000)),
            None
        );
        assert_eq!(mismatched_sepolia_starts(&sepolia_chain(0, 0)), None);
    }
}
