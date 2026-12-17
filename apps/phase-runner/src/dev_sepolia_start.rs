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

#[cfg(test)]
mod tests {
    use super::*;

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
}
