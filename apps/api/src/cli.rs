use std::{net::SocketAddr, time::Duration};

use anyhow::{Context, Result, ensure};
use bigname_storage::DatabaseConfig;
use clap::{Args, Parser, Subcommand};

use crate::ApiBoundsConfig;
use crate::label_staging::LabelStagingConfig;

#[derive(Clone, Copy, Debug, Eq, PartialEq, clap::ValueEnum)]
pub(crate) enum RpcChainCheck {
    /// `eth_chainId` and the block 0 hash.
    Full,
    /// `eth_chainId` only, for local nodes that run under a production chain's id.
    ChainIdOnly,
}

/// What the API does at startup when an index `ops/walk-index-set/drop.sql` drops is not a valid,
/// ready index on `normalized_events`.
#[derive(Clone, Copy, Debug, Eq, PartialEq, clap::ValueEnum)]
pub(crate) enum WalkIndexSetCheck {
    /// Refuse to start.
    Refuse,
    /// Start and serve without them, with a warning.
    Warn,
}

impl WalkIndexSetCheck {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Refuse => "refuse",
            Self::Warn => "warn",
        }
    }
}

const DEFAULT_RPC_CONNECT_TIMEOUT_MS: u64 = 2_000;
const DEFAULT_RPC_TOTAL_TIMEOUT_MS: u64 = 8_000;

#[derive(Parser, Debug)]
#[command(name = "bigname-api", about = "Read API process for bigname")]
pub(crate) struct Cli {
    #[command(subcommand)]
    pub(crate) command: Command,
}

#[derive(Subcommand, Debug)]
pub(crate) enum Command {
    Serve(Box<ServeArgs>),
}

#[derive(Args, Debug)]
pub(crate) struct ServeArgs {
    #[arg(long, env = "BIGNAME_API_BIND_ADDR", default_value = "127.0.0.1:3000")]
    pub(crate) bind_addr: SocketAddr,
    #[arg(
        long,
        env = "BIGNAME_API_METRICS_BIND_ADDR",
        default_value = "127.0.0.1:9464"
    )]
    pub(crate) metrics_bind_addr: SocketAddr,
    #[arg(
        long = "chain-rpc-url",
        env = "BIGNAME_API_CHAIN_RPC_URLS",
        value_delimiter = ','
    )]
    pub(crate) chain_rpc_urls: Vec<String>,
    #[arg(
        long,
        env = "BIGNAME_API_RPC_CONNECT_TIMEOUT_MS",
        default_value_t = DEFAULT_RPC_CONNECT_TIMEOUT_MS
    )]
    pub(crate) rpc_connect_timeout_ms: u64,
    #[arg(
        long,
        env = "BIGNAME_API_RPC_TIMEOUT_MS",
        default_value_t = DEFAULT_RPC_TOTAL_TIMEOUT_MS
    )]
    pub(crate) rpc_timeout_ms: u64,
    /// What the RPC chain check compares, at startup and when it repeats for an endpoint that was
    /// down then; there is no mode that skips it.
    #[arg(
        long,
        env = "BIGNAME_API_RPC_CHAIN_CHECK",
        value_enum,
        default_value = "full"
    )]
    pub(crate) rpc_chain_check: RpcChainCheck,
    /// `warn` starts the API without the indexes `ops/walk-index-set/drop.sql` drops, which on a
    /// large database lets reads that need them exceed the statement timeout.
    #[arg(
        long,
        env = "BIGNAME_API_WALK_INDEX_SET_CHECK",
        value_enum,
        default_value = "refuse"
    )]
    pub(crate) walk_index_set_check: WalkIndexSetCheck,
    /// Comma-separated IPv4 or IPv6 CIDR ranges a CCIP-Read gateway fetch may never connect to,
    /// on top of the built-in refused ranges. Empty by default. An entry that is not a range
    /// refuses startup.
    #[arg(long, env = "BIGNAME_API_CCIP_GATEWAY_DENY_CIDRS")]
    pub(crate) ccip_gateway_deny_cidrs: Option<String>,
    #[command(flatten)]
    pub(crate) bounds: ApiBoundsConfig,
    #[command(flatten)]
    pub(crate) label_staging: LabelStagingConfig,
    #[arg(
        long,
        env = "BIGNAME_API_PHASE_HEARTBEAT_MAX_AGE_SECS",
        default_value_t = crate::state::DEFAULT_PHASE_HEARTBEAT_MAX_AGE_SECS
    )]
    pub(crate) phase_heartbeat_max_age_secs: i64,
    #[arg(
        long,
        env = "BIGNAME_API_STATUS_PROVIDER_TIMEOUT_MS",
        default_value_t = crate::v2::support::status_freshness::DEFAULT_PROVIDER_TIMEOUT_MS
    )]
    pub(crate) status_provider_timeout_ms: u64,
    #[arg(
        long,
        env = "BIGNAME_API_STATUS_PROVIDER_REFRESH_SECS",
        default_value_t = crate::v2::support::status_freshness::DEFAULT_PROVIDER_REFRESH_SECS
    )]
    pub(crate) status_provider_refresh_secs: u64,
    #[arg(
        long,
        env = "BIGNAME_API_STATUS_PROVIDER_CACHE_TTL_SECS",
        default_value_t = crate::v2::support::status_freshness::DEFAULT_PROVIDER_CACHE_TTL_SECS
    )]
    pub(crate) status_provider_cache_ttl_secs: u64,
    #[arg(
        long,
        env = "BIGNAME_API_STATUS_MAX_BLOCK_LAG",
        default_value_t = crate::v2::support::status_freshness::DEFAULT_MAX_BLOCK_LAG
    )]
    pub(crate) status_max_block_lag: i64,
    #[arg(
        long,
        env = "BIGNAME_API_STATUS_MAX_LAG_SECS",
        default_value_t = crate::v2::support::status_freshness::DEFAULT_MAX_LAG_SECS
    )]
    pub(crate) status_max_lag_secs: i64,
    /// How many blocks the family publication may trail the stored head and still be served.
    #[arg(
        long,
        env = "BIGNAME_API_PUBLICATION_LAG_TOLERANCE_BLOCKS",
        default_value_t = bigname_storage::PROJECT_PUBLICATION_LAG_TOLERANCE_BLOCKS,
        value_parser = clap::value_parser!(i64).range(0..)
    )]
    pub(crate) publication_lag_tolerance_blocks: i64,
    #[command(flatten)]
    pub(crate) database: DatabaseConfig,
}

impl ServeArgs {
    pub(crate) fn effective_lookup_chain_rpc_urls(&self) -> Result<bigname_lookup::ChainRpcUrls> {
        validate_rpc_timeouts(self.rpc_connect_timeout_ms, self.rpc_timeout_ms)?;
        bigname_lookup::ChainRpcUrls::from_entries(&self.chain_rpc_urls)?.with_http_timeouts(
            Duration::from_millis(self.rpc_connect_timeout_ms),
            Duration::from_millis(self.rpc_timeout_ms),
        )
    }

    pub(crate) fn gateway_destination_policy(
        &self,
    ) -> Result<bigname_lookup::GatewayDestinationPolicy> {
        bigname_lookup::GatewayDestinationPolicy::from_deny_list(
            self.ccip_gateway_deny_cidrs.as_deref().unwrap_or_default(),
        )
        .context("BIGNAME_API_CCIP_GATEWAY_DENY_CIDRS is invalid")
    }
}

fn validate_rpc_timeouts(connect_timeout_ms: u64, total_timeout_ms: u64) -> Result<()> {
    ensure!(
        connect_timeout_ms > 0,
        "BIGNAME_API_RPC_CONNECT_TIMEOUT_MS must be greater than zero"
    );
    ensure!(
        total_timeout_ms > 0,
        "BIGNAME_API_RPC_TIMEOUT_MS must be greater than zero"
    );
    ensure!(
        connect_timeout_ms < total_timeout_ms,
        "BIGNAME_API_RPC_CONNECT_TIMEOUT_MS must be less than BIGNAME_API_RPC_TIMEOUT_MS"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    fn serve_args(arguments: &[&str]) -> super::ServeArgs {
        let cli =
            super::Cli::try_parse_from(["bigname-api", "serve"].iter().chain(arguments).copied())
                .expect("serve arguments must parse");
        let super::Command::Serve(args) = cli.command;
        *args
    }

    #[test]
    fn the_gateway_deny_list_is_empty_by_default() {
        let policy = serve_args(&[])
            .gateway_destination_policy()
            .expect("an absent deny list is valid");
        assert!(policy.is_empty());
    }

    #[test]
    fn the_gateway_deny_list_accepts_trimmed_ranges_of_both_families() {
        let policy = serve_args(&["--ccip-gateway-deny-cidrs= 198.51.100.0/24 , 2001:db8:1::/48 "])
            .gateway_destination_policy()
            .expect("two valid ranges parse");
        assert_eq!(policy.len(), 2);
    }

    #[test]
    fn a_malformed_gateway_deny_list_entry_refuses_startup_and_is_named() {
        for (value, entry) in [
            ("198.51.100.0/33", "198.51.100.0/33"),
            ("198.51.100.0/24,nonsense", "nonsense"),
        ] {
            let flag = format!("--ccip-gateway-deny-cidrs={value}");
            let error = serve_args(&[flag.as_str()])
                .gateway_destination_policy()
                .expect_err("a malformed entry must refuse startup");
            let diagnostic = format!("{error:#}");
            assert!(
                diagnostic.contains("BIGNAME_API_CCIP_GATEWAY_DENY_CIDRS")
                    && diagnostic.contains(&format!("`{entry}`")),
                "{diagnostic}"
            );
        }
    }

    #[test]
    fn label_staging_defaults_to_ten_writes_a_second_and_can_be_switched_off() {
        let staging = serve_args(&[]).label_staging;
        assert_eq!(
            (
                staging.per_second,
                staging.burst,
                staging.max_labels,
                staging.max_in_flight
            ),
            (10, 20, 65_536, 2)
        );
        let off = serve_args(&["--label-staging-per-second=0"]).label_staging;
        assert_eq!(off.per_second, 0);
        off.validate()
            .expect("staging off is a valid configuration");
    }

    #[test]
    fn the_walk_index_set_check_refuses_by_default_and_takes_only_its_two_values() {
        assert_eq!(
            serve_args(&[]).walk_index_set_check,
            super::WalkIndexSetCheck::Refuse
        );
        assert_eq!(
            serve_args(&["--walk-index-set-check=warn"]).walk_index_set_check,
            super::WalkIndexSetCheck::Warn
        );
        for value in ["off", "skip"] {
            let flag = format!("--walk-index-set-check={value}");
            let error = super::Cli::try_parse_from(["bigname-api", "serve", flag.as_str()])
                .expect_err("only refuse and warn are accepted");
            assert_eq!(
                error.kind(),
                clap::error::ErrorKind::InvalidValue,
                "{value}"
            );
        }
    }

    #[test]
    fn a_negative_publication_lag_tolerance_is_refused() {
        let error = super::Cli::try_parse_from([
            "bigname-api",
            "serve",
            "--publication-lag-tolerance-blocks=-1",
        ])
        .expect_err("a negative tolerance is refused");
        assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
        assert!(
            error
                .to_string()
                .contains("publication-lag-tolerance-blocks"),
            "{error}"
        );
    }
}
