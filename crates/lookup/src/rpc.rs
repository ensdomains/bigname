use std::{
    collections::BTreeMap,
    sync::{Arc, LazyLock},
    time::Duration,
};

use alloy_json_rpc::{Id, Request as JsonRpcRequest, RequestPacket};
use alloy_transport_http::Http;
use anyhow::{Context, Result, bail, ensure};
use reqwest::Url;
use serde_json::Value;
use tokio::sync::OnceCell;
use tower::Service;

pub(crate) use crate::json_rpc_envelope::{JsonRpcCallError, JsonRpcCallResult};
use crate::{
    RpcChainCheckError,
    json_rpc_envelope::classify_response,
    rpc_chain_check::{UnreachedChain, configured_client},
};

static JSON_RPC_HTTP_CLIENT: LazyLock<reqwest::Client> = LazyLock::new(reqwest::Client::new);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct RpcHttpTimeouts {
    connect: Duration,
    total: Duration,
}

impl RpcHttpTimeouts {
    fn new(connect: Duration, total: Duration) -> Result<Self> {
        ensure!(
            !connect.is_zero(),
            "RPC connect timeout must be greater than zero"
        );
        ensure!(
            !total.is_zero(),
            "RPC total timeout must be greater than zero"
        );
        ensure!(
            connect < total,
            "RPC connect timeout must be less than RPC total timeout"
        );
        Ok(Self { connect, total })
    }
}

fn build_json_rpc_http_client(timeouts: RpcHttpTimeouts) -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .connect_timeout(timeouts.connect)
        .timeout(timeouts.total)
        .build()
        .context("failed to configure lookup JSON-RPC HTTP client")
}

#[derive(Clone)]
struct ConfiguredRpcHttpClient {
    client: reqwest::Client,
    timeouts: RpcHttpTimeouts,
}

impl std::fmt::Debug for ConfiguredRpcHttpClient {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ConfiguredRpcHttpClient")
            .field("timeouts", &self.timeouts)
            .finish_non_exhaustive()
    }
}

impl PartialEq for ConfiguredRpcHttpClient {
    fn eq(&self, other: &Self) -> bool {
        self.timeouts == other.timeouts
    }
}

impl Eq for ConfiguredRpcHttpClient {}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ChainRpcUrls {
    urls: BTreeMap<String, String>,
    configured_http_client: Option<ConfiguredRpcHttpClient>,
    unreached_chains: BTreeMap<String, Arc<UnreachedChain>>,
}

impl ChainRpcUrls {
    pub fn from_entries(entries: &[String]) -> Result<Self> {
        let mut urls = BTreeMap::new();
        for entry in entries {
            for item in entry
                .split(',')
                .map(str::trim)
                .filter(|item| !item.is_empty())
            {
                let (chain, url) = item.split_once('=').with_context(|| {
                    format!("invalid chain RPC entry {item}; expected <chain>=<url>")
                })?;
                let chain = chain.trim();
                let url = url.trim();
                if chain.is_empty() || url.is_empty() {
                    bail!("invalid chain RPC entry {item}; expected non-empty <chain>=<url>");
                }
                if urls.insert(chain.to_owned(), url.to_owned()).is_some() {
                    bail!("duplicate chain RPC entry for {chain}");
                }
            }
        }
        Ok(Self {
            urls,
            configured_http_client: None,
            unreached_chains: BTreeMap::new(),
        })
    }

    pub fn from_comma_delimited(value: &str) -> Result<Self> {
        Self::from_entries(&[value.to_owned()])
    }

    pub fn is_empty(&self) -> bool {
        self.urls.is_empty()
    }

    pub fn url_for(&self, chain_id: &str) -> Option<&str> {
        self.urls.get(chain_id).map(String::as_str)
    }

    pub fn with_http_timeouts(
        mut self,
        connect_timeout: Duration,
        total_timeout: Duration,
    ) -> Result<Self> {
        let timeouts = RpcHttpTimeouts::new(connect_timeout, total_timeout)?;
        self.configured_http_client = Some(ConfiguredRpcHttpClient {
            client: build_json_rpc_http_client(timeouts)?,
            timeouts,
        });
        Ok(self)
    }

    /// Holds back lookups on `chain`, whose endpoint could not be asked yet, until it passes the
    /// RPC chain check. Clones made afterwards share the outcome.
    #[must_use]
    pub fn with_unreached_chain(
        mut self,
        chain: &str,
        expected_chain_id: u64,
        check_genesis: bool,
    ) -> Self {
        self.unreached_chains.insert(
            chain.to_owned(),
            Arc::new(UnreachedChain::new(chain, expected_chain_id, check_genesis)),
        );
        self
    }

    /// Runs the RPC chain check that is still open for `chain`, if there is one.
    pub async fn ensure_chain_checked(
        &self,
        chain: &str,
    ) -> std::result::Result<(), RpcChainCheckError> {
        let Some(unreached) = self.unreached_chains.get(chain) else {
            return Ok(());
        };
        let client = configured_client(self, chain)?;
        unreached.ensure_checked(&client).await
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.urls
            .iter()
            .map(|(chain_id, url)| (chain_id.as_str(), url.as_str()))
    }
}

pub async fn fetch_network_head_block_number(endpoint: &str) -> Result<i64> {
    let response = JsonRpcHttpClient::new(endpoint)?
        .call("eth_blockNumber", Vec::new())
        .await?;
    let result = response.result.map_err(|error| {
        anyhow::anyhow!(
            "eth_blockNumber failed with provider code {:?}: {}",
            error.code,
            error.message
        )
    })?;
    parse_quantity_i64(&result).context("eth_blockNumber returned an invalid block quantity")
}

fn parse_quantity_i64(value: &Value) -> Result<i64> {
    let quantity = value
        .as_str()
        .context("JSON-RPC quantity must be a string")?;
    let digits = quantity
        .strip_prefix("0x")
        .context("JSON-RPC quantity must start with 0x")?;
    if digits.is_empty() {
        bail!("JSON-RPC quantity must contain hexadecimal digits");
    }
    let value = u64::from_str_radix(digits, 16).context("JSON-RPC quantity is not hexadecimal")?;
    i64::try_from(value).context("JSON-RPC quantity exceeds the supported signed block range")
}

#[derive(Clone)]
pub(crate) struct JsonRpcHttpClient {
    transport: Http<reqwest::Client>,
    has_configured_timeouts: bool,
    unreached_chain: Option<Arc<UnreachedChain>>,
    chain_check: OnceCell<std::result::Result<(), RpcChainCheckError>>,
}

/// The endpoint was reached and did not answer in time.
pub(crate) fn is_response_timeout(error: &reqwest::Error) -> bool {
    error.is_timeout() && !error.is_connect()
}

impl JsonRpcHttpClient {
    pub(crate) fn new(endpoint: &str) -> Result<Self> {
        Self::with_client(endpoint, JSON_RPC_HTTP_CLIENT.clone(), false)
    }

    pub(crate) fn new_for_rpc_urls(endpoint: &str, rpc_urls: &ChainRpcUrls) -> Result<Self> {
        match &rpc_urls.configured_http_client {
            Some(config) => Self::with_client(endpoint, config.client.clone(), true),
            None => Self::new(endpoint),
        }
    }

    /// As `new_for_rpc_urls`, but the first request to a chain the startup check could not reach
    /// runs that check. All requests of this client, which serves one lookup, share the outcome.
    pub(crate) fn new_for_chain(
        endpoint: &str,
        chain: &str,
        rpc_urls: &ChainRpcUrls,
    ) -> Result<Self> {
        Ok(Self {
            unreached_chain: rpc_urls.unreached_chains.get(chain).cloned(),
            ..Self::new_for_rpc_urls(endpoint, rpc_urls)?
        })
    }

    /// Why this client refused a request, when its endpoint serves another chain.
    pub(crate) fn chain_refusal(&self) -> Option<&str> {
        match self.chain_check.get() {
            Some(Err(RpcChainCheckError::Refused(message))) => Some(message),
            _ => None,
        }
    }

    fn with_client(
        endpoint: &str,
        client: reqwest::Client,
        has_configured_timeouts: bool,
    ) -> Result<Self> {
        let endpoint = endpoint
            .parse::<Url>()
            .context("failed to parse RPC endpoint URL")?;
        if !matches!(endpoint.scheme(), "http" | "https") {
            bail!(
                "unsupported RPC endpoint scheme {}; lookup supports http:// and https:// URLs",
                endpoint.scheme()
            );
        }
        Ok(Self {
            transport: Http::with_client(client, endpoint),
            has_configured_timeouts,
            unreached_chain: None,
            chain_check: OnceCell::new(),
        })
    }

    pub(crate) fn is_configured_timeout(&self, error: &anyhow::Error) -> bool {
        self.has_configured_timeouts
            && error.chain().any(|cause| {
                cause.downcast_ref().is_some_and(is_response_timeout)
                    || matches!(
                        cause.downcast_ref(),
                        Some(RpcChainCheckError::Unreachable {
                            response_timeout: true,
                            ..
                        })
                    )
            })
    }

    pub(crate) async fn call(&self, method: &str, params: Vec<Value>) -> Result<JsonRpcCallResult> {
        if let Some(unreached) = &self.unreached_chain {
            self.chain_check
                .get_or_init(|| unreached.ensure_checked(self))
                .await
                .clone()?;
        }
        self.call_unchecked(method, params).await
    }

    /// Sends without the chain check, for the check itself.
    pub(crate) async fn call_unchecked(
        &self,
        method: &str,
        params: Vec<Value>,
    ) -> Result<JsonRpcCallResult> {
        let request = JsonRpcRequest::new(method.to_owned(), Id::Number(1), params)
            .serialize()
            .context("failed to encode JSON-RPC request")?;
        let request_payload = serde_json::from_str(request.serialized().get())
            .context("failed to decode serialized JSON-RPC request")?;
        let (response_payload, result) = self.send_json_rpc_request(method, request).await?;
        Ok(JsonRpcCallResult {
            request_payload,
            response_payload,
            result,
        })
    }

    async fn send_json_rpc_request(
        &self,
        request_context: &str,
        request: alloy_json_rpc::SerializedRequest,
    ) -> Result<(Value, std::result::Result<Value, JsonRpcCallError>)> {
        let mut transport = self.transport.clone();
        let response = transport
            .call(RequestPacket::Single(request))
            .await
            .with_context(|| format!("failed to send JSON-RPC request for {request_context}"))?;
        classify_response(request_context, response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rpc_entries_and_quantities_are_strict() -> Result<()> {
        let urls = ChainRpcUrls::from_comma_delimited(
            "ethereum-mainnet=https://rpc.example.test,base-mainnet=http://localhost:8545",
        )?;
        assert_eq!(
            urls.url_for("ethereum-mainnet"),
            Some("https://rpc.example.test")
        );
        assert!(ChainRpcUrls::from_comma_delimited("ethereum-mainnet=").is_err());
        assert_eq!(parse_quantity_i64(&Value::String("0x2a".to_owned()))?, 42);
        assert!(parse_quantity_i64(&Value::String("2a".to_owned())).is_err());
        Ok(())
    }

    #[test]
    fn timeout_configuration_rejects_zero_and_inverted_values() {
        assert!(RpcHttpTimeouts::new(Duration::ZERO, Duration::from_secs(8)).is_err());
        assert!(RpcHttpTimeouts::new(Duration::from_secs(8), Duration::from_secs(8)).is_err());
    }
}
