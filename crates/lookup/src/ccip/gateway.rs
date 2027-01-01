use std::{sync::LazyLock, time::Duration};

use alloy_primitives::Bytes;
use alloy_sol_types::{Revert, SolCall, SolError, SolValue, abi::AbiDecoderConfig, sol};
use anyhow::{Context, Result, bail};
use futures_util::{StreamExt, stream};
use reqwest::StatusCode;
use serde_json::{Value, json};

use super::{
    OffchainLookup,
    destination::{self, GatewayRefusalClass},
};
use crate::abi::{hex_string, hex_to_bytes};

const LOCAL_BATCH_GATEWAY_URL: &str = "x-batch-gateway:true";
const MAX_GATEWAY_URLS: usize = 4;
/// A batch the Universal Resolver builds carries one lookup per call it was
/// asked to make: one for a plain resolver call, one per entry of a
/// `multicall()` (upstream: .refs/ens_v1/contracts/universalResolver/ResolverCaller.sol:L98-L122 @ ens_v1@91c966f;
/// upstream: .refs/ens_v1/contracts/ccipRead/CCIPBatcher.sol:L42-L53 @ ens_v1@91c966f),
/// and bigname asks for one record per call. The batch calldata is still
/// contract-chosen revert data, so its length is capped before any request is
/// launched, the fan-out runs a few requests at a time, and the decoded inner
/// responses share the single-answer byte cap below.
const MAX_BATCH_GATEWAY_REQUESTS: usize = 8;
const MAX_BATCH_GATEWAY_CONCURRENCY: usize = 4;
/// How many batch queries, one inside the other, are read for failed entries.
const MAX_BATCH_DEPTH: usize = 4;
#[cfg(not(test))]
const GATEWAY_CONNECT_TIMEOUT: Duration = Duration::from_millis(1000);
#[cfg(test)]
const GATEWAY_CONNECT_TIMEOUT: Duration = Duration::from_millis(100);
const GATEWAY_TIMEOUT: Duration = Duration::from_millis(1500);
/// A CCIP-Read answer is one ABI-encoded resolver result. Cap the read so a
/// gateway URL decoded from revert data cannot stream unbounded bytes into the
/// serving path within the request timeout.
const MAX_GATEWAY_RESPONSE_BYTES: usize = 1 << 20;

static HTTP_CLIENT: LazyLock<reqwest::Client> = LazyLock::new(|| {
    reqwest::Client::builder()
        .connect_timeout(GATEWAY_CONNECT_TIMEOUT)
        .timeout(GATEWAY_TIMEOUT)
        // A gateway answers in one hop. Following redirects would let a URL that
        // passed any origin check bounce the request to an unrelated host, so a
        // 3xx is surfaced as an ordinary unsuccessful gateway status instead.
        .redirect(reqwest::redirect::Policy::none())
        // A proxy would dial the peer itself, out of the resolver's sight.
        .no_proxy()
        .dns_resolver(destination::FilteringResolver)
        .build()
        .expect("CCIP gateway HTTP client configuration must be valid")
});

mod contracts {
    use super::*;

    sol! {
        #[derive(Debug, PartialEq, Eq)]
        struct Request {
            address sender;
            string[] urls;
            bytes data;
        }

        error HttpError(uint16 status, string message);

        function query(Request[] requests) external view returns (
            bool[] failures,
            bytes[] responses
        );
    }
}

#[derive(Debug)]
pub(crate) struct GatewayError {
    message: String,
    refusal: Option<GatewayRefusalClass>,
}

impl GatewayError {
    pub const fn refusal(&self) -> Option<GatewayRefusalClass> {
        self.refusal
    }
}

impl std::fmt::Display for GatewayError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for GatewayError {}

pub(crate) async fn fetch(lookup: &OffchainLookup) -> std::result::Result<Vec<u8>, GatewayError> {
    fetch_inner(lookup).await.map_err(|error| GatewayError {
        refusal: destination::refusal_class(&error),
        message: format!("failed to complete CCIP-Read gateway request: {error:#}"),
    })
}

async fn fetch_inner(lookup: &OffchainLookup) -> Result<Vec<u8>> {
    if lookup
        .urls
        .iter()
        .any(|url| url.eq_ignore_ascii_case(LOCAL_BATCH_GATEWAY_URL))
    {
        return fetch_batch(decode_batch_query(&lookup.call_data)?).await;
    }
    fetch_standard(&lookup.sender, &lookup.urls, &lookup.call_data).await
}

async fn fetch_batch(requests: Vec<BatchRequest>) -> Result<Vec<u8>> {
    if requests.len() > MAX_BATCH_GATEWAY_REQUESTS {
        bail!(
            "CCIP batch gateway query carries {} requests; at most {MAX_BATCH_GATEWAY_REQUESTS} are followed",
            requests.len()
        );
    }
    let mut results = stream::iter(requests)
        .map(|request| async move {
            fetch_standard(&request.sender, &request.urls, &request.data).await
        })
        .buffered(MAX_BATCH_GATEWAY_CONCURRENCY);
    let mut failures = Vec::new();
    let mut responses = Vec::new();
    let mut transport_error = None;
    let mut total_bytes = 0_usize;
    while let Some(result) = results.next().await {
        let response = match result {
            Ok(response) => {
                failures.push(false);
                response
            }
            // One refused inner request refuses the record, as the standard path does.
            Err(error) if destination::refusal_class(&error).is_some() => return Err(error),
            Err(error) => match retain_transport_error(&mut transport_error, error) {
                Ok(()) => continue,
                Err(error) => {
                    failures.push(true);
                    failed_entry(&error)
                }
            },
        };
        total_bytes += response.len();
        if total_bytes > MAX_GATEWAY_RESPONSE_BYTES {
            bail!(
                "CCIP batch gateway responses exceeded {MAX_GATEWAY_RESPONSE_BYTES} bytes in total"
            );
        }
        responses.push(response);
    }
    if let Some(error) = transport_error {
        return Err(error);
    }
    let responses = responses
        .iter()
        .map(|response| Bytes::copy_from_slice(response))
        .collect::<Vec<_>>();
    Ok((failures, responses).abi_encode_params())
}

/// A failed entry in the form the [protocol](https://docs.ens.domains/ensip/21/) asks for:
/// `HttpError` for an unsuccessful status
/// (upstream: .refs/ens_v1/contracts/ccipRead/IBatchGateway.sol:L8-L10 @ ens_v1@91c966f), and
/// `Error(string)` for any other failure, such as an undecodable body.
fn failed_entry(error: &anyhow::Error) -> Vec<u8> {
    let message = format!("CCIP gateway request failed: {error}");
    match error.downcast_ref::<GatewayStatusError>() {
        Some(error) => contracts::HttpError {
            status: error.status.as_u16(),
            message,
        }
        .abi_encode(),
        None => Revert::from(message).abi_encode(),
    }
}

/// The entries of failed requests in a batch gateway's `answer` to `query`, whether this client
/// or a remote gateway made the answer. A request can be a batch query of its own, and its answer
/// is read the same way. Any other query has none.
pub(super) fn failed_entries(query: &[u8], answer: &[u8]) -> Vec<Bytes> {
    failed_entries_within(MAX_BATCH_DEPTH, query, answer).unwrap_or_default()
}

fn failed_entries_within(depth: usize, query: &[u8], answer: &[u8]) -> Option<Vec<Bytes>> {
    let depth = depth.checked_sub(1)?;
    let strict = AbiDecoderConfig::new().strict(true);
    let query = contracts::queryCall::abi_decode_with_config(query, strict).ok()?;
    let (failures, responses) =
        <(Vec<bool>, Vec<Bytes>)>::abi_decode_params_with_config(answer, strict).ok()?;
    let entries = query.requests.iter().zip(failures).zip(responses).flat_map(
        |((request, failed), response)| {
            if failed {
                vec![response]
            } else {
                failed_entries_within(depth, &request.data, &response).unwrap_or_default()
            }
        },
    );
    Some(entries.collect())
}

#[cfg(test)]
pub(crate) fn encode_batch_query_for_test(
    requests: Vec<(alloy_primitives::Address, Vec<String>, Vec<u8>)>,
) -> Vec<u8> {
    let requests = requests
        .into_iter()
        .map(|(sender, urls, data)| contracts::Request {
            sender,
            urls,
            data: Bytes::from(data),
        })
        .collect();
    contracts::queryCall { requests }.abi_encode()
}

struct BatchRequest {
    sender: String,
    urls: Vec<String>,
    data: Vec<u8>,
}

fn decode_batch_query(call_data: &[u8]) -> Result<Vec<BatchRequest>> {
    let decoded = contracts::queryCall::abi_decode(call_data)
        .context("batch gateway query calldata malformed")?;
    Ok(decoded
        .requests
        .into_iter()
        .map(|request| BatchRequest {
            sender: hex_string(request.sender.as_slice()),
            urls: request.urls,
            data: request.data.to_vec(),
        })
        .collect())
}

async fn fetch_standard(sender: &str, urls: &[String], call_data: &[u8]) -> Result<Vec<u8>> {
    let data = hex_string(call_data);
    let mut last_error = None;
    let mut transport_error = None;
    for template in urls
        .iter()
        .filter(|url| !url.eq_ignore_ascii_case(LOCAL_BATCH_GATEWAY_URL))
        .take(MAX_GATEWAY_URLS)
    {
        match fetch_one(template, sender, &data).await {
            Ok(response) => return Ok(response),
            // A resolver that lists a refused destination gets no later URL tried.
            Err(error) if destination::refusal_class(&error).is_some() => return Err(error),
            Err(error)
                if error
                    .downcast_ref::<GatewayStatusError>()
                    .is_some_and(GatewayStatusError::is_client_error) =>
            {
                return Err(transport_error.unwrap_or(error));
            }
            Err(error) => match retain_transport_error(&mut transport_error, error) {
                Ok(()) => {}
                Err(error) => last_error = Some(error),
            },
        }
    }

    if let Some(error) = transport_error.or(last_error) {
        Err(error)
    } else {
        bail!("CCIP-Read supplied no usable HTTP gateway URL")
    }
}

async fn fetch_one(template: &str, sender: &str, data: &str) -> Result<Vec<u8>> {
    let url = template.replace("{sender}", sender);
    let use_get = url.contains("{data}");
    let url = if use_get {
        url.replace("{data}", data)
    } else {
        url
    };
    let parsed = ensure_fetchable_scheme(&url)?;
    destination::check_literal_host(&parsed)?;
    let response = if use_get {
        HTTP_CLIENT.get(&url).send().await
    } else {
        HTTP_CLIENT
            .post(&url)
            .json(&json!({ "sender": sender, "data": data }))
            .send()
            .await
    }
    .with_context(|| format!("failed to send CCIP gateway request to {url}"))?;
    let status = response.status();
    let body = read_capped_body(response)
        .await
        .with_context(|| format!("failed to read CCIP gateway response from {url}"))?;
    if !status.is_success() {
        return Err(GatewayStatusError { status }.into());
    }
    decode_body(&body).with_context(|| format!("failed to decode CCIP gateway response from {url}"))
}

/// The URL list is a field of the `OffchainLookup` error the reverting contract
/// raises (upstream: .refs/ens_v1/contracts/ccipRead/EIP3668.sol:L6-L12 @ ens_v1@91c966f),
/// filled from that contract's own state — the Basenames L1 resolver copies its
/// `url` storage into it (upstream: .refs/basenames/src/L1/L1Resolver.sol:L171-L173 @ basenames@1809bbc)
/// — so `lookup.urls` is contract-chosen input decoded from revert data.
/// Restrict it to the two schemes a gateway is defined over before the client
/// is handed the string.
fn ensure_fetchable_scheme(url: &str) -> Result<reqwest::Url> {
    let parsed = reqwest::Url::parse(url)
        .with_context(|| format!("CCIP gateway URL is not a valid absolute URL: {url}"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        bail!(
            "CCIP gateway URL scheme `{}` is not supported: {url}",
            parsed.scheme()
        );
    }
    Ok(parsed)
}

async fn read_capped_body(mut response: reqwest::Response) -> Result<Vec<u8>> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if body.len() + chunk.len() > MAX_GATEWAY_RESPONSE_BYTES {
            bail!("CCIP gateway response exceeded {MAX_GATEWAY_RESPONSE_BYTES} bytes");
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

fn decode_body(body: &[u8]) -> Result<Vec<u8>> {
    if let Ok(value) = serde_json::from_slice::<Value>(body) {
        let payload = match value {
            Value::Object(object) => object
                .get("data")
                .and_then(Value::as_str)
                .map(str::to_owned),
            Value::String(value) => Some(value),
            _ => None,
        };
        if let Some(payload) = payload {
            return hex_to_bytes(&payload);
        }
    }
    let text = std::str::from_utf8(body).context("gateway response is not UTF-8")?;
    hex_to_bytes(text.trim())
}

fn is_transport_error(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause.downcast_ref::<reqwest::Error>().is_some_and(|error| {
            error.is_timeout()
                || error.is_connect()
                || error.is_body()
                || (error.is_request()
                    && !error.is_builder()
                    && !error.is_redirect()
                    && !error.is_status()
                    && !error.is_decode())
        })
    })
}

/// Keeps the first transport error and hands any other error back.
fn retain_transport_error(
    selected: &mut Option<anyhow::Error>,
    error: anyhow::Error,
) -> std::result::Result<(), anyhow::Error> {
    if !is_transport_error(&error) {
        return Err(error);
    }
    selected.get_or_insert(error);
    Ok(())
}

#[derive(Debug)]
struct GatewayStatusError {
    status: StatusCode,
}

impl GatewayStatusError {
    fn is_client_error(&self) -> bool {
        self.status.is_client_error()
    }
}

impl std::fmt::Display for GatewayStatusError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "CCIP gateway returned HTTP {}", self.status)
    }
}

impl std::error::Error for GatewayStatusError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_entries_are_read_to_the_batch_depth() {
        let sender = alloy_primitives::Address::ZERO;
        let entry = Bytes::from_static(&[0xca, 0xfe]);
        let mut query = encode_batch_query_for_test(vec![(sender, Vec::new(), vec![0x00])]);
        let mut answer = (vec![true], vec![entry.clone()]).abi_encode_params();
        for depth in 1..=5 {
            let expected = if depth <= 4 {
                vec![entry.clone()]
            } else {
                Vec::new()
            };
            assert_eq!(failed_entries(&query, &answer), expected, "{depth} deep");
            query = encode_batch_query_for_test(vec![(sender, Vec::new(), query)]);
            answer = (vec![false], vec![Bytes::from(answer)]).abi_encode_params();
        }
    }

    #[test]
    fn only_http_schemes_reach_the_gateway_client() {
        for url in ["http://gateway.invalid/q", "https://gateway.invalid/q"] {
            assert!(ensure_fetchable_scheme(url).is_ok(), "rejected {url}");
        }
        // `lookup.urls` is decoded from the reverting contract's `OffchainLookup`
        // data (upstream: .refs/ens_v1/contracts/ccipRead/EIP3668.sol:L6-L12 @ ens_v1@91c966f),
        // so a non-HTTP scheme and a relative reference must both fail before
        // the client sees them.
        for url in [
            "file:///etc/passwd",
            "ftp://gateway.invalid/q",
            "gopher://gateway.invalid/",
            "data:text/plain,payload",
            "/etc/passwd",
            "",
        ] {
            assert!(ensure_fetchable_scheme(url).is_err(), "accepted {url}");
        }
    }

    #[test]
    fn portable_gateway_response_shapes_match_legacy_execution() -> Result<()> {
        for body in [
            br#"{"data":"0xabcd"}"#.as_slice(),
            br#""0xabcd""#.as_slice(),
            b"0xabcd\n".as_slice(),
        ] {
            assert_eq!(decode_body(body)?, vec![0xab, 0xcd]);
        }
        Ok(())
    }

    #[test]
    fn batch_gateway_query_round_trips() -> Result<()> {
        let requests = vec![contracts::Request {
            sender: "0x1111111111111111111111111111111111111111".parse()?,
            urls: vec!["https://gateway.example/{data}".to_owned()],
            data: Bytes::from(vec![0xab, 0xcd]),
        }];
        let calldata = contracts::queryCall { requests }.abi_encode();
        let decoded = decode_batch_query(&calldata)?;
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].data, vec![0xab, 0xcd]);
        Ok(())
    }
}
