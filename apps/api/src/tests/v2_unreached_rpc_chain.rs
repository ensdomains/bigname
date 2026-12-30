use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};

use super::*;
use crate::v2::support::status_freshness::{
    NetworkHeadStatus, StatusFreshness, StatusFreshnessConfig,
};
use bigname_domain::vocabulary::ChainId;

const DOWN: u64 = 0;
const MAINNET: u64 = 1;
const SEPOLIA: u64 = 11_155_111;

/// An endpoint that closes every connection until the test brings it up on a chain.
struct Node {
    url: String,
    chain_id: Arc<AtomicU64>,
    methods: Arc<Mutex<Vec<String>>>,
}

impl Node {
    async fn down(answer_delay: std::time::Duration) -> Result<Self> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}/secret-key", listener.local_addr()?);
        let chain_id = Arc::new(AtomicU64::new(DOWN));
        let methods = Arc::new(Mutex::new(Vec::new()));
        let (served_chain, seen) = (Arc::clone(&chain_id), Arc::clone(&methods));
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let served = served_chain.load(Ordering::SeqCst);
                if served == DOWN {
                    continue;
                }
                let Ok(request) = read_primary_name_mock_rpc_request(&mut socket).await else {
                    continue;
                };
                let method = request["method"].as_str().unwrap_or_default().to_owned();
                let genesis = if served == MAINNET {
                    ChainId::EthereumMainnet.genesis_hash()
                } else {
                    ChainId::EthereumSepolia.genesis_hash()
                };
                let result = match method.as_str() {
                    "eth_chainId" => json!(format!("{served:#x}")),
                    "eth_getBlockByNumber" => json!({ "hash": genesis }),
                    "eth_blockNumber" => json!("0x2a"),
                    _ => resolution_universal_resolver_addr60_response(FAMILY_BOB),
                };
                seen.lock().unwrap().push(method);
                tokio::time::sleep(answer_delay).await;
                let _ = write_primary_name_mock_rpc_response(&mut socket, result).await;
            }
        });
        Ok(Self {
            url,
            chain_id,
            methods,
        })
    }

    fn serve(&self, chain_id: u64) {
        self.chain_id.store(chain_id, Ordering::SeqCst);
    }

    fn take_methods(&self) -> Vec<String> {
        std::mem::take(&mut *self.methods.lock().unwrap())
    }

    /// The API's startup check against this endpoint.
    async fn start(&self) -> Result<bigname_lookup::ChainRpcUrls> {
        let urls =
            bigname_lookup::ChainRpcUrls::from_entries(&[format!("{FAMILY_CHAIN}={}", self.url)])?;
        crate::startup_preflight::ensure_rpc_chains(&urls, true).await?;
        Ok(urls)
    }
}

async fn read_verified_address(state: &AppState) -> Result<Value> {
    let response = app_router(state.clone())
        .oneshot(
            Request::builder()
                .uri("/v1/names/alpha.eth/records?source=verified&keys=addr:60")
                .body(Body::empty())?,
        )
        .await?;
    let status = response.status();
    let body: Value = read_json(response).await?;
    assert_eq!(status, StatusCode::OK, "{body:#}");
    Ok(body["data"]["records"]["addr:60"].clone())
}

#[tokio::test]
async fn an_endpoint_down_at_startup_serves_no_verified_answer_from_another_chain() -> Result<()> {
    let database = TestDatabase::new_migrated().await?;
    let id = seed_family_lookup_fixture(&database).await?;
    let node = Node::down(std::time::Duration::ZERO).await?;
    let urls = node.start().await?;
    let state = AppState::new_with_rpc_urls(database.pool.clone(), urls.clone())
        .with_public_namespaces_for_test(["ens"]);

    node.serve(SEPOLIA);
    let record = read_verified_address(&state).await?;
    assert_eq!(record["status"], "stale", "{record:#}");
    assert!(record.get("value").is_none_or(Value::is_null), "{record:#}");
    let error = bigname_lookup::LookupEngine::read_only(database.pool.clone(), urls)
        .lookup(bigname_lookup::LookupRequest::new(id, ["addr:60"])?)
        .await
        .expect_err("a Sepolia endpoint must not answer for Mainnet");
    assert_eq!(error.kind(), bigname_lookup::ErrorKind::Configuration);
    assert!(
        error
            .message()
            .contains("expected chain id 1, observed 11155111"),
        "{error}"
    );
    assert!(
        !error.message().contains("secret-key") && !error.message().contains("127.0.0.1"),
        "{error}"
    );
    assert!(!node.take_methods().contains(&"eth_call".to_owned()));

    node.serve(MAINNET);
    for methods in [
        &["eth_chainId", "eth_getBlockByNumber", "eth_call"][..],
        &["eth_call"],
    ] {
        let record = read_verified_address(&state).await?;
        assert_eq!(record["status"], "ok", "{record:#}");
        assert_eq!(record["value"], FAMILY_BOB, "{record:#}");
        assert_eq!(node.take_methods(), methods);
    }
    database.cleanup().await
}

async fn first_network_head(
    freshness: &StatusFreshness,
    urls: &bigname_lookup::ChainRpcUrls,
) -> Result<(NetworkHeadStatus, Option<i64>)> {
    freshness.spawn_refresh(urls.clone());
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let head = freshness.compare(urls, FAMILY_CHAIN, Some(42), None).await;
            if head.status != NetworkHeadStatus::Pending {
                return (head.status, head.block);
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .context("the network-head refresh never finished")
}

#[tokio::test]
async fn an_endpoint_down_at_startup_reports_no_network_head_from_another_chain() -> Result<()> {
    // Each answer takes over half the provider timeout, so the chain check may not share the head
    // read's own allowance.
    let node = Node::down(std::time::Duration::from_millis(300)).await?;
    let urls = node.start().await?;
    let config = || StatusFreshnessConfig::new(500, 3600, 7200, 5, 60);

    node.serve(SEPOLIA);
    assert_eq!(
        first_network_head(&StatusFreshness::new(config()?), &urls).await?,
        (NetworkHeadStatus::Unavailable, None)
    );
    assert_eq!(node.take_methods(), ["eth_chainId"]);

    node.serve(MAINNET);
    assert_eq!(
        first_network_head(&StatusFreshness::new(config()?), &urls).await?,
        (NetworkHeadStatus::Fresh, Some(42))
    );
    assert_eq!(
        node.take_methods(),
        ["eth_chainId", "eth_getBlockByNumber", "eth_blockNumber"]
    );
    Ok(())
}
