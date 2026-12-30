use super::*;

const ADDRESS: &str = "0x8e8db5ccef88cca9d624701db544989c996e3216";

/// A chain the startup check could not reach, with short lookup timeouts.
fn unreached(rpc_url: &str) -> AnyResult<ChainRpcUrls> {
    Ok(
        ChainRpcUrls::from_entries(&[format!("{ETHEREUM}={rpc_url}")])?
            .with_http_timeouts(Duration::from_millis(50), Duration::from_millis(150))?
            .with_unreached_chain(ETHEREUM, 1, true),
    )
}

async fn primary_name_fixture() -> AnyResult<Fixture> {
    let fixture = setup_fixture(FixtureKind::Ens, INDEXED_VALUE).await?;
    seed_manifest(
        fixture.pool(),
        ENS_NAMESPACE,
        "ens_v1_registry_l1",
        "registry",
        ENS_REGISTRY,
        "00000000-0000-0000-0000-000000000104",
    )
    .await?;
    Ok(fixture)
}

#[tokio::test]
async fn a_primary_name_is_refused_when_the_endpoint_comes_up_on_another_chain() -> AnyResult<()> {
    let (rpc_url, rpc_handle) =
        spawn_mock_rpc(vec![RpcResponse::Result(json!("0xaa36a7"))]).await?;
    let fixture = primary_name_fixture().await?;
    let error = LookupEngine::read_only(fixture.pool().clone(), unreached(&rpc_url)?)
        .lookup_ens_primary_name(ETHEREUM, ADDRESS)
        .await
        .expect_err("a Sepolia endpoint must not answer for Mainnet");
    assert_eq!(error.kind(), ErrorKind::Configuration);
    assert_eq!(
        error.message(),
        "RPC endpoint for chain ethereum-mainnet does not serve that chain: expected chain id 1, \
         observed 11155111"
    );
    let requests = join_rpc(rpc_handle).await?;
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0]["method"], "eth_chainId");
    fixture.cleanup().await
}

#[tokio::test]
async fn an_endpoint_without_a_readable_chain_id_or_block_zero_is_refused() -> AnyResult<()> {
    let (rpc_url, rpc_handle) = spawn_mock_rpc(vec![
        RpcResponse::Error {
            code: -32005,
            message: "rate limit exceeded".to_owned(),
            data: Value::Null,
        },
        RpcResponse::Result(json!("0x1")),
        RpcResponse::Result(Value::Null),
    ])
    .await?;
    let fixture = primary_name_fixture().await?;
    let engine = LookupEngine::read_only(fixture.pool().clone(), unreached(&rpc_url)?);
    for observed in ["observed an unreadable value", "observed none"] {
        let error = engine
            .lookup_ens_primary_name(ETHEREUM, ADDRESS)
            .await
            .expect_err("an unreadable answer leaves the check open");
        assert_eq!(error.kind(), ErrorKind::Configuration);
        assert!(error.message().ends_with(observed), "{error}");
    }
    let methods: Vec<_> = join_rpc(rpc_handle)
        .await?
        .iter()
        .map(|request| request["method"].clone())
        .collect();
    assert_eq!(
        methods,
        ["eth_chainId", "eth_chainId", "eth_getBlockByNumber"]
    );
    fixture.cleanup().await
}

#[tokio::test]
async fn an_endpoint_that_still_does_not_answer_fails_as_it_does_without_the_check() -> AnyResult<()>
{
    let fixture = primary_name_fixture().await?;
    let engine = |urls: ChainRpcUrls| LookupEngine::read_only(fixture.pool().clone(), urls);
    let request = || LookupRequest::new(&fixture.logical_name_id, ["text:url"]);

    let (hanging, hanging_handle) = spawn_hanging_rpc().await?;
    let response = engine(unreached(&hanging)?).lookup(request()?).await?;
    assert_eq!(
        response.records[0].failure_reason.as_deref(),
        Some("resolver_call_failed")
    );
    hanging_handle.abort();

    let (hanging, hanging_handle) = spawn_hanging_rpc().await?;
    let primary_name = engine(unreached(&hanging)?)
        .lookup_ens_primary_name(ETHEREUM, ADDRESS)
        .await?;
    assert_eq!(primary_name.status, EnsPrimaryNameStatus::ExecutionFailed);
    hanging_handle.abort();

    let closed = "http://127.0.0.1:1";
    let error = engine(unreached(closed)?)
        .lookup(request()?)
        .await
        .expect_err("a closed port is a transport failure");
    assert_eq!(error.kind(), ErrorKind::Transport);
    fixture.cleanup().await
}
