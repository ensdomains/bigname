//! A CCIP-Read gateway that cannot be reached fails the record in band as `ccip_read_failed`, on
//! every verified route and for a direct and a batched query alike. The JSON-RPC provider behind
//! the callback is ours, so its failures keep their own outcome.
use super::ens_ccip::{answering_gateway, ens_fixture, ens_offchain_lookup, live_answer};
use super::gateway_destination::{
    PATHS, assert_served, ens_batch_lookup, ens_read_lookup, read_on, script_host,
};
use super::*;
use crate::{
    LookupRecordResult, LookupRecordStatus,
    ccip::{OffchainLookup, fetch_gateway_for_test},
};

const FAILED: &str = "ccip_read_failed";

/// A gateway that accepts every connection, writes `answer` and then closes the connection, or
/// holds it open when `hold` is set.
async fn spawn_raw_gateway(
    scheme: &str,
    answer: &'static str,
    hold: bool,
) -> AnyResult<(String, JoinHandle<AnyResult<()>>)> {
    let (listener, url) = bind_admitted_gateway().await?;
    let handle = tokio::spawn(async move {
        let mut held = Vec::new();
        loop {
            let (mut socket, _) = listener.accept().await?;
            let mut scratch = [0_u8; 4096];
            let _ = socket.read(&mut scratch).await;
            let _ = socket.write_all(answer.as_bytes()).await;
            if hold {
                held.push(socket);
            }
        }
    });
    Ok((url.replacen("http", scheme, 1), handle))
}

#[track_caller]
fn assert_failed_in_band(record: &LookupRecordResult, case: &str) {
    assert_eq!(
        record.status,
        LookupRecordStatus::ExecutionFailed,
        "{case}: {record:?}"
    );
    assert_eq!(record.failure_reason.as_deref(), Some(FAILED), "{case}");
    assert_eq!(record.value, None, "{case}");
    assert!(record.ccip_read, "{case}");
}

/// Reads through `url`, once as a direct gateway query and once as the only inner request of an
/// `x-batch-gateway:true` query.
async fn assert_url_fails_in_band(url: &str, case: &str) -> AnyResult<()> {
    let fixture = ens_fixture(true).await?;
    for (form, lookup) in [
        ("direct", ens_offchain_lookup(vec![url.to_owned()])?),
        ("batch", ens_batch_lookup(vec![url.to_owned()])?),
    ] {
        let case = format!("{case}, {form}");
        let (record, refusals) = ens_read_lookup(&fixture, lookup, None)
            .await
            .with_context(|| case.clone())?;
        assert_failed_in_band(&record, &case);
        assert!(refusals.is_empty(), "{case}: {refusals:?}");
    }
    fixture.cleanup().await
}

#[tokio::test]
async fn refused_connection_fails_in_band_on_every_verified_path() -> AnyResult<()> {
    for path in PATHS {
        let outcome = read_on(path, vec![closed_port_url().await?]).await?;
        assert!(outcome.failed, "{path:?}");
        assert_eq!(outcome.failure_reason.as_deref(), Some(FAILED), "{path:?}");
        assert!(outcome.ccip_read, "{path:?}");
        assert!(outcome.refusals.is_empty(), "{path:?}");
    }
    Ok(())
}

#[tokio::test]
async fn refused_connection_fails_in_band() -> AnyResult<()> {
    assert_url_fails_in_band(&closed_port_url().await?, "connection refused").await
}

#[tokio::test]
async fn unresolvable_host_fails_in_band() -> AnyResult<()> {
    let host = script_host("unresolvable", Vec::new());
    assert_url_fails_in_band(&format!("http://{host}/"), "DNS failure").await
}

#[tokio::test]
async fn tls_failure_fails_in_band() -> AnyResult<()> {
    let (url, gateway) =
        spawn_raw_gateway("https", "HTTP/1.1 400 Bad Request\r\n\r\n", false).await?;
    assert_url_fails_in_band(&url, "TLS failure").await?;
    gateway.abort();
    Ok(())
}

// The connect timeout covers the TLS handshake, so a peer that accepts and then says nothing
// reaches it without an unroutable address.
#[tokio::test]
async fn connect_timeout_fails_in_band() -> AnyResult<()> {
    let (url, gateway) = spawn_raw_gateway("https", "", true).await?;
    assert_url_fails_in_band(&url, "connect timeout").await?;
    gateway.abort();
    Ok(())
}

#[tokio::test]
async fn connection_closed_before_the_answer_fails_in_band() -> AnyResult<()> {
    let (url, gateway) = spawn_raw_gateway("http", "", false).await?;
    assert_url_fails_in_band(&url, "closed before the answer").await?;
    gateway.abort();
    Ok(())
}

#[tokio::test]
async fn connection_closed_inside_the_answer_fails_in_band() -> AnyResult<()> {
    let (url, gateway) = spawn_raw_gateway(
        "http",
        "HTTP/1.1 200 OK\r\ncontent-length: 100\r\n\r\n{\"data\":",
        false,
    )
    .await?;
    assert_url_fails_in_band(&url, "closed inside the answer").await?;
    gateway.abort();
    Ok(())
}

#[tokio::test]
async fn unanswered_query_fails_in_band() -> AnyResult<()> {
    let (url, gateway) = spawn_raw_gateway("http", "", true).await?;
    assert_url_fails_in_band(&url, "no answer").await?;
    gateway.abort();
    Ok(())
}

// The lookups above end at the shortened test budget before one request reaches its own 1500 ms
// timeout. That timeout must end a batched query as it ends a direct one, not become a failed
// batch entry.
#[tokio::test]
async fn request_timeout_ends_a_direct_and_a_batched_query() -> AnyResult<()> {
    let (url, gateway) = spawn_raw_gateway("http", "", true).await?;
    let sender = Address::from_str(UNIVERSAL_RESOLVER)?;
    let batch = encode_batch_query_for_test(vec![(sender, vec![url.clone()], vec![0x00])]);
    for (urls, call_data) in [
        (vec![url], vec![0x12, 0x34]),
        (vec!["x-batch-gateway:true".to_owned()], batch),
    ] {
        let lookup = OffchainLookup {
            sender: UNIVERSAL_RESOLVER.to_owned(),
            urls,
            call_data,
            callback_function: [0x01, 0x02, 0x03, 0x04],
            extra_data: vec![0xab],
        };
        let error = fetch_gateway_for_test(&lookup)
            .await
            .expect_err("an unanswered query must fail");
        assert!(error.refusal().is_none(), "{error}");
    }
    gateway.abort();
    Ok(())
}

#[tokio::test]
async fn later_url_answers_after_a_refused_connection() -> AnyResult<()> {
    let (gateway_url, gateway_hits, gateway) = answering_gateway().await?;
    let fixture = ens_fixture(true).await?;
    let lookup = ens_offchain_lookup(vec![closed_port_url().await?, gateway_url])?;
    let (record, refusals) = ens_read_lookup(&fixture, lookup, Some(live_answer()?)).await?;
    assert_served(&record, &refusals, "later URL");
    assert_eq!(gateway_hits.load(Ordering::SeqCst), 1);
    fixture.cleanup().await?;
    gateway.abort();
    Ok(())
}

#[tokio::test]
async fn batch_with_one_unreachable_inner_gateway_fails_in_band() -> AnyResult<()> {
    let (gateway_url, _gateway_hits, gateway) = answering_gateway().await?;
    let fixture = ens_fixture(true).await?;
    let lookup = ens_batch_lookup(vec![gateway_url, closed_port_url().await?])?;
    let (record, _refusals) = ens_read_lookup(&fixture, lookup, None).await?;
    assert_failed_in_band(&record, "one inner request of two");
    fixture.cleanup().await?;
    gateway.abort();
    Ok(())
}

/// An unreachable URL ends the query wherever it stands in the inner request's list. A status
/// failure alone goes back to the contract as a failed batch entry.
#[tokio::test]
async fn unreachable_url_outweighs_a_status_failure_of_the_same_inner_request() -> AnyResult<()> {
    let (status_url, gateway) = spawn_raw_gateway(
        "http",
        "HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\n\r\n",
        false,
    )
    .await?;
    let closed_url = closed_port_url().await?;
    let sender = Address::from_str(UNIVERSAL_RESOLVER)?;
    for (urls, goes_back) in [
        (vec![closed_url.clone(), status_url.clone()], false),
        (vec![status_url.clone(), closed_url], false),
        (vec![status_url], true),
    ] {
        let lookup = OffchainLookup {
            sender: UNIVERSAL_RESOLVER.to_owned(),
            urls: vec!["x-batch-gateway:true".to_owned()],
            call_data: encode_batch_query_for_test(vec![(sender, urls.clone(), vec![0x00])]),
            callback_function: [0x01, 0x02, 0x03, 0x04],
            extra_data: vec![0xab],
        };
        let fetched = fetch_gateway_for_test(&lookup).await;
        assert_eq!(fetched.is_ok(), goes_back, "{urls:?}: {fetched:?}");
    }
    gateway.abort();
    Ok(())
}

#[tokio::test]
async fn unreachable_gateway_leaves_the_other_records_answered() -> AnyResult<()> {
    let effective_resolver = "0x3000000000000000000000000000000000000003";
    let (rpc_url, rpc_handle) = spawn_mixed_ccip_rpc(
        ens_offchain_lookup(vec![closed_port_url().await?])?,
        encoded_text_result_with_resolver(LIVE_VALUE, effective_resolver)?,
        Value::Null,
    )
    .await?;
    let fixture = ens_fixture(true).await?;

    let response = lookup_engine(fixture.pool(), &rpc_url)?
        .lookup(LookupRequest::new(
            &fixture.logical_name_id,
            ["avatar", "text:url"],
        )?)
        .await?;
    let record = |key: &str| {
        response
            .records
            .iter()
            .find(|record| record.record_key == key)
            .with_context(|| format!("mixed lookup omitted {key}"))
    };
    assert_failed_in_band(record("avatar")?, "avatar");
    assert_eq!(record("text:url")?.value, Some(json!(LIVE_VALUE)));
    assert_eq!(ledger_count(fixture.pool()).await?, 0);

    fixture.cleanup().await?;
    assert!(!rpc_handle.is_finished(), "no callback may run");
    rpc_handle.abort();
    Ok(())
}

#[tokio::test]
async fn unreachable_provider_at_the_callback_fails_the_whole_request() -> AnyResult<()> {
    let (gateway_url, gateway_hits, gateway) = answering_gateway().await?;
    let lookups = vec![ens_offchain_lookup(vec![gateway_url])?];
    let (rpc_url, rpc_handle) = spawn_mock_rpc(ccip_chain_responses(lookups, None)).await?;
    let fixture = ens_fixture(true).await?;

    let error = run_lookup(&fixture, &rpc_url)
        .await
        .expect_err("the provider stops listening after the first call");
    assert_eq!(error.kind(), ErrorKind::Transport, "{error}");
    assert_eq!(gateway_hits.load(Ordering::SeqCst), 1);

    fixture.cleanup().await?;
    assert_eq!(join_rpc(rpc_handle).await?.len(), 1);
    gateway.abort();
    Ok(())
}

#[tokio::test]
async fn provider_timeout_at_the_callback_stays_resolver_call_failed() -> AnyResult<()> {
    let (gateway_url, gateway_hits, gateway) = answering_gateway().await?;
    let offchain_data = ens_offchain_lookup(vec![gateway_url])?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let rpc_url = format!("http://{}", listener.local_addr()?);
    let provider = tokio::spawn(async move {
        let (mut first, _) = listener.accept().await?;
        read_http_json_body(&mut first).await?;
        write_rpc_response(&mut first, offchain_revert(offchain_data)).await?;
        let _callback = listener.accept().await?;
        std::future::pending::<AnyResult<()>>().await
    });
    let fixture = ens_fixture(true).await?;

    let rpc_urls = ChainRpcUrls::from_entries(&[format!("{ETHEREUM}={rpc_url}")])?
        .with_http_timeouts(Duration::from_millis(500), Duration::from_millis(1000))?;
    let response = LookupEngine::new(fixture.pool().clone(), rpc_urls)
        .lookup(lookup_request(&fixture.logical_name_id)?)
        .await?;
    let record = &response.records[0];
    assert_eq!(record.status, LookupRecordStatus::ExecutionFailed);
    assert_eq!(
        record.failure_reason.as_deref(),
        Some("resolver_call_failed"),
        "{record:?}"
    );
    assert!(record.ccip_read);
    assert_eq!(gateway_hits.load(Ordering::SeqCst), 1);

    fixture.cleanup().await?;
    provider.abort();
    gateway.abort();
    Ok(())
}
