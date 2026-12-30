//! A gateway that fails inside an `x-batch-gateway:true` query. The contract gets a failed batch
//! entry and reverts with it, so the record's reason has to come from that revert. The Universal
//! Resolver reverts with the entry as it is
//! (upstream: .refs/ens_v2_mainnet_20261002/contracts/src/universalResolver/AbstractNormalizedUniversalResolver.sol:L145-L148 @ ens_v2_mainnet_20261002@4f47cbcc).
//! For an ENSv1 name its mirror resolver makes the query
//! (upstream: .refs/ens_v2_mainnet_20261002/contracts/src/resolver/AbstractMirrorResolver.sol:L67-L69 @ ens_v2_mainnet_20261002@4f47cbcc),
//! so the entry arrives as an error of the resolver, inside `ResolverError`
//! (upstream: .refs/ens_v2_mainnet_20261002/contracts/src/universalResolver/AbstractNormalizedUniversalResolver.sol:L489-L496 @ ens_v2_mainnet_20261002@4f47cbcc).
use super::ens_ccip::{answering_gateway, ens_fixture, ens_offchain_lookup};
use super::gateway_destination::{ens_batch_lookup, ens_read_lookup};
use super::*;
use crate::{
    LookupRecordResult, LookupRecordStatus,
    ccip::{OffchainLookup, fetch_gateway_for_test},
};
use alloy_sol_types::{Revert, SolError, SolValue, sol};

sol! {
    #[derive(Debug, PartialEq, Eq)]
    error HttpError(uint16 status, string message);
    error ResolverError(bytes errorData);
}

/// The answer bigname gives the contract for one inner request per URL.
async fn batch_answer(urls: Vec<String>) -> AnyResult<(Vec<bool>, Vec<Bytes>)> {
    let sender = Address::from_str(UNIVERSAL_RESOLVER)?;
    let requests = urls
        .into_iter()
        .map(|url| (sender, vec![url], vec![0x00]))
        .collect();
    let answer = fetch_gateway_for_test(&OffchainLookup {
        sender: UNIVERSAL_RESOLVER.to_owned(),
        urls: vec!["x-batch-gateway:true".to_owned()],
        call_data: encode_batch_query_for_test(requests),
        callback_function: [0x01, 0x02, 0x03, 0x04],
        extra_data: vec![0xab],
    })
    .await?;
    Ok(<(Vec<bool>, Vec<Bytes>)>::abi_decode_params_validate(
        &answer,
    )?)
}

fn wrapped(error: &[u8]) -> Vec<u8> {
    ResolverError {
        errorData: Bytes::copy_from_slice(error),
    }
    .abi_encode()
}

fn reverting_with(data: &[u8]) -> RpcResponse {
    RpcResponse::Error {
        code: 3,
        message: "execution reverted".to_owned(),
        data: json!(crate::abi::hex_string(data)),
    }
}

#[track_caller]
fn assert_reason(record: &LookupRecordResult, reason: &str, case: &str) {
    assert_eq!(
        record.status,
        LookupRecordStatus::ExecutionFailed,
        "{case}: {record:?}"
    );
    assert_eq!(record.failure_reason.as_deref(), Some(reason), "{case}");
    assert_eq!(record.value, None, "{case}");
}

/// The gateway's status line and body, and the status its batch entry names. 0 stands for a
/// failure that is not the status.
const FAILURES: [(&str, &str, u16); 4] = [
    ("503 Service Unavailable", "{}", 503),
    ("404 Not Found", "{}", 404),
    ("302 Found", "{}", 302),
    ("200 OK", "<html>maintenance</html>", 0),
];

#[tokio::test]
async fn a_failed_inner_request_fails_the_record_as_ccip_read_failed() -> AnyResult<()> {
    let fixture = ens_fixture(true).await?;
    for (status_line, body, status) in FAILURES {
        let (url, _hits, gateway) =
            spawn_status_gateway(status_line, String::new(), body.to_owned()).await?;
        let (failures, responses) = batch_answer(vec![url.clone()]).await?;
        assert_eq!(failures, [true], "{status_line}");
        assert_eq!(
            HttpError::abi_decode_validate(&responses[0])?.status,
            status,
            "{status_line}"
        );
        for (form, data) in [
            ("as it is", responses[0].to_vec()),
            ("in ResolverError", wrapped(&responses[0])),
        ] {
            let case = format!("{status_line}, {form}");
            let (record, refusals) = ens_read_lookup(
                &fixture,
                ens_batch_lookup(vec![url.clone()])?,
                Some(reverting_with(&data)),
            )
            .await
            .with_context(|| case.clone())?;
            assert_reason(&record, "ccip_read_failed", &case);
            assert!(record.ccip_read, "{case}");
            assert!(refusals.is_empty(), "{case}: {refusals:?}");
        }
        gateway.abort();
    }
    fixture.cleanup().await
}

#[tokio::test]
async fn a_failed_entry_stands_beside_an_answered_one() -> AnyResult<()> {
    let (answering, _hits, gateway) = answering_gateway().await?;
    let (failing, _failing_hits, failing_gateway) =
        spawn_status_gateway("503 Service Unavailable", String::new(), String::new()).await?;
    let (failures, responses) = batch_answer(vec![answering, failing]).await?;
    assert_eq!(failures, [false, true]);
    assert_eq!(responses[0].as_ref(), [0xca, 0xfe]);
    assert_eq!(HttpError::abi_decode_validate(&responses[1])?.status, 503);
    gateway.abort();
    failing_gateway.abort();
    Ok(())
}

#[tokio::test]
async fn a_revert_of_the_resolver_keeps_its_reason() -> AnyResult<()> {
    let (url, _hits, gateway) = answering_gateway().await?;
    let fixture = ens_fixture(true).await?;
    let own = Revert::from("HttpError 503").abi_encode();
    for (case, data) in [
        ("its own error", own.clone()),
        ("its own error in ResolverError", wrapped(&own)),
        ("a cut HttpError", HttpError::SELECTOR.to_vec()),
        ("a cut ResolverError", ResolverError::SELECTOR.to_vec()),
        ("no data", Vec::new()),
    ] {
        let (record, _refusals) = ens_read_lookup(
            &fixture,
            ens_batch_lookup(vec![url.clone()])?,
            Some(reverting_with(&data)),
        )
        .await
        .with_context(|| case)?;
        assert_reason(&record, "resolver_call_reverted", case);
        assert!(record.ccip_read, "{case}");
    }
    fixture.cleanup().await?;
    gateway.abort();
    Ok(())
}

/// A remote batch gateway reports its own failed inner requests in the same form. Without any
/// gateway in the call, the same revert is the resolver's own.
#[tokio::test]
async fn an_http_error_counts_only_after_a_gateway_was_asked() -> AnyResult<()> {
    let (url, _hits, gateway) = answering_gateway().await?;
    let fixture = ens_fixture(true).await?;
    let data = wrapped(
        &HttpError {
            status: 502,
            message: "Bad Gateway".to_owned(),
        }
        .abi_encode(),
    );
    let (record, _refusals) = ens_read_lookup(
        &fixture,
        ens_offchain_lookup(vec![url])?,
        Some(reverting_with(&data)),
    )
    .await?;
    assert_reason(&record, "ccip_read_failed", "after a direct gateway query");

    let (rpc_url, rpc_handle) = spawn_mock_rpc(vec![reverting_with(&data)]).await?;
    let response = run_lookup(&fixture, &rpc_url).await?;
    assert_reason(
        &response.records[0],
        "resolver_call_reverted",
        "without a gateway",
    );
    assert!(!response.records[0].ccip_read);
    fixture.cleanup().await?;
    assert_eq!(join_rpc(rpc_handle).await?.len(), 1);
    gateway.abort();
    Ok(())
}
