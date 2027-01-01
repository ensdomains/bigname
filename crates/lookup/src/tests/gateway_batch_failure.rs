//! A gateway that fails inside an `x-batch-gateway:true` query. The contract gets a failed batch
//! entry and reverts with it, so the record's reason has to come from that entry. The Universal
//! Resolver reverts with the entry as it is
//! (upstream: .refs/ens_v2_mainnet_20261002/contracts/src/universalResolver/AbstractNormalizedUniversalResolver.sol:L145-L148 @ ens_v2_mainnet_20261002@4f47cbcc).
//! For an ENSv1 name its mirror resolver makes the query
//! (upstream: .refs/ens_v2_mainnet_20261002/contracts/src/resolver/AbstractMirrorResolver.sol:L67-L69 @ ens_v2_mainnet_20261002@4f47cbcc),
//! so the entry arrives as an error of the resolver, inside `ResolverError`
//! (upstream: .refs/ens_v2_mainnet_20261002/contracts/src/universalResolver/AbstractNormalizedUniversalResolver.sol:L489-L496 @ ens_v2_mainnet_20261002@4f47cbcc).
use super::ens_ccip::{answering_gateway, ens_fixture};
use super::gateway_destination::{ens_batch_lookup, ens_read_lookup};
use super::*;
use crate::{
    LookupRecordResult, LookupRecordStatus,
    ccip::{OffchainLookup, fetch_gateway_for_test, follow_ccip_read},
    rpc::{JsonRpcCallError, JsonRpcHttpClient},
};
use alloy_sol_types::{Revert, SolError, SolValue, sol};

sol! {
    #[derive(Debug, PartialEq, Eq)]
    error HttpError(uint16 status, string message);
    error ResolverError(bytes errorData);
}

/// The answer bigname gives the contract for one inner request per URL list.
async fn batch_answer(url_lists: Vec<Vec<String>>) -> AnyResult<(Vec<bool>, Vec<Bytes>)> {
    let sender = Address::from_str(UNIVERSAL_RESOLVER)?;
    let requests = url_lists
        .into_iter()
        .map(|urls| (sender, urls, vec![0x00]))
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

/// The gateway's status line and body, and the status its batch entry names, if any.
const FAILURES: [(&str, &str, Option<u16>); 4] = [
    ("503 Service Unavailable", "{}", Some(503)),
    ("404 Not Found", "{}", Some(404)),
    ("302 Found", "{}", Some(302)),
    ("200 OK", "<html>maintenance</html>", None),
];

/// The status an entry names in `HttpError`. Any other failure is an `Error(string)`, as the
/// [protocol](https://docs.ens.domains/ensip/21/) asks.
fn entry_status(entry: &[u8]) -> AnyResult<Option<u16>> {
    if let Ok(error) = HttpError::abi_decode_validate(entry) {
        return Ok(Some(error.status));
    }
    Revert::abi_decode_validate(entry).context("an entry in neither form")?;
    Ok(None)
}

#[tokio::test]
async fn a_failed_entry_has_the_form_the_protocol_asks_for() -> AnyResult<()> {
    for (status_line, body, status) in FAILURES {
        let (url, _hits, gateway) =
            spawn_status_gateway(status_line, String::new(), body.to_owned()).await?;
        let (failures, entries) = batch_answer(vec![vec![url]]).await?;
        assert_eq!(failures, [true], "{status_line}");
        assert_eq!(entry_status(&entries[0])?, status, "{status_line}");
        gateway.abort();
    }
    let (failures, entries) = batch_answer(vec![Vec::new()]).await?;
    assert_eq!(failures, [true], "no URL");
    assert_eq!(entry_status(&entries[0])?, None, "no URL");
    Ok(())
}

#[tokio::test]
async fn a_failed_inner_request_fails_the_record_as_ccip_read_failed() -> AnyResult<()> {
    let fixture = ens_fixture(true).await?;
    for (status_line, body, _status) in FAILURES {
        let (url, _hits, gateway) =
            spawn_status_gateway(status_line, String::new(), body.to_owned()).await?;
        let (_failures, entries) = batch_answer(vec![vec![url.clone()]]).await?;
        for (form, data) in [
            ("as it is", entries[0].to_vec()),
            ("in ResolverError", wrapped(&entries[0])),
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
    let (failures, responses) = batch_answer(vec![vec![answering], vec![failing]]).await?;
    assert_eq!(failures, [false, true]);
    assert_eq!(responses[0].as_ref(), [0xca, 0xfe]);
    assert_eq!(entry_status(&responses[1])?, Some(503));
    gateway.abort();
    failing_gateway.abort();
    Ok(())
}

/// Whether a callback that reverts with `data` after `offchain_lookup` counts as a gateway's
/// failure, and not as the contract's own revert.
async fn blames_the_gateway(offchain_lookup: String, data: &[u8]) -> AnyResult<bool> {
    let (rpc_url, rpc_handle) = spawn_mock_rpc(vec![reverting_with(data)]).await?;
    let revert = JsonRpcCallError {
        code: Some(3),
        message: "execution reverted".to_owned(),
        data: Some(json!(offchain_lookup)),
    };
    let rpc = JsonRpcHttpClient::new(&rpc_url)?;
    let followed = follow_ccip_read(&rpc, &revert, &json!("latest"), UNIVERSAL_RESOLVER).await;
    assert_eq!(join_rpc(rpc_handle).await?.len(), 1);
    match followed {
        Ok(outcome) => {
            let outcome = outcome.context("the call asks a gateway")?;
            assert!(outcome.result.result.is_err());
            Ok(false)
        }
        Err(error) => {
            assert!(!error.is_transport_failure(), "{error}");
            Ok(true)
        }
    }
}

/// A contract can revert with an `HttpError` of its own. Only the entry of a failed request, which
/// the contract got and gives back, shows that a gateway failed.
#[tokio::test]
async fn only_the_entry_of_a_failed_request_blames_the_gateway() -> AnyResult<()> {
    let (answering, _hits, gateway) = answering_gateway().await?;
    let (failing, _failing_hits, failing_gateway) =
        spawn_status_gateway("503 Service Unavailable", String::new(), String::new()).await?;
    let (_failures, entries) = batch_answer(vec![vec![failing.clone()]]).await?;
    let http_error = HttpError {
        status: 502,
        message: "Bad Gateway".to_owned(),
    }
    .abi_encode();
    // A remote batch gateway that answers a query with the failed request in it.
    let answer = (vec![true], vec![Bytes::from(http_error.clone())]).abi_encode_params();
    let (remote, _remote_hits, remote_gateway) = spawn_status_gateway(
        "200 OK",
        String::new(),
        json!({ "data": crate::abi::hex_string(&answer) }).to_string(),
    )
    .await?;
    let sender = Address::from_str(UNIVERSAL_RESOLVER)?;
    let query = encode_batch_query_for_test(vec![(sender, vec![answering.clone()], vec![0x00])]);
    let ask_remote = |call_data: Vec<u8>| {
        encode_offchain_lookup_for_test(
            sender,
            vec![remote.clone()],
            call_data,
            [0x01, 0x02, 0x03, 0x04],
            vec![0xab],
        )
    };
    // The same question as one request of the batch that bigname sends itself.
    let ask_within_a_batch = |call_data: Vec<u8>| {
        encode_offchain_lookup_for_test(
            sender,
            vec!["x-batch-gateway:true".to_owned()],
            encode_batch_query_for_test(vec![(sender, vec![remote.clone()], call_data)]),
            [0x01, 0x02, 0x03, 0x04],
            vec![0xab],
        )
    };

    for (case, lookup, error, blamed) in [
        (
            "its entry",
            ens_batch_lookup(vec![failing.clone()])?,
            entries[0].to_vec(),
            true,
        ),
        (
            "another error after a failed request",
            ens_batch_lookup(vec![failing])?,
            http_error.clone(),
            false,
        ),
        (
            "an error after an answered request",
            ens_batch_lookup(vec![answering])?,
            http_error.clone(),
            false,
        ),
        (
            "the entry of a remote batch gateway",
            ask_remote(query.clone()),
            http_error.clone(),
            true,
        ),
        (
            "an error after a query that is no batch",
            ask_remote(vec![0x12, 0x34]),
            http_error.clone(),
            false,
        ),
        (
            "the entry of a batch within a batch",
            ask_within_a_batch(query),
            http_error.clone(),
            true,
        ),
        (
            "an error after a request within a batch that is no batch",
            ask_within_a_batch(vec![0x12, 0x34]),
            http_error,
            false,
        ),
    ] {
        for (form, data) in [("as it is", error.clone()), ("wrapped", wrapped(&error))] {
            assert_eq!(
                blames_the_gateway(lookup.clone(), &data).await?,
                blamed,
                "{case}, {form}"
            );
        }
    }
    gateway.abort();
    failing_gateway.abort();
    remote_gateway.abort();
    Ok(())
}

#[tokio::test]
async fn a_revert_of_the_resolver_keeps_its_reason() -> AnyResult<()> {
    let (url, _hits, gateway) = answering_gateway().await?;
    let fixture = ens_fixture(true).await?;
    let own = Revert::from("HttpError 503").abi_encode();
    let http_error = HttpError {
        status: 502,
        message: "Bad Gateway".to_owned(),
    }
    .abi_encode();
    for (case, data) in [
        ("its own error", own.clone()),
        ("its own error in ResolverError", wrapped(&own)),
        ("its own HttpError", wrapped(&http_error)),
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
