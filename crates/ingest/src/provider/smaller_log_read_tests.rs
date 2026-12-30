//! What the provider reads instead when an `eth_getLogs` range is refused as too large or times
//! out, down to a single block.

use super::*;
use crate::{
    ErrorKind,
    test_chain::{
        BLOCK_RECEIPTS, BlockReceiptsAnswer, TIMED_OUT, Tamper, TestChain, TestEndpoint, Timeout,
        WATCHED_ADDRESS, WATCHED_TOPIC, hash_of, serve,
    },
};

const FIRST: i64 = 3_000;
/// Every attempt the provider makes before it returns a retryable error.
const ATTEMPTS: usize = 5;
const TOO_MANY: (i64, &str) = (-32602, "query exceeds max results 20000");
const LIMIT_EXCEEDED: (i64, &str) = (-32005, "query returned more than 10000 results");

/// Two watched logs in every block, and unwatched ones around them.
fn chain(blocks: i64) -> TestChain {
    TestChain::synthetic(FIRST, blocks, 1)
}

async fn capped(
    blocks: i64,
    logs: usize,
    refusal: (i64, &'static str),
    receipts: BlockReceiptsAnswer,
) -> Result<TestEndpoint> {
    let tamper = Tamper::LogCap {
        logs,
        refusal,
        receipts,
    };
    serve(chain(blocks), tamper).await
}

async fn slow(blocks: i64, answered: i64, timeout: Timeout) -> Result<TestEndpoint> {
    let tamper = Tamper::SlowRanges {
        blocks: answered,
        timeout,
    };
    serve(chain(blocks), tamper).await
}

async fn watched_logs(provider: &ChainProvider, blocks: i64) -> Result<Vec<Log>> {
    provider
        .range_logs(
            &chain(blocks).resolved(),
            FIRST,
            FIRST + blocks - 1,
            &[WATCHED_ADDRESS.to_owned()],
            &[WATCHED_TOPIC.to_owned()],
            &[],
        )
        .await
}

async fn expected_logs(blocks: i64) -> Result<Vec<Log>> {
    let clean = serve(chain(blocks), Tamper::None).await?;
    let logs = watched_logs(&clean.provider, blocks).await?;
    assert_eq!(logs.len() as i64, blocks * 2);
    Ok(logs)
}

fn kind(error: anyhow::Error) -> ErrorKind {
    provider_error("failed to fetch selected chain logs", error).kind()
}

#[tokio::test]
async fn a_result_cap_is_answered_whole_in_halves_or_from_block_receipts() -> Result<()> {
    for refusal in [
        TOO_MANY,
        (-32000, "query returned more than 10000 results"),
        (-32602, "Log response size exceeded."),
        (-32000, "result size exceeded"),
        (-32602, "more than 10000 results"),
        (
            -32602,
            "query block range exceeds server limit, narrow your filter: 1000",
        ),
    ] {
        // Two blocks with two logs each: the cap, then the log queries and block receipt reads.
        for (cap, queries, receipts) in [(4, 1, 0), (2, 3, 0), (1, 3, 2)] {
            let node = capped(2, cap, refusal, BlockReceiptsAnswer::Complete).await?;
            assert_eq!(
                watched_logs(&node.provider, 2).await?,
                expected_logs(2).await?,
                "{refusal:?} at {cap}"
            );
            assert_eq!(node.counts.get("eth_getLogs"), queries, "{refusal:?}");
            assert_eq!(node.counts.get(BLOCK_RECEIPTS), receipts, "{refusal:?}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_limit_exceeded_code_for_one_block_is_answered_from_block_receipts() -> Result<()> {
    let node = capped(1, 1, LIMIT_EXCEEDED, BlockReceiptsAnswer::Complete).await?;
    assert_eq!(
        watched_logs(&node.provider, 1).await?,
        expected_logs(1).await?
    );
    assert_eq!(node.counts.get("eth_getLogs"), ATTEMPTS);
    assert_eq!(node.counts.get(BLOCK_RECEIPTS), 1);
    Ok(())
}

#[tokio::test]
async fn block_receipt_logs_obey_every_filter_position() -> Result<()> {
    let node = capped(1, 0, TOO_MANY, BlockReceiptsAnswer::Complete).await?;
    let clean = serve(chain(1), Tamper::None).await?;
    let watched = [WATCHED_ADDRESS.to_uppercase().replace("0X", "0x")];
    let topic0 = [WATCHED_TOPIC.to_owned()];
    let unknown = [hash_of("unknown", 1)];
    let topic1 = [hash_of("tail", FIRST)];
    for (addresses, topic0s, topic1s, matched) in [
        (&watched[..], &topic0[..], &[][..], 2),
        (&watched[..], &topic0[..], &topic1[..], 1),
        (&[][..], &topic0[..], &topic1[..], 1),
        (&[][..], &topic0[..], &unknown[..], 0),
        (&watched[..], &unknown[..], &[][..], 0),
    ] {
        let resolved = chain(1).resolved();
        let read = |node: &TestEndpoint| {
            let provider = node.provider.clone();
            let resolved = resolved.clone();
            async move {
                provider
                    .range_logs(&resolved, FIRST, FIRST, addresses, topic0s, topic1s)
                    .await
            }
        };
        let logs = read(&node).await?;
        assert_eq!(logs.len(), matched);
        assert_eq!(logs, read(&clean).await?);
    }
    assert_eq!(node.counts.get(BLOCK_RECEIPTS), 3);
    Ok(())
}

#[tokio::test]
async fn the_refusal_stands_when_the_block_receipts_do_not_help() -> Result<()> {
    for receipts in [
        BlockReceiptsAnswer::Null,
        BlockReceiptsAnswer::Empty,
        BlockReceiptsAnswer::FirstOnly,
        BlockReceiptsAnswer::FirstMissing,
        BlockReceiptsAnswer::LastTwice,
        BlockReceiptsAnswer::FirstWithoutLogs,
        BlockReceiptsAnswer::Refused(-32601, "the method eth_getBlockReceipts does not exist"),
    ] {
        for (refusal, expected) in [
            (TOO_MANY, ErrorKind::DataIntegrity),
            (LIMIT_EXCEEDED, ErrorKind::Transient),
        ] {
            let node = capped(1, 1, refusal, receipts).await?;
            let error = watched_logs(&node.provider, 1)
                .await
                .expect_err("neither read answers");
            assert!(format!("{error:#}").contains(refusal.1), "{error:#}");
            assert_eq!(kind(error), expected, "{receipts:?} after {refusal:?}");
            assert_eq!(node.counts.get(BLOCK_RECEIPTS), 1);
        }
    }
    Ok(())
}

#[tokio::test]
async fn block_receipts_that_are_unavailable_for_now_leave_a_transient_error() -> Result<()> {
    let unavailable = BlockReceiptsAnswer::Refused(-32000, "temporarily unavailable");
    let node = capped(1, 1, TOO_MANY, unavailable).await?;
    let error = watched_logs(&node.provider, 1)
        .await
        .expect_err("neither read answers");
    assert_eq!(kind(error), ErrorKind::Transient);
    assert_eq!(node.counts.get(BLOCK_RECEIPTS), ATTEMPTS);
    Ok(())
}

#[tokio::test]
async fn block_receipts_of_another_block_leave_a_transient_error() -> Result<()> {
    let node = capped(1, 1, TOO_MANY, BlockReceiptsAnswer::Replaced).await?;
    let error = watched_logs(&node.provider, 1)
        .await
        .expect_err("the block changed between the reads");
    assert_eq!(kind(error), ErrorKind::Transient);
    Ok(())
}

#[tokio::test]
async fn a_timed_out_range_is_read_in_narrower_ones() -> Result<()> {
    for timeout in [
        Timeout::JsonRpc(-32002, "request timed out"),
        Timeout::JsonRpc(-32000, "Query timeout exceeded. Consider a smaller range."),
        Timeout::Http("408 Request Timeout"),
        Timeout::Http("504 Gateway Timeout"),
        Timeout::Http("524 A Timeout Occurred"),
    ] {
        let node = slow(32, 8, timeout).await?;
        assert_eq!(
            watched_logs(&node.provider, 32).await?,
            expected_logs(32).await?,
            "{timeout:?}"
        );
        // 32 and 16 blocks time out once each, and the other 16 are not tried whole.
        assert_eq!(node.counts.get(TIMED_OUT), 2, "{timeout:?}");
        assert_eq!(node.counts.get("eth_getLogs"), 4, "{timeout:?}");
    }
    Ok(())
}

#[tokio::test]
async fn a_range_that_gets_no_answer_in_time_is_read_in_narrower_ones() -> Result<()> {
    let node = slow(4, 2, Timeout::Silence).await?;
    let provider =
        JsonRpcProvider::new(&node.endpoint)?.with_request_timeout(Duration::from_millis(500))?;
    assert_eq!(
        watched_logs(&ChainProvider::JsonRpc(provider), 4).await?,
        expected_logs(4).await?
    );
    assert_eq!(node.counts.get(TIMED_OUT), 1);
    Ok(())
}

#[tokio::test]
async fn one_block_that_times_out_stays_a_transient_error() -> Result<()> {
    let node = slow(1, 0, Timeout::Http("504 Gateway Timeout")).await?;
    let error = watched_logs(&node.provider, 1)
        .await
        .expect_err("the block never answers");
    assert_eq!(kind(error), ErrorKind::Transient);
    assert_eq!(node.counts.get(TIMED_OUT), ATTEMPTS);
    assert_eq!(node.counts.get(BLOCK_RECEIPTS), 0);
    Ok(())
}

#[tokio::test]
async fn an_unreachable_provider_and_a_filter_cap_are_not_asked_for_narrower_ranges() -> Result<()>
{
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let endpoint = format!("http://{}/", listener.local_addr()?);
    drop(listener);
    let provider = JsonRpcProvider::new(&endpoint)?;
    let error = watched_logs(&ChainProvider::JsonRpc(provider.clone()), 4)
        .await
        .expect_err("nothing listens");
    assert_eq!(kind(error), ErrorKind::Transient);
    assert_eq!(provider.request_attempts(), ATTEMPTS);

    let tamper = Tamper::FilterPositionCap {
        limit: 0,
        failures: 0,
        code: -32602,
    };
    let node = serve(chain(4), tamper).await?;
    let error = watched_logs(&node.provider, 4)
        .await
        .expect_err("every filter is over the cap");
    assert_eq!(kind(error), ErrorKind::Transient);
    assert_eq!(node.counts.get("eth_getLogs"), ATTEMPTS);
    Ok(())
}
