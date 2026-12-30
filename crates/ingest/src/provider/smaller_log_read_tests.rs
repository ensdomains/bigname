//! What the provider reads instead when an `eth_getLogs` range is refused as too large or times
//! out, down to a single block.

use serde_json::{Value, json};

use super::{block_receipt_logs::matching_logs, log_filter_split::FilterPart, *};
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
        BlockReceiptsAnswer::FirstMissing,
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

/// `-32005` stands for rate and filter limits as well, and a range limit is about the blocks. None
/// of them says that one block matches too many logs.
#[tokio::test]
async fn a_refusal_for_another_limit_is_not_answered_from_block_receipts() -> Result<()> {
    let range = "query block range exceeds server limit, narrow your filter: 1000";
    let node = capped(2, 2, (-32602, range), BlockReceiptsAnswer::Complete).await?;
    assert_eq!(
        watched_logs(&node.provider, 2).await?,
        expected_logs(2).await?
    );
    for (refusal, expected, reads) in [
        ((-32602, range), ErrorKind::DataIntegrity, 1),
        (
            (-32005, "daily request count exceeded, request rate limited"),
            ErrorKind::Transient,
            ATTEMPTS,
        ),
        (
            (-32005, "exceed max addresses or topics per search position"),
            ErrorKind::Transient,
            ATTEMPTS,
        ),
    ] {
        let node = capped(1, 1, refusal, BlockReceiptsAnswer::Complete).await?;
        let error = watched_logs(&node.provider, 1)
            .await
            .expect_err("the limit stays");
        assert_eq!(kind(error), expected, "{refusal:?}");
        assert_eq!(node.counts.get("eth_getLogs"), reads, "{refusal:?}");
        assert_eq!(node.counts.get(BLOCK_RECEIPTS), 0, "{refusal:?}");
    }
    Ok(())
}

type Change = fn(&mut Value, &mut Vec<Value>);

/// One changed answer per row. The block has a transaction with one log and one with three, two of
/// them watched.
#[tokio::test]
async fn block_receipts_are_used_only_when_they_fit_the_header() -> Result<()> {
    let node = serve(chain(1), Tamper::None).await?;
    let ChainProvider::JsonRpc(provider) = &node.provider else {
        unreachable!("the test endpoint is a JSON-RPC provider")
    };
    let block = json!(format!("0x{FIRST:x}"));
    let header = provider
        .request("eth_getBlockByNumber", vec![block.clone(), json!(false)])
        .await?
        .expect("a header");
    let Some(Value::Array(receipts)) = provider.request(BLOCK_RECEIPTS, vec![block]).await? else {
        unreachable!("the node has the block's receipts")
    };
    let (addresses, topics) = ([WATCHED_ADDRESS.to_owned()], [WATCHED_TOPIC.to_owned()]);
    let watched = FilterPart {
        addresses: &addresses,
        topic0s: &topics,
        topic1s: &[],
    };
    let read = |header: &Value, receipts: &[Value]| matching_logs(FIRST, watched, header, receipts);
    assert_eq!(read(&header, &receipts)?.len(), 2);

    let elsewhere = "holds a log from elsewhere";
    let rows: [(&str, Change, &str); 14] = [
        (
            "a receipt is left out",
            |_, receipts| drop(receipts.remove(0)),
            "1 transactions have no receipt",
        ),
        (
            "every receipt is left out",
            |_, receipts| receipts.clear(),
            "2 transactions have no receipt",
        ),
        (
            "a receipt stands in for another",
            |_, receipts| receipts[0] = receipts[1].clone(),
            "has two receipts",
        ),
        (
            "a receipt of a transaction elsewhere",
            |_, receipts| receipts[0]["transactionHash"] = json!(hash_of("elsewhere", 1)),
            "is not in the block",
        ),
        (
            "the logs of another transaction",
            |_, receipts| receipts[0]["logs"] = receipts[1]["logs"].clone(),
            elsewhere,
        ),
        (
            "a log of another block",
            |_, receipts| receipts[1]["logs"][0]["blockHash"] = json!(hash_of("elsewhere", 1)),
            elsewhere,
        ),
        (
            "a log of another block number",
            |_, receipts| receipts[1]["logs"][0]["blockNumber"] = json!("0x1"),
            elsewhere,
        ),
        (
            "a log is left out",
            |_, receipts| {
                drop(
                    receipts[1]["logs"]
                        .as_array_mut()
                        .map(|logs| logs.remove(1)),
                )
            },
            "log 3 does not follow the one before it",
        ),
        (
            "the last log is left out",
            |_, receipts| drop(receipts[1]["logs"].as_array_mut().map(Vec::pop)),
            "do not give its receipt's bloom",
        ),
        (
            "a receipt that reads as one without logs",
            |_, receipts| {
                receipts[1]["logs"] = json!([]);
                receipts[1]["logsBloom"] = json!(format!("0x{}", "00".repeat(256)));
            },
            "do not give the header's bloom",
        ),
        (
            "a receipt without its logs",
            |_, receipts| receipts[1]["logs"] = Value::Null,
            "has no logs",
        ),
        (
            "a listed transaction without its hash",
            |header, receipts| {
                let hash = header["transactions"][0].take();
                header["transactions"][0] = json!({ "hash": hash });
                receipts.remove(0);
            },
            "lists a transaction without its hash",
        ),
        (
            "a header without its transactions",
            |header, _| header["transactions"] = Value::Null,
            "lists no transactions",
        ),
        (
            "a header without its bloom",
            |header, _| header["logsBloom"] = Value::Null,
            "returned no logsBloom",
        ),
    ];
    for (row, change, expected) in rows {
        let (mut header, mut receipts) = (header.clone(), receipts.clone());
        change(&mut header, &mut receipts);
        let error = read(&header, &receipts).expect_err(row);
        assert!(format!("{error:#}").contains(expected), "{row}: {error:#}");
        assert_eq!(kind(error), ErrorKind::DataIntegrity, "{row}");
    }

    // A block that took this one's place for both reads, and holds no watched log to tell it by.
    let unmatched = FilterPart {
        topic0s: &[hash_of("elsewhere", 1)],
        ..watched
    };
    let error = matching_logs(FIRST, unmatched, &header, &receipts)
        .expect_err("no log shows which block it is");
    assert!(
        format!("{error:#}").contains("no log of the block matches"),
        "{error:#}"
    );
    assert_eq!(kind(error), ErrorKind::DataIntegrity);

    let mut replaced = receipts;
    for receipt in &mut replaced {
        receipt["blockHash"] = json!(hash_of("replaced", 1));
    }
    let error = read(&header, &replaced).expect_err("the block was replaced");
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

    for code in [-32602, -32005] {
        let tamper = Tamper::FilterPositionCap {
            limit: 0,
            failures: 0,
            code,
        };
        let node = serve(chain(4), tamper).await?;
        let error = watched_logs(&node.provider, 4)
            .await
            .expect_err("every filter is over the cap");
        assert_eq!(kind(error), ErrorKind::Transient, "{code}");
        assert_eq!(node.counts.get("eth_getLogs"), ATTEMPTS, "{code}");
    }
    Ok(())
}
