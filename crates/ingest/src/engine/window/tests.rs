use std::sync::Arc;

use anyhow::Result;
use tokio::sync::Mutex;

use super::*;
use crate::{
    IngestConfig,
    engine::prefetch::RangeLogCache,
    test_chain::{
        BLOCK_RECEIPTS, BlockReceiptsAnswer, CUT_BODIES, NOISE_ADDRESS, NOISE_TOPIC, TIMED_OUT,
        Tamper, TestBlock, TestChain, TestLog, TestTransaction, Timeout, WATCHED_ADDRESS,
        WATCHED_TOPIC, WIDEST_FILTER_POSITION, hash_of, serve, serve_with_config,
    },
};

const FIRST: i64 = 1_000;

fn filter(to: i64) -> WatchFilter {
    WatchFilter::watching(WATCHED_ADDRESS, FIRST, to, &[WATCHED_TOPIC.to_owned()])
}

#[tokio::test]
async fn poisoned_prefetch_is_discarded_and_fresh_window_matches_clean_facts() -> Result<()> {
    let chain = TestChain::synthetic(FIRST, 512, 4);
    let bad = serve(chain.clone(), Tamper::RangeLogIndexDiffers(1)).await?;
    let good = serve(chain, Tamper::None).await?;
    let provider = Arc::new(bad.provider);
    let clean_provider = Arc::new(good.provider);
    let cache = Mutex::new(RangeLogCache::default());
    let prefetch = Prefetcher::new(&cache, "provider".into(), FIRST + 9_999);
    let first_filter = filter(FIRST + 255);
    let reader = WindowReader {
        provider: &provider,
        coinbase: None,
        prefetch: Some(&prefetch),
        filter: &first_filter,
    };
    // Populate the same cache used by production before loading the failed window.
    let resolved = provider
        .resolve(&(FIRST..FIRST + 256).collect::<Vec<_>>())
        .await?;
    prefetch
        .logs(
            &provider,
            &resolved,
            &first_filter.queries()[0],
            FIRST,
            FIRST + 255,
        )
        .await?;
    let actual = reader.fetch(FIRST, FIRST + 255).await?;
    let clean = WindowReader {
        provider: &clean_provider,
        coinbase: None,
        prefetch: None,
        filter: &first_filter,
    }
    .fetch(FIRST, FIRST + 255)
    .await?;
    assert_eq!(actual.facts.blocks, clean.facts.blocks);
    assert_eq!(actual.facts.transactions, clean.facts.transactions);
    assert_eq!(actual.facts.receipts, clean.facts.receipts);
    assert_eq!(actual.facts.logs, clean.facts.logs);
    assert_eq!(bad.counts.get("wide_logs"), 1);
    assert_eq!(bad.counts.get("window_logs"), 1);
    assert_eq!(bad.counts.get("eth_getTransactionReceipt"), 128);
    // The rejected wide response also contained bad logs for the following window.
    let second_filter = WatchFilter::watching(
        WATCHED_ADDRESS,
        FIRST + 256,
        FIRST + 511,
        &[WATCHED_TOPIC.to_owned()],
    );
    WindowReader {
        filter: &second_filter,
        ..reader
    }
    .fetch(FIRST + 256, FIRST + 511)
    .await?;
    assert_eq!(
        bad.counts.get("wide_logs"),
        2,
        "the poisoned range must not survive"
    );
    assert_eq!(
        bad.counts.get("window_logs"),
        1,
        "the next window should need no recovery"
    );
    Ok(())
}

#[tokio::test]
async fn a_prefetch_whose_body_is_always_cut_falls_back_to_the_window_range() -> Result<()> {
    let chain = TestChain::synthetic(FIRST, 256, 4);
    let cut = serve(chain.clone(), Tamper::CutWideLogBodies).await?;
    let good = serve(chain, Tamper::None).await?;
    let provider = Arc::new(cut.provider);
    let clean_provider = Arc::new(good.provider);
    let cache = Mutex::new(RangeLogCache::default());
    let prefetch = Prefetcher::new(&cache, "provider".into(), FIRST + 9_999);
    let filter = filter(FIRST + 255);
    let actual = WindowReader {
        provider: &provider,
        coinbase: None,
        prefetch: Some(&prefetch),
        filter: &filter,
    }
    .fetch(FIRST, FIRST + 255)
    .await?;
    let clean = WindowReader {
        provider: &clean_provider,
        coinbase: None,
        prefetch: None,
        filter: &filter,
    }
    .fetch(FIRST, FIRST + 255)
    .await?;
    assert_eq!(actual.facts.logs, clean.facts.logs);
    assert!(
        cache.lock().await.is_empty(),
        "the cut prefetch cached nothing"
    );
    assert_eq!(cut.counts.get("window_logs"), 1, "the window's own range");
    assert_eq!(
        cut.counts.get(CUT_BODIES),
        5,
        "prefetch attempts before the fallback"
    );
    Ok(())
}

#[tokio::test]
async fn a_cut_prefetch_no_wider_than_the_window_is_not_read_again() -> Result<()> {
    // The finalized ceiling stops the prefetch at the window's end, so the prefetch and the
    // window's own read are the same range.
    let to = FIRST + 256;
    let chain = TestChain::synthetic(FIRST, 257, 4);
    let cut = serve(chain, Tamper::CutWideLogBodies).await?;
    let provider = Arc::new(cut.provider);
    let resolved = provider.resolve(&(FIRST..=to).collect::<Vec<_>>()).await?;
    let cache = Mutex::new(RangeLogCache::default());
    let prefetch = Prefetcher::new(&cache, "provider".into(), to);
    let filter = filter(to);
    let error = prefetch
        .logs(&provider, &resolved, &filter.queries()[0], FIRST, to)
        .await
        .expect_err("a range cut on every read cannot be answered");
    assert_eq!(error.kind(), ErrorKind::Transient, "{error}");
    assert_eq!(
        cut.counts.get(CUT_BODIES),
        5,
        "one range's attempts, and no second read of the same range"
    );
    assert!(
        error
            .to_string()
            .contains("failed to prefetch selected chain logs"),
        "{error}"
    );
    Ok(())
}

#[tokio::test]
async fn a_block_that_cannot_be_read_does_not_hold_the_windows_before_it() -> Result<()> {
    // The prefetch reaches a block with 200 watched logs, 43 blocks after the window.
    let dense = FIRST + 299;
    let mut chain = TestChain::synthetic(FIRST, 300, 4);
    chain.blocks[299].transactions[0]
        .logs
        .extend((1..=200).map(|log_index| TestLog {
            log_index,
            address: WATCHED_ADDRESS.to_owned(),
            topics: vec![WATCHED_TOPIC.to_owned()],
            data: "0x00".to_owned(),
        }));
    let filter = filter(FIRST + 255);
    let good = serve(chain.clone(), Tamper::None).await?;
    let clean = WindowReader {
        provider: &Arc::new(good.provider),
        coinbase: None,
        prefetch: None,
        filter: &filter,
    }
    .fetch(FIRST, FIRST + 255)
    .await?;
    for tamper in [
        Tamper::LogCap {
            logs: 150,
            refusal: (-32602, "query exceeds max results 20000"),
            receipts: BlockReceiptsAnswer::Refused(-32000, "temporarily unavailable"),
        },
        Tamper::SlowBlock {
            block: dense,
            timeout: Timeout::Http("504 Gateway Timeout"),
        },
    ] {
        let node = serve(chain.clone(), tamper).await?;
        let cache = Mutex::new(RangeLogCache::default());
        let prefetch = Prefetcher::new(&cache, "provider".into(), dense);
        let actual = WindowReader {
            provider: &Arc::new(node.provider),
            coinbase: None,
            prefetch: Some(&prefetch),
            filter: &filter,
        }
        .fetch(FIRST, FIRST + 255)
        .await?;
        assert_eq!(actual.facts.blocks, clean.facts.blocks, "{tamper:?}");
        assert_eq!(actual.facts.logs, clean.facts.logs, "{tamper:?}");
        assert!(cache.lock().await.is_empty(), "{tamper:?}");
    }
    Ok(())
}

#[tokio::test]
async fn a_prefetch_that_fails_at_a_block_of_the_window_is_not_followed_by_a_window_read()
-> Result<()> {
    let slow = Tamper::SlowRanges {
        blocks: 0,
        timeout: Timeout::SilentBody,
    };
    let node = serve(TestChain::synthetic(FIRST, 8, 4), slow).await?;
    let ChainProvider::JsonRpc(provider) = node.provider else {
        unreachable!("the test endpoint is a JSON-RPC provider")
    };
    let provider = Arc::new(ChainProvider::JsonRpc(
        provider.with_request_timeout(Duration::from_millis(300))?,
    ));
    let resolved = provider
        .resolve(&(FIRST..FIRST + 4).collect::<Vec<_>>())
        .await?;
    let cache = Mutex::new(RangeLogCache::default());
    let prefetch = Prefetcher::new(&cache, "provider".into(), FIRST + 7);
    let filter = filter(FIRST + 3);
    let error = prefetch
        .logs(&provider, &resolved, &filter.queries()[0], FIRST, FIRST + 3)
        .await
        .expect_err("no range is answered");
    assert_eq!(error.kind(), ErrorKind::Transient, "{error}");
    assert_eq!(
        node.counts.get(TIMED_OUT),
        8,
        "8, 4 and 2 blocks once each, then five attempts on the first block"
    );
    Ok(())
}

#[tokio::test]
async fn a_window_whose_blocks_are_each_over_the_log_cap_stores_the_same_facts() -> Result<()> {
    let chain = TestChain::synthetic(FIRST, 4, 2);
    let tamper = Tamper::LogCap {
        logs: 1,
        refusal: (-32602, "query exceeds max results 20000"),
        receipts: BlockReceiptsAnswer::Complete,
    };
    let filter = filter(FIRST + 3);
    let mut facts = Vec::new();
    for tamper in [tamper, Tamper::None] {
        let node = serve(chain.clone(), tamper).await?;
        let window = WindowReader {
            provider: &Arc::new(node.provider),
            coinbase: None,
            prefetch: None,
            filter: &filter,
        }
        .fetch(FIRST, FIRST + 3)
        .await?;
        facts.push(window.facts);
        let receipts = if tamper == Tamper::None { 0 } else { 2 };
        assert_eq!(node.counts.get(BLOCK_RECEIPTS), receipts);
    }
    assert_eq!(facts[0].blocks, facts[1].blocks);
    assert_eq!(facts[0].transactions, facts[1].transactions);
    assert_eq!(facts[0].receipts, facts[1].receipts);
    assert_eq!(facts[0].logs, facts[1].logs);
    assert_eq!(facts[1].logs.len(), 6);
    Ok(())
}

#[tokio::test]
async fn second_refetch_can_recover_but_persistent_disagreement_is_terminal() -> Result<()> {
    for (tamper, succeeds) in [
        (Tamper::RangeLogIndexDiffers(2), true),
        (Tamper::RangeLogIndexDiffers(usize::MAX), false),
    ] {
        let endpoint = serve(TestChain::synthetic(FIRST, 1, 1), tamper).await?;
        let provider = Arc::new(endpoint.provider);
        let filter = filter(FIRST);
        let result = WindowReader {
            provider: &provider,
            coinbase: None,
            prefetch: None,
            filter: &filter,
        }
        .fetch(FIRST, FIRST)
        .await;
        if succeeds {
            assert_eq!(result?.facts.logs.len(), 3);
        } else {
            let error = result
                .err()
                .expect("no validated facts may escape a failed window");
            assert_eq!(error.kind(), ErrorKind::DataIntegrity);
            assert!(
                error.to_string().contains("omitted selected log"),
                "{error}"
            );
        }
        assert_eq!(endpoint.counts.get("eth_getLogs"), 3);
        assert_eq!(endpoint.counts.get("eth_getBlockByNumber"), 6);
        assert_eq!(endpoint.counts.get("eth_getTransactionReceipt"), 3);
        assert_eq!(endpoint.counts.get("eth_getTransactionByHash"), 3);
    }
    Ok(())
}

#[tokio::test]
async fn refetch_does_not_relax_other_integrity_checks_or_retry_reorg_errors() -> Result<()> {
    for (tamper, attempts, kind) in [
        (
            Tamper::ReceiptLogDiffers(FIRST),
            3,
            ErrorKind::DataIntegrity,
        ),
        (
            Tamper::RangeQueryDropsWatchedLog(FIRST),
            3,
            ErrorKind::DataIntegrity,
        ),
        (
            Tamper::BloomOmitsWatchedAddress(FIRST),
            3,
            ErrorKind::DataIntegrity,
        ),
        (
            Tamper::ReceiptBlockHashMoved(FIRST),
            1,
            ErrorKind::Transient,
        ),
    ] {
        let endpoint = serve(TestChain::synthetic(FIRST, 1, 1), tamper).await?;
        let provider = Arc::new(endpoint.provider);
        let filter = filter(FIRST);
        let error = WindowReader {
            provider: &provider,
            coinbase: None,
            prefetch: None,
            filter: &filter,
        }
        .fetch(FIRST, FIRST)
        .await
        .err()
        .expect("tampered facts must fail validation");
        assert_eq!(error.kind(), kind);
        assert_eq!(endpoint.counts.get("eth_getLogs"), attempts);
    }
    Ok(())
}

/// One block in which the watched address announces itself and then emits a scoped log,
/// while the noise address emits the same scoped topic without ever announcing.
fn announcing_chain() -> TestChain {
    let log = |log_index, address: &str, topic: &str| TestLog {
        log_index,
        address: address.to_owned(),
        topics: vec![topic.to_owned()],
        data: "0x00".to_owned(),
    };
    TestChain {
        blocks: vec![TestBlock {
            number: FIRST,
            hash: hash_of("block", FIRST),
            parent_hash: hash_of("block", FIRST - 1),
            transactions: vec![
                TestTransaction {
                    hash: hash_of("announce", FIRST),
                    index: 0,
                    logs: vec![
                        log(0, WATCHED_ADDRESS, WATCHED_TOPIC),
                        log(1, WATCHED_ADDRESS, NOISE_TOPIC),
                    ],
                },
                TestTransaction {
                    hash: hash_of("unannounced", FIRST),
                    index: 1,
                    logs: vec![log(2, NOISE_ADDRESS, NOISE_TOPIC)],
                },
            ],
        }],
    }
}

#[tokio::test]
async fn rejected_attempt_discovery_admission_does_not_survive_the_refetch() -> Result<()> {
    // `WATCHED_TOPIC` stands in for the registry announcement and `NOISE_TOPIC` for the
    // events an announced emitter is then watched for.
    let filter = WatchFilter::watching_registry_announcements(
        FIRST,
        FIRST,
        WATCHED_TOPIC,
        &[NOISE_TOPIC.to_owned()],
    );
    // The first range read attributes the announcement to the noise address, so the first
    // attempt admits the noise address and reads its scoped logs before it is rejected.
    let bad = serve(announcing_chain(), Tamper::RangeLogEmitterDiffers(1)).await?;
    let good = serve(announcing_chain(), Tamper::None).await?;
    let provider = Arc::new(bad.provider);
    let clean_provider = Arc::new(good.provider);
    let actual = WindowReader {
        provider: &provider,
        coinbase: None,
        prefetch: None,
        filter: &filter,
    }
    .fetch(FIRST, FIRST)
    .await?;
    let clean = WindowReader {
        provider: &clean_provider,
        coinbase: None,
        prefetch: None,
        filter: &filter,
    }
    .fetch(FIRST, FIRST)
    .await?;

    assert_eq!(
        bad.counts.get("eth_getLogs"),
        4,
        "two attempts, two reads each"
    );
    assert_eq!(
        bad.counts.get(&format!("eth_getLogs({NOISE_ADDRESS})")),
        1,
        "the rejected attempt admitted the noise address"
    );
    assert_eq!(
        bad.counts.get(&format!("eth_getLogs({WATCHED_ADDRESS})")),
        1,
        "the successful attempt admitted the watched address"
    );
    let admitted = actual
        .queries
        .iter()
        .flat_map(|query| query.addresses.iter().map(String::as_str))
        .collect::<Vec<_>>();
    assert_eq!(admitted, [WATCHED_ADDRESS]);
    assert_eq!(actual.queries, clean.queries);
    assert_eq!(actual.selected, clean.selected);
    assert_eq!(actual.facts.transactions, clean.facts.transactions);
    assert_eq!(actual.facts.receipts, clean.facts.receipts);
    assert_eq!(actual.facts.logs, clean.facts.logs);
    assert_eq!(actual.facts.logs.len(), 2);
    assert!(
        actual
            .facts
            .logs
            .iter()
            .all(|log| log.address == WATCHED_ADDRESS),
        "only the watched address announced itself: {:?}",
        actual.facts.logs
    );
    assert!(
        filter
            .queries()
            .iter()
            .all(|query| query.addresses.is_empty())
    );
    Ok(())
}

#[tokio::test]
async fn resolver_creation_fetches_same_transaction_and_later_records_before_returning()
-> Result<()> {
    let creation = bigname_manifests::resolver_creation_topic0();
    let mut chain = TestChain::synthetic(FIRST, 2, 1);
    let first = &mut chain.blocks[0].transactions[1];
    first.logs.insert(
        0,
        TestLog {
            log_index: 1,
            address: WATCHED_ADDRESS.to_owned(),
            topics: vec![creation.clone()],
            data: "0x".to_owned(),
        },
    );
    for (index, log) in first.logs.iter_mut().enumerate() {
        log.log_index = index as i64 + 1;
    }
    let endpoint = serve(chain, Tamper::None).await?;
    let provider = Arc::new(endpoint.provider);
    let filter = WatchFilter::watching_creation(
        FIRST,
        FIRST + 1,
        creation.clone(),
        vec![WATCHED_TOPIC.to_owned()],
    );
    let result = WindowReader {
        provider: &provider,
        coinbase: None,
        prefetch: None,
        filter: &filter,
    }
    .fetch(FIRST, FIRST + 1)
    .await?;
    let selected = result
        .selected
        .iter()
        .map(|log| (log.block_number, log.log_index, log.topics[0].clone()))
        .collect::<Vec<_>>();
    assert_eq!(
        selected,
        vec![
            (FIRST, 1, creation),
            (FIRST, 2, WATCHED_TOPIC.to_owned()),
            (FIRST, 4, WATCHED_TOPIC.to_owned()),
            (FIRST + 1, 1, WATCHED_TOPIC.to_owned()),
            (FIRST + 1, 3, WATCHED_TOPIC.to_owned()),
        ]
    );
    assert!(
        !result
            .selected
            .iter()
            .any(|log| log.address == NOISE_ADDRESS)
    );
    assert_eq!(
        result.queries.len(),
        2,
        "creation scan plus scoped capture in the same window"
    );
    Ok(())
}

#[tokio::test]
async fn verification_expands_from_resolver_creation_the_same_way_indexing_does() -> Result<()> {
    let creation = bigname_manifests::resolver_creation_topic0();
    let mut chain = TestChain::synthetic(FIRST, 2, 1);
    let first = &mut chain.blocks[0].transactions[1];
    first.logs.insert(
        0,
        TestLog {
            log_index: 1,
            address: WATCHED_ADDRESS.to_owned(),
            topics: vec![creation.clone()],
            data: "0x".to_owned(),
        },
    );
    for (index, log) in first.logs.iter_mut().enumerate() {
        log.log_index = index as i64 + 1;
    }
    // Neither side starts with the resolver address: both must learn it from the creation log.
    let filter = WatchFilter::watching_creation(
        FIRST,
        FIRST + 1,
        creation.clone(),
        vec![WATCHED_TOPIC.to_owned()],
    );
    assert!(
        filter
            .queries()
            .iter()
            .all(|query| query.addresses.is_empty())
    );

    let indexing = serve(chain.clone(), Tamper::None).await?;
    let indexing_provider = Arc::new(indexing.provider);
    let indexed = WindowReader {
        provider: &indexing_provider,
        coinbase: None,
        prefetch: None,
        filter: &filter,
    }
    .fetch(FIRST, FIRST + 1)
    .await?
    .selected
    .into_iter()
    .map(|log| (log.block_number, log.log_index, log.address, log.topics))
    .collect::<Vec<_>>();

    let reference = serve(chain, Tamper::None).await?;
    let verified = crate::verification::VerificationProvider::from_provider(reference.provider)
        .fetch(filter.clone(), FIRST, FIRST + 1)
        .await?
        .logs
        .into_iter()
        .map(|log| (log.block_number, log.log_index, log.address, log.topics))
        .collect::<Vec<_>>();

    assert_eq!(verified, indexed);
    assert_eq!(
        verified
            .iter()
            .map(|(block, index, _, topics)| (*block, *index, topics[0].clone()))
            .collect::<Vec<_>>(),
        vec![
            (FIRST, 1, creation),
            (FIRST, 2, WATCHED_TOPIC.to_owned()),
            (FIRST, 4, WATCHED_TOPIC.to_owned()),
            (FIRST + 1, 1, WATCHED_TOPIC.to_owned()),
            (FIRST + 1, 3, WATCHED_TOPIC.to_owned()),
        ]
    );
    assert!(
        !verified
            .iter()
            .any(|(_, _, address, _)| address == NOISE_ADDRESS)
    );
    Ok(())
}

/// Announces the same resolver at the first, an interior, and the last block of one window.
fn chain_announcing_watched_in_every_block(creation: &str) -> TestChain {
    let mut chain = TestChain::synthetic(FIRST, 3, 1);
    for block in &mut chain.blocks {
        let watched = &mut block.transactions[1];
        watched.logs.insert(
            0,
            TestLog {
                log_index: 1,
                address: WATCHED_ADDRESS.to_owned(),
                topics: vec![creation.to_owned()],
                data: "0x".to_owned(),
            },
        );
        for (index, log) in watched.logs.iter_mut().enumerate() {
            log.log_index = index as i64 + 1;
        }
    }
    chain
}

#[tokio::test]
async fn repeated_resolver_creation_reads_one_suffix_for_indexing_and_verification() -> Result<()> {
    let creation = bigname_manifests::resolver_creation_topic0();
    let chain = chain_announcing_watched_in_every_block(&creation);
    let filter = WatchFilter::watching_creation(
        FIRST,
        FIRST + 2,
        creation.clone(),
        vec![WATCHED_TOPIC.to_owned()],
    );
    let scoped_query = format!("eth_getLogs({WATCHED_ADDRESS})");
    let expected = vec![
        (FIRST, 1, creation.clone()),
        (FIRST, 2, WATCHED_TOPIC.to_owned()),
        (FIRST, 4, WATCHED_TOPIC.to_owned()),
        (FIRST + 1, 1, creation.clone()),
        (FIRST + 1, 2, WATCHED_TOPIC.to_owned()),
        (FIRST + 1, 4, WATCHED_TOPIC.to_owned()),
        (FIRST + 2, 1, creation.clone()),
        (FIRST + 2, 2, WATCHED_TOPIC.to_owned()),
        (FIRST + 2, 4, WATCHED_TOPIC.to_owned()),
    ];

    let indexing = serve(chain.clone(), Tamper::None).await?;
    let indexing_provider = Arc::new(indexing.provider);
    let indexed = WindowReader {
        provider: &indexing_provider,
        coinbase: None,
        prefetch: None,
        filter: &filter,
    }
    .fetch(FIRST, FIRST + 2)
    .await?;
    assert_eq!(
        indexed.queries.len(),
        2,
        "creation scan plus one scoped suffix from the earliest announcement: {:?}",
        indexed.queries
    );
    assert_eq!(
        indexing.counts.get(&scoped_query),
        1,
        "one address-scoped range read for the announcing resolver"
    );
    assert_eq!(
        indexed
            .selected
            .iter()
            .map(|log| (log.block_number, log.log_index, log.topics[0].clone()))
            .collect::<Vec<_>>(),
        expected,
        "same-block setup records and the final block's records stay selected"
    );

    let reference = serve(chain, Tamper::None).await?;
    let reference_counts = Arc::clone(&reference.counts);
    let verified = crate::verification::VerificationProvider::from_provider(reference.provider)
        .fetch(filter, FIRST, FIRST + 2)
        .await?
        .logs;
    assert_eq!(
        reference_counts.get(&scoped_query),
        1,
        "verification reads the same single suffix"
    );
    assert_eq!(
        verified
            .iter()
            .map(|log| (log.block_number, log.log_index, log.topics[0].clone()))
            .collect::<Vec<_>>(),
        expected
    );
    assert_eq!(
        verified
            .into_iter()
            .map(|log| (log.block_number, log.log_index, log.address, log.topics))
            .collect::<Vec<_>>(),
        indexed
            .selected
            .into_iter()
            .map(|log| (log.block_number, log.log_index, log.address, log.topics))
            .collect::<Vec<_>>()
    );
    Ok(())
}

fn filter_position_cap(failures: usize) -> Tamper {
    Tamper::FilterPositionCap {
        limit: usize::MAX,
        failures,
        code: -32000,
    }
}

#[tokio::test]
async fn one_filter_position_cap_is_retried_inside_the_provider() -> Result<()> {
    let endpoint = serve(TestChain::synthetic(FIRST, 1, 1), filter_position_cap(1)).await?;
    let provider = Arc::new(endpoint.provider);
    let filter = filter(FIRST);
    let result = WindowReader {
        provider: &provider,
        coinbase: None,
        prefetch: None,
        filter: &filter,
    }
    .fetch(FIRST, FIRST)
    .await?;
    assert_eq!(result.facts.logs.len(), 3);
    assert_eq!(endpoint.counts.get("eth_getLogs"), 2);
    assert_eq!(
        endpoint.counts.get("eth_getBlockByNumber"),
        2,
        "the window was not fetched again"
    );
    Ok(())
}

#[tokio::test]
async fn persistent_filter_position_cap_is_transient_not_data_integrity() -> Result<()> {
    let endpoint = serve(
        TestChain::synthetic(FIRST, 1, 1),
        filter_position_cap(usize::MAX),
    )
    .await?;
    let provider = Arc::new(endpoint.provider);
    let filter = filter(FIRST);
    let error = WindowReader {
        provider: &provider,
        coinbase: None,
        prefetch: None,
        filter: &filter,
    }
    .fetch(FIRST, FIRST)
    .await
    .err()
    .expect("a provider that always refuses the filter cannot load the window");
    assert_eq!(error.kind(), ErrorKind::Transient, "{error}");
    assert_eq!(
        endpoint.counts.get("eth_getLogs"),
        5,
        "every provider attempt"
    );
    assert_eq!(
        endpoint.counts.get("eth_getBlockByNumber"),
        1,
        "the window was not fetched again"
    );
    Ok(())
}

const SECOND_ADDRESS: &str = "0x3333333333333333333333333333333333333333";

/// One block in which three emitters each announce themselves and then emit a scoped log.
fn three_announcing_emitters() -> TestChain {
    let logs = [WATCHED_ADDRESS, NOISE_ADDRESS, SECOND_ADDRESS]
        .into_iter()
        .enumerate()
        .flat_map(|(index, address)| {
            [WATCHED_TOPIC, NOISE_TOPIC]
                .into_iter()
                .enumerate()
                .map(move |(offset, topic)| TestLog {
                    log_index: (index * 2 + offset) as i64,
                    address: address.to_owned(),
                    topics: vec![topic.to_owned()],
                    data: "0x00".to_owned(),
                })
        })
        .collect();
    TestChain {
        blocks: vec![TestBlock {
            number: FIRST,
            hash: hash_of("block", FIRST),
            parent_hash: hash_of("block", FIRST - 1),
            transactions: vec![TestTransaction {
                hash: hash_of("announce", FIRST),
                index: 0,
                logs,
            }],
        }],
    }
}

#[tokio::test]
async fn window_prefetch_and_discovery_queries_are_split() -> Result<()> {
    let config = IngestConfig::default().with_rpc_log_filter_position_limit(2)?;
    let cap = Tamper::FilterPositionCap {
        limit: 2,
        failures: 0,
        code: -32602,
    };

    // A persisted query over three addresses, read through the wide-range prefetch.
    let chain = TestChain::synthetic(FIRST, 512, 4);
    let persisted = WatchFilter::watching_addresses(
        &[WATCHED_ADDRESS, NOISE_ADDRESS, SECOND_ADDRESS],
        FIRST,
        FIRST + 255,
        &[WATCHED_TOPIC.to_owned()],
    );
    assert_eq!(persisted.queries()[0].addresses.len(), 3);
    let capped = serve_with_config(chain.clone(), cap, config).await?;
    let clean = serve(chain, Tamper::None).await?;
    let capped_provider = Arc::new(capped.provider);
    let clean_provider = Arc::new(clean.provider);
    let cache = Mutex::new(RangeLogCache::default());
    let prefetch = Prefetcher::new(&cache, "provider".into(), FIRST + 9_999);
    let actual = WindowReader {
        provider: &capped_provider,
        coinbase: None,
        prefetch: Some(&prefetch),
        filter: &persisted,
    }
    .fetch(FIRST, FIRST + 255)
    .await?;
    let expected = WindowReader {
        provider: &clean_provider,
        coinbase: None,
        prefetch: None,
        filter: &persisted,
    }
    .fetch(FIRST, FIRST + 255)
    .await?;
    assert_eq!(
        capped.counts.get("wide_logs"),
        2,
        "one prefetch, split in two"
    );
    assert_eq!(capped.counts.get("window_logs"), 0);
    assert_eq!(capped.counts.get(WIDEST_FILTER_POSITION), 2);
    assert_eq!(actual.facts.logs, expected.facts.logs);
    assert_eq!(actual.facts.transactions, expected.facts.transactions);
    assert_eq!(actual.facts.receipts, expected.facts.receipts);
    assert_eq!(actual.selected, expected.selected);
    assert_eq!(actual.selected.len(), 128);

    // A discovery query that admits three announced emitters mid-window.
    let discovery = WatchFilter::watching_registry_announcements(
        FIRST,
        FIRST,
        WATCHED_TOPIC,
        &[NOISE_TOPIC.to_owned()],
    );
    let capped = serve_with_config(three_announcing_emitters(), cap, config).await?;
    let clean = serve(three_announcing_emitters(), Tamper::None).await?;
    let capped_provider = Arc::new(capped.provider);
    let clean_provider = Arc::new(clean.provider);
    let actual = WindowReader {
        provider: &capped_provider,
        coinbase: None,
        prefetch: None,
        filter: &discovery,
    }
    .fetch(FIRST, FIRST)
    .await?;
    let expected = WindowReader {
        provider: &clean_provider,
        coinbase: None,
        prefetch: None,
        filter: &discovery,
    }
    .fetch(FIRST, FIRST)
    .await?;
    assert_eq!(
        actual.queries.last().map(|query| query.addresses.len()),
        Some(3)
    );
    assert_eq!(
        capped.counts.get("eth_getLogs"),
        3,
        "announcement scan plus two parts"
    );
    assert_eq!(capped.counts.get(WIDEST_FILTER_POSITION), 2);
    assert_eq!(actual.queries, expected.queries);
    assert_eq!(actual.selected, expected.selected);
    assert_eq!(actual.facts.logs, expected.facts.logs);
    assert_eq!(actual.selected.len(), 6);
    Ok(())
}
