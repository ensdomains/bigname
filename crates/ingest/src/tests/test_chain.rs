//! A synthetic chain served over a counting JSON-RPC transport.
//!
//! The ingest fetch path is judged on two things at once: the facts it stores and the
//! requests it spends getting them. This double serves a small deterministic chain, answers
//! every method the provider can issue, and counts them by method, so a test can assert
//! both. [`Tamper`] injects faults to prove each cross-check fires with the right severity.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use alloy_primitives::{Bloom, BloomInput, hex};
use anyhow::Result as AnyResult;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::{
    IngestConfig,
    provider::{ChainProvider, ResolvedBlock},
};

pub(crate) const WATCHED_ADDRESS: &str = "0x1111111111111111111111111111111111111111";
pub(crate) const NOISE_ADDRESS: &str = "0x2222222222222222222222222222222222222222";
pub(crate) const WATCHED_TOPIC: &str =
    "0xaaaa000000000000000000000000000000000000000000000000000000000001";
pub(crate) const NOISE_TOPIC: &str =
    "0xbbbb000000000000000000000000000000000000000000000000000000000002";

/// One fault to inject, so a test can prove a single cross-check fires on its own.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum Tamper {
    #[default]
    None,
    /// A block header whose bloom omits the watched log's address.
    BloomOmitsWatchedAddress(i64),
    /// A receipt whose copy of the watched log carries different data.
    ReceiptLogDiffers(i64),
    /// Wrong range-log indices for the first N queries, with correct receipt logs.
    RangeLogIndexDiffers(usize),
    /// The first N range queries report the watched address's logs as emitted by the noise
    /// address, with correct receipt logs.
    RangeLogEmitterDiffers(usize),
    /// A receipt log the range query never reported, though the filter admits it.
    RangeQueryDropsWatchedLog(i64),
    /// A receipt that claims a block this window did not resolve.
    ReceiptBlockHashMoved(i64),
    EmptyRangeAfterReorg(i64),
    /// The `finalized` tag answers this block, not the newest one.
    FinalizedAt(i64),
    /// A receipt the provider no longer has.
    NullReceipt(i64),
    /// A transaction the provider no longer has.
    NullTransaction(i64),
    /// A receipt the provider holds but answers null for its first N requests.
    NullReceiptAnswers(i64, usize),
    /// A transaction the provider holds but answers null for its first N requests.
    NullTransactionAnswers(i64, usize),
    /// A transaction and its receipt the provider holds but answers null for the first N
    /// requests of each.
    NullPayloadAnswers(i64, usize),
    /// A receipt answered null whose transaction the provider refuses to route, every time.
    NullReceiptBesideRefusedTransaction(i64),
    /// Range queries answer a provider's per-position filter cap, with JSON-RPC `code`, when
    /// a filter position lists more than `limit` entries, and for the first `failures` range
    /// queries regardless.
    FilterPositionCap {
        limit: usize,
        failures: usize,
        code: i64,
    },
    /// The Nth range query answers an invalid-argument error that is neither retried nor
    /// halved.
    RangeQueryInvalid(usize),
    /// Range queries that list this address and span more than one block answer a block-range
    /// refusal.
    RangeLimitedFor(&'static str),
    /// Every batch's response is cut part-way through its body. Single calls are answered.
    CutBatchBodies,
    /// Every `eth_getBlockReceipts` response is cut part-way through its body.
    CutBlockReceiptsBodies,
    /// Every range log query over more than 256 blocks, such as a prefetch, is cut part-way
    /// through its body. Narrower range queries are answered.
    CutWideLogBodies,
    /// Range queries that match more than `logs` logs are refused with `refusal`, a JSON-RPC
    /// code and message, and `eth_getBlockReceipts` answers `receipts`.
    LogCap {
        logs: usize,
        refusal: (i64, &'static str),
        receipts: BlockReceiptsAnswer,
    },
    /// Range queries over more than `blocks` blocks time out.
    SlowRanges {
        blocks: i64,
        timeout: Timeout,
    },
    /// Range queries that reach this block time out.
    SlowBlock {
        block: i64,
        timeout: Timeout,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum BlockReceiptsAnswer {
    Complete,
    Empty,
    Null,
    /// Only the block's first receipt, which holds no watched log.
    FirstOnly,
    /// Every receipt but the first, which leaves the ones with the watched logs.
    FirstMissing,
    /// As many receipts as the block has transactions, the last one also in place of the first.
    LastTwice,
    /// Every receipt, the first one without its `logs` field.
    FirstWithoutLogs,
    /// The receipts of a block that replaced this one.
    Replaced,
    Refused(i64, &'static str),
}

/// How a timed-out range query is answered.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Timeout {
    JsonRpc(i64, &'static str),
    Http(&'static str),
    /// Never, on a connection that stays open.
    Silence,
    /// With headers, and a body that never ends.
    SilentBody,
}

impl Tamper {
    fn cuts(self, request: &Value) -> bool {
        match self {
            Self::CutBatchBodies => request.is_array(),
            Self::CutBlockReceiptsBodies => request["method"] == "eth_getBlockReceipts",
            Self::CutWideLogBodies => range_query_blocks(request) > Some(256),
            _ => false,
        }
    }

    fn times_out(self, request: &Value) -> Option<Timeout> {
        match self {
            Self::SlowRanges { blocks, timeout } if range_query_blocks(request) > Some(blocks) => {
                Some(timeout)
            }
            Self::SlowBlock { block, timeout }
                if range_query_bounds(request)
                    .is_some_and(|(from, to)| (from..=to).contains(&block)) =>
            {
                Some(timeout)
            }
            _ => None,
        }
    }
}

/// Blocks a range log query spans, or `None` for any other request.
fn range_query_blocks(request: &Value) -> Option<i64> {
    range_query_bounds(request).map(|(from, to)| to - from + 1)
}

fn range_query_bounds(request: &Value) -> Option<(i64, i64)> {
    let bound = |key: &str| request["params"][0][key].as_str().and_then(parse_quantity);
    (request["method"] == "eth_getLogs")
        .then(|| Some((bound("fromBlock")?, bound("toBlock")?)))
        .flatten()
}

#[derive(Clone, Debug)]
pub(crate) struct TestLog {
    pub(crate) log_index: i64,
    pub(crate) address: String,
    pub(crate) topics: Vec<String>,
    pub(crate) data: String,
}

#[derive(Clone, Debug)]
pub(crate) struct TestTransaction {
    pub(crate) hash: String,
    pub(crate) index: i64,
    pub(crate) logs: Vec<TestLog>,
}

#[derive(Clone, Debug)]
pub(crate) struct TestBlock {
    pub(crate) number: i64,
    pub(crate) hash: String,
    pub(crate) parent_hash: String,
    pub(crate) transactions: Vec<TestTransaction>,
}

impl TestBlock {
    fn logs(&self) -> impl Iterator<Item = (&TestTransaction, &TestLog)> {
        self.transactions
            .iter()
            .flat_map(|transaction| transaction.logs.iter().map(move |log| (transaction, log)))
    }

    fn bloom(&self, omit_watched_address: bool) -> String {
        let mut bloom = Bloom::ZERO;
        for (_, log) in self.logs() {
            if !(omit_watched_address && log.address == WATCHED_ADDRESS) {
                bloom.accrue(BloomInput::Raw(&decode_hex(&log.address)));
            }
            for topic in &log.topics {
                bloom.accrue(BloomInput::Raw(&decode_hex(topic)));
            }
        }
        hex::encode_prefixed(bloom.as_slice())
    }
}

#[derive(Clone, Debug)]
pub(crate) struct TestChain {
    pub(crate) blocks: Vec<TestBlock>,
}

impl TestChain {
    /// A chain of `count` blocks from `first`, where every `logged_every`-th block carries
    /// a watched transaction alongside unwatched noise.
    pub(crate) fn synthetic(first: i64, count: i64, logged_every: i64) -> Self {
        let blocks = (first..first + count)
            .map(|number| {
                let mut transactions = vec![TestTransaction {
                    hash: hash_of("noise", number),
                    index: 0,
                    logs: vec![TestLog {
                        log_index: 0,
                        address: NOISE_ADDRESS.to_owned(),
                        topics: vec![NOISE_TOPIC.to_owned()],
                        data: "0x00".to_owned(),
                    }],
                }];
                if number % logged_every == 0 {
                    transactions.push(TestTransaction {
                        hash: hash_of("watched", number),
                        index: 1,
                        logs: vec![
                            TestLog {
                                log_index: 1,
                                address: WATCHED_ADDRESS.to_owned(),
                                topics: vec![WATCHED_TOPIC.to_owned(), hash_of("arg", number)],
                                data: format!("0x{number:064x}"),
                            },
                            TestLog {
                                log_index: 2,
                                address: NOISE_ADDRESS.to_owned(),
                                topics: vec![NOISE_TOPIC.to_owned()],
                                data: "0x11".to_owned(),
                            },
                            // A second watched log in the same transaction: dropping it
                            // from a range query still leaves the transaction selected,
                            // which is the only way a completeness gap can be observed.
                            TestLog {
                                log_index: 3,
                                address: WATCHED_ADDRESS.to_owned(),
                                topics: vec![WATCHED_TOPIC.to_owned(), hash_of("tail", number)],
                                data: format!("0x{:064x}", number + 1),
                            },
                        ],
                    });
                }
                TestBlock {
                    number,
                    hash: hash_of("block", number),
                    parent_hash: hash_of("block", number - 1),
                    transactions,
                }
            })
            .collect();
        Self { blocks }
    }

    pub(crate) fn resolved(&self) -> Vec<ResolvedBlock> {
        self.blocks
            .iter()
            .map(|block| ResolvedBlock {
                number: block.number,
                hash: block.hash.clone(),
            })
            .collect()
    }

    fn block(&self, number: i64) -> Option<&TestBlock> {
        self.blocks.iter().find(|block| block.number == number)
    }

    fn block_by_hash(&self, hash: &str) -> Option<&TestBlock> {
        self.blocks.iter().find(|block| block.hash == hash)
    }

    fn transaction(&self, hash: &str) -> Option<(&TestBlock, &TestTransaction)> {
        self.blocks.iter().find_map(|block| {
            block
                .transactions
                .iter()
                .find(|transaction| transaction.hash == hash)
                .map(|transaction| (block, transaction))
        })
    }
}

/// Counts requests by method, distinguishing the heavy variants ingest must stop issuing.
#[derive(Default)]
pub(crate) struct RequestCounts(Mutex<BTreeMap<String, usize>>);

impl RequestCounts {
    fn record(&self, label: &str) {
        *self
            .0
            .lock()
            .expect("counter lock")
            .entry(label.to_owned())
            .or_default() += 1;
    }

    fn record_max(&self, label: &str, value: usize) {
        let mut counts = self.0.lock().expect("counter lock");
        let entry = counts.entry(label.to_owned()).or_default();
        *entry = (*entry).max(value);
    }

    pub(crate) fn get(&self, label: &str) -> usize {
        self.0
            .lock()
            .expect("counter lock")
            .get(label)
            .copied()
            .unwrap_or_default()
    }

    pub(crate) fn snapshot(&self) -> BTreeMap<String, usize> {
        self.0.lock().expect("counter lock").clone()
    }
}

pub(crate) struct TestNode {
    chain: TestChain,
    tamper: Tamper,
    pub(crate) counts: Arc<RequestCounts>,
}

impl TestNode {
    fn respond(&self, call: &Value) -> Value {
        let id = call.get("id").cloned().unwrap_or_else(|| json!(1));
        let method = call
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let params = call
            .get("params")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let result = match method {
            "eth_getBlockByNumber" => {
                self.counts.record("eth_getBlockByNumber");
                self.block_by_number(&params)
            }
            "eth_getBlockByHash" => {
                let full = params.get(1).and_then(Value::as_bool).unwrap_or_default();
                self.counts.record(if full {
                    BLOCK_BODY
                } else {
                    "eth_getBlockByHash"
                });
                self.block_by_hash(&params, full)
            }
            "eth_getLogs" => {
                let filter = params.first().cloned().unwrap_or(Value::Null);
                self.counts.record(if filter.get("blockHash").is_some() {
                    EXACT_BLOCK_LOGS
                } else {
                    "eth_getLogs"
                });
                if let Some(error) = self.refuse_range_logs(&filter) {
                    return json!({ "jsonrpc": "2.0", "id": id, "error": error });
                }
                let logs = self.logs(&filter);
                if let Tamper::LogCap {
                    logs: cap,
                    refusal: (code, message),
                    ..
                } = self.tamper
                    && logs.as_array().is_some_and(|logs| logs.len() > cap)
                {
                    let error = json!({ "code": code, "message": message });
                    return json!({ "jsonrpc": "2.0", "id": id, "error": error });
                }
                logs
            }
            "eth_getBlockReceipts" => {
                self.counts.record(BLOCK_RECEIPTS);
                match self.tamper {
                    Tamper::LogCap {
                        receipts: BlockReceiptsAnswer::Refused(code, message),
                        ..
                    } => {
                        let error = json!({ "code": code, "message": message });
                        return json!({ "jsonrpc": "2.0", "id": id, "error": error });
                    }
                    Tamper::LogCap {
                        receipts: BlockReceiptsAnswer::Empty,
                        ..
                    } => json!([]),
                    Tamper::LogCap {
                        receipts: BlockReceiptsAnswer::Null,
                        ..
                    } => Value::Null,
                    Tamper::LogCap {
                        receipts: BlockReceiptsAnswer::FirstOnly,
                        ..
                    } => json!([self.block_receipts(&params)[0]]),
                    Tamper::LogCap {
                        receipts: BlockReceiptsAnswer::FirstMissing,
                        ..
                    } => {
                        let mut receipts = self.block_receipts(&params);
                        if let Some(receipts) = receipts.as_array_mut() {
                            receipts.remove(0);
                        }
                        receipts
                    }
                    Tamper::LogCap {
                        receipts: BlockReceiptsAnswer::LastTwice,
                        ..
                    } => {
                        let mut receipts = self.block_receipts(&params);
                        if let Some(receipts) = receipts.as_array_mut() {
                            receipts[0] = receipts[receipts.len() - 1].clone();
                        }
                        receipts
                    }
                    Tamper::LogCap {
                        receipts: BlockReceiptsAnswer::Replaced,
                        ..
                    } => {
                        let mut receipts = self.block_receipts(&params);
                        for receipt in receipts.as_array_mut().into_iter().flatten() {
                            receipt["blockHash"] = json!(hash_of("replaced", 1));
                        }
                        receipts
                    }
                    Tamper::LogCap {
                        receipts: BlockReceiptsAnswer::FirstWithoutLogs,
                        ..
                    } => {
                        let mut receipts = self.block_receipts(&params);
                        if let Some(receipt) = receipts[0].as_object_mut() {
                            receipt.remove("logs");
                        }
                        receipts
                    }
                    _ => self.block_receipts(&params),
                }
            }
            "eth_getTransactionReceipt" => {
                self.counts.record("eth_getTransactionReceipt");
                self.transaction_receipt(&params)
            }
            "eth_getTransactionByHash" => {
                self.counts.record("eth_getTransactionByHash");
                if self.refuses_transaction(&params) {
                    return json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": {
                            "code": -32000,
                            "message": "Can't route your request to suitable provider",
                        },
                    });
                }
                self.transaction(&params)
            }
            _ => Value::Null,
        };
        json!({ "jsonrpc": "2.0", "id": id, "result": result })
    }

    fn block_by_number(&self, params: &[Value]) -> Value {
        let number = params
            .first()
            .and_then(Value::as_str)
            .and_then(|tag| match tag {
                "finalized" if matches!(self.tamper, Tamper::FinalizedAt(_)) => match self.tamper {
                    Tamper::FinalizedAt(number) => Some(number),
                    _ => None,
                },
                "latest" | "safe" | "finalized" => {
                    self.chain.blocks.last().map(|block| block.number)
                }
                _ => parse_quantity(tag),
            });
        number
            .and_then(|number| self.chain.block(number))
            .map_or(Value::Null, |block| {
                let mut header = self.header(block, false);
                if self.tamper == Tamper::EmptyRangeAfterReorg(block.number)
                    && self.counts.get("eth_getLogs") > 0
                {
                    header["hash"] = json!(hash_of("reorged", block.number));
                }
                header
            })
    }

    fn block_by_hash(&self, params: &[Value], full: bool) -> Value {
        params
            .first()
            .and_then(Value::as_str)
            .and_then(|hash| self.chain.block_by_hash(hash))
            .map_or(Value::Null, |block| self.header(block, full))
    }

    fn header(&self, block: &TestBlock, full: bool) -> Value {
        let omit = self.tamper == Tamper::BloomOmitsWatchedAddress(block.number);
        let mut header = json!({
            "hash": block.hash,
            "parentHash": block.parent_hash,
            "number": format!("0x{:x}", block.number),
            "timestamp": format!("0x{:x}", 1_700_000_000 + block.number),
            "logsBloom": block.bloom(omit),
        });
        header["transactions"] = block
            .transactions
            .iter()
            .map(|transaction| {
                if full {
                    self.transaction_value(block, transaction)
                } else {
                    json!(transaction.hash)
                }
            })
            .collect();
        header
    }

    fn transaction_value(&self, block: &TestBlock, transaction: &TestTransaction) -> Value {
        json!({
            "hash": transaction.hash,
            "blockHash": block.hash,
            "blockNumber": format!("0x{:x}", block.number),
            "transactionIndex": format!("0x{:x}", transaction.index),
            "from": NOISE_ADDRESS,
            "to": WATCHED_ADDRESS,
            "input": format!("0x{:08x}", block.number),
            "value": "0x0",
        })
    }

    fn log_value(&self, block: &TestBlock, transaction: &TestTransaction, log: &TestLog) -> Value {
        json!({
            "blockHash": block.hash,
            "blockNumber": format!("0x{:x}", block.number),
            "transactionHash": transaction.hash,
            "transactionIndex": format!("0x{:x}", transaction.index),
            "logIndex": format!("0x{:x}", log.log_index),
            "address": log.address,
            "topics": log.topics,
            "data": log.data,
        })
    }

    fn receipt_value(&self, block: &TestBlock, transaction: &TestTransaction) -> Value {
        let block_hash = if self.tamper == Tamper::ReceiptBlockHashMoved(block.number) {
            hash_of("reorged", block.number)
        } else {
            block.hash.clone()
        };
        let logs = transaction
            .logs
            .iter()
            .map(|log| {
                let mut value = self.log_value(block, transaction, log);
                value["blockHash"] = json!(block_hash);
                if self.tamper == Tamper::ReceiptLogDiffers(block.number)
                    && log.address == WATCHED_ADDRESS
                {
                    value["data"] = json!("0xdeadbeef");
                }
                value
            })
            .collect::<Vec<_>>();
        let mut bloom = Bloom::ZERO;
        for log in &transaction.logs {
            bloom.accrue(BloomInput::Raw(&decode_hex(&log.address)));
            for topic in &log.topics {
                bloom.accrue(BloomInput::Raw(&decode_hex(topic)));
            }
        }
        json!({
            "transactionHash": transaction.hash,
            "blockHash": block_hash,
            "blockNumber": format!("0x{:x}", block.number),
            "transactionIndex": format!("0x{:x}", transaction.index),
            "contractAddress": Value::Null,
            "status": "0x1",
            "cumulativeGasUsed": "0x5208",
            "gasUsed": "0x5208",
            "logsBloom": hex::encode_prefixed(bloom.as_slice()),
            "logs": logs,
        })
    }

    fn block_receipts(&self, params: &[Value]) -> Value {
        params
            .first()
            .and_then(Value::as_str)
            .and_then(|block| {
                self.chain
                    .block_by_hash(block)
                    .or_else(|| self.chain.block(parse_quantity(block)?))
            })
            .map_or(Value::Null, |block| {
                Value::Array(
                    block
                        .transactions
                        .iter()
                        .map(|transaction| self.receipt_value(block, transaction))
                        .collect(),
                )
            })
    }

    fn transaction_receipt(&self, params: &[Value]) -> Value {
        let Some((block, transaction)) = params
            .first()
            .and_then(Value::as_str)
            .and_then(|hash| self.chain.transaction(hash))
        else {
            return Value::Null;
        };
        if matches!(self.tamper, Tamper::NullReceipt(number)
            | Tamper::NullReceiptBesideRefusedTransaction(number) if number == block.number)
            && transaction.index == 1
        {
            return Value::Null;
        }
        if let Tamper::NullReceiptAnswers(number, nulls) | Tamper::NullPayloadAnswers(number, nulls) =
            self.tamper
            && self.answers_null(block, transaction, number, nulls, NULL_RECEIPT_ANSWERS)
        {
            return Value::Null;
        }
        self.receipt_value(block, transaction)
    }

    fn transaction(&self, params: &[Value]) -> Value {
        let Some((block, transaction)) = params
            .first()
            .and_then(Value::as_str)
            .and_then(|hash| self.chain.transaction(hash))
        else {
            return Value::Null;
        };
        if self.tamper == Tamper::NullTransaction(block.number) && transaction.index == 1 {
            return Value::Null;
        }
        if let Tamper::NullTransactionAnswers(number, nulls)
        | Tamper::NullPayloadAnswers(number, nulls) = self.tamper
            && self.answers_null(block, transaction, number, nulls, NULL_TRANSACTION_ANSWERS)
        {
            return Value::Null;
        }
        self.transaction_value(block, transaction)
    }

    fn refuses_transaction(&self, params: &[Value]) -> bool {
        let Tamper::NullReceiptBesideRefusedTransaction(number) = self.tamper else {
            return false;
        };
        params
            .first()
            .and_then(Value::as_str)
            .and_then(|hash| self.chain.transaction(hash))
            .is_some_and(|(block, transaction)| block.number == number && transaction.index == 1)
    }

    fn answers_null(
        &self,
        block: &TestBlock,
        transaction: &TestTransaction,
        number: i64,
        nulls: usize,
        label: &'static str,
    ) -> bool {
        let answers =
            block.number == number && transaction.index == 1 && self.counts.get(label) < nulls;
        if answers {
            self.counts.record(label);
        }
        answers
    }

    fn refuse_range_logs(&self, filter: &Value) -> Option<Value> {
        let (Some(from), Some(to)) = (
            filter
                .get("fromBlock")
                .and_then(Value::as_str)
                .and_then(parse_quantity),
            filter
                .get("toBlock")
                .and_then(Value::as_str)
                .and_then(parse_quantity),
        ) else {
            return None;
        };
        let widest = ["/address", "/topics/0", "/topics/1"]
            .into_iter()
            .map(|pointer| filter_entries(filter, pointer).len())
            .max()
            .unwrap_or_default();
        self.counts.record_max(WIDEST_FILTER_POSITION, widest);
        let range_queries = self.counts.get("eth_getLogs");
        match self.tamper {
            Tamper::FilterPositionCap {
                limit,
                failures,
                code,
            } if range_queries <= failures || widest > limit => Some(json!({
                "code": code,
                "message": "exceed max addresses or topics per search position",
            })),
            Tamper::RangeQueryInvalid(query) if range_queries == query => Some(json!({
                "code": -32602,
                "message": "invalid argument 0: hex string has odd length",
            })),
            Tamper::RangeLimitedFor(address)
                if to > from
                    && filter_entries(filter, "/address").contains(&address.to_owned()) =>
            {
                Some(json!({
                    "code": -32602,
                    "message": "query block range exceeds server limit, narrow your filter: 1",
                }))
            }
            _ => None,
        }
    }

    fn logs(&self, filter: &Value) -> Value {
        if let (Some(from), Some(to)) = (
            filter
                .get("fromBlock")
                .and_then(Value::as_str)
                .and_then(parse_quantity),
            filter
                .get("toBlock")
                .and_then(Value::as_str)
                .and_then(parse_quantity),
        ) {
            self.counts.record(if to - from >= 256 {
                "wide_logs"
            } else {
                "window_logs"
            });
        }
        let addresses = filter_entries(filter, "/address");
        for address in &addresses {
            self.counts.record(&format!("eth_getLogs({address})"));
        }
        let topic0s = filter_entries(filter, "/topics/0");
        let topic1s = filter_entries(filter, "/topics/1");
        let blocks = if let Some(hash) = filter.get("blockHash").and_then(Value::as_str) {
            self.chain
                .block_by_hash(hash)
                .into_iter()
                .collect::<Vec<_>>()
        } else {
            let from = filter
                .get("fromBlock")
                .and_then(Value::as_str)
                .and_then(parse_quantity)
                .unwrap_or(i64::MIN);
            let to = filter
                .get("toBlock")
                .and_then(Value::as_str)
                .and_then(parse_quantity)
                .unwrap_or(i64::MAX);
            self.chain
                .blocks
                .iter()
                .filter(|block| (from..=to).contains(&block.number))
                .collect()
        };
        let exact_block = filter.get("blockHash").is_some();
        let mut values = Vec::new();
        for block in blocks {
            if !exact_block && self.tamper == Tamper::EmptyRangeAfterReorg(block.number) {
                continue;
            }
            let dropping = self.tamper == Tamper::RangeQueryDropsWatchedLog(block.number);
            for (transaction, log) in block.logs() {
                let matches = exact_block
                    || ((addresses.is_empty()
                        || addresses.contains(&log.address.to_ascii_lowercase()))
                        && (topic0s.is_empty()
                            || log.topics.first().is_some_and(|topic| {
                                topic0s.contains(&topic.to_ascii_lowercase())
                            }))
                        && (topic1s.is_empty()
                            || log.topics.get(1).is_some_and(|topic| {
                                topic1s.contains(&topic.to_ascii_lowercase())
                            })));
                // Only the trailing watched log is dropped, so the transaction is still
                // selected and its receipt still exposes the gap.
                let dropped = dropping && !exact_block && log.log_index == 3;
                if matches && !dropped {
                    let mut value = self.log_value(block, transaction, log);
                    if !exact_block
                        && matches!(self.tamper, Tamper::RangeLogIndexDiffers(attempts)
                            if self.counts.get("eth_getLogs") <= attempts)
                    {
                        value["logIndex"] = json!(format!("0x{:x}", log.log_index + 10_000));
                    }
                    if !exact_block
                        && log.address == WATCHED_ADDRESS
                        && matches!(self.tamper, Tamper::RangeLogEmitterDiffers(attempts)
                            if self.counts.get("eth_getLogs") <= attempts)
                    {
                        value["address"] = json!(NOISE_ADDRESS);
                    }
                    values.push(value);
                }
            }
        }
        Value::Array(values)
    }
}

/// Label for the whole-block body fetch the per-transaction path must never issue.
pub(crate) const BLOCK_BODY: &str = "eth_getBlockByHash(full)";
/// Label for the whole-block receipt fetch the per-transaction path must never issue.
pub(crate) const BLOCK_RECEIPTS: &str = "eth_getBlockReceipts";
/// Label for the exact-block log fetch the per-transaction path must never issue.
pub(crate) const EXACT_BLOCK_LOGS: &str = "eth_getLogs(blockHash)";
/// Label for the most entries any one position of any range query's filter listed.
pub(crate) const WIDEST_FILTER_POSITION: &str = "widest filter position";
/// Label for each null receipt a `Null*Answers` tamper gave.
pub(crate) const NULL_RECEIPT_ANSWERS: &str = "null receipt answers";
/// Label for each null transaction a `Null*Answers` tamper gave.
pub(crate) const NULL_TRANSACTION_ANSWERS: &str = "null transaction answers";
/// Label for each response a `Cut*Bodies` tamper cut after its headers.
pub(crate) const CUT_BODIES: &str = "cut bodies";
/// Label for each range query a `Slow*` tamper timed out.
pub(crate) const TIMED_OUT: &str = "timed out";

pub(crate) struct TestEndpoint {
    pub(crate) endpoint: String,
    pub(crate) provider: ChainProvider,
    pub(crate) counts: Arc<RequestCounts>,
}

/// Serves `chain` over HTTP JSON-RPC until the test process ends.
pub(crate) async fn serve(chain: TestChain, tamper: Tamper) -> AnyResult<TestEndpoint> {
    serve_with_config(chain, tamper, IngestConfig::default()).await
}

/// Like [`serve`], with the provider built from `config` and no RPC chain check.
pub(crate) async fn serve_with_config(
    chain: TestChain,
    tamper: Tamper,
    config: IngestConfig,
) -> AnyResult<TestEndpoint> {
    let counts = Arc::new(RequestCounts::default());
    let node = Arc::new(TestNode {
        chain,
        tamper,
        counts: Arc::clone(&counts),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}/", listener.local_addr()?);
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let node = Arc::clone(&node);
            tokio::spawn(async move {
                while let Some(body) = read_request_body(&mut socket).await {
                    let request = serde_json::from_str::<Value>(&body).unwrap_or(Value::Null);
                    if node.tamper.cuts(&request) {
                        node.counts.record(CUT_BODIES);
                        // The headers and one whole chunk, then a close where the next
                        // chunk-size line belongs.
                        let chunk = r#"{"jsonrpc":"2.0","id":1,"#;
                        let cut = format!(
                            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
                             transfer-encoding: chunked\r\n\r\n{:x}\r\n{chunk}\r\n",
                            chunk.len()
                        );
                        let _ = socket.write_all(cut.as_bytes()).await;
                        break;
                    }
                    if let Some(timeout) = node.tamper.times_out(&request) {
                        node.counts.record(TIMED_OUT);
                        let (status, body) = match timeout {
                            Timeout::JsonRpc(code, message) => (
                                "200 OK",
                                json!({
                                    "jsonrpc": "2.0",
                                    "id": request["id"],
                                    "error": { "code": code, "message": message },
                                })
                                .to_string(),
                            ),
                            Timeout::Http(status) => (status, String::new()),
                            Timeout::Silence => {
                                let _ = socket.read(&mut [0_u8; 1]).await;
                                break;
                            }
                            Timeout::SilentBody => {
                                let headers = "HTTP/1.1 200 OK\r\ncontent-length: 99\r\n\r\n{";
                                let _ = socket.write_all(headers.as_bytes()).await;
                                let _ = socket.read(&mut [0_u8; 1]).await;
                                break;
                            }
                        };
                        let answer = format!(
                            "HTTP/1.1 {status}\r\ncontent-length: {}\r\n\r\n{body}",
                            body.len()
                        );
                        if socket.write_all(answer.as_bytes()).await.is_err() {
                            break;
                        }
                        continue;
                    }
                    let response =
                        serde_json::from_str::<Value>(&body).map_or(Value::Null, |request| {
                            match request {
                                Value::Array(calls) => Value::Array(
                                    calls.iter().map(|call| node.respond(call)).collect(),
                                ),
                                single => node.respond(&single),
                            }
                        });
                    let payload = response.to_string();
                    let http = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
                         content-length: {}\r\n\r\n{payload}",
                        payload.len()
                    );
                    if socket.write_all(http.as_bytes()).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    Ok(TestEndpoint {
        provider: ChainProvider::with_config("test-chain", "rpc", "rpc", &endpoint, None, config)?,
        endpoint,
        counts,
    })
}

pub(crate) async fn read_request_body(socket: &mut tokio::net::TcpStream) -> Option<String> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let headers_end = find_headers_end(&buffer);
        if let Some(headers_end) = headers_end {
            let length = content_length(&buffer[..headers_end])?;
            if buffer.len() >= headers_end + length {
                return String::from_utf8(buffer[headers_end..headers_end + length].to_vec()).ok();
            }
        }
        let read = socket.read(&mut chunk).await.ok()?;
        if read == 0 {
            return None;
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
}

fn find_headers_end(buffer: &[u8]) -> Option<usize> {
    buffer
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .map(|index| index + 4)
}

fn content_length(headers: &[u8]) -> Option<usize> {
    for line in String::from_utf8_lossy(headers).lines() {
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            return value.trim().parse().ok();
        }
    }
    None
}

/// The lowercased string entries of one filter position; empty when the position is absent.
fn filter_entries(filter: &Value, pointer: &str) -> Vec<String> {
    filter
        .pointer(pointer)
        .and_then(Value::as_array)
        .map(|values| {
            values
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_ascii_lowercase)
                .collect()
        })
        .unwrap_or_default()
}

fn parse_quantity(value: &str) -> Option<i64> {
    i64::from_str_radix(value.strip_prefix("0x")?, 16).ok()
}

pub(crate) fn hash_of(label: &str, number: i64) -> String {
    let tag = label.bytes().map(u64::from).sum::<u64>();
    format!("0x{tag:032x}{number:032x}")
}

fn decode_hex(value: &str) -> Vec<u8> {
    hex::decode(value).expect("test fixture hex")
}
