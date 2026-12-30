use std::collections::{BTreeMap, VecDeque};

use anyhow::{Context, Result, bail};
use futures_util::{StreamExt, TryStreamExt, stream};
use serde_json::{Value, json};
use tracing::warn;

use super::{
    JsonRpcProvider, RpcCountKind,
    block_receipt_logs::BlockLogsUnread,
    decode::normalize_hash,
    log_filter_split::{FilterPart, merge_split_logs, split_filter},
    redacted_text,
    request::{BatchCall, FILTER_POSITION_CAP, answer_timed_out, backoff},
    types::{
        Block, BlockBundle, BlockTag, HeadSnapshot, Log, OmittedBlock, Receipt, ResolvedBlock,
        Transaction, TransactionPayload, block_number_parameter, hash_log_filter, range_log_filter,
    },
};

const MAX_RECEIPT_FALLBACK: usize = 256;
const NULL_REREQUESTS: usize = 3;
/// Methods whose `null` answers count as provider null results.
const NULL_COUNTED_METHODS: [&str; 2] = ["eth_getTransactionReceipt", "eth_getTransactionByHash"];

impl JsonRpcProvider {
    pub async fn heads(&self) -> Result<HeadSnapshot> {
        let latest = self
            .block_for_tag(BlockTag::Latest, false)
            .await?
            .context("provider did not return a latest block")?;
        let safe = self.optional_checkpoint(BlockTag::Safe).await?;
        let finalized = self.optional_checkpoint(BlockTag::Finalized).await?;
        Ok(HeadSnapshot {
            latest,
            safe,
            finalized,
        })
    }

    async fn optional_checkpoint(&self, tag: BlockTag) -> Result<Option<Block>> {
        match self.block_for_tag(tag, false).await {
            Ok(block) => Ok(block),
            Err(error) if unsupported_checkpoint_tag(&error) => Ok(None),
            Err(error) => Err(error),
        }
    }

    async fn block_for_tag(&self, tag: BlockTag, transactions: bool) -> Result<Option<Block>> {
        self.request(
            "eth_getBlockByNumber",
            vec![tag.json_rpc_parameter()?, Value::Bool(transactions)],
        )
        .await?
        .map(Block::from_value)
        .transpose()
    }

    /// Runs calls at the configured batch width and parallelism, preserving call order.
    ///
    /// Each chunk counts its receipt and transaction `null` answers as it completes, so a
    /// sibling chunk's failure cannot discard them.
    async fn parallel_batches(&self, calls: Vec<BatchCall>) -> Result<Vec<Option<Value>>> {
        let chunks = calls
            .chunks(self.config.rpc_batch_size())
            .map(<[BatchCall]>::to_vec)
            .collect::<Vec<_>>();
        let results = stream::iter(chunks.into_iter().map(|chunk| async move {
            let methods = chunk.iter().map(|call| call.method).collect::<Vec<_>>();
            let values = self.batch(chunk).await?;
            self.counters.add(
                RpcCountKind::NullResults,
                methods
                    .into_iter()
                    .zip(&values)
                    .filter(|(method, value)| {
                        value.is_none() && NULL_COUNTED_METHODS.contains(method)
                    })
                    .map(|(method, _)| method),
            );
            Ok::<_, anyhow::Error>(values)
        }))
        .buffered(self.config.rpc_max_in_flight())
        .try_collect::<Vec<_>>()
        .await?;
        Ok(results.into_iter().flatten().collect())
    }

    pub async fn resolve(&self, numbers: &[i64]) -> Result<Vec<ResolvedBlock>> {
        let calls = numbers
            .iter()
            .map(|number| {
                Ok(BatchCall {
                    method: "eth_getBlockByNumber",
                    params: vec![block_number_parameter(*number)?, Value::Bool(false)],
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let mut resolved = Vec::with_capacity(numbers.len());
        for (number, value) in numbers.iter().zip(self.parallel_batches(calls).await?) {
            let block = value
                .ok_or_else(|| OmittedBlock(*number).into())
                .and_then(Block::from_value)?;
            if block.number != *number {
                bail!(
                    "provider returned block {} for requested {number}",
                    block.number
                );
            }
            resolved.push(ResolvedBlock {
                number: *number,
                hash: block.hash,
            });
        }
        Ok(resolved)
    }

    /// Rechecks every resolved block while loading its header after the range log queries.
    /// Reading by number detects reorgs even when the replacement returned no watched logs.
    pub async fn headers(&self, resolved: &[ResolvedBlock]) -> Result<Vec<Block>> {
        let calls = resolved
            .iter()
            .map(|block| {
                Ok(BatchCall {
                    method: "eth_getBlockByNumber",
                    params: vec![block_number_parameter(block.number)?, Value::Bool(false)],
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let mut headers = Vec::with_capacity(resolved.len());
        for (expected, value) in resolved.iter().zip(self.parallel_batches(calls).await?) {
            let block = value
                .with_context(|| {
                    format!(
                        "provider block disappeared during range log lookup: {}",
                        expected.number
                    )
                })
                .and_then(Block::from_value)?;
            if block.hash != normalize_hash(&expected.hash) {
                bail!("provider block hashes changed during range log lookup");
            }
            validate_block(expected, &block)?;
            headers.push(block);
        }
        Ok(headers)
    }

    /// Range log lookup over `from..=to` with no hash re-check of its own.
    ///
    /// Logs come back carrying the block hash the provider reported. The caller pins them
    /// against the hashes the window resolved and checks them again when loading [`Self::headers`].
    pub async fn range_logs(
        &self,
        from: i64,
        to: i64,
        addresses: &[String],
        topics: &[String],
        topic1s: &[String],
    ) -> Result<Vec<Log>> {
        self.range_log_entries(from, to, addresses, topics, topic1s)
            .await
    }

    /// Fetches the receipt and the transaction of every hash in `hashes`.
    ///
    /// Both methods go out as JSON-RPC batches with the provider's bounded parallelism;
    /// results keep the order of `hashes`. Hosted providers answer null for some receipts they
    /// hold when batches run concurrently, so null results are asked again on their own, up to
    /// [`NULL_REREQUESTS`] times. A result still null after that means the transaction left the
    /// chain between the range query and this fetch, which is transient.
    pub async fn transaction_payloads(&self, hashes: &[String]) -> Result<Vec<TransactionPayload>> {
        if hashes.is_empty() {
            return Ok(Vec::new());
        }
        let calls = hashes
            .iter()
            .map(|hash| BatchCall {
                method: "eth_getTransactionReceipt",
                params: vec![json!(hash)],
            })
            .chain(hashes.iter().map(|hash| BatchCall {
                method: "eth_getTransactionByHash",
                params: vec![json!(hash)],
            }))
            .collect::<Vec<_>>();
        let mut values = self.parallel_batches(calls.clone()).await?;
        self.rerequest_nulls(&calls, &mut values).await?;
        let (receipts, transactions) = values.split_at(hashes.len());
        hashes
            .iter()
            .zip(receipts)
            .zip(transactions)
            .map(|((hash, receipt), transaction)| {
                let receipt = receipt.as_ref().with_context(|| {
                    format!("provider omitted receipt for selected transaction {hash}")
                })?;
                let transaction = transaction.as_ref().with_context(|| {
                    format!("provider omitted transaction for selected log {hash}")
                })?;
                if transaction
                    .get("blockHash")
                    .is_none_or(serde_json::Value::is_null)
                {
                    bail!("provider returned a pending transaction for selected log {hash}");
                }
                Ok(TransactionPayload {
                    transaction: Transaction::from_value(transaction)?,
                    receipt: Receipt::from_value(receipt)?,
                    receipt_logs: Receipt::logs_from_value(receipt)?,
                    receipt_reported_status: Receipt::reported_status(receipt),
                })
            })
            .collect()
    }

    async fn rerequest_nulls(
        &self,
        calls: &[BatchCall],
        values: &mut [Option<Value>],
    ) -> Result<()> {
        for attempt in 0..=NULL_REREQUESTS {
            let nulls = (0..values.len())
                .filter(|index| values[*index].is_none())
                .collect::<Vec<_>>();
            if nulls.is_empty() || attempt == NULL_REREQUESTS {
                break;
            }
            backoff(attempt).await;
            let retried = self
                .parallel_batches(nulls.iter().map(|index| calls[*index].clone()).collect())
                .await?;
            for (index, value) in nulls.into_iter().zip(retried) {
                values[index] = value;
            }
        }
        Ok(())
    }

    pub(super) async fn verification_logs(
        &self,
        from_block: i64,
        to_block: i64,
        addresses: &[String],
        topics: &[String],
        topic1s: &[String],
    ) -> Result<Vec<Log>> {
        let logs = self
            .range_log_entries(from_block, to_block, addresses, topics, topic1s)
            .await?;
        if let Some(log) = logs
            .iter()
            .find(|log| !(from_block..=to_block).contains(&log.block_number))
        {
            bail!(
                "provider returned verification log at block {} outside \
                 {from_block}..={to_block}",
                log.block_number
            );
        }
        Ok(logs)
    }

    /// Range log lookup with every filter position split at the configured limit.
    ///
    /// Split queries run one after another, and each narrows its own block range on a
    /// `range_too_large` refusal or a timeout. A failure in any of them fails the whole lookup.
    async fn range_log_entries(
        &self,
        from_block: i64,
        to_block: i64,
        addresses: &[String],
        topics: &[String],
        topic1s: &[String],
    ) -> Result<Vec<Log>> {
        if from_block > to_block || topics.is_empty() {
            return Ok(Vec::new());
        }
        let limit = self.config.rpc_log_filter_position_limit();
        let mut answers = Vec::new();
        for part in split_filter(addresses, topics, topic1s, limit) {
            answers.push(self.range_part_logs(from_block, to_block, part).await?);
        }
        match <[Vec<Log>; 1]>::try_from(answers) {
            Ok([logs]) => Ok(logs),
            Err(answers) => merge_split_logs(answers),
        }
    }

    async fn range_part_logs(
        &self,
        from_block: i64,
        to_block: i64,
        part: FilterPart<'_>,
    ) -> Result<Vec<Log>> {
        let mut queue = VecDeque::from([(from_block, to_block)]);
        // Lowered by a timeout, so that no later range waits for one at the same width.
        let mut widest = i64::MAX;
        let mut logs = Vec::new();
        while let Some((first, last)) = queue.pop_front() {
            let middle = first + (last - first) / 2;
            if last - first >= widest {
                queue.push_front((middle + 1, last));
                queue.push_front((first, middle));
                continue;
            }
            let filter = range_log_filter(first, last, part.addresses, part.topic0s, part.topic1s)?;
            match self.request_range_logs(filter, first < last).await {
                Ok(Some(Value::Array(values))) => {
                    for value in &values {
                        logs.push(Log::from_unpinned_value(value)?);
                    }
                }
                Ok(Some(_)) => bail!("provider returned a non-array log result"),
                Ok(None) => bail!("provider returned null logs for {first}..={last}"),
                Err(error) if first < last && answer_timed_out(&error) => {
                    warn!(
                        component = "ingest_provider",
                        from = first,
                        to = last,
                        error = %redacted_text(&error, self.endpoint.as_str()),
                        "range log query timed out; asking for narrower block ranges"
                    );
                    widest = middle - first + 1;
                    queue.push_front((first, last));
                }
                Err(error) if first < last && range_too_large(&error) => {
                    queue.push_front((middle + 1, last));
                    queue.push_front((first, middle));
                }
                Err(error) if too_many_results(&error) => {
                    let read = self.logs_from_block_receipts(first, part, error).await;
                    logs.extend(read.map_err(|error| BlockLogsUnread::mark(first, error))?);
                }
                Err(error) if first == last => return Err(BlockLogsUnread::mark(first, error)),
                Err(error) => return Err(error),
            }
        }
        Ok(logs)
    }

    pub async fn bundles(&self, resolved: &[ResolvedBlock]) -> Result<Vec<BlockBundle>> {
        let mut bundles = Vec::with_capacity(resolved.len());
        for expected in resolved {
            bundles.push(self.bundle(expected).await?);
        }
        Ok(bundles)
    }

    async fn bundle(&self, expected: &ResolvedBlock) -> Result<BlockBundle> {
        let value = self
            .request(
                "eth_getBlockByHash",
                vec![Value::String(expected.hash.clone()), Value::Bool(true)],
            )
            .await?
            .with_context(|| format!("provider omitted block {}", expected.hash))?;
        let mut bundle = BlockBundle::from_value(value)?;
        validate_block(expected, &bundle.block)?;
        validate_transactions(&bundle)?;
        bundle.logs = self.logs_for_block(&bundle.block).await?;
        bundle.receipts = self.receipts_for_block(&bundle).await?;
        Ok(bundle)
    }

    async fn logs_for_block(&self, block: &Block) -> Result<Vec<Log>> {
        let value = self
            .request("eth_getLogs", vec![hash_log_filter(&block.hash)?])
            .await?
            .context("provider returned null exact-block logs")?;
        value
            .as_array()
            .context("provider returned non-array exact-block logs")?
            .iter()
            .map(|value| Log::from_block_hash_value(value, &block.hash, block.number))
            .collect()
    }

    async fn receipts_for_block(&self, bundle: &BlockBundle) -> Result<Vec<Receipt>> {
        let scoped = self
            .request(
                "eth_getBlockReceipts",
                vec![Value::String(bundle.block.hash.clone())],
            )
            .await;
        let receipts = match scoped {
            Ok(Some(Value::Array(values))) => values
                .iter()
                .map(Receipt::from_value)
                .collect::<Result<Vec<_>>>()?,
            Ok(Some(_)) => bail!("provider returned non-array block receipts"),
            // A cut body can depend on the answer's size, so it falls back to the smaller
            // per-transaction lookups when there are few enough of them.
            Err(error)
                if super::request::retryable(&error)
                    && !(super::request::body_read_failed(&error)
                        && bundle.transactions.len() <= MAX_RECEIPT_FALLBACK) =>
            {
                return Err(error).context("block receipt lookup exhausted transient retries");
            }
            Ok(None) | Err(_) if bundle.transactions.len() <= MAX_RECEIPT_FALLBACK => {
                let calls = bundle
                    .transactions
                    .iter()
                    .map(|transaction| BatchCall {
                        method: "eth_getTransactionReceipt",
                        params: vec![json!(transaction.hash)],
                    })
                    .collect();
                self.parallel_batches(calls)
                    .await?
                    .into_iter()
                    .map(|value| {
                        value
                            .context("provider omitted transaction receipt")
                            .and_then(|value| Receipt::from_value(&value))
                    })
                    .collect::<Result<Vec<_>>>()?
            }
            Ok(None) | Err(_) => bail!(
                "refusing to fetch {} individual receipts for block {}",
                bundle.transactions.len(),
                bundle.block.hash
            ),
        };
        order_receipts(bundle, receipts)
    }
}

/// Pins range-query logs to the hashes the window resolved.
///
/// A log for a block outside the window, or for a hash that no longer matches, is the same
/// mid-fetch reorg race the by-hash lookup used to report, and stays retryable.
pub(super) fn pin_logs_to_resolved(resolved: &[ResolvedBlock], logs: Vec<Log>) -> Result<Vec<Log>> {
    let by_number = resolved
        .iter()
        .map(|block| (block.number, block.hash.as_str()))
        .collect::<BTreeMap<_, _>>();
    for log in &logs {
        let hash = by_number
            .get(&log.block_number)
            .with_context(|| format!("provider returned log for block {}", log.block_number))?;
        if log.block_hash != *hash {
            bail!(
                "provider returned log outside resolved block {} {hash}",
                log.block_number
            );
        }
    }
    Ok(logs)
}

fn validate_block(expected: &ResolvedBlock, block: &Block) -> Result<()> {
    if block.number != expected.number || block.hash != normalize_hash(&expected.hash) {
        bail!(
            "provider returned block {} {} for requested {} {}",
            block.number,
            block.hash,
            expected.number,
            expected.hash
        );
    }
    Ok(())
}

fn validate_transactions(bundle: &BlockBundle) -> Result<()> {
    if bundle.transactions.iter().any(|transaction| {
        transaction.block_hash != bundle.block.hash
            || transaction.block_number != bundle.block.number
    }) {
        bail!(
            "provider returned a transaction outside block {}",
            bundle.block.hash
        );
    }
    Ok(())
}

fn order_receipts(bundle: &BlockBundle, receipts: Vec<Receipt>) -> Result<Vec<Receipt>> {
    let mut by_hash = receipts
        .into_iter()
        .map(|receipt| (receipt.transaction_hash.clone(), receipt))
        .collect::<BTreeMap<_, _>>();
    let mut ordered = Vec::with_capacity(bundle.transactions.len());
    for transaction in &bundle.transactions {
        let receipt = by_hash
            .remove(&transaction.hash)
            .with_context(|| format!("provider omitted receipt {}", transaction.hash))?;
        if receipt.block_hash != bundle.block.hash
            || receipt.block_number != bundle.block.number
            || receipt.transaction_index != transaction.index
        {
            bail!(
                "provider returned mismatched receipt {}",
                receipt.transaction_hash
            );
        }
        ordered.push(receipt);
    }
    if !by_hash.is_empty() {
        bail!("provider returned extra block receipts");
    }
    Ok(ordered)
}

/// Whether the provider refused a log read for the logs it matches, which one block can exceed.
fn too_many_results(error: &anyhow::Error) -> bool {
    let error = format!("{error:#}").to_ascii_lowercase();
    [
        "query exceeds max results",
        "query returned more than",
        "response size exceeded",
        "result size exceeded",
        "more than 10000 results",
    ]
    .iter()
    .any(|needle| error.contains(needle))
}

/// Whether a narrower block range can help. `-32005` also stands for rate and filter limits, so for
/// one block it says nothing about its logs, and a filter stays as long in any range.
fn range_too_large(error: &anyhow::Error) -> bool {
    if too_many_results(error) {
        return true;
    }
    let error = format!("{error:#}").to_ascii_lowercase();
    if error.contains(FILTER_POSITION_CAP) {
        return false;
    }
    [
        "-32005",
        // dRPC: "-32602: query block range exceeds server limit, narrow your filter: 1000".
        "block range exceeds",
        "exceeds server limit",
        "narrow your filter",
        // "-32602: Logs request reads 99751 blocks without the log index, over the maximum of
        // 10000 per request."
        "without the log index",
    ]
    .iter()
    .any(|needle| error.contains(needle))
        // Some backends include the requested size between "block range" and "exceeds".
        || (error.contains("block range ")
            && error.contains(" exceeds the maximum of ")
            && error.contains(" blocks per logs request"))
}

fn unsupported_checkpoint_tag(error: &anyhow::Error) -> bool {
    let error = format!("{error:#}").to_ascii_lowercase();
    error.contains("json-rpc error for eth_getblockbynumber")
        && [
            "unsupported block tag",
            "unsupported block parameter",
            "unknown block tag",
            "unknown block parameter",
            "invalid block tag",
            "invalid block parameter",
        ]
        .iter()
        .any(|needle| error.contains(needle))
}

#[cfg(test)]
mod range_limit_tests {
    use super::range_too_large;

    #[test]
    fn hosted_block_range_limits_are_halved_not_terminal() {
        for message in [
            "provider returned JSON-RPC error for eth_getLogs: -32602: query block range exceeds server limit, narrow your filter: 1000",
            "provider returned JSON-RPC error for eth_getLogs: -32005: query returned more than 10000 results",
            "provider returned JSON-RPC error for eth_getLogs: -32602: Block range 131072 exceeds the maximum of 10000 blocks per logs request. Use a narrower fromBlock/toBlock range or increase Receipt.MaxBlockDepth.",
            "provider returned JSON-RPC error for eth_getLogs: -32602: Block range 8192 exceeds the maximum of 1000 blocks per logs request.",
            "provider returned JSON-RPC error for eth_getLogs: -32602: Logs request reads 99751 blocks without the log index, over the maximum of 10000 per request. Use a narrower fromBlock/toBlock range or increase Receipt.MaxBlockDepth.",
            "provider returned JSON-RPC error for eth_getLogs: -32602: Logs request reads 41414 blocks without the log index, over the maximum of 10000 per request. Use a narrower fromBlock/toBlock range or increase Receipt.MaxBlockDepth.",
            "provider returned JSON-RPC error for eth_getLogs: -32602: Logs request reads 49963 blocks without the log index, over the maximum of 10000 per request. Use a narrower fromBlock/toBlock range or increase Receipt.MaxBlockDepth.",
        ] {
            assert!(range_too_large(&anyhow::anyhow!(message)), "{message}");
        }
        for message in [
            "provider returned JSON-RPC error for eth_getLogs: -32602: invalid argument 0: hex string",
            "provider returned JSON-RPC error for eth_getLogs: -32602: Block range 10..1 is invalid",
            "provider returned JSON-RPC error for eth_getLogs: -32602: address count exceeds the maximum of 1000",
        ] {
            assert!(!range_too_large(&anyhow::anyhow!(message)), "{message}");
        }
    }

    #[test]
    fn filter_position_cap_is_not_a_block_range_refusal() {
        for message in [
            "provider returned JSON-RPC error for eth_getLogs: -32000: exceed max addresses or \
             topics per search position",
            "provider returned JSON-RPC error for eth_getLogs: -32602: query exceeds the maximum \
             of 1000 addresses or topics per search position",
        ] {
            assert!(!range_too_large(&anyhow::anyhow!(message)), "{message}");
        }
    }
}
