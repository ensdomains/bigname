use std::{collections::BTreeSet, fmt};

use alloy_primitives::Bloom;
use anyhow::{Context, Result, bail};
use serde_json::Value;
use tracing::warn;

use super::{
    JsonRpcProvider,
    chain_check::chain_mismatch_in,
    log_filter_split::FilterPart,
    redacted_text,
    request::retryable,
    types::{Log, Receipt, block_number_parameter},
};

/// Marks a transient error that is left when a log lookup has come down to one block.
#[derive(Clone, Copy, Debug)]
pub(crate) struct BlockLogsUnread(pub(crate) i64);

impl fmt::Display for BlockLogsUnread {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "the logs of block {} could not be read", self.0)
    }
}

impl BlockLogsUnread {
    pub(super) fn mark(number: i64, error: anyhow::Error) -> anyhow::Error {
        if retryable(&error) {
            error.context(Self(number))
        } else {
            error
        }
    }
}

impl JsonRpcProvider {
    /// The logs `part` matches in one block, read from the block's receipts because the provider
    /// answered `refusal` to the smallest range there is.
    ///
    /// When the receipts cannot be had either, `refusal` is the error that remains, unless
    /// asking for them again can help.
    pub(super) async fn logs_from_block_receipts(
        &self,
        number: i64,
        part: FilterPart<'_>,
        refusal: anyhow::Error,
    ) -> Result<Vec<Log>> {
        warn!(
            component = "ingest_provider",
            block = number,
            error = %redacted_text(&refusal, self.endpoint.as_str()),
            "provider refused the logs of one block; reading its receipts"
        );
        match self.block_receipt_logs(number, part).await {
            Ok(logs) => Ok(logs),
            Err(error) if retryable(&error) || chain_mismatch_in(&error).is_some() => Err(error),
            Err(error) => {
                warn!(
                    component = "ingest_provider",
                    block = number,
                    error = %redacted_text(&error, self.endpoint.as_str()),
                    "the receipts of the refused block could not be read"
                );
                Err(refusal)
            }
        }
    }

    async fn block_receipt_logs(&self, number: i64, part: FilterPart<'_>) -> Result<Vec<Log>> {
        let block = block_number_parameter(number)?;
        let Some(Value::Array(receipts)) = self
            .request("eth_getBlockReceipts", vec![block.clone()])
            .await?
        else {
            bail!("provider returned no receipts for block {number}");
        };
        let header = self
            .request("eth_getBlockByNumber", vec![block, Value::Bool(false)])
            .await?
            .with_context(|| {
                format!("provider block disappeared during range log lookup: {number}")
            })?;
        matching_logs(number, part, &header, &receipts)
            .with_context(|| format!("the receipts of block {number} cannot be used"))
    }
}

/// The logs `part` matches in a block that the provider has just refused for matching too many.
///
/// The caller recognises a block that replaced the one it resolved by the hash its logs name. When
/// none matches, there is no hash to look at, so that is refused.
pub(super) fn matching_logs(
    number: i64,
    part: FilterPart<'_>,
    header: &Value,
    receipts: &[Value],
) -> Result<Vec<Log>> {
    let mut logs = every_log(number, header, receipts)?;
    logs.retain(|log| matches(part, log));
    if logs.is_empty() {
        bail!("no log of the block matches the query");
    }
    Ok(logs)
}

/// The logs of a block, once `header` shows that `receipts` holds all of them: one receipt for each
/// transaction, logs of its own numbered on from the ones before, and the blooms of the receipts and
/// of the header.
///
/// Nothing else would notice a log that is missing, since the transactions to fetch come from the
/// logs that are found.
fn every_log(number: i64, header: &Value, receipts: &[Value]) -> Result<Vec<Log>> {
    let block_hash = hash_in(header, "hash")?;
    let mut missing = header
        .get("transactions")
        .and_then(Value::as_array)
        .context("the header lists no transactions")?
        .iter()
        .map(|transaction| {
            let hash = transaction.as_str().map(str::to_ascii_lowercase);
            hash.context("the header lists a transaction without its hash")
        })
        .collect::<Result<BTreeSet<_>>>()?;
    for receipt in receipts {
        if hash_in(receipt, "blockHash")? != block_hash {
            bail!("provider block hashes changed during range log lookup");
        }
        let transaction = hash_in(receipt, "transactionHash")?;
        if !missing.remove(&transaction) {
            bail!("transaction {transaction} has two receipts or is not in the block");
        }
    }
    if !missing.is_empty() {
        bail!("{} transactions have no receipt", missing.len());
    }

    let mut logs = Vec::new();
    let mut block_bloom = Bloom::ZERO;
    for receipt in receipts {
        let transaction = hash_in(receipt, "transactionHash")?;
        if !receipt.get("logs").is_some_and(Value::is_array) {
            bail!("the receipt of transaction {transaction} has no logs");
        }
        let mut bloom = Bloom::ZERO;
        for log in Receipt::logs_from_value(receipt)? {
            if log.transaction_hash != transaction
                || log.block_hash != block_hash
                || log.block_number != number
            {
                bail!("the receipt of transaction {transaction} holds a log from elsewhere");
            }
            if usize::try_from(log.log_index).ok() != Some(logs.len()) {
                bail!("log {} does not follow the one before it", log.log_index);
            }
            let topics = log.topics.iter().map(|topic| topic.parse());
            bloom.accrue_raw_log(
                log.address.parse()?,
                &topics.collect::<Result<Vec<_>, _>>()?,
            );
            logs.push(log);
        }
        if hash_in(receipt, "logsBloom")?.parse::<Bloom>()? != bloom {
            bail!("the logs of transaction {transaction} do not give its receipt's bloom");
        }
        block_bloom |= bloom;
    }
    if hash_in(header, "logsBloom")?.parse::<Bloom>()? != block_bloom {
        bail!("the logs do not give the header's bloom");
    }
    Ok(logs)
}

/// A hash or bloom a header or a receipt holds in `field`, in lower case.
fn hash_in(value: &Value, field: &str) -> Result<String> {
    value
        .get(field)
        .and_then(Value::as_str)
        .map(str::to_ascii_lowercase)
        .with_context(|| format!("provider returned no {field}"))
}

/// `eth_getLogs` semantics: an empty position matches any value.
fn matches(part: FilterPart<'_>, log: &Log) -> bool {
    let admits = |entries: &[String], value: Option<&String>| {
        entries.is_empty()
            || value.is_some_and(|value| {
                entries
                    .iter()
                    .any(|entry| entry.eq_ignore_ascii_case(value))
            })
    };
    admits(part.addresses, Some(&log.address))
        && admits(part.topic0s, log.topics.first())
        && admits(part.topic1s, log.topics.get(1))
}
