use std::{collections::BTreeSet, fmt};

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
        let answer = self
            .request(
                "eth_getBlockReceipts",
                vec![block_number_parameter(number)?],
            )
            .await?;
        // A node without the block's receipts can answer an empty list. A block with too many
        // logs has receipts.
        let Some(Value::Array(receipts)) = answer.filter(|answer| *answer != Value::Array(vec![]))
        else {
            bail!("provider returned no receipts for block {number}");
        };
        self.require_every_receipt(number, &receipts).await?;
        let mut logs = Vec::new();
        for receipt in &receipts {
            if !receipt.get("logs").is_some_and(Value::is_array) {
                bail!("provider returned a receipt without logs for block {number}");
            }
            logs.extend(Receipt::logs_from_value(receipt)?);
        }
        if let Some(log) = logs.iter().find(|log| log.block_number != number) {
            bail!(
                "provider returned a log of block {} for the receipts of block {number}",
                log.block_number
            );
        }
        logs.retain(|log| matches(part, log));
        // The provider has just refused this block for matching too many.
        if logs.is_empty() {
            bail!("the receipts of block {number} hold no log that the query matches");
        }
        Ok(logs)
    }

    /// Nothing else would notice a receipt that is left out, since the logs and the transactions
    /// to fetch both come from this list.
    async fn require_every_receipt(&self, number: i64, receipts: &[Value]) -> Result<()> {
        let params = vec![block_number_parameter(number)?, Value::Bool(false)];
        let block = self
            .request("eth_getBlockByNumber", params)
            .await?
            .with_context(|| {
                format!("provider block disappeared during range log lookup: {number}")
            })?;
        let block_hash = hash_in(&block, "hash")?;
        let mut missing = block
            .get("transactions")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_ascii_lowercase)
            .collect::<BTreeSet<_>>();
        for receipt in receipts {
            if hash_in(receipt, "blockHash")? != block_hash {
                bail!("provider block hashes changed during range log lookup");
            }
            let transaction = hash_in(receipt, "transactionHash")?;
            if !missing.remove(&transaction) {
                bail!(
                    "provider returned a receipt of block {number} twice, or for a transaction \
                     the block does not list: {transaction}"
                );
            }
        }
        if !missing.is_empty() {
            bail!(
                "provider left out the receipts of {} transactions of block {number}",
                missing.len()
            );
        }
        Ok(())
    }
}

/// The hash a block or a receipt names in `field`, in lower case.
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
