use anyhow::{Result, bail};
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
        match self.block_receipt_logs(number).await {
            Ok(mut logs) => {
                logs.retain(|log| matches(part, log));
                Ok(logs)
            }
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

    async fn block_receipt_logs(&self, number: i64) -> Result<Vec<Log>> {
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
        let mut logs = Vec::new();
        for receipt in &receipts {
            logs.extend(Receipt::logs_from_value(receipt)?);
        }
        if let Some(log) = logs.iter().find(|log| log.block_number != number) {
            bail!(
                "provider returned a log of block {} for the receipts of block {number}",
                log.block_number
            );
        }
        Ok(logs)
    }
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
