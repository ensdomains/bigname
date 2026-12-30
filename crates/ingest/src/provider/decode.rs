use std::str::FromStr;

use alloy_primitives::{Address, B256, Bytes, U256};
use anyhow::{Context, Result, bail};
use serde::Deserialize;
use serde_json::Value;

use super::types::{Block, BlockBundle, Log, Receipt, Transaction};

impl Block {
    pub(super) fn from_value(value: Value) -> Result<Self> {
        Self::from_rpc(decode_value(value, "block")?)
    }

    fn from_rpc(block: RpcBlock) -> Result<Self> {
        Ok(Self {
            hash: hash_hex(block.hash),
            parent_hash: (block.parent_hash != B256::ZERO).then(|| hash_hex(block.parent_hash)),
            number: u256_i64(block.number, "block number")?,
            timestamp_unix_secs: u256_i64(block.timestamp, "block timestamp")?,
            logs_bloom: block.logs_bloom.map(|bytes| bytes.to_vec()),
            transactions_root: block.transactions_root.map(|value| normalize_hash(&value)),
            receipts_root: block.receipts_root.map(|value| normalize_hash(&value)),
            state_root: block.state_root.map(|value| normalize_hash(&value)),
        })
    }
}

impl BlockBundle {
    pub(super) fn from_value(value: Value) -> Result<Self> {
        let mut block = decode_value::<RpcBlock>(value, "block")?;
        let transactions = block
            .transactions
            .take()
            .context("missing transactions in JSON-RPC block result")?
            .into_iter()
            .map(|transaction| match transaction {
                RpcBlockTransaction::Full(transaction) => Transaction::from_rpc(*transaction),
                RpcBlockTransaction::Hash(hash) => {
                    bail!("expected full transaction object, got {hash}")
                }
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            block: Block::from_rpc(block)?,
            transactions,
            logs: Vec::new(),
            receipts: Vec::new(),
        })
    }
}

impl Transaction {
    pub(super) fn from_value(value: &Value) -> Result<Self> {
        Self::from_rpc(decode_ref::<RpcTransaction>(value, "transaction")?)
    }

    fn from_rpc(transaction: RpcTransaction) -> Result<Self> {
        Ok(Self {
            hash: hash_hex(transaction.hash),
            block_hash: hash_hex(transaction.block_hash),
            block_number: u256_i64(transaction.block_number, "transaction block number")?,
            index: u256_i64(transaction.transaction_index, "transaction index")?,
            from: address_hex(transaction.from),
            to: transaction.to.map(address_hex),
            input: transaction.input.to_vec(),
            value: transaction.value.to_string(),
        })
    }
}

impl Receipt {
    pub(super) fn from_value(value: &Value) -> Result<Self> {
        let receipt = decode_ref::<RpcReceipt>(value, "receipt")?;
        Ok(Self {
            transaction_hash: hash_hex(receipt.transaction_hash),
            block_hash: hash_hex(receipt.block_hash),
            block_number: u256_i64(receipt.block_number, "receipt block number")?,
            transaction_index: u256_i64(receipt.transaction_index, "receipt transaction index")?,
            contract_address: receipt.contract_address.map(address_hex),
            status: receipt.status.map(|status| !status.is_zero()),
            cumulative_gas_used: receipt.cumulative_gas_used.map(|value| value.to_string()),
            gas_used: receipt.gas_used.map(|value| value.to_string()),
            logs_bloom: receipt.logs_bloom.map(|bytes| bytes.to_vec()),
        })
    }

    /// Decodes the receipt's own log list, as the receipt reports it.
    ///
    /// The logs are left unpinned here: the per-transaction fetch path pins each of them
    /// against the block the window already resolved, which is a stronger check than
    /// trusting the enclosing envelope.
    pub(super) fn logs_from_value(value: &Value) -> Result<Vec<Log>> {
        decode_ref::<RpcReceiptLogs>(value, "receipt logs")?
            .logs
            .iter()
            .map(Log::from_unpinned_value)
            .collect()
    }

    /// Whether the raw receipt carried a non-null `status` field.
    pub(super) fn reported_status(value: &Value) -> bool {
        value.get("status").is_some_and(|status| !status.is_null())
    }
}

impl Log {
    pub(super) fn from_unpinned_value(value: &Value) -> Result<Self> {
        let log = decode_ref::<RpcLog>(value, "log")?;
        Ok(Self {
            block_hash: hash_hex(log.block_hash),
            block_number: u256_i64(log.block_number, "log block number")?,
            transaction_hash: hash_hex(log.transaction_hash),
            transaction_index: u256_i64(log.transaction_index, "log transaction index")?,
            log_index: u256_i64(log.log_index, "log index")?,
            address: address_hex(log.address),
            topics: log.topics.into_iter().map(hash_hex).collect(),
            data: log.data.to_vec(),
        })
    }

    /// Decodes a log the caller already pinned to one block by hash.
    ///
    /// The bundle path asks the provider for exactly one block's logs, so a log from
    /// anywhere else is a corrupt answer, not a race.
    pub(super) fn from_block_hash_value(
        value: &Value,
        expected_hash: &str,
        expected_number: i64,
    ) -> Result<Self> {
        let log = Self::from_unpinned_value(value)?;
        if log.block_hash != expected_hash || log.block_number != expected_number {
            bail!(
                "provider returned log outside blockHash-pinned block \
                 {expected_number} {expected_hash}"
            );
        }
        Ok(log)
    }
}

pub(super) fn normalize_hash(value: &str) -> String {
    value.to_ascii_lowercase()
}

pub(super) fn hash_hex_from_str(value: &str, label: &str) -> Result<String> {
    let value = normalize_hash(value);
    B256::from_str(&value)
        .with_context(|| format!("failed to parse {label} {value}"))
        .map(hash_hex)
}

pub(super) fn address_hex_from_str(value: &str) -> Result<String> {
    Address::from_str(&value.to_ascii_lowercase())
        .with_context(|| format!("failed to parse address {value}"))
        .map(address_hex)
}

pub(super) fn hash_hex(value: B256) -> String {
    format!("{value}")
}

pub(super) fn address_hex(value: Address) -> String {
    format!("{value:#x}")
}

fn u256_i64(value: U256, label: &str) -> Result<i64> {
    let value = u64::try_from(value).with_context(|| format!("{label} exceeds u64"))?;
    i64::try_from(value).with_context(|| format!("{label} exceeds i64"))
}

fn decode_value<T: for<'de> Deserialize<'de>>(value: Value, label: &str) -> Result<T> {
    serde_json::from_value(value).with_context(|| format!("failed to decode {label} JSON"))
}

fn decode_ref<T: for<'de> Deserialize<'de>>(value: &Value, label: &str) -> Result<T> {
    decode_value(value.clone(), label)
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RpcBlock {
    hash: B256,
    parent_hash: B256,
    number: U256,
    timestamp: U256,
    #[serde(default)]
    logs_bloom: Option<Bytes>,
    #[serde(default)]
    transactions_root: Option<String>,
    #[serde(default)]
    receipts_root: Option<String>,
    #[serde(default)]
    state_root: Option<String>,
    #[serde(default)]
    transactions: Option<Vec<RpcBlockTransaction>>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum RpcBlockTransaction {
    Hash(B256),
    Full(Box<RpcTransaction>),
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RpcTransaction {
    hash: B256,
    block_hash: B256,
    block_number: U256,
    transaction_index: U256,
    from: Address,
    to: Option<Address>,
    #[serde(default)]
    input: Bytes,
    #[serde(default)]
    value: U256,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RpcReceipt {
    transaction_hash: B256,
    block_hash: B256,
    block_number: U256,
    transaction_index: U256,
    #[serde(default)]
    contract_address: Option<Address>,
    #[serde(default)]
    status: Option<U256>,
    #[serde(default)]
    cumulative_gas_used: Option<U256>,
    #[serde(default)]
    gas_used: Option<U256>,
    #[serde(default)]
    logs_bloom: Option<Bytes>,
}

#[derive(Debug, Deserialize)]
struct RpcReceiptLogs {
    #[serde(default)]
    logs: Vec<Value>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RpcLog {
    block_hash: B256,
    block_number: U256,
    transaction_hash: B256,
    transaction_index: U256,
    log_index: U256,
    address: Address,
    topics: Vec<B256>,
    data: Bytes,
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::{ErrorKind, provider::provider_error};

    #[test]
    fn a_block_hash_pinned_log_from_elsewhere_is_a_data_integrity_fault() {
        let expected_hash = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let value = json!({
            "blockHash": "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "blockNumber": "0xa",
            "transactionHash":
                "0xcccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
            "transactionIndex": "0x0",
            "logIndex": "0x0",
            "address": "0xdddddddddddddddddddddddddddddddddddddddd",
            "topics": [],
            "data": "0x"
        });

        let block_hash_error = Log::from_block_hash_value(&value, expected_hash, 10)
            .expect_err("blockHash-pinned mismatch must fail");
        assert!(
            block_hash_error
                .to_string()
                .contains("outside blockHash-pinned block")
        );
        assert_eq!(
            provider_error("blockHash log lookup failed", block_hash_error).kind(),
            ErrorKind::DataIntegrity
        );
    }

    fn block(hash: &str, parent_hash: &str) -> Result<Block> {
        Block::from_value(json!({
            "hash": hash,
            "parentHash": parent_hash,
            "number": "0xa",
            "timestamp": "0x1"
        }))
    }

    #[test]
    fn a_block_without_a_valid_hash_or_parent_hash_is_a_data_integrity_fault() {
        let valid = B256::repeat_byte(0xab).to_string();
        for malformed in ["", "0x", "0x12", "latest"] {
            for (hash, parent_hash) in [(malformed, valid.as_str()), (&valid, malformed)] {
                let error = block(hash, parent_hash).expect_err("a malformed hash must fail");
                assert_eq!(error.to_string(), "failed to decode block JSON");
                assert_eq!(
                    provider_error("block lookup failed", error).kind(),
                    ErrorKind::DataIntegrity
                );
            }
        }
    }

    /// A child names its parent by hash, so one spelling of a hash has to come out the same in
    /// both fields.
    #[test]
    fn a_hash_and_a_parent_hash_are_stored_alike_however_the_provider_spells_them() -> Result<()> {
        let stored = B256::repeat_byte(0xab).to_string();
        let digits = "ab".repeat(32);
        for spelled in [
            format!("0x{digits}"),
            digits.clone(),
            digits.to_ascii_uppercase(),
        ] {
            let block = block(&spelled, &spelled)?;
            assert_eq!(block.hash, stored, "{spelled}");
            assert_eq!(block.parent_hash, Some(stored.clone()), "{spelled}");
        }
        let first = block(&digits, &B256::ZERO.to_string())?;
        assert_eq!(first.parent_hash, None, "the first block has no parent");
        Ok(())
    }

    #[test]
    fn unpinned_log_decode_preserves_its_reported_position() -> Result<()> {
        let value = json!({
            "blockHash": "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "blockNumber": "0xa",
            "transactionHash":
                "0xcccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
            "transactionIndex": "0x1",
            "logIndex": "0x2",
            "address": "0xdddddddddddddddddddddddddddddddddddddddd",
            "topics": [],
            "data": "0x12"
        });

        let log = Log::from_unpinned_value(&value)?;
        assert_eq!(log.block_number, 10);
        assert_eq!(log.transaction_index, 1);
        assert_eq!(log.log_index, 2);
        assert_eq!(log.data, vec![0x12]);
        Ok(())
    }
}
