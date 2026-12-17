use crate::{
    IngestError, Result,
    engine::{BatchRequest, HeadMarkers, Marker, SourceDescriptor},
    provider::{Block, HeadSnapshot, ProviderKind, normalized_kind},
};

// Both Base sources deliberately include this block: the Coinbase bulk range
// ends here and RPC begins here, so warehouse lag cannot leave a gap. Stored
// rows use shared block-hash and log-position keys, making the overlap idempotent.
pub const BASE_COINBASE_SEAM_BLOCK: i64 = 48_428_000;

pub fn validate_request(request: &BatchRequest) -> Result<()> {
    if request.chain_id.trim().is_empty() || request.sources.is_empty() {
        return Err(IngestError::configuration(
            "ingest requires a chain and at least one source",
        ));
    }
    if request.chain_id == "ethereum-mainnet"
        && (request.sources.len() != 1
            || !matches!(
                normalized_kind(&request.sources[0].kind),
                ProviderKind::Rpc | ProviderKind::Reth
            ))
    {
        return Err(IngestError::configuration(
            "ethereum-mainnet ingest requires one RPC or local Reth DB source",
        ));
    }
    if request.chain_id == "base-mainnet" {
        let coinbase = request
            .sources
            .iter()
            .find(|source| normalized_kind(&source.kind) == ProviderKind::Coinbase);
        let rpc = request
            .sources
            .iter()
            .find(|source| normalized_kind(&source.kind) == ProviderKind::Rpc);
        if request.sources.len() != 2 || coinbase.is_none() || rpc.is_none() {
            return Err(IngestError::configuration(
                "base-mainnet ingest requires one Coinbase SQL source and one RPC source",
            ));
        }
        let coinbase = coinbase.expect("checked Coinbase source");
        let rpc = rpc.expect("checked RPC source");
        if coinbase.start_block > BASE_COINBASE_SEAM_BLOCK {
            return Err(IngestError::configuration(format!(
                "base-mainnet Coinbase SQL source must start at or before seam block \
                 {BASE_COINBASE_SEAM_BLOCK}"
            )));
        }
        if rpc.start_block != BASE_COINBASE_SEAM_BLOCK {
            return Err(IngestError::configuration(format!(
                "base-mainnet RPC source must start at seam block \
                 {BASE_COINBASE_SEAM_BLOCK}"
            )));
        }
    }
    if let Some((from, to)) = request.redo_range
        && (from < 0 || from > to)
    {
        return Err(IngestError::configuration("ingest redo range is invalid"));
    }
    if let Some((from, to)) = request.redo_range
        && let Some(resume) = &request.resume_current
        && (resume.number < from || resume.number > to)
    {
        return Err(IngestError::configuration(format!(
            "ingest redo resume marker {} is outside the redo range {from}..={to}",
            resume.number
        )));
    }
    Ok(())
}

/// Refuses a planned range that starts below the lowest block its source can serve.
///
/// A source reading below its own retention reports an empty window rather than an error,
/// which ingest would otherwise record as covered. `docs/chain-intake.md` § Download range
/// planning carries the rule and its upstream evidence.
pub fn enforce_source_floor(
    source_key: &str,
    from: i64,
    to: Option<i64>,
    floor: i64,
) -> Result<()> {
    if from >= floor {
        return Ok(());
    }
    let requested = to.map_or_else(|| format!("{from}..=head"), |to| format!("{from}..={to}"));
    Err(IngestError::configuration(format!(
        "source {source_key} keeps history from block {floor} only and cannot serve the planned \
         range {requested}: blocks {from}..={} are pruned there, and reading them would record \
         empty coverage instead of failing",
        floor.saturating_sub(1)
    )))
}

pub fn sort_sources(sources: &mut [SourceDescriptor]) {
    sources.sort_by_key(|source| match normalized_kind(&source.kind) {
        ProviderKind::Coinbase => 0,
        ProviderKind::Rpc => 1,
        ProviderKind::Reth => 2,
    });
}

pub fn primary_source(sources: &[SourceDescriptor]) -> Result<&SourceDescriptor> {
    sources
        .iter()
        .find(|source| normalized_kind(&source.kind) != ProviderKind::Coinbase)
        .ok_or_else(|| IngestError::configuration("ingest has no chain block provider"))
}

pub fn target_number(source: &SourceDescriptor, heads: &HeadSnapshot) -> i64 {
    if normalized_kind(&source.kind) == ProviderKind::Coinbase {
        BASE_COINBASE_SEAM_BLOCK
    } else {
        heads.latest.number
    }
}

/// The block a resumed redo starts at, or `None` when the marker's successor
/// overflows and nothing remains: the floor is checked against exactly what executes.
pub fn effective_redo_start(
    redo_from: i64,
    resume: Option<&Marker>,
    start_block: i64,
) -> Option<i64> {
    let resumed = match resume {
        Some(marker) => marker.number.checked_add(1)?,
        None => redo_from,
    };
    Some(redo_from.max(resumed).max(start_block))
}

pub fn redo_source_target(source: &SourceDescriptor, range_to: i64) -> i64 {
    if normalized_kind(&source.kind) == ProviderKind::Coinbase {
        range_to
            .min(BASE_COINBASE_SEAM_BLOCK)
            .max(source.start_block)
    } else {
        range_to.max(source.start_block)
    }
}

/// The message of the wait a first Sepolia batch makes while its source starts above the finalized
/// block, or `None` when it may run. Publishing the chain heads needs stored ancestry down to
/// the finalized block, so a first batch that starts above it would stop on a lineage gap that
/// no retry ends. A start of zero is never above the finalized block, so a source on the
/// required start never waits.
pub fn first_batch_finality_wait(
    chain_id: &str,
    source: &SourceDescriptor,
    stored_nothing: bool,
    finalized: i64,
) -> Option<String> {
    (chain_id == "ethereum-sepolia" && stored_nothing && source.start_block > finalized).then(
        || {
            format!(
                "source {} starts at block {}, above the finalized block {finalized}: the first \
             batch waits for finality to reach the start and stores nothing until then",
                source.key, source.start_block
            )
        },
    )
}

pub fn publishable_heads(current: &Marker, snapshot: &HeadSnapshot) -> HeadMarkers {
    let safe = snapshot
        .safe
        .as_ref()
        .map(|block| bounded_checkpoint(current, block));
    let finalized = safe.as_ref().and_then(|_| {
        snapshot
            .finalized
            .as_ref()
            .map(|block| bounded_checkpoint(current, block))
    });
    HeadMarkers {
        latest: current.clone(),
        safe,
        finalized,
    }
}

fn bounded_checkpoint(current: &Marker, checkpoint: &Block) -> Marker {
    if checkpoint.number <= current.number {
        marker_from_block(checkpoint)
    } else {
        current.clone()
    }
}

fn marker_from_block(block: &Block) -> Marker {
    Marker {
        number: block.number,
        hash: block.hash.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(chain_id: &str, sources: Vec<SourceDescriptor>) -> BatchRequest {
        BatchRequest {
            chain_id: chain_id.to_owned(),
            sources,
            cursors: Vec::new(),
            redo_range: None,
            resume_current: None,
        }
    }

    fn source(kind: &str, start_block: i64) -> SourceDescriptor {
        SourceDescriptor {
            key: kind.to_owned(),
            kind: kind.to_owned(),
            start_block,
            endpoint: "test".to_owned(),
            recorded_genesis: None,
        }
    }

    #[test]
    fn a_first_sepolia_batch_waits_while_its_start_is_above_the_finalized_block() {
        let wait = |chain: &str, start, stored_nothing, finalized| {
            first_batch_finality_wait(chain, &source("drpc", start), stored_nothing, finalized)
        };
        let message = wait("ethereum-sepolia", 100, true, 99).expect("start 100, finalized 99");
        assert!(message.contains("starts at block 100"), "{message}");
        assert!(message.contains("finalized block 99"), "{message}");
        assert_eq!(wait("ethereum-sepolia", 100, true, 100), None);
        assert_eq!(wait("ethereum-sepolia", 100, true, 101), None);
        assert_eq!(wait("ethereum-sepolia", 0, true, 0), None);
        assert_eq!(wait("ethereum-sepolia", 100, false, 99), None);
        assert_eq!(wait("ethereum-mainnet", 100, true, 99), None);
    }

    #[test]
    fn production_chain_source_contracts_are_exact() {
        assert!(
            validate_request(&request("ethereum-mainnet", vec![source("reth-db", 0)],)).is_ok()
        );
        assert!(validate_request(&request("ethereum-mainnet", vec![source("rpc", 0)])).is_ok());
        assert!(validate_request(&request("ethereum-mainnet", vec![source("drpc", 0)])).is_ok());
        assert!(
            validate_request(&request(
                "ethereum-mainnet",
                vec![source("coinbase-sql", 0)]
            ))
            .is_err()
        );
        assert!(
            validate_request(&request(
                "ethereum-mainnet",
                vec![source("rpc", 0), source("reth-db", 0)]
            ))
            .is_err()
        );
        assert!(
            validate_request(&request(
                "base-mainnet",
                vec![
                    source("coinbase-sql", BASE_COINBASE_SEAM_BLOCK - 1),
                    source("rpc", BASE_COINBASE_SEAM_BLOCK),
                ],
            ))
            .is_ok()
        );
        assert!(
            validate_request(&request(
                "base-mainnet",
                vec![
                    source("coinbase-sql", BASE_COINBASE_SEAM_BLOCK - 1),
                    source("rpc", BASE_COINBASE_SEAM_BLOCK + 1),
                ],
            ))
            .is_err()
        );
    }

    #[test]
    fn a_resume_marker_outside_the_redo_range_is_refused() {
        let mut batch = request("ethereum-mainnet", vec![source("reth-db", 0)]);
        batch.redo_range = Some((100, 200));
        for outside in [99, 201] {
            batch.resume_current = Some(Marker {
                number: outside,
                hash: "stale".to_owned(),
            });
            let error = validate_request(&batch)
                .expect_err("a marker outside the redo range must be refused");
            assert_eq!(error.kind(), crate::ErrorKind::Configuration);
            let message = error.to_string();
            for expected in [outside.to_string(), "100..=200".to_owned()] {
                assert!(
                    message.contains(&expected),
                    "{message} must name {expected}"
                );
            }
        }
        for edge in [100, 200] {
            batch.resume_current = Some(Marker {
                number: edge,
                hash: "durable".to_owned(),
            });
            assert!(
                validate_request(&batch).is_ok(),
                "a marker at {edge} lies inside 100..=200"
            );
        }
    }

    #[test]
    fn a_range_starting_below_the_source_floor_is_refused_by_name_and_number() {
        let error = enforce_source_floor("ethereum-reth", 3_327_417, Some(25_678_800), 15_500_000)
            .expect_err("a plan below the node's earliest available block must be refused");

        assert_eq!(error.kind(), crate::ErrorKind::Configuration);
        let message = error.to_string();
        for expected in [
            "ethereum-reth",
            "15500000",
            "3327417..=25678800",
            "3327417..=15499999",
        ] {
            assert!(message.contains(expected), "{message} must name {expected}");
        }
    }

    #[test]
    fn ranges_at_or_above_the_source_floor_are_planned_normally() {
        assert!(enforce_source_floor("ethereum-reth", 15_500_000, None, 15_500_000).is_ok());
        assert!(enforce_source_floor("ethereum-reth", 15_500_001, None, 15_500_000).is_ok());
    }

    #[test]
    fn a_normal_batch_names_the_chain_head_as_its_planned_end() {
        let message = enforce_source_floor("ethereum-reth", 0, None, 15_500_000)
            .expect_err("a plan below the floor must be refused")
            .to_string();

        assert!(message.contains("0..=head"), "{message} must name the head");
    }

    #[test]
    fn published_checkpoints_are_bounded_by_stored_ingest_progress() {
        let snapshot = HeadSnapshot {
            latest: block(25),
            safe: Some(block(20)),
            finalized: Some(block(15)),
        };

        let below_finalized = publishable_heads(
            &Marker {
                number: 10,
                hash: "block-10".to_owned(),
            },
            &snapshot,
        );
        assert_eq!(below_finalized.safe, below_finalized.finalized);
        assert_eq!(
            below_finalized.finalized.map(|marker| marker.number),
            Some(10)
        );

        let between_checkpoints = publishable_heads(
            &Marker {
                number: 17,
                hash: "block-17".to_owned(),
            },
            &snapshot,
        );
        assert_eq!(
            between_checkpoints.safe.map(|marker| marker.number),
            Some(17)
        );
        assert_eq!(
            between_checkpoints.finalized.map(|marker| marker.number),
            Some(15)
        );
    }

    fn block(number: i64) -> Block {
        Block {
            hash: format!("block-{number}"),
            parent_hash: (number > 0).then(|| format!("block-{}", number - 1)),
            number,
            timestamp_unix_secs: number,
            logs_bloom: None,
            transactions_root: None,
            receipts_root: None,
            state_root: None,
        }
    }
}
