use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU32, Ordering},
    },
};

use anyhow::{Context, Result};
use bigname_metrics::{IntGaugeVec, MetricsRegistry};
use sqlx::{FromRow, PgPool};
use tokio::sync::Notify;

/// Tells the metrics task that a batch committed, so it refreshes the served-lag
/// gauges soon after the commit instead of at the next refresh tick. This is a
/// notification, not sampling of every block: commits that arrive together share
/// one refresh. The metrics task answers with the same query the periodic refresh
/// runs, one query at a time, so an older result can never overwrite a newer one.
#[derive(Clone, Default)]
pub struct RunnerMetricsFeed {
    committed: Arc<Notify>,
    configured_chains: Arc<Mutex<BTreeSet<String>>>,
    project_writes: super::project_writes::PendingProjectWrites,
    rpc_chains: super::rpc_chain::RpcChainStates,
    chain_retries: super::chain_retries::ChainRetryCounts,
    ingest_rpc: bigname_ingest::RpcCounters,
    interpret_skips: super::interpret_skips::InconsistentLogSkipTotals,
    interpret_refusals: super::interpret_refusals::ActivationRefusalTotals,
    live_publication_lag_blocks: Arc<AtomicU32>,
}

impl RunnerMetricsFeed {
    /// The Live publication lag the runner was started with, exported beside the gap it opens.
    pub fn set_live_publication_lag_blocks(&self, blocks: u32) {
        self.live_publication_lag_blocks
            .store(blocks, Ordering::Relaxed);
    }

    pub(super) fn live_publication_lag_blocks(&self) -> u32 {
        self.live_publication_lag_blocks.load(Ordering::Relaxed)
    }

    /// Configured chains always export both gauges, as -1 when nothing is available.
    pub fn seed_chain(&self, chain: &str) {
        self.configured_chains
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(chain.to_owned());
        self.chain_retries.seed(chain);
    }

    /// Records what the owned key family loop after a Project batch did, and wakes the metrics
    /// task so the family gauges follow the loop rather than the next refresh tick.
    pub fn project_families(
        &self,
        chain: &str,
        outcome: &bigname_project::families::FamilyOutcome,
    ) {
        self.project_writes.record_families(chain, outcome);
        self.committed.notify_one();
    }

    /// Reports the chain id an endpoint gave a passing RPC chain check.
    pub fn rpc_chain_verified(&self, chain: &str, source: &str, chain_id: Option<u64>) {
        self.rpc_chains.record(chain, source, chain_id, false);
    }

    /// Reports the RPC chain check failure behind a phase error, if there is one.
    pub fn observe_ingest_error(&self, error: &bigname_ingest::IngestError) {
        if let Some(mismatch) = error.rpc_chain_mismatch() {
            self.rpc_chain_mismatch(mismatch);
        }
    }

    /// Reports an endpoint that failed its RPC chain check, and wakes the metrics task.
    pub fn rpc_chain_mismatch(&self, mismatch: &bigname_ingest::RpcChainMismatch) {
        self.rpc_chains.record(
            &mismatch.chain,
            &mismatch.source_key,
            mismatch.observed_chain_id,
            true,
        );
        self.committed.notify_one();
    }

    pub(super) fn rpc_chains(&self) -> &super::rpc_chain::RpcChainStates {
        &self.rpc_chains
    }

    pub(crate) fn chain_retried(&self, chain: &str) {
        self.chain_retries.increment(chain);
    }

    /// The chain completed a Live round or stopped, so a later retry starts a new sequence.
    pub(crate) fn chain_retries_ended(&self, chain: &str) {
        self.chain_retries.reset(chain);
    }

    pub(super) fn chain_retries(&self) -> &super::chain_retries::ChainRetryCounts {
        &self.chain_retries
    }

    /// The totals an ingest engine counts its JSON-RPC traffic into, for
    /// [`bigname_ingest::Engine::with_rpc_counters`].
    pub fn ingest_rpc_counters(&self) -> &bigname_ingest::RpcCounters {
        &self.ingest_rpc
    }

    pub(super) fn take_project_writes(&self) -> super::project_writes::Pending {
        self.project_writes.take()
    }

    /// Counts the inconsistent event logs one committed Interpret batch skipped, by failed check.
    pub fn interpret_inconsistent_log_skips(
        &self,
        chain: &str,
        skips: &BTreeMap<&'static str, u64>,
    ) {
        self.interpret_skips.record(chain, skips);
    }

    pub(super) fn interpret_skip_totals(&self) -> BTreeMap<(String, &'static str), u64> {
        self.interpret_skips.snapshot()
    }

    /// Counts the ENSv1→ENSv2 migration boundaries one committed Interpret batch kept as
    /// candidates, by refusing clause.
    pub fn interpret_migration_activation_refusals(
        &self,
        chain: &str,
        refusals: &BTreeMap<String, u64>,
    ) {
        self.interpret_refusals.record(chain, refusals);
    }

    pub fn batch_committed(&self) {
        self.committed.notify_one();
    }

    /// Waits for the next `batch_committed`; a signal sent while nobody waits is kept.
    pub async fn committed(&self) {
        self.committed.notified().await;
    }

    pub(super) fn configured_chains(&self) -> Vec<String> {
        self.configured_chains
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .cloned()
            .collect()
    }
}

impl super::PipelineMetrics {
    /// Moves what the phases recorded in the feed since the last refresh into the metrics.
    pub(super) fn apply_feed(&self, feed: &RunnerMetricsFeed) {
        self.project_writes.apply(feed.take_project_writes());
        self.rpc_chains.apply(feed.rpc_chains());
        self.chain_retries.apply(feed.chain_retries());
        self.ingest_rpc.apply(feed.ingest_rpc_counters().snapshot());
        self.interpret_skips.apply(feed.interpret_skip_totals());
        self.interpret_refusals
            .apply(feed.interpret_refusals.snapshot());
    }
}

#[derive(Clone, Debug, FromRow)]
pub(super) struct ServedLagRow {
    pub(super) chain_id: String,
    pub(super) observed_head_block_number: Option<i64>,
    pub(super) publication_block_number: Option<i64>,
    /// The newest block Live loaded minus the published chain head.
    pub(super) publication_gap_blocks: Option<i64>,
}

#[derive(Clone)]
pub(super) struct ServedLagGauges {
    lag_blocks: IntGaugeVec,
    publication_block: IntGaugeVec,
    publication_gap: IntGaugeVec,
    publication_lag: IntGaugeVec,
    configured_lag: Arc<Mutex<i64>>,
    incoherent: Arc<Mutex<BTreeMap<String, (i64, i64)>>>,
    configured: Arc<Mutex<BTreeSet<String>>>,
    exported: Arc<Mutex<BTreeSet<String>>>,
}

impl ServedLagGauges {
    pub(super) fn new(registry: &MetricsRegistry) -> Result<Self> {
        Ok(Self {
            lag_blocks: registry.int_gauge_vec(
                "phase_runner_served_lag_blocks",
                "Newest observed execution-client head minus the block of the newest readable \
                 served family publication, or -1 when either is unavailable.",
                &["chain"],
            )?,
            publication_block: registry.int_gauge_vec(
                "phase_runner_served_publication_block",
                "Block of the newest readable family publication, or -1 when there is none.",
                &["chain"],
            )?,
            publication_gap: registry.int_gauge_vec(
                "phase_runner_publication_gap_blocks",
                "Newest block Live has loaded minus the published chain head, or -1 when either \
                 is unavailable. At steady state it equals the configured Live publication lag.",
                &["chain"],
            )?,
            publication_lag: registry.int_gauge_vec(
                "phase_runner_publication_lag_blocks",
                "Configured Live publication lag: how many blocks below the newest loaded block \
                 Live publishes the chain head.",
                &["chain"],
            )?,
            configured_lag: Arc::default(),
            incoherent: Arc::default(),
            configured: Arc::default(),
            exported: Arc::default(),
        })
    }

    /// Seeds -1 for configured chains before the first refresh and keeps their series
    /// for the life of the process.
    pub(super) fn configure(&self, chains: &[String], live_publication_lag_blocks: u32) {
        *lock(&self.configured) = chains.iter().cloned().collect();
        *lock(&self.configured_lag) = i64::from(live_publication_lag_blocks);
        self.apply(&[]);
    }

    /// Applies one complete query result. Configured chains missing from the result
    /// retain both gauges at -1. Previously exported chains that are neither
    /// configured nor returned are removed.
    pub(super) fn apply(&self, rows: &[ServedLagRow]) {
        let returned: BTreeSet<&str> = rows.iter().map(|row| row.chain_id.as_str()).collect();
        let configured = lock(&self.configured).clone();
        let mut exported = lock(&self.exported);
        for chain in exported.iter().chain(&configured) {
            if returned.contains(chain.as_str()) {
                continue;
            }
            self.incoherent_changed(chain, None);
            if configured.contains(chain) {
                self.lag_blocks.with_label_values(&[chain]).set(-1);
                self.publication_block.with_label_values(&[chain]).set(-1);
                self.publication_gap.with_label_values(&[chain]).set(-1);
                self.publication_lag
                    .with_label_values(&[chain])
                    .set(*lock(&self.configured_lag));
            } else {
                let _ = self.lag_blocks.remove_label_values(&[chain]);
                let _ = self.publication_block.remove_label_values(&[chain]);
                let _ = self.publication_gap.remove_label_values(&[chain]);
                let _ = self.publication_lag.remove_label_values(&[chain]);
            }
        }
        *exported = returned
            .iter()
            .map(|chain| (*chain).to_owned())
            .chain(configured)
            .collect();
        drop(exported);
        for row in rows {
            let incoherent = row
                .observed_head_block_number
                .zip(row.publication_block_number)
                .filter(|(head, publication)| head < publication);
            if self.incoherent_changed(&row.chain_id, incoherent)
                && let Some((observed_head, publication)) = incoherent
            {
                tracing::warn!(
                    chain_id = row.chain_id,
                    observed_head,
                    publication,
                    "observed head is below the Project publication; served lag reports -1"
                );
            }
            let chain = &[row.chain_id.as_str()];
            self.lag_blocks.with_label_values(chain).set(served_lag(
                row.observed_head_block_number,
                row.publication_block_number,
            ));
            self.publication_block
                .with_label_values(chain)
                .set(row.publication_block_number.unwrap_or(-1));
            self.publication_gap
                .with_label_values(chain)
                .set(row.publication_gap_blocks.map_or(-1, |gap| gap.max(0)));
            self.publication_lag
                .with_label_values(chain)
                .set(*lock(&self.configured_lag));
        }
    }

    /// True the first time a chain reports this incoherent pair.
    pub(super) fn incoherent_changed(&self, chain: &str, pair: Option<(i64, i64)>) -> bool {
        let mut incoherent = lock(&self.incoherent);
        match pair {
            Some(pair) => incoherent.insert(chain.to_owned(), pair) != Some(pair),
            None => {
                incoherent.remove(chain);
                false
            }
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// -1 means unavailable, never caught up: either side is missing, or the observed
/// head is below the publication, which the retained head cannot explain.
pub(super) fn served_lag(observed_head: Option<i64>, publication: Option<i64>) -> i64 {
    match (observed_head, publication) {
        (Some(head), Some(publication)) if head >= publication => head - publication,
        _ => -1,
    }
}

/// The observed head is the newer of the head the latest Live batch saw at the
/// execution client (the Live row's target) and the published chain head, which
/// Ingest moves while it catches up before Live runs.
///
/// The publication is the one `load_served_project_generation` in `bigname-storage`
/// would accept, with one relaxation and two gates set aside:
/// - it drops only the API's configured upper lag fence, so large lags show; the stored
///   head must still exist and must not be below the publication;
/// - it ignores the requested-position gate, which for a per-chain gauge would only
///   compare the publication with itself;
/// - it ignores the gate on an overlapping Interpret or Project redo: the redo gauges
///   already show that state, and this gauge measures publication eligibility only.
///
/// The publication is the family marker while it is `live` with this
/// build's projection content hash; a rebuild (`bootstrap_pending`) or a missing marker reports -1,
/// since nothing is served then. Chains are still those with a Project row.
pub(super) async fn load(pool: &PgPool) -> Result<Vec<ServedLagRow>> {
    sqlx::query_as(FAMILY_MARKER_SERVED_LAG)
        .bind(crate::PROJECTION_CONTENT_HASH)
        .fetch_all(pool)
        .await
        .context("failed to read served-lag state")
}

const FAMILY_MARKER_SERVED_LAG: &str = "SELECT project.chain_id,
        GREATEST(live.target_block_number, head.latest_block_number)
            AS observed_head_block_number,
        lineage.block_number AS publication_block_number,
        live.current_block_number - head.latest_block_number AS publication_gap_blocks
 FROM chain_phase_state project
 LEFT JOIN chain_phase_state live
   ON live.chain_id = project.chain_id
  AND live.phase_name = 'live'
 LEFT JOIN chain_heads head ON head.chain_id = project.chain_id
 LEFT JOIN project_family_marker marker ON marker.chain_id = project.chain_id
 LEFT JOIN chain_lineage lineage
   ON marker.state = 'live'
  AND marker.input_content_hash = $1
  AND marker.current_block_number <= head.latest_block_number
  AND lineage.chain_id = marker.chain_id
  AND lineage.block_number = marker.current_block_number
  AND lineage.block_hash = marker.current_block_hash
  AND lineage.canonicality_state IN ('canonical', 'safe', 'finalized')
 WHERE project.phase_name = 'project'
 ORDER BY project.chain_id";
