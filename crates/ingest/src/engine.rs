use std::{collections::BTreeMap, sync::Arc};

use alloy_primitives::B256;
use sqlx::PgPool;
use tokio::sync::Mutex;

use crate::{
    IngestConfig, IngestError, Result,
    coinbase_sql::CoinbaseSqlSource,
    plan::{
        BASE_COINBASE_SEAM_BLOCK, effective_redo_start, first_batch_finality_wait, primary_source,
        publishable_heads, redo_source_target, sort_sources, target_number, validate_request,
    },
    provider::{
        ChainProvider, ProviderKind, RpcCounters, SharedProvider, normalized_kind, provider_error,
    },
};

#[cfg(test)]
mod finality_wait_tests;
mod live;
mod live_plan;
pub(crate) mod prefetch;
pub(crate) mod query;
mod redo;
mod source_floor;

pub use live_plan::{LiveContinuation, admit_ingest_checkpoint_heads, plan_live_continuation};
pub use source_floor::admit_source_floor;
mod watch_plan;
mod window;

use prefetch::RangeLogCache;
#[cfg(test)]
use redo::LoadedWindow;
use watch_plan::RedoWatchPlan;

const BLOCKS_PER_BATCH: i64 = 256;
const COINBASE_BLOCKS_PER_BATCH: i64 = 1_024;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Marker {
    pub number: i64,
    pub hash: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HeadMarkers {
    pub latest: Marker,
    pub safe: Option<Marker>,
    pub finalized: Option<Marker>,
}

#[derive(Clone, Debug)]
pub struct SourceDescriptor {
    pub key: String,
    pub kind: String,
    pub start_block: i64,
    pub endpoint: String,
    /// The block 0 hash the source's intake cursor recorded, for a chain with no pinned genesis.
    pub recorded_genesis: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceCursor {
    pub key: String,
    pub next_block: i64,
    pub target_block: Option<i64>,
    pub last_processed: Option<Marker>,
    pub redo_loaded_boundary: Option<Marker>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceProgress {
    pub key: String,
    pub current: Option<Marker>,
    pub target: Marker,
    pub loaded_boundary: Option<Marker>,
}

#[derive(Clone, Debug)]
pub struct BatchRequest {
    pub chain_id: String,
    pub sources: Vec<SourceDescriptor>,
    pub cursors: Vec<SourceCursor>,
    pub redo_range: Option<(i64, i64)>,
    pub resume_current: Option<Marker>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BatchOutcome {
    pub complete: bool,
    pub current: Marker,
    pub target: Marker,
    pub live_handoff: Option<Marker>,
    pub heads: Option<HeadMarkers>,
    pub sources: Vec<SourceProgress>,
    pub estimated_write_bytes: u64,
}

#[derive(Clone, Debug)]
pub struct LiveBatchRequest {
    pub chain_id: String,
    pub sources: Vec<SourceDescriptor>,
    pub live_handoff: Marker,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LiveBatchOutcome {
    pub caught_up: bool,
    pub current: Marker,
    pub target: Marker,
    pub heads: Option<HeadMarkers>,
    pub estimated_write_bytes: u64,
}

pub struct Engine {
    pool: PgPool,
    config: IngestConfig,
    providers: Mutex<BTreeMap<String, SharedProvider>>,
    coinbase_sources: Mutex<BTreeMap<String, Arc<CoinbaseSqlSource>>>,
    range_logs: Mutex<RangeLogCache>,
    redo_watch_plans: Mutex<BTreeMap<String, RedoWatchPlan>>,
    rpc_counters: RpcCounters,
}

impl Engine {
    pub fn new(pool: PgPool) -> Self {
        Self::with_config(pool, IngestConfig::default())
    }

    /// Configures normal RPC windows and the shared window used by all redo sources.
    /// Live follow keeps its window size but shares the configured RPC providers.
    pub fn with_config(pool: PgPool, config: IngestConfig) -> Self {
        Self {
            pool,
            config,
            providers: Mutex::new(BTreeMap::new()),
            coinbase_sources: Mutex::new(BTreeMap::new()),
            range_logs: Mutex::new(RangeLogCache::default()),
            redo_watch_plans: Mutex::new(BTreeMap::new()),
            rpc_counters: RpcCounters::default(),
        }
    }

    /// Counts the JSON-RPC traffic of every provider this engine builds into `counters`.
    #[must_use]
    pub fn with_rpc_counters(mut self, counters: RpcCounters) -> Self {
        self.rpc_counters = counters;
        self
    }

    pub async fn run_batch(&self, request: BatchRequest) -> Result<BatchOutcome> {
        validate_request(&request)?;
        if request.redo_range.is_some() {
            self.run_redo_batch(request).await
        } else {
            self.run_normal_batch(request).await
        }
    }

    async fn run_normal_batch(&self, mut request: BatchRequest) -> Result<BatchOutcome> {
        sort_sources(&mut request.sources);
        self.enforce_source_floors(&request).await?;
        let primary = primary_source(&request.sources)?;
        let primary_provider = self.provider(&request.chain_id, primary).await?;
        let head_snapshot = primary_provider
            .heads()
            .await
            .map_err(|error| provider_error("failed to fetch ingest target heads", error))?;
        live_plan::require_checkpoint_heads(&head_snapshot, "ingest")?;
        let cursor_by_key = request
            .cursors
            .iter()
            .map(|cursor| (cursor.key.as_str(), cursor))
            .collect::<BTreeMap<_, _>>();
        let finalized = head_snapshot
            .finalized
            .as_ref()
            .map_or(i64::MAX, |block| block.number);
        for source in &request.sources {
            let stored_nothing = cursor_by_key
                .get(source.key.as_str())
                .is_none_or(|cursor| cursor.last_processed.is_none());
            if let Some(message) =
                first_batch_finality_wait(&request.chain_id, source, stored_nothing, finalized)
            {
                return Err(IngestError::transient(message));
            }
        }
        let mut states = Vec::with_capacity(request.sources.len());
        for source in &request.sources {
            let cursor = cursor_by_key.get(source.key.as_str()).copied();
            let target_number = cursor
                .and_then(|cursor| cursor.target_block)
                .unwrap_or_else(|| target_number(source, &head_snapshot));
            if request.chain_id == "base-mainnet"
                && normalized_kind(&source.kind) == ProviderKind::Coinbase
                && target_number != BASE_COINBASE_SEAM_BLOCK
            {
                return Err(IngestError::data_integrity(format!(
                    "base-mainnet Coinbase SQL target must be seam block \
                     {BASE_COINBASE_SEAM_BLOCK}, got {target_number}"
                )));
            }
            if target_number < source.start_block {
                return Err(IngestError::configuration(format!(
                    "source {} target {target_number} is below its start block {}",
                    source.key, source.start_block
                )));
            }
            let resolver = self
                .resolver(&request.chain_id, source, &request.sources)
                .await?;
            let target = resolve_marker(&resolver, target_number)
                .await
                .map_err(|error| error.retry_omitted_above(finalized))?;
            states.push(NormalSourceState {
                source,
                next: cursor.map_or(source.start_block, |cursor| cursor.next_block),
                current: cursor.and_then(|cursor| cursor.last_processed.clone()),
                target,
            });
        }

        let active_index = states
            .iter()
            .position(|state| state.next <= state.target.number);
        let mut written_bytes = 0;
        if let Some(index) = active_index {
            let state = &mut states[index];
            let to = state
                .next
                .saturating_add(
                    match normalized_kind(&state.source.kind) {
                        ProviderKind::Coinbase => COINBASE_BLOCKS_PER_BATCH,
                        ProviderKind::Rpc => self.config.blocks_per_batch(),
                        ProviderKind::Reth => BLOCKS_PER_BATCH,
                    } - 1,
                )
                .min(state.target.number);
            // Only blocks at or below the finalized head may be read ahead: a prefetched
            // range is consumed by windows that resolve long after the query ran, and a
            // block that can still reorg could gain a log the prefetch never saw.
            let prefetch_ceiling = head_snapshot.finalized.as_ref().map(|block| block.number);
            let result = self
                .load_window(
                    &request.chain_id,
                    state.source,
                    &request.sources,
                    state.next,
                    to,
                    prefetch_ceiling,
                )
                .await
                .map_err(|error| error.retry_omitted_above(finalized))?;
            // The window read the target again. Another block there, above the finalized head, is a
            // reorganization. Any other difference is left to the completion check.
            if to > finalized && is_another_block(&state.target, &result.marker) {
                return Err(IngestError::transient(format!(
                    "ingest target block {to} changed while its window loaded: {} became {}",
                    state.target.hash, result.marker.hash
                )));
            }
            state.current = Some(result.marker);
            state.next = to.saturating_add(1);
            written_bytes = result.estimated_write_bytes;
        }
        let complete = states.iter().all(|state| state.next > state.target.number);
        let target = states
            .iter()
            .map(|state| state.target.clone())
            .max_by_key(|marker| marker.number)
            .expect("validated sources are nonempty");
        let current = if complete {
            target.clone()
        } else {
            states
                .iter()
                .filter_map(|state| state.current.clone())
                .max_by_key(|marker| marker.number)
                .ok_or_else(|| {
                    IngestError::data_integrity("ingest batch did not produce a current block")
                })?
        };
        let heads = publishable_heads(&current, &head_snapshot);
        Ok(BatchOutcome {
            complete,
            current: current.clone(),
            target: target.clone(),
            live_handoff: complete.then_some(target),
            heads: Some(heads),
            sources: states
                .into_iter()
                .map(|state| SourceProgress {
                    key: state.source.key.clone(),
                    current: state.current,
                    target: state.target,
                    loaded_boundary: None,
                })
                .collect(),
            estimated_write_bytes: written_bytes,
        })
    }

    async fn run_redo_batch(&self, request: BatchRequest) -> Result<BatchOutcome> {
        self.run_redo_batch_with_loader(&redo::ProductionRedoWindowLoader, request)
            .await
    }

    async fn run_redo_batch_with_loader(
        &self,
        loader: &dyn redo::RedoWindowLoader,
        mut request: BatchRequest,
    ) -> Result<BatchOutcome> {
        sort_sources(&mut request.sources);
        self.enforce_source_floors(&request).await?;
        let (range_from, range_to) = request.redo_range.expect("redo range is present");
        // Source start blocks clamp each window below; the batch window clamps to the
        // range. A marker at i64::MAX has no successor: nothing remains, no window loads.
        let from = effective_redo_start(range_from, request.resume_current.as_ref(), 0);
        let to = from.map_or(range_to, |from| {
            from.saturating_add(self.config.blocks_per_batch() - 1)
                .min(range_to)
        });
        let complete = to >= range_to;
        self.require_independent_base_source_seam(&request).await?;
        let mut written_bytes = 0u64;
        let mut progress = Vec::with_capacity(request.sources.len());

        for source in &request.sources {
            let source_target_number = redo_source_target(source, range_to);
            let resolver = self
                .resolver(&request.chain_id, source, &request.sources)
                .await?;
            let source_target = resolve_marker(&resolver, source_target_number).await?;
            let window =
                from.map(|from| (from.max(source.start_block), to.min(source_target_number)));
            let (current, loaded_boundary) = if let Some((window_from, window_to)) = window
                && window_from <= window_to
            {
                let loaded = loader
                    .load(
                        self,
                        &request.chain_id,
                        source,
                        &request.sources,
                        window_from,
                        window_to,
                    )
                    .await?;
                redo::require_resumed_window_parent(
                    &request.chain_id,
                    &source.key,
                    request.resume_current.as_ref(),
                    window_from,
                    loaded.first_parent_hash.as_deref(),
                )?;
                redo::require_source_seam(&request, source, &progress, &loaded.first)?;
                written_bytes = written_bytes.saturating_add(loaded.estimated_write_bytes);
                let at_boundary = window_to == source_target_number;
                let marker = if at_boundary {
                    redo::adopt_loaded_boundary(&request.chain_id, loaded.marker, &source_target)?
                } else {
                    loaded.marker
                };
                let loaded_boundary = at_boundary.then(|| marker.clone());
                (Some(marker), loaded_boundary)
            } else if to >= source_target_number
                && redo::must_reload_completed_source_boundary(
                    complete,
                    range_from,
                    range_to,
                    request.resume_current.as_ref(),
                    source_target_number,
                )
            {
                let loaded = loader
                    .load(
                        self,
                        &request.chain_id,
                        source,
                        &request.sources,
                        source_target_number,
                        source_target_number,
                    )
                    .await?;
                written_bytes = written_bytes.saturating_add(loaded.estimated_write_bytes);
                let marker =
                    redo::adopt_loaded_boundary(&request.chain_id, loaded.marker, &source_target)?;
                (Some(marker.clone()), Some(marker))
            } else if to >= source_target_number {
                let current = if request
                    .resume_current
                    .as_ref()
                    .is_some_and(|resume| resume.number == source_target_number)
                {
                    if source_target_number == range_to {
                        redo::reject_lineage_backed_boundary_change(
                            &self.pool,
                            &request.chain_id,
                            request.resume_current.as_ref(),
                            &source_target,
                        )
                        .await?;
                    }
                    let durable = request
                        .cursors
                        .iter()
                        .find(|cursor| cursor.key == source.key)
                        .and_then(|cursor| cursor.redo_loaded_boundary.as_ref());
                    redo::adopt_persisted_loaded_boundary(
                        &request.chain_id,
                        &source.key,
                        durable,
                        &source_target,
                    )?
                } else {
                    redo::reject_lineage_backed_boundary_change(
                        &self.pool,
                        &request.chain_id,
                        request.resume_current.as_ref(),
                        &source_target,
                    )
                    .await?;
                    source_target.clone()
                };
                (Some(current), None)
            } else {
                (
                    request
                        .cursors
                        .iter()
                        .find(|cursor| cursor.key == source.key)
                        .and_then(|cursor| cursor.last_processed.clone()),
                    None,
                )
            };
            progress.push(SourceProgress {
                key: source.key.clone(),
                current,
                target: source_target,
                loaded_boundary,
            });
        }
        let guarded_summary = if complete {
            redo::completing_summary_from_boundary(&request.chain_id, &progress, range_to)?
        } else {
            None
        };
        let primary = primary_source(&request.sources)?;
        let (current, target) = if let Some(summary) = guarded_summary {
            summary
        } else if let Some(summary) =
            redo::running_summary_from_loaded_source(&progress, &primary.key, to)
        {
            summary
        } else {
            let provider = self.provider(&request.chain_id, primary).await?;
            if complete {
                // Library callers can supply a valid range that ends below every
                // source's declared start block. The phase-runner admission path
                // requires a source that owns the range end, so it cannot reach this.
                let marker = resolve_marker(&provider, range_to).await?;
                (marker.clone(), marker)
            } else {
                (
                    resolve_marker(&provider, to).await?,
                    resolve_marker(&provider, range_to).await?,
                )
            }
        };
        Ok(BatchOutcome {
            complete,
            current,
            target,
            live_handoff: None,
            heads: None,
            sources: progress,
            estimated_write_bytes: written_bytes,
        })
    }

    async fn resolver(
        &self,
        chain_id: &str,
        source: &SourceDescriptor,
        all_sources: &[SourceDescriptor],
    ) -> Result<SharedProvider> {
        if normalized_kind(&source.kind) == ProviderKind::Coinbase {
            let companion = all_sources
                .iter()
                .find(|candidate| normalized_kind(&candidate.kind) == ProviderKind::Rpc)
                .ok_or_else(|| {
                    IngestError::configuration(
                        "Coinbase SQL ingest requires a configured Base RPC source",
                    )
                })?;
            self.provider(chain_id, companion).await
        } else {
            self.provider(chain_id, source).await
        }
    }

    async fn provider(&self, chain_id: &str, source: &SourceDescriptor) -> Result<SharedProvider> {
        let key = format!("{}\0{}\0{}", chain_id, source.kind, source.endpoint);
        // Publish exactly one provider (and HTTP request limit) for each configured key.
        let mut providers = self.providers.lock().await;
        if let Some(provider) = providers.get(&key).cloned() {
            return Ok(provider);
        }
        let provider = Arc::new(
            ChainProvider::with_config(
                chain_id,
                &source.key,
                &source.kind,
                &source.endpoint,
                source.recorded_genesis.as_deref(),
                self.config,
            )
            .map_err(|error| {
                IngestError::with_source(
                    crate::ErrorKind::Configuration,
                    format!("failed to configure source {}", source.key),
                    error,
                )
            })?
            .with_rpc_counters(self.rpc_counters.source(chain_id, &source.key)),
        );
        providers.insert(key, provider.clone());
        Ok(provider)
    }

    async fn coinbase_source(
        &self,
        chain_id: &str,
        source: &SourceDescriptor,
    ) -> Result<Arc<CoinbaseSqlSource>> {
        let key = format!("{chain_id}\0{}", source.endpoint);
        if let Some(client) = self.coinbase_sources.lock().await.get(&key).cloned() {
            return Ok(client);
        }
        let client = Arc::new(CoinbaseSqlSource::new(chain_id, &source.endpoint).map_err(
            |error| {
                IngestError::with_source(
                    crate::ErrorKind::Configuration,
                    "failed to configure Coinbase SQL source",
                    error,
                )
            },
        )?);
        self.coinbase_sources
            .lock()
            .await
            .insert(key, client.clone());
        Ok(client)
    }
}

/// Identifies a configured provider, for caches that must never mix endpoints.
fn provider_key(chain_id: &str, source: &SourceDescriptor) -> String {
    format!("{chain_id}\0{}\0{}", source.kind, source.endpoint)
}

struct NormalSourceState<'a> {
    source: &'a SourceDescriptor,
    next: i64,
    current: Option<Marker>,
    target: Marker,
}

/// Whether two reads of one height found two blocks. A malformed hash names no block.
fn is_another_block(first: &Marker, second: &Marker) -> bool {
    let hashes = (first.hash.parse::<B256>(), second.hash.parse::<B256>());
    first.number == second.number && matches!(hashes, (Ok(first), Ok(second)) if first != second)
}

async fn resolve_marker(provider: &ChainProvider, number: i64) -> Result<Marker> {
    let block = provider.resolve(&[number]).await.map_err(|error| {
        provider_error(&format!("failed to resolve target block {number}"), error)
    })?;
    let block = block
        .into_iter()
        .next()
        .ok_or_else(|| IngestError::data_integrity("provider omitted target block"))?;
    Ok(Marker {
        number: block.number,
        hash: block.hash,
    })
}
