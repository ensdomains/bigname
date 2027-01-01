use std::{collections::BTreeMap, num::NonZeroU32, time::Instant};

use bigname_adapters::StateCacheCapacity;
use sqlx::PgPool;

use crate::{InterpretError, Result, load, recompute, write};

/// Canonical blocks one Interpret batch reads, interprets and publishes in one transaction.
pub const DEFAULT_INTERPRET_BLOCKS_PER_BATCH: NonZeroU32 = NonZeroU32::new(500).unwrap();
pub const DEFAULT_INTERPRETER_STATE_CACHE_ENTRIES: usize = 65_536;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Marker {
    pub number: i64,
    pub hash: String,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum RunMode {
    Normal,
    Redo,
    RecomputeFlags,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BatchRequest {
    pub chain_id: String,
    pub from_block: i64,
    pub to_block: i64,
    pub resume_current: Option<Marker>,
    pub mode: RunMode,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BatchOutcome {
    pub current: Marker,
    pub target: Marker,
    pub complete: bool,
    pub estimated_write_bytes: u64,
    /// Event logs the batch skipped as inconsistent, by the check that failed.
    pub inconsistent_log_skips: BTreeMap<&'static str, u64>,
    /// ENSv1→ENSv2 migration boundaries the batch kept as candidates, by the refusing clause.
    pub migration_activation_refusals: BTreeMap<String, u64>,
}

pub struct Engine {
    pool: PgPool,
    state_cache_capacity: StateCacheCapacity,
    blocks_per_batch: NonZeroU32,
    adaptive: Option<AdaptiveBatchConfig>,
    adaptive_work: std::sync::Mutex<Option<planning::CachedWork>>,
    lookahead_statement_timeout_secs: Option<NonZeroU32>,
    force_full_state_loader: bool,
    loader_choices: loader_choice::LoaderChoices,
    prior_sessions: prior_sessions::PriorSessions,
    statistics: statistics::Schedule,
    pending_list: pending_list::Schedule,
}

impl Engine {
    pub fn new(pool: PgPool) -> Self {
        Self::with_state_cache_capacity(pool, DEFAULT_INTERPRETER_STATE_CACHE_ENTRIES)
    }

    pub fn with_state_cache_capacity(pool: PgPool, entries: usize) -> Self {
        Self {
            pool,
            state_cache_capacity: StateCacheCapacity::Entries(entries),
            blocks_per_batch: DEFAULT_INTERPRET_BLOCKS_PER_BATCH,
            adaptive: None,
            adaptive_work: std::sync::Mutex::new(None),
            lookahead_statement_timeout_secs: None,
            force_full_state_loader: false,
            loader_choices: loader_choice::LoaderChoices::default(),
            prior_sessions: prior_sessions::PriorSessions::default(),
            statistics: statistics::Schedule::default(),
            pending_list: pending_list::Schedule::default(),
        }
    }

    /// Batch length in canonical blocks. It bounds the memory and transaction size of one
    /// batch and must not change stored output.
    pub fn with_blocks_per_batch(mut self, blocks: NonZeroU32) -> Self {
        self.blocks_per_batch = blocks;
        self
    }

    /// Optional PostgreSQL `statement_timeout`, in seconds, for the lookahead loader's
    /// reads. `None`, the default, sets no timeout.
    pub fn with_lookahead_statement_timeout_secs(mut self, seconds: Option<NonZeroU32>) -> Self {
        self.lookahead_statement_timeout_secs = seconds;
        self
    }

    /// The loader most recently chosen for a chain, as reported in the log.
    pub fn chosen_loader(&self, chain_id: &str) -> Result<Option<StateLoader>> {
        self.loader_choices.current(chain_id)
    }

    /// Operator override: always restore prior state with the full-state loader, even on
    /// a chain where the per-batch lookahead loader would be chosen automatically.
    pub fn with_full_state_loader_forced(mut self, forced: bool) -> Self {
        self.force_full_state_loader = forced;
        self
    }

    pub async fn run_batch(&self, request: BatchRequest) -> Result<BatchOutcome> {
        let profile = std::env::var_os("BIGNAME_INTERPRET_FOLD_PROFILE").is_some();
        let batch_started = Instant::now();
        validate_request(&request)?;
        self.pending_list
            .start_batch(&request.chain_id, request.mode);
        let target = load::marker(&self.pool, &request.chain_id, request.to_block)
            .await?
            .map(|(number, hash)| Marker { number, hash })
            .ok_or_else(|| {
                InterpretError::data_integrity(format!(
                    "interpret target block {} for chain {} is not canonical",
                    request.to_block, request.chain_id
                ))
            })?;
        validate_resume(&self.pool, &request, &target).await?;
        let next_block = request
            .resume_current
            .as_ref()
            .map_or(request.from_block, |marker| marker.number.saturating_add(1));
        if next_block > target.number {
            if !matches!(request.mode, RunMode::RecomputeFlags) {
                write::discovery_admission::finalize_empty_completion(
                    &self.pool,
                    &request.chain_id,
                )
                .await?;
                self.statistics
                    .record(&request.chain_id, request.mode, true, 0);
            }
            return Ok(BatchOutcome {
                current: target.clone(),
                target,
                complete: true,
                estimated_write_bytes: 0,
                inconsistent_log_skips: BTreeMap::new(),
                migration_activation_refusals: BTreeMap::new(),
            });
        }
        if matches!(request.mode, RunMode::RecomputeFlags) {
            let estimated_write_bytes = recompute::run(
                &self.pool,
                &request.chain_id,
                request.from_block,
                request.to_block,
            )
            .await?;
            return Ok(BatchOutcome {
                current: target.clone(),
                target,
                complete: true,
                estimated_write_bytes,
                inconsistent_log_skips: BTreeMap::new(),
                migration_activation_refusals: BTreeMap::new(),
            });
        }
        let markers = self
            .plan_batch(&request.chain_id, request.mode, next_block, target.number)
            .await?;
        validate_contiguous_markers(&request.chain_id, next_block, &markers)?;
        let Some((batch_from, _)) = markers.first() else {
            return Err(InterpretError::data_integrity(format!(
                "interpret range {next_block}..={} for chain {} has no canonical lineage",
                target.number, request.chain_id
            )));
        };
        let (batch_to, batch_hash) = markers.last().expect("non-empty markers");
        let profile = profile.then_some(FoldProfile {
            chain_id: &request.chain_id,
            from_block: *batch_from,
            to_block: *batch_to,
        });
        let session_key = prior_sessions::SessionKey {
            chain_id: request.chain_id.clone(),
            from_block: request.from_block,
            mode: request.mode,
        };
        let phase_started = Instant::now();
        let cached_prior = self.prior_sessions.take(
            &session_key,
            *batch_from,
            request.resume_current.is_some(),
        )?;
        profile_phase(profile, "take_prior_session", phase_started, None);
        let phase_started = Instant::now();
        let resume_marker = request
            .resume_current
            .as_ref()
            .map(|marker| (marker.number, marker.hash.as_str()));
        // The loader is chosen for each chain and each batch, inside the loader's own
        // database snapshot, so the choice always matches the manifests the batch uses.
        let lookahead = if self.force_full_state_loader {
            load::lookahead::Attempt::FullStateRequired(StateLoader::FullState {
                reason: FullStateReason::OperatorOverride,
            })
        } else {
            load::lookahead::batch_input(
                &self.pool,
                &request.chain_id,
                *batch_from,
                *batch_to,
                resume_marker,
                self.state_cache_capacity,
                self.lookahead_statement_timeout_secs,
            )
            .await?
        };
        let loaded = match lookahead {
            load::lookahead::Attempt::Loaded(loaded) => {
                drop(cached_prior);
                self.loader_choices
                    .record(&request.chain_id, StateLoader::Lookahead)?;
                *loaded
            }
            load::lookahead::Attempt::FullStateRequired(choice) => {
                self.loader_choices.record(&request.chain_id, choice)?;
                load::batch_input(
                    &self.pool,
                    &request.chain_id,
                    *batch_from,
                    *batch_to,
                    resume_marker,
                    cached_prior,
                    self.state_cache_capacity,
                )
                .await?
            }
        };
        let used_lookahead = loaded.lookahead_nodes.is_some();
        let restored_event_count = loaded.restored_event_count;
        profile_phase(
            profile,
            "batch_input",
            phase_started,
            Some(restored_event_count),
        );
        let prior_cache = loaded.prior_cache;
        let expected_orphaning_epoch = prior_cache.validated_orphaning_epoch;
        let adapter_session = loaded.adapter_session;
        let provenance_manifests = loaded.provenance_manifests;
        let input = loaded.input;
        #[cfg(any(test, feature = "test-support"))]
        let fixture_logs = bigname_test_support::fixture_logs::Snapshot::of(&input);
        let loaded_markers = input
            .blocks
            .iter()
            .map(|block| (block.block_number, block.block_hash.clone()))
            .collect::<Vec<_>>();
        validate_loaded_lineage(&request.chain_id, &markers, &loaded_markers)?;
        let mut write_lineage = Vec::with_capacity(
            loaded_markers.len() + usize::from(request.resume_current.is_some()),
        );
        if let Some(resume) = &request.resume_current {
            write_lineage.push((resume.number, resume.hash.clone()));
        }
        write_lineage.extend(loaded_markers.iter().cloned());
        let phase_started = Instant::now();
        // Lookahead interprets the batch inside its loading snapshot.
        let prepared = match loaded.prepared {
            Some(prepared) => *prepared,
            None => bigname_adapters::prepare_schema_v2_batch_incremental_with_provenance(
                input,
                provenance_manifests,
                adapter_session,
                self.state_cache_capacity,
            )
            .map_err(|error| {
                InterpretError::data_integrity(format!(
                    "hash-covered adapter interpretation failed: {error:#}"
                ))
            })?,
        };
        let state_values = load::prior_state_values(
            &self.pool,
            &request.chain_id,
            *batch_from,
            prepared.state_value_requests(),
        )
        .await?;
        let (output, adapter_session) = prepared.finish(state_values).map_err(|error| {
            InterpretError::data_integrity(format!(
                "hash-covered adapter state reload failed: {error:#}"
            ))
        })?;
        #[cfg(any(test, feature = "test-support"))]
        fixture_logs.check(&self.pool, &output).await;
        profile_phase(
            profile,
            "adapter_restore_and_batch",
            phase_started,
            Some(restored_event_count),
        );
        let phase_started = Instant::now();
        let next_prior_cache = load::fold_prior_cache(prior_cache, &output.normalized_events);
        let retained_state_count = next_prior_cache.pending_dependencies.len();
        profile_phase(
            profile,
            "fold_prior_cache_delta",
            phase_started,
            Some(retained_state_count),
        );
        let complete = *batch_to == target.number;
        let redo_range =
            matches!(request.mode, RunMode::Redo).then_some((request.from_block, request.to_block));
        let prepare_redo_range = redo_range.is_some() && request.resume_current.is_none();
        let phase_started = Instant::now();
        let estimated_write_bytes = write::batch(
            &self.pool,
            &request.chain_id,
            redo_range,
            prepare_redo_range,
            complete,
            expected_orphaning_epoch,
            &write_lineage,
            &output,
        )
        .await?;
        let ensv2_events = statistics::ensv2_events(
            (output.normalized_events.iter()).map(|event| event.source_family.as_str()),
        );
        self.statistics
            .record(&request.chain_id, request.mode, complete, ensv2_events);
        self.pending_list
            .record(&request.chain_id, request.mode, ensv2_events);
        profile_phase(profile, "write_batch", phase_started, None);
        let phase_started = Instant::now();
        // Lookahead restores each batch from the database, so it keeps no session.
        if !used_lookahead {
            self.prior_sessions.store(
                session_key,
                batch_to.saturating_add(1),
                load::CachedPrior {
                    cache: next_prior_cache,
                    adapter_session,
                },
                complete,
            )?;
        }
        profile_phase(
            profile,
            "store_prior_session",
            phase_started,
            Some(retained_state_count),
        );
        let inconsistent_log_skips =
            inconsistent_skips::report(&request.chain_id, &output.decode_skips);
        let migration_activation_refusals =
            inconsistent_skips::refusals(&output.migration_candidate_identity_effects);
        let current = Marker {
            number: *batch_to,
            hash: batch_hash.clone(),
        };
        profile_phase(profile, "batch_total", batch_started, None);
        Ok(BatchOutcome {
            complete,
            current,
            target,
            estimated_write_bytes,
            inconsistent_log_skips,
            migration_activation_refusals,
        })
    }
}

#[derive(Clone, Copy)]
struct FoldProfile<'a> {
    chain_id: &'a str,
    from_block: i64,
    to_block: i64,
}

fn profile_phase(
    profile: Option<FoldProfile<'_>>,
    phase: &str,
    started: Instant,
    retained_events: Option<usize>,
) {
    let Some(profile) = profile else {
        return;
    };
    let rss_kib = std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|status| {
            status.lines().find_map(|line| {
                line.strip_prefix("VmRSS:")?
                    .split_whitespace()
                    .next()?
                    .parse::<u64>()
                    .ok()
            })
        })
        .unwrap_or(0);
    eprintln!(
        "{}",
        profile_line(
            profile,
            phase,
            started.elapsed().as_millis(),
            retained_events.unwrap_or(0),
            rss_kib,
        )
    );
}

// Parsers read the leading fields positionally; append new fields at the end.
fn profile_line(
    profile: FoldProfile<'_>,
    phase: &str,
    elapsed_ms: u128,
    retained_events: usize,
    rss_kib: u64,
) -> String {
    format!(
        "interpret-fold-profile phase={phase} elapsed_ms={elapsed_ms} \
         retained_events={retained_events} rss_kib={rss_kib} chain={} from={} to={}",
        profile.chain_id, profile.from_block, profile.to_block,
    )
}

fn validate_loaded_lineage(
    chain_id: &str,
    selected: &[(i64, String)],
    loaded: &[(i64, String)],
) -> Result<()> {
    if loaded != selected {
        return Err(InterpretError::transient(format!(
            "interpret batch lineage changed while loading raw facts for chain {chain_id}; retry with a fresh canonical batch"
        )));
    }
    Ok(())
}

#[path = "engine/adaptive.rs"]
pub(crate) mod adaptive;
#[path = "engine/inconsistent_skips.rs"]
mod inconsistent_skips;
#[path = "engine/loader_choice.rs"]
mod loader_choice;
#[path = "engine/pending_list.rs"]
mod pending_list;
#[path = "engine/planning.rs"]
mod planning;
#[path = "engine/prior_sessions.rs"]
mod prior_sessions;
#[path = "engine/statistics.rs"]
mod statistics;
pub use adaptive::AdaptiveBatchConfig;
pub use loader_choice::{FullStateReason, StateLoader};

#[cfg(test)]
#[path = "engine/activation_tests.rs"]
mod activation_tests;

fn validate_contiguous_markers(
    chain_id: &str,
    expected_from: i64,
    markers: &[(i64, String)],
) -> Result<()> {
    for (offset, (actual, _)) in markers.iter().enumerate() {
        let expected = expected_from.saturating_add(i64::try_from(offset).unwrap_or(i64::MAX));
        if *actual != expected {
            return Err(InterpretError::data_integrity(format!(
                "interpret canonical lineage for chain {chain_id} has a gap at block {expected}"
            )));
        }
    }
    Ok(())
}

fn validate_request(request: &BatchRequest) -> Result<()> {
    if request.chain_id.trim().is_empty() {
        return Err(InterpretError::configuration(
            "interpret chain ID must not be empty",
        ));
    }
    if request.from_block < 0 || request.to_block < request.from_block {
        return Err(InterpretError::configuration(format!(
            "invalid interpret range {}..={}",
            request.from_block, request.to_block
        )));
    }
    Ok(())
}

async fn validate_resume(pool: &PgPool, request: &BatchRequest, target: &Marker) -> Result<()> {
    let Some(resume) = &request.resume_current else {
        return Ok(());
    };
    if resume.number > target.number {
        return Err(InterpretError::data_integrity(format!(
            "interpret resume block {} is above target block {}",
            resume.number, target.number
        )));
    }
    let canonical = load::marker(pool, &request.chain_id, resume.number).await?;
    if canonical.as_ref().map(|(_, hash)| hash) != Some(&resume.hash) {
        return Err(InterpretError::data_integrity(format!(
            "interpret resume marker {} {} is no longer canonical",
            resume.number, resume.hash
        )));
    }
    Ok(())
}

#[cfg(test)]
mod profile_tests {
    use super::{FoldProfile, profile_line};

    #[test]
    fn profile_line_appends_batch_range_after_existing_fields() {
        let profile = FoldProfile {
            chain_id: "ethereum-mainnet",
            from_block: 19_000_000,
            to_block: 19_009_999,
        };
        assert_eq!(
            profile_line(profile, "write_batch", 1234, 56, 7890),
            "interpret-fold-profile phase=write_batch elapsed_ms=1234 retained_events=56 \
             rss_kib=7890 chain=ethereum-mainnet from=19000000 to=19009999"
        );
    }
}
