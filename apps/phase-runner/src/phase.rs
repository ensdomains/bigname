use std::{fmt, future::Future, pin::Pin, str::FromStr, sync::Arc};

use crate::{
    config::SourceConfig,
    error::{RunnerError, RunnerResult},
    heads::HeadMarkers,
};

pub type PhaseFuture<'a> =
    Pin<Box<dyn Future<Output = RunnerResult<PhaseBatchOutcome>> + Send + 'a>>;
pub type CompletedPhaseFuture<'a> =
    Pin<Box<dyn Future<Output = RunnerResult<Option<PhaseProgress>>> + Send + 'a>>;
pub type AfterProgressFuture<'a> =
    Pin<Box<dyn Future<Output = RunnerResult<AfterProgress>> + Send + 'a>>;

/// Whether the work that follows a recorded batch has finished, or has more to do in another call.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AfterProgress {
    Done,
    More,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum PhaseName {
    Ingest,
    Interpret,
    Project,
    Verify,
    Live,
}

impl PhaseName {
    pub const ALL: [Self; 5] = [
        Self::Ingest,
        Self::Interpret,
        Self::Project,
        Self::Verify,
        Self::Live,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ingest => "ingest",
            Self::Interpret => "interpret",
            Self::Project => "project",
            Self::Verify => "verify",
            Self::Live => "live",
        }
    }

    pub const fn prerequisite(self) -> Option<Self> {
        match self {
            Self::Ingest => None,
            Self::Interpret => Some(Self::Ingest),
            Self::Project => Some(Self::Interpret),
            Self::Verify | Self::Live => Some(Self::Project),
        }
    }

    pub const fn writes_derived_data(self) -> bool {
        matches!(self, Self::Interpret | Self::Project | Self::Live)
    }
}

impl fmt::Display for PhaseName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for PhaseName {
    type Err = RunnerError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "ingest" => Ok(Self::Ingest),
            "interpret" => Ok(Self::Interpret),
            "project" => Ok(Self::Project),
            "verify" => Ok(Self::Verify),
            "live" => Ok(Self::Live),
            _ => Err(RunnerError::new(
                crate::error::ErrorKind::Configuration,
                format!(
                    "unknown phase {value:?}; expected ingest, interpret, project, verify, or live"
                ),
            )),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BlockRange {
    pub from: i64,
    pub to: i64,
}

impl BlockRange {
    pub fn new(from: i64, to: i64) -> RunnerResult<Self> {
        if from < 0 || to < 0 {
            return Err(RunnerError::new(
                crate::error::ErrorKind::Configuration,
                "redo block numbers must be nonnegative",
            ));
        }
        if from > to {
            return Err(RunnerError::new(
                crate::error::ErrorKind::Configuration,
                format!("redo range start {from} is above range end {to}"),
            ));
        }
        Ok(Self { from, to })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RunMode {
    Normal,
    Redo(BlockRange),
    RecomputeFlags(BlockRange),
}

impl RunMode {
    pub const ALL: [Self; 3] = [
        Self::Normal,
        Self::Redo(BlockRange { from: 0, to: 0 }),
        Self::RecomputeFlags(BlockRange { from: 0, to: 0 }),
    ];

    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::Redo(_) => "redo",
            Self::RecomputeFlags(_) => "recompute_flags",
        }
    }

    pub const fn is_redo(&self) -> bool {
        !matches!(self, Self::Normal)
    }

    pub const fn range(&self) -> Option<BlockRange> {
        match self {
            Self::Normal => None,
            Self::Redo(range) | Self::RecomputeFlags(range) => Some(*range),
        }
    }
}

#[derive(Clone, Debug)]
pub struct PhaseContext {
    pub chain_id: String,
    pub phase: PhaseName,
    pub mode: RunMode,
    pub redo_attempt: Option<RedoAttemptFence>,
    pub sources: Arc<[SourceConfig]>,
    pub available_heads: Option<HeadMarkers>,
    pub live_handoff: Option<crate::heads::BlockMarker>,
    pub resume: PhaseResume,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RedoAttemptFence {
    pub generation: i64,
    pub execution_range: BlockRange,
    /// The attempt resumes an interrupted redo of the same mode and range under the same content
    /// hash, so the redo's saved progress was kept; Project may then resume
    /// the family rebuild the interrupted attempt left.
    pub resumes_interrupted: bool,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PhaseResume {
    pub current: Option<crate::heads::BlockMarker>,
    pub target: Option<crate::heads::BlockMarker>,
    pub verification_level: Option<VerificationLevel>,
    pub ingest_cursors: Arc<[IngestCursor]>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IngestCursor {
    pub source_key: String,
    pub next_block_number: i64,
    pub target_block_number: Option<i64>,
    pub last_processed: Option<crate::heads::BlockMarker>,
    pub redo_loaded_boundary: Option<crate::heads::BlockMarker>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceProgress {
    pub source_key: String,
    pub current: Option<crate::heads::BlockMarker>,
    pub target: Option<crate::heads::BlockMarker>,
    pub redo_loaded_boundary: Option<crate::heads::BlockMarker>,
}

/// What one call of `Phase::before_batch` did.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BeforeBatch {
    Worked,
    /// Nothing is left to do ahead of the batch.
    Ready,
}

pub type BeforeBatchFuture<'a> =
    Pin<Box<dyn Future<Output = RunnerResult<BeforeBatch>> + Send + 'a>>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VerificationLevel {
    QuickSynced,
    CrossChecked,
    NodeChecked,
}

impl VerificationLevel {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::QuickSynced => "quick_synced",
            Self::CrossChecked => "cross_checked",
            Self::NodeChecked => "node_checked",
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PhaseProgress {
    pub current: Option<crate::heads::BlockMarker>,
    pub target: Option<crate::heads::BlockMarker>,
    pub live_handoff: Option<crate::heads::BlockMarker>,
    pub heads: Option<HeadMarkers>,
    pub source_progress: Vec<SourceProgress>,
    pub verification_level: Option<VerificationLevel>,
    pub estimated_write_bytes: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PhaseBatchOutcome {
    Complete(PhaseProgress),
    Continue(PhaseProgress),
    Idle(PhaseProgress),
}

impl PhaseBatchOutcome {
    pub fn progress(&self) -> &PhaseProgress {
        match self {
            Self::Complete(progress) | Self::Continue(progress) | Self::Idle(progress) => progress,
        }
    }
}

pub trait Phase: Send + Sync {
    fn name(&self) -> PhaseName;

    fn preflight(
        &self,
        _chain_id: &str,
        _sources: &[SourceConfig],
        _mode: &RunMode,
    ) -> RunnerResult<()> {
        Ok(())
    }

    /// Work that goes ahead of a batch, one piece per call: Project gives tables planner
    /// statistics. The runner calls again while it returns `Worked`, with a context read anew,
    /// probing the lock, recording the phase heartbeat and passing the capacity guard in between.
    /// A stop or a lost lock abandons it at its next await, and the batch does not start. A
    /// wrapper around a phase that overrides this must forward it, or the work silently never runs.
    fn before_batch(&self, _context: PhaseContext) -> BeforeBatchFuture<'_> {
        Box::pin(async { Ok(BeforeBatch::Ready) })
    }

    fn run_batch(&self, context: PhaseContext) -> PhaseFuture<'_>;

    /// How far below a batch's newest loaded block the runner publishes the readable head. Only
    /// Live lags its publication; every other phase publishes what it reports.
    fn publication_lag_blocks(&self) -> u32 {
        0
    }

    /// Work that follows a batch once its progress is recorded, in transactions of its own; Project
    /// applies the owned key families here, one family run per call, and Interpret flushes an
    /// index's pending list and refreshes the planner statistics of `normalized_events`. The
    /// runner calls again while it returns `More`, probing the lock, recording the phase heartbeat
    /// and passing the capacity guard before every call. An error fails the phase run, keeping the
    /// batch. A wrapper around a phase that overrides this, such as `ProjectPhase`, must forward
    /// both this and `has_after_progress_work`, or the follow-up work silently never runs.
    fn after_progress_recorded(&self, _chain_id: &str) -> AfterProgressFuture<'_> {
        Box::pin(async { Ok(AfterProgress::Done) })
    }

    /// Whether `after_progress_recorded` has work waiting for the chain, answered without taking
    /// it. A settled batch with no follow-up work completes despite a pending stop. With work
    /// waiting, a stop already observable at the runner's check before the hook prevents the
    /// hook from being called at all; work admitted before the stop becomes observable is
    /// cancelled cooperatively, at its next await.
    fn has_after_progress_work(&self, _chain_id: &str) -> bool {
        false
    }

    /// Checked once an operator redo of the chain has finished and been recorded. An error fails
    /// the redo command without undoing its recorded work.
    fn after_redo(&self, _chain_id: &str) -> RunnerResult<()> {
        Ok(())
    }

    fn revalidates_completed(
        &self,
        _chain_id: &str,
        _sources: &[SourceConfig],
    ) -> RunnerResult<bool> {
        Ok(false)
    }

    fn revalidate_completed(&self, _context: PhaseContext) -> CompletedPhaseFuture<'_> {
        Box::pin(async { Ok(None) })
    }
}

#[derive(Clone, Debug)]
pub struct LoopbackPhase {
    name: PhaseName,
}

impl LoopbackPhase {
    pub const fn new(name: PhaseName) -> Self {
        Self { name }
    }
}

impl Phase for LoopbackPhase {
    fn name(&self) -> PhaseName {
        self.name
    }

    fn run_batch(&self, context: PhaseContext) -> PhaseFuture<'_> {
        Box::pin(async move {
            let marker = context
                .mode
                .range()
                .and_then(|range| {
                    context.available_heads.as_ref().and_then(|heads| {
                        (heads.latest.number == range.to).then(|| heads.latest.clone())
                    })
                })
                .or_else(|| {
                    context
                        .available_heads
                        .as_ref()
                        .map(|heads| heads.latest.clone())
                });
            let publish_heads = matches!(context.mode, RunMode::Normal)
                && matches!(context.phase, PhaseName::Ingest | PhaseName::Live);
            let source_progress = if context.phase == PhaseName::Ingest {
                context
                    .sources
                    .iter()
                    .map(|source| SourceProgress {
                        source_key: source.source_key.clone(),
                        current: marker.clone(),
                        target: marker.clone(),
                        redo_loaded_boundary: None,
                    })
                    .collect()
            } else {
                Vec::new()
            };
            let progress = PhaseProgress {
                current: marker.clone(),
                target: marker.clone(),
                live_handoff: (context.phase == PhaseName::Ingest)
                    .then_some(marker)
                    .flatten(),
                heads: publish_heads.then_some(context.available_heads).flatten(),
                source_progress,
                verification_level: (context.phase == PhaseName::Verify)
                    .then_some(VerificationLevel::QuickSynced),
                estimated_write_bytes: 0,
            };

            if context.phase == PhaseName::Live && matches!(context.mode, RunMode::Normal) {
                Ok(PhaseBatchOutcome::Idle(progress))
            } else {
                Ok(PhaseBatchOutcome::Complete(progress))
            }
        })
    }
}

#[derive(Clone, Debug)]
struct UnavailablePhase {
    name: PhaseName,
}

impl UnavailablePhase {
    const fn new(name: PhaseName) -> Self {
        Self { name }
    }
}

impl Phase for UnavailablePhase {
    fn name(&self) -> PhaseName {
        self.name
    }

    fn run_batch(&self, _context: PhaseContext) -> PhaseFuture<'_> {
        Box::pin(async move {
            Err(RunnerError::new(
                crate::error::ErrorKind::Configuration,
                format!("phase {} has not been ported", self.name),
            ))
        })
    }
}

#[derive(Clone)]
pub struct PhaseSet {
    phases: [Arc<dyn Phase>; 5],
    continuous_live_follow: bool,
}

impl PhaseSet {
    pub fn loopback() -> Self {
        Self {
            phases: PhaseName::ALL.map(|name| Arc::new(LoopbackPhase::new(name)) as Arc<dyn Phase>),
            continuous_live_follow: false,
        }
    }

    pub fn new(phases: [Arc<dyn Phase>; 5]) -> RunnerResult<Self> {
        for (expected, phase) in PhaseName::ALL.into_iter().zip(&phases) {
            if phase.name() != expected {
                return Err(RunnerError::new(
                    crate::error::ErrorKind::Configuration,
                    format!(
                        "phase set position {expected} contains implementation for {}",
                        phase.name()
                    ),
                ));
            }
        }
        Ok(Self {
            phases,
            continuous_live_follow: false,
        })
    }

    pub fn with_ingest(ingest: Arc<dyn Phase>) -> RunnerResult<Self> {
        Self::new([
            ingest,
            Arc::new(UnavailablePhase::new(PhaseName::Interpret)),
            Arc::new(UnavailablePhase::new(PhaseName::Project)),
            Arc::new(UnavailablePhase::new(PhaseName::Verify)),
            Arc::new(UnavailablePhase::new(PhaseName::Live)),
        ])
    }

    pub fn with_ingest_and_interpret(
        ingest: Arc<dyn Phase>,
        interpret: Arc<dyn Phase>,
    ) -> RunnerResult<Self> {
        Self::new([
            ingest,
            interpret,
            Arc::new(UnavailablePhase::new(PhaseName::Project)),
            Arc::new(UnavailablePhase::new(PhaseName::Verify)),
            Arc::new(UnavailablePhase::new(PhaseName::Live)),
        ])
    }

    pub fn with_ingest_interpret_and_project(
        ingest: Arc<dyn Phase>,
        interpret: Arc<dyn Phase>,
        project: Arc<dyn Phase>,
    ) -> RunnerResult<Self> {
        Self::new([
            ingest,
            interpret,
            project,
            Arc::new(UnavailablePhase::new(PhaseName::Verify)),
            Arc::new(UnavailablePhase::new(PhaseName::Live)),
        ])
    }

    pub fn with_ingest_interpret_project_and_verify(
        ingest: Arc<dyn Phase>,
        interpret: Arc<dyn Phase>,
        project: Arc<dyn Phase>,
        verify: Arc<dyn Phase>,
    ) -> RunnerResult<Self> {
        Self::new([
            ingest,
            interpret,
            project,
            verify,
            Arc::new(UnavailablePhase::new(PhaseName::Live)),
        ])
    }

    pub fn with_ingest_interpret_project_and_live(
        ingest: Arc<dyn Phase>,
        interpret: Arc<dyn Phase>,
        project: Arc<dyn Phase>,
        verify: Arc<dyn Phase>,
        live: Arc<dyn Phase>,
    ) -> RunnerResult<Self> {
        let mut phases = Self::new([ingest, interpret, project, verify, live])?;
        phases.continuous_live_follow = true;
        Ok(phases)
    }

    pub fn get(&self, name: PhaseName) -> Arc<dyn Phase> {
        Arc::clone(&self.phases[name as usize])
    }

    pub(crate) const fn continuous_live_follow(&self) -> bool {
        self.continuous_live_follow
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn ingest_only_phase_set_rejects_unported_downstream_phases() {
        let phases =
            PhaseSet::with_ingest(Arc::new(LoopbackPhase::new(PhaseName::Ingest))).unwrap();
        let context = PhaseContext {
            chain_id: "test-chain".to_owned(),
            phase: PhaseName::Interpret,
            mode: RunMode::Normal,
            redo_attempt: None,
            sources: Arc::from([]),
            available_heads: None,
            live_handoff: None,
            resume: PhaseResume::default(),
        };

        let error = phases
            .get(PhaseName::Interpret)
            .run_batch(context)
            .await
            .expect_err("unported downstream phase must stop");

        assert_eq!(error.kind(), crate::error::ErrorKind::Configuration);
        assert!(error.to_string().contains("interpret"));
    }

    #[test]
    fn production_phase_set_accepts_interpret_implementation() {
        let phases = PhaseSet::with_ingest_interpret_and_project(
            Arc::new(LoopbackPhase::new(PhaseName::Ingest)),
            Arc::new(LoopbackPhase::new(PhaseName::Interpret)),
            Arc::new(LoopbackPhase::new(PhaseName::Project)),
        )
        .unwrap();

        assert_eq!(
            phases.get(PhaseName::Interpret).name(),
            PhaseName::Interpret
        );
        assert_eq!(phases.get(PhaseName::Project).name(), PhaseName::Project);
    }

    #[test]
    fn production_phase_set_uses_the_supplied_verifier() {
        let phases = PhaseSet::with_ingest_interpret_project_and_live(
            Arc::new(LoopbackPhase::new(PhaseName::Ingest)),
            Arc::new(LoopbackPhase::new(PhaseName::Interpret)),
            Arc::new(LoopbackPhase::new(PhaseName::Project)),
            Arc::new(LoopbackPhase::new(PhaseName::Verify)),
            Arc::new(LoopbackPhase::new(PhaseName::Live)),
        )
        .unwrap();

        assert_eq!(phases.get(PhaseName::Verify).name(), PhaseName::Verify);
    }
}
