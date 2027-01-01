//! Where Verify goes on after a stop, and what a resumed run may claim.
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, PoisonError},
};

use bigname_ingest::WatchFilter;

use crate::{
    error::{RunnerError, RunnerResult},
    heads::BlockMarker,
    phase::{PhaseContext, VerificationLevel},
    verify_store::VerificationStore,
};

/// What this process has compared for each chain's redo. The row records how far a redo came, but
/// not what its blocks were compared with.
#[derive(Default)]
pub(super) struct Compared<Watched>(Mutex<BTreeMap<String, Evidence<Watched>>>);

struct Evidence<Watched> {
    generation: i64,
    through: i64,
    watched: Arc<Watched>,
}

impl Compared<WatchFilter> {
    /// The contracts and events that a redo with a reference compares over its range. All batches
    /// of an attempt compare the same ones, whatever changes beside it.
    pub(super) async fn watched(
        &self,
        context: &PhaseContext,
        store: &VerificationStore,
    ) -> RunnerResult<Option<Arc<WatchFilter>>> {
        if let Some(watched) = self.watched_by_attempt(context) {
            return Ok(Some(watched));
        }
        Ok(store.watched_by_redo(context).await?.map(Arc::new))
    }
}

impl<Watched: Eq> Compared<Watched> {
    fn watched_by_attempt(&self, context: &PhaseContext) -> Option<Arc<Watched>> {
        let attempt = context.redo_attempt?;
        let chains = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let compared = chains.get(&context.chain_id)?;
        (compared.generation == attempt.generation).then(|| Arc::clone(&compared.watched))
    }

    /// The checkpoint a run resumes at. A redo with a reference has one only while this process
    /// compared every block up to it, and watched the same. Each begin raises the generation by
    /// one, so a greater step shows that another process had the redo in between.
    pub(super) fn checkpoint<'a>(
        &self,
        context: &'a PhaseContext,
        watched: Option<&Arc<Watched>>,
    ) -> Option<&'a BlockMarker> {
        let current = context.resume.current.as_ref()?;
        let Some((attempt, watched)) = context.redo_attempt.zip(watched) else {
            return Some(current);
        };
        let mut chains = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let compared = chains.get_mut(&context.chain_id)?;
        let own_attempts = compared.generation..=compared.generation + 1;
        if !own_attempts.contains(&attempt.generation)
            || current.number > compared.through
            || compared.watched != *watched
        {
            return None;
        }
        compared.generation = attempt.generation;
        Some(current)
    }

    pub(super) fn record(
        &self,
        context: &PhaseContext,
        through: i64,
        watched: Option<Arc<Watched>>,
    ) {
        if let Some((attempt, watched)) = context.redo_attempt.zip(watched) {
            let evidence = Evidence {
                generation: attempt.generation,
                through,
                watched,
            };
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(context.chain_id.clone(), evidence);
        }
    }
}

pub(super) fn normal_extent_level(
    context: &PhaseContext,
    source_level: VerificationLevel,
) -> RunnerResult<VerificationLevel> {
    match (
        context.resume.current.as_ref(),
        context.resume.verification_level,
    ) {
        (None, _) => Ok(source_level),
        (Some(_), Some(retained)) => Ok(crate::verify_level::weakest_level(retained, source_level)),
        (Some(current), None) => Err(RunnerError::data_integrity(format!(
            "verification resume for chain {} at block {} has no retained verification level",
            context.chain_id, current.number
        ))),
    }
}

#[cfg(test)]
#[path = "verify_resume_tests.rs"]
mod tests;
