//! Where Verify goes on after a stop, and what a resumed run may claim.
use std::{
    collections::BTreeMap,
    sync::{Mutex, PoisonError},
};

use crate::{
    error::{RunnerError, RunnerResult},
    heads::BlockMarker,
    phase::{PhaseContext, VerificationLevel},
};

/// What this process has compared for each chain's redo: the attempt generation and the last block.
/// The row records how far a redo came, but not what its blocks were compared with.
#[derive(Default)]
pub(super) struct Compared(Mutex<BTreeMap<String, (i64, i64)>>);

impl Compared {
    /// The checkpoint a run resumes at. A redo that compares with a reference has one only while
    /// this process compared every block up to it. Each begin raises the generation by one, so a
    /// greater step shows that another process had the redo in between.
    pub(super) fn checkpoint<'a>(
        &self,
        context: &'a PhaseContext,
        compares: bool,
    ) -> Option<&'a BlockMarker> {
        let current = context.resume.current.as_ref()?;
        let Some(attempt) = context.redo_attempt.filter(|_| compares) else {
            return Some(current);
        };
        let mut chains = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let (generation, through) = chains.get_mut(&context.chain_id)?;
        let own_attempts = *generation..=*generation + 1;
        if !own_attempts.contains(&attempt.generation) || current.number > *through {
            return None;
        }
        *generation = attempt.generation;
        Some(current)
    }

    pub(super) fn record(&self, context: &PhaseContext, through: i64) {
        if let Some(attempt) = context.redo_attempt {
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(context.chain_id.clone(), (attempt.generation, through));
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
