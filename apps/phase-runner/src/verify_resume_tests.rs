use std::sync::Arc;

use super::*;
use crate::{
    error::RunnerResult,
    phase::{BlockRange, PhaseName, PhaseResume, RedoAttemptFence, RunMode},
};

fn attempt(generation: i64, checkpoint: i64) -> RunnerResult<PhaseContext> {
    let execution_range = BlockRange::new(0, 100)?;
    Ok(PhaseContext {
        chain_id: "chain".to_owned(),
        phase: PhaseName::Verify,
        mode: RunMode::Redo(execution_range),
        redo_attempt: Some(RedoAttemptFence {
            generation,
            execution_range,
            resumes_interrupted: true,
        }),
        sources: Arc::from([]),
        available_heads: None,
        live_handoff: None,
        resume: PhaseResume {
            current: Some(BlockMarker::new(checkpoint, format!("block-{checkpoint}"))?),
            ..PhaseResume::default()
        },
    })
}

#[test]
fn a_redo_with_a_reference_resumes_only_what_this_process_compared() -> RunnerResult<()> {
    let compared = Compared::default();
    let resumes = |generation, checkpoint, watched| -> RunnerResult<bool> {
        let context = attempt(generation, checkpoint)?;
        Ok(compared.checkpoint(&context, watched).is_some())
    };
    let one = Some(&"one contract");
    // Another process left the checkpoint.
    assert!(!resumes(4, 30, one)?);
    assert!(
        resumes(4, 30, None)?,
        "without a reference nothing is claimed"
    );

    compared.record(&attempt(4, 0)?, 50, Some("one contract"));
    assert!(resumes(4, 50, one)?, "the next batch of the same attempt");
    assert!(!resumes(4, 51, one)?, "a checkpoint beyond the last batch");
    assert!(!resumes(4, 50, Some(&"two contracts"))?, "more is watched");
    assert!(resumes(5, 50, one)?, "a retry");
    assert!(
        resumes(6, 50, one)?,
        "a retry of a retry that compared nothing"
    );
    assert!(!resumes(8, 50, one)?, "another process began in between");

    let normal = PhaseContext {
        redo_attempt: None,
        mode: RunMode::Normal,
        ..attempt(9, 50)?
    };
    assert!(compared.checkpoint(&normal, one).is_some());
    Ok(())
}
