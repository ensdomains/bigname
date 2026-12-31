//! Start-up recovery: settling the phases a previous run left `running`.

use crate::{
    config::ChainConfig,
    error::{RunnerError, RunnerResult},
    phase::{PhaseName, RunMode},
    phase_lock::PhaseLock,
    state::PhaseStatus,
};

use super::PhaseRunner;

impl PhaseRunner {
    /// Record a Live phase left `running` or `paused` by a stopped supervisor as
    /// `completed`. Live holds its advisory lock from before it is marked running
    /// until it is completed or the process ends, so acquiring that lock here
    /// shows no process is running Live. A held lock refuses with `LockHeld`.
    pub(super) async fn recover_stopped_live(&self, chain: &ChainConfig) -> RunnerResult<()> {
        let mut live_lock = PhaseLock::acquire(
            self.database.connect_options(),
            &chain.chain_id,
            PhaseName::Live,
        )
        .await?;
        let result = self
            .store
            .complete_stopped_live(live_lock.connection(), &chain.chain_id)
            .await;
        let release = live_lock.release().await;
        match (result, release) {
            (Ok(()), Ok(())) => Ok(()),
            (Ok(()), Err(error)) | (Err(error), Ok(())) => Err(error),
            (Err(error), Err(release_error)) => {
                Err(error.with_secondary("release stopped live lock before redo", release_error))
            }
        }
    }

    /// An operator redo's form of `recover_stopped_live`. It takes the Live lock
    /// only for a row that claims to be running or paused. No other status blocks
    /// a redo or is changed by the settlement. A supervisor whose last Live attempt
    /// recorded the row completed or failed therefore does not meet this path on
    /// that lock between attempts. An attempt that lost its lock connection leaves
    /// the row running, and this path takes the lock then. A `--phase ingest` redo
    /// with a required Ingest redo pending is the other exception: it first runs
    /// `recover_stopped_phases`, which takes every phase lock whatever the row says.
    pub(super) async fn recover_live_left_active(&self, chain: &ChainConfig) -> RunnerResult<()> {
        match self.store.status(&chain.chain_id, PhaseName::Live).await? {
            PhaseStatus::Running | PhaseStatus::Paused => self.recover_stopped_live(chain).await,
            PhaseStatus::Idle | PhaseStatus::Completed | PhaseStatus::Failed => Ok(()),
        }
    }

    /// The same for the finite phases, for the rows that would refuse this redo. A row
    /// whose lock is free was left by a process that ended.
    pub(super) async fn recover_phases_left_active(
        &self,
        chain: &ChainConfig,
        phase: PhaseName,
        mode: &RunMode,
    ) -> RunnerResult<()> {
        for blocking in self
            .store
            .phases_blocking_start(&chain.chain_id, phase, mode)
            .await?
        {
            if blocking != PhaseName::Live {
                self.recover_stopped_finite_phase(chain, blocking, true)
                    .await?;
            }
        }
        Ok(())
    }

    pub(super) async fn recover_stopped_phases(&self, chain: &ChainConfig) -> RunnerResult<()> {
        for phase in [
            PhaseName::Ingest,
            PhaseName::Interpret,
            PhaseName::Project,
            PhaseName::Verify,
        ] {
            self.recover_stopped_finite_phase(chain, phase, false)
                .await?;
        }
        self.recover_stopped_live(chain).await
    }

    async fn recover_stopped_finite_phase(
        &self,
        chain: &ChainConfig,
        phase: PhaseName,
        settle_ingest_run: bool,
    ) -> RunnerResult<()> {
        let mut phase_lock =
            PhaseLock::acquire(self.database.connect_options(), &chain.chain_id, phase).await?;
        let result = resolve_stopped_phase(
            phase_lock.connection(),
            &chain.chain_id,
            phase,
            settle_ingest_run,
        )
        .await;
        let release = phase_lock.release().await;
        match (result, release) {
            (Ok(()), Ok(())) => Ok(()),
            (Ok(()), Err(error)) | (Err(error), Ok(())) => Err(error),
            (Err(error), Err(release_error)) => {
                Err(error.with_secondary("release stopped finite-phase lock", release_error))
            }
        }
    }
}

/// Resolve what a process that ended left on `phase`, whose lock the caller holds. A
/// supervisor start resumes a normal Ingest run itself, so only a redo of another phase
/// asks for it to be settled.
async fn resolve_stopped_phase(
    lock_connection: &mut sqlx::PgConnection,
    chain_id: &str,
    phase: PhaseName,
    settle_ingest_run: bool,
) -> RunnerResult<()> {
    crate::redo_stamp::return_to_pending(lock_connection, chain_id, phase)
        .await
        .map_err(|error| lock_connection_lost(chain_id, phase, &error))?;
    hand_blocked_redo_to_the_runner(lock_connection, chain_id, phase).await?;
    if phase != PhaseName::Ingest || settle_ingest_run {
        settle_stopped_run(lock_connection, chain_id, phase).await?;
    }
    Ok(())
}

/// An operator's Project or Verify redo cannot be rerun while the phase before it carries a
/// required redo, and its row keeps that required redo from starting. The runner takes it over
/// as required work, which waits its turn.
async fn hand_blocked_redo_to_the_runner(
    lock_connection: &mut sqlx::PgConnection,
    chain_id: &str,
    phase: PhaseName,
) -> RunnerResult<()> {
    let (PhaseName::Project | PhaseName::Verify, Some(prerequisite)) =
        (phase, phase.prerequisite())
    else {
        return Ok(());
    };
    sqlx::query(
        "UPDATE chain_phase_state
         SET last_error = $4 || COALESCE('; last attempt failed: ' || last_error, ''),
             updated_at = now()
         WHERE chain_id = $1 AND phase_name = $2 AND redo_in_progress
           AND COALESCE(last_error NOT LIKE $5, true)
           AND EXISTS (
               SELECT 1 FROM chain_phase_state prerequisite
               WHERE prerequisite.chain_id = $1 AND prerequisite.phase_name = $3
                 AND prerequisite.redo_in_progress AND prerequisite.last_error LIKE $5
           )",
    )
    .bind(chain_id)
    .bind(phase.as_str())
    .bind(prerequisite.as_str())
    .bind(format!(
        "{}an operator's redo stopped while {prerequisite} had a required redo",
        crate::redo_stamp::REQUIRED_REDO_PREFIX
    ))
    .bind(crate::redo_stamp::required_redo_owner_pattern())
    .execute(lock_connection)
    .await
    .map(|_| ())
    .map_err(|error| lock_connection_lost(chain_id, phase, &error))
}

async fn settle_stopped_run(
    lock_connection: &mut sqlx::PgConnection,
    chain_id: &str,
    phase: PhaseName,
) -> RunnerResult<()> {
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = CASE
                 WHEN current_block_number IS NOT NULL
                   AND current_block_number = target_block_number
                   AND current_block_hash IS NOT NULL
                   AND current_block_hash = target_block_hash
                   AND phase_name NOT IN ('ingest', 'verify')
                 THEN 'completed'
                 ELSE 'failed'
             END,
             last_error = CASE
                 WHEN current_block_number IS NOT NULL
                   AND current_block_number = target_block_number
                   AND current_block_hash IS NOT NULL
                   AND current_block_hash = target_block_hash
                   AND phase_name NOT IN ('ingest', 'verify')
                 THEN NULL
                 WHEN phase_name = 'verify'
                   AND current_block_number IS NOT NULL
                   AND current_block_number = target_block_number
                   AND current_block_hash IS NOT NULL
                   AND current_block_hash = target_block_hash
                   AND verification_level IS NOT NULL
                 THEN $3 || 'runner stopped after Verify saved its final checkpoint; \
                     revalidate retained verification before completion'
                 ELSE 'phase stopped before completion; its advisory lock was free at \
                     runner restart'
             END,
             finished_at = now(), updated_at = now()
         WHERE chain_id = $1 AND phase_name = $2
           AND phase_status IN ('running', 'paused')
           AND NOT redo_in_progress",
    )
    .bind(chain_id)
    .bind(phase.as_str())
    .bind(crate::error::COMPLETED_VALIDATION_FAILURE_PREFIX)
    .execute(lock_connection)
    .await
    .map(|_| ())
    .map_err(|error| lock_connection_lost(chain_id, phase, &error))
}

fn lock_connection_lost(chain_id: &str, phase: PhaseName, error: &sqlx::Error) -> RunnerError {
    RunnerError::lock_connection_lost(format!(
        "advisory-lock connection was lost while resolving stopped phase {phase} for chain \
         {chain_id}; stopping this attempt so the next one rechecks durable phase state: \
         {error}"
    ))
}

#[cfg(test)]
#[path = "runner_recovery_tests.rs"]
mod tests;
