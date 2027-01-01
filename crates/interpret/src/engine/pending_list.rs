//! When a redo flushes the pending list of the lookahead loader's ENSv2 key index, and the flush.
//!
//! PostgreSQL keeps new entries of a GIN index in an unsorted pending list, 4 MB by default, and
//! every lookup reads the whole list. The loader makes one lookup per ENSv2 state key of a batch,
//! and `ANALYZE` leaves the list as it is.
use std::{
    collections::HashMap,
    sync::{Mutex, MutexGuard, PoisonError},
    time::Instant,
};

use sqlx::PgPool;

use super::{
    Engine, RunMode,
    statistics::{RETRY_AFTER, TIMEOUTS, Timeouts, begin_bounded},
};

/// The chains whose running redo has written ENSv2 events since the last flush, each with the
/// time a failed flush may be tried again.
#[derive(Default)]
pub(super) struct Schedule(Mutex<HashMap<String, Option<Instant>>>);

impl Schedule {
    fn waiting(&self) -> MutexGuard<'_, HashMap<String, Option<Instant>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Called when a batch starts. One outside a redo drops a flush that a redo left waiting.
    pub(super) fn start_batch(&self, chain_id: &str, mode: RunMode) {
        if mode != RunMode::Redo {
            self.waiting().remove(chain_id);
        }
    }

    /// Called once per committed batch.
    pub(super) fn record(&self, chain_id: &str, mode: RunMode, ensv2_events: u64) {
        if mode == RunMode::Redo && ensv2_events > 0 {
            self.waiting().entry(chain_id.to_owned()).or_default();
        }
    }

    fn due(&self, chain_id: &str, now: Instant) -> bool {
        self.waiting()
            .get(chain_id)
            .is_some_and(|retry_from| retry_from.is_none_or(|retry_from| now >= retry_from))
    }

    /// Flushes when due and returns whether it did. A failure only costs lookup speed, so it is
    /// logged and left for a later call.
    async fn flush(&self, pool: &PgPool, chain_id: &str, timeouts: Timeouts, now: Instant) -> bool {
        if !self.due(chain_id, now) {
            return false;
        }
        let started = Instant::now();
        match clean(pool, timeouts).await {
            Ok(pages) => {
                self.waiting().remove(chain_id);
                tracing::debug!(
                    chain_id,
                    pages,
                    duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                    "interpret flushed the pending list of the ENSv2 key index"
                );
                true
            }
            Err(error) => {
                self.waiting()
                    .insert(chain_id.to_owned(), Some(Instant::now() + RETRY_AFTER));
                tracing::warn!(
                    chain_id,
                    %error,
                    "interpret could not flush the pending list of the ENSv2 key index"
                );
                false
            }
        }
    }
}

async fn clean(pool: &PgPool, timeouts: Timeouts) -> sqlx::Result<i64> {
    let mut transaction = begin_bounded(pool, timeouts).await?;
    let pages = sqlx::query_scalar(
        "/* interpret:pending_list.flush */
         SELECT gin_clean_pending_list('normalized_events_v2_key_probe_idx'::regclass)",
    )
    .fetch_one(&mut *transaction)
    .await?;
    transaction.commit().await?;
    Ok(pages)
}

impl Engine {
    /// Whether `flush_pending_list` would flush for the chain now.
    pub fn pending_list_flush_due(&self, chain_id: &str) -> bool {
        self.pending_list.due(chain_id, Instant::now())
    }

    /// Flushes the pending list of the ENSv2 key index when a redo of the chain has added to it,
    /// outside any batch transaction. Returns whether it did; it never fails the caller.
    pub async fn flush_pending_list(&self, chain_id: &str) -> bool {
        self.pending_list
            .flush(&self.pool, chain_id, TIMEOUTS, Instant::now())
            .await
    }
}

#[cfg(test)]
#[path = "pending_list_tests.rs"]
mod tests;
