//! Planner statistics for the tables a Project batch reads, on a database that has none: a new
//! one Interpret has just filled, or one a restore loaded. Without them PostgreSQL can plan
//! Project's joins as nested scans of whole tables, until autovacuum analyzes those tables.
//! Project's rebuild analyzes the tables it writes itself (`crates/project/src/families/driver`).
use std::{
    collections::BTreeMap,
    sync::{Mutex, PoisonError},
    time::{Duration, Instant},
};

use sqlx::{PgConnection, PgPool};

use crate::phase::BeforeBatch;

/// The Interpret tables a rebuild reads, without those that stay small, then the Project tables
/// the API's permission reads join.
const TABLES: [&str; 18] = [
    "normalized_events",
    "name_surfaces",
    "surface_bindings",
    "resources",
    "token_lineages",
    "label_preimages",
    "chain_lineage",
    "discovery_edges",
    "contract_instances",
    "contract_instance_addresses",
    "migration_discovery_associations",
    "project_grant",
    "project_account_approval",
    "project_ens_v2_entry_owner",
    "project_ens_v2_registry_parent",
    "project_registry_binding_observation",
    "project_binding_candidate",
    "project_lifecycle_key_state",
];

/// The limits of Interpret's own refresh (`crates/interpret/src/engine/statistics.rs`).
const LOCK_TIMEOUT: Duration = Duration::from_secs(10);
const STATEMENT_TIMEOUT: Duration = Duration::from_secs(120);

/// A chain's way through `TABLES`.
#[derive(Clone, Copy, Default)]
struct Look {
    next: usize,
    /// Set once this process has looked at all of them for the chain.
    finished: bool,
}

#[derive(Default)]
pub(super) struct MissingStatistics {
    looks: Mutex<BTreeMap<String, Look>>,
    /// Held while a table is analyzed, so a second chain waits and then finds its statistics in
    /// place. A chain that follows the head does not take it.
    filling: tokio::sync::Mutex<()>,
}

impl MissingStatistics {
    /// Looks at the chain's next table, until none is left. A batch that starts over always looks.
    /// One that follows the head looks only when it is the chain's first in this process, which
    /// can resume a rebuild. A failure only costs plan quality, so it is logged.
    pub(super) async fn fill_next(
        &self,
        pool: &PgPool,
        chain_id: &str,
        starts_over: bool,
    ) -> BeforeBatch {
        let look = self.look(chain_id);
        if look.next == 0 && look.finished && !starts_over {
            return BeforeBatch::Ready;
        }
        let Some(table) = TABLES.get(look.next) else {
            self.set_look(chain_id, 0, true);
            return BeforeBatch::Ready;
        };
        let _filling = self.filling.lock().await;
        let started = Instant::now();
        match analyze_if_missing(pool, table).await {
            Ok(Outcome::Analyzed) => tracing::info!(
                chain_id,
                table,
                duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                "project analyzed a table that had no planner statistics"
            ),
            Ok(Outcome::Skipped) => tracing::warn!(
                chain_id,
                table,
                error = "PostgreSQL skipped it, as it does for a table the login does not own",
                "project could not give a table planner statistics"
            ),
            Ok(Outcome::NotNeeded) => {}
            Err(error) => tracing::warn!(
                chain_id,
                table,
                %error,
                "project could not give a table planner statistics"
            ),
        }
        self.set_look(chain_id, look.next + 1, look.finished);
        BeforeBatch::Worked
    }

    fn look(&self, chain_id: &str) -> Look {
        let looks = self.looks.lock().unwrap_or_else(PoisonError::into_inner);
        looks.get(chain_id).copied().unwrap_or_default()
    }

    fn set_look(&self, chain_id: &str, next: usize, finished: bool) {
        self.looks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(chain_id.to_owned(), Look { next, finished });
    }
}

#[derive(Debug, Eq, PartialEq)]
enum Outcome {
    NotNeeded,
    Analyzed,
    Skipped,
}

/// `pg_class.reltuples` does not answer this: the index builds that end a restore set it and
/// store no column statistics. An empty table is left alone, since `ANALYZE` stores none for it.
async fn analyze_if_missing(pool: &PgPool, table: &str) -> sqlx::Result<Outcome> {
    // In a transaction of its own, so the limits end with it. They cover the look at the table
    // too, whose size PostgreSQL reads under a lock.
    let mut transaction = pool.begin().await?;
    sqlx::query(
        "SELECT set_config('lock_timeout', $1, true), set_config('statement_timeout', $2, true)",
    )
    .bind(format!("{}ms", LOCK_TIMEOUT.as_millis()))
    .bind(format!("{}ms", STATEMENT_TIMEOUT.as_millis()))
    .execute(&mut *transaction)
    .await?;
    if !missing(&mut transaction, table, "pg_relation_size(class.oid) > 0").await? {
        return Ok(Outcome::NotNeeded);
    }
    sqlx::query(&format!(
        "/* phase-runner:project.statistics.fill */ ANALYZE {table}"
    ))
    .execute(&mut *transaction)
    .await?;
    // PostgreSQL reports a skipped table as a success. An `ANALYZE` that ran and stored nothing
    // found no row.
    let holds_a_row = format!("EXISTS (SELECT 1 FROM {table})");
    let skipped = missing(&mut transaction, table, &holds_a_row).await?;
    transaction.commit().await?;
    Ok(if skipped {
        Outcome::Skipped
    } else {
        Outcome::Analyzed
    })
}

/// Whether `table` has no column statistics and is `filled`, which is only evaluated then.
async fn missing(connection: &mut PgConnection, table: &str, filled: &str) -> sqlx::Result<bool> {
    sqlx::query_scalar(&format!(
        "/* phase-runner:project.statistics.missing */
         SELECT NOT EXISTS (
             SELECT 1 FROM pg_stats stats
             WHERE stats.schemaname = class.relnamespace::regnamespace::text
               AND stats.tablename = class.relname) AND {filled}
         FROM pg_class class WHERE class.oid = $1::regclass"
    ))
    .bind(table)
    .fetch_one(connection)
    .await
}

#[cfg(test)]
#[path = "statistics_tests.rs"]
mod tests;
