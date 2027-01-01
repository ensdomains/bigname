//! An attempt that loses its advisory-lock connection is dropped wherever it waits, and the retry
//! uses the same pool. When the attempt was waiting for the reply to a `BEGIN`, its connection
//! comes back inside a transaction the driver does not count.

#[allow(dead_code)]
mod support;

use std::time::Duration;

use anyhow::{Result, ensure};
use phase_runner::{
    database::RunnerDatabase, error::RunnerError, phase::PhaseName, phase_lock::PhaseLock,
    state::PhaseStore,
};
use sqlx::Connection;
use support::ScratchDatabase;
use tokio::{sync::Notify, time::timeout};

const CHAIN: &str = "lost-lock-chain";
const PROBE_INTERVAL: Duration = Duration::from_millis(50);

/// Runs an attempt that waits for the reply to its `BEGIN` when the lock connection is lost. A
/// statement sent ahead of the `BEGIN` holds that reply back until the attempt is dropped: it waits
/// for a lock that `admin` holds.
async fn lose_the_lock_while_begin_waits(database: &RunnerDatabase) -> Result<()> {
    let options = database.pool().connect_options().as_ref().clone();
    let mut lock =
        PhaseLock::acquire(options.application_name(CHAIN), CHAIN, PhaseName::Ingest).await?;
    let mut admin = sqlx::PgConnection::connect_with(&database.pool().connect_options()).await?;
    sqlx::query("SELECT pg_advisory_lock(1)")
        .execute(&mut admin)
        .await?;
    let waiting = Notify::new();
    let attempt = async {
        let mut connection = database.pool().acquire().await.expect("acquire");
        let held = timeout(
            PROBE_INTERVAL,
            sqlx::raw_sql("SELECT pg_advisory_xact_lock(1)").execute(&mut *connection),
        )
        .await;
        assert!(held.is_err(), "the statement ahead of BEGIN answered early");
        waiting.notify_one();
        let begun = connection.begin().await.map(|_| ());
        Err::<(), _>(RunnerError::data_integrity(format!(
            "the attempt outlived its lock connection: {begun:?}"
        )))
    };
    let lose_lock = async {
        waiting.notified().await;
        let ended: i64 = sqlx::query_scalar(
            "SELECT count(*) FILTER (WHERE pg_terminate_backend(pid))
             FROM pg_stat_activity
             WHERE datname = current_database() AND application_name = $1",
        )
        .bind(CHAIN)
        .fetch_one(&mut admin)
        .await?;
        ensure!(ended == 1, "ended {ended} lock connections");
        Ok(admin)
    };
    let (attempted, lost) = tokio::join!(lock.run_while_alive(PROBE_INTERVAL, attempt), lose_lock);
    lost?.close().await?;
    let error = attempted.expect_err("the attempt must stop with its lock connection");
    ensure!(
        error
            .to_string()
            .contains("advisory-lock connection was lost"),
        "{error}"
    );
    Ok(())
}

#[tokio::test]
async fn a_write_after_a_lost_lock_is_committed() -> Result<()> {
    let scratch = ScratchDatabase::create("lost_lock_write").await?;
    let database =
        RunnerDatabase::connect_with_options(scratch.writer_connect_options(), 1).await?;
    lose_the_lock_while_begin_waits(&database).await?;

    PhaseStore::new(database.pool().clone())
        .initialize_chain(CHAIN)
        .await?;

    let phases: i64 =
        sqlx::query_scalar("SELECT count(*) FROM chain_phase_state WHERE chain_id = $1")
            .bind(CHAIN)
            .fetch_one(scratch.pool())
            .await?;
    assert_eq!(
        phases,
        i64::try_from(PhaseName::ALL.len())?,
        "another session does not see the write the runner reported as done"
    );
    database.pool().close().await;
    scratch.cleanup().await
}

/// Interpret's loads and writes set the isolation level first, as here.
#[tokio::test]
async fn a_transaction_after_a_lost_lock_can_set_its_isolation_level() -> Result<()> {
    let scratch = ScratchDatabase::create("lost_lock_isolation").await?;
    let database =
        RunnerDatabase::connect_with_options(scratch.writer_connect_options(), 1).await?;
    lose_the_lock_while_begin_waits(&database).await?;
    sqlx::query("SELECT 1").execute(database.pool()).await?;

    let mut transaction = database.pool().begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *transaction)
        .await?;
    transaction.commit().await?;
    database.pool().close().await;
    scratch.cleanup().await
}
