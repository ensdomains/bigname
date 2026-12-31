use std::{
    io::Write,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use bigname_test_support::{TestDatabase, TestDatabaseConfig};

use super::{Schedule, TIMEOUTS, Timeouts};
use crate::RunMode;

type Result<T = ()> = anyhow::Result<T>;
const CHAIN: &str = "pending-list-test";
const FAILED: &str = "interpret could not flush the pending list of the ENSv2 key index";

#[test]
fn only_a_redo_batch_with_ensv2_events_is_due() {
    let now = Instant::now();
    for (mode, events, due) in [
        (RunMode::Redo, 1, true),
        (RunMode::Redo, 0, false),
        (RunMode::Normal, 1, false),
    ] {
        let schedule = Schedule::default();
        schedule.record(CHAIN, mode, events);
        assert_eq!(schedule.due(CHAIN, now), due, "{mode:?} {events}");
        assert!(!schedule.due("another-chain", now));
    }
}

#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl Logs {
    fn count(&self, text: &str) -> usize {
        String::from_utf8_lossy(&self.0.lock().expect("log lock"))
            .matches(text)
            .count()
    }
}

impl Write for Logs {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("log lock").write(buffer)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A flush that cannot take its lock, or meets any other database error, is logged and stays due
/// for a call at least a minute later. A flush that ran is due again after the next batch. A
/// failed flush is not tried again once the redo is over.
#[tokio::test]
async fn a_failed_flush_is_logged_and_waits_a_minute() -> Result {
    let db = TestDatabase::create(TestDatabaseConfig::new("interpret_pending_list")).await?;
    for sql in [
        include_str!("../../../storage/schema/baseline/01_chain.sql"),
        include_str!("../../../storage/schema/baseline/03_identity.sql"),
        include_str!("../../../storage/schema/baseline/04_manifests.sql"),
        include_str!("../../../storage/schema/baseline/05_normalized_events.sql"),
    ] {
        sqlx::raw_sql(sql).execute(db.pool()).await?;
    }
    let logs = Logs::default();
    let writer = logs.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    let _guard = crate::log_capture::capture_logs(subscriber);
    let schedule = Schedule::default();
    schedule.record(CHAIN, RunMode::Redo, 3);

    let mut blocker = db.pool().begin().await?;
    sqlx::query("DROP INDEX normalized_events_v2_key_probe_idx")
        .execute(&mut *blocker)
        .await?;
    let short_lock_wait = Timeouts {
        lock: Duration::from_millis(200),
        ..TIMEOUTS
    };
    let now = Instant::now();
    assert!(!schedule.flush(db.pool(), CHAIN, short_lock_wait, now).await);
    let returned = Instant::now();
    assert_eq!((logs.count(FAILED), logs.count("lock timeout")), (1, 1));
    blocker.rollback().await?;

    // A batch in between does not cut the wait short.
    schedule.record(CHAIN, RunMode::Redo, 3);
    assert!(!schedule.due(CHAIN, now + Duration::from_secs(60)));
    let later = returned + Duration::from_secs(60);
    assert!(schedule.flush(db.pool(), CHAIN, TIMEOUTS, later).await);
    assert!(!schedule.due(CHAIN, later));

    schedule.record(CHAIN, RunMode::Redo, 3);
    assert!(schedule.due(CHAIN, now));
    sqlx::query("DROP INDEX normalized_events_v2_key_probe_idx")
        .execute(db.pool())
        .await?;
    assert!(!schedule.flush(db.pool(), CHAIN, TIMEOUTS, later).await);
    assert_eq!((logs.count(FAILED), logs.count("does not exist")), (2, 1));

    let later = Instant::now() + Duration::from_secs(60);
    schedule.start_batch(CHAIN, RunMode::Redo);
    assert!(schedule.due(CHAIN, later));
    schedule.start_batch(CHAIN, RunMode::Normal);
    assert!(!schedule.due(CHAIN, later));
    db.cleanup().await?;
    Ok(())
}
