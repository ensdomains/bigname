//! `phase_runner_chain_consecutive_retries` of a supervised `run`, read from its metrics listener.
//!
//! | Input | Expected | Test |
//! | --- | --- | --- |
//! | A post-Live read fails in three attempts in a row, then passes | The gauge climbs to 3 although every phase completed a batch in each attempt and each attempt outlasted the maximum backoff, then reads 0 while the chain runs on | `post_live_failures_count_until_a_live_round_completes` |
//! | A start-up lock is held, then the chain stops on a data error | The gauge climbs while the lock is held, then reads 0 | `start_up_retries_count_until_the_chain_stops` |
//! | A start-up lock is held, then the chain's task panics | The same | `start_up_retries_count_until_the_chain_panics` |

use std::{
    io::{Read, Write},
    net::SocketAddr,
};

use tokio::{sync::Semaphore, task::JoinHandle};

use super::*;

const DEADLINE: Duration = Duration::from_secs(20);

#[tokio::test]
async fn post_live_failures_count_until_a_live_round_completes() -> Result<()> {
    let chain_id = "retry-gauge-post-live";
    let scratch = ScratchDatabase::create("phase_runner_retry_gauge_post_live").await?;
    seed_identified_lineage(scratch.pool(), chain_id, 3).await?;
    let heads = HeadMarkers {
        latest: BlockMarker::new(3, format!("{chain_id}-block-3"))?,
        safe: Some(BlockMarker::new(2, format!("{chain_id}-block-2"))?),
        finalized: Some(BlockMarker::new(1, format!("{chain_id}-block-1"))?),
    };
    let entered = Arc::new(Notify::new());
    let rounds = Arc::new(Semaphore::new(0));
    let phases = continuous_complete_phase_set(heads, Arc::default())?;
    let runner = runner(
        scratch.runner(),
        phases,
        available_capacity(),
        "retry-gauge",
    )?
    .with_after_required_redo_catch_up({
        let (entered, rounds) = (Arc::clone(&entered), Arc::clone(&rounds));
        move || {
            let (entered, rounds) = (Arc::clone(&entered), Arc::clone(&rounds));
            async move {
                entered.notify_one();
                rounds
                    .acquire()
                    .await
                    .expect("the round semaphore stays open")
                    .forget();
            }
        }
    });
    let mut chain = chain(chain_id)?;
    chain.verify_before_live = true;
    let run = MeteredRun::start(&scratch, runner, chain).await?;
    run.wait_for_retries(chain_id, |retries| retries == 0)
        .await?;

    for failed_attempts in 1..=3 {
        entered.notified().await;
        let mut holder = scratch.pool().begin().await?;
        sqlx::query("LOCK TABLE chain_phase_state IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *holder)
            .await?;
        rounds.add_permits(1);
        cancel_the_required_redo_read(scratch.pool()).await?;
        holder.rollback().await?;
        run.wait_for_retries(chain_id, |retries| retries == failed_attempts)
            .await?;
    }

    entered.notified().await;
    rounds.add_permits(Semaphore::MAX_PERMITS / 2);
    run.wait_for_retries(chain_id, |retries| retries == 0)
        .await?;
    assert!(!run.task.is_finished());
    run.stop().await?;
    scratch.cleanup().await
}

#[tokio::test]
async fn start_up_retries_count_until_the_chain_stops() -> Result<()> {
    start_up_retries_end_with_the_chain("retry-gauge-start-up", "failed", || {
        Err(RunnerError::data_integrity("bad source count"))
    })
    .await
}

#[tokio::test]
async fn start_up_retries_count_until_the_chain_panics() -> Result<()> {
    start_up_retries_end_with_the_chain("retry-gauge-panic", "running", || {
        panic!("a bug in Ingest")
    })
    .await
}

async fn start_up_retries_end_with_the_chain(
    chain_id: &str,
    left: &str,
    ingest: fn() -> RunnerResult<PhaseBatchOutcome>,
) -> Result<()> {
    let scratch = ScratchDatabase::create("phase_runner_retry_gauge_start_up").await?;
    let phases = phase_set_replacing(
        PhaseName::Ingest,
        Arc::new(FunctionPhase {
            name: PhaseName::Ingest,
            handler: Arc::new(move |_| ingest()),
        }),
    )?;
    let runner = runner(
        scratch.runner(),
        phases,
        available_capacity(),
        "retry-gauge",
    )?;
    let held = PhaseLock::acquire(
        scratch.writer_connect_options(),
        chain_id,
        PhaseName::Ingest,
    )
    .await?;
    let run = MeteredRun::start(&scratch, runner, chain(chain_id)?).await?;

    run.wait_for_retries(chain_id, |retries| retries >= 3)
        .await?;
    held.release().await?;
    run.wait_for_retries(chain_id, |retries| retries == 0)
        .await?;
    wait_for_phase_status(scratch.pool(), chain_id, PhaseName::Ingest, left).await?;
    assert!(!run.task.is_finished());
    run.stop().await?;
    scratch.cleanup().await
}

struct MeteredRun {
    task: JoinHandle<RunnerResult<()>>,
    cancellation: CancellationToken,
    address: SocketAddr,
    feed: RunnerMetricsFeed,
}

impl MeteredRun {
    async fn start(
        scratch: &ScratchDatabase,
        runner: PhaseRunner,
        chain: ChainConfig,
    ) -> Result<Self> {
        let cancellation = CancellationToken::new();
        let feed = RunnerMetricsFeed::default();
        feed.seed_chain(&chain.chain_id);
        let address = phase_runner::metrics::start(
            "127.0.0.1:0".parse()?,
            scratch.pool().clone(),
            cancellation.clone(),
            900,
            RunnerLoopHeartbeat::default(),
            RunnerPhaseProgress::default(),
            feed.clone(),
        )
        .await?;
        let runtime = RuntimeConfig::new(
            "retry-gauge",
            vec![chain],
            CapacityConfig::default(),
            test_timing(),
        )?;
        let runner = Arc::new(runner.with_metrics_feed(feed.clone()));
        let stop = cancellation.clone();
        let task = tokio::spawn(async move { runner.run(&runtime, stop).await.map(drop) });
        Ok(Self {
            task,
            cancellation,
            address,
            feed,
        })
    }

    async fn wait_for_retries(&self, chain_id: &str, expected: impl Fn(u64) -> bool) -> Result<()> {
        let mut last = None;
        let reached = tokio::time::timeout(DEADLINE, async {
            loop {
                // Refreshes the listener now instead of at its next tick.
                self.feed.batch_committed();
                last = retries(&scrape(self.address).await?, chain_id);
                if last.is_some_and(&expected) {
                    return Ok::<_, anyhow::Error>(());
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        reached.with_context(|| format!("the retry gauge last read {last:?}"))?
    }

    async fn stop(self) -> Result<()> {
        self.cancellation.cancel();
        Ok(tokio::time::timeout(DEADLINE, self.task).await???)
    }
}

/// The first post-Live read of `chain_phase_state` waits on the held table. The metrics refresh can
/// wait on it too, so the read is picked by a column only it names.
async fn cancel_the_required_redo_read(pool: &sqlx::PgPool) -> Result<()> {
    tokio::time::timeout(DEADLINE, async {
        loop {
            let cancelled: Option<bool> = sqlx::query_scalar(
                "SELECT pg_cancel_backend(pid) FROM pg_stat_activity
                 WHERE datname = current_database() AND wait_event_type = 'Lock'
                   AND query LIKE '%redo_requested_from_block_number%'
                   AND pid <> pg_backend_pid()
                 LIMIT 1",
            )
            .fetch_optional(pool)
            .await?;
            if cancelled == Some(true) {
                return Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .context("no required-redo read waited on the held table")?
}

fn retries(body: &str, chain_id: &str) -> Option<u64> {
    let series = format!("phase_runner_chain_consecutive_retries{{chain=\"{chain_id}\"}} ");
    body.lines()
        .find_map(|line| line.strip_prefix(&series))
        .and_then(|value| value.parse().ok())
}

async fn scrape(address: SocketAddr) -> Result<String> {
    tokio::task::spawn_blocking(move || {
        let mut stream = std::net::TcpStream::connect(address)?;
        stream
            .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")?;
        let mut response = String::new();
        stream.read_to_string(&mut response)?;
        Ok::<_, anyhow::Error>(response)
    })
    .await?
}
