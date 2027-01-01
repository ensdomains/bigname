//! New entries of a GIN index wait in a pending list that every lookup reads whole. The runner
//! flushes the list of the lookahead loader's ENSv2 key index between the batches of a redo.
use super::*;

const INDEX: &str = "normalized_events_v2_key_probe_idx";
const DENSE_EVENTS: i64 = 2_000;

/// The production Interpret phase, one block per batch. Every batch that interprets ENSv2 logs
/// also inserts `DENSE_EVENTS` ENSv2 events, as a dense range does.
struct DenseInterpret {
    inner: InterpretPhase,
    pool: PgPool,
    /// What one key lookup reads at the start of each batch, where the loader makes its own.
    lookups: Mutex<Vec<i64>>,
}

impl Phase for DenseInterpret {
    fn name(&self) -> PhaseName {
        PhaseName::Interpret
    }

    fn run_batch(&self, context: PhaseContext) -> PhaseFuture<'_> {
        Box::pin(async move {
            let failed = |error: anyhow::Error| RunnerError::data_integrity(format!("{error:#}"));
            let buffers = lookup_buffers(&self.pool).await.map_err(failed)?;
            self.lookups.lock().expect("lookups lock").push(buffers);
            let outcome = self.inner.run_batch(context).await?;
            let through = outcome.progress().current.as_ref().map(|at| at.number);
            if let Some(block @ 1..=2) = through {
                insert_dense_events(&self.pool, block, DENSE_EVENTS)
                    .await
                    .map_err(failed)?;
            }
            Ok(outcome)
        })
    }

    fn has_after_progress_work(&self, chain_id: &str) -> bool {
        self.inner.has_after_progress_work(chain_id)
    }

    fn after_progress_recorded(&self, chain_id: &str) -> AfterProgressFuture<'_> {
        self.inner.after_progress_recorded(chain_id)
    }
}

async fn insert_dense_events(pool: &PgPool, block: i64, events: i64) -> Result<()> {
    sqlx::query(
        "INSERT INTO normalized_events (
             event_identity, namespace, event_kind, source_family, manifest_version, chain_id,
             raw_fact_ref, derivation_kind, canonicality_state, after_state
         )
         SELECT format('dense-%s-%s', $1, n), 'ens', 'TokenResourceLinked', 'ens_v2_registry_l1',
                1, 'dense-chain',
                jsonb_build_object('state_scope', format('0x60:-:%s:-:TokenResource',
                    encode(sha256(format('token-%s-%s', $1, n)::bytea), 'hex'))),
                'ens_v2_registry_resource_surface', 'canonical',
                jsonb_build_object('resource',
                    encode(sha256(format('resource-%s-%s', $1, n)::bytea), 'hex'))
         FROM generate_series(1, $2) n",
    )
    .bind(block)
    .bind(events)
    .execute(pool)
    .await?;
    Ok(())
}

/// The buffers one lookup of an absent key reads in the index. `ANALYZE` keeps the planner on the
/// index and leaves the pending list as it is.
async fn lookup_buffers(pool: &PgPool) -> Result<i64> {
    let mut transaction = pool.begin().await?;
    sqlx::query("ANALYZE normalized_events")
        .execute(&mut *transaction)
        .await?;
    for setting in ["enable_seqscan", "enable_indexscan"] {
        sqlx::query("SELECT set_config($1, 'off', true)")
            .bind(setting)
            .execute(&mut *transaction)
            .await?;
    }
    let (keys, predicate): (String, String) = sqlx::query_as(
        "SELECT pg_get_indexdef(indexrelid, 1, false), pg_get_expr(indpred, indrelid)
         FROM pg_index WHERE indexrelid = to_regclass($1)",
    )
    .bind(INDEX)
    .fetch_one(&mut *transaction)
    .await?;
    let plan: Value = sqlx::query_scalar(&format!(
        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) SELECT FROM normalized_events
         WHERE {keys} @> ARRAY['absent'] AND {predicate}"
    ))
    .fetch_one(&mut *transaction)
    .await?;
    let scan = &plan[0]["Plan"]["Plans"][0];
    anyhow::ensure!(scan["Index Name"] == INDEX, "unexpected plan: {plan}");
    let buffers = |name: &str| scan[name].as_i64().context("buffer count");
    Ok(buffers("Shared Hit Blocks")? + buffers("Shared Read Blocks")?)
}

/// ENSv2 logs in blocks 1 and 2, and a block 3 without a log.
async fn seed_through_empty_block_3(pool: &PgPool, chain: &str) -> Result<()> {
    seed_v2_lifecycle_fixture(pool, chain).await?;
    sqlx::query(
        "INSERT INTO chain_lineage (
             chain_id, block_hash, parent_hash, block_number, block_timestamp, canonicality_state
         ) VALUES ($1, $2, $3, 3, to_timestamp(3), 'canonical')",
    )
    .bind(chain)
    .bind(block_hash(chain, 3))
    .bind(block_hash(chain, 2))
    .execute(pool)
    .await?;
    Ok(())
}

/// Batches 1 and 2 write ENSv2 events. Only batch 1 is followed by a statistics refresh, so the
/// flush after batch 2 does not depend on one.
#[tokio::test]
async fn a_key_lookup_reads_no_more_after_a_dense_redo_batch() -> Result<()> {
    let scratch = ScratchDatabase::create("production_interpret_pending_list").await?;
    let chain = "interpret-pending-list";
    seed_through_empty_block_3(scratch.pool(), chain).await?;
    run_engine(scratch.pool(), chain, 0, 3, InterpretRunMode::Normal).await?;
    PhaseStore::new(scratch.runner().pool().clone())
        .initialize_chain(chain)
        .await?;
    seed_completed_phase_extent_at(scratch.pool(), chain, 3, INTERPRETER_CONTENT_HASH).await?;
    // Enough entries outside the pending list for the planner to prefer the index.
    insert_dense_events(scratch.pool(), 0, 10 * DENSE_EVENTS).await?;
    sqlx::query("SELECT gin_clean_pending_list($1::regclass)")
        .bind(INDEX)
        .execute(scratch.pool())
        .await?;

    let capacity = CapacityConfig {
        interpret_blocks_per_batch: std::num::NonZeroU32::MIN,
        ..CapacityConfig::default()
    };
    let phase = Arc::new(DenseInterpret {
        inner: InterpretPhase::from_capacity(scratch.runner().pool().clone(), &capacity),
        pool: scratch.pool().clone(),
        lookups: Mutex::default(),
    });
    let (result, logs) =
        redo_through(&scratch, chain, 3, phase.clone(), CancellationToken::new()).await?;
    result?;
    let lookups = phase.lookups.lock().expect("lookups lock").clone();
    assert_eq!(
        lookups.len(),
        4,
        "one lookup before each batch: {lookups:?}"
    );
    assert!(
        lookups.iter().all(|buffers| *buffers <= 10),
        "a lookup reads the entries the redo has just written: {lookups:?}"
    );
    assert_eq!(logs.matches(REFRESHED).count(), 2, "{logs}");
    drop(phase);
    scratch.cleanup().await
}

/// The service keeps one engine for a redo and for the runs after it. A flush the redo left
/// waiting ends with the redo, whichever way the next run's batch goes.
#[tokio::test]
async fn a_run_after_a_redo_does_not_flush() -> Result<()> {
    let scratch = ScratchDatabase::create("production_interpret_pending_list_after").await?;
    let chain = "interpret-pending-list-after";
    seed_through_empty_block_3(scratch.pool(), chain).await?;
    run_engine(scratch.pool(), chain, 0, 2, InterpretRunMode::Normal).await?;

    let engine = Engine::new(scratch.pool().clone());
    let request = |to_block, resumed: bool, mode| BatchRequest {
        chain_id: chain.to_owned(),
        from_block: 0,
        to_block,
        resume_current: resumed.then(|| Marker {
            number: 2,
            hash: block_hash(chain, 2),
        }),
        mode,
    };
    for (case, next) in [
        ("no block left", request(2, true, InterpretRunMode::Normal)),
        (
            "flags only",
            request(2, false, InterpretRunMode::RecomputeFlags),
        ),
        ("a new block", request(3, true, InterpretRunMode::Normal)),
    ] {
        engine
            .run_batch(request(2, false, InterpretRunMode::Redo))
            .await?;
        assert!(engine.pending_list_flush_due(chain), "{case}");
        engine.run_batch(next).await?;
        assert!(!engine.pending_list_flush_due(chain), "{case}");
    }
    drop(engine);
    scratch.cleanup().await
}
