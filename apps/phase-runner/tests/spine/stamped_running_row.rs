use super::redo_overtaken_by_reorg::{TIP, chain_settled_by_supervisor_start, run_supervisor_once};
use super::*;

/// A supervisor killed inside a phase leaves the row `running`, and `phase-runner rewind` can run
/// next. The rewind's stamp has to land on that row: skipping it would leave the rows of the
/// replaced block as they were. A running Verify stands at or below the finalized block, which a
/// head publication cannot replace, so it is not stamped.
///
/// This guards `CREATE_STAMP`, which reads no status. The rewind over an interrupted flag
/// recomputation is in `recompute_stamped_by_reorg.rs`.
#[tokio::test]
async fn a_rewind_after_a_killed_run_records_the_redo_on_the_running_row() -> Result<()> {
    let chain_id = "rewind-stamps-running-row";
    let scratch = chain_settled_by_supervisor_start(chain_id).await?;
    let pool = scratch.pool();
    let finalized = BlockMarker::new(TIP - 1, format!("{chain_id}-block-{}", TIP - 1))?;
    let heads = |latest| HeadMarkers {
        latest,
        safe: Some(finalized.clone()),
        finalized: Some(finalized.clone()),
    };
    publish_heads(
        pool,
        chain_id,
        &heads(BlockMarker::new(TIP, format!("{chain_id}-block-{TIP}"))?),
    )
    .await?;
    set_phase_extent(pool, chain_id, PhaseName::Verify, TIP - 1).await?;
    sqlx::query(
        "UPDATE chain_phase_state SET phase_status = 'running', finished_at = NULL
         WHERE chain_id = $1 AND phase_name IN ('interpret', 'verify')",
    )
    .bind(chain_id)
    .execute(pool)
    .await?;

    phase_runner::rewind::rewind_to_ancestor(&scratch.runner(), chain_id, finalized.clone())
        .await?;
    type Row = (
        String,
        bool,
        Option<String>,
        Option<i64>,
        Option<i64>,
        Option<String>,
    );
    let rows: Vec<Row> = sqlx::query_as(
        "SELECT phase_name, redo_in_progress, redo_mode, redo_from_block_number,
                redo_to_block_number, redo_previous_phase_status
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name IN ('interpret', 'verify') ORDER BY phase_name",
    )
    .bind(chain_id)
    .fetch_all(pool)
    .await?;
    assert_eq!(
        rows,
        [
            (
                "interpret".to_owned(),
                true,
                Some("redo".to_owned()),
                Some(TIP),
                Some(TIP),
                Some("running".to_owned()),
            ),
            ("verify".to_owned(), false, None, None, None, None),
        ]
    );

    let replacement = format!("{chain_id}-replacement-{TIP}");
    sqlx::query(
        "INSERT INTO chain_lineage (
             chain_id, block_hash, parent_hash, block_number, block_timestamp, canonicality_state
         )
         VALUES ($1, $2, $3, $4, to_timestamp($4), 'observed')",
    )
    .bind(chain_id)
    .bind(&replacement)
    .bind(&finalized.hash)
    .bind(TIP)
    .execute(pool)
    .await?;
    publish_heads(
        pool,
        chain_id,
        &heads(BlockMarker::new(TIP, replacement.clone())?),
    )
    .await?;
    run_supervisor_once(&scratch, chain_id).await?;
    let interpret: (String, bool, Option<String>) = sqlx::query_as(
        "SELECT phase_status, redo_in_progress, current_block_hash
         FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'interpret'",
    )
    .bind(chain_id)
    .fetch_one(pool)
    .await?;
    assert_eq!(
        interpret,
        ("completed".to_owned(), false, Some(replacement))
    );
    scratch.cleanup().await
}
