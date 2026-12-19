use anyhow::Result as AnyResult;
use sqlx::postgres::PgPoolOptions;

use super::*;
use crate::{
    ErrorKind,
    test_chain::{self, Tamper, TestChain},
};

/// The database is unreachable: a batch that waits touches it neither to read nor to store.
#[tokio::test]
async fn a_first_sepolia_batch_above_the_finalized_block_waits_and_stores_nothing() -> AnyResult<()>
{
    let unreachable = PgPoolOptions::new().connect_lazy("postgres://bigname@127.0.0.1:1/closed")?;
    let engine = Engine::new(unreachable);
    let node = test_chain::serve(TestChain::synthetic(99, 12, 3), Tamper::FinalizedAt(99)).await?;
    let source = SourceDescriptor {
        key: "drpc-intake".to_owned(),
        kind: "drpc".to_owned(),
        start_block: 100,
        endpoint: node.endpoint,
        recorded_genesis: None,
    };

    // The runner stores a source's cursor before its first batch, so its request carries one with
    // nothing processed.
    let bound_cursor = SourceCursor {
        key: source.key.clone(),
        next_block: 100,
        target_block: None,
        last_processed: None,
        redo_loaded_boundary: None,
    };
    for cursors in [Vec::new(), vec![bound_cursor]] {
        let error = engine
            .run_batch(BatchRequest {
                chain_id: "ethereum-sepolia".to_owned(),
                sources: vec![source.clone()],
                cursors,
                redo_range: None,
                resume_current: None,
            })
            .await
            .expect_err("a start above the finalized block must wait");

        assert_eq!(error.kind(), ErrorKind::Transient);
        let message = error.to_string();
        assert!(message.contains("starts at block 100"), "{message}");
        assert!(message.contains("finalized block 99"), "{message}");
    }
    assert_eq!(node.counts.get("eth_getLogs"), 0);
    Ok(())
}
