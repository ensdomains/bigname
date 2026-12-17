use anyhow::Result as AnyResult;
use sqlx::postgres::PgPoolOptions;

use super::*;
use crate::{
    ErrorKind,
    test_chain::{self, Tamper, TestChain},
};

/// The database is never reachable: a first batch that waits touches it neither to read nor to
/// store, so the test needs no server and a batch that did not wait would fail on the connection.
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

    let error = engine
        .run_batch(BatchRequest {
            chain_id: "ethereum-sepolia".to_owned(),
            sources: vec![source],
            cursors: Vec::new(),
            redo_range: None,
            resume_current: None,
        })
        .await
        .expect_err("a start above the finalized block must wait");

    assert_eq!(error.kind(), ErrorKind::Transient);
    let message = error.to_string();
    assert!(message.contains("starts at block 100"), "{message}");
    assert!(message.contains("finalized block 99"), "{message}");
    assert!(message.contains("stores nothing"), "{message}");
    assert_eq!(node.counts.get("eth_getLogs"), 0);
    Ok(())
}
