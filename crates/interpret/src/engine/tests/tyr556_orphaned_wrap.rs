//! A block that wraps names with an empty first label is orphaned and replaced by an empty block,
//! as `search_redo.rs` orphans wrap blocks. The redo removes the wraps' events. A path-only
//! surface first named by the registry keeps that earlier anchor. One named only by the wrap is
//! left orphaned, as any surface whose only anchoring observation is gone.
use super::*;

async fn fixture() -> TestResult<TestDatabase> {
    let db = database("interpret_tyr556_orphaned_wrap").await?;
    sync_schema_v2_repository(
        db.pool(),
        &load_repository(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../manifests/sepolia"),
        )?,
    )
    .await?;
    sqlx::query(
        "INSERT INTO chain_lineage(chain_id,block_hash,block_number,block_timestamp,canonicality_state)
         SELECT $1,'0x'||lpad(to_hex(n+1),64,'0'),n,to_timestamp(n),'canonical'
         FROM generate_series($2::bigint,$3::bigint) n",
    )
    .bind(CHAIN)
    .bind(SETUP_BLOCK)
    .bind(SETUP_BLOCK + 2)
    .execute(db.pool())
    .await?;
    Ok(db)
}

fn tyr556_node(parent: B256, labelhash: B256) -> B256 {
    keccak256([parent.as_slice(), labelhash.as_slice()].concat())
}

async fn tyr556_new_owner(
    pool: &PgPool,
    index: i64,
    parent: B256,
    labelhash: B256,
) -> TestResult<B256> {
    insert_log(
        pool,
        SETUP_BLOCK,
        index,
        ENS_REGISTRY,
        ens_registry::NewOwner {
            node: parent,
            label: labelhash,
            owner: OWNER.parse()?,
        }
        .encode_log_data(),
    )
    .await?;
    Ok(tyr556_node(parent, labelhash))
}

async fn tyr556_wrap(pool: &PgPool, index: i64, node: B256, name: &[u8]) -> TestResult {
    insert_log(
        pool,
        SETUP_BLOCK + 1,
        index,
        NAME_WRAPPER,
        NameWrapped {
            node,
            name: name.to_vec().into(),
            owner: OWNER.parse()?,
            fuses: 0,
            expiry: 2_000_000_000,
        }
        .encode_log_data(),
    )
    .await
}

fn tyr556_request(resume: Option<Marker>, mode: RunMode) -> BatchRequest {
    BatchRequest {
        chain_id: CHAIN.into(),
        from_block: if matches!(mode, RunMode::Redo) {
            SETUP_BLOCK + 1
        } else {
            SETUP_BLOCK
        },
        to_block: SETUP_BLOCK + 2,
        resume_current: resume,
        mode,
    }
}

async fn tyr556_surface(
    pool: &PgPool,
    node: B256,
) -> TestResult<(String, i64, Option<String>, Vec<String>)> {
    Ok(sqlx::query_as(
        "SELECT canonicality_state::text, block_number, raw_name, labelhashes
         FROM name_surfaces WHERE logical_name_id = $1",
    )
    .bind(format!("ens:{node:#x}"))
    .fetch_one(pool)
    .await?)
}

fn tyr556_words(path: &[B256]) -> Vec<String> {
    path.iter().map(|word| format!("{word:#x}")).collect()
}

#[tokio::test]
async fn tyr556_orphaned_wrap_of_an_empty_label_keeps_only_surviving_anchors() -> TestResult {
    let db = fixture().await?;
    let pool = db.pool();
    for offset in [0, 1] {
        insert_transaction(pool, SETUP_BLOCK + offset, NAME_WRAPPER).await?;
    }
    let eth = tyr556_new_owner(pool, 0, B256::ZERO, keccak256(b"eth")).await?;
    let bob = tyr556_new_owner(pool, 1, eth, keccak256(b"bob")).await?;
    let registered = tyr556_new_owner(pool, 2, bob, B256::ZERO).await?;
    let unregistered = tyr556_node(tyr556_node(eth, keccak256(b"alice")), B256::ZERO);
    tyr556_wrap(pool, 0, registered, b"\x00\x03bob\x03eth\x00").await?;
    tyr556_wrap(pool, 1, unregistered, b"\x00\x05alice\x03eth\x00").await?;
    Engine::new(pool.clone())
        .run_batch(tyr556_request(None, RunMode::Normal))
        .await?;
    let registered_path = tyr556_words(&[B256::ZERO, keccak256(b"bob"), keccak256(b"eth")]);
    let unregistered_path = tyr556_words(&[B256::ZERO, keccak256(b"alice"), keccak256(b"eth")]);
    let (_, block, raw, path) = tyr556_surface(pool, registered).await?;
    assert_eq!(
        (block, raw, path),
        (SETUP_BLOCK, None, registered_path.clone())
    );
    let (_, block, raw, path) = tyr556_surface(pool, unregistered).await?;
    assert_eq!(
        (block, raw, path),
        (SETUP_BLOCK + 1, None, unregistered_path.clone())
    );

    // Retain raw facts, orphan the wrap block and admit an empty replacement block.
    sqlx::query("UPDATE chain_lineage SET canonicality_state='orphaned' WHERE block_number=$1")
        .bind(SETUP_BLOCK + 1)
        .execute(pool)
        .await?;
    sqlx::query("INSERT INTO chain_lineage(chain_id,block_hash,block_number,block_timestamp,canonicality_state) VALUES ($1,'replacement-' || $2, $2,to_timestamp($2),'canonical')")
        .bind(CHAIN)
        .bind(SETUP_BLOCK + 1)
        .execute(pool)
        .await?;
    let engine = Engine::new(pool.clone());
    let mut marker = None;
    let mut complete = false;
    for _ in 0..8 {
        let out = engine
            .run_batch(tyr556_request(marker.clone(), RunMode::Redo))
            .await?;
        if out.complete {
            complete = true;
            break;
        }
        marker = Some(out.current);
    }
    assert!(complete, "the redo completes");

    let wrapper_events: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM normalized_events
         WHERE source_family = 'ens_v1_wrapper_l1' AND block_number = $1",
    )
    .bind(SETUP_BLOCK + 1)
    .fetch_one(pool)
    .await?;
    assert_eq!(wrapper_events, 0, "the orphaned wraps leave no event");
    assert_eq!(
        tyr556_surface(pool, registered).await?,
        ("canonical".into(), SETUP_BLOCK, None, registered_path)
    );
    assert_eq!(
        tyr556_surface(pool, unregistered).await?,
        ("orphaned".into(), SETUP_BLOCK + 1, None, unregistered_path)
    );
    // Label preimages are label-hash facts without canonicality: the orphaned wraps' rows stay.
    for label in [b"alice".as_slice(), b"bob".as_slice(), b"eth".as_slice()] {
        let stored: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM label_preimages WHERE labelhash = $1 AND raw_label = $2",
        )
        .bind(format!("{:#x}", keccak256(label)))
        .bind(label)
        .fetch_one(pool)
        .await?;
        assert_eq!(stored, 1, "{}", String::from_utf8_lossy(label));
    }
    let empty_label: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM label_preimages WHERE labelhash = $1 OR raw_label = ''::bytea",
    )
    .bind(format!("{:#x}", B256::ZERO))
    .fetch_one(pool)
    .await?;
    assert_eq!(empty_label, 0, "the empty label has no preimage");
    db.cleanup().await?;
    Ok(())
}
