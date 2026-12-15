//! A block that wraps names with an empty first label is orphaned and replaced by an empty block,
//! as `search_redo.rs` orphans wrap blocks. The redo removes the wraps' events. A path-only
//! surface first named by the registry keeps that earlier anchor. One named only by the wrap is
//! left orphaned, as any surface whose only anchoring observation is gone.
//!
//! In three batches committed one after another, the registry's path-only surface of a zero-label
//! node keeps its first anchor through the wrap of that node, and a later subname is named by path.
use super::*;

async fn fixture() -> TestResult<TestDatabase> {
    let db = database("interpret_wrapped_empty_label").await?;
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

fn node_under(parent: B256, labelhash: B256) -> B256 {
    keccak256([parent.as_slice(), labelhash.as_slice()].concat())
}

async fn new_owner(pool: &PgPool, index: i64, parent: B256, labelhash: B256) -> TestResult<B256> {
    new_owner_at(pool, SETUP_BLOCK, index, parent, labelhash).await
}

async fn new_owner_at(
    pool: &PgPool,
    block: i64,
    index: i64,
    parent: B256,
    labelhash: B256,
) -> TestResult<B256> {
    insert_log(
        pool,
        block,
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
    Ok(node_under(parent, labelhash))
}

async fn wrap(pool: &PgPool, index: i64, node: B256, name: &[u8]) -> TestResult {
    wrap_at(pool, SETUP_BLOCK + 1, index, node, name).await
}

async fn wrap_at(pool: &PgPool, block: i64, index: i64, node: B256, name: &[u8]) -> TestResult {
    insert_log(
        pool,
        block,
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

fn request(resume: Option<Marker>, mode: RunMode) -> BatchRequest {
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

async fn surface(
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

fn labelhash_words(path: &[B256]) -> Vec<String> {
    path.iter().map(|word| format!("{word:#x}")).collect()
}

#[tokio::test]
async fn orphaned_wrap_of_an_empty_label_keeps_only_surviving_anchors() -> TestResult {
    let db = fixture().await?;
    let pool = db.pool();
    for offset in [0, 1] {
        insert_transaction(pool, SETUP_BLOCK + offset, NAME_WRAPPER).await?;
    }
    let eth = new_owner(pool, 0, B256::ZERO, keccak256(b"eth")).await?;
    let bob = new_owner(pool, 1, eth, keccak256(b"bob")).await?;
    let registered = new_owner(pool, 2, bob, B256::ZERO).await?;
    let unregistered = node_under(node_under(eth, keccak256(b"alice")), B256::ZERO);
    wrap(pool, 0, registered, b"\x00\x03bob\x03eth\x00").await?;
    wrap(pool, 1, unregistered, b"\x00\x05alice\x03eth\x00").await?;
    Engine::new(pool.clone())
        .run_batch(request(None, RunMode::Normal))
        .await?;
    let registered_path = labelhash_words(&[B256::ZERO, keccak256(b"bob"), keccak256(b"eth")]);
    let unregistered_path = labelhash_words(&[B256::ZERO, keccak256(b"alice"), keccak256(b"eth")]);
    let (_, block, raw, path) = surface(pool, registered).await?;
    assert_eq!(
        (block, raw, path),
        (SETUP_BLOCK, None, registered_path.clone())
    );
    let (_, block, raw, path) = surface(pool, unregistered).await?;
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
            .run_batch(request(marker.clone(), RunMode::Redo))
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
        surface(pool, registered).await?,
        ("canonical".into(), SETUP_BLOCK, None, registered_path)
    );
    assert_eq!(
        surface(pool, unregistered).await?,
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

async fn surface_rows(pool: &PgPool, node: B256) -> TestResult<i64> {
    Ok(
        sqlx::query_scalar("SELECT count(*) FROM name_surfaces WHERE namehash = $1")
            .bind(format!("{node:#x}"))
            .fetch_one(pool)
            .await?,
    )
}

/// Batch 1 names a zero-label node through the registry, batch 2 wraps it, batch 3 wraps a
/// subname whose name carries the empty label in the middle. Each batch is one block, committed
/// by its own `run_batch` that resumes from the previous marker, as the runner does.
#[tokio::test]
async fn wrap_in_a_later_batch_keeps_the_registry_anchor_and_names_its_subname() -> TestResult {
    let db = fixture().await?;
    let pool = db.pool();
    for offset in [0, 1, 2] {
        insert_transaction(pool, SETUP_BLOCK + offset, NAME_WRAPPER).await?;
    }
    let eth = new_owner(pool, 0, B256::ZERO, keccak256(b"eth")).await?;
    let bob = new_owner(pool, 1, eth, keccak256(b"bob")).await?;
    let node = new_owner(pool, 2, bob, B256::ZERO).await?;
    wrap(pool, 0, node, b"\x00\x03bob\x03eth\x00").await?;
    let child = new_owner_at(pool, SETUP_BLOCK + 2, 0, node, keccak256(b"child")).await?;
    wrap_at(
        pool,
        SETUP_BLOCK + 2,
        1,
        child,
        b"\x05child\x00\x03bob\x03eth\x00",
    )
    .await?;
    let path = [B256::ZERO, keccak256(b"bob"), keccak256(b"eth")];
    let child_path = labelhash_words(&[keccak256(b"child"), path[0], path[1], path[2]]);
    let path = labelhash_words(&path);
    let engine =
        Engine::new(pool.clone()).with_blocks_per_batch(NonZeroU32::new(1).expect("one block"));
    let request = |resume: Option<Marker>| BatchRequest {
        chain_id: CHAIN.into(),
        from_block: SETUP_BLOCK,
        to_block: SETUP_BLOCK + 2,
        resume_current: resume,
        mode: RunMode::Normal,
    };

    let first = engine.run_batch(request(None)).await?.current;
    assert_eq!(first.number, SETUP_BLOCK, "batch 1 is the registry block");
    assert_eq!(
        surface(pool, node).await?,
        ("canonical".into(), SETUP_BLOCK, None, path.clone()),
        "the registry names the node by path before the wrap's batch"
    );

    let second = engine.run_batch(request(Some(first))).await?.current;
    assert_eq!(second.number, SETUP_BLOCK + 1, "batch 2 is the wrap block");
    assert_eq!(
        surface(pool, node).await?,
        ("canonical".into(), SETUP_BLOCK, None, path.clone()),
        "the wrap keeps the registry's anchor, path and missing raw name"
    );
    assert_eq!(surface_rows(pool, node).await?, 1);
    let wraps: Vec<serde_json::Value> = sqlx::query_scalar(
        "SELECT after_state FROM normalized_events
         WHERE source_family = 'ens_v1_wrapper_l1' AND event_kind = $1
           AND block_number = $2 AND logical_name_id = $3",
    )
    .bind(bigname_adapters::schema_v2::seam::TOKEN_CONTROL_TRANSFERRED_EVENT_KIND)
    .bind(SETUP_BLOCK + 1)
    .bind(format!("ens:{node:#x}"))
    .fetch_all(pool)
    .await?;
    assert_eq!(wraps.len(), 1, "{wraps:?}");
    assert_eq!(
        wraps[0][bigname_adapters::schema_v2::seam::NAME_IDENTITY_OBSERVED_KEY],
        true,
        "{}",
        wraps[0]
    );
    assert_eq!(
        wraps[0]["labelhashes"],
        serde_json::json!(path),
        "{}",
        wraps[0]
    );

    let third = engine.run_batch(request(Some(second))).await?.current;
    assert_eq!(
        third.number,
        SETUP_BLOCK + 2,
        "batch 3 is the subname block"
    );
    assert_eq!(
        surface(pool, child).await?,
        ("canonical".into(), SETUP_BLOCK + 2, None, child_path),
        "the subname is named by its path"
    );
    assert_eq!(surface_rows(pool, child).await?, 1);
    assert_eq!(
        surface(pool, node).await?,
        ("canonical".into(), SETUP_BLOCK, None, path),
        "the subname leaves the node's row as it was"
    );
    db.cleanup().await?;
    Ok(())
}

/// A wrap of a node the registry named by path, through Interpret and then Project. The wrap
/// binds the node to the wrap's resource, so Project serves the name from that resource and its
/// token.
#[tokio::test]
async fn wrap_of_an_empty_label_is_projected_on_the_wrap_resource() -> TestResult {
    let db = database("interpret_wrapped_empty_label_projected").await?;
    let pool = db.pool();
    sync_schema_v2_repository(
        pool,
        &load_repository(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../manifests/sepolia"),
        )?,
    )
    .await?;
    seed_lineage(pool).await?;
    for offset in [0, 1] {
        insert_transaction(pool, SETUP_BLOCK + offset, NAME_WRAPPER).await?;
    }
    let eth = new_owner(pool, 0, B256::ZERO, keccak256(b"eth")).await?;
    let bob = new_owner(pool, 1, eth, keccak256(b"bob")).await?;
    let node = new_owner(pool, 2, bob, B256::ZERO).await?;
    wrap(pool, 0, node, b"\x00\x03bob\x03eth\x00").await?;
    Engine::new(pool.clone())
        .run_batch(request(None, RunMode::Normal))
        .await?;
    stamp_interpreter_hash(pool, bigname_content_hash::INTERPRETER_CONTENT_HASH).await?;
    super::registration_lifecycle::publish(
        pool,
        SETUP_BLOCK + 2,
        bigname_project::families::FamilyMode::Rebuild,
    )
    .await?;
    let name = format!("ens:{node:#x}");
    let wrap_resource: Option<Uuid> = sqlx::query_scalar(
        "SELECT resource_id FROM normalized_events
         WHERE source_family = 'ens_v1_wrapper_l1' AND event_kind = $1 AND logical_name_id = $2",
    )
    .bind(bigname_adapters::schema_v2::seam::TOKEN_CONTROL_TRANSFERRED_EVENT_KIND)
    .bind(&name)
    .fetch_one(pool)
    .await?;
    let row = bigname_storage::families::name::load_family_name(pool, &name)
        .await?
        .ok_or("the wrapped node")?;
    assert_eq!(row.coverage["status"], "projected", "{}", row.coverage);
    assert!(
        row.coverage.get("unsupported_reason").is_none(),
        "{}",
        row.coverage
    );
    assert!(wrap_resource.is_some());
    assert_eq!(row.resource_id, wrap_resource);
    assert!(row.token_lineage_id.is_some());
    db.cleanup().await?;
    Ok(())
}
