//! TYR-560: the checked-in Sepolia profile replaces the 2026-10-01 ENSv2 deployment with the
//! 2026-12-07 redeploy over a database that already interpreted and projected the old set. The
//! previous profile is rebuilt from the checked-in one by mapping each redeployed contract back to
//! its 2026-10-01 address and receipt block. The Interpret redo runs on the engine directly: the
//! runner's watch-set attestation fence and the Ingest refetch it waits for are covered elsewhere.
use super::*;
use bigname_storage::families::control::cutover::load_cut_over_on;
use bigname_test_support::sepolia_profiles::{
    PREVIOUS_EPOCH, REDEPLOYED_FAMILIES, checked_in_profile, current_address, previous_profile,
};

const CHAIN: &str = "ethereum-sepolia";
const FIRST: i64 = 11_820_000;
const HEAD: i64 = 12_288_700;
const CLIENT_PROXY: &str = "0xeEeEEEeE14D718C2B47D9923Deab1335E144EeEe";
const MANAGED_PROXY: &str = "0x6d80F2172CFdEc5730fE683860C33d26fC42e6F1";
const OLD_REGISTRY: &str = "0xd4ebcbbdf463c9c45784603db0ddd499bc44a8b4";
const NEW_REGISTRY: &str = "0x8883ad83d864b980e4e59616064435a3e4e13da0";
const OLD_UNIVERSAL_RESOLVER: &str = "0x24e1d8e068620b647ca097f961a61055f4f42d72";
const NEW_UNIVERSAL_RESOLVER: &str = "0x9dbc433205fb8611bd8a31d1b7d851e29a3e02ee";
/// Each deployment's ETHRegistry `RegistryCreated` is in its receipt block.
const OLD_ANNOUNCEMENT: i64 = 11_820_399;
const NEW_ANNOUNCEMENT: i64 = 12_287_164;
/// `nick.eth` as each deployment's premigration reserved it: the 2026-10-01 reservation as
/// docs/deployment.md records it, the 2026-12-07 one at block 12287373, log 443 of transaction
/// 0xda563ab496506c4ade10e38c286d7c5bcf398574e9961df7b43c4712a1abadc3.
const OLD_RESERVATION: i64 = 11_821_474;
const OLD_NICK_EXPIRY: u64 = 1_803_965_433;
const NEW_RESERVATION: i64 = 12_287_373;
const NEW_NICK_EXPIRY: u64 = 1_804_458_182;
/// The managed proxy's repoints: to the 2026-10-01 UniversalResolverV2, then to the 2026-12-07
/// one at block 12287625 (log 264 of transaction
/// 0x98d6d20ef5789e94d5e547740c4098c9b50f022ea6c2c309a420db8ea9735b88).
const OLD_REPOINT: i64 = 11_821_680;
const REPOINT: i64 = 12_287_625;
const OLD_WRITE_AFTER_REPOINT: i64 = 12_287_690;

/// Interpret needs unbroken canonical lineage, so every block from `FIRST` to the head exists.
async fn lineage(pool: &PgPool) -> Result<()> {
    sqlx::query(
        "INSERT INTO chain_lineage (
             chain_id, block_hash, parent_hash, block_number, block_timestamp, canonicality_state
         )
         SELECT $1, $1 || '-block-' || height::text,
                CASE WHEN height > $2 THEN $1 || '-block-' || (height - 1)::text END,
                height, to_timestamp(height), 'canonical'::canonicality_state
         FROM generate_series($2::bigint, $3::bigint) AS height",
    )
    .bind(CHAIN)
    .bind(FIRST)
    .bind(HEAD)
    .execute(pool)
    .await?;
    Ok(())
}

async fn transaction(pool: &PgPool, number: i64, to: &str) -> Result<()> {
    sqlx::query(
        "INSERT INTO raw_transactions (
             chain_id, block_hash, block_number, transaction_hash, transaction_index,
             from_address, to_address
         ) VALUES ($1, $2, $3, $4, 0, $5, $6)",
    )
    .bind(CHAIN)
    .bind(block_hash(CHAIN, number))
    .bind(number)
    .bind(format!("{CHAIN}-transaction-{number}"))
    .bind(SENDER)
    .bind(to)
    .execute(pool)
    .await?;
    Ok(())
}

async fn log(
    pool: &PgPool,
    number: i64,
    emitter: &str,
    fact: alloy_primitives::LogData,
) -> Result<()> {
    insert_log_at(
        pool,
        CHAIN,
        number,
        &format!("{CHAIN}-transaction-{number}"),
        0,
        emitter,
        fact.topics(),
        fact.data.as_ref(),
    )
    .await
}

fn reservation(label: &str, expiry: u64) -> Result<alloy_primitives::LogData> {
    Ok(v2_registry_events::LabelReserved {
        tokenId: versioned_token(label, 0),
        labelHash: keccak256(label.as_bytes()),
        label: label.to_owned(),
        expiry,
        sender: SENDER.parse()?,
    }
    .encode_log_data())
}

/// Both generations' logs as Sepolia emitted them, except that the client proxy's repoint to the
/// managed proxy is moved up to `FIRST`: the old registry keeps receiving writes after the managed
/// proxy moves to the redeploy's implementation.
async fn seed_both_generations(pool: &PgPool) -> Result<()> {
    let upgraded = |implementation: &str| -> Result<alloy_primitives::LogData> {
        Ok(Upgraded {
            implementation: implementation.parse()?,
        }
        .encode_log_data())
    };
    let facts: [(i64, &str, alloy_primitives::LogData); 8] = [
        (FIRST, CLIENT_PROXY, upgraded(MANAGED_PROXY)?),
        (
            OLD_ANNOUNCEMENT,
            OLD_REGISTRY,
            RegistryCreated {}.encode_log_data(),
        ),
        (
            OLD_RESERVATION,
            OLD_REGISTRY,
            reservation("nick", OLD_NICK_EXPIRY)?,
        ),
        (
            OLD_REPOINT,
            MANAGED_PROXY,
            upgraded(OLD_UNIVERSAL_RESOLVER)?,
        ),
        (
            NEW_ANNOUNCEMENT,
            NEW_REGISTRY,
            RegistryCreated {}.encode_log_data(),
        ),
        (
            NEW_RESERVATION,
            NEW_REGISTRY,
            reservation("nick", NEW_NICK_EXPIRY)?,
        ),
        (REPOINT, MANAGED_PROXY, upgraded(NEW_UNIVERSAL_RESOLVER)?),
        (
            OLD_WRITE_AFTER_REPOINT,
            OLD_REGISTRY,
            reservation("later", 1_900_000_000)?,
        ),
    ];
    lineage(pool).await?;
    for (number, emitter, fact) in facts {
        transaction(pool, number, emitter).await?;
        log(pool, number, emitter, fact).await?;
    }
    sqlx::query(
        "INSERT INTO chain_heads (chain_id, latest_block_hash, latest_block_number)
         VALUES ($1, $2, $3)",
    )
    .bind(CHAIN)
    .bind(block_hash(CHAIN, HEAD))
    .bind(HEAD)
    .execute(pool)
    .await?;
    sqlx::query(
        "INSERT INTO ingest_cursors (
             chain_id, source_key, source_kind, seed_basis, start_block_number,
             next_block_number, target_block_number, last_processed_block_number,
             last_processed_block_hash
         ) VALUES ($1, 'intake', 'drpc', 'ethereum_head', 0, $2 + 1, $2, $2, $3)",
    )
    .bind(CHAIN)
    .bind(HEAD)
    .bind(block_hash(CHAIN, HEAD))
    .execute(pool)
    .await?;
    Ok(())
}

async fn interpret_through_head(
    pool: &PgPool,
    from_block: i64,
    mode: InterpretRunMode,
) -> Result<()> {
    interpret_through(pool, from_block, HEAD, mode).await
}

async fn interpret_through(
    pool: &PgPool,
    from_block: i64,
    to_block: i64,
    mode: InterpretRunMode,
) -> Result<()> {
    let engine = Engine::new(pool.clone())
        .with_blocks_per_batch(std::num::NonZeroU32::new(200_000).expect("non-zero"));
    let mut resume_current = None;
    loop {
        let outcome = engine
            .run_batch(BatchRequest {
                chain_id: CHAIN.to_owned(),
                from_block,
                to_block,
                resume_current,
                mode,
            })
            .await?;
        if outcome.complete {
            return Ok(());
        }
        resume_current = Some(outcome.current);
    }
}

/// The blocks of the reservations that name `nick.eth`.
async fn named_nick_reservations(pool: &PgPool) -> Result<Vec<i64>> {
    let nick = format!("ens:{:#x}", raw_namehash(&[b"nick", b"eth"]));
    Ok(sqlx::query_scalar(
        "SELECT block_number FROM normalized_events
         WHERE chain_id = $1 AND event_kind = 'RegistrationReserved' AND logical_name_id = $2
         ORDER BY block_number",
    )
    .bind(CHAIN)
    .bind(nick)
    .fetch_all(pool)
    .await?)
}

async fn managed_proxy_row(pool: &PgPool) -> Result<(String, String, i64)> {
    Ok(sqlx::query_as(
        "SELECT implementation, implementation_kind, block_number
         FROM project_universal_resolver_proxy
         WHERE chain_id = $1 AND lower(proxy_address) = lower($2)",
    )
    .bind(CHAIN)
    .bind(MANAGED_PROXY)
    .fetch_one(pool)
    .await?)
}

async fn cut_over(pool: &PgPool) -> Result<bool> {
    load_cut_over_on(&mut *pool.acquire().await?, CHAIN).await
}

#[tokio::test]
async fn the_sepolia_redeploy_replaces_the_dropped_set_through_the_attested_redo() -> Result<()> {
    let scratch = ScratchDatabase::create("production_interpret_sepolia_redeploy").await?;
    let pool = scratch.pool();
    assert_eq!(current_address(OLD_REGISTRY), Some(NEW_REGISTRY));
    assert_eq!(
        current_address(OLD_UNIVERSAL_RESOLVER),
        Some(NEW_UNIVERSAL_RESOLVER)
    );
    let previous = previous_profile()?;
    sync_schema_v2_repository(pool, &load_repository(&previous)?).await?;
    seed_both_generations(pool).await?;
    PhaseStore::new(pool.clone())
        .initialize_chain(CHAIN)
        .await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'completed', started_at = now(), finished_at = now(),
             current_block_number = $2,
             current_block_hash = $3,
             input_content_hash = CASE phase_name WHEN 'project' THEN $5
                 WHEN 'interpret' THEN $4 END
         WHERE chain_id = $1",
    )
    .bind(CHAIN)
    .bind(HEAD)
    .bind(block_hash(CHAIN, HEAD))
    .bind(INTERPRETER_CONTENT_HASH)
    .bind(PROJECTION_CONTENT_HASH)
    .execute(pool)
    .await?;
    interpret_through_head(pool, FIRST, InterpretRunMode::Normal).await?;
    run_project(pool, CHAIN, HEAD, 0, HEAD).await?;

    // Under the 2026-10-01 profile the old registry names nick.eth and the redeploy's
    // implementation is unlisted. That profile admits its own ENSv2 root registry, so the
    // chain is cut over whatever the proxy forwards to.
    assert_eq!(named_nick_reservations(pool).await?, [OLD_RESERVATION]);
    assert_eq!(
        managed_proxy_row(pool).await?,
        (
            NEW_UNIVERSAL_RESOLVER.to_owned(),
            "other".to_owned(),
            REPOINT
        )
    );
    assert!(cut_over(pool).await?);

    // The checked-in profile syncs over that state: the old declarations retire at the head,
    // derived phases need the attested redo, and the new registry's announcement rule stamps
    // Ingest from the earliest retained `RegistryCreated` through the head.
    sync_schema_v2_repository(pool, &load_repository(checked_in_profile())?).await?;
    let markers: Vec<String> = sqlx::query_scalar(
        "SELECT input_content_hash FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name IN ('interpret', 'project')",
    )
    .bind(CHAIN)
    .fetch_all(pool)
    .await?;
    assert_eq!(markers.len(), 2);
    assert!(
        markers
            .iter()
            .all(|marker| marker.starts_with("manifest-authority:")),
        "{markers:?}"
    );
    let ingest_redo: (bool, Option<i64>, Option<i64>) = sqlx::query_as(
        "SELECT redo_in_progress, redo_from_block_number, redo_to_block_number
         FROM chain_phase_state WHERE chain_id = $1 AND phase_name = 'ingest'",
    )
    .bind(CHAIN)
    .fetch_one(pool)
    .await?;
    assert_eq!(ingest_redo, (true, Some(OLD_ANNOUNCEMENT), Some(HEAD)));
    let old_registry: (Option<i64>, Option<bool>) = sqlx::query_as(
        "SELECT max(active_to_block_number), bool_and(deactivated_at IS NOT NULL)
         FROM contract_instance_addresses
         WHERE chain_id = $1 AND lower(address) = $2",
    )
    .bind(CHAIN)
    .bind(OLD_REGISTRY)
    .fetch_one(pool)
    .await?;
    assert_eq!(old_registry, (Some(HEAD), Some(true)));
    let dropped: Vec<(String, String)> = sqlx::query_as(
        "SELECT source_family, rollout_status FROM manifest_versions
         WHERE chain_id = $1 AND deployment_label = $2
         ORDER BY source_family",
    )
    .bind(CHAIN)
    .bind(PREVIOUS_EPOCH)
    .fetch_all(pool)
    .await?;
    let mut expected: Vec<(String, String)> = REDEPLOYED_FAMILIES
        .iter()
        .map(|family| ((*family).to_owned(), "deprecated".to_owned()))
        .collect();
    expected.sort();
    assert_eq!(dropped, expected);

    interpret_through_head(pool, FIRST, InterpretRunMode::Redo).await?;
    run_project(pool, CHAIN, HEAD, 0, HEAD).await?;

    // Only the redeploy's reservation names nick.eth. The proxy row now classifies the
    // redeploy's implementation as listed, and the chain stays cut over.
    assert_eq!(named_nick_reservations(pool).await?, [NEW_RESERVATION]);
    assert_eq!(
        managed_proxy_row(pool).await?,
        (
            NEW_UNIVERSAL_RESOLVER.to_owned(),
            "admitted_universal_resolver".to_owned(),
            REPOINT
        )
    );
    assert!(cut_over(pool).await?);

    // Nothing stays admitted through the deprecated versions. The old registry still announces
    // itself through the active registry family's `RegistryCreated` rule, as it would on a fresh
    // corpus, so its reservations are re-derived, but it is no longer a declared `.eth` anchor and
    // they name nothing.
    let deprecated_edges: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM discovery_edges edge
         JOIN manifest_versions manifest ON manifest.manifest_id = edge.source_manifest_id
         WHERE edge.chain_id = $1 AND manifest.rollout_status = 'deprecated'
           AND edge.canonicality_state <> 'orphaned'",
    )
    .bind(CHAIN)
    .fetch_one(pool)
    .await?;
    assert_eq!(deprecated_edges, 0);
    let old_reservations: Vec<(i64, Option<String>, String)> = sqlx::query_as(
        "SELECT event.block_number, event.logical_name_id, manifest.rollout_status
         FROM normalized_events event
         JOIN manifest_versions manifest ON manifest.manifest_id = event.source_manifest_id
         WHERE event.chain_id = $1 AND event.event_kind = 'RegistrationReserved'
           AND lower(event.raw_fact_ref ->> 'emitting_address') = $2
         ORDER BY event.block_number",
    )
    .bind(CHAIN)
    .bind(OLD_REGISTRY)
    .fetch_all(pool)
    .await?;
    assert_eq!(
        old_reservations,
        [
            (OLD_RESERVATION, None, "active".to_owned()),
            (OLD_WRITE_AFTER_REPOINT, None, "active".to_owned()),
        ]
    );

    // After the synchronization head the retired declaration caps the old registry's
    // re-announced admission, so its next write derives nothing (TYR-195), while the
    // redeploy's registry keeps naming.
    for number in [HEAD + 1, HEAD + 2] {
        sqlx::query(
            "INSERT INTO chain_lineage (
                 chain_id, block_hash, parent_hash, block_number, block_timestamp,
                 canonicality_state
             ) VALUES ($1, $1 || '-block-' || $2::text, $1 || '-block-' || ($2 - 1)::text, $2,
                       to_timestamp($2), 'canonical')",
        )
        .bind(CHAIN)
        .bind(number)
        .execute(pool)
        .await?;
    }
    transaction(pool, HEAD + 1, OLD_REGISTRY).await?;
    log(
        pool,
        HEAD + 1,
        OLD_REGISTRY,
        reservation("after", 1_900_000_000)?,
    )
    .await?;
    transaction(pool, HEAD + 2, NEW_REGISTRY).await?;
    log(
        pool,
        HEAD + 2,
        NEW_REGISTRY,
        reservation("fresh", 1_900_000_000)?,
    )
    .await?;
    sqlx::query(
        "UPDATE chain_heads SET latest_block_number = $2, latest_block_hash = $3
         WHERE chain_id = $1",
    )
    .bind(CHAIN)
    .bind(HEAD + 2)
    .bind(block_hash(CHAIN, HEAD + 2))
    .execute(pool)
    .await?;
    let _capped = bigname_test_support::fixture_logs::allow_unmatched_in(
        pool,
        &[(
            OLD_REGISTRY,
            "the retired declaration caps the old registry's admission, and the test proves its \
             write after the head derives nothing",
        )],
    )
    .await;
    interpret_through(pool, HEAD + 1, HEAD + 2, InterpretRunMode::Normal).await?;
    let after_head: Vec<(i64, bool)> = sqlx::query_as(
        "SELECT block_number, logical_name_id IS NOT NULL FROM normalized_events
         WHERE chain_id = $1 AND block_number > $2 AND event_kind = 'RegistrationReserved'
         ORDER BY block_number",
    )
    .bind(CHAIN)
    .bind(HEAD)
    .fetch_all(pool)
    .await?;
    assert_eq!(after_head, [(HEAD + 2, true)]);

    std::fs::remove_dir_all(previous)?;
    scratch.cleanup().await
}
