//! TYR-560 through the public routes: after the checked-in Sepolia profile replaces the
//! 2026-10-01 ENSv2 deployment and the Interpret redo and Project run, a name only the dropped
//! registry named serves like a name never seen. The setup mirrors
//! apps/phase-runner/tests/production_interpret/sepolia_redeploy.rs. A registration in the
//! redeploy's own log order serves its owner, resolver and expiry.
use super::*;
use alloy_primitives::{B256, U256, keccak256};
use alloy_sol_types::{SolEvent, sol};
use bigname_interpret::{BatchRequest, Engine, RunMode};
pub(super) use bigname_test_support::sepolia_profiles::checked_in_profile;
use bigname_test_support::sepolia_profiles::{copy_dir, previous_profile};

#[path = "v2_sepolia_redeploy_pointer_history.rs"]
mod pointer_history;

sol! {
    event Upgraded(address indexed implementation);
    event RegistryCreated();
    event LabelRegistered(uint256 indexed tokenId, bytes32 indexed labelHash, string label, address owner, uint64 expiry, address indexed sender);
    event SubregistryUpdated(uint256 indexed tokenId, address indexed subregistry, address indexed sender);
    event ResolverUpdated(uint256 indexed tokenId, address indexed resolver, address indexed sender);
    event TokenResource(uint256 indexed tokenId, uint256 indexed resource);
    event EACRolesChanged(uint256 indexed resource, address indexed account, uint256 oldRoleBitmap, uint256 newRoleBitmap);
    event TransferSingle(address indexed operator, address indexed from, address indexed to, uint256 id, uint256 value);
    event LabelReserved(uint256 indexed tokenId, bytes32 indexed labelHash, string label, uint64 expiry, address indexed sender);
}

pub(super) const CHAIN: &str = "ethereum-sepolia";
pub(super) const FIRST: i64 = 12_287_000;
pub(super) const HEAD: i64 = 12_288_700;
pub(super) const SENDER: &str = "0x0000000000000000000000000000000000000043";
const CLIENT_PROXY: &str = "0xeEeEEEeE14D718C2B47D9923Deab1335E144EeEe";
const MANAGED_PROXY: &str = "0x6d80F2172CFdEc5730fE683860C33d26fC42e6F1";
const OLD_REGISTRY: &str = "0xd4ebcbbdf463c9c45784603db0ddd499bc44a8b4";
pub(super) const NEW_REGISTRY: &str = "0x8883ad83d864b980e4e59616064435a3e4e13da0";
const OLD_UNIVERSAL_RESOLVER: &str = "0x24e1d8e068620b647ca097f961a61055f4f42d72";
const NEW_UNIVERSAL_RESOLVER: &str = "0x9dbc433205fb8611bd8a31d1b7d851e29a3e02ee";
/// The first block of the two-deployment fixture, before the 2026-10-01 contracts.
const FIXTURE_FIRST: i64 = 11_820_000;
/// The 2026-12-07 ETHRegistry's receipt block, where it emitted `RegistryCreated`.
const NEW_ANNOUNCEMENT: i64 = 12_287_164;
/// `nick.eth` as the 2026-12-07 premigration reserved it on the new ETHRegistry: block
/// 12287373, log 443 of transaction
/// 0xda563ab496506c4ade10e38c286d7c5bcf398574e9961df7b43c4712a1abadc3.
const NEW_RESERVATION: i64 = 12_287_373;
const NEW_NICK_EXPIRY: u64 = 1_804_458_182;

fn block_hash(number: i64) -> String {
    format!("{CHAIN}-block-{number}")
}

fn raw_namehash(labels: &[&str]) -> B256 {
    labels.iter().rev().fold(B256::ZERO, |node, label| {
        let mut input = [0_u8; 64];
        input[..32].copy_from_slice(node.as_slice());
        input[32..].copy_from_slice(keccak256(label.as_bytes()).as_slice());
        keccak256(input)
    })
}

pub(super) fn token(label: &str) -> U256 {
    let mut token = *keccak256(label.as_bytes());
    token[28..].copy_from_slice(&0_u32.to_be_bytes());
    U256::from_be_bytes(token)
}

fn reservation(label: &str, expiry: u64) -> Result<alloy_primitives::LogData> {
    Ok(LabelReserved {
        tokenId: token(label),
        labelHash: keccak256(label.as_bytes()),
        label: label.to_owned(),
        expiry,
        sender: SENDER.parse()?,
    }
    .encode_log_data())
}

fn both_generations() -> Result<Vec<(i64, &'static str, alloy_primitives::LogData)>> {
    let upgraded = |implementation: &str| -> Result<alloy_primitives::LogData> {
        Ok(Upgraded {
            implementation: implementation.parse()?,
        }
        .encode_log_data())
    };
    let registration = LabelRegistered {
        tokenId: token("kept"),
        labelHash: keccak256(b"kept"),
        label: "kept".to_owned(),
        owner: SENDER.parse()?,
        expiry: 1_900_000_000,
        sender: SENDER.parse()?,
    }
    .encode_log_data();
    let resource = TokenResource {
        tokenId: token("kept"),
        resource: U256::from(7_001),
    }
    .encode_log_data();
    let facts: [(i64, &str, alloy_primitives::LogData); 10] = [
        (FIXTURE_FIRST, CLIENT_PROXY, upgraded(MANAGED_PROXY)?),
        (
            11_820_399,
            OLD_REGISTRY,
            RegistryCreated {}.encode_log_data(),
        ),
        (
            11_821_474,
            OLD_REGISTRY,
            reservation("nick", 1_803_965_433)?,
        ),
        (11_821_680, MANAGED_PROXY, upgraded(OLD_UNIVERSAL_RESOLVER)?),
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
        (12_287_625, MANAGED_PROXY, upgraded(NEW_UNIVERSAL_RESOLVER)?),
        (
            12_287_690,
            OLD_REGISTRY,
            reservation("later", 1_900_000_000)?,
        ),
        (12_287_695, OLD_REGISTRY, registration),
        (12_287_696, OLD_REGISTRY, resource),
    ];
    Ok(facts.into())
}

// Keep deployment-relative ordering, but represent this fixture's empty early history, and the
// empty range between the two deployments, with a small genesis-based range for actual runner
// adoption. A block before `NEW_SET_FROM` moves down by `BLOCK_OFFSET`, a later one by
// `NEW_SET_OFFSET`. Each block's timestamp is its compact number plus `BLOCK_OFFSET`.
const BLOCK_OFFSET: i64 = 11_810_000;
const NEW_SET_FROM: i64 = 12_280_000;
const NEW_SET_OFFSET: i64 = 12_260_000;
const COMPACT_HEAD: i64 = HEAD - NEW_SET_OFFSET;

fn compact(block: i64) -> i64 {
    if block >= NEW_SET_FROM {
        block - NEW_SET_OFFSET
    } else {
        (block - BLOCK_OFFSET).max(0)
    }
}

fn compact_profile(root: &std::path::Path) -> Result<()> {
    for entry in std::fs::read_dir(root)? {
        let path = entry?.path();
        if path.is_dir() {
            compact_profile(&path)?;
        } else if path
            .extension()
            .is_some_and(|extension| extension == "toml")
        {
            let text = std::fs::read_to_string(&path)?;
            let mut parts = text.split("start_block = ");
            let mut compacted = parts.next().unwrap_or_default().to_owned();
            for suffix in parts {
                let length = suffix.bytes().take_while(u8::is_ascii_digit).count();
                let original: i64 = suffix[..length].parse()?;
                compacted.push_str(&format!("start_block = {}", compact(original)));
                compacted.push_str(&suffix[length..]);
            }
            std::fs::write(path, compacted)?;
        }
    }
    Ok(())
}

fn compact_facts() -> Result<Vec<(i64, &'static str, alloy_primitives::LogData)>> {
    Ok(both_generations()?
        .into_iter()
        .map(|(number, emitter, data)| (compact(number), emitter, data))
        .collect())
}

/// The canonical chain from `FIRST` to `HEAD`, one transaction per block holding its facts' logs,
/// and an intake cursor at `HEAD`.
pub(super) async fn seed_raw_facts(
    pool: &PgPool,
    facts: impl IntoIterator<Item = (i64, &'static str, alloy_primitives::LogData)>,
) -> Result<()> {
    seed_raw_facts_in_range(pool, facts, FIRST, HEAD, 0).await
}

async fn seed_raw_facts_in_range(
    pool: &PgPool,
    facts: impl IntoIterator<Item = (i64, &'static str, alloy_primitives::LogData)>,
    first: i64,
    head: i64,
    timestamp_offset: i64,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO chain_lineage (
             chain_id, block_hash, parent_hash, block_number, block_timestamp, canonicality_state
         )
         SELECT $1, $1 || '-block-' || height::text,
                CASE WHEN height > $2 THEN $1 || '-block-' || (height - 1)::text END,
                height, to_timestamp(height + $4::bigint), 'canonical'::canonicality_state
         FROM generate_series($2::bigint, $3::bigint) AS height",
    )
    .bind(CHAIN)
    .bind(first)
    .bind(head)
    .bind(timestamp_offset)
    .execute(pool)
    .await?;
    load_raw_facts(pool, facts).await?;
    sqlx::query(
        "INSERT INTO chain_heads (chain_id, latest_block_hash, latest_block_number)
         VALUES ($1, $2, $3)",
    )
    .bind(CHAIN)
    .bind(block_hash(head))
    .bind(head)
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
    .bind(head)
    .bind(block_hash(head))
    .execute(pool)
    .await?;
    Ok(())
}

async fn load_raw_facts(
    pool: &PgPool,
    facts: impl IntoIterator<Item = (i64, &'static str, alloy_primitives::LogData)>,
) -> Result<()> {
    // Facts at one block are one transaction's logs, in order.
    let mut log_indices = std::collections::HashMap::<i64, i64>::new();
    for (number, emitter, fact) in facts {
        let log_index = log_indices.entry(number).or_default();
        let transaction = format!("{CHAIN}-transaction-{number}");
        sqlx::query(
            "INSERT INTO raw_transactions (
                 chain_id, block_hash, block_number, transaction_hash, transaction_index,
                 from_address, to_address
             ) VALUES ($1, $2, $3, $4, 0, $5, $6) ON CONFLICT DO NOTHING",
        )
        .bind(CHAIN)
        .bind(block_hash(number))
        .bind(number)
        .bind(&transaction)
        .bind(SENDER)
        .bind(emitter)
        .execute(pool)
        .await?;
        let topics: Vec<String> = fact
            .topics()
            .iter()
            .map(|topic| format!("{topic:#x}"))
            .collect();
        sqlx::query(
            "INSERT INTO raw_logs (
                 chain_id, block_hash, block_number, transaction_hash, transaction_index,
                 log_index, emitting_address, topics, data
             ) VALUES ($1, $2, $3, $4, 0, $5, $6, $7, $8) ON CONFLICT DO NOTHING",
        )
        .bind(CHAIN)
        .bind(block_hash(number))
        .bind(number)
        .bind(&transaction)
        .bind(*log_index)
        .bind(emitter)
        .bind(topics)
        .bind(fact.data.as_ref())
        .execute(pool)
        .await?;
        *log_index += 1;
    }
    Ok(())
}

/// Every phase completed at `HEAD` under the current content hash, as a running deployment.
pub(super) async fn complete_phases(pool: &PgPool) -> Result<()> {
    complete_phases_at(pool, HEAD).await
}

async fn complete_phases_at(pool: &PgPool, head: i64) -> Result<()> {
    phase_runner::state::PhaseStore::new(pool.clone())
        .initialize_chain(CHAIN)
        .await?;
    sqlx::query(
        "UPDATE chain_phase_state
         SET phase_status = 'completed', started_at = now(), finished_at = now(),
             current_block_number = $2, current_block_hash = $3,
             live_handoff_block_number = CASE WHEN phase_name='ingest' THEN $2 END,
             live_handoff_block_hash = CASE WHEN phase_name='ingest' THEN $3 END,
             input_content_hash = CASE phase_name WHEN 'interpret' THEN $4
                 WHEN 'project' THEN $5 END
         WHERE chain_id = $1",
    )
    .bind(CHAIN)
    .bind(head)
    .bind(block_hash(head))
    .bind(bigname_content_hash::INTERPRETER_CONTENT_HASH)
    .bind(bigname_content_hash::PROJECTION_CONTENT_HASH)
    .execute(pool)
    .await?;
    Ok(())
}

pub(super) async fn interpret_and_project(pool: &PgPool, mode: RunMode) -> Result<()> {
    interpret_and_project_range(pool, mode, FIRST, HEAD).await
}

async fn interpret_and_project_range(
    pool: &PgPool,
    mode: RunMode,
    first: i64,
    head: i64,
) -> Result<()> {
    let engine = Engine::new(pool.clone())
        .with_blocks_per_batch(std::num::NonZeroU32::new(200_000).expect("non-zero"));
    let mut resume_current = None;
    loop {
        let outcome = engine
            .run_batch(BatchRequest {
                chain_id: CHAIN.to_owned(),
                from_block: first,
                to_block: head,
                resume_current,
                mode,
            })
            .await?;
        if outcome.complete {
            break;
        }
        resume_current = Some(outcome.current);
    }
    let token = bigname_project::families::input_token(pool, CHAIN).await?;
    let outcome = bigname_project::families::apply(
        pool,
        CHAIN,
        &bigname_project::Marker {
            number: head,
            hash: block_hash(head),
        },
        bigname_project::families::FamilyMode::Rebuild,
        &token,
        &bigname_project::families::FamilyOptions::new(
            bigname_content_hash::PROJECTION_CONTENT_HASH,
        )
        .with_max_blocks_per_run(200_000),
    )
    .await?;
    anyhow::ensure!(
        !outcome.budget_exhausted
            && outcome.marker.as_ref().map(|marker| marker.number) == Some(head),
        "{outcome:?}"
    );
    Ok(())
}

/// Finite intake source for the known fixture chain. Reload the declared event facts before
/// reporting coverage; the runner owns the cursor, redo boundary and phase metadata.
struct RedeploymentIntake(PgPool);

impl phase_runner::phase::Phase for RedeploymentIntake {
    fn name(&self) -> phase_runner::phase::PhaseName {
        phase_runner::phase::PhaseName::Ingest
    }

    fn run_batch(
        &self,
        context: phase_runner::phase::PhaseContext,
    ) -> phase_runner::phase::PhaseFuture<'_> {
        Box::pin(async move {
            use phase_runner::{
                error::RunnerError,
                phase::{LoopbackPhase, PhaseBatchOutcome},
            };
            let range = context
                .mode
                .range()
                .expect("fixture intake only runs during redo");
            assert!(range.from >= 0 && range.to <= COMPACT_HEAD);
            let facts =
                compact_facts().map_err(|error| RunnerError::data_integrity(error.to_string()))?;
            load_raw_facts(
                &self.0,
                facts
                    .into_iter()
                    .filter(|(number, _, _)| (range.from..=range.to).contains(number))
                    .collect::<Vec<_>>(),
            )
            .await
            .map_err(|error| RunnerError::data_integrity(error.to_string()))?;
            let count: i64 = sqlx::query_scalar("SELECT count(*) FROM chain_lineage WHERE chain_id=$1 AND canonicality_state='canonical' AND block_number BETWEEN $2 AND $3")
                .bind(CHAIN).bind(range.from).bind(range.to).fetch_one(&self.0).await
                .map_err(|error| RunnerError::data_integrity(error.to_string()))?;
            assert_eq!(count, range.to - range.from + 1);
            let PhaseBatchOutcome::Complete(mut progress) =
                LoopbackPhase::new(self.name()).run_batch(context).await?
            else {
                unreachable!()
            };
            for source in &mut progress.source_progress {
                source.redo_loaded_boundary = progress.current.clone();
            }
            Ok(PhaseBatchOutcome::Complete(progress))
        })
    }
}

/// Adopt the synced declaration epoch through the runner, using this fixture's already
/// retained raw logs from both deployments and its complete canonical intake range.
async fn adopt_redeployment(pool: &PgPool) -> Result<()> {
    use phase_runner::{
        capacity::CapacityGuard,
        config::{CapacityConfig, ChainConfig, SeedBasis, SourceConfig, TimingConfig},
        database::RunnerDatabase,
        interpret_phase::InterpretPhase,
        phase::{BlockRange, PhaseName, PhaseSet},
        project_phase::ProjectPhase,
        runner::{PhaseRunner, RedoPhase},
    };
    use std::sync::Arc;
    let input: String = sqlx::query_scalar(
        "SELECT input_content_hash FROM chain_phase_state WHERE chain_id=$1 AND phase_name='interpret'",
    )
    .bind(CHAIN)
    .fetch_one(pool)
    .await?;
    assert!(input.starts_with("manifest-authority:"), "{input}");
    let (_, generation) = input.rsplit_once(':').context("declaration generation")?;
    let capacity = CapacityConfig {
        writable_path: std::env::temp_dir(),
        interpret_blocks_per_batch: std::num::NonZeroU32::new(200_000).unwrap(),
        ..Default::default()
    };
    let database =
        RunnerDatabase::connect_with_options(pool.connect_options().as_ref().clone(), 4).await?;
    let phases = PhaseSet::with_ingest_interpret_and_project(
        Arc::new(RedeploymentIntake(database.pool().clone())),
        Arc::new(InterpretPhase::from_capacity(
            database.pool().clone(),
            &capacity,
        )),
        Arc::new(ProjectPhase::new(database.pool().clone())),
    )?;
    let runner = PhaseRunner::new(
        database,
        phases,
        CapacityGuard::system(capacity),
        "api-sepolia-redeployment",
        TimingConfig::default(),
    )?;
    let chain = ChainConfig::new(
        CHAIN,
        vec![SourceConfig::new(
            CHAIN,
            "intake",
            "drpc",
            SeedBasis::EthereumHead,
            0,
            "http://unused.invalid",
        )?],
        false,
    )?;
    runner
        .redo(
            &chain,
            RedoPhase::Phase(PhaseName::Ingest),
            BlockRange::new(0, COMPACT_HEAD)?,
            tokio_util::sync::CancellationToken::new(),
        )
        .await?;
    let runner = runner.with_watch_set_coverage_attestation(CHAIN, generation);
    tokio::time::timeout(
        std::time::Duration::from_secs(60),
        runner.redo(
            &chain,
            RedoPhase::Phase(PhaseName::Interpret),
            BlockRange::new(0, COMPACT_HEAD)?,
            tokio_util::sync::CancellationToken::new(),
        ),
    )
    .await
    .context("redeployment adoption exceeded60seconds")??;
    let adopted: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM chain_phase_state WHERE chain_id=$1 AND ((phase_name='interpret' AND input_content_hash=$2) OR (phase_name='project' AND input_content_hash=$4)) AND phase_status='completed' AND NOT redo_in_progress AND current_block_number=$3",
    ).bind(CHAIN).bind(bigname_content_hash::INTERPRETER_CONTENT_HASH).bind(COMPACT_HEAD)
        .bind(bigname_content_hash::PROJECTION_CONTENT_HASH).fetch_one(pool).await?;
    assert_eq!(adopted, 2);
    Ok(())
}

/// The public namespaces come from the synced manifests: the test override maps `ens` to Mainnet.
async fn send(database: &TestDatabase, request: Request<Body>) -> Result<(StatusCode, Value)> {
    let response = app_router(AppState::new_with_rpc_urls(
        database.lookup_pool.clone(),
        bigname_lookup::ChainRpcUrls::default(),
    ))
    .oneshot(request)
    .await?;
    let status = response.status();
    Ok((status, read_json(response).await?))
}

pub(super) async fn get(database: &TestDatabase, uri: &str) -> Result<(StatusCode, Value)> {
    send(database, Request::builder().uri(uri).body(Body::empty())?).await
}

pub(super) async fn lookup(database: &TestDatabase, body: Value) -> Result<(StatusCode, Value)> {
    send(
        database,
        Request::builder()
            .method("POST")
            .uri("/v1/lookup")
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&body)?))?,
    )
    .await
}

/// `body` with every spelling of `label`.eth replaced by the matching spelling of `neverseen.eth`.
fn as_never_seen(body: &Value, label: &str) -> Result<Value> {
    let mut text = body.to_string();
    for (seen, never) in [
        (
            raw_namehash(&[label, "eth"]),
            raw_namehash(&["neverseen", "eth"]),
        ),
        (keccak256(label.as_bytes()), keccak256(b"neverseen")),
    ] {
        text = text
            .replace(&format!("{seen:#x}"), &format!("{never:#x}"))
            .replace(&format!("{seen:x}"), &format!("{never:x}"));
    }
    Ok(serde_json::from_str(&text.replace(label, "neverseen"))?)
}

fn names(body: &Value) -> Vec<String> {
    body["data"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|row| row["name"].as_str().map(str::to_owned))
        .collect()
}

const DROPPED: [&str; 2] = ["later", "kept"];
const LISTING: &str = "/v1/names?namespace=ens&expires_after=0&page_size=200";

fn address_name_routes() -> Vec<String> {
    [SENDER, OLD_REGISTRY, NEW_REGISTRY]
        .into_iter()
        .flat_map(|address| {
            ["any", "role_holder", "former_owner", "resolves_to"].map(|relation| {
                format!("/v1/addresses/{address}/names?namespace=ens&relation={relation}")
            })
        })
        .collect()
}

fn lookup_body(profile: &str) -> Value {
    json!({"profile": profile, "inputs": [
        {"name": "later.eth"},
        {"name": "kept.eth"},
        {"name": "neverseen.eth"},
        {"address": SENDER, "relation": "any"},
    ]})
}

/// `later.eth` is the old registry's reservation after the repoint, as in the phase-runner test;
/// `kept.eth` is a registration with an owner, so the collections serve it before the swap.
#[tokio::test]
async fn sepolia_redeploy_serves_names_only_the_dropped_registry_named_as_never_seen() -> Result<()>
{
    let database = TestDatabase::new_migrated().await?;
    let pool = &database.pool;
    let previous = previous_profile()?;
    compact_profile(&previous)?;
    let current =
        std::env::temp_dir().join(format!("bigname-api-sepolia-compact-{}", Uuid::new_v4()));
    copy_dir(&checked_in_profile(), &current)?;
    compact_profile(&current)?;
    bigname_manifests::sync_schema_v2_repository(
        pool,
        &bigname_manifests::load_repository(&previous)?,
    )
    .await?;
    std::fs::remove_dir_all(&previous)?;
    seed_raw_facts_in_range(pool, compact_facts()?, 0, COMPACT_HEAD, BLOCK_OFFSET).await?;
    complete_phases_at(pool, COMPACT_HEAD).await?;
    interpret_and_project_range(pool, RunMode::Normal, 0, COMPACT_HEAD).await?;

    for label in DROPPED {
        let (status, body) = get(&database, &format!("/v1/names/{label}.eth")).await?;
        assert_eq!(
            status,
            StatusCode::OK,
            "before the swap {label}.eth: {body:#}"
        );
    }
    let kept = vec!["kept.eth".to_owned()];
    for (uri, expected) in [
        (
            LISTING.to_owned(),
            vec![
                "nick.eth".to_owned(),
                "kept.eth".to_owned(),
                "later.eth".to_owned(),
            ],
        ),
        ("/v1/search?q=kept&namespace=ens".to_owned(), kept.clone()),
        (
            format!("/v1/addresses/{SENDER}/names?namespace=ens&relation=any"),
            kept.clone(),
        ),
        (
            "/v1/search?q=later&namespace=ens".to_owned(),
            vec!["later.eth".to_owned()],
        ),
        (
            "/v1/search?q=nick&namespace=ens".to_owned(),
            vec!["nick.eth".to_owned()],
        ),
    ] {
        let (status, body) = get(&database, &uri).await?;
        assert_eq!(
            (status, names(&body)),
            (StatusCode::OK, expected),
            "before the swap {uri}: {body:#}"
        );
    }
    let (status, answer) = lookup(&database, lookup_body("feed")).await?;
    assert_eq!(status, StatusCode::OK, "{answer:#}");
    assert_eq!(
        answer["data"][1]["record"]["name"], "kept.eth",
        "{answer:#}"
    );
    assert!(
        answer["data"][3].to_string().contains("kept.eth"),
        "{answer:#}"
    );

    bigname_manifests::sync_schema_v2_repository(
        pool,
        &bigname_manifests::load_repository(&current)?,
    )
    .await?;
    for profile in ["feed", "detail"] {
        let (status, body) = lookup(&database, lookup_body(profile)).await?;
        assert_eq!(status, StatusCode::CONFLICT, "{body:#}");
        assert_eq!(body["error"]["code"], "stale", "{body:#}");
    }
    std::fs::remove_dir_all(&current)?;
    adopt_redeployment(pool).await?;

    let (status, nick) = get(&database, "/v1/names/nick.eth").await?;
    assert_eq!(status, StatusCode::OK, "{nick:#}");
    assert_eq!(
        nick["data"]["created_at"],
        json!((compact(NEW_RESERVATION) + BLOCK_OFFSET).to_string()),
        "{nick:#}"
    );
    assert_eq!(
        nick["data"]["expires_at"],
        json!(NEW_NICK_EXPIRY.to_string()),
        "{nick:#}"
    );

    for uri in [LISTING, "/v1/search?q=nick&namespace=ens"] {
        let (status, body) = get(&database, uri).await?;
        assert_eq!(
            (status, names(&body)),
            (StatusCode::OK, vec!["nick.eth".to_owned()]),
            "surviving reservation: {body:#}"
        );
        assert_eq!(
            body["data"][0]["expires_at"],
            json!(NEW_NICK_EXPIRY.to_string()),
            "{body:#}"
        );
    }

    let (never_status, never) = get(&database, "/v1/names/neverseen.eth").await?;
    for label in DROPPED {
        let (status, body) = get(&database, &format!("/v1/names/{label}.eth")).await?;
        assert_eq!(
            (status, as_never_seen(&body, label)?),
            (never_status, never.clone()),
            "GET /v1/names/{label}.eth: {body:#}"
        );
    }

    let mut collections = vec![LISTING.to_owned()];
    collections.extend(DROPPED.map(|label| format!("/v1/search?q={label}&namespace=ens")));
    collections.extend(address_name_routes());
    for uri in collections {
        let (status, body) = get(&database, &uri).await?;
        assert_eq!(status, StatusCode::OK, "{uri}: {body:#}");
        assert!(
            DROPPED
                .iter()
                .all(|label| !body.to_string().contains(&format!("{label}.eth"))),
            "{uri}: {body:#}"
        );
    }

    for profile in ["feed", "detail"] {
        let (status, answer) = lookup(&database, lookup_body(profile)).await?;
        assert_eq!(status, StatusCode::OK, "{answer:#}");
        let mut never = answer["data"][2].clone();
        never["input"] = Value::Null;
        for (index, label) in DROPPED.into_iter().enumerate() {
            let mut result = answer["data"][index].clone();
            result["input"] = Value::Null;
            assert_eq!(
                as_never_seen(&result, label)?,
                never,
                "POST /v1/lookup profile={profile} {label}.eth: {answer:#}"
            );
        }
        assert!(
            DROPPED.iter().all(|label| !answer["data"][3]
                .to_string()
                .contains(&format!("{label}.eth"))),
            "POST /v1/lookup profile={profile} reverse {SENDER}: {answer:#}"
        );
    }

    database.cleanup().await
}

/// After `LabelRegistered`, the 2026-12-07 ETHRegistry emits the pointer updates before the
/// resource marker, role grant and mint. The 2026-10-01 registry emitted them last. This is the log
/// order of `ETHRegistrar.register` in block 12287877, logs 209 to 214 of transaction
/// 0x36979c7b8861a45da2b086da6c1fdb5843c45f866b658baa96dc0559e586dc57, with its owner, expiry,
/// subregistry, resolver and role bits, under another label. `control.eth`, one block later on
/// the same registry, is registered in the 2026-10-01 mint-first order as the control.
/// (upstream: .refs/ens_v2_sepolia_20261207/contracts/src/registry/PermissionedRegistry.sol:L500-L518 @ ens_v2_sepolia_20261207@2d1a5f27)
/// (upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L500-L513 @ ens_v2_sepolia_20261001@07e55a05)
#[tokio::test]
async fn a_registration_in_the_redeploy_log_order_serves_its_owner_resolver_and_expiry()
-> Result<()> {
    const REGISTRAR: &str = "0xcb652d346b20cddeccae9083bcf4b3a0a7999e4c";
    const OWNER: &str = "0x7e65be9732cb6623ebb832767c5f363486c63e9c";
    const SUBREGISTRY: &str = "0xbb68d7f2041cc9baa105ad693b0d98fc281c9fc4";
    const RESOLVER: &str = "0x742391c65d06e5d98e78164e34a573f8bc15572f";
    const EXPIRY: u64 = 1_828_171_632;
    const REGISTERED: i64 = 12_287_877;
    const CONTROL: i64 = REGISTERED + 1;
    let database = TestDatabase::new_migrated().await?;
    let pool = &database.pool;
    bigname_manifests::sync_schema_v2_repository(
        pool,
        &bigname_manifests::load_repository(checked_in_profile())?,
    )
    .await?;
    let token_id = token("fresh");
    let control_id = token("control");
    let roles = [20_usize, 24, 148, 152, 156]
        .iter()
        .fold(U256::ZERO, |bitmap, bit| bitmap | (U256::from(1) << *bit));
    let control = pointer_history::mint_first(
        CONTROL,
        control_id,
        "control",
        (OWNER, REGISTRAR, EXPIRY),
        (SUBREGISTRY, RESOLVER, roles),
    )?;
    seed_raw_facts(
        pool,
        [
            (
                NEW_ANNOUNCEMENT,
                NEW_REGISTRY,
                RegistryCreated {}.encode_log_data(),
            ),
            (
                REGISTERED,
                NEW_REGISTRY,
                LabelRegistered {
                    tokenId: token_id,
                    labelHash: keccak256(b"fresh"),
                    label: "fresh".to_owned(),
                    owner: OWNER.parse()?,
                    expiry: EXPIRY,
                    sender: REGISTRAR.parse()?,
                }
                .encode_log_data(),
            ),
            (
                REGISTERED,
                NEW_REGISTRY,
                SubregistryUpdated {
                    tokenId: token_id,
                    subregistry: SUBREGISTRY.parse()?,
                    sender: REGISTRAR.parse()?,
                }
                .encode_log_data(),
            ),
            (
                REGISTERED,
                NEW_REGISTRY,
                ResolverUpdated {
                    tokenId: token_id,
                    resolver: RESOLVER.parse()?,
                    sender: REGISTRAR.parse()?,
                }
                .encode_log_data(),
            ),
            (
                REGISTERED,
                NEW_REGISTRY,
                TokenResource {
                    tokenId: token_id,
                    resource: token_id,
                }
                .encode_log_data(),
            ),
            (
                REGISTERED,
                NEW_REGISTRY,
                EACRolesChanged {
                    resource: token_id,
                    account: OWNER.parse()?,
                    oldRoleBitmap: U256::ZERO,
                    newRoleBitmap: roles,
                }
                .encode_log_data(),
            ),
            (
                REGISTERED,
                NEW_REGISTRY,
                TransferSingle {
                    operator: REGISTRAR.parse()?,
                    from: alloy_primitives::Address::ZERO,
                    to: OWNER.parse()?,
                    id: token_id,
                    value: U256::from(1),
                }
                .encode_log_data(),
            ),
        ]
        .into_iter()
        .chain(control),
    )
    .await?;
    complete_phases(pool).await?;
    interpret_and_project(pool, RunMode::Normal).await?;

    let (status, body) = get(&database, "/v1/names/fresh.eth").await?;
    assert_eq!(status, StatusCode::OK, "{body:#}");
    let lowercase = |value: &Value| value.as_str().map(str::to_ascii_lowercase);
    assert_eq!(
        lowercase(&body["data"]["owner"]).as_deref(),
        Some(OWNER),
        "{body:#}"
    );
    assert_eq!(
        lowercase(&body["data"]["resolver"]["address"]).as_deref(),
        Some(RESOLVER),
        "{body:#}"
    );
    assert_eq!(
        body["data"]["expires_at"],
        json!(EXPIRY.to_string()),
        "{body:#}"
    );

    // The pointer logs list each change once. Their restatement at TokenResource is left out.
    let (status, history) = get(
        &database,
        "/v1/names/fresh.eth/history?include=raw&page_size=100",
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{history:#}");
    let rows = history["data"].as_array().cloned().unwrap_or_default();
    for (kind, log_index) in [("ResolverChanged", 2), ("SubregistryChanged", 1)] {
        let listed: Vec<_> = rows.iter().filter(|row| row["kind"] == kind).collect();
        assert_eq!(listed.len(), 1, "{kind}: {history:#}");
        assert_eq!(listed[0]["log_index"], log_index, "{kind}: {history:#}");
    }
    pointer_history::assert_each_scope_lists_each_pointer_change_once(
        &database,
        (REGISTERED, CONTROL),
        (OWNER, RESOLVER),
    )
    .await?;
    database.cleanup().await
}
