// Every name input carries a byte bound on the whole name and one on each `.`-separated label,
// both checked before normalization: an input at a bound reaches the route's normal path, one
// byte more is refused by the contract the route already has for an unnormalizable name.

use bigname_domain::name_input::{MAX_NAME_INPUT_BYTES, MAX_NAME_INPUT_LABEL_BYTES};

/// A valid ASCII name of exactly `len` bytes: 63-letter labels under `eth`.
fn byte_bound_ascii_name(len: usize) -> String {
    let mut name = (0..len - ".eth".len())
        .map(|index| if index % 64 == 63 { '.' } else { 'a' })
        .collect::<String>();
    name.push_str(".eth");
    assert_eq!(name.len(), len);
    name
}

/// An input label of exactly `len` bytes that normalizes to at most 255 bytes: U+1D41A maps to
/// `a` and U+00AD is ignored.
fn byte_bound_mapped_label(len: usize) -> String {
    let mut label = "\u{1D41A}".repeat((len / 4).min(254));
    while label.len() + 2 <= len {
        label.push('\u{AD}');
    }
    if label.len() < len {
        label.push('a');
    }
    assert_eq!(label.len(), len);
    label
}

/// `name` percent-encoded for a request path, every byte but ASCII letters, digits and `.`.
fn byte_bound_path_name(name: &str) -> String {
    name.bytes()
        .map(|byte| {
            if byte.is_ascii_alphanumeric() || byte == b'.' {
                char::from(byte).to_string()
            } else {
                format!("%{byte:02X}")
            }
        })
        .collect()
}

async fn assert_byte_bound_refusal(database: &TestDatabase, uri: &str) -> Result<()> {
    assert_bound_refusal(database, uri, MAX_NAME_INPUT_BYTES).await
}

/// The refusal comes from the route's name check, before any database read, so the database
/// state cannot change it.
async fn assert_bound_refusal(database: &TestDatabase, uri: &str, bound: usize) -> Result<()> {
    let (status, body) = read_family_response(database, uri).await?;
    let code = &body["error"]["code"];
    let message = body["error"]["message"].as_str().unwrap_or_default();
    assert!(
        status == StatusCode::BAD_REQUEST
            && *code == json!("invalid_input")
            && message.contains(&format!("at most {bound} bytes")),
        "expected 400 invalid_input naming the {bound}-byte bound, got {status} with code {code}: \
         a status other than 400 means the over-bound input reached the handler, not a fixture \
         fault\n{body:#}"
    );
    Ok(())
}

/// The response's status and error code are whatever the route answers for a valid name it
/// holds no row for. Only an input refusal is ruled out.
async fn assert_byte_bound_admits(database: &TestDatabase, uri: &str) -> Result<()> {
    let (status, body) = read_family_response(database, uri).await?;
    assert_ne!(status, StatusCode::BAD_REQUEST, "{body:#}");
    assert_ne!(body["error"]["code"], json!("invalid_input"), "{body:#}");
    Ok(())
}

#[tokio::test]
async fn v2_byte_bound_on_name_route_paths() -> Result<()> {
    let database = TestDatabase::new_migrated().await?;
    let at_bound = byte_bound_ascii_name(MAX_NAME_INPUT_BYTES);
    let over_bound = byte_bound_ascii_name(MAX_NAME_INPUT_BYTES + 1);

    for suffix in ["", "/records", "/history", "/subnames"] {
        assert_byte_bound_admits(&database, &format!("/v1/names/{at_bound}{suffix}")).await?;
        assert_byte_bound_refusal(&database, &format!("/v1/names/{over_bound}{suffix}")).await?;
    }

    database.cleanup().await
}

#[tokio::test]
async fn v2_byte_bound_on_events_name_param() -> Result<()> {
    let database = TestDatabase::new_migrated().await?;
    let at_bound = byte_bound_ascii_name(MAX_NAME_INPUT_BYTES);
    let over_bound = byte_bound_ascii_name(MAX_NAME_INPUT_BYTES + 1);

    for route in ["/v1/events?name=", "/v1/diagnostics/events?name="] {
        assert_byte_bound_admits(&database, &format!("{route}{at_bound}")).await?;
        assert_byte_bound_refusal(&database, &format!("{route}{over_bound}")).await?;
    }

    database.cleanup().await
}

#[tokio::test]
async fn v2_byte_bound_on_names_parent_param() -> Result<()> {
    let database = TestDatabase::new_migrated().await?;
    let at_bound = byte_bound_ascii_name(MAX_NAME_INPUT_BYTES);
    let over_bound = byte_bound_ascii_name(MAX_NAME_INPUT_BYTES + 1);

    assert_byte_bound_admits(
        &database,
        &v2_names_filter_uri(&format!("&parent={at_bound}")),
    )
    .await?;
    assert_byte_bound_refusal(
        &database,
        &v2_names_filter_uri(&format!("&parent={over_bound}")),
    )
    .await?;

    database.cleanup().await
}

#[tokio::test]
async fn v2_byte_bound_on_lookup_name_inputs() -> Result<()> {
    let database = TestDatabase::new_migrated().await?;
    let at_bound = byte_bound_ascii_name(MAX_NAME_INPUT_BYTES);
    let over_bound = byte_bound_ascii_name(MAX_NAME_INPUT_BYTES + 1);

    // The refusal is in-band: the other inputs of the batch are still answered.
    let payload = v2_lookup_json(
        &database,
        json!({"inputs": [
            {"id": "at", "name": at_bound},
            {"id": "over", "name": over_bound},
            {"id": "short", "name": "missing.eth"}
        ]}),
    )
    .await?;
    let results = payload["data"]
        .as_array()
        .expect("lookup data must be an array")
        .iter()
        .map(|result| {
            json!({
                "id": result["input"]["id"],
                "status": result["status"],
                "normalization": result.get("normalization").map(|n| &n["reason"]),
            })
        })
        .collect::<Vec<_>>();
    assert_eq!(
        results,
        [
            json!({"id": "at", "status": "not_found", "normalization": null}),
            json!({"id": "over", "status": "invalid_name", "normalization": "invalid_normalized_name"}),
            json!({"id": "short", "status": "not_found", "normalization": null}),
        ],
        "{payload:#}"
    );

    database.cleanup().await
}

#[tokio::test]
async fn v2_byte_bound_on_search_q() -> Result<()> {
    let database = TestDatabase::new_migrated().await?;
    let at_bound = byte_bound_ascii_name(MAX_NAME_INPUT_BYTES);
    let over_bound = byte_bound_ascii_name(MAX_NAME_INPUT_BYTES + 1);

    for mode in ["", "&match=contains"] {
        assert_byte_bound_admits(
            &database,
            &format!("/v1/search?q={at_bound}&namespace=ens{mode}"),
        )
        .await?;
        assert_byte_bound_refusal(
            &database,
            &format!("/v1/search?q={over_bound}&namespace=ens{mode}"),
        )
        .await?;
    }

    database.cleanup().await
}

// The live read of a reverse resolver's name: one longer than the bound gets the answer an
// unnormalizable name gets today, with no forward call.
#[tokio::test]
async fn v2_byte_bound_on_live_primary_name_claims() -> Result<()> {
    let database = TestDatabase::new_migrated().await?;
    database.initialize_lookup_schema().await?;
    database
        .seed_default_ens_primary_name_fallback_context()
        .await?;
    let lookup_pool = database.lookup_pool().await?;
    seed_schema_v2_ens_primary_name_authority(
        &lookup_pool,
        21_000_003,
        "0xbinding",
        "2026-04-17T00:00:03Z",
    )
    .await?;
    let at_bound = byte_bound_ascii_name(MAX_NAME_INPUT_BYTES);
    let over_bound = byte_bound_ascii_name(MAX_NAME_INPUT_BYTES + 1);
    let reverse_resolver =
        json!("0x000000000000000000000000a2c122be93b0074270ebee7f6b7292c7deb45047");
    // In request order: an unnormalizable name and the over-bound name stop after the reverse
    // name call, the name at the bound goes on to its forward call.
    let (rpc_url, rpc_handle) = spawn_primary_name_mock_rpc(vec![
        reverse_resolver.clone(),
        primary_name_reverse_name_response("bad name.eth"),
        reverse_resolver.clone(),
        primary_name_reverse_name_response(&over_bound),
        reverse_resolver,
        primary_name_reverse_name_response(&at_bound),
        primary_name_universal_resolver_addr60_response(V2_ON_DEMAND_PRIMARY_NAME_ADDRESS),
    ])
    .await?;
    let chain_rpc_urls =
        bigname_lookup::ChainRpcUrls::from_entries(&[format!("ethereum-mainnet={rpc_url}")])?;
    let state = database
        .app_state_with_lookup_chain_rpc_urls(chain_rpc_urls)
        .await?;
    let uri =
        format!("/v1/addresses/{V2_ON_DEMAND_PRIMARY_NAME_ADDRESS}/primary-name?source=verified");
    let read = |state: AppState| {
        let uri = uri.clone();
        async move {
            let response = app_router(state)
                .oneshot(
                    Request::builder()
                        .uri(&uri)
                        .body(Body::empty())
                        .expect("request must build"),
                )
                .await
                .context("verified primary-name request failed")?;
            let status = response.status();
            Ok::<_, anyhow::Error>((status, read_json::<Value>(response).await?))
        }
    };

    let (unnormalizable_status, unnormalizable) = read(state.clone()).await?;
    assert_eq!(unnormalizable_status, StatusCode::OK, "{unnormalizable:#}");
    assert_eq!(
        unnormalizable["data"]["answers"][0]["status"],
        json!("not_found"),
        "{unnormalizable:#}"
    );
    assert!(
        unnormalizable["data"]["answers"][0].get("name").is_none(),
        "{unnormalizable:#}"
    );

    let (over_status, over) = read(state.clone()).await?;
    assert_eq!(over_status, unnormalizable_status, "{over:#}");
    assert_eq!(over["data"], unnormalizable["data"], "{over:#}");

    let (at_status, at) = read(state).await?;
    assert_eq!(at_status, StatusCode::OK, "{at:#}");
    assert_eq!(
        at["data"]["answers"],
        json!([{"source": "verified", "status": "ok", "name": at_bound}]),
        "{at:#}"
    );

    assert_eq!(
        join_primary_name_mock_rpc_requests(rpc_handle).await?.len(),
        7
    );
    lookup_pool.close().await;
    database.cleanup().await
}

#[tokio::test]
async fn v2_label_bound_on_name_route_paths() -> Result<()> {
    let database = TestDatabase::new_migrated().await?;
    let at_bound = byte_bound_path_name(&format!(
        "{}.eth",
        byte_bound_mapped_label(MAX_NAME_INPUT_LABEL_BYTES)
    ));
    let over_bound = byte_bound_path_name(&format!(
        "{}.eth",
        byte_bound_mapped_label(MAX_NAME_INPUT_LABEL_BYTES + 1)
    ));

    for suffix in ["", "/records", "/history", "/subnames"] {
        assert_byte_bound_admits(&database, &format!("/v1/names/{at_bound}{suffix}")).await?;
        assert_bound_refusal(
            &database,
            &format!("/v1/names/{over_bound}{suffix}"),
            MAX_NAME_INPUT_LABEL_BYTES,
        )
        .await?;
    }

    database.cleanup().await
}

#[tokio::test]
async fn v2_label_bound_on_lookup_name_inputs() -> Result<()> {
    let database = TestDatabase::new_migrated().await?;
    let at_bound = format!(
        "{}.eth",
        byte_bound_mapped_label(MAX_NAME_INPUT_LABEL_BYTES)
    );
    let over_bound = format!(
        "{}.eth",
        byte_bound_mapped_label(MAX_NAME_INPUT_LABEL_BYTES + 1)
    );

    let payload = v2_lookup_json(
        &database,
        json!({"inputs": [
            {"id": "at", "name": at_bound},
            {"id": "over", "name": over_bound},
            {"id": "short", "name": "missing.eth"}
        ]}),
    )
    .await?;
    let results = payload["data"]
        .as_array()
        .expect("lookup data must be an array")
        .iter()
        .map(|result| {
            let invalid = result["normalization"]["reason"] == "invalid_normalized_name";
            json!({"id": result["input"]["id"], "status": result["status"], "invalid": invalid})
        })
        .collect::<Vec<_>>();
    assert_eq!(
        results,
        [
            json!({"id": "at", "status": "not_found", "invalid": false}),
            json!({"id": "over", "status": "invalid_name", "invalid": true}),
            json!({"id": "short", "status": "not_found", "invalid": false}),
        ],
        "{payload:#}"
    );

    database.cleanup().await
}

// A stored hydrated name over the bound is served as an invalid claim with no raw name echoed, the
// answer an unnormalizable stored name gets apart from its echo. The over-bound name is valid, so
// only the bound can make it invalid.
#[tokio::test]
async fn v2_byte_bound_on_stored_primary_names() -> Result<()> {
    let database = TestDatabase::new_migrated().await?;
    database
        .seed_snapshot_selector_chain_positions(&json!({
            "ethereum": {
                "chain_id": "ethereum-mainnet",
                "block_number": 21_000_005,
                "block_hash": "0xprimary-stored-bound",
                "timestamp": "2026-04-17T00:00:05Z"
            }
        }))
        .await?;
    let address = V2_ON_DEMAND_PRIMARY_NAME_ADDRESS;
    publish_primary_claim(&database.lookup_pool, "ens", address, b"taytems.eth").await?;
    let provenance = bigname_storage::load_primary_name_current_snapshot(
        &database.lookup_pool,
        address,
        "ens",
        "60",
    )
    .await?
    .context("the published claim is readable")?
    .row
    .claim_provenance;
    let (block, hash): (i64, String) = sqlx::query_as(
        "SELECT block_number, block_hash FROM bigname_phase.chain_lineage
         WHERE chain_id = 'ethereum-mainnet'
           AND canonicality_state IN ('canonical', 'safe', 'finalized')
         ORDER BY block_number DESC, block_hash LIMIT 1",
    )
    .fetch_one(&database.lookup_pool)
    .await?;
    let at_bound = byte_bound_ascii_name(MAX_NAME_INPUT_BYTES);
    let over_bound = byte_bound_ascii_name(MAX_NAME_INPUT_BYTES + 1);
    let uri = format!("/v1/addresses/{address}/primary-name?source=indexed");

    let mut answers = Vec::new();
    for hydrated in ["bad name.eth", over_bound.as_str(), at_bound.as_str()] {
        // The hydration the runner would have stored for this claim's reverse node and resolver.
        let updated = sqlx::query(
            "UPDATE bigname_phase.project_reverse_tuple
             SET hydrated_name = $1, attempt_block = $2, attempt_hash = $3,
                 baseline = jsonb_build_object('reverse_node', $4::text,
                     'resolver_address', $5::text)
             WHERE address = $6 AND namespace = 'ens' AND coin_type = '60'",
        )
        .bind(hydrated)
        .bind(block)
        .bind(&hash)
        .bind(provenance.get("reverse_node").and_then(Value::as_str))
        .bind(provenance.get("resolver_address").and_then(Value::as_str))
        .bind(address)
        .execute(&database.lookup_pool)
        .await?
        .rows_affected();
        assert_eq!(updated, 1, "the claim has one reverse tuple");
        let (status, body) = read_family_response(&database, &uri).await?;
        assert_eq!(status, StatusCode::OK, "{body:#}");
        answers.push(body["data"]["answers"].clone());
    }

    let [unnormalizable, over, at] = answers.try_into().expect("three reads");
    assert_eq!(
        unnormalizable,
        json!([{"source": "indexed", "status": "invalid_name", "raw_claim_name": "bad name.eth"}])
    );
    let mut without_echo = unnormalizable.clone();
    without_echo[0]
        .as_object_mut()
        .expect("an answer object")
        .remove("raw_claim_name");
    assert_eq!(over, without_echo);
    assert_eq!(
        at,
        json!([{"source": "indexed", "status": "ok", "name": at_bound}])
    );

    database.cleanup().await
}

// An event-backed claim over the bound, with no hydration, is served as an invalid claim with no
// raw spelling echoed, whether its spelling is its own normalized form or not.
#[tokio::test]
async fn v2_byte_bound_on_event_backed_primary_names() -> Result<()> {
    let database = TestDatabase::new_migrated().await?;
    database
        .seed_snapshot_selector_chain_positions(&json!({
            "ethereum": {
                "chain_id": "ethereum-mainnet",
                "block_number": 21_000_005,
                "block_hash": "0xprimary-claim-bound",
                "timestamp": "2026-04-17T00:00:05Z"
            }
        }))
        .await?;
    let address = V2_ON_DEMAND_PRIMARY_NAME_ADDRESS;
    publish_primary_claim(&database.lookup_pool, "ens", address, b"taytems.eth").await?;
    let claim: String = sqlx::query_scalar(
        "SELECT claim_event_identity FROM bigname_phase.project_claim_normalization
         WHERE normalized_name = 'taytems.eth'",
    )
    .fetch_one(&database.lookup_pool)
    .await?;
    let at_bound = byte_bound_ascii_name(MAX_NAME_INPUT_BYTES);
    let over_bound = byte_bound_ascii_name(MAX_NAME_INPUT_BYTES + 1);
    let mut uppercase = over_bound.clone();
    uppercase.replace_range(0..1, "A");
    let uri = format!("/v1/addresses/{address}/primary-name?source=indexed");

    let mut answers = Vec::new();
    // (the claim event's spelling, its stored normalized form)
    for (raw, normalized) in [
        (at_bound.as_str(), at_bound.as_str()),
        (over_bound.as_str(), over_bound.as_str()),
        (uppercase.as_str(), over_bound.as_str()),
    ] {
        let updated = sqlx::query(
            "UPDATE bigname_phase.normalized_events
             SET after_state = jsonb_set(after_state, '{raw_name}', to_jsonb($1::text))
             WHERE event_identity = $2",
        )
        .bind(raw)
        .bind(&claim)
        .execute(&database.lookup_pool)
        .await?
        .rows_affected();
        assert_eq!(updated, 1, "the claim has one event");
        sqlx::query(
            "UPDATE bigname_phase.project_claim_normalization
             SET status = 'success', normalized_name = $1
             WHERE claim_event_identity = $2",
        )
        .bind(normalized)
        .bind(&claim)
        .execute(&database.lookup_pool)
        .await?;
        let (status, body) = read_family_response(&database, &uri).await?;
        assert_eq!(status, StatusCode::OK, "{body:#}");
        answers.push(body["data"]["answers"].clone());
    }

    assert_eq!(
        answers,
        [
            json!([{"source": "indexed", "status": "ok", "name": at_bound}]),
            json!([{"source": "indexed", "status": "invalid_name"}]),
            json!([{"source": "indexed", "status": "invalid_name"}]),
        ]
    );

    database.cleanup().await
}
