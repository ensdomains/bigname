use super::*;

const CAROL: &str = "0x00000000000000000000000000000000000000f1";
const LEAF: &str = "leaf.holder.garden.eth";
/// garden.eth expires here. Every registry below it is unchanged by that.
const GARDEN_EXPIRY: i64 = 10;
/// holder.garden.eth is the parent entry of the leaf's WrapperRegistry. It expires here in its test.
const HOLDER_EXPIRY: i64 = 10;
const LATER: i64 = 100;
const LEAF_EXPIRY: i64 = 15;
const LEAF_RENEWED_EXPIRY: i64 = 18;

fn seconds(offset: i64) -> u64 {
    (TIME + offset) as u64
}

/// garden.eth > holder.garden.eth > leaf.holder.garden.eth, each in its own registry. Bob owns
/// the leaf with two token roles and approved Carol on its registry; Alice owns the parent entry
/// a WrapperRegistry gives its root roles to, and approved an operator there.
fn nested_logs(garden_expiry: i64, holder_expiry: i64) -> Logs {
    let mut logs = manual_logs(U256::ZERO, seconds(holder_expiry));
    let mount = |registry: &str, label: &str, child: &str| {
        (
            registry.to_owned(),
            SubregistryUpdated {
                tokenId: id(label),
                subregistry: address(child),
                sender: address(ADMIN),
            }
            .encode_log_data(),
        )
    };
    let (garden_registry, garden) = mount(ETH, "garden", PARENT);
    let (holder_registry, holder) = mount(PARENT, LABEL, WRAPPER);
    logs.roles(0, ETH, U256::ZERO, ADMIN, U256::ZERO, parent_admin())
        .register(
            0,
            ETH,
            "garden",
            ADMIN,
            seconds(garden_expiry),
            U256::ZERO,
        )
        .push(0, &garden_registry, garden)
        .parent(0, PARENT, ETH, "garden", ADMIN)
        .push(2, &holder_registry, holder)
        .register(
            3,
            WRAPPER,
            "leaf",
            BOB,
            seconds(LEAF_EXPIRY),
            bit(24) | bit(152) | bit(156),
        )
        .approve(4, WRAPPER, BOB, CAROL, true);
    logs
}

async fn resource(database: &TestDatabase, registry: &str, label: &str) -> Result<Uuid> {
    Ok(sqlx::query_scalar(
        "SELECT resource_id FROM project_ens_v2_entry_owner
         WHERE chain_id = $1 AND registry = $2 AND entry_key = $3",
    )
    .bind(CHAIN)
    .bind(registry)
    .bind(format!("{:#066x}", id(label)))
    .fetch_one(&database.pool)
    .await?)
}

/// Address, relation, scope kind and powers of every row, in served order.
fn grants(page: &Value) -> Vec<[Value; 4]> {
    page["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            [
                row["address"].clone(),
                row["grant_relation"].clone(),
                row["grant_scope"]["kind"].clone(),
                row["powers"].clone(),
            ]
        })
        .collect()
}

fn sorted(mut rows: Vec<[Value; 4]>) -> Vec<[Value; 4]> {
    rows.sort_by_key(|row| format!("{row:?}"));
    rows
}

fn of_registration(page: &Value, registration: Uuid) -> usize {
    page["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["registration_id"] == registration.to_string())
        .count()
}

/// The registry checks only the entry's own expiry before it honours the owner's, the
/// operators' and the root holders' roles.
/// (upstream: .refs/ens_v2_sepolia_20261207/contracts/src/registry/PermissionedRegistry.sol:L352-L354 @ ens_v2_sepolia_20261207@2d1a5f27)
/// (upstream: .refs/ens_v2_sepolia_20261207/contracts/src/registry/PermissionedRegistry.sol:L634-L648 @ ens_v2_sepolia_20261207@2d1a5f27)
#[tokio::test]
async fn a_live_registration_keeps_its_permissions_when_an_ancestor_expires() -> Result<()> {
    let mut logs = nested_logs(GARDEN_EXPIRY, LATER);
    // A renewal needs the renew role on the registry's root. Alice has it through the parent entry.
    // (upstream: .refs/ens_v2_sepolia_20261207/contracts/src/registry/PermissionedRegistry.sol:L243-L261 @ ens_v2_sepolia_20261207@2d1a5f27)
    logs.renew_by(13, WRAPPER, "leaf", ALICE, seconds(LEAF_RENEWED_EXPIRY))
        .renew(20, ETH, "garden", seconds(LATER))
        .renew_by(22, WRAPPER, "leaf", ALICE, seconds(LATER));
    let database = setup(&logs).await?;
    interpret(&database, false, false).await?;

    publish(&database, GARDEN_EXPIRY - 1).await?;
    let leaf = resource(&database, WRAPPER, "leaf").await?;
    let holder = resource(&database, PARENT, LABEL).await?;
    let leaf_uri = format!("/v1/permissions?registration_id={leaf}");
    let holder_uri = format!("/v1/permissions?registration_id={holder}");
    let before = payload(&database, &leaf_uri).await?;
    let holder_before = payload(&database, &holder_uri).await?;
    let powers = json!(["set_resolver", "admin_set_resolver", "can_transfer_admin"]);
    for expected in [
        [json!(BOB), Value::Null, json!("registry"), powers.clone()],
        [json!(CAROL), json!("operator"), json!("account"), powers],
        [json!(ALICE), json!("holder"), json!("root"), expected_powers()],
        [json!(OPERATOR), json!("operator"), json!("account"), expected_powers()],
    ] {
        assert!(grants(&before).contains(&expected), "{expected:?}: {before:#}");
    }
    assert!(!grants(&holder_before).is_empty(), "{holder_before:#}");
    assert_eq!(before["restrictions"]["kind"], "ens_v2_registry", "{before:#}");
    let by_name = format!("/v1/permissions?name={LEAF}");
    assert_eq!(grants(&payload(&database, &by_name).await?), grants(&before));

    // garden.eth expired, so the name leaf.holder.garden.eth is gone. Its registry is not. A
    // renewal of the leaf in between moves its expiry and changes no role.
    for offset in [GARDEN_EXPIRY, GARDEN_EXPIRY + 1, LEAF_EXPIRY + 1] {
        publish(&database, offset).await?;
        let page = payload(&database, &leaf_uri).await?;
        assert_eq!(grants(&page), grants(&before), "block {offset}: {page:#}");
        assert_eq!(page["restrictions"], before["restrictions"], "block {offset}: {page:#}");
        let paged = pages(&database, &format!("{leaf_uri}&page_size=1")).await?;
        assert_eq!(
            paged.iter().flat_map(grants).collect::<Vec<_>>(),
            grants(&before),
            "block {offset}"
        );
        let page = payload(&database, &holder_uri).await?;
        assert_eq!(grants(&page), grants(&holder_before), "block {offset}: {page:#}");
        let page = payload(&database, &by_name).await?;
        assert_eq!(page["data"], json!([]), "block {offset}: {page:#}");
        for subject in [BOB, CAROL] {
            let page = payload(&database, &format!("/v1/permissions?address={subject}")).await?;
            assert_eq!(of_registration(&page, leaf), 1, "block {offset} {subject}: {page:#}");
        }
        // An address read lists roles held on a registry's root under the root, not the leaf.
        for subject in [ALICE, OPERATOR] {
            let page = payload(&database, &format!("/v1/permissions?address={subject}")).await?;
            assert!(!page["data"].as_array().unwrap().is_empty(), "{subject}: {page:#}");
            assert_eq!(of_registration(&page, leaf), 0, "block {offset} {subject}: {page:#}");
        }
        let named = payload(&database, &format!("/v1/addresses/{BOB}/names?namespace=ens")).await?;
        assert_eq!(named["data"], json!([]), "block {offset}: {named:#}");
    }

    // The leaf's own expiry ends its roles, with the ancestor expired and after its renewal.
    for offset in [LEAF_RENEWED_EXPIRY, 21] {
        publish(&database, offset).await?;
        let page = payload(&database, &leaf_uri).await?;
        assert_eq!(page["data"], json!([]), "block {offset}: {page:#}");
        assert!(page.get("restrictions").is_none(), "block {offset}: {page:#}");
        let page = payload(&database, &holder_uri).await?;
        assert_eq!(grants(&page), grants(&holder_before), "block {offset}: {page:#}");
    }

    publish(&database, 23).await?;
    for uri in [&leaf_uri, &by_name] {
        let page = payload(&database, uri).await?;
        assert_eq!(grants(&page), grants(&before), "{uri}: {page:#}");
    }
    database.cleanup().await
}

/// A WrapperRegistry asks its parent entry for the owner, and an expired entry has none. Alice and
/// her operator then hold only the root roles granted to them, until the entry is renewed.
/// (upstream: .refs/ens_v2_sepolia_20261207/contracts/src/registry/WrapperRegistry.sol:L240-L254 @ ens_v2_sepolia_20261207@2d1a5f27)
/// (upstream: .refs/ens_v2_sepolia_20261207/contracts/src/registry/PermissionedRegistry.sol:L352-L354 @ ens_v2_sepolia_20261207@2d1a5f27)
#[tokio::test]
async fn an_expired_parent_entry_ends_only_the_roles_it_hands_down() -> Result<()> {
    let mut logs = nested_logs(LATER, HOLDER_EXPIRY);
    logs.renew(12, PARENT, LABEL, seconds(LATER));
    let database = setup(&logs).await?;
    interpret(&database, false, false).await?;

    publish(&database, HOLDER_EXPIRY - 1).await?;
    let leaf = resource(&database, WRAPPER, "leaf").await?;
    let uri = format!("/v1/permissions?registration_id={leaf}");
    let before = grants(&payload(&database, &uri).await?);
    for account in [BOB, CAROL] {
        assert!(before.iter().any(|row| row[0] == json!(account)), "{account}: {before:#?}");
    }
    let inherited = [
        [json!(ALICE), json!("holder"), json!("root"), expected_powers()],
        [json!(OPERATOR), json!("operator"), json!("account"), expected_powers()],
    ];
    assert!(inherited.iter().all(|row| before.contains(row)), "{before:#?}");

    let mut expected = before.clone();
    expected.retain(|row| !inherited.contains(row));
    for (account, power) in [(ALICE, "set_subregistry"), (OPERATOR, "set_resolver")] {
        expected.push([json!(account), Value::Null, json!("root"), json!([power])]);
    }
    publish(&database, HOLDER_EXPIRY).await?;
    let served = grants(&payload(&database, &uri).await?);
    assert_eq!(sorted(served), sorted(expected));

    publish(&database, 12).await?;
    assert_eq!(grants(&payload(&database, &uri).await?), before);
    database.cleanup().await
}
