//! The pointer changes of `fresh.eth`, registered in the 2026-12-07 log order, and of
//! `control.eth`, registered in the 2026-10-01 order (`LabelRegistered`, the mint,
//! `TokenResource`, the roles, then the pointers), through every read scope. A pointer-first registration
//! holds each change twice: the pointer log's row, with the name and no resource, and its
//! restatement at `TokenResource`, with both. Each read lists exactly one of them. A mint-first
//! registration holds each change once, at its pointer log, with the resource.
use super::*;

const POINTERS: [&str; 2] = ["SubregistryChanged", "ResolverChanged"];

/// A registration in the 2026-10-01 order: label, mint, resource, roles, then the pointers at
/// logs 4 and 5.
pub(super) fn mint_first(
    block: i64,
    token_id: U256,
    label: &str,
    (owner, registrar, expiry): (&str, &str, u64),
    (subregistry, resolver, roles): (&str, &str, U256),
) -> Result<Vec<(i64, &'static str, alloy_primitives::LogData)>> {
    let logs = vec![
        LabelRegistered {
            tokenId: token_id,
            labelHash: keccak256(label.as_bytes()),
            label: label.to_owned(),
            owner: owner.parse()?,
            expiry,
            sender: registrar.parse()?,
        }
        .encode_log_data(),
        TransferSingle {
            operator: registrar.parse()?,
            from: alloy_primitives::Address::ZERO,
            to: owner.parse()?,
            id: token_id,
            value: U256::from(1),
        }
        .encode_log_data(),
        TokenResource {
            tokenId: token_id,
            resource: token_id,
        }
        .encode_log_data(),
        EACRolesChanged {
            resource: token_id,
            account: owner.parse()?,
            oldRoleBitmap: U256::ZERO,
            newRoleBitmap: roles,
        }
        .encode_log_data(),
        SubregistryUpdated {
            tokenId: token_id,
            subregistry: subregistry.parse()?,
            sender: registrar.parse()?,
        }
        .encode_log_data(),
        ResolverUpdated {
            tokenId: token_id,
            resolver: resolver.parse()?,
            sender: registrar.parse()?,
        }
        .encode_log_data(),
    ];
    Ok(logs
        .into_iter()
        .map(|log| (block, NEW_REGISTRY, log))
        .collect())
}

async fn read(database: &TestDatabase, uri: &str) -> Result<Value> {
    let (status, page) = get(database, uri).await?;
    assert_eq!(status, StatusCode::OK, "{uri}: {page:#}");
    assert_eq!(page["page"]["has_more"], json!(false), "{uri}: {page:#}");
    Ok(page)
}

/// The page's pointer rows at `block` are exactly `expected`, as (kind, log index), and each
/// carries `registration` when one is given.
fn expect(
    page: &Value,
    uri: &str,
    block: i64,
    expected: &[(&str, i64)],
    registration: Option<&Value>,
) {
    let rows: Vec<&Value> = page["data"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|row| row["block_number"] == block)
        .filter(|row| {
            row["kind"]
                .as_str()
                .is_some_and(|kind| POINTERS.contains(&kind))
        })
        .collect();
    let mut listed: Vec<(String, i64)> = rows
        .iter()
        .map(|row| {
            (
                row["kind"].as_str().unwrap_or_default().to_owned(),
                row["log_index"].as_i64().unwrap_or(-1),
            )
        })
        .collect();
    listed.sort();
    let mut wanted: Vec<(String, i64)> = expected
        .iter()
        .map(|(kind, log_index)| ((*kind).to_owned(), *log_index))
        .collect();
    wanted.sort();
    assert_eq!(listed, wanted, "{uri} block {block}: {page:#}");
    if let Some(registration) = registration {
        for row in rows {
            assert_eq!(&row["registration_id"], registration, "{uri}: {row:#}");
        }
    }
}

/// The log indexes of the page's `kind` rows at `block`.
fn kind_logs(page: &Value, block: i64, kind: &str) -> Vec<i64> {
    page["data"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|row| row["block_number"] == block && row["kind"] == kind)
        .filter_map(|row| row["log_index"].as_i64())
        .collect()
}

/// Registration-keyed reads (`?registration_id=`, and a name's or the owner's
/// `scope=registration`) list the row with the resource: `fresh.eth`'s restatement at log 3,
/// `control.eth`'s rows at their pointer logs. Name, contract, resolver and the owner's other
/// reads list the pointer log's row. The name reads cover the three selectors: `scope=name`
/// reads the name, and `scope=both` and `?name=` read the name or its resources, where both
/// `fresh.eth` rows match and the restatement is dropped.
pub(super) async fn assert_each_scope_lists_each_pointer_change_once(
    database: &TestDatabase,
    (fresh, control): (i64, i64),
    (owner, resolver): (&str, &str),
) -> Result<()> {
    let at_pointer_logs = |subregistry: i64, set: i64| {
        [
            ("SubregistryChanged", subregistry),
            ("ResolverChanged", set),
        ]
    };
    let cases = [
        (
            "fresh.eth",
            fresh,
            at_pointer_logs(1, 2),
            at_pointer_logs(3, 3),
        ),
        (
            "control.eth",
            control,
            at_pointer_logs(4, 5),
            at_pointer_logs(4, 5),
        ),
    ];
    for (name, block, by_name, by_registration) in cases {
        let (status, detail) = get(database, &format!("/v1/names/{name}")).await?;
        assert_eq!(status, StatusCode::OK, "{name}: {detail:#}");
        let registration = &detail["data"]["registration_id"];
        let id = registration
            .as_str()
            .with_context(|| format!("{name} has no registration_id: {detail:#}"))?;
        for uri in [
            format!("/v1/events?registration_id={id}&include=raw,total_count&page_size=200"),
            format!(
                "/v1/names/{name}/history?scope=registration&include=raw,total_count&page_size=200"
            ),
        ] {
            let page = read(database, &uri).await?;
            expect(&page, &uri, block, &by_registration, Some(registration));
            let rows = page["data"].as_array().map_or(0, Vec::len);
            assert_eq!(page["page"]["total_count"], json!(rows), "{uri}: {page:#}");
            // A mint is a transfer from the zero address, which writes no row in either
            // order, so the registration lists no token-control transfer.
            assert!(
                kind_logs(&page, block, "TokenControlTransferred").is_empty(),
                "{uri}: {page:#}"
            );
        }
        for uri in [
            format!("/v1/names/{name}/history?scope=name&include=raw&page_size=200"),
            format!("/v1/names/{name}/history?scope=both&include=raw&page_size=200"),
            format!("/v1/events?name={name}&include=raw&page_size=200"),
        ] {
            let page = read(database, &uri).await?;
            expect(&page, &uri, block, &by_name, None);
        }
    }

    let uri = format!("/v1/events?contract_address={NEW_REGISTRY}&include=raw&page_size=200");
    let page = read(database, &uri).await?;
    expect(&page, &uri, fresh, &at_pointer_logs(1, 2), None);
    expect(&page, &uri, control, &at_pointer_logs(4, 5), None);
    let uri = format!("/v1/events?resolver=11155111:{resolver}&include=raw&page_size=200");
    let page = read(database, &uri).await?;
    expect(&page, &uri, fresh, &[("ResolverChanged", 2)], None);
    expect(&page, &uri, control, &[("ResolverChanged", 5)], None);

    // The owner's address history reads by resource in `scope=registration`, where the pointer
    // log's resource-less row is no member, and by name and resource in `scope=both`.
    let uri = format!("/v1/addresses/{owner}/history?scope=registration&include=raw&page_size=200");
    let page = read(database, &uri).await?;
    expect(&page, &uri, fresh, &at_pointer_logs(3, 3), None);
    expect(&page, &uri, control, &at_pointer_logs(4, 5), None);
    let uri = format!("/v1/addresses/{owner}/history?scope=both&include=raw&page_size=200");
    let page = read(database, &uri).await?;
    expect(&page, &uri, fresh, &at_pointer_logs(1, 2), None);
    expect(&page, &uri, control, &at_pointer_logs(4, 5), None);

    // Diagnostics audit the rows as stored: both copies of each `fresh.eth` change.
    let uri = "/v1/diagnostics/events?name=fresh.eth&page_size=200";
    let page = read(database, uri).await?;
    for kind in POINTERS {
        let identities: Vec<&str> = page["data"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|row| row["event_kind"] == kind)
            .filter(|row| row["chain_position"]["block_number"] == fresh)
            .filter_map(|row| row["event_identity"].as_str())
            .collect();
        assert_eq!(identities.len(), 2, "{uri} {kind}: {page:#}");
        assert_eq!(
            identities
                .iter()
                .filter(|identity| identity.contains(":linked-restatement:"))
                .count(),
            1,
            "{uri} {kind}: {page:#}"
        );
    }
    Ok(())
}

/// A registry nothing mounts until `parent.eth` points at it, so its token has no name when it
/// registers, pointer first.
const CHILD: &str = "0x00000000000000000000000000000000000000d7";
/// The registrant of every registration in the unnamed-token test.
const OWNER: &str = "0x00000000000000000000000000000000000000a7";
/// A registry nothing ever mounts, so its token never has a name.
const NEVER_MOUNTED: &str = "0x00000000000000000000000000000000000000d8";
/// The holder `b` is transferred to. The transfer is its only anchor, and that anchor has a
/// resource and no name.
const RECEIVER: &str = "0x00000000000000000000000000000000000000b7";
/// A registry `alpha.eth` mounts when `x` registers in it, and `beta.eth` mounts after
/// `alpha.eth` lets it go, so the registration is read today under a name other than its first.
const REMOUNTED: &str = "0x00000000000000000000000000000000000000d9";
const UNNAMED_RESOLVER: &str = "0x00000000000000000000000000000000000000e7";

/// A pointer-first registration of `label` in `registry` at `block`, without roles or mint:
/// `LabelRegistered` (log 0), `ResolverUpdated` (log 1), then `TokenResource` (log 2).
fn pointer_first(
    registry: &'static str,
    label: &str,
    block: i64,
) -> Result<Vec<(i64, &'static str, alloy_primitives::LogData)>> {
    pointer_first_by(registry, label, block, OWNER)
}

/// [`pointer_first`] with `owner` as the registrant and the pointer's sender.
fn pointer_first_by(
    registry: &'static str,
    label: &str,
    block: i64,
    owner: &str,
) -> Result<Vec<(i64, &'static str, alloy_primitives::LogData)>> {
    let resolver = ResolverUpdated {
        tokenId: token(label),
        resolver: UNNAMED_RESOLVER.parse()?,
        sender: owner.parse()?,
    }
    .encode_log_data();
    pointer_first_with(registry, label, block, owner, resolver)
}

/// A pointer-first registration by `owner` whose pointer log (log 1) is `pointer`.
fn pointer_first_with(
    registry: &'static str,
    label: &str,
    block: i64,
    owner: &str,
    pointer: alloy_primitives::LogData,
) -> Result<Vec<(i64, &'static str, alloy_primitives::LogData)>> {
    let owner: alloy_primitives::Address = owner.parse()?;
    Ok(vec![
        (
            block,
            registry,
            LabelRegistered {
                tokenId: token(label),
                labelHash: keccak256(label.as_bytes()),
                label: label.to_owned(),
                owner,
                expiry: u64::MAX,
                sender: owner,
            }
            .encode_log_data(),
        ),
        (block, registry, pointer),
        (
            block,
            registry,
            TokenResource {
                tokenId: token(label),
                resource: token(label),
            }
            .encode_log_data(),
        ),
    ])
}

/// Codex 4830646574 through the routes. `a` registers pointer first in `CHILD` while nothing
/// mounts it, so it has no name, and `Fresh` registers pointer first in the ETHRegistry, where
/// its label does not normalize, so it has a shadow name only. Each pointer change of `a` is
/// listed once by every read that lists it. The pointer log's row (log 1) has no name and no
/// resource, so only contract and resolver reads list it. Its restatement at `TokenResource`
/// (log 2) has the resource only, so registration-keyed reads and every read of the name or its
/// resources list it, with the mount's row. The name's `scope=name` history lists the mount's
/// row only. The shadow-named change is listed once by the contract and resolver reads and by
/// the owner's walk, which leave its restatement out. `b` registers pointer first in a registry
/// nothing ever mounts and moves to `RECEIVER`, whose address read lists its change once. `x`
/// registers under `alpha.eth`, and its registry moves to `beta.eth`: every read of
/// `x.beta.eth` but `scope=name` lists its change once.
#[tokio::test]
async fn an_unnamed_pointer_first_registration_lists_each_pointer_change_once() -> Result<()> {
    const ANNOUNCED: i64 = 12_287_870;
    const REGISTERED: i64 = ANNOUNCED + 1;
    const SHADOWED: i64 = ANNOUNCED + 2;
    const PARENT: i64 = ANNOUNCED + 3;
    const MOUNTED: i64 = ANNOUNCED + 4;
    const UNMOUNTED: i64 = ANNOUNCED + 5;
    const MOVED: i64 = ANNOUNCED + 6;
    const MOUNTED_A: i64 = ANNOUNCED + 7;
    const RENAMED: i64 = ANNOUNCED + 8;
    const UNMOUNTED_A: i64 = ANNOUNCED + 9;
    const MOUNTED_B: i64 = ANNOUNCED + 10;
    let database = TestDatabase::new_migrated().await?;
    let pool = &database.pool;
    bigname_manifests::sync_schema_v2_repository(
        pool,
        &bigname_manifests::load_repository(checked_in_profile())?,
    )
    .await?;
    let owner: alloy_primitives::Address = "0x00000000000000000000000000000000000000a7".parse()?;
    let mut facts = vec![
        (
            NEW_ANNOUNCEMENT,
            NEW_REGISTRY,
            RegistryCreated {}.encode_log_data(),
        ),
        (ANNOUNCED, CHILD, RegistryCreated {}.encode_log_data()),
        (
            ANNOUNCED,
            NEVER_MOUNTED,
            RegistryCreated {}.encode_log_data(),
        ),
        (ANNOUNCED, REMOUNTED, RegistryCreated {}.encode_log_data()),
    ];
    facts.extend(pointer_first(CHILD, "a", REGISTERED)?);
    facts.extend(pointer_first(NEW_REGISTRY, "Fresh", SHADOWED)?);
    facts.push((
        PARENT,
        NEW_REGISTRY,
        LabelRegistered {
            tokenId: token("parent"),
            labelHash: keccak256(b"parent"),
            label: "parent".to_owned(),
            owner,
            expiry: u64::MAX,
            sender: owner,
        }
        .encode_log_data(),
    ));
    facts.push((
        MOUNTED,
        NEW_REGISTRY,
        SubregistryUpdated {
            tokenId: token("parent"),
            subregistry: CHILD.parse()?,
            sender: owner,
        }
        .encode_log_data(),
    ));
    facts.extend(pointer_first(NEVER_MOUNTED, "b", UNMOUNTED)?);
    facts.push((
        MOVED,
        NEVER_MOUNTED,
        TransferSingle {
            operator: owner,
            from: owner,
            to: RECEIVER.parse()?,
            id: token("b"),
            value: U256::from(1),
        }
        .encode_log_data(),
    ));
    let mount = |parent: &str, subregistry: &str| -> Result<alloy_primitives::LogData> {
        Ok(SubregistryUpdated {
            tokenId: token(parent),
            subregistry: subregistry.parse()?,
            sender: owner,
        }
        .encode_log_data())
    };
    for parent in ["alpha", "beta"] {
        facts.push((
            MOUNTED_A,
            NEW_REGISTRY,
            LabelRegistered {
                tokenId: token(parent),
                labelHash: keccak256(parent.as_bytes()),
                label: parent.to_owned(),
                owner,
                expiry: u64::MAX,
                sender: owner,
            }
            .encode_log_data(),
        ));
    }
    facts.push((MOUNTED_A, NEW_REGISTRY, mount("alpha", REMOUNTED)?));
    facts.extend(pointer_first(REMOUNTED, "x", RENAMED)?);
    facts.push((
        UNMOUNTED_A,
        NEW_REGISTRY,
        mount("alpha", "0x0000000000000000000000000000000000000000")?,
    ));
    facts.push((MOUNTED_B, NEW_REGISTRY, mount("beta", REMOUNTED)?));
    seed_raw_facts(pool, facts).await?;
    complete_phases(pool).await?;
    interpret_and_project(pool, RunMode::Normal).await?;

    let resolver = [("ResolverChanged", 1)];
    let (status, detail) = get(&database, "/v1/names/a.parent.eth").await?;
    assert_eq!(status, StatusCode::OK, "{detail:#}");
    let id = detail["data"]["registration_id"]
        .as_str()
        .with_context(|| format!("a.parent.eth has no registration_id: {detail:#}"))?;
    for uri in [
        format!("/v1/events?registration_id={id}&include=raw,total_count&page_size=200"),
        "/v1/names/a.parent.eth/history?scope=registration&include=raw,total_count&page_size=200"
            .to_owned(),
    ] {
        let page = read(&database, &uri).await?;
        expect(&page, &uri, REGISTERED, &[("ResolverChanged", 2)], None);
        expect(&page, &uri, MOUNTED, &[("ResolverChanged", 0)], None);
        let rows = page["data"].as_array().map_or(0, Vec::len);
        assert_eq!(page["page"]["total_count"], json!(rows), "{uri}: {page:#}");
    }
    let uri = "/v1/names/a.parent.eth/history?scope=name&include=raw&page_size=200";
    let page = read(&database, uri).await?;
    expect(&page, uri, REGISTERED, &[], None);
    expect(&page, uri, MOUNTED, &[("ResolverChanged", 0)], None);
    // A read of the name or its resources contains the registration's rows: no copy of the
    // change at REGISTERED has the name, so the read keeps the nameless restatement.
    for uri in [
        "/v1/names/a.parent.eth/history?scope=both&include=raw,total_count&page_size=200",
        "/v1/events?name=a.parent.eth&include=raw,total_count&page_size=200",
    ] {
        let page = read(&database, uri).await?;
        expect(&page, uri, REGISTERED, &[("ResolverChanged", 2)], None);
        expect(&page, uri, MOUNTED, &[("ResolverChanged", 0)], None);
        let rows = page["data"].as_array().map_or(0, Vec::len);
        assert_eq!(page["page"]["total_count"], json!(rows), "{uri}: {page:#}");
    }
    // The owner's address history, and `/v1/events?address=`, which pages through the same walk
    // in `scope=both`, reach `a` through its resource, which the mount's grant names the owner
    // of. The owner's other names have rows at MOUNTED too, so only `a`'s kind is read there.
    for uri in [
        format!("/v1/addresses/{OWNER}/history?scope=registration&include=raw&page_size=200"),
        format!("/v1/addresses/{OWNER}/history?scope=both&include=raw&page_size=200"),
        format!("/v1/events?address={OWNER}&include=raw&page_size=200"),
    ] {
        let page = read(&database, &uri).await?;
        expect(&page, &uri, REGISTERED, &[("ResolverChanged", 2)], None);
        assert_eq!(
            kind_logs(&page, MOUNTED, "ResolverChanged"),
            [0_i64],
            "{uri}: {page:#}"
        );
    }
    // `Fresh`'s pointer log row has its shadow name, which its registration's grant gives the owner
    // as an anchor. The owner's walk lists that row and leaves out the restatement, which
    // carries the same shadow name: one copy.
    for uri in [
        format!("/v1/addresses/{OWNER}/history?scope=both&include=raw&page_size=200"),
        format!("/v1/events?address={OWNER}&include=raw&page_size=200"),
    ] {
        let page = read(&database, &uri).await?;
        expect(&page, &uri, SHADOWED, &[("ResolverChanged", 1)], None);
    }
    // `RECEIVER`'s only anchor is `b`'s resource, with no name. A resolver keeps
    // `/v1/events?address=` off the walk, so the address anchors alone decide. No pointer log
    // row has a resource, so they list the restatement: the change, once.
    let uri = format!(
        "/v1/events?address={RECEIVER}&resolver=11155111:{UNNAMED_RESOLVER}\
         &include=raw,total_count&page_size=200"
    );
    let page = read(&database, &uri).await?;
    expect(&page, &uri, UNMOUNTED, &[("ResolverChanged", 2)], None);
    let rows = page["data"].as_array().map_or(0, Vec::len);
    assert_eq!(rows, 1, "{uri}: {page:#}");
    assert_eq!(page["page"]["total_count"], json!(rows), "{uri}: {page:#}");
    // `x` registered as `x.alpha.eth` and is read today as `x.beta.eth`. Its pointer log row
    // (log 1) carries `x.alpha.eth` and no resource, and its restatement (log 2) carries
    // `x.alpha.eth` and the resource. A read of `x.beta.eth` or its resource cannot list the
    // pointer log row, so it keeps the restatement, as the registration reads do. The second
    // mount restates the pointer under `x.beta.eth` at MOUNTED_B.
    let (status, detail) = get(&database, "/v1/names/x.beta.eth").await?;
    assert_eq!(status, StatusCode::OK, "{detail:#}");
    let id = detail["data"]["registration_id"]
        .as_str()
        .with_context(|| format!("x.beta.eth has no registration_id: {detail:#}"))?;
    for uri in [
        format!("/v1/events?registration_id={id}&include=raw,total_count&page_size=200"),
        "/v1/names/x.beta.eth/history?scope=registration&include=raw,total_count&page_size=200"
            .to_owned(),
        "/v1/names/x.beta.eth/history?scope=both&include=raw,total_count&page_size=200".to_owned(),
        "/v1/events?name=x.beta.eth&include=raw,total_count&page_size=200".to_owned(),
    ] {
        let page = read(&database, &uri).await?;
        expect(&page, &uri, RENAMED, &[("ResolverChanged", 2)], None);
        expect(&page, &uri, MOUNTED_B, &[("ResolverChanged", 0)], None);
        let rows = page["data"].as_array().map_or(0, Vec::len);
        assert_eq!(page["page"]["total_count"], json!(rows), "{uri}: {page:#}");
    }
    let uri = "/v1/names/x.beta.eth/history?scope=name&include=raw&page_size=200";
    let page = read(&database, uri).await?;
    expect(&page, uri, RENAMED, &[], None);
    expect(&page, uri, MOUNTED_B, &[("ResolverChanged", 0)], None);
    // The owner holds `x.alpha.eth` from the registration's grant, so its walk lists the pointer
    // log row by that name and leaves the restatement out: one copy.
    let uri = format!("/v1/addresses/{OWNER}/history?scope=both&include=raw&page_size=200");
    let page = read(&database, &uri).await?;
    expect(&page, &uri, RENAMED, &[("ResolverChanged", 1)], None);
    // Diagnostics audit the rows as stored. A read by name reaches the restatement through the
    // resource, and no read by name reaches the pointer log's row, which has neither.
    let uri = "/v1/diagnostics/events?name=a.parent.eth&page_size=200";
    let page = read(&database, uri).await?;
    let identities: Vec<&str> = page["data"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|row| row["event_kind"] == "ResolverChanged")
        .filter(|row| row["chain_position"]["block_number"] == REGISTERED)
        .filter_map(|row| row["event_identity"].as_str())
        .collect();
    assert_eq!(identities.len(), 1, "{uri}: {page:#}");
    assert!(
        identities[0].contains(":ResolverChanged:linked-restatement:"),
        "{uri}: {page:#}"
    );
    for (registry, block) in [(CHILD, REGISTERED), (NEW_REGISTRY, SHADOWED)] {
        for uri in [
            format!("/v1/events?contract_address={registry}&include=raw&page_size=200"),
            format!("/v1/events?resolver=11155111:{UNNAMED_RESOLVER}&include=raw&page_size=200"),
        ] {
            let page = read(&database, &uri).await?;
            expect(&page, &uri, block, &resolver, None);
        }
    }
    database.cleanup().await
}

/// A walked address read's page, checked to come from the catalogue, whose `total_count` the
/// walk recounts in its authoritative mode, and to count exactly its rows.
async fn walked(database: &TestDatabase, uri: &str) -> Result<Value> {
    let stats = std::sync::Arc::new(std::sync::Mutex::new(
        bigname_storage::AddressHistoryWorkingSet::default(),
    ));
    let page =
        bigname_storage::with_address_history_working_set(stats.clone(), read(database, uri))
            .await?;
    let stats = stats.lock().expect("address-history stats lock").clone();
    assert_eq!(
        stats.counters.get("catalogue"),
        Some(&1),
        "{uri}: {stats:?}"
    );
    let rows = page["data"].as_array().map_or(0, Vec::len);
    assert_eq!(page["page"]["total_count"], json!(rows), "{uri}: {page:#}");
    Ok(page)
}

/// `x` registers pointer first under `alpha.eth`, and its registry moves to `beta.eth`. The
/// pointer log's row and its restatement keep `x.alpha.eth`. An address that holds `x` only after
/// the move reaches the restatement through the resource, and no read of it lists the pointer log
/// row, so its `scope=both` history and `/v1/events?address=` list the restatement: the change,
/// once. `y` is the same with its subregistry. A role holder lists the restatement whether its
/// role came before or after the move, also once another registration has taken `x.alpha.eth`,
/// and one whose role was revoked before the move lists neither row. The registrant, and a holder
/// that took `z` before the move, hold the first name and list the pointer log's row: still
/// once. `w`'s registrant, read as a manager after another registrant takes `w.alpha.eth`, also
/// manages that first name historically and lists the pointer log's row. Each page comes from the
/// catalogue, and its `total_count`, recounted authoritatively, equals its rows.
#[tokio::test]
async fn a_holder_after_a_remount_lists_the_first_pointer_change_once() -> Result<()> {
    const ANNOUNCED: i64 = 12_287_870;
    const MOUNTED_A: i64 = ANNOUNCED + 1;
    const RENAMED: i64 = ANNOUNCED + 2;
    const RENAMED_Y: i64 = ANNOUNCED + 3;
    const RENAMED_Z: i64 = ANNOUNCED + 4;
    const EARLY: i64 = ANNOUNCED + 5;
    const REVOKED: i64 = ANNOUNCED + 6;
    const UNMOUNTED_A: i64 = ANNOUNCED + 7;
    const MOUNTED_B: i64 = ANNOUNCED + 8;
    const TRANSFERRED: i64 = ANNOUNCED + 9;
    const GRANTED: i64 = ANNOUNCED + 10;
    const RETAKEN: i64 = ANNOUNCED + 11;
    const RETAKEN_X: i64 = ANNOUNCED + 12;
    /// The registry `alpha.eth` mounts once `x` has left, where another `x` takes `x.alpha.eth`.
    const SECOND: &str = "0x00000000000000000000000000000000000000da";
    /// Takes `x` and `y` after the move.
    const TRANSFEREE: &str = "0x00000000000000000000000000000000000000c7";
    /// Takes `z` before the move and keeps it.
    const HOLDER_BOTH: &str = "0x00000000000000000000000000000000000000c8";
    /// Granted a role on `x` after the move.
    const ROLE_HOLDER: &str = "0x00000000000000000000000000000000000000c9";
    /// Granted a role on `x` before the move, and still holding it.
    const ROLE_HOLDER_BEFORE: &str = "0x00000000000000000000000000000000000000ca";
    /// Granted a role on `x` and revoked before the move.
    const ROLE_HOLDER_REVOKED: &str = "0x00000000000000000000000000000000000000cb";
    /// Holds nothing.
    const UNRELATED: &str = "0x00000000000000000000000000000000000000cc";
    /// Registers `w` under `alpha.eth` and never transfers it, so it holds and manages
    /// `w.beta.eth` after the move.
    const W_REGISTRANT: &str = "0x00000000000000000000000000000000000000ce";
    /// Registers the other `w` that takes `w.alpha.eth` after the move.
    const W_RETAKER: &str = "0x00000000000000000000000000000000000000cf";
    const Y_SUBREGISTRY: &str = "0x00000000000000000000000000000000000000f7";
    let database = TestDatabase::new_migrated().await?;
    let pool = &database.pool;
    bigname_manifests::sync_schema_v2_repository(
        pool,
        &bigname_manifests::load_repository(checked_in_profile())?,
    )
    .await?;
    let owner: alloy_primitives::Address = OWNER.parse()?;
    let roles = [20_usize, 24, 148, 152, 156]
        .iter()
        .fold(U256::ZERO, |bitmap, bit| bitmap | (U256::from(1) << *bit));
    let role = |account: &str, old: U256, new: U256| -> Result<alloy_primitives::LogData> {
        Ok(EACRolesChanged {
            resource: token("x"),
            account: account.parse()?,
            oldRoleBitmap: old,
            newRoleBitmap: new,
        }
        .encode_log_data())
    };
    let transfer = |label: &str, to: &str| -> Result<alloy_primitives::LogData> {
        Ok(TransferSingle {
            operator: owner,
            from: owner,
            to: to.parse()?,
            id: token(label),
            value: U256::from(1),
        }
        .encode_log_data())
    };
    let mount = |parent: &str, subregistry: &str| -> Result<alloy_primitives::LogData> {
        Ok(SubregistryUpdated {
            tokenId: token(parent),
            subregistry: subregistry.parse()?,
            sender: owner,
        }
        .encode_log_data())
    };
    let mut facts = vec![
        (
            NEW_ANNOUNCEMENT,
            NEW_REGISTRY,
            RegistryCreated {}.encode_log_data(),
        ),
        (ANNOUNCED, REMOUNTED, RegistryCreated {}.encode_log_data()),
        (ANNOUNCED, SECOND, RegistryCreated {}.encode_log_data()),
    ];
    for parent in ["alpha", "beta"] {
        facts.push((
            MOUNTED_A,
            NEW_REGISTRY,
            LabelRegistered {
                tokenId: token(parent),
                labelHash: keccak256(parent.as_bytes()),
                label: parent.to_owned(),
                owner,
                expiry: u64::MAX,
                sender: owner,
            }
            .encode_log_data(),
        ));
    }
    facts.push((MOUNTED_A, NEW_REGISTRY, mount("alpha", REMOUNTED)?));
    facts.extend(pointer_first(REMOUNTED, "x", RENAMED)?);
    facts.extend(pointer_first_with(
        REMOUNTED,
        "y",
        RENAMED_Y,
        OWNER,
        SubregistryUpdated {
            tokenId: token("y"),
            subregistry: Y_SUBREGISTRY.parse()?,
            sender: owner,
        }
        .encode_log_data(),
    )?);
    facts.extend(pointer_first(REMOUNTED, "z", RENAMED_Z)?);
    facts.push((
        EARLY,
        REMOUNTED,
        role(ROLE_HOLDER_BEFORE, U256::ZERO, roles)?,
    ));
    facts.push((
        EARLY,
        REMOUNTED,
        role(ROLE_HOLDER_REVOKED, U256::ZERO, roles)?,
    ));
    facts.push((EARLY, REMOUNTED, transfer("z", HOLDER_BOTH)?));
    // `w` registers pointer first after the block's three logs: its pointer log is log 4 and
    // its restatement log 5.
    facts.extend(pointer_first_by(REMOUNTED, "w", EARLY, W_REGISTRANT)?);
    facts.push((
        REVOKED,
        REMOUNTED,
        role(ROLE_HOLDER_REVOKED, roles, U256::ZERO)?,
    ));
    facts.push((
        UNMOUNTED_A,
        NEW_REGISTRY,
        mount("alpha", "0x0000000000000000000000000000000000000000")?,
    ));
    facts.push((MOUNTED_B, NEW_REGISTRY, mount("beta", REMOUNTED)?));
    facts.push((TRANSFERRED, REMOUNTED, transfer("x", TRANSFEREE)?));
    facts.push((TRANSFERRED, REMOUNTED, transfer("y", TRANSFEREE)?));
    facts.push((GRANTED, REMOUNTED, role(ROLE_HOLDER, U256::ZERO, roles)?));
    // `alpha.eth` mounts another registry, where another `x` registers: `x.alpha.eth` is bound
    // again, to that registration's resource.
    facts.push((RETAKEN, NEW_REGISTRY, mount("alpha", SECOND)?));
    facts.extend(pointer_first(SECOND, "x", RETAKEN_X)?);
    facts.extend(pointer_first_by(SECOND, "w", RETAKEN_X, W_RETAKER)?);
    seed_raw_facts(pool, facts).await?;
    complete_phases(pool).await?;
    interpret_and_project(pool, RunMode::Normal).await?;

    let reads = |address: &str| {
        [
            format!(
                "/v1/addresses/{address}/history?scope=both&include=raw,total_count&page_size=200"
            ),
            format!("/v1/events?address={address}&include=raw,total_count&page_size=200"),
        ]
    };
    let restated = [("ResolverChanged", 2)];
    let by_pointer_log = [("ResolverChanged", 1)];
    // The registration's grant names the registrant, so it holds `x.alpha.eth` and lists the
    // pointer log rows by it. `HOLDER_BOTH` took `z` while it was `z.alpha.eth`.
    for uri in reads(OWNER) {
        let page = walked(&database, &uri).await?;
        expect(&page, &uri, RENAMED, &by_pointer_log, None);
        expect(&page, &uri, RENAMED_Y, &[("SubregistryChanged", 1)], None);
        expect(&page, &uri, RENAMED_Z, &by_pointer_log, None);
    }
    for uri in reads(HOLDER_BOTH) {
        let page = walked(&database, &uri).await?;
        expect(&page, &uri, RENAMED_Z, &by_pointer_log, None);
    }
    // `TRANSFEREE` holds `x.beta.eth` and `y.beta.eth` only. Its `scope=registration` history
    // lists the same rows.
    let mut transferee = reads(TRANSFEREE).to_vec();
    transferee.push(format!(
        "/v1/addresses/{TRANSFEREE}/history?scope=registration&include=raw,total_count&page_size=200"
    ));
    for uri in &transferee {
        let page = walked(&database, uri).await?;
        expect(&page, uri, RENAMED, &restated, None);
        expect(&page, uri, RENAMED_Y, &[("SubregistryChanged", 2)], None);
    }
    // A subregistry change is a kind the catalogue counts directly, by name and resource.
    let uri = format!(
        "/v1/addresses/{TRANSFEREE}/history?scope=both&kind=SubregistryChanged\
         &include=raw,total_count&page_size=200"
    );
    let page = walked(&database, &uri).await?;
    expect(&page, &uri, RENAMED_Y, &[("SubregistryChanged", 2)], None);
    // One page at a time, the restatement is listed on exactly one page, and the pages hold
    // the rows of the single page.
    let base = format!("/v1/addresses/{TRANSFEREE}/history?scope=both&include=raw&page_size=1");
    let mut cursor: Option<String> = None;
    let mut paged = Vec::new();
    loop {
        let uri = match &cursor {
            Some(cursor) => format!("{base}&cursor={cursor}"),
            None => base.clone(),
        };
        let (status, page) = get(&database, &uri).await?;
        assert_eq!(status, StatusCode::OK, "{uri}: {page:#}");
        paged.extend(page["data"].as_array().into_iter().flatten().cloned());
        cursor = page["page"]["next_cursor"].as_str().map(str::to_owned);
        if cursor.is_none() {
            break;
        }
    }
    let paged = json!({ "data": paged });
    expect(&paged, &base, RENAMED, &restated, None);
    let whole = walked(&database, &transferee[0]).await?;
    assert_eq!(
        paged["data"].as_array().map(Vec::len),
        whole["data"].as_array().map(Vec::len),
        "{base}: {paged:#}"
    );
    // Role holders hold `x.beta.eth`, whose binding selects the resource. Their role reaches
    // `x.alpha.eth` only through `x`'s resource, where its binding is closed, though another
    // registration holds that name now: the walk does not read the role holder's history by
    // it, so the page and its count both keep the restatement. A role revoked before the move
    // leaves no name and no resource to read by.
    let none: [(&str, i64); 0] = [];
    for (holder, rows) in [
        (ROLE_HOLDER, &restated[..]),
        (ROLE_HOLDER_BEFORE, &restated[..]),
        (ROLE_HOLDER_REVOKED, &none[..]),
    ] {
        for uri in reads(holder) {
            let page = walked(&database, &uri).await?;
            expect(&page, &uri, RENAMED, rows, None);
        }
    }
    // A pin, not a red-then-green row: a read under a relation filter of an address whose first
    // name another registrant has taken, with a `total_count` equal to its rows. It passes
    // before and after the change. `W_REGISTRANT` registered `w` and still holds it, so it
    // manages `w.beta.eth`. It also managed `w.alpha.eth`: linking the registration at
    // `TokenResource` writes an `AuthorityTransferred` that names the registrant as owner
    // (`crates/adapters/src/schema_v2/protocol/v2_registry/transfer.rs:153-171`), and the
    // manager relation's registry-owner arm reads that owner
    // (`crates/storage/src/history/address_evidence.rs:346-395`).
    // So the read lists the pointer log's own row by `w.alpha.eth` and leaves the restatement
    // out: the change once, at log 4.
    let uri = format!(
        "/v1/addresses/{W_REGISTRANT}/history?relation=manager&scope=both\
         &include=raw,total_count&page_size=200"
    );
    let page = walked(&database, &uri).await?;
    expect(&page, &uri, EARLY, &[("ResolverChanged", 4)], None);
    for uri in reads(UNRELATED) {
        let page = walked(&database, &uri).await?;
        assert_eq!(page["data"], json!([]), "{uri}: {page:#}");
    }
    database.cleanup().await
}
