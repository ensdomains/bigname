//! The pointer changes of `fresh.eth`, registered in the 2026-12-07 log order, and of
//! `control.eth`, registered mint first, through every read scope. A pointer-first registration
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
