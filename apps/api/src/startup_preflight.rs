use anyhow::{Context, Result, bail};
use bigname_lookup::{ChainRpcUrls, RpcChainCheckError, verify_chain_rpc_url};
use bigname_storage::walk_index_set::{
    IndexState, IndexStatus, load_advisory_state, load_drop_list_state,
    load_project_grant_advisory_state,
};
use sqlx::PgPool;

use crate::cli::WalkIndexSetCheck;

pub(crate) async fn ensure_verified_lookup_ddl_available(pool: &PgPool) -> Result<()> {
    let phase_schema_exists = bigname_storage::phase_schema_exists(pool)
        .await
        .context("API verified-lookup DDL preflight could not inspect the phase schema")?;
    if !phase_schema_exists {
        return Ok(());
    }

    let missing_ddl = bigname_storage::load_missing_api_lookup_ddl(pool)
        .await
        .context("API verified-lookup DDL preflight could not inspect required lookup DDL")?;
    if !missing_ddl.is_empty() {
        let diagnostics = missing_ddl
            .iter()
            .map(|object| format!("{}: {}", object.kind.as_str(), object.identity))
            .collect::<Vec<_>>()
            .join("\n");
        bail!(
            "API verified-lookup DDL preflight failed: required lookup objects are missing or serving relations are unreadable\n{diagnostics}"
        );
    }

    Ok(())
}

/// The routes that read the stored child listing.
const CHILD_LISTING_ROUTES: &str = "GET /v1/names/{name}/subnames, GET /v1/registries/{chain_id}/{address}/labels, include=counts on /v1/names/{name}, /v1/registries/{chain_id}/{address} and the address name lists";

/// Warns once, naming the tables and [`CHILD_LISTING_ROUTES`], when the API role cannot read the
/// stored child listing (docs/deployment.md, The child listing family and its counts). It never
/// refuses: those routes check the grant per read and answer `internal_error` without it, and
/// every other route serves. A catalog read that fails only warns too. Returns the tables named.
pub(crate) async fn warn_on_unreadable_child_listing(pool: &PgPool) -> Vec<String> {
    let unreadable = match bigname_storage::phase_schema_exists(pool).await {
        Ok(false) => return Vec::new(),
        Ok(true) => bigname_storage::unreadable_child_listing_tables(pool).await,
        Err(error) => Err(error),
    };
    match unreadable {
        Ok(unreadable) => {
            if !unreadable.is_empty() {
                tracing::warn!(
                    service = "api",
                    relations = %unreadable.join(","),
                    routes = CHILD_LISTING_ROUTES,
                    "the API role cannot read the stored child listing; these routes answer \
                     internal_error until it is granted SELECT (docs/deployment.md, The child \
                     listing family and its counts)"
                );
            }
            unreadable
        }
        Err(error) => {
            tracing::warn!(
                service = "api",
                error = %error,
                routes = CHILD_LISTING_ROUTES,
                "the API could not check its read of the stored child listing and serves \
                 without checking it"
            );
            Vec::new()
        }
    }
}

/// Refuses to serve, unless `check` is `warn`, when an index `ops/walk-index-set/drop.sql` drops is
/// not a valid, ready index on `normalized_events` in the database the API reads, which on a
/// physical standby is the primary's catalog as replayed. It reads the catalog only. Returns how
/// many are not, which the `walk_index_set_unusable` gauge and the boot line report. Without
/// the table there is nothing to check.
pub(crate) async fn ensure_walk_index_set(
    pool: &PgPool,
    check: WalkIndexSetCheck,
) -> Result<usize> {
    let mut connection = pool
        .acquire()
        .await
        .context("API walk index set check could not read the catalog")?;
    let statuses = load_drop_list_state(&mut connection)
        .await
        .context("API walk index set check could not read the catalog")?;
    drop(connection);
    let Some(statuses) = statuses else {
        crate::metrics::record_walk_index_set_unusable(0);
        return Ok(0);
    };
    for status in &statuses {
        if let Some(found) = status.other_definition() {
            tracing::warn!(
                service = "api",
                index = status.index.name,
                found,
                expected = status.index.definition,
                "a normalized_events index the walk index set scripts drop has another \
                 definition than this build expects, and the API reads it as found because a \
                 changed definition takes a new name (docs/storage.md, Walk index set)"
            );
        }
    }
    let unusable = statuses
        .iter()
        .filter_map(|status| {
            let name = status.index.name;
            match &status.state {
                IndexState::Present { .. } => None,
                IndexState::Missing => Some(format!("{name} (missing)")),
                IndexState::Invalid => Some(format!("{name} (not valid and ready)")),
                IndexState::Foreign { held_by } => Some(format!("{name} (held by {held_by})")),
            }
        })
        .collect::<Vec<_>>();
    crate::metrics::record_walk_index_set_unusable(unusable.len());
    if unusable.is_empty() {
        tracing::info!(
            service = "api",
            indexes = statuses.len(),
            walk_index_set_check = check.as_str(),
            "every normalized_events index the walk index set scripts drop is in place"
        );
        if check == WalkIndexSetCheck::Warn {
            tracing::warn!(
                service = "api",
                "BIGNAME_API_WALK_INDEX_SET_CHECK=warn is set, so a start without the indexes \
                 the walk index set scripts drop would serve instead of refusing"
            );
        }
        return Ok(0);
    }
    let listed = unusable.join(", ");
    match check {
        WalkIndexSetCheck::Refuse => {
            tracing::error!(
                service = "api",
                unusable = %listed,
                "API walk index set check refused to start"
            );
            bail!(
                "API walk index set check refused to start: {} of the {} normalized_events \
                 indexes the walk index set scripts drop are not in place: {listed}. The phase \
                 runner rebuilds them before Project, and ops/walk-index-set/install.sql \
                 rebuilds them by hand. BIGNAME_API_WALK_INDEX_SET_CHECK=warn serves without \
                 them.",
                unusable.len(),
                statuses.len()
            )
        }
        WalkIndexSetCheck::Warn => {
            tracing::warn!(
                service = "api",
                unusable = %listed,
                "the API serves without normalized_events indexes the walk index set scripts \
                 drop (BIGNAME_API_WALK_INDEX_SET_CHECK=warn), and reads that need them may \
                 exceed BIGNAME_API_DB_STATEMENT_TIMEOUT_MS"
            );
            Ok(unusable.len())
        }
    }
}

/// Warns, naming each one, when an advisory index (`docs/storage.md`, Walk index set, and the
/// `project_grant` advisory index under Table ownership) is not a valid, ready index on its
/// table with the reviewed definition. It never refuses: the reads that use an advisory index
/// return the same rows without it, more slowly. A catalog read that fails only warns too.
/// Returns how many are not in place.
pub(crate) async fn warn_on_advisory_indexes(pool: &PgPool) -> usize {
    let mut missing = 0;
    for (table, install) in [
        (
            "normalized_events",
            "ops/record-history-indexes/install.sql",
        ),
        (
            "project_grant",
            "ops/resolver-role-holder-index/install.sql",
        ),
    ] {
        let statuses = match pool.acquire().await {
            Ok(mut connection) if table == "project_grant" => {
                load_project_grant_advisory_state(&mut connection).await
            }
            Ok(mut connection) => load_advisory_state(&mut connection).await,
            Err(error) => Err(error),
        };
        missing += warn_on(table, install, statuses);
    }
    missing
}

fn warn_on(
    table: &str,
    install: &str,
    statuses: Result<Option<Vec<IndexStatus>>, sqlx::Error>,
) -> usize {
    let statuses = match statuses {
        Ok(Some(statuses)) => statuses,
        Ok(None) => return 0,
        Err(error) => {
            tracing::warn!(
                service = "api",
                error = %error,
                "the API could not read the state of the advisory {table} indexes and serves \
                 without checking them"
            );
            return 0;
        }
    };
    let mut missing = 0;
    for status in &statuses {
        let index = status.index.name;
        let state = match &status.state {
            IndexState::Present { .. } => {
                if let Some(found) = status.other_definition() {
                    tracing::warn!(
                        service = "api",
                        index,
                        found,
                        expected = status.index.definition,
                        "an advisory {table} index has another definition than this build \
                         expects, and the API reads it as found"
                    );
                }
                continue;
            }
            IndexState::Missing => "missing".to_owned(),
            IndexState::Invalid => "not valid and ready".to_owned(),
            IndexState::Foreign { held_by } => format!("held by {held_by}"),
        };
        missing += 1;
        tracing::warn!(
            service = "api",
            index,
            state = %state,
            "an advisory {table} index is not in place, so the API serves the reads it speeds \
             up without it and they may exceed BIGNAME_API_DB_STATEMENT_TIMEOUT_MS; build it \
             with {install}"
        );
    }
    missing
}

/// Warns, naming the table, when the API role cannot read the stored event counts
/// (`docs/deployment.md`, Serving the stored event counts). It never refuses: without the
/// privilege every emitter-anchored event count and the registry overview's `counts.events`
/// count rows, exact up to 10,000. A check that fails only warns too. Returns whether the
/// counts are readable.
pub(crate) async fn warn_on_unreadable_stored_event_counts(pool: &PgPool) -> bool {
    match bigname_storage::phase_schema_exists(pool).await {
        Ok(true) => {}
        Ok(false) => return false,
        Err(error) => {
            tracing::warn!(
                service = "api",
                error = %error,
                "the API could not check the phase schema for the stored event counts and \
                 serves event counts from the rows"
            );
            return false;
        }
    }
    match bigname_storage::stored_event_counts_readable(pool).await {
        Ok(true) => true,
        Ok(false) => {
            tracing::warn!(
                service = "api",
                table = "bigname_phase.project_event_count",
                "the API role cannot read the stored event counts, so it serves event counts \
                 from the rows, exact up to 10,000 and null above; grant SELECT on the table \
                 to serve them exactly"
            );
            false
        }
        Err(error) => {
            tracing::warn!(
                service = "api",
                table = "bigname_phase.project_event_count",
                error = %error,
                "the API could not check its privilege on the stored event counts and serves \
                 event counts from the rows until a read finds the privilege"
            );
            false
        }
    }
}

/// Refuses to serve when a configured RPC endpoint answers for another chain. An endpoint that
/// cannot be reached only warns, and the returned URLs hold back lookups on that chain until the
/// endpoint passes the same check.
pub(crate) async fn ensure_rpc_chains(
    urls: &ChainRpcUrls,
    check_genesis: bool,
) -> Result<ChainRpcUrls> {
    let mut checked = urls.clone();
    for (chain, _) in urls.iter() {
        let Some(expected_chain_id) = crate::v2::slug_to_numeric(chain) else {
            bail!(
                "API RPC chain check refused to start: chain {chain} has no known EIP-155 chain \
                 id, so its RPC endpoint cannot be checked"
            );
        };
        match verify_chain_rpc_url(urls, chain, expected_chain_id, check_genesis).await {
            Ok(()) => {}
            Err(RpcChainCheckError::Refused(message)) => {
                bail!("API RPC chain check refused to start: {message}")
            }
            Err(RpcChainCheckError::Unreachable { message, .. }) => {
                tracing::warn!(
                    service = "api",
                    chain,
                    error = %message,
                    "API RPC chain check could not reach the endpoint; lookups on this chain fail until it answers and passes the check"
                );
                checked = checked.with_unreached_chain(chain, expected_chain_id, check_genesis);
            }
        }
    }
    Ok(checked)
}

#[cfg(test)]
#[path = "startup_preflight_tests.rs"]
mod tests;
