use sqlx::PgPool;

use crate::{
    database::RunnerDatabase,
    error::{RunnerError, RunnerResult},
    heads::{BlockMarker, HeadMarkers, publish_heads},
    phase::{BlockRange, PhaseName},
    phase_lock::PhaseLock,
    redo_stamp::owns_required_redo,
    transitions::redo_rerun_instruction,
};

/// The command-line flag that accepts a rewind over retired, unrestored resolver edges.
pub const ACCEPT_UNFETCHED_DISCOVERED_LOGS_FLAG: &str = "--accept-unfetched-discovered-logs";

/// What the override costs, as the refusal, the flag's help and the listing state it.
const UNFETCHED_COST: &str = "the logs those resolvers emit in the reloaded blocks are not \
                              fetched until an Ingest redo run after Interpret has completed the \
                              redo covers those blocks";

/// What a rewind accepts beyond its ordinary checks.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RewindOptions {
    /// Rewind even though discovered resolver edges in the range of the Interpret redo in
    /// progress were retired by this or an earlier redo and not restored: the logs those
    /// resolvers emit in the reloaded blocks are not fetched until an Ingest redo run after
    /// Interpret has completed the redo covers those blocks.
    pub accept_unfetched_discovered_logs: bool,
}

/// A discovered resolver whose edge in the Interpret redo's range was retired by this or an
/// earlier redo and not restored.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RetiredResolver {
    pub contract_instance_id: String,
    /// The resolver's address, when an address row for its instance remains.
    pub address: Option<String>,
    /// The first block of its retired edges.
    pub announced_block: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RewindOutcome {
    pub previous: BlockMarker,
    pub ancestor: BlockMarker,
    /// The retired resolvers the rewind proceeded over because
    /// `RewindOptions::accept_unfetched_discovered_logs` was set.
    pub accepted_unfetched: Vec<RetiredResolver>,
}

pub async fn rewind_to_ancestor(
    database: &RunnerDatabase,
    chain_id: &str,
    ancestor: BlockMarker,
) -> RunnerResult<RewindOutcome> {
    rewind_to_ancestor_with(database, chain_id, ancestor, RewindOptions::default()).await
}

pub async fn rewind_to_ancestor_with(
    database: &RunnerDatabase,
    chain_id: &str,
    ancestor: BlockMarker,
    options: RewindOptions,
) -> RunnerResult<RewindOutcome> {
    let locks = acquire_writer_locks(database, chain_id).await?;
    let result = rewind_with_lock(database.pool(), chain_id, ancestor, options).await;
    let release = release_writer_locks(locks).await;
    match (result, release) {
        (Ok(outcome), Ok(())) => Ok(outcome),
        (Ok(_), Err(error)) => Err(error),
        (Err(error), Ok(())) => Err(error),
        (Err(error), Err(release_error)) => {
            Err(error.with_secondary("release phase locks after rewind", release_error))
        }
    }
}

async fn acquire_writer_locks(
    database: &RunnerDatabase,
    chain_id: &str,
) -> RunnerResult<Vec<PhaseLock>> {
    let mut locks = Vec::new();
    for phase in [
        PhaseName::Ingest,
        PhaseName::Interpret,
        PhaseName::Project,
        PhaseName::Live,
    ] {
        match PhaseLock::acquire(database.connect_options(), chain_id, phase).await {
            Ok(lock) => locks.push(lock),
            Err(error) => {
                return match release_writer_locks(locks).await {
                    Ok(()) => Err(error),
                    Err(release_error) => Err(error.with_secondary(
                        "release acquired phase locks after rewind was refused",
                        release_error,
                    )),
                };
            }
        }
    }
    Ok(locks)
}

async fn release_writer_locks(mut locks: Vec<PhaseLock>) -> RunnerResult<()> {
    let mut failure: Option<RunnerError> = None;
    while let Some(lock) = locks.pop() {
        if let Err(error) = lock.release().await {
            failure = Some(match failure {
                None => error,
                Some(previous) => previous.with_secondary("release another rewind lock", error),
            });
        }
    }
    failure.map_or(Ok(()), Err)
}

async fn rewind_with_lock(
    pool: &PgPool,
    chain_id: &str,
    ancestor: BlockMarker,
    options: RewindOptions,
) -> RunnerResult<RewindOutcome> {
    let stored: Option<(String, String)> = sqlx::query_as(
        "
        SELECT block_hash, canonicality_state::text
        FROM chain_lineage
        WHERE chain_id = $1
          AND block_number = $2
          AND block_hash = $3
        ",
    )
    .bind(chain_id)
    .bind(ancestor.number)
    .bind(&ancestor.hash)
    .fetch_optional(pool)
    .await
    .map_err(|error| {
        RunnerError::database(
            format!("failed to load rewind ancestor for chain {chain_id}"),
            error,
        )
    })?;
    match stored.as_ref().map(|(_, state)| state.as_str()) {
        Some("canonical" | "safe" | "finalized") => {}
        Some(state) => {
            return Err(RunnerError::data_integrity(format!(
                "rewind ancestor {} at block {} for chain {chain_id} is {state}, not on the \
                 readable path",
                ancestor.hash, ancestor.number
            )));
        }
        None => {
            return Err(RunnerError::data_integrity(format!(
                "rewind ancestor {} at block {} is not stored for chain {chain_id}",
                ancestor.hash, ancestor.number
            )));
        }
    }

    type HeadRow = (
        i64,
        String,
        Option<i64>,
        Option<String>,
        Option<i64>,
        Option<String>,
    );
    let row: Option<HeadRow> = sqlx::query_as(
        "
        SELECT latest_block_number,
               latest_block_hash,
               safe_block_number,
               safe_block_hash,
               finalized_block_number,
               finalized_block_hash
        FROM chain_heads
        WHERE chain_id = $1
        ",
    )
    .bind(chain_id)
    .fetch_optional(pool)
    .await
    .map_err(|error| {
        RunnerError::database(
            format!("failed to load current head before rewinding chain {chain_id}"),
            error,
        )
    })?;
    let (latest_number, latest_hash, safe_number, safe_hash, finalized_number, finalized_hash) =
        row.ok_or_else(|| {
            RunnerError::data_integrity(format!(
                "cannot rewind chain {chain_id} without published head markers"
            ))
        })?;
    let previous = BlockMarker::new(latest_number, latest_hash)?;
    if ancestor.number >= previous.number {
        return Err(RunnerError::data_integrity(format!(
            "rewind ancestor block {} must be below current head {} for chain {chain_id}",
            ancestor.number, previous.number
        )));
    }
    let safe = paired_marker(safe_number, safe_hash, "safe")?;
    let finalized = paired_marker(finalized_number, finalized_hash, "finalized")?;
    if safe
        .as_ref()
        .is_some_and(|marker| marker.number > ancestor.number)
    {
        return Err(RunnerError::data_integrity(format!(
            "cannot rewind chain {chain_id} below safe block {}",
            safe.as_ref().expect("checked safe marker").number
        )));
    }
    require_rewind_preserves_operator_redo(pool, chain_id, ancestor.number).await?;
    let accepted_unfetched =
        require_no_unrestored_interpret_edges(pool, chain_id, ancestor.number, options).await?;
    publish_heads(
        pool,
        chain_id,
        &HeadMarkers {
            latest: ancestor.clone(),
            safe,
            finalized,
        },
    )
    .await?;
    Ok(RewindOutcome {
        previous,
        ancestor,
        accepted_unfetched,
    })
}

async fn require_rewind_preserves_operator_redo(
    pool: &PgPool,
    chain_id: &str,
    ancestor: i64,
) -> RunnerResult<()> {
    let row: Option<(Option<i64>, Option<i64>, Option<String>)> = sqlx::query_as(
        "SELECT redo_from_block_number, redo_to_block_number, last_error
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'ingest' AND redo_in_progress",
    )
    .bind(chain_id)
    .fetch_optional(pool)
    .await
    .map_err(|error| {
        RunnerError::database(
            format!("failed to load retained Ingest redo before rewinding chain {chain_id}"),
            error,
        )
    })?;
    let Some((from, to, last_error)) = row else {
        return Ok(());
    };
    // Required Ingest work can recover its readable suffix through Live intake.
    if last_error.as_deref().is_some_and(owns_required_redo) {
        return Ok(());
    }
    let (from, to) = from.zip(to).ok_or_else(|| {
        RunnerError::data_integrity(format!(
            "retained Ingest redo for chain {chain_id} is missing its range before rewind"
        ))
    })?;
    let range = BlockRange::new(from, to)?;
    if range.to > ancestor {
        let instruction = redo_rerun_instruction(chain_id, PhaseName::Ingest, None, Some(range));
        return Err(RunnerError::data_integrity(format!(
            "cannot rewind chain {chain_id} to ancestor block {ancestor}: interrupted Ingest \
             redo {from}..{to} would lose its readable range end; {instruction} to complete \
             the covering Ingest repair before rewinding"
        )));
    }
    Ok(())
}

/// An Interpret redo, its range, checkpoint, mode and error text.
type InterpretRedoRow = (
    Option<i64>,
    Option<i64>,
    Option<i64>,
    Option<String>,
    Option<String>,
);

/// The resolvers listed by name in a refusal; the rest are counted.
const LISTED_RETIRED_RESOLVERS: usize = 10;

/// The resolver edges from an Interpret redo's start that this or an earlier redo retired and did
/// not restore, one row per target instance: retired (`orphaned`), announced at or above the
/// redo's start, with an interval reaching above the ancestor, and with no single live resolver
/// edge for the same instance that the watch filter carries over the retired edge's blocks above
/// the ancestor. A live edge counts only when it is under the same manifest as the retired edge
/// and that manifest is active on the chain (so the filter keys both under the same family and
/// carries it at all), when it starts at or below the ancestor (so no replacement block can take
/// it away) and stays open or ends no earlier than the retired edge, and when the instance has no
/// address row deactivated with an open end (which carries a closed retired edge but not an open
/// live one). That is the state the redo's preparation leaves until the batch that reaches the
/// announcement restores the edge. The redo's start has no upper bound: the preparation retires
/// up to the readable head. Coverage that only two or more live edges restore together is
/// refused. `$1` the chain, `$2` the redo's start, `$3` the ancestor.
const UNRESTORED_RETIRED_RESOLVERS: &str = "
    WITH retired AS (
        SELECT retired.to_contract_instance_id,
               min(retired.active_from_block_number) AS announced_block
        FROM discovery_edges retired
        WHERE retired.chain_id = $1
          AND retired.edge_kind = 'resolver'
          AND retired.canonicality_state = 'orphaned'
          AND retired.active_from_block_number >= $2
          AND (retired.active_to_block_number IS NULL OR retired.active_to_block_number > $3)
          AND NOT EXISTS (
              SELECT 1
              FROM discovery_edges live
              WHERE live.chain_id = retired.chain_id
                AND live.edge_kind = 'resolver'
                AND live.to_contract_instance_id = retired.to_contract_instance_id
                AND live.canonicality_state <> 'orphaned'
                AND (live.deactivated_at IS NULL OR live.active_to_block_number IS NOT NULL)
                AND (live.active_to_block_number IS NULL OR live.active_to_block_number > $3)
                AND live.source_manifest_id IS NOT DISTINCT FROM retired.source_manifest_id
                AND EXISTS (
                    SELECT 1
                    FROM manifest_versions manifest
                    WHERE manifest.manifest_id = live.source_manifest_id
                      AND manifest.chain_id = live.chain_id
                      AND manifest.rollout_status = 'active'
                )
                AND (live.active_from_block_number IS NULL
                     OR live.active_from_block_number <= $3)
                AND (live.active_to_block_number IS NULL
                     OR (retired.active_to_block_number IS NOT NULL
                         AND live.active_to_block_number >= retired.active_to_block_number))
                AND NOT EXISTS (
                    SELECT 1
                    FROM contract_instance_addresses address
                    WHERE address.chain_id = retired.chain_id
                      AND address.contract_instance_id = retired.to_contract_instance_id
                      AND address.deactivated_at IS NOT NULL
                      AND address.active_to_block_number IS NULL
                )
          )
        GROUP BY retired.to_contract_instance_id
    )
    SELECT retired.to_contract_instance_id::text,
           (SELECT lower(address.address)
            FROM contract_instance_addresses address
            WHERE address.chain_id = $1
              AND address.contract_instance_id = retired.to_contract_instance_id
            ORDER BY address.active_from_block_number DESC NULLS LAST
            LIMIT 1),
           retired.announced_block
    FROM retired
    ORDER BY retired.announced_block, 1";

/// An Interpret redo retires the discovery edges in its range in the preparation of its first
/// batch and restores each one only when a later batch reaches the block that announced it. A
/// rewind moves the readable head below the redo's end, so the next run loads the replacement
/// blocks before Interpret resumes, with a watch filter missing every edge retired and not yet
/// restored. The read below finds those edges in `discovery_edges` itself, so it does not depend
/// on the redo's checkpoint, which the runner writes after the batch commits.
///
/// It also matches a resolver edge an earlier completed replay retired for good, when it lies in
/// the redo's range. That refusal ends when the redo completes, and
/// `RewindOptions::accept_unfetched_discovered_logs` proceeds over it. Returns the resolvers the
/// rewind proceeds over.
async fn require_no_unrestored_interpret_edges(
    pool: &PgPool,
    chain_id: &str,
    ancestor: i64,
    options: RewindOptions,
) -> RunnerResult<Vec<RetiredResolver>> {
    let row: Option<InterpretRedoRow> = sqlx::query_as(
        "SELECT redo_from_block_number, redo_to_block_number, redo_current_block_number,
                redo_mode, last_error
         FROM chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'interpret' AND redo_in_progress",
    )
    .bind(chain_id)
    .fetch_optional(pool)
    .await
    .map_err(|error| {
        RunnerError::database(
            format!("failed to load the Interpret redo before rewinding chain {chain_id}"),
            error,
        )
    })?;
    let Some((from, to, current, mode, last_error)) = row else {
        return Ok(Vec::new());
    };
    let (from, to) = from.zip(to).ok_or_else(|| {
        RunnerError::data_integrity(format!(
            "Interpret redo for chain {chain_id} is missing its range before rewind"
        ))
    })?;
    let range = BlockRange::new(from, to)?;
    let rows: Vec<(String, Option<String>, i64)> = sqlx::query_as(UNRESTORED_RETIRED_RESOLVERS)
        .bind(chain_id)
        .bind(from)
        .bind(ancestor)
        .fetch_all(pool)
        .await
        .map_err(|error| {
            RunnerError::database(
                format!(
                    "failed to load the resolver edges an Interpret redo retired before \
                     rewinding chain {chain_id}"
                ),
                error,
            )
        })?;
    let retired = rows
        .into_iter()
        .map(
            |(contract_instance_id, address, announced_block)| RetiredResolver {
                contract_instance_id,
                address,
                announced_block,
            },
        )
        .collect::<Vec<_>>();
    if retired.is_empty() {
        return Ok(retired);
    }
    if options.accept_unfetched_discovered_logs {
        list_accepted_unfetched(chain_id, ancestor, &retired);
        return Ok(retired);
    }
    let progress = current.map_or_else(
        || "no checkpoint recorded yet".to_owned(),
        |current| format!("stopped at block {current}"),
    );
    let finish = if last_error.as_deref().is_some_and(owns_required_redo) {
        "run `phase-runner run` for the chain until Interpret completes the redo, then stop the \
         runner"
            .to_owned()
    } else {
        redo_rerun_instruction(chain_id, PhaseName::Interpret, mode.as_deref(), Some(range))
    };
    let mut listed = retired
        .iter()
        .take(LISTED_RETIRED_RESOLVERS)
        .map(describe_retired)
        .collect::<Vec<_>>()
        .join(", ");
    if retired.len() > LISTED_RETIRED_RESOLVERS {
        listed.push_str(&format!(
            " and {} more",
            retired.len() - LISTED_RETIRED_RESOLVERS
        ));
    }
    Err(RunnerError::data_integrity(format!(
        "cannot rewind chain {chain_id} to ancestor block {ancestor}: Interpret redo \
         {from}..{to} is in progress ({progress}), and the edges of {count} discovered \
         resolver(s) in its range were retired by this or an earlier redo and not restored \
         ({listed}), so the replacement blocks would be loaded with a watch filter missing them; \
         let the redo finish ({finish}), then retry the rewind. To rewind anyway, add \
         {ACCEPT_UNFETCHED_DISCOVERED_LOGS_FLAG}: {UNFETCHED_COST}",
        count = retired.len()
    )))
}

/// Prints every resolver the override proceeds over, before the rewind publishes anything. The
/// lines go to stderr unconditionally, so no log filter can hide them, and to the log as well.
fn list_accepted_unfetched(chain_id: &str, ancestor: i64, retired: &[RetiredResolver]) {
    for resolver in retired {
        let resolver_text = describe_retired(resolver);
        eprintln!(
            "rewind of chain {chain_id} to ancestor block {ancestor} proceeds with \
             {ACCEPT_UNFETCHED_DISCOVERED_LOGS_FLAG} over discovered resolver {resolver_text}: its \
             edge was retired by this or an earlier Interpret redo and not restored, and \
             {UNFETCHED_COST}"
        );
        tracing::warn!(
            chain_id,
            contract_instance_id = resolver.contract_instance_id,
            address = resolver.address.as_deref().unwrap_or("unknown"),
            announced_block = resolver.announced_block,
            ancestor_block = ancestor,
            "rewind proceeds with {ACCEPT_UNFETCHED_DISCOVERED_LOGS_FLAG} over a discovered \
             resolver whose edge was retired by this or an earlier Interpret redo and not \
             restored; {UNFETCHED_COST}"
        );
    }
}

fn describe_retired(resolver: &RetiredResolver) -> String {
    match &resolver.address {
        Some(address) => format!(
            "instance {} at {address} from block {}",
            resolver.contract_instance_id, resolver.announced_block
        ),
        None => format!(
            "instance {} from block {}",
            resolver.contract_instance_id, resolver.announced_block
        ),
    }
}

fn paired_marker(
    number: Option<i64>,
    hash: Option<String>,
    label: &str,
) -> RunnerResult<Option<BlockMarker>> {
    match (number, hash) {
        (Some(number), Some(hash)) => BlockMarker::new(number, hash).map(Some),
        (None, None) => Ok(None),
        _ => Err(RunnerError::data_integrity(format!(
            "stored {label} head has only a number or only a hash"
        ))),
    }
}
