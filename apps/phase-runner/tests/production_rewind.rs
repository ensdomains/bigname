//! Ordinary Sepolia CLI proof. Only database/role setup uses administrative SQL;
//! all lineage, cursors, phase lifecycle and redo state come from the binary.

#[path = "support/rewind_fixture.rs"]
mod rewind_fixture;

use std::{fs, net::SocketAddr, path::PathBuf, process::Command, time::Instant};

use anyhow::{Context, Result, ensure};
use bigname_test_support::{TestDatabase, TestDatabaseConfig, database_url_from_env};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use url::Url;
use uuid::Uuid;

use rewind_fixture::{
    ANCESTOR, CHAIN, CHECKPOINT, DEADLINE, FINALIZED, Gate, HEAD, OwnedChild, POLL, RpcFixture,
    SAFE, hash, no_writer_sessions, require_resumed_headers, save, snapshot, wait_for_gate,
};

struct Fixture {
    database: TestDatabase,
    writer_url: String,
    reader_url: String,
    reader_role: String,
    directory: PathBuf,
    root: PathBuf,
    rpc: RpcFixture,
    children: Vec<OwnedChild>,
}

impl Fixture {
    async fn create() -> Result<Self> {
        let directory = std::env::var_os("BIGNAME_REWIND_EVIDENCE_DIR")
            .map_or_else(std::env::temp_dir, PathBuf::from)
            .join(format!("redo554-{}", Uuid::new_v4().simple()));
        fs::create_dir_all(&directory)?;
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .canonicalize()?;
        let profile_hash =
            bigname_content_hash::manifest_profile_hash(root.join("manifests/sepolia"))?;
        ensure!(
            bigname_content_hash::HASHED_MANIFEST_PROFILES
                .iter()
                .any(|(name, hash)| { *name == "sepolia" && *hash == profile_hash }),
            "shipped Sepolia profile is not covered by this build"
        );
        save(
            &directory,
            "identity.json",
            &json!({
                "binary": env!("CARGO_BIN_EXE_phase-runner"), "build_sha": phase_runner::BUILD_SHA,
                "interpreter_hash": bigname_content_hash::INTERPRETER_CONTENT_HASH,
                "profile": "manifests/sepolia", "profile_hash": profile_hash,
                "source": "ethereum-sepolia:redo554:drpc:ethereum_head:0=REDO554_RPC_URL"
            }),
        )?;
        let mut writer = Url::parse(&database_url_from_env())?;
        let rpc = RpcFixture::start(&directory).await?;
        let database =
            TestDatabase::create(TestDatabaseConfig::new("redo554_cli").pool_max_connections(2))
                .await?;
        writer.set_path(&format!("/{}", database.database_name()));
        let reader_role = format!("redo554_{}", Uuid::new_v4().simple());
        writer
            .query_pairs_mut()
            .append_pair("application_name", &reader_role);
        Ok(Self {
            database,
            writer_url: writer.to_string(),
            reader_url: String::new(),
            reader_role,
            directory,
            root,
            rpc,
            children: Vec::new(),
        })
    }

    fn start(&mut self, label: &str, operation: &str, args: &[&str]) -> Result<usize> {
        let command = self.command(operation, args, "phase_runner=info");
        let index = self.children.len();
        self.children
            .push(OwnedChild::start(command, &self.directory, label)?);
        Ok(index)
    }

    /// Starts `operation` with `RUST_LOG=error` and its stderr kept apart from its stdout.
    fn start_quiet_split(&mut self, label: &str, operation: &str, args: &[&str]) -> Result<usize> {
        let command = self.command(operation, args, "error");
        let index = self.children.len();
        self.children
            .push(OwnedChild::start_split(command, &self.directory, label)?);
        Ok(index)
    }

    fn command(&self, operation: &str, args: &[&str], rust_log: &str) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_phase-runner"));
        // Exclude inherited source/profile/capacity overrides from this controlled run.
        for (key, _) in std::env::vars_os() {
            if key.to_string_lossy().starts_with("BIGNAME_") {
                command.env_remove(key);
            }
        }
        command
            .current_dir(&self.root)
            .arg(operation)
            .args(args)
            .env("BIGNAME_DATABASE_URL", &self.writer_url)
            // This fixture reads the child's log as JSON, and JSON output is opt-in.
            .env("BIGNAME_LOG_JSON", "1")
            .env("RUST_LOG", rust_log)
            .env("REDO554_RPC_URL", &self.rpc.endpoint);
        if matches!(operation, "run" | "redo") {
            // The fixture's block 0 is not the pinned Sepolia genesis.
            command.env("BIGNAME_PHASE_RUNNER_RPC_CHAIN_CHECK", "chain-id-only");
            command.args([
                "--chain",
                CHAIN,
                "--source",
                "ethereum-sepolia:redo554:drpc:ethereum_head:0=REDO554_RPC_URL",
                "--manifests-root",
                "manifests/sepolia",
                "--metrics-bind-addr",
                "127.0.0.1:0",
                "--live-poll-ms",
                "25",
            ]);
        }
        if operation == "run" {
            command.env(
                "BIGNAME_PHASE_RUNNER_VERIFICATION_DATABASE_URL",
                &self.reader_url,
            );
        }
        command
    }

    async fn initialize(&mut self) -> Result<()> {
        let init = self.start("init", "init-schema", &[])?;
        ensure!(
            self.children[init].wait().await?.success(),
            "ordinary init-schema failed"
        );
        let role = &self.reader_role;
        let password = Uuid::new_v4().simple().to_string();
        let db = self.database.database_name();
        // All interpolated identifiers/passwords are generated alphanumeric values.
        let sql = format!(
            "CREATE ROLE {role} LOGIN PASSWORD '{password}' NOSUPERUSER NOCREATEDB
             NOCREATEROLE NOINHERIT NOREPLICATION NOBYPASSRLS;
             REVOKE CREATE ON SCHEMA public FROM PUBLIC;
             REVOKE CREATE ON DATABASE \"{db}\" FROM PUBLIC;
             GRANT CONNECT ON DATABASE \"{db}\" TO {role};
             GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO {role};
             GRANT USAGE ON SCHEMA bigname_phase TO {role};
             GRANT SELECT ON ALL TABLES IN SCHEMA bigname_phase TO {role};"
        );
        let mut transaction = self.database.pool().begin().await?;
        sqlx::raw_sql(&sql).execute(&mut *transaction).await?;
        transaction.commit().await?;
        let mut reader = Url::parse(&self.writer_url)?;
        reader
            .set_username(role)
            .map_err(|()| anyhow::anyhow!("reader URL cannot hold username"))?;
        reader
            .set_password(Some(&password))
            .map_err(|()| anyhow::anyhow!("reader URL cannot hold password"))?;
        self.reader_url = reader.to_string();
        let identity: Value = sqlx::query_scalar(
            "SELECT jsonb_build_object('database', current_database(), 'database_oid',
                (SELECT oid::text FROM pg_database WHERE datname = current_database()),
                'system_identifier', (SELECT system_identifier::text FROM pg_control_system()))",
        )
        .fetch_one(self.database.pool())
        .await?;
        save(&self.directory, "database-identity.json", &identity)
    }

    async fn cleanup(mut self) -> Result<()> {
        let mut failures = Vec::new();
        for child in &mut self.children {
            if let Err(error) = child.terminate().await {
                failures.push(error.to_string());
            }
        }
        self.rpc.disarm();
        if let Err(error) = no_writer_sessions(self.database.pool(), &self.reader_role).await {
            failures.push(error.to_string());
        }
        let role = &self.reader_role;
        let role_cleanup: Result<()> = async {
            let exists: bool =
                sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1)")
                    .bind(role)
                    .fetch_one(self.database.pool())
                    .await?;
            if exists {
                sqlx::raw_sql(&format!("DROP OWNED BY {role}; DROP ROLE {role}"))
                    .execute(self.database.pool())
                    .await?;
            }
            Ok(())
        }
        .await;
        if let Err(error) = role_cleanup {
            failures.push(error.to_string());
        }
        if let Err(error) = self.rpc.stop().await {
            failures.push(error.to_string());
        }
        if let Err(error) = self.database.cleanup().await {
            failures.push(error.to_string());
        }
        save(
            &self.directory,
            "cleanup.json",
            &json!({"failures": failures}),
        )?;
        ensure!(failures.is_empty(), "fixture cleanup failed: {failures:?}");
        Ok(())
    }
}

fn phase<'a>(snapshot: &'a Value, name: &str) -> Result<&'a Value> {
    snapshot["chain_phase_state"]
        .as_array()
        .context("missing phase rows")?
        .iter()
        .find(|row| row["phase_name"] == name)
        .context("phase row absent")
}

fn require_heads(snapshot: &Value, latest: i64) -> Result<()> {
    let heads = &snapshot["chain_heads"][0];
    for (key, number) in [("latest", latest), ("safe", SAFE), ("finalized", FINALIZED)] {
        ensure!(
            heads[format!("{key}_block_number")] == number,
            "wrong {key} height: {heads}"
        );
        ensure!(
            heads[format!("{key}_block_hash")] == hash(number),
            "wrong {key} hash"
        );
    }
    Ok(())
}

/// A phase row is also `failed` while a retryable error backs off, so only the supervisor's line
/// marks a chain that stopped.
fn require_no_stopped_chain(child: &OwnedChild) -> Result<()> {
    let log = fs::read_to_string(&child.log)?;
    ensure!(
        !log.contains("chain supervisor stopped after a terminal error"),
        "a {CHAIN} chain stopped on a terminal error; {}",
        child_evidence(child, None)
    );
    Ok(())
}

/// Waits until a supervised run has logged its metrics listener's address. The run registers its
/// stop signals (`shutdown::cancel_on_signal`) before it starts the listener, so from then on a
/// SIGINT stops it cleanly instead of killing it with the default disposition.
async fn wait_until_started(child: &mut OwnedChild) -> Result<()> {
    let until = Instant::now() + DEADLINE;
    loop {
        // Read the exit before the log, so a child that logged and then exited is seen.
        let running = child.running()?;
        if fs::read_to_string(&child.log)?.contains("metrics_bind_addr") {
            return Ok(());
        }
        ensure!(
            running,
            "the run exited before it started: {}",
            child_evidence(child, None)
        );
        ensure!(
            Instant::now() < until,
            "the run did not start its metrics listener within {DEADLINE:?}: {}",
            child_evidence(child, None)
        );
        tokio::time::sleep(POLL).await;
    }
}

/// Waits for a redo child to exit for as long as its chain makes progress. It fails only when no
/// phase row of the chain has changed for `DEADLINE` while the child still runs.
async fn wait_while_progressing(
    fixture: &mut Fixture,
    index: usize,
) -> Result<std::process::ExitStatus> {
    let mut last_change: Option<String> = None;
    let mut since = Instant::now();
    loop {
        if !fixture.children[index].running()? {
            return fixture.children[index].wait().await;
        }
        let change: Option<String> = sqlx::query_scalar(
            "SELECT max(updated_at)::text FROM bigname_phase.chain_phase_state
             WHERE chain_id = $1",
        )
        .bind(CHAIN)
        .fetch_one(fixture.database.pool())
        .await?;
        if change != last_change {
            last_change = change;
            since = Instant::now();
        }
        ensure!(
            since.elapsed() < DEADLINE,
            "the redo changed no phase row for {DEADLINE:?} and did not exit: {}",
            child_evidence(&fixture.children[index], None)
        );
        tokio::time::sleep(POLL).await;
    }
}

/// How many trailing log lines a failure message carries.
const LOG_TAIL_LINES: usize = 40;

/// The last `LOG_TAIL_LINES` lines of `log`.
fn log_tail(log: &str) -> String {
    let lines = log.lines().collect::<Vec<_>>();
    lines[lines.len().saturating_sub(LOG_TAIL_LINES)..].join("\n")
}

/// A child's exit status and the tail of its log (and of its stderr, when kept apart), so a red
/// carries its evidence after the run's evidence directory is gone.
fn child_evidence(child: &OwnedChild, status: Option<std::process::ExitStatus>) -> String {
    let read = |path: &std::path::Path| {
        fs::read_to_string(path).map_or_else(
            |error| format!("<{} unreadable: {error}>", path.display()),
            |log| log_tail(&log),
        )
    };
    let status = status.map_or_else(|| "not reaped".to_owned(), |status| status.to_string());
    let mut evidence = format!(
        "exit {status}; last {LOG_TAIL_LINES} lines of {}:\n{}",
        child.log.display(),
        read(&child.log)
    );
    if let Some(stderr) = &child.stderr_log {
        evidence.push_str(&format!(
            "\nlast {LOG_TAIL_LINES} lines of {}:\n{}",
            stderr.display(),
            read(stderr)
        ));
    }
    evidence
}

async fn observe_cancellation(child: &mut OwnedChild, gate: &Gate) -> Result<()> {
    let log = fs::read_to_string(&child.log)?;
    let address: SocketAddr = log
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find_map(|line| {
            line["fields"]["metrics_bind_addr"]
                .as_str()
                .map(str::to_owned)
        })
        .context("metrics listener address absent from child log")?
        .parse()?;
    let connect = || {
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            TcpStream::connect(address),
        )
    };
    let connection = connect()
        .await
        .context("metrics connect timed out")?
        .context("metrics listener was not accepting before SIGINT")?;
    drop(connection);
    child.interrupt().await?;
    loop {
        gate.require_held()?;
        ensure!(
            child.running()?,
            "setup child exited before final batch was released"
        );
        match connect().await.context("metrics connect timed out")? {
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionRefused => break,
            // A connect queued on the listener as it closes is reset; the next poll is refused.
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => {}
            Err(error) => return Err(error).context("unexpected metrics connection error"),
            Ok(connection) => drop(connection),
        }
        tokio::time::sleep(POLL).await;
    }
    ensure!(
        !fs::read_to_string(&child.log)?.contains("metrics listener exited"),
        "metrics failed independently of cancellation"
    );
    Ok(())
}

/// Runs ordinary Ingest to the fixture head through a SIGINT at its final window, leaving every
/// downstream phase idle.
async fn complete_setup(fixture: &mut Fixture) -> Result<()> {
    fixture
        .initialize()
        .await
        .context("prerequisite: schema and SELECT-only role")?;
    let normal_gate = fixture.rpc.arm("normal-setup");
    let normal = fixture.start("normal-setup", "run", &[])?;
    wait_for_gate(&mut fixture.children[normal], &normal_gate)
        .await
        .context("prerequisite: final normal Ingest window")?;
    observe_cancellation(&mut fixture.children[normal], &normal_gate).await?;
    save(
        &fixture.directory,
        "setup-cancellation.json",
        &json!({"metrics_closed_while_child_alive": true}),
    )?;
    normal_gate.require_held()?;
    normal_gate.release();
    ensure!(
        fixture.children[normal].wait().await?.success(),
        "normal setup did not exit cleanly"
    );
    require_no_stopped_chain(&fixture.children[normal])?;
    fixture.rpc.disarm();
    no_writer_sessions(fixture.database.pool(), &fixture.reader_role).await?;
    let setup = snapshot(fixture.database.pool(), &fixture.directory, "setup.json").await?;
    require_heads(&setup, HEAD)?;
    let ingest = phase(&setup, "ingest")?;
    ensure!(
        ingest["phase_status"] == "completed"
            && ingest["live_handoff_block_number"] == HEAD
            && ingest["redo_in_progress"] == false,
        "normal Ingest did not complete without redo ownership: {ingest}"
    );
    for name in ["interpret", "project", "verify", "live"] {
        ensure!(
            phase(&setup, name)?["phase_status"] == "idle",
            "setup started downstream phase {name}"
        );
    }
    Ok(())
}

/// Runs the supervised runner until Interpret and Project stand completed at the fixture head with
/// no redo, then stops it.
async fn derive_to_head(fixture: &mut Fixture, label: &'static str) -> Result<()> {
    fixture.rpc.stage(label);
    let downstream = fixture.start(label, "run", &[])?;
    // The work may already be done, so the loop below can end at once. The SIGINT that follows
    // must not reach the child before it has registered its stop signals.
    wait_until_started(&mut fixture.children[downstream]).await?;
    let until = Instant::now() + DEADLINE;
    loop {
        let done: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM bigname_phase.chain_phase_state
            WHERE chain_id = $1 AND phase_name IN ('interpret', 'project')
            AND current_block_number = $2 AND NOT redo_in_progress",
        )
        .bind(CHAIN)
        .bind(HEAD)
        .fetch_one(fixture.database.pool())
        .await?;
        if done == 2 {
            break;
        }
        ensure!(
            fixture.children[downstream].running()?,
            "ordinary downstream run exited before processing suffix: {}",
            child_evidence(&fixture.children[downstream], None)
        );
        // A chain that stops leaves the runner up, so the stop's log line is the signal.
        require_no_stopped_chain(&fixture.children[downstream])?;
        ensure!(
            Instant::now() < until,
            "ordinary downstream processing did not finish"
        );
        tokio::time::sleep(POLL).await;
    }
    fixture.children[downstream].interrupt().await?;
    let status = fixture.children[downstream].wait().await?;
    ensure!(
        status.success(),
        "downstream run did not stop cleanly: {}",
        child_evidence(&fixture.children[downstream], Some(status))
    );
    require_no_stopped_chain(&fixture.children[downstream])?;
    no_writer_sessions(fixture.database.pool(), &fixture.reader_role).await
}

async fn scenario(fixture: &mut Fixture) -> Result<()> {
    complete_setup(fixture).await?;
    let redo_args = [
        "--phase",
        "ingest",
        "--from-block",
        "0",
        "--to-block",
        "511",
    ];
    let redo_gate = fixture.rpc.arm("interrupted-redo");
    let redo = fixture.start("interrupted-redo", "redo", &redo_args)?;
    wait_for_gate(&mut fixture.children[redo], &redo_gate)
        .await
        .context("prerequisite: real second redo window")?;
    let checkpoint = snapshot(
        fixture.database.pool(),
        &fixture.directory,
        "committed-checkpoint.json",
    )
    .await?;
    let ingest = phase(&checkpoint, "ingest")?;
    ensure!(
        ingest["redo_in_progress"] == true
            && ingest["redo_from_block_number"] == 0
            && ingest["redo_to_block_number"] == HEAD
            && ingest["redo_current_block_number"] == CHECKPOINT
            && ingest["redo_current_block_hash"] == hash(CHECKPOINT)
            && ingest["redo_target_block_number"] == HEAD
            && ingest["redo_target_block_hash"] == hash(HEAD)
            && ingest["redo_attempt_generation"]
                .as_i64()
                .is_some_and(|generation| generation > 0)
            && ingest["redo_manifest_authority_fingerprint"]
                .as_str()
                .is_some()
            && !ingest["last_error"]
                .as_str()
                .unwrap_or_default()
                .starts_with("required downstream redo"),
        "prerequisite: ordinary redo has no real non-final committed checkpoint: {ingest}"
    );
    redo_gate.require_held()?;
    fixture.children[redo].terminate().await?;
    fixture.rpc.disarm();
    no_writer_sessions(fixture.database.pool(), &fixture.reader_role).await?;
    fixture.rpc.require_expected_requests()?;
    let before = snapshot(
        fixture.database.pool(),
        &fixture.directory,
        "before-refusal.json",
    )
    .await?;
    require_heads(&before, HEAD)?;
    let ancestor_hash = hash(ANCESTOR);
    let rewind_args = [
        "--chain",
        CHAIN,
        "--ancestor-block",
        "128",
        "--ancestor-hash",
        &ancestor_hash,
    ];
    let rewind = fixture.start("rewind-refusal", "rewind", &rewind_args)?;
    let refused = fixture.children[rewind].wait().await?;
    no_writer_sessions(fixture.database.pool(), &fixture.reader_role).await?;
    let after = snapshot(
        fixture.database.pool(),
        &fixture.directory,
        "after-refusal.json",
    )
    .await?;
    // On unchanged production source this is the controlling failing-first assertion.
    ensure!(
        !refused.success(),
        "#554 baseline failure: ordinary rewind orphaned a retained redo end; evidence in {}",
        fixture.directory.display()
    );
    let error = fs::read_to_string(&fixture.children[rewind].log)?.to_lowercase();
    for required in [
        "interrupted",
        "128",
        "configured sources",
        "redo --chain ethereum-sepolia --phase ingest --from-block 0 --to-block 511",
    ] {
        ensure!(
            error.contains(required),
            "rewind failed for another reason: missing {required}; see child log"
        );
    }
    ensure!(before == after, "refused rewind mutated retained state");

    fixture.rpc.stage("repair");
    let retry = fixture.start("repair", "redo", &redo_args)?;
    ensure!(
        fixture.children[retry].wait().await?.success(),
        "ordinary covering repair failed"
    );
    no_writer_sessions(fixture.database.pool(), &fixture.reader_role).await?;
    require_resumed_headers(&fixture.directory)?;
    let repaired = snapshot(fixture.database.pool(), &fixture.directory, "repaired.json").await?;
    ensure!(
        phase(&repaired, "ingest")?["redo_in_progress"] == false,
        "repair retained Ingest work"
    );
    derive_to_head(fixture, "downstream").await?;
    let resolved = snapshot(
        fixture.database.pool(),
        &fixture.directory,
        "before-successful-rewind.json",
    )
    .await?;
    require_heads(&resolved, HEAD)?;
    let ordinary = fixture.start("rewind-after-repair", "rewind", &rewind_args)?;
    ensure!(
        fixture.children[ordinary].wait().await?.success(),
        "identical rewind failed after ordinary repair"
    );
    no_writer_sessions(fixture.database.pool(), &fixture.reader_role).await?;
    let rewound = snapshot(
        fixture.database.pool(),
        &fixture.directory,
        "after-successful-rewind.json",
    )
    .await?;
    require_heads(&rewound, ANCESTOR)?;
    let old_epoch = resolved["chain_heads"][0]["lineage_orphaning_epoch"]
        .as_i64()
        .context("epoch absent")?;
    ensure!(
        rewound["chain_heads"][0]["lineage_orphaning_epoch"] == old_epoch + 1,
        "orphaning epoch did not advance once"
    );
    for row in rewound["chain_lineage"]
        .as_array()
        .context("lineage absent")?
    {
        if row["block_number"]
            .as_i64()
            .context("lineage height absent")?
            > ANCESTOR
        {
            ensure!(
                row["canonicality_state"] == "orphaned",
                "displaced suffix remains readable"
            );
        }
    }
    for table in [
        "chain_header_audit",
        "raw_transactions",
        "raw_receipts",
        "raw_logs",
    ] {
        ensure!(
            resolved[table] == rewound[table],
            "rewind changed immutable {table}"
        );
    }
    for name in ["interpret", "project"] {
        let row = phase(&rewound, name)?;
        ensure!(
            row["redo_in_progress"] == true
                && row["redo_from_block_number"] == ANCESTOR + 1
                && row["redo_to_block_number"] == HEAD,
            "rewind did not stamp the actual {name} suffix: {row}"
        );
    }
    ensure!(
        phase(&resolved, "verify")? == phase(&rewound, "verify")?,
        "rewind changed Verify below the displaced suffix"
    );
    fixture.rpc.require_expected_requests()?;
    save(
        &fixture.directory,
        "result.json",
        &json!({"ordinary_checkpoint_refusal_repair_and_rewind": "passed"}),
    )
}

#[tokio::test]
async fn ordinary_ingest_checkpoint_refuses_end_orphaning_rewind_then_repairs() -> Result<()> {
    let mut fixture = Fixture::create().await?;
    eprintln!("#554 evidence: {}", fixture.directory.display());
    let result = tokio::time::timeout(std::time::Duration::from_secs(300), scenario(&mut fixture))
        .await
        .context("ordinary CLI scenario exceeded its five-minute deadline")
        .and_then(|result| result);
    let recorded = save(
        &fixture.directory,
        "scenario-result.json",
        &json!({
            "success": result.is_ok(), "error": result.as_ref().err().map(|error| format!("{error:#}"))
        }),
    );
    let cleanup = fixture.cleanup().await;
    recorded?;
    match (result, cleanup) {
        (Err(error), Err(cleanup)) => {
            Err(error.context(format!("cleanup also failed: {cleanup:#}")))
        }
        (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
        (Ok(()), Ok(())) => Ok(()),
    }
}

/// Holds an Interpret redo after its first checkpoint: once the Interpret row records a redo
/// checkpoint, every later write to that row fails, so the redo stops with the checkpoint and its
/// first batch's writes and records nothing after them.
const HOLD_AFTER_FIRST_CHECKPOINT: &str = "
    CREATE FUNCTION bigname_phase.hold_interpret_redo() RETURNS trigger
    LANGUAGE plpgsql AS $$
    BEGIN
        RAISE EXCEPTION 'Interpret redo held';
    END
    $$;
    CREATE TRIGGER hold_interpret_redo
    BEFORE UPDATE ON bigname_phase.chain_phase_state
    FOR EACH ROW
    WHEN (OLD.phase_name = 'interpret' AND OLD.redo_in_progress
          AND OLD.redo_current_block_number IS NOT NULL)
    EXECUTE FUNCTION bigname_phase.hold_interpret_redo();";

/// Opens the window between a batch's commit and its checkpoint: the write that would record an
/// Interpret redo's first checkpoint fails, so the first batch's writes, its preparation included,
/// are committed while the row keeps no checkpoint.
const HOLD_FIRST_CHECKPOINT: &str = "
    CREATE FUNCTION bigname_phase.hold_interpret_redo() RETURNS trigger
    LANGUAGE plpgsql AS $$
    BEGIN
        RAISE EXCEPTION 'Interpret redo held';
    END
    $$;
    CREATE TRIGGER hold_interpret_redo
    BEFORE UPDATE ON bigname_phase.chain_phase_state
    FOR EACH ROW
    WHEN (OLD.phase_name = 'interpret' AND OLD.redo_in_progress
          AND OLD.redo_current_block_number IS NULL
          AND NEW.redo_current_block_number IS NOT NULL)
    EXECUTE FUNCTION bigname_phase.hold_interpret_redo();";

const RELEASE_INTERPRET_REDO: &str = "
    DROP TRIGGER hold_interpret_redo ON bigname_phase.chain_phase_state;
    DROP FUNCTION bigname_phase.hold_interpret_redo();";

/// The operator Interpret redo both scenarios hold: from block 64, so an edge announced below it
/// is outside its range, in 128-block batches.
const INTERPRET_REDO_ARGS: [&str; 8] = [
    "--phase",
    "interpret",
    "--from-block",
    "64",
    "--to-block",
    "511",
    "--interpret-blocks-per-batch",
    "128",
];

const ACCEPT_FLAG: &str = "--accept-unfetched-discovered-logs";

/// The Interpret redo checkpoint, when an Interpret redo is in progress and has recorded one.
async fn interpret_redo_checkpoint(pool: &sqlx::PgPool) -> Result<Option<i64>> {
    let checkpoint: Option<Option<i64>> = sqlx::query_scalar(
        "SELECT redo_current_block_number FROM bigname_phase.chain_phase_state
         WHERE chain_id = $1 AND phase_name = 'interpret' AND redo_in_progress",
    )
    .bind(CHAIN)
    .fetch_optional(pool)
    .await?;
    Ok(checkpoint.flatten())
}

/// Seeds a resolver discovery edge announced at `block`, on the readable path, towards `target`
/// or towards a new contract instance, and returns the target instance id. The fixture's node
/// serves no logs, so no Interpret batch re-stages it: once a redo's preparation retires it, it
/// stays retired.
async fn seed_resolver_edge(
    pool: &sqlx::PgPool,
    target: Option<&str>,
    block: i64,
) -> Result<String> {
    seed_edge(pool, target, (block, None), None, false).await
}

/// As `seed_resolver_edge`, for the interval `from..=to` (open when `to` is `None`; a closed edge
/// is deactivated, as a closure leaves it) under the manifest row `manifest`, if any. A `retired`
/// edge is seeded `orphaned` and deactivated, as a redo's preparation leaves it.
async fn seed_edge(
    pool: &sqlx::PgPool,
    target: Option<&str>,
    (block, to): (i64, Option<i64>),
    manifest: Option<i64>,
    retired: bool,
) -> Result<String> {
    let source = Uuid::new_v4().to_string();
    let target = target.map_or_else(|| Uuid::new_v4().to_string(), str::to_owned);
    for instance in [source.as_str(), target.as_str()] {
        sqlx::query(
            "INSERT INTO bigname_phase.contract_instances
                 (contract_instance_id, chain_id, contract_kind)
             VALUES ($1::uuid, $2, 'contract')
             ON CONFLICT DO NOTHING",
        )
        .bind(instance)
        .bind(CHAIN)
        .execute(pool)
        .await
        .context("seed contract instance")?;
    }
    let state = if retired { "orphaned" } else { "canonical" };
    let deactivated = if retired || to.is_some() {
        "now()"
    } else {
        "NULL"
    };
    let insert = format!(
        "INSERT INTO bigname_phase.discovery_edges (
             chain_id, edge_kind, from_contract_instance_id, to_contract_instance_id,
             discovery_source, admission_basis, source_manifest_id,
             active_from_block_number, active_from_block_hash,
             active_to_block_number, active_to_block_hash, canonicality_state, deactivated_at
         ) VALUES ($1, 'resolver', $2::uuid, $3::uuid, 'Upgraded',
                   'declared_resolver_implementation', $6, $4, $5, $7, $8, '{state}',
                   {deactivated})"
    );
    sqlx::query(&insert)
        .bind(CHAIN)
        .bind(&source)
        .bind(&target)
        .bind(block)
        .bind(hash(block))
        .bind(manifest)
        .bind(to)
        .bind(to.map(hash))
        .execute(pool)
        .await
        .context("seed resolver edge")?;
    Ok(target)
}

/// The canonicality of every resolver edge towards `target`, by announcement block.
async fn edge_states(pool: &sqlx::PgPool, target: &str) -> Result<Vec<(i64, String)>> {
    Ok(sqlx::query_as(
        "SELECT active_from_block_number, canonicality_state::text
         FROM bigname_phase.discovery_edges
         WHERE chain_id = $1 AND edge_kind = 'resolver' AND to_contract_instance_id = $2::uuid
         ORDER BY active_from_block_number",
    )
    .bind(CHAIN)
    .bind(target)
    .fetch_all(pool)
    .await?)
}

/// Starts the operator Interpret redo under `hold`, waits until `held` reports the state the hold
/// produces, then stops the redo and removes the hold.
async fn hold_interpret_redo(
    fixture: &mut Fixture,
    label: &'static str,
    hold: &'static str,
    held: impl AsyncFn(&sqlx::PgPool) -> Result<bool>,
) -> Result<()> {
    hold_interpret_redo_with(fixture, label, hold, &INTERPRET_REDO_ARGS, held).await
}

/// As `hold_interpret_redo`, for the redo `redo_args` names.
async fn hold_interpret_redo_with(
    fixture: &mut Fixture,
    label: &'static str,
    hold: &'static str,
    redo_args: &[&str],
    held: impl AsyncFn(&sqlx::PgPool) -> Result<bool>,
) -> Result<()> {
    sqlx::raw_sql(hold)
        .execute(fixture.database.pool())
        .await
        .context("prerequisite: install the Interpret redo hold")?;
    fixture.rpc.stage(label);
    let redo = fixture.start(label, "redo", redo_args)?;
    let until = Instant::now() + DEADLINE;
    loop {
        // Read the exit before the rows, so a redo that exited after reaching the state is seen.
        let running = fixture.children[redo].running()?;
        if held(fixture.database.pool()).await? {
            break;
        }
        ensure!(
            running,
            "prerequisite: Interpret redo exited before the held state: {}",
            child_evidence(&fixture.children[redo], None)
        );
        ensure!(
            Instant::now() < until,
            "prerequisite: Interpret redo did not reach the held state"
        );
        tokio::time::sleep(POLL).await;
    }
    fixture.children[redo].terminate().await?;
    sqlx::raw_sql(RELEASE_INTERPRET_REDO)
        .execute(fixture.database.pool())
        .await
        .context("release the Interpret redo hold")?;
    no_writer_sessions(fixture.database.pool(), &fixture.reader_role).await?;
    fixture.rpc.require_expected_requests()
}

/// Runs `phase-runner rewind` to the fixture block `ancestor`, with `extra` arguments, and returns
/// whether it succeeded and its lowercased log.
async fn rewind_to(
    fixture: &mut Fixture,
    label: &str,
    ancestor: i64,
    extra: &[&str],
) -> Result<(bool, String)> {
    let block = ancestor.to_string();
    let ancestor_hash = hash(ancestor);
    let mut args = vec![
        "--chain",
        CHAIN,
        "--ancestor-block",
        block.as_str(),
        "--ancestor-hash",
        ancestor_hash.as_str(),
    ];
    args.extend_from_slice(extra);
    let index = fixture.start(label, "rewind", &args)?;
    let status = fixture.children[index].wait().await?;
    no_writer_sessions(fixture.database.pool(), &fixture.reader_role).await?;
    let log = fs::read_to_string(&fixture.children[index].log)?.to_lowercase();
    Ok((status.success(), log))
}

/// Requires that a rewind to `ancestor` was refused for the retired edges with every `required`
/// fragment and no `absent` one in its log, and left `before` unchanged.
async fn require_refused(
    fixture: &mut Fixture,
    label: &str,
    ancestor: i64,
    before: &Value,
    required: &[&str],
    absent: &[&str],
) -> Result<()> {
    let (accepted, log) = rewind_to(fixture, label, ancestor, &[]).await?;
    let after = snapshot(
        fixture.database.pool(),
        &fixture.directory,
        &format!("after-{label}.json"),
    )
    .await?;
    // On a build without the refusal this is the controlling failing-first assertion.
    ensure!(
        !accepted,
        "{label}: rewind was accepted over retired, unrestored resolver edges; evidence in {}",
        fixture.directory.display()
    );
    for fragment in required {
        ensure!(
            log.contains(fragment),
            "{label}: rewind failed for another reason: missing {fragment}; see child log"
        );
    }
    for fragment in absent {
        ensure!(
            !log.contains(fragment),
            "{label}: refusal names {fragment}, whose edge is restored or covered"
        );
    }
    ensure!(
        before == &after,
        "{label}: refused rewind mutated retained state"
    );
    Ok(())
}

/// Requires that a rewind to `ancestor` published it, advanced the epoch once, left the raw facts
/// as they were and stamped Interpret and Project from the block above it.
fn require_rewound(before: &Value, after: &Value, ancestor: i64, from: i64) -> Result<()> {
    require_rewound_stamps(
        before,
        after,
        ancestor,
        &[("interpret", from), ("project", from)],
    )
}

/// As `require_rewound`, with each phase's expected redo start given apart: a rewind merges its
/// stamp into a redo already in progress, which keeps that redo's lower start.
fn require_rewound_stamps(
    before: &Value,
    after: &Value,
    ancestor: i64,
    stamps: &[(&str, i64)],
) -> Result<()> {
    require_heads(after, ancestor)?;
    let old_epoch = before["chain_heads"][0]["lineage_orphaning_epoch"]
        .as_i64()
        .context("epoch absent")?;
    ensure!(
        after["chain_heads"][0]["lineage_orphaning_epoch"] == old_epoch + 1,
        "orphaning epoch did not advance once"
    );
    for table in [
        "chain_header_audit",
        "raw_transactions",
        "raw_receipts",
        "raw_logs",
    ] {
        ensure!(
            before[table] == after[table],
            "rewind changed immutable {table}"
        );
    }
    for (name, from) in stamps {
        let row = phase(after, name)?;
        ensure!(
            row["redo_in_progress"] == true
                && row["redo_from_block_number"] == *from
                && row["redo_to_block_number"] == HEAD
                && row["redo_current_block_number"].is_null(),
            "rewind did not stamp the {name} suffix from {from}: {row}"
        );
    }
    Ok(())
}

/// Runs a rewind to `ancestor` that must be accepted, with `extra` arguments, and requires its
/// published state. Returns the snapshot after it and its lowercased log.
async fn require_accepted(
    fixture: &mut Fixture,
    label: &str,
    ancestor: i64,
    extra: &[&str],
    before: &Value,
) -> Result<(Value, String)> {
    let (accepted, log) = rewind_to(fixture, label, ancestor, extra).await?;
    ensure!(
        accepted,
        "{label}: rewind to {ancestor} was refused; last {LOG_TAIL_LINES} lines of its log:\n{}",
        log_tail(&log)
    );
    let after = snapshot(
        fixture.database.pool(),
        &fixture.directory,
        &format!("after-{label}.json"),
    )
    .await?;
    require_rewound(before, &after, ancestor, ancestor + 1)?;
    Ok((after, log))
}

/// An operator Interpret redo from block 64, stopped after its first checkpoint. Its preparation
/// retired the edges of two seeded resolvers: one announced at 300 with no other edge, and one
/// announced at 320 whose instance keeps a live edge from block 10, below the redo's range.
///
/// Rewinds to 128 and to 480 are refused, name the first resolver and not the second, and change
/// nothing. Once the redo has finished, rewinds to 400, 350 and 128 are accepted: the stamped
/// Interpret redos they leave have no retired edge in their ranges. The rewind to 128 leaves a
/// stamped redo over 129..511, whose range holds the first resolver's edge, retired for good by
/// the completed redo, so a rewind to 100 is refused until it is run with the override flag, which
/// then proceeds and prints that resolver.
async fn interrupted_interpret_scenario(fixture: &mut Fixture) -> Result<()> {
    complete_setup(fixture).await?;
    derive_to_head(fixture, "derive-before-interpret-redo").await?;
    let pool = fixture.database.pool().clone();
    let retired = seed_resolver_edge(&pool, None, 300).await?;
    let covered = seed_covered_resolver(&pool).await?;

    hold_interpret_redo(
        fixture,
        "interrupted-interpret-redo",
        HOLD_AFTER_FIRST_CHECKPOINT,
        async |pool: &sqlx::PgPool| -> Result<bool> {
            Ok(interpret_redo_checkpoint(pool).await?.is_some())
        },
    )
    .await?;
    let before = snapshot(&pool, &fixture.directory, "before-interpret-refusal.json").await?;
    require_heads(&before, HEAD)?;
    let interpret = phase(&before, "interpret")?;
    ensure!(
        interpret["redo_in_progress"] == true
            && interpret["redo_from_block_number"] == 64
            && interpret["redo_to_block_number"] == HEAD
            && interpret["redo_current_block_number"]
                .as_i64()
                .is_some_and(|checkpoint| checkpoint < HEAD)
            && !interpret["last_error"]
                .as_str()
                .unwrap_or_default()
                .starts_with("required downstream redo"),
        "prerequisite: operator Interpret redo has no non-final checkpoint: {interpret}"
    );
    ensure!(
        edge_states(&pool, &retired).await? == [(300, "orphaned".to_owned())],
        "prerequisite: the redo's preparation did not retire the edge announced at 300"
    );
    ensure!(
        edge_states(&pool, &covered).await?
            == [(10, "canonical".to_owned()), (320, "orphaned".to_owned())],
        "prerequisite: the covered resolver lost its edge below the redo's range"
    );

    let operator_refusal = [
        "interpret redo 64..511 is in progress",
        "stopped at block",
        retired.as_str(),
        "from block 300",
        "watch filter",
        "let the redo finish",
        "redo --chain ethereum-sepolia --phase interpret --from-block 64 --to-block 511",
        ACCEPT_FLAG,
    ];
    require_refused(
        fixture,
        "interpret-rewind-refusal",
        ANCESTOR,
        &before,
        &[
            operator_refusal.as_slice(),
            ["ancestor block 128"].as_slice(),
        ]
        .concat(),
        &[covered.as_str()],
    )
    .await?;
    require_refused(
        fixture,
        "rewind-above-retired-announcement",
        480,
        &before,
        &[
            operator_refusal.as_slice(),
            ["ancestor block 480"].as_slice(),
        ]
        .concat(),
        &[covered.as_str()],
    )
    .await?;

    fixture.rpc.stage("finish-interpret-redo");
    // The finish runs the remaining Interpret batches, then the Project redo the completion
    // stamps from 64, which is below the undo journal and so a rebuild from block 0.
    let finish = fixture.start("finish-interpret-redo", "redo", &INTERPRET_REDO_ARGS)?;
    let status = wait_while_progressing(fixture, finish).await?;
    ensure!(
        status.success(),
        "the interrupted Interpret redo did not finish: {}",
        child_evidence(&fixture.children[finish], Some(status))
    );
    no_writer_sessions(&pool, &fixture.reader_role).await?;
    derive_to_head(fixture, "derive-after-interpret-redo").await?;
    let finished = snapshot(
        &pool,
        &fixture.directory,
        "before-rewind-after-interpret-redo.json",
    )
    .await?;
    require_heads(&finished, HEAD)?;
    ensure!(
        phase(&finished, "interpret")?["redo_in_progress"] == false,
        "the finished Interpret redo is still in progress"
    );
    ensure!(
        edge_states(&pool, &retired).await? == [(300, "orphaned".to_owned())],
        "prerequisite: the completed redo restored an edge the fixture has no log for"
    );

    let (at_400, _) =
        require_accepted(fixture, "rewind-after-interpret-redo", 400, &[], &finished).await?;
    let (at_350, _) =
        require_accepted(fixture, "rewind-over-stamped-redo", 350, &[], &at_400).await?;
    let (at_128, _) =
        require_accepted(fixture, "rewind-below-stamped-redo", ANCESTOR, &[], &at_350).await?;

    require_refused(
        fixture,
        "rewind-over-stale-retired-edge",
        100,
        &at_128,
        &[
            "interpret redo 129..511 is in progress",
            "no checkpoint recorded yet",
            "ancestor block 100",
            retired.as_str(),
            "from block 300",
            "watch filter",
            "let the redo finish",
            "phase-runner run",
            ACCEPT_FLAG,
        ],
        &[covered.as_str()],
    )
    .await?;
    let (_, log) = require_accepted(
        fixture,
        "rewind-accepting-unfetched-logs",
        100,
        &[ACCEPT_FLAG],
        &at_128,
    )
    .await?;
    for fragment in [retired.as_str(), "300", ACCEPT_FLAG] {
        ensure!(
            log.contains(fragment),
            "the accepted rewind did not print {fragment} for the resolver it proceeded over"
        );
    }
    ensure!(
        !log.contains(covered.as_str()),
        "the accepted rewind printed a resolver whose edge is covered"
    );
    fixture.rpc.require_expected_requests()?;
    save(
        &fixture.directory,
        "result.json",
        &json!({"interrupted_interpret_refusal_then_rewinds": "passed"}),
    )
}

/// The first batch of an operator Interpret redo commits, preparation included, and the write of
/// its first checkpoint fails. The row keeps no checkpoint, and the rewind is refused all the
/// same, because the retired edge is in `discovery_edges`.
async fn uncheckpointed_interpret_scenario(fixture: &mut Fixture) -> Result<()> {
    complete_setup(fixture).await?;
    derive_to_head(fixture, "derive-before-interpret-redo").await?;
    let pool = fixture.database.pool().clone();
    let retired = seed_resolver_edge(&pool, None, 300).await?;
    let probe = retired.clone();
    hold_interpret_redo(
        fixture,
        "uncheckpointed-interpret-redo",
        HOLD_FIRST_CHECKPOINT,
        async move |pool: &sqlx::PgPool| -> Result<bool> {
            Ok(edge_states(pool, &probe).await? == [(300, "orphaned".to_owned())])
        },
    )
    .await?;
    let before = snapshot(
        &pool,
        &fixture.directory,
        "before-uncheckpointed-refusal.json",
    )
    .await?;
    let interpret = phase(&before, "interpret")?;
    ensure!(
        interpret["redo_in_progress"] == true
            && interpret["redo_from_block_number"] == 64
            && interpret["redo_current_block_number"].is_null(),
        "prerequisite: the Interpret redo recorded a checkpoint: {interpret}"
    );
    require_refused(
        fixture,
        "uncheckpointed-interpret-rewind-refusal",
        ANCESTOR,
        &before,
        &[
            "interpret redo 64..511 is in progress",
            "no checkpoint recorded yet",
            "ancestor block 128",
            retired.as_str(),
            "from block 300",
            "let the redo finish",
            "redo --chain ethereum-sepolia --phase interpret --from-block 64 --to-block 511",
        ],
        &[],
    )
    .await?;
    save(
        &fixture.directory,
        "result.json",
        &json!({"uncheckpointed_interpret_refusal": "passed"}),
    )
}

/// Fails every write to the head row, so a head publication rolls back at its first statement.
const HOLD_HEAD_PUBLICATION: &str = "
    CREATE FUNCTION bigname_phase.hold_head_publication() RETURNS trigger
    LANGUAGE plpgsql AS $$
    BEGIN
        RAISE EXCEPTION 'head publication held';
    END
    $$;
    CREATE TRIGGER hold_head_publication
    BEFORE INSERT OR UPDATE OR DELETE ON bigname_phase.chain_heads
    FOR EACH ROW
    EXECUTE FUNCTION bigname_phase.hold_head_publication();";

const RELEASE_HEAD_PUBLICATION: &str = "
    DROP TRIGGER hold_head_publication ON bigname_phase.chain_heads;
    DROP FUNCTION bigname_phase.hold_head_publication();";

/// Runs `phase-runner rewind --accept-unfetched-discovered-logs` to `ancestor` with
/// `RUST_LOG=error`, and returns whether it succeeded and its lowercased stderr.
async fn quiet_accepting_rewind(
    fixture: &mut Fixture,
    label: &str,
    ancestor: i64,
) -> Result<(bool, String)> {
    let block = ancestor.to_string();
    let ancestor_hash = hash(ancestor);
    let args = [
        "--chain",
        CHAIN,
        "--ancestor-block",
        block.as_str(),
        "--ancestor-hash",
        ancestor_hash.as_str(),
        ACCEPT_FLAG,
    ];
    let index = fixture.start_quiet_split(label, "rewind", &args)?;
    let status = fixture.children[index].wait().await?;
    no_writer_sessions(fixture.database.pool(), &fixture.reader_role).await?;
    let stderr = fixture.children[index]
        .stderr_log
        .as_ref()
        .context("the rewind's stderr was not kept apart")?;
    Ok((status.success(), fs::read_to_string(stderr)?.to_lowercase()))
}

/// An operator Interpret redo from block 64 is held after its first checkpoint, with the edge of a
/// seeded resolver announced at 300 retired. A rewind to 128 with the override flag and
/// `RUST_LOG=error` runs while every head write fails: it must exit with the held publication's
/// error, change nothing, and have listed the resolver on stderr before that error. The same
/// rewind without the hold then succeeds and lists it again.
async fn override_listing_scenario(fixture: &mut Fixture) -> Result<()> {
    complete_setup(fixture).await?;
    derive_to_head(fixture, "derive-before-interpret-redo").await?;
    let pool = fixture.database.pool().clone();
    let retired = seed_resolver_edge(&pool, None, 300).await?;
    hold_interpret_redo(
        fixture,
        "interrupted-interpret-redo",
        HOLD_AFTER_FIRST_CHECKPOINT,
        async |pool: &sqlx::PgPool| -> Result<bool> {
            Ok(interpret_redo_checkpoint(pool).await?.is_some())
        },
    )
    .await?;
    let before = snapshot(&pool, &fixture.directory, "before-held-publication.json").await?;

    sqlx::raw_sql(HOLD_HEAD_PUBLICATION)
        .execute(&pool)
        .await
        .context("prerequisite: hold head publication")?;
    let held = quiet_accepting_rewind(fixture, "accepting-rewind-held-publication", ANCESTOR).await;
    sqlx::raw_sql(RELEASE_HEAD_PUBLICATION)
        .execute(&pool)
        .await
        .context("release head publication")?;
    let (accepted, stderr) = held?;
    let after = snapshot(&pool, &fixture.directory, "after-held-publication.json").await?;
    ensure!(
        !accepted,
        "prerequisite: the rewind succeeded although every head write failed"
    );
    let failure = stderr
        .find("head publication held")
        .context("prerequisite: the rewind failed before it reached head publication")?;
    for fragment in [retired.as_str(), "from block 300", ACCEPT_FLAG] {
        let listed = stderr.find(fragment).with_context(|| {
            format!(
                "the rewind did not print the resolver it proceeds over to stderr before \
                 publishing heads: missing {fragment}; evidence in {}",
                fixture.directory.display()
            )
        })?;
        ensure!(
            listed < failure,
            "the rewind printed {fragment} only after its head publication failed"
        );
    }
    ensure!(
        before == after,
        "the failed head publication changed retained state"
    );

    let (accepted, stderr) = quiet_accepting_rewind(fixture, "accepting-rewind", ANCESTOR).await?;
    ensure!(
        accepted,
        "the accepting rewind failed; last {LOG_TAIL_LINES} lines of its stderr:\n{}",
        log_tail(&stderr)
    );
    for fragment in [retired.as_str(), "from block 300", ACCEPT_FLAG] {
        ensure!(
            stderr.contains(fragment),
            "the accepted rewind did not print {fragment} to stderr at RUST_LOG=error"
        );
    }
    let rewound = snapshot(&pool, &fixture.directory, "after-accepting-rewind.json").await?;
    // The rewind merges into the held Interpret redo, which keeps its start at 64.
    require_rewound_stamps(
        &before,
        &rewound,
        ANCESTOR,
        &[("interpret", 64), ("project", ANCESTOR + 1)],
    )?;
    save(
        &fixture.directory,
        "result.json",
        &json!({"override_listing_before_publication": "passed"}),
    )
}

/// An operator Interpret redo from block 250: it holds the retired edges at 300 and 320 and
/// leaves an edge closed at 200 outside its range, so its preparation does not reopen it.
const INTERPRET_REDO_FROM_250_ARGS: [&str; 8] = [
    "--phase",
    "interpret",
    "--from-block",
    "250",
    "--to-block",
    "511",
    "--interpret-blocks-per-batch",
    "128",
];

/// A live edge towards a retired edge's resolver that the watch filter does not carry over the
/// retired edge's blocks above the ancestor, or a retired edge the filter would carry that lies
/// where the probe used not to look.
#[derive(Clone, Copy)]
enum UncarriedTwin {
    /// Written under another manifest, of another family: the filter keys it under that family's
    /// topics, and not at all once that manifest is inactive.
    OtherManifest,
    /// Closed at block 200, above the ancestor but before the retired edge's open interval ends.
    ClosedEarlier,
    /// Written, like the retired edge, under a manifest version that is no longer active.
    InactiveManifest,
    /// Beside a retired edge closed at 600, when the resolver's address row is deactivated with an
    /// open end: the filter carries the closed retired edge through that row but not the open twin.
    DeactivatedOpenAddress,
    /// Starting at block 200, above the ancestor, where a replacement block could take it away.
    StartsAboveAncestor,
    /// No twin: the retired edge starts at block 600, above the redo's recorded end.
    RetiredAboveRedoEnd,
}

impl UncarriedTwin {
    /// The rows seeded after the redo is held, as retired rows, so its preparation and its
    /// manifest synchronization never see them.
    fn seeded_after_hold(self) -> bool {
        !matches!(self, Self::OtherManifest | Self::ClosedEarlier)
    }

    fn announced(self) -> i64 {
        match self {
            Self::RetiredAboveRedoEnd => 600,
            _ => 300,
        }
    }

    /// Every resolver edge towards R once the redo is held, by announcement block.
    fn held_states(self) -> Vec<(i64, String)> {
        let live = |block: i64| (block, "canonical".to_owned());
        let retired = |block: i64| (block, "orphaned".to_owned());
        match self {
            Self::StartsAboveAncestor => vec![live(200), retired(300)],
            Self::RetiredAboveRedoEnd => vec![retired(600)],
            _ => vec![live(10), retired(300)],
        }
    }
}

/// The id of the active Sepolia manifest of `family` the fixture's runs synchronized.
async fn active_manifest_id(pool: &sqlx::PgPool, family: &str) -> Result<i64> {
    sqlx::query_scalar(
        "SELECT manifest_id FROM bigname_phase.manifest_versions
         WHERE chain_id = $1 AND source_family = $2 AND rollout_status = 'active'
         ORDER BY manifest_id DESC LIMIT 1",
    )
    .bind(CHAIN)
    .bind(family)
    .fetch_optional(pool)
    .await?
    .with_context(|| format!("prerequisite: no active {family} manifest was synchronized"))
}

/// A deprecated copy of the active Sepolia `ens_v2_resolver_l1` manifest row, as version 999.
async fn deprecated_manifest_id(pool: &sqlx::PgPool) -> Result<i64> {
    let active = active_manifest_id(pool, "ens_v2_resolver_l1").await?;
    sqlx::query_scalar(
        "INSERT INTO bigname_phase.manifest_versions (
             manifest_version, namespace, source_family, chain_id, deployment_label,
             rollout_status, normalizer_version, file_path, manifest_payload
         )
         SELECT 999, namespace, source_family, chain_id, deployment_label, 'deprecated',
                normalizer_version, file_path || '#deprecated-fixture', manifest_payload
         FROM bigname_phase.manifest_versions
         WHERE manifest_id = $1
         RETURNING manifest_id",
    )
    .bind(active)
    .fetch_one(pool)
    .await
    .context("prerequisite: copy the resolver manifest as a deprecated version")
}

/// Resolver C: an edge at 320, which the redo's preparation retires, and a live open edge from
/// block 10, below the redo's range, both under the active `ens_v2_resolver_l1` manifest. C has
/// no address row, so the watch filter carries neither edge; C is never named because the
/// guard's twin rule excuses it: the live edge is under the same active manifest, starts at or
/// below every ancestor used, and stays open.
async fn seed_covered_resolver(pool: &sqlx::PgPool) -> Result<String> {
    let manifest = active_manifest_id(pool, "ens_v2_resolver_l1").await?;
    let covered = seed_edge(pool, None, (320, None), Some(manifest), false).await?;
    seed_edge(pool, Some(&covered), (10, None), Some(manifest), false).await?;
    Ok(covered)
}

/// Seeds resolver R and its twin as `twin` describes, and returns R's instance id.
async fn seed_uncarried(pool: &sqlx::PgPool, twin: UncarriedTwin) -> Result<String> {
    let resolver = active_manifest_id(pool, "ens_v2_resolver_l1").await?;
    let retired = match twin {
        UncarriedTwin::OtherManifest => {
            let registry = active_manifest_id(pool, "ens_v1_registry_l1").await?;
            let retired = seed_edge(pool, None, (300, None), Some(resolver), false).await?;
            seed_edge(pool, Some(&retired), (10, None), Some(registry), false).await?;
            retired
        }
        UncarriedTwin::ClosedEarlier => {
            let retired = seed_edge(pool, None, (300, None), Some(resolver), false).await?;
            seed_edge(pool, Some(&retired), (10, Some(200)), Some(resolver), false).await?;
            retired
        }
        UncarriedTwin::InactiveManifest => {
            let deprecated = deprecated_manifest_id(pool).await?;
            let retired = seed_edge(pool, None, (300, None), Some(deprecated), true).await?;
            seed_edge(pool, Some(&retired), (10, None), Some(deprecated), false).await?;
            retired
        }
        UncarriedTwin::DeactivatedOpenAddress => {
            let retired = seed_edge(pool, None, (300, Some(600)), Some(resolver), true).await?;
            seed_edge(pool, Some(&retired), (10, None), Some(resolver), false).await?;
            sqlx::query(
                "INSERT INTO bigname_phase.contract_instance_addresses (
                     contract_instance_id, chain_id, address, active_from_block_number,
                     active_from_block_hash, deactivated_at, provenance
                 ) VALUES ($1::uuid, $2, '0x00000000000000000000000000000000000000c2', 10, $3,
                           now(), '{}')",
            )
            .bind(&retired)
            .bind(CHAIN)
            .bind(hash(10))
            .execute(pool)
            .await
            .context("seed a deactivated address row with an open end")?;
            retired
        }
        UncarriedTwin::StartsAboveAncestor => {
            let retired = seed_edge(pool, None, (300, None), Some(resolver), true).await?;
            seed_edge(pool, Some(&retired), (200, None), Some(resolver), false).await?;
            retired
        }
        UncarriedTwin::RetiredAboveRedoEnd => {
            seed_edge(pool, None, (600, None), Some(resolver), true).await?
        }
    };
    Ok(retired)
}

/// An operator Interpret redo from block 250 is held after its first checkpoint, with resolver R
/// retired and the twin `twin` describes. Resolver C (`seed_covered_resolver`) is retired too and
/// covered. A rewind to 128 must be refused, name R and not C, and change nothing.
async fn uncarried_twin_scenario(fixture: &mut Fixture, twin: UncarriedTwin) -> Result<()> {
    complete_setup(fixture).await?;
    derive_to_head(fixture, "derive-before-interpret-redo").await?;
    let pool = fixture.database.pool().clone();
    let covered = seed_covered_resolver(&pool).await?;
    let early = if twin.seeded_after_hold() {
        None
    } else {
        Some(seed_uncarried(&pool, twin).await?)
    };
    hold_interpret_redo_with(
        fixture,
        "interrupted-interpret-redo",
        HOLD_AFTER_FIRST_CHECKPOINT,
        &INTERPRET_REDO_FROM_250_ARGS,
        async |pool: &sqlx::PgPool| -> Result<bool> {
            Ok(interpret_redo_checkpoint(pool).await?.is_some())
        },
    )
    .await?;
    let retired = match early {
        Some(retired) => retired,
        None => seed_uncarried(&pool, twin).await?,
    };
    let before = snapshot(&pool, &fixture.directory, "before-uncarried-twin.json").await?;
    let interpret = phase(&before, "interpret")?;
    ensure!(
        interpret["redo_in_progress"] == true
            && interpret["redo_from_block_number"] == 250
            && interpret["redo_current_block_number"]
                .as_i64()
                .is_some_and(|checkpoint| checkpoint < HEAD),
        "prerequisite: operator Interpret redo has no non-final checkpoint: {interpret}"
    );
    ensure!(
        edge_states(&pool, &retired).await? == twin.held_states(),
        "prerequisite: R's edges are not in the held state the row needs"
    );
    ensure!(
        edge_states(&pool, &covered).await?
            == [(10, "canonical".to_owned()), (320, "orphaned".to_owned())],
        "prerequisite: the redo's preparation did not retire C at 320 and keep its edge at 10"
    );
    let announced = format!("from block {}", twin.announced());
    require_refused(
        fixture,
        "uncarried-twin-rewind-refusal",
        ANCESTOR,
        &before,
        &[
            "interpret redo 250..511 is in progress",
            "ancestor block 128",
            retired.as_str(),
            announced.as_str(),
            "let the redo finish",
            "redo --chain ethereum-sepolia --phase interpret --from-block 250 --to-block 511",
        ],
        &[covered.as_str()],
    )
    .await?;
    save(
        &fixture.directory,
        "result.json",
        &json!({"uncarried_twin_refusal": "passed"}),
    )
}

/// Runs one CLI scenario on a fresh fixture within five minutes and records its result.
async fn run_scenario(
    label: &str,
    scenario: impl AsyncFnOnce(&mut Fixture) -> Result<()>,
) -> Result<()> {
    let mut fixture = Fixture::create().await?;
    eprintln!("{label} evidence: {}", fixture.directory.display());
    let result = tokio::time::timeout(std::time::Duration::from_secs(300), scenario(&mut fixture))
        .await
        .with_context(|| format!("{label} scenario exceeded its five-minute deadline"))
        .and_then(|result| result);
    let recorded = save(
        &fixture.directory,
        "scenario-result.json",
        &json!({
            "success": result.is_ok(), "error": result.as_ref().err().map(|error| format!("{error:#}"))
        }),
    );
    let cleanup = fixture.cleanup().await;
    recorded?;
    match (result, cleanup) {
        (Err(error), Err(cleanup)) => {
            Err(error.context(format!("cleanup also failed: {cleanup:#}")))
        }
        (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
        (Ok(()), Ok(())) => Ok(()),
    }
}

#[tokio::test]
async fn interrupted_interpret_redo_refuses_rewind_until_the_redo_finishes() -> Result<()> {
    run_scenario(
        "interrupted Interpret",
        async |fixture: &mut Fixture| -> Result<()> {
            interrupted_interpret_scenario(fixture).await
        },
    )
    .await
}

#[tokio::test]
async fn interpret_redo_without_a_checkpoint_still_refuses_rewind() -> Result<()> {
    run_scenario(
        "uncheckpointed Interpret",
        async |fixture: &mut Fixture| -> Result<()> {
            uncheckpointed_interpret_scenario(fixture).await
        },
    )
    .await
}

#[tokio::test]
async fn override_lists_retired_resolvers_on_stderr_before_the_rewind_publishes() -> Result<()> {
    run_scenario(
        "override listing",
        async |fixture: &mut Fixture| -> Result<()> { override_listing_scenario(fixture).await },
    )
    .await
}

#[tokio::test]
async fn a_twin_under_another_manifest_leaves_the_rewind_refused() -> Result<()> {
    run_scenario(
        "twin under another manifest",
        async |fixture: &mut Fixture| -> Result<()> {
            uncarried_twin_scenario(fixture, UncarriedTwin::OtherManifest).await
        },
    )
    .await
}

#[tokio::test]
async fn a_twin_closed_before_the_retired_edge_ends_leaves_the_rewind_refused() -> Result<()> {
    run_scenario(
        "twin closed before the retired edge ends",
        async |fixture: &mut Fixture| -> Result<()> {
            uncarried_twin_scenario(fixture, UncarriedTwin::ClosedEarlier).await
        },
    )
    .await
}

#[tokio::test]
async fn a_twin_under_an_inactive_manifest_leaves_the_rewind_refused() -> Result<()> {
    run_scenario(
        "twin under an inactive manifest",
        async |fixture: &mut Fixture| -> Result<()> {
            uncarried_twin_scenario(fixture, UncarriedTwin::InactiveManifest).await
        },
    )
    .await
}

#[tokio::test]
async fn a_deactivated_open_address_row_leaves_the_rewind_refused() -> Result<()> {
    run_scenario(
        "deactivated open address row",
        async |fixture: &mut Fixture| -> Result<()> {
            uncarried_twin_scenario(fixture, UncarriedTwin::DeactivatedOpenAddress).await
        },
    )
    .await
}

#[tokio::test]
async fn a_twin_starting_above_the_ancestor_leaves_the_rewind_refused() -> Result<()> {
    run_scenario(
        "twin starting above the ancestor",
        async |fixture: &mut Fixture| -> Result<()> {
            uncarried_twin_scenario(fixture, UncarriedTwin::StartsAboveAncestor).await
        },
    )
    .await
}

#[tokio::test]
async fn a_retired_edge_above_the_redo_end_leaves_the_rewind_refused() -> Result<()> {
    run_scenario(
        "retired edge above the redo end",
        async |fixture: &mut Fixture| -> Result<()> {
            uncarried_twin_scenario(fixture, UncarriedTwin::RetiredAboveRedoEnd).await
        },
    )
    .await
}
