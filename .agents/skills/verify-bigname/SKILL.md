---
name: verify-bigname
description: Runtime check for bigname's read API (`apps/api`, HTTP on 127.0.0.1) over rows the real phase runner indexed from a local Anvil chain, with verified reads against that same chain. Use when a change to the API, the phase runner, storage or projections must be shown working on a running instance rather than only in tests, or when asked to run, drive or prove bigname end to end.
metadata:
  kind: playbook
---

# Verify bigname

Drive the production `bigname-api` binary over HTTP against a PostgreSQL database that the production `phase-runner` filled from ENS contracts deployed on a local Anvil chain. Keep that chain running so verified reads hit it. Capture each exchange as evidence.

Read `features/README.md` before driving. It lists the seeds, the features, the seed each feature needs, and what is not yet covered.

Run every command from the work tree root. Each build or test command below is one command line, so a one-build-at-a-time wrapper can be put in front of `cargo`, or in front of `scripts/test-db` after `exec "$RUN" --keep-chain <seed label> --`.

## Scope

- Surface: every route in `docs/api-v1-routes.md`, plus `/healthz` and `/openapi.json`.
- Chain data: an end-to-end scenario from `tests/e2e/` deploys the pinned upstream contract bytecode on Anvil, sends the scenario's transactions, and runs the phase runner over them. `BIGNAME_E2E_KEEP_DB=1` keeps the database. `--keep-chain` keeps the Anvil chain running after the scenario ends.
- Verified reads: `api-up --anvil <chain>` gives the API the kept chain as its provider, with the RPC chain check on chain id only.
- No secret is needed. The database uses the disposable `bigname`/`bigname` login of the run's own container.
- The optional provider mode in `features/real-chain.md` reads `VERIFY_BIGNAME_CHAIN_RPC_URLS`, which a person sets in the environment. Treat its value as a secret. An agent never reads or sources a `.env` file, and never prints, logs or writes the value.
- Not covered: listed under "Not yet covered" in `features/README.md`.

## Launch

Prerequisites:

- Docker with `postgres:16-alpine` present locally.
- Foundry v1.7.1 (`anvil`, and `forge` for the `cross-protocol` seed) on `PATH`. Install it with `foundryup --install v1.7.1`.
- `jq`, `curl`, `lsof`, `python3`.
- The pinned upstream checkouts:

```sh
scripts/sync-refs
```

```sh
scripts/sync-refs --check
```

1. Create the run. It claims three free ports in 56100-56999 and prints `RUN=<absolute path>`. Every later command line starts with that assignment as its own statement, `RUN='<absolute path>';`, because shell state does not carry between commands.

   ```sh
   .agents/skills/verify-bigname/bin/verify-bigname init
   ```

2. Start this run's empty PostgreSQL. Ready when it prints `postgres ready`.

   ```sh
   .agents/skills/verify-bigname/bin/verify-bigname db-up "$RUN"
   ```

3. Build once per source change:

   ```sh
   cargo build --locked -p phase-runner --bin phase-runner
   ```

   ```sh
   cargo build --locked -p bigname-api --bin bigname-api
   ```

   ```sh
   cargo test --manifest-path tests/e2e/Cargo.toml --locked --no-run
   ```

4. Seed. Take the label and scenario from the seed table in `features/README.md`. The scenario creates a database from the schema-migration template, runs `phase-runner init-schema` on it (`docs/development.md` "Bootstrap"), indexes the scenario's chain, and keeps the database and the chain. It also builds a phase runner for the scenario's local [deployment profile](../../../docs/glossary.md#deployment-profile), so it is a build step too. For seed `ensv2-normal`:

   ```sh
   .agents/skills/verify-bigname/bin/verify-bigname exec "$RUN" --keep-chain ensv2-normal -- scripts/test-db -- cargo test --manifest-path tests/e2e/Cargo.toml --locked scenarios::ens_v2_lifecycle::reserved_labels_foreign_registrar_and_token_sale -- --exact --nocapture > "$RUN/evidence/seed-ensv2-normal.log" 2>&1
   ```

   Other seeds change the label after `--keep-chain`, the scenario path and the log name `seed-<label>.log`. Several seeds may run at the same time in one run, each in its own command. The seed succeeded when its log has `test result: ok. 1 passed` and at least one `BIGNAME_E2E_KEEP_DB set; keeping` line. On failure, read the log, run Cleanup, and report.

5. List the kept databases with phase state, lineage and kept chains:

   ```sh
   .agents/skills/verify-bigname/bin/verify-bigname kept "$RUN" seed-ensv2-normal
   ```

   The seed table says which entry each feature uses.

6. Start the API on the chosen database. Ready when it prints `API ready`: `/healthz` answered 200 and the log has the `API booted` line.

   ```sh
   .agents/skills/verify-bigname/bin/verify-bigname api-up "$RUN" <database from kept>
   ```

   - Add `--anvil <chain>` once per chain for verified reads, for example `--anvil ethereum-mainnet --anvil base-mainnet`. It uses the chain kept by the seed that made the database, so run `kept` for that seed first.
   - To switch database or options, run `api-down "$RUN"`, then `api-up` again.

7. For the provider mode only, initialize an empty schema with `bare-up "$RUN"` and follow `features/real-chain.md`.

Isolation:

- Each run owns its container `<run id>-pg`, its three ports, its run directory, its `TMPDIR` (`$RUN/tmp`) and the chains listed in `$RUN/anvils.txt`. A second run in parallel gets its own, from any work tree: port claims live in `~/.local/state/verify-bigname/ports` (or under `$XDG_STATE_HOME`).
- `exec` gives the command a minimal environment: `PATH`, `HOME`, user, locale and terminal settings, `DOCKER_HOST`, `DOCKER_CONTEXT`, `CARGO_HOME`, `CARGO_TARGET_DIR`, `CARGO_BUILD_JOBS`, `RUSTUP_HOME`, `RUSTUP_TOOLCHAIN` and `RUST_BACKTRACE`, plus the run's own settings. Nothing else from the caller reaches the seed.
- Avoid the shared ports: 5432 (compose PostgreSQL), 55432 (`bigname-test-postgres`), 3000 and 9464 (API defaults), 3001 (smoke edge).
- Never run `scripts/test-db` outside `exec "$RUN"`. Without it, the script starts or reuses the shared `bigname-test-postgres`.
- Two runs in one work tree share `target/` and `tests/e2e/target/`. Cargo serializes their builds.
- Never drive an API, database or chain this run did not start.

## Doctor

Run first, and whenever anything looks wrong. It changes nothing.

```sh
.agents/skills/verify-bigname/bin/verify-bigname doctor "$RUN"
```

It must report:

- `OK postgres`: the container is running, carries this run's label, and publishes the run's port.
- `OK API`: the recorded pid is alive and owns the run's API port.
- No `FAIL API binary was rebuilt after api-up` and no `FAIL API binary is older than`. Otherwise rebuild, `api-down`, `api-up`.
- No `FAIL database ... was seeded before ... changed` and no `FAIL no seed start recorded`. Otherwise seed again and serve the new database.
- Doctor compares source times under `apps`, `crates`, `migrations`, `manifests` and `tests/e2e/src` with the API binary's build time recorded at `api-up` and the seed's start time recorded by `exec --keep-chain` or `bare-up`.
- `healthz HTTP 200` with `api_status` `ready` and `database_reachable` true.

A `WARN head` line means the work tree moved since `init`. Rebuild and seed again before claiming anything about the new commit.

## Drive

- One GET per step:

  ```sh
  .agents/skills/verify-bigname/bin/verify-bigname get "$RUN" <feature>/<step> '<path and query>' [curl arguments]
  ```

- One POST per step:

  ```sh
  .agents/skills/verify-bigname/bin/verify-bigname post "$RUN" <feature>/<step> '<path>' '<JSON body>'
  ```

- Both print the status and up to 4,000 characters of the body. They save the exchange under `$RUN/evidence/http/<feature>/<step>.*`.
- Read fields from the saved body with `jq`, for example `jq '.data.owner' "$RUN/evidence/http/name-detail/sale.body"`.
- Pass headers as curl arguments, for example `-H 'If-None-Match: *'`.
- Use the paths, names and addresses in the feature file. They come from the seed scenarios.
- To read stored phase state again, run `kept`. It reads the database without writing.

## Evidence

Everything stays under `$RUN` (`.agents/state/verify-bigname/runs/<run id>/`, ignored by git):

- `evidence/tools.txt`: commit, its tree id, dirty-path count, toolchain, Anvil version, PostgreSQL image.
- `evidence/dirty-start.txt`, `evidence/dirty-end.txt`: `git status --porcelain` at `init` and at `down`.
- `evidence/digests-start.txt`, `evidence/digests-end.txt`: each feature's covered-code digest from `scripts/check-verify-map --digests` at `init` and at `down`.
- `evidence/stack.txt`: when each seed started and when the API started, with the binary's build time.
- `evidence/seed-<label>.log`: the scenario's output, including the kept database names.
- `evidence/kept-<label>.txt`: phase rows, raw log and normalized event counts, and lineage per kept database.
- `evidence/api-<database>.log`: the API's log. The helper writes it with the provider addresses and every non-loopback URL replaced by `<redacted-url>`.
- `evidence/http/<feature>/<step>.request`, `.headers`, `.body`: URL, database, chain provider mode, status and time, then headers, then body. POSTs add `.sent.json`.
- `evidence/compare/<label>.*`: both bodies, their field lists, and the field diff.
- `tmp/bigname-e2e-proof-*-ops-normal-run-*.log`: the phase runner's output for seeds that run the supervised runner.
- `anvils.txt`: pid, port, chain id and seed label of each kept chain.
- `kept-dbs.txt`: each kept database with its seed label.

Proof standards:

- Only the steps in the feature file prove a feature: HTTP exchanges with the API this run started, and for runner features the `kept` state the step names. The seed test passing proves the seed, not the feature.
- Record the action and the result: request, status, the fields the feature names, and the database the API read.
- Check side effects where the feature names one: the phase state and counts from `kept`, before and after.
- Do not change flags, tolerances or seed data to make a step pass. Report the step as failed with the command, the status and the body.
- Report a step that could not run with the command and the unmet precondition. Never report it as proven through another step.

## Cleanup

Run after every run, failed ones included:

```sh
.agents/skills/verify-bigname/bin/verify-bigname down "$RUN"
```

It stops the run's API and every chain in `$RUN/anvils.txt`, each by its recorded pid and only while that pid still runs the recorded program from the recorded start time. A pid that is gone or runs something else counts as stopped. It then removes the run's container, which holds the kept databases, and releases the run's ports. It never stops anything by name. It lists, without stopping them, other processes still using `$RUN/tmp`. It prints the evidence files it kept. Check that `$RUN/evidence` still lists them.

## Helpers

`.agents/skills/verify-bigname/bin/verify-bigname`:

| Command | What it does |
| --- | --- |
| `init` | Create the run directory, claim three ports, record tools, print `RUN=` |
| `info "$RUN"` | Print the run's container name and ports |
| `db-up "$RUN"` | Start the run's PostgreSQL 16 container (JIT off, 300 connections, data on tmpfs) and wait for TCP connections |
| `exec "$RUN" [--keep-chain <seed label>] -- <command>` | Run the command in the work tree root with the minimal environment above, `BIGNAME_TEST_DATABASE_URL` on the run's server, `BIGNAME_E2E_KEEP_DB=1` and `TMPDIR=$RUN/tmp/`. `--keep-chain` records the seed's start time, puts `bin/anvil-keep` first on `PATH` as `anvil` and records each chain under the seed label |
| `kept "$RUN" <seed label>` | List the databases the seed kept, with phase rows, counts, lineage and kept chains |
| `bare-up "$RUN"` | Create database `verify_bare` and run `phase-runner init-schema` on it |
| `api-up "$RUN" <database> [--anvil <chain>]... [--provider-env]` | Record the binary's build time, start `target/debug/bigname-api serve` on the database with only `PATH`, `HOME`, `RUST_LOG`, the RPC chain check and the chain providers in its environment, wait until ready |
| `api-down "$RUN"` | Stop the run's API with SIGINT, by pid |
| `get "$RUN" <label> <path> [curl arguments]` | Send one GET and save the exchange |
| `post "$RUN" <label> <path> <JSON>` | Send one POST and save the exchange |
| `compare "$RUN" <label> <path> [public path]` | Send the GET locally and to `https://api.bigname.sh`, save both, list fields only one side has |
| `doctor "$RUN"` | The read-only check above |
| `db-stop "$RUN"` | Stop the run's PostgreSQL container, for the database-down step |
| `down "$RUN"` | Cleanup |

`bin/anvil-keep` is not called directly. It starts the real `anvil` in its own session, records its pid, port, chain id, seed label and start time in `$RUN/anvils.txt`, and waits on it, so the scenario's kill ends the wrapper and leaves the chain.

Labels for `get`, `post` and `compare` are `<name>` or `<feature>/<step>`, from letters, digits, `-` and `_`. Seed labels have no `/`.
