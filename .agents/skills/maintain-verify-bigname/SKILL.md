---
name: maintain-verify-bigname
description: Upkeep pass for the `verify-bigname` runtime check skill. Use when the user invokes `$maintain-verify-bigname` or asks to audit or maintain the verify-bigname skill or its feature map, and when a change touched a file in a feature's `Covers:` list (AGENTS.md "Runtime check freshness"). Takes an optional list of feature files. It checks the map's index, reads the chosen features from source, drives them live, writes the proven digest of each feature whose every drivable step passed, and prepares the changes to `.agents/skills/verify-bigname/` without committing them.
metadata:
  kind: command
---

# Maintain verify-bigname

Keep `.agents/skills/verify-bigname/` and its feature map true to the code.

## Scope of a pass

- Run `scripts/check-verify-map` first.
- With feature files named by the user or by the calling agent, the pass covers those.
- With none named, the pass covers the features the check reports as drifted. When it reports none and no map problem, the outcome is `clean`.
- When the user asks for a full pass, it covers every feature file.
- Steps 2 to 5 below apply to the features in scope. Step 1 always covers the whole map.

## Outcomes

End with exactly one, and name it:

- **clean**: every feature in scope has source and live coverage, and nothing needs correcting. Only `Proven digest:` lines change.
- **changed**: proven corrections to `.agents/skills/verify-bigname/` are prepared in the work tree and not committed.
- **blocked**: coverage could not finish, or a proven correction cannot be made safely. Name the step and what blocked it.

## Edit scope

- Edit only `.agents/skills/verify-bigname/`: `SKILL.md`, `features/`, `bin/`, `agents/`.
- `scripts/check-verify-map` is read, never edited, in a pass.
- Never edit product code, tests, docs under `docs/`, manifests or schema-migrations.
- Only this pass writes a `Proven digest:` line, and only in step 5.
- A behaviour the map describes that the app no longer has is one of two things:
  - A stale map: correct the map.
  - A product fault: report it to the user with the evidence. Leave the map describing the intended behaviour. Do not reword the map to match the fault.

## Pass

1. **Index check.** Read `.agents/skills/verify-bigname/features/README.md` and list the files in `features/`.
   - `scripts/check-verify-map` prints no `map problem` line. It checks the index links, the four headings, each `Proven digest:` line, that each `Covers:` path exists and is code, that each `Routes:` entry is a route heading in `docs/api-v1-routes.md`, and that every such heading is listed by a feature.
   - Every seed a feature names is in the seed table.
   - Every route in `apps/api/src/v2/router.rs` and `apps/api/src/main.rs` is named by a feature file or by "Not yet covered".
   - Each feature's `Covers:` list names the code that decides its answers: the handler, the readers it calls, the projection or lookup code behind them, and for runner features the runner and phase code. Correct a list that misses one or names a docs file or a test-only directory.
   - Each sub-feature the seeds cannot reach is in the feature's `Not driven:` list with its missing precondition.
   - Fix missing, extra, duplicate or dead entries.

2. **Source wave.** Start one fresh read-only reader per feature file in scope, all at once.
   - The reader may only read and search files. In Claude Code use the `Explore` agent. In Codex use a subagent with read and search tools only. Do not use `evidence-reader` or `verification-reviewer`.
   - Readers never start, build or drive the app, and never edit a file.
   - Give each reader the feature file's path and this task: explain how the feature works from the route handler down to the storage reader and the projection that writes its rows, from `apps/api/src/`, `crates/storage/src/`, `crates/project/src/`, `crates/lookup/src/` and `docs/api-v1-routes.md`; compare that with the feature file and its `Covers:` list; cite every claim by path and line.
   - Each reader returns four parts, in this order:
     1. Feature summary: what the routes do, in two to five sentences.
     2. Source entry points: handler, query, reader and projection functions, each with path and line, and any of their files missing from `Covers:`.
     3. Likely drift: each statement in the feature file the source contradicts, with the citation, or `none`.
     4. One live recipe: the smallest set of `get` or `post` steps that proves the feature, using the feature file's seed.

3. **Reconcile.**
   - Check that every feature file in scope has a returned summary. Rerun a reader that returned none.
   - Check each cited drift and each missing covered file against the cited lines. Do not recheck statements no reader flagged.
   - Merge the recipes by seed, so each seed is launched once.
   - List routes, query parameters and response fields added since the map last changed: `git log --since=<date of the map's last commit> -- apps/api/src docs/api-v1-routes.md`. Count one as missing from the map only with a concrete source path.

4. **Live pass.** Follow `verify-bigname`'s Launch, Doctor, Drive, Evidence and Cleanup sections exactly. Start from a work tree with no uncommitted change outside `.agents/skills/verify-bigname/`. Drive every step of every feature in scope, except the sub-features in its `Not driven:` list. Throughout:
   - Run Doctor before the first drive, after every API restart, and after any failed step.
   - Check after every Cleanup that the evidence is still at `$RUN/evidence`.
   - Run Cleanup after every failed attempt. Leave nothing running after the last drive.
   - A Doctor failure caused by the skill's own text or helpers is a stale map. Correct it within edit scope, restart only what the correction affects, and retry once. A second failure is `blocked`.
   - A step the seeds cannot reach goes into the feature's `Not driven:` list with the missing precondition and the command tried. It is never counted as passed.
   - Drive every helper correction live again before it counts as proven.

5. **Record the proof.** Write a feature's `Proven digest:` line only when all of these hold:
   - Every step of the feature outside its `Not driven:` list was driven in this run and passed.
   - The run's `evidence/dirty-start.txt` and `evidence/dirty-end.txt` list no path outside `.agents/skills/verify-bigname/`.
   - The feature's line in the run's `evidence/digests-start.txt` equals its line in `evidence/digests-end.txt`.
   - The work tree here has no uncommitted change outside `.agents/skills/verify-bigname/`, and `git rev-parse 'HEAD^{tree}'` here equals the run's `git_tree` (`evidence/tools.txt`). This holds for a run on a copy of this tree on another machine too.

   Then set the line to the digest `scripts/check-verify-map --digests <feature file>` prints here. When step 1 or step 3 changed the feature's `Covers:` list, that printed digest is the one to write. Otherwise it equals the run's `digests-end.txt` line; if it does not, write nothing and report the mismatch.

   Leave every other feature's line as it is, and report why. Run `scripts/check-verify-map` again: each feature you recorded is proven, or partly proven when it has a `Not driven:` list.

6. **Triage.** Sort every finding:
   - Wrong or missing description of what a user sees: correct the feature file.
   - Working behaviour the helpers cannot drive: correct `bin/` and show the new invocation in `SKILL.md`. Keep every helper executable.
   - Broken product behaviour: record it for the user with the request, status and body. Do not change the map for it.

7. **Prepare and stop.**
   - `changed`: re-read every changed file, run `git --no-optional-locks status` and `git diff -- .agents/skills/verify-bigname`, and stop. Commits, pushes and pull requests wait for the user's word.
   - `clean` or `blocked`: change nothing but the `Proven digest:` lines, and report.

## Report

- The outcome.
- The features in scope and how they were chosen.
- Each feature as proven, partly proven (with its `Not driven:` items) or not recorded, with the reason.
- Each correction made, with the file.
- Each product fault, with its evidence path.
- Keep run notes in `$RUN` under `.agents/state/`. Never commit them.
