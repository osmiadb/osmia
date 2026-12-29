---
name: run-milestone
description: >-
  Coordinate worker agents to execute the task issues of an OsmiaDB milestone
  wave by wave using work-task, using Orca orchestration when available, audit
  each pull request adversarially, and verify milestone completion. Use when
  running or supervising milestone tasks across workers.
argument-hint: "<milestone number>"
---

# Run a Milestone

Drive the open issues of a milestone from foundation to green CI and completion verification on `main` without writing feature diffs inline when workers can run them.

## 1. Load the queue and pick the dispatch backend

* **One milestone at a time in roadmap order:** Even when a coupled group of milestones was planned upfront with open GitHub milestones and task issues, execute one milestone's DAG wave by wave in roadmap prerequisite order. Gate and complete the prerequisite milestone on `main` before starting the next milestone, unless [/docs/roadmap.ja.md](/docs/roadmap.ja.md) explicitly allows them to run in parallel.
* Read the open issues of the GitHub milestone (`gh issue list --milestone "Milestone <n>: <name>" --state open --json number,title,labels,body`), review any newly opened `deferred` or `accepted` issues for this milestone ([/CONTRIBUTING.md](/CONTRIBUTING.md#at-the-start-of-a-milestone)), and build the wave DAG from each issue's `Depends on` and `Touched paths`.
* Fix any open `regression` issue before dispatching feature work ([/CONTRIBUTING.md](/CONTRIBUTING.md#problem-issues)).
* **Choose the worker backend once:**
  * **Orca `orchestration` available** (the `orchestration` skill is present or `ORCA_CLI_COMMAND` is set): load and follow the `orchestration` skill first (`skills get orchestration`, plus `references/coordinator-loop.md` and `references/parallel-start.md` as needed). Give each parallel writer `--worktree new-child --name <short-name>`, pass briefs via `--spec-file`, never create git worktrees by hand, never poll, and end your turn after starting a wave so Orca wakes you reactively.
  * **Otherwise:** use the harness's subagent tool with isolated git worktrees branched off `main`.

## 2. Sequence waves by dependencies and conflict boundaries

* **Foundation wave first:** Run blocking foundation tasks (such as Task 1's shared types, interfaces, and `defs/`) before fanning out slices that build on them. Do not start downstream tasks until the foundation lands on `main`.
* **Serialize only across hard conflict boundaries:** Within a wave, run up to 4 ready tasks in parallel. Overlapping `Touched paths` or minor adjacent-file edits do not block a task; workers resolve light text conflicts by rebasing on `origin/main`. Serialize tasks, or let one land on `main` before starting the other, only when they would both make a major file split or package move, or edit one core state machine, `proto` or keyspace numbers, or a shared public contract.
* **Branch from `main`:** Every worker branches directly from current `main` unless its `Depends on` explicitly requires an unmerged branch.

## 3. Brief each worker with `work-task`

Open every worker spec with:

```md
Read .agents/skills/work-task/SKILL.md before anything else.
```

Include in each self-contained brief:

* The milestone goal in one sentence and the assigned issue (`#<number>: <title>`).
* Whether the worker stops at an open ready-for-review PR (default) or at a verified branch, and that the coordinator never merges unverified code.
* Any extra constraint from earlier waves (such as the current `main` SHA).
* That the coordinator audits the PR with [`review-code`](/.agents/skills/review-code/SKILL.md), and that a `REDESIGN_BOUNDARY` verdict stops the task until its `Design` changes.

## 4. Handle escalations without permitting workarounds

* When a worker stops because `Design` conflicts with the codebase or because two failed fixes refuted a premise in `Design`, **never instruct the worker to add a special case or workaround**.
* Inspect the touched code yourself, redesign the affected `Design` (and update any downstream `task` issues, including in planned later milestones, that share the assumption) from first principles, and dispatch a fresh worker or send the revised design.
* **Replace superseded pre-release internals cleanly:** OsmiaDB is pre-release ([/docs/roadmap.ja.md](/docs/roadmap.ja.md#途中の版の規則)). Aside from `buf breaking` `WIRE` rules on `proto/internal`, internal KV encodings, Go structs or interfaces, and storage helpers carry no backwards-compatibility obligation. When redesigning `Design` or answering structural questions, replace superseded internals cleanly instead of layering compatibility shims onto earlier milestones' shapes.
* **Check architecture and adjacent coupled milestones:** Check [/docs/design/architecture.ja.md](/docs/design/architecture.ja.md) (including `参考` reference sections) and adjacent coupled milestones in [/docs/roadmap.ja.md](/docs/roadmap.ja.md) during escalation redesigns. Keep distinct domain concepts separate so implementation decisions do not bake in shortcuts that the next milestone immediately invalidates, while still keeping dead or untested future code out of `main`.
* Answer reversible implementation questions yourself using [/docs/principles.ja.md](/docs/principles.ja.md). Escalate to the maintainer only for genuine `spec` blockers ([/AGENTS.md](/AGENTS.md#rules-for-the-specification)) or permissions outside your grant (such as merging when the maintainer gates merges).

## 5. Audit every worker PR adversarially before merge

Never trust a worker's summary alone. Before approving or merging any worker PR:

* **Run [`review-code`](/.agents/skills/review-code/SKILL.md) with fresh context** (a reviewer that did not write the diff), and act on its verdict:
  * `APPROVE`: continue with the checks below.
  * `FIX_IN_PR`: send the findings back to the worker. The worker fixes them inside the same package and type boundary.
  * `REDESIGN_BOUNDARY`: do not merge, and do not ask for a workaround. Halt the tasks that depend on this one. Revise the package and type boundary in the task's `Design` (and in each downstream `task` issue that shares it) as in Step 4, then send the revised design to the worker or dispatch a fresh one.

* Read `git diff` against `main` and check CI status at the exact PR head SHA.
* **Check the gates mechanically:** Confirm that the PR reports `archcheck`, `detcheck`, `testcheck`, and `msgcheck` on both builds, the seed corpus and a short run of each new `Fuzz` target, and `BGFREE` and `SHORTRUN-FIXED` where [`work-task`](/.agents/skills/work-task/SKILL.md) asks for them. Send back a PR that weakens a `tools/archcheck` layer, prohibition, or `suites.go` allowlist entry (such as `test/harness/check`) beyond what `Design` allows, a `//detcheck:allow` outside `internal/storage` (excluding `statemachine`) or `internal/background`, or a `//detcheck:allow` or `//testcheck:allow` whose reason does not hold.
* **Prove or drop findings:** Block or send back a PR only for (a) a defect proven by a failing command or test at its head, (b) a broken specification promise, (c) a missing falsifiability check or harness scene required by the issue, or (d) a clear violation of `Design`, its scope (unrelated cleanup or a crossed conflict boundary), [/AGENTS.md](/AGENTS.md), whole-boundary cohesion in touched packages/receivers, or the architectural hygiene checks below. Ignore subjective style nitpicks and unrelated pre-existing issues outside touched boundaries. "No findings" is a valid verdict.
* **Audit architectural hygiene:** Cross-check the diff against [/docs/design/architecture.ja.md](/docs/design/architecture.ja.md) (including `参考` reference sections) and adjacent coupled milestones in [/docs/roadmap.ja.md](/docs/roadmap.ja.md). Flag PRs that bolt workarounds or compatibility shims onto superseded pre-release internals, collapse distinct domain concepts merely because their values coincide in the current milestone, or add dead, untested code for future milestones.
* **Post-rebase semantic verification right before merge:** Fetch `main` and check whether `main` advanced since the PR's base. Whenever `git rebase origin/main` advances the base commit before merge or `enqueuePullRequest`, the worker must re-verify touched package invariants against the newly merged commits (even when the rebase is text-clean) and re-run `./scripts/gate.sh` plus targeted package tests.

## 6. Gate milestone completion

* When every issue in the GitHub milestone is closed (or moved to `deferred` per [/CONTRIBUTING.md](/CONTRIBUTING.md#closing)), verify that every completion condition of the milestone in [/docs/roadmap.ja.md](/docs/roadmap.ja.md) holds, that CI passes on `main`, and that a `judge.yml` sharded completion run (`gh workflow run judge.yml --ref main -f commit=<sha>`) passes for the milestone's completion commit on `main`. Each `judge.yml` dispatch runs in its own concurrency group so subsequent merges to `main` do not cancel it.
* Report to the maintainer: each task's outcome and PR link, any redesigned tasks or `deferred` / problem issues opened along the way, and the verification result on `main`.

## What done looks like

* No two parallel tasks crossed a hard conflict boundary, and Task 1 landed on `main` before parallel fan-out.
* Design conflicts were solved by updating `Design` from first principles rather than patching workarounds into worker branches.
* Every merged PR passed adversarial diff audit and green CI on the code that landed.
* No open issue remains in the GitHub milestone, every completion condition of the milestone holds, and CI passes on `main`.
