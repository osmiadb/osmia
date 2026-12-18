---
name: work-task
description: >-
  Implement one OsmiaDB task issue end-to-end following its architectural
  design, cross-cutting guarantees, falsifiable tests, and milestone gating. Use
  when implementing a task issue or executing a task slice from a milestone
  plan.
argument-hint: "<issue number or task brief>"
---

# Work a Task

Deliver one end-to-end slice cleanly on top of OsmiaDB's shared primitives.

## 1. Read the brief and fence the scope

* Work in an isolated branch or worktree off `main`, unless `Depends on` requires an unmerged parent branch.
* Read the `task` issue (`Section`, `Touched paths`, `Design`, `Verification`, `Closing condition`), the specification sections it links to, the relevant sections of [/docs/design/architecture.ja.md](/docs/design/architecture.ja.md) (including `参考` reference sections), and the code and package documentation of the touched packages.
* Treat `Design` as an architectural constraint. Treat `Touched paths` as the expected starting point, not a file allowlist: also change the adjacent helpers, callers, tests, and wiring that `Design` needs, without asking. Do not mix unrelated cleanup or out-of-scope refactors into the diff. If you find an unrelated defect that `main` already has, report it separately ([/CONTRIBUTING.md](/CONTRIBUTING.md#problem-issues)) instead of widening the task.

## 2. Stop on design conflicts and attack failed premises

* **No workarounds:** If `Design` does not fit the existing code cleanly, or if passing tests would require a special-case branch, a duplicate code path, synced booleans instead of a clean state shape, an unbounded structure, or an $O(N)$ scan where `Design` expects indexed or ordered access, **stop and report the exact conflict** (to your coordinator when dispatched, otherwise to the user).
* **No pre-release backwards-compatibility bias:** OsmiaDB is pre-release until Milestone 38 ([/docs/roadmap.ja.md](/docs/roadmap.ja.md#途中の版の規則)). Aside from `buf breaking` `WIRE` rules on `proto/internal`, internal KV encodings, Go structs or interfaces, and storage helpers carry no backwards-compatibility obligation. Do not preserve awkward earlier-milestone internals with adapters, flags, or `if/else` branches. Replace them cleanly within the task's scope; if a clean replacement reaches beyond `Design` or crosses a conflict boundary below, stop and escalate to the coordinator instead of working around them.
* **Keep distinct concepts separate (without dead future code):** Write zero dead or untested code for future milestones ([/AGENTS.md](/AGENTS.md)). At the same time, do not collapse domain concepts that the settled specification, [/docs/design/architecture.ja.md](/docs/design/architecture.ja.md), or adjacent coupled milestones already distinguish (for example, conflating `emitted_at` and `visible_at`, or tying physical segment liveness to a logical visibility index) merely because their values coincide in the current milestone.
* **Stop at hard conflict boundaries:** Stop and escalate before you split or move files or packages that a parallel task is restructuring, or before you edit a core state machine, a `proto` or keyspace number, or a shared public contract that `Design` does not assign to this task. Resolve light text conflicts with other PRs by rebasing on `origin/main`.
* **Anti-dumping trigger:** Stop before you add state, a mutex, a background loop, a lifecycle, or a key codec to a hub package (`internal/node`, `internal/adjudicator`, `internal/server`, the root of `internal/queryprocessor`, or the root of `test/harness/check`), and before you widen the `MayUse` of a component beyond `Design`. Put the state in the package of its domain, or in `<parent>/internal/<subpkg>` with a narrow `MayUse`, when `Design` allows that owner. Otherwise escalate `REDESIGN_BOUNDARY` to the coordinator with the proposed owner and its `MayUse` edges. Never add the state to the hub as a workaround.
* **Attack the premise after two misses:** When two fixes that share an assumption fail the same test, race check, or static gate, do not write a third fix yet. Write down in one sentence the premise both fixes assumed, and test that premise directly first. If a premise in `Design` is false, stop and report the evidence.
* **Settle minor code choices yourself:** When neither the specification nor `Design` settles a minor reversible detail, decide it in the code following [/docs/principles.ja.md](/docs/principles.ja.md) ([/AGENTS.md](/AGENTS.md#rules-for-the-specification)). Never block on a human question or open a `spec` issue unless a valid user or operator cannot use the feature without a missing promise, an external limit is missing, or two written promises contradict each other.

## 3. Satisfy every cross-cutting axis

Check each axis that applies to this slice:

* **Single source of truth:** Add or update `defs/*.txtpb` and `proto/` entries first, and regenerate derived code with `go run ./tools/defgen`. Never maintain a second list by hand.
* **Transactions and OCC:** Support batch transactions (including server retry and serial fallback), interactive transactions, and `Query`. Keep read and write ranges consistent with `EXPLAIN` and conflict rules. Leave no partial state on abort.
* **Tenants and lifecycle:** Enforce `TENANT KEY` and shared-object rules. Handle concurrent `DROP`, `TRUNCATE`, and `PURGE TENANT` so concurrent statements conflict cleanly and leave no orphaned entries.
* **Bounds and resources:** Bound every growing in-memory or on-disk quantity ([/AGENTS.md](/AGENTS.md#rules-for-limits)). Enforce specification limits at the exact boundary with the right `reason`, preserved `metadata` (wrap errors without dropping metadata), and metrics.
* **Determinism and recovery:** Put any new persistent state into checkpoints, state summaries, and replay checks. Keep the State Machine deterministic.
* **Errors and logs:** Follow [/AGENTS.md](/AGENTS.md#rules-for-errors-and-logs). Pass no secrets or data values into error or log builders, and test every new `reason` and `event`.
* **Types and boundaries:** Follow the three principles of [/AGENTS.md](/AGENTS.md#rules-for-code). Decide each case of the table below by its OK column.

| Case | NG | OK |
| --- | --- | --- |
| A value that may be missing | A zero value, `-1`, `""`, a nil `*T`, or a `hasX` flag beside `x` that means "missing" | `opt.Val[T]` in a field, a parameter, an element, or beside an `error`; `(v, ok)` from a lookup that cannot fail |
| An object that another package owns | A pointer that the caller can keep after the owner frees the object | A copy, or a handle of the owning package with an explicit release |
| A failed read or write | Folded into "missing", or only logged | An `error` returned to the caller, apart from "missing" |
| A value of several shapes | One struct with a `kind` field, fields that hold only in some modes, or booleans kept in sync | A sealed interface with one type per shape, and an exhaustive `switch` |
| A mutation that can fail | A sticky error field (`r.err`, `tx.err`) that a later call checks | Each mutating method returns `error` |
| An optional capability | A type assertion `x.(interface{ ... })` | The method in the interface, or a separate narrow interface as a parameter |
| An ID, position, or unit | A raw `uint64` or `string` passed between packages | A distinct named type per domain, converted in one place |
| A name or a text in an error or a log line | A raw `string` with a `//msgcheck:allow` comment | A `dberr.Ident` from a `dberr.Named` type, or a `dberr.Msg` from `dberr.Sprintf` |
| A check that fails | A new comment that silences the check | A change of the type or the code, so that the check passes |
| New state, mutex, loop, or codec | A field or goroutine in a hub package | The package of its domain, or `<parent>/internal/<subpkg>` with a narrow `MayUse` |
| A thin wrapper | A new file or type that only passes calls on | The caller uses the owner directly |

## 4. Write falsifiable tests and vet numbers

* **Keep promises and code choices separate:**
  * Check specification promises in `test/conformance` (across active axes: gRPC/HTTP, `--in-memory`/disk, batch/interactive) and `test/harness` ([/docs/roadmap.ja.md](/docs/roadmap.ja.md#適合テスト)). Never assert unspecified error precedence, unspecified ordering, or `message` text there.
  * Check code-decided details and internal bounds in package tests under `internal/`, following every test rule in [/AGENTS.md](/AGENTS.md#rules-for-code) (`synctest`, `testworkers`, `leakcheck`, and hooks or pipes that force race order).
* **Use strong oracles:** Prefer reference-model, metamorphic, and generated-input checks over a few hand-written happy-path cases.
* **Prove sensitivity:** Temporarily disable each new conflict check, invariant check, or bound you added, confirm that a test fails, and restore it. When a check passes too easily, suspect the test setup before trusting the result.
* **Vet every measurement:** For scale checks ([/docs/roadmap.ja.md](/docs/roadmap.ja.md#規模の検査)) and performance changes, verify on the release build that the work actually ran inside the measured region, error counts are zero, and the result agrees with the resource limiter.
* **Extend the verification harness:** When the slice adds a new invariant, fault, or scene from [/docs/roadmap.ja.md](/docs/roadmap.ja.md), wire it into `test/harness` (including `TestCompletionRun` where applicable) in the same change. Before the push, run the changed load with several new seeds, and sort each finding into a defect of the product or a defect of the checker.

## 5. Settle documentation, verify, and open a pull request

* **Comments and package docs:** Write no inline comment that merely restates the code. Keep inline comments only for non-obvious invariants or external constraints that the code cannot express. Put enduring explanations of how the current code keeps its promises into package documentation under `internal/`, obeying [/AGENTS.md](/AGENTS.md#rules-for-code).
* **Run every gate on both builds before opening the PR:**
  * `go run ./tools/doccheck && go run ./tools/doccheck -sql`
  * `go run ./tools/archcheck`
  * `go run ./tools/detcheck ./internal/... ./cmd/...` (default and `GOFLAGS=-tags=osmiatest`)
  * `go run ./tools/testcheck ./...` (default and `GOFLAGS=-tags=osmiatest`)
  * `go run ./tools/msgcheck ./...` (default and `GOFLAGS=-tags=osmiatest`)
  * `go test -count=2 -shuffle=on` on affected packages, plus the relevant `test/conformance` and `test/harness` suites.
  * `go test -count=1 ./tools/...` (default and `-tags osmiatest`) when the change touches `tools/`, `defs/`, or the documents.
* **Answer each gate mechanically, never with a workaround:**
  * `archcheck`: Give a new package under `internal/format`, `internal/queryprocessor/types`, or `internal/storage/kv/internal` a component of its own. Add a new import between components to `MayUse`, and a new import of a test file to `MayUse` or `MayTestUse`, only when `Design` allows the edge. Add a new import of `test/harness/check` to its list; the test of the list fails on a missing or stale entry.
  * `detcheck`: Give each goroutine, and each `select` with two or more channel cases, of a test helper (`internal/testkit`, a `*test` package) a `//detcheck:allow` with the reason. Draw randomness in a helper from a `rand.Rand` that the seed of the test makes.
  * `testcheck`: A function of a test runs in a bubble only when every use of it does. Remove each `//testcheck:allow` that `testcheck` reports as stale.
  * `msgcheck`: Fix the message, not the check.
  * **Fuzz targets:** Run each new or changed `Fuzz` function with its seed corpus (`go test -run '^FuzzX$'`) and with `-fuzz '^FuzzX$' -fuzztime 30s`. CI repeats the seed corpus of each added `Fuzz` function.
  * **`BGFREE`:** When the change touches background work, run the tests in the free mode of the executor on the packages whose test binary links `internal/testkit/backgroundtest`, and on no other package, whose binary rejects the flag: `go test -race -count=1 -tags osmiatest <packages> -args -background-free`. List the packages with `go list -tags osmiatest -test -f '{{if not .ForTest}}{{.ImportPath}} {{join .Deps " "}}{{end}}' ./... | awk '$1 ~ /\.test$/ && / github.com\/osmiadb\/osmia\/internal\/testkit\/backgroundtest( |$)/ {sub(/\.test$/, "", $1); print $1}'`.
  * **`SHORTRUN-FIXED`:** When the change touches the server, a fault, a scene, or a checker of `test/harness`, run all fixed seeds and the audit of the scenes: `go test -tags osmiatest -timeout 60m -count=1 -run '^TestShortRun$' ./test/harness -args -processes`.
* **Review your own diff:** Run [`review-code`](/.agents/skills/review-code/SKILL.md) on the branch before you open the PR. Fix each `FIX_IN_PR` finding. Escalate a `REDESIGN_BOUNDARY` finding to the coordinator instead of opening the PR.
* **Open the PR ready for review (`draft: false`), under 40 lines**, using these `##` headings in order (drop empty ones):
  * `## Why`: start with the goal and `Closes #<issue>`.
  * `## What changed`: concise summary of the change.
  * `## Scope`: touched packages or explicit exclusions when helpful.
  * `## Tradeoffs`: non-obvious code decisions made under the design principles, and rejected alternatives a reviewer would ask about.
  * `## Verification`: commands run, measured numbers with run counts and limiters if applicable, and the exact test that fails when the new guard is disabled. Put long logs or tables in a PR comment.

## What done looks like

* The closing condition of the `task` issue holds on `main`.
* The diff stays within the scope of `Design` (adjacent edits allowed, no unrelated cleanup), avoids compatibility shims, collapsed domain concepts, dead future code, and redundant inline comments, and explains current internals in package documentation.
* Conformance tests check only promises, package tests check code decisions, measurements verified real work with zero errors, and disabling the new guards makes tests fail.
* Every static check and test passes on both builds, and the PR body is a crisp under-40-line briefing.
