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
* Read the `task` issue (`Section`, `Touched paths`, `Design`, `Verification`, `Closing condition`), linked spec sections, relevant sections of [architecture.ja.md](../../../docs/design/architecture.ja.md), and the touched packages' docs and code.
* Treat `Design` as an architectural constraint and `Touched paths` as the starting point (also update adjacent helpers, callers, tests, and wiring `Design` needs). Do not mix unrelated cleanup. Report unrelated `main` defects separately ([CONTRIBUTING.md](../../../CONTRIBUTING.md#problem-issues)).

## 2. Stop on design conflicts and attack failed premises

* **No workarounds:** If `Design` does not fit cleanly, or requires special-case branches, duplicate paths, synced booleans, unbounded state, or an $O(N)$ scan where indexed access is expected, **stop and report the exact conflict**.
* **No pre-release backwards-compatibility bias:** OsmiaDB is pre-release ([roadmap.ja.md](../../../docs/roadmap.ja.md#途中の版の規則)). Aside from `buf breaking` `WIRE` rules on `proto/internal`, replace awkward internals cleanly rather than keeping adapters, flags, or branches; escalate if replacement crosses `Design`.
* **Keep distinct concepts separate:** Write zero dead or untested future-milestone code ([AGENTS.md](../../../AGENTS.md)), and do not collapse domain concepts that the spec, [architecture.ja.md](../../../docs/design/architecture.ja.md), or coupled milestones distinguish.
* **Hard conflict boundaries:** Escalate before splitting/moving files a parallel task restructures, or editing a core state machine, `proto`/keyspace number, or shared public contract outside `Design`.
* **Anti-dumping trigger:** Stop before adding state, a mutex, a background loop, a lifecycle, or a key codec to a hub package (`internal/node`, `internal/adjudicator`, `internal/server`, root of `internal/queryprocessor`, root of `test/harness/check`), or crossing a layer, engine-isolation, named-prohibition, or `suites.go` boundary outside `Design`. Put state in its domain package or `<parent>/internal/<subpkg>`, or escalate `REDESIGN_BOUNDARY`.
* **Attack the premise after two misses:** After two failed fixes sharing an assumption, write that premise in one sentence and test it directly before a third fix.
* **Settle minor code choices yourself:** Follow [principles.ja.md](../../../docs/principles.ja.md) ([AGENTS.md](../../../AGENTS.md#rules-for-the-specification)). Escalate a `spec` gap only for missing user/operator promises, missing external limits, or contradictory promises.

## 3. Satisfy every cross-cutting axis

* **Single source of truth:** Update `defs/*.txtpb` and `proto/` first and regenerate with `go run ./tools/defgen`.
* **Transactions and OCC:** Support batch (with retry and serial fallback), interactive transactions, and `Query`. Keep read/write ranges consistent with `EXPLAIN` and leave no partial state on abort.
* **Tenants and lifecycle:** Enforce `TENANT KEY` and shared-object rules; handle concurrent `DROP`, `TRUNCATE`, and `PURGE TENANT` cleanly.
* **Bounds and resources:** Bound every growing quantity ([AGENTS.md](../../../AGENTS.md#rules-for-limits)) with exact `reason`, preserved `metadata`, and metrics.
* **Determinism and recovery:** Put new persistent state into checkpoints, state summaries, and replay checks. Keep the State Machine deterministic.
* **Errors and logs:** Follow [AGENTS.md](../../../AGENTS.md#rules-for-errors-and-logs). Pass no secrets or data values into error or log builders; test every new `reason` and `event`.
* **Sibling sweep and modern Go:** On any fix, run a sibling `git grep` across parallel paths and fix matching bugs together. Check `use-modern-go` (`list`/`explain`) before editing Go code; repo static and determinism rules win on conflict.
* **Types and boundaries:** Follow the three principles of [AGENTS.md](../../../AGENTS.md#rules-for-code):

| Case | NG | OK |
| --- | --- | --- |
| Missing value | Zero sentinel, nil `*T`, or `hasX` flag | `opt.Val[T]` in field/param/element or beside `error`; `(v, ok)` on infallible lookup |
| Borrowed object | Pointer caller can retain after free | Copy, or owner handle with explicit release |
| Failed read/write | Folded into missing or only logged | Returned `error` apart from missing |
| Multi-shape value | Struct with mode field or synced booleans | Sealed interface + exhaustive `switch` |
| Fallible mutation | Sticky error field (`r.err`, `tx.err`) | Method returns `error` |
| Optional capability | Type assertion `x.(interface{ ... })` | Interface method or narrow parameter interface |
| ID, position, unit | Raw `uint64` or `string` | Distinct named domain type |
| Error/log text | Raw `string` + `//msgcheck:allow` | `dberr.Ident` (`dberr.Named`) or `dberr.Msg` (`dberr.Sprintf`) |
| Failing check | New suppression comment | Fix the type or code |
| State/mutex/loop/codec | Field or goroutine in a hub package | Domain package or `<parent>/internal/<subpkg>` |
| Thin wrapper | Pass-through file or type | Use the owner directly |

## 4. Write falsifiable tests and vet numbers

* Check spec promises in `test/conformance` (active axes) and `test/harness` ([roadmap.ja.md](../../../docs/roadmap.ja.md#適合テスト)); never assert unspecified precedence, ordering, or `message` text there. Check code decisions and bounds in `internal/` tests following [AGENTS.md](../../../AGENTS.md#rules-for-code) (`synctest`, `testworkers`, `leakcheck`, forced race order).
* Prefer reference-model, metamorphic, and generated-input oracles. Disable each new guard, confirm a test fails, and restore it.
* For scale ([roadmap.ja.md](../../../docs/roadmap.ja.md#規模の検査)) and performance changes, verify on the release build that work ran inside the measured region, error counts are zero, and results agree with the limiter.
* Wire new invariants, faults, or scenes into `test/harness` (including `TestCompletionRun` where applicable) and run with several new seeds.

## 5. Verify and open a pull request

* Keep inline comments for non-obvious invariants only; document enduring internals in package docs under `internal/` ([AGENTS.md](../../../AGENTS.md#rules-for-code)).
* Run checks via `mise` (host-local race env vars live in gitignored `mise.local.toml`):
  * `mise run gate` (invokes `./scripts/gate.sh`: formatting, `vet -printf`, build, buf, codegen, all static checks on default and `osmiatest` builds, `go test -count=1 ./tools/...`, and dual-tag `golangci-lint`).
  * `mise run test -- -count=2 -shuffle=on <pkgs>` on affected packages, plus relevant `test/conformance` and `test/harness` suites.
  * `mise run test-race -- <pkgs>` for concurrent code, `mise run test-bgfree` when touching background work, and `mise run test-harness` when touching server, faults, scenes, or checkers.
  * For new or changed `Fuzz` functions, run seed corpus and `-fuzz '^FuzzX$' -fuzztime 30s`.
* **Post-rebase semantic verification:** Whenever `git rebase origin/main` advances the base commit before opening a PR or calling `enqueuePullRequest`, re-verify touched package invariants against the newly merged commits (even when the rebase is text-clean) and re-run `./scripts/gate.sh` plus targeted package tests.
* Answer each gate mechanically: classify any new `internal/` root, `Leaf`, or `Platform` package in `tools/archcheck` (subpackages under an existing root classify automatically) and obey layer order, horizontal engine isolation, `<parent>/internal` -> `<parent>`, named prohibitions, and `suites.go` allowlists; keep `//detcheck:allow` strictly to justified async coordination in `internal/storage` (outside `internal/storage/statemachine`) and `internal/background` (never in `internal/storage/statemachine`, `internal/format`, or other `internal/` packages); keep bubble-only helpers inside bubbles in `testcheck`; fix messages rather than `msgcheck`.
* Self-review with [review-code](../review-code/SKILL.md); fix `FIX_IN_PR` and escalate `REDESIGN_BOUNDARY`.
* Open the PR ready (`draft: false`), under 40 lines, with `## Why` (`Closes #<issue>`), `## What changed`, `## Scope`, `## Tradeoffs`, and `## Verification` (commands, measurements, and the test that fails with each new guard disabled).

## What done looks like

* Closing condition holds on `main`, diff matches `Design` without shims or dead code, conformance checks promises only, new guards are falsifiable, gates and tests pass on both builds, and the PR body stays under 40 lines.
