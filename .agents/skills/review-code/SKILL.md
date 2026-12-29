---
name: review-code
description: >-
  Audit the diff of one OsmiaDB pull request or branch with fresh context
  against the three principles of AGENTS.md (compile-time types, one owning
  package per piece of state, compiler-first enforcement), the task's Design,
  and the package invariants, and return one verdict: APPROVE, FIX_IN_PR, or
  REDESIGN_BOUNDARY. Use when auditing a worker PR before merge or checking
  your own diff before opening a PR.
argument-hint: "<PR number or branch>"
---

# Review Code

Judge what the diff changes and the cohesion of every touched package boundary and receiver type. Return one verdict with proven findings. Do not edit code here.

## 1. Read the diff and inspect touched boundaries

* Read `gh pr diff <n>` (or `git diff origin/main...<branch>`) and the linked task issue (`Design`, `Touched paths`, `Closing condition`) **before** reading the PR body or summary.
* Report debt added, worsened, or left compounding inside any touched package boundary or receiver type. File separate issues for unrelated pre-existing defects outside the touched boundaries ([run-milestone](../run-milestone/SKILL.md#5-audit-every-worker-pr-adversarially-before-merge), [CONTRIBUTING.md](../../../CONTRIBUTING.md#problem-issues)).

## 2. Two-phase single-pass audit

* **Phase A (mechanical probes):** Run `gofmt -l` on touched files, `go vet -printf -printf.funcs=github.com/osmiadb/osmia/internal/dberr.Sprintf` on touched packages, `-gcflags=-m` on hot paths, non-test reference counts for newly added symbols, and a diff grep for `panic(`. When changing `tools/` together with types or structure, also run a real-binary or `-overlay` probe proving the check triggers.
* **Phase B (behavior, boundaries, and full context):** Walk `diff -u` line by line. Read touched declarations, package docs, receiver-type cohesion, and `tools/archcheck` layer, prohibition, and `suites.go` diffs in full. Grep symmetric siblings (batch/interactive, gRPC/HTTP, encode/decode, open/close, apply/replay, success/failure) for missed updates. Flag any inverted or weakened assertion in existing tests as a red flag, and confirm every new guard has a falsifiable test. If the branch rebased onto a newer `origin/main`, verify touched package invariants against the newly merged commits (text-clean rebases can still violate sibling lock or boundary invariants) and confirm `./scripts/gate.sh` and targeted package tests ran post-rebase.

## 3. Check the three principles

Triggers below apply to lines the diff adds or changes and to boundary cohesion in touched packages and receiver types ([AGENTS.md](../../../AGENTS.md#rules-for-code)):

| Principle | Trigger in the diff or touched boundary |
| --- | --- |
| Compile-time types | Raw `uint64`/`string` for an ID, position, or unit. Sentinel (`-1`, `0`, `""`, nil) for absent. Mode field or synced booleans instead of sealed types. Sticky error field. Type assertion `x.(interface{ ... })`. |
| One owning package | New state, mutex, loop, lifecycle, key codec, `sync.Once*`, `atomic.*`, mutable map, or unexported interface wrapper in a hub package (`internal/node`, `internal/adjudicator`, `internal/server`, root of `internal/queryprocessor`, root of `test/harness/check`). Violation of layer order, horizontal engine isolation, `<parent>/internal` -> `<parent>`, named boundary prohibitions, or suite allowlists. Pass-through wrapper. Undocumented new invariant. |
| Compiler and local tools | Cross-package dataflow analyzer (other than `tools/detcheck`'s `go/analysis.Fact` determinism propagation). Suppression comment (`//detcheck:allow` outside `internal/storage` excluding `statemachine` and `internal/background`, or avoidable `//detcheck:allow`, `//testcheck:allow`, `//nolint`). Any new `//msgcheck:allow`. Unaudited `IdentName` or `dberr.Named` entry. Runtime check replacing a type or exhaustive `switch`. |

Also enforce [run-milestone](../run-milestone/SKILL.md#5-audit-every-worker-pr-adversarially-before-merge) rules: proven defects, broken promises, missing falsifiability, and breaches of `Design` or [AGENTS.md](../../../AGENTS.md).

## 4. Decide the verdict

* Tie every finding to `file:line` in the diff, its broken rule, and a 1–2 line `How found:` note. Drop speculative items and style preferences.
* `APPROVE`: zero findings remain.
* `FIX_IN_PR`: fixable inside `Design`'s package and type boundaries (missing sibling, weak/missing test, wrong type, pass-through, missing invariant doc).
* `REDESIGN_BOUNDARY`: requires a new owner, layer change, or boundary exception outside `Design`, or `Design` forces the finding. Name the state, current owner, proposed owner, and required boundary changes.

## Output

```text
VERDICT: APPROVE | FIX_IN_PR | REDESIGN_BOUNDARY
FINDINGS:
- <file:line> [<principle or rule>] <what the diff adds> -> <the fix>
  How found: <1-2 lines: probe or diff trace that proved it>
BOUNDARY: <state> in <current owner> -> <proposed owner>; Boundary: <layer or prohibition change>   (REDESIGN_BOUNDARY only)
```

## What done looks like

* Every finding cites a file/line, rule, and `How found:`, with zero unrelated noise outside touched boundaries.
* Phase A probes ran, Phase B checked full declarations, whole-boundary cohesion, invariants, boundary rules, siblings, post-rebase semantic verification, existing test assertions, and falsifiability.
