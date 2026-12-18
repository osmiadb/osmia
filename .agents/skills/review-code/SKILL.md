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

Judge what one diff adds to the code. Return one verdict with proven findings. Do not edit the code in this skill.

## 1. Fence the scope to the diff

* Read the diff against its base (`gh pr diff <n>`, or `git diff origin/main...<branch>`), and the task issue that the PR closes (`Design`, `Touched paths`, `Closing condition`).
* **Fresh context:** Read the code before the PR body or the worker's summary. Form your own view first, then compare it with the claims of the PR.
* **Only new debt:** Judge only what the diff adds or makes worse. Debt that `main` already has outside the diff is never a finding, as in [`run-milestone`](/.agents/skills/run-milestone/SKILL.md#5-audit-every-worker-pr-adversarially-before-merge). File a separate problem issue only when that debt is a defect ([/CONTRIBUTING.md](/CONTRIBUTING.md#problem-issues)).

## 2. Read the whole context of each touched item

A hunk hides what it breaks. For each item that the diff touches:

* **Whole declarations:** Read the whole struct or interface and all its methods, not only the changed lines. Count the fields that the diff adds and check who writes each one.
* **Package invariants:** Read the package documentation (`doc.go` or the package comment) of each touched package. Check that the diff keeps each written invariant. Check that a new invariant of the diff is written there ([/AGENTS.md](/AGENTS.md#rules-for-the-specification)).
* **Boundaries:** Compare the `MayUse` and `MayTestUse` entries of `tools/archcheck` for each touched component with `main`. Check each new edge against `Design`.
* **Symmetric siblings:** For each changed path, find its siblings and check that they changed in the same way. Examples are batch and interactive transactions, gRPC and HTTP, encode and decode, open and close, apply and replay or checkpoint, and the success path and the failure path.

## 3. Check the diff against the three principles

The principles and their reasons are in [/AGENTS.md](/AGENTS.md#rules-for-code). Each row below is a trigger in the diff, not in old code.

| Principle | Trigger in the diff |
| --- | --- |
| Make a wrong state fail to compile | A raw `uint64` or `string` for a new ID, position, or unit. A sentinel (`-1`, `0`, `""`, nil) that means "absent". A struct with a mode field, or booleans kept in sync, where a sealed set of types fits. A sticky error field (`r.err`, `tx.err`). A capability found with a type assertion (`x.(interface{ ... })`). |
| One owning package per piece of state | New state, a mutex, a background loop, a lifecycle, or a key codec added to a hub package: `internal/node`, `internal/adjudicator`, `internal/server`, the root of `internal/queryprocessor`, or the root of `test/harness/check`. A new `MayUse` edge that `Design` does not allow. A new package, file, or type that only passes calls on and hides no state. A new invariant with no package documentation. |
| Compiler and small local tools | A new analyzer that follows data across packages. A new comment that silences a check (`//detcheck:allow`, `//testcheck:allow`, `//nolint`) where a change of the code passes the check. Any new `//msgcheck:allow`: a name or a text for an error or a log line is a `dberr.Ident` or a `dberr.Msg`. A new `IdentName` method, or a new entry of the list of `dberr.Named` types in `tools/msgcheck`, without an audit of every place that makes a value of the type. A runtime check where a type or an exhaustive `switch` fits. |

Also apply the audit rules of [`run-milestone`](/.agents/skills/run-milestone/SKILL.md#5-audit-every-worker-pr-adversarially-before-merge): a proven defect, a broken promise, a missing falsifiability check, and a breach of `Design` or [/AGENTS.md](/AGENTS.md).

## 4. Decide the verdict

* **Prove each finding:** Tie it to a line that the diff adds or changes (`file:line`) and to the rule that it breaks. Drop a finding that you cannot tie to such a line. Drop style preferences.
* **`APPROVE`:** No finding remains.
* **`FIX_IN_PR`:** Every finding has a fix inside the package and type boundary of `Design`. Examples are a distinct type in place of a raw `uint64`, an `error` return in place of a sticky field, the missing change of a sibling path, the deletion of a pass-through, a missing test, or a missing package invariant.
* **`REDESIGN_BOUNDARY`:** A finding needs a package or type boundary that `Design` does not give. The diff adds state to a hub package, widens `MayUse` beyond `Design`, or adds a primitive or sentinel whose fix crosses packages. It also applies when `Design` itself forces the finding. Name the state, its current owner, the proposed owner (a domain package or `<parent>/internal/<subpkg>`), and the `MayUse` edges that the proposed owner needs. Do not suggest a workaround inside the PR.

## Output

```text
VERDICT: APPROVE | FIX_IN_PR | REDESIGN_BOUNDARY
FINDINGS:
- <file:line> [<principle or rule>] <what the diff adds> -> <the fix>
BOUNDARY: <state> in <current owner> -> <proposed owner>; MayUse: <edges>   (REDESIGN_BOUNDARY only)
```

## What done looks like

* The verdict rests only on lines that the diff adds or changes, each finding names its line and its rule, and no finding is about old debt on `main`.
* Each touched declaration, package invariant, `MayUse` set, and sibling path was read in full, not only in the hunk.
* A `REDESIGN_BOUNDARY` verdict names the proposed owner and its `MayUse` edges, so that the coordinator can revise `Design`.
