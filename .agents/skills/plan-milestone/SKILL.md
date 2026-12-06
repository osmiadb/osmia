---
name: plan-milestone
description: >-
  Design the internal architecture of an OsmiaDB milestone in one pass, align
  with the maintainer, and cut a dependency DAG of end-to-end task issues. Use
  when starting a milestone or splitting planned milestone work into task
  issues. Do not implement code or dispatch workers in this skill.
argument-hint: "<milestone number>"
---

# Plan a Milestone

Design the milestone as one coherent whole and produce its task issues. Do not write production code or dispatch workers here; hand execution off to [/run-milestone](/.agents/skills/run-milestone/SKILL.md).

## 1. Read the scope and the current code

* Read the milestone section in [/docs/roadmap.ja.md](/docs/roadmap.ja.md) and the implicit cross-cutting scope in [/docs/roadmap.ja.md](/docs/roadmap.ja.md#milestone-の範囲).
* Read every specification section that the milestone links to.
* Review every open `deferred` issue and every open `accepted` proposal, spec, or bug issue without a GitHub milestone ([/CONTRIBUTING.md](/CONTRIBUTING.md#at-the-start-of-a-milestone)).
* Read the packages in `internal/` and `test/` that the milestone touches. Understand the existing primitives before introducing any new type or state.

## 2. Design from first principles in one pass

* Redesign as if this milestone's requirements had existed from day one. Subtract dead code and obsolete internal paths first or in the same wave rather than bolting flags or `if/else` branches onto old types.
* Map every feature onto the existing primitives ([/docs/design/architecture.ja.md](/docs/design/architecture.ja.md#責務とその境界)): the four responsibilities, single-`LSN` snapshots, OCC read and write ranges, deterministic mutations, and key prefixes.
* For each non-trivial boundary or stateful component, sketch at least two candidate data shapes (types, state machines, or tables). Pick the shape where each piece of state has one owner, invalid states cannot be represented, and callers know the least.
* Choose the shared data structures, algorithms, complexity, and internal bounds across the whole milestone so later tasks never rewrite or work around earlier tasks.
* When a design fork depends on an empirical fact (memory or stack size, `archcheck`, `detcheck`, or throughput), settle it with a throwaway prototype or measurement outside the branch before writing the plan. Ask the maintainer only about specification or design tradeoffs that no run can settle.
* Settle behaviors that the specification leaves open by applying [/docs/principles.ja.md](/docs/principles.ja.md) in the design. Do not open `spec` issues to remove implementation choices ([/AGENTS.md](/AGENTS.md#rules-for-the-specification)).
* Raise a `spec` blocker only when a user or an operator cannot use a feature without a missing promise, when an external limit is missing ([/AGENTS.md](/AGENTS.md#rules-for-limits)), or when two written promises contradict each other.

## 3. Shape the task DAG for clean parallel execution

* **Foundation first (Task 1):** Put shared types, interfaces, package boundaries, and `defs/` or `proto/` additions into Task 1. Once Task 1 lands on `main`, the compiler, `archcheck`, and `defgen` keep parallel workers on the rails.
* **Architectural replacements in three stages:** When the milestone replaces an internal layer or rewires responsibilities, split it into (a) building and crash-testing the new component in isolation, (b) migrating all callers and deleting the legacy internal API in one change with zero behavior change while earlier milestone checks keep passing, and (c) adding new rules on top. Never mix structural rewiring with behavior changes in one task.
* **Vertical slices for features:** Follow [/CONTRIBUTING.md](/CONTRIBUTING.md#task-issues). Split large sections by feature scope, never by horizontal layer. Each slice carries its own entry points, OCC ranges, tenant and `DROP` / `TRUNCATE` / `PURGE TENANT` rules, bounds, checkpoints, errors and metrics, and oracle tests.
* **Oracles with or before features:** Place invariant checkers, reference models, and harness scene checks before or inside the slices they verify, not in a single cleanup task at the end of the milestone.
* **Disjoint write sets for parallel tasks:** Name the touched packages and files for every task. Run two tasks in parallel only when their write sets do not collide. When several slices would edit one shared switch or registry, restructure that registry in Task 1 so each slice adds its own file or table entry, or serialize the colliding tasks.
* **Branch off `main`:** Have independent tasks branch directly from `main` after Task 1 merges. Stack a task on another task's branch only when it directly imports uncommitted types from that task.

## 4. Align with the maintainer

Before creating GitHub issues or writing production code, present a concise blueprint and wait for approval:

1. **Primitives and data shapes:** How the milestone maps onto the four responsibilities, the candidate shapes compared, what state is added, and what old paths are removed.
2. **Algorithms, bounds, and prototypes:** Complexity targets, internal eviction or flush bounds, any empirical prototype results, and non-obvious behaviors settled under the design principles.
3. **Spec blockers:** Any genuine `spec` issue that needs a decision before work starts (usually none).
4. **Task DAG and write sets:** Each proposed task with its dependencies, touched paths, parallelizable groups, and one-sentence closing condition.

## 5. Create the GitHub milestone and task issues

* Follow [/CONTRIBUTING.md](/CONTRIBUTING.md) to create the GitHub milestone, pull in matching `deferred` issues, and create each `task` issue with the template below.
* State concrete types, invariants, complexity targets, and edge cases in `Design`. Do not write line-by-line pseudocode that rots when signatures shift.
* Stop once the GitHub milestone and its `task` issues exist, and return the issue list and DAG. Execution runs separately through [`run-milestone`](/.agents/skills/run-milestone/SKILL.md).

## Task issue template

```md
### Section

[<section title>](<link to docs/...>)

### Depends on

#<foundation or prerequisite issue>, or None (branches from `main`).

### Touched paths

- `<package or file path>`

### Design

- **Primitives and data shape:** Which packages, types, state machines or tables, key prefixes, and OCC read/write ranges this slice uses, and what parallel paths or special cases it must not introduce.
- **Algorithm and bounds:** Data structures, complexity, and how growing memory or disk state stays bounded.
- **Cross-cutting rules:** How batch retries, interactive transactions, aborts, `TENANT KEY` vs shared objects, concurrent `DROP` / `TRUNCATE` / `PURGE TENANT`, checkpoints, `defs/`, and error `metadata` behave in this slice, including choices settled under the design principles.

### Verification

- Conformance tests across active axes (gRPC/HTTP, `--in-memory`/disk, batch/interactive), including boundary values and failure paths.
- Reference-model, metamorphic, or harness checks, plus forced-order tests for concurrent races.
- Package tests in `internal/` for code-decided details and internal bounds.

### Closing condition

<One verifiable sentence naming the promises, the boundary and concurrency cases, the bounds, and the tests that gate them on `main`.>
```

## What done looks like

* Every item in the milestone's "作るもの" list and its implicit cross-cutting scope belongs to a task in the DAG.
* Parallel tasks have disjoint write sets and branch off `main` after Task 1 lands.
* No `spec` issue asks the maintainer to make an implementation choice, and empirical questions were settled by running code.
* Every `task` issue gives a worker enough architectural context to implement the slice cleanly without inventing workarounds.
