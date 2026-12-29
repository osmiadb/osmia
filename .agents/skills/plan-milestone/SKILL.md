---
name: plan-milestone
description: >-
  Design the internal architecture of an OsmiaDB milestone or a contiguous
  group of coupled milestones in one pass, align with the maintainer, and cut a
  dependency DAG of end-to-end task issues. Use when starting a milestone,
  planning a coupled milestone span together, or splitting planned milestone
  work into task issues. Do not implement code or dispatch workers in this
  skill.
argument-hint: "<milestone number or range>"
---

# Plan a Milestone

Design one milestone, or a contiguous group of coupled milestones whose roadmap scope and specifications are settled ([/CONTRIBUTING.md](/CONTRIBUTING.md#creating)), as one coherent whole and produce its task issues. Do not write production code or dispatch workers here; hand execution off to [/run-milestone](/.agents/skills/run-milestone/SKILL.md).

## 1. Read the scope and the current code

* Read the target milestone section(s) in [/docs/roadmap.ja.md](/docs/roadmap.ja.md) and the implicit cross-cutting scope in [/docs/roadmap.ja.md](/docs/roadmap.ja.md#milestone-の範囲).
* **Inspect adjacent coupled milestones:** Check adjacent upcoming milestones in [/docs/roadmap.ja.md](/docs/roadmap.ja.md) that share the same storage or state-machine subsystem and have settled specifications in `docs/design/`. If planning them separately would cause rework across shared storage layouts, envelopes, or state machines, recommend planning the coupled milestone span together with the maintainer ([/CONTRIBUTING.md](/CONTRIBUTING.md#creating)). Even when planning one milestone alone, read those adjacent sections so your primitives do not bake in assumptions that the next milestone immediately invalidates.
* **Read specs and definition files directly:** Read every specification section that the milestone links to, plus the relevant `defs/*.txtpb` and `proto/` files. Do not paraphrase error `reason` names, RPCs, statement classes, system-view or table-function column lists, or limits from memory.
* Review every open `deferred` issue and every open `accepted` proposal, spec, or bug issue without a GitHub milestone ([/CONTRIBUTING.md](/CONTRIBUTING.md#at-the-start-of-a-milestone)).
* **Audit touched code and its assumptions:** Read the packages in `internal/` and `test/` that the milestone touches. Understand the existing primitives before introducing any new type or state. List the implicit invariants that the existing code assumes (such as key ordering, GC or retirement watermarks, monotonic positions, and caches), and mark every assumption that the new scope invalidates.

## 2. Design from first principles in one pass

* **No pre-release backwards-compatibility bias:** OsmiaDB is pre-release ([/docs/roadmap.ja.md](/docs/roadmap.ja.md#途中の版の規則)). Internal KV encodings, Go interfaces, and storage structures carry no backwards-compatibility obligation; only `proto/internal` enforces `buf breaking` `WIRE` rules. Redesign as if this milestone's requirements (and any coupled upcoming milestones' requirements) had existed from day one. Delete or replace every broken assumption from Step 1, along with obsolete subkeys and dead internal paths, rather than preserving legacy shapes or bolting flags and `if/else` branches onto old types.
* Map every feature onto the existing primitives ([/docs/design/architecture.ja.md](/docs/design/architecture.ja.md#責務とその境界)): the four responsibilities, single-`LSN` snapshots, OCC read and write ranges, deterministic mutations, and key prefixes.
* For each non-trivial boundary or stateful component, sketch at least two candidate data shapes (types, state machines, or tables). Pick the shape where each piece of state has one owner, invalid states cannot be represented, and callers know the least.
* Choose the shared data structures, algorithms, complexity, and internal bounds across the whole milestone (or coupled milestone span) so later tasks never rewrite or work around earlier tasks. When a coupled span shares an enduring internal design across multiple milestones, propose recording it in a reference (`参考`) section of [/docs/design/architecture.ja.md](/docs/design/architecture.ja.md) or another internal design document ([/docs/README.md](/docs/README.md#the-specification)).
* When a design fork depends on an empirical fact (memory or stack size, `archcheck`, `detcheck`, or throughput), settle it with a throwaway prototype or measurement outside the branch before writing the plan. Ask the maintainer only about specification or design tradeoffs that no run can settle.
* Settle behaviors that the specification leaves open by applying [/docs/principles.ja.md](/docs/principles.ja.md) in the design. Do not open `spec` issues to remove implementation choices ([/AGENTS.md](/AGENTS.md#rules-for-the-specification)).
* Raise a `spec` blocker only when a user or an operator cannot use a feature without a missing promise, when an external limit is missing ([/AGENTS.md](/AGENTS.md#rules-for-limits)), or when two written promises contradict each other.

## 3. Shape the task DAG for clean parallel execution

* **One DAG per milestone in a coupled span:** When planning a contiguous group of coupled milestones together, cut a separate task DAG for each milestone in roadmap prerequisite order. Keep each milestone's `defs/` additions and completion conditions inside the milestone that implements them ([/AGENTS.md](/AGENTS.md#rules-for-the-specification)), so each milestone ships and gates cleanly in order.
* **Foundation first (Task 1):** Put shared types, interfaces, package boundaries, and `defs/` or `proto/` additions into Task 1. Once Task 1 lands on `main`, the compiler, `archcheck`, and `defgen` keep parallel workers on the rails.
* **Name the gates in each task:** In `Touched paths` or `Design`, name each `archcheck` rule that the task changes (a new root or foundation entry, a named boundary prohibition, or a suite allowlist entry in `tools/archcheck/suites.go` such as `test/harness/check`), and put the change of a rule that several tasks need into Task 1. In `Verification`, name the gates that the task must run beyond the ones of [`work-task`](/.agents/skills/work-task/SKILL.md): `detcheck` for changes affecting `internal/storage`, `internal/format`, or their transitive internal callees, `testcheck` for a new helper of a bubble, `msgcheck` for a new message, each new `Fuzz` target, `BGFREE` for background work, and `SHORTRUN-FIXED` for a change of the server, a fault, a scene, or a checker. [`work-task`](/.agents/skills/work-task/SKILL.md) defines `BGFREE` and `SHORTRUN-FIXED`.
* **Type and boundary checklist:** Check each task against the three principles of [/AGENTS.md](/AGENTS.md#rules-for-code) and answer the three mandatory structural Design questions before you write its `Design`:
  1. **Hub impact:** What changes in any hub package (`internal/node`, `internal/adjudicator`, `internal/server`, the root of `internal/queryprocessor`, or the root of `test/harness/check`) when this concept is added? Never place domain state, a mutex, a background loop, a lifecycle, or a key codec in a hub package; a hub package only connects other packages.
  2. **State and format ownership:** Which single package owns each piece of state, mutex, background loop, lifecycle, key codec, and record format? The owner is the package of its domain, or `<parent>/internal/<subpkg>` when one parent alone uses it.
  3. **Cost scaling and proof:** What does the runtime, memory, or I/O cost scale with, and which deterministic two-size work-counting test proves that scaling bound?
  * State the package's layer, owning root (or `Leaf`/`Platform` tier), and confirm it crosses no horizontal engine edge or named boundary prohibition in `tools/archcheck`.
  * Name the distinct Go types of new IDs, positions, and units, the sealed sets of types for values of several shapes, and the mutations that return an `error`.
  * Reject a one-file package or type that only passes calls on and hides no state. Let the caller use the owner directly.
* **Architectural replacements in three stages:** When the milestone replaces an internal layer or rewires responsibilities, split it into (a) building and crash-testing the new component in isolation, (b) migrating all callers and deleting the legacy internal API in one change with zero behavior change while earlier milestone checks keep passing, and (c) adding new rules on top. Never mix structural rewiring with behavior changes in one task.
* **Vertical slices for features:** Follow [/CONTRIBUTING.md](/CONTRIBUTING.md#task-issues). Split large sections by feature scope, never by horizontal layer. Each slice carries its own entry points, OCC ranges, tenant and `DROP` / `TRUNCATE` / `PURGE TENANT` rules, bounds, checkpoints, errors and metrics, and oracle tests.
* **Oracles with or before features:** Place invariant checkers, reference models, and harness scene checks before or inside the slices they verify, not in a single cleanup task at the end of the milestone.
* **Guard conflict boundaries, not every file:** Name the expected touched packages and files for every task as a starting point for the worker, not as an exhaustive allowlist. Do not try to make parallel tasks disjoint file by file; light text conflicts are resolved by rebasing on `origin/main`. Serialize tasks, or order them with `Depends on`, only across hard conflict boundaries: major file splits or package moves, and concurrent edits to one core state machine, `proto` or keyspace numbers, or a shared public contract. When several slices would edit one shared switch or registry, restructure that registry in Task 1 so each slice adds its own file or table entry.
* **Branch off `main`:** Have independent tasks branch directly from `main` after Task 1 merges. Stack a task on another task's branch only when it directly imports uncommitted types from that task.

## 4. Align with the maintainer

Before presenting the blueprint, verify every error `reason`, gRPC code, statement class and allowed RPC, system-view or table-function column list, and limit directly against `defs/*.txtpb`, `proto/`, and the linked `docs/design/*.ja.md` tables.

Before creating GitHub issues or writing production code, present a concise blueprint and wait for approval:

1. **Scope and coupled milestones:** Whether the plan covers one milestone or a contiguous coupled span (and why), and whether any shared internal design should be recorded in a reference (`参考`) section.
2. **Existing assumptions and data shapes:** Every existing invariant in touched code that the new scope invalidates, how the milestone maps onto the four responsibilities, the candidate shapes compared, what state is added, and what obsolete subkeys or old paths are removed.
3. **Algorithms, bounds, and prototypes:** Complexity targets, internal eviction or flush bounds, any empirical prototype results, and non-obvious behaviors settled under the design principles.
4. **Spec blockers:** Any genuine `spec` issue that needs a decision before work starts (usually none).
5. **Task DAG and conflict boundaries:** Each proposed task (grouped by milestone when planning a span) with its dependencies, expected touched paths, parallelizable groups, the conflict boundaries that serialize tasks, and one-sentence closing condition.

## 5. Create the GitHub milestone and task issues

* Follow [/CONTRIBUTING.md](/CONTRIBUTING.md) to create each planned GitHub milestone, pull in matching `deferred` issues, and create each `task` issue with the template below.
* State concrete types, invariants, complexity targets, verified `defs/` names, and edge cases in `Design`. Do not write line-by-line pseudocode that rots when signatures shift.
* Stop once the GitHub milestone(s) and their `task` issues exist, and return the issue list and DAG. Execution runs separately through [`run-milestone`](/.agents/skills/run-milestone/SKILL.md).

## Task issue template

```md
### Section

[<section title>](<link to docs/...>)

### Depends on

#<foundation or prerequisite issue>, or None (branches from `main`).

### Touched paths

- `<package or file path>`

### Design

- **Primitives and data shape:** Answer questions 1 and 2 of the [Type and boundary checklist](#3-shape-the-task-dag-for-clean-parallel-execution). Name which packages, types, state machines or tables, key prefixes, and OCC read/write ranges this slice uses, and what parallel paths or special cases it must not introduce.
- **Algorithm and bounds:** Answer question 3 of the [Type and boundary checklist](#3-shape-the-task-dag-for-clean-parallel-execution). State data structures, complexity, and how growing memory or disk state stays bounded.
- **Cross-cutting rules:** How batch retries, interactive transactions, aborts, `TENANT KEY` vs shared objects, concurrent `DROP` / `TRUNCATE` / `PURGE TENANT`, checkpoints, `defs/`, and error `metadata` behave in this slice, including choices settled under the design principles.

### Verification

- Conformance tests across active axes (gRPC/HTTP, `--in-memory`/disk, batch/interactive), including boundary values and failure paths.
- Reference-model, metamorphic, or harness checks, plus forced-order tests for concurrent races.
- Package tests in `internal/` for code-decided details and internal bounds.

### Closing condition

<One verifiable sentence naming the promises, the boundary and concurrency cases, the bounds, and the tests that check them.>
```

## What done looks like

* Every item in each planned milestone's "作るもの" list and its implicit cross-cutting scope belongs to a task in the DAG.
* Broken assumptions in existing touched code are deleted or replaced cleanly, and adjacent coupled milestones were checked so primitives do not force immediate rework.
* Every error `reason`, RPC, statement class, system-view or table-function column list, and limit in the plan was verified directly against `defs/*.txtpb`, `proto/`, and `docs/design/*.ja.md`.
* Parallel tasks cross no hard conflict boundary and branch off `main` after Task 1 lands.
* No `spec` issue asks the maintainer to make an implementation choice, and empirical questions were settled by running code.
* Every `task` issue gives a worker enough architectural context to implement the slice cleanly without inventing workarounds.
