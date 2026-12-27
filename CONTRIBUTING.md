# Contributing

English | [日本語](CONTRIBUTING.ja.md)

This file gives the rules for GitHub milestones and issues. The rules for the specification and the code are in [AGENTS.md](AGENTS.md).

In this file, "milestone" means a milestone of the [roadmap](docs/roadmap.ja.md). "GitHub milestone" means the GitHub feature.

## Building and checking a local copy

This section does not change the code-contribution policy in [README.md](README.md#contributing).

Prerequisites:

* A Go version matching the `toolchain` line in [`go.mod`](go.mod).
* [`mise`](https://mise.jdx.dev/) to install the pinned linter version and run repository tasks.
* A C compiler when running tests with `-race`.

```sh
git clone https://github.com/osmiadb/osmia.git
cd osmia
mise trust
mise install
go build ./cmd/osmia
mise run gate
mise run test -- -tags osmiatest ./internal/cli
```

To run the conformance test suite, run `mise run test -- -tags osmiatest -count=1 -timeout 20m ./test/conformance`. See [`.github/workflows/ci.yml`](.github/workflows/ci.yml) for the full pull-request check suite.

## GitHub milestones

### Role

* A GitHub milestone only groups issues and pull requests.
* The roadmap defines the scope, the order, and the completion conditions of each milestone. Do not write them in a GitHub milestone.
* The completion conditions in the roadmap and CI on `main` decide whether a milestone is complete. The progress bar of a GitHub milestone does not decide it.

### Creating

* Create one GitHub milestone for each milestone.
* Create it when the milestone starts. When a contiguous group of coupled milestones has settled roadmap scope and specifications, you may create their GitHub milestones together if one design avoids rework across them. Do not create a GitHub milestone for a later milestone whose roadmap scope or specification is not settled.
* Name it `Milestone <n>: <name>`. `<name>` is the English translation of the name in the roadmap.
* In the description, put only a link to the section of the milestone in the roadmap.
* Do not set a due date.

### Closing

* Close a GitHub milestone after every completion condition of the milestone holds and CI passes on `main`.
* Do not close it while it has open issues. Resolve each open issue, or make it a deferred issue.
* Do not open a closed GitHub milestone again. When a completion condition of a closed milestone stops passing, create a regression issue.

## Issues

There are seven kinds of issues. Each kind has one label.

| Kind | Use | GitHub milestone | Label |
| --- | --- | --- | --- |
| Task | Planned work in a milestone | Its milestone | `task` |
| Spec | A contradiction or a gap in the specification | The current milestone | `spec` |
| Bug | Code that does not agree with the specification | The current milestone | `bug` |
| Regression | A completion condition of an earlier milestone stops passing | The milestone of that condition | `regression` |
| Proposal | A proposed change to the specification, the code, the rules, or the tooling | None | `proposal` |
| Deferred | Work that belongs to a later milestone that is not yet planned | None | `deferred` |
| Discussion | A question or feedback on the design | None | `discussion` |

Spec, bug, and regression issues are problem issues. A problem issue is a problem that you find during work.

### All issues

* Close each issue by one fact that anyone can check. Write that fact in one sentence in the issue. This sentence is the closing condition. A discussion issue is the only exception.
* Do not copy text from the specification. Link to it.
* Track each fact in one issue only. If two issues track the same fact, close one of them and link to the other.
* Give each issue the label of its kind.
* Give each task issue and each problem issue one GitHub milestone. Do not give a GitHub milestone to a proposal, deferred, or discussion issue.

### Decision labels

Spec, bug, and proposal issues need a maintainer's decision before anyone changes the specification, the code, the rules, or the tooling. Two labels show the state of that decision.

| Label | Meaning |
| --- | --- |
| `needs-decision` | The issue waits for the decision of a maintainer. |
| `accepted` | A maintainer accepts the issue for work. |

* Give each new spec, bug, or proposal issue the `needs-decision` label.
* If a maintainer has already agreed on the issue before it is created, give it the `accepted` label instead of `needs-decision`, and write the agreed direction in the issue.
* When a maintainer accepts an issue, remove the `needs-decision` label and add the `accepted` label. If an agreed direction exists, write it in the issue.
* When a maintainer accepts an issue for a later milestone that is not yet planned, make it a deferred issue instead. Remove `needs-decision` and do not add `accepted`.
* When a maintainer rejects an issue, close it.
* Do not start work on a spec, bug, or proposal issue unless it has the `accepted` label. If it has neither `needs-decision` nor `accepted`, treat it as waiting for a decision.
* An `accepted` issue means a maintainer agrees that someone may work on it and open a pull request. The pull request still needs review before it is merged.

### Task issues

* The unit of a task issue is one end-to-end slice of the "作るもの" list of the milestone, or one shared foundation of types and definition files that later slices build on.
* Split a large section by feature scope, not by horizontal layer.
* Make each task issue small enough to close with one to a few pull requests.
* In the issue, link to the specification, state the implementation design and the verification plan when they are not trivial, and write the closing condition.
* State the closing condition by the promises, the boundary and concurrency cases, and the tests that check them, not only that the feature runs.
* When the task closes, keep any enduring explanation of how the code works in the package documentation, not in the specification.
* Create task issues only for a milestone that has a GitHub milestone. Give each task issue the GitHub milestone of its milestone.

### Problem issues

Create one problem issue for each problem that you find during work. The [table of the kinds](#issues) gives its label and its GitHub milestone.

* For a contradiction, a gap, or a disagreement, only report it in the issue. Follow the rules in [Decision labels](#decision-labels) before you change the code or the specification.
* The rules for the specification in [AGENTS.md](AGENTS.md) say which contradictions, gaps, and disagreements to report. Do not create an issue for the other ones.
* Fix a regression before other work in the current milestone. The completion conditions of earlier milestones must keep passing.
* When a job of CI fails and you want to run it again without a change, first create a bug issue with a link to the failed run. A job that fails and then passes without a change shows a defect, in the code or in a test.
* Do not make CI run a failed test or a failed job again by itself.

### Proposal issues

Use a proposal issue for a concrete change that is neither a problem in the current specification or code nor planned work in a milestone. Examples are a new feature, a design change, a change to the repository rules, or a change to CI or tooling.

* Follow the rules in [Decision labels](#decision-labels).
* Do not give a proposal issue a GitHub milestone.
* When a maintainer accepts a proposal that does not belong to a later milestone, keep it as a proposal issue with the `accepted` label and close it with the pull request that makes the change.

### Deferred issues

* When you find work that belongs to a later milestone that is not yet planned, create a deferred issue. Give it the `deferred` label. Do not give it a GitHub milestone.
* In the issue, write the precondition of the work. The precondition is a link to the section of the specification that must be built first.
* Do not write a milestone number in the issue. The number can change, and the precondition does not.
* If you cannot name the precondition, create a spec issue for a gap in the specification instead.

### Discussion issues

* Anyone can create a discussion issue for a question or feedback that is not yet a concrete proposal.
* A discussion issue does not need a closing condition.
* A maintainer turns a discussion issue into an issue of another kind, or closes it.

### At the start of a milestone

* When you start a milestone, or when you plan a contiguous group of coupled milestones together, review every open deferred issue.
* If the precondition of a deferred issue is in the scope of one of those milestones, take the issue into that milestone. Remove the `deferred` label. Give it the label of its new kind and that GitHub milestone. If the new kind is `spec` or `bug`, also add the `accepted` label.
* When the precondition of a deferred issue spans several milestones, take it into the last of them to start. A milestone that starts earlier leaves it as it is.
* Leave the other deferred issues as they are.
* Review every open `accepted` proposal, spec, and bug issue without a GitHub milestone. Take it into one of those milestones, convert it to a deferred issue if it belongs to a later milestone that is not yet planned, or close it if its closing condition already holds.
* Before you close the GitHub milestone of [Milestone 46](docs/roadmap.ja.md#milestone-46全体の検証), close or take in every deferred issue. No deferred issue is open after that.

### What is not an issue

* A milestone itself. The GitHub milestone is enough.
* A behavior that the specification does not define, and a sentence of a document that states no promise. The rules for the specification in [AGENTS.md](AGENTS.md) say what to do with them.
* Work that starts and ends in one pull request. The description of the pull request is enough.
