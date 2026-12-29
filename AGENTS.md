# Guidelines for agents

## Documents

* `docs/README.md` is the map of all documents. Start there.
* The documents in `docs/` hold the specification. [`docs/README.md`](docs/README.md#the-specification) says what the specification is, and which parts of the documents are not part of it.
* Some lists live in definition files under `defs/` and `proto/`. For these lists, the definition files are the specification. The documents in `docs/` link to them instead of copying them. A definition file is neither a document nor code. Code is generated from it. The [roadmap](docs/roadmap.ja.md#定義ファイルを正本にする一覧) names the lists and gives the rules.

## Rules for the specification

* Write each fact in one place only. In other places, link to it. Do not copy it.
* Make decisions that agree with the design principles. `docs/README.md` links to them. If a decision does not agree with a principle, write the reason next to the decision.
* Write a promise only when a user or an operator needs it to use the DB. Do not write how the code keeps the promise. The package documentation of the code holds that.
* When a user is likely to depend on a behavior that is not a promise, do one of these. Hide the behavior. Make it a promise. Or write in the specification that it is not a promise.
* A change to the specification needs approval from a maintainer.
* The specification does not define every behavior. Decide a behavior that it does not define in the code, and follow the design principles. Test that decision in the package tests, not in the conformance tests. Note a non-obvious decision in the pull request description. Do not create an issue for it.
* Report a gap in the specification only when a user or an operator cannot use a feature without the missing statement. Examples of what is not a gap are which error wins when a request breaks two rules, and how the code keeps an existing guarantee. Report a contradiction between two promises. Do not fix either without approval.
* When the code does not do what a sentence of a document says, check these points in order.
  1. Read the whole section, and find the promise that the sentence states or serves.
  2. Does a milestone that is not complete build that promise? The [roadmap](docs/roadmap.ja.md) says which milestone builds each section. If so, the sentence describes planned work. Change nothing.
  3. Does the code break that promise? If so, report it. Do not change the code or the specification to make them agree without approval.
  4. If the code keeps the promise, or the sentence serves no promise, the sentence only describes a behavior. The code is right. Remove the sentence in the same pull request, and say so in its description. Do not write the new behavior in its place. Do not create an issue.
* A conformance test checks the promises of the specification, and nothing else. The [roadmap](docs/roadmap.ja.md#適合テスト) gives its rules.
* Do not keep a list in both the documents and the code. Use a definition file only when code outside Go (such as an SDK in another language) or an exhaustive code generator needs it. Keep new Go-only internal lists in Go packages, and check their rules in the package tests. Add items to a definition file in the milestone that implements them, not ahead of time for later milestones. When a part of an item does not fit in the definition file, keep that rule in the body of the document.
* A change to a definition file is a change to the specification.

## Issues and milestones

* Follow the rules for GitHub milestones and issues in [CONTRIBUTING.md](CONTRIBUTING.md).
* To design a milestone and split it into task issues, follow [`plan-milestone`](.agents/skills/plan-milestone/SKILL.md).
* To coordinate workers across the task issues of a milestone, follow [`run-milestone`](.agents/skills/run-milestone/SKILL.md).
* To implement a task issue, follow [`work-task`](.agents/skills/work-task/SKILL.md). When the design in a task issue does not fit the code cleanly, stop and report why instead of adding a workaround.
* To review the diff of a pull request, follow [`review-code`](.agents/skills/review-code/SKILL.md). It judges what the diff changes and the cohesion of every touched package boundary and receiver type.

## Rules for code

These rules apply to code, comments, tests, names, and messages in the code. They do not apply to commit messages, issues, and pull requests.

* Write about what the code does now. Do not write about the state of the project, because that state changes and the text becomes wrong.
* Do not mention milestones or the roadmap. Do not write "not yet", "for now", "later", or "until X is done". If a feature is not implemented, say what is not implemented, not when it will be.
* Do not refer to sections, headings, or files of the specification in the code. They move and change names. Write the reason in the code itself, or leave it out.

The three principles below shape the code. Each one gives its reason.

1. Make a wrong state fail to compile.
   * Give each kind of ID, position, and unit its own Go type. Do not pass a raw `uint64` or `string` for it.
   * Write a value of several shapes as a sealed set of types. Do not use one struct with fields that hold only in some modes.
   * Keep a missing value, a borrowed object, and a failed I/O apart. Do not code them as a zero value, a nil pointer, or a sentinel.
   * Write a value that may be missing as `opt.Val[T]` of `internal/opt`. This holds in four places: a struct field, a parameter, an element of a collection, and a result beside an `error`, as `(opt.Val[T], error)`. A lookup that cannot fail returns `(T, bool)`. `T` is never a pointer, a map, or an interface.
   * A call that can fail returns an `error`. Do not keep a sticky error in a field. Do not find a capability with a type assertion.
   * Why: the compiler checks every caller on every build. A test finds a wrong value only on the paths that it runs.
2. Give each piece of state one owning package.
   * Put new state, a mutex, a background loop, a lifecycle, or a key codec in the package of its domain. When one parent alone uses it, put it in `<parent>/internal/<name>`.
   * Do not add such state to a hub package, such as `internal/node` or `internal/adjudicator`. A hub package connects other packages.
   * Respect the layer order, horizontal engine isolation, and named boundary prohibitions enforced by `tools/archcheck`.
   * Do not add a package or a type that only passes calls on and hides no state.
   * Write the invariants of a package in its package documentation.
   * Why: behind a narrow boundary, a reader checks an invariant in one package. In a hub, many places change the state, so no one place can check it. A pass-through adds a name to learn and hides nothing.
3. Enforce rules with the compiler and small local tools.
   * Prefer a type, an exhaustive `switch`, or a generated list to a check that runs later.
   * When a rule needs a tool, keep the tool small. It reads one package at a time via `go/ast` and `go/types`.
   * Do not write a large analyzer that follows data across packages. `tools/detcheck`'s `go/analysis.Fact` determinism propagation is the sole cross-package exception; all other custom checks operate per-package.
   * Change the code so that a check passes. Do not add a comment that silences a check, unless a rule in this file allows that comment.
   * Why: the compiler is fast and gives no false reports. A large analyzer is slow, gives false reports, and needs its own care. Comments that silence a check grow until the check means nothing.

The rules below are for tests. They keep the result of a test the same from run to run.

* Test code starts no goroutine, has no `select` with two or more channel cases, and gives no context a time limit. Test code is the files `*_test.go` and the packages under `test/`. A helper package does these things for the tests. `tools/testcheck` checks this rule.
* A goroutine and a time limit are allowed in a bubble of `testing/synctest`. Another place that needs one of the three moves into a helper package, such as `internal/testkit/procrunner` or `internal/testkit/testworkers`.
* `//testcheck:allow` and the reason on the line above stand only in the fault helpers of `test/harness` that `tools/testcheck` names. No `*_test.go` file and no file of `test/conformance` has it.
* A test that runs its parts on several goroutines uses `internal/testkit/testworkers`.
* Each test package has a `TestMain` that runs its tests through `internal/testkit/leakcheck`. The test binary fails when a goroutine remains after the tests. `tools/testcheck` checks this rule.
* To run a Journal for a test, use `internal/journal/journaltest`. Its `RunTo` calls `Run` in the goroutine of the test, stops it from the State Machine, and decides after `Run` returns.
* A conformance test starts the server on the port 0, and waits for the line of `server_started`, which has the address. The process helper wakes the test on each line.
* The fix of a bug adds a test that fails without the fix and passes with it. The description of the pull request says that the test fails without the fix. A test that passes before the fix does not guard against the bug.
* The fix of a race adds a test that forces the order with a pipe, a hook, or a bubble. A count of runs is not a test.
* A test of code in the process waits on virtual time, in a bubble of `testing/synctest`.
* Every test passes two times in one process, and in a random order.

## Language

* Write the documents in `docs/` in the language that `docs/README.md` states.
* Write the text in a definition file in English. The same text appears in the output of the programs. For the same reason, do not refer to sections, headings, or files of the specification in a definition file.
* Write all other files in English, except Japanese versions. A Japanese version has `.ja` before the file extension, such as `README.ja.md`. Also write commit messages, issues, and pull requests in English.
* When a file has both an English version and a Japanese version, change both in the same change. Translate sentence by sentence, so that each Japanese sentence matches one English sentence.
* Use simple English. Write short sentences. Put one statement in each sentence. Use the same term for the same thing every time.

## Rules for errors and logs

The behavior of errors and logs is in `docs/design/errors-and-logs.ja.md`. The rules below are for the people and agents who write the code and the specification.

* Do not ignore a failure. Handle it, return it to the caller, or stop the process. A log line does not handle a failure.
* Test the failure paths in the same way as the success paths.
* Every `reason` has a test that causes it.
* `INTERNAL`, `internal_error`, and `bug_detected` report a defect in the DB. A test causes them with a test-only build that has a deliberate defect. Do not release that build.
* When a feature depends on something outside the DB (disk, network, object storage, clock), write what happens when that thing fails. Write it in the same specification.
* Before you add an error, check these points in order.
  1. Can an existing `reason` express it?
  2. Is it safe to send the request again? Choose one answer: the request did not run, the result is unknown, or a second run gives the same result.
  3. Does `metadata` have all the information that a program needs to branch? A program must not need to parse `message`.
  4. Can a test cause this failure? If not, do not add it.
* Write `message` in this style. Say what failed and why. Include the kind and the name of the object, the position, the limit, and the actual size. If there is only one way to fix the problem, say it. Start with a lowercase letter. Do not end with a period.
* Do not pass secrets or data values to the code that builds errors and logs. Do not rely on removing them later.
* Build a name or a text for an error or a log line with the typed values of `internal/dberr`: a `dberr.Ident` from a type that implements `dberr.Named`, and a `dberr.Msg` from `dberr.Sprintf`. Do not add a new `//msgcheck:allow` comment.
* Decide the log level by what the operator must do.

## Rules for limits

The rules below are for the people and agents who write the code and the specification. The way to choose the value of a limit is in `docs/design/limits.ja.md`.

* Every quantity that grows with the input or the data has a limit in the specification, unless an internal bound evicts or flushes state without failing a request or needing operator action. Such quantities are memory, disk, the WAL, time, depth, and counts. An internal bound belongs in the code, not in the specification.
* For each limit, the specification also gives these points.
  1. The owner of the limit: one statement, one transaction, one tenant, or the whole instance.
  2. The behavior at the limit, with the `reason` that reports it.
  3. A metric that shows how close the quantity is to the limit. The metric is in `/metrics` or in a system view.
* When you add a feature, check each quantity that the feature makes grow. If the specification has no limit for one, report it as a gap in the specification.
