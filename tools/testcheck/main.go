// Command testcheck checks that test code does not run something beside a
// test, or wait for it, by hand. A helper package does that for the tests,
// such as internal/journal/journaltest. Test code is every file whose name ends
// in _test.go, and every file of a package under test/. In test code,
// testcheck reports:
//
//   - a go statement and a use of sync.WaitGroup.Go or errgroup.Group.Go/TryGo,
//     because a wait that a test writes for a goroutine can decide from an old state,
//   - a select statement with two or more channel cases, because select
//     picks among the ready cases at random,
//   - a use of context.WithTimeout, context.WithDeadline, or one of their
//     forms with a cause, because a test does not wait on real time,
//   - a use of time.Sleep, time.After, time.Tick, time.NewTimer,
//     time.NewTicker, or time.AfterFunc, because real-time sleeps and timers
//     make tests slow and flaky,
//   - a call of testing.M.Run or a TestMain that does not call
//     internal/testkit/leakcheck.Run (or discards its exit code), because
//     leakcheck checks that no goroutine remains after the tests.
//
// It also reports any test binary of the repository that has no TestMain,
// because only TestMain can run the tests through internal/testkit/leakcheck.
//
// It does not report a start of a goroutine, a context time limit, or a
// time wait in the function literal that testing/synctest.Test runs. In that
// bubble, the test waits for its goroutines without a race, and on virtual time.
// It does not report them in an unexported, package-level function that is
// not a method and runs only in a bubble either: each use of the function is
// in such a function literal, is the function that testing/synctest.Test
// runs, or is in another such function.
//
// Test code moves a place that needs one of these into a helper package,
// such as internal/testkit/procrunner or internal/testkit/testworkers. Only
// the fault helpers of test/harness, a list of files in testcheck, make a
// fault at a time on purpose: there a place has a comment that begins with
// //testcheck:allow and gives the reason. The comment is on the line above
// the place, or at the end of its line. testcheck reports such a comment in
// any other file of test code, a comment that gives no reason, and a comment
// that allows nothing.
//
// It checks every package that it gets:
//
//	go run ./tools/testcheck ./...
//
// To check the files of the test-only build, set GOFLAGS=-tags=osmiatest.
// The exit code is 0 when it finds nothing, 3 when it reports a finding, and
// 1 when it cannot check the packages.
package main

import "golang.org/x/tools/go/analysis/singlechecker"

func main() { singlechecker.Main(Analyzer) }
