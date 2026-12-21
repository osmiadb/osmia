// Command detcheck checks that the State Machine and its internal storage and
// format dependencies do nothing whose result changes from run to run, and
// that the product starts its goroutines only in internal/background. In the
// packages of internal/storage, internal/format, and internal/adjudicator, it
// reports, directly and transitively across internal packages:
//
//   - a go statement, sync.WaitGroup.Go, or errgroup.Group.Go/TryGo,
//   - a select statement or reflect.Select, except outside
//     internal/storage/statemachine and internal/format a select of one
//     channel case and a default, which has no choice to make and does not
//     block,
//   - a range over a map, maps.DeleteFunc, maps.EqualFunc, sync.Map.Range, or
//     reflect.Value.MapRange/MapKeys/Seq/Seq2,
//   - a use of maps.Keys, maps.Values, or maps.All, except
//     slices.Sorted(maps.Keys(m)), slices.SortedFunc(maps.Keys(m), cmp), or
//     slices.Sorted(maps.Values(m)),
//   - proto.Marshal or proto.MarshalOptions without Deterministic: true,
//   - encoding/json/v2 Marshal, MarshalWrite, or MarshalEncode without an
//     effective json.Deterministic(true) option,
//   - runtime.SetFinalizer, runtime.AddCleanup, or weak.Make,
//   - reflect.Value.Pointer, reflect.Value.UnsafeAddr, or
//     runtime.NumGoroutine,
//   - calls to math/rand, math/rand/v2, crypto/rand (including package-level
//     variables such as crypto/rand.Reader), hash/maphash, or uuid.New*.
//
// In the other packages of internal/ and cmd/, other than test helpers
// (internal/testkit and *test packages),
// it reports only the first item: a goroutine that the code starts. The
// executor of internal/background owns the goroutines of the product, so it
// knows when the background work is quiet, and stops it. The goroutines that
// it starts, those of background.ForkJoin, and the few that stay outside it
// carry //detcheck:allow with the reason. The other findings of these
// packages reach the reports only through the functions that the packages
// above use.
//
// In the test helpers, internal/testkit and the *test packages, whose code
// the tests run, it reports a goroutine (a go statement, sync.WaitGroup.Go,
// or errgroup.Group.Go/TryGo), a select with two or more channel cases,
// reflect.Select, clock or deadline calls (time.* and
// context.WithTimeout*/WithDeadline*, except in internal/testkit/leakcheck and
// internal/testkit/procrunner), and randomness that no seed of the test fixes
// (a package-level function of math/rand or math/rand/v2 other than a
// constructor, crypto/rand, maphash.MakeSeed, or uuid.New*), unless a
// //detcheck:allow gives the reason. A helper such as
// internal/testkit/testworkers or internal/journal/journaltest runs
// goroutines for the tests, and says why at each one. It also reports a
// //detcheck:allow that allows nothing. In a helper, it reports the same
// uses of map order as in the State Machine, and no allow admits them.
//
// In the test oracle packages (test/harness/sqlmodel, test/harness/history,
// test/harness/workload, test/harness/check and its subpackages,
// test/rangegen, and test/querygen), it forbids //detcheck:allow and reports:
//
//   - every range over a map (identifiers, selectors, index expressions, call
//     results, composite literals, named map types, and map-constrained type
//     parameters), maps.DeleteFunc, maps.EqualFunc, sync.Map.Range, and
//     reflect.Value.MapRange/MapKeys/Seq/Seq2,
//   - every use of maps.Keys, maps.Values, or maps.All, except
//     slices.Sorted(maps.Keys(m)), slices.SortedFunc(maps.Keys(m), cmp),
//     slices.Sorted(maps.Values(m)), or
//     slices.Contains(slices.Collect(maps.Keys|Values(m)), v),
//   - proto.Marshal or proto.MarshalOptions without Deterministic: true,
//   - encoding/json/v2 Marshal, MarshalWrite, or MarshalEncode without an
//     effective json.Deterministic(true) option,
//   - crypto/rand (including crypto/rand.Reader), hash/maphash (functions and
//     methods), and package-level functions of math/rand or math/rand/v2 other
//     than New and NewPCG (methods on *rand.Rand and rand.PCG are allowed).
//
// It skips test files, which tools/testcheck checks. Outside
// internal/storage/statemachine and internal/format, an async coordination
// goroutine or select may carry //detcheck:allow with a reason on the line
// above or at the end of its line.
// Inside internal/adjudicator, explicit crypto/rand calls for leader-side
// UUIDv7 and delivery tokens may also carry //detcheck:allow. No allowance
// silences map iteration, non-deterministic marshaling, GC callbacks, weak
// pointers, address or goroutine-count inspection, or math/rand.
//
// It also exports determinism requirements on interface methods invoked from
// deterministic code and checks concrete-to-interface bindings across packages.
//
// Run it on the packages of the product:
//
//	go run ./tools/detcheck ./internal/... ./cmd/...
//
// To check the files of the test-only build, set GOFLAGS=-tags=osmiatest.
// The exit code is 0 when it finds nothing, 3 when it reports a finding, and
// 1 when it cannot check the packages.
package main

import "golang.org/x/tools/go/analysis/singlechecker"

func main() { singlechecker.Main(Analyzer) }
