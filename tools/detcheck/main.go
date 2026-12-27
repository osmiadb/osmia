// Command detcheck checks that internal/storage, internal/format, and any
// internal production package they transitively call do nothing whose result
// changes from run to run. In internal/storage and internal/format, it
// reports, directly and transitively across internal production packages
// (excluding internal/environment/, internal/gen/, internal/testkit, and
// *test helper packages):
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
// In other tracked internal/ production packages, it reports no rule directly;
// its findings reach reports only through the facts exported to
// internal/storage and internal/format. It also exports determinism
// requirements on interface methods invoked from tracked code and checks
// concrete-to-interface bindings across packages.
//
// It skips test files, which tools/testcheck checks. Only internal/storage
// (outside internal/storage/statemachine) and internal/background may carry
// //detcheck:allow with a reason on the line above or at the end of the line
// of an async coordination goroutine or select. No allowance silences map
// iteration, non-deterministic marshaling, GC callbacks, weak pointers,
// address or goroutine-count inspection, or randomness. Any //detcheck:allow
// in another analyzed package under internal/, and any unused
// //detcheck:allow, is reported.
//
// Run it on the internal packages:
//
//	go run ./tools/detcheck ./internal/...
//
// To check the files of the test-only build, set GOFLAGS=-tags=osmiatest.
// The exit code is 0 when it finds nothing, 3 when it reports a finding, and
// 1 when it cannot check the packages.
package main

import "golang.org/x/tools/go/analysis/singlechecker"

func main() { singlechecker.Main(Analyzer) }
