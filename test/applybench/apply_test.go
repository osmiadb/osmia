// Package applybench_test measures the cost of one Apply of the State
// Machine: the time that the State Machine needs for each committed entry.
//
// The layers keep their data in memory, so the benchmarks measure the path of
// an Apply, and not a disk. They encode the entries before the timer starts,
// and their loop has only the call of Apply.
//
// An Apply runs in the goroutine of its caller. The two benchmarks show when
// that changes: the cost of an Apply that hands work to another goroutine
// depends on what the other CPUs do. When they have no work, each goroutine
// that becomes runnable can make the Go scheduler wake a thread, and one
// wake-up can take longer than the Apply itself. BenchmarkApply measures that
// case with more than one CPU, and BenchmarkApplyBusy measures the case of
// CPUs that all have work. Run both with -cpu=1,4,8. The numbers of the two
// are close to each other while an Apply hands nothing over.
package applybench_test

import (
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// keys is the number of entries that a benchmark applies in turn. Each entry
// replaces the values of its own keys.
const keys = 4096

// leaderTime is the leader time of each entry.
var leaderTime = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

// encodeBatch writes one encoded entry for each cycling key starting at
// offset, with strictly growing stamps base + offset + i.
func encodeBatch(b *testing.B, dst [][]byte, puts, offset int) {
	b.Helper()
	value := make([]byte, 100)
	base := ids.StampOf(leaderTime)
	for i := range dst {
		e := logentry.Entry{LeaderTime: base.Add(ids.DurationMicros(offset + i))}
		for p := range puts {
			e.Mutations = append(e.Mutations, logentry.TablePut{Key: fmt.Appendf(nil, "key %06d %02d", i, p), Value: value})
		}
		data, err := logentry.EncodeEntry(e)
		if err != nil {
			b.Fatalf("EncodeEntry: %v", err)
		}
		dst[i] = data
	}
}

// machine returns a Machine with the empty state on a disk in memory. It
// closes the Machine at the end of the benchmark.
func machine(b *testing.B) *statemachine.Machine {
	b.Helper()
	m, err := statemachine.Open(vfs.NewMem(), "state", statemachine.Options{Tables: kv.Options{Clock: clock.Real{}}})
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	b.Cleanup(func() {
		if err := m.Close(); err != nil {
			b.Errorf("Close: %v", err)
		}
	})
	return m
}

// apply applies b.N entries to m, and times only Apply. It re-encodes batches
// of keys entries with the timer stopped so stamps strictly grow past keys.
func apply(b *testing.B, m *statemachine.Machine, puts int) {
	b.Helper()
	encoded := make([][]byte, keys)
	encodeBatch(b, encoded, puts, 0)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i > 0 && i%keys == 0 {
			b.StopTimer()
			encodeBatch(b, encoded, puts, i)
			b.StartTimer()
		}
		if err := m.Apply(logentry.LSN(i+1), encoded[i%keys]); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
}

// BenchmarkApply measures one Apply while no other goroutine of the process
// has work.
func BenchmarkApply(b *testing.B) {
	for _, puts := range []int{1, 10} {
		b.Run(fmt.Sprintf("puts=%d", puts), func(b *testing.B) {
			apply(b, machine(b), puts)
		})
	}
}

// BenchmarkApplyBusy measures one Apply while each other CPU runs a goroutine
// that never waits, as on a server whose CPUs all have work.
func BenchmarkApplyBusy(b *testing.B) {
	m := machine(b)
	var stop atomic.Bool
	busy := testworkers.Start(runtime.GOMAXPROCS(0)-1, func(int) error {
		for !stop.Load() {
		}
		return nil
	})
	apply(b, m, 1)
	stop.Store(true)
	if err := busy.Wait(); err != nil {
		b.Fatal(err)
	}
}
