//go:build !osmiatest && !race

package kv_test

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
)

func kvDiskBytes(t *testing.T, fsys vfs.FS, dir string) uint64 {
	t.Helper()
	names, err := fsys.List(dir)
	if err != nil {
		t.Fatal(err)
	}
	var total uint64
	for _, name := range names {
		if !strings.HasSuffix(name, ".data") && !strings.HasSuffix(name, ".value") {
			continue
		}
		fi, err := fsys.Stat(dir + "/" + name)
		if err != nil {
			t.Fatal(err)
		}
		total += uint64(fi.Size())
	}
	return total
}

func runDenseReclaimCheck(t *testing.T, fsys vfs.FS, ex *background.Executor, advance func(time.Duration), liveBytes uint64) {
	t.Helper()
	var elapsed time.Duration
	for elapsed < time.Hour {
		ex.RunUntilQuiet()
		advance(time.Second)
		elapsed += time.Second
		if disk := kvDiskBytes(t, fsys, "kv"); disk < uint64(float64(liveBytes)*1.15) {
			t.Logf("reclaimed in %s: disk=%d live=%d amp=%.3fx", elapsed, disk, liveBytes, float64(disk)/float64(liveBytes))
			return
		}
	}
	ex.RunUntilQuiet()
	disk := kvDiskBytes(t, fsys, "kv")
	if float64(disk) >= 1.15*float64(liveBytes) {
		t.Fatalf("after 1 virtual hour, disk=%d bytes, live=%d bytes (amp=%.2fx, want < 1.15x)", disk, liveBytes, float64(disk)/float64(liveBytes))
	}
}

// TestDenseSpaceAmplificationPointAndTenantDeletes verifies Guard 7(c) at
// product thresholds: 90% point deletes and 9/10 per-tenant mass deletes drop
// space amplification below 1.15x within 1 virtual hour.
func TestDenseSpaceAmplificationPointAndTenantDeletes(t *testing.T) {
	const numRows = 11_000
	const valSize = 10_000 // < 16 KiB LargeValueThreshold (inline)
	payload := bytes.Repeat([]byte("p"), valSize)

	t.Run("90 percent point deletes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			fsys := vfs.NewMem()
			f := base.LoadFixed(0)
			s, ex, v := openOwned(t, fsys, f, nil)
			const batchSize = 500
			for start := 0; start < numRows; start += batchSize {
				b := &kv.Batch{}
				for i := start; i < min(start+batchSize, numRows); i++ {
					b.Set(fmt.Appendf(nil, "row/%06d", i), payload)
				}
				if err := s.Write(b); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.Flush(); err != nil {
				t.Fatal(err)
			}
			for range 120 {
				ex.RunUntilQuiet()
				if _, err := v.Advance(time.Second); err != nil {
					t.Fatal(err)
				}
			}
			// Delete 90% of keys.
			var liveBytes uint64
			del := &kv.Batch{}
			for i := range numRows {
				if i%10 != 0 {
					del.Delete(fmt.Appendf(nil, "row/%06d", i))
				} else {
					liveBytes += uint64(len("row/000000") + valSize)
				}
			}
			if err := s.Write(del); err != nil {
				t.Fatal(err)
			}
			if err := s.Flush(); err != nil {
				t.Fatal(err)
			}
			runDenseReclaimCheck(t, fsys, ex, func(d time.Duration) {
				if _, err := v.Advance(d); err != nil {
					t.Fatal(err)
				}
			}, liveBytes)
		})
	})

	t.Run("per-tenant mass deletes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			fsys := vfs.NewMem()
			f := base.LoadFixed(0)
			s, ex, v := openOwned(t, fsys, f, nil)
			const tenants = 10
			const rowsPerTenant = 1100
			for tn := range tenants {
				for start := 0; start < rowsPerTenant; start += 500 {
					b := &kv.Batch{}
					for i := start; i < min(start+500, rowsPerTenant); i++ {
						b.Set(fmt.Appendf(nil, "t%02d/row/%06d", tn, i), payload)
					}
					if err := s.Write(b); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := s.Flush(); err != nil {
				t.Fatal(err)
			}
			for range 120 {
				ex.RunUntilQuiet()
				if _, err := v.Advance(time.Second); err != nil {
					t.Fatal(err)
				}
			}
			// Point-delete 9 out of 10 tenants.
			for tn := 1; tn < tenants; tn++ {
				b := &kv.Batch{}
				for i := range rowsPerTenant {
					b.Delete(fmt.Appendf(nil, "t%02d/row/%06d", tn, i))
				}
				if err := s.Write(b); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.Flush(); err != nil {
				t.Fatal(err)
			}
			liveBytes := uint64(rowsPerTenant) * uint64(len("t00/row/000000")+valSize)
			runDenseReclaimCheck(t, fsys, ex, func(d time.Duration) {
				if _, err := v.Advance(d); err != nil {
					t.Fatal(err)
				}
			}, liveBytes)
		})
	})
}

// TestDenseFastDeleteFlushBytesStayBounded verifies Guard 2(b): on a fast
// 90%-delete workload at product thresholds, step bytes written while a flush
// waits stay near plain order (no dense push-down backlog running ahead of
// the waiting flush).
func TestDenseFastDeleteFlushBytesStayBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := vfs.NewMem()
		f := base.LoadFixed(0)
		s, ex, v := openOwned(t, fsys, f, nil)

		const numRows = 10_000
		const valSize = 10_000
		payload := bytes.Repeat([]byte("q"), valSize)
		for start := 0; start < numRows; start += 500 {
			b := &kv.Batch{}
			for i := start; i < min(start+500, numRows); i++ {
				b.Set(fmt.Appendf(nil, "r/%06d", i), payload)
			}
			if err := s.Write(b); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.Flush(); err != nil {
			t.Fatal(err)
		}
		for range 120 {
			ex.RunUntilQuiet()
			if _, err := v.Advance(time.Second); err != nil {
				t.Fatal(err)
			}
		}

		// Write fast 90%-delete bursts (4 consecutive flushes plus a 5th)
		// without waiting between flushes so the waiting flush faces dense L0/L5
		// state and must not stall behind dense push-downs.
		beforeStats, err := s.Stats()
		if err != nil {
			t.Fatal(err)
		}
		before := beforeStats.StepBytes
		for round := range 5 {
			del := &kv.Batch{}
			for i := round; i < numRows; i += 5 {
				if i%10 != 0 {
					del.Delete(fmt.Appendf(nil, "r/%06d", i))
				}
			}
			if err := s.Write(del); err != nil {
				t.Fatal(err)
			}
			if err := s.Flush(); err != nil {
				t.Fatal(err)
			}
		}
		afterStats, err := s.Stats()
		if err != nil {
			t.Fatal(err)
		}
		after := afterStats.StepBytes
		var totalBefore, totalAfter uint64
		for i := range after {
			totalBefore += before[i]
			totalAfter += after[i]
		}
		// Plain order runs flushes plus L0 merge / size push-down; no dense
		// push-down backlog should inflate flush-wait bytes.
		writtenDelta := totalAfter - totalBefore
		const maxExpected = uint64(32 << 20)
		if writtenDelta > maxExpected {
			t.Fatalf("flush-wait step bytes = %d, want <= %d (before=%v after=%v)", writtenDelta, maxExpected, before, after)
		}
		t.Logf("fast 90%% delete 5-flush burst step bytes delta=%d (per-kind delta: flush=%d l0=%d push=%d)",
			writtenDelta, after[0]-before[0], after[1]-before[1], after[2]-before[2])
	})
}
