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
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/engine"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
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

// TestDenseFastDeleteFlushBytesStayBounded verifies Guard 2(b): with dense
// eligible files staged in level 5 and level 0 full at Level0RunsMax, total
// step bytes read + written (Result.Read + Result.Written) while a flush waits
// stay near plain order (no dense push-down runs ahead of the waiting flush).
func TestDenseFastDeleteFlushBytesStayBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		start := clk.Freeze().Now
		f := base.LoadFixed(0)
		tl := engine.LiveTimeline{
			ID:     base.TimelineID{1},
			Now:    func() time.Duration { return max(0, clk.Now().Sub(start)) },
			WakeAt: func(rem time.Duration) time.Time { return clk.Now().Add(max(0, rem)) },
		}
		e, err := engine.Open(engine.Options{
			FS:       vfs.NewMem(),
			Dir:      "kv",
			Fixed:    f,
			Group:    keyspace.Group,
			Clock:    clk,
			Timeline: tl,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := e.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		})

		// Fill level 6 past BaseSize (64 MiB) so base level becomes 5.
		const numRows = 9_000
		const valSize = 10_000
		const rowsPerBatch = 1_500
		payload := bytes.Repeat([]byte("q"), valSize)
		for start := 0; start < numRows; start += rowsPerBatch {
			ops := make([]memtable.Op, 0, rowsPerBatch)
			for i := start; i < min(start+rowsPerBatch, numRows); i++ {
				ops = append(ops, memtable.Set(fmt.Appendf(nil, "r/%06d", i), payload))
			}
			if err := e.Write(ops, nil, nil); err != nil {
				t.Fatal(err)
			}
			if err := e.Freeze(); err != nil {
				t.Fatal(err)
			}
			for {
				r, err := e.StepIfRoom()
				if err != nil {
					t.Fatal(err)
				}
				if !r.Ran() {
					break
				}
			}
		}

		// Stage 4 disjoint 90%-delete runs in level 0, then move them into
		// level 5 while a small batch is frozen (leaving level 5 well under
		// its target with 4 dense eligible files).
		const ranges = 4
		const span = numRows / ranges
		for g := range ranges {
			ops := make([]memtable.Op, 0, span)
			for i := g * span; i < (g+1)*span; i++ {
				if i%10 != 0 {
					ops = append(ops, memtable.Delete(fmt.Appendf(nil, "r/%06d", i)))
				}
			}
			if err := e.Write(ops, nil, nil); err != nil {
				t.Fatal(err)
			}
			if err := e.Freeze(); err != nil {
				t.Fatal(err)
			}
			r, err := e.StepIfRoom()
			if err != nil || !r.Ran() || r.Kind != engine.StepFlush {
				t.Fatalf("stage delete run %d: StepIfRoom = (%+v, %v), want StepFlush", g, r, err)
			}
		}
		if err := e.Write([]memtable.Op{memtable.Set([]byte("z/0"), []byte("0"))}, nil, nil); err != nil {
			t.Fatal(err)
		}
		if err := e.Freeze(); err != nil {
			t.Fatal(err)
		}
		mergeRes, err := e.StepIfRoom()
		if err != nil || !mergeRes.Ran() || mergeRes.Kind != engine.StepMergeLevel0 {
			t.Fatalf("move dense runs to L5: StepIfRoom = (%+v, %v), want StepMergeLevel0", mergeRes, err)
		}
		flushRes, err := e.StepIfRoom()
		if err != nil || !flushRes.Ran() || flushRes.Kind != engine.StepFlush {
			t.Fatalf("flush z/0: StepIfRoom = (%+v, %v), want StepFlush", flushRes, err)
		}
		// Confirm dense L5 push-down is eligible when no memtable is frozen.
		if p, err := e.Plan(); err != nil || p.Kind != engine.StepPushDown {
			t.Fatalf("unfrozen Plan after staging L5 = (%+v, %v), want StepPushDown", p, err)
		}

		// Refill level 0 to Level0RunsMax (4) without running unfrozen steps,
		// then freeze z/4 so it waits behind the full level 0.
		for g := 1; g < int(f.Level0RunsMax); g++ {
			if err := e.Write([]memtable.Op{memtable.Set(fmt.Appendf(nil, "z/%d", g), fmt.Appendf(nil, "%d", g))}, nil, nil); err != nil {
				t.Fatal(err)
			}
			if err := e.Freeze(); err != nil {
				t.Fatal(err)
			}
			r, err := e.StepIfRoom()
			if err != nil || !r.Ran() || r.Kind != engine.StepFlush {
				t.Fatalf("fill L0 run %d: StepIfRoom = (%+v, %v), want StepFlush", g, r, err)
			}
		}
		if err := e.Write([]memtable.Op{memtable.Set([]byte("z/4"), []byte("4"))}, nil, nil); err != nil {
			t.Fatal(err)
		}
		if err := e.Freeze(); err != nil {
			t.Fatal(err)
		}

		var totalRead, totalWritten uint64
		var densePush int
		for {
			r, err := e.StepIfRoom()
			if err != nil {
				t.Fatal(err)
			}
			if !r.Ran() {
				t.Fatal("waiting flush did not run")
			}
			totalRead += r.Read
			totalWritten += r.Written
			if r.Row == engine.RowDensePushDown {
				densePush++
			}
			if r.Row == engine.RowFlush {
				break
			}
		}
		totalBytes := totalRead + totalWritten
		const maxExpected = uint64(1 << 20)
		if densePush != 0 || totalBytes > maxExpected {
			t.Fatalf("flush-wait bytes (read+written) = %d (read=%d written=%d densePush=%d), want densePush=0 and <= %d",
				totalBytes, totalRead, totalWritten, densePush, maxExpected)
		}
		t.Logf("flush-wait read+written=%d (read=%d written=%d densePush=%d)", totalBytes, totalRead, totalWritten, densePush)
	})
}
