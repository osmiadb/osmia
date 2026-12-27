//go:build !osmiatest && !race

package kv_test

import (
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// TestValueBacklogSustainedOverwrites overwrites 1 GiB of 64 KiB values 5
// times faster than the 32 MiB/s background speed at product thresholds,
// gating writes through Pool.HasRoom/MakeRoom/OnFreed like journal/gate.Gate,
// and verifies unreferenced value bytes stay within referenced + 512 MiB +
// memtableLimit (space amplification <= 2.7x post-merge at L0 <= 1, and
// <= 2.8x overall including unmerged L0 shadow references).
func TestValueBacklogSustainedOverwrites(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			budgetBytes   = int64(512 << 20)
			valSize       = 64 << 10
			numKeys       = (1 << 30) / valSize // 16,384 keys = 1 GiB live
			batchKeys     = 64                  // 4 MiB per batch
			overwritePass = 5
			backlogSlack  = uint64(512 << 20)
			liveBytes     = uint64(1 << 30)
		)
		budget := memlimit.NewBudget(budgetBytes)
		pool := kv.NewPool(kv.PoolOptions{MemoryBudget: budgetBytes, Budget: budget})
		t.Cleanup(func() {
			if err := pool.Close(); err != nil {
				t.Errorf("Pool.Close: %v", err)
			}
		})
		memLimit := uint64(pool.Stats().MemtableLimit)
		if memLimit != 128<<20 {
			t.Fatalf("MemtableLimit = %d, want 128 MiB", memLimit)
		}

		var (
			mu    sync.Mutex
			freed = make(chan struct{})
		)
		pool.OnFreed(func() {
			mu.Lock()
			close(freed)
			freed = make(chan struct{})
			mu.Unlock()
		})

		fsys := vfs.NewMem()
		clk := clock.NewVirtual(clock.Real{})
		start := clk.Freeze().Now
		ex := backgroundtest.New(t, clk)
		tl := kv.LiveTimeline{
			ID:     kv.TimelineID{1},
			Now:    func() time.Duration { return max(0, clk.Now().Sub(start)) },
			WakeAt: func(rem time.Duration) time.Time { return clk.Now().Add(max(0, rem)) },
		}
		s, err := kv.Open(fsys, "kv", kv.Options{
			Clock:        clk,
			Timeline:     tl,
			Group:        func([]byte) int { return 1 },
			MemoryBudget: budgetBytes,
			Pool:         pool,
			Executor:     ex,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := s.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		})

		var (
			peakValueDisk          uint64
			peakValueDiskPostMerge uint64
			peakUnref              uint64
			peakExcess             int64
		)
		// Each sample is of a settled state: the numbers of the store and the
		// list of its value files are of one moment.
		sample := func(label string) {
			synctest.Wait()
			st := stats(t, s)
			vd := kvValueDiskBytes(t, fsys, "kv")
			unref := st.ValueGarbageBytes
			ref := vd - min(unref, vd)
			excess := int64(unref) - int64(ref)
			peakValueDisk = max(peakValueDisk, vd)
			if st.Level0Runs <= 1 {
				peakValueDiskPostMerge = max(peakValueDiskPostMerge, vd)
			}
			peakUnref = max(peakUnref, unref)
			peakExcess = max(peakExcess, excess)
			bound := ref + backlogSlack + memLimit
			if unref > bound {
				t.Fatalf("%s: unreferenced value bytes %d exceeded ref (%d) + 512 MiB + memLimit (%d) = %d (valueDisk=%d, amp=%.3fx)",
					label, unref, ref, memLimit, bound, vd, float64(vd)/float64(liveBytes))
			}
		}

		// Pre-allocate one immutable 64 KiB payload per pass (Write retains value slices).
		for pass := range overwritePass + 1 {
			payload := make([]byte, valSize)
			for i := range payload {
				payload[i] = byte(pass + 1)
			}
			for startKey := 0; startKey < numKeys; startKey += batchKeys {
				waited := false
				for {
					mu.Lock()
					ch := freed
					mu.Unlock()
					if pool.HasRoom(0) {
						break
					}
					if pool.MakeRoom(0) {
						break
					}
					<-ch
					waited = true
				}
				if waited {
					sample(fmt.Sprintf("p%d-k%d-wait", pass, startKey))
				}
				var b kv.Batch
				for k := startKey; k < min(startKey+batchKeys, numKeys); k++ {
					b.Set(fmt.Appendf(nil, "v/%05d", k), payload)
				}
				if err := s.Write(&b); err != nil {
					t.Fatal(err)
				}
				sample(fmt.Sprintf("p%d-k%d", pass, startKey))
				// Advance virtual time at 64 MiB/s (2x the 32 MiB/s background speed).
				if _, err := clk.Advance(62500 * time.Microsecond); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.Flush(); err != nil {
				t.Fatal(err)
			}
			sample(fmt.Sprintf("p%d-end", pass))
		}
		ex.RunUntilQuiet()
		sample("quiet")

		st := stats(t, s)
		postMergeAmp := float64(peakValueDiskPostMerge) / float64(liveBytes)
		amp := float64(peakValueDisk) / float64(liveBytes)
		f := base.LoadFixed(budgetBytes)
		t.Logf("bgSpeed=%d peakValueDisk=%d (%.3fx) peakValueDiskPostMerge=%d (%.3fx) peakUnref=%d peakExcess=%d valueFiles=%d valueGarbage=%d stepBytes=%v",
			f.BackgroundSpeed, peakValueDisk, amp, peakValueDiskPostMerge, postMergeAmp, peakUnref, peakExcess, st.ValueFiles, st.ValueGarbageBytes, st.StepBytes)
		// The store holds 164 value files at the end: the live ones, and the
		// ones whose dead bytes stay within the backlog bound.
		if st.ValueFiles > 180 {
			t.Fatalf("expected value-file GC to remove dead files, got ValueFiles=%d (stats=%+v)", st.ValueFiles, st)
		}
		if peakValueDiskPostMerge == 0 || postMergeAmp > 2.7 {
			t.Fatalf("post-merge (L0<=1) space amplification = %.3fx (peak=%d, live=%d), want > 0 and <= 2.7x", postMergeAmp, peakValueDiskPostMerge, liveBytes)
		}
		// The unmerged runs of level 0 hold references that newer runs shadow,
		// and the manifest counts their bytes as referenced until the merge of
		// level 0. So the peak over all states has a larger limit than the peak
		// after a merge, while unreferenced stays bounded.
		if amp > 2.8 {
			t.Fatalf("peak space amplification = %.3fx (peakValueDisk=%d, live=%d), want <= 2.8x", amp, peakValueDisk, liveBytes)
		}
	})
}
