package engine

import (
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func TestTableReadersAndBlockCacheAccounting(t *testing.T) {
	for _, tc := range []struct {
		name   string
		budget int64
	}{
		{name: "limited", budget: 1 << 30},
		{name: "unlimited", budget: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const keysTotal = 1000
			const batchSize = 250
			b := memlimit.NewBudget(tc.budget)
			f := testFixed()
			f.DataFileSizeTarget = 64 << 10
			f.DataBlockSizeTarget = 1024
			f.BlockCacheSize = 1 << 20
			f.Level0RunsMax = noMerge
			f.Level0MergeRuns = noMerge
			pool := NewPool(f, nil, b, nil)
			o := options(vfs.NewMem(), f, nil)
			o.Pool = pool
			e := mustOpen(t, o)

			for baseIdx := 0; baseIdx < keysTotal; baseIdx += batchSize {
				ops := make([]memtable.Op, 0, batchSize)
				for i := range batchSize {
					k := fmt.Sprintf("k/%06d", baseIdx+i)
					ops = append(ops, set(k, "payload-value"))
				}
				mustWrite(t, e, "", ops...)
				mustFlush(t, e)
			}

			snap := mustView(t, e)
			for i := range keysTotal {
				k := fmt.Sprintf("k/%06d", i)
				if _, ok, err := snap.Get([]byte(k)); err != nil || !ok {
					t.Fatalf("Get(%q) = (%t, %v), want (true, nil)", k, ok, err)
				}
			}
			if err := snap.Close(); err != nil {
				t.Fatal(err)
			}

			beforeCompact := b.Used(memlimit.TableReaders)
			if beforeCompact < 2*keysTotal {
				t.Fatalf("Used(TableReaders) = %d, want >= %d", beforeCompact, 2*keysTotal)
			}
			if got := b.Used(memlimit.BlockCache); got <= 0 || got != pool.CacheBytes() {
				t.Fatalf("Used(BlockCache) = %d, pool.CacheBytes() = %d, want equal and > 0", got, pool.CacheBytes())
			}

			// Delete all keys, flush, and force a level-0 merge so old data
			// files leave the manifest and release their TableReaders bytes.
			mustWrite(t, e, "", memtable.Op{
				Kind:  memtable.OpDeleteRange,
				Range: base.RangeOf([]byte("k/"), []byte("k0")),
			})
			mustFlush(t, e)
			e.fixed.Level0MergeRuns = 2
			e.versions.fixed.Level0MergeRuns = 2
			for range 10 {
				ran, err := e.Step()
				if err != nil {
					t.Fatalf("Step: %v", err)
				}
				if !ran {
					break
				}
			}
			afterCompact := b.Used(memlimit.TableReaders)
			if afterCompact >= beforeCompact {
				t.Fatalf("Used(TableReaders) after compaction = %d, want < %d", afterCompact, beforeCompact)
			}

			// Exercise concurrent reader/forget so forgotten readers never leak.
			var df manifest.DataFile
			for _, r := range e.current().Runs(0) {
				if files := r.Files(); len(files) > 0 {
					df = files[0]
					break
				}
			}
			if df.Name != (base.FileName{}) {
				if err := testworkers.Start(4, func(i int) error {
					if i == 0 {
						e.tables.forget(df.Name)
						return nil
					}
					_, err := e.tables.reader(df)
					return err
				}).Wait(); err != nil {
					t.Fatal(err)
				}
			}

			if err := e.Close(); err != nil {
				t.Fatal(err)
			}
			if got := b.Used(memlimit.TableReaders); got != 0 {
				t.Fatalf("Used(TableReaders) after Engine.Close = %d, want 0", got)
			}
			if err := pool.Close(); err != nil {
				t.Fatal(err)
			}
			if got := b.Used(memlimit.BlockCache); got != 0 {
				t.Fatalf("Used(BlockCache) after Pool.Close = %d, want 0", got)
			}
		})
	}
}

func TestPinnedMemtablesAccounting(t *testing.T) {
	for _, tc := range []struct {
		name   string
		budget int64
	}{
		{name: "limited", budget: 1 << 30},
		{name: "unlimited", budget: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := memlimit.NewBudget(tc.budget)
			f := pinnedFixed(1 << 30)
			pool := NewPool(f, nil, b, nil)
			o := options(vfs.NewMem(), f, nil)
			o.Pool = pool
			e := mustOpen(t, o)

			mustWrite(t, e, "", set("a", "1"), set("b", "2"))
			sn := mustView(t, e)
			mustFlush(t, e)
			if got, want := b.Used(memlimit.PinnedMemtables), pool.PinnedMemoryBytes(); got <= 0 || got != want {
				t.Fatalf("after pin: Used(PinnedMemtables) = %d, PinnedMemoryBytes = %d, want equal and > 0", got, want)
			}
			if err := sn.Close(); err != nil {
				t.Fatal(err)
			}
			if got, want := b.Used(memlimit.PinnedMemtables), pool.PinnedMemoryBytes(); got != 0 || want != 0 {
				t.Fatalf("after snapshot Close: Used(PinnedMemtables) = %d, PinnedMemoryBytes = %d, want 0", got, want)
			}

			// Spilling a pinned memtable to disk also releases PinnedMemtables.
			mustWrite(t, e, "", set("c", "3"))
			sn2 := mustView(t, e)
			mustFlush(t, e)
			if got := b.Used(memlimit.PinnedMemtables); got <= 0 {
				t.Fatalf("before spill: Used(PinnedMemtables) = %d, want > 0", got)
			}
			pool.pins.mu.Lock()
			pool.pins.limit = 0
			pool.pins.mu.Unlock()
			if err := e.movePinned(); err != nil {
				t.Fatalf("movePinned: %v", err)
			}
			if got, want := b.Used(memlimit.PinnedMemtables), pool.PinnedMemoryBytes(); got != 0 || want != 0 {
				t.Fatalf("after spill: Used(PinnedMemtables) = %d, PinnedMemoryBytes = %d, want 0", got, want)
			}
			if err := sn2.Close(); err != nil {
				t.Fatal(err)
			}
			if err := e.Close(); err != nil {
				t.Fatal(err)
			}
			if err := pool.Close(); err != nil {
				t.Fatal(err)
			}
			if got := b.Used(memlimit.PinnedMemtables); got != 0 {
				t.Fatalf("after Pool.Close: Used(PinnedMemtables) = %d, want 0", got)
			}
		})
	}
}
