package kv_test

import (
	"bytes"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// TestTheMemtablesOfManyStoresStayWithinTheLimitOfThePool writes to the 64
// stores of one Pool from 8 workers at once, gating writes through Pool.HasRoom
// and Pool.MakeRoom (and waiting on a broadcast Pool.OnFreed channel), so the
// memtables of the Pool stay within the limit plus at most one in-flight batch
// per worker. Each key stays readable.
func TestTheMemtablesOfManyStoresStayWithinTheLimitOfThePool(t *testing.T) {
	f := poolTestFixed()
	checkMemtablesOfThePool(t, f, func() *kv.Pool {
		return kv.NewPoolWithMemtables(f, func() int64 { return 3 * f.MemtableSize })
	})
}

// checkMemtablesOfThePool runs the test of
// TestTheMemtablesOfManyStoresStayWithinTheLimitOfThePool on the Pool that
// newPool makes, whose stores have the fixed values f.
func checkMemtablesOfThePool(t *testing.T, f base.Fixed, newPool func() *kv.Pool) {
	synctest.Test(t, func(t *testing.T) {
		const stores, workers, batches = 64, 8, 12
		pool := newPool()
		t.Cleanup(func() {
			if err := pool.Close(); err != nil {
				t.Errorf("Pool.Close: %v", err)
			}
		})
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
		limit := pool.Stats().MemtableLimit
		value := int(f.MemtableSize) / (batches * 4)
		ex, clk := sharedExecutor(t)
		ss := make([]*kv.EngineStore, stores)
		for i := range ss {
			ss[i] = openPooled(t, vfs.NewMem(), fmt.Sprintf("s%02d", i), pool, ex, clk, &f, nil)
		}
		slack := int64(workers) * (f.MemtableSize + int64(value) + 1<<10)
		var most atomic.Int64
		err := testworkers.EachOn(workers, stores, func(i int) error {
			for j := range batches {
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
				}
				var b kv.Batch
				b.Set(fmt.Appendf(nil, "k%02d-%02d", i, j), bytes.Repeat([]byte{byte('a' + j)}, value))
				if err := ss[i].Write(&b); err != nil {
					return err
				}
				n := pool.Stats().MemtableBytes
				for {
					m := most.Load()
					if n <= m || most.CompareAndSwap(m, n) {
						break
					}
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if got := most.Load(); got > limit+slack {
			t.Fatalf("the memtables of the Pool held %d bytes, more than the limit %d and the %d bytes of the writers", got, limit, slack)
		}
		flushed := 0
		for i, s := range ss {
			for j := range batches {
				v, ok, err := s.Get(fmt.Appendf(nil, "k%02d-%02d", i, j))
				if err != nil || !ok || len(v) != value || v[0] != byte('a'+j) {
					t.Fatalf("store %d key %d: (%d bytes, %t, %v), want its value", i, j, len(v), ok, err)
				}
			}
			if _, durable := s.Batches(); durable > 0 {
				flushed++
			}
		}
		if flushed < stores/2 {
			t.Fatalf("%d stores flushed, want Pool.MakeRoom to flush at least half of the stores", flushed)
		}
	})
}

// TestMemtableAccountMatchesPoolStats verifies that Used(Memtables) equals
// kv.Pool.Stats().MemtableBytes after writes, flush, and store close under
// both a finite budget and NewBudget(0), preserving the no-limit default.
func TestMemtableAccountMatchesPoolStats(t *testing.T) {
	baseline := kv.NewPool(kv.PoolOptions{MemoryBudget: 0})
	t.Cleanup(func() {
		if err := baseline.Close(); err != nil {
			t.Errorf("baseline Pool.Close: %v", err)
		}
	})
	wantNoLimit := baseline.Stats().MemtableLimit

	for _, tc := range []struct {
		name    string
		budget  int64
		wantHas bool
	}{
		{name: "limited_128MiB", budget: 128 << 20, wantHas: true},
		{name: "unlimited_0", budget: 0, wantHas: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := memlimit.NewBudget(tc.budget)
				if b.HasLimit() != tc.wantHas {
					t.Fatalf("HasLimit() = %t, want %t", b.HasLimit(), tc.wantHas)
				}
				pool := kv.NewPool(kv.PoolOptions{
					MemoryBudget:    tc.budget,
					Memtables:       b.Memtables(),
					MemtableAccount: b.Account(memlimit.Memtables),
				})
				t.Cleanup(func() {
					if err := pool.Close(); err != nil {
						t.Errorf("Pool.Close: %v", err)
					}
				})
				if !tc.wantHas && pool.Stats().MemtableLimit != wantNoLimit {
					t.Fatalf("unlimited MemtableLimit = %d, want %d", pool.Stats().MemtableLimit, wantNoLimit)
				}
				f := base.LoadFixed(tc.budget)
				ex, clk := sharedExecutor(t)
				s := openPooled(t, vfs.NewMem(), "s0", pool, ex, clk, &f, nil)
				var batch kv.Batch
				batch.Set([]byte("k1"), bytes.Repeat([]byte("a"), 1024))
				if err := s.Write(&batch); err != nil {
					t.Fatal(err)
				}
				afterWrite := pool.Stats().MemtableBytes
				if afterWrite <= 0 || b.Used(memlimit.Memtables) != afterWrite {
					t.Fatalf("after write: Used(Memtables)=%d Stats.MemtableBytes=%d, want equal and > 0",
						b.Used(memlimit.Memtables), afterWrite)
				}
				if err := s.Flush(); err != nil {
					t.Fatal(err)
				}
				afterFlush := pool.Stats().MemtableBytes
				if afterFlush != 0 || b.Used(memlimit.Memtables) != afterFlush {
					t.Fatalf("after flush: Used(Memtables)=%d Stats.MemtableBytes=%d, want 0",
						b.Used(memlimit.Memtables), afterFlush)
				}
				var batch2 kv.Batch
				batch2.Set([]byte("k2"), bytes.Repeat([]byte("b"), 2048))
				if err := s.Write(&batch2); err != nil {
					t.Fatal(err)
				}
				if got, want := b.Used(memlimit.Memtables), pool.Stats().MemtableBytes; got <= 0 || got != want {
					t.Fatalf("after second write: Used(Memtables)=%d Stats.MemtableBytes=%d, want equal and > 0", got, want)
				}
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
				afterClose := pool.Stats().MemtableBytes
				if afterClose != 0 || b.Used(memlimit.Memtables) != afterClose {
					t.Fatalf("after close: Used(Memtables)=%d Stats.MemtableBytes=%d, want 0",
						b.Used(memlimit.Memtables), afterClose)
				}
			})
		})
	}
}
