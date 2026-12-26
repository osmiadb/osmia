package kv_test

import (
	"bytes"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/vfs"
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
