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
// stores of one Pool from 8 workers at once, each store a quarter of one
// memtable, so that no store fills its own memtable and the memtables of the
// stores together hold more than twice the limit of the Pool. No stage
// flushes a memtable that no Write froze. The Writes flush the memtables of
// the other stores themselves, so the memtables of the Pool stay within the
// limit, plus what the writers at work hold: each a batch, and the memtable
// of a store that it flushes. Each key stays readable.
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
			t.Fatalf("%d stores flushed, want the Writes to flush most of the stores", flushed)
		}
	})
}

// TestAWriteFlushesTheMemtablesOfOtherStoresItselfWhenThePoolIsFull fills the
// memtables of two stores of one Pool, each over the limit of the Pool, and
// holds the stage of their flushes. A Write of the first
// store flushes the memtables of the two others on its own goroutine, and
// then writes its batch: it waits for no other goroutine. The stores count
// the bytes of those flushes.
func TestAWriteFlushesTheMemtablesOfOtherStoresItselfWhenThePoolIsFull(t *testing.T) {
	f := poolTestFixed()
	var limit atomic.Int64
	limit.Store(1 << 40)
	pool := kv.NewPoolWithMemtables(f, limit.Load)
	t.Cleanup(func() {
		if err := pool.Close(); err != nil {
			t.Errorf("Pool.Close: %v", err)
		}
	})
	ex, clk := sharedExecutor(t)
	held := make(chan struct{})
	hold := func() { <-held }
	open := func(name string, pass func()) *kv.EngineStore {
		o := kv.Options{Clock: clk, Group: func([]byte) int { return 0 }, Pool: pool, Executor: ex}
		if pass != nil {
			o = kv.WithFlushPass(o, pass)
		}
		s, err := kv.OpenWith(vfs.NewMem(), name, o, &f)
		if err != nil {
			t.Fatalf("Open(%s): %v", name, err)
		}
		t.Cleanup(func() {
			if err := s.Close(); err != nil {
				t.Errorf("Close(%s): %v", name, err)
			}
		})
		return s
	}
	writer := open("writer", nil)
	victims := []*kv.EngineStore{open("v1", hold), open("v2", hold)}
	// The stages that the test holds go on before the stores close.
	release := sync.OnceFunc(func() { close(held) })
	t.Cleanup(release)
	for i, v := range victims {
		for j := 0; ; j++ {
			st, err := v.Stats()
			if err != nil {
				t.Fatal(err)
			}
			if st.WriteBufferBytes >= f.MemtableSize*3/4 {
				break
			}
			var b kv.Batch
			b.Set(fmt.Appendf(nil, "v%d-%03d", i, j), bytes.Repeat([]byte{'x'}, 512))
			write(t, v, &b)
		}
	}
	limit.Store(f.MemtableSize / 2)
	if got := pool.Stats().MemtableBytes; got <= f.MemtableSize {
		t.Fatalf("the memtables hold %d bytes, want more than twice the limit %d", got, f.MemtableSize/2)
	}
	var b kv.Batch
	b.Set([]byte("w"), []byte("v"))
	write(t, writer, &b)
	for i, v := range victims {
		if written, durable := v.Batches(); durable != written {
			t.Fatalf("victim %d made %d of its %d batches durable, want the Write to flush them all", i, durable, written)
		}
		st, err := v.Stats()
		if err != nil {
			t.Fatal(err)
		}
		if st.StepBytes[0] == 0 {
			t.Fatalf("victim %d counts no byte of a flush", i)
		}
	}
	if got := pool.Stats().MemtableBytes; got > f.MemtableSize/2 {
		t.Fatalf("the memtables hold %d bytes after the Write, want at most the limit %d", got, f.MemtableSize/2)
	}
	if _, ok, err := writer.Get([]byte("w")); err != nil || !ok {
		t.Fatalf("the batch of the Write: (%t, %v), want its key", ok, err)
	}
	release()
}
