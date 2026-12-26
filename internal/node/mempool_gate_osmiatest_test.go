//go:build osmiatest

package node

import (
	"bytes"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

type spyMemory struct {
	pool            *kv.Pool
	acceptedWhileGE atomic.Int64
	rejectedWhileGE atomic.Int64
}

func (s *spyMemory) HasRoom(waiting int64) bool {
	used, limit, ok := s.pool.CheckRoom(waiting)
	if used >= limit {
		if ok {
			s.acceptedWhileGE.Add(1)
		} else {
			s.rejectedWhileGE.Add(1)
		}
	}
	return ok
}

func (s *spyMemory) MakeRoom(waiting int64) bool {
	return s.pool.MakeRoom(waiting)
}

func (s *spyMemory) OnFreed(fn func()) {
	s.pool.OnFreed(fn)
}

// TestDynamicMemtableLimitStressAndRetryBound commits 2,400 entries (up to
// 399 KiB) across 8 shards while the pool limit drops from 128 MiB to 128 KiB
// and rises back. Every commit succeeds, peak memtable bytes stay within one
// entry per shard above the highest active limit, Take rejects whenever
// memtable bytes >= current limit, and total gate wait retries stay < 25,000.
func TestDynamicMemtableLimitStressAndRetryBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			shards       = 8
			total        = 2400
			perShard     = total / shards
			highLimit    = int64(128 << 20)
			lowLimit     = int64(128 << 10)
			memtableSize = int64(4 << 20)
			maxEntryLen  = int64(399 << 10)
			// liveKeys bounds the live rows of a store, which the checks of
			// the test build read whole again and again.
			liveKeys = 8
		)
		var limit atomic.Int64
		limit.Store(highLimit)
		pool := kv.NewPoolWithLimit(0, limit.Load)
		t.Cleanup(func() { _ = pool.Close() })
		spy := &spyMemory{pool: pool}
		g := gate.New(gate.Config{Memory: spy})
		t.Cleanup(g.Close)

		clk := clock.NewVirtual(clock.Real{})
		clk.Freeze()
		ex := backgroundtest.New(t, clk)
		stores := make([]*kv.EngineStore, shards)
		for i := range shards {
			s, err := kv.OpenWithMemtableSize(vfs.NewMem(), fmt.Sprintf("s%d", i), kv.Options{
				Clock:    clk,
				Group:    func([]byte) int { return 0 },
				Pool:     pool,
				Executor: ex,
			}, memtableSize)
			if err != nil {
				t.Fatalf("Open(s%d): %v", i, err)
			}
			stores[i] = s
			t.Cleanup(func() {
				if err := s.Close(); err != nil {
					t.Errorf("Close(s%d): %v", i, err)
				}
			})
		}

		payloads := [][]byte{
			bytes.Repeat([]byte("a"), 4<<10),
			bytes.Repeat([]byte("b"), 64<<10),
			bytes.Repeat([]byte("c"), 399<<10),
		}
		var (
			peakBytes atomic.Int64
			retries   atomic.Int64
			done      atomic.Int64
		)
		err := testworkers.Start(shards, func(id int) error {
			for j := range perShard {
				n := done.Add(1)
				switch n {
				case 400:
					limit.Store(lowLimit)
				case 1600:
					limit.Store(highLimit)
				}
				payload := payloads[(id+j)%len(payloads)]
				entryBytes := gate.EntryBytes(payload)
				for {
					full, rejected := g.Take(entryBytes).Get()
					if !rejected {
						break
					}
					retries.Add(1)
					g.Press()
					<-full.Opened
				}
				var b kv.Batch
				b.Set(fmt.Appendf(nil, "k%d-%d", id, j%liveKeys), payload)
				if err := stores[id].Write(&b); err != nil {
					g.Applied(entryBytes)
					return err
				}
				g.Applied(entryBytes)
				used := pool.Stats().MemtableBytes
				for {
					cur := peakBytes.Load()
					if used <= cur || peakBytes.CompareAndSwap(cur, used) {
						break
					}
				}
			}
			return nil
		}).Wait()
		if err != nil {
			t.Fatal(err)
		}
		slack := int64(shards) * (maxEntryLen + 64<<10)
		if got := peakBytes.Load(); got > highLimit+slack {
			t.Fatalf("peak memtable bytes = %d, want <= %d (limit %d + slack %d)", got, highLimit+slack, highLimit, slack)
		}
		if got := retries.Load(); got >= 25_000 {
			t.Fatalf("gate wait retries = %d, want < 25000", got)
		}
		if got := spy.acceptedWhileGE.Load(); got != 0 {
			t.Fatalf("Take accepted %d entries while memtableBytes >= current limit", got)
		}
		if got := spy.rejectedWhileGE.Load(); got == 0 {
			t.Fatal("expected Take to reject at least once while memtableBytes >= current limit")
		}
		if got := g.UnappliedBytes(); got != 0 {
			t.Fatalf("unappliedBytes after all commits applied = %d, want 0", got)
		}
	})
}
