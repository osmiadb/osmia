package columnar

import (
	"crypto/sha256"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"

	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// sizedBlock returns a block that counts for about size bytes in a cache.
func sizedBlock(size int) *block {
	b := &block{}
	if extra := size - blockOverhead; extra > 0 {
		b.strData = make([]byte, extra)
	}
	return b
}

func keyOf(part byte, rg uint32, col uint64) cacheKey {
	return cacheKey{part: [sha256.Size]byte{part}, rowGroup: rg, col: col}
}

// held returns the bytes of the chunks that the shards hold, by walking
// them. It locks all the shards at once, so that the sum is one state of the
// cache while puts move chunks between shards. A ChunkCache holds at most one
// lock of a shard at a time, so this cannot deadlock with it.
func held(c *ChunkCache) (int64, int) {
	for i := range c.shards {
		c.shards[i].mu.Lock()
	}
	defer func() {
		for i := range c.shards {
			c.shards[i].mu.Unlock()
		}
	}()
	var total int64
	n := 0
	for i := range c.shards {
		s := &c.shards[i]
		for e := s.order.Front(); e != nil; e = e.Next() {
			total += e.Value.(*cacheItem).size
			n++
		}
		if s.order.Len() != len(s.items) {
			panic("a shard of the cache lists other chunks than its map")
		}
	}
	return total, n
}

// TestTheCacheKeepsItsBoundAndDropsTheOldest fills a cache past its
// capacity, and checks that it holds at most its capacity, that it keeps a
// chunk that was just used, and that Bytes counts the chunks that it holds.
func TestTheCacheKeepsItsBoundAndDropsTheOldest(t *testing.T) {
	const capacity = 64 << 10
	c := NewChunkCache(capacity)
	size := 4 << 10
	hot := keyOf(0, 0, 0)
	c.put(hot, sizedBlock(size))
	for i := range 100 {
		if c.get(hot) == nil {
			t.Fatalf("after %d puts the cache dropped the chunk that each step uses", i)
		}
		c.put(keyOf(1, uint32(i), 1), sizedBlock(size))
		total, _ := held(c)
		if c.Bytes() > capacity || c.Bytes() != total {
			t.Fatalf("after %d puts the cache counts %d bytes and holds %d, with a capacity of %d", i+1, c.Bytes(), total, capacity)
		}
	}
	if c.get(keyOf(1, 0, 1)) != nil {
		t.Error("the cache keeps the oldest chunk after 100 puts")
	}
	if c.get(keyOf(1, 99, 1)) == nil {
		t.Error("the cache dropped the newest chunk")
	}
	if c.Bytes() < capacity-int64(2*size) {
		t.Errorf("the cache holds %d bytes of a capacity of %d after it filled", c.Bytes(), capacity)
	}
}

// TestALargeChunkDoesNotEmptyTheCache puts a chunk of more than a quarter of
// the capacity, and checks that the cache does not keep it and keeps the
// other chunks.
func TestALargeChunkDoesNotEmptyTheCache(t *testing.T) {
	const capacity = 64 << 10
	c := NewChunkCache(capacity)
	for i := range 10 {
		c.put(keyOf(1, uint32(i), 1), sizedBlock(4<<10))
	}
	before := c.Bytes()
	c.put(keyOf(2, 0, 0), sizedBlock(capacity/4+1))
	if c.get(keyOf(2, 0, 0)) != nil || c.Bytes() != before {
		t.Errorf("the cache keeps a chunk of more than a quarter of its capacity: %d bytes before, %d after", before, c.Bytes())
	}
	c.put(keyOf(2, 1, 0), sizedBlock(capacity/4))
	if c.get(keyOf(2, 1, 0)) == nil {
		t.Error("the cache does not keep a chunk of a quarter of its capacity")
	}
	for i := range 10 {
		if c.get(keyOf(1, uint32(i), 1)) == nil {
			t.Fatalf("a chunk of a quarter of the capacity dropped the chunk %d, with room for both", i)
		}
	}
}

// TestTheCacheKeepsItsBoundUnderConcurrentUse runs gets and puts on several
// goroutines, and checks the bound and the count after they end.
func TestTheCacheKeepsItsBoundUnderConcurrentUse(t *testing.T) {
	const capacity = 256 << 10
	c := NewChunkCache(capacity)
	err := testworkers.Each(8, func(w int) error {
		r := rand.New(rand.NewPCG(uint64(w), 1))
		for range 2000 {
			k := keyOf(byte(r.IntN(4)), uint32(r.IntN(64)), uint64(r.IntN(8)))
			if b := c.get(k); b != nil && b.memSize() < int64(blockOverhead) {
				return fmt.Errorf("the cache gave a chunk of %d bytes", b.memSize())
			}
			c.put(k, sizedBlock(1<<10+r.IntN(8<<10)))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	total, n := held(c)
	if c.Bytes() != total || total > capacity || n == 0 {
		t.Errorf("after concurrent use the cache counts %d bytes and holds %d in %d chunks, with a capacity of %d", c.Bytes(), total, n, capacity)
	}
}

// TestConcurrentPutsKeepTheBound stops each of eight puts of a quarter of
// the capacity at its end, until all eight have come there. The cache must
// hold at most its capacity at each stop.
func TestConcurrentPutsKeepTheBound(t *testing.T) {
	const capacity = 64 << 10
	const puts = 8
	c := NewChunkCache(capacity)
	var mu sync.Mutex
	arrived := 0
	var most, mostHeld int64
	all := make(chan struct{})
	c.afterPut = func() {
		total, _ := held(c)
		mu.Lock()
		most, mostHeld = max(most, c.Bytes()), max(mostHeld, total)
		arrived++
		if arrived == puts {
			close(all)
		}
		mu.Unlock()
		<-all
	}
	err := testworkers.Start(puts, func(i int) error {
		c.put(keyOf(byte(i), 0, 0), sizedBlock(capacity/4))
		return nil
	}).Wait()
	if err != nil {
		t.Fatal(err)
	}
	if most > capacity || mostHeld > capacity {
		t.Errorf("during %d puts of %d bytes the cache counted %d bytes and held %d, with a capacity of %d", puts, capacity/4, most, mostHeld, capacity)
	}
	total, n := held(c)
	if c.Bytes() != total || n == 0 {
		t.Errorf("after the puts the cache counts %d bytes and holds %d in %d chunks", c.Bytes(), total, n)
	}
}

// TestAPooledCacheFollowsTheLimitOfItsPool fills a cache whose capacity is
// the limit of its pool in a budget of the node. A reservation of the budget
// lowers the limit, and the next put drops chunks until the cache fits it.
func TestAPooledCacheFollowsTheLimitOfItsPool(t *testing.T) {
	b := memlimit.NewBudget(256 << 20)
	pool := b.Chunks()
	c := NewPooledChunkCache(b)
	if c.limit() != 8<<20 {
		t.Fatalf("the capacity is %d, want the limit of the pool %d", c.limit(), 8<<20)
	}
	size := 256 << 10
	for i := range 64 {
		c.put(keyOf(1, uint32(i), 0), sizedBlock(size))
	}
	if got, _ := held(c); got < 6<<20 {
		t.Fatalf("the cache holds %d bytes, want most of its capacity", got)
	}
	r := b.Account(memlimit.CommitHistory)
	r.Add(1 << 40)
	c.put(keyOf(2, 0, 0), sizedBlock(size))
	if got, _ := held(c); got > pool.Limit() || c.Bytes() != got {
		t.Fatalf("under a reservation the cache holds %d bytes (Bytes %d), want at most the limit %d", got, c.Bytes(), pool.Limit())
	}
	if c.get(keyOf(2, 0, 0)) == nil {
		t.Fatal("the cache dropped the chunk that it put")
	}
	r.Close()
}

// TestPooledChunkCacheAccountMatchesBytes verifies that Used(ColumnarChunkCache)
// equals ChunkCache.Bytes() after puts and evictions under both a finite
// budget and NewBudget(0), and drops to 0 on Close.
func TestPooledChunkCacheAccountMatchesBytes(t *testing.T) {
	for _, tc := range []struct {
		name      string
		budget    int64
		wantLimit int64
		wantHas   bool
		chunkSize int
		puts      int
	}{
		{name: "limited_256MiB", budget: 256 << 20, wantLimit: 8 << 20, wantHas: true, chunkSize: 1536 << 10, puts: 7},
		{name: "unlimited_0", budget: 0, wantLimit: DefaultCacheBytes, wantHas: false, chunkSize: 12 << 20, puts: 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := memlimit.NewBudget(tc.budget)
			if b.HasLimit() != tc.wantHas {
				t.Fatalf("HasLimit() = %t, want %t", b.HasLimit(), tc.wantHas)
			}
			c := NewPooledChunkCache(b)
			if got := c.limit(); got != tc.wantLimit {
				t.Fatalf("limit() = %d, want %d", got, tc.wantLimit)
			}
			var inserted int64
			for i := range tc.puts {
				blk := sizedBlock(tc.chunkSize)
				inserted += blk.memSize()
				c.put(keyOf(1, uint32(i), 0), blk)
				if got, want := b.Used(memlimit.ColumnarChunkCache), c.Bytes(); got != want {
					t.Fatalf("after put %d: Used(ColumnarChunkCache) = %d, ChunkCache.Bytes() = %d", i, got, want)
				}
			}
			total, _ := held(c)
			if c.Bytes() >= inserted {
				t.Fatalf("expected eviction after %d puts: bytes=%d inserted=%d", tc.puts, c.Bytes(), inserted)
			}
			if got := b.Used(memlimit.ColumnarChunkCache); got != c.Bytes() || got != total || got > tc.wantLimit {
				t.Fatalf("after evictions: Used=%d Bytes=%d held=%d limit=%d", got, c.Bytes(), total, tc.wantLimit)
			}
			c.Close()
			if got := b.Used(memlimit.ColumnarChunkCache); got != 0 {
				t.Fatalf("after Close: Used(ColumnarChunkCache) = %d, want 0", got)
			}
		})
	}
}

// TestADuplicatePutGivesBackItsBytes puts a key while another put of the same
// key is between the lookup of the key and the reservation of its bytes, so
// that the second put finds the key in its shard after it reserved.
func TestADuplicatePutGivesBackItsBytes(t *testing.T) {
	b := memlimit.NewBudget(256 << 20)
	c := NewPooledChunkCache(b)
	defer c.Close()
	blk := sizedBlock(256 << 10)
	c.beforeReserve = func() {
		c.beforeReserve = nil
		c.put(keyOf(1, 0, 0), blk)
	}
	c.put(keyOf(1, 0, 0), blk)
	total, n := held(c)
	if n != 1 || total != blk.memSize() {
		t.Fatalf("the cache holds %d bytes in %d chunks, want one chunk of %d bytes", total, n, blk.memSize())
	}
	if used := b.Used(memlimit.ColumnarChunkCache); c.Bytes() != total || used != total {
		t.Fatalf("Bytes() = %d and Used(ColumnarChunkCache) = %d, want the %d bytes that the cache holds", c.Bytes(), used, total)
	}
}

// TestACacheWithNoPoolHasTheDefaultCapacity checks the capacity of a pooled
// cache of a node with no budget.
func TestACacheWithNoPoolHasTheDefaultCapacity(t *testing.T) {
	if got := NewPooledChunkCache(nil).limit(); got != DefaultCacheBytes {
		t.Fatalf("the capacity is %d, want %d", got, DefaultCacheBytes)
	}
}
