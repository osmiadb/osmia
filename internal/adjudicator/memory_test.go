package adjudicator

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/process/memlimit"
)

// TestTheBitmapCacheKeepsThePoolOfTheCachesOfTheNode fills the bitmap cache
// within its own bound and within the pool of the caches of the node. When
// the other shards fill the pool, the next put lets go of the least recently
// used entries down to the entry that it puts, and raises the floor. The
// Account of the cache holds its bytes, and gives them back at its close.
func TestTheBitmapCacheKeepsThePoolOfTheCachesOfTheNode(t *testing.T) {
	b := memlimit.NewBudget(64 << 20)
	pool := b.Caches()
	c := newBitmapCache(0, 1<<30)
	c.pool, c.mem = pool, pool.Account()
	data := bytes.Repeat([]byte{1}, 64<<10)
	put := func(i int) {
		c.mu.Lock()
		c.putLocked(fmt.Sprintf("chunk-%03d", i), data, logentry.LSN(i+1))
		c.mu.Unlock()
	}
	for i := range 64 {
		put(i)
	}
	if len(c.entries) != 64 || pool.Used() != c.bytes {
		t.Fatalf("the cache holds %d entries, and the pool %d of its %d bytes, want 64 and all", len(c.entries), pool.Used(), c.bytes)
	}
	others := pool.Account()
	others.Add(pool.Limit())
	put(64)
	if len(c.entries) != 1 || c.head.key != "chunk-064" || c.floor != 64 || pool.Used() != pool.Limit()+c.bytes {
		t.Fatalf("under the pressure of the pool the cache holds %d entries (head %q), floor %d, and the pool %d bytes, want the new entry alone, floor 64, and %d",
			len(c.entries), c.head.key, c.floor, pool.Used(), pool.Limit()+c.bytes)
	}
	others.Close()
	c.mem.Close()
	if pool.Used() != 0 {
		t.Fatalf("the pool holds %d bytes after the close of its Accounts, want 0", pool.Used())
	}
}

// TestStopWaitingGivesBackTheMemoryOfTheAdjudicator commits writes, so that
// the history holds a reservation of the budget of the node, and checks that
// StopWaiting gives back the reservation and the bytes of the caches.
func TestStopWaitingGivesBackTheMemoryOfTheAdjudicator(t *testing.T) {
	b := memlimit.NewBudget(64 << 20)
	a := Start(Config{Journal: newJournal(0), Clock: fixedClock{}, Memory: b})
	for i := range 10 {
		req := Request{Snapshot: logentry.LSN(i), Writes: []Range{Point(fmt.Appendf(nil, "k%d", i))}, Mutations: puts("v")}
		if ans := commit(t, a, req); ans.Kind != Committed {
			t.Fatalf("commit %d: %+v, want Committed", i, ans)
		}
	}
	if got, want := b.Reserved(), a.hist.memoryLocked(); got != want || got == 0 {
		t.Fatalf("the reservation holds %d bytes, want the memory of the history %d", got, want)
	}
	a.StopWaiting()
	if b.Reserved() != 0 || b.Caches().Used() != 0 {
		t.Fatalf("after StopWaiting the budget holds %d reserved and %d cached bytes, want 0", b.Reserved(), b.Caches().Used())
	}
}
