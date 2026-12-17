package memlimit

import (
	"math"
	"testing"
)

// TestNoBudgetHasNoLimit checks that each value that means no budget makes
// no Budget, whose pools have no limit and whose Accounts count nothing.
func TestNoBudgetHasNoLimit(t *testing.T) {
	for _, n := range []int64{0, -1, math.MaxInt64} {
		b := NewBudget(n)
		if b != nil {
			t.Fatalf("NewBudget(%d) = %v, want nil", n, b)
		}
		if got := b.Memtables().Limit(); got != math.MaxInt64 {
			t.Fatalf("the limit of a pool of no budget is %d, want math.MaxInt64", got)
		}
		a := b.Caches().Account()
		a.Add(1)
		a.Set(2)
		a.Close()
		b.Reservation().Add(1)
		if b.Reserved() != 0 || b.Caches().Used() != 0 || b.Caches().Over() {
			t.Fatal("no budget counts bytes")
		}
	}
}

// TestAReservationTakesFromEachPoolInProportion checks the parts of a budget
// of 2 GiB, the limits under reservations, the floors, and that a closed
// Account gives back its bytes and counts no more.
func TestAReservationTakesFromEachPoolInProportion(t *testing.T) {
	const budget = 2 << 30
	b := NewBudget(budget)
	pools := []struct {
		c     *Class
		share int64
		floor int64
	}{
		{b.Memtables(), budget / MemtablesDivisor, MemtablesFloor},
		{b.Chunks(), budget / ChunksDivisor, ChunksFloor},
		{b.Caches(), budget / CachesDivisor, CachesFloor},
	}
	var pooled int64
	for _, p := range pools {
		if got := p.c.Limit(); got != p.share {
			t.Fatalf("the limit with no reservation is %d, want %d", got, p.share)
		}
		pooled += p.share
	}
	r := b.Reservation()
	r.Add(pooled / 4)
	for _, p := range pools {
		if got, want := p.c.Limit(), p.share-p.share/4; got != want {
			t.Fatalf("the limit under a reservation of a quarter is %d, want %d", got, want)
		}
	}
	r.Set(pooled)
	for _, p := range pools {
		if got := p.c.Limit(); got != p.floor {
			t.Fatalf("the limit under a reservation of every pool is %d, want the floor %d", got, p.floor)
		}
	}
	r.Close()
	r.Add(1)
	if b.Reserved() != 0 {
		t.Fatalf("a closed reservation holds %d bytes, want 0", b.Reserved())
	}

	c := b.Caches()
	a1, a2 := c.Account(), c.Account()
	a1.Set(c.Limit())
	if c.Over() {
		t.Fatal("a pool at its limit is over it")
	}
	a2.Add(1)
	if !c.Over() || c.Used() != c.Limit()+1 {
		t.Fatalf("a pool with %d bytes over a limit of %d is not over it", c.Used(), c.Limit())
	}
	a2.Close()
	a2.Add(5)
	if c.Over() || c.Used() != c.Limit() {
		t.Fatalf("the pool holds %d bytes after the close of an Account, want %d", c.Used(), c.Limit())
	}
}
