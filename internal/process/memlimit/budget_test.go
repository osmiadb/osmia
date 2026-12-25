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
		if b.Reserved() != 0 || b.Caches().Used() != 0 || b.Caches().OverPart(1) {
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
	if c.OverPart(c.Limit()) || c.Used() != c.Limit() {
		t.Fatalf("a pool at its limit %d holds %d bytes or asks an owner to give back", c.Limit(), c.Used())
	}
	a2.Add(1)
	if !c.OverPart(c.Limit()) || c.Used() != c.Limit()+1 {
		t.Fatalf("a pool with %d bytes over a limit of %d does not ask an owner over its part to give back", c.Used(), c.Limit())
	}
	a2.Close()
	a2.Add(5)
	if c.OverPart(c.Limit()) || c.Used() != c.Limit() {
		t.Fatalf("the pool holds %d bytes after the close of an Account, want %d", c.Used(), c.Limit())
	}
}

// TestOverPartWithNoOpenAccountAndBytesOverLimit checks that OverPart does
// not divide by zero when Account.Close decrements open before subtracting
// bytes, so open is 0 while Used is still over Limit.
func TestOverPartWithNoOpenAccountAndBytesOverLimit(t *testing.T) {
	c := NewBudget(64 << 20).Caches()
	limit := c.Limit()
	c.used.bytes.Store(limit + 1)
	if c.used.open.Load() != 0 {
		t.Fatalf("open = %d, want 0", c.used.open.Load())
	}
	if c.OverPart(limit) || !c.OverPart(limit+1) {
		t.Fatalf("with open 0 and Used %d over Limit %d, OverPart(limit) = %t and OverPart(limit+1) = %t, want false and true",
			c.Used(), limit, c.OverPart(limit), c.OverPart(limit+1))
	}
}

// TestAnOwnerWithinItsPartGivesNothingBack checks that an owner has to give
// bytes back only while the pool is over its limit and the owner holds more
// than the limit divided by the number of the open Accounts.
func TestAnOwnerWithinItsPartGivesNothingBack(t *testing.T) {
	var none *Class
	if none.OverPart(math.MaxInt64) {
		t.Fatal("an owner of no pool has to give bytes back")
	}
	c := NewBudget(64 << 20).Caches()
	idle, busy, third := c.Account(), c.Account(), c.Account()
	part := c.Limit() / 3
	idle.Set(c.Limit())
	if c.OverPart(c.Limit()) {
		t.Fatal("an owner has to give bytes back to a pool at its limit")
	}
	busy.Set(part)
	if c.OverPart(part) || !c.OverPart(part+1) || !c.OverPart(c.Limit()) {
		t.Fatalf("over the limit of %d with 3 owners, %d, %d, and %d bytes over their part: %t, %t, and %t, want false, true, and true",
			c.Limit(), part, part+1, c.Limit(), c.OverPart(part), c.OverPart(part+1), c.OverPart(c.Limit()))
	}
	third.Close()
	third.Close()
	if c.OverPart(c.Limit()/2) || !c.OverPart(c.Limit()/2+1) {
		t.Fatal("the part of an owner is not half of the limit after one of 3 Accounts closed")
	}
	idle.Close()
	busy.Close()
	if c.OverPart(1) {
		t.Fatal("an owner has to give bytes back to a pool with no open Account")
	}
}

// TestThePartsOfThePoolPassItsLimitByOneLimitAtMost fills the pool with one
// owner that then adds nothing, and lets every other owner add bytes and give
// back what is over its part. Each keeps nearly its part, and the pool holds
// less than two times its limit, for every number of owners.
func TestThePartsOfThePoolPassItsLimitByOneLimitAtMost(t *testing.T) {
	const step = 1 << 10
	for _, owners := range []int64{2, 3, 30, 198} {
		c := NewBudget(64 << 20).Caches()
		idle := c.Account()
		idle.Set(c.Limit())
		rest := make([]*Account, owners-1)
		for i := range rest {
			rest[i] = c.Account()
		}
		for _, a := range rest {
			held := int64(0)
			for range 2 * c.Limit() / owners / step {
				held += step
				a.Set(held)
				for c.OverPart(held) {
					held -= step
					a.Set(held)
				}
			}
			if part := c.Limit() / owners; held > part || held <= part-step {
				t.Fatalf("one of %d owners keeps %d bytes, want its part %d, less a step at most", owners, held, part)
			}
		}
		if c.Used() >= 2*c.Limit() {
			t.Fatalf("%d owners hold %d bytes in a pool with the limit %d, want less than two times the limit", owners, c.Used(), c.Limit())
		}
	}
}
