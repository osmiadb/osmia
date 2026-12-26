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
		{b.Memtables(), budget / MemtablesDivisor, MemtablesFloorMax},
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

func TestMemtablesFloorByBudget(t *testing.T) {
	const mib = int64(1 << 20)
	for _, tc := range []struct {
		budget    int64
		wantShare int64
		wantFloor int64
	}{
		{budget: 0, wantShare: math.MaxInt64, wantFloor: math.MaxInt64},
		{budget: 64 * mib, wantShare: 32 * mib, wantFloor: 32 * mib},
		{budget: 128 * mib, wantShare: 32 * mib, wantFloor: 32 * mib},
		{budget: 256 * mib, wantShare: 64 * mib, wantFloor: 64 * mib},
		{budget: 512 * mib, wantShare: 128 * mib, wantFloor: 64 * mib},
		{budget: 1024 * mib, wantShare: 256 * mib, wantFloor: 64 * mib},
		{budget: 2048 * mib, wantShare: 512 * mib, wantFloor: 64 * mib},
	} {
		b := NewBudget(tc.budget)
		if got := b.Memtables().Limit(); got != tc.wantShare {
			t.Fatalf("budget %d: memtables limit with no reservation = %d, want %d", tc.budget, got, tc.wantShare)
		}
		if b != nil {
			r := b.Reservation()
			r.Set(tc.budget * 16)
			if got := b.Memtables().Limit(); got != tc.wantFloor {
				t.Fatalf("budget %d: memtables limit under huge reservation = %d, want floor %d", tc.budget, got, tc.wantFloor)
			}
			r.Close()
		}
	}
	b := NewBudget(512 * mib)
	r := b.Reservation()
	r.Set(64 * mib)
	got := b.Memtables().Limit()
	r.Close()
	if got < 88*mib || got > 89*mib {
		t.Fatalf("512 MiB budget with 64 MiB reservation: memtables limit = %d, want ~88.6 MiB", got)
	}
}

func TestHistoryLimitByBudget(t *testing.T) {
	const mib = int64(1 << 20)
	for _, n := range []int64{0, -1, math.MaxInt64} {
		b := NewBudget(n)
		if lim := b.HistoryLimit(); lim.IsSome() {
			t.Fatalf("NewBudget(%d).HistoryLimit() = %v, want None", n, lim)
		}
	}
	for _, tc := range []struct {
		budget int64
		want   int64
	}{
		{budget: 64 * mib, want: 16 * mib},
		{budget: 128 * mib, want: 16 * mib},
		{budget: 256 * mib, want: 32 * mib},
		{budget: 512 * mib, want: 64 * mib},
		{budget: 1024 * mib, want: 128 * mib},
		{budget: 2048 * mib, want: 256 * mib},
	} {
		b := NewBudget(tc.budget)
		got, ok := b.HistoryLimit().Get()
		if !ok || got != tc.want {
			t.Fatalf("budget %d: HistoryLimit() = (%d, %t), want (%d, true)", tc.budget, got, ok, tc.want)
		}
	}
	// A full 64 MiB history reservation at G = 512 MiB leaves ~88.6 MiB for memtables.
	b := NewBudget(512 * mib)
	histCap, ok := b.HistoryLimit().Get()
	if !ok {
		t.Fatal("512 MiB budget returned no HistoryLimit")
	}
	r := b.Reservation()
	r.Set(histCap)
	got := b.Memtables().Limit()
	r.Close()
	memShare := int64(128 * mib)
	pooled := int64(208 * mib)
	wantExact := memShare - int64(float64(memShare)*(float64(histCap)/float64(pooled)))
	if got != wantExact {
		t.Fatalf("512 MiB budget with full HistoryLimit (%d): memtables limit = %d, want %d (~88.6 MiB)", histCap, got, wantExact)
	}
}
