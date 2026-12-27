package memlimit

import (
	"math"
	"regexp"
	"slices"
	"testing"
)

// TestUserRules verifies that every User in Users() has a unique non-empty
// snake_case metric label, a valid Kind, and the expected inventory counts.
func TestUserRules(t *testing.T) {
	labelRe := regexp.MustCompile(`^[a-z][a-z0-9_]*$`)
	seenNames := map[string]User{}
	seenUsers := map[User]bool{}
	var counted, uncounted int
	for u := range Users() {
		if seenUsers[u] {
			t.Fatalf("Users() yielded duplicate User %d", u)
		}
		seenUsers[u] = true
		r := u.Rule()
		if !labelRe.MatchString(r.Name) {
			t.Fatalf("User %d has invalid snake_case name %q", u, r.Name)
		}
		if prev, dup := seenNames[r.Name]; dup {
			t.Fatalf("User %d and User %d share name %q", prev, u, r.Name)
		}
		seenNames[r.Name] = u
		switch r.Kind {
		case Pooled, Reserved, Apart, Unbounded:
		default:
			t.Fatalf("User %d (%q) has invalid Kind %d", u, r.Name, r.Kind)
		}
		if r.Counted {
			counted++
		} else {
			uncounted++
		}
	}
	if counted != 10 || uncounted != 6 {
		t.Fatalf("Users() counted=%d uncounted=%d, want 10 and 6", counted, uncounted)
	}
}

// TestTheKindsOfTheUsers checks the relations between the Users and the Kinds
// that a Budget relies on: the Pooled Users are those of its three pools,
// CommitHistory alone is Reserved, and a User is not counted exactly when it
// is Unbounded.
func TestTheKindsOfTheUsers(t *testing.T) {
	byKind := map[Kind][]User{}
	for u := range Users() {
		r := u.Rule()
		byKind[r.Kind] = append(byKind[r.Kind], u)
		if r.Counted == (r.Kind == Unbounded) {
			t.Errorf("User %q of Kind %d has Counted %t, want Counted false exactly for Unbounded", r.Name, r.Kind, r.Counted)
		}
	}
	if want := []User{Memtables, ColumnarChunkCache, AdjudicatorCaches}; !slices.Equal(byKind[Pooled], want) {
		t.Errorf("the Pooled Users are %v, want %v", byKind[Pooled], want)
	}
	if want := []User{CommitHistory}; !slices.Equal(byKind[Reserved], want) {
		t.Errorf("the Reserved Users are %v, want %v", byKind[Reserved], want)
	}
}

// TestNoBudgetHasNoLimit checks that values meaning no budget return a non-nil
// Budget with HasLimit false, unlimited pools, and active Account/Used
// tracking, and that a nil Budget remains safe.
func TestNoBudgetHasNoLimit(t *testing.T) {
	for _, n := range []int64{0, -1, math.MaxInt64} {
		b := NewBudget(n)
		if b == nil {
			t.Fatalf("NewBudget(%d) = nil, want non-nil", n)
		}
		if b.HasLimit() {
			t.Fatalf("NewBudget(%d).HasLimit() = true, want false", n)
		}
		if lim := b.HistoryLimit(); lim.IsSome() {
			t.Fatalf("NewBudget(%d).HistoryLimit() = %v, want None", n, lim)
		}
		for _, c := range []*Class{b.Memtables(), b.Chunks(), b.Caches()} {
			if got := c.Limit(); got != math.MaxInt64 {
				t.Fatalf("NewBudget(%d): pool limit = %d, want math.MaxInt64", n, got)
			}
			if c.OverPart(1) {
				t.Fatalf("NewBudget(%d): OverPart(1) = true, want false", n)
			}
		}
		for u := range Users() {
			a := b.Account(u)
			if a == nil {
				t.Fatalf("NewBudget(%d).Account(%d) = nil, want non-nil", n, u)
			}
			a.Add(10)
			if got := b.Used(u); got != 10 {
				t.Fatalf("NewBudget(%d).Used(%s) after Add(10) = %d, want 10", n, u.Rule().Name, got)
			}
			a.Set(25)
			if got := b.Used(u); got != 25 {
				t.Fatalf("NewBudget(%d).Used(%s) after Set(25) = %d, want 25", n, u.Rule().Name, got)
			}
			if u.Rule().Kind == Reserved && b.Reserved() != 25 {
				t.Fatalf("NewBudget(%d).Reserved() = %d, want 25", n, b.Reserved())
			}
			a.Close()
			a.Add(5)
			a.Set(5)
			if got := b.Used(u); got != 0 {
				t.Fatalf("NewBudget(%d).Used(%s) after Close = %d, want 0", n, u.Rule().Name, got)
			}
		}
		if b.Reserved() != 0 || b.Caches().Used() != 0 || b.Memtables().Used() != 0 || b.Chunks().Used() != 0 {
			t.Fatalf("NewBudget(%d): non-zero bytes after closing all Accounts", n)
		}
	}
	var nb *Budget
	if nb.HasLimit() || nb.Used(Memtables) != 0 || nb.Reserved() != 0 || nb.Caches().OverPart(1) {
		t.Fatal("nil Budget reported active state")
	}
	na := nb.Account(Memtables)
	na.Add(1)
	na.Close()
}

// TestBudgetKindsAt512MiB checks that at 512 MiB, Apart and Unbounded accounts
// track bytes without shrinking any pool, Reserved (CommitHistory) shrinks the
// pools proportionally, and Pooled accounts match their Class totals.
func TestBudgetKindsAt512MiB(t *testing.T) {
	const mib = int64(1 << 20)
	const budget = 512 * mib
	b := NewBudget(budget)
	if !b.HasLimit() {
		t.Fatal("NewBudget(512 MiB).HasLimit() = false, want true")
	}
	wantMem, wantChunks, wantCaches := int64(128*mib), int64(16*mib), int64(64*mib)
	if b.Memtables().Limit() != wantMem || b.Chunks().Limit() != wantChunks || b.Caches().Limit() != wantCaches {
		t.Fatalf("initial limits = (%d, %d, %d), want (%d, %d, %d)",
			b.Memtables().Limit(), b.Chunks().Limit(), b.Caches().Limit(), wantMem, wantChunks, wantCaches)
	}
	var nonRes []*Account
	for u := range Users() {
		k := u.Rule().Kind
		if k != Apart && k != Unbounded {
			continue
		}
		a := b.Account(u)
		a.Add(budget)
		nonRes = append(nonRes, a)
		if got := b.Used(u); got != budget {
			t.Fatalf("Used(%s) = %d, want %d", u.Rule().Name, got, budget)
		}
	}
	if b.Reserved() != 0 {
		t.Fatalf("Reserved() after Apart/Unbounded Adds = %d, want 0", b.Reserved())
	}
	if b.Memtables().Limit() != wantMem || b.Chunks().Limit() != wantChunks || b.Caches().Limit() != wantCaches {
		t.Fatalf("Apart/Unbounded shrunk pools: got (%d, %d, %d), want (%d, %d, %d)",
			b.Memtables().Limit(), b.Chunks().Limit(), b.Caches().Limit(), wantMem, wantChunks, wantCaches)
	}
	histCap, ok := b.HistoryLimit().Get()
	if !ok || histCap != 64*mib {
		t.Fatalf("HistoryLimit() = (%d, %t), want (%d, true)", histCap, ok, 64*mib)
	}
	hist := b.Account(CommitHistory)
	hist.Set(histCap)
	pooled := wantMem + wantChunks + wantCaches
	wantAfter := func(share int64) int64 {
		return share - int64(float64(share)*(float64(histCap)/float64(pooled)))
	}
	if b.Used(CommitHistory) != histCap || b.Reserved() != histCap {
		t.Fatalf("CommitHistory Used=%d Reserved=%d, want %d", b.Used(CommitHistory), b.Reserved(), histCap)
	}
	if b.Memtables().Limit() != wantAfter(wantMem) || b.Chunks().Limit() != wantAfter(wantChunks) || b.Caches().Limit() != wantAfter(wantCaches) {
		t.Fatalf("limits under full HistoryLimit = (%d, %d, %d), want (%d, %d, %d)",
			b.Memtables().Limit(), b.Chunks().Limit(), b.Caches().Limit(),
			wantAfter(wantMem), wantAfter(wantChunks), wantAfter(wantCaches))
	}
	for _, p := range []struct {
		u User
		c *Class
		n int64
	}{
		{Memtables, b.Memtables(), 1024},
		{ColumnarChunkCache, b.Chunks(), 2048},
		{AdjudicatorCaches, b.Caches(), 4096},
	} {
		a := b.Account(p.u)
		a.Set(p.n)
		if b.Used(p.u) != p.n || p.c.Used() != p.n {
			t.Fatalf("pool %s Used=(%d, %d), want %d", p.u.Rule().Name, b.Used(p.u), p.c.Used(), p.n)
		}
		a.Close()
	}
	hist.Close()
	for _, a := range nonRes {
		a.Close()
	}
	if b.Reserved() != 0 || b.Memtables().Limit() != wantMem || b.Chunks().Limit() != wantChunks || b.Caches().Limit() != wantCaches {
		t.Fatalf("limits did not recover after Close: reserved=%d limits=(%d, %d, %d)",
			b.Reserved(), b.Memtables().Limit(), b.Chunks().Limit(), b.Caches().Limit())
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
	r := b.Account(CommitHistory)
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
	a1, a2 := b.Account(AdjudicatorCaches), b.Account(AdjudicatorCaches)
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
	b := NewBudget(64 << 20)
	c := b.Caches()
	idle, busy, third := b.Account(AdjudicatorCaches), b.Account(AdjudicatorCaches), b.Account(AdjudicatorCaches)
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
		b := NewBudget(64 << 20)
		c := b.Caches()
		idle := b.Account(AdjudicatorCaches)
		idle.Set(c.Limit())
		rest := make([]*Account, owners-1)
		for i := range rest {
			rest[i] = b.Account(AdjudicatorCaches)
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
		if b.HasLimit() {
			r := b.Account(CommitHistory)
			r.Set(tc.budget * 16)
			if got := b.Memtables().Limit(); got != tc.wantFloor {
				t.Fatalf("budget %d: memtables limit under huge reservation = %d, want floor %d", tc.budget, got, tc.wantFloor)
			}
			r.Close()
		}
	}
	b := NewBudget(512 * mib)
	r := b.Account(CommitHistory)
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
	r := b.Account(CommitHistory)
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
