package adjudicator

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/memlimit"
)

// pooledBitmapCache returns a bitmapCache in pool with no bound of its own
// that matters, and a put of a chunk of 64 KiB with the LSN lsn into it.
// applied is the Config.WaitApplied of the cache, as a predicate.
func pooledBitmapCache(b *memlimit.Budget, applied func(logentry.LSN) bool) (c *bitmapCache, put func(lsn logentry.LSN)) {
	bc := newBitmapCache(0, 1<<30)
	c = &bc
	c.pool, c.mem, c.applied = b.Caches(), b.Account(memlimit.AdjudicatorCaches), applied
	data := bytes.Repeat([]byte{1}, 64<<10)
	return c, func(lsn logentry.LSN) {
		c.mu.Lock()
		c.putLocked(fmt.Sprintf("chunk-%03d", lsn), data, lsn)
		c.mu.Unlock()
	}
}

// TestTheBitmapCacheKeepsItsPartOfThePoolOfTheCachesOfTheNode fills the
// bitmap cache within its own bound and within the pool of the caches of the
// node. When the other shards fill the pool, the next put lets go of the
// least recently used entries down to the part of the cache, which is half of
// the limit for two Accounts, and raises the floor. The Account of the cache
// holds its bytes, and gives them back at its close.
func TestTheBitmapCacheKeepsItsPartOfThePoolOfTheCachesOfTheNode(t *testing.T) {
	b := memlimit.NewBudget(64 << 20)
	pool := b.Caches()
	c, put := pooledBitmapCache(b, func(logentry.LSN) bool { return true })
	for i := range 64 {
		put(logentry.LSN(i + 1))
	}
	if len(c.entries) != 64 || pool.Used() != c.bytes {
		t.Fatalf("the cache holds %d entries, and the pool %d of its %d bytes, want 64 and all", len(c.entries), pool.Used(), c.bytes)
	}
	others := b.Account(memlimit.AdjudicatorCaches)
	others.Add(pool.Limit())
	put(65)
	want := int(pool.Limit() / 2 / c.head.size)
	if want >= 64 || len(c.entries) != want || c.head.key != "chunk-065" || c.floor != logentry.LSN(65-want) || pool.Used() != pool.Limit()+c.bytes {
		t.Fatalf("under the pressure of the pool the cache holds %d entries (head %q), floor %d, and the pool %d bytes, want the last %d entries, floor %d, and %d",
			len(c.entries), c.head.key, c.floor, pool.Used(), want, 65-want, pool.Limit()+c.bytes)
	}
	others.Close()
	c.mem.Close()
	if pool.Used() != 0 {
		t.Fatalf("the pool holds %d bytes after the close of its Accounts, want 0", pool.Used())
	}
}

// TestThePoolKeepsTheNewestChunkOverThePart opens enough Accounts that a
// single chunk is larger than the part of the cache, fills the pool with
// another owner, and checks that the cache keeps its newest chunk even when
// every chunk counts as applied.
func TestThePoolKeepsTheNewestChunkOverThePart(t *testing.T) {
	const extra = 197
	b := memlimit.NewBudget(64 << 20)
	pool := b.Caches()
	c, put := pooledBitmapCache(b, func(logentry.LSN) bool { return true })
	for range extra {
		b.Account(memlimit.AdjudicatorCaches)
	}
	b.Account(memlimit.AdjudicatorCaches).Add(pool.Limit())
	part := pool.Limit() / (extra + 2)
	put(1)
	put(2)
	if len(c.entries) != 1 || c.head == nil || c.head.size <= part || c.head.lsn != 2 || c.floor != 1 {
		t.Fatalf("the cache holds %d entries (head present=%t, floor %d, part %d), want only the newest chunk (lsn 2, larger than part) and floor 1",
			len(c.entries), c.head != nil, c.floor, part)
	}
}

// TestBitmapCacheKeepsMaxBytesForUnappliedChunks fills the pool with another
// owner and puts chunks whose entries are not applied past maxBytes. The
// cache still evicts the least recently used chunks to stay within maxBytes,
// while keeping the unapplied chunks that fit within maxBytes.
func TestBitmapCacheKeepsMaxBytesForUnappliedChunks(t *testing.T) {
	const extra = 197
	b := memlimit.NewBudget(64 << 20)
	pool := b.Caches()
	data := bytes.Repeat([]byte{1}, 64<<10)
	sz := bitmapEntrySize("chunk-001", data)
	maxBytes := 3 * sz
	bc := newBitmapCache(0, maxBytes)
	c := &bc
	c.pool, c.mem, c.applied = pool, b.Account(memlimit.AdjudicatorCaches), func(logentry.LSN) bool { return false }
	for range extra {
		b.Account(memlimit.AdjudicatorCaches)
	}
	b.Account(memlimit.AdjudicatorCaches).Add(pool.Limit())
	for i := range 5 {
		lsn := logentry.LSN(i + 1)
		c.mu.Lock()
		c.putLocked(fmt.Sprintf("chunk-%03d", lsn), data, lsn)
		c.mu.Unlock()
	}
	if c.bytes > maxBytes || len(c.entries) != 3 || c.floor != 2 {
		t.Fatalf("with unapplied chunks, the cache holds %d entries and %d bytes (floor %d), want 3 entries, at most %d bytes, and floor 2",
			len(c.entries), c.bytes, c.floor, maxBytes)
	}
}

// TestThePoolTakesNoChunkThatTheShardHasNotApplied fills the pool with
// another owner, and puts entries over the part of the bitmap cache while the
// State Machine applied only the first LSNs. The cache lets go of the
// entries of those LSNs alone, so its floor stays at the last applied LSN or
// below it, and of the other entries over its part once they are applied.
func TestThePoolTakesNoChunkThatTheShardHasNotApplied(t *testing.T) {
	b := memlimit.NewBudget(64 << 20)
	pool := b.Caches()
	applied := logentry.LSN(10)
	c, put := pooledBitmapCache(b, func(lsn logentry.LSN) bool { return lsn <= applied })
	b.Account(memlimit.AdjudicatorCaches).Add(pool.Limit())
	for i := range 100 {
		put(logentry.LSN(i + 1))
	}
	if len(c.entries) != 90 || c.floor != 10 {
		t.Fatalf("with the LSNs up to 10 applied, the cache holds %d of 100 entries, and its floor is %d, want 90 and 10", len(c.entries), c.floor)
	}
	applied = 100
	put(101)
	if want := int(pool.Limit() / 2 / c.head.size); len(c.entries) != want {
		t.Fatalf("after the apply the cache holds %d entries, want the %d of its part", len(c.entries), want)
	}
}

// TestTheBytesOfOtherShardsDropNoMemberOfTheSchedulers fills the pool with
// another owner. The schedulers of the Consumers keep the tenants with events
// that wait while they fit in their part of the pool, and drop them, so that
// the Consumer walks the KV Store, only when the schedulers hold more.
func TestTheBytesOfOtherShardsDropNoMemberOfTheSchedulers(t *testing.T) {
	b := memlimit.NewBudget(64 << 20)
	pool := b.Caches()
	cs := newConsumers(nil, nil, 0)
	cs.maxBytes = 1 << 30
	cs.pool, cs.mem = pool, b.Account(memlimit.AdjudicatorCaches)
	b.Account(memlimit.AdjudicatorCaches).Add(pool.Limit())
	s := cs.sched(1)
	part := pool.Limit() / 2
	n := 0
	for cs.bytes < part*9/10 {
		cs.setLag(s, fmt.Sprintf("tenant-%08d", n), true)
		n++
		if s.overflow || len(s.members) != n {
			t.Fatalf("the scheduler with %d tenants in %d of the %d bytes of its part holds %d members (overflow %t), want all", n, cs.bytes, part, len(s.members), s.overflow)
		}
	}
	for range n {
		cs.setLag(s, fmt.Sprintf("tenant-%08d", n), true)
		n++
	}
	if !s.overflow || cs.bytes > part {
		t.Fatalf("the scheduler with %d tenants holds %d bytes (overflow %t), want an overflow, and at most the part %d", n, cs.bytes, s.overflow, part)
	}
}

// lateShard is the Journal and the state of a shard whose syncs take time. A
// sync, which syncLate runs, commits and applies the entries that the Journal
// took before its end. A read of the state at an LSN waits for the sync that
// applies it.
type lateShard struct {
	*journal
	// state reads the entries that a sync applied.
	state *chunkStore
	// wake holds a token when the Journal took an entry since syncLate last
	// began a sync.
	wake chan struct{}

	mu sync.Mutex
	// moved closes at the end of the next sync.
	moved chan struct{}
	// syncs is the number of the syncs that applied an entry, and waited the
	// number of the reads that waited for one.
	syncs, waited int
}

func newLateShard() *lateShard {
	return &lateShard{journal: newJournal(0), state: newChunkStore(newJournal(0)), wake: make(chan struct{}, 1), moved: make(chan struct{})}
}

func (s *lateShard) Append(ctx context.Context, data []byte) (logentry.Appended, error) {
	res, err := s.journal.Append(ctx, data)
	select {
	case s.wake <- struct{}{}:
	default:
	}
	return res, err
}

// lastOf returns the last LSN of j.
func lastOf(j *journal) logentry.LSN {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.last
}

// syncLate runs the syncs of s until s.wake closes. A sync ends only when
// every other goroutine of the bubble waits, so it takes every entry that
// needs no later sync.
func syncLate(s *lateShard) {
	for range s.wake {
		synctest.Wait()
		s.sync()
	}
}

// sync commits and applies the entries that the Journal took.
func (s *lateShard) sync() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.journal.mu.Lock()
	defer s.journal.mu.Unlock()
	s.state.j.mu.Lock()
	defer s.state.j.mu.Unlock()
	if s.state.j.last < s.last {
		s.syncs++
	}
	for lsn := s.state.j.last + 1; lsn <= s.last; lsn++ {
		s.state.j.entries[lsn] = s.entries[lsn]
		s.state.j.last = lsn
	}
	close(s.moved)
	s.moved = make(chan struct{})
}

// next returns the channel that closes at the end of the next sync.
func (s *lateShard) next() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.moved
}

func (s *lateShard) WaitCommitted(_ context.Context, tk logentry.Ticket) error {
	for {
		moved := s.next()
		if lastOf(s.state.j) >= tk.LSN() {
			return nil
		}
		<-moved
	}
}

// waitRead waits until a sync applied the entry at from.
func (s *lateShard) waitRead(from logentry.LSN) {
	for first := true; ; first = false {
		moved := s.next()
		if lastOf(s.state.j) >= from {
			return
		}
		if first {
			s.mu.Lock()
			s.waited++
			s.mu.Unlock()
		}
		<-moved
	}
}

func (s *lateShard) readChunk(ctx context.Context, key []byte, from logentry.LSN) (opt.Val[[]byte], logentry.LSN, error) {
	s.waitRead(from)
	return s.state.read(ctx, key, from)
}

func (s *lateShard) readState(ctx context.Context, from logentry.LSN) (commitrequest.StateRead, error) {
	s.waitRead(from)
	return s.state.readState(ctx, from)
}

// waitApplied returns a closed channel when a sync applied the entry at lsn,
// and the channel of the next sync otherwise.
func (s *lateShard) waitApplied(lsn logentry.LSN) <-chan struct{} {
	moved := s.next()
	if lastOf(s.state.j) >= lsn {
		done := make(chan struct{})
		close(done)
		return done
	}
	return moved
}

// fillThePool starts an Adjudicator that commits edits of chunks until its
// cache lets go of one, because the pool of b is full, and then does nothing.
func fillThePool(t *testing.T, b *memlimit.Budget) {
	t.Helper()
	j := newJournal(0)
	a := Start(Config{Journal: j, Clock: fixedClock{}, Memory: b, ReadChunk: newChunkStore(j).read, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	bits := make([]uint16, 600)
	for i := range bits {
		bits[i] = uint16(i * 6)
	}
	for i := int64(0); a.bitmaps.floor == 0; i += 500 {
		edits := make([]commitrequest.BitmapEdit, 500)
		for v := range edits {
			edits[v] = commitrequest.BitmapEdit{Key: fwdKey(t, 1, 1, keyspace.ForTenant(testTenantType, "t1"), i+int64(v), 0), Set: bits}
		}
		commit(t, a, Request{BitmapEdits: edits})
	}
}

// TestAnIdleShardMakesNoCommitOfAnotherShardWaitForASync commits requests of
// 64 clients at once on one shard of a node with 66 shards, with a pool of
// the caches that holds nothing else, and with a pool that an idle shard
// holds. The commits that come together share the syncs in both, and no read
// of the state waits for a sync: no cache lets go of an entry that the shard
// has not applied, which would raise its floor above the applied LSN.
func TestAnIdleShardMakesNoCommitOfAnotherShardWaitForASync(t *testing.T) {
	const clients, commits, rows, values = 64, 20, 8, 1024
	updates := func(t *testing.T) (reqs [clients][commits]Request) {
		key := func(c, r, i int) []byte {
			return fwdKey(t, 1, 1, keyspace.ForTenant(testTenantType, "t1"), int64((c*rows+r+i*37)%values), 0)
		}
		for c := range clients {
			for i := range commits {
				for r := range rows {
					bit := []uint16{uint16(c*rows + r)}
					reqs[c][i].BitmapEdits = append(reqs[c][i].BitmapEdits, commitrequest.BitmapEdit{Key: key(c, r, i), Set: bit}, commitrequest.BitmapEdit{Key: key(c, r, i-1+values), Clear: bit})
				}
			}
		}
		return reqs
	}
	emits := func(*testing.T) (reqs [clients][commits]Request) {
		e := &streamEnv{}
		for c := range clients {
			for i := range commits {
				reqs[c][i].StreamOps = []commitrequest.StreamOp{e.emit(1, fmt.Sprintf("tenant-%02d", c), 100, commitrequest.StreamLimits{})}
			}
		}
		return reqs
	}
	for _, tc := range []struct {
		name string
		reqs func(t *testing.T) [clients][commits]Request
	}{{"updates of an indexed column", updates}, {"emits of many tenants", emits}} {
		t.Run(tc.name, func(t *testing.T) {
			var syncs, waited [2]int
			for full := range syncs {
				synctest.Test(t, func(t *testing.T) {
					b := memlimit.NewBudget(64 << 20)
					if full == 1 {
						fillThePool(t, b)
					}
					for range 3 * 64 {
						// The caches of the other shards hold nothing.
						b.Account(memlimit.AdjudicatorCaches)
					}
					s := newLateShard()
					var syncer, wg sync.WaitGroup
					syncer.Go(func() { syncLate(s) })
					a := Start(Config{Journal: s, Clock: fixedClock{}, Memory: b, ReadChunk: s.readChunk, ReadState: s.readState, WaitApplied: s.waitApplied, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
					for c, reqs := range tc.reqs(t) {
						wg.Go(func() {
							for i, req := range reqs {
								ans, err := a.Commit(t.Context(), req)
								if err != nil || ans.Kind != Committed {
									t.Errorf("client %d, commit %d: %+v, %v, want Committed", c, i, ans, err)
									return
								}
								a.Release(ans.Ticket)
							}
						})
					}
					wg.Wait()
					close(s.wake)
					syncer.Wait()
					syncs[full], waited[full] = s.syncs, s.waited
				})
			}
			if syncs[1] != syncs[0] || waited[1] != 0 || waited[0] != 0 {
				t.Errorf("%d commits took %d syncs, and %d of their reads waited for a sync, beside an idle shard that fills the pool, and %d and %d beside an empty pool, want the same syncs and no wait",
					clients*commits, syncs[1], waited[1], syncs[0], waited[0])
			}
		})
	}
}

// TestNilWaitAppliedCountsEveryEntryAsApplied checks that when
// Config.WaitApplied is nil, the shared caches treat every entry as applied
// and shrink to their part when the pool of the caches of the node is full.
func TestNilWaitAppliedCountsEveryEntryAsApplied(t *testing.T) {
	b := memlimit.NewBudget(64 << 20)
	pool := b.Caches()
	a := Start(Config{
		Journal:             newJournal(0),
		Clock:               fixedClock{},
		Memory:              b,
		MaxBitmapCacheBytes: 1 << 30,
		MaxStreamCacheBytes: 1 << 30,
		DeletableUpTo:       func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) },
	})
	defer a.StopWaiting()
	other := b.Account(memlimit.AdjudicatorCaches)
	defer other.Close()
	other.Add(pool.Limit())
	// Start opens 3 pool Accounts (bitmap, stream, consumer); other is the 4th.
	part := pool.Limit() / 4
	data := bytes.Repeat([]byte{1}, 64<<10)
	bmSize := bitmapEntrySize("chunk-001", data)
	for i := range 64 {
		lsn := logentry.LSN(i + 1)
		a.bitmaps.mu.Lock()
		a.bitmaps.putLocked(fmt.Sprintf("chunk-%03d", lsn), data, lsn)
		a.bitmaps.mu.Unlock()
	}
	wantBM := int(part / bmSize)
	if wantBM >= 64 || len(a.bitmaps.entries) != wantBM || a.bitmaps.floor != logentry.LSN(64-wantBM) {
		t.Fatalf("with nil WaitApplied, bitmap cache holds %d entries (floor %d), want %d entries and floor %d",
			len(a.bitmaps.entries), a.bitmaps.floor, wantBM, 64-wantBM)
	}
	for i := range 64 {
		a.streams.cache.PutPoint(fmt.Appendf(nil, "k%03d", i+1), data, logentry.LSN(i+1))
	}
	if a.streams.cache.Bytes() > part || a.streams.cache.Floor(false) == 0 {
		t.Fatalf("with nil WaitApplied, stream cache holds %d bytes (floor %d), want at most %d bytes and floor > 0",
			a.streams.cache.Bytes(), a.streams.cache.Floor(false), part)
	}
}

// TestStopWaitingGivesBackTheMemoryOfTheAdjudicator commits writes, so that
// the history holds a reservation of the budget of the node, and checks that
// StopWaiting gives back the reservation and the bytes of the caches.
func TestStopWaitingGivesBackTheMemoryOfTheAdjudicator(t *testing.T) {
	b := memlimit.NewBudget(64 << 20)
	a := Start(Config{Journal: newJournal(0), Clock: fixedClock{}, Memory: b, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	for i := range 10 {
		req := Request{Snapshot: logentry.LSN(i), Writes: []Range{Point(fmt.Appendf(nil, "k%d", i))}, Mutations: puts("v")}
		if ans := commit(t, a, req); ans.Kind != Committed {
			t.Fatalf("commit %d: %+v, want Committed", i, ans)
		}
	}
	if got, want := b.Reserved(), a.hist.Memory(); got != want || got == 0 {
		t.Fatalf("the reservation holds %d bytes, want the memory of the history %d", got, want)
	}
	a.StopWaiting()
	if b.Reserved() != 0 || b.Caches().Used() != 0 {
		t.Fatalf("after StopWaiting the budget holds %d reserved and %d cached bytes, want 0", b.Reserved(), b.Caches().Used())
	}
}
