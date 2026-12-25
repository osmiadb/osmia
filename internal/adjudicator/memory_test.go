package adjudicator

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/memlimit"
)

// pooledBitmapCache returns a bitmapCache in pool with no bound of its own
// that matters, and a put of a chunk of 64 KiB with the LSN lsn into it.
// applied is the Config.WaitApplied of the cache, as a predicate.
func pooledBitmapCache(pool *memlimit.Class, applied func(logentry.LSN) bool) (c *bitmapCache, put func(lsn logentry.LSN)) {
	bc := newBitmapCache(0, 1<<30)
	c = &bc
	c.pool, c.mem, c.applied = pool, pool.Account(), applied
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
	pool := memlimit.NewBudget(64 << 20).Caches()
	c, put := pooledBitmapCache(pool, func(logentry.LSN) bool { return true })
	for i := range 64 {
		put(logentry.LSN(i + 1))
	}
	if len(c.entries) != 64 || pool.Used() != c.bytes {
		t.Fatalf("the cache holds %d entries, and the pool %d of its %d bytes, want 64 and all", len(c.entries), pool.Used(), c.bytes)
	}
	others := pool.Account()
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

// TestThePoolTakesNoChunkThatTheShardHasNotApplied fills the pool with
// another owner, and puts entries over the part of the bitmap cache while the
// State Machine applied only the first LSNs. The cache lets go of the
// entries of those LSNs alone, so its floor stays at the last applied LSN or
// below it, and of the other entries over its part once they are applied.
func TestThePoolTakesNoChunkThatTheShardHasNotApplied(t *testing.T) {
	pool := memlimit.NewBudget(64 << 20).Caches()
	applied := logentry.LSN(10)
	c, put := pooledBitmapCache(pool, func(lsn logentry.LSN) bool { return lsn <= applied })
	pool.Account().Add(pool.Limit())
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
	pool := memlimit.NewBudget(64 << 20).Caches()
	cs := newConsumers(nil, nil, 0)
	cs.maxBytes = 1 << 30
	cs.pool, cs.mem = pool, pool.Account()
	pool.Account().Add(pool.Limit())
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

func (s *lateShard) Append(ctx context.Context, data []byte) (logentry.Ticket, error) {
	tk, err := s.journal.Append(ctx, data)
	select {
	case s.wake <- struct{}{}:
	default:
	}
	return tk, err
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
	a := Start(Config{Journal: j, Clock: fixedClock{}, Memory: b, ReadChunk: newChunkStore(j).read})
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
						b.Caches().Account()
					}
					s := newLateShard()
					var syncer, wg sync.WaitGroup
					syncer.Go(func() { syncLate(s) })
					a := Start(Config{Journal: s, Clock: fixedClock{}, Memory: b, ReadChunk: s.readChunk, ReadState: s.readState, WaitApplied: s.waitApplied})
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
