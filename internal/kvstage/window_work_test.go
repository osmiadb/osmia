package kvstage

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/kvstage/kvcache"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

type memState struct {
	mu      sync.Mutex
	lsn     logentry.LSN
	nextSeq int
	entries []commitrequest.KeyValue
	reads   atomic.Uint64
	onScan  func()
}

func (m *memState) appendTail(cache *Cache, count int) {
	m.mu.Lock()
	m.lsn++
	lsn := m.lsn
	w := kvcache.NewWindow(keyspace.Span{Start: []byte("k"), End: []byte("l")})
	start := m.nextSeq
	m.nextSeq += count
	for i := range count {
		kv := commitrequest.KeyValue{
			Key:   fmt.Appendf(nil, "k%07d", start+i),
			Value: []byte("v"),
		}
		m.entries = append(m.entries, kv)
		w.Insert(kv.Key, kv.Value)
	}
	m.mu.Unlock()
	cache.ApplyCommit(kvcache.Commit{LSN: lsn, Windows: []*kvcache.Window{w}})
}

func (m *memState) readState(_ context.Context, from logentry.LSN) (commitrequest.StateRead, error) {
	m.reads.Add(1)
	m.mu.Lock()
	at := m.lsn
	snap := slices.Clone(m.entries)
	cb := m.onScan
	m.onScan = nil
	m.mu.Unlock()
	if at < from {
		return nil, fmt.Errorf("snapshot LSN %d < required %d", at, from)
	}
	if cb != nil {
		cb()
	}
	return &memRead{at: at, entries: snap}, nil
}

type memRead struct {
	at      logentry.LSN
	entries []commitrequest.KeyValue
}

func (r *memRead) LSN() logentry.LSN { return r.at }

func (r *memRead) Get(key []byte) (opt.Val[[]byte], error) {
	i, found := slices.BinarySearchFunc(r.entries, key, func(e commitrequest.KeyValue, k []byte) int {
		return bytes.Compare(e.Key, k)
	})
	if !found {
		return opt.None[[]byte](), nil
	}
	return opt.Some(r.entries[i].Value), nil
}

func (r *memRead) Scan(lower, upper []byte, limit int) ([]commitrequest.KeyValue, error) {
	out := make([]commitrequest.KeyValue, 0, min(limit, len(r.entries)))
	for _, e := range r.entries {
		if bytes.Compare(e.Key, lower) < 0 {
			continue
		}
		if bytes.Compare(e.Key, upper) >= 0 || len(out) >= limit {
			break
		}
		out = append(out, e)
	}
	return out, nil
}

func (r *memRead) Close() error { return nil }

func TestWorkWindowNeedFillUnderConcurrentEmits(t *testing.T) {
	sp := keyspace.Span{Start: []byte("k"), End: []byte("l")}
	runScenario := func(t *testing.T, warm bool, commits int, rowsPerCommit int) uint64 {
		t.Helper()
		cache := NewCache(0, 16<<20)
		ms := &memState{}
		ms.appendTail(cache, 200)
		var appends int
		if warm {
			l := NewLoads()
			l.WantWindowFill(sp, 1, DefaultWindow)
			if err := cache.Preload(t.Context(), l, ms.readState); err != nil {
				t.Fatalf("warm preload: %v", err)
			}
			ms.reads.Store(0)
			// Simulate 63 consecutive First deletions leaving 1 cached entry,
			// interleaving all concurrent tail appends across the deletions
			// and ensuring the final append hits the 1-entry window.
			for i := range 63 {
				lDel := NewLoads()
				st := cache.NewStage(lDel)
				w := kvcache.NewWindow(sp)
				fkv, ab, ok := st.First(w).Unwrap()
				if !ok {
					t.Fatalf("warm First[%d] failed: %v", i, ab.Err())
				}
				kv, found := fkv.Get()
				if !found {
					t.Fatalf("warm First[%d] returned empty", i)
				}
				w.Remove(kv.Key)
				ms.mu.Lock()
				ms.lsn++
				lsn := ms.lsn
				ms.entries = ms.entries[1:]
				ms.mu.Unlock()
				cache.ApplyCommit(kvcache.Commit{LSN: lsn, Windows: []*kvcache.Window{w}})
				target := (i + 1) * commits / 63
				for appends < target {
					ms.appendTail(cache, rowsPerCommit)
					appends++
				}
			}
			if appends != commits {
				t.Fatalf("warm appends = %d, want %d", appends, commits)
			}
		} else {
			cache.Reset(ms.lsn)
			ms.reads.Store(0)
			remaining := commits
			var hook func()
			hook = func() {
				if remaining > 0 {
					remaining--
					appends++
					ms.appendTail(cache, rowsPerCommit)
					ms.mu.Lock()
					ms.onScan = hook
					ms.mu.Unlock()
				}
			}
			ms.onScan = hook
		}
		l := NewLoads()
		l.WantWindowFill(sp, 1, DefaultWindow)
		if err := cache.Preload(t.Context(), l, ms.readState); err != nil {
			t.Fatalf("measured preload: %v", err)
		}
		st := cache.NewStage(l)
		w := kvcache.NewWindow(sp)
		fkv, ab, ok := st.First(w).Unwrap()
		if !ok || !fkv.IsSome() {
			t.Fatalf("measured First = (%v, %v, %v), want ready Some", fkv, ab, ok)
		}
		got := ms.reads.Load()
		if warm && got != 0 {
			t.Fatalf("warm mode performed %d scans across %d tail appends and 63 First deletions, want 0", got, appends)
		}
		if !warm && got != 1 {
			t.Fatalf("cold mode performed %d scans (appends=%d), want 1", got, appends)
		}
		if !warm && appends != 1 {
			t.Fatalf("cold mode executed %d interleaved appends, want 1", appends)
		}
		return got
	}

	t.Run("1row_cold", func(t *testing.T) {
		workmeter.Check(t, "cold 1-row tail appends", workmeter.Sizes{Small: 500, Large: 1500}, workmeter.Flat{Slack: 0}, func(n int) uint64 {
			return runScenario(t, false, n, 1)
		})
	})
	t.Run("1row_warm", func(t *testing.T) {
		workmeter.Check(t, "warm 1-row tail appends", workmeter.Sizes{Small: 500, Large: 1500}, workmeter.Flat{Slack: 0}, func(n int) uint64 {
			return runScenario(t, true, n, 1)
		})
	})
	t.Run("5000row_bulk_cold", func(t *testing.T) {
		workmeter.Check(t, "cold 5000-row bulk tail appends", workmeter.Sizes{Small: 10, Large: 30}, workmeter.Flat{Slack: 0}, func(n int) uint64 {
			return runScenario(t, false, n, 5000)
		})
	})
	t.Run("5000row_bulk_warm", func(t *testing.T) {
		workmeter.Check(t, "warm 5000-row bulk tail appends", workmeter.Sizes{Small: 10, Large: 30}, workmeter.Flat{Slack: 0}, func(n int) uint64 {
			return runScenario(t, true, n, 5000)
		})
	})
}

func TestStageFirstEscalatesWhenBaseExhausted(t *testing.T) {
	sp := keyspace.Span{Start: []byte("k"), End: []byte("l")}
	cache := NewCache(0, 1<<20)
	ms := &memState{}
	ms.appendTail(cache, 100)

	l := NewLoads()
	l.WantWindowFill(sp, 1, DefaultWindow)
	if err := cache.Preload(t.Context(), l, ms.readState); err != nil {
		t.Fatal(err)
	}
	st := cache.NewStage(l)
	w := kvcache.NewWindow(sp)
	for i := range DefaultWindow {
		fkv, ab, ok := st.First(w).Unwrap()
		if !ok {
			t.Fatalf("First[%d] unexpected miss: %v", i, ab.Err())
		}
		kv, _ := fkv.Get()
		w.Remove(kv.Key)
	}
	// 65th First exhausts the 64-entry base and must escalate need > 64.
	if _, ab, ok := st.First(w).Unwrap(); ok || ab.IsFault() {
		t.Fatalf("First[64] = (%v, %v), want preload miss", ab, ok)
	}
	// On retry after preload, replay removals against a fresh Window backed by
	// the escalated base so First[64] returns entry 64.
	if err := cache.Preload(t.Context(), l, ms.readState); err != nil {
		t.Fatal(err)
	}
	st = cache.NewStage(l)
	w = kvcache.NewWindow(sp)
	for i := range DefaultWindow {
		fkv, ab, ok := st.First(w).Unwrap()
		if !ok {
			t.Fatalf("retry First[%d] unexpected miss: %v", i, ab.Err())
		}
		kv, _ := fkv.Get()
		w.Remove(kv.Key)
	}
	fkv, ab, ok := st.First(w).Unwrap()
	if !ok {
		t.Fatalf("First[64] after reload failed: %v", ab.Err())
	}
	kv, found := fkv.Get()
	wantKey := fmt.Appendf(nil, "k%07d", DefaultWindow)
	if !found || !bytes.Equal(kv.Key, wantKey) {
		t.Fatalf("First[64] = (%q, %v), want %q", kv.Key, found, wantKey)
	}
}

func TestPreloadUnderfilledAfterPutWindowAtTruncation(t *testing.T) {
	sp := keyspace.Span{Start: []byte("k"), End: []byte("l")}
	cache := NewCache(0, 1<<20)
	ms := &memState{}
	ms.appendTail(cache, 10)
	cache.Reset(ms.lsn)

	// WantWindow(sp, 4): during readState at LSN 1, commit at LSN 2 removes k0000001
	// and inserts k0000099 (mixed op with minKey=k0000001, firstPut=None).
	// PutWindowAt replays to [k0000000] (len=1, complete=false, ok=true).
	ms.onScan = func() {
		ms.mu.Lock()
		ms.lsn++
		lsn := ms.lsn
		delKey := ms.entries[1].Key
		ms.entries = append(ms.entries[:1], ms.entries[2:]...)
		addKV := commitrequest.KeyValue{Key: []byte("k0000099"), Value: []byte("v")}
		ms.entries = append(ms.entries, addKV)
		ms.mu.Unlock()
		w := kvcache.NewWindow(sp)
		w.Remove(delKey)
		w.Insert(addKV.Key, addKV.Value)
		cache.ApplyCommit(kvcache.Commit{LSN: lsn, Windows: []*kvcache.Window{w}})
	}

	l := NewLoads()
	l.WantWindow(sp, 4)
	if err := cache.Preload(t.Context(), l, ms.readState); err != nil {
		t.Fatalf("Preload: %v", err)
	}
	st := cache.NewStage(l)
	w := kvcache.NewWindow(sp)
	if _, ab, ok := st.Load(w).Unwrap(); !ok {
		t.Fatalf("Stage.Load missed immediately after Preload returned nil (ab=%v)", ab)
	}
	if len(w.Base()) != 4 {
		t.Fatalf("len(w.Base()) = %d, want 4", len(w.Base()))
	}
}

func TestEscalationUnderConcurrentTailAppends(t *testing.T) {
	sp := keyspace.Span{Start: []byte("k"), End: []byte("l")}
	cache := NewCache(0, 16<<20)
	ms := &memState{}
	ms.appendTail(cache, 200)

	// Warm head-64 window (it.known == true, len == 64).
	l := NewLoads()
	l.WantWindowFill(sp, 1, DefaultWindow)
	if err := cache.Preload(t.Context(), l, ms.readState); err != nil {
		t.Fatal(err)
	}
	// Escalate need to 65 via 64 intra-run removals.
	st := cache.NewStage(l)
	w := kvcache.NewWindow(sp)
	for range DefaultWindow {
		fkv, _, ok := st.First(w).Unwrap()
		if !ok {
			t.Fatal("unexpected miss")
		}
		kv, _ := fkv.Get()
		w.Remove(kv.Key)
	}
	if _, _, ok := st.First(w).Unwrap(); ok {
		t.Fatal("expected escalation miss")
	}

	// During escalation Preload, fire 1 tail append on each scan (up to 10).
	remaining := 10
	ms.reads.Store(0)
	var hook func()
	hook = func() {
		if remaining > 0 {
			remaining--
			ms.appendTail(cache, 1)
			ms.mu.Lock()
			ms.onScan = hook
			ms.mu.Unlock()
		}
	}
	ms.onScan = hook

	if err := cache.Preload(t.Context(), l, ms.readState); err != nil {
		t.Fatalf("escalation Preload: %v", err)
	}
	if got := ms.reads.Load(); got != 1 {
		t.Fatalf("escalation Preload took %d scans under concurrent tail appends, want 1", got)
	}
}

func TestPreloadWritesBackReplayedLSN(t *testing.T) {
	sp := keyspace.Span{Start: []byte("k"), End: []byte("l")}
	cache := NewCache(0, 16<<10)
	ms := &memState{}
	ms.appendTail(cache, 10)
	cache.Reset(ms.lsn)

	// During readState at LSN 1, append a tail key at LSN 2 so PutWindowAt
	// replays and returns replayedLSN=2.
	ms.onScan = func() {
		ms.appendTail(cache, 1)
	}
	l := NewLoads()
	l.WantWindow(sp, 2)
	if err := cache.Preload(t.Context(), l, ms.readState); err != nil {
		t.Fatalf("Preload: %v", err)
	}
	if got := l.loaded[kvcache.WindowID(sp)].at; got != 2 {
		t.Fatalf("loads.loaded.at = %d, want 2 (replayedLSN)", got)
	}
	// Evict the cached window via LRU pressure so Floor rises to 2; Stage.Load
	// must still satisfy from loads.loaded because its written-back at == 2.
	bigVal := bytes.Repeat([]byte("p"), 12<<10)
	cache.PutPoint([]byte("evict-1"), bigVal, 1)
	cache.PutPoint([]byte("evict-2"), bigVal, 1)
	if cache.Floor() < 2 {
		t.Fatalf("Floor() after eviction = %d, want >= 2", cache.Floor())
	}
	st := cache.NewStage(l)
	w := kvcache.NewWindow(sp)
	if _, ab, ok := st.Load(w).Unwrap(); !ok {
		t.Fatalf("Stage.Load missed after eviction despite replayedLSN=2 >= Floor (ab=%v)", ab)
	}
}
