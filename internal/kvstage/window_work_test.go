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
		if warm {
			l := NewLoads()
			l.WantWindowFill(sp, 1, DefaultWindow)
			if err := cache.Preload(t.Context(), l, ms.readState); err != nil {
				t.Fatalf("warm preload: %v", err)
			}
			// Simulate 63 consecutive First deletions leaving 1 cached entry.
			for range 63 {
				lDel := NewLoads()
				st := cache.NewStage(lDel)
				w := kvcache.NewWindow(sp)
				fkv, ab, ok := st.First(w).Unwrap()
				if !ok {
					t.Fatalf("warm First failed: %v", ab.Err())
				}
				kv, found := fkv.Get()
				if !found {
					t.Fatal("warm First returned empty")
				}
				w.Remove(kv.Key)
				ms.mu.Lock()
				ms.lsn++
				lsn := ms.lsn
				ms.entries = ms.entries[1:]
				ms.mu.Unlock()
				cache.ApplyCommit(kvcache.Commit{LSN: lsn, Windows: []*kvcache.Window{w}})
			}
		} else {
			cache.Reset(ms.lsn)
		}
		ms.reads.Store(0)
		ms.onScan = func() {
			for range commits {
				ms.appendTail(cache, rowsPerCommit)
			}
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
			t.Fatalf("warm mode performed %d scans across 63 consecutive First deletions, want 0", got)
		}
		if !warm && got == 0 {
			t.Fatal("cold mode performed 0 scans, want > 0")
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
