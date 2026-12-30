package backup

import (
	"bytes"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"
	"weak"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/backup/internal/ledger"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
)

var historyT0 = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

type life struct {
	*Shipper
	records *ledger.RecordStore
	host    *fakeHost
	logs    *bytes.Buffer
}

func newLife(t *testing.T, store objstore.Store, host *fakeHost) life {
	t.Helper()
	return newLifeWithRetention(t, store, host, time.Hour)
}

func newLifeWithRetention(t *testing.T, store objstore.Store, host *fakeHost, retention time.Duration) life {
	t.Helper()
	return newLifeWithConfig(t, store, host, retention, func(*Config) {})
}

func newLifeWithConfig(t *testing.T, store objstore.Store, host *fakeHost, retention time.Duration, edit func(*Config)) life {
	t.Helper()
	var logs bytes.Buffer
	records := NewRecordStore(host)
	cfg := Config{
		Store:     store,
		URL:       urlOf(store),
		Retention: retention,
		Records:   records,
		Host:      host,
		Clock:     host.clk,
		Logger:    logging.New(&logs, slog.LevelInfo),
	}
	edit(&cfg)
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return life{Shipper: s, records: records, host: host, logs: &logs}
}

// memURLs numbers the in-memory stores, so that no two of them have one
// URL. The address of a store does not do this: a new store can get the
// address of a collected one, while a backup record still has its URL. The
// weak keys do not keep the stores alive.
var memURLs struct {
	mu sync.Mutex
	n  map[weak.Pointer[objstore.Mem]]int
}

func urlOf(store objstore.Store) string {
	m, ok := store.(*objstore.Mem)
	if !ok {
		return "test://destination"
	}
	memURLs.mu.Lock()
	defer memURLs.mu.Unlock()
	key := weak.Make(m)
	n, ok := memURLs.n[key]
	if !ok {
		if memURLs.n == nil {
			memURLs.n = map[weak.Pointer[objstore.Mem]]int{}
		}
		n = len(memURLs.n)
		memURLs.n[key] = n
	}
	return fmt.Sprintf("test://mem-%d", n)
}

func startLife(t *testing.T, store objstore.Store, host *fakeHost) life {
	t.Helper()
	l := newLife(t, store, host)
	if err := l.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	l.pass(t)
	return l
}

func (l life) pass(t *testing.T) {
	t.Helper()
	l.nextWAL = clock.Mono{}
	driveUntilIdle(t, l.Shipper, 512)
	l.nextLook = clock.Mono{}
	driveUntilIdle(t, l.Shipper, 512)
}

func (l life) stopped() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.haltReason.IsSome()
}

func (l life) haltedWith() opt.Val[HaltReason] {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.haltReason
}

func commits(t *testing.T, store objstore.Reader) []ledger.Commit {
	t.Helper()
	h, err := ledger.ReadHistory(t.Context(), store)
	if err != nil {
		t.Fatal(err)
	}
	head, err := h.Head(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var out []ledger.Commit
	if err := h.Range(t.Context(), h.Segments[0].First, head, func(_ backupfmt.HistoryRef, c ledger.Commit) error {
		out = append(out, c)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

func (h *fakeHost) dataDirCopy() *fakeHost {
	h.mu.Lock()
	defer h.mu.Unlock()
	c := newFakeHost(h.history, newFakeClock(h.clk.WallNow().Time()), h.shards...)
	for shard, list := range h.entries {
		c.entries[shard] = slices.Clone(list)
	}
	c.heldFiles = maps.Clone(h.heldFiles)
	c.heldLSN = maps.Clone(h.heldLSN)
	c.heldTime = maps.Clone(h.heldTime)
	c.heldCat = maps.Clone(h.heldCat)
	c.reclaimedBelow = maps.Clone(h.reclaimedBelow)
	c.kept = h.kept
	c.epoch = h.epoch
	return c
}

func allObjects(t *testing.T, store objstore.Store) map[string]string {
	t.Helper()
	list, err := store.List(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for _, o := range list {
		data, err := store.Get(t.Context(), o.Key)
		if err != nil {
			t.Fatal(err)
		}
		out[o.Key.String()] = string(data)
	}
	return out
}

func restoredAt(t *testing.T, store objstore.Reader, at time.Time) (map[string]string, error) {
	t.Helper()
	fs := vfs.NewMem()
	if _, err := Restore(t.Context(), RestoreOptions{FS: fs, Store: store, DataDir: "/out", ToTime: opt.Some(at)}); err != nil {
		return nil, err
	}
	return readRestored(t, fs), nil
}

func isCommit(key backupfmt.ObjectKey) bool {
	parsed, ok := backupfmt.ParseHistoryObject(key)
	if !ok {
		return false
	}
	_, ok = parsed.(backupfmt.CommitObject)
	return ok
}

func TestShipperDeadlinesWakeOnWallClockJump(t *testing.T) {
	store := objstore.NewMem()
	clk := newFakeClock(historyT0)
	h := newFakeHost(mustDBHistory(t), clk, shardmap.MetaID)
	s := newLife(t, store, h)
	if err := s.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	driveUntilIdle(t, s.Shipper, 64)
	if next, err := s.Step(t.Context()); err != nil || next == background.Idle() || next == background.Now() {
		t.Fatalf("after idle Step = (%+v, %v), want After>0", next, err)
	}
	clk.AdvanceWall(defaultKeepaliveInterval + lookInterval)
	next, err := s.Step(t.Context())
	if err != nil {
		t.Fatalf("Step after wall jump: %v", err)
	}
	if next == background.Idle() || next == background.Now() {
		t.Fatalf("after wall jump with unmoved monotonic clock, Step returned %+v; want After>0", next)
	}
}

func TestCommitPassRecordsCutTimeNotFinishTime(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	l := startLife(t, store, h)
	h.clk.Advance(time.Millisecond)
	l.pass(t)
	cut, date, err := h.CloseCut(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	startMono := l.now().mono
	l.nextWAL = startMono.Add(time.Hour)
	l.startPass(cut, date, true)
	h.clk.Advance(2 * time.Second)
	driveUntilIdle(t, l.Shipper, 64)
	if l.written != startMono {
		t.Fatalf("written = %v, want pass start %v", l.written, startMono)
	}
	lag, ok := l.Stats().Lag.Get()
	if !ok || lag < 2*time.Second {
		last, hasLast := l.led.Last().Get()
		t.Fatalf("Lag = (%s, %t), want >= 2s; hasLast=%t last=%+v bases=%d", lag, ok, hasLast, last.Commit, len(l.led.State().Bases))
	}
}
