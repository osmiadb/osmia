package tokenuse

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

func TestTrackerPersistencePruningAndCadence(t *testing.T) {
	fsys := vfs.NewMem()
	dir := "/data"
	if err := fsys.Mkdir(dir); err != nil {
		t.Fatal(err)
	}
	clk := clock.NewVirtual(clock.Real{})
	start := clk.WallNow().Time().UTC().Truncate(time.Microsecond)
	ex := background.New(background.Options{Clock: clk, Stepped: true})

	tr, err := Open(fsys, dir, false)
	if err != nil {
		t.Fatal(err)
	}
	var bgErr error
	tr.Start(ex, func(err error) { bgErr = err })

	tr.RecordTokenUse(10, start)
	tr.RecordTokenUse(20, start.Add(5*time.Second))
	// Older timestamp must not move last_used_at backwards.
	tr.RecordTokenUse(10, start.Add(-time.Minute))
	if got, ok := tr.LastUsed(10); !ok || !got.Equal(start) {
		t.Fatalf("LastUsed(10) = (%v, %v), want %v", got, ok, start)
	}
	// File does not exist before 1 minute elapses.
	ex.RunUntilQuiet()
	if _, err := fsys.Stat(filepath.Join(dir, FileName)); err == nil {
		t.Fatal("token-usage flushed before FlushInterval elapsed")
	}

	if _, err := clk.Advance(FlushInterval); err != nil {
		t.Fatal(err)
	}
	ex.RunUntilQuiet()
	if bgErr != nil {
		t.Fatalf("background error: %v", bgErr)
	}

	// Re-open from disk and confirm timestamps survive.
	tr2, err := Open(fsys, dir, false)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := tr2.LastUsed(20); !ok || !got.Equal(start.Add(5*time.Second)) {
		t.Fatalf("reloaded LastUsed(20) = (%v, %v)", got, ok)
	}

	// Prune removes absent tokens and persists on flush.
	tr2.Prune(1, func(id ids.ObjectID) bool { return id == 10 })
	if _, ok := tr2.LastUsed(20); ok {
		t.Fatal("expected token 20 to be pruned")
	}
	if err := tr2.Flush(); err != nil {
		t.Fatal(err)
	}
	tr3, err := Open(fsys, dir, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := tr3.LastUsed(20); ok {
		t.Fatal("pruned token 20 reappeared after reload")
	}
	if err := tr.Close(); err != nil {
		t.Fatal(err)
	}

	// Memory-only mode never writes to disk.
	memTr, err := Open(nil, "", true)
	if err != nil {
		t.Fatal(err)
	}
	memTr.RecordTokenUse(99, start)
	if err := memTr.Flush(); err != nil {
		t.Fatal(err)
	}
	if got, ok := memTr.LastUsed(99); !ok || !got.Equal(start) {
		t.Fatalf("in-memory LastUsed(99) = (%v, %v)", got, ok)
	}
}

func TestTrackerPruneMonotonicCatalogVersion(t *testing.T) {
	fsys := vfs.NewMem()
	dir := "/data"
	if err := fsys.Mkdir(dir); err != nil {
		t.Fatal(err)
	}
	clk := clock.NewVirtual(clock.Real{})
	usedAt := clk.WallNow().Time().UTC().Truncate(time.Microsecond)

	tr, err := Open(fsys, dir, false)
	if err != nil {
		t.Fatal(err)
	}
	tr.RecordTokenUse(10, usedAt)
	tr.RecordTokenUse(20, usedAt)
	// Advance catalogVersion to 5 while both tokens are live.
	tr.Prune(5, func(id ids.ObjectID) bool { return id == 10 || id == 20 })
	if err := tr.Flush(); err != nil {
		t.Fatal(err)
	}

	// Reopen from disk; catalogVersion 5 must be restored.
	tr2, err := Open(fsys, dir, false)
	if err != nil {
		t.Fatal(err)
	}
	if tr2.catalogVersion != 5 {
		t.Fatalf("reloaded catalogVersion = %d, want 5", tr2.catalogVersion)
	}

	// Older replayed catalog version must return immediately without calling isLive or deleting tokens.
	called := false
	tr2.Prune(4, func(ids.ObjectID) bool {
		called = true
		return false
	})
	if called {
		t.Fatal("Prune(4) called isLive despite persisted catalogVersion 5")
	}
	if got, ok := tr2.LastUsed(10); !ok || !got.Equal(usedAt) {
		t.Fatalf("token 10 lost on stale Prune(4): (%v, %v)", got, ok)
	}
	if got, ok := tr2.LastUsed(20); !ok || !got.Equal(usedAt) {
		t.Fatalf("token 20 lost on stale Prune(4): (%v, %v)", got, ok)
	}

	// Same catalog version prunes entries absent at that version.
	tr2.Prune(5, func(id ids.ObjectID) bool { return id == 10 })
	if _, ok := tr2.LastUsed(20); ok {
		t.Fatal("expected token 20 to be pruned at version 5")
	}
	if got, ok := tr2.LastUsed(10); !ok || !got.Equal(usedAt) {
		t.Fatalf("expected token 10 to survive Prune(5): (%v, %v)", got, ok)
	}

	// Advancing catalogVersion with no removed entries still marks dirty and persists.
	if err := tr2.Flush(); err != nil {
		t.Fatal(err)
	}
	tr2.Prune(6, func(id ids.ObjectID) bool { return id == 10 })
	if err := tr2.Flush(); err != nil {
		t.Fatal(err)
	}
	tr3, err := Open(fsys, dir, false)
	if err != nil {
		t.Fatal(err)
	}
	if tr3.catalogVersion != 6 {
		t.Fatalf("reloaded catalogVersion = %d, want 6", tr3.catalogVersion)
	}
	if _, ok := tr3.LastUsed(20); ok {
		t.Fatal("dropped token 20 reappeared after reload at version 6")
	}
	called = false
	tr3.Prune(5, func(ids.ObjectID) bool {
		called = true
		return false
	})
	if called {
		t.Fatal("Prune(5) called isLive despite persisted catalogVersion 6")
	}
	if got, ok := tr3.LastUsed(10); !ok || !got.Equal(usedAt) {
		t.Fatalf("token 10 lost on stale Prune(5): (%v, %v)", got, ok)
	}
}

func TestTrackerFlushWakePreventsLostSchedule(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(tr *Tracker, now time.Time)
		verify func(t *testing.T, tr *Tracker, now time.Time)
	}{
		{
			name: "RecordTokenUse",
			mutate: func(tr *Tracker, now time.Time) {
				tr.RecordTokenUse(20, now)
			},
			verify: func(t *testing.T, tr *Tracker, now time.Time) {
				t.Helper()
				if got, ok := tr.LastUsed(20); !ok || !got.Equal(now) {
					t.Fatalf("reloaded LastUsed(20) = (%v, %v), want (%v, true)", got, ok, now)
				}
			},
		},
		{
			name: "Prune",
			mutate: func(tr *Tracker, _ time.Time) {
				tr.Prune(2, func(ids.ObjectID) bool { return false })
			},
			verify: func(t *testing.T, tr *Tracker, _ time.Time) {
				t.Helper()
				if tr.catalogVersion != 2 {
					t.Fatalf("reloaded catalogVersion = %d, want 2", tr.catalogVersion)
				}
				if got, ok := tr.LastUsed(10); ok {
					t.Fatalf("pruned token 10 survived reload: %v", got)
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fsys := vfs.NewMem()
			dir := "/data"
			if err := fsys.Mkdir(dir); err != nil {
				t.Fatal(err)
			}
			clk := clock.NewVirtual(clock.Real{})
			start := clk.WallNow().Time().UTC().Truncate(time.Microsecond)
			ex := background.New(background.Options{Clock: clk, Stepped: true})

			tr, err := Open(fsys, dir, false)
			if err != nil {
				t.Fatal(err)
			}
			var bgErr error
			tr.Start(ex, func(err error) { bgErr = err })
			tr.RecordTokenUse(10, start)
			ex.RunUntilQuiet()

			// Force the mutation to run after flush unlocks mu (having observed
			// stillDirty == false) and before flushStep returns background.Idle().
			fired := false
			var mutatedAt time.Time
			tr.afterFlushUnlock = func() {
				fired = true
				tr.afterFlushUnlock = nil
				mutatedAt = clk.WallNow().Time().UTC().Truncate(time.Microsecond)
				tc.mutate(tr, mutatedAt)
			}

			if _, err := clk.Advance(FlushInterval); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
			if !fired {
				t.Fatal("afterFlushUnlock hook did not fire")
			}
			if bgErr != nil {
				t.Fatalf("background error after first flush: %v", bgErr)
			}

			// The mutation must remain unpersisted until the next FlushInterval elapses.
			mid, err := Open(fsys, dir, false)
			if err != nil {
				t.Fatal(err)
			}
			if got, ok := mid.LastUsed(10); !ok || !got.Equal(start) {
				t.Fatalf("first flush did not persist token 10: (%v, %v)", got, ok)
			}
			if _, ok := mid.LastUsed(20); ok || mid.catalogVersion != 0 {
				t.Fatalf("mutation flushed before FlushInterval elapsed: catVer=%d has20=%v", mid.catalogVersion, ok)
			}

			if _, err := clk.Advance(FlushInterval); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
			if bgErr != nil {
				t.Fatalf("background error after second flush: %v", bgErr)
			}

			reloaded, err := Open(fsys, dir, false)
			if err != nil {
				t.Fatal(err)
			}
			tc.verify(t, reloaded, mutatedAt)

			if err := tr.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestOpenReturnsDataCorruptedAndFlushReturnsWriteFailed(t *testing.T) {
	corrupt := vfs.NewMem()
	dir := "/data"
	if err := corrupt.Mkdir(dir); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, FileName)
	f, err := corrupt.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("not a token usage file")); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	clk := clock.NewVirtual(clock.Real{})
	if _, err := Open(corrupt, dir, false); !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("corrupt Open error = %v, want diskerr.ErrDataCorrupted", err)
	}

	clean := vfs.NewMem()
	if err := clean.Mkdir(dir); err != nil {
		t.Fatal(err)
	}
	var failWrites atomic.Bool
	failWrites.Store(true)
	hooked := &vfstest.HookFS{
		Base: clean,
		OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
			if failWrites.Load() {
				return nil, syscall.ENOSPC
			}
			return base.Create(name)
		},
	}
	start := clk.WallNow().Time().UTC().Truncate(time.Microsecond)
	ex := background.New(background.Options{Clock: clk, Stepped: true})
	tr, err := Open(hooked, dir, false)
	if err != nil {
		t.Fatal(err)
	}
	var bgErr error
	tr.Start(ex, func(err error) { bgErr = err })

	tr.RecordTokenUse(10, start)
	if _, err := clk.Advance(FlushInterval); err != nil {
		t.Fatal(err)
	}
	ex.RunUntilQuiet()
	if !errors.Is(bgErr, diskerr.ErrWriteFailed) {
		t.Fatalf("periodic flush stopOnFailure error = %v, want diskerr.ErrWriteFailed", bgErr)
	}

	// Dirty state must remain set so Flush retries and persists once writes recover.
	failWrites.Store(false)
	if err := tr.Flush(); err != nil {
		t.Fatalf("Flush after write error cleared: %v", err)
	}
	reloaded, err := Open(clean, dir, false)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := reloaded.LastUsed(10); !ok || !got.Equal(start) {
		t.Fatalf("reloaded LastUsed(10) = (%v, %v), want (%v, true)", got, ok, start)
	}
	if err := tr.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestEncodeDecodeMaxEntriesBound(t *testing.T) {
	entries := make([]Entry, MaxEntries)
	for i := range entries {
		entries[i] = Entry{TokenID: ids.ObjectID(i + 1), LastUsedMicros: ids.EpochMicros(i + 100)}
	}
	const wantVer = ids.CatalogVersion(42)
	encoded, err := Encode(wantVer, entries)
	if err != nil {
		t.Fatalf("Encode(MaxEntries=%d): %v", MaxEntries, err)
	}
	gotVer, decoded, err := Decode(encoded)
	if err != nil {
		t.Fatalf("Decode(MaxEntries=%d): %v", MaxEntries, err)
	}
	if gotVer != wantVer {
		t.Fatalf("Decode catalogVersion = %d, want %d", gotVer, wantVer)
	}
	if len(decoded) != MaxEntries {
		t.Fatalf("len(decoded) = %d, want %d", len(decoded), MaxEntries)
	}
	if decoded[0] != entries[0] || decoded[len(decoded)-1] != entries[len(entries)-1] {
		t.Fatalf("decoded boundary mismatch: first=%+v last=%+v", decoded[0], decoded[len(decoded)-1])
	}
	tooMany := make([]Entry, MaxEntries+1)
	for i := range tooMany {
		tooMany[i] = Entry{TokenID: ids.ObjectID(i + 1), LastUsedMicros: 1}
	}
	if _, err := Encode(wantVer, tooMany); err == nil {
		t.Fatalf("Encode(MaxEntries+1=%d) succeeded, want error", MaxEntries+1)
	}
}

func FuzzDecodeTokenUsage(f *testing.F) {
	seed1, err := Encode(0, nil)
	if err != nil {
		f.Fatal(err)
	}
	seed2, err := Encode(42, []Entry{
		{TokenID: 1, LastUsedMicros: 100},
		{TokenID: 42, LastUsedMicros: 999999},
	})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(seed1)
	f.Add(seed2)
	f.Add([]byte(nil))
	f.Add([]byte("OSMIATKU"))

	f.Fuzz(func(t *testing.T, data []byte) {
		var catVer ids.CatalogVersion
		var entries []Entry
		var derr error
		fuzzcheck.Alloc(t, len(data), func() {
			catVer, entries, derr = Decode(data)
		})
		if derr != nil {
			return
		}
		again, err := Encode(catVer, entries)
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		fuzzcheck.SameBytes(t, "token-usage", data, again)
		gotVer, got, err := Decode(again)
		if err != nil || gotVer != catVer || !slices.Equal(got, entries) {
			t.Fatalf("round-trip mismatch: (%d, %+v, %v) vs (%d, %+v)", gotVer, got, err, catVer, entries)
		}
	})
}

type wallJumpClock struct {
	*clock.Virtual
	wallOffset atomic.Int64
}

func (c *wallJumpClock) WallNow() clock.Wall {
	return c.Virtual.WallNow().Add(time.Duration(c.wallOffset.Load()))
}

func TestPeriodicFlushIgnoresBackwardWallJump(t *testing.T) {
	fsys := vfs.NewMem()
	dir := "/data"
	if err := fsys.Mkdir(dir); err != nil {
		t.Fatal(err)
	}
	v := clock.NewVirtual(clock.Real{})
	v.Freeze()
	clk := &wallJumpClock{Virtual: v}
	ex := background.New(background.Options{Clock: clk, Stepped: true})
	t.Cleanup(func() {
		if err := ex.Close(); err != nil {
			t.Error(err)
		}
	})
	tr, err := Open(fsys, dir, false)
	if err != nil {
		t.Fatal(err)
	}
	tr.Start(ex, func(err error) { t.Errorf("unexpected flush error: %v", err) })
	t.Cleanup(func() {
		if cerr := tr.Close(); cerr != nil {
			t.Error(cerr)
		}
	})

	start := v.WallNow().Time().UTC().Truncate(time.Microsecond)
	tr.RecordTokenUse(1, start)
	ex.RunUntilQuiet()
	clk.wallOffset.Store(-int64(time.Hour))

	if _, err := v.Advance(FlushInterval); err != nil {
		t.Fatal(err)
	}
	ex.RunUntilQuiet()
	loaded, err := Open(fsys, dir, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := loaded.LastUsed(1); !ok {
		t.Fatal("first flush did not persist token 1 after -1h wall jump")
	}

	tr.RecordTokenUse(2, start.Add(time.Second))
	ex.RunUntilQuiet()
	if _, err := v.Advance(FlushInterval); err != nil {
		t.Fatal(err)
	}
	ex.RunUntilQuiet()
	loaded, err = Open(fsys, dir, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := loaded.LastUsed(2); !ok {
		t.Fatal("second flush did not persist token 2 after -1h wall jump")
	}
}

func TestPreStartFlushDoesNotSetStaleNextFlush(t *testing.T) {
	fsys := vfs.NewMem()
	dir := "/data"
	if err := fsys.Mkdir(dir); err != nil {
		t.Fatal(err)
	}
	clk := clock.NewVirtual(clock.Real{})
	clk.Freeze()
	ex := background.New(background.Options{Clock: clk, Stepped: true})
	t.Cleanup(func() {
		if err := ex.Close(); err != nil {
			t.Error(err)
		}
	})
	tr, err := Open(fsys, dir, false)
	if err != nil {
		t.Fatal(err)
	}
	t0 := clk.WallNow().Time().UTC().Truncate(time.Microsecond)
	tr.RecordTokenUse(1, t0)
	if err := tr.Flush(); err != nil {
		t.Fatal(err)
	}

	// Advance past FlushInterval before Start so any stale nextFlush = FlushInterval
	// stored by the pre-Start Flush would appear already due.
	if _, err := clk.Advance(5 * time.Minute); err != nil {
		t.Fatal(err)
	}
	tr.Start(ex, func(err error) { t.Errorf("unexpected flush error: %v", err) })
	t.Cleanup(func() {
		if cerr := tr.Close(); cerr != nil {
			t.Error(cerr)
		}
	})

	tr.RecordTokenUse(2, t0.Add(5*time.Minute))
	ex.RunUntilQuiet()
	loaded, err := Open(fsys, dir, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := loaded.LastUsed(1); !ok {
		t.Fatal("pre-Start Flush did not persist token 1")
	}
	if _, ok := loaded.LastUsed(2); ok {
		t.Fatal("RecordTokenUse after Start flushed immediately due to stale pre-Start nextFlush")
	}

	if _, err := clk.Advance(FlushInterval - time.Nanosecond); err != nil {
		t.Fatal(err)
	}
	ex.RunUntilQuiet()
	loaded, err = Open(fsys, dir, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := loaded.LastUsed(2); ok {
		t.Fatal("token 2 flushed before FlushInterval elapsed after Start")
	}

	if _, err := clk.Advance(time.Nanosecond); err != nil {
		t.Fatal(err)
	}
	ex.RunUntilQuiet()
	loaded, err = Open(fsys, dir, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := loaded.LastUsed(2); !ok {
		t.Fatal("token 2 did not flush once FlushInterval elapsed after Start")
	}
}

func TestStartDuringPreStartFlushWaitsFlushInterval(t *testing.T) {
	mem := vfs.NewMem()
	dir := "/data"
	if err := mem.Mkdir(dir); err != nil {
		t.Fatal(err)
	}
	clk := clock.NewVirtual(clock.Real{})
	clk.Freeze()
	ex := background.New(background.Options{Clock: clk, Stepped: true})
	t.Cleanup(func() {
		if err := ex.Close(); err != nil {
			t.Error(err)
		}
	})
	var tr *Tracker
	flushes := 0
	fsys := &vfstest.HookFS{
		Base: mem,
		OnRename: func(base vfs.FS, oldname, newname string) error {
			flushes++
			if flushes == 1 {
				if _, err := clk.Advance(5 * time.Minute); err != nil {
					return err
				}
				tr.Start(ex, func(err error) { t.Errorf("unexpected flush error: %v", err) })
			}
			return base.Rename(oldname, newname)
		},
	}
	tr, err := Open(fsys, dir, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cerr := tr.Close(); cerr != nil {
			t.Error(cerr)
		}
	})

	usedAt := clk.WallNow().Time().UTC().Truncate(time.Microsecond)
	tr.RecordTokenUse(1, usedAt)
	if err := tr.Flush(); err != nil {
		t.Fatal(err)
	}

	tr.RecordTokenUse(2, usedAt)
	ex.RunUntilQuiet()
	if flushes != 1 {
		t.Fatalf("flushes right after the second use = %d, want 1", flushes)
	}
	if _, err := clk.Advance(FlushInterval - time.Nanosecond); err != nil {
		t.Fatal(err)
	}
	ex.RunUntilQuiet()
	if flushes != 1 {
		t.Fatalf("flushes before FlushInterval elapsed = %d, want 1", flushes)
	}
	if _, err := clk.Advance(time.Nanosecond); err != nil {
		t.Fatal(err)
	}
	ex.RunUntilQuiet()
	if flushes != 2 {
		t.Fatalf("flushes at FlushInterval = %d, want 2", flushes)
	}
}

func TestTrackerFlushDeadlineDoesNotDrift(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := vfs.NewMem()
		if err := fsys.Mkdir("/data"); err != nil {
			t.Fatal(err)
		}
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk})
		tr, err := Open(fsys, "/data", false)
		if err != nil {
			t.Fatal(err)
		}
		tr.Start(ex, func(err error) { t.Error(err) })
		tr.afterFlushUnlock = func() {
			tr.afterFlushUnlock = nil
			if _, err := clk.Advance(FlushInterval); err != nil {
				t.Error(err)
			}
		}
		tr.RecordTokenUse(10, clk.WallNow().Time().UTC().Truncate(time.Microsecond))
		ex.RunUntilQuiet()
		tr.mu.Lock()
		dirty := tr.dirty
		tr.mu.Unlock()
		if dirty {
			_, next := ex.Quiet()
			t.Fatalf("flush did not run although its deadline passed; next wake in %s", next.Sub(clk.WallNow().Time()))
		}
		if err := tr.Close(); err != nil {
			t.Fatal(err)
		}
		if err := ex.Close(); err != nil {
			t.Fatal(err)
		}
	})
}
