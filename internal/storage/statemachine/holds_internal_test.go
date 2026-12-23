package statemachine

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash/crc32"
	"io"
	"io/fs"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// cpartPath returns the path of the .cpart file of the hash h of a Machine
// in the directory "state".
func cpartPath(h [32]byte) string {
	return path.Join("state", columnarDir, hex.EncodeToString(h[:])+".cpart")
}

// onDisk reports whether fsys holds the file name.
func onDisk(t *testing.T, fsys vfs.FS, name string) bool {
	t.Helper()
	_, err := fsys.Stat(name)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	return err == nil
}

// TestAFailedWriteOfAnInstallHoldsNoFile builds a rewrite of a file, and
// makes the write of its install fail: the install retires no file, and
// keeps no hold of the files of the Store, so the file leaves the disk as
// soon as the Store retires it.
func TestAFailedWriteOfAnInstallHoldsNoFile(t *testing.T) {
	disk := vfs.NewMem()
	it := openItMachine(t, disk)
	for i := range uint64(8) {
		it.apply(itInsert(t, string(rune('a'+i)), i+1, int64(i))...)
	}
	it.seal(8)
	it.apply(itInsert(t, "a", 1, 100)...)
	parts := it.m.ColumnarParts()
	if len(parts) != 1 {
		t.Fatalf("the seal made the files %v, want one", parts)
	}
	old := parts[0].Hash
	v, err := it.m.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	b, err := v.BuildRewrite(itTable, itType, old, []colpart.Column{{ID: 1, Kind: colpart.KindInt64}}, func(r *colpart.Row, _, value []byte) (bool, error) {
		r.KVBytes = uint32(len(value))
		r.Values = append(r.Values[:0], colpart.Value{Int64: int64(binary.BigEndian.Uint64(value[len(value)-8:]))})
		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	in, err := it.m.prepareInstall(b)
	if err != nil {
		t.Fatal(err)
	}
	if err := it.m.tables.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := in.commit(); !errors.Is(err, kv.ErrClosed) {
		t.Fatalf("the commit of the install on a closed layer = %v, want kv.ErrClosed", err)
	}
	if _, ok := it.m.col.store.Part(old); !ok {
		t.Fatal("the install retired the old file, while the write of its batch failed")
	}
	if err := v.Close(); err != nil && !errors.Is(err, kv.ErrClosed) {
		t.Fatal(err)
	}
	if err := it.m.col.store.Install(itTable, nil, [][32]byte{old}); err != nil {
		t.Fatal(err)
	}
	if onDisk(t, disk, cpartPath(old)) {
		t.Error("the old file stays on the disk after the Store retired it: the failed install kept a hold of it")
	}
	if err := it.m.Close(); !errors.Is(err, kv.ErrClosed) {
		t.Errorf("Close after the layer closed = %v, want kv.ErrClosed", err)
	}
}

// TestASecondCloseOfAViewKeepsTheHoldOfAnother opens two Views of one state
// and closes one twice: the second Close returns nil and releases nothing,
// so the other View still holds its LSN, and an install of a snapshot still
// waits for it.
func TestASecondCloseOfAViewKeepsTheHoldOfAnother(t *testing.T) {
	it := newItMachine(t)
	v1, err := it.m.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	v2, err := it.m.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	if v1.pin != v2.pin {
		t.Fatalf("the Views hold the LSNs %d and %d, want one LSN", v1.pin, v2.pin)
	}
	if err := v1.Close(); err != nil {
		t.Fatal(err)
	}
	if err := v1.Close(); err != nil {
		t.Errorf("the second Close of a View = %v, want nil", err)
	}
	views := it.m.views
	views.mu.Lock()
	held := views.pins[v2.pin]
	views.mu.Unlock()
	if held != 1 || !views.openViews() {
		t.Errorf("after the second Close of a View the other View holds its LSN %d times, want once", held)
	}
	if err := v2.Close(); err != nil {
		t.Fatal(err)
	}
	if views.openViews() {
		t.Error("a View stays open after each View closed")
	}
}

func readAllHeld(t *testing.T, h *HeldSnapshot) map[string]uint32 {
	t.Helper()
	crcs := make(map[string]uint32, len(h.Files()))
	for _, f := range h.Files() {
		r, err := h.Open(f.Path)
		if err != nil {
			t.Fatalf("Open(%s): %v", f.Path, err)
		}
		data, err := io.ReadAll(r)
		if err != nil {
			t.Fatalf("ReadAll(%s): %v", f.Path, err)
		}
		if int64(len(data)) != f.Size {
			t.Fatalf("file %s size = %d, want %d", f.Path, len(data), f.Size)
		}
		crcs[f.Path] = crc32.Checksum(data, crcTable)
	}
	return crcs
}

// TestTwoConcurrentHoldsReleaseIndependently proves that a Shipper-style hold
// and a Clone-style hold taken at different LSNs keep their SSTable, .cpart,
// and stream .seg files readable independently across overwrites, columnar
// rewrites, stream deletions, and checkpoints.
func TestTwoConcurrentHoldsReleaseIndependently(t *testing.T) {
	disk := vfs.NewMem()
	it := openItMachine(t, disk)
	t.Cleanup(func() {
		if err := it.m.Close(); err != nil {
			t.Error(err)
		}
	})
	for i := range uint64(8) {
		it.apply(itInsert(t, string(rune('a'+i)), i+1, int64(i))...)
	}
	it.apply(logentry.StreamAppend{Stream: 1, Position: 0, Events: [][]byte{[]byte("ev0"), []byte("ev1"), []byte("ev2")}})
	it.seal(8)
	oldParts := it.m.ColumnarParts()
	if len(oldParts) != 1 {
		t.Fatalf("expected 1 cpart after seal, got %d", len(oldParts))
	}
	oldCPart := oldParts[0].Hash

	// Hold 1 (Shipper-style).
	p1, err := it.m.BeginHold()
	if err != nil {
		t.Fatalf("BeginHold 1: %v", err)
	}
	h1, err := p1.Wait()
	if err != nil {
		t.Fatalf("Wait 1: %v", err)
	}
	crc1 := readAllHeld(t, h1)

	// Advance state: overwrite row, rewrite cpart (retiring oldCPart), append & delete stream events.
	it.apply(itInsert(t, "a", 1, 999)...)
	it.apply(logentry.StreamAppend{Stream: 1, Position: 3, Events: [][]byte{[]byte("ev3")}})
	rewritePart := func(target [32]byte) {
		t.Helper()
		v, err := it.m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		b, err := v.BuildRewrite(itTable, itType, target, []colpart.Column{{ID: 1, Kind: colpart.KindInt64}}, func(r *colpart.Row, _, value []byte) (bool, error) {
			r.KVBytes = uint32(len(value))
			r.Values = append(r.Values[:0], colpart.Value{Int64: int64(binary.BigEndian.Uint64(value[len(value)-8:]))})
			return true, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := v.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := it.m.InstallProjection(b); err != nil {
			t.Fatalf("InstallProjection: %v", err)
		}
	}
	rewritePart(oldCPart)
	newParts := it.m.ColumnarParts()
	if len(newParts) != 1 || newParts[0].Hash == oldCPart {
		t.Fatalf("expected rewritten cpart different from %x, got %v", oldCPart, newParts)
	}
	newCPart := newParts[0].Hash
	if !onDisk(t, disk, cpartPath(oldCPart)) {
		t.Fatal("old cpart removed while Hold 1 still pins it")
	}

	// Hold 2 (Clone-style) at newer LSN with rewritten cpart and extended stream.
	p2, err := it.m.BeginHold()
	if err != nil {
		t.Fatalf("BeginHold 2: %v", err)
	}
	h2, err := p2.Wait()
	if err != nil {
		t.Fatalf("Wait 2: %v", err)
	}
	crc2 := readAllHeld(t, h2)
	if h2.LSN() <= h1.LSN() {
		t.Fatalf("Hold 2 LSN %d <= Hold 1 LSN %d", h2.LSN(), h1.LSN())
	}

	// Mutate further: update a row so rewrite produces a distinct hash, delete
	// stream positions, write a large value file, and rewrite newCPart away.
	it.apply(itInsert(t, "a", 1, 1000)...)
	it.apply(logentry.StreamDelete{Stream: 1, Ranges: []logentry.StreamPosRange{{Start: 0, End: 3}}})
	it.apply(logentry.TablePut{Key: []byte("zz"), Value: []byte(strings.Repeat("x", 40<<10))})
	rewritePart(newCPart)
	thirdParts := it.m.ColumnarParts()
	if len(thirdParts) != 1 || thirdParts[0].Hash == newCPart {
		t.Fatalf("expected third cpart different from %x, got %v", newCPart, thirdParts)
	}
	if err := it.m.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Releasing Hold 1 frees oldCPart while keeping every file of Hold 2 intact and bit-identical.
	if err := h1.Close(); err != nil {
		t.Fatalf("Close Hold 1: %v", err)
	}
	if onDisk(t, disk, cpartPath(oldCPart)) {
		t.Error("old cpart still on disk after Hold 1 closed")
	}
	if !onDisk(t, disk, cpartPath(newCPart)) {
		t.Error("new cpart removed while Hold 2 still pins it")
	}
	if got2 := readAllHeld(t, h2); len(got2) != len(crc2) {
		t.Fatalf("Hold 2 file count changed from %d to %d", len(crc2), len(got2))
	} else {
		for p, want := range crc2 {
			if got2[p] != want {
				t.Errorf("Hold 2 file %s crc = %08x, want %08x", p, got2[p], want)
			}
		}
	}
	if len(crc1) == 0 {
		t.Fatal("Hold 1 had no files")
	}

	// Releasing Hold 2 frees newCPart.
	if err := h2.Close(); err != nil {
		t.Fatalf("Close Hold 2: %v", err)
	}
	if onDisk(t, disk, cpartPath(newCPart)) {
		t.Error("new cpart still on disk after Hold 2 closed")
	}
}

// TestBeginHoldQueuesBehindInFlightFreeze proves that BeginHold while an
// earlier Freeze is blocked on a slow sync pins the exact current LSN without
// blocking subsequent Apply commits into the new active memtable.
func TestBeginHoldQueuesBehindInFlightFreeze(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := vfs.NewMem()
		var holdSync atomic.Bool
		entered := make(chan struct{})
		release := make(chan struct{})
		enterOnce := sync.OnceFunc(func() { close(entered) })
		relOnce := sync.OnceFunc(func() { close(release) })
		defer relOnce()

		fsys := &vfstest.HookFS{
			Base: mem,
			OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
				f, err := base.Create(name)
				if err != nil || !strings.HasPrefix(filepath.ToSlash(name), "state/kv/") {
					return f, err
				}
				return &vfstest.HookFile{Base: f, OnSync: func(base vfs.File) error {
					if holdSync.Load() {
						enterOnce()
						<-release
					}
					return base.Sync()
				}}, nil
			},
		}
		ex := background.New(background.Options{Clock: clock.Real{}})
		t.Cleanup(func() { _ = ex.Close() })
		m, err := Open(fsys, "state", Options{
			Tables:            kv.Options{Clock: clock.Real{}, Executor: ex},
			StreamSegmentSize: 1024,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() { _ = m.Close() })

		applyPut := func(lsn logentry.LSN, sec int, k, v string) {
			t.Helper()
			data, err := logentry.EncodeEntry(logentry.Entry{
				LeaderTime: time.Unix(1_700_000_000+int64(sec), 0),
				Mutations:  []logentry.Mutation{logentry.TablePut{Key: []byte(k), Value: []byte(v)}},
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(lsn, data); err != nil {
				t.Fatalf("Apply(%d): %v", lsn, err)
			}
		}

		applyPut(1, 1, "k1", "v1")
		applyPut(2, 2, "k2", "v2")
		holdSync.Store(true)
		fl, err := m.Freeze()
		if err != nil {
			t.Fatalf("Freeze: %v", err)
		}
		<-entered

		// Apply LSN 3..4 into active while flush of LSN 1..2 is blocked on disk sync.
		applyPut(3, 3, "k3", "v3")
		applyPut(4, 4, "k4", "v4")

		// BeginHold cuts at LSN 4 without blocking.
		p, err := m.BeginHold()
		if err != nil {
			t.Fatalf("BeginHold: %v", err)
		}

		// Apply LSN 5..6 immediately while sync of LSN 1..2 is still blocked.
		applyPut(5, 5, "k5", "v5")
		applyPut(6, 6, "k6", "v6")

		waitDone := make(chan struct{})
		var held *HeldSnapshot
		var waitErr error
		w := testworkers.Start(1, func(int) error {
			held, waitErr = p.Wait()
			close(waitDone)
			return nil
		})
		synctest.Wait()
		relOnce()
		holdSync.Store(false)
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if err := fl.Wait(); err != nil {
			t.Fatalf("fl.Wait: %v", err)
		}
		if waitErr != nil {
			t.Fatalf("PendingHold.Wait: %v", waitErr)
		}
		if held.LSN() != 4 || !held.LeaderTime().Equal(time.Unix(1_700_000_004, 0)) {
			t.Fatalf("held = (LSN:%d, time:%s), want (4, +4s)", held.LSN(), held.LeaderTime())
		}
		snap, err := held.Materialize()
		if err != nil {
			t.Fatalf("Materialize: %v", err)
		}
		// Close on HeldSnapshot after Materialize must be a no-op.
		if err := held.Close(); err != nil {
			t.Fatalf("held.Close after Materialize: %v", err)
		}
		defer func() { _ = snap.Close() }()
		if snap.LSN() != 4 {
			t.Fatalf("materialized snapshot LSN = %d, want 4", snap.LSN())
		}
	})
}

// TestPendingHoldAndMaterializeEndCleanlyOnInstall verifies that an
// InstallSnapshot during PendingHold.Wait or Materialize returns
// ErrSnapshotClosed without failing or calling OnBroken on the Machine.
func TestPendingHoldAndMaterializeEndCleanlyOnInstall(t *testing.T) {
	openSrc := func(t *testing.T) *Snapshot {
		t.Helper()
		ex := background.New(background.Options{Clock: clock.Real{}})
		t.Cleanup(func() { _ = ex.Close() })
		m, err := Open(vfs.NewMem(), "src", Options{
			Tables:      kv.Options{Clock: clock.Real{}, Executor: ex},
			CatalogOnly: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = m.Close() })
		for i := logentry.LSN(1); i <= 4; i++ {
			data, err := logentry.EncodeEntry(logentry.Entry{
				LeaderTime: time.Unix(1_700_000_000+int64(i), 0),
				Mutations:  []logentry.Mutation{logentry.TablePut{Key: []byte("k"), Value: []byte("v")}},
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(i, data); err != nil {
				t.Fatal(err)
			}
		}
		snap, err := m.TakeSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = snap.Close() })
		return snap
	}

	t.Run("during_wait", func(t *testing.T) {
		snap := openSrc(t)
		var broken atomic.Bool
		var holdSync atomic.Bool
		entered := make(chan struct{})
		release := make(chan struct{})
		enterOnce := sync.OnceFunc(func() { close(entered) })
		relOnce := sync.OnceFunc(func() { close(release) })
		defer relOnce()

		fsys := &vfstest.HookFS{
			Base: vfs.NewMem(),
			OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
				f, err := base.Create(name)
				if err != nil || !strings.HasPrefix(filepath.ToSlash(name), "dst/kv/") {
					return f, err
				}
				return &vfstest.HookFile{Base: f, OnSync: func(base vfs.File) error {
					if holdSync.Load() {
						enterOnce()
						<-release
					}
					return base.Sync()
				}}, nil
			},
		}
		ex := background.New(background.Options{Clock: clock.Real{}})
		t.Cleanup(func() { _ = ex.Close() })
		dst, err := Open(fsys, "dst", Options{
			Tables:      kv.Options{Clock: clock.Real{}, Executor: ex, OnBroken: func(error) { broken.Store(true) }},
			CatalogOnly: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = dst.Close() })

		// BeginHold on empty LSN 0 succeeds cleanly.
		p0, err := dst.BeginHold()
		if err != nil {
			t.Fatalf("BeginHold at LSN 0: %v", err)
		}
		h0, err := p0.Wait()
		if err != nil || h0.LSN() != 0 {
			t.Fatalf("Wait at LSN 0 = (%v, %v), want LSN 0", h0, err)
		}
		if err := h0.Close(); err != nil {
			t.Fatal(err)
		}

		data, err := logentry.EncodeEntry(logentry.Entry{
			LeaderTime: time.Unix(1_700_000_001, 0),
			Mutations:  []logentry.Mutation{logentry.TablePut{Key: []byte("a"), Value: []byte("1")}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := dst.Apply(1, data); err != nil {
			t.Fatal(err)
		}
		holdSync.Store(true)
		p, err := dst.BeginHold()
		if err != nil {
			t.Fatal(err)
		}
		<-entered

		waitDone := make(chan struct{})
		var waitErr error
		w := testworkers.Start(2, func(i int) error {
			if i == 0 {
				_, waitErr = p.Wait()
				close(waitDone)
				return nil
			}
			// InstallSnapshot ends the pending hold before waiting for flush
			// teardown in tables.Close.
			return dst.InstallSnapshot(snap)
		})
		// Wait proves InstallSnapshot cancels PendingHold.Wait while the KV
		// sync is still blocked; only then release the sync so InstallSnapshot
		// can close the old layers.
		<-waitDone
		holdSync.Store(false)
		relOnce()
		if err := w.Wait(); err != nil {
			t.Fatalf("workers: %v", err)
		}
		if !errors.Is(waitErr, ErrSnapshotClosed) {
			t.Fatalf("PendingHold.Wait err = %v, want ErrSnapshotClosed", waitErr)
		}
		if broken.Load() || dst.failure() != nil {
			t.Fatalf("InstallSnapshot during PendingHold.Wait broke Machine: broken=%t fail=%v", broken.Load(), dst.failure())
		}
	})

	t.Run("during_materialize", func(t *testing.T) {
		snap := openSrc(t)
		var broken atomic.Bool
		ex := background.New(background.Options{Clock: clock.Real{}})
		t.Cleanup(func() { _ = ex.Close() })
		dst, err := Open(vfs.NewMem(), "dst", Options{
			Tables:      kv.Options{Clock: clock.Real{}, Executor: ex, OnBroken: func(error) { broken.Store(true) }},
			CatalogOnly: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = dst.Close() })
		data, err := logentry.EncodeEntry(logentry.Entry{
			LeaderTime: time.Unix(1_700_000_001, 0),
			Mutations:  []logentry.Mutation{logentry.TablePut{Key: []byte("a"), Value: []byte("1")}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := dst.Apply(1, data); err != nil {
			t.Fatal(err)
		}
		p, err := dst.BeginHold()
		if err != nil {
			t.Fatal(err)
		}
		held, err := p.Wait()
		if err != nil {
			t.Fatal(err)
		}
		if err := dst.InstallSnapshot(snap); err != nil {
			t.Fatalf("InstallSnapshot: %v", err)
		}
		if _, err := held.Materialize(); !errors.Is(err, ErrSnapshotClosed) {
			t.Fatalf("Materialize after InstallSnapshot err = %v, want ErrSnapshotClosed", err)
		}
		if broken.Load() || dst.failure() != nil {
			t.Fatalf("Materialize after InstallSnapshot broke Machine: broken=%t fail=%v", broken.Load(), dst.failure())
		}
	})
}
