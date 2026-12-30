package statemachine

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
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
		sums, err := h.Check(f.Path, func() error { return nil })
		if err != nil {
			t.Fatalf("Check(%s): %v", f.Path, err)
		}
		r, err := h.Open(f.Path, sums)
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

func mustBeginPending(t *testing.T, m *Machine) *PendingHold {
	t.Helper()
	attempt, err := m.BeginHold()
	if err != nil {
		t.Fatalf("BeginHold: %v", err)
	}
	p, ok := attempt.(*PendingHold)
	if !ok {
		t.Fatalf("BeginHold returned %T, want *PendingHold", attempt)
	}
	return p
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
	p1 := mustBeginPending(t, it.m)
	h1, err := p1.Wait(t.Context())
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
	p2 := mustBeginPending(t, it.m)
	h2, err := p2.Wait(t.Context())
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

// TestBeginHoldReturnsFlushBusyBehindInFlightFreeze proves that BeginHold
// while an earlier Freeze is blocked on a slow sync returns FlushBusy (never
// queuing extra frozen memtables), lets Apply commits proceed immediately,
// keeps WriteBufferBytes bounded, honors ctx cancellation, and cuts cleanly
// at the latest LSN on retry after the first flush finishes.
func TestBeginHoldReturnsFlushBusyBehindInFlightFreeze(t *testing.T) {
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
				LeaderTime: ids.StampOf(time.Unix(1_700_000_000+int64(sec), 0)),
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
		stBefore, err := m.tables.Stats()
		if err != nil {
			t.Fatal(err)
		}

		// Repeated BeginHold calls return FlushBusy without adding frozen memtables.
		var busy FlushBusy
		for range 10 {
			attempt, err := m.BeginHold()
			if err != nil {
				t.Fatalf("BeginHold: %v", err)
			}
			var ok bool
			busy, ok = attempt.(FlushBusy)
			if !ok {
				t.Fatalf("BeginHold returned %T, want FlushBusy", attempt)
			}
		}
		stAfter, err := m.tables.Stats()
		if err != nil {
			t.Fatal(err)
		}
		if stAfter.WriteBufferBytes != stBefore.WriteBufferBytes {
			t.Fatalf("WriteBufferBytes grew from %d to %d across FlushBusy calls", stBefore.WriteBufferBytes, stAfter.WriteBufferBytes)
		}

		// Apply LSN 5..6 immediately while sync of LSN 1..2 is still blocked.
		applyPut(5, 5, "k5", "v5")
		applyPut(6, 6, "k6", "v6")

		// Canceling ctx while waiting in FlushBusy returns promptly.
		ctx, cancel := context.WithCancel(t.Context())
		cancelDone := make(chan error, 1)
		cw := testworkers.Start(1, func(int) error {
			res, err := busy.Wait(ctx)
			if _, ok := res.(HoldArmed); ok {
				cancelDone <- errors.New("unexpected HoldArmed on canceled FlushBusy.Wait")
				return nil
			}
			cancelDone <- err
			return nil
		})
		synctest.Wait()
		cancel()
		synctest.Wait()
		if err := cw.Wait(); err != nil {
			t.Fatal(err)
		}
		if err := <-cancelDone; !errors.Is(err, context.Canceled) {
			t.Fatalf("FlushBusy.Wait canceled err = %v, want context.Canceled", err)
		}

		waitDone := make(chan error, 1)
		w := testworkers.Start(1, func(int) error {
			res, err := busy.Wait(t.Context())
			if err != nil {
				waitDone <- err
				return nil
			}
			switch r := res.(type) {
			case HoldRetry:
				waitDone <- nil
			case HoldArmed:
				waitDone <- fmt.Errorf("unexpected HoldArmed at LSN %d without concurrent Apply", r.Hold.lsn)
			default:
				waitDone <- fmt.Errorf("unexpected flush busy result %T", res)
			}
			return nil
		})
		synctest.Wait()
		relOnce()
		holdSync.Store(false)
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if err := <-waitDone; err != nil {
			t.Fatalf("FlushBusy.Wait: %v", err)
		}
		if err := fl.Wait(); err != nil {
			t.Fatalf("fl.Wait: %v", err)
		}

		p := mustBeginPending(t, m)
		held, err := p.Wait(t.Context())
		if err != nil {
			t.Fatalf("PendingHold.Wait: %v", err)
		}
		if held.LSN() != 6 || held.LeaderTime() != opt.Some(ids.StampOf(time.Unix(1_700_000_006, 0))) {
			t.Fatalf("held = (LSN:%d, stamp:%v), want (6, +6s)", held.LSN(), held.LeaderTime())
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
		if snap.LSN() != 6 {
			t.Fatalf("materialized snapshot LSN = %d, want 6", snap.LSN())
		}
	})
}

// TestBeginHoldAndApplyDoNotBlockOnStreamCompaction proves BeginHold and
// subsequent Apply complete immediately while stream compaction sync is
// blocked, and the held .seg file remains readable until HeldSnapshot.Close.
func TestBeginHoldAndApplyDoNotBlockOnStreamCompaction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var holdSync atomic.Bool
		entered := make(chan struct{})
		release := make(chan struct{})
		enterOnce := sync.OnceFunc(func() { close(entered) })
		relOnce := sync.OnceFunc(func() { close(release) })
		defer relOnce()

		mem := vfs.NewMem()
		fsys := &vfstest.HookFS{
			Base: mem,
			OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
				f, err := base.Create(name)
				if err != nil || !strings.HasSuffix(name, ".seg.tmp") {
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
			StreamSegmentSize: 32 + 10*18,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = m.Close() })
		var evs [][]byte
		for i := range 12 {
			evs = append(evs, fmt.Appendf(nil, "%02d", i))
		}
		applyEntry := func(lsn logentry.LSN, sec int, mut logentry.Mutation) {
			t.Helper()
			data, err := logentry.EncodeEntry(logentry.Entry{
				LeaderTime: ids.StampOf(time.Unix(1_700_000_000+int64(sec), 0)),
				Mutations:  []logentry.Mutation{mut},
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(lsn, data); err != nil {
				t.Fatalf("Apply(%d): %v", lsn, err)
			}
		}
		applyEntry(1, 1, logentry.StreamAppend{Stream: 1, Position: 0, Events: evs})
		applyEntry(2, 2, logentry.StreamDelete{Stream: 1, Ranges: []logentry.StreamPosRange{{Start: 0, End: 7}}})

		holdSync.Store(true)
		var (
			p        *PendingHold
			held     *HeldSnapshot
			holdDone = make(chan struct{})
			cpErr    error
		)
		w := testworkers.Start(2, func(i int) error {
			if i == 0 {
				cpErr = m.Checkpoint()
				return nil
			}
			<-entered
			p = mustBeginPending(t, m)
			applyEntry(3, 3, logentry.TablePut{Key: []byte("k"), Value: []byte("v")})
			close(holdDone)
			return nil
		})
		<-entered
		synctest.Wait()
		select {
		case <-holdDone:
		default:
			relOnce()
			_ = w.Wait()
			t.Fatal("BeginHold or Apply blocked on stream compaction .seg.tmp sync")
		}
		relOnce()
		holdSync.Store(false)
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if cpErr != nil {
			t.Fatalf("Checkpoint: %v", cpErr)
		}
		var waitErr error
		held, waitErr = p.Wait(t.Context())
		if waitErr != nil {
			t.Fatalf("PendingHold.Wait: %v", waitErr)
		}
		_ = readAllHeld(t, held)
		if err := held.Close(); err != nil {
			t.Fatalf("held.Close: %v", err)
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
				LeaderTime: ids.StampOf(time.Unix(1_700_000_000+int64(i), 0)),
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
		p0 := mustBeginPending(t, dst)
		h0, err := p0.Wait(t.Context())
		if err != nil || h0.LSN() != 0 {
			t.Fatalf("Wait at LSN 0 = (%v, %v), want LSN 0", h0, err)
		}
		if err := h0.Close(); err != nil {
			t.Fatal(err)
		}

		data, err := logentry.EncodeEntry(logentry.Entry{
			LeaderTime: ids.StampOf(time.Unix(1_700_000_001, 0)),
			Mutations:  []logentry.Mutation{logentry.TablePut{Key: []byte("a"), Value: []byte("1")}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := dst.Apply(1, data); err != nil {
			t.Fatal(err)
		}
		holdSync.Store(true)
		p := mustBeginPending(t, dst)
		<-entered

		waitDone := make(chan struct{})
		var waitErr error
		w := testworkers.Start(2, func(i int) error {
			if i == 0 {
				_, waitErr = p.Wait(t.Context())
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

	t.Run("after_install", func(t *testing.T) {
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
			LeaderTime: ids.StampOf(time.Unix(1_700_000_001, 0)),
			Mutations:  []logentry.Mutation{logentry.TablePut{Key: []byte("a"), Value: []byte("1")}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := dst.Apply(1, data); err != nil {
			t.Fatal(err)
		}
		p := mustBeginPending(t, dst)
		held, err := p.Wait(t.Context())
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

func TestHeldSnapshotCloseAndMaterializeAfterMachineClose(t *testing.T) {
	var broken atomic.Bool
	ex := background.New(background.Options{Clock: clock.Real{}})
	t.Cleanup(func() { _ = ex.Close() })
	m, err := Open(vfs.NewMem(), "state", Options{
		Tables:            kv.Options{Clock: clock.Real{}, Executor: ex, OnBroken: func(error) { broken.Store(true) }},
		StreamSegmentSize: 1024,
	})
	if err != nil {
		t.Fatal(err)
	}
	data, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime: ids.StampOf(time.Unix(1_700_000_001, 0)),
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: []byte("a"), Value: []byte("1")},
			logentry.StreamAppend{Stream: 1, Position: 0, Events: [][]byte{[]byte("ev0")}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(1, data); err != nil {
		t.Fatal(err)
	}
	p := mustBeginPending(t, m)
	held, err := p.Wait(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var hasKV, hasStream bool
	for _, f := range held.Files() {
		if strings.HasPrefix(f.Path, tablesDir+"/") {
			hasKV = true
		}
		if strings.HasPrefix(f.Path, streamsDir+"/") {
			hasStream = true
		}
	}
	if !hasKV || !hasStream {
		t.Fatalf("held files %v missing kv or stream file", held.Files())
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := held.Materialize(); !errors.Is(err, ErrClosed) || errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("Materialize after Close err = %v, want ErrClosed without ErrDataCorrupted", err)
	}
	if broken.Load() || m.failure() != nil {
		t.Fatalf("Materialize after Close broke Machine: broken=%t fail=%v", broken.Load(), m.failure())
	}
	if err := held.Close(); err != nil {
		t.Fatalf("held.Close: %v", err)
	}
}

func TestMachineCloseDuringPendingHoldWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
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
			Tables:            kv.Options{Clock: clock.Real{}, Executor: ex, OnBroken: func(error) { broken.Store(true) }},
			StreamSegmentSize: 1024,
		})
		if err != nil {
			t.Fatal(err)
		}
		data, err := logentry.EncodeEntry(logentry.Entry{
			LeaderTime: ids.StampOf(time.Unix(1_700_000_001, 0)),
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: []byte("a"), Value: []byte("1")},
				logentry.StreamAppend{Stream: 1, Position: 0, Events: [][]byte{[]byte("ev0")}},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(1, data); err != nil {
			t.Fatal(err)
		}
		holdSync.Store(true)
		p := mustBeginPending(t, m)
		<-entered

		waitDone := make(chan struct{})
		var (
			waitErr  error
			closeErr error
		)
		w := testworkers.Start(2, func(i int) error {
			if i == 0 {
				_, waitErr = p.Wait(t.Context())
				close(waitDone)
				return nil
			}
			closeErr = m.Close()
			return nil
		})
		synctest.Wait()
		select {
		case <-waitDone:
		default:
			holdSync.Store(false)
			relOnce()
			_ = w.Wait()
			t.Fatal("PendingHold.Wait did not return ErrClosed while Close ran during blocked KV sync")
		}
		holdSync.Store(false)
		relOnce()
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if closeErr != nil {
			t.Fatalf("Close: %v", closeErr)
		}
		if !errors.Is(waitErr, ErrClosed) || errors.Is(waitErr, diskerr.ErrDataCorrupted) {
			t.Fatalf("PendingHold.Wait err = %v, want ErrClosed without ErrDataCorrupted", waitErr)
		}
		if broken.Load() || m.failure() != nil {
			t.Fatalf("Close during PendingHold.Wait broke Machine: broken=%t fail=%v", broken.Load(), m.failure())
		}
	})
}

func TestPromotePendingStoppedReturnsErrClosed(t *testing.T) {
	t.Run("stopped_after_pending_cleared", func(t *testing.T) {
		v := newViews(nil)
		v.stop(ErrClosed)
		p := &PendingHold{lsn: 1}
		ok, err := v.promotePending(p, &Snapshot{})
		if ok || !errors.Is(err, ErrClosed) || errors.Is(err, ErrSnapshotClosed) {
			t.Fatalf("promotePending = (%t, %v), want (false, ErrClosed)", ok, err)
		}
	})

	t.Run("ended_by_install_preserves_snapshot_closed", func(t *testing.T) {
		v := newViews(nil)
		v.stop(ErrClosed)
		p := &PendingHold{lsn: 1, ended: true, endErr: ErrSnapshotClosed}
		ok, err := v.promotePending(p, &Snapshot{})
		if ok || !errors.Is(err, ErrSnapshotClosed) {
			t.Fatalf("promotePending = (%t, %v), want (false, ErrSnapshotClosed)", ok, err)
		}
	})

	t.Run("cleared_without_stop_returns_snapshot_closed", func(t *testing.T) {
		v := newViews(nil)
		p := &PendingHold{lsn: 1}
		ok, err := v.promotePending(p, &Snapshot{})
		if ok || !errors.Is(err, ErrSnapshotClosed) {
			t.Fatalf("promotePending = (%t, %v), want (false, ErrSnapshotClosed)", ok, err)
		}
	})
}

func TestHeldSnapshotOpenBoundsAndPathValidation(t *testing.T) {
	disk := vfs.NewMem()
	var broken atomic.Int32
	ex := background.New(background.Options{Clock: clock.Real{}})
	t.Cleanup(func() { _ = ex.Close() })
	m, err := Open(disk, "state", Options{
		Tables:            kv.Options{Clock: clock.Real{}, Executor: ex, OnBroken: func(error) { broken.Add(1) }},
		StreamSegmentSize: 1024,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	apply := func(lsn logentry.LSN, evs ...string) {
		t.Helper()
		raw := make([][]byte, len(evs))
		for i, ev := range evs {
			raw[i] = []byte(ev)
		}
		pos := logentry.StreamPos(0)
		if lsn > 1 {
			pos = 2
		}
		data, err := logentry.EncodeEntry(logentry.Entry{
			LeaderTime: ids.StampOf(time.Unix(1_700_000_000+int64(lsn), 0)),
			Mutations:  []logentry.Mutation{logentry.StreamAppend{Stream: 1, Position: pos, Events: raw}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(lsn, data); err != nil {
			t.Fatal(err)
		}
	}
	apply(1, "ev0", "ev1")
	p := mustBeginPending(t, m)
	held, err := p.Wait(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Close() }()

	var segFile SnapshotFile
	found := false
	for _, f := range held.Files() {
		if strings.HasPrefix(f.Path, streamsDir+"/") {
			segFile = f
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("held files %v missing stream segment", held.Files())
	}
	r0, err := held.snap.Open(segFile.Path)
	if err != nil {
		t.Fatal(err)
	}
	origBytes, err := io.ReadAll(r0)
	if err != nil {
		t.Fatal(err)
	}

	// Grow the held .seg file in place with a subsequent StreamAppend.
	apply(2, "ev2-much-longer-payload", "ev3-even-longer-payload")
	info, err := disk.Stat(filepath.Join("state", filepath.FromSlash(segFile.Path)))
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() <= segFile.Size {
		t.Fatalf("segment file size %d did not grow past held size %d", info.Size(), segFile.Size)
	}

	r1, err := held.snap.Open(segFile.Path)
	if err != nil {
		t.Fatal(err)
	}
	if r1.Size() != segFile.Size {
		t.Fatalf("SectionReader.Size() = %d, want %d", r1.Size(), segFile.Size)
	}
	got, err := io.ReadAll(r1)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, origBytes) {
		t.Fatalf("held segment bytes changed after StreamAppend: got %d bytes, want %d", len(got), len(origBytes))
	}
	if n, err := r1.ReadAt(make([]byte, 1), segFile.Size); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("ReadAt at held size = (%d, %v), want (0, io.EOF)", n, err)
	}

	sums, err := held.Check(segFile.Path, func() error { return nil })
	if err != nil {
		t.Fatalf("held.Check(%q) after growth = %v", segFile.Path, err)
	}
	r2, err := held.Open(segFile.Path, sums)
	if err != nil {
		t.Fatalf("held.Open(%q) after growth = %v", segFile.Path, err)
	}
	gotChecked, err := io.ReadAll(r2)
	if err != nil {
		t.Fatalf("io.ReadAll(held.Open(%q)) after growth = %v", segFile.Path, err)
	}
	if !slices.Equal(gotChecked, origBytes) {
		t.Fatalf("held.Open segment bytes changed after StreamAppend: got %d bytes, want %d", len(gotChecked), len(origBytes))
	}
	if n := broken.Load(); n != 0 {
		t.Fatalf("reading grown held segment called OnBroken %d times", n)
	}

	// Invalid, escaped, and unknown paths must be rejected with fs.ErrNotExist.
	for _, bad := range []string{"../secret", "kv/../streams/x", "kv/missing.sst", ""} {
		if _, err := held.Check(bad, func() error { return nil }); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("held.Check(%q) err = %v, want fs.ErrNotExist", bad, err)
		}
		if _, err := held.Open(bad, FileSums{}); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("held.Open(%q) err = %v, want fs.ErrNotExist", bad, err)
		}
	}
}

func TestPendingHoldWaitKVFlushFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var broken atomic.Bool
		var holdSync atomic.Bool
		var syncErr atomic.Pointer[error]
		entered := make(chan struct{})
		release := make(chan struct{})
		enterOnce := sync.OnceFunc(func() { close(entered) })
		relOnce := sync.OnceFunc(func() { close(release) })
		defer relOnce()

		fsys := &vfstest.HookFS{
			Base: vfs.NewMem(),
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
					if p := syncErr.Load(); p != nil {
						return *p
					}
					return base.Sync()
				}}, nil
			},
		}
		ex := background.New(background.Options{Clock: clock.Real{}})
		t.Cleanup(func() { _ = ex.Close() })
		m, err := Open(fsys, "state", Options{
			Tables:            kv.Options{Clock: clock.Real{}, Executor: ex, OnBroken: func(error) { broken.Store(true) }},
			StreamSegmentSize: 1024,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = m.Close() })
		data, err := logentry.EncodeEntry(logentry.Entry{
			LeaderTime: ids.StampOf(time.Unix(1_700_000_001, 0)),
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: []byte("a"), Value: []byte("1")},
				logentry.StreamAppend{Stream: 1, Position: 0, Events: [][]byte{[]byte("ev0")}},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(1, data); err != nil {
			t.Fatal(err)
		}
		wantErr := errors.New("kv sync failure")
		holdSync.Store(true)
		p := mustBeginPending(t, m)
		<-entered
		var waitErr error
		w := testworkers.Start(1, func(int) error {
			_, waitErr = p.Wait(t.Context())
			return nil
		})
		synctest.Wait()
		syncErr.Store(&wantErr)
		holdSync.Store(false)
		relOnce()
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if !errors.Is(waitErr, wantErr) {
			t.Fatalf("PendingHold.Wait err = %v, want %v", waitErr, wantErr)
		}
		if m.failure() == nil {
			t.Fatal("Machine.failure() is nil after KV flush failure")
		}
		m.views.mu.Lock()
		pending := len(m.views.pendingHolds)
		m.views.mu.Unlock()
		if pending != 0 {
			t.Fatalf("pendingHolds = %d after failure, want 0", pending)
		}
	})
}

func TestFinishHoldWaiterTransitionsToDone(t *testing.T) {
	v := newViews(nil)

	t.Run("armed_becomes_done", func(t *testing.T) {
		p := &PendingHold{}
		hw := &holdWaiter{finished: make(chan struct{}), state: hwArmed{pending: p}}
		res, err := v.finishHoldWaiter(hw, nil, nil)
		if err != nil {
			t.Fatalf("finishHoldWaiter: %v", err)
		}
		armed, ok := res.(HoldArmed)
		if !ok || armed.Hold != p {
			t.Fatalf("result = %#v, want HoldArmed{Hold: %p}", res, p)
		}
		if _, ok := hw.state.(hwDone); !ok {
			t.Fatalf("hw.state = %T, want hwDone", hw.state)
		}
	})

	t.Run("retry_becomes_done", func(t *testing.T) {
		hw := &holdWaiter{finished: make(chan struct{}), state: hwQueued{}}
		if err := v.addHoldWaiter(hw); err != nil {
			t.Fatal(err)
		}
		res, err := v.finishHoldWaiter(hw, nil, nil)
		if err != nil {
			t.Fatalf("finishHoldWaiter: %v", err)
		}
		if _, ok := res.(HoldRetry); !ok {
			t.Fatalf("result = %T, want HoldRetry", res)
		}
		if _, ok := hw.state.(hwDone); !ok {
			t.Fatalf("hw.state = %T, want hwDone", hw.state)
		}
	})

	t.Run("claimed_armed_becomes_done", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			_, cancel := context.WithCancel(t.Context())
			defer cancel()
			p := &PendingHold{}
			hw := &holdWaiter{cancel: cancel, finished: make(chan struct{})}
			if err := v.addHoldWaiter(hw); err != nil {
				t.Fatal(err)
			}
			if got := v.claimHoldWaiter(); got != hw {
				t.Fatalf("claimHoldWaiter = %v, want %v", got, hw)
			}
			var (
				res FlushBusyResult
				err error
			)
			w := testworkers.Start(1, func(int) error {
				res, err = v.finishHoldWaiter(hw, nil, nil)
				return nil
			})
			synctest.Wait()
			if derr := v.deliverHoldWaiter(hw, p); derr != nil {
				t.Fatalf("deliverHoldWaiter: %v", derr)
			}
			if werr := w.Wait(); werr != nil {
				t.Fatal(werr)
			}
			if err != nil {
				t.Fatalf("finishHoldWaiter: %v", err)
			}
			armed, ok := res.(HoldArmed)
			if !ok || armed.Hold != p {
				t.Fatalf("result = %#v, want HoldArmed{Hold: %p}", res, p)
			}
			if _, ok := hw.state.(hwDone); !ok {
				t.Fatalf("hw.state = %T, want hwDone", hw.state)
			}
		})
	})
}
