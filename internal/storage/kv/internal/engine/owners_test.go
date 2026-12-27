package engine

import (
	"io/fs"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/disk"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

func TestPinPoolClaimOldestFIFOAndAccounting(t *testing.T) {
	e := mustOpen(t, options(vfs.NewMem(), pinnedFixed(1<<30), nil))
	b := memlimit.NewBudget(0)
	p := newPinPool(150, b)
	checkAccount := func(step string) {
		t.Helper()
		if got := b.Used(memlimit.PinnedMemtables); got != p.memory {
			t.Fatalf("%s: Used(PinnedMemtables) = %d, pool memory = %d, want equal", step, got, p.memory)
		}
	}

	h1 := &heldMem{owner: e, state: inMemory, size: 100}
	h2 := &heldMem{owner: e, state: inMemory, size: 100}
	h3 := &heldMem{owner: e, state: inMemory, size: 100}
	h1.src.Store(&memSource{m: emptyMemtable(e.fixed)})
	h2.src.Store(&memSource{m: emptyMemtable(e.fixed)})
	h3.src.Store(&memSource{m: emptyMemtable(e.fixed)})

	n1 := p.add(e, h1, 100)
	n2 := p.add(e, h2, 100)
	n3 := p.add(e, h3, 100)
	checkAccount("queued")

	// Mutating owner-guarded heldMem.size must never affect pinPool accounting.
	h1.size = 9999
	h2.size = 8888
	h3.size = 7777

	if got := p.Memory(); got != 300 {
		t.Fatalf("Memory = %d, want 300", got)
	}

	// FIFO claim 1: n1 moves first.
	got1, m1 := p.claimOldest(150)
	if got1 != n1 || m1 == nil {
		t.Fatalf("first claimOldest = (%p, %v), want (%p, non-nil)", got1, m1, n1)
	}
	if p.movingBytes != 100 || p.memory != 300 {
		t.Fatalf("after claim 1: memory=%d moving=%d, want 300, 100", p.memory, p.movingBytes)
	}
	checkAccount("n1 moving")

	// FIFO claim 2: n2 moves next; remaining non-moving memory is 100 <= 150.
	got2, m2 := p.claimOldest(150)
	if got2 != n2 || m2 == nil {
		t.Fatalf("second claimOldest = (%p, %v), want (%p, non-nil)", got2, m2, n2)
	}
	if p.movingBytes != 200 || p.memory != 300 {
		t.Fatalf("after claim 2: memory=%d moving=%d, want 300, 200", p.memory, p.movingBytes)
	}
	checkAccount("n2 moving")
	if got3, _ := p.claimOldest(150); got3 != nil {
		t.Fatalf("third claimOldest = %p, want nil when non-moving memory is within limit", got3)
	}

	// clearMoving is idempotent and subtracts pinNode.size only once.
	p.clearMoving(n1)
	p.clearMoving(n1)
	if p.movingBytes != 100 || p.memory != 300 {
		t.Fatalf("after clearMoving(n1) twice: memory=%d moving=%d, want 300, 100", p.memory, p.movingBytes)
	}
	checkAccount("n1 parked")

	// remove subtracts both memory and movingBytes for an in-flight node, once.
	p.remove(n2)
	p.remove(n2)
	if p.movingBytes != 0 || p.memory != 200 {
		t.Fatalf("after remove(n2) twice: memory=%d moving=%d, want 200, 0", p.memory, p.movingBytes)
	}
	checkAccount("moving n2 removed")

	// remove of a parked node subtracts its memory without disturbing queued nodes.
	p.remove(n1)
	p.remove(n1)
	if p.movingBytes != 0 || p.memory != 100 || p.head != n3 || p.tail != n3 {
		t.Fatalf("after remove(n1) twice: memory=%d moving=%d head=%p tail=%p, want 100, 0, %p, %p", p.memory, p.movingBytes, p.head, p.tail, n3, n3)
	}
	checkAccount("parked n1 removed")
	if got := p.Memory(); got != 100 {
		t.Fatalf("Memory after remove(n1) = %d, want 100", got)
	}

	// remove unlinks a queued node and subtracts its memory without touching movingBytes.
	p.remove(n3)
	p.remove(n3)
	if p.movingBytes != 0 || p.memory != 0 || p.head != nil || p.tail != nil {
		t.Fatalf("after remove(n3) twice: memory=%d moving=%d head=%p tail=%p, want empty", p.memory, p.movingBytes, p.head, p.tail)
	}
	checkAccount("queued n3 removed")
}

func TestPinPoolConcurrentClaimOldestVsUnpinAndClose(t *testing.T) {
	f := pinnedFixed(1 << 30)
	pool := NewPool(f, nil, nil, nil)
	t.Cleanup(func() {
		if err := pool.Close(); err != nil {
			t.Errorf("Pool.Close: %v", err)
		}
	})
	o1 := options(vfs.NewMem(), f, nil)
	o1.Dir, o1.Pool = "s1", pool
	o2 := options(vfs.NewMem(), f, nil)
	o2.Dir, o2.Pool = "s2", pool
	e1 := mustOpen(t, o1)
	e2 := mustOpen(t, o2)

	var snaps [16]*Snapshot
	want := map[string]string{}
	for i := range snaps {
		target := e1
		if i%2 == 1 {
			target = e2
		}
		mustWrite(t, target, "", roundOps(i, want)...)
		snaps[i] = mustView(t, target)
		mustFlush(t, target)
	}
	if got := pool.PinnedMemoryBytes(); got == 0 {
		t.Fatal("expected in-memory pinned memtables before concurrent claim/unpin")
	}
	pool.pins.mu.Lock()
	pool.pins.limit = 0
	pool.pins.mu.Unlock()
	// Run claimOldest/move concurrently with unpin (snapshot Close).
	err := testworkers.Start(4, func(id int) error {
		switch id {
		case 0:
			return e1.movePinned()
		case 1:
			return e2.movePinned()
		case 2:
			for i := 0; i < len(snaps); i += 2 {
				if err := snaps[i].Close(); err != nil {
					return err
				}
			}
			return nil
		default:
			for i := 1; i < len(snaps); i += 2 {
				if err := snaps[i].Close(); err != nil {
					return err
				}
			}
			return nil
		}
	}).Wait()
	if err != nil {
		t.Fatal(err)
	}
	if err := e1.Close(); err != nil {
		t.Fatal(err)
	}
	if err := e2.Close(); err != nil {
		t.Fatal(err)
	}
	if got := pool.PinnedMemoryBytes(); got != 0 {
		t.Fatalf("PinnedMemoryBytes after close = %d, want 0", got)
	}
	pool.pins.mu.Lock()
	head, tail, moving := pool.pins.head, pool.pins.tail, pool.pins.movingBytes
	pool.pins.mu.Unlock()
	if head != nil || tail != nil || moving != 0 {
		t.Fatalf("pinPool not empty after close: head=%p tail=%p moving=%d", head, tail, moving)
	}
}

func TestMemPoolEntryLifecycleAndCloseRemovesEntry(t *testing.T) {
	var limit atomic.Int64
	limit.Store(100)
	budget := memlimit.NewBudget(0)
	pool := NewPool(testFixed(), limit.Load, budget, nil)
	t.Cleanup(func() {
		if err := pool.Close(); err != nil {
			t.Errorf("Pool.Close: %v", err)
		}
	})
	o1 := options(vfs.NewMem(), testFixed(), nil)
	o1.Dir, o1.Pool = "m1", pool
	o2 := options(vfs.NewMem(), testFixed(), nil)
	o2.Dir, o2.Pool = "m2", pool
	o3 := options(vfs.NewMem(), testFixed(), nil)
	o3.Dir, o3.Pool = "m3", pool
	e1 := mustOpen(t, o1)
	e2 := mustOpen(t, o2)
	e3 := mustOpen(t, o3)

	mp := pool.mem
	mp.mu.Lock()
	nEntries := len(mp.entries)
	mp.mu.Unlock()
	if nEntries != 3 {
		t.Fatalf("memPool entries after open = %d, want 3", nEntries)
	}

	mp.set(e1, 50, 0, false)
	mp.set(e2, 40, 0, false)
	mp.set(e3, 40, 0, false)
	if got := mp.bytes(); got != 130 {
		t.Fatalf("memPool bytes = %d, want 130", got)
	}
	mp.set(e3, 80, 0, false)
	if got := mp.bytes(); got != 170 || budget.Used(memlimit.Memtables) != 170 {
		t.Fatalf("memPool bytes=%d budget.Used=%d after update, want 170", got, budget.Used(memlimit.Memtables))
	}

	// Leave removes entry and subtracts its held bytes cleanly.
	if err := e3.Close(); err != nil {
		t.Fatal(err)
	}
	mp.mu.Lock()
	e3Present := slices.ContainsFunc(mp.entries, func(en *memPoolEntry) bool {
		return en.storeID == e3.storeID
	})
	afterE3 := len(mp.entries)
	mp.mu.Unlock()
	if e3Present || afterE3 != 2 {
		t.Fatalf("after e3.Close: e3Present=%t len=%d, want false, 2", e3Present, afterE3)
	}
	if got := mp.bytes(); got != 90 || budget.Used(memlimit.Memtables) != 90 {
		t.Fatalf("memPool bytes=%d budget.Used=%d after e3.Close, want 90", got, budget.Used(memlimit.Memtables))
	}
	if err := e1.Close(); err != nil {
		t.Fatal(err)
	}
	if err := e2.Close(); err != nil {
		t.Fatal(err)
	}
	mp.mu.Lock()
	finalLen := len(mp.entries)
	finalUsed := mp.used
	mp.mu.Unlock()
	if finalLen != 0 || finalUsed != 0 || budget.Used(memlimit.Memtables) != 0 {
		t.Fatalf("after closing all engines: len=%d used=%d budget.Used=%d, want 0", finalLen, finalUsed, budget.Used(memlimit.Memtables))
	}
}

// TestPoolCloseGivesBackTheMemtableBytes closes a Pool while it still counts
// memtable bytes: the budget counts none of them from then on, also after an
// engine sets its bytes or leaves the Pool.
func TestPoolCloseGivesBackTheMemtableBytes(t *testing.T) {
	budget := memlimit.NewBudget(0)
	pool := NewPool(testFixed(), nil, budget, nil)
	o := options(vfs.NewMem(), testFixed(), nil)
	o.Dir, o.Pool = "m1", pool
	e := mustOpen(t, o)
	pool.mem.set(e, 50, 0, false)
	if got := budget.Used(memlimit.Memtables); got != 50 {
		t.Fatalf("Used(Memtables) = %d, want 50", got)
	}
	if err := pool.Close(); err != nil {
		t.Fatal(err)
	}
	if got := budget.Used(memlimit.Memtables); got != 0 {
		t.Fatalf("Used(Memtables) after Pool.Close = %d, want 0", got)
	}
	pool.mem.set(e, 70, 0, false)
	if got := budget.Used(memlimit.Memtables); got != 0 {
		t.Fatalf("Used(Memtables) after a set on a closed Pool = %d, want 0", got)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	if got := budget.Used(memlimit.Memtables); got != 0 {
		t.Fatalf("Used(Memtables) after the engine left a closed Pool = %d, want 0", got)
	}
}

func TestStepGateValueScanBlocksCloseAndWaiter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
		e.steps.lock()
		e.steps.beginValueScan()

		closeDone := make(chan error, 1)
		waitDone := make(chan struct{}, 1)
		go func() { closeDone <- e.Close() }()
		go func() {
			e.steps.lock()
			if e.steps.valueScanActive() {
				e.steps.waitValueScan()
			}
			e.steps.unlock()
			waitDone <- struct{}{}
		}()
		synctest.Wait()
		if len(closeDone) != 0 || len(waitDone) != 0 {
			t.Fatalf("Close or value-scan waiter returned while valueScan was active: close=%d wait=%d", len(closeDone), len(waitDone))
		}
		e.steps.endValueScan()
		e.steps.unlock()
		synctest.Wait()
		if err := <-closeDone; err != nil {
			t.Fatalf("Close after endValueScan: %v", err)
		}
		<-waitDone
	})
}

func TestSpillGateEnsuresTempOnce(t *testing.T) {
	var stats, mkdirs, syncs int
	base := vfs.NewMem()
	if err := base.Mkdir(dir); err != nil {
		t.Fatal(err)
	}
	hook := &vfstest.HookFS{
		Base: base,
		OnStat: func(fsys vfs.FS, path string) (fs.FileInfo, error) {
			stats++
			return fsys.Stat(path)
		},
		OnMkdir: func(fsys vfs.FS, path string) error {
			mkdirs++
			return fsys.Mkdir(path)
		},
		OnOpenDir: func(fsys vfs.FS, path string) (vfs.Dir, error) {
			d, err := fsys.OpenDir(path)
			if err != nil {
				return nil, err
			}
			return &vfstest.HookDir{
				Base: d,
				OnSync: func(base vfs.Dir) error {
					syncs++
					return base.Sync()
				},
			}, nil
		},
	}
	fs := disk.New(hook, func(error) {})
	var g spillGate
	tempDir := dir + "/" + manifest.TempDir
	g.lock()
	if err := g.ensureTemp(fs, dir, tempDir); err != nil {
		t.Fatal(err)
	}
	if stats != 1 || mkdirs != 1 || syncs != 1 {
		t.Fatalf("first ensureTemp calls: stat=%d mkdir=%d sync=%d, want 1, 1, 1", stats, mkdirs, syncs)
	}
	if err := g.ensureTemp(fs, dir, tempDir); err != nil {
		t.Fatal(err)
	}
	g.unlock()
	if stats != 1 || mkdirs != 1 || syncs != 1 {
		t.Fatalf("second ensureTemp calls: stat=%d mkdir=%d sync=%d, want still 1, 1, 1", stats, mkdirs, syncs)
	}
}

func TestMemPoolMakeRoomVictimSelection(t *testing.T) {
	openIn := func(t *testing.T, pool *Pool, dir string) *Engine {
		t.Helper()
		o := options(vfs.NewMem(), testFixed(), nil)
		o.Dir, o.Pool = dir, pool
		return mustOpen(t, o)
	}

	t.Run("largest_active_memtable", func(t *testing.T) {
		limit := int64(1 << 40)
		pool := NewPool(testFixed(), func() int64 { return limit }, nil, nil)
		small := openIn(t, pool, "small")
		large := openIn(t, pool, "large")
		mustWrite(t, small, "", set("k", string(make([]byte, 1000))))
		mustWrite(t, large, "", set("k", string(make([]byte, 9000))))
		limit = pool.MemtableBytes()
		if pool.MakeRoom(0) {
			t.Fatal("MakeRoom reported room at the limit")
		}
		if large.versions.frozen == nil || small.versions.frozen != nil {
			t.Fatalf("large frozen=%t small frozen=%t, want true, false", large.versions.frozen != nil, small.versions.frozen != nil)
		}
	})

	t.Run("tie_break_by_store_id", func(t *testing.T) {
		limit := int64(1 << 40)
		pool := NewPool(testFixed(), func() int64 { return limit }, nil, nil)
		first := openIn(t, pool, "first")
		second := openIn(t, pool, "second")
		if first.storeID >= second.storeID {
			t.Fatalf("expected first.storeID (%d) < second.storeID (%d)", first.storeID, second.storeID)
		}
		payload := string(make([]byte, 4000))
		mustWrite(t, first, "", set("k", payload))
		mustWrite(t, second, "", set("k", payload))
		limit = pool.MemtableBytes()
		if pool.MakeRoom(0) {
			t.Fatal("MakeRoom reported room at the limit")
		}
		if first.versions.frozen == nil || second.versions.frozen != nil {
			t.Fatalf("first frozen=%t second frozen=%t, want true, false", first.versions.frozen != nil, second.versions.frozen != nil)
		}
	})

	t.Run("half_limit_threshold", func(t *testing.T) {
		limit := int64(1400)
		pool := NewPool(testFixed(), func() int64 { return limit }, nil, nil)
		eActive := openIn(t, pool, "active")
		eFrozen := openIn(t, pool, "frozen")
		// Seed a real batch so Freeze actually freezes if MakeRoom selects eActive.
		mustWrite(t, eActive, "", set("k", "v"))
		pool.mem.set(eActive, 699, 0, false)
		pool.mem.set(eFrozen, 0, 701, true)
		if pool.MakeRoom(0) {
			t.Fatal("MakeRoom reported room at the limit")
		}
		if eActive.versions.frozen != nil {
			t.Fatal("MakeRoom froze active memtable when active total was below half of the limit")
		}
		// At exactly half of the limit (700/1400), MakeRoom freezes the active victim.
		pool.mem.set(eActive, 700, 0, false)
		pool.mem.set(eFrozen, 0, 700, true)
		if pool.MakeRoom(0) {
			t.Fatal("MakeRoom reported room at the limit")
		}
		if eActive.versions.frozen == nil {
			t.Fatal("MakeRoom did not freeze active memtable when active total reached half of the limit")
		}
	})

	t.Run("skip_store_with_frozen_memtable", func(t *testing.T) {
		limit := int64(1 << 40)
		pool := NewPool(testFixed(), func() int64 { return limit }, nil, nil)
		withFrozen := openIn(t, pool, "with_frozen")
		withoutFrozen := openIn(t, pool, "without_frozen")
		mustWrite(t, withFrozen, "", set("k0", "seed"))
		if err := withFrozen.Freeze(); err != nil {
			t.Fatal(err)
		}
		mustWrite(t, withFrozen, "", set("k1", string(make([]byte, 9000))))
		mustWrite(t, withoutFrozen, "", set("k1", string(make([]byte, 2000))))
		limit = pool.MemtableBytes()
		if pool.MakeRoom(0) {
			t.Fatal("MakeRoom reported room at the limit")
		}
		if withoutFrozen.versions.frozen == nil {
			t.Fatal("MakeRoom did not freeze eligible store without a frozen memtable")
		}
	})
}
