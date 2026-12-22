package node

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// slowSyncFS is an FS whose files under dir run onSync, when it is not nil,
// before each File.Sync. While onSync is set, it counts in heldCreates the
// files that it creates outside dir.
type slowSyncFS struct {
	vfstest.HookFS
	dir          string
	onSync       atomic.Pointer[func()]
	watchCreates atomic.Bool
	heldCreates  atomic.Int32
}

func newSlowSyncFS(dir string) *slowSyncFS {
	f := &slowSyncFS{dir: dir}
	f.HookFS = vfstest.HookFS{
		Base: vfs.NewMem(),
		OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
			if f.watchCreates.Load() && !f.inDir(name) {
				f.heldCreates.Add(1)
			}
			file, err := base.Create(name)
			return f.wrap(name, file, err)
		},
		OnOpenReadWrite: func(base vfs.FS, name string) (vfs.File, error) {
			file, err := base.OpenReadWrite(name)
			return f.wrap(name, file, err)
		},
	}
	return f
}

func (f *slowSyncFS) inDir(name string) bool {
	return strings.HasPrefix(filepath.ToSlash(name), f.dir+"/")
}

func (f *slowSyncFS) wrap(name string, file vfs.File, err error) (vfs.File, error) {
	if err != nil || !f.inDir(name) {
		return file, err
	}
	return &vfstest.HookFile{Base: file, OnSync: func(base vfs.File) error {
		if h := f.onSync.Load(); h != nil {
			(*h)()
		}
		return base.Sync()
	}}, nil
}

// slowCheckpoint is a node whose KV Store of the Global Shard holds each
// sync of a file while hold is on, until release closes.
type slowCheckpoint struct {
	n    *Node
	fsys *slowSyncFS
	// holding closes at the first sync that waits, and applyHeld is true
	// when the lock of the apply of the Global Shard was held then.
	holding     chan struct{}
	applyHeld   atomic.Bool
	release     chan struct{}
	holdOnce    sync.Once
	releaseOnce sync.Once
}

// openSlowCheckpoint opens a node on a slowSyncFS, with a checkpoint at LSN
// 2 of the Global Shard, and no hold.
func openSlowCheckpoint(t *testing.T) *slowCheckpoint {
	t.Helper()
	fsys := newSlowSyncFS(filepath.ToSlash(filepath.Join(ShardDir("data", shardmap.GlobalID), "kv")))
	h, _, _ := testHalter()
	n, err := Open(withExecutor(t, Options{FS: fsys, Dir: "data", Clock: clock.NewVirtual(clock.Real{}), Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open the node: %v", err)
	}
	entries, _ := sizedEntries(t, 2)
	applyEach(t, n, entries)
	s := &slowCheckpoint{n: n, fsys: fsys, holding: make(chan struct{}), release: make(chan struct{})}
	t.Cleanup(s.open)
	return s
}

// hold makes each sync of the KV Store of the Global Shard wait until open.
func (s *slowCheckpoint) hold() {
	fn := func() {
		s.holdOnce.Do(func() {
			if s.n.global.applyMu.TryLock() {
				s.n.global.applyMu.Unlock()
			} else {
				s.applyHeld.Store(true)
			}
			close(s.holding)
		})
		<-s.release
	}
	s.fsys.onSync.Store(&fn)
}

// open ends the waits of the syncs, and stops the hold.
func (s *slowCheckpoint) open() {
	s.fsys.onSync.Store(nil)
	s.releaseOnce.Do(func() { close(s.release) })
}

// apply appends an entry of one put of key to the Global Shard of n, and
// waits until the State Machine applied it.
func (s *slowCheckpoint) apply(ctx context.Context, data []byte) error {
	ticket, err := s.n.global.log.Append(ctx, data)
	if err != nil {
		return err
	}
	if err := s.n.global.log.WaitCommitted(ctx, ticket); err != nil {
		return err
	}
	<-s.n.global.machine.Views().Wait(ticket.LSN())
	return nil
}

// A checkpoint holds the lock of the apply of a shard only to freeze the
// memtable of the shard. While the sync of the flush of the checkpoint
// waits on a slow disk, the Global Shard applies two more entries. The
// checkpoint then ends at the LSN that it froze, or a later one.
func TestASlowSyncOfACheckpointHoldsNoApply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := openSlowCheckpoint(t)
		entries, _ := sizedEntries(t, 4)
		s.hold()
		applied := make(chan struct{})
		var checkpointErr error
		workers := testworkers.Start(2, func(i int) error {
			if i == 0 {
				checkpointErr = s.n.checkpointer.Checkpoint()
				return nil
			}
			<-s.holding
			if s.applyHeld.Load() {
				return errors.New("the checkpoint holds the lock of the apply of the Global Shard while its sync waits")
			}
			for _, data := range entries[2:] {
				if err := s.apply(t.Context(), data); err != nil {
					return err
				}
			}
			close(applied)
			return nil
		})
		synctest.Wait()
		ok := returned(applied)
		s.open()
		if err := workers.Wait(); err != nil {
			t.Fatal(err)
		}
		if !ok {
			t.Fatal("the Global Shard applied no entry while the sync of a checkpoint waited")
		}
		if checkpointErr != nil {
			t.Fatalf("the checkpoint: %v", checkpointErr)
		}
		if s.n.global.saved < 2 {
			t.Fatalf("the checkpoint is at LSN %d, want at least the LSN 2 that it froze", s.n.global.saved)
		}
		if err := s.n.Close(t.Context(), true); err != nil {
			t.Fatalf("close the node: %v", err)
		}
	})
}

// An install of a snapshot and a Close start while a checkpoint waits for
// its sync. Each waits for the checkpoint, so neither replaces nor closes
// the State Machine under the flush: the install creates no file while the
// sync waits. After the sync, each ends with no error: the install at the
// LSN of the snapshot, and the Close with its own checkpoint.
func TestAnInstallAndACloseWaitForACheckpoint(t *testing.T) {
	for _, c := range []string{"install", "close"} {
		t.Run(c, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				src := openSlowCheckpoint(t)
				more, _ := sizedEntries(t, 6)
				for _, data := range more[2:] {
					if err := src.apply(t.Context(), data); err != nil {
						t.Fatal(err)
					}
				}
				snap, err := shardApplier{n: src.n, sh: src.n.global}.TakeSnapshot()
				if err != nil {
					t.Fatal(err)
				}
				defer func() {
					if err := snap.Close(); err != nil {
						t.Error(err)
					}
					if err := src.n.Close(context.Background(), false); err != nil {
						t.Errorf("close the source node: %v", err)
					}
				}()
				dst := openSlowCheckpoint(t)
				dst.hold()
				// A put after the checkpoint at LSN 2 makes the checkpoint flush.
				extra, _ := sizedEntries(t, 3)
				if err := dst.apply(t.Context(), extra[2]); err != nil {
					t.Fatal(err)
				}
				started, otherDone := make(chan struct{}), make(chan struct{})
				var checkpointErr, otherErr error
				workers := testworkers.Start(2, func(i int) error {
					if i == 0 {
						checkpointErr = dst.n.checkpointer.Checkpoint()
						return nil
					}
					<-dst.holding
					dst.fsys.watchCreates.Store(true)
					close(started)
					if c == "install" {
						otherErr = shardApplier{n: dst.n, sh: dst.n.global}.InstallSnapshot(snap)
					} else {
						otherErr = dst.n.Close(context.Background(), true)
					}
					close(otherDone)
					return nil
				})
				<-started
				synctest.Wait()
				if n := dst.fsys.heldCreates.Load(); n != 0 {
					t.Errorf("the %s created %d files while the sync of the checkpoint waited", c, n)
				}
				if returned(otherDone) {
					t.Errorf("the %s ended while the sync of the checkpoint waited", c)
				}
				dst.open()
				if err := workers.Wait(); err != nil {
					t.Fatal(err)
				}
				if checkpointErr != nil || otherErr != nil {
					t.Fatalf("the checkpoint: %v, the %s: %v", checkpointErr, c, otherErr)
				}
				if c == "close" {
					return
				}
				if got := dst.n.global.machine.AppliedLSN(); got != snap.LSN() || dst.n.global.saved != snap.LSN() {
					t.Fatalf("after the install, the Global Shard is at LSN %d with the checkpoint at %d, want %d", got, dst.n.global.saved, snap.LSN())
				}
				if err := dst.n.Close(t.Context(), true); err != nil {
					t.Fatalf("close the node: %v", err)
				}
			})
		})
	}
}

// returned reports whether done is closed.
func returned(done chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}

// A delete of a range that narrows a data file of the Global Shard waits in
// the memtable with the writes after it: the KV Store flushes it at the next
// checkpoint, not at its apply. The flush stamps the narrowed file with the
// time of the apply, so ten minutes later the age of the oldest deleted data
// is ten minutes at the checkpoint, and not the age of the flush.
func TestADeleteOfARangeWaitsForTheNextCheckpoint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		h, _, _ := testHalter()
		n, err := Open(withExecutor(t, Options{FS: vfs.NewMem(), Dir: "data", Clock: clk, Stop: h.Stop}))
		if err != nil {
			t.Fatalf("open the node: %v", err)
		}
		defer func() {
			if err := n.Close(context.Background(), true); err != nil {
				t.Errorf("close the node: %v", err)
			}
		}()
		entries, _ := sizedEntries(t, 21)
		applyEach(t, n, entries[:20])
		if err := n.checkpointer.Checkpoint(); err != nil {
			t.Fatalf("make a checkpoint: %v", err)
		}
		del, err := logentry.EncodeEntry(logentry.Entry{
			// The leader time of the entries of sizedEntries goes up by a
			// second from 1_700_000_000.
			LeaderTime: time.Unix(1_700_000_020, 0),
			Mutations:  []logentry.Mutation{logentry.TableDeleteRange{Lower: []byte("k005"), Upper: []byte("k010")}},
		})
		if err != nil {
			t.Fatal(err)
		}
		applyEach(t, n, [][]byte{del, entries[20]})
		const wait = 10 * time.Minute
		if _, err := clk.Advance(wait); err != nil {
			t.Fatal(err)
		}
		tables, _ := n.global.machine.Layers()
		st, err := tables.Stats()
		if err != nil || st.WriteBufferRangeDeletions != 1 || st.DeletedDataFiles != 0 {
			t.Fatalf("before the checkpoint, the KV Store of the Global Shard has %+v, %v, want the delete in its memtable", st, err)
		}
		if err := n.checkpointer.Checkpoint(); err != nil {
			t.Fatalf("make a checkpoint: %v", err)
		}
		if n.global.saved != 22 {
			t.Fatalf("the checkpoint is at LSN %d, want 22", n.global.saved)
		}
		agg, err := n.metricsCol.Storage()
		if err != nil || agg.WriteBufferRangeDeletions != 0 || agg.DeletedDataFiles != 1 || agg.DeletedDataOldestAge < wait || agg.DeletedDataOldestAge > wait+time.Minute {
			t.Fatalf("after the checkpoint, the storage has %+v, %v, want one narrowed file with the age %v of the apply of the delete", agg, err, wait)
		}
	})
}

func TestRefKVUsesOwnStepSlotWhileGlobalHoldsPoolSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := openSlowCheckpoint(t)
		var catTag []byte
		for _, k := range keys.Kinds() {
			if k.Catalog() {
				catTag = append([]byte(nil), k.Tag()...)
				break
			}
		}
		if len(catTag) == 0 {
			t.Fatal("no catalog key kind defined")
		}
		// Hold Global KV Store in File.Sync while holding the shared Pool step slot.
		s.hold()
		fl, err := s.n.global.machine.Freeze()
		if err != nil {
			t.Fatalf("Freeze global machine: %v", err)
		}
		<-s.holding

		// Queue a catalog delete mutation on RefKV so RefKV.Flush performs a real flush.
		lsn := s.n.ref.PublishedLSN() + 1
		data, err := logentry.EncodeEntry(logentry.Entry{
			LeaderTime: time.Unix(1_700_000_050, 0),
			Mutations:  []logentry.Mutation{logentry.TableDelete{Key: append(catTag, "missing"...)}},
		})
		if err != nil {
			t.Fatalf("EncodeEntry: %v", err)
		}
		if err := s.n.ref.ApplyEntry(lsn, data, func(logentry.LSN, []byte) error { return nil }); err != nil {
			t.Fatalf("ApplyEntry on RefKV: %v", err)
		}

		// RefKV owns a separate step slot, so Flush must finish while Global holds the Pool slot.
		refDone := make(chan struct{})
		var refErr error
		workers := testworkers.Start(1, func(int) error {
			refErr = s.n.ref.Flush()
			close(refDone)
			return nil
		})
		synctest.Wait()
		ok := returned(refDone)
		s.open()
		if err := workers.Wait(); err != nil {
			t.Fatal(err)
		}
		if err := fl.Wait(); err != nil {
			t.Fatalf("global Freeze.Wait: %v", err)
		}
		if !ok {
			t.Fatal("RefKV.Flush blocked behind Global KV Store holding the shared Pool step slot")
		}
		if refErr != nil {
			t.Fatalf("RefKV.Flush: %v", refErr)
		}
		if err := s.n.Close(t.Context(), false); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})
}
