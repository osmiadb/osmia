package node

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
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
	onRead       atomic.Pointer[func()]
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
		OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
			file, err := base.Open(name)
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
	return &vfstest.HookFile{
		Base: file,
		OnSync: func(base vfs.File) error {
			if h := f.onSync.Load(); h != nil {
				(*h)()
			}
			return base.Sync()
		},
		OnReadAt: func(base vfs.File, p []byte, off int64) (int, error) {
			if h := f.onRead.Load(); h != nil {
				(*h)()
			}
			return base.ReadAt(p, off)
		},
	}, nil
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
	return openSlowCheckpointAt(t, 0)
}

// openSlowCheckpointAt is openSlowCheckpoint with the amount of entries after
// which the node makes a checkpoint, or its default for 0.
func openSlowCheckpointAt(t *testing.T, amount int64) *slowCheckpoint {
	t.Helper()
	fsys := newSlowSyncFS(filepath.ToSlash(filepath.Join(ShardDir("data", shardmap.GlobalID), "kv")))
	h, _, _ := testHalter()
	n, err := Open(withExecutor(t, Options{FS: fsys, Dir: "data", Clock: clock.NewVirtual(clock.Real{}), Stop: h.Stop, CheckpointAmount: amount}))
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
	res, err := s.n.global.log.Append(ctx, data)
	if err != nil {
		return err
	}
	var ticket logentry.Ticket
	switch v := res.(type) {
	case logentry.Accepted:
		ticket = v.Ticket
	case logentry.Full:
		return errors.New("Append returned Full; expected Accepted")
	default:
		return fmt.Errorf("Append returned unexpected result %T", res)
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

// The entries after the last checkpoint reach the amount, and the sync of the
// checkpoint that this starts waits on a slow disk. The Global Shard applies
// the next entries all the same: the apply of the entry at the amount did not
// make the checkpoint itself.
func TestTheCheckpointOfTheAmountHoldsNoApply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entries, size := sizedEntries(t, 5)
		// The third entry reaches the amount, and the five entries stay
		// under four times the amount.
		s := openSlowCheckpointAt(t, 3*size)
		s.n.o.Executor.RunUntilQuiet()
		if s.n.global.saved != 0 {
			t.Fatalf("a checkpoint ran at LSN %d, under the amount", s.n.global.saved)
		}
		s.hold()
		if err := s.apply(t.Context(), entries[2]); err != nil {
			t.Fatal(err)
		}
		applied := make(chan struct{})
		workers := testworkers.Start(2, func(i int) error {
			if i == 0 {
				s.n.o.Executor.RunUntilQuiet()
				return nil
			}
			<-s.holding
			for _, data := range entries[3:] {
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
			t.Error("the Global Shard applied no entry while the sync of the checkpoint of the amount waited")
		}
		s.n.o.Executor.RunUntilQuiet()
		if s.n.global.saved < 3 {
			t.Errorf("the checkpoint is at LSN %d, want at least the LSN 3 that reached the amount", s.n.global.saved)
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
			LeaderTime: ids.StampOf(time.Unix(1_700_000_019, int64(time.Microsecond))),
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
			LeaderTime: ids.StampOf(time.Unix(1_700_000_050, 0)),
			Mutations:  []logentry.Mutation{logentry.TableDelete{Key: append(catTag, "missing"...)}},
		})
		if err != nil {
			t.Fatalf("EncodeEntry: %v", err)
		}
		if _, err := s.n.ref.ApplyEntry(lsn, data, func(logentry.LSN, []byte) error { return nil }); err != nil {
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

// TestHoldShardCheckpoint proves that foreground Apply commits proceed with
// zero stall while HoldShardCheckpoint waits on a slow KV disk sync and while
// a slow HeldSnapshot.Open stream reads bytes, that TakeSnapshot releases
// sh.applyMu right after BeginHold, and that two concurrent holds release
// independently.
func TestHoldShardCheckpoint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := openSlowCheckpoint(t)
		entries, _ := sizedEntries(t, 8)
		if err := s.apply(t.Context(), entries[2]); err != nil {
			t.Fatal(err)
		}
		if _, err := s.n.HoldShardCheckpoint(t.Context(), "missing"); err == nil {
			t.Fatal("HoldShardCheckpoint on unknown shard succeeded")
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := s.n.HoldShardCheckpoint(ctx, shardmap.GlobalID); !errors.Is(err, context.Canceled) {
			t.Fatalf("HoldShardCheckpoint canceled err = %v, want context.Canceled", err)
		}

		// Hold KV sync while HoldShardCheckpoint waits in PendingHold.Wait.
		s.hold()
		applied := make(chan struct{})
		holdDone := make(chan struct{})
		var heldErr error

		w := testworkers.Start(2, func(i int) error {
			if i == 0 {
				h, err := s.n.HoldShardCheckpoint(t.Context(), shardmap.GlobalID)
				if err != nil {
					heldErr = err
					close(holdDone)
					return nil
				}
				if h.LSN() != 3 {
					heldErr = errors.New("unexpected held LSN")
				}
				t.Cleanup(func() { _ = h.Close() })
				close(holdDone)
				return nil
			}
			<-s.holding
			if s.applyHeld.Load() {
				return errors.New("HoldShardCheckpoint held applyMu during slow sync")
			}
			if err := s.apply(t.Context(), entries[3]); err != nil {
				return err
			}
			if err := s.apply(t.Context(), entries[4]); err != nil {
				return err
			}
			close(applied)
			return nil
		})
		synctest.Wait()
		ok := returned(applied)
		s.open()
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if !ok {
			t.Fatal("foreground Apply stalled while HoldShardCheckpoint waited on slow sync")
		}
		if heldErr != nil {
			t.Fatalf("HoldShardCheckpoint: %v", heldErr)
		}

		// Two concurrent holds release independently, and foreground Apply
		// proceeds while HeldSnapshot.Open streams a disk file slowly.
		shipper, err := s.n.HoldShardCheckpoint(t.Context(), shardmap.GlobalID)
		if err != nil {
			t.Fatalf("HoldShardCheckpoint shipper: %v", err)
		}
		if shipper.LSN() != 5 || len(shipper.Files()) == 0 {
			t.Fatalf("shipper = (LSN:%d files:%d), want LSN 5 with files", shipper.LSN(), len(shipper.Files()))
		}
		diskPath := ""
		for _, f := range shipper.Files() {
			if strings.HasPrefix(f.Path, "kv/") && !strings.Contains(strings.ToLower(f.Path), "manifest") && f.Size > 0 {
				diskPath = f.Path
				break
			}
		}
		if diskPath == "" {
			t.Fatalf("shipper files %v contain no disk-backed file", shipper.Files())
		}
		sums, err := shipper.Check(diskPath, t.Context().Err)
		if err != nil {
			t.Fatalf("shipper.Check(%s): %v", diskPath, err)
		}
		readEntered := make(chan struct{})
		readRelease := make(chan struct{})
		readEnterOnce := sync.OnceFunc(func() { close(readEntered) })
		readRelOnce := sync.OnceFunc(func() { close(readRelease) })
		defer readRelOnce()
		readHook := func() {
			readEnterOnce()
			<-readRelease
		}
		s.fsys.onRead.Store(&readHook)
		r, err := shipper.Open(diskPath, sums)
		if err != nil {
			t.Fatalf("shipper.Open(%s): %v", diskPath, err)
		}
		readApplied := make(chan struct{})
		wRead := testworkers.Start(2, func(i int) error {
			if i == 0 {
				if _, err := io.ReadAll(r); err != nil {
					return err
				}
				return nil
			}
			<-readEntered
			if err := s.apply(t.Context(), entries[5]); err != nil {
				return err
			}
			close(readApplied)
			return nil
		})
		synctest.Wait()
		readOK := returned(readApplied)
		s.fsys.onRead.Store(nil)
		readRelOnce()
		if err := wRead.Wait(); err != nil {
			t.Fatal(err)
		}
		if !readOK {
			t.Fatal("foreground Apply stalled while HeldSnapshot.Open read disk file slowly")
		}
		// Take clone hold while shipper is still open, then release shipper.
		clone, err := s.n.HoldShardCheckpoint(t.Context(), shardmap.GlobalID)
		if err != nil {
			t.Fatalf("HoldShardCheckpoint clone: %v", err)
		}
		if clone.LSN() != 6 {
			t.Fatalf("clone LSN = %d, want 6", clone.LSN())
		}
		if err := shipper.Close(); err != nil {
			t.Fatalf("shipper.Close: %v", err)
		}
		for _, f := range clone.Files() {
			sums, err := clone.Check(f.Path, t.Context().Err)
			if err != nil {
				t.Fatalf("clone.Check(%s): %v", f.Path, err)
			}
			cr, err := clone.Open(f.Path, sums)
			if err != nil {
				t.Fatalf("clone.Open(%s): %v", f.Path, err)
			}
			if n, err := io.Copy(io.Discard, cr); err != nil || n != f.Size {
				t.Fatalf("clone file %s read (%d, %v), want %d", f.Path, n, err, f.Size)
			}
		}
		if err := clone.Close(); err != nil {
			t.Fatalf("clone.Close: %v", err)
		}

		// TakeSnapshot also releases sh.applyMu right after BeginHold.
		if err := s.apply(t.Context(), entries[6]); err != nil {
			t.Fatal(err)
		}
		s.holdOnce = sync.Once{}
		s.releaseOnce = sync.Once{}
		s.holding = make(chan struct{})
		s.release = make(chan struct{})
		s.applyHeld.Store(false)
		s.hold()
		appliedSnap := make(chan struct{})
		var snapErr error
		w2 := testworkers.Start(2, func(i int) error {
			if i == 0 {
				snap, err := shardApplier{n: s.n, sh: s.n.global}.TakeSnapshot()
				snapErr = err
				if snap != nil {
					_ = snap.Close()
				}
				return nil
			}
			<-s.holding
			if s.applyHeld.Load() {
				return errors.New("TakeSnapshot held applyMu during slow sync")
			}
			if err := s.apply(t.Context(), entries[7]); err != nil {
				return err
			}
			close(appliedSnap)
			return nil
		})
		synctest.Wait()
		snapOK := returned(appliedSnap)
		s.open()
		if err := w2.Wait(); err != nil {
			t.Fatal(err)
		}
		if !snapOK {
			t.Fatal("foreground Apply stalled while TakeSnapshot waited on slow sync")
		}
		if snapErr != nil {
			t.Fatalf("TakeSnapshot: %v", snapErr)
		}
		if err := s.n.Close(t.Context(), true); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})
}

func TestHoldShardCheckpointCancelAndFlushBusy(t *testing.T) {
	t.Run("cancel_mid_wait", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := openSlowCheckpoint(t)
			entries, _ := sizedEntries(t, 4)
			if err := s.apply(t.Context(), entries[2]); err != nil {
				t.Fatal(err)
			}
			s.hold()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			holdDone := make(chan struct{})
			var holdErr error
			w := testworkers.Start(1, func(int) error {
				_, holdErr = s.n.HoldShardCheckpoint(ctx, shardmap.GlobalID)
				close(holdDone)
				return nil
			})
			<-s.holding
			synctest.Wait()
			cancel()
			synctest.Wait()
			if !returned(holdDone) {
				t.Fatal("HoldShardCheckpoint did not return promptly on ctx cancel")
			}
			if err := w.Wait(); err != nil {
				t.Fatal(err)
			}
			if !errors.Is(holdErr, context.Canceled) {
				t.Fatalf("HoldShardCheckpoint err = %v, want context.Canceled", holdErr)
			}
			s.open()
			if err := s.n.Close(t.Context(), true); err != nil {
				t.Fatalf("Close: %v", err)
			}
		})
	})

	t.Run("flush_busy_retry", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := openSlowCheckpoint(t)
			entries, _ := sizedEntries(t, 6)
			if err := s.apply(t.Context(), entries[2]); err != nil {
				t.Fatal(err)
			}
			s.hold()
			fl, err := s.n.global.machine.Freeze()
			if err != nil {
				t.Fatalf("Freeze: %v", err)
			}
			<-s.holding
			if err := s.apply(t.Context(), entries[3]); err != nil {
				t.Fatal(err)
			}
			tables, _ := s.n.global.machine.Layers()
			stBefore, err := tables.Stats()
			if err != nil {
				t.Fatal(err)
			}

			holdDone := make(chan struct{})
			applied := make(chan struct{})
			var (
				heldLSN logentry.LSN
				holdErr error
			)
			w := testworkers.Start(2, func(i int) error {
				if i == 0 {
					h, err := s.n.HoldShardCheckpoint(t.Context(), shardmap.GlobalID)
					if err != nil {
						holdErr = err
					} else {
						heldLSN = h.LSN()
						_ = h.Close()
					}
					close(holdDone)
					return nil
				}
				if err := s.apply(t.Context(), entries[4]); err != nil {
					return err
				}
				close(applied)
				return nil
			})
			synctest.Wait()
			if !returned(applied) {
				t.Fatal("foreground Apply stalled behind HoldShardCheckpoint FlushBusy wait")
			}
			if returned(holdDone) {
				t.Fatal("HoldShardCheckpoint returned before in-flight frozen flush finished")
			}
			stDuring, err := tables.Stats()
			if err != nil {
				t.Fatal(err)
			}
			// Entry 4 went into active; no second frozen memtable should exist.
			if stDuring.WriteBufferBytes < stBefore.WriteBufferBytes {
				t.Fatalf("unexpected WriteBufferBytes drop: %d -> %d", stBefore.WriteBufferBytes, stDuring.WriteBufferBytes)
			}
			s.open()
			if err := w.Wait(); err != nil {
				t.Fatal(err)
			}
			if err := fl.Wait(); err != nil {
				t.Fatalf("fl.Wait: %v", err)
			}
			if holdErr != nil {
				t.Fatalf("HoldShardCheckpoint: %v", holdErr)
			}
			if heldLSN != 5 {
				t.Fatalf("held LSN = %d, want 5", heldLSN)
			}
			if err := s.n.Close(t.Context(), true); err != nil {
				t.Fatalf("Close: %v", err)
			}
		})
	})

	t.Run("flush_busy_cancel", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := openSlowCheckpoint(t)
			entries, _ := sizedEntries(t, 5)
			if err := s.apply(t.Context(), entries[2]); err != nil {
				t.Fatal(err)
			}
			s.hold()
			fl, err := s.n.global.machine.Freeze()
			if err != nil {
				t.Fatalf("Freeze: %v", err)
			}
			<-s.holding
			if err := s.apply(t.Context(), entries[3]); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			holdDone := make(chan struct{})
			var holdErr error
			w := testworkers.Start(1, func(int) error {
				_, holdErr = s.n.HoldShardCheckpoint(ctx, shardmap.GlobalID)
				close(holdDone)
				return nil
			})
			synctest.Wait()
			cancel()
			synctest.Wait()
			if !returned(holdDone) {
				t.Fatal("HoldShardCheckpoint did not return promptly on FlushBusy cancel")
			}
			if err := w.Wait(); err != nil {
				t.Fatal(err)
			}
			if !errors.Is(holdErr, context.Canceled) {
				t.Fatalf("HoldShardCheckpoint err = %v, want context.Canceled", holdErr)
			}
			s.open()
			if err := fl.Wait(); err != nil {
				t.Fatalf("fl.Wait: %v", err)
			}
			if err := s.n.Close(t.Context(), true); err != nil {
				t.Fatalf("Close: %v", err)
			}
		})
	})
}

type cancelAfterCallsCtx struct {
	context.Context
	remaining atomic.Int64
	canceled  atomic.Bool
}

func (c *cancelAfterCallsCtx) Err() error {
	if c.remaining.Add(-1) <= 0 {
		c.canceled.Store(true)
		return context.Canceled
	}
	return c.Context.Err()
}

func TestHoldShardCheckpointAndTakeSnapshotReleaseHoldRetry(t *testing.T) {
	assertFreezeClaimsSlot := func(t *testing.T, s *slowCheckpoint, nextEntry []byte) {
		t.Helper()
		if err := s.apply(t.Context(), nextEntry); err != nil {
			t.Fatal(err)
		}
		tables, _ := s.n.global.machine.Layers()
		fl, err := s.n.global.machine.Freeze()
		if err != nil {
			t.Fatalf("Freeze: %v", err)
		}
		// If HoldRetry leaked its slot reservation, Freeze stays deferred and
		// HoldSlotFree remains true.
		canArm, err := tables.HoldSlotFree()
		if err != nil {
			t.Fatalf("HoldSlotFree: %v", err)
		}
		if canArm {
			t.Fatal("HoldSlotFree remained true after Freeze; HoldRetry slot leaked")
		}
		if err := fl.Wait(); err != nil {
			t.Fatalf("fl.Wait: %v", err)
		}
	}

	t.Run("hold_shard_checkpoint_retry", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := openSlowCheckpoint(t)
			entries, _ := sizedEntries(t, 6)
			if err := s.apply(t.Context(), entries[2]); err != nil {
				t.Fatal(err)
			}
			s.hold()
			fl, err := s.n.global.machine.Freeze()
			if err != nil {
				t.Fatal(err)
			}
			<-s.holding
			if err := s.apply(t.Context(), entries[3]); err != nil {
				t.Fatal(err)
			}
			var holdErr error
			w := testworkers.Start(1, func(int) error {
				h, err := s.n.HoldShardCheckpoint(t.Context(), shardmap.GlobalID)
				if err != nil {
					holdErr = err
					return nil
				}
				return h.Close()
			})
			synctest.Wait()
			s.open()
			if err := fl.Wait(); err != nil {
				t.Fatal(err)
			}
			if err := w.Wait(); err != nil {
				t.Fatal(err)
			}
			if holdErr != nil {
				t.Fatalf("HoldShardCheckpoint: %v", holdErr)
			}
			assertFreezeClaimsSlot(t, s, entries[4])
			if err := s.n.Close(t.Context(), true); err != nil {
				t.Fatalf("Close: %v", err)
			}
		})
	})

	t.Run("hold_shard_checkpoint_cancel_after_retry", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var sawPostRetryCancel bool
			for n := int64(1); n <= 12; n++ {
				s := openSlowCheckpoint(t)
				entries, _ := sizedEntries(t, 6)
				if err := s.apply(t.Context(), entries[2]); err != nil {
					t.Fatal(err)
				}
				s.hold()
				fl, err := s.n.global.machine.Freeze()
				if err != nil {
					t.Fatal(err)
				}
				<-s.holding
				if err := s.apply(t.Context(), entries[3]); err != nil {
					t.Fatal(err)
				}
				ctx := &cancelAfterCallsCtx{Context: t.Context()}
				ctx.remaining.Store(n)
				var holdErr error
				w := testworkers.Start(1, func(int) error {
					h, err := s.n.HoldShardCheckpoint(ctx, shardmap.GlobalID)
					if err != nil {
						holdErr = err
						return nil
					}
					return h.Close()
				})
				synctest.Wait()
				s.open()
				if err := fl.Wait(); err != nil {
					t.Fatal(err)
				}
				if err := w.Wait(); err != nil {
					t.Fatal(err)
				}
				// Bare (unwrapped) context.Canceled on n > 1 proves cancellation
				// occurred at the top of the retry loop after HoldRetry returned.
				if n > 1 && errors.Is(holdErr, context.Canceled) && errors.Unwrap(holdErr) == nil {
					sawPostRetryCancel = true
				}
				assertFreezeClaimsSlot(t, s, entries[4])
				if err := s.n.Close(t.Context(), true); err != nil {
					t.Fatalf("Close (n=%d): %v", n, err)
				}
			}
			if !sawPostRetryCancel {
				t.Fatal("did not exercise post-HoldRetry cancel return at top of HoldShardCheckpoint loop")
			}
		})
	})

	t.Run("take_snapshot_retry", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := openSlowCheckpoint(t)
			entries, _ := sizedEntries(t, 6)
			if err := s.apply(t.Context(), entries[2]); err != nil {
				t.Fatal(err)
			}
			s.hold()
			fl, err := s.n.global.machine.Freeze()
			if err != nil {
				t.Fatal(err)
			}
			<-s.holding
			if err := s.apply(t.Context(), entries[3]); err != nil {
				t.Fatal(err)
			}
			var snapErr error
			w := testworkers.Start(1, func(int) error {
				snap, err := s.n.global.run.TakeSnapshot()
				if err != nil {
					snapErr = err
					return nil
				}
				return snap.Close()
			})
			synctest.Wait()
			s.open()
			if err := fl.Wait(); err != nil {
				t.Fatal(err)
			}
			if err := w.Wait(); err != nil {
				t.Fatal(err)
			}
			if snapErr != nil {
				t.Fatalf("TakeSnapshot: %v", snapErr)
			}
			assertFreezeClaimsSlot(t, s, entries[4])
			if err := s.n.Close(t.Context(), true); err != nil {
				t.Fatalf("Close: %v", err)
			}
		})
	})
}
