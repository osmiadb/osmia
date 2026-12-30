//go:build osmiatest

package node

import (
	"os"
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
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

func copyLiveDir(t *testing.T, src, dst string) {
	t.Helper()
	if err := os.MkdirAll(dst, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", dst, err)
	}
	entries, err := os.ReadDir(src)
	if err != nil {
		t.Fatalf("readdir %s: %v", src, err)
	}
	for _, ent := range entries {
		s := filepath.Join(src, ent.Name())
		d := filepath.Join(dst, ent.Name())
		if ent.IsDir() {
			copyLiveDir(t, s, d)
			continue
		}
		data, err := os.ReadFile(s)
		if err != nil {
			t.Fatalf("read live file %s: %v", s, err)
		}
		if err := os.WriteFile(d, data, 0o644); err != nil {
			t.Fatalf("write copied file %s: %v", d, err)
		}
	}
}

type walReplayGateFS struct {
	vfstest.HookFS
	afterRefKV atomic.Bool
	release    chan struct{}
	once       sync.Once
}

func newWALReplayGateFS() *walReplayGateFS {
	g := &walReplayGateFS{release: make(chan struct{})}
	isRefKV := func(name string) bool {
		return strings.Contains(filepath.ToSlash(name), "/"+RefKVDir)
	}
	isWAL := func(name string) bool {
		return strings.Contains(filepath.ToSlash(name), "/"+WALDir+"/")
	}
	wrap := func(name string, f vfs.File, err error) (vfs.File, error) {
		if err != nil || !isWAL(name) {
			return f, err
		}
		return &vfstest.HookFile{
			Base: f,
			OnReadAt: func(base vfs.File, p []byte, off int64) (int, error) {
				if g.afterRefKV.Load() {
					<-g.release
				}
				return base.ReadAt(p, off)
			},
			OnRead: func(base vfs.File, p []byte) (int, error) {
				if g.afterRefKV.Load() {
					<-g.release
				}
				return base.Read(p)
			},
		}, nil
	}
	g.HookFS = vfstest.HookFS{
		Base: vfs.OS{},
		OnList: func(base vfs.FS, name string) ([]string, error) {
			if isRefKV(name) {
				g.afterRefKV.Store(true)
			}
			return base.List(name)
		},
		OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
			if isRefKV(name) {
				g.afterRefKV.Store(true)
			}
			f, err := base.Open(name)
			return wrap(name, f, err)
		},
		OnOpenReadWrite: func(base vfs.FS, name string) (vfs.File, error) {
			if isRefKV(name) {
				g.afterRefKV.Store(true)
			}
			f, err := base.OpenReadWrite(name)
			return wrap(name, f, err)
		},
	}
	return g
}

func (g *walReplayGateFS) open() {
	g.once.Do(func() { close(g.release) })
}

func TestWALCrashCopyStartupCheckpointAfterReplay(t *testing.T) {
	h, _, _ := testHalter()
	liveDir := filepath.Join(t.TempDir(), "live")
	crashDir := filepath.Join(t.TempDir(), "crash")
	vc := clock.NewVirtual(clock.Real{})
	vc.Freeze()

	// Write >= 2 WAL segments on a live node with a high checkpoint amount so
	// entries remain un-flushed in memory, then copy the live directory without
	// calling Close.
	liveOpts := Options{FS: vfs.OS{}, Dir: liveDir, Clock: vc, Stop: h.Stop, SegmentSize: 1, CheckpointAmount: 1 << 30}
	live, err := Open(withExecutor(t, liveOpts))
	if err != nil {
		t.Fatalf("Open live: %v", err)
	}
	entries, _ := sizedEntries(t, 10)
	applyEach(t, live, entries)
	before := walFiles(t, filepath.Join(liveDir, WALDir))
	if len(before) < 2 {
		t.Fatalf("expected >= 2 WAL segments before crash copy, got %v", before)
	}
	copyLiveDir(t, liveDir, crashDir)
	t.Cleanup(func() {
		if cerr := live.Close(t.Context(), false); cerr != nil {
			t.Errorf("close live node: %v", cerr)
		}
	})

	// Reopen the crash copy across four 20m restarts, under checkpointTime and
	// over 1h of uptime together, with zero post-restart writes. On restart 0,
	// block WAL replay reads and force the startup checkpoint if it armed early.
	const uptime = checkpointTime - 5*time.Minute
	for i := range 4 {
		gate := newWALReplayGateFS()
		opts := Options{FS: gate, Dir: crashDir, Clock: vc, Stop: h.Stop, SegmentSize: 1, CheckpointAmount: 1 << 30}
		n, err := Open(withExecutor(t, opts))
		if err != nil {
			gate.open()
			t.Fatalf("Open crash restart %d: %v", i, err)
		}
		if i == 0 {
			if n.global.machine.AppliedLSN() >= n.global.log.CommittedLSN() {
				gate.open()
				t.Fatalf("crash copy did not leave un-replayed WAL entries: applied=%d committed=%d", n.global.machine.AppliedLSN(), n.global.log.CommittedLSN())
			}
			// If startup triggered the checkpoint ahead of replay, fire it now
			// to reproduce the reset of the timer.
			if due, ok := n.checkpointer.Due().Get(); ok && n.o.Executor.Elapsed() >= due {
				if err := n.checkpointer.Checkpoint(); err != nil {
					gate.open()
					t.Fatalf("forced premature checkpoint: %v", err)
				}
			}
		}
		gate.open()
		if _, err := vc.Advance(uptime); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		if got := n.uptime.Now(); got < time.Duration(i+1)*uptime {
			t.Fatalf("restart %d: cumulative uptime = %s, want >= %s", i, got, time.Duration(i+1)*uptime)
		}
		if got := n.checkpointer.Pending(); got != 0 {
			t.Fatalf("restart %d: PendingBytes = %d, want 0", i, got)
		}
		if err := n.Close(t.Context(), false); err != nil {
			t.Fatalf("Close restart %d: %v", i, err)
		}
	}
	after := walFiles(t, filepath.Join(crashDir, WALDir))
	if len(after) == 0 || after[0] <= before[0] {
		t.Fatalf("expected WAL segments reclaimed after crash-copy recovery: before=%v after=%v", before, after)
	}
}

// A node starts with a CommitLog over four times the amount, and the sync of
// its KV Store waits on a slow disk. The replay applies each entry all the
// same: it does not wait for a checkpoint, which would free no segment before
// the replay read them all.
func TestTheReplayOfALargeCommitLogWaitsForNoCheckpoint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, _, _ := testHalter()
		entries, size := sizedEntries(t, 40)
		kvDir := filepath.ToSlash(filepath.Join(ShardDir("data", shardmap.GlobalID), "kv"))
		disk := vfs.NewMem()
		live, err := Open(withExecutor(t, Options{FS: disk, Dir: "data", Clock: clock.NewVirtual(clock.Real{}), Stop: h.Stop, CheckpointAmount: 1 << 30}))
		if err != nil {
			t.Fatal(err)
		}
		applyEach(t, live, entries)
		crashed := disk.Clone()
		if err := live.Close(t.Context(), false); err != nil {
			t.Fatal(err)
		}

		slow := newSlowSyncFS(kvDir)
		slow.Base = crashed
		gate := newWALReplayGateFS()
		gate.Base = slow
		n, err := Open(withExecutor(t, Options{FS: gate, Dir: "data", Clock: clock.NewVirtual(clock.Real{}), Stop: h.Stop, CheckpointAmount: 2 * size}))
		if err != nil {
			gate.open()
			t.Fatal(err)
		}
		if got := n.global.machine.AppliedLSN(); got != 0 {
			t.Errorf("the crash left LSN %d in the KV Store, want no entry", got)
		}
		s := &slowCheckpoint{n: n, fsys: slow, holding: make(chan struct{}), release: make(chan struct{})}
		s.hold()
		gate.open()
		synctest.Wait()
		// The last entry ends the replay, so its apply may make a checkpoint.
		if got, want := n.global.machine.AppliedLSN(), logentry.LSN(len(entries)); got != want {
			t.Errorf("the replay stopped at LSN %d of %d while the sync of a checkpoint waited", got, want)
		}
		s.open()
		n.o.Executor.RunUntilQuiet()
		if got := n.checkpointer.Pending(); got != 0 {
			t.Errorf("%d bytes wait for a checkpoint after the replay, want 0", got)
		}
		if err := n.Close(t.Context(), true); err != nil {
			t.Fatal(err)
		}
	})
}
