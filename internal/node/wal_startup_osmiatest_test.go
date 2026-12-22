//go:build osmiatest

package node

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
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

	// Reopen the crash copy across three 25m restarts (< 30m checkpoint timer,
	// 75m > 1h cumulative uptime) with zero post-restart writes. On restart 0,
	// block WAL replay reads and force the startup checkpoint if it armed early.
	for i := range 3 {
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
			// to reproduce the 30m timer reset bug.
			if due := n.checkpointer.Due(); !due.IsZero() && !vc.Now().Before(due) {
				if err := n.checkpointer.Checkpoint(); err != nil {
					gate.open()
					t.Fatalf("forced premature checkpoint: %v", err)
				}
			}
		}
		gate.open()
		if _, err := vc.Advance(25 * time.Minute); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		if got := n.uptime.Now(); got < time.Duration(i+1)*25*time.Minute {
			t.Fatalf("restart %d: cumulative uptime = %s, want >= %s", i, got, time.Duration(i+1)*25*time.Minute)
		}
		if got := n.cluster.PendingBytes(); got != 0 {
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
