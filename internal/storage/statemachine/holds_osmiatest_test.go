//go:build osmiatest

package statemachine

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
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
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

func TestInstallSnapshotDuringMaterialize(t *testing.T) {
	openAndApply := func(dir string, onBroken func(error), maxLSN logentry.LSN) *Machine {
		t.Helper()
		ex := background.New(background.Options{Clock: clock.Real{}})
		t.Cleanup(func() { _ = ex.Close() })
		m, err := Open(vfs.NewMem(), dir, Options{
			Tables:            kv.Options{Clock: clock.Real{}, Executor: ex, OnBroken: onBroken},
			StreamSegmentSize: 1024,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = m.Close() })
		for i := logentry.LSN(1); i <= maxLSN; i++ {
			data, err := logentry.EncodeEntry(logentry.Entry{
				LeaderTime: time.Unix(1_700_000_000+int64(i), 0),
				Mutations: []logentry.Mutation{
					logentry.TablePut{Key: []byte("k"), Value: []byte("v")},
					logentry.StreamAppend{Stream: 1, Position: logentry.StreamPos(i - 1), Events: [][]byte{[]byte("ev")}},
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(i, data); err != nil {
				t.Fatal(err)
			}
		}
		return m
	}

	src := openAndApply("src", nil, 4)
	snap, err := src.TakeSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = snap.Close() })

	var broken atomic.Bool
	dst := openAndApply("dst", func(error) { broken.Store(true) }, 1)
	p := mustBeginPending(t, dst)
	held, err := p.Wait(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(held.Files()) < 2 {
		t.Fatalf("expected at least 2 files to pause mid-Materialize, got %v", held.Files())
	}

	var calls atomic.Int32
	midEntered := make(chan struct{})
	midRelease := make(chan struct{})
	enterOnce := sync.OnceFunc(func() { close(midEntered) })
	relOnce := sync.OnceFunc(func() { close(midRelease) })
	defer relOnce()
	setSnapshotCRCFileHook(func() {
		if calls.Add(1) == 2 {
			enterOnce()
			<-midRelease
		}
	})
	defer setSnapshotCRCFileHook(nil)

	var matErr error
	w := testworkers.Start(2, func(i int) error {
		if i == 0 {
			_, matErr = held.Materialize()
			return nil
		}
		<-midEntered
		if err := dst.InstallSnapshot(snap); err != nil {
			return err
		}
		relOnce()
		return nil
	})
	if err := w.Wait(); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(matErr, ErrSnapshotClosed) || errors.Is(matErr, diskerr.ErrDataCorrupted) {
		t.Fatalf("Materialize interrupted by InstallSnapshot err = %v, want ErrSnapshotClosed without ErrDataCorrupted", matErr)
	}
	if broken.Load() || dst.failure() != nil {
		t.Fatalf("InstallSnapshot during Materialize broke Machine: broken=%t fail=%v", broken.Load(), dst.failure())
	}
	if dst.AppliedLSN() != snap.LSN() {
		t.Fatalf("dst AppliedLSN = %d, want %d", dst.AppliedLSN(), snap.LSN())
	}
}

func TestMachineCloseDuringMaterialize(t *testing.T) {
	var broken atomic.Bool
	ex := background.New(background.Options{Clock: clock.Real{}})
	t.Cleanup(func() { _ = ex.Close() })
	dst, err := Open(vfs.NewMem(), "dst", Options{
		Tables:            kv.Options{Clock: clock.Real{}, Executor: ex, OnBroken: func(error) { broken.Store(true) }},
		StreamSegmentSize: 1024,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dst.Close() })
	data, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime: time.Unix(1_700_000_001, 0),
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: []byte("k"), Value: []byte("v")},
			logentry.StreamAppend{Stream: 1, Position: 0, Events: [][]byte{[]byte("ev")}},
		},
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
	if len(held.Files()) < 2 {
		t.Fatalf("expected at least 2 files to pause mid-Materialize, got %v", held.Files())
	}

	var calls atomic.Int32
	midEntered := make(chan struct{})
	midRelease := make(chan struct{})
	enterOnce := sync.OnceFunc(func() { close(midEntered) })
	relOnce := sync.OnceFunc(func() { close(midRelease) })
	defer relOnce()
	setSnapshotCRCFileHook(func() {
		if calls.Add(1) == 2 {
			enterOnce()
			<-midRelease
		}
	})
	defer setSnapshotCRCFileHook(nil)

	var matErr error
	w := testworkers.Start(2, func(i int) error {
		if i == 0 {
			_, matErr = held.Materialize()
			return nil
		}
		<-midEntered
		if err := dst.Close(); err != nil {
			return err
		}
		relOnce()
		return nil
	})
	if err := w.Wait(); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(matErr, ErrClosed) || errors.Is(matErr, diskerr.ErrDataCorrupted) {
		t.Fatalf("Materialize interrupted by Close err = %v, want ErrClosed without ErrDataCorrupted", matErr)
	}
	if broken.Load() || dst.failure() != nil {
		t.Fatalf("Close during Materialize broke Machine: broken=%t fail=%v", broken.Load(), dst.failure())
	}
}

func TestFlushBusyNoStarvationUnderFastWrites(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })

	synctest.Test(t, func(t *testing.T) {
		var (
			slowSync atomic.Bool
			flushes  atomic.Int64
			stop     atomic.Bool
			started  = make(chan struct{})
			ready    = make(chan struct{})
		)
		startOnce := sync.OnceFunc(func() { close(started) })
		readyOnce := sync.OnceFunc(func() { close(ready) })

		fsys := &vfstest.HookFS{
			Base: vfs.NewMem(),
			OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
				f, err := base.Create(name)
				if err != nil || !strings.HasPrefix(filepath.ToSlash(name), "state/kv/") {
					return f, err
				}
				return &vfstest.HookFile{Base: f, OnSync: func(base vfs.File) error {
					if slowSync.Load() && strings.HasSuffix(name, ".manifest.tmp") {
						flushes.Add(1)
						startOnce()
						<-clock.NewTimer(clock.Real{}, 100*time.Millisecond).C()
					}
					return base.Sync()
				}}, nil
			},
		}
		ex := background.New(background.Options{Clock: clock.Real{}})
		t.Cleanup(func() { _ = ex.Close() })
		m, err := Open(fsys, "state", Options{
			Tables:      kv.Options{Clock: clock.Real{}, Executor: ex},
			CatalogOnly: true,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() { _ = m.Close() })
		slowSync.Store(true)

		// Use a channel lock so virtual time advances while a goroutine waits.
		applyCh := make(chan struct{}, 1)
		lock := func() { applyCh <- struct{}{} }
		unlock := func() { <-applyCh }
		payload := bytes.Repeat([]byte("v"), 1<<10)

		var (
			sawBusy        bool
			busyRetries    int
			flushesAtStart int64
			flushesAtArm   int64
			heldLSN        logentry.LSN
			holdErr        error
		)
		w := testworkers.Start(2, func(i int) error {
			if i == 0 {
				var writesAfterFlush int
				for lsn := logentry.LSN(1); !stop.Load() && flushes.Load() < 30; lsn++ {
					data, err := logentry.EncodeEntry(logentry.Entry{
						LeaderTime: time.Unix(1_700_000_000, int64(lsn)*int64(time.Millisecond)),
						Mutations:  []logentry.Mutation{logentry.TablePut{Key: fmt.Appendf(nil, "k%06d", lsn), Value: payload}},
					})
					if err != nil {
						return err
					}
					lock()
					err = m.Apply(lsn, data)
					unlock()
					if err != nil {
						return err
					}
					if flushes.Load() >= 1 {
						writesAfterFlush++
						if writesAfterFlush >= 2 {
							readyOnce()
						}
					}
					<-clock.NewTimer(clock.Real{}, time.Millisecond).C()
				}
				return nil
			}
			<-started
			<-ready
			flushesAtStart = flushes.Load()
			for {
				if flushes.Load()-flushesAtStart >= 20 {
					holdErr = fmt.Errorf("FlushBusy starved after %d retries and %d flushes", busyRetries, flushes.Load()-flushesAtStart)
					stop.Store(true)
					return nil
				}
				lock()
				attempt, err := m.BeginHold()
				unlock()
				if err != nil {
					holdErr = err
					stop.Store(true)
					return nil
				}
				var pending *PendingHold
				switch a := attempt.(type) {
				case *PendingHold:
					pending = a
				case FlushBusy:
					sawBusy = true
					busyRetries++
					pending, err = a.Wait(t.Context())
					if err != nil {
						holdErr = err
						stop.Store(true)
						return nil
					}
					if pending == nil {
						continue
					}
				default:
					holdErr = fmt.Errorf("unexpected hold attempt %T", attempt)
					stop.Store(true)
					return nil
				}
				flushesAtArm = flushes.Load()
				held, err := pending.Wait(t.Context())
				if err != nil {
					holdErr = err
					stop.Store(true)
					return nil
				}
				heldLSN = held.LSN()
				holdErr = held.Close()
				stop.Store(true)
				return nil
			}
		})
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if holdErr != nil {
			t.Fatal(holdErr)
		}
		if !sawBusy {
			t.Fatal("expected at least one FlushBusy before arming hold")
		}
		if delta := flushesAtArm - flushesAtStart; delta > 2 {
			t.Fatalf("hold took %d flushes to arm after FlushBusy (retries=%d), want <= 2", delta, busyRetries)
		}
		if heldLSN == 0 {
			t.Fatal("expected non-zero held LSN")
		}
	})
}
