//go:build osmiatest

package statemachine

import (
	"bytes"
	"context"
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
					res, err := a.Wait(t.Context())
					if err != nil {
						holdErr = err
						stop.Store(true)
						return nil
					}
					switch r := res.(type) {
					case HoldArmed:
						pending = r.Hold
					case HoldRetry:
						continue
					default:
						holdErr = fmt.Errorf("unexpected flush busy result %T", res)
						stop.Store(true)
						return nil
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

func TestFlushBusyNoStarvationUnderRecurringFreeze(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })

	synctest.Test(t, func(t *testing.T) {
		var (
			slowSync       atomic.Bool
			flushes        atomic.Int64
			freezeRequests atomic.Int64
			stop           atomic.Bool
			started        = make(chan struct{})
			ready          = make(chan struct{})
		)
		startOnce := sync.OnceFunc(func() { close(started) })
		readyOnce := sync.OnceFunc(func() { close(ready) })

		SetCommitHook(func(stage CommitStage) {
			if stage == StageBeforeStreamReclaim && slowSync.Load() {
				<-clock.NewTimer(clock.Real{}, 5*time.Millisecond).C()
			}
		})
		defer SetCommitHook(nil)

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
			Tables:            kv.Options{Clock: clock.Real{}, Executor: ex},
			StreamSegmentSize: 1024,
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
				var (
					writesAfterFlush int
					lastFrozenFlush  int64
				)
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
					if err == nil {
						if cur := flushes.Load(); cur > lastFrozenFlush {
							if _, ferr := m.Freeze(); ferr != nil {
								unlock()
								return ferr
							}
							lastFrozenFlush = cur
							freezeRequests.Add(1)
						}
					}
					unlock()
					if err != nil {
						return err
					}
					if lastFrozenFlush >= 1 {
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
					holdErr = fmt.Errorf("FlushBusy starved under recurring Freeze after %d retries and %d flushes", busyRetries, flushes.Load()-flushesAtStart)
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
					res, err := a.Wait(t.Context())
					if err != nil {
						holdErr = err
						stop.Store(true)
						return nil
					}
					switch r := res.(type) {
					case HoldArmed:
						pending = r.Hold
					case HoldRetry:
						continue
					default:
						holdErr = fmt.Errorf("unexpected flush busy result %T", res)
						stop.Store(true)
						return nil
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
		if freezeRequests.Load() == 0 {
			t.Fatal("expected at least one recurring Freeze during an in-flight flush")
		}
		if delta := flushesAtArm - flushesAtStart; delta > 2 {
			t.Fatalf("hold took %d flushes to arm under recurring Freeze (retries=%d), want <= 2", delta, busyRetries)
		}
		if heldLSN == 0 {
			t.Fatal("expected non-zero held LSN")
		}
	})
}

func TestWriteStallWithAndWithoutFlushBusyWaiter(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })

	measure := func(t *testing.T, withWaiter bool) time.Duration {
		t.Helper()
		var got time.Duration
		synctest.Test(t, func(t *testing.T) {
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
				Tables:      kv.Options{Clock: clock.Real{}, Executor: ex},
				CatalogOnly: true,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			t.Cleanup(func() { _ = m.Close() })

			encodeBatch := func(lsn logentry.LSN, count, valSize int) []byte {
				t.Helper()
				val := bytes.Repeat([]byte("v"), valSize)
				muts := make([]logentry.Mutation, count)
				for i := range count {
					muts[i] = logentry.TablePut{Key: fmt.Appendf(nil, "k%06d_%03d", lsn, i), Value: val}
				}
				data, err := logentry.EncodeEntry(logentry.Entry{
					LeaderTime: time.Unix(1_700_000_000+int64(lsn), 0),
					Mutations:  muts,
				})
				if err != nil {
					t.Fatal(err)
				}
				return data
			}

			if err := m.Apply(1, encodeBatch(1, 1, 128)); err != nil {
				t.Fatalf("Apply(1): %v", err)
			}
			holdSync.Store(true)
			fl, err := m.Freeze()
			if err != nil {
				t.Fatalf("Freeze: %v", err)
			}
			<-entered

			// Fill the active memtable beyond the small 12 KiB threshold while
			// flush 1 remains blocked on sync.
			frozenStats, err := m.tables.Stats()
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(2, encodeBatch(2, 64, 256)); err != nil {
				t.Fatalf("Apply(2): %v", err)
			}
			fullStats, err := m.tables.Stats()
			if err != nil {
				t.Fatal(err)
			}
			if fullStats.WriteBufferBytes-frozenStats.WriteBufferBytes < 12<<10 {
				t.Fatalf("active memtable size = %d, want >= %d", fullStats.WriteBufferBytes-frozenStats.WriteBufferBytes, 12<<10)
			}

			var (
				waiterW   *testworkers.Calls
				waiterErr error
			)
			if withWaiter {
				attempt, err := m.BeginHold()
				if err != nil {
					t.Fatalf("BeginHold: %v", err)
				}
				busy, ok := attempt.(FlushBusy)
				if !ok {
					t.Fatalf("BeginHold returned %T, want FlushBusy", attempt)
				}
				waiterW = testworkers.Start(1, func(int) error {
					res, err := busy.Wait(t.Context())
					if err != nil {
						waiterErr = err
						return nil
					}
					switch r := res.(type) {
					case HoldArmed:
						waiterErr = r.Hold.end(context.Canceled)
					case HoldRetry:
					default:
						waiterErr = fmt.Errorf("unexpected flush busy result %T", res)
					}
					return nil
				})
				synctest.Wait()
			}

			before := fullStats.WriteStall
			applyDone := make(chan struct{})
			var applyErr error
			aw := testworkers.Start(1, func(int) error {
				applyErr = m.Apply(3, encodeBatch(3, 1, 128))
				close(applyDone)
				return nil
			})
			synctest.Wait()
			select {
			case <-applyDone:
				t.Fatal("Apply did not block on full active memtable while flush was blocked")
			default:
			}
			<-clock.NewTimer(clock.Real{}, 10*time.Second).C()
			holdSync.Store(false)
			relOnce()
			if err := aw.Wait(); err != nil {
				t.Fatal(err)
			}
			if applyErr != nil {
				t.Fatalf("Apply(3): %v", applyErr)
			}
			if waiterW != nil {
				if err := waiterW.Wait(); err != nil {
					t.Fatal(err)
				}
				if waiterErr != nil {
					t.Fatalf("FlushBusy.Wait: %v", waiterErr)
				}
			}
			if err := fl.Wait(); err != nil {
				t.Fatalf("fl.Wait: %v", err)
			}
			after, err := m.tables.Stats()
			if err != nil {
				t.Fatal(err)
			}
			got = after.WriteStall - before
		})
		return got
	}

	without := measure(t, false)
	with := measure(t, true)
	if without != 10*time.Second || with != 10*time.Second {
		t.Fatalf("WriteStall without=%s with=%s, want 10s for both", without, with)
	}
}

func TestDeliverHoldWaiterCanceledBetweenClaimAndDeliver(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })

	for _, tc := range []struct {
		name    string
		failEnd bool
	}{
		{name: "clean_release", failEnd: false},
		{name: "propagates_end_error", failEnd: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var (
					holdSync    atomic.Bool
					removeErr   atomic.Pointer[error]
					removeCalls atomic.Int32
					entered     = make(chan struct{})
					release     = make(chan struct{})
					enterOnce   = sync.OnceFunc(func() { close(entered) })
					relOnce     = sync.OnceFunc(func() { close(release) })
					hookHit     = make(chan struct{})
					hookRel     = make(chan struct{})
					stageRel    = make(chan struct{})
					hookHitOnc  = sync.OnceFunc(func() { close(hookHit) })
					hookRelOnc  = sync.OnceFunc(func() { close(hookRel) })
					stageRelOnc = sync.OnceFunc(func() { close(stageRel) })
				)
				defer relOnce()
				defer hookRelOnc()
				defer stageRelOnc()
				defer setHoldDeliverHook(nil)
				defer SetCommitHook(nil)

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
					OnRemove: func(base vfs.FS, name string) error {
						if p := removeErr.Load(); p != nil && strings.HasPrefix(filepath.ToSlash(name), "state/kv/") && strings.HasSuffix(name, ".data") {
							removeCalls.Add(1)
							return *p
						}
						return base.Remove(name)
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

				encodeBatch := func(lsn logentry.LSN, count, valSize int) []byte {
					t.Helper()
					val := bytes.Repeat([]byte("a"), valSize)
					muts := make([]logentry.Mutation, count)
					for i := range count {
						muts[i] = logentry.TablePut{Key: fmt.Appendf(nil, "k%06d_%03d", lsn, i), Value: val}
					}
					data, err := logentry.EncodeEntry(logentry.Entry{
						LeaderTime: time.Unix(1_700_000_000+int64(lsn), 0),
						Mutations:  muts,
					})
					if err != nil {
						t.Fatal(err)
					}
					return data
				}

				if err := m.Apply(1, encodeBatch(1, 1, 128)); err != nil {
					t.Fatal(err)
				}
				holdSync.Store(true)
				fl, err := m.Freeze()
				if err != nil {
					t.Fatal(err)
				}
				<-entered

				// Fill active memtable past 12 KiB so Apply(3) waits in
				// WaitForHoldSlot and claims the waiter as soon as flush 1 finishes.
				if err := m.Apply(2, encodeBatch(2, 64, 256)); err != nil {
					t.Fatal(err)
				}
				attempt, err := m.BeginHold()
				if err != nil {
					t.Fatal(err)
				}
				busy, ok := attempt.(FlushBusy)
				if !ok {
					t.Fatalf("BeginHold returned %T, want FlushBusy", attempt)
				}

				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var waitErr error
				waitDone := make(chan struct{})
				ww := testworkers.Start(1, func(int) error {
					_, waitErr = busy.Wait(ctx)
					close(waitDone)
					return nil
				})
				synctest.Wait()

				// Pause AfterFlush (before markReported) until Apply has
				// claimed the waiter and paused in holdDeliverHook, so
				// FlushBusy.Wait cannot finish with HoldRetry ahead of Apply.
				SetCommitHook(func(stage CommitStage) {
					if stage == StageBeforeStreamReclaim {
						<-stageRel
					}
				})
				setHoldDeliverHook(func() {
					hookHitOnc()
					<-hookRel
				})
				var applyErr error
				aw := testworkers.Start(1, func(int) error {
					if tc.failEnd {
						// Call serviceHoldWaiter directly so a discarded p.end
						// error cannot be masked by ReserveWrite seeing the
						// broken FS afterwards.
						applyErr = m.serviceHoldWaiter()
						return nil
					}
					applyErr = m.Apply(3, encodeBatch(3, 1, 128))
					return nil
				})
				synctest.Wait()

				// Unblock flush 1 so Apply claims the waiter, calls BeginHold
				// (arming a PendingHold at batch 2), and pauses in holdDeliverHook.
				holdSync.Store(false)
				relOnce()
				<-hookHit
				SetCommitHook(nil)

				// Cancel ctx between claim and deliver so deliverHoldWaiter runs
				// against hwCanceled and must call p.end(context.Canceled).
				cancel()
				<-waitDone
				stageRelOnc()
				if err := ww.Wait(); err != nil {
					t.Fatal(err)
				}
				if !errors.Is(waitErr, context.Canceled) {
					t.Fatalf("FlushBusy.Wait err = %v, want context.Canceled", waitErr)
				}
				if err := fl.Wait(); err != nil {
					t.Fatal(err)
				}

				wantErr := errors.New("remove held data file boom")
				if tc.failEnd {
					// Wait for the armed hold's flush to complete, then write
					// and flush overlapping data so a level-0 merge replaces the
					// held .data file and leaves the canceled copy as its sole owner.
					if err := m.tables.Flush(); err != nil {
						t.Fatal(err)
					}
					for i := range 3 {
						var b kv.Batch
						for j := range 64 {
							b.Set(fmt.Appendf(nil, "k%06d_%03d", 2, j), bytes.Repeat([]byte{byte('b' + i)}, 256))
						}
						if err := m.tables.Write(&b); err != nil {
							t.Fatal(err)
						}
						if err := m.tables.Flush(); err != nil {
							t.Fatal(err)
						}
					}
					// Wait for the background level-0 merge to retire the held .data file.
					synctest.Wait()
					removeErr.Store(&wantErr)
				}

				hookRelOnc()
				if err := aw.Wait(); err != nil {
					t.Fatal(err)
				}
				m.views.mu.Lock()
				pending := len(m.views.pendingHolds)
				m.views.mu.Unlock()
				if pending != 0 {
					t.Fatalf("pendingHolds = %d after canceled deliver, want 0", pending)
				}
				if tc.failEnd {
					if removeCalls.Load() == 0 {
						t.Fatal("expected cp.Release to attempt removing the held .data file")
					}
					if !errors.Is(applyErr, wantErr) {
						t.Fatalf("serviceHoldWaiter err = %v, want %v", applyErr, wantErr)
					}
					removeErr.Store(nil)
					return
				}
				if applyErr != nil {
					t.Fatalf("Apply err = %v, want nil", applyErr)
				}
			})
		})
	}
}
