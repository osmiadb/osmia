//go:build osmiatest

package statemachine

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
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
