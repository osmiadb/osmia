//go:build !osmiatest && !race

package node

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

func seedWAL(t *testing.T, dir string, targetBytes int64) (lastLSN logentry.LSN, maxEntry int64) {
	t.Helper()
	cl, err := commitlog.Open(vfs.OS{}, filepath.Join(dir, WALDir), commitlog.Options{
		SegmentSize: 64 << 20,
		Clock:       clock.Real{},
		Gate:        gate.New(gate.Config{}),
	})
	if err != nil {
		t.Fatalf("seed commitlog.Open: %v", err)
	}
	sh, err := cl.Shard(shardmap.GlobalID)
	if err != nil {
		t.Fatalf("seed Shard: %v", err)
	}
	val4K := bytes.Repeat([]byte("a"), 4<<10)
	val64 := bytes.Repeat([]byte("b"), 64)
	var written int64
	var lastTicket logentry.Ticket
	for i := 0; written < targetBytes; i++ {
		val := val4K
		if i%4 == 3 {
			val = val64
		}
		data, err := logentry.EncodeEntry(logentry.Entry{
			LeaderTime: ids.StampOf(time.Unix(1_700_000_000+int64(i), 0)),
			Mutations:  []logentry.Mutation{logentry.TablePut{Key: fmt.Appendf(nil, "k%08d", i), Value: val}},
		})
		if err != nil {
			t.Fatal(err)
		}
		res, err := sh.Append(t.Context(), data)
		if err != nil {
			t.Fatalf("seed Append %d: %v", i, err)
		}
		acc := res.(logentry.Accepted)
		lastTicket = acc.Ticket
		lastLSN = acc.Ticket.LSN()
		written += int64(len(data))
		maxEntry = max(maxEntry, int64(len(data)))
	}
	if err := sh.WaitCommitted(t.Context(), lastTicket); err != nil {
		t.Fatalf("seed WaitCommitted: %v", err)
	}
	if err := sh.Close(); err != nil {
		t.Fatalf("seed sh.Close: %v", err)
	}
	if err := cl.Close(); err != nil {
		t.Fatalf("seed cl.Close: %v", err)
	}
	return lastLSN, maxEntry
}

func runReplayBoundCase(t *testing.T, memoryBudget, walBytes, wantLimit int64, closeMidReplay bool) {
	t.Helper()
	dir := t.TempDir()
	lastLSN, maxEntry := seedWAL(t, dir, walBytes)
	h, _, codes := testHalter()
	n, err := Open(Options{
		FS:               vfs.OS{},
		Dir:              dir,
		Clock:            clock.Real{},
		Stop:             h.Stop,
		MemoryBudget:     memoryBudget,
		CheckpointAmount: 2 << 30,
		SegmentSize:      64 << 20,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if got := n.pool.Stats().MemtableLimit; got != wantLimit {
		t.Fatalf("MemtableLimit = %d, want %d", got, wantLimit)
	}
	slack := int64(len(n.shards)) * (maxEntry + 64<<10)
	var peak atomic.Int64
	recordPeak := func() {
		used := n.pool.Stats().MemtableBytes
		for {
			cur := peak.Load()
			if used <= cur || peak.CompareAndSwap(cur, used) {
				break
			}
		}
	}
	n.pool.OnFreed(recordPeak)
	var stopSample atomic.Bool
	sampler := testworkers.Start(1, func(int) error {
		for !stopSample.Load() {
			recordPeak()
			runtime.Gosched()
		}
		recordPeak()
		return nil
	})
	if closeMidReplay {
		<-n.global.machine.Views().Wait(1)
		appliedBeforeClose, vErr := n.global.machine.Views().Applied()
		if vErr != nil {
			stopSample.Store(true)
			_ = sampler.Wait()
			_ = n.Close(context.Background(), false)
			t.Fatalf("Views.Applied: %v", vErr)
		}
		if appliedBeforeClose >= lastLSN {
			stopSample.Store(true)
			_ = sampler.Wait()
			_ = n.Close(context.Background(), false)
			t.Fatalf("replay finished (%d/%d) before Close could run mid-replay", appliedBeforeClose, lastLSN)
		}
		err = n.Close(context.Background(), true)
		stopSample.Store(true)
		_ = sampler.Wait()
		if err != nil {
			t.Fatalf("Close mid-replay: %v", err)
		}
		t.Logf("closed mid-replay at LSN %d / %d, peak=%d limit=%d", appliedBeforeClose, lastLSN, peak.Load(), wantLimit)
	} else {
		<-n.global.machine.Views().Wait(lastLSN)
		stopSample.Store(true)
		_ = sampler.Wait()
		if err := n.Close(context.Background(), false); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}
	if len(*codes) != 0 {
		t.Fatalf("unexpected halt codes: %v", *codes)
	}
	if got := peak.Load(); got > wantLimit+slack {
		t.Fatalf("peak memtable bytes = %d, want <= %d (limit %d + slack %d)", got, wantLimit+slack, wantLimit, slack)
	}
}

func TestStartupReplayBoundsAndPostReplayGate(t *testing.T) {
	t.Run("budget_128MiB_wal_180MiB", func(t *testing.T) {
		runReplayBoundCase(t, 128<<20, 180<<20, 32<<20, false)
	})
	t.Run("budget_128MiB_close_mid_replay", func(t *testing.T) {
		runReplayBoundCase(t, 128<<20, 180<<20, 32<<20, true)
	})
	t.Run("no_limit_256MiB_wal_520MiB", func(t *testing.T) {
		runReplayBoundCase(t, 0, 520<<20, 256<<20, false)
	})
	t.Run("post_replay_take_returns_full_at_memtable_limit", func(t *testing.T) {
		dir := t.TempDir()
		lastLSN, _ := seedWAL(t, dir, 1<<20)
		var holdSync atomic.Bool
		release := make(chan struct{})
		relOnce := sync.OnceFunc(func() { close(release) })
		defer relOnce()
		fsys := &vfstest.HookFS{
			Base: vfs.OS{},
			OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
				file, err := base.Create(name)
				if err != nil || !strings.Contains(filepath.ToSlash(name), "/kv/") {
					return file, err
				}
				return &vfstest.HookFile{Base: file, OnSync: func(base vfs.File) error {
					if holdSync.Load() {
						<-release
					}
					return base.Sync()
				}}, nil
			},
		}
		h, _, codes := testHalter()
		n, err := Open(Options{
			FS:               fsys,
			Dir:              dir,
			Clock:            clock.Real{},
			Stop:             h.Stop,
			MemoryBudget:     128 << 20,
			CheckpointAmount: 2 << 30,
			SegmentSize:      64 << 20,
		})
		if err != nil {
			t.Fatal(err)
		}
		<-n.global.machine.Views().Wait(lastLSN)
		holdSync.Store(true)
		payload := bytes.Repeat([]byte("z"), 32<<10)
		var sawFull bool
		for i := range 2000 {
			data, err := logentry.EncodeEntry(logentry.Entry{
				LeaderTime: ids.StampOf(time.Unix(1_700_000_500+int64(i), 0)),
				Mutations:  []logentry.Mutation{logentry.TablePut{Key: fmt.Appendf(nil, "p%06d", i), Value: payload}},
			})
			if err != nil {
				t.Fatal(err)
			}
			res, err := n.global.log.Append(t.Context(), data)
			if err != nil {
				t.Fatalf("Append %d: %v", i, err)
			}
			if _, ok := res.(logentry.Full); ok {
				sawFull = true
				break
			}
		}
		relOnce()
		if err := n.Close(context.Background(), false); err != nil {
			t.Fatal(err)
		}
		if len(*codes) != 0 {
			t.Fatalf("unexpected halt codes: %v", *codes)
		}
		if !sawFull {
			t.Fatal("expected Take/Append to return Full at the 32 MiB memtable limit")
		}
	})
}
