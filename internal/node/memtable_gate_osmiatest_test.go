//go:build osmiatest

package node

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// TestLiveApplyNeverBlocksOnFlushOrHoldWaiter verifies that while shard A's
// flush is held at fsync:
//  1. Apply fills shard A's active memtable twice including > 1,024 range
//     deletions (and 10,000 range deletions total) without waiting, and reads
//     across 10,000 range deletions return exact answers.
//  2. Apply on the Global Shard returns immediately with refkv.Flush in flight.
//  3. With a registered hold waiter, HoldSlotFree returns (false, nil)
//     immediately and Apply on both shard A and shard B returns immediately.
//  4. After live commits across shards finish applying, unappliedTakenBytes
//     is exactly 0.
func TestLiveApplyNeverBlocksOnFlushOrHoldWaiter(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })

	synctest.Test(t, func(t *testing.T) {
		var (
			holdA     atomic.Bool
			holdRef   atomic.Bool
			enteredA  = make(chan struct{})
			releaseA  = make(chan struct{})
			enteredR  = make(chan struct{})
			releaseR  = make(chan struct{})
			onceEntA  = sync.OnceFunc(func() { close(enteredA) })
			onceRelA  = sync.OnceFunc(func() { close(releaseA) })
			onceEntR  = sync.OnceFunc(func() { close(enteredR) })
			onceRelR  = sync.OnceFunc(func() { close(releaseR) })
			shardADir = "data/shards/" + string(shardmap.GlobalID) + "/kv/"
			refDir    = "data/" + RefKVDir + "/"
		)
		defer onceRelA()
		defer onceRelR()

		fsys := &vfstest.HookFS{
			Base: vfs.NewMem(),
			OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
				f, err := base.Create(name)
				if err != nil {
					return nil, err
				}
				slash := filepath.ToSlash(name)
				return &vfstest.HookFile{Base: f, OnSync: func(base vfs.File) error {
					switch {
					case holdA.Load() && strings.HasPrefix(slash, shardADir):
						onceEntA()
						<-releaseA
					case holdRef.Load() && strings.HasPrefix(slash, refDir):
						onceEntR()
						<-releaseR
					}
					return base.Sync()
				}}, nil
			},
		}
		h, _, codes := testHalter()
		clk := clock.NewVirtual(clock.Real{})
		n, err := Open(withExecutor(t, Options{
			FS:               fsys,
			Dir:              "data",
			Clock:            clk,
			Stop:             h.Stop,
			CheckpointAmount: 64 << 20,
			SegmentSize:      64 << 20,
		}))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		if _, err := n.Lead(t.Context()); err != nil {
			t.Fatalf("Lead: %v", err)
		}
		t.Cleanup(func() {
			onceRelA()
			onceRelR()
			if err := n.Close(context.Background(), false); err != nil {
				t.Errorf("Close: %v", err)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected halt codes: %v", *codes)
			}
		})

		shA := n.global
		shB := n.byID[ids.ShardID("shard_1")]
		if shB == nil {
			t.Fatal("missing shard_1")
		}
		kvA, _ := shA.machine.Layers()

		encodePut := func(lsn logentry.LSN, key string, val []byte) []byte {
			t.Helper()
			data, err := logentry.EncodeEntry(logentry.Entry{
				LeaderTime: ids.StampOf(time.Unix(1_700_000_000+int64(lsn), 0)),
				Mutations:  []logentry.Mutation{logentry.TablePut{Key: []byte(key), Value: val}},
			})
			if err != nil {
				t.Fatal(err)
			}
			return data
		}

		// Seed keys across the range before applying 10,000 range deletions.
		lsn := shA.machine.AppliedLSN() + 1
		if _, err := n.ref.ApplyEntry(lsn, encodePut(lsn, "rd/00001", []byte("deleted")), shA.machine.Apply); err != nil {
			t.Fatal(err)
		}
		lsn++
		if _, err := n.ref.ApplyEntry(lsn, encodePut(lsn, "rd/09999", []byte("deleted")), shA.machine.Apply); err != nil {
			t.Fatal(err)
		}
		lsn++
		if _, err := n.ref.ApplyEntry(lsn, encodePut(lsn, "rd/keep", []byte("alive")), shA.machine.Apply); err != nil {
			t.Fatal(err)
		}
		lsn++

		// Start and hold shard A's flush at fsync.
		holdA.Store(true)
		fl, err := shA.machine.Freeze()
		if err != nil {
			t.Fatal(err)
		}
		<-enteredA

		// Write one entry to the active memtable so BeginHold sees both a frozen
		// memtable flushing and a non-empty active memtable, returning FlushBusy.
		if _, err := n.ref.ApplyEntry(lsn, encodePut(lsn, "active/seed", []byte("1")), shA.machine.Apply); err != nil {
			t.Fatal(err)
		}
		lsn++

		// Register a hold waiter on shard A while flush 1 is held.
		attempt, err := shA.machine.BeginHold()
		if err != nil {
			t.Fatal(err)
		}
		busy, ok := attempt.(statemachine.FlushBusy)
		if !ok {
			t.Fatalf("BeginHold = %T, want FlushBusy", attempt)
		}
		waiterDone := make(chan struct{})
		waiterW := testworkers.Start(1, func(int) error {
			defer close(waiterDone)
			res, err := busy.Wait(t.Context())
			if err != nil {
				return err
			}
			switch r := res.(type) {
			case statemachine.HoldRetry:
				r.Release()
			case statemachine.HoldArmed:
				held, werr := r.Hold.Wait(t.Context())
				if werr != nil {
					return werr
				}
				return held.Close()
			}
			return nil
		})
		synctest.Wait()

		if canArm, err := kvA.HoldSlotFree(); err != nil || canArm {
			t.Fatalf("HoldSlotFree while flush held = (%t, %v), want (false, nil)", canArm, err)
		}

		// Fill shard A's active memtable more than twice the 12 KiB small threshold
		// and add 10,000 range deletions without blocking.
		big := bytes.Repeat([]byte("a"), 4<<10)
		for range 8 {
			if _, err := n.ref.ApplyEntry(lsn, encodePut(lsn, fmt.Sprintf("fill/%04d", lsn), big), shA.machine.Apply); err != nil {
				t.Fatalf("Apply fill %d: %v", lsn, err)
			}
			lsn++
		}
		const totalRangeDels = 10_000
		const chunk = 500
		for start := 0; start < totalRangeDels; start += chunk {
			muts := make([]logentry.Mutation, 0, chunk)
			for i := start; i < start+chunk; i++ {
				lo := fmt.Appendf(nil, "rd/%05d", i)
				hi := fmt.Appendf(nil, "rd/%05d\xff", i)
				muts = append(muts, logentry.TableDeleteRange{Lower: lo, Upper: hi})
			}
			data, err := logentry.EncodeEntry(logentry.Entry{
				LeaderTime: ids.StampOf(time.Unix(1_700_000_000+int64(lsn), 0)),
				Mutations:  muts,
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := n.ref.ApplyEntry(lsn, data, shA.machine.Apply); err != nil {
				t.Fatalf("Apply range dels %d: %v", start, err)
			}
			lsn++
		}

		// Apply on shard B also returns immediately.
		bLSN := shB.machine.AppliedLSN() + 1
		if err := shB.machine.Apply(bLSN, encodePut(bLSN, "b/k1", []byte("b-val"))); err != nil {
			t.Fatalf("shard B Apply: %v", err)
		}

		// Verify reads across 10,000 range deletions return exact answers.
		v, err := shA.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			key  string
			want string
			ok   bool
		}{
			{"rd/00001", "", false},
			{"rd/09999", "", false},
			{"rd/keep", "alive", true},
		} {
			got, found, err := v.Get([]byte(tc.key))
			if err != nil || found != tc.ok || string(got) != tc.want {
				t.Fatalf("Get(%s) = (%q, %t, %v), want (%q, %t, nil)", tc.key, got, found, err, tc.want, tc.ok)
			}
		}
		if err := v.Close(); err != nil {
			t.Fatal(err)
		}

		// Hold refkv.Flush in flight while applying on Global Shard.
		holdRef.Store(true)
		refFlushDone := make(chan error, 1)
		rw := testworkers.Start(1, func(int) error {
			refFlushDone <- n.ref.Flush()
			return nil
		})
		<-enteredR
		if _, err := n.ref.ApplyEntry(lsn, encodePut(lsn, "g/ref", []byte("ok")), shA.machine.Apply); err != nil {
			t.Fatalf("ApplyEntry while refkv.Flush in flight: %v", err)
		}
		onceRelR()
		onceRelA()
		if err := rw.Wait(); err != nil {
			t.Fatal(err)
		}
		if err := <-refFlushDone; err != nil {
			t.Fatalf("ref.Flush: %v", err)
		}
		if err := waiterW.Wait(); err != nil {
			t.Fatalf("hold waiter: %v", err)
		}
		if err := fl.Wait(); err != nil {
			t.Fatalf("fl.Wait: %v", err)
		}
	})

	t.Run("live_commits_drain_unapplied", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			n, _, _, _ := openWALGateNode(t, vfs.NewMem(), 64<<20)
			for _, sh := range []*shardUnit{n.global, n.byID[ids.ShardID("shard_1")], n.byID[ids.ShardID("shard_2")]} {
				ans, err := sh.currentAdj().Commit(t.Context(), commitrequest.Request{
					Snapshot:           sh.log.CommittedLSN(),
					BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
					MinCommitTime:      opt.Some(ids.StampOf(time.Unix(1_700_000_500, 0))),
					Mutations:          []logentry.Mutation{logentry.TablePut{Key: []byte("live/k"), Value: []byte("v")}},
					DiskFullPolicy:     commitrequest.DiskFullRejectClient,
				})
				if err != nil {
					t.Fatalf("Commit on %s: %v", sh.id, err)
				}
				<-sh.run.waitPassed(ans.LSN)
			}
			// The gate is one for the node: it counts the entries of every
			// shard, not only of the shards of the commits above.
			synctest.Wait()
			if got := n.global.run.gate.walGate.UnappliedBytes(); got != 0 {
				t.Fatalf("walGate.UnappliedBytes() = %d, want 0", got)
			}
		})
	})

	t.Run("post_replay_commit_waits_for_memtable_limit", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var holdSync atomic.Bool
			release := make(chan struct{})
			relOnce := sync.OnceFunc(func() { close(release) })
			defer relOnce()
			fsys := &vfstest.HookFS{
				Base: vfs.NewMem(),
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
			n, _, _, _ := openWALGateNode(t, fsys, 64<<20)
			holdSync.Store(true)
			payload := bytes.Repeat([]byte("z"), 32<<10)
			var sawFull bool
			for i := range 200 {
				data, err := logentry.EncodeEntry(logentry.Entry{
					LeaderTime: ids.StampOf(time.Unix(1_700_000_500+int64(i), 0)),
					Mutations:  []logentry.Mutation{logentry.TablePut{Key: fmt.Appendf(nil, "g%06d", i), Value: payload}},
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
			if !sawFull {
				t.Fatal("expected Append to return Full at the small memtable limit (node WAL gate missing Memory: pool?)")
			}
		})
	})
}
