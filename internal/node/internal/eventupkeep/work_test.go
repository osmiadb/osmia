package eventupkeep

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/eventlog"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/kvstage"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

type countingReadEnv struct {
	clk        *clock.Virtual
	ex         *background.Executor
	m          *statemachine.Machine
	j          *memJournal
	adj        *adjudicator.Adjudicator
	outerReads atomic.Int64
	interleave atomic.Int64
	interFn    func()
	inInter    atomic.Bool
}

func newCountingReadEnv(t *testing.T, cacheBytes int64) *countingReadEnv {
	t.Helper()
	clk := clock.NewVirtual(clock.Real{})
	ex := background.New(background.Options{Clock: clk, Stepped: true})
	pool := kv.NewPool(kv.PoolOptions{})
	m, err := statemachine.Open(vfs.NewMem(), "shard", statemachine.Options{
		Tables:   kv.Options{OnBroken: func(error) {}, Clock: clk, Pool: pool, Executor: ex},
		Streams:  stream.Options{OnBroken: func(error) {}, Files: pool.Files(), SegmentSize: 1 << 20},
		Columnar: columnar.Options{Cache: columnar.NewChunkCache(0), OnCorrupt: func(error) {}, OnFatalIO: func(error) {}, Files: pool.Files()},
	})
	if err != nil {
		_ = pool.Close()
		_ = ex.Close()
		t.Fatal(err)
	}
	env := &countingReadEnv{
		clk: clk,
		ex:  ex,
		m:   m,
		j:   &memJournal{m: m},
	}
	views := m.Views()
	readState := func(_ context.Context, _ logentry.LSN) (commitrequest.StateRead, error) {
		if !env.inInter.Load() {
			env.outerReads.Add(1)
			if env.interFn != nil && env.interleave.Add(-1) >= 0 {
				env.inInter.Store(true)
				env.interFn()
				env.inInter.Store(false)
			}
		}
		v, verr := views.View()
		if verr != nil {
			return nil, verr
		}
		return viewRead{v}, nil
	}
	env.adj = adjudicator.Start(adjudicator.Config{
		Journal:             env.j,
		Closed:              errTestClosed,
		NotLeader:           errTestNotLeader,
		EntryLost:           errTestEntryLost,
		Clock:               clk,
		ReadState:           readState,
		Extensions:          []kvstage.DomainExtension{eventlog.NewDecider()},
		DeletableUpTo:       func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
		MaxStreamCacheBytes: cacheBytes,
	})
	t.Cleanup(func() {
		env.adj.StopWaiting()
		_ = m.Close()
		_ = pool.Close()
		_ = ex.Close()
	})
	return env
}

func (e *countingReadEnv) mustCommit(t *testing.T, ops ...commitrequest.DomainOp) {
	t.Helper()
	ans, err := e.adj.Commit(t.Context(), commitrequest.Request{
		Snapshot:  e.j.lsn,
		DomainOps: ops,
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("mustCommit = (%+v, %v)", ans, err)
	}
	if !ans.Ticket.IsZero() {
		e.adj.Release(ans.Ticket)
	}
}

func (e *countingReadEnv) mustPutTableRow(t *testing.T, tblID ids.ObjectID, rowID int) {
	t.Helper()
	key, err := tablekey.TableRowKey(tblID, keyspace.NoTenant(), []tablekey.Value{tablekey.String(fmt.Sprintf("row-%06d", rowID))})
	if err != nil {
		t.Fatal(err)
	}
	ans, err := e.adj.Commit(t.Context(), commitrequest.Request{
		Snapshot:  e.j.lsn,
		Mutations: []logentry.Mutation{logentry.TablePut{Key: key, Value: []byte("v")}},
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("mustPutTableRow = (%+v, %v)", ans, err)
	}
	e.adj.Release(ans.Ticket)
}

func (e *countingReadEnv) shardCount(t *testing.T, evID ids.ObjectID) uint64 {
	t.Helper()
	v, err := e.m.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	raw, found, err := v.Get(eventkey.EventShardStatsKey(evID))
	if err != nil || !found {
		return 0
	}
	st, err := eventkey.DecodeEventShardStats(raw)
	if err != nil {
		t.Fatal(err)
	}
	return st.Count
}

func mustAdvance(t *testing.T, clk *clock.Virtual, d time.Duration) {
	t.Helper()
	if _, err := clk.Advance(d); err != nil {
		t.Fatal(err)
	}
}

func TestWorkEventEmitAndExpireFlatUnderConcurrentWrites(t *testing.T) {
	const (
		evID   ids.ObjectID = 201
		other  ids.ObjectID = 202
		tblID  ids.ObjectID = 203
		maxAge              = ids.DurationMicros(10_000_000) // 10s
	)
	lim := commitrequest.EventLimits{MaxAge: opt.Some(maxAge)}
	tn := keyspace.ForTenant(testTenantType, "a")

	measureConcurrentEmits := func(t *testing.T, warm bool, measureExpire bool, concurrent int) uint64 {
		t.Helper()
		var got uint64
		synctest.Test(t, func(t *testing.T) {
			env := newCountingReadEnv(t, 16<<20)
			// Space 200 events 1ms apart so advancing past 10s expires 1 event per ms.
			for i := range 200 {
				env.mustCommit(t, emitOp(evID, tn, i, lim))
				mustAdvance(t, env.clk, time.Millisecond)
			}
			mustAdvance(t, env.clk, 10*time.Second+500*time.Microsecond-200*time.Millisecond)

			if warm {
				// Warm stats, ages, and bySeq by expiring event #0.
				env.mustCommit(t, commitrequest.EventExpire{Event: evID, MaxAgeMicros: maxAge})
				if c := env.shardCount(t, evID); c != 199 {
					t.Fatalf("after warm expire Count = %d, want 199", c)
				}
				for i := range concurrent {
					env.mustCommit(t, emitOp(evID, tn, 1000+i, lim))
				}
				env.outerReads.Store(0)
				if measureExpire {
					// Warm expiry #1 loaded the 64-entry window (#0..#63) and
					// removed #0. Run expiries #2..#63 (62 commits, 1ms apart)
					// with zero outer readState scans, then confirm expiry #64
					// triggers exactly 1 refill scan.
					for range 62 {
						mustAdvance(t, env.clk, time.Millisecond)
						before := env.shardCount(t, evID)
						env.mustCommit(t, commitrequest.EventExpire{Event: evID, MaxAgeMicros: maxAge})
						if after := env.shardCount(t, evID); after != before-1 {
							t.Fatalf("warm trickle expire Count %d -> %d, want %d", before, after, before-1)
						}
					}
					got = uint64(env.outerReads.Load())
					if got != 0 {
						t.Fatalf("warm expiries #2..#63 performed %d readState scans, want 0", got)
					}
					mustAdvance(t, env.clk, time.Millisecond)
					before := env.shardCount(t, evID)
					env.mustCommit(t, commitrequest.EventExpire{Event: evID, MaxAgeMicros: maxAge})
					if after := env.shardCount(t, evID); after != before-1 {
						t.Fatalf("window refill expire #64 Count %d -> %d, want %d", before, after, before-1)
					}
					if refill := env.outerReads.Load(); refill != 1 {
						t.Fatalf("window refill expire #64 performed %d readState scans, want 1", refill)
					}
					return
				} else {
					mustAdvance(t, env.clk, time.Millisecond)
					env.mustCommit(t, emitOp(evID, tn, 999999, lim))
				}
				got = uint64(env.outerReads.Load())
				if got != 0 {
					t.Fatalf("warm op performed %d readState scans, want 0", got)
				}
				return
			}

			// Cold mode: start a fresh Adjudicator over existing state so
			// kvstage.Cache is empty, and interleave concurrent EventEmits on an
			// unrelated event between outer readState calls.
			views := env.m.Views()
			var interCommits atomic.Int64
			var coldAdj *adjudicator.Adjudicator
			coldAdj = adjudicator.Start(adjudicator.Config{
				Journal: env.j,
				Closed:  errTestClosed, NotLeader: errTestNotLeader, EntryLost: errTestEntryLost,
				Clock: env.clk, Floor: env.j.lsn, LeaderTime: views.LeaderTime(),
				ReadState: func(_ context.Context, _ logentry.LSN) (commitrequest.StateRead, error) {
					if !env.inInter.Load() {
						env.outerReads.Add(1)
						if env.interleave.Add(-1) >= 0 {
							env.inInter.Store(true)
							ians, ierr := coldAdj.Commit(t.Context(), commitrequest.Request{
								Snapshot:  env.j.lsn,
								DomainOps: []commitrequest.DomainOp{emitOp(other, tn, 60000+int(env.outerReads.Load()), commitrequest.EventLimits{})},
							})
							if ierr != nil || ians.Kind != commitrequest.Committed {
								t.Fatalf("interleaved EventEmit = (%+v, %v)", ians, ierr)
							}
							coldAdj.Release(ians.Ticket)
							interCommits.Add(1)
							env.inInter.Store(false)
						}
					}
					v, verr := views.View()
					if verr != nil {
						return nil, verr
					}
					return viewRead{v}, nil
				},
				Extensions:          []kvstage.DomainExtension{eventlog.NewDecider()},
				DeletableUpTo:       func() ids.EpochMicros { return ids.EpochMicrosOf(env.clk.WallNow().Time()) },
				MaxStreamCacheBytes: 16 << 20,
			})
			defer coldAdj.StopWaiting()
			env.interleave.Store(int64(concurrent))
			env.outerReads.Store(0)
			if measureExpire {
				before := env.shardCount(t, evID)
				ans, err := coldAdj.Commit(t.Context(), commitrequest.Request{
					Snapshot:  env.j.lsn,
					DomainOps: []commitrequest.DomainOp{commitrequest.EventExpire{Event: evID, MaxAgeMicros: maxAge}},
				})
				if err != nil || ans.Kind != commitrequest.Committed {
					t.Fatalf("cold EventExpire = (%+v, %v)", ans, err)
				}
				coldAdj.Release(ans.Ticket)
				if after := env.shardCount(t, evID); after != before-1 {
					t.Fatalf("cold EventExpire Count %d -> %d, want %d", before, after, before-1)
				}
			} else {
				ans, err := coldAdj.Commit(t.Context(), commitrequest.Request{
					Snapshot:  env.j.lsn,
					DomainOps: []commitrequest.DomainOp{emitOp(evID, tn, 999999, lim)},
				})
				if err != nil || ans.Kind != commitrequest.Committed {
					t.Fatalf("cold EventEmit = (%+v, %v)", ans, err)
				}
				coldAdj.Release(ans.Ticket)
			}
			got = uint64(env.outerReads.Load())
			if got == 0 {
				t.Fatal("cold op performed 0 readState scans")
			}
			if gotCommits := uint64(interCommits.Load()); gotCommits != got {
				t.Fatalf("cold op interleaved %d commits across %d scans, want 1 per scan", gotCommits, got)
			}
		})
		return got
	}

	measureTableWrites := func(t *testing.T, measureExpire bool, tableWrites int) uint64 {
		t.Helper()
		var got uint64
		synctest.Test(t, func(t *testing.T) {
			env := newCountingReadEnv(t, 16<<20)
			for i := range 200 {
				env.mustCommit(t, emitOp(evID, tn, i, lim))
				mustAdvance(t, env.clk, time.Millisecond)
			}
			mustAdvance(t, env.clk, 10*time.Second+500*time.Microsecond-200*time.Millisecond)
			env.mustCommit(t, commitrequest.EventExpire{Event: evID, MaxAgeMicros: maxAge})
			for i := range tableWrites {
				env.mustPutTableRow(t, tblID, i)
			}
			mustAdvance(t, env.clk, time.Millisecond)
			env.outerReads.Store(0)
			if measureExpire {
				before := env.shardCount(t, evID)
				env.mustCommit(t, commitrequest.EventExpire{Event: evID, MaxAgeMicros: maxAge})
				if after := env.shardCount(t, evID); after != before-1 {
					t.Fatalf("expire under TABLE writes Count %d -> %d, want %d", before, after, before-1)
				}
			} else {
				env.mustCommit(t, emitOp(evID, tn, 888888, lim))
			}
			got = uint64(env.outerReads.Load())
			if got != 0 {
				t.Fatalf("after %d unrelated TABLE writes, performed %d readState scans, want 0", tableWrites, got)
			}
		})
		return got
	}

	emitSizes := workmeter.Sizes{Small: 500, Large: 1500}
	t.Run("emit_cold_concurrent", func(t *testing.T) {
		workmeter.Check(t, "cold EventEmit readState scans", emitSizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
			return measureConcurrentEmits(t, false, false, n)
		})
	})
	t.Run("emit_warm_concurrent", func(t *testing.T) {
		workmeter.Check(t, "warm EventEmit readState scans", emitSizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
			return measureConcurrentEmits(t, true, false, n)
		})
	})
	t.Run("expire_cold_concurrent", func(t *testing.T) {
		workmeter.Check(t, "cold EventExpire readState scans", emitSizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
			return measureConcurrentEmits(t, false, true, n)
		})
	})
	t.Run("expire_warm_concurrent", func(t *testing.T) {
		workmeter.Check(t, "warm EventExpire readState scans", emitSizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
			return measureConcurrentEmits(t, true, true, n)
		})
	})
	tblSizes := workmeter.Sizes{Small: 100, Large: 1000}
	t.Run("emit_under_table_writes", func(t *testing.T) {
		workmeter.Check(t, "EventEmit readState under TABLE writes", tblSizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
			return measureTableWrites(t, false, n)
		})
	})
	t.Run("expire_under_table_writes", func(t *testing.T) {
		workmeter.Check(t, "EventExpire readState under TABLE writes", tblSizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
			return measureTableWrites(t, true, n)
		})
	})
}

func TestWorkEventExpireMultiPartitionPrefetchFlat(t *testing.T) {
	const (
		evID   ids.ObjectID = 211
		maxAge              = ids.DurationMicros(10_000_000)
	)
	lim := commitrequest.EventLimits{MaxAge: opt.Some(maxAge)}
	sizes := workmeter.Sizes{Small: 10, Large: 100}

	run := func(t *testing.T, warm bool, partitions int) uint64 {
		t.Helper()
		var got uint64
		synctest.Test(t, func(t *testing.T) {
			env := newCountingReadEnv(t, 16<<20)
			for p := range partitions {
				tn := keyspace.ForTenant(testTenantType, fmt.Sprintf("tn-%04d", p))
				env.mustCommit(t, emitOp(evID, tn, p, lim))
			}
			mustAdvance(t, env.clk, time.Minute)
			if warm {
				env.outerReads.Store(0)
				env.mustCommit(t, commitrequest.EventExpire{Event: evID, MaxAgeMicros: maxAge})
				if c := env.shardCount(t, evID); c != 0 {
					t.Fatalf("warm setup left %d events", c)
				}
				// Re-emit across all partitions on the warm cache and expire again.
				for p := range partitions {
					tn := keyspace.ForTenant(testTenantType, fmt.Sprintf("tn-%04d", p))
					env.mustCommit(t, emitOp(evID, tn, 10000+p, lim))
				}
				mustAdvance(t, env.clk, time.Minute)
				env.outerReads.Store(0)
				env.mustCommit(t, commitrequest.EventExpire{Event: evID, MaxAgeMicros: maxAge})
				got = uint64(env.outerReads.Load())
				return
			}
			// Cold: start a fresh Adjudicator over existing state so kvstage.Cache is empty.
			views := env.m.Views()
			coldAdj := adjudicator.Start(adjudicator.Config{
				Journal: env.j, Closed: errTestClosed, NotLeader: errTestNotLeader, EntryLost: errTestEntryLost,
				Clock: env.clk, Floor: env.j.lsn, LeaderTime: views.LeaderTime(),
				ReadState: func(_ context.Context, _ logentry.LSN) (commitrequest.StateRead, error) {
					env.outerReads.Add(1)
					v, verr := views.View()
					if verr != nil {
						return nil, verr
					}
					return viewRead{v}, nil
				},
				Extensions:          []kvstage.DomainExtension{eventlog.NewDecider()},
				DeletableUpTo:       func() ids.EpochMicros { return ids.EpochMicrosOf(env.clk.WallNow().Time()) },
				MaxStreamCacheBytes: 16 << 20,
			})
			defer coldAdj.StopWaiting()
			env.outerReads.Store(0)
			ans, err := coldAdj.Commit(t.Context(), commitrequest.Request{
				Snapshot:  env.j.lsn,
				DomainOps: []commitrequest.DomainOp{commitrequest.EventExpire{Event: evID, MaxAgeMicros: maxAge}},
			})
			if err != nil || ans.Kind != commitrequest.Committed {
				t.Fatalf("cold multi-partition EventExpire = (%+v, %v)", ans, err)
			}
			coldAdj.Release(ans.Ticket)
			if c := env.shardCount(t, evID); c != 0 {
				t.Fatalf("cold EventExpire left %d events, want 0", c)
			}
			got = uint64(env.outerReads.Load())
			if got == 0 {
				t.Fatal("cold multi-partition EventExpire performed 0 readState calls")
			}
		})
		return got
	}

	t.Run("cold", func(t *testing.T) {
		workmeter.Check(t, "cold multi-partition EventExpire preload rounds", sizes, workmeter.Flat{Slack: 1}, func(n int) uint64 {
			return run(t, false, n)
		})
	})
	t.Run("warm", func(t *testing.T) {
		workmeter.Check(t, "warm multi-partition EventExpire preload rounds", sizes, workmeter.Flat{Slack: 1}, func(n int) uint64 {
			return run(t, true, n)
		})
	})
}

func TestWorkEventScatteredRetireScaling(t *testing.T) {
	const evID ids.ObjectID = 221

	measure := func(t *testing.T, tenants, windows int) uint64 {
		t.Helper()
		var totalScanned uint64
		synctest.Test(t, func(t *testing.T) {
			h := newUpkeepHarness(t, 16<<20)
			h.putEventDesc(t, evID, opt.None[ids.DurationMicros]())
			totalPos := windows * int(scatteredWindow)

			// Place surviving tenants evenly across [0, totalPos) and fill all remaining
			// positions with synthetic StreamAppend entries so uint64(pos) == uint64(seq)-1.
			survPos := make(map[int]keyspace.Tenant, tenants)
			for i := range tenants {
				p := (i * totalPos) / tenants
				survPos[p] = keyspace.ForTenant(testTenantType, fmt.Sprintf("surv-%04d", i))
			}
			var muts []logentry.Mutation
			rawEv, err := logentry.EncodeStreamEvent(logentry.StreamEvent{Payload: logentry.NewEventBytes([]byte("x"))})
			if err != nil {
				t.Fatal(err)
			}
			const chunk = 4096
			for base := 0; base < totalPos; base += chunk {
				n := min(chunk, totalPos-base)
				events := make([][]byte, n)
				for i := range n {
					events[i] = rawEv
				}
				muts = append(muts, logentry.StreamAppend{Stream: evID, Position: logentry.StreamPos(base), Events: events})
				if len(muts) >= 16 {
					h.j.lsn++
					raw, eerr := logentry.EncodeEntry(logentry.Entry{LSN: h.j.lsn, LeaderTime: ids.StampOf(h.clk.WallNow().Time()) + ids.Stamp(h.j.lsn), Mutations: muts})
					if eerr != nil {
						t.Fatal(eerr)
					}
					if eerr := h.m.Apply(h.j.lsn, raw); eerr != nil {
						t.Fatal(eerr)
					}
					muts = muts[:0]
				}
			}
			if len(muts) > 0 {
				h.j.lsn++
				raw, eerr := logentry.EncodeEntry(logentry.Entry{LSN: h.j.lsn, LeaderTime: ids.StampOf(h.clk.WallNow().Time()) + ids.Stamp(h.j.lsn), Mutations: muts})
				if eerr != nil {
					t.Fatal(eerr)
				}
				if eerr := h.m.Apply(h.j.lsn, raw); eerr != nil {
					t.Fatal(eerr)
				}
			}
			var kvMuts []logentry.Mutation
			for p := 0; p < totalPos; p++ {
				tn, isSurv := survPos[p]
				if !isSurv {
					continue
				}
				seq := ids.StreamSeq(p + 1)
				bySeqKey, _ := eventkey.EventBySeqKey(evID, tn, seq)
				bySeqVal := eventkey.EncodeEventBySeqValue(eventkey.EventBySeqValue{Pos: ids.StreamPos(p), Size: 64, Stamp: 1, EmittedAt: 1})
				tsKey, _ := eventkey.EventTenantStatsKey(evID, tn)
				tsVal := eventkey.EncodeEventTenantStats(eventkey.EventTenantStats{Count: 1, Bytes: 64, OldestEmittedAt: 1, OldestSeq: seq, MinLivePos: ids.StreamPos(p)})
				mpKey, _ := eventkey.EventShardMinPosKey(evID, ids.StreamPos(p), tn)
				kvMuts = append(kvMuts,
					logentry.TablePut{Key: bySeqKey, Value: bySeqVal},
					logentry.TablePut{Key: tsKey, Value: tsVal},
					logentry.TablePut{Key: mpKey, Value: nil},
				)
			}
			kvMuts = append(kvMuts,
				logentry.TablePut{Key: eventkey.EventShardStatsKey(evID), Value: eventkey.EncodeEventShardStats(eventkey.EventShardStats{NextSeq: ids.StreamSeq(totalPos + 1), Count: uint64(tenants), Bytes: uint64(tenants * 64)})},
				logentry.TablePut{Key: eventkey.EventDiffPendingKey(evID), Value: eventkey.EncodeEventDiffPending(eventkey.EventDiffPending{})},
			)
			h.j.lsn++
			raw, err := logentry.EncodeEntry(logentry.Entry{LSN: h.j.lsn, LeaderTime: ids.StampOf(h.clk.WallNow().Time()) + ids.Stamp(h.j.lsn), Mutations: kvMuts})
			if err != nil {
				t.Fatal(err)
			}
			if err := h.m.Apply(h.j.lsn, raw); err != nil {
				t.Fatal(err)
			}
			mustAdvance(t, h.clk, time.Second)

			// Run scattered retirement steps across all windows using the cached chunkBits bitset.
			st := h.runner.shards[0]
			h.runner.retirement.begin()
			dpKey := eventkey.EventDiffPendingKey(evID)
			for step := range windows + 4 {
				v, err := h.m.Views().View()
				if err != nil {
					t.Fatal(err)
				}
				dpRaw, found, err := v.Get(dpKey)
				if err != nil {
					_ = v.Close()
					t.Fatal(err)
				}
				if !found {
					_ = v.Close()
					break
				}
				n, err := h.runner.retireScattered(t.Context(), st, v, evID, dpKey, dpRaw, scatteredChunkPositions)
				_ = v.Close()
				if err != nil {
					t.Fatalf("step %d: %v", step, err)
				}
				totalScanned += uint64(n)
			}
			if totalScanned == 0 {
				t.Fatal("scattered retirement scanned 0 keys")
			}
		})
		return totalScanned
	}

	var smallVal, largeVal uint64
	sizes := workmeter.Sizes{Small: 10, Large: 100}
	workmeter.Check(t, "scattered retirement KV keys scanned", sizes, workmeter.Proportional{Factor: 11}, func(tenants int) uint64 {
		windows := 2
		if tenants == sizes.Large {
			windows = 8
		}
		got := measure(t, tenants, windows)
		if tenants == sizes.Small {
			smallVal = got
		} else {
			largeVal = got
		}
		return got
	})
	if largeVal < 5*smallVal {
		t.Fatalf("expected non-vacuous scaling (large=%d >= 5*small=%d)", largeVal, smallVal)
	}
}

func TestWorkEventScatteredRetireDirectSeek(t *testing.T) {
	const (
		evID        ids.ObjectID = 222
		windowStart uint64       = 4096
		chunkCap    uint64       = 100
	)
	sizes := workmeter.Sizes{Small: 100, Large: 1000}
	workmeter.Check(t, "scattered retirement direct seek keys scanned", sizes, workmeter.Flat{Slack: 0}, func(belowLive int) uint64 {
		var scanned uint64
		synctest.Test(t, func(t *testing.T) {
			h := newUpkeepHarness(t, 16<<20)
			h.putEventDesc(t, evID, opt.None[ids.DurationMicros]())
			tn := keyspace.ForTenant(testTenantType, "surv")
			totalPos := windowStart + chunkCap

			rawEv, err := logentry.EncodeStreamEvent(logentry.StreamEvent{Payload: logentry.NewEventBytes([]byte("x"))})
			if err != nil {
				t.Fatal(err)
			}
			events := make([][]byte, totalPos)
			for i := range events {
				events[i] = rawEv
			}
			var muts []logentry.Mutation
			muts = append(muts, logentry.StreamAppend{Stream: evID, Position: 0, Events: events})
			for p := range belowLive {
				seq := ids.StreamSeq(p + 1)
				bySeqKey, _ := eventkey.EventBySeqKey(evID, tn, seq)
				bySeqVal := eventkey.EncodeEventBySeqValue(eventkey.EventBySeqValue{Pos: ids.StreamPos(p), Size: 64, Stamp: 1, EmittedAt: 1})
				muts = append(muts, logentry.TablePut{Key: bySeqKey, Value: bySeqVal})
			}
			// Keep one live event at windowStart so the scan must seek into the chunk.
			liveSeq := ids.StreamSeq(windowStart + 1)
			liveKey, _ := eventkey.EventBySeqKey(evID, tn, liveSeq)
			liveVal := eventkey.EncodeEventBySeqValue(eventkey.EventBySeqValue{Pos: ids.StreamPos(windowStart), Size: 64, Stamp: 1, EmittedAt: 1})
			tsKey, _ := eventkey.EventTenantStatsKey(evID, tn)
			tsVal := eventkey.EncodeEventTenantStats(eventkey.EventTenantStats{Count: uint64(belowLive + 1), Bytes: uint64((belowLive + 1) * 64), OldestEmittedAt: 1, OldestSeq: 1, MinLivePos: 0})
			mpKey, _ := eventkey.EventShardMinPosKey(evID, 0, tn)
			dpKey := eventkey.EventDiffPendingKey(evID)
			dpVal := eventkey.EncodeEventDiffPending(eventkey.EventDiffPending{Cursor: ids.StreamPos(windowStart)})
			muts = append(muts,
				logentry.TablePut{Key: liveKey, Value: liveVal},
				logentry.TablePut{Key: tsKey, Value: tsVal},
				logentry.TablePut{Key: mpKey, Value: nil},
				logentry.TablePut{Key: eventkey.EventShardStatsKey(evID), Value: eventkey.EncodeEventShardStats(eventkey.EventShardStats{NextSeq: ids.StreamSeq(totalPos + 1), Count: uint64(belowLive + 1), Bytes: uint64((belowLive + 1) * 64)})},
				logentry.TablePut{Key: dpKey, Value: dpVal},
			)
			h.j.lsn++
			raw, err := logentry.EncodeEntry(logentry.Entry{LSN: h.j.lsn, LeaderTime: ids.StampOf(h.clk.WallNow().Time()) + ids.Stamp(h.j.lsn), Mutations: muts})
			if err != nil {
				t.Fatal(err)
			}
			if err := h.m.Apply(h.j.lsn, raw); err != nil {
				t.Fatal(err)
			}
			mustAdvance(t, h.clk, time.Second)
			st := h.runner.shards[0]
			h.runner.retirement.begin()
			v, err := h.m.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			n, err := h.runner.retireScattered(t.Context(), st, v, evID, dpKey, dpVal, chunkCap)
			_ = v.Close()
			if err != nil {
				t.Fatalf("retireScattered: %v", err)
			}
			scanned = uint64(n)
			vf, err := h.m.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = vf.Close() }()
			root, ok, err := vf.StreamRoot(evID)
			if err != nil || !ok {
				t.Fatalf("StreamRoot = (%+v, %v, %v)", root, ok, err)
			}
			if root.Deleted.Contains(windowStart) {
				t.Fatalf("live position %d was deleted", windowStart)
			}
			for p := windowStart + 1; p < totalPos; p++ {
				if !root.Deleted.Contains(p) {
					t.Fatalf("dead position %d leaked", p)
				}
			}
			if len(h.j.deletes) != 1 || !h.j.deletes[0].Erase {
				t.Fatalf("direct seek StreamDelete = %+v, want 1 Erase", h.j.deletes)
			}
		})
		return scanned
	})
}
