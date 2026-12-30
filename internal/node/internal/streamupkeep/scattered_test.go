package streamupkeep

import (
	"bytes"
	"context"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

func applyEntry(t *testing.T, m *statemachine.Machine, lsn logentry.LSN, muts []logentry.Mutation) {
	t.Helper()
	stamp := ids.Stamp(0)
	if last, ok := m.LeaderTime().Get(); ok {
		stamp = last.Next()
	}
	raw, err := logentry.EncodeEntry(logentry.Entry{LSN: lsn, LeaderTime: stamp, Mutations: muts})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(lsn, raw); err != nil {
		t.Fatal(err)
	}
}

func appendStreamEvents(t *testing.T, m *statemachine.Machine, lsn *logentry.LSN, sid logentry.StreamID, count int) {
	t.Helper()
	const batch = 2000
	ev, err := logentry.EncodeStreamEvent(logentry.StreamEvent{Payload: logentry.NewEventBytes([]byte("x"))})
	if err != nil {
		t.Fatal(err)
	}
	pos := uint64(0)
	for remaining := count; remaining > 0; {
		n := min(remaining, batch)
		evs := make([][]byte, n)
		for i := range evs {
			evs[i] = ev
		}
		*lsn++
		applyEntry(t, m, *lsn, []logentry.Mutation{logentry.StreamAppend{Stream: sid, Position: logentry.StreamPos(pos), Events: evs}})
		pos += uint64(n)
		remaining -= n
	}
}

func mustPutStreamVisible(t *testing.T, sid ids.ObjectID, tn keyspace.Tenant, seq uint64, pos uint64) []logentry.Mutation {
	t.Helper()
	part, err := streamkey.EncodeStreamTenantPart(tn)
	if err != nil {
		t.Fatal(err)
	}
	key, err := streamkey.StreamBySeqKey(sid, tn, ids.StreamSeq(seq))
	if err != nil {
		t.Fatal(err)
	}
	val := streamkey.EncodeStreamBySeqValue(streamkey.StreamBySeqValue{
		StreamEventRef: streamkey.StreamEventRef{Pos: ids.StreamPos(pos), Size: 1},
	})
	return []logentry.Mutation{
		logentry.TablePut{Key: streamkey.StreamShardMinPosKey(sid, ids.StreamPos(pos), streamkey.StreamOwnerTenant), Value: part},
		logentry.TablePut{Key: key, Value: val},
	}
}

func mustEncodeDescriptor(t *testing.T, d catalog.Descriptor) []byte {
	t.Helper()
	raw, err := catalog.EncodeDescriptor(d)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestUnheldRangesLimitAndDeletedGaps(t *testing.T) {
	const totalGaps = maxRetiredRanges + 5
	held := make([]uint64, 0, totalGaps)
	for i := range totalGaps {
		held = append(held, uint64(2*i+1))
	}
	windowEnd := uint64(2 * totalGaps)

	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() { _ = ex.Close() })
		m := openTestMachine(t, clk, ex)
		var lsn logentry.LSN
		appendStreamEvents(t, m, &lsn, 1, int(windowEnd))
		lsn++
		applyEntry(t, m, lsn, []logentry.Mutation{
			logentry.StreamDelete{Stream: 1, Ranges: []logentry.StreamPosRange{{Start: 0, End: 2}}, Erase: true},
		})
		v, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = v.Close() }()
		sr, ok, err := v.StreamRoot(1)
		if err != nil || !ok {
			t.Fatalf("StreamRoot = (%+v, %t, %v)", sr, ok, err)
		}

		// Positions 0 and 1 are pre-deleted, so remaining unheld even positions are 2, 4, ..., 2*(totalGaps-1).
		cache := newHeldCache(1, false, 0, 0, windowEnd, nil)
		for _, p := range held {
			cache.bits.mark(p)
		}
		ranges, next, hit := unheldRanges(sr, 0, windowEnd, cache, maxRetiredRanges)
		if !hit || len(ranges) != maxRetiredRanges {
			t.Fatalf("first unheldRanges = (len=%d, next=%d, hit=%t), want len=%d hit=true", len(ranges), next, hit, maxRetiredRanges)
		}
		wantNext := uint64(2 * (maxRetiredRanges + 1))
		if next != wantNext {
			t.Fatalf("first nextCursor = %d, want %d", next, wantNext)
		}

		rest, next2, hit2 := unheldRanges(sr, next, windowEnd, cache, maxRetiredRanges)
		if hit2 || next2 != windowEnd || len(rest) != 4 {
			t.Fatalf("second unheldRanges = (len=%d, next=%d, hit=%t), want len=4 next=%d hit=false", len(rest), next2, hit2, windowEnd)
		}

		// Exactly maxRetiredRanges disjoint gaps ending at windowEnd must report hitLimit=false.
		exactEnd := uint64(2 * maxRetiredRanges)
		exactCache := newHeldCache(1, false, 0, 0, exactEnd, nil)
		for i := range maxRetiredRanges {
			exactCache.bits.mark(uint64(2*i + 1))
		}
		var emptyRoot stream.StreamRoot
		exactRanges, exactNext, exactHit := unheldRanges(emptyRoot, 0, exactEnd, exactCache, maxRetiredRanges)
		if exactHit || exactNext != exactEnd || len(exactRanges) != maxRetiredRanges {
			t.Fatalf("exact limit unheldRanges = (len=%d, next=%d, hit=%t), want len=%d next=%d hit=false", len(exactRanges), exactNext, exactHit, maxRetiredRanges, exactEnd)
		}
	})
}

func TestRetireScatteredNonStarvationAcrossWindows(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() { _ = ex.Close() })
		m := openTestMachine(t, clk, ex)

		const sid = ids.ObjectID(1)
		const totalPos = int(scatteredWindow) + 4464 // 70000
		var lsn logentry.LSN
		appendStreamEvents(t, m, &lsn, logentry.StreamID(sid), totalPos)

		dpKey := streamkey.StreamDiffPendingKey(sid)
		lsn++
		muts := mustPutStreamVisible(t, sid, keyspace.ForTenant(1, "a"), 1, 10)
		muts = append(muts, logentry.TablePut{Key: dpKey, Value: streamkey.EncodeDiffPending(streamkey.DiffPending{})})
		applyEntry(t, m, lsn, muts)

		var requests []commitrequest.Request
		leader := &applyingLeader{m: m, lsn: &lsn, requests: &requests}
		r, sh := newTestRunner(t, clk, ex, m, nil)
		sh.Leading = func() (shardcommit.Leader, error) { return leader, nil }
		r.shards[0].shard = sh
		r.retirement.done = map[Work]bool{}
		w := Work{Kind: RetireWork, ID: sid}
		obj := eventObject{id: sid}

		step := func() (streamkey.DiffPending, bool) {
			t.Helper()
			v, err := m.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = v.Close() }()
			raw, found, err := v.Get(dpKey)
			if err != nil || !found {
				t.Fatalf("diff_pending before step = (%t, %v), want present", found, err)
			}
			if _, err := r.retireScattered(t.Context(), r.shards[0], v, obj, dpKey, raw, w, scatteredChunkPositions); err != nil {
				t.Fatal(err)
			}
			v2, err := m.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = v2.Close() }()
			after, found, err := v2.Get(dpKey)
			if err != nil {
				t.Fatal(err)
			}
			if !found {
				return streamkey.DiffPending{}, false
			}
			dp, err := streamkey.DecodeDiffPending(after)
			if err != nil {
				t.Fatal(err)
			}
			return dp, true
		}

		// Step 1 advances Cursor to scatteredWindow without finishing w.
		dp1, ok1 := step()
		if !ok1 || dp1 != (streamkey.DiffPending{Cursor: ids.StreamPos(scatteredWindow), NeedsPass: false}) {
			t.Fatalf("after step 1 diff_pending = (%+v, %t), want ({%d, false}, true)", dp1, ok1, scatteredWindow)
		}
		if r.retirement.Finished(w) {
			t.Fatal("step 1 finished work before reaching end")
		}

		// Simulate a concurrent PURGE setting NeedsPass=true while preserving Cursor.
		lsn++
		applyEntry(t, m, lsn, []logentry.Mutation{
			logentry.TablePut{Key: dpKey, Value: streamkey.EncodeDiffPending(streamkey.NextDiffPending(opt.Some(dp1)))},
		})

		// Step 2 finishes the tail window, sees NeedsPass=true, and restarts at {0, false}.
		dp2, ok2 := step()
		if !ok2 || dp2 != (streamkey.DiffPending{Cursor: 0, NeedsPass: false}) {
			t.Fatalf("after step 2 diff_pending = (%+v, %t), want ({0, false}, true)", dp2, ok2)
		}
		if r.retirement.Finished(w) {
			t.Fatal("step 2 finished work with NeedsPass=true")
		}

		// Step 3 scans [0, scatteredWindow) again with NeedsPass=false.
		dp3, ok3 := step()
		if !ok3 || dp3 != (streamkey.DiffPending{Cursor: ids.StreamPos(scatteredWindow), NeedsPass: false}) {
			t.Fatalf("after step 3 diff_pending = (%+v, %t), want ({%d, false}, true)", dp3, ok3, scatteredWindow)
		}

		// Step 4 completes the follow-up pass and deletes diff_pending.
		dp4, ok4 := step()
		if ok4 {
			t.Fatalf("after step 4 diff_pending = %+v, want deleted", dp4)
		}
		if !r.retirement.Finished(w) {
			t.Fatal("step 4 did not finish work after clearing diff_pending")
		}

		v, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = v.Close() }()
		root, ok, err := v.StreamRoot(logentry.StreamID(sid))
		if err != nil || !ok {
			t.Fatalf("StreamRoot = (%+v, %t, %v)", root, ok, err)
		}
		if root.Deleted.Contains(10) {
			t.Fatal("live position 10 was deleted")
		}
		if !root.Deleted.Contains(9) || !root.Deleted.Contains(11) || !root.Deleted.Contains(uint64(totalPos-1)) {
			t.Fatal("unheld positions were not retired")
		}
		for i, req := range requests {
			for _, mut := range req.Mutations {
				if sd, ok := mut.(logentry.StreamDelete); ok && !sd.Erase {
					t.Errorf("request %d emitted StreamDelete with Erase=false", i)
				}
			}
		}
	})
}

func TestCollectHeldPositionsRandomizedModel(t *testing.T) {
	for _, isQueue := range []bool{false, true} {
		name := "stream"
		if isQueue {
			name = "queue"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk := clock.NewVirtual(clock.Real{})
				ex := background.New(background.Options{Clock: clk, Stepped: true})
				t.Cleanup(func() { _ = ex.Close() })
				m := openTestMachine(t, clk, ex)
				rng := rand.New(rand.NewPCG(1638, 29))

				const sid = ids.ObjectID(3)
				const end = 240
				var lsn logentry.LSN
				appendStreamEvents(t, m, &lsn, logentry.StreamID(sid), end)

				expectedHeld := map[uint64]struct{}{}
				preDeleted := map[uint64]struct{}{}
				var muts []logentry.Mutation
				tenants := []keyspace.Tenant{
					keyspace.ForTenant(1, "t0"),
					keyspace.ForTenant(1, "t1"),
					keyspace.ForTenant(1, "t2"),
				}
				tenantMin := map[string]uint64{}
				dlqMin := map[string]uint64{}
				outMin := map[string]uint64{}
				queueHeldCount := map[string]uint64{}
				queueHeldMin := map[string]uint64{}

				recordMin := func(mp map[string]uint64, k string, p uint64) {
					if cur, ok := mp[k]; !ok || p < cur {
						mp[k] = p
					}
				}
				var seq uint64
				for p := uint64(0); p < end; p++ {
					choice := rng.IntN(6)
					tn := tenants[rng.IntN(len(tenants))]
					tpart, err := streamkey.EncodeStreamTenantPart(tn)
					if err != nil {
						t.Fatal(err)
					}
					tkey := string(tpart)
					switch choice {
					case 0: // visible stream event or queue unsettled event
						seq++
						expectedHeld[p] = struct{}{}
						recordMin(tenantMin, tkey, p)
						if isQueue {
							k, err := consumerkey.ConsumerUnsettledKey(sid, tn, consumerkey.BandInStream, ids.StreamSeq(seq))
							if err != nil {
								t.Fatal(err)
							}
							muts = append(muts, logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{Pos: ids.StreamPos(p)})})
						} else {
							k, err := streamkey.StreamBySeqKey(sid, tn, ids.StreamSeq(seq))
							if err != nil {
								t.Fatal(err)
							}
							muts = append(muts, logentry.TablePut{Key: k, Value: streamkey.EncodeStreamBySeqValue(streamkey.StreamBySeqValue{StreamEventRef: streamkey.StreamEventRef{Pos: ids.StreamPos(p), Size: 1}})})
						}
					case 1: // scheduled event
						seq++
						expectedHeld[p] = struct{}{}
						recordMin(tenantMin, tkey, p)
						var eid [16]byte
						eid[15] = byte(p)
						eid[14] = byte(p >> 8)
						k, err := streamkey.StreamSchedByIDKey(sid, tn, eid)
						if err != nil {
							t.Fatal(err)
						}
						muts = append(muts,
							logentry.TablePut{Key: k, Value: streamkey.EncodeStreamScheduled(streamkey.StreamScheduled{StreamEventRef: streamkey.StreamEventRef{Pos: ids.StreamPos(p), Size: 1}, Seq: ids.StreamSeq(seq)})},
							logentry.TablePut{Key: streamkey.StreamShardSchedKey(sid, ids.EpochMicros(1000+p), ids.StreamSeq(seq)), Value: tpart},
						)
					case 2: // HeldByDLQ
						seq++
						expectedHeld[p] = struct{}{}
						cid := ids.ObjectID(100)
						if isQueue {
							cid = sid
							queueHeldCount[tkey]++
							recordMin(queueHeldMin, tkey, p)
						}
						recordMin(dlqMin, tkey, p)
						k, err := consumerkey.ConsumerHeldPosKey(cid, tn, consumerkey.HeldByDLQ, ids.StreamPos(p))
						if err != nil {
							t.Fatal(err)
						}
						muts = append(muts, logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerHeldCount(1)})
					case 3: // HeldByOutOfStream (Stream only; Queues hold DLQ only)
						seq++
						expectedHeld[p] = struct{}{}
						if isQueue {
							queueHeldCount[tkey]++
							recordMin(queueHeldMin, tkey, p)
							recordMin(dlqMin, tkey, p)
							k, err := consumerkey.ConsumerHeldPosKey(sid, tn, consumerkey.HeldByDLQ, ids.StreamPos(p))
							if err != nil {
								t.Fatal(err)
							}
							muts = append(muts, logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerHeldCount(1)})
						} else {
							recordMin(outMin, tkey, p)
							k, err := consumerkey.ConsumerHeldPosKey(101, tn, consumerkey.HeldByOutOfStream, ids.StreamPos(p))
							if err != nil {
								t.Fatal(err)
							}
							muts = append(muts, logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerHeldCount(1)})
						}
					case 4: // pre-deleted
						preDeleted[p] = struct{}{}
						muts = append(muts, logentry.StreamDelete{Stream: logentry.StreamID(sid), Ranges: []logentry.StreamPosRange{{Start: logentry.StreamPos(p), End: logentry.StreamPos(p + 1)}}, Erase: true})
					case 5: // unheld dead hole
					}
				}
				muts = append(muts, logentry.TablePut{
					Key:   streamkey.StreamShardStatsKey(sid),
					Value: streamkey.EncodeStreamShardStats(streamkey.StreamShardStats{NextSeq: ids.StreamSeq(seq + 1)}),
				})
				for _, tn := range tenants {
					part, err := streamkey.EncodeStreamTenantPart(tn)
					if err != nil {
						t.Fatal(err)
					}
					if mp, ok := tenantMin[string(part)]; ok {
						muts = append(muts, logentry.TablePut{Key: streamkey.StreamShardMinPosKey(sid, ids.StreamPos(mp), streamkey.StreamOwnerTenant), Value: part})
					}
					if isQueue {
						if cnt := queueHeldCount[string(part)]; cnt > 0 {
							statsKey, err := consumerkey.ConsumerTenantStatsKey(sid, tn)
							if err != nil {
								t.Fatal(err)
							}
							muts = append(muts,
								logentry.TablePut{Key: statsKey, Value: consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{HeldCount: cnt, MinHeldPos: ids.StreamPos(queueHeldMin[string(part)])})},
								logentry.TablePut{Key: streamkey.StreamShardMinPosKey(sid, ids.StreamPos(queueHeldMin[string(part)]), streamkey.StreamOwnerConsumer(sid)), Value: part},
							)
						}
					} else {
						if mp, ok := dlqMin[string(part)]; ok {
							muts = append(muts, logentry.TablePut{Key: streamkey.StreamShardMinPosKey(sid, ids.StreamPos(mp), streamkey.StreamOwnerConsumer(100)), Value: part})
						}
						if mp, ok := outMin[string(part)]; ok {
							muts = append(muts, logentry.TablePut{Key: streamkey.StreamShardMinPosKey(sid, ids.StreamPos(mp), streamkey.StreamOwnerConsumer(101)), Value: part})
						}
					}
				}
				lsn++
				applyEntry(t, m, lsn, muts)

				v, err := m.Views().View()
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = v.Close() }()
				sr, ok, err := v.StreamRoot(logentry.StreamID(sid))
				if err != nil || !ok {
					t.Fatalf("StreamRoot = (%+v, %t, %v)", sr, ok, err)
				}

				gotRetired := map[uint64]struct{}{}
				consumers := []ids.ObjectID{100, 101}
				if isQueue {
					consumers = []ids.ObjectID{sid}
				}
				var prevResume *seqResumeMap
				for ws := uint64(0); ws < end; ws += 53 {
					we := min(end, ws+53)
					cache := newHeldCache(sid, isQueue, 0, ws, we, prevResume)
					for !cache.isDone() {
						if _, err := scanHeldStep(v, cache, consumers, scatteredScanBudget); err != nil {
							t.Fatal(err)
						}
					}
					prevResume = cache.doneResume()
					ranges, next, hit := unheldRanges(sr, ws, we, cache, maxRetiredRanges)
					if hit || next != we {
						t.Fatalf("window [%d, %d): next=%d hit=%t", ws, we, next, hit)
					}
					for _, rg := range ranges {
						for p := uint64(rg.Start); p < uint64(rg.End); p++ {
							gotRetired[p] = struct{}{}
						}
					}
				}
				wantRetired := map[uint64]struct{}{}
				for p := uint64(0); p < end; p++ {
					if _, h := expectedHeld[p]; h {
						continue
					}
					if _, d := preDeleted[p]; d {
						continue
					}
					wantRetired[p] = struct{}{}
				}
				if !maps.Equal(gotRetired, wantRetired) {
					t.Fatalf("retired positions mismatch:\n got=%v\nwant=%v", slices.Sorted(maps.Keys(gotRetired)), slices.Sorted(maps.Keys(wantRetired)))
				}
				for p := range expectedHeld {
					if _, bad := gotRetired[p]; bad {
						t.Fatalf("held position %d was retired", p)
					}
				}
			})
		})
	}
}

type applyingLeader struct {
	m        *statemachine.Machine
	lsn      *logentry.LSN
	requests *[]commitrequest.Request
	onCommit func()
}

func (l *applyingLeader) Commit(_ context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	if l.onCommit != nil {
		l.onCommit()
	}
	*l.requests = append(*l.requests, req)
	*l.lsn++
	stamp := ids.Stamp(0)
	if last, ok := l.m.LeaderTime().Get(); ok {
		stamp = last.Next()
	}
	raw, err := logentry.EncodeEntry(logentry.Entry{LSN: *l.lsn, LeaderTime: stamp, Mutations: req.Mutations})
	if err != nil {
		return commitrequest.Answer{}, err
	}
	if err := l.m.Apply(*l.lsn, raw); err != nil {
		return commitrequest.Answer{}, err
	}
	return commitrequest.Answer{Kind: commitrequest.Committed, LSN: *l.lsn, Ticket: logentry.NewTicket(1, *l.lsn)}, nil
}

func (l *applyingLeader) Release(logentry.Ticket) {}

func (l *applyingLeader) LeaderTime() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) }

func TestRetireScatteredReusesHeldCacheAndInvalidates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() { _ = ex.Close() })
		m := openTestMachine(t, clk, ex)

		const sid = ids.ObjectID(9)
		initialEnd := int(2*scatteredWindow) + 100
		var lsn logentry.LSN
		appendStreamEvents(t, m, &lsn, logentry.StreamID(sid), initialEnd)

		dpKey := streamkey.StreamDiffPendingKey(sid)
		livePos := scatteredWindow + 10
		deadPos := scatteredWindow + 11
		liveAtStart := uint64(10)
		lsn++
		muts := mustPutStreamVisible(t, sid, keyspace.ForTenant(1, "a"), 1, liveAtStart)
		seq2, err := streamkey.StreamBySeqKey(sid, keyspace.ForTenant(1, "a"), 2)
		if err != nil {
			t.Fatal(err)
		}
		muts = append(muts,
			logentry.TablePut{Key: seq2, Value: streamkey.EncodeStreamBySeqValue(streamkey.StreamBySeqValue{StreamEventRef: streamkey.StreamEventRef{Pos: ids.StreamPos(livePos), Size: 1}})},
			logentry.TablePut{Key: dpKey, Value: streamkey.EncodeDiffPending(streamkey.DiffPending{})},
		)
		applyEntry(t, m, lsn, muts)

		var requests []commitrequest.Request
		leader := &applyingLeader{m: m, lsn: &lsn, requests: &requests}
		r, sh := newTestRunner(t, clk, ex, m, nil)
		sh.Leading = func() (shardcommit.Leader, error) { return leader, nil }
		r.shards[0].shard = sh
		r.retirement.done = map[Work]bool{}
		st := r.shards[0]
		w := Work{Kind: RetireWork, ID: sid}
		obj := eventObject{id: sid}

		runStep := func() (streamkey.DiffPending, int) {
			t.Helper()
			v, err := m.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = v.Close() }()
			raw, found, err := v.Get(dpKey)
			if err != nil || !found {
				t.Fatalf("diff_pending missing: found=%t err=%v", found, err)
			}
			scanned, err := r.retireScattered(t.Context(), st, v, obj, dpKey, raw, w, scatteredChunkPositions)
			if err != nil {
				t.Fatal(err)
			}
			v2, err := m.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = v2.Close() }()
			after, found, err := v2.Get(dpKey)
			if err != nil {
				t.Fatal(err)
			}
			if !found {
				return streamkey.DiffPending{}, scanned
			}
			dp, err := streamkey.DecodeDiffPending(after)
			if err != nil {
				t.Fatal(err)
			}
			return dp, scanned
		}

		// A stale donePhase cache at windowStart == 0 must not be reused.
		staleDone0 := newHeldCache(sid, false, st.resetGen.Load(), 0, uint64(initialEnd), nil)
		staleDone0.state = donePhase{}
		st.held.Store(staleDone0)
		// A partial non-done cache at windowStart == 0 must be reused.
		partial0 := newHeldCache(sid, false, st.resetGen.Load(), 0, uint64(initialEnd), nil)
		partial0.bits.mark(liveAtStart)
		partial0.state = nextSeqPhase{}

		dp0, _ := runStep()
		if dp0.Cursor != ids.StreamPos(scatteredWindow) {
			t.Fatalf("step 1 cursor = %d, want %d", dp0.Cursor, scatteredWindow)
		}
		vCheck0, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		rootCheck0, ok, err := vCheck0.StreamRoot(logentry.StreamID(sid))
		if cerr := vCheck0.Close(); cerr != nil {
			t.Fatal(cerr)
		}
		if err != nil || !ok {
			t.Fatalf("StreamRoot after stale done at 0 = (%+v, %t, %v)", rootCheck0, ok, err)
		}
		if rootCheck0.Deleted.Contains(liveAtStart) {
			t.Fatalf("live position %d was deleted by reusing stale donePhase cache at cursor 0", liveAtStart)
		}

		// Step 1 populated st.held for cursor == scatteredWindow > 0.
		cached := st.held.Load()
		if cached == nil || cached.bits.end != uint64(initialEnd) || cached.cursor != scatteredWindow {
			t.Fatalf("unexpected cache after step 1: %+v", cached)
		}

		// OCC abort while st.held is populated must clear st.held.
		abortLeader := &stubLeader{answers: []commitrequest.Answer{{Kind: commitrequest.Aborted, Reason: commitrequest.Conflict}}}
		st.shard.Leading = func() (shardcommit.Leader, error) { return abortLeader, nil }
		_, abortScanned := runStep()
		if abortScanned != 0 {
			t.Fatalf("mid-chunk done cache was not reused before OCC abort (scanned=%d, want 0)", abortScanned)
		}
		if st.held.Load() != nil {
			t.Fatal("st.held was not cleared after OCC abort with populated cache")
		}

		// Seed a stale mid-pass cache whose bitset disagrees with the real DB
		// (omitting livePos and falsely marking deadPos). ResetShard must
		// discard it so the next step preserves livePos and retires deadPos.
		st.shard.Leading = func() (shardcommit.Leader, error) { return leader, nil }
		stale := newHeldCache(sid, false, st.resetGen.Load(), scatteredWindow, uint64(initialEnd), nil)
		stale.state = donePhase{}
		stale.bits.mark(deadPos)
		st.held.Store(stale)
		r.ResetShard(sh.ID)

		dp2, _ := runStep()
		if dp2.Cursor != ids.StreamPos(2*scatteredWindow) {
			t.Fatalf("step 2 cursor = %d, want %d", dp2.Cursor, 2*scatteredWindow)
		}
		afterReset := st.held.Load()
		if afterReset == nil || afterReset == stale {
			t.Fatal("step 2 reused stale heldCache after ResetShard")
		}
		vCheck, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		rootCheck, ok, err := vCheck.StreamRoot(logentry.StreamID(sid))
		if cerr := vCheck.Close(); cerr != nil {
			t.Fatal(cerr)
		}
		if err != nil || !ok {
			t.Fatalf("StreamRoot after ResetShard = (%+v, %t, %v)", rootCheck, ok, err)
		}
		if rootCheck.Deleted.Contains(livePos) {
			t.Fatalf("live position %d was deleted using stale mid-pass cache after ResetShard", livePos)
		}
		if !rootCheck.Deleted.Contains(deadPos) {
			t.Fatalf("unheld position %d was not retired after ResetShard", deadPos)
		}

		// Appending past chunkEnd clamps step 3 to chunkEnd and drops the old donePhase cache.
		ev, err := logentry.EncodeStreamEvent(logentry.StreamEvent{Payload: logentry.NewEventBytes([]byte("x"))})
		if err != nil {
			t.Fatal(err)
		}
		lsn++
		applyEntry(t, m, lsn, []logentry.Mutation{
			logentry.StreamAppend{Stream: logentry.StreamID(sid), Position: logentry.StreamPos(initialEnd), Events: [][]byte{ev}},
		})
		dp3, _ := runStep()
		if dp3.Cursor != ids.StreamPos(initialEnd) {
			t.Fatalf("step 3 cursor = %d, want clamped chunkEnd %d", dp3.Cursor, initialEnd)
		}
		if after3 := st.held.Load(); after3 != nil && (after3 == afterReset || after3.isDone() || after3.bits.start != uint64(initialEnd)) {
			t.Fatalf("step 3 retained stale cache upon reaching chunkEnd: %+v", after3)
		}

		// ResetShard firing in-flight during Commit must prevent Committed from
		// re-storing the pre-reset cache into st.held.
		lsn++
		applyEntry(t, m, lsn, []logentry.Mutation{
			logentry.TablePut{Key: dpKey, Value: streamkey.EncodeDiffPending(streamkey.DiffPending{Cursor: ids.StreamPos(scatteredWindow)})},
		})
		inFlightCache := newHeldCache(sid, false, st.resetGen.Load(), scatteredWindow, uint64(initialEnd), nil)
		inFlightCache.state = donePhase{}
		inFlightCache.bits.mark(livePos)
		st.held.Store(inFlightCache)
		leader.onCommit = func() { r.ResetShard(sh.ID) }
		dpInFlight, _ := runStep()
		leader.onCommit = nil
		if dpInFlight.Cursor != ids.StreamPos(2*scatteredWindow) {
			t.Fatalf("in-flight reset step cursor = %d, want %d", dpInFlight.Cursor, 2*scatteredWindow)
		}
		if st.held.Load() != nil {
			t.Fatal("in-flight ResetShard allowed Committed to re-store pre-reset heldCache")
		}

		// Verify a partial non-done cache at windowStart == 0 IS reused (instead of restarting from minPosPhase).
		lsn++
		applyEntry(t, m, lsn, []logentry.Mutation{
			logentry.TablePut{Key: dpKey, Value: streamkey.EncodeDiffPending(streamkey.DiffPending{Cursor: 0})},
		})
		partial0.resetGen = st.resetGen.Load()
		partial0.state = streamLivePhase{nextSeqBound: 3}
		st.held.Store(partial0)
		dpPartial, partialScanned := runStep()
		if dpPartial.Cursor != ids.StreamPos(scatteredWindow) {
			t.Fatalf("partial reuse cursor = %d, want %d", dpPartial.Cursor, scatteredWindow)
		}
		// If partial0 had been discarded, minPosPhase + nextSeqPhase would have scanned 2 extra keys before streamLivePhase.
		if partialScanned != 3 {
			t.Fatalf("partial cache at cursor 0 was not reused: scanned %d keys, want 3 (tenant + 2 StreamBySeq)", partialScanned)
		}
	})
}

func TestRetireScatteredCapsChunkWidth(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() { _ = ex.Close() })
		m := openTestMachine(t, clk, ex)

		const sid = ids.ObjectID(20)
		const totalEnd = 500
		const chunkCap = uint64(128)
		var lsn logentry.LSN
		appendStreamEvents(t, m, &lsn, logentry.StreamID(sid), totalEnd)

		dpKey := streamkey.StreamDiffPendingKey(sid)
		lsn++
		muts := mustPutStreamVisible(t, sid, keyspace.ForTenant(1, "cap"), 1, 10)
		muts = append(muts,
			logentry.TablePut{Key: streamkey.StreamShardStatsKey(sid), Value: streamkey.EncodeStreamShardStats(streamkey.StreamShardStats{NextSeq: 2})},
			logentry.TablePut{Key: dpKey, Value: streamkey.EncodeDiffPending(streamkey.DiffPending{})},
		)
		applyEntry(t, m, lsn, muts)

		var requests []commitrequest.Request
		leader := &applyingLeader{m: m, lsn: &lsn, requests: &requests}
		r, sh := newTestRunner(t, clk, ex, m, nil)
		sh.Leading = func() (shardcommit.Leader, error) { return leader, nil }
		st := r.shards[0]
		st.shard = sh
		r.retirement.done = map[Work]bool{}

		v, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		raw, found, err := v.Get(dpKey)
		if err != nil || !found {
			_ = v.Close()
			t.Fatalf("diff_pending missing: %t %v", found, err)
		}
		if _, err := r.retireScattered(t.Context(), st, v, eventObject{id: sid}, dpKey, raw, Work{Kind: RetireWork, ID: sid}, chunkCap); err != nil {
			_ = v.Close()
			t.Fatal(err)
		}
		if err := v.Close(); err != nil {
			t.Fatal(err)
		}

		// Commit must stop at chunkCap (128), and the carried cache must size its next chunk to [128, 256).
		v2, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		after, found, err := v2.Get(dpKey)
		if cerr := v2.Close(); cerr != nil {
			t.Fatal(cerr)
		}
		if err != nil || !found {
			t.Fatalf("diff_pending after capped step = (%t, %v), want present", found, err)
		}
		dp, err := streamkey.DecodeDiffPending(after)
		if err != nil || dp.Cursor != ids.StreamPos(chunkCap) {
			t.Fatalf("diff_pending cursor after capped step = (%+v, %v), want %d", dp, err, chunkCap)
		}
		nextCache := st.held.Load()
		if nextCache == nil || nextCache.bits.start != chunkCap || nextCache.bits.end != 2*chunkCap {
			t.Fatalf("next chunk cache = %+v, want [%d, %d)", nextCache, chunkCap, 2*chunkCap)
		}
		if got := len(newChunkBits(0, scatteredChunkPositions).words) * 8; got != 512*1024 {
			t.Fatalf("scatteredChunkPositions bitset bytes = %d, want %d", got, 512*1024)
		}
	})
}

func TestRetireScatteredTenantStatsSkip(t *testing.T) {
	for _, tc := range []struct {
		name  string
		stats consumerkey.ConsumerTenantStats
	}{
		{"zero_held_count", consumerkey.ConsumerTenantStats{HeldCount: 0, MinHeldPos: 0}},
		{"min_held_at_chunk_end", consumerkey.ConsumerTenantStats{HeldCount: 1, MinHeldPos: 20}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk := clock.NewVirtual(clock.Real{})
				ex := background.New(background.Options{Clock: clk, Stepped: true})
				t.Cleanup(func() { _ = ex.Close() })
				m := openTestMachine(t, clk, ex)

				const sid = ids.ObjectID(21)
				const cid = ids.ObjectID(200)
				const end = 20
				const sentinelPos = uint64(5)
				tn := keyspace.ForTenant(1, "skip")
				part, err := streamkey.EncodeStreamTenantPart(tn)
				if err != nil {
					t.Fatal(err)
				}
				var lsn logentry.LSN
				appendStreamEvents(t, m, &lsn, logentry.StreamID(sid), end)

				statsKey, err := consumerkey.ConsumerTenantStatsKey(cid, tn)
				if err != nil {
					t.Fatal(err)
				}
				// Plant a sentinel HeldByDLQ key below chunkEnd while stats report
				// no holds in [0, chunkEnd) so removing either guard fails this test.
				dlqKey, err := consumerkey.ConsumerHeldPosKey(cid, tn, consumerkey.HeldByDLQ, ids.StreamPos(sentinelPos))
				if err != nil {
					t.Fatal(err)
				}
				dpKey := streamkey.StreamDiffPendingKey(sid)
				lsn++
				applyEntry(t, m, lsn, []logentry.Mutation{
					logentry.TablePut{Key: streamkey.StreamShardMinPosKey(sid, 0, streamkey.StreamOwnerConsumer(cid)), Value: part},
					logentry.TablePut{Key: statsKey, Value: consumerkey.EncodeConsumerTenantStats(tc.stats)},
					logentry.TablePut{Key: dlqKey, Value: consumerkey.EncodeConsumerHeldCount(1)},
					logentry.TablePut{Key: dpKey, Value: streamkey.EncodeDiffPending(streamkey.DiffPending{})},
				})

				var requests []commitrequest.Request
				leader := &applyingLeader{m: m, lsn: &lsn, requests: &requests}
				r, sh := newTestRunner(t, clk, ex, m, nil)
				sh.Leading = func() (shardcommit.Leader, error) { return leader, nil }
				r.shards[0].shard = sh
				r.retirement.done = map[Work]bool{}

				v, err := m.Views().View()
				if err != nil {
					t.Fatal(err)
				}
				raw, found, err := v.Get(dpKey)
				if err != nil || !found {
					_ = v.Close()
					t.Fatalf("diff_pending missing: %t %v", found, err)
				}
				obj := eventObject{id: sid, consumers: []ids.ObjectID{cid}}
				if _, err := r.retireScattered(t.Context(), r.shards[0], v, obj, dpKey, raw, Work{Kind: RetireWork, ID: sid}, scatteredChunkPositions); err != nil {
					_ = v.Close()
					t.Fatal(err)
				}
				if err := v.Close(); err != nil {
					t.Fatal(err)
				}

				v2, err := m.Views().View()
				if err != nil {
					t.Fatal(err)
				}
				root, ok, err := v2.StreamRoot(logentry.StreamID(sid))
				if cerr := v2.Close(); cerr != nil {
					t.Fatal(cerr)
				}
				if err != nil || !ok {
					t.Fatalf("StreamRoot = (%+v, %t, %v)", root, ok, err)
				}
				if !root.Deleted.Contains(sentinelPos) {
					t.Fatalf("tenant stats skip guard (%s) did not skip HeldByDLQ scan at pos %d", tc.name, sentinelPos)
				}
			})
		})
	}
}

func TestRetireScatteredBoundsScanMemoryAndStaysLinear(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() { _ = ex.Close() })
		m := openTestMachine(t, clk, ex)

		const sid = ids.ObjectID(12)
		const totalPos = int(3 * scatteredWindow)
		const heldCount = 65536 + 4000
		tn := keyspace.ForTenant(1, "bulk")
		var lsn logentry.LSN
		appendStreamEvents(t, m, &lsn, logentry.StreamID(sid), totalPos)

		part, err := streamkey.EncodeStreamTenantPart(tn)
		if err != nil {
			t.Fatal(err)
		}
		const putBatch = 4000
		for i := 0; i < heldCount; i += putBatch {
			end := min(heldCount, i+putBatch)
			muts := make([]logentry.Mutation, 0, end-i+3)
			for j := i; j < end; j++ {
				pos := uint64(j * 2) // spread across [0, ~139k)
				k, err := streamkey.StreamBySeqKey(sid, tn, ids.StreamSeq(j+1))
				if err != nil {
					t.Fatal(err)
				}
				val := streamkey.EncodeStreamBySeqValue(streamkey.StreamBySeqValue{
					StreamEventRef: streamkey.StreamEventRef{Pos: ids.StreamPos(pos), Size: 1},
				})
				muts = append(muts, logentry.TablePut{Key: k, Value: val})
			}
			if i == 0 {
				muts = append(muts,
					logentry.TablePut{Key: streamkey.StreamShardMinPosKey(sid, 0, streamkey.StreamOwnerTenant), Value: part},
					logentry.TablePut{Key: streamkey.StreamShardStatsKey(sid), Value: streamkey.EncodeStreamShardStats(streamkey.StreamShardStats{NextSeq: ids.StreamSeq(heldCount + 1)})},
					logentry.TablePut{Key: streamkey.StreamDiffPendingKey(sid), Value: streamkey.EncodeDiffPending(streamkey.DiffPending{})},
				)
			}
			lsn++
			applyEntry(t, m, lsn, muts)
		}

		var requests []commitrequest.Request
		leader := &applyingLeader{m: m, lsn: &lsn, requests: &requests}
		r, sh := newTestRunner(t, clk, ex, m, nil)
		sh.Leading = func() (shardcommit.Leader, error) { return leader, nil }
		st := r.shards[0]
		st.shard = sh
		r.retirement.done = map[Work]bool{}
		dpKey := streamkey.StreamDiffPendingKey(sid)
		w := Work{Kind: RetireWork, ID: sid}
		obj := eventObject{id: sid}

		const wantMaxRetained = 512 * 1024
		const wantMaxScan = 65536
		var stepScans []int
		var maxRetained int
		var scanCache *heldCache
		for stepNum := 1; stepNum <= 120; stepNum++ {
			v, err := m.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			raw, found, err := v.Get(dpKey)
			if err != nil {
				_ = v.Close()
				t.Fatal(err)
			}
			if !found {
				_ = v.Close()
				break
			}
			scanned, err := r.retireScattered(t.Context(), st, v, obj, dpKey, raw, w, scatteredChunkPositions)
			if err != nil {
				_ = v.Close()
				t.Fatal(err)
			}
			if err := v.Close(); err != nil {
				t.Fatal(err)
			}
			if scanned > wantMaxScan {
				t.Fatalf("step %d scanned %d keys > %d", stepNum, scanned, wantMaxScan)
			}
			c := st.held.Load()
			if c != nil {
				retained := len(c.bits.words) * 8
				maxRetained = max(maxRetained, retained)
				if retained > wantMaxRetained {
					t.Fatalf("step %d retained %d bytes > %d", stepNum, retained, wantMaxRetained)
				}
				if scanCache == nil {
					scanCache = c
				} else if c != scanCache {
					t.Fatalf("step %d replaced heldCache mid-chunk (rescanned instead of reusing)", stepNum)
				}
				if stepNum <= 2 {
					stepScans = append(stepScans, scanned)
				}
			}
		}
		if len(stepScans) < 2 {
			t.Fatalf("expected multi-step scan exceeding budget %d, got stepScans=%v", wantMaxScan, stepScans)
		}
		if maxRetained == 0 || maxRetained > wantMaxRetained {
			t.Fatalf("maxRetained = %d bytes, want in (0, %d]", maxRetained, wantMaxRetained)
		}
		if !r.retirement.Finished(w) {
			t.Fatal("scattered retirement did not finish all windows")
		}
		totalScanned := 0
		for _, n := range stepScans {
			totalScanned += n
		}
		if totalScanned > heldCount+16 {
			t.Fatalf("totalScanned = %d, want <= %d (no rescan per window)", totalScanned, heldCount+16)
		}
		vDone, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		rootDone, ok, err := vDone.StreamRoot(logentry.StreamID(sid))
		if cerr := vDone.Close(); cerr != nil {
			t.Fatal(cerr)
		}
		if err != nil || !ok {
			t.Fatalf("StreamRoot after finish = (%+v, %t, %v)", rootDone, ok, err)
		}
		if rootDone.Deleted.Contains(0) || rootDone.Deleted.Contains(2) || rootDone.Deleted.Contains(uint64(2*(heldCount-1))) {
			t.Fatal("held positions were deleted during multi-window retirement")
		}
		if !rootDone.Deleted.Contains(1) || !rootDone.Deleted.Contains(3) || !rootDone.Deleted.Contains(uint64(totalPos-1)) {
			t.Fatal("unheld positions were not retired during multi-window retirement")
		}
	})
}

func TestRetireScatteredMultiChunkScanBound(t *testing.T) {
	for _, tc := range []struct {
		name     string
		isQueue  bool
		withDLQ  bool
		maxTotal int
		firstMax int
	}{
		{"stream_linear", false, false, 4150, 420},
		{"queue_no_holds_linear", true, false, 4150, 420},
		{"queue_with_dlq_breaks_early", true, true, 25000, 420},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk := clock.NewVirtual(clock.Real{})
				ex := background.New(background.Options{Clock: clk, Stepped: true})
				t.Cleanup(func() { _ = ex.Close() })
				m := openTestMachine(t, clk, ex)

				const sid = ids.ObjectID(25)
				const chunks = 10
				const chunkCap = uint64(1000)
				const perChunk = 400
				const liveCount = chunks * perChunk
				const totalEnd = int(uint64(chunks) * chunkCap)
				tn := keyspace.ForTenant(1, "multi")
				part, err := streamkey.EncodeStreamTenantPart(tn)
				if err != nil {
					t.Fatal(err)
				}
				var lsn logentry.LSN
				appendStreamEvents(t, m, &lsn, logentry.StreamID(sid), totalEnd)

				liveSet := make(map[uint64]struct{}, liveCount+1)
				muts := make([]logentry.Mutation, 0, liveCount+6)
				for i := range liveCount {
					chunk := uint64(i / perChunk)
					off := uint64(i % perChunk)
					pos := chunk*chunkCap + off*2
					seq := ids.StreamSeq(i + 1)
					liveSet[pos] = struct{}{}
					if tc.isQueue {
						k, err := consumerkey.ConsumerUnsettledKey(sid, tn, consumerkey.BandInStream, seq)
						if err != nil {
							t.Fatal(err)
						}
						muts = append(muts, logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{Pos: ids.StreamPos(pos)})})
					} else {
						k, err := streamkey.StreamBySeqKey(sid, tn, seq)
						if err != nil {
							t.Fatal(err)
						}
						muts = append(muts, logentry.TablePut{Key: k, Value: streamkey.EncodeStreamBySeqValue(streamkey.StreamBySeqValue{StreamEventRef: streamkey.StreamEventRef{Pos: ids.StreamPos(pos), Size: 1}})})
					}
				}
				nextSeq := ids.StreamSeq(liveCount + 1)
				if tc.withDLQ {
					const dlqPos = uint64(9500)
					liveSet[dlqPos] = struct{}{}
					nextSeq++
					statsKey, err := consumerkey.ConsumerTenantStatsKey(sid, tn)
					if err != nil {
						t.Fatal(err)
					}
					dlqKey, err := consumerkey.ConsumerHeldPosKey(sid, tn, consumerkey.HeldByDLQ, ids.StreamPos(dlqPos))
					if err != nil {
						t.Fatal(err)
					}
					muts = append(muts,
						logentry.TablePut{Key: statsKey, Value: consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{HeldCount: 1, MinHeldPos: ids.StreamPos(dlqPos)})},
						logentry.TablePut{Key: dlqKey, Value: consumerkey.EncodeConsumerHeldCount(1)},
					)
				}
				dpKey := streamkey.StreamDiffPendingKey(sid)
				muts = append(muts,
					logentry.TablePut{Key: streamkey.StreamShardMinPosKey(sid, 0, streamkey.StreamOwnerTenant), Value: part},
					logentry.TablePut{Key: streamkey.StreamShardStatsKey(sid), Value: streamkey.EncodeStreamShardStats(streamkey.StreamShardStats{NextSeq: nextSeq})},
					logentry.TablePut{Key: dpKey, Value: streamkey.EncodeDiffPending(streamkey.DiffPending{})},
				)
				lsn++
				applyEntry(t, m, lsn, muts)

				var requests []commitrequest.Request
				leader := &applyingLeader{m: m, lsn: &lsn, requests: &requests}
				r, sh := newTestRunner(t, clk, ex, m, nil)
				sh.Leading = func() (shardcommit.Leader, error) { return leader, nil }
				st := r.shards[0]
				st.shard = sh
				r.retirement.done = map[Work]bool{}
				w := Work{Kind: RetireWork, ID: sid}
				obj := eventObject{id: sid, isQueue: tc.isQueue}
				if tc.isQueue {
					obj.consumers = []ids.ObjectID{sid}
				}

				totalScanned := 0
				firstScan := 0
				for stepNum := 1; stepNum <= 20; stepNum++ {
					v, err := m.Views().View()
					if err != nil {
						t.Fatal(err)
					}
					raw, found, err := v.Get(dpKey)
					if err != nil {
						_ = v.Close()
						t.Fatal(err)
					}
					if !found {
						_ = v.Close()
						break
					}
					n, err := r.retireScattered(t.Context(), st, v, obj, dpKey, raw, w, chunkCap)
					if err != nil {
						_ = v.Close()
						t.Fatal(err)
					}
					if err := v.Close(); err != nil {
						t.Fatal(err)
					}
					if stepNum == 1 {
						firstScan = n
					}
					totalScanned += n
				}
				if !r.retirement.Finished(w) {
					t.Fatal("multi-chunk retirement did not finish")
				}
				if firstScan > tc.firstMax {
					t.Fatalf("chunk 0 scanned %d keys > %d (did not break at pos >= chunkEnd)", firstScan, tc.firstMax)
				}
				if totalScanned > tc.maxTotal {
					t.Fatalf("totalScanned = %d > %d across %d chunks", totalScanned, tc.maxTotal, chunks)
				}

				vDone, err := m.Views().View()
				if err != nil {
					t.Fatal(err)
				}
				rootDone, ok, err := vDone.StreamRoot(logentry.StreamID(sid))
				if cerr := vDone.Close(); cerr != nil {
					t.Fatal(cerr)
				}
				if err != nil || !ok {
					t.Fatalf("StreamRoot = (%+v, %t, %v)", rootDone, ok, err)
				}
				for p := range liveSet {
					if rootDone.Deleted.Contains(p) {
						t.Fatalf("live position %d was deleted", p)
					}
				}
				for p := uint64(0); p < uint64(totalEnd); p++ {
					if _, live := liveSet[p]; live {
						continue
					}
					if !rootDone.Deleted.Contains(p) {
						t.Fatalf("dead position %d was not retired", p)
					}
				}
			})
		})
	}
}

func TestRetireScatteredMinSchedSeqOverflowSkipsUnsafeResume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var dst *seqResumeMap
		fullSched := &seqResumeMap{full: true}
		// Unrecorded tenant with full minSchedSeq must not store a resume cursor.
		dst = recordNextResume(dst, fullSched, "unrecorded", 42)
		if !dst.empty() {
			t.Fatalf("expected unrecorded tenant with full minSchedSeq to be skipped, got %+v", dst)
		}
		// Recorded tenant must clamp to its recorded minimum scheduled seq.
		fullSched.entries = map[string]ids.StreamSeq{"recorded": 17}
		dst = recordNextResume(dst, fullSched, "recorded", 42)
		if got, ok := dst.get("recorded"); !ok || got != 17 {
			t.Fatalf("recorded tenant resume = (%d, %t), want (17, true)", got, ok)
		}
		// Verify recordMin stops inserting new keys past maxSeqResumeBytes.
		m := &seqResumeMap{}
		bigTenant := string(make([]byte, 1024))
		for i := range maxSeqResumeBytes/len(bigTenant) + 5 {
			k := string(append([]byte{byte(i >> 8), byte(i)}, bigTenant...))
			m.recordMin(k, ids.StreamSeq(i+1))
		}
		if !m.full || m.bytes > maxSeqResumeBytes {
			t.Fatalf("seqResumeMap bound failed: full=%t bytes=%d max=%d", m.full, m.bytes, maxSeqResumeBytes)
		}
	})
}

func TestRetireScatteredQueueContinuousRedriveMakesProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() { _ = ex.Close() })
		m := openTestMachine(t, clk, ex)

		const qid = ids.ObjectID(17)
		const qid2 = ids.ObjectID(18)
		const sid = ids.ObjectID(19)
		const totalPos = 70000
		const siblingEnd = 100
		const siblingLive = uint64(50)
		tn := keyspace.ForTenant(1, "qredrive")
		part, err := streamkey.EncodeStreamTenantPart(tn)
		if err != nil {
			t.Fatal(err)
		}
		var lsn logentry.LSN
		appendStreamEvents(t, m, &lsn, logentry.StreamID(qid), totalPos)
		appendStreamEvents(t, m, &lsn, logentry.StreamID(qid2), siblingEnd)
		appendStreamEvents(t, m, &lsn, logentry.StreamID(sid), siblingEnd)

		nsDef := &catalog.Namespace{ID: catalog.PublicID}
		qDef := &catalog.Queue{
			ID:             qid,
			MaxSize:        opt.Some[uint64](catalog.StreamMaxSizeMinBytes),
			DeliveryPolicy: catalog.DeliveryPolicy{MaxInflight: opt.Some[uint64](16), AckWait: 30_000_000, MaxDeliver: 20, MaxDefer: catalog.ConsumerMaxDeferDefault, RetryDelayMin: 1_000_000, RetryDelayMax: 300_000_000},
		}
		qDef2 := &catalog.Queue{
			ID:             qid2,
			MaxSize:        opt.Some[uint64](catalog.StreamMaxSizeMinBytes),
			DeliveryPolicy: catalog.DeliveryPolicy{MaxInflight: opt.Some[uint64](16), AckWait: 30_000_000, MaxDeliver: 20, MaxDefer: catalog.ConsumerMaxDeferDefault, RetryDelayMin: 1_000_000, RetryDelayMax: 300_000_000},
		}
		sDef := catalog.NewStream(sid)
		mustName := func(target catalog.NameTarget) []byte {
			raw, err := catalog.EncodeNameTarget(target)
			if err != nil {
				t.Fatal(err)
			}
			return raw
		}

		deadHoles := map[uint64]struct{}{10: {}, 500: {}, 68000: {}}
		dlqPositions := make([]uint64, 0, 25)
		for p := uint64(40); p < 60; p++ {
			dlqPositions = append(dlqPositions, p)
		}
		dlqPositions = append(dlqPositions, 32700, 40000, 55000, 65000, 69000)
		dlqSet := map[uint64]struct{}{}
		for _, p := range dlqPositions {
			dlqSet[p] = struct{}{}
		}

		for i := 0; i < totalPos; i += 4000 {
			end := min(totalPos, i+4000)
			muts := make([]logentry.Mutation, 0, end-i+8)
			for p := uint64(i); p < uint64(end); p++ {
				if _, dead := deadHoles[p]; dead {
					continue
				}
				if _, inDLQ := dlqSet[p]; inDLQ {
					k, err := consumerkey.ConsumerHeldPosKey(qid, tn, consumerkey.HeldByDLQ, ids.StreamPos(p))
					if err != nil {
						t.Fatal(err)
					}
					muts = append(muts, logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerHeldCount(1)})
					continue
				}
				k, err := consumerkey.ConsumerUnsettledKey(qid, tn, consumerkey.BandInStream, ids.StreamSeq(p+1))
				if err != nil {
					t.Fatal(err)
				}
				muts = append(muts, logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{Pos: ids.StreamPos(p)})})
			}
			if i == 0 {
				statsKey, err := consumerkey.ConsumerTenantStatsKey(qid, tn)
				if err != nil {
					t.Fatal(err)
				}
				muts = append(muts,
					logentry.TablePut{Key: catalog.NameKey(catalog.NoNamespace, catalog.PublicName), Value: mustName(catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID})},
					logentry.TablePut{Key: catalog.DescriptorKey(catalog.PublicID), Value: mustEncodeDescriptor(t, nsDef)},
					logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "a_queue"), Value: mustName(qDef.Object())},
					logentry.TablePut{Key: catalog.DescriptorKey(qid), Value: mustEncodeDescriptor(t, qDef)},
					logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "b_queue"), Value: mustName(qDef2.Object())},
					logentry.TablePut{Key: catalog.DescriptorKey(qid2), Value: mustEncodeDescriptor(t, qDef2)},
					logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "c_stream"), Value: mustName(sDef.Object())},
					logentry.TablePut{Key: catalog.DescriptorKey(sid), Value: mustEncodeDescriptor(t, sDef)},
					logentry.TablePut{Key: streamkey.StreamShardMinPosKey(qid, 0, streamkey.StreamOwnerTenant), Value: part},
					logentry.TablePut{Key: streamkey.StreamShardMinPosKey(qid, ids.StreamPos(dlqPositions[0]), streamkey.StreamOwnerConsumer(qid)), Value: part},
					logentry.TablePut{Key: streamkey.StreamShardStatsKey(qid), Value: streamkey.EncodeStreamShardStats(streamkey.StreamShardStats{NextSeq: ids.StreamSeq(totalPos + 1)})},
					logentry.TablePut{Key: statsKey, Value: consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{HeldCount: uint64(len(dlqPositions)), MinHeldPos: ids.StreamPos(dlqPositions[0])})},
					logentry.TablePut{Key: consumerkey.ConsumerShardMetaKey(qid), Value: consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{})},
					logentry.TablePut{Key: streamkey.StreamDiffPendingKey(qid), Value: streamkey.EncodeDiffPending(streamkey.DiffPending{})},
				)
				q2Key, err := consumerkey.ConsumerUnsettledKey(qid2, tn, consumerkey.BandInStream, 1)
				if err != nil {
					t.Fatal(err)
				}
				muts = append(muts,
					logentry.TablePut{Key: streamkey.StreamShardMinPosKey(qid2, ids.StreamPos(siblingLive), streamkey.StreamOwnerTenant), Value: part},
					logentry.TablePut{Key: q2Key, Value: consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{Pos: ids.StreamPos(siblingLive)})},
					logentry.TablePut{Key: streamkey.StreamShardStatsKey(qid2), Value: streamkey.EncodeStreamShardStats(streamkey.StreamShardStats{NextSeq: 2})},
					logentry.TablePut{Key: streamkey.StreamDiffPendingKey(qid2), Value: streamkey.EncodeDiffPending(streamkey.DiffPending{})},
				)
				muts = append(muts, mustPutStreamVisible(t, sid, tn, 1, siblingLive)...)
				muts = append(muts,
					logentry.TablePut{Key: streamkey.StreamShardStatsKey(sid), Value: streamkey.EncodeStreamShardStats(streamkey.StreamShardStats{NextSeq: 2})},
					logentry.TablePut{Key: streamkey.StreamDiffPendingKey(sid), Value: streamkey.EncodeDiffPending(streamkey.DiffPending{})},
				)
			}
			lsn++
			applyEntry(t, m, lsn, muts)
		}

		var requests []commitrequest.Request
		leader := &applyingLeader{m: m, lsn: &lsn, requests: &requests}
		r, sh := newTestRunner(t, clk, ex, m, nil)
		sh.Leading = func() (shardcommit.Leader, error) { return leader, nil }
		st := r.shards[0]
		st.shard = sh
		r.retirement.done = map[Work]bool{}

		statsKey, err := consumerkey.ConsumerTenantStatsKey(qid, tn)
		if err != nil {
			t.Fatal(err)
		}
		qDPKey := streamkey.StreamDiffPendingKey(qid)
		q2DPKey := streamkey.StreamDiffPendingKey(qid2)
		sDPKey := streamkey.StreamDiffPendingKey(sid)
		remainingDLQ := slices.Clone(dlqPositions)
		redrivenCount := uint64(0)

		qDone, q2Done, sDone := false, false, false
		const maxSteps = 50
		for step := 1; step <= maxSteps; step++ {
			ran, err := r.shardRetire(t.Context(), st)
			if err != nil {
				t.Fatalf("step %d shardRetire: %v", step, err)
			}
			// Interleave a Queue DLQ REDRIVE on every step.
			if len(remainingDLQ) > 0 {
				p := remainingDLQ[0]
				remainingDLQ = remainingDLQ[1:]
				redrivenCount++
				dlqKey, err := consumerkey.ConsumerHeldPosKey(qid, tn, consumerkey.HeldByDLQ, ids.StreamPos(p))
				if err != nil {
					t.Fatal(err)
				}
				uKey, err := consumerkey.ConsumerUnsettledKey(qid, tn, consumerkey.BandInStream, ids.StreamSeq(p+1))
				if err != nil {
					t.Fatal(err)
				}
				var nextMin uint64
				if len(remainingDLQ) > 0 {
					nextMin = remainingDLQ[0]
				}
				lsn++
				applyEntry(t, m, lsn, []logentry.Mutation{
					logentry.TableDelete{Key: dlqKey},
					logentry.TablePut{Key: uKey, Value: consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{Pos: ids.StreamPos(p)})},
					logentry.TablePut{Key: statsKey, Value: consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{HeldCount: uint64(len(remainingDLQ)), MinHeldPos: ids.StreamPos(nextMin)})},
					logentry.TablePut{Key: consumerkey.ConsumerShardMetaKey(qid), Value: consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{RedrivenCount: redrivenCount})},
				})
			}
			v, err := m.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			_, qFound, qErr := v.Get(qDPKey)
			_, q2Found, q2Err := v.Get(q2DPKey)
			_, sFound, sErr := v.Get(sDPKey)
			if cerr := v.Close(); cerr != nil {
				t.Fatal(cerr)
			}
			if qErr != nil || q2Err != nil || sErr != nil {
				t.Fatalf("Get diff_pending errors: q=%v q2=%v s=%v", qErr, q2Err, sErr)
			}
			qDone = !qFound
			q2Done = !q2Found
			sDone = !sFound
			if qDone && q2Done && sDone && !ran {
				break
			}
		}
		if !qDone {
			t.Fatalf("Queue diff_pending did not complete within %d steps under continuous REDRIVE", maxSteps)
		}
		if !q2Done {
			t.Fatalf("sibling Queue diff_pending was starved past %d steps under continuous Queue REDRIVE", maxSteps)
		}
		if !sDone {
			t.Fatalf("sibling Stream diff_pending was starved past %d steps under continuous Queue REDRIVE", maxSteps)
		}

		vDone, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		qRoot, qOK, err := vDone.StreamRoot(logentry.StreamID(qid))
		if err != nil || !qOK {
			_ = vDone.Close()
			t.Fatalf("Queue StreamRoot = (%+v, %t, %v)", qRoot, qOK, err)
		}
		sRoot, sOK, err := vDone.StreamRoot(logentry.StreamID(sid))
		if cerr := vDone.Close(); cerr != nil {
			t.Fatal(cerr)
		}
		if err != nil || !sOK {
			t.Fatalf("Stream StreamRoot = (%+v, %t, %v)", sRoot, sOK, err)
		}
		for p := range deadHoles {
			if !qRoot.Deleted.Contains(p) {
				t.Fatalf("Queue dead position %d was not retired", p)
			}
		}
		for _, p := range dlqPositions {
			if qRoot.Deleted.Contains(p) {
				t.Fatalf("Queue redriven live position %d was deleted", p)
			}
		}
		if qRoot.Deleted.Contains(0) || qRoot.Deleted.Contains(32767) || qRoot.Deleted.Contains(uint64(totalPos-1)) {
			t.Fatal("Queue live BandInStream position was deleted")
		}
		if sRoot.Deleted.Contains(siblingLive) {
			t.Fatalf("sibling Stream live position %d was deleted", siblingLive)
		}
		if !sRoot.Deleted.Contains(siblingLive-1) || !sRoot.Deleted.Contains(siblingLive+1) {
			t.Fatal("sibling Stream dead positions were not retired")
		}
	})
}

func TestRetireScatteredLeaderLossFreesCache(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() { _ = ex.Close() })
		m := openTestMachine(t, clk, ex)

		hasLeader := true
		r, sh := newTestRunner(t, clk, ex, m, &stubLeader{})
		sh.HasLeader = func() bool { return hasLeader }
		st := r.shards[0]
		st.shard = sh

		cached := newHeldCache(1, false, st.resetGen.Load(), 0, 2*scatteredWindow, nil)
		cached.bits.mark(42)
		st.held.Store(cached)

		hasLeader = false
		ran, err := r.shardRetire(t.Context(), st)
		if err != nil || ran {
			t.Fatalf("shardRetire without leader = (%t, %v), want (false, nil)", ran, err)
		}
		if st.held.Load() != nil {
			t.Fatal("st.held was not freed when shard lost leadership")
		}
	})
}

func TestRetireScatteredForwardOrderHandlesPromotionAcrossViews(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() { _ = ex.Close() })
		m := openTestMachine(t, clk, ex)

		const sid = ids.ObjectID(15)
		const targetPos = uint64(50)
		const deadNeighbor = uint64(51)
		const schedCount = 65536 + 10
		tn := keyspace.ForTenant(1, "promo")
		part, err := streamkey.EncodeStreamTenantPart(tn)
		if err != nil {
			t.Fatal(err)
		}
		var lsn logentry.LSN
		appendStreamEvents(t, m, &lsn, logentry.StreamID(sid), 200)

		var targetID [16]byte
		targetID[0] = 0xff // sorts last in StreamSchedByID so Step 1 stops before it
		for i := 0; i < schedCount; i += 4000 {
			end := min(schedCount, i+4000)
			muts := make([]logentry.Mutation, 0, end-i+3)
			for j := i; j < end; j++ {
				var eid [16]byte
				pos := uint64(100)
				if j == schedCount-1 {
					eid = targetID
					pos = targetPos
				} else {
					eid[12] = byte(j >> 24)
					eid[13] = byte(j >> 16)
					eid[14] = byte(j >> 8)
					eid[15] = byte(j)
				}
				k, err := streamkey.StreamSchedByIDKey(sid, tn, eid)
				if err != nil {
					t.Fatal(err)
				}
				val := streamkey.EncodeStreamScheduled(streamkey.StreamScheduled{
					StreamEventRef: streamkey.StreamEventRef{Pos: ids.StreamPos(pos), Size: 1},
					Seq:            ids.StreamSeq(j + 1),
				})
				muts = append(muts, logentry.TablePut{Key: k, Value: val})
			}
			if i == 0 {
				schedMeta := streamkey.StreamShardSchedKey(sid, 1000, 1)
				muts = append(muts,
					logentry.TablePut{Key: streamkey.StreamShardMinPosKey(sid, ids.StreamPos(targetPos), streamkey.StreamOwnerTenant), Value: part},
					logentry.TablePut{Key: schedMeta, Value: part},
				)
			}
			lsn++
			applyEntry(t, m, lsn, muts)
		}

		cache := newHeldCache(sid, false, 0, 0, 200, nil)
		// Step 1 scans scheduled keys up to scatteredScanBudget and stops before targetID.
		v1, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := scanHeldStep(v1, cache, nil, scatteredScanBudget); err != nil {
			_ = v1.Close()
			t.Fatal(err)
		}
		if err := v1.Close(); err != nil {
			t.Fatal(err)
		}
		if _, ok := cache.state.(schedScanPhase); !ok {
			t.Fatalf("after step 1 state = %T, want schedScanPhase", cache.state)
		}
		if cache.isHeld(targetPos) {
			t.Fatalf("step 1 unexpectedly saw targetPos %d before promotion", targetPos)
		}

		// Promote targetPos from StreamSchedByID to StreamBySeq between Views.
		targetSchedKey, err := streamkey.StreamSchedByIDKey(sid, tn, targetID)
		if err != nil {
			t.Fatal(err)
		}
		targetSeqKey, err := streamkey.StreamBySeqKey(sid, tn, ids.StreamSeq(schedCount))
		if err != nil {
			t.Fatal(err)
		}
		lsn++
		applyEntry(t, m, lsn, []logentry.Mutation{
			logentry.TableDelete{Key: targetSchedKey},
			logentry.TablePut{
				Key:   targetSeqKey,
				Value: streamkey.EncodeStreamBySeqValue(streamkey.StreamBySeqValue{StreamEventRef: streamkey.StreamEventRef{Pos: ids.StreamPos(targetPos), Size: 1}}),
			},
		})

		for steps := 0; !cache.isDone() && steps < 10; steps++ {
			v, err := m.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := scanHeldStep(v, cache, nil, scatteredScanBudget); err != nil {
				_ = v.Close()
				t.Fatal(err)
			}
			if err := v.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if !cache.isDone() {
			t.Fatalf("scan did not finish (state=%T)", cache.state)
		}
		if !cache.isHeld(targetPos) {
			t.Fatalf("promoted live position %d was missed across Views", targetPos)
		}
		if cache.isHeld(deadNeighbor) {
			t.Fatalf("unheld neighbor %d was falsely marked held", deadNeighbor)
		}
	})
}

func TestRetireScatteredHeldPairMoveAcrossViews(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() { _ = ex.Close() })
		m := openTestMachine(t, clk, ex)

		const sid = ids.ObjectID(16)
		const cid = ids.ObjectID(100)
		const chunkEnd = uint64(65536)
		const targetPos = chunkEnd - 5
		tn := keyspace.ForTenant(1, "move")
		part, err := streamkey.EncodeStreamTenantPart(tn)
		if err != nil {
			t.Fatal(err)
		}
		var lsn logentry.LSN
		for i := uint64(0); i < chunkEnd-100; i += 4000 {
			end := min(chunkEnd-100, i+4000)
			muts := make([]logentry.Mutation, 0, end-i+2)
			for p := i; p < end; p++ {
				k, err := consumerkey.ConsumerHeldPosKey(cid, tn, consumerkey.HeldByDLQ, ids.StreamPos(p))
				if err != nil {
					t.Fatal(err)
				}
				muts = append(muts, logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerHeldCount(1)})
			}
			if i == 0 {
				muts = append(muts, logentry.TablePut{Key: streamkey.StreamShardMinPosKey(sid, 0, streamkey.StreamOwnerConsumer(cid)), Value: part})
			}
			lsn++
			applyEntry(t, m, lsn, muts)
		}
		outKey, err := consumerkey.ConsumerHeldPosKey(cid, tn, consumerkey.HeldByOutOfStream, ids.StreamPos(targetPos))
		if err != nil {
			t.Fatal(err)
		}
		dlqKey, err := consumerkey.ConsumerHeldPosKey(cid, tn, consumerkey.HeldByDLQ, ids.StreamPos(targetPos))
		if err != nil {
			t.Fatal(err)
		}
		lsn++
		applyEntry(t, m, lsn, []logentry.Mutation{
			logentry.TablePut{Key: outKey, Value: consumerkey.EncodeConsumerHeldCount(1)},
		})

		cache := newHeldCache(sid, false, 0, 0, chunkEnd, nil)
		cache.state = consumerHeldPhase{}
		// Step 1 stops at dlqLimit = scatteredScanBudget/2, before targetPos.
		v1, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := scanHeldStep(v1, cache, []ids.ObjectID{cid}, scatteredScanBudget); err != nil {
			_ = v1.Close()
			t.Fatal(err)
		}
		if err := v1.Close(); err != nil {
			t.Fatal(err)
		}
		if _, ok := cache.state.(consumerHeldPhase); !ok || cache.isHeld(targetPos) {
			t.Fatalf("after step 1 state=%T isHeld(%d)=%t, want consumerHeldPhase and false", cache.state, targetPos, cache.isHeld(targetPos))
		}

		// Move targetPos from OutOfStream to DLQ between Views.
		lsn++
		applyEntry(t, m, lsn, []logentry.Mutation{
			logentry.TableDelete{Key: outKey},
			logentry.TablePut{Key: dlqKey, Value: consumerkey.EncodeConsumerHeldCount(1)},
		})

		for steps := 0; !cache.isDone() && steps < 10; steps++ {
			v, err := m.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := scanHeldStep(v, cache, []ids.ObjectID{cid}, scatteredScanBudget); err != nil {
				_ = v.Close()
				t.Fatal(err)
			}
			if err := v.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if !cache.isDone() || !cache.isHeld(targetPos) {
			t.Fatalf("after moveHold across Views: state=%T isHeld(%d)=%t, want donePhase and true", cache.state, targetPos, cache.isHeld(targetPos))
		}
	})
}

func TestRetireScatteredQueueRedriveAcrossViews(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() { _ = ex.Close() })
		m := openTestMachine(t, clk, ex)

		const qid = ids.ObjectID(19)
		const targetLow = uint64(40)
		const targetHigh = uint64(69000)
		const totalPos = 70000
		const dlqPrefixCount = 32800
		tn := keyspace.ForTenant(1, "qlockstep")
		part, err := streamkey.EncodeStreamTenantPart(tn)
		if err != nil {
			t.Fatal(err)
		}
		var lsn logentry.LSN
		statsKey, err := consumerkey.ConsumerTenantStatsKey(qid, tn)
		if err != nil {
			t.Fatal(err)
		}
		// Seed 32,800 DLQ keys in [0, 32800) so step 1 hits dlqLimit before
		// reaching targetHigh (69,000), while already marking targetLow (40).
		for i := 0; i < totalPos; i += 4000 {
			end := min(totalPos, i+4000)
			muts := make([]logentry.Mutation, 0, end-i+4)
			for p := uint64(i); p < uint64(end); p++ {
				if p < dlqPrefixCount || p == targetHigh {
					k, err := consumerkey.ConsumerHeldPosKey(qid, tn, consumerkey.HeldByDLQ, ids.StreamPos(p))
					if err != nil {
						t.Fatal(err)
					}
					muts = append(muts, logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerHeldCount(1)})
					continue
				}
				k, err := consumerkey.ConsumerUnsettledKey(qid, tn, consumerkey.BandInStream, ids.StreamSeq(p+1))
				if err != nil {
					t.Fatal(err)
				}
				muts = append(muts, logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{Pos: ids.StreamPos(p)})})
			}
			if i == 0 {
				muts = append(muts,
					logentry.TablePut{Key: streamkey.StreamShardMinPosKey(qid, 0, streamkey.StreamOwnerConsumer(qid)), Value: part},
					logentry.TablePut{Key: streamkey.StreamShardStatsKey(qid), Value: streamkey.EncodeStreamShardStats(streamkey.StreamShardStats{NextSeq: ids.StreamSeq(totalPos + 1)})},
					logentry.TablePut{Key: statsKey, Value: consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{HeldCount: dlqPrefixCount + 1, MinHeldPos: 0})},
				)
			}
			lsn++
			applyEntry(t, m, lsn, muts)
		}

		cache := newHeldCache(qid, true, 0, 0, totalPos, nil)
		// Step 1 marks targetLow from HeldByDLQ and stops at dlqLimit before targetHigh.
		v1, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := scanHeldStep(v1, cache, []ids.ObjectID{qid}, scatteredScanBudget); err != nil {
			_ = v1.Close()
			t.Fatal(err)
		}
		if err := v1.Close(); err != nil {
			t.Fatal(err)
		}
		if _, ok := cache.state.(queueLockstepPhase); !ok || !cache.isHeld(targetLow) || cache.isHeld(targetHigh) {
			t.Fatalf("after step 1: state=%T low=%t high=%t, want queueLockstepPhase true false", cache.state, cache.isHeld(targetLow), cache.isHeld(targetHigh))
		}

		// Redrive both targetLow (already covered) and targetHigh (not yet covered) between Views.
		var redriveMuts []logentry.Mutation
		for _, p := range []uint64{targetLow, targetHigh} {
			dlqKey, err := consumerkey.ConsumerHeldPosKey(qid, tn, consumerkey.HeldByDLQ, ids.StreamPos(p))
			if err != nil {
				t.Fatal(err)
			}
			uKey, err := consumerkey.ConsumerUnsettledKey(qid, tn, consumerkey.BandInStream, ids.StreamSeq(p+1))
			if err != nil {
				t.Fatal(err)
			}
			redriveMuts = append(redriveMuts,
				logentry.TableDelete{Key: dlqKey},
				logentry.TablePut{Key: uKey, Value: consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{Pos: ids.StreamPos(p)})},
			)
		}
		redriveMuts = append(redriveMuts, logentry.TablePut{Key: statsKey, Value: consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{HeldCount: dlqPrefixCount - 1, MinHeldPos: 0})})
		lsn++
		applyEntry(t, m, lsn, redriveMuts)

		for steps := 0; !cache.isDone() && steps < 10; steps++ {
			v, err := m.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := scanHeldStep(v, cache, []ids.ObjectID{qid}, scatteredScanBudget); err != nil {
				_ = v.Close()
				t.Fatal(err)
			}
			if err := v.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if !cache.isDone() || !cache.isHeld(targetLow) || !cache.isHeld(targetHigh) {
			t.Fatalf("after redrive across Views: state=%T low=%t high=%t, want donePhase true true", cache.state, cache.isHeld(targetLow), cache.isHeld(targetHigh))
		}
	})
}

func TestRetireScatteredQueueSawPastInChunkRedrive(t *testing.T) {
	for _, tc := range []struct {
		name       string
		bandLowPos opt.Val[uint64]
	}{
		{"without_prior_band_key", opt.None[uint64]()},
		{"with_prior_band_key", opt.Some[uint64](100)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk := clock.NewVirtual(clock.Real{})
				ex := background.New(background.Options{Clock: clk, Stepped: true})
				t.Cleanup(func() { _ = ex.Close() })
				m := openTestMachine(t, clk, ex)

				const qid = ids.ObjectID(30)
				const totalPos = 70000
				const dlqPrefixEnd = uint64(32800)
				const redrivePos = uint64(32780)
				const deadPos = uint64(32775)
				tn := keyspace.ForTenant(1, "qsawpast")
				part, err := streamkey.EncodeStreamTenantPart(tn)
				if err != nil {
					t.Fatal(err)
				}
				var lsn logentry.LSN
				appendStreamEvents(t, m, &lsn, logentry.StreamID(qid), totalPos)

				statsKey, err := consumerkey.ConsumerTenantStatsKey(qid, tn)
				if err != nil {
					t.Fatal(err)
				}
				bandLow, hasBandLow := tc.bandLowPos.Get()
				var dlqCount uint64
				for i := 0; i < totalPos; i += 4000 {
					end := min(totalPos, i+4000)
					muts := make([]logentry.Mutation, 0, end-i+1)
					for p := uint64(i); p < uint64(end); p++ {
						if p == deadPos {
							continue
						}
						if p < dlqPrefixEnd && (!hasBandLow || p != bandLow) {
							dlqCount++
							k, err := consumerkey.ConsumerHeldPosKey(qid, tn, consumerkey.HeldByDLQ, ids.StreamPos(p))
							if err != nil {
								t.Fatal(err)
							}
							muts = append(muts, logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerHeldCount(1)})
							continue
						}
						k, err := consumerkey.ConsumerUnsettledKey(qid, tn, consumerkey.BandInStream, ids.StreamSeq(p+1))
						if err != nil {
							t.Fatal(err)
						}
						muts = append(muts, logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{Pos: ids.StreamPos(p)})})
					}
					lsn++
					applyEntry(t, m, lsn, muts)
				}
				dpKey := streamkey.StreamDiffPendingKey(qid)
				lsn++
				applyEntry(t, m, lsn, []logentry.Mutation{
					logentry.TablePut{Key: streamkey.StreamShardMinPosKey(qid, 0, streamkey.StreamOwnerConsumer(qid)), Value: part},
					logentry.TablePut{Key: streamkey.StreamShardStatsKey(qid), Value: streamkey.EncodeStreamShardStats(streamkey.StreamShardStats{NextSeq: ids.StreamSeq(totalPos + 1)})},
					logentry.TablePut{Key: statsKey, Value: consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{HeldCount: dlqCount, MinHeldPos: 0})},
					logentry.TablePut{Key: dpKey, Value: streamkey.EncodeDiffPending(streamkey.DiffPending{})},
				})

				var requests []commitrequest.Request
				leader := &applyingLeader{m: m, lsn: &lsn, requests: &requests}
				r, sh := newTestRunner(t, clk, ex, m, nil)
				sh.Leading = func() (shardcommit.Leader, error) { return leader, nil }
				st := r.shards[0]
				st.shard = sh
				r.retirement.done = map[Work]bool{}
				w := Work{Kind: RetireWork, ID: qid}
				obj := eventObject{id: qid, isQueue: true, consumers: []ids.ObjectID{qid}}

				stepOnce := func() bool {
					t.Helper()
					v, err := m.Views().View()
					if err != nil {
						t.Fatal(err)
					}
					defer func() { _ = v.Close() }()
					raw, found, err := v.Get(dpKey)
					if err != nil {
						t.Fatal(err)
					}
					if !found {
						return false
					}
					if _, err := r.retireScattered(t.Context(), st, v, obj, dpKey, raw, w, scatteredChunkPositions); err != nil {
						t.Fatal(err)
					}
					return true
				}

				if !stepOnce() {
					t.Fatal("step 1 found no diff_pending")
				}
				c := st.held.Load()
				if c == nil || c.isDone() {
					t.Fatalf("step 1 did not suspend mid-chunk: cache=%+v", c)
				}

				// Redrive redrivePos (inside [dEnd, dlqPrefixEnd)) before step 2.
				dlqKey, err := consumerkey.ConsumerHeldPosKey(qid, tn, consumerkey.HeldByDLQ, ids.StreamPos(redrivePos))
				if err != nil {
					t.Fatal(err)
				}
				uKey, err := consumerkey.ConsumerUnsettledKey(qid, tn, consumerkey.BandInStream, ids.StreamSeq(redrivePos+1))
				if err != nil {
					t.Fatal(err)
				}
				lsn++
				applyEntry(t, m, lsn, []logentry.Mutation{
					logentry.TableDelete{Key: dlqKey},
					logentry.TablePut{Key: uKey, Value: consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{Pos: ids.StreamPos(redrivePos)})},
					logentry.TablePut{Key: statsKey, Value: consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{HeldCount: dlqCount - 1, MinHeldPos: 0})},
				})

				for range 10 {
					if !stepOnce() {
						break
					}
				}
				if !r.retirement.Finished(w) {
					t.Fatal("scattered retirement did not finish after mid-chunk redrive")
				}

				vDone, err := m.Views().View()
				if err != nil {
					t.Fatal(err)
				}
				root, ok, err := vDone.StreamRoot(logentry.StreamID(qid))
				if cerr := vDone.Close(); cerr != nil {
					t.Fatal(cerr)
				}
				if err != nil || !ok {
					t.Fatalf("StreamRoot = (%+v, %t, %v)", root, ok, err)
				}
				if root.Deleted.Contains(redrivePos) {
					t.Fatalf("live redriven position %d inside [dEnd, pos(pastSeq)) was deleted", redrivePos)
				}
				if hasBandLow && root.Deleted.Contains(bandLow) {
					t.Fatalf("live BandInStream position %d was deleted", bandLow)
				}
				if root.Deleted.Contains(dlqPrefixEnd) || root.Deleted.Contains(totalPos-1) {
					t.Fatal("live BandInStream tail position was deleted")
				}
				if !root.Deleted.Contains(deadPos) {
					t.Fatalf("dead position %d was not retired", deadPos)
				}
			})
		})
	}
}

func TestRetireScatteredQueueHeldCountBlocksNextChunkResume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() { _ = ex.Close() })
		m := openTestMachine(t, clk, ex)

		const qid = ids.ObjectID(31)
		const chunkCap = uint64(10)
		const totalPos = 20
		const redrivePos = uint64(12)
		const deadPos = uint64(11)
		tn := keyspace.ForTenant(1, "qheld")
		part, err := streamkey.EncodeStreamTenantPart(tn)
		if err != nil {
			t.Fatal(err)
		}
		var lsn logentry.LSN
		appendStreamEvents(t, m, &lsn, logentry.StreamID(qid), totalPos)

		band1, err := consumerkey.ConsumerUnsettledKey(qid, tn, consumerkey.BandInStream, 2)
		if err != nil {
			t.Fatal(err)
		}
		band15, err := consumerkey.ConsumerUnsettledKey(qid, tn, consumerkey.BandInStream, 16)
		if err != nil {
			t.Fatal(err)
		}
		dlq12, err := consumerkey.ConsumerHeldPosKey(qid, tn, consumerkey.HeldByDLQ, ids.StreamPos(redrivePos))
		if err != nil {
			t.Fatal(err)
		}
		statsKey, err := consumerkey.ConsumerTenantStatsKey(qid, tn)
		if err != nil {
			t.Fatal(err)
		}
		dpKey := streamkey.StreamDiffPendingKey(qid)
		lsn++
		applyEntry(t, m, lsn, []logentry.Mutation{
			logentry.TablePut{Key: band1, Value: consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{Pos: 1})},
			logentry.TablePut{Key: band15, Value: consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{Pos: 15})},
			logentry.TablePut{Key: dlq12, Value: consumerkey.EncodeConsumerHeldCount(1)},
			logentry.TablePut{Key: statsKey, Value: consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{HeldCount: 1, MinHeldPos: ids.StreamPos(redrivePos)})},
			logentry.TablePut{Key: streamkey.StreamShardMinPosKey(qid, 1, streamkey.StreamOwnerTenant), Value: part},
			logentry.TablePut{Key: streamkey.StreamShardMinPosKey(qid, ids.StreamPos(redrivePos), streamkey.StreamOwnerConsumer(qid)), Value: part},
			logentry.TablePut{Key: streamkey.StreamShardStatsKey(qid), Value: streamkey.EncodeStreamShardStats(streamkey.StreamShardStats{NextSeq: 17})},
			logentry.TablePut{Key: dpKey, Value: streamkey.EncodeDiffPending(streamkey.DiffPending{})},
		})

		var requests []commitrequest.Request
		leader := &applyingLeader{m: m, lsn: &lsn, requests: &requests}
		r, sh := newTestRunner(t, clk, ex, m, nil)
		sh.Leading = func() (shardcommit.Leader, error) { return leader, nil }
		st := r.shards[0]
		st.shard = sh
		r.retirement.done = map[Work]bool{}
		w := Work{Kind: RetireWork, ID: qid}
		obj := eventObject{id: qid, isQueue: true, consumers: []ids.ObjectID{qid}}

		runStep := func() {
			t.Helper()
			v, err := m.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = v.Close() }()
			raw, found, err := v.Get(dpKey)
			if err != nil || !found {
				t.Fatalf("diff_pending missing: found=%t err=%v", found, err)
			}
			if _, err := r.retireScattered(t.Context(), st, v, obj, dpKey, raw, w, chunkCap); err != nil {
				t.Fatal(err)
			}
		}

		// Chunk 0 completes [0, 10) while HeldCount == 1 at pos 12.
		runStep()
		if st.held.Load() != nil {
			t.Fatalf("chunk 0 carried next-chunk resume despite HeldCount > 0: %+v", st.held.Load())
		}

		// Redrive pos 12 between chunk 0 and chunk 1.
		band12, err := consumerkey.ConsumerUnsettledKey(qid, tn, consumerkey.BandInStream, 13)
		if err != nil {
			t.Fatal(err)
		}
		lsn++
		applyEntry(t, m, lsn, []logentry.Mutation{
			logentry.TableDelete{Key: dlq12},
			logentry.TablePut{Key: band12, Value: consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{Pos: ids.StreamPos(redrivePos)})},
			logentry.TablePut{Key: statsKey, Value: consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{HeldCount: 0, MinHeldPos: 0})},
		})

		// Chunk 1 completes [10, 20) and must preserve redriven pos 12.
		runStep()
		if !r.retirement.Finished(w) {
			t.Fatal("chunk 1 did not finish diff_pending")
		}

		vDone, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		root, ok, err := vDone.StreamRoot(logentry.StreamID(qid))
		if cerr := vDone.Close(); cerr != nil {
			t.Fatal(cerr)
		}
		if err != nil || !ok {
			t.Fatalf("StreamRoot = (%+v, %t, %v)", root, ok, err)
		}
		if root.Deleted.Contains(1) || root.Deleted.Contains(redrivePos) || root.Deleted.Contains(15) {
			t.Fatalf("live queue event deleted across chunks: pos1=%t pos12=%t pos15=%t",
				root.Deleted.Contains(1), root.Deleted.Contains(redrivePos), root.Deleted.Contains(15))
		}
		if !root.Deleted.Contains(deadPos) {
			t.Fatalf("dead position %d was not retired", deadPos)
		}
	})
}

func TestRetireScatteredNextSeqBoundCapsResume(t *testing.T) {
	for _, isQueue := range []bool{false, true} {
		name := "stream"
		if isQueue {
			name = "queue"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk := clock.NewVirtual(clock.Real{})
				ex := background.New(background.Options{Clock: clk, Stepped: true})
				t.Cleanup(func() { _ = ex.Close() })
				m := openTestMachine(t, clk, ex)

				const sid = ids.ObjectID(32)
				const chunkCap = uint64(10)
				const totalPos = 20
				const fillerCount = scatteredScanBudget
				const appendedSeq = ids.StreamSeq(fillerCount + 2)
				const appendedPos = uint64(12)
				const deadPos = uint64(11)
				tn1 := keyspace.ForTenant(1, "a")
				tn2 := keyspace.ForTenant(1, "z")
				part1, err := streamkey.EncodeStreamTenantPart(tn1)
				if err != nil {
					t.Fatal(err)
				}
				part2, err := streamkey.EncodeStreamTenantPart(tn2)
				if err != nil {
					t.Fatal(err)
				}
				// Pick first/second tenant in encoded key order so step 1 scans
				// tnFirst completely and suspends mid-chunk inside tnSecond.
				tnFirst, partFirst, tnSecond := tn1, part1, tn2
				if bytes.Compare(part1, part2) > 0 {
					tnFirst, partFirst, tnSecond = tn2, part2, tn1
				}
				var lsn logentry.LSN
				appendStreamEvents(t, m, &lsn, logentry.StreamID(sid), totalPos)

				putLive := func(tn keyspace.Tenant, seq ids.StreamSeq, pos uint64) logentry.Mutation {
					t.Helper()
					if isQueue {
						k, err := consumerkey.ConsumerUnsettledKey(sid, tn, consumerkey.BandInStream, seq)
						if err != nil {
							t.Fatal(err)
						}
						return logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{Pos: ids.StreamPos(pos)})}
					}
					k, err := streamkey.StreamBySeqKey(sid, tn, seq)
					if err != nil {
						t.Fatal(err)
					}
					return logentry.TablePut{Key: k, Value: streamkey.EncodeStreamBySeqValue(streamkey.StreamBySeqValue{StreamEventRef: streamkey.StreamEventRef{Pos: ids.StreamPos(pos), Size: 1}})}
				}

				lsn++
				dpKey := streamkey.StreamDiffPendingKey(sid)
				applyEntry(t, m, lsn, []logentry.Mutation{
					putLive(tnFirst, 1, 1),
					logentry.TablePut{Key: streamkey.StreamShardMinPosKey(sid, 1, streamkey.StreamOwnerTenant), Value: partFirst},
					logentry.TablePut{Key: streamkey.StreamShardStatsKey(sid), Value: streamkey.EncodeStreamShardStats(streamkey.StreamShardStats{NextSeq: appendedSeq})},
					logentry.TablePut{Key: dpKey, Value: streamkey.EncodeDiffPending(streamkey.DiffPending{})},
				})
				// Seed fillerCount keys on tnSecond so step 1 scans tnFirst
				// and suspends mid-chunk before chunk 0 commits.
				const batch = 4000
				for i := 0; i < fillerCount; i += batch {
					end := min(fillerCount, i+batch)
					muts := make([]logentry.Mutation, 0, end-i)
					for j := i; j < end; j++ {
						muts = append(muts, putLive(tnSecond, ids.StreamSeq(j+2), 2))
					}
					lsn++
					applyEntry(t, m, lsn, muts)
				}

				var requests []commitrequest.Request
				leader := &applyingLeader{m: m, lsn: &lsn, requests: &requests}
				r, sh := newTestRunner(t, clk, ex, m, nil)
				sh.Leading = func() (shardcommit.Leader, error) { return leader, nil }
				st := r.shards[0]
				st.shard = sh
				r.retirement.done = map[Work]bool{}
				w := Work{Kind: RetireWork, ID: sid}
				obj := eventObject{id: sid, isQueue: isQueue}
				if isQueue {
					obj.consumers = []ids.ObjectID{sid}
				}

				stepOnce := func() bool {
					t.Helper()
					v, err := m.Views().View()
					if err != nil {
						t.Fatal(err)
					}
					defer func() { _ = v.Close() }()
					raw, found, err := v.Get(dpKey)
					if err != nil {
						t.Fatal(err)
					}
					if !found {
						return false
					}
					if _, err := r.retireScattered(t.Context(), st, v, obj, dpKey, raw, w, chunkCap); err != nil {
						t.Fatal(err)
					}
					return true
				}

				if !stepOnce() {
					t.Fatal("step 1 found no diff_pending")
				}
				c := st.held.Load()
				if c == nil || c.isDone() {
					t.Fatalf("step 1 did not suspend mid-chunk: cache=%+v", c)
				}

				// Append a new live event to tnFirst after it was scanned
				// and before chunk 0 finishes.
				lsn++
				applyEntry(t, m, lsn, []logentry.Mutation{
					putLive(tnFirst, appendedSeq, appendedPos),
					logentry.TablePut{Key: streamkey.StreamShardStatsKey(sid), Value: streamkey.EncodeStreamShardStats(streamkey.StreamShardStats{NextSeq: appendedSeq + 1})},
				})

				for range 10 {
					if !stepOnce() {
						break
					}
				}
				if !r.retirement.Finished(w) {
					t.Fatal("multi-chunk retirement did not finish")
				}

				vDone, err := m.Views().View()
				if err != nil {
					t.Fatal(err)
				}
				root, ok, err := vDone.StreamRoot(logentry.StreamID(sid))
				if cerr := vDone.Close(); cerr != nil {
					t.Fatal(cerr)
				}
				if err != nil || !ok {
					t.Fatalf("StreamRoot = (%+v, %t, %v)", root, ok, err)
				}
				if root.Deleted.Contains(appendedPos) {
					t.Fatalf("appended live position %d was deleted because nextSeqBound did not cap resume seq", appendedPos)
				}
				if root.Deleted.Contains(1) || root.Deleted.Contains(2) {
					t.Fatal("original live position was deleted")
				}
				if !root.Deleted.Contains(deadPos) {
					t.Fatalf("dead position %d was not retired", deadPos)
				}
			})
		})
	}
}

func TestRetireScatteredQueueBandHitAtChunkEndResumesNextSeq(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() { _ = ex.Close() })
		m := openTestMachine(t, clk, ex)

		const qid = ids.ObjectID(33)
		const chunkCap = uint64(scatteredScanBudget)
		// minPos (1) + nextSeq (1) + nextConsumerTenant (1) + stats (1) leave
		// scatteredScanBudget - 4 reads for BandInStream in chunk 0.
		const bandInChunk = scatteredScanBudget - 4
		const unreadLivePos = chunkCap
		const unreadLiveSeq = ids.StreamSeq(bandInChunk + 1)
		const deadTailPos = chunkCap + 1
		const totalPos = int(chunkCap) + 4
		tn := keyspace.ForTenant(1, "qbhit")
		part, err := streamkey.EncodeStreamTenantPart(tn)
		if err != nil {
			t.Fatal(err)
		}
		var lsn logentry.LSN
		appendStreamEvents(t, m, &lsn, logentry.StreamID(qid), totalPos)

		const batch = 4000
		for i := 0; i < bandInChunk; i += batch {
			end := min(bandInChunk, i+batch)
			muts := make([]logentry.Mutation, 0, end-i)
			for j := i; j < end; j++ {
				pos := uint64(4 + j)
				k, err := consumerkey.ConsumerUnsettledKey(qid, tn, consumerkey.BandInStream, ids.StreamSeq(j+1))
				if err != nil {
					t.Fatal(err)
				}
				muts = append(muts, logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{Pos: ids.StreamPos(pos)})})
			}
			lsn++
			applyEntry(t, m, lsn, muts)
		}
		unreadKey, err := consumerkey.ConsumerUnsettledKey(qid, tn, consumerkey.BandInStream, unreadLiveSeq)
		if err != nil {
			t.Fatal(err)
		}
		dpKey := streamkey.StreamDiffPendingKey(qid)
		lsn++
		applyEntry(t, m, lsn, []logentry.Mutation{
			logentry.TablePut{Key: unreadKey, Value: consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{Pos: ids.StreamPos(unreadLivePos)})},
			logentry.TablePut{Key: streamkey.StreamShardMinPosKey(qid, 4, streamkey.StreamOwnerTenant), Value: part},
			logentry.TablePut{Key: streamkey.StreamShardStatsKey(qid), Value: streamkey.EncodeStreamShardStats(streamkey.StreamShardStats{NextSeq: unreadLiveSeq + 5})},
			logentry.TablePut{Key: dpKey, Value: streamkey.EncodeDiffPending(streamkey.DiffPending{})},
		})

		var requests []commitrequest.Request
		leader := &applyingLeader{m: m, lsn: &lsn, requests: &requests}
		r, sh := newTestRunner(t, clk, ex, m, nil)
		sh.Leading = func() (shardcommit.Leader, error) { return leader, nil }
		st := r.shards[0]
		st.shard = sh
		r.retirement.done = map[Work]bool{}
		w := Work{Kind: RetireWork, ID: qid}
		obj := eventObject{id: qid, isQueue: true, consumers: []ids.ObjectID{qid}}

		for range 5 {
			v, err := m.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			raw, found, err := v.Get(dpKey)
			if err != nil {
				_ = v.Close()
				t.Fatal(err)
			}
			if !found {
				_ = v.Close()
				break
			}
			if _, err := r.retireScattered(t.Context(), st, v, obj, dpKey, raw, w, chunkCap); err != nil {
				_ = v.Close()
				t.Fatal(err)
			}
			if err := v.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if !r.retirement.Finished(w) {
			t.Fatal("retirement did not finish")
		}
		vDone, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		root, ok, err := vDone.StreamRoot(logentry.StreamID(qid))
		if cerr := vDone.Close(); cerr != nil {
			t.Fatal(cerr)
		}
		if err != nil || !ok {
			t.Fatalf("StreamRoot = (%+v, %t, %v)", root, ok, err)
		}
		if root.Deleted.Contains(unreadLivePos) {
			t.Fatalf("live position %d at chunkEnd was deleted after bandLimit hit at chunkEnd-1", unreadLivePos)
		}
		if !root.Deleted.Contains(deadTailPos) {
			t.Fatalf("dead tail position %d was not retired", deadTailPos)
		}
	})
}

// scanChunk runs the chunk scan of cache to completion and returns the number
// of KV keys read.
func scanChunk(t *testing.T, m *statemachine.Machine, cache *heldCache, consumers []ids.ObjectID) int {
	t.Helper()
	v, err := m.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	total := 0
	for step := 0; !cache.isDone(); step++ {
		if step == 100 {
			t.Fatalf("chunk scan did not finish after %d keys", total)
		}
		n, err := scanHeldStep(v, cache, consumers, scatteredScanBudget)
		if err != nil {
			t.Fatal(err)
		}
		total += n
	}
	return total
}

// applyBatched applies count mutations built by mut in bounded log entries.
func applyBatched(t *testing.T, m *statemachine.Machine, lsn *logentry.LSN, count int, mut func(i int) logentry.Mutation) {
	t.Helper()
	const batch = 4000
	for i := 0; i < count; i += batch {
		muts := make([]logentry.Mutation, 0, batch)
		for j := i; j < min(count, i+batch); j++ {
			muts = append(muts, mut(j))
		}
		*lsn++
		applyEntry(t, m, *lsn, muts)
	}
}

func heldPosPut(t *testing.T, cid ids.ObjectID, tn keyspace.Tenant, holder consumerkey.ConsumerHolder, pos uint64) logentry.Mutation {
	t.Helper()
	k, err := consumerkey.ConsumerHeldPosKey(cid, tn, holder, ids.StreamPos(pos))
	if err != nil {
		t.Fatal(err)
	}
	return logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerHeldCount(1)}
}

func chunkScanPrelude(t *testing.T, sid, cid ids.ObjectID, tn keyspace.Tenant, held uint64, nextSeq ids.StreamSeq) []logentry.Mutation {
	t.Helper()
	part, err := streamkey.EncodeStreamTenantPart(tn)
	if err != nil {
		t.Fatal(err)
	}
	statsKey, err := consumerkey.ConsumerTenantStatsKey(cid, tn)
	if err != nil {
		t.Fatal(err)
	}
	return []logentry.Mutation{
		logentry.TablePut{Key: streamkey.StreamShardMinPosKey(sid, 0, streamkey.StreamOwnerTenant), Value: part},
		logentry.TablePut{Key: streamkey.StreamShardStatsKey(sid), Value: streamkey.EncodeStreamShardStats(streamkey.StreamShardStats{NextSeq: nextSeq})},
		logentry.TablePut{Key: statsKey, Value: consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{HeldCount: held})},
	}
}

// A queue tenant with held events gets no resume seq, so a later chunk reads
// the BandInStream keys of earlier chunks again. HeldByDLQ must wait at a
// narrow window until those keys are passed, or each step reads DLQ keys that
// the next step reads again.
func TestScanQueueChunkCatchUpBoundsDLQReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() { _ = ex.Close() })
		m := openTestMachine(t, clk, ex)

		const qid = ids.ObjectID(40)
		const earlier = 200_000
		const dense = 200_000
		const chunkStart = uint64(earlier)
		const chunkEnd = uint64(earlier + dense)
		tn := keyspace.ForTenant(1, "catchup")
		var lsn logentry.LSN
		lsn++
		applyEntry(t, m, lsn, chunkScanPrelude(t, qid, qid, tn, dense, earlier+1))
		applyBatched(t, m, &lsn, earlier, func(i int) logentry.Mutation {
			k, err := consumerkey.ConsumerUnsettledKey(qid, tn, consumerkey.BandInStream, ids.StreamSeq(i+1))
			if err != nil {
				t.Fatal(err)
			}
			return logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{Pos: ids.StreamPos(i)})}
		})
		applyBatched(t, m, &lsn, dense, func(i int) logentry.Mutation {
			return heldPosPut(t, qid, tn, consumerkey.HeldByDLQ, chunkStart+uint64(i))
		})

		cache := newHeldCache(qid, true, 0, chunkStart, chunkEnd, nil)
		scanned := scanChunk(t, m, cache, []ids.ObjectID{qid})
		const maxScan = (earlier + dense) * 23 / 20
		if scanned > maxScan {
			t.Fatalf("chunk scan read %d keys > %d", scanned, maxScan)
		}
		for p := chunkStart; p < chunkEnd; p++ {
			if !cache.isHeld(p) {
				t.Fatalf("held position %d is not marked", p)
			}
		}
	})
}

// HeldByDLQ is read before HeldByOutOfStream. When the second holder ends a
// step early, the DLQ window must stay narrow, or each step reads DLQ keys far
// past the end of the step again.
func TestScanConsumerChunkBoundsSparseDLQReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() { _ = ex.Close() })
		m := openTestMachine(t, clk, ex)

		const sid = ids.ObjectID(41)
		const cid = ids.ObjectID(400)
		const total = 400_000
		const dlqEvery = 8
		tn := keyspace.ForTenant(1, "sparse")
		var lsn logentry.LSN
		lsn++
		applyEntry(t, m, lsn, chunkScanPrelude(t, sid, cid, tn, total, 1))
		applyBatched(t, m, &lsn, total, func(i int) logentry.Mutation {
			holder := consumerkey.HeldByOutOfStream
			if i%dlqEvery == 0 {
				holder = consumerkey.HeldByDLQ
			}
			return heldPosPut(t, cid, tn, holder, uint64(i))
		})

		cache := newHeldCache(sid, false, 0, 0, total, nil)
		scanned := scanChunk(t, m, cache, []ids.ObjectID{cid})
		const maxScan = total * 23 / 20
		if scanned > maxScan {
			t.Fatalf("chunk scan read %d keys > %d", scanned, maxScan)
		}
		for p := range uint64(total) {
			if !cache.isHeld(p) {
				t.Fatalf("held position %d is not marked", p)
			}
		}
	})
}

// Reaching BandInStream seq math.MaxUint64 ends the band scan, not the DLQ
// scan. Remaining HeldByDLQ positions past dEnd must still be marked, and later
// steps must skip BandInStream instead of re-reading math.MaxUint64.
func TestScanQueueBandMaxUint64MarksRemainingDLQ(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() { _ = ex.Close() })
		m := openTestMachine(t, clk, ex)

		const qid = ids.ObjectID(42)
		const total = 100_000
		// minPos (1) + nextSeq (1) + nextConsumerTenant (1) + stats (1) leave
		// 65,532 reads; dlqLimit takes 32,766 and bandLimit takes 32,766.
		const bandCount = (scatteredScanBudget - 4) / 2
		tn := keyspace.ForTenant(1, "maxseq")
		var lsn logentry.LSN
		lsn++
		applyEntry(t, m, lsn, chunkScanPrelude(t, qid, qid, tn, total, math.MaxUint64))
		applyBatched(t, m, &lsn, total, func(i int) logentry.Mutation {
			return heldPosPut(t, qid, tn, consumerkey.HeldByDLQ, uint64(i))
		})
		applyBatched(t, m, &lsn, bandCount, func(i int) logentry.Mutation {
			seq := ids.StreamSeq(i + 1)
			if i == bandCount-1 {
				seq = math.MaxUint64
			}
			k, err := consumerkey.ConsumerUnsettledKey(qid, tn, consumerkey.BandInStream, seq)
			if err != nil {
				t.Fatal(err)
			}
			return logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{Pos: ids.StreamPos(i)})}
		})

		cache := newHeldCache(qid, true, 0, 0, total, nil)
		scanned := scanChunk(t, m, cache, []ids.ObjectID{qid})
		// Expect no re-scan of BandInStream after math.MaxUint64 is marked.
		const maxScan = total + bandCount + 16
		if scanned > maxScan {
			t.Fatalf("chunk scan read %d keys > %d", scanned, maxScan)
		}
		for p := range uint64(total) {
			if !cache.isHeld(p) {
				t.Fatalf("held position %d is not marked", p)
			}
		}
	})
}

// A prior-chunk BandInStream entry at math.MaxUint64 hitting bandLimit with
// lastPos < cur.resumePos must exhaust the band and advance cur.resumePos
// instead of staying in spanCatchUp and re-scanning math.MaxUint64.
func TestScanQueueBandMaxUint64PriorChunkCatchUpTerminates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() { _ = ex.Close() })
		m := openTestMachine(t, clk, ex)

		const qid = ids.ObjectID(43)
		const start = uint64(10)
		const end = uint64(20)
		tn := keyspace.ForTenant(1, "maxseq-catchup")
		bandKey, err := consumerkey.ConsumerUnsettledKey(qid, tn, consumerkey.BandInStream, math.MaxUint64)
		if err != nil {
			t.Fatal(err)
		}
		muts := chunkScanPrelude(t, qid, qid, tn, end-start, math.MaxUint64)
		muts = append(muts, logentry.TablePut{
			Key:   bandKey,
			Value: consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{Pos: 2}),
		})
		for p := start; p < end; p++ {
			muts = append(muts, heldPosPut(t, qid, tn, consumerkey.HeldByDLQ, p))
		}
		applyEntry(t, m, 1, muts)

		v, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = v.Close() }()

		bits := newChunkBits(0, end)
		cur := queueTenantCursor{
			tenant:    tn,
			resumePos: start,
			seqResume: inChunkStart(0),
			span:      spanUnbounded{},
		}
		finished := false
		for range int(end - start) {
			budget := 3
			res, err := scanQueueTenantStep(v, &bits, qid, cur, &budget)
			if err != nil {
				t.Fatal(err)
			}
			switch res := res.(type) {
			case queueStepFinished:
				finished = true
			case queueStepContinue:
				cur = res.cursor
			default:
				t.Fatalf("unexpected queueStepResult %T", res)
			}
			if finished {
				break
			}
		}
		if !finished {
			t.Fatalf("scan did not finish in %d steps: cursor=%+v", end-start, cur)
		}
		if !bits.isHeld(2) {
			t.Fatal("BandInStream position 2 was not marked")
		}
		for p := start; p < end; p++ {
			if !bits.isHeld(p) {
				t.Fatalf("held position %d is not marked", p)
			}
		}
	})
}
