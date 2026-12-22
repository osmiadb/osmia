package streamupkeep

import (
	"context"
	"maps"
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
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

func applyEntry(t *testing.T, m *statemachine.Machine, lsn logentry.LSN, muts []logentry.Mutation) {
	t.Helper()
	raw, err := logentry.EncodeEntry(logentry.Entry{LSN: lsn, Mutations: muts})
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

func TestUnheldRangesLimitAndDeletedGaps(t *testing.T) {
	const totalGaps = maxRetiredRanges + 5
	held := make([]uint64, 0, totalGaps)
	for i := range totalGaps {
		held = append(held, uint64(2*i+1))
	}
	windowEnd := uint64(2 * totalGaps)

	// Use a real statemachine StreamRoot so Deleted bitmap semantics match production.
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
		cache := newHeldCache(1, false, 0, 0, windowEnd)
		for _, p := range held {
			cache.mark(p)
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
		exactCache := newHeldCache(1, false, 0, 0, exactEnd)
		for i := range maxRetiredRanges {
			exactCache.mark(uint64(2*i + 1))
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
			if err := r.retireScattered(t.Context(), r.shards[0], v, obj, dpKey, raw, w); err != nil {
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

		// Verify every StreamDelete carried Erase=true and pos 10 stayed live.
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
					case 2: // consumer HeldByDLQ
						expectedHeld[p] = struct{}{}
						recordMin(dlqMin, tkey, p)
						k, err := consumerkey.ConsumerHeldPosKey(100, tn, consumerkey.HeldByDLQ, ids.StreamPos(p))
						if err != nil {
							t.Fatal(err)
						}
						muts = append(muts, logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerHeldCount(1)})
					case 3: // consumer HeldByOutOfStream
						expectedHeld[p] = struct{}{}
						recordMin(outMin, tkey, p)
						k, err := consumerkey.ConsumerHeldPosKey(101, tn, consumerkey.HeldByOutOfStream, ids.StreamPos(p))
						if err != nil {
							t.Fatal(err)
						}
						muts = append(muts, logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerHeldCount(1)})
					case 4: // pre-deleted
						preDeleted[p] = struct{}{}
						muts = append(muts, logentry.StreamDelete{Stream: logentry.StreamID(sid), Ranges: []logentry.StreamPosRange{{Start: logentry.StreamPos(p), End: logentry.StreamPos(p + 1)}}, Erase: true})
					case 5: // unheld dead hole
					}
				}
				for _, tn := range tenants {
					part, err := streamkey.EncodeStreamTenantPart(tn)
					if err != nil {
						t.Fatal(err)
					}
					if mp, ok := tenantMin[string(part)]; ok {
						muts = append(muts, logentry.TablePut{Key: streamkey.StreamShardMinPosKey(sid, ids.StreamPos(mp), streamkey.StreamOwnerTenant), Value: part})
					}
					if mp, ok := dlqMin[string(part)]; ok {
						muts = append(muts, logentry.TablePut{Key: streamkey.StreamShardMinPosKey(sid, ids.StreamPos(mp), streamkey.StreamOwnerConsumer(100)), Value: part})
					}
					if mp, ok := outMin[string(part)]; ok {
						muts = append(muts, logentry.TablePut{Key: streamkey.StreamShardMinPosKey(sid, ids.StreamPos(mp), streamkey.StreamOwnerConsumer(101)), Value: part})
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
				vr := viewReader{scan: v.Scan, get: v.Get}
				consumers := []ids.ObjectID{100, 101}
				for ws := uint64(0); ws < end; ws += 53 {
					we := min(end, ws+53)
					cache := newHeldCache(sid, isQueue, 0, ws, we)
					for cache.phase != phaseDone {
						if err := scanHeldStep(vr, cache, consumers, scatteredScanBudget); err != nil {
							t.Fatal(err)
						}
					}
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
	raw, err := logentry.EncodeEntry(logentry.Entry{LSN: *l.lsn, Mutations: req.Mutations})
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
		lsn++
		muts := mustPutStreamVisible(t, sid, keyspace.ForTenant(1, "a"), 1, livePos)
		muts = append(muts, logentry.TablePut{Key: dpKey, Value: streamkey.EncodeDiffPending(streamkey.DiffPending{})})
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

		runStep := func() streamkey.DiffPending {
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
			if err := r.retireScattered(t.Context(), st, v, obj, dpKey, raw, w); err != nil {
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
				return streamkey.DiffPending{}
			}
			dp, err := streamkey.DecodeDiffPending(after)
			if err != nil {
				t.Fatal(err)
			}
			return dp
		}

		// OCC abort at Cursor 0 must leave st.held nil so retry rebuilds fresh.
		abortLeader := &stubLeader{answers: []commitrequest.Answer{{Kind: commitrequest.Aborted, Reason: commitrequest.Conflict}}}
		st.shard.Leading = func() (shardcommit.Leader, error) { return abortLeader, nil }
		_ = runStep()
		if st.held.Load() != nil {
			t.Fatal("st.held populated after OCC abort at Cursor 0")
		}

		// Step 1 commits [0, scatteredWindow) and caches held positions for chunkEnd=initialEnd.
		st.shard.Leading = func() (shardcommit.Leader, error) { return leader, nil }
		dp1 := runStep()
		if dp1.Cursor != ids.StreamPos(scatteredWindow) {
			t.Fatalf("step 1 cursor = %d, want %d", dp1.Cursor, scatteredWindow)
		}
		cached := st.held.Load()
		if cached == nil || cached.chunkEnd != uint64(initialEnd) || cached.cursor != scatteredWindow {
			t.Fatalf("unexpected cache after step 1: %+v", cached)
		}

		// Seed a stale mid-pass cache whose bitset disagrees with the real DB
		// (omitting livePos and falsely marking deadPos). ResetShard must
		// discard it so the next step preserves livePos and retires deadPos.
		stale := newHeldCache(sid, false, st.resetGen.Load(), scatteredWindow, uint64(initialEnd))
		stale.phase = phaseDone
		stale.mark(deadPos)
		st.held.Store(stale)
		r.ResetShard(sh.ID)

		dp2 := runStep()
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

		// Appending past chunkEnd clamps step 3 to chunkEnd and clears st.held so the new tail is scanned.
		ev, err := logentry.EncodeStreamEvent(logentry.StreamEvent{Payload: logentry.NewEventBytes([]byte("x"))})
		if err != nil {
			t.Fatal(err)
		}
		lsn++
		applyEntry(t, m, lsn, []logentry.Mutation{
			logentry.StreamAppend{Stream: logentry.StreamID(sid), Position: logentry.StreamPos(initialEnd), Events: [][]byte{ev}},
		})
		dp3 := runStep()
		if dp3.Cursor != ids.StreamPos(initialEnd) {
			t.Fatalf("step 3 cursor = %d, want clamped chunkEnd %d", dp3.Cursor, initialEnd)
		}
		if st.held.Load() != nil {
			t.Fatal("step 3 did not clear heldCache upon reaching chunkEnd")
		}

		// ResetShard firing in-flight during Commit must prevent Committed from
		// re-storing the pre-reset cache into st.held.
		lsn++
		applyEntry(t, m, lsn, []logentry.Mutation{
			logentry.TablePut{Key: dpKey, Value: streamkey.EncodeDiffPending(streamkey.DiffPending{Cursor: ids.StreamPos(scatteredWindow)})},
		})
		inFlightCache := newHeldCache(sid, false, st.resetGen.Load(), scatteredWindow, uint64(initialEnd))
		inFlightCache.phase = phaseDone
		inFlightCache.mark(livePos)
		st.held.Store(inFlightCache)
		leader.onCommit = func() { r.ResetShard(sh.ID) }
		dpInFlight := runStep()
		leader.onCommit = nil
		if dpInFlight.Cursor != ids.StreamPos(2*scatteredWindow) {
			t.Fatalf("in-flight reset step cursor = %d, want %d", dpInFlight.Cursor, 2*scatteredWindow)
		}
		if st.held.Load() != nil {
			t.Fatal("in-flight ResetShard allowed Committed to re-store pre-reset heldCache")
		}
	})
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
			muts := make([]logentry.Mutation, 0, end-i+2)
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
		const wantMaxChunk = uint64(1 << 22)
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
			if err := r.retireScattered(t.Context(), st, v, obj, dpKey, raw, w); err != nil {
				_ = v.Close()
				t.Fatal(err)
			}
			if err := v.Close(); err != nil {
				t.Fatal(err)
			}
			c := st.held.Load()
			if c != nil {
				maxRetained = max(maxRetained, c.retainedBytes())
				if c.retainedBytes() > wantMaxRetained {
					t.Fatalf("step %d retained %d bytes > %d", stepNum, c.retainedBytes(), wantMaxRetained)
				}
				if c.scannedLast > wantMaxScan {
					t.Fatalf("step %d scanned %d keys > %d", stepNum, c.scannedLast, wantMaxScan)
				}
				if scanCache == nil {
					scanCache = c
				} else if c != scanCache {
					t.Fatalf("step %d replaced heldCache mid-chunk (rescanned instead of reusing)", stepNum)
				}
				if stepNum <= 2 {
					stepScans = append(stepScans, c.scannedLast)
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
		// Total keys scanned must stay linear (roughly heldCount + tiny phase checks),
		// not multiply by the 3 retirement windows.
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

		// Verify a stream larger than 4,194,304 positions caps each chunk
		// bitset at 512 KiB.
		const overChunkEnd = uint64(5_000_000)
		big := newHeldCache(sid, false, 0, 0, min(overChunkEnd, scatteredChunkPositions))
		if big.chunkEnd != wantMaxChunk {
			t.Fatalf("chunkEnd = %d, want %d", big.chunkEnd, wantMaxChunk)
		}
		if big.retainedBytes() != wantMaxRetained {
			t.Fatalf("big chunk retainedBytes = %d, want %d", big.retainedBytes(), wantMaxRetained)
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

		cached := newHeldCache(1, false, st.resetGen.Load(), 0, 2*scatteredWindow)
		cached.mark(42)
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

		cache := newHeldCache(sid, false, 0, 0, 200)
		// Step 1 scans scheduled keys up to scatteredScanBudget and stops before targetID.
		v1, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		if err := scanHeldStep(viewReader{scan: v1.Scan, get: v1.Get}, cache, nil, scatteredScanBudget); err != nil {
			_ = v1.Close()
			t.Fatal(err)
		}
		if err := v1.Close(); err != nil {
			t.Fatal(err)
		}
		if cache.phase != phaseScheduled {
			t.Fatalf("after step 1 phase = %d, want phaseScheduled", cache.phase)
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

		for steps := 0; cache.phase != phaseDone && steps < 10; steps++ {
			v, err := m.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			if err := scanHeldStep(viewReader{scan: v.Scan, get: v.Get}, cache, nil, scatteredScanBudget); err != nil {
				_ = v.Close()
				t.Fatal(err)
			}
			if err := v.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if cache.phase != phaseDone {
			t.Fatalf("scan did not reach phaseDone (phase=%d)", cache.phase)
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

		cache := newHeldCache(sid, false, 0, 0, chunkEnd)
		cache.phase = phaseHeld
		// Step 1 stops at dlqLimit = scatteredScanBudget/2, before targetPos.
		v1, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		if err := scanHeldStep(viewReader{scan: v1.Scan, get: v1.Get}, cache, []ids.ObjectID{cid}, scatteredScanBudget); err != nil {
			_ = v1.Close()
			t.Fatal(err)
		}
		if err := v1.Close(); err != nil {
			t.Fatal(err)
		}
		if cache.phase != phaseHeld || cache.isHeld(targetPos) {
			t.Fatalf("after step 1 phase=%d isHeld(%d)=%t, want phaseHeld and false", cache.phase, targetPos, cache.isHeld(targetPos))
		}

		// Move targetPos from OutOfStream to DLQ between Views.
		lsn++
		applyEntry(t, m, lsn, []logentry.Mutation{
			logentry.TableDelete{Key: outKey},
			logentry.TablePut{Key: dlqKey, Value: consumerkey.EncodeConsumerHeldCount(1)},
		})

		for steps := 0; cache.phase != phaseDone && steps < 10; steps++ {
			v, err := m.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			if err := scanHeldStep(viewReader{scan: v.Scan, get: v.Get}, cache, []ids.ObjectID{cid}, scatteredScanBudget); err != nil {
				_ = v.Close()
				t.Fatal(err)
			}
			if err := v.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if cache.phase != phaseDone || !cache.isHeld(targetPos) {
			t.Fatalf("after moveHold across Views: phase=%d isHeld(%d)=%t, want phaseDone and true", cache.phase, targetPos, cache.isHeld(targetPos))
		}
	})
}

func TestRetireScatteredQueueRedriveRestartsScan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() { _ = ex.Close() })
		m := openTestMachine(t, clk, ex)

		const qid = ids.ObjectID(17)
		const targetPos = uint64(40)
		const unsettledCount = 65536 + 10
		tn := keyspace.ForTenant(1, "q")
		part, err := streamkey.EncodeStreamTenantPart(tn)
		if err != nil {
			t.Fatal(err)
		}
		var lsn logentry.LSN
		for i := 0; i < unsettledCount; i += 4000 {
			end := min(unsettledCount, i+4000)
			muts := make([]logentry.Mutation, 0, end-i+3)
			for j := i; j < end; j++ {
				// Leave seq=1 free for the redriven event so it lands behind innerResume.
				k, err := consumerkey.ConsumerUnsettledKey(qid, tn, consumerkey.BandInStream, ids.StreamSeq(j+2))
				if err != nil {
					t.Fatal(err)
				}
				muts = append(muts, logentry.TablePut{Key: k, Value: consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{Pos: 100})})
			}
			if i == 0 {
				dlqKey, err := consumerkey.ConsumerHeldPosKey(qid, tn, consumerkey.HeldByDLQ, ids.StreamPos(targetPos))
				if err != nil {
					t.Fatal(err)
				}
				muts = append(muts,
					logentry.TablePut{Key: streamkey.StreamShardMinPosKey(qid, ids.StreamPos(targetPos), streamkey.StreamOwnerConsumer(qid)), Value: part},
					logentry.TablePut{Key: consumerkey.ConsumerShardMetaKey(qid), Value: consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{})},
					logentry.TablePut{Key: dlqKey, Value: consumerkey.EncodeConsumerHeldCount(1)},
				)
			}
			lsn++
			applyEntry(t, m, lsn, muts)
		}

		cache := newHeldCache(qid, true, 0, 0, 200)
		// Step 1 records queueRedriven=0 and stops inside phaseLive before finishing BandInStream.
		v1, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		if err := scanHeldStep(viewReader{scan: v1.Scan, get: v1.Get}, cache, []ids.ObjectID{qid}, scatteredScanBudget); err != nil {
			_ = v1.Close()
			t.Fatal(err)
		}
		if err := v1.Close(); err != nil {
			t.Fatal(err)
		}
		if cache.phase != phaseLive || cache.isHeld(targetPos) {
			t.Fatalf("before redrive: phase=%d isHeld(%d)=%t, want phaseLive and false", cache.phase, targetPos, cache.isHeld(targetPos))
		}

		// Simulate Queue DLQ redrive behind innerResume (seq=1): move targetPos
		// from HeldByDLQ back into BandInStream and bump ConsumerShardMeta.RedrivenCount.
		dlqKey, err := consumerkey.ConsumerHeldPosKey(qid, tn, consumerkey.HeldByDLQ, ids.StreamPos(targetPos))
		if err != nil {
			t.Fatal(err)
		}
		unsettledKey, err := consumerkey.ConsumerUnsettledKey(qid, tn, consumerkey.BandInStream, 1)
		if err != nil {
			t.Fatal(err)
		}
		lsn++
		applyEntry(t, m, lsn, []logentry.Mutation{
			logentry.TableDelete{Key: dlqKey},
			logentry.TablePut{Key: unsettledKey, Value: consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{Pos: ids.StreamPos(targetPos)})},
			logentry.TablePut{Key: consumerkey.ConsumerShardMetaKey(qid), Value: consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{RedrivenCount: 1})},
		})

		for steps := 0; cache.phase != phaseDone && steps < 10; steps++ {
			v, err := m.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			if err := scanHeldStep(viewReader{scan: v.Scan, get: v.Get}, cache, []ids.ObjectID{qid}, scatteredScanBudget); err != nil {
				_ = v.Close()
				t.Fatal(err)
			}
			if err := v.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if cache.phase != phaseDone || !cache.isHeld(targetPos) {
			t.Fatalf("after queue redrive across Views: phase=%d isHeld(%d)=%t, want phaseDone and true", cache.phase, targetPos, cache.isHeld(targetPos))
		}
	})
}
