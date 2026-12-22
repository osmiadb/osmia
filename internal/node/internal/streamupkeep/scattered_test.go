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
		ranges, next, hit := unheldRanges(sr, 0, windowEnd, sliceWindow(held, 0, windowEnd), maxRetiredRanges)
		if !hit || len(ranges) != maxRetiredRanges {
			t.Fatalf("first unheldRanges = (len=%d, next=%d, hit=%t), want len=%d hit=true", len(ranges), next, hit, maxRetiredRanges)
		}
		wantNext := uint64(2 * (maxRetiredRanges + 1))
		if next != wantNext {
			t.Fatalf("first nextCursor = %d, want %d", next, wantNext)
		}

		rest, next2, hit2 := unheldRanges(sr, next, windowEnd, sliceWindow(held, next, windowEnd), maxRetiredRanges)
		if hit2 || next2 != windowEnd || len(rest) != 4 {
			t.Fatalf("second unheldRanges = (len=%d, next=%d, hit=%t), want len=4 next=%d hit=false", len(rest), next2, hit2, windowEnd)
		}

		// Exactly maxRetiredRanges disjoint gaps ending at windowEnd must report hitLimit=false.
		exactEnd := uint64(2 * maxRetiredRanges)
		exactHeld := make([]uint64, 0, maxRetiredRanges)
		for i := range maxRetiredRanges {
			exactHeld = append(exactHeld, uint64(2*i+1))
		}
		var emptyRoot stream.StreamRoot
		exactRanges, exactNext, exactHit := unheldRanges(emptyRoot, 0, exactEnd, sliceWindow(exactHeld, 0, exactEnd), maxRetiredRanges)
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
						muts = append(muts, logentry.TablePut{Key: k, Value: streamkey.EncodeStreamScheduled(streamkey.StreamScheduled{StreamEventRef: streamkey.StreamEventRef{Pos: ids.StreamPos(p), Size: 1}, Seq: ids.StreamSeq(seq)})})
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
				for ws := uint64(0); ws < end; ws += 53 {
					we := min(end, ws+53)
					held, err := collectHeldPositions(v, sid, isQueue, ws, we)
					if err != nil {
						t.Fatal(err)
					}
					ranges, next, hit := unheldRanges(sr, ws, we, held, maxRetiredRanges)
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
}

func (l *applyingLeader) Commit(_ context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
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
		if st.held != nil {
			t.Fatal("st.held populated after OCC abort at Cursor 0")
		}

		// Step 1 commits [0, scatteredWindow) and caches held positions for passEnd=initialEnd.
		st.shard.Leading = func() (shardcommit.Leader, error) { return leader, nil }
		dp1 := runStep()
		if dp1.Cursor != ids.StreamPos(scatteredWindow) {
			t.Fatalf("step 1 cursor = %d, want %d", dp1.Cursor, scatteredWindow)
		}
		cached := st.held
		if cached == nil || cached.passEnd != uint64(initialEnd) || cached.cursor != scatteredWindow {
			t.Fatalf("unexpected cache after step 1: %+v", cached)
		}

		// Step 2 reuses the exact same cached held slice for [scatteredWindow, 2*scatteredWindow).
		dp2 := runStep()
		if dp2.Cursor != ids.StreamPos(2*scatteredWindow) {
			t.Fatalf("step 2 cursor = %d, want %d", dp2.Cursor, 2*scatteredWindow)
		}
		if st.held != cached {
			t.Fatal("step 2 rebuilt heldCache instead of reusing it across windows")
		}

		// Appending past passEnd clamps step 3 to passEnd and clears st.held so the new tail is scanned.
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
			t.Fatalf("step 3 cursor = %d, want clamped passEnd %d", dp3.Cursor, initialEnd)
		}
		if st.held != nil {
			t.Fatal("step 3 did not clear heldCache upon reaching passEnd")
		}

		// ResetShard invalidates any cached heldCache on the next step.
		lsn++
		applyEntry(t, m, lsn, []logentry.Mutation{
			logentry.StreamAppend{Stream: logentry.StreamID(sid), Position: logentry.StreamPos(initialEnd + 1), Events: [][]byte{ev}},
		})
		st.held = &heldCache{
			streamID: sid,
			resetGen: st.resetGen.Load(),
			cursor:   uint64(initialEnd),
			passEnd:  uint64(initialEnd + 2),
		}
		r.ResetShard(sh.ID)
		_ = runStep()
		if st.held != nil {
			t.Fatal("st.held remained non-nil after pass completion following ResetShard")
		}
	})
}
