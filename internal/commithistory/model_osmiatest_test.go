//go:build osmiatest

package commithistory

import (
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/keyrange"
)

var historyModelSeeds = flag.Int("history-model-seeds", 0, "number of seeds for TestCommitHistoryFullOracleModel (overrides OSMIA_HISTORY_MODEL_SEEDS)")

func resolveModelSeeds(t *testing.T) int {
	t.Helper()
	if *historyModelSeeds > 0 {
		return *historyModelSeeds
	}
	if raw := os.Getenv("OSMIA_HISTORY_MODEL_SEEDS"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			t.Fatalf("invalid OSMIA_HISTORY_MODEL_SEEDS=%q", raw)
		}
		return n
	}
	return 16
}

type oracleRecord struct {
	ticket            logentry.Ticket
	conflict          []Range
	backfill          []Range
	watch             []Range
	skipWatchConflict bool
}

func anyOverlapAfter(recs []oracleRecord, pick func(oracleRecord) []Range, snap logentry.LSN, read Range) bool {
	if keyrange.Of(read).Empty() {
		return false
	}
	for _, rec := range recs {
		if rec.ticket.LSN() <= snap {
			continue
		}
		for _, w := range pick(rec) {
			if overlap(w, read) {
				return true
			}
		}
	}
	return false
}

type monoFuncClock func() clock.Mono

func (f monoFuncClock) WallNow() clock.Wall {
	return clock.WallOf(time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC))
}
func (f monoFuncClock) MonoNow() clock.Mono { return f() }

// TestCommitHistoryFullOracleModel compares conflict, watchOnly, and backfill
// queries against an unbounded exact oracle across age drops, applied/pending
// shard-cap drops, late pending records overflowing the 64-ticket ring, term
// drops, and a non-monotonic jumping clock.
func TestCommitHistoryFullOracleModel(t *testing.T) {
	runCommitHistoryFullOracleModel(t, false)
}

func TestCommitHistoryFullOracleModelInPool(t *testing.T) {
	runCommitHistoryFullOracleModel(t, true)
}

func runCommitHistoryFullOracleModel(t *testing.T, pooled bool) {
	seeds := resolveModelSeeds(t)
	keyPool := []string{"\x01a", "\x01b", "\x01c", "\x01d", "\x01e", "\x08f", "\x09g"}
	genRange := func(r *rand.Rand) Range {
		lo := []byte(keyPool[r.IntN(len(keyPool))])
		switch r.IntN(5) {
		case 0:
			return Range{Lower: lo}
		case 1:
			hi := []byte(keyPool[r.IntN(len(keyPool))])
			return Range{Lower: lo, Upper: hi}
		default:
			return Point(lo)
		}
	}
	genRanges := func(r *rand.Rand, maxN int) []Range {
		n := r.IntN(maxN + 1)
		out := make([]Range, n)
		for i := range n {
			out[i] = genRange(r)
		}
		return out
	}

	var (
		seenConflictHit, seenConflictLimit, seenConflictClean int
		seenWatchChanged, seenWatchTrim, seenWatchClean       int
		seenBackfillHit, seenBackfillClean                    int
		seenLateOverflow, seenAgeDrop, seenPendingCapDrop     int
		seenAppliedCapDrop                                    int
	)

	for seed := range seeds {
		r := rand.New(rand.NewPCG(uint64(seed)+1, 0x9e3779b9))
		floor := logentry.LSN(r.IntN(3))
		budget := int64(24 + r.IntN(48))
		window := time.Duration(40+r.IntN(80)) * time.Second
		segSpan := 10 * time.Second
		now := clock.MonoFromElapsed(0)
		h := NewCommitHistory(
			floor,
			WithBudget(budget),
			WithWindow(window),
			WithSegmentSpan(segSpan),
			WithClock(func() clock.Mono { return now }),
		)
		var (
			pool      *Pool
			poolLimit int64
		)
		if pooled {
			poolLimit = int64(2000 + r.IntN(3000))
			pool = NewPool(monoFuncClock(func() clock.Mono { return now }), nil, WithPoolLimit(poolLimit), WithPoolSegmentFloor(4))
			peerA := NewCommitHistory(0, WithBudget(budget), WithWindow(window), WithSegmentSpan(segSpan))
			peerB := NewCommitHistory(0, WithBudget(budget), WithWindow(window), WithSegmentSpan(segSpan))
			pool.Add(h)
			pool.Add(peerA)
			pool.Add(peerB)
			peerA.Add(1, []Range{Point([]byte("\x01peer_a"))})
			peerB.Add(1, []Range{Point([]byte("\x01peer_b"))})
		}

		var oracle []oracleRecord
		pendingByLSN := map[logentry.LSN]oracleRecord{}
		appliedByLSN := map[logentry.LSN]oracleRecord{}
		var lateQueue []oracleRecord
		var endedTerm logentry.Term
		term := logentry.Term(1)
		nextLSN := floor
		appliedLSN := floor

		recordOracle := func(rec oracleRecord) {
			oracle = append(oracle, rec)
		}
		dropOraclePendingThrough := func(upTo logentry.LSN) {
			filtered := oracle[:0]
			for _, rec := range oracle {
				if pr, ok := pendingByLSN[rec.ticket.LSN()]; ok && rec.ticket.LSN() <= upTo && pr.ticket == rec.ticket {
					delete(pendingByLSN, rec.ticket.LSN())
					continue
				}
				filtered = append(filtered, rec)
			}
			oracle = filtered
		}

		checkQueries := func(step int) {
			t.Helper()
			if h.Size() > budget {
				t.Fatalf("seed %d step %d: Size=%d > budget=%d", seed, step, h.Size(), budget)
			}
			cLim, wLim, bLim := h.LimitedLSNs()
			for range 4 {
				low := int(floor)
				maxLSN := int(max(nextLSN, appliedLSN))
				snap := logentry.LSN(low + r.IntN(maxLSN-low+2))
				reads := genRanges(r, 3)

				// 1. Conflict check (applied conflict + pending conflict).
				cReason, _, cAbort := h.CheckConflict(floor, snap, reads)
				wantConflict := false
				for _, rd := range reads {
					if anyOverlapAfter(oracle, func(o oracleRecord) []Range { return o.conflict }, snap, rd) {
						wantConflict = true
						break
					}
				}
				switch {
				case len(reads) == 0:
					if cAbort {
						t.Fatalf("seed %d step %d: empty CheckConflict aborted: %v", seed, step, cReason)
					}
				case snap < cLim:
					if !cAbort || cReason != HistoryLimit {
						t.Fatalf("seed %d step %d snap %d < cLim %d: CheckConflict got (%v, %t), want HistoryLimit", seed, step, snap, cLim, cReason, cAbort)
					}
					seenConflictLimit++
				case cAbort:
					if cReason == Conflict {
						seenConflictHit++
					}
				default:
					if wantConflict {
						t.Fatalf("seed %d step %d snap %d cLim %d: CheckConflict answered CLEAN where oracle found conflict (reads=%+v)", seed, step, snap, cLim, reads)
					}
					seenConflictClean++
				}

				// 2. Watch check (applied conflict + applied watchOnly, never unapplied pending).
				wRes := h.CheckWatch(snap, reads)
				wantWatch := false
				for _, rd := range reads {
					if anyOverlapAfter(oracle, func(o oracleRecord) []Range {
						if o.ticket.LSN() > appliedLSN {
							return nil
						}
						if _, ok := appliedByLSN[o.ticket.LSN()]; !ok {
							return nil
						}
						if o.skipWatchConflict {
							return o.watch
						}
						return append(slices.Clone(o.conflict), o.watch...)
					}, snap, rd) {
						wantWatch = true
						break
					}
				}
				switch {
				case len(reads) == 0:
					if wRes != WatchHistoryClean {
						t.Fatalf("seed %d step %d: empty CheckWatch got %v, want Clean", seed, step, wRes)
					}
				case snap < wLim:
					if wRes != WatchHistoryTrimmed {
						t.Fatalf("seed %d step %d snap %d < wLim %d: CheckWatch got %v, want Trimmed", seed, step, snap, wLim, wRes)
					}
					seenWatchTrim++
				case wRes == WatchHistoryChanged:
					seenWatchChanged++
				case wRes == WatchHistoryTrimmed:
					seenWatchTrim++
				default:
					if wantWatch {
						t.Fatalf("seed %d step %d snap %d wLim %d: CheckWatch answered CLEAN where oracle found applied write (reads=%+v)", seed, step, snap, wLim, reads)
					}
					seenWatchClean++
				}

				// 3. Backfill check (RowOriginWrites against applied + pending backfill).
				if len(reads) > 0 {
					ans, bfAbort := h.DecideConflict(floor, nextLSN, 0, Request{
						Snapshot:        snap,
						RowOriginWrites: reads,
					})
					wantBackfill := false
					for _, rd := range reads {
						if anyOverlapAfter(oracle, func(o oracleRecord) []Range { return o.backfill }, snap, rd) {
							wantBackfill = true
							break
						}
					}
					switch {
					case snap < bLim:
						if !bfAbort || ans.Kind != BuildAgain {
							t.Fatalf("seed %d step %d snap %d < bLim %d: DecideConflict(backfill) got (%+v, %t), want BuildAgain", seed, step, snap, bLim, ans, bfAbort)
						}
						seenBackfillHit++
					case bfAbort && ans.Kind == BuildAgain:
						seenBackfillHit++
					default:
						if wantBackfill {
							t.Fatalf("seed %d step %d snap %d bLim %d: DecideConflict(backfill) answered CLEAN where oracle found backfill overlap (reads=%+v)", seed, step, snap, bLim, reads)
						}
						seenBackfillClean++
					}
				}
			}
		}

		for step := range 260 {
			// Advance clock non-monotonically (forward jumps, occasional backward jumps).
			switch r.IntN(10) {
			case 0:
				now = now.Add(-time.Duration(1+r.IntN(45)) * time.Second)
			case 1:
				now = now.Add(window + 2*segSpan)
			default:
				now = now.Add(time.Duration(r.IntN(15)) * time.Second)
			}

			switch r.IntN(10) {
			case 0:
				beforeC, _, _ := h.LimitedLSNs()
				h.Trim()
				if afterC, _, _ := h.LimitedLSNs(); afterC > beforeC {
					seenAgeDrop++
				}

			case 1, 2:
				// RecordPendingWithBackfill for a new entry.
				nextLSN++
				tk := logentry.NewTicket(term, nextLSN)
				cw := genRanges(r, 3)
				bw := genRanges(r, 3)
				beforePending := len(h.pending)
				beforeC, _, _ := h.LimitedLSNs()
				h.RecordPendingWithBackfill(tk, cw, bw)
				if afterC, _, _ := h.LimitedLSNs(); afterC > beforeC && beforePending > 0 {
					seenPendingCapDrop++
				}
				rec := oracleRecord{ticket: tk, conflict: cw, backfill: bw}
				pendingByLSN[nextLSN] = rec
				recordOracle(rec)

			case 3:
				// Apply the next unapplied pending entry (or a fresh applied entry).
				lsn := appliedLSN + 1
				if lsn > nextLSN {
					nextLSN = lsn
				}
				appliedLSN = lsn
				useTerm := term
				if pr, ok := pendingByLSN[lsn]; ok {
					useTerm = pr.ticket.Term()
				}
				tk := logentry.NewTicket(useTerm, lsn)
				ww := genRanges(r, 3)
				if pr, ok := pendingByLSN[lsn]; ok {
					ww = append(ww, pr.conflict...)
					delete(pendingByLSN, lsn)
					appliedByLSN[lsn] = oracleRecord{ticket: tk, conflict: pr.conflict, backfill: pr.backfill, watch: ww}
				} else {
					rec := oracleRecord{ticket: tk, watch: ww}
					appliedByLSN[lsn] = rec
					recordOracle(rec)
				}
				dropOraclePendingThrough(lsn)
				beforeC, beforeW, _ := h.LimitedLSNs()
				h.AddApplied(tk, ww)
				if afterC, afterW, _ := h.LimitedLSNs(); afterC > beforeC && afterW > beforeW {
					seenAppliedCapDrop++
				}

			case 4:
				// Direct apply-first batch followed later by late RecordPendingWithBackfill
				// after > appliedTailCap applies so the 64-ticket ring overflows.
				lsn := appliedLSN + 1
				if lsn > nextLSN {
					nextLSN = lsn
				}
				appliedLSN = lsn
				tk := logentry.NewTicket(term, lsn)
				cw := genRanges(r, 2)
				bw := genRanges(r, 2)
				if len(cw) == 0 {
					cw = []Range{Point([]byte("\x01a"))}
				}
				if len(bw) == 0 {
					bw = []Range{Point([]byte("\x01b"))}
				}
				ww := genRanges(r, 2)
				if pr, ok := pendingByLSN[lsn]; ok {
					ww = append(ww, pr.conflict...)
					delete(pendingByLSN, lsn)
					appliedByLSN[lsn] = oracleRecord{ticket: tk, conflict: pr.conflict, backfill: pr.backfill, watch: ww}
				} else {
					appliedByLSN[lsn] = oracleRecord{ticket: tk, watch: ww}
				}
				dropOraclePendingThrough(lsn)
				h.AddApplied(tk, ww)
				// Keep the pending writes aside to deliver late after > appliedTailCap applies.
				lateQueue = append(lateQueue, oracleRecord{ticket: tk, conflict: cw, backfill: bw, skipWatchConflict: true})
				for range appliedTailCap + 2 {
					appliedLSN++
					if appliedLSN > nextLSN {
						nextLSN = appliedLSN
					}
					dropOraclePendingThrough(appliedLSN)
					fillTk := logentry.NewTicket(term, appliedLSN)
					h.AddApplied(fillTk, nil)
					appliedByLSN[appliedLSN] = oracleRecord{ticket: fillTk}
				}
				if len(lateQueue) > 0 {
					late := lateQueue[0]
					lateQueue = lateQueue[1:]
					if late.ticket.Term() > endedTerm {
						recordOracle(late)
						beforeC, _, beforeB := h.LimitedLSNs()
						h.RecordPendingWithBackfill(late.ticket, late.conflict, late.backfill)
						afterC, _, afterB := h.LimitedLSNs()
						if afterC > beforeC || afterB > beforeB {
							seenLateOverflow++
						}
					}
				}

			case 5:
				// Direct Add of conflict writes at a new applied LSN.
				nextLSN = max(nextLSN, appliedLSN) + 1
				appliedLSN = nextLSN
				tk := logentry.NewTicket(term, appliedLSN)
				cw := genRanges(r, 3)
				beforeC, beforeW, _ := h.LimitedLSNs()
				h.Add(appliedLSN, cw)
				if afterC, afterW, _ := h.LimitedLSNs(); afterC > beforeC && afterW > beforeW {
					seenAppliedCapDrop++
				}
				rec := oracleRecord{ticket: tk, conflict: cw}
				appliedByLSN[appliedLSN] = rec
				recordOracle(rec)

			case 6:
				// Direct AddBackfill at a new applied LSN.
				nextLSN = max(nextLSN, appliedLSN) + 1
				appliedLSN = nextLSN
				tk := logentry.NewTicket(term, appliedLSN)
				bw := genRanges(r, 3)
				beforeC, beforeW, _ := h.LimitedLSNs()
				h.AddBackfill(appliedLSN, bw)
				if afterC, afterW, _ := h.LimitedLSNs(); afterC > beforeC && afterW > beforeW {
					seenAppliedCapDrop++
				}
				rec := oracleRecord{ticket: tk, backfill: bw}
				appliedByLSN[appliedLSN] = rec
				recordOracle(rec)

			case 7:
				// Force a pending segment cap drop with a large pending entry while
				// keeping the applied frontier behind it.
				nextLSN = max(nextLSN, appliedLSN) + 1
				tk := logentry.NewTicket(term, nextLSN)
				bigKey := make([]byte, budget+1)
				for i := range bigKey {
					bigKey[i] = 'p'
				}
				bigKey[0] = '\x01'
				cw := []Range{Point(bigKey)}
				bw := []Range{Point([]byte("\x01bf"))}
				h.RecordPendingWithBackfill(tk, cw, bw)
				seenPendingCapDrop++
				rec := oracleRecord{ticket: tk, conflict: cw, backfill: bw}
				pendingByLSN[nextLSN] = rec
				recordOracle(rec)

			case 8:
				// Apply-before-RecordPending within the 64-ticket ring.
				nextLSN = max(nextLSN, appliedLSN) + 1
				appliedLSN = nextLSN
				tk := logentry.NewTicket(term, appliedLSN)
				cw := genRanges(r, 2)
				bw := genRanges(r, 2)
				ww := append(genRanges(r, 2), cw...)
				dropOraclePendingThrough(appliedLSN)
				h.AddApplied(tk, ww)
				h.RecordPendingWithBackfill(tk, cw, bw)
				rec := oracleRecord{ticket: tk, conflict: cw, backfill: bw, watch: ww}
				appliedByLSN[appliedLSN] = rec
				recordOracle(rec)

			case 9:
				// End current term and advance to a new term. Remove unapplied
				// entries of the ended term from the oracle.
				oldTerm := term
				endedTerm = oldTerm
				term++
				h.DropTermPending(oldTerm)
				filtered := oracle[:0]
				for _, rec := range oracle {
					if pr, ok := pendingByLSN[rec.ticket.LSN()]; ok && pr.ticket == rec.ticket && rec.ticket.Term() == oldTerm {
						delete(pendingByLSN, rec.ticket.LSN())
						continue
					}
					filtered = append(filtered, rec)
				}
				oracle = filtered
				nextLSN = appliedLSN
			}

			checkQueries(step)
			if step%50 == 0 || step == 259 {
				if pool != nil {
					if err := pool.CheckInvariants(); err != nil {
						t.Fatalf("seed %d step %d: %v", seed, step, err)
					}
					if pool.Used() > poolLimit && h.hasDroppable.Load() {
						t.Fatalf("seed %d step %d: pool used=%d > limit=%d with droppable segments", seed, step, pool.Used(), poolLimit)
					}
				} else if err := h.CheckInvariants(); err != nil {
					t.Fatalf("seed %d step %d: %v", seed, step, err)
				}
			}
		}
		if pool != nil {
			_ = pool.Close()
		}
	}

	if seenConflictHit == 0 || seenConflictLimit == 0 || seenConflictClean == 0 ||
		seenWatchChanged == 0 || seenWatchTrim == 0 || seenWatchClean == 0 ||
		seenBackfillHit == 0 || seenBackfillClean == 0 ||
		seenAgeDrop == 0 || seenAppliedCapDrop == 0 || seenPendingCapDrop == 0 || seenLateOverflow == 0 {
		t.Fatalf("missing coverage (seeds=%d): %s", seeds, fmt.Sprintf(
			"conflict=(hit:%d lim:%d clean:%d) watch=(chg:%d trim:%d clean:%d) backfill=(hit:%d clean:%d) ageDrop=%d appliedCap=%d pendingCap=%d lateOverflow=%d",
			seenConflictHit, seenConflictLimit, seenConflictClean,
			seenWatchChanged, seenWatchTrim, seenWatchClean,
			seenBackfillHit, seenBackfillClean,
			seenAgeDrop, seenAppliedCapDrop, seenPendingCapDrop, seenLateOverflow,
		))
	}
	t.Logf("seeds=%d conflict=(hit:%d lim:%d clean:%d) watch=(chg:%d trim:%d clean:%d) backfill=(hit:%d clean:%d) ageDrop=%d appliedCap=%d pendingCap=%d lateOverflow=%d",
		seeds,
		seenConflictHit, seenConflictLimit, seenConflictClean,
		seenWatchChanged, seenWatchTrim, seenWatchClean,
		seenBackfillHit, seenBackfillClean,
		seenAgeDrop, seenAppliedCapDrop, seenPendingCapDrop, seenLateOverflow,
	)
}
