package clockcheck

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// unseenSpan records a contiguous slice of monotonic time earned under wallHi
// that may not yet have been observed by uptime.Tracker. isAdv marks time from
// ClockAdvance rather than real elapsed monotonic time.
type unseenSpan struct {
	dur    time.Duration
	isAdv  bool
	wallHi ids.EpochMicros
}

// clockState represents the server clock bounds during state k of a life,
// where state 0 is before any move and state k+1 is immediately after moves[k].
type clockState struct {
	pinned      bool
	wallLo      ids.EpochMicros
	wallHi      ids.EpochMicros
	shift       time.Duration
	monoAdvance time.Duration
	// startMonoLo is the earliest harness monotonic time at which the server
	// could have entered this state (used to upper-bound real elapsed time).
	startMonoLo time.Duration
	// unseenBaseD and unseen bound D for any reading schedule whose lastClock
	// lagged behind startMonoLo by up to uptimeSaveInterval of real time plus
	// any un-flushed ClockAdvance spans, tagging each span with the wall
	// ceiling under which it was earned.
	unseenBaseD ids.EpochMicros
	unseen      []unseenSpan
	// endDMax is the largest possible D at the moment this state can end.
	endDMax ids.EpochMicros
}

func (st clockState) dMaxAt(mono time.Duration, wallHi ids.EpochMicros) ids.EpochMicros {
	dt := max(0, mono-st.startMonoLo)
	ub, us := advanceUnseen(st.unseenBaseD, st.unseen, dt, 0, wallHi)
	return evalUnseen(ub, us, wallHi)
}

func appendUnseenSpan(spans []unseenSpan, dur time.Duration, isAdv bool, wallHi ids.EpochMicros) []unseenSpan {
	if dur <= 0 {
		return spans
	}
	if n := len(spans); n > 0 && spans[n-1].isAdv == isAdv && spans[n-1].wallHi == wallHi {
		spans[n-1].dur = addDurSat(spans[n-1].dur, dur)
		return spans
	}
	return append(spans, unseenSpan{dur: dur, isAdv: isAdv, wallHi: wallHi})
}

// flushWallHi returns the highest wallHi among spans overlapping real offset
// [0, limit] measured across non-advance spans from spans[0].
func flushWallHi(spans []unseenSpan, limit time.Duration) ids.EpochMicros {
	hi := spans[0].wallHi
	var realOff time.Duration
	for _, s := range spans {
		if realOff > limit {
			break
		}
		if s.wallHi > hi {
			hi = s.wallHi
		}
		if !s.isAdv {
			realOff = addDurSat(realOff, s.dur)
		}
	}
	return hi
}

func advanceUnseen(baseD ids.EpochMicros, spans []unseenSpan, realDelta, advDelta time.Duration, wallHi ids.EpochMicros) (ids.EpochMicros, []unseenSpan) {
	out := slices.Clone(spans)
	if realDelta > 0 {
		out = appendUnseenSpan(out, realDelta, false, wallHi)
	}
	var totalReal time.Duration
	for _, s := range out {
		if !s.isAdv {
			totalReal = addDurSat(totalReal, s.dur)
		}
	}
	for len(out) > 0 {
		if out[0].isAdv {
			if totalReal < uptimeSaveInterval {
				break
			}
			// An advance at real offset 0 must have been sampled by a reading
			// in [0, uptimeSaveInterval].
			baseD = advanceDMax(baseD, out[0].dur, flushWallHi(out, uptimeSaveInterval))
			out = out[1:]
			continue
		}
		if totalReal <= uptimeSaveInterval {
			break
		}
		excess := totalReal - uptimeSaveInterval
		take := min(excess, out[0].dur)
		// Any reading observing the trimmed slice [0, take] occurred at or
		// before take + uptimeSaveInterval.
		baseD = advanceDMax(baseD, take, flushWallHi(out, addDurSat(take, uptimeSaveInterval)))
		out[0].dur -= take
		totalReal -= take
		if out[0].dur == 0 {
			out = out[1:]
		}
	}
	if advDelta > 0 {
		out = appendUnseenSpan(out, advDelta, true, wallHi)
	}
	return baseD, out
}

func evalUnseen(baseD ids.EpochMicros, spans []unseenSpan, wallHi ids.EpochMicros) ids.EpochMicros {
	if len(spans) == 0 {
		return baseD
	}
	suffixHi := make([]ids.EpochMicros, len(spans))
	hi := wallHi
	for i := len(spans) - 1; i >= 0; i-- {
		if spans[i].wallHi > hi {
			hi = spans[i].wallHi
		}
		suffixHi[i] = hi
	}
	d := baseD
	for i, s := range spans {
		d = advanceDMax(d, s.dur, suffixHi[i])
	}
	return d
}

type lifeModel struct {
	life        workload.LifeClock
	states      []clockState
	initPinned  bool
	dMaxEnd     ids.EpochMicros
	monoElapsed time.Duration
}

type clockModel struct {
	enabled bool
	lives   []lifeModel
	events  []workload.EventTiming
}

// entryWindow brackets the set of (life, move-state) pairs and harness
// monotonic times at which one committed entry could have been stamped.
type entryWindow struct {
	known  bool
	lifeLo int
	lifeHi int
	// bounds is indexed by life - lifeLo when known is true. An anchored
	// commit whose candidate sends skip a life holds opt.None for that life.
	bounds []opt.Val[lifeSpan]
}

type lifeSpan struct {
	kLo    int
	kHi    int
	monoLo time.Duration
	monoHi time.Duration
	wallLo ids.EpochMicros
	wallHi ids.EpochMicros
}

func newClockModel(lives []workload.LifeClock, events []workload.EventTiming) *clockModel {
	if len(lives) == 0 {
		return &clockModel{enabled: false, events: events}
	}
	ms := make([]lifeModel, len(lives))
	var prevDMax ids.EpochMicros
	hasPrev := false
	for i, lc := range lives {
		ws := ids.EpochMicrosOf(lc.WallStart)
		we := ids.EpochMicrosOf(lc.WallEnd)
		if ws > we {
			ws, we = we, ws
		}
		initTarget, initPinned := lc.BootPinned()

		// Determine boot upper bound on D and W.
		wBootMax := we
		if initPinned {
			wBootMax = ids.EpochMicrosOf(initTarget)
		}
		var dBoot ids.EpochMicros
		switch {
		case !hasPrev:
			dBoot = wBootMax
		case lc.UptimeFilePresent:
			// An existing <data-dir>/uptime survives both clean stops and
			// SIGKILL, so the restarted process preserves D from the prior life.
			dBoot = prevDMax
		default:
			// Without <data-dir>/uptime (new, restored, cloned, or file lost),
			// node.Open initializes D = W at boot.
			dBoot = wBootMax
		}

		states := make([]clockState, len(lc.Moves)+1)
		cur := clockState{
			pinned:      false,
			wallLo:      ws,
			wallHi:      we,
			shift:       0,
			monoAdvance: 0,
			startMonoLo: 0,
			unseenBaseD: dBoot,
			endDMax:     dBoot,
		}
		if initPinned {
			t := ids.EpochMicrosOf(initTarget)
			cur = clockState{
				pinned:      true,
				wallLo:      t,
				wallHi:      t,
				shift:       0,
				monoAdvance: 0,
				startMonoLo: 0,
				unseenBaseD: dBoot,
				endDMax:     dBoot,
			}
		}
		states[0] = cur
		for j, mv := range lc.Moves {
			// Advance D across state j up to the moment move j completes.
			realBefore := max(0, mv.BeforeMono-cur.startMonoLo)
			rpcDur := max(0, mv.AfterMono-mv.BeforeMono)
			states[j].endDMax = max(states[j].endDMax, cur.dMaxAt(mv.AfterMono, cur.wallHi))

			next := cur
			next.startMonoLo = max(0, mv.AfterMono)
			var advDelta time.Duration
			switch k := mv.Kind.(type) {
			case workload.ClockSet:
				t := ids.EpochMicrosOf(k.Target)
				if wa, ok := mv.WallAfter.Get(); ok {
					t = ids.EpochMicrosOf(wa)
				}
				next.pinned = true
				next.wallLo, next.wallHi = t, t
			case workload.ClockAdvance:
				advDelta = k.By
				next.monoAdvance = addDurSat(cur.monoAdvance, k.By)
				if wa, ok := mv.WallAfter.Get(); ok {
					t := ids.EpochMicrosOf(wa)
					next.pinned = true
					next.wallLo, next.wallHi = t, t
				} else if cur.pinned {
					t := addMicrosSat(cur.wallHi, microsCeil(k.By))
					next.wallLo, next.wallHi = t, t
				} else {
					next.wallLo = addMicrosSat(cur.wallLo, microsFloor(k.By))
					next.wallHi = addMicrosSat(cur.wallHi, microsCeil(k.By))
				}
			case workload.ClockShift:
				next.pinned = false
				next.shift = addDurSat(cur.shift, k.By)
				next.wallLo = addMicrosSat(ws, microsFloor(next.shift))
				next.wallHi = addMicrosSat(we, microsCeil(next.shift))
			}
			moveWMax := max(cur.wallHi, next.wallHi)
			ub, us := advanceUnseen(cur.unseenBaseD, cur.unseen, realBefore, 0, cur.wallHi)
			ub, us = advanceUnseen(ub, us, rpcDur, advDelta, moveWMax)
			next.unseenBaseD, next.unseen = ub, us
			next.endDMax = next.dMaxAt(mv.AfterMono, moveWMax)
			states[j+1] = next
			cur = next
		}
		last := &states[len(states)-1]
		last.endDMax = max(last.endDMax, last.dMaxAt(lc.MonoElapsed, last.wallHi))

		// Preserve monotonic non-decreasing endDMax across states for safety.
		for j := 1; j < len(states); j++ {
			if states[j].endDMax < states[j-1].endDMax {
				states[j].endDMax = states[j-1].endDMax
			}
		}

		ms[i] = lifeModel{
			life:        lc,
			states:      states,
			initPinned:  initPinned,
			dMaxEnd:     states[len(states)-1].endDMax,
			monoElapsed: max(0, lc.MonoElapsed),
		}
		prevDMax = ms[i].dMaxEnd
		hasPrev = true
	}
	return &clockModel{enabled: true, lives: ms, events: events}
}

func (m *clockModel) lifeWallBounds(lm lifeModel, monoLo, monoHi time.Duration) (ids.EpochMicros, ids.EpochMicros) {
	ws := ids.EpochMicrosOf(lm.life.WallStart)
	we := ids.EpochMicrosOf(lm.life.WallEnd)
	if ws > we {
		ws, we = we, ws
	}
	if lm.monoElapsed > 0 {
		lo := min(we, addMicrosSat(ws, microsFloor(monoLo)))
		hi := min(we, addMicrosSat(ws, microsCeil(monoHi)))
		if hi < lo {
			hi = lo
		}
		return lo, hi
	}
	return ws, we
}

func (m *clockModel) eventWall(evIdx, life int) opt.Val[ids.EpochMicros] {
	if evIdx < 0 || evIdx >= len(m.events) {
		return opt.None[ids.EpochMicros]()
	}
	et := m.events[evIdx]
	if et.Life != life || et.Wall.IsZero() {
		return opt.None[ids.EpochMicros]()
	}
	return opt.Some(ids.EpochMicrosOf(et.Wall))
}

func (m *clockModel) opLifeSpan(op history.Op, life int) lifeSpan {
	lm := m.lives[life]
	kLo := m.moveCountAtOrBefore(lm, op.Invoked, true)
	monoLo := m.eventMono(op.Invoked, life, 0)
	var kHi int
	var monoHi time.Duration
	// An Unknown operation (e.g., disconnect or SIGKILL) may still commit
	// on the server after the harness records op.Ended, up to life end.
	endedKnown := op.Ended >= 0 && op.Outcome != history.Unknown
	if endedKnown {
		kHi = m.moveCountAtOrBefore(lm, op.Ended, false)
		monoHi = m.eventMono(op.Ended, life, lm.monoElapsed)
	} else {
		kHi = len(lm.life.Moves)
		monoHi = lm.monoElapsed
	}
	if kHi < kLo {
		kHi = kLo
	}
	if monoHi < monoLo {
		monoHi = monoLo
	}
	wallLo, wallHi := m.lifeWallBounds(lm, monoLo, monoHi)
	if evW, ok := m.eventWall(op.Invoked, life).Get(); ok {
		wallLo = evW
	}
	if endedKnown {
		if evW, ok := m.eventWall(op.Ended, life).Get(); ok {
			wallHi = evW
		}
	} else {
		_, lifeEndW := m.lifeWallBounds(lm, 0, lm.monoElapsed)
		wallHi = lifeEndW
	}
	if wallHi < wallLo {
		wallLo, wallHi = wallHi, wallLo
	}
	return lifeSpan{kLo: kLo, kHi: kHi, monoLo: monoLo, monoHi: monoHi, wallLo: wallLo, wallHi: wallHi}
}

func (m *clockModel) assignWindows(sid ids.ShardID, ops []history.Op, opCands [][]int, lsns []logentry.LSN, n int) []entryWindow {
	wins := make([]entryWindow, n)
	if !m.enabled || n == 0 {
		return wins
	}
	type anchor struct {
		lifeLo int
		lifeHi int
		byLife map[int]lifeSpan
	}
	anchors := make([]anchor, n)
	hasAnchor := make([]bool, n)
	for i, cands := range opCands {
		var a anchor
		found := false
		for _, opIdx := range cands {
			if opIdx < 0 || opIdx >= len(ops) || ops[opIdx].Request == nil {
				continue
			}
			op := ops[opIdx]
			// Never anchor on a Fail send or a replayed send: only a
			// non-replayed OK or Unknown send can have committed the entry.
			if op.Outcome == history.Fail || checkcore.Replayed(op) {
				continue
			}
			life := op.Request.Life
			if life < 0 || life >= len(m.lives) {
				continue
			}
			sp := m.opLifeSpan(op, life)
			if !found {
				a = anchor{
					lifeLo: life,
					lifeHi: life,
					byLife: map[int]lifeSpan{life: sp},
				}
				found = true
				continue
			}
			a.lifeLo = min(a.lifeLo, life)
			a.lifeHi = max(a.lifeHi, life)
			if prev, exists := a.byLife[life]; exists {
				a.byLife[life] = lifeSpan{
					kLo:    min(prev.kLo, sp.kLo),
					kHi:    max(prev.kHi, sp.kHi),
					monoLo: min(prev.monoLo, sp.monoLo),
					monoHi: max(prev.monoHi, sp.monoHi),
					wallLo: min(prev.wallLo, sp.wallLo),
					wallHi: max(prev.wallHi, sp.wallHi),
				}
			} else {
				a.byLife[life] = sp
			}
		}
		if found {
			anchors[i] = a
			hasAnchor[i] = true
		}
	}

	prevIdx := make([]opt.Val[int], n)
	var last opt.Val[int]
	for i := range n {
		if hasAnchor[i] {
			last = opt.Some(i)
		}
		prevIdx[i] = last
	}
	nextIdx := make([]opt.Val[int], n)
	var next opt.Val[int]
	for i := n - 1; i >= 0; i-- {
		if hasAnchor[i] {
			next = opt.Some(i)
		}
		nextIdx[i] = next
	}

	for i := range n {
		if hasAnchor[i] {
			a := anchors[i]
			bounds := make([]opt.Val[lifeSpan], a.lifeHi-a.lifeLo+1)
			for l := a.lifeLo; l <= a.lifeHi; l++ {
				if sp, ok := a.byLife[l]; ok {
					bounds[l-a.lifeLo] = opt.Some(sp)
				}
			}
			wins[i] = entryWindow{
				known:  true,
				lifeLo: a.lifeLo,
				lifeHi: a.lifeHi,
				bounds: bounds,
			}
			continue
		}
		lifeLo := 0
		if p, ok := prevIdx[i].Get(); ok {
			lifeLo = anchors[p].lifeLo
		}
		lifeHi := len(m.lives) - 1
		if nx, ok := nextIdx[i].Get(); ok {
			lifeHi = anchors[nx].lifeHi
		}
		if i < len(lsns) {
			lsn := lsns[i]
			for l, lm := range m.lives {
				endLSNs, hasEnd := lm.life.EndLSN.Get()
				if !hasEnd {
					continue
				}
				tail := endLSNs.ByShard[sid]
				if lsn > tail {
					lifeLo = max(lifeLo, l+1)
				} else {
					lifeHi = min(lifeHi, l)
				}
			}
		}
		if lifeLo >= len(m.lives) {
			lifeLo = len(m.lives) - 1
		}
		if lifeHi < lifeLo {
			lifeHi = lifeLo
		}
		bounds := make([]opt.Val[lifeSpan], lifeHi-lifeLo+1)
		for l := lifeLo; l <= lifeHi; l++ {
			lm := m.lives[l]
			sp := lifeSpan{
				kLo:    m.bootKLo(lm),
				kHi:    len(lm.life.Moves),
				monoLo: 0,
				monoHi: lm.monoElapsed,
			}
			if p, ok := prevIdx[i].Get(); ok && anchors[p].lifeLo == l {
				psp := anchors[p].byLife[l]
				sp.kLo = max(sp.kLo, psp.kLo)
				sp.monoLo = max(sp.monoLo, psp.monoLo)
			}
			if nx, ok := nextIdx[i].Get(); ok && anchors[nx].lifeHi == l {
				nsp := anchors[nx].byLife[l]
				sp.kHi = min(sp.kHi, nsp.kHi)
				sp.monoHi = min(sp.monoHi, nsp.monoHi)
			}
			if sp.kHi < sp.kLo {
				sp.kHi = sp.kLo
			}
			if sp.monoHi < sp.monoLo {
				sp.monoHi = sp.monoLo
			}
			sp.wallLo, sp.wallHi = m.lifeWallBounds(lm, sp.monoLo, sp.monoHi)
			if p, ok := prevIdx[i].Get(); ok && anchors[p].lifeLo == l {
				sp.wallLo = max(sp.wallLo, anchors[p].byLife[l].wallLo)
			}
			if nx, ok := nextIdx[i].Get(); ok && anchors[nx].lifeHi == l {
				sp.wallHi = min(sp.wallHi, anchors[nx].byLife[l].wallHi)
			}
			if sp.wallHi < sp.wallLo {
				sp.wallHi = sp.wallLo
			}
			bounds[l-lifeLo] = opt.Some(sp)
		}
		wins[i] = entryWindow{known: true, lifeLo: lifeLo, lifeHi: lifeHi, bounds: bounds}
	}
	return wins
}

func (m *clockModel) bootKLo(lm lifeModel) int {
	if lm.initPinned {
		return 1
	}
	return 0
}

// moveCountAtOrBefore returns the count of moves that definitely completed
// before evIdx (when completed is true) or could have started by evIdx (when
// completed is false).
func (m *clockModel) moveCountAtOrBefore(lm lifeModel, evIdx int, completed bool) int {
	count := 0
	for _, mv := range lm.life.Moves {
		if completed {
			if afterEv, ok := mv.AfterEvents.Get(); ok && afterEv <= evIdx {
				count++
			}
		} else {
			if mv.BeforeEvents <= evIdx {
				count++
			}
		}
	}
	if lm.initPinned && count == 0 {
		return 1
	}
	return count
}

func (m *clockModel) eventMono(evIdx, life int, fallback time.Duration) time.Duration {
	if evIdx < 0 || evIdx >= len(m.events) {
		return fallback
	}
	et := m.events[evIdx]
	if et.Life != life {
		if et.Life < life {
			return 0
		}
		return m.lives[life].monoElapsed
	}
	return max(0, et.Mono)
}

func (m *clockModel) validDate(w entryWindow, date ids.EpochMicros) bool {
	if !m.enabled || !w.known {
		return true
	}
	for l := w.lifeLo; l <= w.lifeHi; l++ {
		sp, ok := w.bounds[l-w.lifeLo].Get()
		if !ok {
			continue
		}
		lm := m.lives[l]
		for k := sp.kLo; k <= sp.kHi; k++ {
			st := lm.states[k]
			if st.pinned {
				if date >= st.wallLo && date <= st.wallHi {
					return true
				}
				continue
			}
			lo := max(st.wallLo, addMicrosSat(sp.wallLo, microsFloor(st.shift)))
			hi := min(st.wallHi, addMicrosSat(sp.wallHi, microsCeil(st.shift)))
			if hi < lo {
				lo, hi = hi, lo
			}
			if date >= lo && date <= hi {
				return true
			}
		}
	}
	return false
}

func (m *clockModel) formatWindow(sid ids.ShardID, w entryWindow, ops []history.Op, opCands []int) string {
	var b strings.Builder
	if len(opCands) > 0 {
		b.WriteString("anchor=ops[")
		for j, idx := range opCands {
			if j > 0 {
				b.WriteByte(' ')
			}
			if idx >= 0 && idx < len(ops) {
				op := ops[idx]
				life := -1
				if op.Request != nil {
					life = op.Request.Life
				}
				fmt.Fprintf(&b, "op[%d](id=%d life=%d ev=%d..%d outcome=%s)", idx, op.ID, life, op.Invoked, op.Ended, op.Outcome)
			} else {
				fmt.Fprintf(&b, "op[%d](invalid)", idx)
			}
		}
		b.WriteString("] ")
	} else {
		b.WriteString("anchor=none ")
	}
	fmt.Fprintf(&b, "lives=%d..%d", w.lifeLo, w.lifeHi)
	for l := w.lifeLo; l <= w.lifeHi; l++ {
		sp, ok := w.bounds[l-w.lifeLo].Get()
		if !ok {
			fmt.Fprintf(&b, " life[%d]{absent}", l)
			continue
		}
		lm := m.lives[l]
		endStr := "unscanned"
		if endLSNs, ok := lm.life.EndLSN.Get(); ok {
			endStr = fmt.Sprintf("%d", endLSNs.ByShard[sid])
		}
		fmt.Fprintf(&b, " life[%d]{k=%d..%d mono=%s..%s wall=%d..%d wallLife=%s..%s monoElapsed=%s initPinned=%t endLSN=%s moves=[",
			l, sp.kLo, sp.kHi, sp.monoLo, sp.monoHi, sp.wallLo, sp.wallHi,
			lm.life.WallStart.UTC().Format(time.RFC3339Nano),
			lm.life.WallEnd.UTC().Format(time.RFC3339Nano),
			lm.monoElapsed, lm.initPinned, endStr)
		for j, mv := range lm.life.Moves {
			if j > 0 {
				b.WriteString(",")
			}
			var kindStr string
			switch k := mv.Kind.(type) {
			case workload.ClockSet:
				kindStr = "set:" + k.Target.UTC().Format(time.RFC3339Nano)
			case workload.ClockAdvance:
				kindStr = "adv:" + k.By.String()
			case workload.ClockShift:
				kindStr = "shift:" + k.By.String()
			}
			afterEv := "none"
			if ae, ok := mv.AfterEvents.Get(); ok {
				afterEv = fmt.Sprintf("%d", ae)
			}
			wallAfter := "none"
			if wa, ok := mv.WallAfter.Get(); ok {
				wallAfter = wa.UTC().Format(time.RFC3339Nano)
			}
			fmt.Fprintf(&b, "%d:%s(ev=%d..%s mono=%s..%s wallAfter=%s)", j, kindStr, mv.BeforeEvents, afterEv, mv.BeforeMono, mv.AfterMono, wallAfter)
		}
		b.WriteString("]}")
	}
	return b.String()
}

func (m *clockModel) maxDeletable(w entryWindow) (dlMax ids.EpochMicros, ok bool) {
	if !m.enabled || !w.known {
		return 0, false
	}
	first := true
	for l := w.lifeLo; l <= w.lifeHi; l++ {
		sp, ok := w.bounds[l-w.lifeLo].Get()
		if !ok {
			continue
		}
		lm := m.lives[l]
		for k := sp.kLo; k <= sp.kHi; k++ {
			st := lm.states[k]
			dAtK := st.dMaxAt(sp.monoHi, st.wallHi)
			if k < len(lm.life.Moves) {
				// Cannot exceed the end of state k if move k completed earlier.
				dAtK = min(dAtK, st.endDMax)
			}
			dl := min(st.wallHi, dAtK)
			if first || dl > dlMax {
				dlMax = dl
			}
			first = false
		}
	}
	return dlMax, !first
}

func (m *clockModel) maxDeletableAtOpEnd(op history.Op) (dlMax ids.EpochMicros, ok bool) {
	if !m.enabled || op.Request == nil {
		return 0, false
	}
	life := op.Request.Life
	if life < 0 || life >= len(m.lives) {
		return 0, false
	}
	lm := m.lives[life]
	kLo := m.bootKLo(lm)
	var kHi int
	var monoHi time.Duration
	if op.Ended >= 0 {
		kHi = m.moveCountAtOrBefore(lm, op.Ended, false)
		monoHi = m.eventMono(op.Ended, life, lm.monoElapsed)
	} else {
		kHi = len(lm.life.Moves)
		monoHi = lm.monoElapsed
	}
	if kHi < kLo {
		kHi = kLo
	}
	w := entryWindow{
		known:  true,
		lifeLo: life,
		lifeHi: life,
		bounds: []opt.Val[lifeSpan]{opt.Some(lifeSpan{kLo: kLo, kHi: kHi, monoLo: 0, monoHi: monoHi})},
	}
	return m.maxDeletable(w)
}

// maxElapsedMono returns the largest monotonic elapsed duration that could have
// passed between startW and endW, accounting for ack_wait reset on restart.
func (m *clockModel) maxElapsedMono(startW, endW entryWindow) (time.Duration, bool) {
	if !m.enabled || !startW.known || !endW.known {
		return 0, false
	}
	var best time.Duration
	for el := endW.lifeLo; el <= endW.lifeHi; el++ {
		esp, ok := endW.bounds[el-endW.lifeLo].Get()
		if !ok {
			continue
		}
		elm := m.lives[el]
		endM := addDurSat(esp.monoHi, elm.states[esp.kHi].monoAdvance)
		// Restarting into a later life resets ack_wait from the new life's start.
		if startW.lifeLo < el {
			best = max(best, endM)
		}
		if el >= startW.lifeLo && el <= startW.lifeHi {
			if ssp, ok := startW.bounds[el-startW.lifeLo].Get(); ok {
				startM := addDurSat(ssp.monoLo, elm.states[ssp.kLo].monoAdvance)
				if endM > startM {
					best = max(best, endM-startM)
				}
			}
		}
	}
	return best, true
}

// minElapsedMono returns the smallest monotonic duration that definitely passed
// between two history event indices inside life.
func (m *clockModel) minElapsedMono(life, firstEv, lastEv int) (time.Duration, bool) {
	if !m.enabled || life < 0 || life >= len(m.lives) || firstEv < 0 || lastEv < firstEv {
		return 0, false
	}
	lm := m.lives[life]
	kFirstHi := m.moveCountAtOrBefore(lm, firstEv, false)
	kLastLo := m.moveCountAtOrBefore(lm, lastEv, true)
	mFirstHi := addDurSat(m.eventMono(firstEv, life, lm.monoElapsed), lm.states[kFirstHi].monoAdvance)
	mLastLo := addDurSat(m.eventMono(lastEv, life, 0), lm.states[kLastLo].monoAdvance)
	if mLastLo <= mFirstHi {
		return 0, true
	}
	return mLastLo - mFirstHi, true
}

// maxOpElapsedMono returns the largest monotonic duration that can have passed
// during op within its life.
func (m *clockModel) maxOpElapsedMono(op history.Op) (time.Duration, bool) {
	if op.Request == nil || op.Invoked < 0 {
		return 0, false
	}
	last := opt.None[int]()
	if op.Ended >= 0 {
		last = opt.Some(op.Ended)
	}
	return m.maxElapsedBetween(op.Request.Life, op.Invoked, last)
}

// maxElapsedBetween returns the largest monotonic duration that can have passed
// in life between the event first and the event last, or the end of the life
// when last holds no value. A first of -1 is the start of the life.
func (m *clockModel) maxElapsedBetween(life, first int, last opt.Val[int]) (time.Duration, bool) {
	if !m.enabled || life < 0 || life >= len(m.lives) {
		return 0, false
	}
	lm := m.lives[life]
	kFirstLo := m.moveCountAtOrBefore(lm, first, true)
	mFirstLo := addDurSat(m.eventMono(first, life, 0), lm.states[kFirstLo].monoAdvance)
	var kLastHi int
	var mLastHi time.Duration
	if ev, ok := last.Get(); ok {
		kLastHi = m.moveCountAtOrBefore(lm, ev, false)
		mLastHi = addDurSat(m.eventMono(ev, life, lm.monoElapsed), lm.states[kLastHi].monoAdvance)
	} else {
		kLastHi = len(lm.life.Moves)
		mLastHi = addDurSat(lm.monoElapsed, lm.states[kLastHi].monoAdvance)
	}
	if mLastHi <= mFirstLo {
		return 0, true
	}
	return mLastHi - mFirstLo, true
}

func advanceDMax(d ids.EpochMicros, deltaM time.Duration, w ids.EpochMicros) ids.EpochMicros {
	if deltaM <= 0 || d >= w {
		return d
	}
	gainMicros := microsCeil(deltaM)
	if gainMicros <= 0 {
		return d
	}
	diff := uint64(w) - uint64(d)
	if uint64(gainMicros) >= diff/maxGainRate+1 {
		return w
	}
	step := uint64(gainMicros) * maxGainRate
	if step >= diff {
		return w
	}
	return ids.EpochMicros(int64(uint64(d) + step))
}

func microsFloor(d time.Duration) int64 {
	q := int64(d) / int64(time.Microsecond)
	r := int64(d) % int64(time.Microsecond)
	if r < 0 {
		return q - 1
	}
	return q
}

func microsCeil(d time.Duration) int64 {
	q := int64(d) / int64(time.Microsecond)
	r := int64(d) % int64(time.Microsecond)
	if r > 0 {
		return q + 1
	}
	return q
}

func addDurSat(a, b time.Duration) time.Duration {
	if b > 0 && a > math.MaxInt64-b {
		return math.MaxInt64
	}
	if b < 0 && a < math.MinInt64-b {
		return math.MinInt64
	}
	return a + b
}

func addMicrosSat(a ids.EpochMicros, b int64) ids.EpochMicros {
	if b > 0 && int64(a) > math.MaxInt64-b {
		return ids.EpochMicros(math.MaxInt64)
	}
	if b < 0 && int64(a) < math.MinInt64-b {
		return ids.EpochMicros(math.MinInt64)
	}
	return a + ids.EpochMicros(b)
}
