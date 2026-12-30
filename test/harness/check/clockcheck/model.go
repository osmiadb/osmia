package clockcheck

import (
	"math"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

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
	// startDMax is the largest possible D at the moment this state begins.
	startDMax ids.EpochMicros
	// endDMax is the largest possible D at the moment this state can end.
	endDMax ids.EpochMicros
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
	// bounds is indexed by life - lifeLo when known is true.
	bounds []lifeSpan
}

type lifeSpan struct {
	kLo    int
	kHi    int
	monoLo time.Duration
	monoHi time.Duration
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
		initPinned := len(lc.Moves) > 0 && lc.Moves[0].BeforeEvents == 0 && lc.Moves[0].AfterEvents == 0 && lc.Moves[0].BeforeMono == 0 && lc.Moves[0].AfterMono == 0
		if initPinned {
			if _, isSet := lc.Moves[0].Kind.(workload.ClockSet); !isSet {
				initPinned = false
			}
		}

		// Determine boot upper bound on D and W.
		wBootMax := we
		if initPinned {
			if set, ok := lc.Moves[0].Kind.(workload.ClockSet); ok {
				wBootMax = ids.EpochMicrosOf(set.Target)
			}
		}
		var dBoot ids.EpochMicros
		switch {
		case !hasPrev:
			dBoot = wBootMax
		case lc.PrevKilled:
			// An unclean kill may leave no persisted uptime file, causing the
			// restarted process to initialize D = W at boot.
			dBoot = max(prevDMax, wBootMax)
		default:
			dBoot = prevDMax
		}

		states := make([]clockState, len(lc.Moves)+1)
		cur := clockState{
			pinned:      false,
			wallLo:      ws,
			wallHi:      we,
			shift:       0,
			monoAdvance: 0,
			startMonoLo: 0,
			startDMax:   dBoot,
			endDMax:     dBoot,
		}
		if initPinned {
			set := lc.Moves[0].Kind.(workload.ClockSet)
			t := ids.EpochMicrosOf(set.Target)
			cur = clockState{
				pinned:      true,
				wallLo:      t,
				wallHi:      t,
				shift:       0,
				monoAdvance: 0,
				startMonoLo: 0,
				startDMax:   dBoot,
				endDMax:     dBoot,
			}
		}
		states[0] = cur
		for j, mv := range lc.Moves {
			// Advance D across state j up to the moment move j completes.
			realBefore := max(0, mv.BeforeMono-cur.startMonoLo)
			dMid := advanceDMax(cur.startDMax, realBefore, cur.wallHi)
			states[j].endDMax = max(states[j].endDMax, advanceDMax(cur.startDMax, max(0, mv.AfterMono-cur.startMonoLo), cur.wallHi))

			next := cur
			next.startMonoLo = max(0, mv.BeforeMono)
			switch k := mv.Kind.(type) {
			case workload.ClockSet:
				t := ids.EpochMicrosOf(k.Target)
				if !mv.WallAfter.IsZero() {
					t = ids.EpochMicrosOf(mv.WallAfter)
				}
				next.pinned = true
				next.wallLo, next.wallHi = t, t
				next.startDMax = dMid
				// Allow real time overlapping the control RPC itself.
				next.endDMax = advanceDMax(dMid, max(0, mv.AfterMono-mv.BeforeMono), max(cur.wallHi, t))
			case workload.ClockAdvance:
				next.monoAdvance = addDurSat(cur.monoAdvance, k.By)
				if !mv.WallAfter.IsZero() {
					t := ids.EpochMicrosOf(mv.WallAfter)
					next.pinned = true
					next.wallLo, next.wallHi = t, t
				} else if cur.pinned {
					t := addMicrosSat(cur.wallHi, microsCeil(k.By))
					next.wallLo, next.wallHi = t, t
				} else {
					next.wallLo = addMicrosSat(cur.wallLo, microsFloor(k.By))
					next.wallHi = addMicrosSat(cur.wallHi, microsCeil(k.By))
				}
				rpcDur := max(0, mv.AfterMono-mv.BeforeMono)
				advWMax := max(cur.wallHi, next.wallHi)
				next.startDMax = advanceDMax(dMid, addDurSat(k.By, rpcDur), advWMax)
				next.startMonoLo = max(0, mv.AfterMono)
				next.endDMax = next.startDMax
			case workload.ClockShift:
				next.pinned = false
				next.shift = addDurSat(cur.shift, k.By)
				next.wallLo = addMicrosSat(ws, microsFloor(next.shift))
				next.wallHi = addMicrosSat(we, microsCeil(next.shift))
				next.startDMax = dMid
				next.endDMax = advanceDMax(dMid, max(0, mv.AfterMono-mv.BeforeMono), max(cur.wallHi, next.wallHi))
			}
			states[j+1] = next
			cur = next
		}
		last := &states[len(states)-1]
		tailDur := max(0, lc.MonoElapsed-last.startMonoLo)
		last.endDMax = max(last.endDMax, advanceDMax(last.startDMax, tailDur, last.wallHi))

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

func (m *clockModel) assignWindows(ops []history.Op, opIdxs []int, n int) []entryWindow {
	wins := make([]entryWindow, n)
	if !m.enabled || n == 0 {
		return wins
	}
	type anchor struct {
		life   int
		kLo    int
		kHi    int
		monoLo time.Duration
		monoHi time.Duration
	}
	anchors := make([]anchor, n)
	hasAnchor := make([]bool, n)
	for i, opIdx := range opIdxs {
		if opIdx < 0 || opIdx >= len(ops) || ops[opIdx].Request == nil {
			continue
		}
		op := ops[opIdx]
		life := op.Request.Life
		if life < 0 || life >= len(m.lives) {
			continue
		}
		lm := m.lives[life]
		kLo := m.moveCountAtOrBefore(lm, op.Invoked, true)
		monoLo := m.eventMono(op.Invoked, life, 0)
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
		if monoHi < monoLo {
			monoHi = monoLo
		}
		anchors[i] = anchor{life: life, kLo: kLo, kHi: kHi, monoLo: monoLo, monoHi: monoHi}
		hasAnchor[i] = true
	}

	prevIdx := make([]int, n)
	last := -1
	for i := range n {
		if hasAnchor[i] {
			last = i
		}
		prevIdx[i] = last
	}
	nextIdx := make([]int, n)
	next := -1
	for i := n - 1; i >= 0; i-- {
		if hasAnchor[i] {
			next = i
		}
		nextIdx[i] = next
	}

	for i := range n {
		if hasAnchor[i] {
			a := anchors[i]
			wins[i] = entryWindow{
				known:  true,
				lifeLo: a.life,
				lifeHi: a.life,
				bounds: []lifeSpan{{kLo: a.kLo, kHi: a.kHi, monoLo: a.monoLo, monoHi: a.monoHi}},
			}
			continue
		}
		lifeLo := 0
		if p := prevIdx[i]; p >= 0 {
			lifeLo = anchors[p].life
		}
		lifeHi := len(m.lives) - 1
		if nx := nextIdx[i]; nx >= 0 {
			lifeHi = anchors[nx].life
		}
		if lifeHi < lifeLo {
			lifeHi = lifeLo
		}
		bounds := make([]lifeSpan, lifeHi-lifeLo+1)
		for l := lifeLo; l <= lifeHi; l++ {
			lm := m.lives[l]
			sp := lifeSpan{
				kLo:    m.bootKLo(lm),
				kHi:    len(lm.life.Moves),
				monoLo: 0,
				monoHi: lm.monoElapsed,
			}
			if p := prevIdx[i]; p >= 0 && anchors[p].life == l {
				sp.kLo = max(sp.kLo, anchors[p].kLo)
				sp.monoLo = max(sp.monoLo, anchors[p].monoLo)
			}
			if nx := nextIdx[i]; nx >= 0 && anchors[nx].life == l {
				sp.kHi = min(sp.kHi, anchors[nx].kHi)
				sp.monoHi = min(sp.monoHi, anchors[nx].monoHi)
			}
			if sp.kHi < sp.kLo {
				sp.kHi = sp.kLo
			}
			if sp.monoHi < sp.monoLo {
				sp.monoHi = sp.monoLo
			}
			bounds[l-lifeLo] = sp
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
			if mv.AfterEvents <= evIdx {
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
		lm := m.lives[l]
		sp := w.bounds[l-w.lifeLo]
		for k := sp.kLo; k <= sp.kHi; k++ {
			st := lm.states[k]
			if date >= st.wallLo && date <= st.wallHi {
				return true
			}
		}
	}
	return false
}

func (m *clockModel) maxDeletable(w entryWindow) (dlMax, wMax ids.EpochMicros, ok bool) {
	if !m.enabled || !w.known {
		return 0, 0, false
	}
	first := true
	for l := w.lifeLo; l <= w.lifeHi; l++ {
		lm := m.lives[l]
		sp := w.bounds[l-w.lifeLo]
		for k := sp.kLo; k <= sp.kHi; k++ {
			st := lm.states[k]
			dAtK := advanceDMax(st.startDMax, max(0, sp.monoHi-st.startMonoLo), st.wallHi)
			if k < len(lm.life.Moves) {
				// Cannot exceed the end of state k if move k completed earlier.
				dAtK = min(dAtK, st.endDMax)
			}
			dl := min(st.wallHi, dAtK)
			if first || dl > dlMax {
				dlMax = dl
			}
			if first || st.wallHi > wMax {
				wMax = st.wallHi
			}
			first = false
		}
	}
	return dlMax, wMax, !first
}

func (m *clockModel) maxDeletableAtOpEnd(op history.Op) (dlMax, wMax ids.EpochMicros, ok bool) {
	if !m.enabled || op.Request == nil {
		return 0, 0, false
	}
	life := op.Request.Life
	if life < 0 || life >= len(m.lives) {
		return 0, 0, false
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
		bounds: []lifeSpan{{kLo: kLo, kHi: kHi, monoLo: 0, monoHi: monoHi}},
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
		elm := m.lives[el]
		esp := endW.bounds[el-endW.lifeLo]
		endM := addDurSat(esp.monoHi, elm.states[esp.kHi].monoAdvance)
		// Restarting into a later life resets ack_wait from the new life's start.
		if startW.lifeLo < el {
			best = max(best, endM)
		}
		if el >= startW.lifeLo && el <= startW.lifeHi {
			ssp := startW.bounds[el-startW.lifeLo]
			startM := addDurSat(ssp.monoLo, elm.states[ssp.kLo].monoAdvance)
			if endM > startM {
				best = max(best, endM-startM)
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
