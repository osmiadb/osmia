package bitmap

import (
	"math"
	"math/bits"
	"slices"
)

// part is what one side of a merge holds over a range of chunks: a
// container of one chunk, the full chunks of a span, or nothing.
type part struct {
	c    container
	full bool
}

// mergeCursor walks the entries of one side of a merge.
type mergeCursor struct {
	entries []containerEntry
	i       int
	// done is the number of chunks of entries[i] that the merge took.
	done uint64
}

// next returns the next chunk that the side holds, or false.
func (m *mergeCursor) next() (uint64, bool) {
	if m.i == len(m.entries) {
		return 0, false
	}
	return m.entries[m.i].high + m.done, true
}

// at returns what the side holds at the chunk at, which is at or before the
// next chunk that it holds, and for how many chunks from at it holds the
// same, at most limit.
func (m *mergeCursor) at(at, limit uint64) (part, uint64) {
	next, ok := m.next()
	switch {
	case !ok:
		return part{}, limit
	case next > at:
		return part{}, min(next-at, limit)
	}
	e := m.entries[m.i]
	if e.c != nil {
		return part{c: e.c}, 1
	}
	return part{full: true}, min(e.n-m.done, limit)
}

// skip takes the n chunks from at, when the side holds at.
func (m *mergeCursor) skip(at, n uint64) {
	if next, ok := m.next(); !ok || next > at {
		return
	}
	m.done += n
	if m.done == m.entries[m.i].end()-m.entries[m.i].high {
		m.i++
		m.done = 0
	}
}

// merge calls fn for each range of chunks from at over which neither a nor b
// changes what it holds, in the order of the chunks, and appends what fn
// returns for them: a container, nil for nothing, or full for a span of the
// n chunks.
func merge(a, b []containerEntry, fn func(x, y part) (c container, full bool)) []containerEntry {
	ca, cb := mergeCursor{entries: a}, mergeCursor{entries: b}
	out := make([]containerEntry, 0, len(a)+len(b))
	for {
		na, oka := ca.next()
		nb, okb := cb.next()
		if !oka && !okb {
			return out
		}
		at := na
		if !oka || (okb && nb < na) {
			at = nb
		}
		x, n := ca.at(at, math.MaxUint64)
		y, ny := cb.at(at, n)
		n = ny
		if x.c != nil || y.c != nil {
			n = 1
		}
		switch c, full := fn(x, y); {
		case full:
			out = appendEntry(out, containerEntry{high: at, n: n})
		case c != nil:
			out = appendEntry(out, containerEntry{high: at, c: c})
		}
		ca.skip(at, n)
		cb.skip(at, n)
	}
}

// orEntries returns the entries of the union of a and b. It can change the
// containers of a, and does not change those of b.
func orEntries(a, b []containerEntry) []containerEntry {
	return merge(a, b, func(x, y part) (container, bool) {
		switch {
		case x.full || y.full:
			return nil, true
		case x.c != nil && y.c != nil:
			return orContainers(x.c, y.c), false
		case x.c != nil:
			return x.c, false
		default:
			return y.c.clone(), false
		}
	})
}

// fullContainer returns a container that holds every offset of its chunk.
func fullContainer() container {
	return &runContainer{runs: []run16{{start: 0, lenMinus1: math.MaxUint16}}}
}

func optimizeContainer(c container) container {
	switch x := c.(type) {
	case *arrayContainer:
		runs := countArrayRuns(x.values)
		if int64(runs)*sizeOfRun16 < int64(len(x.values))*2 {
			return arrayToRun(x.values, runs)
		}
		x.values = slices.Clip(x.values)
		return x
	case *bitsetContainer:
		runs := x.runCount()
		if int64(runs)*sizeOfRun16+sizeOfRunStruct < sizeOfBitsetStruct {
			return x.toRun(runs)
		}
		return x
	case *runContainer:
		card := x.cardinality()
		runBytes := sizeOfRunStruct + int64(len(x.runs))*sizeOfRun16
		if card <= roaringMaxArrayCard {
			arrBytes := sizeOfArrayStruct + int64(card)*2
			if arrBytes < runBytes {
				vals := make([]uint16, 0, card)
				x.forEach(func(v uint16) bool {
					vals = append(vals, v)
					return true
				})
				return &arrayContainer{values: vals}
			}
		} else if sizeOfBitsetStruct < runBytes {
			return x.toBitset()
		}
		x.runs = slices.Clip(x.runs)
		return x
	default:
		return c
	}
}

func orContainers(a, b container) container {
	switch x := a.(type) {
	case *arrayContainer:
		switch y := b.(type) {
		case *arrayContainer:
			return orArrayArray(x, y)
		case *bitsetContainer:
			return orBitsetArray(y.toBitset(), x)
		case *runContainer:
			return orRunArray(y, x)
		}
	case *bitsetContainer:
		switch y := b.(type) {
		case *arrayContainer:
			return orBitsetArray(x, y)
		case *bitsetContainer:
			return orBitsetBitset(x, y)
		case *runContainer:
			return orBitsetRun(x, y)
		}
	case *runContainer:
		switch y := b.(type) {
		case *arrayContainer:
			return orRunArray(x, y)
		case *bitsetContainer:
			return orBitsetRun(y.toBitset(), x)
		case *runContainer:
			return orRunRun(x, y)
		}
	}
	// Invariant: container is implemented only by *arrayContainer,
	// *bitsetContainer, and *runContainer.
	panic("unreachable container pair")
}

func andContainers(a, b container) container {
	switch x := a.(type) {
	case *arrayContainer:
		switch y := b.(type) {
		case *arrayContainer:
			return andArrayArray(x, y)
		case *bitsetContainer:
			return andArrayBitset(x, y)
		case *runContainer:
			return andArrayRun(x, y)
		}
	case *bitsetContainer:
		switch y := b.(type) {
		case *arrayContainer:
			return andArrayBitset(y, x)
		case *bitsetContainer:
			return andBitsetBitset(x, y)
		case *runContainer:
			return andBitsetRun(x, y)
		}
	case *runContainer:
		switch y := b.(type) {
		case *arrayContainer:
			return andArrayRun(y, x)
		case *bitsetContainer:
			return andBitsetRun(y, x)
		case *runContainer:
			return andRunRun(x, y)
		}
	}
	// Invariant: container is implemented only by *arrayContainer,
	// *bitsetContainer, and *runContainer.
	panic("unreachable container pair")
}

func andNotContainers(a, b container) container {
	switch x := a.(type) {
	case *arrayContainer:
		switch y := b.(type) {
		case *arrayContainer:
			return andNotArrayArray(x, y)
		case *bitsetContainer:
			return andNotArrayBitset(x, y)
		case *runContainer:
			return andNotArrayRun(x, y)
		}
	case *bitsetContainer:
		switch y := b.(type) {
		case *arrayContainer:
			return andNotBitsetArray(x, y)
		case *bitsetContainer:
			return andNotBitsetBitset(x, y)
		case *runContainer:
			return andNotBitsetRun(x, y)
		}
	case *runContainer:
		switch y := b.(type) {
		case *arrayContainer:
			return andNotRunArray(x, y)
		case *bitsetContainer:
			return andNotBitsetBitset(x.toBitset(), y)
		case *runContainer:
			return andNotRunRun(x, y)
		}
	}
	// Invariant: container is implemented only by *arrayContainer,
	// *bitsetContainer, and *runContainer.
	panic("unreachable container pair")
}

func orArrayArray(a, b *arrayContainer) container {
	if len(a.values)+len(b.values) > roaringMaxArrayCard {
		bs := a.toBitset()
		return orBitsetArray(bs, b)
	}
	out := make([]uint16, 0, len(a.values)+len(b.values))
	i, j := 0, 0
	for i < len(a.values) && j < len(b.values) {
		av, bv := a.values[i], b.values[j]
		switch {
		case av < bv:
			out = append(out, av)
			i++
		case bv < av:
			out = append(out, bv)
			j++
		default:
			out = append(out, av)
			i++
			j++
		}
	}
	out = append(out, a.values[i:]...)
	out = append(out, b.values[j:]...)
	return &arrayContainer{values: slices.Clip(out)}
}

func orBitsetArray(bs *bitsetContainer, a *arrayContainer) container {
	for _, v := range a.values {
		mask := uint64(1) << (v & 63)
		if bs.words[v>>6]&mask == 0 {
			bs.words[v>>6] |= mask
			bs.card++
		}
	}
	return bs
}

func orBitsetBitset(a, b *bitsetContainer) container {
	card := 0
	for i := range roaringBitsetWords {
		w := a.words[i] | b.words[i]
		a.words[i] = w
		card += bits.OnesCount64(w)
	}
	a.card = card
	return a
}

func orBitsetRun(bs *bitsetContainer, rc *runContainer) container {
	for _, r := range rc.runs {
		setBitRange(bs.words[:], r.start, uint16(r.end()))
	}
	card := 0
	for _, w := range bs.words {
		card += bits.OnesCount64(w)
	}
	bs.card = card
	return bs
}

func orRunArray(rc *runContainer, a *arrayContainer) container {
	out := rc.clone().(*runContainer)
	for _, v := range a.values {
		out.add(v)
	}
	return optimizeContainer(out)
}

func orRunRun(a, b *runContainer) container {
	out := make([]run16, 0, len(a.runs)+len(b.runs))
	push := func(r run16) {
		if len(out) == 0 {
			out = append(out, r)
			return
		}
		last := &out[len(out)-1]
		if uint32(r.start) <= last.end()+1 {
			newEnd := max(last.end(), r.end())
			last.lenMinus1 = uint16(newEnd - uint32(last.start))
			return
		}
		out = append(out, r)
	}
	i, j := 0, 0
	for i < len(a.runs) && j < len(b.runs) {
		if a.runs[i].start <= b.runs[j].start {
			push(a.runs[i])
			i++
		} else {
			push(b.runs[j])
			j++
		}
	}
	for ; i < len(a.runs); i++ {
		push(a.runs[i])
	}
	for ; j < len(b.runs); j++ {
		push(b.runs[j])
	}
	return &runContainer{runs: slices.Clip(out)}
}

func andArrayArray(a, b *arrayContainer) container {
	out := make([]uint16, 0, min(len(a.values), len(b.values)))
	i, j := 0, 0
	for i < len(a.values) && j < len(b.values) {
		av, bv := a.values[i], b.values[j]
		switch {
		case av < bv:
			i++
		case bv < av:
			j++
		default:
			out = append(out, av)
			i++
			j++
		}
	}
	if len(out) == 0 {
		return nil
	}
	return &arrayContainer{values: slices.Clip(out)}
}

func andArrayBitset(a *arrayContainer, bs *bitsetContainer) container {
	out := make([]uint16, 0, len(a.values))
	for _, v := range a.values {
		if bs.contains(v) {
			out = append(out, v)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return &arrayContainer{values: slices.Clip(out)}
}

func andArrayRun(a *arrayContainer, rc *runContainer) container {
	out := make([]uint16, 0, len(a.values))
	j := 0
	for _, v := range a.values {
		v32 := uint32(v)
		for j < len(rc.runs) && rc.runs[j].end() < v32 {
			j++
		}
		if j >= len(rc.runs) {
			break
		}
		if uint32(rc.runs[j].start) <= v32 {
			out = append(out, v)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return &arrayContainer{values: slices.Clip(out)}
}

func andBitsetBitset(a, b *bitsetContainer) container {
	out := &bitsetContainer{}
	card := 0
	for i := range roaringBitsetWords {
		w := a.words[i] & b.words[i]
		out.words[i] = w
		card += bits.OnesCount64(w)
	}
	if card == 0 {
		return nil
	}
	out.card = card
	if card <= roaringMaxArrayCard {
		return out.toArray()
	}
	return out
}

func andBitsetRun(bs *bitsetContainer, rc *runContainer) container {
	out := &bitsetContainer{}
	card := 0
	for _, r := range rc.runs {
		start := r.start
		end := uint16(r.end())
		wStart := start >> 6
		wEnd := end >> 6
		loMask := ^uint64(0) << (start & 63)
		hiMask := ^uint64(0) >> (63 - (end & 63))
		if wStart == wEnd {
			w := bs.words[wStart] & (loMask & hiMask)
			before := bits.OnesCount64(out.words[wStart])
			out.words[wStart] |= w
			card += bits.OnesCount64(out.words[wStart]) - before
			continue
		}
		for wi := wStart; wi <= wEnd; wi++ {
			mask := ^uint64(0)
			switch wi {
			case wStart:
				mask = loMask
			case wEnd:
				mask = hiMask
			}
			before := bits.OnesCount64(out.words[wi])
			out.words[wi] |= bs.words[wi] & mask
			card += bits.OnesCount64(out.words[wi]) - before
		}
	}
	if card == 0 {
		return nil
	}
	out.card = card
	if card <= roaringMaxArrayCard {
		return out.toArray()
	}
	return out
}

func andRunRun(a, b *runContainer) container {
	var out []run16
	i, j := 0, 0
	for i < len(a.runs) && j < len(b.runs) {
		as, ae := uint32(a.runs[i].start), a.runs[i].end()
		bs, be := uint32(b.runs[j].start), b.runs[j].end()
		lo := max(as, bs)
		hi := min(ae, be)
		if lo <= hi {
			out = append(out, run16{start: uint16(lo), lenMinus1: uint16(hi - lo)})
		}
		if ae < be {
			i++
		} else {
			j++
		}
	}
	if len(out) == 0 {
		return nil
	}
	return optimizeContainer(&runContainer{runs: slices.Clip(out)})
}

func andNotArrayArray(a, b *arrayContainer) container {
	out := make([]uint16, 0, len(a.values))
	i, j := 0, 0
	for i < len(a.values) && j < len(b.values) {
		av, bv := a.values[i], b.values[j]
		switch {
		case av < bv:
			out = append(out, av)
			i++
		case bv < av:
			j++
		default:
			i++
			j++
		}
	}
	out = append(out, a.values[i:]...)
	if len(out) == 0 {
		return nil
	}
	return &arrayContainer{values: slices.Clip(out)}
}

func andNotArrayBitset(a *arrayContainer, bs *bitsetContainer) container {
	out := make([]uint16, 0, len(a.values))
	for _, v := range a.values {
		if !bs.contains(v) {
			out = append(out, v)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return &arrayContainer{values: slices.Clip(out)}
}

func andNotArrayRun(a *arrayContainer, rc *runContainer) container {
	out := make([]uint16, 0, len(a.values))
	j := 0
	for _, v := range a.values {
		v32 := uint32(v)
		for j < len(rc.runs) && rc.runs[j].end() < v32 {
			j++
		}
		if j < len(rc.runs) && uint32(rc.runs[j].start) <= v32 {
			continue
		}
		out = append(out, v)
	}
	if len(out) == 0 {
		return nil
	}
	return &arrayContainer{values: slices.Clip(out)}
}

func andNotBitsetArray(bs *bitsetContainer, a *arrayContainer) container {
	out := bs.toBitset()
	for _, v := range a.values {
		mask := uint64(1) << (v & 63)
		if out.words[v>>6]&mask != 0 {
			out.words[v>>6] &^= mask
			out.card--
		}
	}
	if out.card == 0 {
		return nil
	}
	if out.card <= roaringMaxArrayCard {
		return out.toArray()
	}
	return out
}

func andNotBitsetBitset(a, b *bitsetContainer) container {
	out := &bitsetContainer{}
	card := 0
	for i := range roaringBitsetWords {
		w := a.words[i] &^ b.words[i]
		out.words[i] = w
		card += bits.OnesCount64(w)
	}
	if card == 0 {
		return nil
	}
	out.card = card
	if card <= roaringMaxArrayCard {
		return out.toArray()
	}
	return out
}

func andNotBitsetRun(bs *bitsetContainer, rc *runContainer) container {
	out := bs.toBitset()
	for _, r := range rc.runs {
		start := r.start
		end := uint16(r.end())
		wStart := start >> 6
		wEnd := end >> 6
		loMask := ^uint64(0) << (start & 63)
		hiMask := ^uint64(0) >> (63 - (end & 63))
		if wStart == wEnd {
			out.words[wStart] &^= loMask & hiMask
			continue
		}
		out.words[wStart] &^= loMask
		for wi := wStart + 1; wi < wEnd; wi++ {
			out.words[wi] = 0
		}
		out.words[wEnd] &^= hiMask
	}
	card := 0
	for _, w := range out.words {
		card += bits.OnesCount64(w)
	}
	if card == 0 {
		return nil
	}
	out.card = card
	if card <= roaringMaxArrayCard {
		return out.toArray()
	}
	return out
}

func andNotRunArray(rc *runContainer, a *arrayContainer) container {
	cur := rc.clone()
	for _, v := range a.values {
		cur = cur.remove(v)
		if cur == nil {
			return nil
		}
	}
	return optimizeContainer(cur)
}

func andNotRunRun(a, b *runContainer) container {
	var out []run16
	j := 0
	for _, ar := range a.runs {
		curStart := uint32(ar.start)
		aEnd := ar.end()
		for j < len(b.runs) && b.runs[j].end() < curStart {
			j++
		}
		for k := j; k < len(b.runs) && uint32(b.runs[k].start) <= aEnd; k++ {
			bs, be := uint32(b.runs[k].start), b.runs[k].end()
			if bs > curStart {
				out = append(out, run16{start: uint16(curStart), lenMinus1: uint16(bs - 1 - curStart)})
			}
			if be >= aEnd {
				curStart = aEnd + 1
				break
			}
			curStart = be + 1
		}
		if curStart <= aEnd {
			out = append(out, run16{start: uint16(curStart), lenMinus1: uint16(aEnd - curStart)})
		}
	}
	if len(out) == 0 {
		return nil
	}
	return optimizeContainer(&runContainer{runs: slices.Clip(out)})
}
