package bitmap

import "math/bits"

// bitsetContainer is a container that holds one bit for each offset of its
// chunk, and the number of its set bits.
type bitsetContainer struct {
	words [roaringBitsetWords]uint64
	card  int
}

func (bs *bitsetContainer) cardinality() int { return bs.card }
func (bs *bitsetContainer) byteSize() int64  { return sizeOfBitsetStruct }

func (bs *bitsetContainer) clone() container {
	cp := *bs
	return &cp
}

func (bs *bitsetContainer) contains(v uint16) bool {
	return (bs.words[v>>6] & (1 << (v & 63))) != 0
}

func (bs *bitsetContainer) add(v uint16) container {
	mask := uint64(1) << (v & 63)
	if bs.words[v>>6]&mask == 0 {
		bs.words[v>>6] |= mask
		bs.card++
	}
	return bs
}

func (bs *bitsetContainer) remove(v uint16) container {
	mask := uint64(1) << (v & 63)
	if bs.words[v>>6]&mask == 0 {
		return bs
	}
	bs.words[v>>6] &^= mask
	bs.card--
	if bs.card == 0 {
		return nil
	}
	if bs.card <= roaringMaxArrayCard {
		return bs.toArray()
	}
	return bs
}

func (bs *bitsetContainer) toArray() *arrayContainer {
	vals := make([]uint16, 0, bs.card)
	for wi, w := range bs.words {
		base := uint16(wi << 6)
		for w != 0 {
			tz := uint16(bits.TrailingZeros64(w))
			vals = append(vals, base+tz)
			w &= w - 1
		}
	}
	return &arrayContainer{values: vals}
}

func (bs *bitsetContainer) forEach(fn func(uint16) bool) {
	for wi, w := range bs.words {
		base := uint16(wi << 6)
		for w != 0 {
			tz := uint16(bits.TrailingZeros64(w))
			if !fn(base + tz) {
				return
			}
			w &= w - 1
		}
	}
}

func (bs *bitsetContainer) forEachReverse(fn func(uint16) bool) {
	for wi := roaringBitsetWords - 1; wi >= 0; wi-- {
		w := bs.words[wi]
		base := uint16(wi << 6)
		for w != 0 {
			bit := uint16(63 - bits.LeadingZeros64(w))
			if !fn(base + bit) {
				return
			}
			w &^= uint64(1) << bit
		}
	}
}

func (bs *bitsetContainer) toBitset() *bitsetContainer {
	cp := *bs
	return &cp
}

func (bs *bitsetContainer) runCount() int {
	runs := 0
	var prev uint64
	for _, w := range bs.words {
		if w != 0 {
			starts := w &^ ((w << 1) | prev)
			runs += bits.OnesCount64(starts)
		}
		prev = w >> 63
	}
	return runs
}

func (bs *bitsetContainer) toRun(runs int) *runContainer {
	out := make([]run16, 0, runs)
	inRun := false
	var start uint16
	for wi, w := range bs.words {
		base := uint16(wi << 6)
		if w == 0 {
			if inRun {
				out = append(out, run16{start: start, lenMinus1: base - 1 - start})
				inRun = false
			}
			continue
		}
		if w == ^uint64(0) {
			if !inRun {
				start = base
				inRun = true
			}
			continue
		}
		rem := w
		bit := uint16(0)
		for bit < 64 {
			if !inRun {
				tz := uint16(bits.TrailingZeros64(rem))
				if bit+tz >= 64 {
					break
				}
				bit += tz
				rem >>= tz
				start = base + bit
				inRun = true
			} else {
				ones := uint16(bits.TrailingZeros64(^rem))
				if bit+ones >= 64 {
					break
				}
				end := base + bit + ones - 1
				out = append(out, run16{start: start, lenMinus1: end - start})
				inRun = false
				bit += ones
				rem >>= ones
			}
		}
	}
	if inRun {
		out = append(out, run16{start: start, lenMinus1: 65535 - start})
	}
	return &runContainer{runs: out}
}

func (bs *bitsetContainer) forEachRun(fn func(start, lenMinus1 uint16) bool) {
	bs.toRun(bs.runCount()).forEachRun(fn)
}

func (bs *bitsetContainer) rangeCardinality(lo, hi uint16) int {
	wLo, wHi := lo>>6, hi>>6
	loMask := ^uint64(0) << (lo & 63)
	hiMask := ^uint64(0) >> (63 - (hi & 63))
	if wLo == wHi {
		return bits.OnesCount64(bs.words[wLo] & loMask & hiMask)
	}
	n := bits.OnesCount64(bs.words[wLo]&loMask) + bits.OnesCount64(bs.words[wHi]&hiMask)
	for w := wLo + 1; w < wHi; w++ {
		n += bits.OnesCount64(bs.words[w])
	}
	return n
}
