package bitmap

import (
	"slices"
	"sort"
)

// run16 is a run of offsets: its first offset and its length less 1.
type run16 struct {
	start     uint16
	lenMinus1 uint16
}

func (r run16) end() uint32 { return uint32(r.start) + uint32(r.lenMinus1) }

// runContainer is a container that holds its offsets as runs in increasing
// order, with a gap between two runs.
type runContainer struct {
	runs []run16
}

func (rc *runContainer) cardinality() int {
	n := 0
	for _, r := range rc.runs {
		n += int(r.lenMinus1) + 1
	}
	return n
}

func (rc *runContainer) byteSize() int64  { return sizeOfRunStruct + int64(cap(rc.runs))*sizeOfRun16 }
func (rc *runContainer) clone() container { return &runContainer{runs: slices.Clone(rc.runs)} }

func (rc *runContainer) contains(v uint16) bool {
	// Find first run whose end >= v.
	idx := sort.Search(len(rc.runs), func(i int) bool { return rc.runs[i].end() >= uint32(v) })
	return idx < len(rc.runs) && rc.runs[idx].start <= v
}

func (rc *runContainer) add(v uint16) container {
	v32 := uint32(v)
	idx := sort.Search(len(rc.runs), func(i int) bool { return rc.runs[i].end() >= v32 })
	if idx < len(rc.runs) && uint32(rc.runs[idx].start) <= v32 {
		return rc
	}
	mergeLeft := idx > 0 && rc.runs[idx-1].end()+1 == v32
	mergeRight := idx < len(rc.runs) && uint32(rc.runs[idx].start) == v32+1
	switch {
	case mergeLeft && mergeRight:
		newEnd := rc.runs[idx].end()
		rc.runs[idx-1].lenMinus1 = uint16(newEnd - uint32(rc.runs[idx-1].start))
		rc.runs = slices.Delete(rc.runs, idx, idx+1)
	case mergeLeft:
		rc.runs[idx-1].lenMinus1++
	case mergeRight:
		rc.runs[idx].start--
		rc.runs[idx].lenMinus1++
	default:
		rc.runs = slices.Insert(rc.runs, idx, run16{start: v, lenMinus1: 0})
	}
	return rc
}

func (rc *runContainer) remove(v uint16) container {
	v32 := uint32(v)
	idx := sort.Search(len(rc.runs), func(i int) bool { return rc.runs[i].end() >= v32 })
	if idx >= len(rc.runs) || uint32(rc.runs[idx].start) > v32 {
		return rc
	}
	r := rc.runs[idx]
	start := uint32(r.start)
	end := r.end()
	switch {
	case start == end:
		rc.runs = slices.Delete(rc.runs, idx, idx+1)
		if len(rc.runs) == 0 {
			return nil
		}
	case v32 == start:
		rc.runs[idx] = run16{start: uint16(start + 1), lenMinus1: uint16(end - (start + 1))}
	case v32 == end:
		rc.runs[idx].lenMinus1--
	default:
		left := run16{start: r.start, lenMinus1: uint16(v32 - 1 - start)}
		right := run16{start: uint16(v32 + 1), lenMinus1: uint16(end - (v32 + 1))}
		rc.runs[idx] = left
		rc.runs = slices.Insert(rc.runs, idx+1, right)
	}
	return rc
}

func (rc *runContainer) forEach(fn func(uint16) bool) {
	for _, r := range rc.runs {
		start := uint32(r.start)
		end := r.end()
		for v := start; v <= end; v++ {
			if !fn(uint16(v)) {
				return
			}
		}
	}
}

func (rc *runContainer) forEachReverse(fn func(uint16) bool) {
	for i := len(rc.runs) - 1; i >= 0; i-- {
		r := rc.runs[i]
		start := uint32(r.start)
		end := r.end()
		for v := int32(end); v >= int32(start); v-- {
			if !fn(uint16(v)) {
				return
			}
		}
	}
}

func (rc *runContainer) toBitset() *bitsetContainer {
	bs := &bitsetContainer{}
	for _, r := range rc.runs {
		end := uint16(r.end())
		setBitRange(bs.words[:], r.start, end)
		bs.card += int(r.lenMinus1) + 1
	}
	return bs
}

func (rc *runContainer) runCount() int { return len(rc.runs) }

func (rc *runContainer) forEachRun(fn func(start, lenMinus1 uint16) bool) {
	for _, r := range rc.runs {
		if !fn(r.start, r.lenMinus1) {
			return
		}
	}
}

func (rc *runContainer) rangeCardinality(lo, hi uint16) int {
	n := 0
	for _, r := range rc.runs {
		s, e := max(uint32(r.start), uint32(lo)), min(r.end(), uint32(hi))
		if s <= e {
			n += int(e-s) + 1
		}
	}
	return n
}
