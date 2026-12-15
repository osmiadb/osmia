package bitmap

import (
	"slices"
	"sort"
)

// arrayContainer is a container that holds its offsets in increasing order.
type arrayContainer struct {
	values []uint16
}

func (a *arrayContainer) cardinality() int { return len(a.values) }
func (a *arrayContainer) byteSize() int64  { return sizeOfArrayStruct + int64(cap(a.values))*2 }
func (a *arrayContainer) clone() container { return &arrayContainer{values: slices.Clone(a.values)} }

func (a *arrayContainer) contains(v uint16) bool {
	_, ok := slices.BinarySearch(a.values, v)
	return ok
}

func (a *arrayContainer) add(v uint16) container {
	idx, ok := slices.BinarySearch(a.values, v)
	if ok {
		return a
	}
	if len(a.values) >= roaringMaxArrayCard {
		bs := a.toBitset()
		return bs.add(v)
	}
	a.values = slices.Insert(a.values, idx, v)
	return a
}

func (a *arrayContainer) remove(v uint16) container {
	idx, ok := slices.BinarySearch(a.values, v)
	if !ok {
		return a
	}
	a.values = slices.Delete(a.values, idx, idx+1)
	if len(a.values) == 0 {
		return nil
	}
	return a
}

func (a *arrayContainer) forEach(fn func(uint16) bool) {
	for _, v := range a.values {
		if !fn(v) {
			return
		}
	}
}

func (a *arrayContainer) forEachReverse(fn func(uint16) bool) {
	for i := len(a.values) - 1; i >= 0; i-- {
		if !fn(a.values[i]) {
			return
		}
	}
}

func (a *arrayContainer) toBitset() *bitsetContainer {
	bs := &bitsetContainer{card: len(a.values)}
	for _, v := range a.values {
		bs.words[v>>6] |= 1 << (v & 63)
	}
	return bs
}

func (a *arrayContainer) runCount() int { return countArrayRuns(a.values) }

func (a *arrayContainer) forEachRun(fn func(start, lenMinus1 uint16) bool) {
	for i := 0; i < len(a.values); {
		j := i + 1
		for j < len(a.values) && a.values[j] == a.values[j-1]+1 {
			j++
		}
		if !fn(a.values[i], a.values[j-1]-a.values[i]) {
			return
		}
		i = j
	}
}

func (a *arrayContainer) rangeCardinality(lo, hi uint16) int {
	i := sort.Search(len(a.values), func(i int) bool { return a.values[i] >= lo })
	j := sort.Search(len(a.values), func(i int) bool { return a.values[i] > hi })
	return j - i
}

func countArrayRuns(vals []uint16) int {
	if len(vals) == 0 {
		return 0
	}
	runs := 1
	for i := 1; i < len(vals); i++ {
		if vals[i] > vals[i-1]+1 {
			runs++
		}
	}
	return runs
}

func arrayToRun(vals []uint16, runs int) *runContainer {
	out := make([]run16, 0, runs)
	start := vals[0]
	prev := vals[0]
	for i := 1; i < len(vals); i++ {
		if vals[i] == prev+1 {
			prev = vals[i]
			continue
		}
		out = append(out, run16{start: start, lenMinus1: prev - start})
		start = vals[i]
		prev = vals[i]
	}
	out = append(out, run16{start: start, lenMinus1: prev - start})
	return &runContainer{runs: out}
}
