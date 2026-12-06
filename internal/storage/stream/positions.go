package stream

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
)

// Positions is a set of positions of a stream. It holds them as runs: each
// run is the positions from a start up to an end, the runs are in
// increasing order, and no two runs overlap or touch. So each set has one
// form, and its encoding is canonical. The zero Positions is the empty set.
//
// The Store keeps the deleted positions of each stream in a Positions. The
// number of runs is at most one more than the number of the positions
// between them that are not deleted: a range of deleted positions, such as
// the positions of the retired segments and the positions below the first
// live segment, is one run however long it is.
type Positions struct {
	runs []posRun
}

// posRun is the positions from start up to end. start is in the run, and
// end is not.
type posRun struct {
	start, end uint64
}

// NewPositions returns the set of the positions of the ranges, which can
// overlap and touch. It fails when a range does not start before its end.
func NewPositions(ranges ...[2]uint64) (Positions, error) {
	var p Positions
	for _, r := range ranges {
		if r[0] >= r[1] {
			return Positions{}, fmt.Errorf("the range of positions from %d up to %d does not start before its end", r[0], r[1])
		}
		p.add(r[0], r[1])
	}
	return p, nil
}

// Empty reports whether p has no position.
func (p Positions) Empty() bool { return len(p.runs) == 0 }

// Runs returns the number of the runs of p.
func (p Positions) Runs() int { return len(p.runs) }

// Count returns the number of the positions of p.
func (p Positions) Count() uint64 {
	var n uint64
	for _, r := range p.runs {
		n += r.end - r.start
	}
	return n
}

// Max returns the end of the last run of p: the position after its highest
// position, or 0 for the empty set.
func (p Positions) Max() uint64 {
	if len(p.runs) == 0 {
		return 0
	}
	return p.runs[len(p.runs)-1].end
}

// Contains reports whether pos is in p.
func (p Positions) Contains(pos uint64) bool {
	i := p.after(pos)
	return i < len(p.runs) && p.runs[i].start <= pos
}

// after returns the index of the first run that ends after pos.
func (p Positions) after(pos uint64) int {
	return sort.Search(len(p.runs), func(i int) bool { return p.runs[i].end > pos })
}

// CountIn returns the number of the positions of p from lo up to hi.
func (p Positions) CountIn(lo, hi uint64) uint64 {
	var n uint64
	for i := p.after(lo); i < len(p.runs) && p.runs[i].start < hi; i++ {
		n += min(p.runs[i].end, hi) - max(p.runs[i].start, lo)
	}
	return n
}

// Ranges returns the runs of p as ranges, each a start and an end.
func (p Positions) Ranges() [][2]uint64 {
	out := make([][2]uint64, len(p.runs))
	for i, r := range p.runs {
		out[i] = [2]uint64{r.start, r.end}
	}
	return out
}

// Equal reports whether p and q have the same positions.
func (p Positions) Equal(q Positions) bool { return slices.Equal(p.runs, q.runs) }

// Clone returns a copy of p that a later change of p does not change.
func (p Positions) Clone() Positions { return Positions{runs: slices.Clone(p.runs)} }

// Add adds the positions from start up to end, which start before end, and
// returns the number of the positions that p did not have before.
func (p *Positions) Add(start, end uint64) uint64 {
	var n uint64
	for _, r := range p.add(start, end) {
		n += r.end - r.start
	}
	return n
}

// add adds the positions from start up to end, which start before end, and
// returns the ranges of the positions that p did not have before.
func (p *Positions) add(start, end uint64) []posRun {
	// The runs from i up to j overlap the range or touch it.
	i := sort.Search(len(p.runs), func(i int) bool { return p.runs[i].end >= start })
	j := i
	var added []posRun
	next := start
	for j < len(p.runs) && p.runs[j].start <= end {
		if r := p.runs[j]; r.start > next {
			added = append(added, posRun{next, r.start})
		}
		next = max(next, p.runs[j].end)
		j++
	}
	if next < end {
		added = append(added, posRun{next, end})
	}
	merged := posRun{start, end}
	if i < j {
		merged = posRun{min(start, p.runs[i].start), max(end, p.runs[j-1].end)}
	}
	p.runs = slices.Replace(p.runs, i, j, merged)
	return added
}

// AppendEncoding appends the encoding of p to buf: the number of runs, and
// then, for each run, the distance from the end of the run before it (or
// from 0) to its start, and its length less 1, each as an unsigned varint.
// The empty set encodes as no bytes.
func (p Positions) AppendEncoding(buf []byte) []byte {
	if len(p.runs) == 0 {
		return buf
	}
	buf = binary.AppendUvarint(buf, uint64(len(p.runs)))
	var prev uint64
	for _, r := range p.runs {
		buf = binary.AppendUvarint(buf, r.start-prev)
		buf = binary.AppendUvarint(buf, r.end-r.start-1)
		prev = r.end
	}
	return buf
}

// errNotCanonical is in the chain of the error of DecodePositions for bytes
// that AppendEncoding does not make.
var errNotCanonical = errors.New("the bytes are not the canonical encoding of a set of positions")

// DecodePositions reads bytes that AppendEncoding made. It fails when data
// is not the canonical encoding of a set: a varint is not complete or not
// minimal, the set has no run, two runs touch, a run passes the highest
// position, or bytes follow the last run.
func DecodePositions(data []byte) (Positions, error) {
	if len(data) == 0 {
		return Positions{}, nil
	}
	rest := data
	read := func() (uint64, bool) {
		v, n := binary.Uvarint(rest)
		if n <= 0 || n != len(binary.AppendUvarint(nil, v)) {
			return 0, false
		}
		rest = rest[n:]
		return v, true
	}
	count, ok := read()
	// Each run has at least two bytes.
	if !ok || count == 0 || count > uint64(len(rest))/2 {
		return Positions{}, fmt.Errorf("%w: it does not start with a valid number of runs", errNotCanonical)
	}
	p := Positions{runs: make([]posRun, 0, count)}
	var prev uint64
	for i := range count {
		gap, ok1 := read()
		length, ok2 := read()
		switch {
		case !ok1 || !ok2:
			return Positions{}, fmt.Errorf("%w: run %d is not complete", errNotCanonical, i)
		case i > 0 && gap == 0:
			return Positions{}, fmt.Errorf("%w: run %d touches the run before it", errNotCanonical, i)
		case gap > math.MaxUint64-prev || length >= math.MaxUint64-prev-gap:
			return Positions{}, fmt.Errorf("%w: run %d passes the highest position", errNotCanonical, i)
		}
		start := prev + gap
		p.runs = append(p.runs, posRun{start, start + length + 1})
		prev = start + length + 1
	}
	if len(rest) > 0 {
		return Positions{}, fmt.Errorf("%w: %d bytes follow the last run", errNotCanonical, len(rest))
	}
	return p, nil
}
