// Package keyrange provides half-open byte-key intervals, an immutable sorted
// range set for binary-search overlap checks, and a maxLSN-augmented Interval
// B-Tree for deterministic write-range indexing.
//
// Invariants:
//   - A Range represents the half-open interval [Lower, Upper) over opaque byte
//     keys; a nil Upper denotes +infinity (after every byte slice).
//   - Range holds only the two bounds and never a reverse bitmap row filter.
//   - Set stores only non-empty ranges sorted by Lower, with reach[i] equal to
//     the maximum Upper (with nil treated as +infinity) across ranges[:i+1].
//   - Tree holds only non-empty ranges ordered strictly by Compare, deduplicated
//     by exact (Lower, Upper), with every node carrying exact minLower,
//     maxLower, hasInf, maxEnd, and maxLSN summaries over its subtree.
//   - The package performs no map iteration, wall-clock read, or randomness, so
//     all behavior is deterministic.
package keyrange

import (
	"bytes"
	"slices"
	"sort"

	"github.com/osmiadb/osmia/internal/commitrequest"
)

// Range is a half-open range of opaque byte keys [Lower, Upper). Lower is in
// the range and Upper is not; a nil Upper is after every key.
type Range struct {
	Lower, Upper []byte
}

// Of returns the two bounds of r.
func Of(r commitrequest.Range) Range {
	return Range{Lower: r.Lower, Upper: r.Upper}
}

// IsPoint reports whether r is the single-key range [Lower, Lower\x00).
func (r Range) IsPoint() bool {
	n := len(r.Lower)
	return len(r.Upper) == n+1 && r.Upper[n] == 0 && bytes.Equal(r.Upper[:n], r.Lower)
}

// Empty reports whether r holds no key.
func (r Range) Empty() bool {
	return r.Upper != nil && bytes.Compare(r.Lower, r.Upper) >= 0
}

// Size returns the byte size counted for r: len(Lower) for a point range, and
// len(Lower)+len(Upper) for any other range.
func (r Range) Size() int64 {
	if r.IsPoint() {
		return int64(len(r.Lower))
	}
	return int64(len(r.Lower) + len(r.Upper))
}

// Compare orders ranges lexicographically by (Lower, Upper), treating a nil
// Upper as greater than every finite byte slice.
func Compare(a, b Range) int {
	if c := bytes.Compare(a.Lower, b.Lower); c != 0 {
		return c
	}
	if a.Upper == nil && b.Upper == nil {
		return 0
	}
	if a.Upper == nil {
		return 1
	}
	if b.Upper == nil {
		return -1
	}
	return bytes.Compare(a.Upper, b.Upper)
}

// Set holds non-empty ranges ordered by Lower with prefix-maximum reach bounds
// for binary-search overlap checks.
type Set struct {
	ranges []commitrequest.Range
	reach  [][]byte
	size   int64
}

// NewSet builds a Set containing all non-empty ranges from ranges.
func NewSet(ranges []commitrequest.Range) *Set {
	sorted := make([]commitrequest.Range, 0, len(ranges))
	var size int64
	for _, r := range ranges {
		if k := Of(r); !k.Empty() {
			sorted = append(sorted, r)
			size += k.Size()
		}
	}
	slices.SortFunc(sorted, func(a, b commitrequest.Range) int { return bytes.Compare(a.Lower, b.Lower) })
	reach := make([][]byte, len(sorted))
	var last []byte
	for i, r := range sorted {
		if i == 0 || (last != nil && (r.Upper == nil || bytes.Compare(r.Upper, last) > 0)) {
			last = r.Upper
		}
		reach[i] = last
	}
	return &Set{ranges: sorted, reach: reach, size: size}
}

// Size returns the summed Range.Size of the non-empty ranges stored in s.
func (s *Set) Size() int64 {
	return s.size
}

// overlaps reports whether s and o share any key.
func (s *Set) overlaps(o *Set) bool {
	small, large := s, o
	if len(small.ranges) > len(large.ranges) {
		small, large = large, small
	}
	if len(small.ranges) == 0 {
		return false
	}
	return slices.ContainsFunc(small.ranges, large.Holds)
}

// Holds reports whether any range in s overlaps r.
func (s *Set) Holds(r commitrequest.Range) bool {
	i := len(s.ranges)
	if r.Upper != nil {
		i = sort.Search(len(s.ranges), func(i int) bool { return bytes.Compare(s.ranges[i].Lower, r.Upper) >= 0 })
	}
	if i == 0 {
		return false
	}
	reach := s.reach[i-1]
	return reach == nil || bytes.Compare(reach, r.Lower) > 0
}
