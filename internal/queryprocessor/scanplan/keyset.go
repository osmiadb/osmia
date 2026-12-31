package scanplan

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"sort"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/opt"
)

// KeySet is a canonical set of non-empty, sorted, disjoint, non-adjacent
// half-open KV byte spans [Start, End) inside one key space: the whole span
// of one key or index of one table for one tenant.
//
// Callers express the three narrowing states with opt.Val[KeySet]:
//
//	unnarrowed: opt.None[KeySet]()
//	empty:      opt.Some(EmptyKeySet(space))
//	narrowed:   opt.Some(ks) with ks.IsEmpty() == false
type KeySet struct {
	space keyspace.Span
	// head holds a trimmed first span produced by ResumeAfter so the
	// immutable tail in spans can be shared without copying or mutating it.
	// When present, head is non-empty, inside space, and strictly separated
	// from spans[0] when spans is non-empty.
	head  opt.Val[keyspace.Span]
	spans []keyspace.Span
}

// EmptyKeySet returns an empty KeySet scoped to space. It panics when space
// is empty or reversed (Start >= End).
func EmptyKeySet(space keyspace.Span) KeySet {
	if !validSpan(space) {
		panic("scanplan.EmptyKeySet: key space must be non-empty")
	}
	return KeySet{space: cloneSpan(space)}
}

// KeySetOf returns the canonical KeySet inside space formed from spans.
// It returns an error when space is empty or reversed (Start >= End), or when
// any non-empty span lies outside space. Empty spans (Start >= End) are
// dropped before sorting and merging overlapping or adjacent spans.
func KeySetOf(space keyspace.Span, spans ...keyspace.Span) (KeySet, error) {
	if !validSpan(space) {
		return KeySet{}, errors.New("scanplan.KeySetOf: key space must be non-empty")
	}
	if len(spans) == 0 {
		return KeySet{space: cloneSpan(space)}, nil
	}
	kept := make([]keyspace.Span, 0, len(spans))
	for i, sp := range spans {
		if !validSpan(sp) {
			continue
		}
		if bytes.Compare(sp.Start, space.Start) < 0 || bytes.Compare(sp.End, space.End) > 0 {
			return KeySet{}, fmt.Errorf("scanplan.KeySetOf: span %d lies outside the key space", i)
		}
		kept = append(kept, cloneSpan(sp))
	}
	if len(kept) == 0 {
		return KeySet{space: cloneSpan(space)}, nil
	}
	slices.SortFunc(kept, compareSpanStart)
	merged := kept[:1]
	for _, sp := range kept[1:] {
		last := &merged[len(merged)-1]
		if bytes.Compare(sp.Start, last.End) <= 0 {
			if bytes.Compare(sp.End, last.End) > 0 {
				last.End = sp.End
			}
			continue
		}
		merged = append(merged, sp)
	}
	clear(kept[len(merged):])
	return KeySet{space: cloneSpan(space), spans: slices.Clip(merged)}, nil
}

// Space returns a clone of the key space of s, or the zero Span for a zero
// KeySet.
func (s KeySet) Space() keyspace.Span {
	return cloneSpan(s.space)
}

// IsEmpty reports whether s contains no spans.
func (s KeySet) IsEmpty() bool {
	return !s.head.IsSome() && len(s.spans) == 0
}

// Len returns the number of canonical spans in s.
func (s KeySet) Len() int {
	n := len(s.spans)
	if s.head.IsSome() {
		n++
	}
	return n
}

// Spans returns a freshly cloned slice of cloned spans in ascending order, or
// nil when s is empty.
func (s KeySet) Spans() []keyspace.Span {
	n := s.Len()
	if n == 0 {
		return nil
	}
	out := make([]keyspace.Span, 0, n)
	if h, ok := s.head.Get(); ok {
		out = append(out, cloneSpan(h))
	}
	for _, sp := range s.spans {
		out = append(out, cloneSpan(sp))
	}
	return out
}

// Each calls fn with a clone of each span in ascending order, or descending
// order when reverse is true. It stops at and returns the first non-nil error
// from fn.
func (s KeySet) Each(reverse bool, fn func(keyspace.Span) error) error {
	if reverse {
		for i := len(s.spans) - 1; i >= 0; i-- {
			if err := fn(cloneSpan(s.spans[i])); err != nil {
				return err
			}
		}
		if h, ok := s.head.Get(); ok {
			return fn(cloneSpan(h))
		}
		return nil
	}
	if h, ok := s.head.Get(); ok {
		if err := fn(cloneSpan(h)); err != nil {
			return err
		}
	}
	for _, sp := range s.spans {
		if err := fn(cloneSpan(sp)); err != nil {
			return err
		}
	}
	return nil
}

// Union returns the canonical union of s and o. It returns an error when
// either set is zero or when their key spaces differ.
func (s KeySet) Union(o KeySet) (KeySet, error) {
	if err := checkSameSpace(s, o); err != nil {
		return KeySet{}, err
	}
	if s.IsEmpty() {
		return KeySet{space: s.space, head: o.head, spans: o.spans}, nil
	}
	if o.IsEmpty() {
		return KeySet{space: s.space, head: s.head, spans: s.spans}, nil
	}
	sLen, oLen := s.Len(), o.Len()
	out := make([]keyspace.Span, 0, sLen+oLen)
	appendMerged := func(sp keyspace.Span) {
		if len(out) > 0 && bytes.Compare(sp.Start, out[len(out)-1].End) <= 0 {
			if bytes.Compare(sp.End, out[len(out)-1].End) > 0 {
				out[len(out)-1].End = sp.End
			}
			return
		}
		out = append(out, sp)
	}
	i, j := 0, 0
	for i < sLen && j < oLen {
		si, oj := s.spanAt(i), o.spanAt(j)
		if compareSpanStart(si, oj) <= 0 {
			appendMerged(si)
			i++
		} else {
			appendMerged(oj)
			j++
		}
	}
	for ; i < sLen; i++ {
		appendMerged(s.spanAt(i))
	}
	for ; j < oLen; j++ {
		appendMerged(o.spanAt(j))
	}
	return KeySet{space: s.space, spans: slices.Clip(out)}, nil
}

// Intersect returns the canonical intersection of s and o. It returns an error
// when either set is zero or when their key spaces differ.
func (s KeySet) Intersect(o KeySet) (KeySet, error) {
	if err := checkSameSpace(s, o); err != nil {
		return KeySet{}, err
	}
	if s.IsEmpty() || o.IsEmpty() {
		return KeySet{space: s.space}, nil
	}
	sLen, oLen := s.Len(), o.Len()
	var out []keyspace.Span
	i, j := 0, 0
	for i < sLen && j < oLen {
		a, b := s.spanAt(i), o.spanAt(j)
		start := a.Start
		if bytes.Compare(b.Start, start) > 0 {
			start = b.Start
		}
		end := a.End
		if bytes.Compare(b.End, end) < 0 {
			end = b.End
		}
		if bytes.Compare(start, end) < 0 {
			out = append(out, keyspace.Span{Start: start, End: end})
		}
		if bytes.Compare(a.End, b.End) < 0 {
			i++
		} else {
			j++
		}
	}
	return KeySet{space: s.space, spans: slices.Clip(out)}, nil
}

// ResumeAfter intersects s with [startKey, +inf) in O(log(s.Len())) key
// comparisons. startKey is the first key to read, not the last key read.
func (s KeySet) ResumeAfter(startKey []byte) KeySet {
	if h, ok := s.head.Get(); ok {
		if bytes.Compare(startKey, h.End) < 0 {
			if bytes.Compare(startKey, h.Start) <= 0 {
				return s
			}
			return KeySet{
				space: s.space,
				head:  opt.Some(keyspace.Span{Start: bytes.Clone(startKey), End: h.End}),
				spans: s.spans,
			}
		}
	}
	idx := resumeIndex(s.spans, startKey, bytes.Compare)
	if idx == len(s.spans) {
		return KeySet{space: s.space}
	}
	sp := s.spans[idx]
	if bytes.Compare(startKey, sp.Start) <= 0 {
		return KeySet{space: s.space, spans: s.spans[idx:]}
	}
	tail := s.spans[idx+1:]
	if len(tail) == 0 {
		tail = nil
	}
	return KeySet{
		space: s.space,
		head:  opt.Some(keyspace.Span{Start: bytes.Clone(startKey), End: sp.End}),
		spans: tail,
	}
}

func (s KeySet) spanAt(i int) keyspace.Span {
	if h, ok := s.head.Get(); ok {
		if i == 0 {
			return h
		}
		return s.spans[i-1]
	}
	return s.spans[i]
}

// resumeIndex returns the index of the first span in spans whose End is
// strictly greater than key, or len(spans) if no such span exists.
// spans must be sorted and non-overlapping.
func resumeIndex(spans []keyspace.Span, key []byte, compare func(a, b []byte) int) int {
	return sort.Search(len(spans), func(i int) bool {
		return compare(spans[i].End, key) > 0
	})
}

func checkSameSpace(a, b KeySet) error {
	if !validSpan(a.space) {
		return errors.New("scanplan: key set has no key space")
	}
	if !validSpan(b.space) {
		return errors.New("scanplan: other key set has no key space")
	}
	if !bytes.Equal(a.space.Start, b.space.Start) || !bytes.Equal(a.space.End, b.space.End) {
		return errors.New("scanplan: key sets have different key spaces")
	}
	return nil
}

func validSpan(sp keyspace.Span) bool {
	return bytes.Compare(sp.Start, sp.End) < 0
}

func cloneSpan(sp keyspace.Span) keyspace.Span {
	return keyspace.Span{
		Start: bytes.Clone(sp.Start),
		End:   bytes.Clone(sp.End),
	}
}

func compareSpanStart(a, b keyspace.Span) int {
	if c := bytes.Compare(a.Start, b.Start); c != 0 {
		return c
	}
	return bytes.Compare(a.End, b.End)
}
