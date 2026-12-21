package access

import (
	"bytes"
	"errors"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// ClippedScan runs one LookupRange or LookupRangeReverse over span and records
// the OCC read range under src for the keys that contributed to the scan:
// the whole span when the walk completes, or a clipped prefix (forward) or
// suffix (reverse) when stopped early.
//
// Invariants:
//   - span is a half-open range [Start, End); End may be nil only for an
//     unbounded upper end.
//   - Touch clones key immediately so cursor backing buffers may be reused or
//     closed before Record runs.
//   - Widen expands the clipped bound to cover a full key span (such as a
//     bitmap value group) while staying clamped to span.
//   - Record(false) records the whole span. Record(true) records
//     [span.Start, upper) (forward) or [lower, span.End) (reverse), where
//     upper/lower is the widest bound from Touch and Widen clamped to span;
//     when neither Touch nor Widen was called, Record(true) records nothing.
//   - Stopping without calling Touch excludes the stopping key from the
//     recorded range (for example, page byte-limit cutoffs).
type ClippedScan struct {
	tx      source.ScanSource
	src     catalog.ReadSource
	span    keyspace.Span
	reverse bool
	touched opt.Val[[]byte]
	widen   opt.Val[[]byte]
}

// NewClippedScan returns a ClippedScan over span in forward or reverse order.
func NewClippedScan(tx source.ScanSource, src catalog.ReadSource, span keyspace.Span, reverse bool) ClippedScan {
	return ClippedScan{tx: tx, src: src, span: span, reverse: reverse}
}

// Touch clones key and extends the clipped bound to include key.
func (c *ClippedScan) Touch(key []byte) {
	c.touched = opt.Some(bytes.Clone(key))
}

// Widen extends the clipped bound to cover groupSpan in the scan direction.
// In forward scans, a nil groupSpan.End widens to span.End (remaining
// unbounded when span.End is nil).
func (c *ClippedScan) Widen(groupSpan keyspace.Span) {
	if !c.reverse {
		end := groupSpan.End
		if end == nil {
			end = c.span.End
		}
		if end == nil {
			c.widen = opt.Some[[]byte](nil)
			return
		}
		if cur, ok := c.widen.Get(); !ok || (cur != nil && bytes.Compare(end, cur) > 0) {
			c.widen = opt.Some(bytes.Clone(end))
		}
		return
	}
	if cur, ok := c.widen.Get(); !ok || bytes.Compare(groupSpan.Start, cur) < 0 {
		c.widen = opt.Some(bytes.Clone(groupSpan.Start))
	}
}

// Walk executes LookupRange (or LookupRangeReverse) over span without
// recording the OCC read range. Returning errPageStop from visit ends the walk
// with stopped=true and err=nil.
func (c *ClippedScan) Walk(visit func(key, value []byte) error) (stopped bool, err error) {
	if c.reverse {
		err = c.tx.LookupRangeReverse(c.span.Start, c.span.End, visit)
	} else {
		err = c.tx.LookupRange(c.span.Start, c.span.End, visit)
	}
	if errors.Is(err, errPageStop) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return false, nil
}

// Record records the full span when stopped is false, or the clipped range
// when stopped is true.
func (c *ClippedScan) Record(stopped bool) error {
	if !stopped {
		return c.tx.RecordReadRange(c.src, c.span.Start, c.span.End)
	}
	lower, upper, ok := c.StoppedBounds()
	if !ok {
		return nil
	}
	return c.tx.RecordReadRange(c.src, lower, upper)
}

// Run walks span and records either the full span or the clipped range when
// visit returns errPageStop. If visit returns another error, Run returns that
// error without recording.
func (c *ClippedScan) Run(visit func(key, value []byte) error) (stopped bool, err error) {
	stopped, err = c.Walk(visit)
	if err != nil {
		return false, err
	}
	return stopped, c.Record(stopped)
}

// StoppedBounds returns the clipped half-open range that Record(true) would
// record, or ok=false when neither Touch nor Widen produced a non-empty bound.
func (c *ClippedScan) StoppedBounds() (lower, upper []byte, ok bool) {
	if !c.reverse {
		end, hasEnd := c.widen.Get()
		if touched, has := c.touched.Get(); has {
			after := codec.KeyAfter(touched)
			if !hasEnd || (end != nil && bytes.Compare(after, end) > 0) {
				end, hasEnd = after, true
			}
		}
		if !hasEnd {
			return nil, nil, false
		}
		if end == nil || (c.span.End != nil && bytes.Compare(end, c.span.End) > 0) {
			end = c.span.End
		}
		if end == nil || bytes.Compare(c.span.Start, end) < 0 {
			return c.span.Start, end, true
		}
		return nil, nil, false
	}
	start, hasStart := c.widen.Get()
	if touched, has := c.touched.Get(); has {
		if !hasStart || bytes.Compare(touched, start) < 0 {
			start, hasStart = touched, true
		}
	}
	if !hasStart {
		return nil, nil, false
	}
	if bytes.Compare(start, c.span.Start) < 0 {
		start = c.span.Start
	}
	if c.span.End == nil || bytes.Compare(start, c.span.End) < 0 {
		return start, c.span.End, true
	}
	return nil, nil, false
}

// WalkComplementarySpans calls fn with each non-empty sub-span of bounds not
// covered by covered, in key order. bounds and each element of covered must be
// bounded half-open spans with non-nil End; covered should hold sorted,
// non-overlapping sub-spans of bounds, though overlapping or earlier entries
// are clamped forward so emitted gaps never overlap or move backward. It stops
// at the first error from fn.
func WalkComplementarySpans(bounds keyspace.Span, covered []keyspace.Span, fn func(gap keyspace.Span) error) error {
	cur := bounds.Start
	for _, cs := range covered {
		if bytes.Compare(cur, cs.Start) < 0 {
			if err := fn(keyspace.Span{Start: cur, End: cs.Start}); err != nil {
				return err
			}
		}
		if bytes.Compare(cs.End, cur) > 0 {
			cur = cs.End
		}
	}
	if bytes.Compare(cur, bounds.End) < 0 {
		return fn(keyspace.Span{Start: cur, End: bounds.End})
	}
	return nil
}
