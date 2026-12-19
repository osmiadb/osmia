package txn

import (
	"bytes"
	"errors"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

// KeySpan is the keys from a lower bound up to an upper bound: the lower
// bound is in the span, and the upper bound is not. A span with no upper
// bound holds every key from its lower bound on. The zero KeySpan has the
// empty lower bound and no upper bound, so it holds every key.
type KeySpan struct {
	lower []byte
	upper opt.Val[[]byte]
}

// errNilUpper is the failure of NewBoundedSpan for a nil upper bound.
var errNilUpper = errors.New("a bounded span of keys has a nil upper bound, which no key is before")

// NewBoundedSpan returns the span of the keys from lower up to upper. It
// fails when upper is nil: a span with no upper bound is NewUnboundedSpan.
func NewBoundedSpan(lower, upper []byte) (KeySpan, error) {
	if upper == nil {
		return KeySpan{}, errNilUpper
	}
	return KeySpan{lower: lower, upper: opt.Some(upper)}, nil
}

// NewUnboundedSpan returns the span of every key from lower on.
func NewUnboundedSpan(lower []byte) KeySpan { return KeySpan{lower: lower} }

// everyKey is the span of every key.
var everyKey = NewUnboundedSpan(nil)

// pointSpan returns the span of key alone. It does not change key.
func pointSpan(key []byte) KeySpan {
	return KeySpan{lower: key, upper: opt.Some(append(key[:len(key):len(key)], 0))}
}

// keyspaceSpan returns the span of the keys that s holds, as s.Contains
// decides them.
func keyspaceSpan(s keyspace.Span) KeySpan {
	return KeySpan{lower: s.Start, upper: opt.Some(s.End)}
}

// scanSpan returns the span from lower up to upper of a scan of the state,
// whose nil upper is after every key.
func scanSpan(lower, upper []byte) KeySpan {
	if upper == nil {
		return NewUnboundedSpan(lower)
	}
	return KeySpan{lower: lower, upper: opt.Some(upper)}
}

// spanOf returns the span from lower up to upper, or from lower on when
// upper holds none.
func spanOf(lower []byte, upper opt.Val[[]byte]) (KeySpan, error) {
	if u, ok := upper.Get(); ok {
		return NewBoundedSpan(lower, u)
	}
	return NewUnboundedSpan(lower), nil
}

// Upper returns the upper bound of s, which is not in s, and false when s
// has no upper bound.
func (s KeySpan) Upper() ([]byte, bool) { return s.upper.Get() }

// Contains reports whether key is in s.
func (s KeySpan) Contains(key []byte) bool {
	return bytes.Compare(s.lower, key) <= 0 && s.before(key)
}

// Overlaps reports whether s and o hold a key in common.
func (s KeySpan) Overlaps(o KeySpan) bool {
	return s.before(o.lower) && o.before(s.lower) && !s.empty() && !o.empty()
}

// Subsumes reports whether the bounds of s cover every key from o.lower up
// to o.upper, treating no upper bound as after every key.
func (s KeySpan) Subsumes(o KeySpan) bool {
	if bytes.Compare(s.lower, o.lower) > 0 {
		return false
	}
	su, sBounded := s.upper.Get()
	if !sBounded {
		return true
	}
	ou, oBounded := o.upper.Get()
	return oBounded && bytes.Compare(su, ou) >= 0
}

// before reports whether key is before the upper bound of s.
func (s KeySpan) before(key []byte) bool {
	u, ok := s.upper.Get()
	return !ok || bytes.Compare(key, u) < 0
}

// empty reports whether s holds no key.
func (s KeySpan) empty() bool { return !s.before(s.lower) }

// deleteRange returns the mutation that deletes the keys of s. Its nil
// Upper is the end of the keys.
func (s KeySpan) deleteRange() logentry.TableDeleteRange {
	u, _ := s.upper.Get()
	return logentry.TableDeleteRange{Lower: s.lower, Upper: u}
}

// writtenRange returns s as the range that a transaction wrote. Its nil
// Upper is the end of the keys.
func (s KeySpan) writtenRange() commitrequest.Range {
	u, _ := s.upper.Get()
	return commitrequest.Range{Lower: s.lower, Upper: u}
}
