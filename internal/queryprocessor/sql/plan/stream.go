package plan

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// A statement reads the events of a Stream by one of its two indexes: by
// sequence number, or by time. The terms of the outermost AND of WHERE that
// compare seq with a value that is fixed for the scan narrow a read by
// sequence number, and those that compare emitted_at narrow a read by time.
// The scan reads by sequence number unless only emitted_at narrows it. A
// read of every tenant, which a Query without a tenant ID makes, reads the
// whole Stream, unless WHERE has the term tenant IS NULL or tenant =
// <value>: the read is then a read of one tenant, which seq or emitted_at
// narrows. The choice never inspects the events or the values of the
// parameters.
//
// scheduled_events(<stream>) reads the scheduled events of a Stream by the
// same rules, with the indexes of the scheduled events: by sequence number,
// by emitted_at, and by visible_at when nothing narrows the read. Its row of
// EXPLAIN has the key VISIBLE_AT, and the row of a read of the visible
// events the key EVENT_SEQ.

// The names of the columns of the events that narrow the read of a Stream.
const (
	seqName       = "seq"
	emittedAtName = "emitted_at"
	tenantName    = "tenant"
)

// StreamScan gives the events of a Stream, each with the columns of
// catalog.StreamColumns, and then receipt for the scheduled events.
type StreamScan struct {
	Stream bind.Stream
	// Scheduled is true for a read of the scheduled events of the Stream,
	// and false for a read of its visible events.
	Scheduled bool
	// At is the offset of the Stream in the text of the statement.
	At int
	// ByTime is true for a read of the index by time, which Lower and Upper
	// bound by emitted_at, and false for a read by sequence number, which
	// they bound by seq. Each bound is fixed for the scan.
	ByTime       bool
	Lower, Upper []Bound
	// Pinned is true when WHERE makes a read of every tenant a read of one
	// tenant: of the events with no tenant when TenantNull is true, and
	// else of the tenant of the value of Tenant.
	Pinned     bool
	TenantNull bool
	Tenant     *bind.Expr
}

// Inputs returns no node.
func (*StreamScan) Inputs() []Node { return nil }

// Width returns the number of the columns of the events.
func (s *StreamScan) Width() int {
	if s.Scheduled {
		return catalog.ReceiptColumn + 1
	}
	return len(catalog.StreamColumns())
}

func init() {
	registerSource(func(s *bind.Stream, item bind.FromItem, at Place, ctx fromContext) Node {
		return buildStreamScan(*s, item.At, ctx.where, at)
	})
	registerSource(func(s *bind.ScheduledEvents, item bind.FromItem, at Place, ctx fromContext) Node {
		scan := buildStreamScan(s.Stream, item.At, ctx.where, at)
		scan.Scheduled = true
		scan.Stream.As = s.As
		return scan
	})
}

// buildStreamScan returns the scan of the Stream s at the offset at of the
// text, which the terms of where narrow, for the item of FROM at the place
// place.
func buildStreamScan(s bind.Stream, at int, where *bind.Expr, place Place) *StreamScan {
	scan := &StreamScan{Stream: s, At: at}
	conds := terms(where)
	if s.Every {
		scan.Pinned, scan.TenantNull, scan.Tenant = pinnedTenant(conds, place)
		if !scan.Pinned {
			return scan
		}
	}
	seqLower, seqUpper := streamBounds(conds, place, catalog.SeqColumn)
	if len(seqLower)+len(seqUpper) > 0 {
		scan.Lower, scan.Upper = seqLower, seqUpper
		return scan
	}
	timeLower, timeUpper := streamBounds(conds, place, catalog.EmittedAtColumn)
	if len(timeLower)+len(timeUpper) > 0 {
		scan.ByTime, scan.Lower, scan.Upper = true, timeLower, timeUpper
	}
	return scan
}

// pinnedTenant returns how the terms conds make a read of the events of
// every tenant, of the item of FROM at place, a read of one tenant: pinned
// is true when a term is tenant IS NULL, and then null is true, or tenant =
// <value> with a value that is fixed for the scan, which tenant is.
func pinnedTenant(conds []*bind.Expr, place Place) (pinned, null bool, tenant *bind.Expr) {
	for _, x := range conds {
		switch {
		case x.Form == bind.FormIsNull && streamColumn(x.Args[0], place, catalog.TenantColumn):
			return true, true, nil
		case x.Form == bind.FormCompare && x.Op == syntax.OpEq:
			if v, ok := compared(x, place, catalog.TenantColumn); ok {
				return true, false, v
			}
		}
	}
	return false, false, nil
}

// streamColumn reports whether x is the column pos of the events of the
// item of FROM at place.
func streamColumn(x *bind.Expr, place Place, pos int) bool {
	return x.Slot >= 0 && x.Slot-place.Offset == pos
}

// compared returns the other operand of the comparison x, when one operand
// is the column pos of the events at place and the other is fixed for the
// scan.
func compared(x *bind.Expr, place Place, pos int) (*bind.Expr, bool) {
	l, r := x.Args[0], x.Args[1]
	switch {
	case streamColumn(l, place, pos) && fixedExprs(place, r):
		return r, true
	case streamColumn(r, place, pos) && fixedExprs(place, l):
		return l, true
	}
	return nil, false
}

// streamBounds returns the bounds that the terms conds give the column pos
// of the events at place: the terms that compare the column with a value
// that is fixed for the scan, and BETWEEN.
func streamBounds(conds []*bind.Expr, place Place, pos int) (lower, upper []Bound) {
	add := func(op syntax.BinaryOp, v *bind.Expr) {
		inclusive, isLower := lowerOps[op]
		switch {
		case op == syntax.OpEq:
			lower = append(lower, Bound{Value: v, Inclusive: true})
			upper = append(upper, Bound{Value: v, Inclusive: true})
		case isLower:
			lower = append(lower, Bound{Value: v, Inclusive: inclusive})
		default:
			upper = append(upper, Bound{Value: v, Inclusive: op == syntax.OpLe})
		}
	}
	for _, x := range conds {
		switch x.Form {
		case bind.FormBetween:
			if streamColumn(x.Args[0], place, pos) && fixedExprs(place, x.Args[1:]...) {
				add(syntax.OpGe, x.Args[1])
				add(syntax.OpLe, x.Args[2])
			}
		case bind.FormCompare:
			op, ok := flipped[x.Op]
			if !ok {
				continue
			}
			if l, r := x.Args[0], x.Args[1]; streamColumn(l, place, pos) && fixedExprs(place, r) {
				add(x.Op, r)
			} else if streamColumn(r, place, pos) && fixedExprs(place, l) {
				add(op, l)
			}
		case bind.FormOther, bind.FormAnd, bind.FormOr, bind.FormNot, bind.FormIn, bind.FormIsNull,
			bind.FormHas, bind.FormHasAny, bind.FormHasAll, bind.FormInQuery, bind.FormOptional:
		}
	}
	return lower, upper
}

// StreamPage is the read of the events of a Stream by a paginated SELECT.
// The SELECT reads one tenant, or the events with no tenant.
//
// A read of the visible events in the order of seq reads the index by
// sequence number. The terms of WHERE that compare emitted_at narrow that
// read too: within one tenant, the commit gives a later event a later
// sequence number and an emitted_at that is not earlier, so the events whose
// emitted_at is in a range are the events whose seq is in a range. The read
// finds that range of seq in the index by time.
//
// A read of the scheduled events in the order of visible_at and then of seq
// reads the index of the scheduled events by visible_at, whose keys hold
// those two. The terms of WHERE do not narrow it: visible_at does not grow
// with seq.
type StreamPage struct {
	Scan *StreamScan
	// TimeLower and TimeUpper bound emitted_at, when Scan reads the visible
	// events by sequence number. When Scan reads by time, its own bounds
	// bound emitted_at.
	TimeLower, TimeUpper []Bound
	// SeqKey is the position of the item seq in the ORDER BY, and
	// VisibleKey the position of the item visible_at in the ORDER BY of a
	// read of the scheduled events, or -1.
	SeqKey, VisibleKey int
}

// streamPage returns the read of the paginated SELECT whose scan is s, whose
// WHERE is where, and whose ORDER BY, with seq at its end or before, is
// order.
func streamPage(s *StreamScan, where *bind.Expr, order []bind.SortKey) *StreamPage {
	p := &StreamPage{Scan: s, SeqKey: -1, VisibleKey: -1}
	if !s.ByTime && !s.Scheduled {
		p.TimeLower, p.TimeUpper = streamBounds(terms(where), Place{}, catalog.EmittedAtColumn)
	}
	for k, key := range order {
		switch slot := key.Value.Slot; {
		case slot == catalog.SeqColumn && p.SeqKey < 0:
			p.SeqKey = k
		case slot == catalog.VisibleAtColumn && s.Scheduled && p.VisibleKey < 0:
			p.VisibleKey = k
		}
	}
	return p
}

// keyOrder returns how the order of the index that the read takes relates
// to order: the index by sequence number of the visible events, or the
// index by visible_at of the scheduled events, whose keys hold visible_at
// and then seq. The read has one tenant, so an item tenant has one value and
// orders nothing. The order is the order of the index only when the other
// items are the items of the key of the index, in one direction.
func (p *StreamPage) keyOrder(order []bind.SortKey) KeyOrder {
	var keys []bind.SortKey
	for _, k := range order {
		if k.Value.Slot != catalog.TenantColumn {
			keys = append(keys, k)
		}
	}
	index := []int{catalog.SeqColumn}
	if p.Scan.Scheduled {
		index = []int{catalog.VisibleAtColumn, catalog.SeqColumn}
	}
	if len(keys) != len(index) {
		return NoKeyOrder
	}
	for i, k := range keys {
		if k.Value.Slot != index[i] || k.Desc != keys[0].Desc {
			return NoKeyOrder
		}
	}
	if keys[0].Desc {
		return ReverseKeyOrder
	}
	return ForwardKeyOrder
}

// ReadName returns the name of the read of the scan s, as EXPLAIN shows it.
// A scan is the source of its reads.
func (s *StreamScan) ReadName() catalog.ReadName {
	n := catalog.ReadName{ObjectType: catalog.ObjectStream, Schema: s.Stream.Schema, Object: s.Stream.Object, KeyType: catalog.KeyTypeEventSeq, Path: s.Stream.As}
	if s.Scheduled {
		n.KeyType = catalog.KeyTypeVisibleAt
	}
	switch {
	case len(s.Lower)+len(s.Upper) > 0 && s.ByTime:
		n.RangeColumns = append(n.RangeColumns, emittedAtName)
	case len(s.Lower)+len(s.Upper) > 0:
		n.RangeColumns = append(n.RangeColumns, seqName)
	}
	if s.Pinned {
		n.RangeColumns = append(n.RangeColumns, tenantName)
	}
	return n
}

// CreateStream is the plan of a CREATE STREAM.
type CreateStream struct{ bind.CreateStream }

// AlterStream is the plan of an ALTER STREAM.
type AlterStream struct{ bind.AlterStream }

// DropStream is the plan of a DROP STREAM.
type DropStream struct{ bind.DropStream }

// TruncateStream is the plan of a TRUNCATE STREAM. It reads no key and no
// range.
type TruncateStream struct{ bind.TruncateStream }

// Emit is the plan of an EMIT. Source gives the parts of each event, and
// reads the ranges of its scans.
type Emit struct {
	Subplans
	bind.Emit
	Source Node
}

// Cancel is the plan of a CANCEL. It reads the ranges of the scans of the
// subqueries of its receipt or its name. With a receipt, it reads no key of
// the event that it cancels. With a name, it reads the key of the name and
// the key of the event, as the check of the name of an EMIT reads the key
// of the name: a read of a key that no scan shows.
type Cancel struct {
	Subplans
	bind.Cancel
}

func (*CreateStream) planned()   {}
func (*AlterStream) planned()    {}
func (*DropStream) planned()     {}
func (*TruncateStream) planned() {}
func (*Emit) planned()           {}
func (*Cancel) planned()         {}
