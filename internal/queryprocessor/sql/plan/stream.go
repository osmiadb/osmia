package plan

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// A statement reads the visible events of a Stream by one of its two
// indexes: by sequence number, or by emitted_at. The terms of the outermost
// AND of WHERE that compare _seq with a value that is fixed for the scan
// narrow a read by sequence number, and those that compare _emitted_at
// narrow a read by emitted_at. The scan reads by sequence number unless only
// _emitted_at narrows it. A read of every tenant, which a CROSS TENANT query
// makes, reads the events of each tenant whole, unless a term compares the
// column of TENANT KEY with a value that is fixed for the scan: then it
// reads the events of that tenant, which the other terms narrow as in a
// read of one tenant. The choice never inspects the events or the values of
// the parameters.
//
// scheduled_events(<stream|queue>) reads the scheduled events by the same
// rules, with the indexes of the scheduled events: by event ID for a term
// _event_id = <value>, by name for a term _name = <value>, by sequence
// number, by visible_at, and by emitted_at, in that order of preference,
// and the whole index by visible_at when nothing narrows the read. Its row
// of EXPLAIN has the key VISIBLE_AT, and the row of a read of the visible
// events the key EVENT_SEQ.

// The names of the system columns of the events that narrow a read.
var (
	seqName        = catalog.EventSystemColumns()[catalog.SeqColumn].Name
	emittedAtName  = catalog.EventSystemColumns()[catalog.EmittedAtColumn].Name
	visibleAtName  = catalog.EventSystemColumns()[catalog.VisibleAtColumn].Name
	nameName       = catalog.EventSystemColumns()[catalog.NameColumn].Name
	eventIDName    = catalog.EventSystemColumns()[catalog.EventIDColumn].Name
	seqIdent       = catalog.EventSystemColumnIdent(catalog.SeqColumn)
	emittedAtIdent = catalog.EventSystemColumnIdent(catalog.EmittedAtColumn)
	visibleAtIdent = catalog.EventSystemColumnIdent(catalog.VisibleAtColumn)
	nameIdent      = catalog.EventSystemColumnIdent(catalog.NameColumn)
	eventIDIdent   = catalog.EventSystemColumnIdent(catalog.EventIDColumn)
)

// StreamScan gives the events of a Stream or a Queue, each with the system
// columns of the read and then the columns of the events: the columns of
// catalog.EventSystemColumns, and then _receipt for the scheduled events.
type StreamScan struct {
	Stream bind.Stream
	// Scheduled is true for a read of the scheduled events, and false for a
	// read of the visible events.
	Scheduled bool
	// At is the offset of the object in the text of the statement.
	At int
	// Index is the index that the scan reads. Lower and Upper bound the
	// _seq of a read by sequence number, the _emitted_at of a read by
	// emitted_at, and the _visible_at of a read by visible_at. Key is the
	// value of the one key of a read by name or by event ID. Each is fixed
	// for the scan.
	Index        catalog.EventIndex
	Lower, Upper []scanplan.Bound[bind.EvalExpr]
	Key          opt.Val[bind.EvalExpr]
	// Tenant is the value of the column of TENANT KEY that narrows a read of
	// every tenant to the events of one tenant, or None. Tenants is the
	// TenantRange of a read of every tenant, or nil.
	Tenant  opt.Val[bind.EvalExpr]
	Tenants *TenantRange
}

// Inputs returns no node.
func (*StreamScan) Inputs() []Node { return nil }

// Width returns the number of the columns of the events.
func (s *StreamScan) Width() int {
	return s.base() + len(s.Stream.Events.Columns)
}

// base returns the number of the system columns of the read of s, which the
// columns of the events follow.
func (s *StreamScan) base() int {
	if s.Scheduled {
		return len(catalog.ScheduledSystemColumns())
	}
	return len(catalog.EventSystemColumns())
}

// buildStreamScan returns the scan of the Stream or the Queue s at the
// offset at of the text, of its scheduled events when scheduled is true,
// which the terms of where narrow, for the item of FROM at the place place.
func buildStreamScan(s bind.Stream, scheduled bool, at int, where *bind.Expr, place Place) *StreamScan {
	scan := &StreamScan{Stream: s, Scheduled: scheduled, At: at}
	if scheduled {
		scan.Index = catalog.IndexVisibleAt
	}
	conds := terms(where)
	if s.Every {
		slot, ok := tenantSlot(s.Events, scan.base()).Get()
		if !ok {
			return scan
		}
		scan.Tenants = tenantRange(conds, place, place.Offset+slot)
		if t := streamKey(conds, place, slot); t != nil {
			scan.Tenant = t.AsOptEval()
		} else {
			return scan
		}
	}
	if scheduled {
		for _, k := range []struct {
			pos   int
			index catalog.EventIndex
		}{{catalog.EventIDColumn, catalog.IndexEventID}, {catalog.NameColumn, catalog.IndexEventName}} {
			if key := streamKey(conds, place, k.pos); key != nil {
				scan.Key = key.AsOptEval()
				scan.Index = k.index
				return scan
			}
		}
	}
	ranges := []struct {
		pos   int
		index catalog.EventIndex
	}{{catalog.SeqColumn, catalog.IndexEventSeq}, {catalog.EmittedAtColumn, catalog.IndexEmittedAt}}
	if scheduled {
		ranges = []struct {
			pos   int
			index catalog.EventIndex
		}{{catalog.SeqColumn, catalog.IndexEventSeq}, {catalog.VisibleAtColumn, catalog.IndexVisibleAt}, {catalog.EmittedAtColumn, catalog.IndexEmittedAt}}
	}
	for _, r := range ranges {
		lower, upper := streamBounds(conds, place, r.pos)
		if len(lower)+len(upper) > 0 {
			scan.Index, scan.Lower, scan.Upper = r.index, lower, upper
			return scan
		}
	}
	return scan
}

// streamColumn reports whether x is the column pos of the events of the
// item of FROM at place.
func streamColumn(x *bind.Expr, place Place, pos int) bool {
	slot, ok := x.LocalSlot()
	return ok && slot-place.Offset == pos
}

// streamKey returns the value of the first term of conds that compares the
// column pos of the events at place with = to a value that is fixed for the
// scan, or nil.
func streamKey(conds []*bind.Expr, place Place, pos int) *bind.Expr {
	for _, x := range conds {
		k := bind.MatchExprForm(x.Form(), bind.ExprFormCases[*bind.Expr]{
			Compare: func(f bind.CompareForm) *bind.Expr {
				if f.Op != syntax.OpEq {
					return nil
				}
				if streamColumn(f.Left, place, pos) && fixedExprs(place, f.Right) {
					return f.Right
				}
				if streamColumn(f.Right, place, pos) && fixedExprs(place, f.Left) {
					return f.Left
				}
				return nil
			},
			Other:        func(bind.OtherForm) *bind.Expr { return nil },
			And:          func(bind.AndForm) *bind.Expr { return nil },
			Or:           func(bind.OrForm) *bind.Expr { return nil },
			Not:          func(bind.NotForm) *bind.Expr { return nil },
			Between:      func(bind.BetweenForm) *bind.Expr { return nil },
			In:           func(bind.InForm) *bind.Expr { return nil },
			IsNull:       func(bind.IsNullForm) *bind.Expr { return nil },
			Negated:      func(bind.NegatedForm) *bind.Expr { return nil },
			Has:          func(bind.HasForm) *bind.Expr { return nil },
			Optional:     func(bind.OptionalForm) *bind.Expr { return nil },
			TupleIn:      func(bind.TupleInForm) *bind.Expr { return nil },
			InQuery:      func(bind.InQueryForm) *bind.Expr { return nil },
			TupleInQuery: func(bind.TupleInQueryForm) *bind.Expr { return nil },
			Exists:       func(bind.ExistsForm) *bind.Expr { return nil },
			Subquery:     func(bind.SubqueryForm) *bind.Expr { return nil },
			Const:        func(bind.ConstLeaf) *bind.Expr { return nil },
			Param:        func(bind.ParamLeaf) *bind.Expr { return nil },
		})
		if k != nil {
			return k
		}
	}
	return nil
}

// streamBounds returns the bounds that the terms conds give the column pos
// of the events at place: the terms that compare the column with a value
// that is fixed for the scan, and BETWEEN.
func streamBounds(conds []*bind.Expr, place Place, pos int) (lower, upper []scanplan.Bound[bind.EvalExpr]) {
	add := func(op syntax.BinaryOp, v *bind.Expr) {
		inclusive, isLower := lowerOps[op]
		switch {
		case op == syntax.OpEq:
			lower = append(lower, scanplan.Bound[bind.EvalExpr]{Value: v.AsEval(), Inclusive: true})
			upper = append(upper, scanplan.Bound[bind.EvalExpr]{Value: v.AsEval(), Inclusive: true})
		case isLower:
			lower = append(lower, scanplan.Bound[bind.EvalExpr]{Value: v.AsEval(), Inclusive: inclusive})
		default:
			upper = append(upper, scanplan.Bound[bind.EvalExpr]{Value: v.AsEval(), Inclusive: op == syntax.OpLe})
		}
	}
	for _, x := range conds {
		bind.MatchExprForm(x.Form(), bind.ExprFormCases[struct{}]{
			Between: func(f bind.BetweenForm) struct{} {
				if streamColumn(f.X, place, pos) && fixedExprs(place, f.Low, f.High) {
					add(syntax.OpGe, f.Low)
					add(syntax.OpLe, f.High)
				}
				return struct{}{}
			},
			Compare: func(f bind.CompareForm) struct{} {
				op, ok := flipped[f.Op]
				if !ok {
					return struct{}{}
				}
				if streamColumn(f.Left, place, pos) && fixedExprs(place, f.Right) {
					add(f.Op, f.Right)
				} else if streamColumn(f.Right, place, pos) && fixedExprs(place, f.Left) {
					add(op, f.Left)
				}
				return struct{}{}
			},
			Other:        func(bind.OtherForm) struct{} { return struct{}{} },
			And:          func(bind.AndForm) struct{} { return struct{}{} },
			Or:           func(bind.OrForm) struct{} { return struct{}{} },
			Not:          func(bind.NotForm) struct{} { return struct{}{} },
			In:           func(bind.InForm) struct{} { return struct{}{} },
			IsNull:       func(bind.IsNullForm) struct{} { return struct{}{} },
			Negated:      func(bind.NegatedForm) struct{} { return struct{}{} },
			Has:          func(bind.HasForm) struct{} { return struct{}{} },
			Optional:     func(bind.OptionalForm) struct{} { return struct{}{} },
			TupleIn:      func(bind.TupleInForm) struct{} { return struct{}{} },
			InQuery:      func(bind.InQueryForm) struct{} { return struct{}{} },
			TupleInQuery: func(bind.TupleInQueryForm) struct{} { return struct{}{} },
			Exists:       func(bind.ExistsForm) struct{} { return struct{}{} },
			Subquery:     func(bind.SubqueryForm) struct{} { return struct{}{} },
			Const:        func(bind.ConstLeaf) struct{} { return struct{}{} },
			Param:        func(bind.ParamLeaf) struct{} { return struct{}{} },
		})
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
// those two. The terms of WHERE that compare visible_at narrow it, whatever
// index Scan takes; the other terms do not: neither seq nor emitted_at
// grows with visible_at.
type StreamPage struct {
	Scan *StreamScan
	// TimeLower and TimeUpper bound emitted_at, when Scan reads the visible
	// events by sequence number, and visible_at, when Scan reads the
	// scheduled events. When Scan reads the visible events by time, its own
	// bounds bound emitted_at.
	TimeLower, TimeUpper []scanplan.Bound[bind.EvalExpr]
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
	switch {
	case s.Scheduled:
		p.TimeLower, p.TimeUpper = streamBounds(terms(where), Place{}, catalog.VisibleAtColumn)
	case s.Index == catalog.IndexEventSeq:
		p.TimeLower, p.TimeUpper = streamBounds(terms(where), Place{}, catalog.EmittedAtColumn)
	}
	for k, key := range order {
		slot, ok := key.Value.LocalSlot()
		if !ok {
			continue
		}
		switch {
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
// and then seq. The read has one tenant, so an item of the column of TENANT
// KEY has one value and orders nothing. The order is the order of the index
// only when the other items are the items of the key of the index, in one
// direction.
func (p *StreamPage) keyOrder(order []bind.SortKey) KeyOrder {
	keys := orderBesideTenant(order, tenantSlot(p.Scan.Stream.Events, p.Scan.base()))
	index := []int{catalog.SeqColumn}
	if p.Scan.Scheduled {
		index = []int{catalog.VisibleAtColumn, catalog.SeqColumn}
	}
	if len(keys) != len(index) {
		return NoKeyOrder
	}
	for i, k := range keys {
		slot, ok := k.Value.LocalSlot()
		if !ok || slot != index[i] || k.Desc != keys[0].Desc {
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
	n := catalog.ReadName{ObjectType: s.Stream.ObjectType(), FullIdent: s.Stream.NameIdent, Schema: s.Stream.Schema, Object: s.Stream.Object, KeyType: catalog.KeyTypeEventSeq, Path: s.Stream.As, PathIdent: s.Stream.AsIdent}
	if s.Scheduled {
		n.KeyType = catalog.KeyTypeVisibleAt
	}
	if s.Tenant.IsSome() {
		e := s.Stream.Events
		pos, _ := e.ColumnIndex(e.TenantColumn)
		n.RangeColumns = append(n.RangeColumns, e.Columns[pos].Name)
		n.RangeColumnIdents = append(n.RangeColumnIdents, dberr.IdentOf(e.Columns[pos]))
	}
	switch {
	case s.Index == catalog.IndexEventID:
		n.RangeColumns = append(n.RangeColumns, eventIDName)
		n.RangeColumnIdents = append(n.RangeColumnIdents, eventIDIdent)
	case s.Index == catalog.IndexEventName:
		n.RangeColumns = append(n.RangeColumns, nameName)
		n.RangeColumnIdents = append(n.RangeColumnIdents, nameIdent)
	case len(s.Lower)+len(s.Upper) == 0:
	case s.Index == catalog.IndexEmittedAt:
		n.RangeColumns = append(n.RangeColumns, emittedAtName)
		n.RangeColumnIdents = append(n.RangeColumnIdents, emittedAtIdent)
	case s.Index == catalog.IndexVisibleAt:
		n.RangeColumns = append(n.RangeColumns, visibleAtName)
		n.RangeColumnIdents = append(n.RangeColumnIdents, visibleAtIdent)
	default:
		n.RangeColumns = append(n.RangeColumns, seqName)
		n.RangeColumnIdents = append(n.RangeColumnIdents, seqIdent)
	}
	return n
}

// CreateEvent is the plan of a CREATE EVENT.
type CreateEvent struct{ bind.CreateEvent }

// AlterEvent is the plan of an ALTER EVENT.
type AlterEvent struct{ bind.AlterEvent }

// DropEvent is the plan of a DROP EVENT.
type DropEvent struct{ bind.DropEvent }

// TruncateEvent is the plan of a TRUNCATE EVENT. It reads no key and no range.
type TruncateEvent struct{ bind.TruncateEvent }

// EmitEvent is the plan of a synchronous EMIT INTO an EVENT append-only fact log.
type EmitEvent struct {
	Subplans
	Event       bind.Event
	Checks      []bind.Check
	Targets     []int
	HeadersPos  opt.Val[int]
	FillsTenant bool
	Defaults    []bind.ColumnExpr
	Generated   []bind.ColumnExpr
	Input       EmitInput
	Returning
	Deferred        []bool
	RowIndexed      bool
	ErrorRowIndexed bool
	OnRowErrorSkip  bool
}

// CreateStream is the plan of a CREATE STREAM.
type CreateStream struct{ bind.CreateStream }

// CreateQueue is the plan of a CREATE QUEUE.
type CreateQueue struct{ bind.CreateQueue }

// AlterStream is the plan of an ALTER STREAM or an ALTER QUEUE.
type AlterStream struct{ bind.AlterStream }

// DropStream is the plan of a DROP STREAM or a DROP QUEUE.
type DropStream struct{ bind.DropStream }

// TruncateStream is the plan of a TRUNCATE STREAM. It reads no key and no
// range.
type TruncateStream struct{ bind.TruncateStream }

// TruncateQueue is the plan of a TRUNCATE QUEUE. It reads no key and no
// range.
type TruncateQueue struct{ bind.TruncateQueue }

// EmitInput is the sealed input shape of an Emit: either literal VALUES tuples
// or a query plan node.
//
//sumtype:decl
type EmitInput interface {
	acceptEmitInput(emitInputVisitor)
}

// EmitValues supplies literal VALUES tuples for an EMIT statement.
type EmitValues struct {
	Rows [][]bind.EvalExpr
}

func (v EmitValues) acceptEmitInput(vis emitInputVisitor) { vis.values(v) }

// EmitQuery supplies the query node for an EMIT ... FROM statement.
type EmitQuery struct {
	Source Node
}

func (q EmitQuery) acceptEmitInput(vis emitInputVisitor) { vis.query(q) }

// EmitInputCases holds exhaustive handlers for EmitInput.
//
//exhaustruct:enforce
type EmitInputCases[R any] struct {
	Values func(EmitValues) R
	Query  func(EmitQuery) R
}

// MatchEmitInput calls the handler in c for the concrete EmitInput value in.
func MatchEmitInput[R any](in EmitInput, c EmitInputCases[R]) R {
	m := emitInputMatcher[R]{cases: c}
	in.acceptEmitInput(&m)
	return m.out
}

type emitInputVisitor interface {
	values(EmitValues)
	query(EmitQuery)
}

type emitInputMatcher[R any] struct {
	cases EmitInputCases[R]
	out   R
}

func (m *emitInputMatcher[R]) values(v EmitValues) { m.out = m.cases.Values(v) }
func (m *emitInputMatcher[R]) query(q EmitQuery)   { m.out = m.cases.Query(q) }

// EmitName describes a NAMED clause on a scheduled EMIT statement.
type EmitName struct {
	IgnoreConflict bool
}

// EmitVisibility is the sealed visibility schedule of a synchronous EMIT
// statement.
//
//sumtype:decl
type EmitVisibility interface {
	acceptEmitVisibility(emitVisibilityVisitor)
}

// EmitAtCommit makes emitted events visible at commit time.
type EmitAtCommit struct{}

func (EmitAtCommit) acceptEmitVisibility(v emitVisibilityVisitor) { v.atCommit() }

// EmitAt makes emitted events visible at a TIMESTAMP expression.
type EmitAt struct {
	Named opt.Val[EmitName]
}

func (a EmitAt) acceptEmitVisibility(v emitVisibilityVisitor) { v.at(a) }

// EmitAfter makes emitted events visible after an INTERVAL expression.
type EmitAfter struct {
	Named opt.Val[EmitName]
}

func (a EmitAfter) acceptEmitVisibility(v emitVisibilityVisitor) { v.after(a) }

// EmitVisibilityCases holds exhaustive handlers for EmitVisibility.
//
//exhaustruct:enforce
type EmitVisibilityCases[R any] struct {
	AtCommit func(EmitAtCommit) R
	At       func(EmitAt) R
	After    func(EmitAfter) R
}

// MatchEmitVisibility calls the handler in c for the concrete EmitVisibility value v.
func MatchEmitVisibility[R any](v EmitVisibility, c EmitVisibilityCases[R]) R {
	m := emitVisibilityMatcher[R]{cases: c}
	v.acceptEmitVisibility(&m)
	return m.out
}

type emitVisibilityVisitor interface {
	atCommit()
	at(EmitAt)
	after(EmitAfter)
}

type emitVisibilityMatcher[R any] struct {
	cases EmitVisibilityCases[R]
	out   R
}

func (m *emitVisibilityMatcher[R]) atCommit()         { m.out = m.cases.AtCommit(EmitAtCommit{}) }
func (m *emitVisibilityMatcher[R]) at(a EmitAt)       { m.out = m.cases.At(a) }
func (m *emitVisibilityMatcher[R]) after(a EmitAfter) { m.out = m.cases.After(a) }

// EmitMode is the sealed delivery mode of an Emit: synchronous EMIT INTO or
// asynchronous EMIT ASYNC INTO.
//
//sumtype:decl
type EmitMode interface {
	acceptEmitMode(emitModeVisitor)
}

// EmitSync describes a synchronous EMIT INTO statement.
type EmitSync struct {
	FillsTenant bool
	Visibility  EmitVisibility
}

func (s EmitSync) acceptEmitMode(v emitModeVisitor) { v.sync(s) }

// EmitAsync describes an asynchronous EMIT ASYNC INTO statement.
type EmitAsync struct{}

func (a EmitAsync) acceptEmitMode(v emitModeVisitor) { v.async(a) }

// EmitModeCases holds exhaustive handlers for EmitMode.
//
//exhaustruct:enforce
type EmitModeCases[R any] struct {
	Sync  func(EmitSync) R
	Async func(EmitAsync) R
}

// MatchEmitMode calls the handler in c for the concrete EmitMode value m.
func MatchEmitMode[R any](m EmitMode, c EmitModeCases[R]) R {
	match := emitModeMatcher[R]{cases: c}
	m.acceptEmitMode(&match)
	return match.out
}

type emitModeVisitor interface {
	sync(EmitSync)
	async(EmitAsync)
}

type emitModeMatcher[R any] struct {
	cases EmitModeCases[R]
	out   R
}

func (m *emitModeMatcher[R]) sync(s EmitSync)   { m.out = m.cases.Sync(s) }
func (m *emitModeMatcher[R]) async(a EmitAsync) { m.out = m.cases.Async(a) }

// Emit is the plan of an EMIT or EMIT ASYNC INTO statement. Input holds
// either EmitValues or EmitQuery, and Mode holds either EmitSync or EmitAsync.
type Emit struct {
	Subplans
	Stream         bind.Stream
	Checks         []bind.Check
	Targets        []int
	Defaults       []bind.ColumnExpr
	Generated      []bind.ColumnExpr
	Input          EmitInput
	HasOrderingKey bool
	HasHeaders     bool
	Returning
	Deferred        []bool
	RowIndexed      bool
	ErrorRowIndexed bool
	OnRowErrorSkip  bool
	Mode            EmitMode
}

// Cancel is the plan of a CANCEL. It reads the ranges of the scans of the
// subqueries of its receipt or its name. With a receipt, it reads no key of
// the event that it cancels. With a name, it reads the key of the name and
// the key of the event, as the check of the name of an EMIT reads the key
// of the name: a read of a key that no scan shows.
type Cancel struct {
	Subplans
	Target  bind.EventTarget
	Receipt opt.Val[bind.EvalExpr]
	Name    opt.Val[bind.EvalExpr]
}

func (*CreateEvent) planned()    {}
func (*AlterEvent) planned()     {}
func (*DropEvent) planned()      {}
func (*TruncateEvent) planned()  {}
func (*EmitEvent) planned()      {}
func (*CreateStream) planned()   {}
func (*AlterStream) planned()    {}
func (*CreateQueue) planned()    {}
func (*TruncateQueue) planned()  {}
func (*DropStream) planned()     {}
func (*TruncateStream) planned() {}
func (*Emit) planned()           {}
func (*Cancel) planned()         {}

func (*CreateEvent) subplans() Subplans    { return Subplans{} }
func (*AlterEvent) subplans() Subplans     { return Subplans{} }
func (*DropEvent) subplans() Subplans      { return Subplans{} }
func (*TruncateEvent) subplans() Subplans  { return Subplans{} }
func (*CreateStream) subplans() Subplans   { return Subplans{} }
func (*AlterStream) subplans() Subplans    { return Subplans{} }
func (*CreateQueue) subplans() Subplans    { return Subplans{} }
func (*TruncateQueue) subplans() Subplans  { return Subplans{} }
func (*DropStream) subplans() Subplans     { return Subplans{} }
func (*TruncateStream) subplans() Subplans { return Subplans{} }
