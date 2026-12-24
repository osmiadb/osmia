package plan

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// unsettled_events(<consumer|queue|schedule>) reads the unsettled events of
// a Consumer, a Queue, or a Schedule by one of three indexes, which the
// terms of the outermost AND of WHERE choose, in this order of preference,
// from the text of the statement alone:
//
//  1. ORDERING_KEY: a term that compares _ordering_key with = to a value, IN
//     with a list of values, or has(<array>, _ordering_key) reads the events
//     of those ordering keys, each in the order of _seq.
//  2. DELIVERY_STATE: a term that compares _state with = , IN, or has(), a
//     term _state != 'PENDING', or a term that compares _due_at with a
//     value, which _due_at of an event that waits for a delivery never
//     matches, reads the events in the states that those terms leave. When
//     they leave no event that waits for a delivery, the read takes the
//     index of the events in process by state, in the order of _due_at and
//     then of _seq. Otherwise it reads the events in the order of _seq, and
//     skips those in the other states.
//  3. EVENT_SEQ: the read takes every unsettled event, in the order of _seq.
//
// The terms that compare _seq with a value narrow each read by _seq. Each
// value is fixed for the read. The values of the parameters never change
// the choice: a term _state = $s can leave the events that wait for a
// delivery, so only literals of _state say that a read leaves them.
//
// A read of every tenant, which a CROSS TENANT query makes, reads the events
// of each tenant, unless a term compares the column of TENANT KEY with a
// value that is fixed for the read: then it reads the events of that tenant
// alone. Its row of EXPLAIN names the Consumer or the Queue, with the key of
// its index.

// The names of the columns of the unsettled events that narrow a read.
var (
	stateName  = catalog.UnsettledSystemColumns()[catalog.UnsettledStateColumn].Name
	dueAtName  = catalog.UnsettledSystemColumns()[catalog.UnsettledDueAtColumn].Name
	stateIdent = catalog.UnsettledSystemColumnIdent(catalog.UnsettledStateColumn)
	dueAtIdent = catalog.UnsettledSystemColumnIdent(catalog.UnsettledDueAtColumn)
)

// statePending is the value of _state of an event that waits for a
// delivery.
const statePending = "PENDING"

// KeySet is the values of a term of WHERE that compares a column with
// fixed values: Values for = and IN, each a value of the column, and Array
// for has(<array>, <column>), whose elements are the values.
type KeySet struct {
	Values []bind.EvalExpr
	Array  opt.Val[bind.EvalExpr]
}

type rawKeySet struct {
	values []*bind.Expr
	array  *bind.Expr
}

func (r rawKeySet) eval() KeySet {
	return KeySet{Values: bind.AsEvalSlice(r.values), Array: r.array.AsOptEval()}
}

func evalKeySets(sets []rawKeySet) []KeySet {
	if sets == nil {
		return nil
	}
	out := make([]KeySet, len(sets))
	for i, s := range sets {
		out[i] = s.eval()
	}
	return out
}

// UnsettledKeys are the terms of WHERE that choose and narrow a read of the
// unsettled events, each fixed for the read.
type UnsettledKeys struct {
	// KeyType is the key of the read: catalog.KeyTypeOrderingKey,
	// catalog.KeyTypeDeliveryState, or catalog.KeyTypeEventSeq.
	KeyType string
	// OrderingKeys are the ordering keys of a read by ordering key.
	OrderingKeys KeySet
	// States are the sets of the values of _state that the terms of a read
	// by state leave: an event in each of them. NotPending is true when a
	// term _state != 'PENDING' leaves no event that waits for a delivery.
	States     []KeySet
	NotPending bool
	// DueLower and DueUpper bound _due_at in a read by state, and SeqLower
	// and SeqUpper bound _seq in every read.
	DueLower, DueUpper []scanplan.Bound[bind.EvalExpr]
	SeqLower, SeqUpper []scanplan.Bound[bind.EvalExpr]
	// InProcess is true for a read by state whose terms leave no event that
	// waits for a delivery, whatever the values of the parameters.
	InProcess bool
	// Tenant is the value of the column of TENANT KEY that narrows a read of
	// every tenant to the events of one tenant, or None. Tenants is the
	// TenantRange of a read of every tenant, or nil.
	Tenant  opt.Val[bind.EvalExpr]
	Tenants *TenantRange
}

// unsettledKeys returns the terms conds of WHERE that choose and narrow the
// read of the unsettled events u, which reads its columns from the item of
// FROM at place.
func unsettledKeys(u bind.UnsettledEvents, conds []*bind.Expr, place Place) UnsettledKeys {
	var k UnsettledKeys
	if u.Every {
		if slot, ok := tenantSlot(u.Events, len(u.UnsettledColumns())).Get(); ok {
			k.Tenant = streamKey(conds, place, slot).AsOptEval()
			k.Tenants = tenantRange(conds, place, place.Offset+slot)
		}
	}
	shift := u.TickShift()
	k.SeqLower, k.SeqUpper = streamBounds(conds, place, catalog.SeqColumn)
	if sets := keySets(conds, place, catalog.OrderingKeyColumn); len(sets) > 0 {
		k.KeyType, k.OrderingKeys = catalog.KeyTypeOrderingKey, sets[0].eval()
		return k
	}
	states := keySets(conds, place, catalog.UnsettledStateColumn+shift)
	k.States = evalKeySets(states)
	k.NotPending = notPending(conds, place, catalog.UnsettledStateColumn+shift)
	k.DueLower, k.DueUpper = streamBounds(conds, place, catalog.UnsettledDueAtColumn+shift)
	byDue := len(k.DueLower)+len(k.DueUpper) > 0
	if len(states) == 0 && !k.NotPending && !byDue {
		k.KeyType = catalog.KeyTypeEventSeq
		return k
	}
	k.KeyType = catalog.KeyTypeDeliveryState
	k.InProcess = k.NotPending || byDue
	for _, s := range states {
		k.InProcess = k.InProcess || inProcessLiterals(s)
	}
	return k
}

// keySets returns the sets of values of the terms of conds that compare the
// column pos of the item at place with = to a value, with IN to a list of
// values, or with has(<array>, <column>), each fixed for the read.
func keySets(conds []*bind.Expr, place Place, pos int) []rawKeySet {
	var out []rawKeySet
	for _, x := range conds {
		bind.MatchExprForm(x.Form(), bind.ExprFormCases[struct{}]{
			Compare: func(f bind.CompareForm) struct{} {
				if f.Op != syntax.OpEq {
					return struct{}{}
				}
				if streamColumn(f.Left, place, pos) && fixedExprs(place, f.Right) {
					out = append(out, rawKeySet{values: []*bind.Expr{f.Right}})
				} else if streamColumn(f.Right, place, pos) && fixedExprs(place, f.Left) {
					out = append(out, rawKeySet{values: []*bind.Expr{f.Left}})
				}
				return struct{}{}
			},
			In: func(f bind.InForm) struct{} {
				if streamColumn(f.X, place, pos) && fixedExprs(place, f.List...) {
					out = append(out, rawKeySet{values: f.List})
				}
				return struct{}{}
			},
			Has: func(f bind.HasForm) struct{} {
				bind.MatchHasKind(f.Kind, bind.HasKindCases[struct{}]{
					Elem: func() struct{} {
						if streamColumn(f.Value, place, pos) && fixedExprs(place, f.Array) {
							out = append(out, rawKeySet{array: f.Array})
						}
						return struct{}{}
					},
					Any: func() struct{} { return struct{}{} },
					All: func() struct{} { return struct{}{} },
				})
				return struct{}{}
			},
			Other:        func(bind.OtherForm) struct{} { return struct{}{} },
			And:          func(bind.AndForm) struct{} { return struct{}{} },
			Or:           func(bind.OrForm) struct{} { return struct{}{} },
			Not:          func(bind.NotForm) struct{} { return struct{}{} },
			Between:      func(bind.BetweenForm) struct{} { return struct{}{} },
			IsNull:       func(bind.IsNullForm) struct{} { return struct{}{} },
			Negated:      func(bind.NegatedForm) struct{} { return struct{}{} },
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
	return out
}

// notPending reports whether a term of conds is _state != 'PENDING' for the
// item at place, whose _state is at the position state.
func notPending(conds []*bind.Expr, place Place, state int) bool {
	for _, x := range conds {
		matched := bind.MatchExprForm(x.Form(), bind.ExprFormCases[bool]{
			Compare: func(f bind.CompareForm) bool {
				if f.Op != syntax.OpNe {
					return false
				}
				l, r := f.Left, f.Right
				if streamColumn(r, place, state) {
					l, r = r, l
				}
				return streamColumn(l, place, state) && isConstant(r, statePending)
			},
			Other:        func(bind.OtherForm) bool { return false },
			And:          func(bind.AndForm) bool { return false },
			Or:           func(bind.OrForm) bool { return false },
			Not:          func(bind.NotForm) bool { return false },
			Between:      func(bind.BetweenForm) bool { return false },
			In:           func(bind.InForm) bool { return false },
			IsNull:       func(bind.IsNullForm) bool { return false },
			Negated:      func(bind.NegatedForm) bool { return false },
			Has:          func(bind.HasForm) bool { return false },
			Optional:     func(bind.OptionalForm) bool { return false },
			TupleIn:      func(bind.TupleInForm) bool { return false },
			InQuery:      func(bind.InQueryForm) bool { return false },
			TupleInQuery: func(bind.TupleInQueryForm) bool { return false },
			Exists:       func(bind.ExistsForm) bool { return false },
			Subquery:     func(bind.SubqueryForm) bool { return false },
			Const:        func(bind.ConstLeaf) bool { return false },
			Param:        func(bind.ParamLeaf) bool { return false },
		})
		if matched {
			return true
		}
	}
	return false
}

// inProcessLiterals reports whether the set s is a list of constants, none of
// which is 'PENDING'.
func inProcessLiterals(s rawKeySet) bool {
	if s.array != nil {
		return false
	}
	for _, v := range s.values {
		c, ok := v.Constant()
		if !ok || !c.IsNull() && c.Kind() == types.String && c.AsString() == statePending {
			return false
		}
	}
	return true
}

// isConstant reports whether x is the constant STRING s.
func isConstant(x *bind.Expr, s string) bool {
	c, ok := x.Constant()
	return ok && !c.IsNull() && c.Kind() == types.String && c.AsString() == s
}

// rangeColumns returns the columns that narrow the read of the unsettled
// events whose events are e, as EXPLAIN shows them.
func (k UnsettledKeys) rangeColumns(e *catalog.EventSchema) ([]string, []dberr.Ident) {
	var out []string
	var idents []dberr.Ident
	if k.Tenant.IsSome() {
		pos, _ := e.ColumnIndex(e.TenantColumn)
		out = append(out, e.Columns[pos].Name)
		idents = append(idents, dberr.IdentOf(e.Columns[pos]))
	}
	switch k.KeyType {
	case catalog.KeyTypeOrderingKey:
		out = append(out, orderingKeyName)
		idents = append(idents, orderingKeyIdent)
	case catalog.KeyTypeDeliveryState:
		if len(k.States) > 0 || k.NotPending {
			out = append(out, stateName)
			idents = append(idents, stateIdent)
		}
		if len(k.DueLower)+len(k.DueUpper) > 0 {
			out = append(out, dueAtName)
			idents = append(idents, dueAtIdent)
		}
	}
	if len(k.SeqLower)+len(k.SeqUpper) > 0 {
		out = append(out, seqName)
		idents = append(idents, seqIdent)
	}
	return out, idents
}

// UnsettledScan gives the unsettled events of a Consumer, a Queue, or a
// Schedule, each with the columns of its UnsettledColumns and then the
// columns of the events.
type UnsettledScan struct {
	Source bind.UnsettledEvents
	// At is the offset of the item in the text of the statement.
	At int
	// Keys choose and narrow the read.
	Keys UnsettledKeys
}

// Inputs returns no node.
func (*UnsettledScan) Inputs() []Node { return nil }

// Width returns the number of the columns of the unsettled events.
func (s *UnsettledScan) Width() int {
	return len(s.Source.UnsettledColumns()) + len(s.Source.Events.Columns)
}

// ReadName returns the name of the read of the scan s, as EXPLAIN shows it.
// A scan is the source of its reads.
func (s *UnsettledScan) ReadName() catalog.ReadName {
	cols, idents := s.Keys.rangeColumns(s.Source.Events)
	return catalog.ReadName{
		ObjectType: ownerType(s.Source.Kind), FullIdent: s.Source.NameIdent, Schema: s.Source.Schema, Object: s.Source.Object, Path: s.Source.As, PathIdent: s.Source.AsIdent,
		KeyType: s.Keys.KeyType, RangeColumns: cols, RangeColumnIdents: idents,
	}
}

// UnsettledPage is the read of the unsettled events by a paginated SELECT,
// which reads one tenant, or the events with no tenant. A read in the order
// of _seq reads the index of the scan in the order of _seq: the index by
// sequence number, or by the ordering key of one value. A read by state
// that leaves no event that waits for a delivery, in the order of _due_at
// and then of _seq, reads the index of the events in process by state.
type UnsettledPage struct {
	Scan *UnsettledScan
	// SeqKey is the position of the item _seq in the ORDER BY, and DueKey
	// the position of the item _due_at, or -1.
	SeqKey, DueKey int
	// ByDue is true when the page reads in the order of _due_at and then
	// of _seq.
	ByDue bool
}

// unsettledPage returns the read of the paginated SELECT whose scan is s,
// and whose ORDER BY, with _seq at its end or before, is order.
func unsettledPage(s *UnsettledScan, order []bind.SortKey) *UnsettledPage {
	p := &UnsettledPage{Scan: s, SeqKey: -1, DueKey: -1}
	dueAt := catalog.UnsettledDueAtColumn + s.Source.TickShift()
	for k, key := range order {
		slot, ok := key.Value.LocalSlot()
		if !ok {
			continue
		}
		switch {
		case slot == catalog.SeqColumn && p.SeqKey < 0:
			p.SeqKey = k
		case slot == dueAt && p.DueKey < 0:
			p.DueKey = k
		}
	}
	return p
}

// keyOrder returns how the order of the read of p relates to order, and
// sets ByDue. The read has one tenant, so an item of the column of TENANT
// KEY has one value and orders nothing. The order is the order of the keys
// when the other items are _seq alone, and the index of the scan gives the
// events in the order of _seq: every index but the index by ordering key of
// several values. It is the order of the keys of a read by state that
// leaves no event that waits for a delivery, too, when the other items are
// _due_at and then _seq, in one direction.
func (p *UnsettledPage) keyOrder(order []bind.SortKey) KeyOrder {
	k := p.Scan.Keys
	src := p.Scan.Source
	keys := orderBesideTenant(order, tenantSlot(src.Events, len(src.UnsettledColumns())))
	var index []int
	switch {
	case len(keys) == 1 && (k.KeyType != catalog.KeyTypeOrderingKey || len(k.OrderingKeys.Values) == 1):
		index = []int{catalog.SeqColumn}
	case len(keys) == 2 && k.KeyType == catalog.KeyTypeDeliveryState && k.InProcess:
		index = []int{catalog.UnsettledDueAtColumn + src.TickShift(), catalog.SeqColumn}
		p.ByDue = true
	default:
		return NoKeyOrder
	}
	for i, o := range keys {
		slot, ok := o.Value.LocalSlot()
		if !ok || slot != index[i] || o.Desc != keys[0].Desc {
			p.ByDue = false
			return NoKeyOrder
		}
	}
	if keys[0].Desc {
		return ReverseKeyOrder
	}
	return ForwardKeyOrder
}
