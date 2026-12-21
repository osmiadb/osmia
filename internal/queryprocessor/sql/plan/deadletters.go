package plan

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

// dead_letters(<consumer|queue|schedule>) reads the DLQ of a Consumer, a
// Queue, or a Schedule. A read of every tenant, which a CROSS TENANT query
// makes, reads the DLQ of each tenant, unless a term compares the column of
// TENANT KEY with a value that is fixed for the read: then it reads the DLQ
// of that tenant. Its row of EXPLAIN names the Consumer, the Queue, or the
// Schedule, with the key DEAD_LETTERED_AT.
//
// The terms of the outermost AND of WHERE narrow the read of the DLQ of a
// tenant by one of its three indexes, in this order of preference: a term
// _event_id = <value> reads the one event of the value by its event ID, a
// term _ordering_key = <value> reads the events of the ordering key, and
// the terms that compare _dead_lettered_at with a value narrow the read of
// the DLQ, or of the events of the ordering key, to a range of times. Each
// value is fixed for the read. The choice never inspects the events or the
// values of the parameters, and the read records only the keys that it
// read, so a change of an event outside them is no conflict.

// The names of the columns of the events of a DLQ that narrow its read.
var (
	deadLetteredAtName  = catalog.DeadLetterSystemColumns()[catalog.DeadLetteredAtColumn].Name
	orderingKeyName     = catalog.EventSystemColumns()[catalog.OrderingKeyColumn].Name
	deadLetteredAtIdent = catalog.DeadLetterSystemColumnIdent(catalog.DeadLetteredAtColumn)
	orderingKeyIdent    = catalog.EventSystemColumnIdent(catalog.OrderingKeyColumn)
)

// DeadLetterKeys are the values that narrow a read of a DLQ, each fixed for
// the read.
type DeadLetterKeys struct {
	// EventID is the value of _event_id of a read by event ID, and
	// OrderingKey the value of _ordering_key of a read by ordering key.
	// At most one of them is set.
	EventID, OrderingKey opt.Val[bind.EvalExpr]
	// Lower and Upper bound _dead_lettered_at, in a read that is not by
	// event ID.
	Lower, Upper []scanplan.Bound[bind.EvalExpr]
	// Tenant is the value of the column of TENANT KEY that narrows a read of
	// every tenant to the DLQ of one tenant, or None. Tenants is the
	// TenantRange of a read of every tenant, or nil.
	Tenant  opt.Val[bind.EvalExpr]
	Tenants *TenantRange
}

// deadLetterKeys returns the values of the terms conds of WHERE that narrow
// the read of the DLQ d, which reads its columns from the item of FROM at
// place.
func deadLetterKeys(d bind.DeadLetters, conds []*bind.Expr, place Place) DeadLetterKeys {
	var k DeadLetterKeys
	if d.Every {
		if slot := tenantSlot(d.Events, len(d.DeadLetterColumns())); slot >= 0 {
			k.Tenant = streamKey(conds, place, slot).AsOptEval()
			k.Tenants = tenantRange(conds, place, place.Offset+slot)
		}
	}
	if id := streamKey(conds, place, catalog.EventIDColumn); id != nil {
		k.EventID = id.AsOptEval()
		return k
	}
	k.OrderingKey = streamKey(conds, place, catalog.OrderingKeyColumn).AsOptEval()
	k.Lower, k.Upper = streamBounds(conds, place, catalog.DeadLetteredAtColumn+d.TickShift())
	return k
}

// rangeColumns returns the columns that narrow the read of the DLQ whose
// events are e, as EXPLAIN shows them.
func (k DeadLetterKeys) rangeColumns(e *catalog.EventSchema) ([]string, []dberr.Ident) {
	var out []string
	var idents []dberr.Ident
	if k.Tenant.IsSome() {
		pos, _ := e.ColumnIndex(e.TenantColumn)
		out = append(out, e.Columns[pos].Name)
		idents = append(idents, dberr.IdentOf(e.Columns[pos]))
	}
	switch {
	case k.EventID.IsSome():
		return append(out, eventIDName), append(idents, eventIDIdent)
	case k.OrderingKey.IsSome():
		out = append(out, orderingKeyName)
		idents = append(idents, orderingKeyIdent)
	}
	if len(k.Lower)+len(k.Upper) > 0 {
		out = append(out, deadLetteredAtName)
		idents = append(idents, deadLetteredAtIdent)
	}
	return out, idents
}

// DeadLetterScan gives the events of the DLQ of a Consumer, a Queue, or a
// Schedule, each with the columns of its DeadLetterColumns and then the
// columns of the events.
type DeadLetterScan struct {
	Source bind.DeadLetters
	// At is the offset of the item in the text of the statement.
	At int
	// Keys narrow the read.
	Keys DeadLetterKeys
}

// Inputs returns no node.
func (*DeadLetterScan) Inputs() []Node { return nil }

// Width returns the number of the columns of the events of a DLQ.
func (s *DeadLetterScan) Width() int {
	return len(s.Source.DeadLetterColumns()) + len(s.Source.Events.Columns)
}

// ReadName returns the name of the read of the scan s, as EXPLAIN shows it.
// A scan is the source of its reads.
func (s *DeadLetterScan) ReadName() catalog.ReadName {
	n := deadLetterReadName(s.Source)
	n.Path = s.Source.As
	n.PathIdent = s.Source.AsIdent
	n.RangeColumns, n.RangeColumnIdents = s.Keys.rangeColumns(s.Source.Events)
	return n
}

// deadLetterReadName returns the name of a read of the DLQ d, with no range
// and no path.
func deadLetterReadName(d bind.DeadLetters) catalog.ReadName {
	return catalog.ReadName{ObjectType: ownerType(d.Kind), FullIdent: d.NameIdent, Schema: d.Schema, Object: d.Object, KeyType: catalog.KeyTypeDeadLetteredAt}
}

// ownerType returns the type of the object of the kind kind whose DLQ or
// unsettled events a statement reads, as EXPLAIN names it: CONSUMER, QUEUE,
// or SCHEDULE.
func ownerType(kind catalog.ObjectKind) string {
	switch kind {
	case catalog.KindQueue:
		return catalog.ObjectQueue
	case catalog.KindSchedule:
		return catalog.ObjectSchedule
	case catalog.KindNamespace, catalog.KindTable, catalog.KindStream, catalog.KindConsumer, catalog.KindType:
	}
	return catalog.ObjectConsumer
}

// DeadLetterPage is the read of the events of a DLQ by a paginated SELECT,
// which reads one tenant, or the events with no tenant. A read in the order
// of dead_lettered_at and then of event_id reads the keys of the DLQ of the
// tenant, which hold those two in that order.
type DeadLetterPage struct {
	Scan *DeadLetterScan
	// AtKey is the position of the item dead_lettered_at in the ORDER BY,
	// and IDKey the position of the item event_id, or -1.
	AtKey, IDKey int
}

// deadLetterPage returns the read of the paginated SELECT whose scan is s,
// and whose ORDER BY, with event_id at its end or before, is order.
func deadLetterPage(s *DeadLetterScan, order []bind.SortKey) *DeadLetterPage {
	p := &DeadLetterPage{Scan: s, AtKey: -1, IDKey: -1}
	at := catalog.DeadLetteredAtColumn + s.Source.TickShift()
	for k, key := range order {
		slot, ok := key.Value.LocalSlot()
		if !ok {
			continue
		}
		switch {
		case slot == at && p.AtKey < 0:
			p.AtKey = k
		case slot == catalog.EventIDColumn && p.IDKey < 0:
			p.IDKey = k
		}
	}
	return p
}

// keyOrder returns how the order of the keys of the DLQ relates to order.
// The read has one tenant, so an item of the column of TENANT KEY has one
// value and orders nothing. The order is the order of the keys only when
// the other items are _dead_lettered_at and then _event_id, in one
// direction.
func (p *DeadLetterPage) keyOrder(order []bind.SortKey) KeyOrder {
	src := p.Scan.Source
	keys := orderBesideTenant(order, src.Events, len(src.DeadLetterColumns()))
	index := []int{catalog.DeadLetteredAtColumn + src.TickShift(), catalog.EventIDColumn}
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

// DeadLetterMatch is the read of a REDRIVE or a DELETE FROM dead_letters():
// the events of the DLQ of the Consumer or the Queue of one tenant, in the
// order of dead_lettered_at and then of event_id, which the terms of WHERE
// narrow as they narrow a read of dead_letters(). EXPLAIN shows its row as
// for a read of dead_letters(), without a path.
type DeadLetterMatch struct {
	Source bind.DeadLetters
	Where  opt.Val[bind.EvalExpr]
	Limit  opt.Val[bind.EvalExpr]
	Keys   DeadLetterKeys
}

// Redrive is the plan of a REDRIVE FROM dead_letters().
type Redrive struct {
	Subplans
	DeadLetterMatch
	Returning
}

// DeleteDeadLetters is the plan of a DELETE FROM dead_letters().
type DeleteDeadLetters struct {
	Subplans
	DeadLetterMatch
	Returning
}

// InsertDeadLetters is the plan of an INSERT INTO dead_letters(). Source
// gives the rows of a statement with a query, and is nil for a statement
// with VALUES.
type InsertDeadLetters struct {
	Subplans
	Target          bind.DeadLetters
	Checks          []bind.Check
	Targets         []int
	EventTargets    []int
	FillsTenant     bool
	Defaults        []bind.ColumnExpr
	Generated       []bind.ColumnExpr
	Rows            [][]bind.EvalExpr
	Source          Node
	RowIndexed      bool
	ErrorRowIndexed bool
	OnRowErrorSkip  bool
	Returning
	Deferred []bool
}

func (*Redrive) planned()           {}
func (*DeleteDeadLetters) planned() {}
func (*InsertDeadLetters) planned() {}

// ReadName returns the name of the read of m, as EXPLAIN shows it. The match
// is the source of its reads.
func (m *DeadLetterMatch) ReadName() catalog.ReadName {
	n := deadLetterReadName(m.Source)
	n.RangeColumns, n.RangeColumnIdents = m.Keys.rangeColumns(m.Source.Events)
	return n
}

// deadLetterMatch returns the read of the bound match m.
func deadLetterMatch(m bind.DeadLetterMatch) DeadLetterMatch {
	return DeadLetterMatch{
		Source: m.Source,
		Where:  m.Where.AsOptEval(),
		Limit:  m.Limit.AsOptEval(),
		Keys:   deadLetterKeys(m.Source, terms(m.Where), Place{}),
	}
}

// tenantSlot returns the slot of the column of TENANT KEY of the events e
// in a read whose columns of the events start at the slot base, or -1 when
// the events have no TENANT KEY.
func tenantSlot(e *catalog.EventSchema, base int) int {
	if !e.HasTenant() {
		return -1
	}
	pos, _ := e.ColumnIndex(e.TenantColumn)
	return base + int(pos)
}

// orderBesideTenant returns the items of order but those of the column of
// TENANT KEY of the events e, in a read whose columns of the events start at
// the slot base. A read of one tenant gives that column one value, so its
// items order nothing. Over events with no TENANT KEY, every item stays.
func orderBesideTenant(order []bind.SortKey, e *catalog.EventSchema, base int) []bind.SortKey {
	tenant := tenantSlot(e, base)
	var keys []bind.SortKey
	for _, k := range order {
		slot, ok := k.Value.LocalSlot()
		if tenant < 0 || !ok || slot != tenant {
			keys = append(keys, k)
		}
	}
	return keys
}
