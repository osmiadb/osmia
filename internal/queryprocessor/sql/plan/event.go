package plan

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

var (
	eventLogSeqName        = catalog.EventLogSystemColumns()[catalog.EventLogSeqColumn].Name
	eventLogEmittedAtName  = catalog.EventLogSystemColumns()[catalog.EventLogEmittedAtColumn].Name
	eventLogSeqIdent       = catalog.EventLogSystemColumnIdent(catalog.EventLogSeqColumn)
	eventLogEmittedAtIdent = catalog.EventLogSystemColumnIdent(catalog.EventLogEmittedAtColumn)
)

// EventScan reads committed EVENT records from event_entry (0x2e), returning
// the five EVENT system columns followed by declared columns in DDL order.
type EventScan struct {
	Event        bind.Event
	At           int
	Index        catalog.EventIndex
	Lower, Upper []scanplan.Bound[bind.EvalExpr]
	Tenant       opt.Val[bind.EvalExpr]
	Tenants      *TenantRange
}

// Inputs returns no child node.
func (*EventScan) Inputs() []Node { return nil }

// Width returns the number of columns produced by s.
func (s *EventScan) Width() int {
	return catalog.EventLogSystemColumnCount + len(s.Event.Def.Columns)
}

func buildEventScan(ev bind.Event, at int, where *bind.Expr, place Place) *EventScan {
	scan := &EventScan{Event: ev, At: at}
	conds := terms(where)
	if ev.Every {
		slot, ok := eventLogTenantSlot(ev.Def, catalog.EventLogSystemColumnCount).Get()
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
	for _, r := range []struct {
		pos   int
		index catalog.EventIndex
	}{
		{catalog.EventLogSeqColumn, catalog.IndexEventSeq},
		{catalog.EventLogEmittedAtColumn, catalog.IndexEmittedAt},
	} {
		lower, upper := streamBounds(conds, place, r.pos)
		if len(lower)+len(upper) > 0 {
			scan.Index, scan.Lower, scan.Upper = r.index, lower, upper
			return scan
		}
	}
	return scan
}

func eventLogTenantSlot(def *catalog.Event, base int) opt.Val[int] {
	spec, ok := def.TenantKey.Get()
	if !ok {
		return opt.None[int]()
	}
	pos, found := def.ColumnIndex(spec.Column)
	if !found {
		return opt.None[int]()
	}
	return opt.Some(base + int(pos))
}

// ReadName describes the scan s for EXPLAIN and TX_CONFLICT metadata.
func (s *EventScan) ReadName() catalog.ReadName {
	n := catalog.ReadName{
		ObjectType: catalog.ObjectEvent,
		FullIdent:  s.Event.NameIdent,
		Schema:     s.Event.Schema,
		Object:     s.Event.Object,
		KeyType:    catalog.KeyTypeEventSeq,
		Path:       s.Event.As,
		PathIdent:  s.Event.AsIdent,
	}
	if s.Tenant.IsSome() {
		if spec, ok := s.Event.Def.TenantKey.Get(); ok {
			if pos, found := s.Event.Def.ColumnIndex(spec.Column); found {
				col := s.Event.Def.Columns[pos]
				n.RangeColumns = append(n.RangeColumns, col.Name)
				n.RangeColumnIdents = append(n.RangeColumnIdents, dberr.IdentOf(col))
			}
		}
	}
	switch {
	case len(s.Lower)+len(s.Upper) == 0:
	case s.Index == catalog.IndexEmittedAt:
		n.RangeColumns = append(n.RangeColumns, eventLogEmittedAtName)
		n.RangeColumnIdents = append(n.RangeColumnIdents, eventLogEmittedAtIdent)
	default:
		n.RangeColumns = append(n.RangeColumns, eventLogSeqName)
		n.RangeColumnIdents = append(n.RangeColumnIdents, eventLogSeqIdent)
	}
	return n
}

// EventPage plans a paginated single-partition SELECT over an EVENT log.
type EventPage struct {
	Scan                 *EventScan
	TimeLower, TimeUpper []scanplan.Bound[bind.EvalExpr]
	SeqKey               int
}

func eventPage(s *EventScan, where *bind.Expr, order []bind.SortKey) *EventPage {
	p := &EventPage{Scan: s, SeqKey: -1}
	if s.Index == catalog.IndexEventSeq {
		p.TimeLower, p.TimeUpper = streamBounds(terms(where), Place{}, catalog.EventLogEmittedAtColumn)
	}
	for k, key := range order {
		slot, ok := key.Value.LocalSlot()
		if ok && slot == catalog.EventLogSeqColumn && p.SeqKey < 0 {
			p.SeqKey = k
		}
	}
	return p
}

func (p *EventPage) keyOrder(order []bind.SortKey) KeyOrder {
	keys := orderBesideTenant(order, eventLogTenantSlot(p.Scan.Event.Def, catalog.EventLogSystemColumnCount))
	if len(keys) != 1 {
		return NoKeyOrder
	}
	slot, ok := keys[0].Value.LocalSlot()
	if !ok || slot != catalog.EventLogSeqColumn {
		return NoKeyOrder
	}
	if keys[0].Desc {
		return ReverseKeyOrder
	}
	return ForwardKeyOrder
}
