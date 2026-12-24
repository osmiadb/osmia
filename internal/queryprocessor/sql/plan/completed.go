package plan

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

// completed_events(<consumer|queue|schedule>) reads the bounded terminal
// records (key kind 0x26) for a Consumer, a Queue, or a Schedule. Its rows
// expose the eight fixed system columns of catalog.CompletedSystemColumns
// followed by the target's TENANT KEY column (at slot
// catalog.CompletedSystemColumnCount) when the target declares TENANT KEY.
//
// EXPLAIN always reports key_type = "COMPLETED_AT" and key_name = NULL.
// Terms in the outermost AND of WHERE on _event_id, _completed_at, and (for
// CROSS TENANT queries) the TENANT KEY column narrow the scan. Key-ordered
// pagination applies only when the effective ORDER BY (after stripping any
// TENANT KEY column in a single-tenant query) is (_completed_at, _event_id) in
// one uniform direction.

var (
	completedAtName  = catalog.CompletedSystemColumns()[catalog.CompletedAtColumn].Name
	completedAtIdent = catalog.CompletedSystemColumnIdent(catalog.CompletedAtColumn)
)

// CompletedKeys holds the WHERE terms that narrow a CompletedScan.
type CompletedKeys struct {
	EventID      opt.Val[bind.EvalExpr]
	Lower, Upper []scanplan.Bound[bind.EvalExpr]
	Tenant       opt.Val[bind.EvalExpr]
	Tenants      *TenantRange
}

func completedTenantSlot(e *catalog.EventSchema) int {
	if !e.HasTenant() {
		return -1
	}
	return catalog.CompletedSystemColumnCount
}

func completedOrderBesideTenant(order []bind.SortKey, e *catalog.EventSchema) []bind.SortKey {
	tenant := completedTenantSlot(e)
	var keys []bind.SortKey
	for _, k := range order {
		slot, ok := k.Value.LocalSlot()
		if tenant < 0 || !ok || slot != tenant {
			keys = append(keys, k)
		}
	}
	return keys
}

func completedKeys(c bind.CompletedEvents, conds []*bind.Expr, place Place) CompletedKeys {
	var k CompletedKeys
	if c.Every {
		if slot := completedTenantSlot(c.Events); slot >= 0 {
			k.Tenant = streamKey(conds, place, slot).AsOptEval()
			k.Tenants = tenantRange(conds, place, place.Offset+slot)
		}
	}
	k.EventID = streamKey(conds, place, catalog.EventIDColumn).AsOptEval()
	k.Lower, k.Upper = streamBounds(conds, place, catalog.CompletedAtColumn)
	return k
}

func (k CompletedKeys) rangeColumns(e *catalog.EventSchema) ([]string, []dberr.Ident) {
	var out []string
	var idents []dberr.Ident
	if k.Tenant.IsSome() {
		pos, _ := e.ColumnIndex(e.TenantColumn)
		out = append(out, e.Columns[pos].Name)
		idents = append(idents, dberr.IdentOf(e.Columns[pos]))
	}
	if k.EventID.IsSome() {
		out = append(out, eventIDName)
		idents = append(idents, eventIDIdent)
	}
	if len(k.Lower)+len(k.Upper) > 0 {
		out = append(out, completedAtName)
		idents = append(idents, completedAtIdent)
	}
	return out, idents
}

// CompletedScan reads the completed event records of a Consumer, Queue, or
// Schedule.
type CompletedScan struct {
	Source bind.CompletedEvents
	// At is the byte offset of the FROM item in the statement text.
	At   int
	Keys CompletedKeys
}

// Inputs returns no child node.
func (*CompletedScan) Inputs() []Node { return nil }

// Width returns 8 for global targets and 9 for TENANT KEY targets.
func (s *CompletedScan) Width() int {
	w := catalog.CompletedSystemColumnCount
	if s.Source.Events.HasTenant() {
		w++
	}
	return w
}

// ReadName returns the EXPLAIN metadata row for s.
func (s *CompletedScan) ReadName() catalog.ReadName {
	cols, idents := s.Keys.rangeColumns(s.Source.Events)
	return catalog.ReadName{
		ObjectType:        ownerType(s.Source.Kind),
		FullIdent:         s.Source.NameIdent,
		Schema:            s.Source.Schema,
		Object:            s.Source.Object,
		Path:              s.Source.As,
		PathIdent:         s.Source.AsIdent,
		KeyType:           catalog.KeyTypeCompletedAt,
		RangeColumns:      cols,
		RangeColumnIdents: idents,
	}
}

// CompletedPage holds pagination key positions for a paginated SELECT over
// completed_events().
type CompletedPage struct {
	Scan         *CompletedScan
	AtKey, IDKey int
}

func completedPage(s *CompletedScan, order []bind.SortKey) *CompletedPage {
	p := &CompletedPage{Scan: s, AtKey: -1, IDKey: -1}
	for k, key := range order {
		slot, ok := key.Value.LocalSlot()
		if !ok {
			continue
		}
		switch {
		case slot == catalog.CompletedAtColumn && p.AtKey < 0:
			p.AtKey = k
		case slot == catalog.EventIDColumn && p.IDKey < 0:
			p.IDKey = k
		}
	}
	return p
}

// keyOrder reports whether order matches the 0x03 secondary index order
// (_completed_at, _event_id) in a single direction, ignoring the target's
// TENANT KEY column in single-tenant pagination.
func (p *CompletedPage) keyOrder(order []bind.SortKey) KeyOrder {
	keys := completedOrderBesideTenant(order, p.Scan.Source.Events)
	index := []int{catalog.CompletedAtColumn, catalog.EventIDColumn}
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
