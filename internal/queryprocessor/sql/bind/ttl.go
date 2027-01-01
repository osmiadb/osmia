package bind

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/ddlsettings"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// ttlExprCollector deduplicates local column IDs and linked table/column
// references collected while binding a TTL expiration expression.
type ttlExprCollector struct {
	refCols []catalog.ColumnID
	linked  []catalog.LinkedTableColumnRef
}

func (c *ttlExprCollector) addCol(id catalog.ColumnID) {
	if !slices.Contains(c.refCols, id) {
		c.refCols = append(c.refCols, id)
	}
}

func (c *ttlExprCollector) addLinkRef(ref catalog.LinkedTableColumnRef) {
	if !slices.Contains(c.linked, ref) {
		c.linked = append(c.linked, ref)
	}
}

func (c *ttlExprCollector) recordLinkCol(h *linkHandle, col catalog.Column) {
	if len(h.chain) == 0 {
		return
	}
	for _, cid := range h.chain[0].Link.Columns {
		c.addCol(cid)
	}
	for i, hop := range h.chain {
		var targetCol opt.Val[catalog.ColumnID]
		if i == len(h.chain)-1 {
			targetCol = opt.Some(col.ID)
		}
		c.addLinkRef(catalog.LinkedTableColumnRef{
			OwnerTable:   hop.OriginDef.ID,
			Link:         hop.Link.ID,
			TargetTable:  hop.Target.Def.ID,
			TargetColumn: targetCol,
		})
	}
}

func recordTTLLinkHopSelect(out *stmtOutput, schema, object string, pathIdent dberr.Ident) error {
	if out == nil || (testport.Enabled && testport.Defect(testport.AuthSkipsLinkSelect)) {
		return nil
	}
	lp, err := authz.NewLinkPath(pathIdent)
	if err != nil {
		return dberr.Internal(fmt.Errorf("invalid LINK path for TTL privilege requirement: %w", err))
	}
	return out.recordTablePrivWithPath(authz.PrivSelect, schema, object, opt.Some(lp))
}

func ttlExprRule(t *catalog.Table, what dberr.Msg, collector *ttlExprCollector, out *stmtOutput, names func(*syntax.Ident, nameUse)) *exprRule {
	recordNames := func(n *syntax.Ident, use nameUse) {
		if use.table == t.ID && use.column != 0 {
			collector.addCol(use.column)
		}
		if names != nil {
			names(n, use)
		}
	}
	return &exprRule{
		what: dberr.Sprintf("%s", what),
		def:  tableDef{t},
		refuse: func(c catalog.Column) (dberr.Msg, bool) {
			if c.Generated != nil {
				return dberr.Sprintf("a TTL expression reads no generated column"), true
			}
			return dberr.Msg{}, false
		},
		deterministic: true,
		allowLinks:    true,
		names:         recordNames,
		onLinkStep: func(schema, object string, _ *catalog.Table, pathIdent dberr.Ident) error {
			return recordTTLLinkHopSelect(out, schema, object, pathIdent)
		},
		onLinkCol: func(h *linkHandle, col catalog.Column, _ *syntax.Ident) error {
			collector.recordLinkCol(h, col)
			return nil
		},
	}
}

// bindTTLExpr validates e as a row TTL expiration expression on t
// (whose qualified name is full), records SELECT privileges for every
// traversed link target when out is non-nil, and returns deduplicated local
// column IDs and linked table/column references.
func bindTTLExpr(b ddlBinder, t *catalog.Table, full string, e syntax.Expr, what dberr.Msg, out *stmtOutput, names func(*syntax.Ident, nameUse)) ([]catalog.ColumnID, []catalog.LinkedTableColumnRef, error) {
	collector := &ttlExprCollector{}
	cb := newBinder(bindConfig{catalog: b.s.cfg.catalog, scope: b.s.cfg.scope}, nil, 0)
	cb.s.out = out
	if cb.s.out == nil {
		cb.s.out = &stmtOutput{}
	}
	cb.s.ec.rule = ttlExprRule(t, what, collector, out, names)
	sc := checkScope(tableDef{t}, full, nil)
	x, err := cb.compile(e, sc)
	if err != nil {
		return nil, nil, err
	}
	if !typerule.IsNull(x.typ) && x.typ.ValueType().Kind() != types.Timestamp {
		return nil, nil, typerule.Mismatch(e.Pos(), dberr.Sprintf("%s has the type %s; a TTL expression has the type TIMESTAMP, a nominal type over TIMESTAMP, or Nullable thereof", what, dberr.IdentOf(x.typ)))
	}
	return collector.refCols, collector.linked, nil
}

func bindCreateTableTTL(b ddlBinder, t *catalog.Table, s *syntax.CreateTable, full string) error {
	if len(s.Settings) > 0 {
		if _, err := ddlsettings.CheckTable(ddlsettings.Create, s.Settings); err != nil {
			return err
		}
	}
	if ttl, ok := s.RowTTL.Get(); ok {
		if lit, ok := ttl.Expr.(*syntax.Literal); ok && lit.Kind == syntax.LiteralNull {
			// Setting ttl = NULL leaves the table without a row TTL.
		} else {
			for _, in := range t.IncomingTableLinks {
				if in.Enforced {
					return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the table %s cannot declare both a row TTL and the ENFORCED link %s pointing to itself", qualifiedIdent(full), in.LinkIdent()))
				}
			}
			refCols, linked, err := bindTTLExpr(b, t, full, ttl.Expr, dberr.Sprintf("the row TTL of the table %s", qualifiedIdent(full)), b.s.out, nil)
			if err != nil {
				return err
			}
			t.RowTTL = opt.Some(catalog.TableTTLSpec{
				Expr:                catalog.Expression{SQL: ttl.Text},
				ReferencedColumnIDs: refCols,
				LinkedRefs:          linked,
			})
		}
	}
	return nil
}
