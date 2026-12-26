package bind

import (
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// bindWithTTL binds p as Bind does while enabling internal row and column TTL
// DDL validation. Public Bind leaves allowTTLDDL false so public TTL DDL stays
// fail-closed with UNIMPLEMENTED.
func bindWithTTL(p *syntax.Parsed, c Catalog, req Request) (Bound, error) {
	cfg := configOf(c, req)
	cfg.allowTTLDDL = true
	return bindParsed(p, cfg, req.Paginated)
}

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

// bindTTLExpr validates e as a row or column TTL expiration expression on t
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
	x, err := exprBinder(cb).compile(e, sc)
	if err != nil {
		return nil, nil, err
	}
	if !typerule.IsNull(x.typ) && x.typ.ValueType().Kind() != types.Timestamp {
		return nil, nil, typerule.Mismatch(e.Pos(), dberr.Sprintf("%s has the type %s; a TTL expression has the type TIMESTAMP, a nominal type over TIMESTAMP, or Nullable thereof", what, dberr.IdentOf(x.typ)))
	}
	return collector.refCols, collector.linked, nil
}

// checkTTLSetConstant enforces that a column TTL SET replacement expression is
// a constant literal, negative number, CAST of a constant, or composite
// literal of constants.
func checkTTLSetConstant(e syntax.Expr) error {
	switch e := e.(type) {
	case *syntax.Literal, *syntax.TypedLiteral:
		return nil
	case *syntax.Unary:
		if _, ok := typerule.NegativeNumber(e); ok {
			return nil
		}
		return notConstant(e.At, dberr.Sprintf("an operator"))
	case *syntax.Cast:
		return checkTTLSetConstant(e.X)
	case *syntax.ArrayLit:
		for _, elem := range e.Elems {
			if err := checkTTLSetConstant(elem); err != nil {
				return err
			}
		}
		return nil
	case *syntax.StructLit:
		for _, f := range e.Fields {
			if err := checkTTLSetConstant(f.X); err != nil {
				return err
			}
		}
		return nil
	case *syntax.MapLit:
		for _, k := range e.Keys {
			if err := checkTTLSetConstant(k); err != nil {
				return err
			}
		}
		for _, v := range e.Values {
			if err := checkTTLSetConstant(v); err != nil {
				return err
			}
		}
		return nil
	case *syntax.ColumnRef:
		return notConstant(e.Pos(), dberr.Sprintf("a column"))
	case *syntax.Param:
		return notConstant(e.At, dberr.Sprintf("a parameter"))
	case *syntax.Call:
		return notConstant(e.Pos(), dberr.Sprintf("a function"))
	case *syntax.Subquery, *syntax.Exists, *syntax.ArrayQuery:
		return notConstant(e.Pos(), dberr.Sprintf("a query"))
	}
	return notConstant(e.Pos(), dberr.Sprintf("an operator"))
}

func columnInUnique(t *catalog.Table, colID catalog.ColumnID) bool {
	for _, u := range t.Uniques {
		if slices.Contains(u.Columns, colID) {
			return true
		}
	}
	return false
}

func columnInEnforcedLink(t *catalog.Table, colID catalog.ColumnID) bool {
	for _, l := range t.Links {
		if l.Enforced && slices.Contains(l.Columns, colID) {
			return true
		}
	}
	return false
}

func checkColumnAllowsTTL(t *catalog.Table, col catalog.Column, full string) error {
	fullID := qualifiedIdent(full)
	colID := dberr.IdentOf(col)
	switch {
	case slices.Contains(t.PrimaryKey.Columns, col.ID):
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the column %s of the table %s is a column of its primary key and takes no column TTL", colID, fullID))
	case col.ID == t.TenantColumn:
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the column %s of the table %s is the column of its TENANT KEY and takes no column TTL", colID, fullID))
	case col.AutoIncrement:
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the column %s of the table %s is an AUTO_INCREMENT column and takes no column TTL", colID, fullID))
	case col.Generated != nil:
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the column %s of the table %s is a generated column and takes no column TTL", colID, fullID))
	case !col.Type.Nullable() && columnInEnforcedLink(t, col.ID):
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the column %s of the table %s is a non-Nullable column of an ENFORCED link and takes no column TTL", colID, fullID))
	}
	return nil
}

// bindTTLSetExpr validates the replacement expression setExpr for col on t,
// checking column eligibility, constant-only syntax, type compatibility,
// UNIQUE and nullable ENFORCED link SET NULL-only rules, and single-column
// CHECK constraints.
func bindTTLSetExpr(b ddlBinder, t *catalog.Table, full string, colPos catalog.ColPos, setExpr syntax.Expr) (types.Value, error) {
	col := t.Columns[colPos]
	if err := checkColumnAllowsTTL(t, col, full); err != nil {
		return types.Value{}, err
	}
	if err := checkTTLSetConstant(setExpr); err != nil {
		return types.Value{}, err
	}
	cb := newBinder(bindConfig{catalog: b.s.cfg.catalog, scope: b.s.cfg.scope}, nil, 0)
	x, err := exprBinder(cb).assigned(setExpr, col, &scope{})
	if err != nil {
		return types.Value{}, err
	}
	val, err := x.Eval(nil, &Env{Work: unbounded{}})
	if err != nil {
		return types.Value{}, err
	}
	fullID := qualifiedIdent(full)
	colID := dberr.IdentOf(col)
	if val.IsNull() && !col.Type.Nullable() {
		return types.Value{}, typerule.Mismatch(setExpr.Pos(), dberr.Sprintf("the column %s of the table %s does not allow NULL, so its column TTL cannot use SET NULL", colID, fullID))
	}
	if !val.IsNull() {
		if columnInUnique(t, col.ID) {
			return types.Value{}, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the column %s of the table %s belongs to a UNIQUE constraint, so its column TTL allows only SET NULL", colID, fullID))
		}
		if col.Type.Nullable() && columnInEnforcedLink(t, col.ID) {
			return types.Value{}, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the column %s of the table %s is a Nullable column of an ENFORCED link, so its column TTL allows only SET NULL", colID, fullID))
		}
	}
	if err := checkSingleColumnChecks(b, t, full, colPos, val); err != nil {
		return types.Value{}, err
	}
	return val, nil
}

func checkSingleColumnChecks(b ddlBinder, t *catalog.Table, full string, colPos catalog.ColPos, val types.Value) error {
	if len(t.Checks) == 0 {
		return nil
	}
	row := make([]types.Value, len(t.Columns))
	for i := range row {
		row[i] = types.Null()
	}
	row[colPos] = val
	col := t.Columns[colPos]
	for _, ck := range t.Checks {
		e, err := parseKept(tableDef{t}, ck.Condition.SQL)
		if err != nil {
			return err
		}
		reads := map[int]bool{}
		x, err := b.checkCondition(e, defRow(tableDef{t}, full), reads)
		if err != nil {
			return err
		}
		if len(reads) != 1 || !reads[int(colPos)] {
			continue
		}
		compiled := Check{Name: ck.Name, NameIdent: dberr.IdentOf(ck), Condition: x.AsEval()}
		ok, err := compiled.Holds(row, &Env{Work: unbounded{}})
		if err != nil {
			if de, isDB := errors.AsType[*dberr.Error](err); isDB && de.Reason() == reasons.Internal {
				return err
			}
			continue
		}
		if !ok {
			return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the column TTL replacement of the column %s of the table %s always breaks the CHECK constraint %s", dberr.IdentOf(col), qualifiedIdent(full), dberr.IdentOf(ck)))
		}
	}
	return nil
}

func ttlExprSQL(e syntax.Expr, raw string) string {
	if raw != "" {
		return raw
	}
	return syntax.FormatExpr(e)
}

func bindCreateTableTTL(b ddlBinder, t *catalog.Table, s *syntax.CreateTable, full string) error {
	if len(s.InTupleTTLs) > 1 {
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the table %s declares %d row TTL clauses; a table declares at most one", qualifiedIdent(full), len(s.InTupleTTLs)))
	}
	if len(s.InTupleTTLs) == 1 {
		for _, in := range t.IncomingTableLinks {
			if in.Enforced {
				return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the table %s cannot declare both a row TTL and the ENFORCED link %s pointing to itself", qualifiedIdent(full), in.LinkIdent()))
			}
		}
		var raw string
		if len(s.InTupleTTLTexts) > 0 {
			raw = s.InTupleTTLTexts[0]
		}
		refCols, linked, err := bindTTLExpr(b, t, full, s.InTupleTTLs[0], dberr.Sprintf("the row TTL of the table %s", qualifiedIdent(full)), b.s.out, nil)
		if err != nil {
			return err
		}
		t.RowTTL = opt.Some(catalog.TableTTLSpec{
			Expr:                catalog.Expression{SQL: ttlExprSQL(s.InTupleTTLs[0], raw)},
			ReferencedColumnIDs: refCols,
			LinkedRefs:          linked,
		})
	}
	for i, c := range s.Columns {
		if c.TTL == nil {
			continue
		}
		colPos := catalog.ColPos(i)
		col := t.Columns[colPos]
		if _, err := bindTTLSetExpr(b, t, full, colPos, c.TTLSet); err != nil {
			return err
		}
		what := dberr.Sprintf("the TTL of the column %s of the table %s", dberr.IdentOf(col), qualifiedIdent(full))
		refCols, linked, err := bindTTLExpr(b, t, full, c.TTL, what, b.s.out, nil)
		if err != nil {
			return err
		}
		t.Columns[colPos].TTL = opt.Some(catalog.ColumnTTLSpec{
			Expr:                catalog.Expression{SQL: ttlExprSQL(c.TTL, c.TTLText)},
			SetExpr:             catalog.Expression{SQL: ttlExprSQL(c.TTLSet, c.TTLSetText)},
			ReferencedColumnIDs: refCols,
			LinkedRefs:          linked,
		})
	}
	return nil
}
