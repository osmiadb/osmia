package bind

import (
	"errors"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// ttlDependent is a table reachable from an altered target via one or more
// IncomingTableLinks that declares at least one row or column TTL.
type ttlDependent struct {
	id   catalog.ObjectID
	full string
	def  *catalog.Table
}

func ttlDependentErr(what dberr.Msg, ownerFull string) error {
	ownerID := qualifiedIdent(ownerFull)
	return dberr.NewMsg(reasons.DependentsExist, dberr.Sprintf("%s: the TTL of the table %s depends on it; drop or change that TTL first, in the same transaction or before", what, ownerID),
		dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable),
		dberr.FieldIdent(reasons.MetadataObjectName, ownerID))
}

func ttlDependentCauseErr(cause error, what dberr.Msg, ownerFull string) error {
	e, ok := errors.AsType[*dberr.Error](cause)
	if !ok || e.Reason() == reasons.Internal {
		return cause
	}
	ownerID := qualifiedIdent(ownerFull)
	return dberr.NewMsg(reasons.DependentsExist, dberr.Sprintf("%s: the TTL of the table %s fails: %s; drop or change that TTL first, in the same transaction or before", what, ownerID, e.Msg()),
		dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable),
		dberr.FieldIdent(reasons.MetadataObjectName, ownerID))
}

func tableHasTTL(t *catalog.Table) bool {
	if t.RowTTL.IsSome() {
		return true
	}
	for _, c := range t.Columns {
		if c.TTL.IsSome() {
			return true
		}
	}
	return false
}

func hasTTLLinkedRef(t *catalog.Table, pred func(catalog.LinkedTableColumnRef) bool) bool {
	if spec, ok := t.RowTTL.Get(); ok && slices.ContainsFunc(spec.LinkedRefs, pred) {
		return true
	}
	for _, c := range t.Columns {
		if spec, ok := c.TTL.Get(); ok && slices.ContainsFunc(spec.LinkedRefs, pred) {
			return true
		}
	}
	return false
}

// collectTTLDependents walks IncomingTableLinks backwards from targetDef
// (through Reads so concurrent TTL declarations conflict) and returns every
// other table that declares a row or column TTL.
func collectTTLDependents(b alterBinder, targetID catalog.ObjectID, targetDef *catalog.Table) ([]ttlDependent, error) {
	if targetDef == nil || len(targetDef.IncomingTableLinks) == 0 {
		return nil, nil
	}
	visited := map[catalog.ObjectID]bool{targetID: true}
	type item struct {
		id   catalog.ObjectID
		full string
		def  *catalog.Table
	}
	queue := []item{{id: targetID, def: targetDef}}
	var out []ttlDependent
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, in := range cur.def.IncomingTableLinks {
			if in.ChildKind != catalog.KindTable || visited[in.Table] {
				continue
			}
			visited[in.Table] = true
			def, err := b.readTable(in.Table)
			if err != nil {
				return nil, err
			}
			if tableHasTTL(def) {
				out = append(out, ttlDependent{id: in.Table, full: in.TableName, def: def})
			}
			queue = append(queue, item{id: in.Table, full: in.TableName, def: def})
		}
	}
	return out, nil
}

// bindAlterTTL binds SET TTL, DROP TTL, ALTER COLUMN ... SET TTL, and
// ALTER COLUMN ... DROP TTL on a table into a.
func bindAlterTTL(b alterBinder, act *syntax.SchemaAlteration, a *alteration) error {
	t, err := alteredTable(a)
	if err != nil {
		return err
	}
	switch act.Action {
	case syntax.AlterSetTTL:
		for _, in := range t.IncomingTableLinks {
			if in.Enforced {
				linkIdent := dberr.Qualified(in.TableIdent(), in.LinkIdent())
				return dberr.NewMsg(reasons.DependentsExist, dberr.Sprintf("SET TTL on the table %s: the ENFORCED link %s points to it; drop that link first", qualifiedIdent(a.full), linkIdent),
					dberr.Field(reasons.MetadataObjectType, catalog.ObjectLink),
					dberr.FieldIdent(reasons.MetadataObjectName, linkIdent))
			}
		}
		refCols, linked, err := bindTTLExpr(ddlBinder(b), t, a.full, act.TTL, dberr.Sprintf("the row TTL of the table %s", qualifiedIdent(a.full)), b.s.out, nil)
		if err != nil {
			return err
		}
		t.RowTTL = opt.Some(catalog.TableTTLSpec{
			Expr:                catalog.Expression{SQL: ttlExprSQL(act.TTL, act.TTLText)},
			ReferencedColumnIDs: refCols,
			LinkedRefs:          linked,
		})
	case syntax.AlterDropTTL:
		t.RowTTL = opt.None[catalog.TableTTLSpec]()
	case syntax.AlterSetColumnTTL:
		what := dberr.Sprintf("ALTER COLUMN %s SET TTL", dberr.IdentOf(act.Column))
		pos, err := alterColumnOf(a, act.Column, what)
		if err != nil {
			return err
		}
		col := t.Columns[pos]
		if err := checkPendingColumnAlter(t, a.full, col.ID, what); err != nil {
			return err
		}
		if _, err := bindTTLSetExpr(ddlBinder(b), t, a.full, pos, act.TTLSet); err != nil {
			return err
		}
		refCols, linked, err := bindTTLExpr(ddlBinder(b), t, a.full, act.TTL, dberr.Sprintf("the TTL of the column %s of the table %s", dberr.IdentOf(col), qualifiedIdent(a.full)), b.s.out, nil)
		if err != nil {
			return err
		}
		t.Columns[pos].TTL = opt.Some(catalog.ColumnTTLSpec{
			Expr:                catalog.Expression{SQL: ttlExprSQL(act.TTL, act.TTLText)},
			SetExpr:             catalog.Expression{SQL: ttlExprSQL(act.TTLSet, act.TTLSetText)},
			ReferencedColumnIDs: refCols,
			LinkedRefs:          linked,
		})
	case syntax.AlterDropColumnTTL:
		what := dberr.Sprintf("ALTER COLUMN %s DROP TTL", dberr.IdentOf(act.Column))
		pos, err := alterColumnOf(a, act.Column, what)
		if err != nil {
			return err
		}
		t.Columns[pos].TTL = opt.None[catalog.ColumnTTLSpec]()
	case syntax.AlterAddColumn, syntax.AlterDropColumn, syntax.AlterRenameTable, syntax.AlterRenameColumn,
		syntax.AlterSetDefault, syntax.AlterDropDefault, syntax.AlterSetDataType, syntax.AlterDropExpression,
		syntax.AlterAddField, syntax.AlterRenameField, syntax.AlterDropField, syntax.AlterAddIndex,
		syntax.AlterDropIndex, syntax.AlterRebuildIndex, syntax.AlterAddConstraint, syntax.AlterDropConstraint,
		syntax.AlterRebuildConstraint, syntax.AlterAddLink, syntax.AlterDropLink:
		return dberr.Internal(errors.New("bindAlterTTL called with non-TTL alter action"))
	default:
		return dberr.Internal(errors.New("bindAlterTTL called with non-TTL alter action"))
	}
	return nil
}

// bindAddColumnTTL binds the TTL (<expr>) SET <constant> clause of ADD COLUMN
// on a table at colPos.
func bindAddColumnTTL(b alterBinder, a *alteration, c *syntax.ColumnDef, colPos int) error {
	t, err := alteredTable(a)
	if err != nil {
		return err
	}
	pos := catalog.ColPos(colPos)
	col := t.Columns[pos]
	if _, err := bindTTLSetExpr(ddlBinder(b), t, a.full, pos, c.TTLSet); err != nil {
		return err
	}
	refCols, linked, err := bindTTLExpr(ddlBinder(b), t, a.full, c.TTL, dberr.Sprintf("the TTL of the column %s of the table %s", dberr.IdentOf(col), qualifiedIdent(a.full)), b.s.out, nil)
	if err != nil {
		return err
	}
	t.Columns[pos].TTL = opt.Some(catalog.ColumnTTLSpec{
		Expr:                catalog.Expression{SQL: ttlExprSQL(c.TTL, c.TTLText)},
		SetExpr:             catalog.Expression{SQL: ttlExprSQL(c.TTLSet, c.TTLSetText)},
		ReferencedColumnIDs: refCols,
		LinkedRefs:          linked,
	})
	return nil
}

// checkDropLinkTTL fails with DEPENDENTS_EXIST (objectType = "TABLE") when
// linkID on a.old is traversed by any row or column TTL on a.old itself or on
// another table transitively linked to a.old.
func checkDropLinkTTL(b alterBinder, a *alteration, linkID catalog.LinkID, linkIdent dberr.Ident) error {
	oldTbl, isTable := a.old.table()
	if !isTable {
		return nil
	}
	ownerID := oldTbl.ID
	pred := func(r catalog.LinkedTableColumnRef) bool {
		return r.OwnerTable == ownerID && r.Link == linkID
	}
	what := dberr.Sprintf("DROP LINK %s of the table %s", linkIdent, qualifiedIdent(a.full))
	if hasTTLLinkedRef(oldTbl, pred) {
		return ttlDependentErr(what, a.full)
	}
	deps, err := collectTTLDependents(b, ownerID, oldTbl)
	if err != nil {
		return err
	}
	for _, d := range deps {
		if hasTTLLinkedRef(d.def, pred) {
			return ttlDependentErr(what, d.full)
		}
	}
	return nil
}

// checkDropColumnTTL fails with DEPENDENTS_EXIST (objectType = "TABLE") when
// col on a.old is referenced by the table's row TTL, another column's TTL, or
// any TTL traversing a link to a.old. col's own column TTL is dropped with col
// and does not block the drop.
func checkDropColumnTTL(b alterBinder, a *alteration, col catalog.Column) error {
	oldTbl, isTable := a.old.table()
	if !isTable {
		return nil
	}
	ownerID := oldTbl.ID
	what := dberr.Sprintf("DROP COLUMN %s of the table %s", dberr.IdentOf(col), qualifiedIdent(a.full))
	pred := func(r catalog.LinkedTableColumnRef) bool {
		tid, hasCol := r.TargetColumn.Get()
		return hasCol && r.TargetTable == ownerID && tid == col.ID
	}
	if spec, ok := oldTbl.RowTTL.Get(); ok {
		if slices.Contains(spec.ReferencedColumnIDs, col.ID) || slices.ContainsFunc(spec.LinkedRefs, pred) {
			return ttlDependentErr(what, a.full)
		}
	}
	for _, other := range oldTbl.Columns {
		if other.ID == col.ID {
			continue
		}
		if spec, ok := other.TTL.Get(); ok {
			if slices.Contains(spec.ReferencedColumnIDs, col.ID) || slices.ContainsFunc(spec.LinkedRefs, pred) {
				return ttlDependentErr(what, a.full)
			}
		}
	}
	deps, err := collectTTLDependents(b, ownerID, oldTbl)
	if err != nil {
		return err
	}
	for _, d := range deps {
		if hasTTLLinkedRef(d.def, pred) {
			return ttlDependentErr(what, d.full)
		}
	}
	return nil
}

// checkTTLAfterColumnChange re-validates every TTL expression and replacement
// expression on a.def and every cross-table TTL referencing changedCol on
// a.def against the post-change descriptors, returning DEPENDENTS_EXIST
// (objectType = "TABLE") on failure.
func checkTTLAfterColumnChange(b alterBinder, a *alteration, changedCol catalog.Column) error {
	defTbl, isTable := a.def.table()
	if !isTable {
		return nil
	}
	oldTbl, _ := a.old.table()
	what := dberr.Sprintf("altering the column %s of the table %s", dberr.IdentOf(changedCol), qualifiedIdent(a.full))
	defs := []catalog.Descriptor{a.object}
	for _, p := range a.peers {
		defs = append(defs, p.Def)
	}
	cb := newBinder(bindConfig{catalog: Catalog{Uses: changedObjects{base: b.s.cfg.catalog.Uses, defs: defs}, Reads: b.s.cfg.catalog.Reads, Snapshot: b.s.cfg.catalog.Snapshot}, scope: b.s.cfg.scope}, nil, 0)
	if spec, ok := defTbl.RowTTL.Get(); ok {
		e, err := parseKept(a.def, spec.Expr.SQL)
		if err != nil {
			return err
		}
		if _, _, err := bindTTLExpr(ddlBinder(cb), defTbl, a.full, e, dberr.Sprintf("the row TTL of the table %s", qualifiedIdent(a.full)), nil, nil); err != nil {
			return ttlDependentCauseErr(err, what, a.full)
		}
	}
	for pos, c := range defTbl.Columns {
		spec, ok := c.TTL.Get()
		if !ok {
			continue
		}
		e, err := parseKept(a.def, spec.Expr.SQL)
		if err != nil {
			return err
		}
		if _, _, err := bindTTLExpr(ddlBinder(cb), defTbl, a.full, e, dberr.Sprintf("the TTL of the column %s of the table %s", dberr.IdentOf(c), qualifiedIdent(a.full)), nil, nil); err != nil {
			return ttlDependentCauseErr(err, what, a.full)
		}
		se, err := parseKept(a.def, spec.SetExpr.SQL)
		if err != nil {
			return err
		}
		if _, err := bindTTLSetExpr(ddlBinder(cb), defTbl, a.full, catalog.ColPos(pos), se); err != nil {
			return ttlDependentCauseErr(err, what, a.full)
		}
	}
	pred := func(r catalog.LinkedTableColumnRef) bool {
		tid, hasCol := r.TargetColumn.Get()
		return hasCol && r.TargetTable == defTbl.ID && tid == changedCol.ID
	}
	deps, err := collectTTLDependents(b, defTbl.ID, oldTbl)
	if err != nil {
		return err
	}
	for _, d := range deps {
		target := d.def
		if i := slices.IndexFunc(a.peers, func(p catalog.TableDefinition) bool { return p.Def.ID == d.id }); i >= 0 {
			target = a.peers[i].Def
		}
		if !hasTTLLinkedRef(target, pred) {
			continue
		}
		if spec, ok := target.RowTTL.Get(); ok && slices.ContainsFunc(spec.LinkedRefs, pred) {
			e, err := parseKept(tableDef{target}, spec.Expr.SQL)
			if err != nil {
				return err
			}
			if _, _, err := bindTTLExpr(ddlBinder(cb), target, d.full, e, dberr.Sprintf("the row TTL of the table %s", qualifiedIdent(d.full)), nil, nil); err != nil {
				return ttlDependentCauseErr(err, what, d.full)
			}
		}
		for _, c := range target.Columns {
			spec, ok := c.TTL.Get()
			if !ok || !slices.ContainsFunc(spec.LinkedRefs, pred) {
				continue
			}
			e, err := parseKept(tableDef{target}, spec.Expr.SQL)
			if err != nil {
				return err
			}
			if _, _, err := bindTTLExpr(ddlBinder(cb), target, d.full, e, dberr.Sprintf("the TTL of the column %s of the table %s", dberr.IdentOf(c), qualifiedIdent(d.full)), nil, nil); err != nil {
				return ttlDependentCauseErr(err, what, d.full)
			}
		}
	}
	return nil
}

// checkTTLAfterAddUnique fails with DEPENDENTS_EXIST (objectType = "TABLE")
// when adding a UNIQUE constraint over uniqueCols violates the SET NULL-only
// rule of a column TTL on any column in uniqueCols.
func checkTTLAfterAddUnique(b alterBinder, t *catalog.Table, uniqueCols []catalog.ColumnID, full string) error {
	for _, colID := range uniqueCols {
		pos, found := t.ColumnIndex(colID)
		if !found {
			continue
		}
		col := t.Columns[pos]
		spec, ok := col.TTL.Get()
		if !ok {
			continue
		}
		se, err := parseKept(tableDef{t}, spec.SetExpr.SQL)
		if err != nil {
			return err
		}
		if _, err := bindTTLSetExpr(ddlBinder(b), t, full, pos, se); err != nil {
			return ttlDependentCauseErr(err, dberr.Sprintf("ADD UNIQUE on the column %s of the table %s", dberr.IdentOf(col), qualifiedIdent(full)), full)
		}
	}
	return nil
}

// renameColumnInTTLPeers rewrites TTL expressions on every other table that
// references colID on a.old via one or more LINK hops.
func renameColumnInTTLPeers(b alterBinder, a *alteration, colID catalog.ColumnID, to string) error {
	oldTbl, isTable := a.old.table()
	if !isTable {
		return nil
	}
	pred := func(r catalog.LinkedTableColumnRef) bool {
		tid, hasCol := r.TargetColumn.Get()
		return hasCol && r.TargetTable == oldTbl.ID && tid == colID
	}
	deps, err := collectTTLDependents(b, oldTbl.ID, oldTbl)
	if err != nil {
		return err
	}
	use := nameUse{table: oldTbl.ID, column: colID}
	for _, d := range deps {
		if !hasTTLLinkedRef(d.def, pred) {
			continue
		}
		pd, err := b.peer(a, d.id, d.full)
		if err != nil {
			return err
		}
		err = b.keptNames(tableDef{d.def}, d.full, func(k keptText, names []namedAt) error {
			if k.kind != keptRowTTL && k.kind != keptColumnTTL {
				return nil
			}
			sql := k.sql(tableDef{d.def})
			if text := renameIn(sql, names, use, to); text != sql {
				k.set(tableDef{pd}, text)
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// renameFieldInTTLs rewrites field path to newName inside TTL expressions on
// a.def itself (direct and self-linked) and on every other table referencing
// (a.def.ID, col.ID) through LINK hops. It runs while col still holds the old
// struct field name.
func renameFieldInTTLs(b alterBinder, a *alteration, col catalog.Column, path []string, newName string) error {
	defTbl, isTable := a.def.table()
	if !isTable {
		return nil
	}
	oldTbl, _ := a.old.table()
	rewrite := func(cat catalog.Reader, target *catalog.Table, targetFull string, x catalog.Expression) (catalog.Expression, error) {
		e, err := parseKept(tableDef{target}, x.SQL)
		if err != nil {
			return catalog.Expression{}, err
		}
		names := fieldNamesAt(e, cat, target, targetFull, defTbl.ID, col, path)
		if len(names) == 0 {
			return x, nil
		}
		return catalog.Expression{SQL: replaceNames(x.SQL, names, newName)}, nil
	}
	rewriteTable := func(cat catalog.Reader, target *catalog.Table, targetFull string, onlyLinked bool) error {
		pred := func(r catalog.LinkedTableColumnRef) bool {
			tid, hasCol := r.TargetColumn.Get()
			return hasCol && r.TargetTable == defTbl.ID && tid == col.ID
		}
		if spec, ok := target.RowTTL.Get(); ok && (!onlyLinked || slices.ContainsFunc(spec.LinkedRefs, pred)) {
			expr, err := rewrite(cat, target, targetFull, spec.Expr)
			if err != nil {
				return err
			}
			spec.Expr = expr
			target.RowTTL = opt.Some(spec)
		}
		for i := range target.Columns {
			spec, ok := target.Columns[i].TTL.Get()
			if !ok || (onlyLinked && !slices.ContainsFunc(spec.LinkedRefs, pred)) {
				continue
			}
			expr, err := rewrite(cat, target, targetFull, spec.Expr)
			if err != nil {
				return err
			}
			spec.Expr = expr
			target.Columns[i].TTL = opt.Some(spec)
		}
		return nil
	}
	selfCat := changedObjects{base: b.s.cfg.catalog.Uses, defs: []catalog.Descriptor{defTbl}}
	if err := rewriteTable(selfCat, defTbl, a.full, false); err != nil {
		return err
	}
	pred := func(r catalog.LinkedTableColumnRef) bool {
		tid, hasCol := r.TargetColumn.Get()
		return hasCol && r.TargetTable == defTbl.ID && tid == col.ID
	}
	deps, err := collectTTLDependents(b, defTbl.ID, oldTbl)
	if err != nil {
		return err
	}
	for _, d := range deps {
		if !hasTTLLinkedRef(d.def, pred) {
			continue
		}
		pd, err := b.peer(a, d.id, d.full)
		if err != nil {
			return err
		}
		peerCat := changedObjects{base: b.s.cfg.catalog.Uses, defs: []catalog.Descriptor{defTbl, pd}}
		if err := rewriteTable(peerCat, pd, d.full, true); err != nil {
			return err
		}
	}
	return nil
}

// fieldNamesAt returns every identifier in e (parsed for owner at ownerFull)
// selecting path within targetCol on targetID, either directly or across LINK
// hops resolved through cat.
func fieldNamesAt(e syntax.Expr, cat catalog.Reader, owner *catalog.Table, ownerFull string, targetID catalog.ObjectID, targetCol catalog.Column, path []string) []*syntax.Ident {
	ownerSchema, ownerShort := catalog.SplitName(ownerFull)
	var out []*syntax.Ident
	follow := func(typ types.Type, at []string, name *syntax.Ident) (types.Type, []string, bool) {
		t := typ.NonNull()
		if t.Kind() != types.Struct {
			return types.Type{}, nil, false
		}
		i := slices.IndexFunc(t.Fields(), func(f types.Field) bool { return f.Name == name.Name })
		if i < 0 {
			return types.Type{}, nil, false
		}
		at = append(slices.Clone(at), name.Name)
		if slices.Equal(at, path) && !slices.Contains(out, name) {
			out = append(out, name)
		}
		return t.Fields()[i].Type, at, true
	}
	resolveTarget := func(ref *syntax.ColumnRef) (types.Type, []string, bool) {
		parts := ref.Parts
		switch {
		case len(parts) > 2 && parts[0].Name == ownerSchema && parts[1].Name == ownerShort:
			parts = parts[2:]
		case len(parts) > 1 && parts[0].Name == ownerShort:
			parts = parts[1:]
		}
		cur := owner
		for i, p := range parts {
			if pos, ok := cur.ColumnIndexByName(p.Name); ok && cur.Columns[pos].Stage == catalog.StagePublic {
				if cur.ID != targetID || cur.Columns[pos].ID != targetCol.ID {
					return types.Type{}, nil, false
				}
				typ, at, ok := targetCol.Type, []string{}, true
				for _, fp := range parts[i+1:] {
					if typ, at, ok = follow(typ, at, fp); !ok {
						break
					}
				}
				return typ, at, ok
			}
			lnk, ok := cur.LinkByName(p.Name)
			if !ok || lnk.Stage != catalog.StagePublic {
				return types.Type{}, nil, false
			}
			d, found, err := cat.Descriptor(lnk.TargetTable)
			if err != nil || !found {
				return types.Type{}, nil, false
			}
			next, ok := d.(*catalog.Table)
			if !ok {
				return types.Type{}, nil, false
			}
			cur = next
		}
		return types.Type{}, nil, false
	}
	syntax.Walk(e, func(n syntax.Node) syntax.WalkAction {
		switch n := n.(type) {
		case *syntax.Query:
			return syntax.WalkSkip
		case *syntax.ColumnRef:
			resolveTarget(n)
		case *syntax.Fold:
			ref, isRef := n.First.(*syntax.ColumnRef)
			if !isRef {
				return syntax.WalkContinue
			}
			typ, at, ok := resolveTarget(ref)
			for _, st := range n.Steps {
				if !ok {
					return syntax.WalkContinue
				}
				switch st.Op {
				case syntax.OpField:
					typ, at, ok = follow(typ, at, st.Name)
				case syntax.OpIndex:
					switch t := typ.NonNull(); t.Kind() {
					case types.Array:
						typ = t.Elem()
					case types.Map:
						typ = t.Value()
					case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
						types.String, types.Bytes, types.UUID, types.Timestamp, types.Date,
						types.Interval, types.JSON, types.Struct, types.Nominal:
						ok = false
					}
				case syntax.OpAdd, syntax.OpSub, syntax.OpMul, syntax.OpDiv, syntax.OpMod,
					syntax.OpEq, syntax.OpNe, syntax.OpLt, syntax.OpLe, syntax.OpGt, syntax.OpGe,
					syntax.OpDistinct, syntax.OpNotDistinct, syntax.OpJSON, syntax.OpJSONText, syntax.OpProject:
					ok = false
				}
			}
		}
		return syntax.WalkContinue
	})
	return out
}
