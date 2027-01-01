package bind

import (
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// ttlDependent is a table reachable from an altered target via one or more
// IncomingTableLinks that declares a row TTL.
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

// collectTTLDependents walks IncomingTableLinks backwards from targetDef
// (through Reads so concurrent TTL declarations conflict) and returns every
// other table that declares a row TTL.
func collectTTLDependents(b ddlBinder, targetDef *catalog.Table) ([]ttlDependent, error) {
	var out []ttlDependent
	err := catalog.WalkIncomingTables(targetDef, b.readTable, func(in catalog.IncomingTableLink, def *catalog.Table) (bool, error) {
		if def.RowTTL.IsSome() {
			out = append(out, ttlDependent{id: in.Table, full: in.TableName, def: def})
		}
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// bindAlterTTL binds SET TTL and DROP TTL on a table into a.
func bindAlterTTL(b ddlBinder, act *syntax.SchemaAlteration, a *alteration) error {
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
		refCols, linked, err := bindTTLExpr(b, t, a.full, act.TTL, dberr.Sprintf("the row TTL of the table %s", qualifiedIdent(a.full)), b.s.out, nil)
		if err != nil {
			return err
		}
		t.RowTTL = opt.Some(catalog.TableTTLSpec{
			Expr:                catalog.Expression{SQL: act.TTLText},
			ReferencedColumnIDs: refCols,
			LinkedRefs:          linked,
		})
	case syntax.AlterDropTTL:
		t.RowTTL = opt.None[catalog.TableTTLSpec]()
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

// checkDropLinkTTL fails with DEPENDENTS_EXIST (objectType = "TABLE") when
// linkID on a.old is traversed by the row TTL on a.old itself or on another
// table transitively linked to a.old.
func checkDropLinkTTL(b ddlBinder, a *alteration, linkID catalog.LinkID, linkIdent dberr.Ident) error {
	oldTbl, isTable := a.old.table()
	if !isTable {
		return nil
	}
	ownerID := oldTbl.ID
	pred := func(r catalog.LinkedTableColumnRef) bool {
		return r.OwnerTable == ownerID && r.Link == linkID
	}
	what := dberr.Sprintf("DROP LINK %s of the table %s", linkIdent, qualifiedIdent(a.full))
	if oldTbl.HasTTLLinkedRef(pred) {
		return ttlDependentErr(what, a.full)
	}
	deps, err := collectTTLDependents(b, oldTbl)
	if err != nil {
		return err
	}
	for _, d := range deps {
		if d.def.HasTTLLinkedRef(pred) {
			return ttlDependentErr(what, d.full)
		}
	}
	return nil
}

// checkDropColumnTTL fails with DEPENDENTS_EXIST (objectType = "TABLE") when
// col on a.old is referenced by the table's row TTL or any row TTL traversing
// a link to a.old.
func checkDropColumnTTL(b ddlBinder, a *alteration, col catalog.Column) error {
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
	deps, err := collectTTLDependents(b, oldTbl)
	if err != nil {
		return err
	}
	for _, d := range deps {
		if d.def.HasTTLLinkedRef(pred) {
			return ttlDependentErr(what, d.full)
		}
	}
	return nil
}

// checkTTLAfterColumnChange re-validates the row TTL expression on a.def and
// every cross-table row TTL referencing changedCol on a.def against the
// post-change descriptors, returning DEPENDENTS_EXIST (objectType = "TABLE") on
// failure.
func checkTTLAfterColumnChange(b ddlBinder, a *alteration, changedCol catalog.Column) error {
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
		if _, _, err := bindTTLExpr(cb.ddl(), defTbl, a.full, e, dberr.Sprintf("the row TTL of the table %s", qualifiedIdent(a.full)), nil, nil); err != nil {
			return ttlDependentCauseErr(err, what, a.full)
		}
	}
	pred := func(r catalog.LinkedTableColumnRef) bool {
		tid, hasCol := r.TargetColumn.Get()
		return hasCol && r.TargetTable == defTbl.ID && tid == changedCol.ID
	}
	deps, err := collectTTLDependents(b, oldTbl)
	if err != nil {
		return err
	}
	for _, d := range deps {
		target := d.def
		if i := slices.IndexFunc(a.peers, func(p catalog.TableDefinition) bool { return p.Def.ID == d.id }); i >= 0 {
			target = a.peers[i].Def
		}
		if !target.HasTTLLinkedRef(pred) {
			continue
		}
		if spec, ok := target.RowTTL.Get(); ok && slices.ContainsFunc(spec.LinkedRefs, pred) {
			e, err := parseKept(tableDef{target}, spec.Expr.SQL)
			if err != nil {
				return err
			}
			if _, _, err := bindTTLExpr(cb.ddl(), target, d.full, e, dberr.Sprintf("the row TTL of the table %s", qualifiedIdent(d.full)), nil, nil); err != nil {
				return ttlDependentCauseErr(err, what, d.full)
			}
		}
	}
	return nil
}

// renameColumnInTTLPeers rewrites row TTL expressions on every other table that
// references colID on a.old via one or more LINK hops.
func renameColumnInTTLPeers(b ddlBinder, a *alteration, colID catalog.ColumnID, to string) error {
	oldTbl, isTable := a.old.table()
	if !isTable {
		return nil
	}
	pred := func(r catalog.LinkedTableColumnRef) bool {
		tid, hasCol := r.TargetColumn.Get()
		return hasCol && r.TargetTable == oldTbl.ID && tid == colID
	}
	deps, err := collectTTLDependents(b, oldTbl)
	if err != nil {
		return err
	}
	use := nameUse{table: oldTbl.ID, column: colID}
	for _, d := range deps {
		if !d.def.HasTTLLinkedRef(pred) {
			continue
		}
		pd, err := b.peer(a, d.id, d.full)
		if err != nil {
			return err
		}
		err = b.keptNames(tableDef{d.def}, d.full, func(k keptText, names []namedAt) error {
			switch k.(type) {
			case keptRowTTL:
				sql := k.sql(tableDef{d.def})
				if text := renameIn(sql, names, use, to); text != sql {
					k.set(tableDef{pd}, text)
				}
			case keptGenerated, keptCheck:
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// renameFieldInTTLs rewrites field path to newName inside row TTL expressions
// on a.def itself (direct and self-linked) and on every other table referencing
// (a.def.ID, col.ID) through LINK hops. It runs while col still holds the old
// struct field name.
func renameFieldInTTLs(b ddlBinder, a *alteration, col catalog.Column, path []string, newName string) error {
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
		names, err := fieldNamesAt(e, cat, target, targetFull, defTbl.ID, col, path)
		if err != nil {
			return catalog.Expression{}, err
		}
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
	deps, err := collectTTLDependents(b, oldTbl)
	if err != nil {
		return err
	}
	for _, d := range deps {
		if !d.def.HasTTLLinkedRef(pred) {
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
func fieldNamesAt(e syntax.Expr, cat catalog.Reader, owner *catalog.Table, ownerFull string, targetID catalog.ObjectID, targetCol catalog.Column, path []string) ([]*syntax.Ident, error) {
	ownerSchema, ownerShort := catalog.SplitName(ownerFull)
	return walkFieldNames(e, path, func(ref *syntax.ColumnRef, follow fieldFollow) (types.Type, []string, bool, error) {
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
					return types.Type{}, nil, false, nil
				}
				typ, at, ok := targetCol.Type, []string{}, true
				for _, fp := range parts[i+1:] {
					if typ, at, ok = follow(typ, at, fp); !ok {
						break
					}
				}
				return typ, at, ok, nil
			}
			lnk, ok := cur.LinkByName(p.Name)
			if !ok || lnk.Stage != catalog.StagePublic {
				return types.Type{}, nil, false, nil
			}
			d, found, err := cat.Descriptor(lnk.TargetTable)
			if err != nil {
				return types.Type{}, nil, false, err
			}
			next, ok := d.(*catalog.Table)
			if !found || !ok {
				return types.Type{}, nil, false, dberr.Internal(fmt.Errorf("the table %d, which a LINK names, has no definition", lnk.TargetTable))
			}
			cur = next
		}
		return types.Type{}, nil, false, nil
	})
}
