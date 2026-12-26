package bind

import (
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func deleteHookDependentErr(what dberr.Msg, ownerFull string, hookName string) error {
	ownerID := qualifiedIdent(ownerFull)
	hookID := nameIdent("delete hook", hookName)
	return dberr.NewMsg(reasons.DependentsExist, dberr.Sprintf("%s: the delete hook %s of the table %s depends on it; drop that delete hook first, in the same transaction or before", what, hookID, ownerID),
		dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable),
		dberr.FieldIdent(reasons.MetadataObjectName, ownerID))
}

func deleteHookDependentCauseErr(cause error, what dberr.Msg, ownerFull string, hookName string) error {
	e, ok := errors.AsType[*dberr.Error](cause)
	if !ok || e.Reason() == reasons.Internal {
		return cause
	}
	ownerID := qualifiedIdent(ownerFull)
	hookID := nameIdent("delete hook", hookName)
	return dberr.NewMsg(reasons.DependentsExist, dberr.Sprintf("%s: the delete hook %s of the table %s fails: %s; drop that delete hook first, in the same transaction or before", what, hookID, ownerID, e.Msg()),
		dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable),
		dberr.FieldIdent(reasons.MetadataObjectName, ownerID))
}

func bindAlterAddOnDelete(b alterBinder, act *syntax.SchemaAlteration, a *alteration) error {
	t, err := alteredTable(a)
	if err != nil {
		return err
	}
	if tableHasTTL(t) {
		return notBuilt(dberr.Sprintf("this server does not build ON DELETE EMIT INTO delete hooks on a table with TTL"))
	}
	return bindOneOnDeleteEmit(ddlBinder(b), t, a.full, act.OnDelete)
}

func bindAlterDropOnDelete(act *syntax.SchemaAlteration, a *alteration) error {
	t, err := alteredTable(a)
	if err != nil {
		return err
	}
	name := act.OnDeleteName.Name
	i := slices.IndexFunc(t.OnDeleteEmits, func(h catalog.OnDeleteEmit) bool {
		return h.Stage == catalog.StagePublic && h.Name == name
	})
	if i < 0 {
		fullID := qualifiedIdent(a.full)
		hookID := dberr.IdentOf(act.OnDeleteName)
		return dberr.NewMsg(reasons.ObjectNotFound, dberr.Sprintf("the table %s has no delete hook named %s", fullID, hookID),
			dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable),
			dberr.FieldIdent(reasons.MetadataObjectName, fullID))
	}
	t.OnDeleteEmits = slices.Delete(t.OnDeleteEmits, i, i+1)
	return nil
}

func resolveDeleteHookObjectName(scan catalog.Scan, kind catalog.ObjectKind, id catalog.ObjectID) (string, error) {
	if scan == nil {
		return "", dberr.Internal(errors.New("checking delete hooks requires a catalog scanner"))
	}
	full, found, err := scan.ObjectFullNameByID(kind, id)
	if err != nil {
		return "", err
	}
	if !found {
		return "", dberr.Internal(fmt.Errorf("the %s %d referenced by a delete hook has no catalog name", kind, id))
	}
	return full, nil
}

func loadHookTargetEvents(cat catalog.Reader, target catalog.EmitTarget) (catalog.ObjectKind, catalog.ObjectID, *catalog.EventSchema, error) {
	kind, id, ok := catalog.OnDeleteEmitTargetID(target)
	if !ok {
		return 0, 0, nil, dberr.Internal(fmt.Errorf("delete hook has unsupported target %T", target))
	}
	d, found, err := cat.Descriptor(id)
	if err != nil {
		return 0, 0, nil, err
	}
	if !found || d.Object().Kind != kind {
		return 0, 0, nil, dberr.Internal(fmt.Errorf("delete hook target %s %d has no descriptor", kind, id))
	}
	events, ok := catalog.EventsOf(d)
	if !ok {
		return 0, 0, nil, dberr.Internal(fmt.Errorf("delete hook target %s %d has no event schema", kind, id))
	}
	return kind, id, events, nil
}

func checkDropColumnDeleteHooks(a *alteration, col catalog.Column) error {
	oldTbl, isTable := a.old.table()
	if !isTable {
		return nil
	}
	what := dberr.Sprintf("DROP COLUMN %s of the table %s", dberr.IdentOf(col), qualifiedIdent(a.full))
	for _, h := range oldTbl.OnDeleteEmits {
		if slices.Contains(h.ReferencedColumnIDs, col.ID) {
			return deleteHookDependentErr(what, a.full, h.Name)
		}
	}
	return nil
}

func checkDeleteHooksAfterColumnChange(b alterBinder, a *alteration, changedCol catalog.Column) error {
	defTbl, isTable := a.def.table()
	if !isTable || len(defTbl.OnDeleteEmits) == 0 {
		return nil
	}
	what := dberr.Sprintf("altering the column %s of the table %s", dberr.IdentOf(changedCol), qualifiedIdent(a.full))
	cat := changedObjects{base: b.s.cfg.catalog.Uses, defs: []catalog.Descriptor{a.object}}
	cb := newBinder(bindConfig{catalog: Catalog{Uses: cat, Reads: b.s.cfg.catalog.Reads, Snapshot: b.s.cfg.catalog.Snapshot, Scan: b.s.cfg.catalog.Scan}, scope: b.s.cfg.scope}, nil, 0)
	for hi, h := range defTbl.OnDeleteEmits {
		if err := bindKeptDeleteHook(alterBinder(cb), cat, defTbl, a.full, hi, h, true, nil); err != nil {
			return deleteHookDependentCauseErr(err, what, a.full, h.Name)
		}
	}
	return nil
}

func findIncomingHookOnTable(tbl *catalog.Table, hookID ids.DeleteHookID) (catalog.OnDeleteEmit, bool) {
	for _, h := range tbl.OnDeleteEmits {
		if h.ID == hookID {
			return h, true
		}
	}
	return catalog.OnDeleteEmit{}, false
}

func checkTargetAddColumnDeleteHooks(b alterBinder, a *alteration, colDef *syntax.ColumnDef, typ types.Type) error {
	if typ.Nullable() || colDef.Default != nil || colDef.Generated != nil {
		return nil
	}
	hooks, ok := catalog.IncomingDeleteHooksOf(a.object)
	if !ok || len(hooks) == 0 {
		return nil
	}
	in := hooks[0]
	ownerTbl, err := b.readTable(in.Table)
	if err != nil {
		return err
	}
	ownerFull, err := resolveDeleteHookObjectName(b.s.cfg.catalog.Scan, catalog.KindTable, in.Table)
	if err != nil {
		return err
	}
	h, found := findIncomingHookOnTable(ownerTbl, in.Hook)
	if !found {
		return dberr.Internal(fmt.Errorf("the table %d has no delete hook %d listed by %s", in.Table, in.Hook, a.full))
	}
	what := dberr.Sprintf("ADD COLUMN %s of the %s %s", dberr.IdentOf(colDef.Name), objectKindWord(a.kind), qualifiedIdent(a.full))
	return deleteHookDependentErr(what, ownerFull, h.Name)
}

func checkTargetDeleteHooksAfterColumnDrop(b alterBinder, a *alteration, col catalog.Column) error {
	hooks, ok := catalog.IncomingDeleteHooksOf(a.object)
	if !ok || len(hooks) == 0 {
		return nil
	}
	what := dberr.Sprintf("DROP COLUMN %s of the %s %s", dberr.IdentOf(col), objectKindWord(a.kind), qualifiedIdent(a.full))
	for _, in := range hooks {
		ownerTbl, err := b.readTable(in.Table)
		if err != nil {
			return err
		}
		h, found := findIncomingHookOnTable(ownerTbl, in.Hook)
		if !found {
			return dberr.Internal(fmt.Errorf("the table %d has no delete hook %d listed by %s", in.Table, in.Hook, a.full))
		}
		if !slices.Contains(h.TargetColumnIDs, col.ID) {
			continue
		}
		ownerFull, err := resolveDeleteHookObjectName(b.s.cfg.catalog.Scan, catalog.KindTable, in.Table)
		if err != nil {
			return err
		}
		return deleteHookDependentErr(what, ownerFull, h.Name)
	}
	return nil
}

func checkTargetDeleteHooksAfterChange(b alterBinder, a *alteration, changedColID catalog.ColumnID, action dberr.Msg) error {
	hooks, ok := catalog.IncomingDeleteHooksOf(a.object)
	if !ok || len(hooks) == 0 {
		return nil
	}
	defCols := a.def.columns()
	pos, found := defCols.ColumnIndex(changedColID)
	if !found {
		return dberr.Internal(fmt.Errorf("the changed column %d is missing from %s %s", changedColID, a.kind, a.full))
	}
	changedCol := defCols.Columns[pos]
	cat := changedObjects{base: b.s.cfg.catalog.Uses, defs: []catalog.Descriptor{a.object}}
	cb := newBinder(bindConfig{catalog: Catalog{Uses: cat, Reads: b.s.cfg.catalog.Reads, Snapshot: b.s.cfg.catalog.Snapshot, Scan: b.s.cfg.catalog.Scan}, scope: b.s.cfg.scope}, nil, 0)
	for _, in := range hooks {
		ownerTbl, err := b.readTable(in.Table)
		if err != nil {
			return err
		}
		h, found := findIncomingHookOnTable(ownerTbl, in.Hook)
		if !found {
			return dberr.Internal(fmt.Errorf("the table %d has no delete hook %d listed by %s", in.Table, in.Hook, a.full))
		}
		ownerFull, err := resolveDeleteHookObjectName(b.s.cfg.catalog.Scan, catalog.KindTable, in.Table)
		if err != nil {
			return err
		}
		if !slices.Contains(h.TargetColumnIDs, changedCol.ID) {
			if !canOmitColumn(defCols, changedCol) {
				return deleteHookDependentErr(action, ownerFull, h.Name)
			}
			continue
		}
		if err := bindKeptDeleteHook(alterBinder(cb), cat, ownerTbl, ownerFull, 0, h, false, nil); err != nil {
			return deleteHookDependentCauseErr(err, action, ownerFull, h.Name)
		}
	}
	return nil
}

func renameFieldInDeleteHooks(b alterBinder, a *alteration, col catalog.Column, path []string, newName string) error {
	defTbl, isTable := a.def.table()
	if !isTable || len(defTbl.OnDeleteEmits) == 0 {
		return nil
	}
	cat := changedObjects{base: b.s.cfg.catalog.Uses, defs: []catalog.Descriptor{defTbl}}
	rewrite := func(x catalog.Expression) (catalog.Expression, error) {
		e, err := parseKept(tableDef{defTbl}, x.SQL)
		if err != nil {
			return catalog.Expression{}, err
		}
		names, err := fieldNamesAt(e, cat, defTbl, a.full, defTbl.ID, col, path)
		if err != nil {
			return catalog.Expression{}, err
		}
		if len(names) == 0 {
			return x, nil
		}
		return catalog.Expression{SQL: replaceNames(x.SQL, names, newName)}, nil
	}
	for i := range defTbl.OnDeleteEmits {
		h := &defTbl.OnDeleteEmits[i]
		if err := visitDeleteHookExprs(i, h, func(k deleteHookKept, x catalog.Expression) error {
			next, err := rewrite(x)
			if err != nil {
				return err
			}
			k.set(tableDef{defTbl}, next.SQL)
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}
