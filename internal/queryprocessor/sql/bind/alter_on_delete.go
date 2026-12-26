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

var errFoundObject = errors.New("found catalog object")

func deleteHookDependentErr(what dberr.Msg, ownerFull string, hookName string) error {
	ownerID := qualifiedIdent(ownerFull)
	hookID := nameIdent("delete hook", hookName)
	return dberr.NewMsg(reasons.DependentsExist, dberr.Sprintf("%s: the delete hook %s of the table %s depends on it; drop that delete hook first, in the same transaction or before", what, hookID, ownerID),
		dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable),
		dberr.FieldIdent(reasons.MetadataObjectName, ownerID),
		dberr.FieldIdent(reasons.MetadataOnDelete, hookID))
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
		dberr.FieldIdent(reasons.MetadataObjectName, ownerID),
		dberr.FieldIdent(reasons.MetadataOnDelete, hookID))
}

func bindAlterAddOnDelete(b alterBinder, act *syntax.SchemaAlteration, a *alteration) error {
	t, err := alteredTable(a)
	if err != nil {
		return err
	}
	return bindOneOnDeleteEmit(ddlBinder(b), t, a.full, act.OnDelete, true)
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
			dberr.FieldIdent(reasons.MetadataObjectName, fullID),
			dberr.FieldIdent(reasons.MetadataOnDelete, hookID))
	}
	t.OnDeleteEmits = slices.Delete(t.OnDeleteEmits, i, i+1)
	return nil
}

func resolveDeleteHookTableName(scan catalog.Scan, tableID catalog.ObjectID) (string, error) {
	if scan == nil {
		return "", dberr.Internal(errors.New("checking incoming delete hooks requires a catalog scanner"))
	}
	var namespaces []struct {
		id   catalog.ObjectID
		name string
	}
	if err := scan.Names(catalog.NoNamespace, func(name string, target catalog.NameTarget) error {
		if target.Kind == catalog.KindNamespace {
			namespaces = append(namespaces, struct {
				id   catalog.ObjectID
				name string
			}{id: target.ID, name: name})
		}
		return nil
	}); err != nil {
		return "", err
	}
	var found string
	for _, ns := range namespaces {
		err := scan.Names(ns.id, func(name string, target catalog.NameTarget) error {
			if target.Kind == catalog.KindTable && target.ID == tableID {
				found = ns.name + "." + name
				return errFoundObject
			}
			return nil
		})
		if errors.Is(err, errFoundObject) {
			return found, nil
		}
		if err != nil {
			return "", err
		}
	}
	return "", dberr.Internal(fmt.Errorf("the table %d referenced by an incoming delete hook has no catalog name", tableID))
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

func bindExistingHookExprs(b alterBinder, cat catalog.Reader, t *catalog.Table, full string, h catalog.OnDeleteEmit) error {
	kind, id, events, err := loadHookTargetEvents(cat, h.Target)
	if err != nil {
		return err
	}
	st := Stream{StreamRef: catalog.StreamRef{Kind: kind, ID: id, Events: events}}
	hookID := nameIdent("delete hook", h.Name)
	what := dberr.Sprintf("the delete hook %s of the table %s", hookID, qualifiedIdent(full))
	if len(h.TargetColumnIDs) == 0 {
		if err := checkOmittable(st); err != nil {
			return err
		}
	} else {
		for j, colID := range h.TargetColumnIDs {
			pos, found := events.ColumnIndex(colID)
			if !found || events.Columns[pos].Stage != catalog.StagePublic {
				return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("target column %d of %s is missing", colID, what))
			}
			col := events.Columns[pos]
			e, err := parseKept(tableDef{t}, h.Values[j].SQL)
			if err != nil {
				return err
			}
			if err := bindOnDeleteExpr(ddlBinder(b), t, full, what, nil, nil, func(cb stmtBinder, sc *scope) (*Expr, error) {
				return exprBinder(cb).assigned(e, col, sc)
			}); err != nil {
				return err
			}
		}
	}
	if x, ok := h.OrderingKey.Get(); ok {
		e, err := parseKept(tableDef{t}, x.SQL)
		if err != nil {
			return err
		}
		if err := bindOnDeleteExpr(ddlBinder(b), t, full, dberr.Sprintf("ORDERING KEY of %s", what), nil, nil, func(cb stmtBinder, sc *scope) (*Expr, error) {
			return eventBinder(cb).emitPart(e, sc, types.Of(types.String))
		}); err != nil {
			return err
		}
	}
	if x, ok := h.Headers.Get(); ok {
		e, err := parseKept(tableDef{t}, x.SQL)
		if err != nil {
			return err
		}
		if err := bindOnDeleteExpr(ddlBinder(b), t, full, dberr.Sprintf("HEADERS of %s", what), nil, nil, func(cb stmtBinder, sc *scope) (*Expr, error) {
			return eventBinder(cb).emitPart(e, sc, headersType())
		}); err != nil {
			return err
		}
	}
	if x, ok := h.Where.Get(); ok {
		e, err := parseKept(tableDef{t}, x.SQL)
		if err != nil {
			return err
		}
		if err := bindOnDeleteExpr(ddlBinder(b), t, full, dberr.Sprintf("WHERE of %s", what), nil, nil, func(cb stmtBinder, sc *scope) (*Expr, error) {
			return exprBinder(cb).condition(e, sc, "WHERE")
		}); err != nil {
			return err
		}
	}
	return nil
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
	cb := newBinder(bindConfig{catalog: Catalog{Uses: cat, Reads: b.s.cfg.catalog.Reads, Snapshot: b.s.cfg.catalog.Snapshot}, scope: b.s.cfg.scope}, nil, 0)
	for _, h := range defTbl.OnDeleteEmits {
		if err := bindExistingHookExprs(alterBinder(cb), cat, defTbl, a.full, h); err != nil {
			return deleteHookDependentCauseErr(err, what, a.full, h.Name)
		}
	}
	return nil
}

func findIncomingHookOnTable(tbl *catalog.Table, hookID uint32) (catalog.OnDeleteEmit, bool) {
	for _, h := range tbl.OnDeleteEmits {
		if uint32(h.ID) == hookID {
			return h, true
		}
	}
	return catalog.OnDeleteEmit{}, false
}

func checkTargetAddColumnDeleteHooks(b alterBinder, a *alteration, colDef *syntax.ColumnDef, typ types.Type) error {
	if typ.Nullable() || colDef.Default != nil || colDef.Generated != nil {
		return nil
	}
	hooks, ok := catalog.IncomingDeleteHooksOf(a.oldObj)
	if !ok || len(hooks) == 0 {
		return nil
	}
	in := hooks[0]
	ownerTbl, err := b.readTable(in.Table)
	if err != nil {
		return err
	}
	ownerFull, err := resolveDeleteHookTableName(b.s.cfg.catalog.Scan, in.Table)
	if err != nil {
		return err
	}
	h, found := findIncomingHookOnTable(ownerTbl, uint32(in.Hook))
	if !found {
		return dberr.Internal(fmt.Errorf("the table %d has no delete hook %d listed by %s", in.Table, in.Hook, a.full))
	}
	what := dberr.Sprintf("ADD COLUMN %s of the %s %s", dberr.IdentOf(colDef.Name), objectKindWord(a.kind), qualifiedIdent(a.full))
	return deleteHookDependentErr(what, ownerFull, h.Name)
}

func checkTargetDeleteHooksAfterColumnDrop(b alterBinder, a *alteration, col catalog.Column) error {
	hooks, ok := catalog.IncomingDeleteHooksOf(a.oldObj)
	if !ok || len(hooks) == 0 {
		return nil
	}
	what := dberr.Sprintf("DROP COLUMN %s of the %s %s", dberr.IdentOf(col), objectKindWord(a.kind), qualifiedIdent(a.full))
	for _, in := range hooks {
		ownerTbl, err := b.readTable(in.Table)
		if err != nil {
			return err
		}
		h, found := findIncomingHookOnTable(ownerTbl, uint32(in.Hook))
		if !found {
			return dberr.Internal(fmt.Errorf("the table %d has no delete hook %d listed by %s", in.Table, in.Hook, a.full))
		}
		if !slices.Contains(h.TargetColumnIDs, col.ID) {
			continue
		}
		ownerFull, err := resolveDeleteHookTableName(b.s.cfg.catalog.Scan, in.Table)
		if err != nil {
			return err
		}
		return deleteHookDependentErr(what, ownerFull, h.Name)
	}
	return nil
}

func checkTargetDeleteHooksAfterChange(b alterBinder, a *alteration, changedCol catalog.Column, action dberr.Msg) error {
	hooks, ok := catalog.IncomingDeleteHooksOf(a.oldObj)
	if !ok || len(hooks) == 0 {
		return nil
	}
	cat := changedObjects{base: b.s.cfg.catalog.Uses, defs: []catalog.Descriptor{a.object}}
	cb := newBinder(bindConfig{catalog: Catalog{Uses: cat, Reads: b.s.cfg.catalog.Reads, Snapshot: b.s.cfg.catalog.Snapshot}, scope: b.s.cfg.scope}, nil, 0)
	for _, in := range hooks {
		ownerTbl, err := b.readTable(in.Table)
		if err != nil {
			return err
		}
		h, found := findIncomingHookOnTable(ownerTbl, uint32(in.Hook))
		if !found {
			return dberr.Internal(fmt.Errorf("the table %d has no delete hook %d listed by %s", in.Table, in.Hook, a.full))
		}
		ownerFull, err := resolveDeleteHookTableName(b.s.cfg.catalog.Scan, in.Table)
		if err != nil {
			return err
		}
		if !slices.Contains(h.TargetColumnIDs, changedCol.ID) {
			if !changedCol.Type.Nullable() && changedCol.Default == nil && changedCol.Generated == nil {
				return deleteHookDependentErr(action, ownerFull, h.Name)
			}
			continue
		}
		if err := bindExistingHookExprs(alterBinder(cb), cat, ownerTbl, ownerFull, h); err != nil {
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
		for j := range h.Values {
			next, err := rewrite(h.Values[j])
			if err != nil {
				return err
			}
			h.Values[j] = next
		}
		for _, field := range []*opt.Val[catalog.Expression]{&h.OrderingKey, &h.Headers, &h.Where} {
			x, ok := field.Get()
			if !ok {
				continue
			}
			next, err := rewrite(x)
			if err != nil {
				return err
			}
			*field = opt.Some(next)
		}
	}
	return nil
}
