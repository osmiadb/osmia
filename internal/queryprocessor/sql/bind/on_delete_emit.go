package bind

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func recordOnDeleteEmitPriv(out *stmtOutput, uses catalog.Reader, hooks ...*syntax.OnDeleteEmitDef) error {
	for _, hd := range hooks {
		if hd == nil || hd.Target == nil || hd.Target.Name == nil {
			continue
		}
		target, nsName, found, err := lookupObject(hd.Target, uses)
		if err != nil {
			if e, ok := errors.AsType[*dberr.Error](err); ok && e.Reason() == reasons.ObjectNotFound {
				continue
			}
			return err
		}
		if !found || (target.Kind != catalog.KindStream && target.Kind != catalog.KindQueue) {
			continue
		}
		if _, err := types.ParseName("schema", nsName); err != nil {
			continue
		}
		kindWord := dberr.ConstMsg("stream")
		if target.Kind == catalog.KindQueue {
			kindWord = "queue"
		}
		if _, err := types.ParseName(kindWord, hd.Target.Name.Name); err != nil {
			continue
		}
		ek, err := eventKindOf(target.Kind)
		if err != nil {
			return err
		}
		if err := out.recordEventPriv(authz.PrivEmit, ek, nsName, hd.Target.Name.Name); err != nil {
			return err
		}
	}
	return nil
}

func onDeleteTargetAllowed(t *catalog.Table, targetEvents *catalog.EventSchema) bool {
	switch t.Scope() {
	case catalog.ScopeTenant:
		return targetEvents.HasTenant() && t.TenantType == targetEvents.TenantType
	case catalog.ScopeGlobal, catalog.ScopeShared:
		return !targetEvents.HasTenant()
	}
	return false
}

func resolveOnDeleteTarget(b ddlBinder, t *catalog.Table, tableFull string, targetName *syntax.ObjectName) (Stream, catalog.EmitTarget, error) {
	target, nsName, found, err := lookupObject(targetName, b.s.cfg.catalog.Reads)
	if err != nil {
		return Stream{}, nil, err
	}
	full := nsName + "." + targetName.Name.Name
	fullID := dberr.Qualified(nameIdent("schema", nsName), dberr.IdentOf(targetName.Name))
	if !found {
		return Stream{}, nil, catalog.NotFound(catalog.ObjectStream, fullID)
	}
	var emitTarget catalog.EmitTarget
	switch target.Kind {
	case catalog.KindStream:
		emitTarget = catalog.StreamTarget{ID: target.ID}
	case catalog.KindQueue:
		emitTarget = catalog.QueueTarget{ID: target.ID}
	case catalog.KindNamespace, catalog.KindTable, catalog.KindConsumer, catalog.KindSchedule, catalog.KindType:
		return Stream{}, nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the ON DELETE target %s is a %s; a delete hook emits only into a stream or a queue", fullID, dberr.IdentOf(target.Kind)))
	default:
		return Stream{}, nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the ON DELETE target %s is a %s; a delete hook emits only into a stream or a queue", fullID, dberr.IdentOf(target.Kind)))
	}
	d, found, err := b.s.cfg.catalog.Reads.Descriptor(target.ID)
	if err != nil {
		return Stream{}, nil, err
	}
	if !found {
		return Stream{}, nil, fmt.Errorf("the name of the object %d names no definition", target.ID)
	}
	events, ok := catalog.EventsOf(d)
	if !ok {
		return Stream{}, nil, fmt.Errorf("the name of the object %d names no definition of a stream or a queue", target.ID)
	}
	st := Stream{
		StreamRef:   catalog.StreamRef{Kind: target.Kind, ID: target.ID, Events: events, Name: full, NameIdent: qualifiedIdent(full)},
		Schema:      nsName,
		Object:      targetName.Name.Name,
		SchemaIdent: nameIdent("schema", nsName),
		ObjectIdent: dberr.IdentOf(targetName.Name),
		As:          targetName.Name.Name,
		AsIdent:     dberr.IdentOf(targetName.Name),
		Reads:       newColumnSet(len(events.Columns)),
	}
	if !onDeleteTargetAllowed(t, events) {
		return Stream{}, nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the ON DELETE hook on table %s cannot emit into the %s %s: the partition scopes do not match", qualifiedIdent(tableFull), dberr.IdentOf(st.Kind), st.NameIdent))
	}
	return st, emitTarget, nil
}

func resolveOnDeleteHookName(tableFull string, targetSchema, targetName string, explicit *syntax.Ident, t *catalog.Table) (name string, systemNamed bool, err error) {
	fullID := qualifiedIdent(tableFull)
	if explicit == nil {
		tableSchema, _ := catalog.SplitName(tableFull)
		given := catalog.GiveDeleteHookName(tableSchema, targetSchema, targetName, func(n string) bool {
			return catalog.HasOnDeleteEmit(t, n)
		})
		if len(given) > types.NameMaxBytes {
			return "", false, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the name that the DB gives to a delete hook of the table %s, which begins with %q, has %d bytes, more than the limit of %d bytes of a name; name the delete hook explicitly", fullID, nameIdent("delete hook", given[:types.NameMaxBytes]), len(given), types.NameMaxBytes))
		}
		return given, true, nil
	}
	n := explicit.Name
	vn, err := types.ParseName("delete hook", n)
	if err != nil {
		return "", false, err
	}
	nID := dberr.IdentOf(vn)
	if strings.HasPrefix(n, reservedPrefix) {
		return "", false, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the name of the delete hook %s begins with %q, which the DB keeps for the names that it gives", nID, reservedPrefix))
	}
	if catalog.HasOnDeleteEmit(t, n) {
		return "", false, dberr.NewMsg(reasons.ObjectAlreadyExists, dberr.Sprintf("the table %s already has a delete hook with the name %s", fullID, nID),
			dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable),
			dberr.FieldIdent(reasons.MetadataObjectName, fullID))
	}
	return n, false, nil
}

func onDeleteExprRule(t *catalog.Table, what dberr.Msg, refCols *[]catalog.ColumnID, names func(*syntax.Ident, nameUse)) *exprRule {
	recordNames := func(n *syntax.Ident, use nameUse) {
		if refCols != nil && use.table == t.ID && use.column != 0 && !slices.Contains(*refCols, use.column) {
			*refCols = append(*refCols, use.column)
		}
		if names != nil {
			names(n, use)
		}
	}
	return &exprRule{
		what:          what,
		def:           tableDef{t},
		deterministic: true,
		names:         recordNames,
	}
}

func bindOnDeleteExpr(b ddlBinder, t *catalog.Table, tableFull string, what dberr.Msg, refCols *[]catalog.ColumnID, names func(*syntax.Ident, nameUse), compile func(cb stmtBinder, sc *scope) (*Expr, error)) error {
	cb := newBinder(bindConfig{catalog: b.s.cfg.catalog, scope: b.s.cfg.scope}, nil, 0)
	cb.s.ec.rule = onDeleteExprRule(t, what, refCols, names)
	sc := checkScope(tableDef{t}, tableFull, nil)
	_, err := compile(cb, sc)
	return err
}

type deleteHookKept interface {
	keptText
	slot(h catalog.OnDeleteEmit, events *catalog.EventSchema, full string) (deleteHookSlot, error)
}

type deleteHookSlot interface {
	deleteHookSlot()
	what(hookWhat dberr.Msg) dberr.Msg
	compile(cb stmtBinder, expr syntax.Expr, sc *scope) (*Expr, error)
}

type deleteHookValueSlot struct{ col catalog.Column }
type deleteHookOrderingKeySlot struct{}
type deleteHookHeadersSlot struct{}
type deleteHookWhereSlot struct{}

func (deleteHookValueSlot) deleteHookSlot()       {}
func (deleteHookOrderingKeySlot) deleteHookSlot() {}
func (deleteHookHeadersSlot) deleteHookSlot()     {}
func (deleteHookWhereSlot) deleteHookSlot()       {}

func (deleteHookValueSlot) what(hookWhat dberr.Msg) dberr.Msg { return hookWhat }
func (s deleteHookValueSlot) compile(cb stmtBinder, expr syntax.Expr, sc *scope) (*Expr, error) {
	return exprBinder(cb).assigned(expr, s.col, sc)
}

func (deleteHookOrderingKeySlot) what(hookWhat dberr.Msg) dberr.Msg {
	return dberr.Sprintf("ORDERING KEY of %s", hookWhat)
}
func (deleteHookOrderingKeySlot) compile(cb stmtBinder, expr syntax.Expr, sc *scope) (*Expr, error) {
	return eventBinder(cb).emitPart(expr, sc, types.Of(types.String))
}

func (deleteHookHeadersSlot) what(hookWhat dberr.Msg) dberr.Msg {
	return dberr.Sprintf("HEADERS of %s", hookWhat)
}
func (deleteHookHeadersSlot) compile(cb stmtBinder, expr syntax.Expr, sc *scope) (*Expr, error) {
	return eventBinder(cb).emitPart(expr, sc, headersType())
}

func (deleteHookWhereSlot) what(hookWhat dberr.Msg) dberr.Msg {
	return dberr.Sprintf("WHERE of %s", hookWhat)
}
func (deleteHookWhereSlot) compile(cb stmtBinder, expr syntax.Expr, sc *scope) (*Expr, error) {
	return exprBinder(cb).condition(expr, sc, "WHERE")
}

func (k keptDeleteHookValue) slot(h catalog.OnDeleteEmit, events *catalog.EventSchema, full string) (deleteHookSlot, error) {
	colID := h.TargetColumnIDs[k.val]
	pos, found := events.ColumnIndex(colID)
	if !found || events.Columns[pos].Stage != catalog.StagePublic {
		return nil, dberr.Internal(fmt.Errorf("target column %d of delete hook %q of table %s is missing or not public", colID, h.Name, full))
	}
	return deleteHookValueSlot{col: events.Columns[pos]}, nil
}

func (keptDeleteHookOrderingKey) slot(catalog.OnDeleteEmit, *catalog.EventSchema, string) (deleteHookSlot, error) {
	return deleteHookOrderingKeySlot{}, nil
}

func (keptDeleteHookHeaders) slot(catalog.OnDeleteEmit, *catalog.EventSchema, string) (deleteHookSlot, error) {
	return deleteHookHeadersSlot{}, nil
}

func (keptDeleteHookWhere) slot(catalog.OnDeleteEmit, *catalog.EventSchema, string) (deleteHookSlot, error) {
	return deleteHookWhereSlot{}, nil
}

func visitDeleteHookExprs(hookIdx int, h *catalog.OnDeleteEmit, fn func(k deleteHookKept, expr catalog.Expression) error) error {
	for vi, v := range h.Values {
		if err := fn(keptDeleteHookValue{hook: hookIdx, val: vi}, v); err != nil {
			return err
		}
	}
	for _, item := range []struct {
		kept  deleteHookKept
		field opt.Val[catalog.Expression]
	}{
		{keptDeleteHookOrderingKey{hook: hookIdx}, h.OrderingKey},
		{keptDeleteHookHeaders{hook: hookIdx}, h.Headers},
		{keptDeleteHookWhere{hook: hookIdx}, h.Where},
	} {
		x, ok := item.field.Get()
		if !ok {
			continue
		}
		if err := fn(item.kept, x); err != nil {
			return err
		}
	}
	return nil
}

func bindDeleteHookSlot(
	b ddlBinder,
	t *catalog.Table,
	tableFull string,
	hookWhat dberr.Msg,
	slot deleteHookSlot,
	expr syntax.Expr,
	refCols *[]catalog.ColumnID,
	names func(*syntax.Ident, nameUse),
) error {
	return bindOnDeleteExpr(b, t, tableFull, slot.what(hookWhat), refCols, names, func(cb stmtBinder, sc *scope) (*Expr, error) {
		return slot.compile(cb, expr, sc)
	})
}

func bindKeptDeleteHook(
	b alterBinder,
	cat catalog.Reader,
	t *catalog.Table,
	full string,
	hookIdx int,
	h catalog.OnDeleteEmit,
	checkOmit bool,
	onSlot func(k keptText, names []namedAt) error,
) error {
	var kind catalog.ObjectKind
	var id catalog.ObjectID
	var events *catalog.EventSchema
	if checkOmit || len(h.TargetColumnIDs) > 0 {
		var err error
		kind, id, events, err = loadHookTargetEvents(cat, h.Target)
		if err != nil {
			return err
		}
	}
	hookID := nameIdent("delete hook", h.Name)
	what := dberr.Sprintf("the delete hook %s of the table %s", hookID, qualifiedIdent(full))
	if checkOmit && len(h.TargetColumnIDs) == 0 {
		if c, blocked := firstRequiredColumn(&events.ColumnSchema); blocked {
			resolved, err := resolveDeleteHookObjectName(b.s.cfg.catalog.Scan, kind, id)
			if err != nil {
				return err
			}
			return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the EMIT writes no column, and the column %s of the %s %s allows no NULL and has no DEFAULT; write (<column>, ...) VALUES (...)", dberr.IdentOf(c), objectKindWord(kind), qualifiedIdent(resolved)))
		}
	}
	var names []namedAt
	record := func(n *syntax.Ident, use nameUse) { names = append(names, namedAt{n: n, use: use}) }
	return visitDeleteHookExprs(hookIdx, &h, func(k deleteHookKept, expr catalog.Expression) error {
		slot, err := k.slot(h, events, full)
		if err != nil {
			return err
		}
		e, err := parseKept(tableDef{t}, expr.SQL)
		if err != nil {
			return err
		}
		names = nil
		var namesCB func(*syntax.Ident, nameUse)
		if onSlot != nil {
			namesCB = record
		}
		if err := bindDeleteHookSlot(ddlBinder(b), t, full, what, slot, e, nil, namesCB); err != nil {
			return err
		}
		if onSlot != nil {
			return onSlot(k, names)
		}
		return nil
	})
}

func bindOnDeleteEmitExprs(b ddlBinder, t *catalog.Table, tableFull string, st Stream, hd *syntax.OnDeleteEmitDef, hookName string) (targetColIDs []catalog.ColumnID, values []catalog.Expression, ord, hdr, where opt.Val[catalog.Expression], refCols []catalog.ColumnID, err error) {
	hookID := nameIdent("delete hook", hookName)
	tableID := qualifiedIdent(tableFull)
	what := dberr.Sprintf("the delete hook %s of the table %s", hookID, tableID)
	tRow := eventRow(st)
	if hd.Columns == nil {
		if err = checkOmittable(st); err != nil {
			return nil, nil, ord, hdr, where, nil, err
		}
	} else {
		var targets []int
		targets, err = insertColumns(hd.Columns, tRow)
		if err != nil {
			return nil, nil, ord, hdr, where, nil, err
		}
		if len(hd.Values) != len(targets) {
			return nil, nil, ord, hdr, where, nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s names %d target columns and %d values", what, len(targets), len(hd.Values)))
		}
		targetColIDs = make([]catalog.ColumnID, len(targets))
		values = make([]catalog.Expression, len(targets))
		for i, pos := range targets {
			col := tRow.cols[pos]
			if err = bindDeleteHookSlot(b, t, tableFull, what, deleteHookValueSlot{col: col}, hd.Values[i].Expr, &refCols, nil); err != nil {
				return nil, nil, ord, hdr, where, nil, err
			}
			targetColIDs[i] = col.ID
			values[i] = catalog.Expression{SQL: hd.Values[i].Text}
		}
	}
	if v, ok := hd.OrderingKey.Get(); ok {
		if err = bindDeleteHookSlot(b, t, tableFull, what, deleteHookOrderingKeySlot{}, v.Expr, &refCols, nil); err != nil {
			return nil, nil, ord, hdr, where, nil, err
		}
		ord = opt.Some(catalog.Expression{SQL: v.Text})
	}
	if v, ok := hd.Headers.Get(); ok {
		if err = bindDeleteHookSlot(b, t, tableFull, what, deleteHookHeadersSlot{}, v.Expr, &refCols, nil); err != nil {
			return nil, nil, ord, hdr, where, nil, err
		}
		hdr = opt.Some(catalog.Expression{SQL: v.Text})
	}
	if v, ok := hd.Where.Get(); ok {
		if err = bindDeleteHookSlot(b, t, tableFull, what, deleteHookWhereSlot{}, v.Expr, &refCols, nil); err != nil {
			return nil, nil, ord, hdr, where, nil, err
		}
		where = opt.Some(catalog.Expression{SQL: v.Text})
	}
	return targetColIDs, values, ord, hdr, where, refCols, nil
}

func bindOneOnDeleteEmit(b ddlBinder, t *catalog.Table, full string, hd *syntax.OnDeleteEmitDef) error {
	if len(t.OnDeleteEmits)+1 > catalog.MaxOnDeleteEmits {
		return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the table %s would have %d delete hooks, more than the limit of %d delete hooks of a table", qualifiedIdent(full), len(t.OnDeleteEmits)+1, catalog.MaxOnDeleteEmits))
	}
	st, target, err := resolveOnDeleteTarget(b, t, full, hd.Target)
	if err != nil {
		return err
	}
	name, systemNamed, err := resolveOnDeleteHookName(full, st.Schema, st.Object, hd.Name, t)
	if err != nil {
		return err
	}
	targetColIDs, values, ord, hdr, where, refCols, err := bindOnDeleteEmitExprs(b, t, full, st, hd, name)
	if err != nil {
		return err
	}
	_, err = catalog.AddOnDeleteEmit(t, catalog.OnDeleteEmit{
		Name:                name,
		SystemNamed:         systemNamed,
		Target:              target,
		TargetColumnIDs:     targetColIDs,
		Values:              values,
		OrderingKey:         ord,
		Headers:             hdr,
		Where:               where,
		ReferencedColumnIDs: refCols,
		Stage:               catalog.StagePublic,
	})
	return err
}

func bindCreateTableOnDeleteEmits(b ddlBinder, t *catalog.Table, s *syntax.CreateTable, full string) error {
	for _, hd := range s.OnDeleteEmits {
		if err := bindOneOnDeleteEmit(b, t, full, hd); err != nil {
			return err
		}
	}
	return nil
}
