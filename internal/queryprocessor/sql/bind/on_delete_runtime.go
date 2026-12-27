package bind

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// DeleteHookTenantFill maps the source table tenant column to the target
// Stream or Queue tenant column when a hook omits the target tenant column.
type DeleteHookTenantFill struct {
	Src catalog.ColPos
	Dst catalog.ColPos
}

// DeleteHook holds a compiled ON DELETE EMIT INTO hook ready for write-time
// validation or foreground DELETE emission without exposing bound AST nodes.
type DeleteHook struct {
	ID           ids.DeleteHookID
	Name         string
	NameIdent    dberr.Ident
	Stage        catalog.SchemaStage
	Target       catalog.StreamRef
	TargetSchema string
	TargetObject string
	TargetPos    []catalog.ColPos
	Values       []EvalExpr
	TenantFill   opt.Val[DeleteHookTenantFill]
	Defaults     []ColumnExpr
	Generated    []ColumnExpr
	Checks       []Check
	OrderingKey  opt.Val[EvalExpr]
	Headers      opt.Val[EvalExpr]
	Where        opt.Val[EvalExpr]
	SourceReads  []catalog.ColumnID
	UsedTypes    []UsedType
}

// CompileDeleteHooks compiles the ON DELETE EMIT INTO hooks attached to t
// (whose qualified name is tableFull) using cat. When forDelete is true, only
// StagePublic hooks are compiled; otherwise both StagePublic and
// StageWriteOnly hooks are compiled for write-time validation.
func CompileDeleteHooks(cat Catalog, t *catalog.Table, tableFull string, forDelete bool) ([]DeleteHook, error) {
	if len(t.OnDeleteEmits) == 0 {
		return nil, nil
	}
	schema, object := catalog.SplitName(tableFull)
	b := dmlBinder(newBinder(bindConfig{catalog: cat}, nil, 0))
	return b.deleteHooks(Table{
		TableRef: catalog.TableRef{
			Def:       t,
			Name:      tableFull,
			NameIdent: qualifiedIdent(tableFull),
		},
		Schema:  schema,
		Object:  object,
		As:      object,
		AsIdent: nameIdent("table", object),
	}, forDelete)
}

// deleteHooks compiles the ON DELETE EMIT INTO hooks attached to t. When
// forDelete is true, only StagePublic hooks are compiled; otherwise both
// StagePublic and StageWriteOnly hooks are compiled for write-time validation.
// Target descriptors are read through Uses so DML records no DDL read locks.
func (b dmlBinder) deleteHooks(t Table, forDelete bool) ([]DeleteHook, error) {
	if len(t.Def.OnDeleteEmits) == 0 {
		return nil, nil
	}
	var out []DeleteHook
	for _, h := range t.Def.OnDeleteEmits {
		switch h.Stage {
		case catalog.StagePublic:
		case catalog.StageWriteOnly:
			if forDelete {
				continue
			}
		case catalog.StageDeleteOnly:
			continue
		default:
			return nil, dberr.Internal(fmt.Errorf("delete hook %q of table %s has unknown stage %s", h.Name, t.Name, h.Stage))
		}
		dh, err := b.compileDeleteHook(t, h)
		if err != nil {
			return nil, err
		}
		out = append(out, dh)
	}
	return out, nil
}

func (b dmlBinder) compileDeleteHook(t Table, h catalog.OnDeleteEmit) (DeleteHook, error) {
	kind, id, events, err := loadHookTargetEvents(b.s.cfg.catalog.Uses, h.Target)
	if err != nil {
		return DeleteHook{}, err
	}
	targetFull, err := resolveDeleteHookObjectName(b.s.cfg.catalog.Scan, kind, id)
	if err != nil {
		return DeleteHook{}, err
	}
	targetSchema, targetObject := catalog.SplitName(targetFull)
	kindWord := dberr.ConstMsg("stream")
	if kind == catalog.KindQueue {
		kindWord = "queue"
	}
	targetStream := Stream{
		StreamRef: catalog.StreamRef{
			Kind:      kind,
			ID:        id,
			Events:    events,
			Name:      targetFull,
			NameIdent: qualifiedIdent(targetFull),
		},
		Schema:      targetSchema,
		Object:      targetObject,
		SchemaIdent: nameIdent("schema", targetSchema),
		ObjectIdent: nameIdent(kindWord, targetObject),
		As:          targetObject,
		AsIdent:     nameIdent(kindWord, targetObject),
		Reads:       newColumnSet(len(events.Columns)),
	}
	if len(h.TargetColumnIDs) != len(h.Values) {
		return DeleteHook{}, dberr.Internal(fmt.Errorf("delete hook %q of table %s has %d target columns and %d values", h.Name, t.Name, len(h.TargetColumnIDs), len(h.Values)))
	}
	hookIdent := nameIdent("delete hook", h.Name)
	what := dberr.Sprintf("the delete hook %s of the table %s", hookIdent, t.NameIdent)
	hookReads := newColumnSet(len(t.Def.Columns))
	var hookTypes stmtOutput
	targetPos := make([]catalog.ColPos, len(h.TargetColumnIDs))
	vals := make([]EvalExpr, len(h.Values))
	for i, colID := range h.TargetColumnIDs {
		pos, found := events.ColumnIndex(colID)
		if !found || events.Columns[pos].Stage != catalog.StagePublic {
			return DeleteHook{}, dberr.Internal(fmt.Errorf("target column %d of delete hook %q of table %s is missing or not public", colID, h.Name, t.Name))
		}
		targetPos[i] = pos
		x, err := b.compileDeleteHookSlot(t, what, deleteHookValueSlot{col: events.Columns[pos]}, h.Values[i].SQL, hookReads, &hookTypes)
		if err != nil {
			return DeleteHook{}, err
		}
		vals[i] = x
	}
	compileOpt := func(slot deleteHookSlot, exprOpt opt.Val[catalog.Expression]) (opt.Val[EvalExpr], error) {
		expr, ok := exprOpt.Get()
		if !ok {
			return opt.None[EvalExpr](), nil
		}
		x, err := b.compileDeleteHookSlot(t, what, slot, expr.SQL, hookReads, &hookTypes)
		if err != nil {
			return opt.None[EvalExpr](), err
		}
		return opt.Some(x), nil
	}
	ord, err := compileOpt(deleteHookOrderingKeySlot{}, h.OrderingKey)
	if err != nil {
		return DeleteHook{}, err
	}
	hdr, err := compileOpt(deleteHookHeadersSlot{}, h.Headers)
	if err != nil {
		return DeleteHook{}, err
	}
	where, err := compileOpt(deleteHookWhereSlot{}, h.Where)
	if err != nil {
		return DeleteHook{}, err
	}
	tenantFill := opt.None[DeleteHookTenantFill]()
	if t.Def.HasTenant() && events.HasTenant() {
		srcPos, found := t.Def.ColumnIndex(t.Def.TenantColumn)
		if !found {
			return DeleteHook{}, dberr.Internal(fmt.Errorf("table %s has missing tenant column %d", t.Name, t.Def.TenantColumn))
		}
		dstPos, found := events.ColumnIndex(events.TenantColumn)
		if !found {
			return DeleteHook{}, dberr.Internal(fmt.Errorf("target %s has missing tenant column %d", targetFull, events.TenantColumn))
		}
		if !slices.Contains(h.TargetColumnIDs, events.TenantColumn) {
			tenantFill = opt.Some(DeleteHookTenantFill{Src: srcPos, Dst: dstPos})
		}
	}
	defaultTargets := make([]int, len(targetPos), len(targetPos)+1)
	for i, pos := range targetPos {
		defaultTargets[i] = int(pos)
	}
	if tf, ok := tenantFill.Get(); ok {
		defaultTargets = append(defaultTargets, int(tf.Dst))
	}
	cb := dmlBinder(newBinder(bindConfig{catalog: b.s.cfg.catalog, scope: b.s.cfg.scope}, nil, 0))
	tRow := eventRow(targetStream)
	defaults, err := cb.insertDefaults(tRow, defaultTargets)
	if err != nil {
		return DeleteHook{}, err
	}
	generated, err := cb.generatedColumns(tRow)
	if err != nil {
		return DeleteHook{}, err
	}
	checks, err := cb.rowChecks(tRow)
	if err != nil {
		return DeleteHook{}, err
	}
	for _, ut := range cb.s.out.usedTypes {
		hookTypes.recordUsedType(ut.ID, ut.Schema, ut.Name)
	}
	readPos := hookReads.Positions()
	sourceReads := make([]catalog.ColumnID, len(readPos))
	for i, pos := range readPos {
		sourceReads[i] = t.Def.Columns[pos].ID
	}
	return DeleteHook{
		ID:           h.ID,
		Name:         h.Name,
		NameIdent:    hookIdent,
		Stage:        h.Stage,
		Target:       targetStream.StreamRef,
		TargetSchema: targetSchema,
		TargetObject: targetObject,
		TargetPos:    targetPos,
		Values:       vals,
		TenantFill:   tenantFill,
		Defaults:     defaults,
		Generated:    generated,
		Checks:       checks,
		OrderingKey:  ord,
		Headers:      hdr,
		Where:        where,
		SourceReads:  sourceReads,
		UsedTypes:    hookTypes.usedTypes,
	}, nil
}

func (b dmlBinder) compileDeleteHookSlot(t Table, hookWhat dberr.Msg, slot deleteHookSlot, sql string, reads *ColumnSet, usedTypes *stmtOutput) (EvalExpr, error) {
	e, perr := syntax.ParseExpression(sql)
	if perr != nil {
		return EvalExpr{}, dberr.Internal(fmt.Errorf("parse delete hook expression on table %s: %w", t.Name, perr))
	}
	cb := newBinder(bindConfig{catalog: b.s.cfg.catalog, scope: b.s.cfg.scope}, nil, 0)
	cb.s.ec.rule = onDeleteExprRule(t.Def, slot.what(hookWhat), nil, nil)
	sc := checkScope(tableDef{t.Def}, t.Name, reads)
	x, err := slot.compile(cb, e, sc)
	if err != nil {
		return EvalExpr{}, dberr.Internal(fmt.Errorf("bind delete hook expression on table %s: %w", t.Name, err))
	}
	for _, ut := range cb.s.out.usedTypes {
		usedTypes.recordUsedType(ut.ID, ut.Schema, ut.Name)
	}
	return x.AsEval(), nil
}
