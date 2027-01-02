package bind

import (
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// Event is an EVENT log whose events a statement reads or writes.
type Event struct {
	catalog.EventRef
	Schema, Object string
	As             string
	AsIdent        dberr.Ident
	Reads          *ColumnSet
}

func (*Event) source() {}

// TruncateEvent is a bound TRUNCATE EVENT statement.
type TruncateEvent struct {
	Event Event
}

// EmitEvent is a bound synchronous EMIT INTO an EVENT append-only fact log.
// Targets holds the positions of user-defined columns written by the
// statement (with the TENANT KEY column appended at the end when FillsTenant
// is set). HeadersPos holds the 0-based position of _headers in each input row
// when the statement writes _headers.
type EmitEvent struct {
	Nested
	Event       Event
	Checks      []Check
	Targets     []int
	HeadersPos  opt.Val[int]
	FillsTenant bool
	Defaults    []ColumnExpr
	Generated   []ColumnExpr
	Rows        [][]*Expr
	Query       *Query
	Returning
	Deferred        []bool
	RowIndexed      bool
	ErrorRowIndexed bool
	OnRowErrorSkip  bool
}

func (*TruncateEvent) bound() {}
func (*EmitEvent) bound()     {}

func (s *TruncateEvent) accept(v statementVisitors) { v.stream.truncateEvent(s) }
func (s *EmitEvent) accept(v statementVisitors)     { v.stream.emitEvent(s) }

func (*TruncateEvent) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink)) {}

var eventLogCommittedColumns = []int{
	catalog.EventLogSeqColumn,
	catalog.EventLogEmittedAtColumn,
	catalog.EventLogCausedByColumn,
}

func (b binder) noEventLog(name *syntax.ObjectName, stmt dberr.ConstMsg) error {
	target, _, found, err := lookupObject(name, b.s.cfg.catalog.Uses)
	if err != nil || !found || target.Kind != catalog.KindEvent {
		return nil
	}
	fullID := dberr.Qualified(schemaIdent(name.Schema), dberr.IdentOf(name.Name))
	return typerule.At(dberr.NewMsg(reasons.InvalidRequest,
		dberr.Sprintf("%s does not take the event %s; events are immediately visible append-only fact logs", dberr.Const(stmt), fullID),
		dberr.Field(reasons.MetadataObjectType, catalog.ObjectEvent),
		dberr.FieldIdent(reasons.MetadataObjectName, fullID)), name.Pos())
}

func (b binder) useEvent(name *syntax.ObjectName) (Event, error) {
	def, nsName, err := eventDesc(name, b.s.cfg.catalog.Uses)
	if err != nil {
		return Event{}, err
	}
	full := nsName + "." + name.Name.Name
	ref := catalog.EventRef{
		ID:        def.ID,
		Def:       def,
		Name:      full,
		NameIdent: qualifiedIdent(full),
		Every:     b.s.ec.cross,
	}
	across, err := b.checkEventLogAccess(ref)
	if err != nil {
		return Event{}, err
	}
	b.s.out.readsAcross(across)
	return Event{
		EventRef: ref,
		Schema:   nsName,
		Object:   name.Name.Name,
		As:       name.Name.Name,
		AsIdent:  dberr.IdentOf(name.Name),
		Reads:    newColumnSet(len(def.Columns)),
	}, nil
}

func (b binder) checkEventLogAccess(ev catalog.EventRef) (across bool, err error) {
	evID := qualifiedIdent(ev.Name)
	tenantKey := ev.Def.HasTenant()
	typeID, has := b.s.cfg.scope.TenantType.Get()
	switch {
	case has && !tenantKey:
		return false, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("a request with a tenant ID cannot access the event %s without TENANT KEY; send it without a tenant ID", evID))
	case has && ev.Def.TenantTypeID() != typeID:
		return false, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the TENANT KEY event %s has another tenant type than the tenant of the request; a request with a tenant accesses only the objects of its tenant type", evID))
	case has:
		return false, nil
	case b.s.ec.cross && !tenantKey:
		return false, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("a CROSS TENANT query cannot read the event %s without TENANT KEY; read it with a query without CROSS TENANT", evID))
	case b.s.ec.cross:
		return true, nil
	case tenantKey:
		return false, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("a request without a tenant cannot access the TENANT KEY event %s; specify the tenant on the request, or read the events of every tenant with CROSS TENANT on Query", evID))
	}
	return false, nil
}

func eventLogWriteRow(ev Event) writeRow {
	cs := ev.Def.ColumnSchema()
	return writeRow{
		def:    eventLogDef{id: ev.ID, cs: &cs},
		cols:   ev.Def.Columns,
		schema: ev.Schema,
		object: ev.Object,
		reads:  ev.Reads,
	}
}

func eventLogRelation(ev Event, alias *syntax.Ident) *relation {
	sys := catalog.EventLogSystemColumns()
	nameID := nameIdent("object", ev.Object)
	if alias != nil {
		nameID = dberr.IdentOf(alias)
	}
	cols := make([]Column, 0, len(sys)+len(ev.Def.Columns))
	colIDs := make([]dberr.Ident, 0, len(sys)+len(ev.Def.Columns))
	for _, c := range sys {
		cols = append(cols, Column{Name: c.Name, Type: c.Type})
		colIDs = append(colIDs, nameIdent("column", c.Name))
	}
	for _, c := range ev.Def.Columns {
		cols = append(cols, Column{Name: c.Name, Type: c.Type})
		colIDs = append(colIDs, dberr.IdentOf(c))
	}
	r := &relation{
		name:       opt.Some(nameID),
		columns:    cols,
		colIDs:     colIDs,
		reads:      ev.Reads,
		schema:     ev.Schema,
		object:     ev.Object,
		eventBase:  len(sys),
		eventsID:   ev.ID,
		eventsName: ev.Schema + "." + ev.Object,
	}
	if ev.Every {
		if spec, ok := ev.Def.TenantKey.Get(); ok {
			if pos, found := ev.Def.ColumnIndex(spec.Column); found {
				r.tenant = len(sys) + int(pos) + 1
			}
		}
	}
	if alias != nil {
		r.qualifiers = []qualifier{{name: alias.Name}}
	} else {
		r.qualifiers = []qualifier{{name: ev.Object}, {schema: ev.Schema, name: ev.Object}}
	}
	return r
}

func (b binder) eventLogSource(name *syntax.TableName, sc *scope) (Source, error) {
	ev, err := b.useEvent(name.Name)
	if err != nil {
		return nil, err
	}
	if err := b.s.out.recordEventLogRead(ev.Schema, ev.Object, ev.Def, ev.Every, b.s.ec.crossPriv()); err != nil {
		return nil, err
	}
	r := eventLogRelation(ev, name.Alias)
	r.at = name.Pos()
	if err := sc.add(r, name.Pos()); err != nil {
		return nil, err
	}
	if name.Alias != nil {
		ev.As = name.Alias.Name
		ev.AsIdent = dberr.IdentOf(name.Alias)
	}
	return &ev, nil
}

func (b binder) bindTruncateEvent(s *syntax.TruncateEvent) (Statement, error) {
	ev, err := b.useEvent(s.Event)
	if err != nil {
		return nil, err
	}
	if err := b.s.out.recordEventPriv(authz.PrivTruncate, eventEvent, ev.Schema, ev.Object); err != nil {
		return nil, err
	}
	return &TruncateEvent{Event: ev}, nil
}

func (b binder) bindEmitEvent(s *syntax.Emit) (Statement, error) {
	ev, err := b.useEvent(s.Stream)
	if err != nil {
		return nil, err
	}
	if err := b.s.out.recordEventPriv(authz.PrivEmit, eventEvent, ev.Schema, ev.Object); err != nil {
		return nil, err
	}
	switch {
	case s.OrderingKey != nil:
		return nil, dberr.New(reasons.InvalidRequest, "EMIT INTO an event takes no ORDERING KEY")
	case s.Headers != nil:
		return nil, dberr.New(reasons.InvalidRequest, "EMIT INTO an event takes no HEADERS clause; write _headers in (<column>, ...)")
	case s.Visibility != nil:
		return nil, dberr.New(reasons.InvalidRequest, "EMIT INTO an event takes no VISIBLE AT, VISIBLE AFTER, NAMED, or ON CONFLICT")
	case s.From != nil:
		return nil, dberr.New(reasons.InvalidRequest, "EMIT INTO an event takes no VALUES ... FROM clause; write a SELECT query instead")
	}
	out := &EmitEvent{Event: ev, OnRowErrorSkip: s.OnRowErrorSkip}
	w := eventLogWriteRow(ev)
	if out.Checks, err = b.rowChecks(w); err != nil {
		return nil, err
	}
	userTargets, headersPos, inputCols, err := eventLogTargets(s.Columns, w)
	if err != nil {
		return nil, err
	}
	out.HeadersPos = headersPos
	if s.Columns == nil {
		if c, blocked := firstRequiredColumn(w.def.columns()); blocked {
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the EMIT writes no column, and the column %s of the event %s allows no NULL and has no DEFAULT; write (<column>, ...) VALUES (...) or a query", dberr.IdentOf(c), qualifiedIdent(ev.Name)))
		}
	}
	if s.Query != nil {
		if out.Query, out.RowIndexed, err = b.bindEventLogQuery(s.Query, inputCols); err != nil {
			return nil, err
		}
		out.ErrorRowIndexed = out.RowIndexed
	} else if len(s.Values) == 0 {
		out.Rows = [][]*Expr{{}}
	} else {
		seqTargets := make([]int, len(inputCols))
		for i := range seqTargets {
			seqTargets[i] = i
		}
		rowB := b
		rowB.s.ec.deferRowLiteral = s.OnRowErrorSkip
		if out.Rows, err = rowB.insertValues(s.Values, writeRow{cols: inputCols, schema: w.schema, object: w.object}, seqTargets); err != nil {
			return nil, err
		}
		out.RowIndexed, out.ErrorRowIndexed = true, len(s.Values) > 1
	}
	if s.OnRowErrorSkip && !out.RowIndexed {
		return nil, dberr.New(reasons.InvalidRequest, "ON ROW ERROR SKIP takes an EMIT INTO an event with one or more tuples of VALUES, or a standalone SELECT ... FROM unnest($<name>) with no WITH, DISTINCT, WHERE, GROUP BY, HAVING, aggregate function, UNION, ORDER BY, or LIMIT")
	}
	out.Targets, out.FillsTenant = b.fillTenant(w, userTargets)
	if out.Defaults, err = b.insertDefaults(w, out.Targets); err != nil {
		return nil, err
	}
	if out.Generated, err = b.generatedColumns(w); err != nil {
		return nil, err
	}
	if s.Returning != nil {
		if out.Returning, out.Deferred, err = b.committedReturning(s.Returning, eventLogRelation(ev, nil), eventLogCommittedColumns); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func eventLogTargets(names []*syntax.Ident, w writeRow) (userTargets []int, headersPos opt.Val[int], inputCols []catalog.Column, err error) {
	if len(names) == 0 {
		return nil, opt.None[int](), nil, nil
	}
	inputCols = make([]catalog.Column, len(names))
	userTargets = make([]int, 0, len(names))
	for i, n := range names {
		switch n.Name {
		case "_headers":
			if headersPos.IsSome() {
				return nil, opt.None[int](), nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the statement names the column %s twice", dberr.IdentOf(n)))
			}
			headersPos = opt.Some(i)
			inputCols[i] = catalog.EventLogHeadersColumnSpec()
			continue
		case "_event_id", "_seq", "_emitted_at", "_caused_by":
			return nil, opt.None[int](), nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("EMIT INTO the event %s cannot write the system column %s; only _headers is writable", qualifiedIdent(w.full()), dberr.IdentOf(n)))
		}
		pos := slices.IndexFunc(w.cols, func(c catalog.Column) bool { return c.Name == n.Name })
		if pos < 0 || w.cols[pos].Stage != catalog.StagePublic {
			return nil, opt.None[int](), nil, notFoundIdent(catalog.ObjectColumn, dberr.Qualified(qualifiedIdent(w.full()), dberr.IdentOf(n)))
		}
		if w.cols[pos].Generated != nil {
			return nil, opt.None[int](), nil, writesGenerated(w.full(), n.Name)
		}
		if slices.Contains(userTargets, pos) {
			return nil, opt.None[int](), nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the statement names the column %s twice", dberr.IdentOf(n)))
		}
		userTargets = append(userTargets, pos)
		inputCols[i] = w.cols[pos]
	}
	return userTargets, headersPos, inputCols, nil
}

func (b binder) bindEventLogQuery(q *syntax.Query, inputCols []catalog.Column) (*Query, bool, error) {
	sc := newScope(nil)
	sc.level.targets = make([]types.Type, len(inputCols))
	for i, c := range inputCols {
		sc.level.targets[i] = c.Type
	}
	out, indexed, _, err := b.bindRowQuery(q, sc)
	if err != nil {
		return nil, false, err
	}
	if len(out.Columns) != len(inputCols) {
		return nil, false, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the SELECT of the statement gives %d columns, and the statement writes %d columns", len(out.Columns), len(inputCols)))
	}
	for i, col := range inputCols {
		if !col.Type.Accepts(out.Columns[i].Type) {
			return nil, false, typerule.Mismatch(itemAt(q.Selects[0].Items, i), dberr.Sprintf("the column %d of the SELECT has the type %s, and the column %s has the type %s", i+1, dberr.IdentOf(out.Columns[i].Type), dberr.IdentOf(col), dberr.IdentOf(col.Type)))
		}
	}
	return out, indexed, nil
}
