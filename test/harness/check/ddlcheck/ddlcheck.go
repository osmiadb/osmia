package ddlcheck

import (
	"fmt"
	"iter"
	"maps"
	"math"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// The Streams and the Queues of the changes (test/harness/workload/alterload.go)
// have names that begin with AltEventsPrefix. Their events have the columns of
// their definitions, which ALTER STREAM and ALTER QUEUE change while the
// workers emit and read, so the checks of the Streams leave the parts of these
// objects that depend on a definition to the checks here:
//
//   - The model of the events (eventModel) keeps each definition of each
//     such object that a committed entry writes, with its LSN, and the
//     names of the objects. A batch of ALTER STREAM or ALTER QUEUE
//     statements changes the shape of the events (sqlmodel.TableShape) and the
//     settings of the object, and the entry must write the definition of
//     that shape and of those settings (TX-2). ADD COLUMN gives the events
//     from before the column the value of its DEFAULT, and ADD CHECK in
//     the batch of the ADD COLUMN of each column that its condition reads
//     holds for those values, or the statement fails with CHECK_VIOLATION.
//   - An EMIT gives each column of the definition at its commit its value,
//     its DEFAULT, the value of its expression, or NULL, and the checks of
//     the Streams compare those values with the columns of the event that
//     the entry appends (TX-2).
//   - A read of the events returns, for each event, the columns of a
//     definition that the read can have used: the value that the event got
//     at its commit for each column that it had then, through the changes
//     of the types and of the fields of the Structs, and the value that ADD
//     COLUMN gave the events from before a column for the others. A column
//     that DROP COLUMN dropped does not appear (EV-1). A read of all the
//     events returns each event that the object held over the whole window
//     of the read, and no event that it did not hold in that window (TX-2,
//     EV-5).
//   - After the entry of a batch that appends events to such an object, the
//     events of the object on the shard, and of the tenant, have at most
//     the max_bytes and the max_bytes_per_tenant of its definition. A change
//     that lowers a limit below the bytes that the object holds deletes no
//     event with on_full = 'REJECT', so the limits hold at the appends
//     (EV-9).
//   - A Transaction across a change of such an object ends as the rules of
//     the changes say, as a Transaction across ALTER TABLE does
//     (StraddleRun).

// eventValues are the columns of the definition of an event at its commit, and
// the values that the event has in them.
//
//exhaustruct:enforce
type eventValues struct {
	cols   []catalog.Column
	values []history.Value
}

// Checker owns the logical definition/name history of evolved Streams and
// Queues, the decoded commit-time values of their events, and the event IDs
// appended to each object in commit order.
//
//exhaustruct:enforce
type Checker struct {
	hist     *sqlmodel.EventHistory
	values   map[[16]byte]eventValues
	byObject map[catalog.ObjectID][][16]byte
}

// NewChecker returns an initialized Checker.
func NewChecker() Checker {
	return Checker{
		hist:     sqlmodel.NewEventHistory(),
		values:   map[[16]byte]eventValues{},
		byObject: map[catalog.ObjectID][][16]byte{},
	}
}

// ApplyChanges carries the catalog mutations needed to advance event history.
//
//exhaustruct:enforce
type ApplyChanges struct {
	Deletes     [][]byte
	StreamNames map[string]catalog.ObjectID
	Streams     map[catalog.ObjectID]*catalog.Stream
	Queues      map[catalog.ObjectID]*catalog.Queue
}

// AlterChanges carries the Stream/Queue descriptor and name writes of a
// committed entry.
//
//exhaustruct:enforce
type AlterChanges struct {
	StreamNames map[string]catalog.ObjectID
	Streams     map[catalog.ObjectID]*catalog.Stream
	Queues      map[catalog.ObjectID]*catalog.Queue
}

// ReadOrderEvent identifies a returned event's ordering keys for stream order
// checks without importing streamcheck.
//
//exhaustruct:enforce
type ReadOrderEvent struct {
	Seq     uint64
	Visible int64
}

// Env supplies the read-only indexes, views, findings collector, and callbacks
// used by ddlcheck verification passes.
//
//exhaustruct:enforce
type Env struct {
	History          *checkcore.HistoryIndex
	Idempotency      *checkcore.IdempotencyIndex
	Model            checkcore.ModelView
	Streams          checkcore.StreamView
	StreamTable      func(name string) (catalog.Table, bool)
	StreamTableNames func() iter.Seq[string]
	CheckReadOrder   func(i, j int, name string, read []ReadOrderEvent)
	Findings         *checkcore.Findings
}

// History returns the underlying sqlmodel.EventHistory for BatchRun DDL state.
func (c *Checker) History() *sqlmodel.EventHistory {
	return c.hist
}

// Owns reports whether id belongs to an evolved Stream or Queue tracked by c.
func (c *Checker) Owns(id catalog.ObjectID) bool {
	return c.hist != nil && c.hist.Owns(id)
}

// EventDefAt returns the event definition of id at or before at.
func (c *Checker) EventDefAt(id catalog.ObjectID, at logentry.LSN) (sqlmodel.EventDef, bool) {
	if c.hist == nil {
		return sqlmodel.EventDef{}, false
	}
	v, ok := c.hist.VersionAt(id, at)
	if !ok {
		return sqlmodel.EventDef{}, false
	}
	return v.Def, true
}

// Apply applies the changes ch of the committed entry at lsn to the
// definitions and the names of the objects of the changes, and returns the
// renames of the objects and of their columns that the entry makes.
func (c *Checker) Apply(lsn logentry.LSN, ch ApplyChanges) ([]sqlmodel.Rename, error) {
	return c.hist.Apply(lsn, ch.Deletes, ch.StreamNames, ch.Streams, ch.Queues, checkcore.IsAlterEventsName)
}

// EventsCatalog returns the catalog of the tables tables with the Streams and
// the Queues of the state at at (sqlmodel.Catalog.PutEvents): each object of
// the changes with its name and its definition at at, and each other Stream,
// Queue, and Schedule of the load with its definition now.
func (c *Checker) EventsCatalog(
	tables *sqlmodel.Catalog,
	at logentry.LSN,
	streamTableNames func() iter.Seq[string],
	streamTable func(name string) (catalog.Table, bool),
) (*sqlmodel.Catalog, error) {
	cat := tables.Clone()
	for _, name := range slices.Sorted(streamTableNames()) {
		if t, ok := streamTable(name); ok {
			if err := cat.PutEvents(name, &t); err != nil {
				return nil, err
			}
		}
	}
	for _, n := range c.hist.Named() {
		if n.From > at || n.To != 0 && n.To <= at {
			continue
		}
		if v, ok := c.hist.VersionAt(n.ID, at); ok {
			if err := cat.PutEvents(n.Name, v.Table); err != nil {
				return nil, err
			}
		}
	}
	return cat, nil
}

// MissingNameAt returns the check of the names of the EMIT statements and of
// the reads of the events of a Stream or a Queue on the state at lsn: for a
// name that the catalog cat of a state (EventsCatalog) does not have, of the
// object that it emits into or reads, of a column of its definition, or of a
// table or a column that its FROM reads. The error wraps sqlmodel.ErrNoTable
// or sqlmodel.ErrNoColumn (sqlmodel.MissingName), and the statement runs
// across a rename in the names of an earlier state (RenameSnapshots). The
// checks of the Streams compare the values of its events, and the rows of its
// reads.
func (c *Checker) MissingNameAt(
	streamTableNames func() iter.Seq[string],
	streamTable func(name string) (catalog.Table, bool),
	lsn logentry.LSN,
) func(*sqlmodel.Catalog, syntax.Statement, []history.Value) error {
	var tables, cat *sqlmodel.Catalog
	return func(t *sqlmodel.Catalog, s syntax.Statement, params []history.Value) error {
		if t != tables {
			ec, err := c.EventsCatalog(t, lsn, streamTableNames, streamTable)
			if err != nil {
				return err
			}
			tables, cat = t, ec
		}
		if _, err := sqlmodel.Bind(cat, s, params); sqlmodel.MissingName(err) {
			return err
		}
		return nil
	}
}

// eventDefIn returns the definition of the Stream or the Queue id that the
// entry with the changes ch writes.
func eventDefIn(ch AlterChanges, id catalog.ObjectID) (sqlmodel.EventDef, bool) {
	if s := ch.Streams[id]; s != nil {
		return sqlmodel.NewStreamEventDef(s), true
	}
	if q := ch.Queues[id]; q != nil {
		return sqlmodel.NewQueueEventDef(q), true
	}
	return sqlmodel.EventDef{}, false
}

// eventStreamName is the name that the checks of the Streams give the events
// of the object of the changes id, which keeps it through the renames.
func eventStreamName(id catalog.ObjectID) string {
	return fmt.Sprintf("%s#%d", checkcore.AltEventsPrefix, id)
}

// eventHeldScope returns the all-events and per-tenant (or no-tenant) scopes
// counted for ev.
func eventHeldScope(ev checkcore.StreamEventView) [2]checkcore.HeldScope {
	var ts checkcore.HeldScope = checkcore.NoTenantHeld{}
	if tn, ok := ev.Tenant.Get(); ok {
		ts = checkcore.TenantHeld{Tenant: tn}
	}
	return [2]checkcore.HeldScope{checkcore.AllHeld{}, ts}
}

// CheckEventAlters checks the definitions of the objects of the changes that
// the entry at lsn with the changes ch writes against the CREATE and the ALTER
// statements of the objects in ddl. add adds a violation about the entry.
// commitStamp is the entry's monotonic commit stamp, which upper-bounds
// DEFAULT NOW() even when the wall clock stepped backward before commit.
// Without it, DEFAULT NOW() has no upper bound.
func (c *Checker) CheckEventAlters(
	commitStamp opt.Val[ids.Stamp],
	ddl *sqlmodel.DDLBatch,
	ch AlterChanges,
	add func(invariant, format string, args ...any),
	addOrigin func(history.Value),
) {
	e := ddl.Events()
	created := e.Created()
	altered := e.Altered()
	names := e.Names()
	explained := map[catalog.ObjectID]bool{}
	for _, name := range slices.Sorted(maps.Keys(created)) {
		id := ch.StreamNames[name]
		explained[id] = true
		d, ok := eventDefIn(ch, id)
		if !ok {
			add("TX-2", "does not write the definition of the object %s of its statement", name)
			continue
		}
		if err := sqlmodel.SameCreatedEvents(created[name], d); err != nil {
			add("TX-2", "creates the object %s with another definition than its statement: %v", name, err)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(altered)) {
		a := altered[id]
		explained[id] = true
		got, ok := eventDefIn(ch, id)
		if !ok {
			add("TX-2", "does not write the definition of the %s %s of its ALTER statements", a.Before.Kind(), a.From)
			continue
		}
		if got.Kind() != a.Before.Kind() {
			add("TX-2", "writes the %s %s as a %s", a.Before.Kind(), a.From, got.Kind())
			continue
		}
		CheckAlteredEventShape(commitStamp, a, id, got, add, addOrigin)
		if w, g := a.Settings.Settings(), got.Settings(); w != g {
			add("TX-2", "writes the settings %s of the %s %s, and its ALTER statements give %s", g, got.Kind(), a.From, w)
		}
		if a.To != a.From && ch.StreamNames[a.To] != id {
			add("TX-2", "does not give the %s %s the name %s of its RENAME TO", got.Kind(), a.From, a.To)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(ch.StreamNames)) {
		id := ch.StreamNames[name]
		if !checkcore.IsAlterEventsName(name) {
			continue
		}
		if _, isCreated := created[name]; !isCreated && names[name] != id {
			add("TX-2", "gives the object %d the name %s, which no statement of the batch gives it", id, name)
		}
	}
	written := slices.Concat(slices.Sorted(maps.Keys(ch.Queues)), slices.Sorted(maps.Keys(ch.Streams)))
	slices.Sort(written)
	for _, id := range written {
		if _, isQueue := ch.Queues[id]; (isQueue || c.hist.Owns(id)) && !explained[id] && !createdLoadQueue(ddl, ch, id) {
			add("TX-2", "writes the definition of the object %d, which no statement of the batch creates or changes", id)
		}
	}
}

// CheckAlteredEventShape validates the descriptor shape and DEFAULT NOW() origin
// values of an altered Stream, Queue, or EVENT against a.Shape.
func CheckAlteredEventShape(
	commitStamp opt.Val[ids.Stamp],
	a *sqlmodel.AlteredEvents,
	id catalog.ObjectID,
	got sqlmodel.EventDef,
	add func(invariant, format string, args ...any),
	addOrigin func(history.Value),
) {
	gotShape, err := checkcore.ShapeOf(sqlmodel.EventTable(id, got.Schema()))
	if err != nil {
		add("TX-2", "writes the definition of the %s %s, whose columns do not decode: %v", got.Kind(), a.From, err)
		return
	}
	want := a.Shape.Clone()
	cols := got.Schema().Columns
	for _, w := range want.NowColumns() {
		pos := slices.IndexFunc(cols, func(c catalog.Column) bool { return c.ID == w.ID })
		if pos < 0 {
			continue
		}
		origin, _ := gotShape.Origin(w.ID)
		v, err := checkcore.OriginValue(cols[pos])
		var at time.Time
		if err == nil && v.Timestamp != nil {
			at, err = history.ParseTimestamp(*v.Timestamp)
		}
		if err != nil || v.Timestamp == nil {
			add("TX-3", "gives the column %s of the %s %s, which ADD COLUMN added with the DEFAULT NOW(), the value %s in the events from before it, which is no time", w.Name, got.Kind(), a.From, origin)
			continue
		}
		if stamp, ok := commitStamp.Get(); ok && at.After(stamp.Time().Truncate(time.Microsecond).Add(time.Microsecond-1)) {
			add("TX-7", "gives the column %s of the %s %s, which ADD COLUMN added with the DEFAULT NOW(), the time %s in the events from before it, after the commit stamp %s of the entry", w.Name, got.Kind(), a.From, *v.Timestamp, stamp.Time())
		}
		want.SetOrigin(w.ID, origin)
		addOrigin(v)
	}
	if d := sqlmodel.DiffShapes(want, gotShape); d != "" {
		add("TX-2", "writes a definition of the %s %s that its ALTER statements do not give: %s", got.Kind(), a.From, d)
	}
}

// createdLoadQueue reports whether a CREATE QUEUE of a Queue of the load
// (streamSpecOf) of the batch ddl, whose entry has the changes ch, creates the
// object id: the checks of the Streams compare its definition (SameQueue).
func createdLoadQueue(ddl *sqlmodel.DDLBatch, ch AlterChanges, id catalog.ObjectID) bool {
	for _, name := range slices.Sorted(maps.Keys(ddl.CreatedQueues())) {
		if ch.StreamNames[name] == id {
			return true
		}
	}
	return false
}

// EventsLinkTo reports whether any created or dropped Stream or Queue in ch /
// ddl links to target.
func EventsLinkTo(
	ddl *sqlmodel.DDLBatch,
	ch AlterChanges,
	streamTable func(name string) (catalog.Table, bool),
	target catalog.ObjectID,
) bool {
	links := func(e catalog.EventSchema) bool {
		return slices.ContainsFunc(e.Links, func(l catalog.Link) bool { return l.TargetTable == target })
	}
	for _, name := range slices.Sorted(maps.Keys(ch.StreamNames)) {
		id := ch.StreamNames[name]
		if d := ch.Streams[id]; d != nil && links(d.Schema) {
			return true
		}
		if d := ch.Queues[id]; d != nil && !checkcore.IsAlterEventsName(name) && links(d.Schema) {
			return true
		}
	}
	for _, name := range slices.Sorted(maps.Keys(ddl.DroppedStreams())) {
		if t, ok := streamTable(name); ok && slices.ContainsFunc(t.Links, func(l catalog.Link) bool { return l.TargetTable == target }) {
			return true
		}
	}
	return false
}

// EventPeers reports whether the ALTER statements of the objects of the
// changes of ddl explain the definition t of the table id that the entry with
// the changes ch writes: a link of such an object names the table before or
// after the batch, so the definition of the table lists the links that name
// it. It checks that the definition only changes those links. add adds a
// violation about the entry.
func EventPeers(
	model checkcore.ModelView,
	ddl *sqlmodel.DDLBatch,
	id catalog.ObjectID,
	t *catalog.Table,
	ch AlterChanges,
	checkUnlinked func(before, after *catalog.Table, unlinked, added []catalog.IncomingTableLink, add func(invariant, format string, args ...any)),
	add func(invariant, format string, args ...any),
) bool {
	var unlinked, added []catalog.IncomingTableLink
	names := false
	altered := ddl.Events().Altered()
	for _, eid := range slices.Sorted(maps.Keys(altered)) {
		a := altered[eid]
		after, ok := eventDefIn(ch, eid)
		if !ok {
			continue
		}
		before, now := a.Before.Schema().Links, after.Schema().Links
		for _, l := range before {
			if l.TargetTable != id {
				continue
			}
			names = true
			if !slices.ContainsFunc(now, func(n catalog.Link) bool { return n.ID == l.ID }) {
				unlinked = append(unlinked, catalog.IncomingTableLink{Table: eid, Link: l.ID})
			}
		}
		for _, l := range now {
			if l.TargetTable != id {
				continue
			}
			names = true
			if !slices.ContainsFunc(before, func(n catalog.Link) bool { return n.ID == l.ID }) {
				added = append(added, catalog.IncomingTableLink{Table: eid, Link: l.ID})
			}
		}
	}
	if !names {
		return false
	}
	var beforeTbl *catalog.Table
	if tbl, ok := model.TableByID(id); ok {
		beforeTbl = &tbl
	}
	checkUnlinked(beforeTbl, t, unlinked, added, add)
	return true
}

// AlterEmits returns the events of the EMIT s of an object of the changes
// with the parameters params, statement j of operation i, as w gives the
// clauses of the EMIT: for each row of VALUES, the values of the columns of
// the definition of the object before the commit of the operation, in the
// payload. A statement that fails on that definition gives one event that
// says so, which no committed event has. A statement with ON ROW ERROR SKIP
// gives no event of a row that fails on that definition.
func (c *Checker) AlterEmits(env Env, i, j int, w checkcore.WantEvent, s *syntax.Emit, params []history.Value) ([]checkcore.WantEvent, error) {
	op := env.History.Ops[i]
	at := logentry.LSN(math.MaxUint64 - 1)
	if lsns := env.History.Committed[i]; len(lsns) > 0 {
		at = lsns[len(lsns)-1] - 1
	}
	evIDs := c.hist.IDsOf(w.Stream, 0, at)
	v, ok := sqlmodel.EventVersion{}, len(evIDs) > 0
	if ok {
		v, ok = c.hist.VersionAt(evIDs[len(evIDs)-1], at)
	}
	if !ok {
		w.Payload = fmt.Sprintf("<an EMIT to %s, which no definition at LSN %d names>", w.Stream, at)
		return []checkcore.WantEvent{w}, nil
	}
	if s.OnRowErrorSkip {
		tn, _ := op.Request.Tenant.Get()
		rows, err := c.emitRowOutcomes(env.Model, v.Table, s, params, tn)
		if err != nil {
			return nil, fmt.Errorf("statement %d of operation %d: %w", j, op.ID, err)
		}
		var out []checkcore.WantEvent
		for k, r := range rows {
			if r.Failed {
				continue
			}
			e := w
			e.Stream, e.Typ, e.Payload = eventStreamName(v.Def.ID()), "", checkcore.EventValuesText(v.Table.Columns, r.Values)
			e.Vis.Row, e.Vis.Skips = k, true
			out = append(out, e)
		}
		return out, nil
	}
	tn, _ := op.Request.Tenant.Get()
	rows, err := c.emitRows(env.Model, v.Table, s, params, tn)
	if sqlmodel.NotRun(err) {
		return nil, fmt.Errorf("statement %d of operation %d: %w", j, op.ID, err)
	}
	if err != nil {
		w.Stream, w.Payload = eventStreamName(v.Def.ID()), fmt.Sprintf("<an EMIT that fails on the definition at LSN %d: %v>", v.LSN, err)
		return []checkcore.WantEvent{w}, nil
	}
	out := make([]checkcore.WantEvent, 0, len(rows))
	for _, row := range rows {
		e := w
		e.Stream, e.Typ, e.Payload = eventStreamName(v.Def.ID()), "", checkcore.EventValuesText(v.Table.Columns, row)
		out = append(out, e)
	}
	return out, nil
}

// emitRows returns the values of the columns of t of each row of the EMIT s
// with the parameters params in a batch of the tenant ref tn: the values
// that the EMIT gives, the DEFAULT of each column that it leaves out, the
// tenant ID in the TENANT KEY column that it leaves out, NULL in the
// others, and the values of the generated columns. The CHECK constraints
// hold for each row. A row that fails returns a *sqlmodel.FailError. The rows
// are the rows of its VALUES, the rows of its FROM, which reads no table, or
// one row for an EMIT without columns.
func (c *Checker) emitRows(model checkcore.ModelView, t *catalog.Table, s *syntax.Emit, params []history.Value, tn string) ([][]history.Value, error) {
	rows, err := c.emitRowOutcomes(model, t, s, params, tn)
	if err != nil {
		return nil, err
	}
	out := make([][]history.Value, 0, len(rows))
	for _, r := range rows {
		if r.Failed {
			return nil, &sqlmodel.FailError{Fails: r.Fails, What: "a row of the EMIT"}
		}
		out = append(out, r.Values)
	}
	return out, nil
}

// emitRowOutcomes returns each row of the EMIT s with the parameters params
// in a batch of the tenant ref tn into the object whose events have the
// shape of t (sqlmodel.EventTable), or the error of the row
// (sqlmodel.Tx.Emit): of each row of its VALUES, of each element of the
// array of a standalone unnest of its FROM, whose input rows have
// positions, or of the one row of an EMIT without columns. An error of the
// rows of another FROM is the error of the statement.
func (c *Checker) emitRowOutcomes(model checkcore.ModelView, t *catalog.Table, s *syntax.Emit, params []history.Value, tn string) ([]sqlmodel.EmitRow, error) {
	cat := model.CatalogClone()
	if err := cat.PutTable(s.Stream.Name.Name, t); err != nil {
		return nil, err
	}
	b, err := sqlmodel.Bind(cat, s, params)
	if err != nil {
		return nil, err
	}
	return sqlmodel.NewTx(sqlmodel.NewState(cat), tn, model.TenantLayout(), sqlmodel.TxOptions{}).Emit(b)
}

// AlterEventContent returns w, the content of the event ce of the object of
// the changes that the committed entry at lsn appended, with the values of its
// columns decoded under the definition before the entry. It keeps those
// values for later reads.
func (c *Checker) AlterEventContent(lsn logentry.LSN, ce checkcore.StreamEventView, payload []byte, w checkcore.WantEvent) checkcore.WantEvent {
	id := catalog.ObjectID(ce.Stream)
	w.Stream, w.Typ = eventStreamName(id), ""
	v, ok := c.hist.VersionAt(id, lsn-1)
	if !ok {
		w.Payload = "<an event of an object with no definition>"
		return w
	}
	values, err := checkcore.DecodeEventValues(v.Table.Columns, payload)
	if err != nil {
		w.Payload = fmt.Sprintf("<columns that do not decode: %v>", err)
		return w
	}
	c.values[ce.ID] = eventValues{cols: v.Table.Columns, values: values}
	c.byObject[id] = append(c.byObject[id], ce.ID)
	w.Payload = checkcore.EventValuesText(v.Table.Columns, values)
	return w
}

// CheckEventLimits checks EV-9 on the objects of the changes that the
// committed entry at lsn appended the events appended to: after the entry,
// the events of the object on the shard, and of the tenant of each event,
// have at most the limits of its definition. An append that deleted the
// oldest events of an object whose definition says DROP_OLDEST is a scene.
func (c *Checker) CheckEventLimits(streams checkcore.StreamView, findings *checkcore.Findings, lsn logentry.LSN, appended iter.Seq[checkcore.StreamEventView]) {
	type seenScope struct {
		stream logentry.StreamID
		shard  ids.ShardID
		scope  checkcore.HeldScope
	}
	seen := map[seenScope]bool{}
	for ce := range appended {
		id := catalog.ObjectID(ce.Stream)
		v, ok := c.hist.VersionAt(id, lsn-1)
		if !ok {
			continue
		}
		size, perTenant := v.Def.Limits()
		for _, sc := range eventHeldScope(ce) {
			key := seenScope{stream: ce.Stream, shard: ce.Shard, scope: sc}
			if seen[key] {
				continue
			}
			seen[key] = true
			n, _ := streams.HeldBytes(ce.Stream, ce.Shard, sc)
			switch s := sc.(type) {
			case checkcore.AllHeld:
				if size > 0 && n > size {
					findings.AddViolation("EV-9", "after the committed entry at LSN %d, which appends the event %s, the %s %d holds %d bytes of events on the shard %q, more than its max_bytes of %d bytes", lsn, checkcore.EventIDText(ce.ID), v.Def.Kind(), id, n, ce.Shard, size)
				}
			case checkcore.TenantHeld:
				if perTenant > 0 && n > perTenant {
					findings.AddViolation("EV-9", "after the committed entry at LSN %d, which appends the event %s, the %s %d holds %d bytes of events of the tenant %s, more than its max_bytes_per_tenant of %d bytes", lsn, checkcore.EventIDText(ce.ID), v.Def.Kind(), id, n, s.Tenant, perTenant)
				}
			case checkcore.NoTenantHeld:
			}
		}
		if v.Def.DropsOldest() && slices.ContainsFunc(c.byObject[id], func(oid [16]byte) bool {
			o, ok := streams.EventByID(oid)
			rem, hasRem := o.RemovedAt.Get()
			return ok && hasRem && rem == lsn && o.LSN < lsn
		}) {
			findings.RecordScene(checkcore.SceneEventsDropOldest, 1)
		}
	}
}
