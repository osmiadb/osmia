package check

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
)

// The checks run ALTER TABLE, as the other statements, on the state before
// its entry. A statement changes the shape of its table (sqlmodel.TableShape), and
// the entry must write the definition of that shape, the name of RENAME TO,
// and the deletes of the ranges of the keys that the change takes away. The
// change writes no row: a write of a row in the entry is no write of its
// statements, which is a violation of TX-2, and of OP-1 (opcheck.go).
//
// After the entry, the model projects the rows of the table onto the new
// definition (projectRows): by the IDs of the columns and of the fields of
// each Struct. A column that ADD COLUMN added holds the value of the rows
// from before it, which the checks compare with the DEFAULT of the
// statement.
//
// A transaction that ran across RENAME TO or RENAME COLUMN of a table, or of
// a Stream or a Queue of the changes, commits with the names of its
// snapshot: the server builds its writes and its events again with the
// definitions of the commit, which keep the IDs. So when the statements of a
// committed transaction do not run on the state before its entry, the checks
// bind them against the catalog of the state before each rename after the
// start of the transaction (renameSnapshots), run them by the IDs of that
// binding in the canonical text of the names of the state before the entry,
// which keeps the names of the columns of the results by AS
// (renamedSteps), and take the first that runs as the entry says
// (checkEntry). An EMIT, or a read of the events of a Stream or a Queue,
// that names an object or a column that the state before the entry does
// not have does not run on that state (missingName), so a transaction
// whose only statement across the rename is one of those runs in the names
// of its snapshot too. The serial run sends those statements
// (serialValues), and the checks of the Streams compare the events of
// their EMIT statements (commitStatements).

// alterTable runs the ALTER TABLE statement s.
func (b *batchRun) alterTable(s *syntax.AlterTable) error {
	oldName, newName, renamed, err := b.ddl.AlterTable(s, originValue)
	if err != nil {
		return err
	}
	if renamed {
		b.keyDeletes[string(catalog.NameKey(catalog.PublicID, oldName))] = true
		delete(b.keyDeletes, string(catalog.NameKey(catalog.PublicID, newName)))
	}
	return nil
}

func originValue(c catalog.Column) (history.Value, error) {
	return checkcore.OriginValue(c)
}

func shapeOf(t *catalog.Table) (*sqlmodel.TableShape, error) {
	return checkcore.ShapeOf(t)
}

func (c *TxChecker) checkAlters(lsn logentry.LSN, b *batchRun, ch *entryChanges, add func(invariant, format string, args ...any), addOrigin func(history.Value)) {
	b.ranges = append(b.ranges, tablecheck.CheckAlters(b.ddl, ch.tables, ch.names, c.leaderTime[lsn], add, addOrigin)...)
}

func checkUnlinked(before, after *catalog.Table, unlinked, added []catalog.IncomingTableLink, add func(invariant, format string, args ...any)) {
	tablecheck.CheckUnlinked(before, after, unlinked, added, add)
}

// projectRows returns the rows of the definition before, as the definition
// after gives them (sqlmodel.NewRowProjector).
func projectRows(before, after *catalog.Table, rows map[string]storedRow) (map[string]storedRow, error) {
	proj, err := sqlmodel.NewRowProjector(before, after, originValue)
	if err != nil {
		return nil, err
	}
	out := make(map[string]storedRow, len(rows))
	for key, r := range rows {
		r.values = proj.Project(r.values)
		out[key] = r
	}
	return out, nil
}

func projectKeyed(before, after *catalog.Table, rows []sqlmodel.Row) ([]sqlmodel.Row, error) {
	return checkcore.ProjectKeyed(before, after, rows)
}

// renamesOf returns the renames that the entry with the changes ch makes on
// the tables of m (sqlmodel.TableRenames).
func (m *txModel) renamesOf(lsn logentry.LSN, ch *entryChanges) []sqlmodel.Rename {
	return sqlmodel.TableRenames(lsn, m.tables, m.names, ch.deletes, ch.names, ch.tables)
}

func (c *TxChecker) renameSnapshots(i int, lsn logentry.LSN) []logentry.LSN {
	return tablecheck.RenameSnapshots(c.historyIndex(), c.modelView(), i, lsn)
}

func (c *TxChecker) renamedSteps(i int, at logentry.LSN) (steps []history.Step, stmts []syntax.Statement, ok bool, err error) {
	return tablecheck.RenamedSteps(c.historyIndex(), c.modelView(), eventSchemaView{c: c}, i, at)
}

func (c *TxChecker) commitStatements(i int) ([]history.Step, []syntax.Statement, error) {
	return tablecheck.CommitStatements(c.historyIndex(), i)
}

// eventsCatalog returns the catalog of the tables tables with the Streams and
// the Queues of the state at at (sqlmodel.Catalog.PutEvents): each object of
// the changes with its name and its definition at at, and each other Stream,
// Queue, and Schedule of the load with its definition now.
func (c *TxChecker) eventsCatalog(tables *sqlmodel.Catalog, at logentry.LSN) (*sqlmodel.Catalog, error) {
	cat := tables.Clone()
	for _, name := range slices.Sorted(c.streams.StreamTableNames()) {
		if t, ok := c.streams.StreamTable(name); ok {
			if err := cat.PutEvents(name, &t); err != nil {
				return nil, err
			}
		}
	}
	m := c.model.events.hist
	for _, n := range m.Named() {
		if n.From > at || n.To != 0 && n.To <= at {
			continue
		}
		if v, ok := m.VersionAt(n.ID, at); ok {
			if err := cat.PutEvents(n.Name, v.Table); err != nil {
				return nil, err
			}
		}
	}
	return cat, nil
}

// missingNameAt returns the check of the names of the EMIT statements and
// of the reads of the events of a Stream or a Queue of the batch b on the
// state at lsn (missingName).
func (c *TxChecker) missingNameAt(b *batchRun, lsn logentry.LSN) func(syntax.Statement, []history.Value) error {
	var tables, cat *sqlmodel.Catalog
	return func(s syntax.Statement, params []history.Value) error {
		if t := b.catalog(); t != tables {
			ec, err := c.eventsCatalog(t, lsn)
			if err != nil {
				return err
			}
			tables, cat = t, ec
		}
		return missingName(cat, s, params)
	}
}

// missingName returns the error of the statement s with the parameters
// params, an EMIT or a read of the events of a Stream or a Queue, for a name
// that the catalog cat of a state (eventsCatalog) does not have: of the
// object that it emits into or reads, of a column of its definition, or of
// a table or a column that its FROM reads. The error wraps
// sqlmodel.ErrNoTable or sqlmodel.ErrNoColumn (sqlmodel.MissingName), and
// the statement runs across a rename in the names of an earlier state
// (renameSnapshots). The checks of the Streams compare the values of its
// events, and the rows of its reads.
func missingName(cat *sqlmodel.Catalog, s syntax.Statement, params []history.Value) error {
	if _, err := sqlmodel.Bind(cat, s, params); sqlmodel.MissingName(err) {
		return err
	}
	return nil
}

// The Streams and the Queues of the changes (test/harness/alterload.go) have names that
// begin with altEventsPrefix. Their events have the columns of their
// definitions, which ALTER STREAM and ALTER QUEUE change while the workers
// emit and read, so the checks of the Streams leave the parts of these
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
//     the max_size and the max_size_per_tenant of its definition. A change
//     that lowers a limit below the bytes that the object holds deletes no
//     event with on_full = 'REJECT', so the limits hold at the appends
//     (EV-9).
//   - A Transaction across a change of such an object ends as the rules of
//     the changes say, as a Transaction across ALTER TABLE does
//     (straddleRun).

// altEventsPrefix begins the name of each Stream and each Queue of the
// changes, and of no other object.
const altEventsPrefix = checkcore.AltEventsPrefix

// IsAlterEventsName reports whether name is the name of a Stream or a Queue
// of the changes.
func IsAlterEventsName(name string) bool { return checkcore.IsAlterEventsName(name) }

// eventValues are the columns of the definition of an event at its commit,
// and the values that the event has in them.
type eventValues struct {
	cols   []catalog.Column
	values []history.Value
}

// eventModel holds the logical definition/name history (hist), the values of
// committed events, and the committed events of each object in commit order.
type eventModel struct {
	hist   *sqlmodel.EventHistory
	values map[[16]byte]eventValues
	// byObject holds the committed events of each object, in the commit
	// order.
	byObject map[catalog.ObjectID][][16]byte
}

func newEventModel() *eventModel {
	return &eventModel{
		hist:     sqlmodel.NewEventHistory(),
		values:   map[[16]byte]eventValues{},
		byObject: map[catalog.ObjectID][][16]byte{},
	}
}

// apply applies the changes ch of the committed entry at lsn to the
// definitions and the names of the objects of the changes, and returns the
// renames of the objects and of their columns that the entry makes.
func (m *eventModel) apply(lsn logentry.LSN, ch *entryChanges) ([]sqlmodel.Rename, error) {
	return m.hist.Apply(lsn, ch.deletes, ch.streamNames, ch.streams, ch.queues, IsAlterEventsName)
}

// eventObject returns the ID of the object of the changes of the name on
// the state of the batch b, and its definition before the batch.
func (b *batchRun) eventObject(name string) (catalog.ObjectID, sqlmodel.EventDef, bool) {
	return b.ddl.Events().Object(name, b.m.events.hist)
}

// createEvents runs the CREATE STREAM or the CREATE QUEUE s of the object of
// the changes name.
func (b *batchRun) createEvents(name string, s syntax.Statement) error {
	if _, _, ok := b.eventObject(name); ok {
		return fmt.Errorf("an object of the changes has the name %s", name)
	}
	if _, ok := b.ch.streamNames[name]; !ok {
		b.wrong = append(b.wrong, fmt.Sprintf("does not create the object %s of its statement", name))
		return nil
	}
	b.ddl.Events().RecordCreate(name, s)
	delete(b.keyDeletes, string(catalog.NameKey(catalog.PublicID, name)))
	return nil
}

// alterEvents runs the ALTER STREAM or the ALTER QUEUE s, of the kind kind.
func (b *batchRun) alterEvents(kind catalog.ObjectKind, s *syntax.AlterEvents) error {
	oldName, newName, renamed, err := b.ddl.Events().Alter(kind, s, b.m.events.hist, originValue, b.resolveType, b.table)
	if err != nil {
		return err
	}
	if renamed {
		b.keyDeletes[string(catalog.NameKey(catalog.PublicID, oldName))] = true
		delete(b.keyDeletes, string(catalog.NameKey(catalog.PublicID, newName)))
	}
	return nil
}

// eventDefIn returns the definition of the Stream or the Queue id that the
// entry with the changes ch writes.
func eventDefIn(ch *entryChanges, id catalog.ObjectID) (sqlmodel.EventDef, bool) {
	if s := ch.streams[id]; s != nil {
		return sqlmodel.EventDef{Stream: s}, true
	}
	if q := ch.queues[id]; q != nil {
		return sqlmodel.EventDef{Queue: q}, true
	}
	return sqlmodel.EventDef{}, false
}

// checkEventAlters checks the definitions of the objects of the changes that
// the entry at lsn with the changes ch writes against the CREATE and the
// ALTER statements of the objects in the batch b. add adds a violation
// about the entry.
func (c *TxChecker) checkEventAlters(lsn logentry.LSN, b *batchRun, ch *entryChanges, add func(invariant, format string, args ...any), addOrigin func(history.Value)) {
	e := b.ddl.Events()
	created := e.Created()
	altered := e.Altered()
	names := e.Names()
	explained := map[catalog.ObjectID]bool{}
	for _, name := range slices.Sorted(maps.Keys(created)) {
		id := ch.streamNames[name]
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
		gotShape, err := shapeOf(sqlmodel.EventTable(id, got.Schema()))
		if err != nil {
			add("TX-2", "writes the definition of the %s %s, whose columns do not decode: %v", got.Kind(), a.From, err)
			continue
		}
		want := a.Shape.Clone()
		cols := got.Schema().Columns
		for _, w := range want.NowColumns() {
			pos := slices.IndexFunc(cols, func(c catalog.Column) bool { return c.ID == w.ID })
			if pos < 0 {
				continue
			}
			origin, _ := gotShape.Origin(w.ID)
			v, err := originValue(cols[pos])
			if err != nil || v.Timestamp == nil {
				add("TX-3", "gives the column %s of the %s %s, which ADD COLUMN added with the DEFAULT NOW(), the value %s in the events from before it, which is no time", w.Name, got.Kind(), a.From, origin)
				continue
			}
			at, err := history.ParseTimestamp(*v.Timestamp)
			if err != nil || at.After(c.leaderTime[lsn].Truncate(time.Microsecond).Add(time.Microsecond)) {
				add("TX-7", "gives the column %s of the %s %s, which ADD COLUMN added with the DEFAULT NOW(), the time %s in the events from before it, after the leader time %s of the entry", w.Name, got.Kind(), a.From, *v.Timestamp, c.leaderTime[lsn])
			}
			want.SetOrigin(w.ID, origin)
			addOrigin(v)
		}
		if d := sqlmodel.DiffShapes(want, gotShape); d != "" {
			add("TX-2", "writes a definition of the %s %s that its ALTER statements do not give: %s", got.Kind(), a.From, d)
		}
		if w, g := a.Settings.Settings(), got.Settings(); w != g {
			add("TX-2", "writes the settings %s of the %s %s, and its ALTER statements give %s", g, got.Kind(), a.From, w)
		}
		if a.To != a.From && ch.streamNames[a.To] != id {
			add("TX-2", "does not give the %s %s the name %s of its RENAME TO", got.Kind(), a.From, a.To)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(ch.streamNames)) {
		id := ch.streamNames[name]
		if !IsAlterEventsName(name) {
			continue
		}
		if _, isCreated := created[name]; !isCreated && names[name] != id {
			add("TX-2", "gives the object %d the name %s, which no statement of the batch gives it", id, name)
		}
	}
	written := slices.Concat(slices.Collect(maps.Keys(ch.queues)), slices.Collect(maps.Keys(ch.streams)))
	slices.Sort(written)
	for _, id := range written {
		if _, isQueue := ch.queues[id]; (isQueue || c.model.events.hist.Owns(id)) && !explained[id] && !createdLoadQueue(b, ch, id) {
			add("TX-2", "writes the definition of the object %d, which no statement of the batch creates or changes", id)
		}
	}
}

// createdLoadQueue reports whether a CREATE QUEUE of a Queue of the load
// (streamSpecOf) of the batch b, whose entry has the changes ch, creates the
// object id: the checks of the Streams compare its definition (sameQueue).
func createdLoadQueue(b *batchRun, ch *entryChanges, id catalog.ObjectID) bool {
	for name := range b.ddl.CreatedQueues() {
		if ch.streamNames[name] == id {
			return true
		}
	}
	return false
}

// eventStreamName is the name that the checks of the Streams give the
// events of the object of the changes id, which keeps it through the renames.
func eventStreamName(id catalog.ObjectID) string { return fmt.Sprintf("%s#%d", altEventsPrefix, id) }

// alterEmits returns the events of the EMIT s of an object of the changes
// with the parameters params, statement j of operation i, as w gives the
// clauses of the EMIT: for each row of VALUES, the values of the columns of
// the definition of the object before the commit of the operation, in the
// payload. A statement that fails on that definition gives one event that
// says so, which no committed event has. A statement with ON ROW ERROR SKIP
// gives no event of a row that fails on that definition.
func (c *TxChecker) alterEmits(i, j int, w wantEvent, s *syntax.Emit, params []history.Value) ([]wantEvent, error) {
	op := c.ops[i]
	at := logentry.LSN(math.MaxUint64 - 1)
	if lsns := c.committed[i]; len(lsns) > 0 {
		at = lsns[len(lsns)-1] - 1
	}
	ids := c.model.events.hist.IDsOf(w.Stream, 0, at)
	v, ok := sqlmodel.EventVersion{}, len(ids) > 0
	if ok {
		v, ok = c.model.events.hist.VersionAt(ids[len(ids)-1], at)
	}
	if !ok {
		w.Payload = fmt.Sprintf("<an EMIT to %s, which no definition at LSN %d names>", w.Stream, at)
		return []wantEvent{w}, nil
	}
	if s.OnRowErrorSkip {
		tn, _ := op.Request.Tenant.Get()
		rows, err := c.emitRowOutcomes(v.Table, s, params, tn)
		if err != nil {
			return nil, fmt.Errorf("statement %d of operation %d: %w", j, op.ID, err)
		}
		var out []wantEvent
		for k, r := range rows {
			if r.Failed {
				continue
			}
			e := w
			e.Stream, e.Typ, e.Payload = eventStreamName(v.Def.ID()), "", eventValuesText(v.Table.Columns, r.Values)
			e.Vis.Row, e.Vis.Skips = k, true
			out = append(out, e)
		}
		return out, nil
	}
	tn, _ := op.Request.Tenant.Get()
	rows, err := c.emitRows(v.Table, s, params, tn)
	if sqlmodel.NotRun(err) {
		return nil, fmt.Errorf("statement %d of operation %d: %w", j, op.ID, err)
	}
	if err != nil {
		w.Stream, w.Payload = eventStreamName(v.Def.ID()), fmt.Sprintf("<an EMIT that fails on the definition at LSN %d: %v>", v.LSN, err)
		return []wantEvent{w}, nil
	}
	out := make([]wantEvent, 0, len(rows))
	for _, row := range rows {
		e := w
		e.Stream, e.Typ, e.Payload = eventStreamName(v.Def.ID()), "", eventValuesText(v.Table.Columns, row)
		out = append(out, e)
	}
	return out, nil
}

// emitRows returns the values of the columns of t of each row of the EMIT s
// with the parameters params in a batch of the tenant ref tn: the values
// that the EMIT gives, the DEFAULT of each column that it leaves out, the
// tenant ID in the TENANT KEY column that it leaves out, NULL in the
// others, and the values of the generated columns. The CHECK constraints
// hold for each row. A row that fails returns a *sqlmodel.FailError. The rows are the
// rows of its VALUES, the rows of its FROM, which reads no table, or one row
// for an EMIT without columns.
func (c *TxChecker) emitRows(t *catalog.Table, s *syntax.Emit, params []history.Value, tn string) ([][]history.Value, error) {
	rows, err := c.emitRowOutcomes(t, s, params, tn)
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
func (c *TxChecker) emitRowOutcomes(t *catalog.Table, s *syntax.Emit, params []history.Value, tn string) ([]sqlmodel.EmitRow, error) {
	cat := c.model.catalog().Clone()
	if err := cat.PutTable(s.Stream.Name.Name, t); err != nil {
		return nil, err
	}
	b, err := sqlmodel.Bind(cat, s, params)
	if err != nil {
		return nil, err
	}
	return sqlmodel.NewTx(sqlmodel.NewState(cat), tn, sqlmodel.TxOptions{}).Emit(b)
}

func eventValuesText(cols []catalog.Column, values []history.Value) string {
	return checkcore.EventValuesText(cols, values)
}

// alterEventContent returns w, the content of the event ce of the object of
// the changes that the committed entry at lsn appended, with the values of
// its columns as the definition of the object before the entry decodes
// them, in its payload. It keeps those values for the reads.
func (c *TxChecker) alterEventContent(lsn logentry.LSN, ce checkcore.StreamEventView, payload []byte, w wantEvent) wantEvent {
	id := catalog.ObjectID(ce.Stream)
	w.Stream, w.Typ = eventStreamName(id), ""
	v, ok := c.model.events.hist.VersionAt(id, lsn-1)
	if !ok {
		w.Payload = "<an event of an object with no definition>"
		return w
	}
	values, err := decodeEventValues(v.Table.Columns, payload)
	if err != nil {
		w.Payload = fmt.Sprintf("<columns that do not decode: %v>", err)
		return w
	}
	c.model.events.values[ce.ID] = eventValues{cols: v.Table.Columns, values: values}
	c.model.events.byObject[id] = append(c.model.events.byObject[id], ce.ID)
	w.Payload = eventValuesText(v.Table.Columns, values)
	return w
}

func decodeEventValues(cols []catalog.Column, data []byte) ([]history.Value, error) {
	return checkcore.DecodeEventValues(cols, data)
}

// checkEventLimits checks EV-9 on the objects of the changes that the
// committed entry at lsn appended the events appended to: after the entry,
// the events of the object on the shard, and of the tenant of each event,
// have at most the limits of its definition. An append that deleted the
// oldest events of an object whose definition says DROP_OLDEST is a scene.
func (c *TxChecker) checkEventLimits(streams checkcore.StreamView, lsn logentry.LSN, appended []checkcore.StreamEventView) {
	type seenScope struct {
		stream    logentry.StreamID
		shard     ids.ShardID
		hasTenant bool
		tenant    string
		all       bool
	}
	seen := map[seenScope]bool{}
	for _, ce := range appended {
		id := catalog.ObjectID(ce.Stream)
		v, ok := c.model.events.hist.VersionAt(id, lsn-1)
		if !ok {
			continue
		}
		size, perTenant := v.Def.Limits()
		for _, sc := range eventHeldScope(ce) {
			var key seenScope
			switch s := sc.(type) {
			case checkcore.AllHeld:
				key = seenScope{stream: ce.Stream, shard: ce.Shard, all: true}
			case checkcore.NoTenantHeld:
				key = seenScope{stream: ce.Stream, shard: ce.Shard}
			case checkcore.TenantHeld:
				key = seenScope{stream: ce.Stream, shard: ce.Shard, hasTenant: true, tenant: s.Tenant}
			}
			if seen[key] {
				continue
			}
			seen[key] = true
			n, _ := streams.HeldBytes(ce.Stream, ce.Shard, sc)
			switch {
			case key.all && size > 0 && n > size:
				c.add("EV-9", "after the committed entry at LSN %d, which appends the event %s, the %s %d holds %d bytes of events on the shard %q, more than its max_size of %d bytes", lsn, EventIDText(ce.ID), v.Def.Kind(), id, n, ce.Shard, size)
			case key.hasTenant && perTenant > 0 && n > perTenant:
				c.add("EV-9", "after the committed entry at LSN %d, which appends the event %s, the %s %d holds %d bytes of events of the tenant %s, more than its max_size_per_tenant of %d bytes", lsn, EventIDText(ce.ID), v.Def.Kind(), id, n, key.tenant, perTenant)
			}
		}
		if v.Def.DropsOldest() && slices.ContainsFunc(c.model.events.byObject[id], func(oid [16]byte) bool {
			o, ok := c.streams.EventByID(oid)
			rem, hasRem := o.RemovedAt.Get()
			return ok && hasRem && rem == lsn && o.LSN < lsn
		}) {
			c.findings.RecordScene(SceneEventsDropOldest, 1)
		}
	}
}

// checkAlterEventReads checks the reads of the objects of the changes that
// the server answered: FROM <stream> and scheduled_events(<stream|queue>).
func (c *TxChecker) checkAlterEventReads() {
	done := c.done()
	for i, op := range c.ops {
		res := results(op)
		if op.Outcome != history.OK {
			continue
		}
		lower, upper, _ := c.window(i, done)
		for j, s := range c.statements[i] {
			name, scheduled, ok := StreamRead(s)
			if !ok || !IsAlterEventsName(name) || j >= len(res) {
				continue
			}
			c.checkAlterEventRead(i, j, name, scheduled, s.(*syntax.Query), res[j], lower, upper)
		}
	}
}

// readColumns are the positions of the columns of the result of a read of
// the events: of each system column by its name, and of the columns of the
// definition, with their names.
type readColumns struct {
	system map[string]int
	names  []string
	pos    []int
}

// readColumnsOf returns the columns of the result res.
func readColumnsOf(res history.StepResult) readColumns {
	rc := readColumns{system: map[string]int{}}
	for k, col := range res.Columns {
		if strings.HasPrefix(col.Name, "_") {
			rc.system[col.Name] = k
			continue
		}
		rc.names, rc.pos = append(rc.names, col.Name), append(rc.pos, k)
	}
	return rc
}

// checkAlterEventRead checks statement j of operation i, a read of the
// object of the changes name, of its scheduled events when scheduled says
// so, whose result is res, and which read a state from lower to upper.
func (c *TxChecker) checkAlterEventRead(i, j int, name string, scheduled bool, q *syntax.Query, res history.StepResult, lower, upper logentry.LSN) {
	op := c.ops[i]
	m := c.model.events.hist
	ids := m.IDsOf(name, lower, upper)
	if len(ids) != 1 {
		c.add("TX-2", "statement %d of operation %d reads %s, which %d objects have from LSN %d to LSN %d", j, op.ID, name, len(ids), lower, upper)
		return
	}
	id := ids[0]
	rc := readColumnsOf(res)
	idPos, ok := rc.system["_event_id"]
	if !ok {
		c.add("", "statement %d of operation %d reads %s, and its result has no column _event_id", j, op.ID, name)
		return
	}
	read := make([]checkcore.StreamEventView, len(res.Rows))
	order := make([]readEvent, len(res.Rows))
	seen := map[[16]byte]bool{}
	for k, row := range res.Rows {
		ce, err := c.readEventOf(row[idPos])
		if err != nil {
			c.add("TX-2", "statement %d of operation %d reads the event %v of %s: %v", j, op.ID, row[idPos], name, err)
			return
		}
		if catalog.ObjectID(ce.Stream) != id {
			c.add("TX-2", "statement %d of operation %d reads %s, and returns the event %s of the object %d", j, op.ID, name, EventIDText(ce.ID), ce.Stream)
			return
		}
		if seen[ce.ID] {
			c.add("EV-1", "statement %d of operation %d reads %s, and returns the event %s twice", j, op.ID, name, EventIDText(ce.ID))
		}
		read[k], seen[ce.ID] = ce, true
		order[k] = readEvent{Seq: ce.Seq, Visible: ce.VisibleAt}
		c.checkReadEvent(i, j, row, rc, ce, scheduled, lower, upper)
	}
	c.checkReadOrder(i, j, name, order)
	// A definition that the read can have used gives each event the values
	// that it returned.
	var why string
	matched := false
	versions := m.Within(id, lower, upper)
	all := selectsAll(q)
	for k := len(versions) - 1; k >= 0 && !matched; k-- {
		d := c.readValuesDiff(versions[k].Table, rc, res.Rows, read, all)
		if matched = d == ""; !matched && why == "" {
			why = d
		}
		if matched {
			c.countReadScenes(op, versions[k].Table, rc, all, read, scheduled)
		}
	}
	if !matched {
		c.add("EV-1", "statement %d of operation %d reads the events of %s with values that no definition of it from LSN %d to LSN %d gives: %s", j, op.ID, name, lower, upper, why)
	}
	seq, bySeq := SeqEqualRead(q, op.Request.Steps()[j])
	bySeq = bySeq && !scheduled
	if bySeq {
		for _, ce := range read {
			if ce.Seq != seq {
				c.add("TX-3", "statement %d of operation %d reads the event of the sequence number %d of %s, and returns the event %s of the sequence number %d", j, op.ID, seq, name, EventIDText(ce.ID), ce.Seq)
			}
		}
	}
	if !bySeq && !wholeRead(q, op.Request.Steps()[j]) {
		return
	}
	for _, oid := range c.model.events.byObject[id] {
		ce, ok := c.streams.EventByID(oid)
		if !ok {
			continue
		}
		if bySeq && ce.Seq != seq {
			continue
		}
		held := ce.HeldThrough(lower, upper)
		if scheduled {
			held = ce.ScheduledThrough(lower, upper)
		}
		evTn, hasEvTn := ce.Tenant.Get()
		if tn, hasTn := op.Request.Tenant.Get(); held && !seen[ce.ID] && (!hasTn || hasEvTn && evTn == tn) {
			c.add("TX-2", "statement %d of operation %d reads %s, and does not return its event %s of the committed entry at LSN %d, which it held from LSN %d to LSN %d", j, op.ID, name, EventIDText(ce.ID), ce.LSN, lower, upper)
		}
	}
}

// SeqEqualRead returns the sequence number of the statement q of the step
// when it reads the events of one sequence number on one page: its WHERE is
// _seq = <integer>, and it has no LIMIT, no parameter, and no page size.
// ok is false for another statement.
func SeqEqualRead(q *syntax.Query, step history.Step) (seq uint64, ok bool) {
	if q.Limit != nil || len(step.Params) != 0 || step.PageSize != 0 {
		return 0, false
	}
	b, isBinary := q.Selects[0].Where.(*syntax.Binary)
	if !isBinary || b.Op != syntax.OpEq {
		return 0, false
	}
	ref, isRef := b.L.(*syntax.ColumnRef)
	lit, isLit := b.R.(*syntax.Literal)
	if !isRef || len(ref.Parts) != 1 || ref.Parts[0].Name != "_seq" || !isLit || lit.Kind != syntax.LiteralInt {
		return 0, false
	}
	seq, err := strconv.ParseUint(lit.Text, 10, 64)
	return seq, err == nil
}

// readEventOf returns the committed event of the event ID v that a read
// returned.
func (c *TxChecker) readEventOf(v history.Value) (checkcore.StreamEventView, error) {
	if v.UUID == nil {
		return checkcore.StreamEventView{}, errors.New("the _event_id is not a UUID")
	}
	id, err := uuidvalue.Parse(*v.UUID)
	if err != nil {
		return checkcore.StreamEventView{}, err
	}
	ce, ok := c.streams.EventByID(id)
	if !ok {
		return checkcore.StreamEventView{}, errors.New("no committed entry appends it")
	}
	return ce, nil
}

// checkReadEvent checks the system columns of the row of the event ce that
// statement j of operation i returned, and that the event is one that the
// read can see: of the tenant of the operation, and visible, or scheduled
// when scheduled says so, at some LSN from lower to upper.
func (c *TxChecker) checkReadEvent(i, j int, row []history.Value, rc readColumns, ce checkcore.StreamEventView, scheduled bool, lower, upper logentry.LSN) {
	op := c.ops[i]
	tag := EventIDText(ce.ID)
	if k, ok := rc.system["_seq"]; ok && (row[k].Uint64 == nil || *row[k].Uint64 != ce.Seq) {
		c.add("EV-1", "statement %d of operation %d reads the event %s with the _seq %s, and its entry gives it %d", j, op.ID, tag, history.RowText([]history.Value{row[k]}), ce.Seq)
	}
	for col, want := range map[string]int64{"_emitted_at": ce.EmittedAt, "_visible_at": ce.VisibleAt} {
		k, ok := rc.system[col]
		if !ok {
			continue
		}
		var got time.Time
		var err error
		if row[k].Timestamp != nil {
			got, err = history.ParseTimestamp(*row[k].Timestamp)
		}
		if row[k].Timestamp == nil || err != nil || got.UnixMicro() != want {
			c.add("EV-1", "statement %d of operation %d reads the event %s with the %s %s, and its entry gives it %d", j, op.ID, tag, col, history.RowText([]history.Value{row[k]}), want)
		}
	}
	evTn, hasEvTn := ce.Tenant.Get()
	if tn, hasTn := op.Request.Tenant.Get(); hasTn && (!hasEvTn || evTn != tn) {
		c.add("TN-1", "statement %d of operation %d with the tenant %s reads the event %s %s", j, op.ID, tn, tag, describeTenant(hasEvTn, evTn))
	}
	switch {
	case scheduled && !ce.ScheduledIn(lower, upper):
		c.add("EV-5", "statement %d of operation %d reads the scheduled event %s, which the scheduled index did not hold from LSN %d to LSN %d", j, op.ID, tag, lower, upper)
	case !scheduled && !ce.HeldIn(lower, upper):
		c.add("EV-5", "statement %d of operation %d reads the event %s, which was not visible from LSN %d to LSN %d", j, op.ID, tag, lower, upper)
	}
}

// readValuesDiff returns how the values of the columns of the definition
// t that the rows of a read with the columns rc returned differ from the
// values that t gives the events read, or "". The columns of the result are
// in the order of t, and a read of all the columns, which all says, has
// each column of t.
func (c *TxChecker) readValuesDiff(t *catalog.Table, rc readColumns, rows [][]history.Value, read []checkcore.StreamEventView, all bool) string {
	var cols []catalog.Column
	last := -1
	for _, name := range rc.names {
		pos, ok := t.ColumnIndexByName(name)
		switch {
		case !ok:
			return fmt.Sprintf("the definition has no column %s", name)
		case pos <= last:
			return fmt.Sprintf("the column %s is not in the order of the definition", name)
		}
		last = pos
		cols = append(cols, t.Columns[pos])
	}
	if all && len(cols) != len(t.Columns) {
		return fmt.Sprintf("the result has the columns %v, and the definition has %d columns", rc.names, len(t.Columns))
	}
	for k, row := range rows {
		ev, ok := c.model.events.values[read[k].ID]
		if !ok {
			return fmt.Sprintf("the event %s has no values of its commit", EventIDText(read[k].ID))
		}
		for n, col := range cols {
			want, err := projectEventValue(ev, col)
			if err != nil {
				return err.Error()
			}
			if got := row[rc.pos[n]]; history.RowText([]history.Value{got}) != history.RowText([]history.Value{want}) {
				return fmt.Sprintf("the event %s has %s in the column %s, and the definition gives %s", EventIDText(read[k].ID), history.RowText([]history.Value{got}), col.Name, history.RowText([]history.Value{want}))
			}
		}
	}
	return ""
}

// projectEventValue returns the value that the column col gives the event
// whose columns at its commit had the values ev (sqlmodel.ProjectEventValue).
func projectEventValue(ev eventValues, col catalog.Column) (history.Value, error) {
	return sqlmodel.ProjectEventValue(ev.cols, ev.values, col, originValue)
}

// countReadScenes counts the scenes of a read by op of the events read with
// the definition t, which returned the columns rc, and every column of t
// when all says so: an event from before a column that ADD COLUMN added and
// the read returned, an event from before the drop of a column that it had,
// read with every column, and an event that a life of the server before the
// read committed, from before a column that the read returned.
func (c *TxChecker) countReadScenes(op history.Op, t *catalog.Table, rc readColumns, all bool, read []checkcore.StreamEventView, scheduled bool) {
	for _, ce := range read {
		ev := c.model.events.values[ce.ID]
		added := slices.ContainsFunc(t.Columns, func(col catalog.Column) bool {
			return col.HasOriginDefault && slices.Contains(rc.names, col.Name) && !slices.ContainsFunc(ev.cols, func(o catalog.Column) bool { return o.ID == col.ID })
		})
		dropped := all && slices.ContainsFunc(ev.cols, func(o catalog.Column) bool {
			_, ok := t.ColumnIndex(o.ID)
			return !ok
		})
		switch {
		case added && scheduled:
			c.findings.RecordScene(SceneEventsScheduledOrigin, 1)
		case added:
			c.findings.RecordScene(SceneEventsOriginRead, 1)
		}
		if dropped {
			c.findings.RecordScene(SceneEventsDroppedHidden, 1)
		}
		if life, ok := c.lifeOf(ce.LSN); added && ok && life < op.Request.Life {
			c.findings.RecordScene(SceneEventsOriginAfterRestart, 1)
		}
	}
}

// lifeOf returns the life of the server whose operation committed the
// entry at lsn.
func (c *TxChecker) lifeOf(lsn logentry.LSN) (int, bool) {
	i, ok := c.commitOp[lsn]
	if !ok {
		return 0, false
	}
	return c.ops[i].Request.Life, true
}

// eventStraddleOf returns ops[i] with its change, when ops[i] is a
// Transaction across a change of an object of the changes, as straddleOf
// does for a change of a table: the change is the first batch of ALTER
// STREAM or ALTER QUEUE statements that the client of the Transaction sent
// while it ran.
func eventStraddleOf(ops []history.Op, i int) (straddleRun, bool) {
	tx := ops[i]
	if tx.Request == nil || tx.Outcome == history.Unknown || tx.Ended < 0 || tx.Cut {
		return straddleRun{}, false
	}
	txBody, ok := tx.Request.Transaction()
	if !ok || !txBody.Straddle.IsSome() {
		return straddleRun{}, false
	}
	for _, op := range ops {
		if op.Worker != tx.Worker || op.Invoked <= tx.Invoked || op.Invoked >= tx.Ended || op.Request == nil || op.Request.Method() == history.MethodTransaction || !EventAlters(op.Request.Steps()) {
			continue
		}
		return straddleRun{Tx: tx, Change: op}, op.Outcome == history.OK
	}
	return straddleRun{}, false
}

// EventAlters reports whether steps are ALTER STREAM and ALTER QUEUE
// statements of the objects of the changes.
func EventAlters(steps []history.Step) bool { return checkcore.EventAlters(steps) }

// checkEventStraddles checks the Transactions across a change of an object
// of the changes: each ends as the change gives it, as checkStraddles says
// for a change of a table, and counts the scene of each that does.
func (c *TxChecker) checkEventStraddles() {
	for i := range c.ops {
		st, ok := eventStraddleOf(c.ops, i)
		if !ok {
			continue
		}
		want, got := st.Expect(), st.Got()
		txBody, _ := st.Tx.Request.Transaction()
		straddle, _ := txBody.Straddle.Get()
		switch {
		case got == want:
			c.findings.RecordScene(EventStraddleScenes[straddle], 1)
		case got == committed:
			c.add("TX-3", "operation %d, a Transaction of the kind %s across the change of operation %d of an object of the changes, committed, and the change gives it %s, as its run after the change in the commit order fails or gives another result", st.Tx.ID, straddle, st.Change.ID, want)
		case workload.NoAnswer(got):
		default:
			c.add("OP-1", "operation %d, a Transaction of the kind %s across the change of operation %d of an object of the changes, failed with %s, and the change gives it %s: %s", st.Tx.ID, straddle, st.Change.ID, got, want, strings.TrimSpace(st.Tx.Error))
		}
	}
}

// eventPeers reports whether the ALTER statements of the objects of the
// changes of the batch b explain the definition t of the table id that the
// entry with the changes ch writes: a link of such an object names the
// table before or after the batch, so the definition of the table lists the
// links that name it. It checks that the definition only changes those
// links. add adds a violation about the entry.
func (c *TxChecker) eventPeers(b *batchRun, id catalog.ObjectID, t *catalog.Table, ch *entryChanges, add func(invariant, format string, args ...any)) bool {
	var unlinked, added []catalog.IncomingTableLink
	names := false
	altered := b.ddl.Events().Altered()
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
	checkUnlinked(c.model.tables[id], t, unlinked, added, add)
	return true
}
