package harness

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"maps"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
)

// The checks run ALTER TABLE, as the other statements, on the state before
// its entry. A statement changes the shape of its table (altershape.go), and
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
// A transaction that ran across RENAME TO or RENAME COLUMN commits with the
// names of its snapshot: the server builds its writes again with the
// definitions of the commit, which keep the IDs. So when the statements of a
// committed transaction do not run on the state before its entry, the checks
// run them again with the names that each rename after the start of the
// transaction changed (renameCandidates), and take the first that runs as
// the entry says. The serial run sends those statements (serialValues).

// alteredTable is a table that the ALTER TABLE statements of a batch change:
// its definition before the batch, and the shape that the statements give
// it so far.
type alteredTable struct {
	before *catalog.Table
	shape  *tableShape
}

// alterTable runs the ALTER TABLE statement s.
func (b *batchRun) alterTable(s *syntax.AlterTable) error {
	name := s.Name.Name.Name
	t, err := b.table(name)
	if err != nil {
		return err
	}
	if _, ok := b.created[name]; ok {
		if s.Action == syntax.AlterAddLink {
			b.createdAlters[name] = append(b.createdAlters[name], s)
			return nil
		}
		return notRunForm("ALTER TABLE of a table that the batch creates")
	}
	a := b.altered[t.ID]
	if a == nil {
		shape, err := shapeOf(t)
		if err != nil {
			return err
		}
		a = &alteredTable{before: t, shape: shape}
		b.altered[t.ID] = a
	}
	next := a.shape.clone()
	if err := next.alter(s, alterOrigin, b.resolveType, b.table); err != nil {
		return err
	}
	a.shape = next
	if s.Action == syntax.AlterRenameTable {
		to := s.NewName.Name
		if _, err := b.table(to); err == nil {
			return fmt.Errorf("a table has the name %s", to)
		}
		b.names[name], b.names[to] = nil, t
		delete(b.renamed, name)
		b.renamed[to] = t.ID
		b.keyDeletes[string(catalog.NameKey(catalog.PublicID, name))] = true
		delete(b.keyDeletes, string(catalog.NameKey(catalog.PublicID, to)))
	}
	return nil
}

// alterOrigin returns the text of the value that the rows from before the
// column d of the type typ, which ADD COLUMN adds, hold: its DEFAULT, or
// NULL without one. A DEFAULT of NOW() gives originNow. A column that does
// not allow NULL needs a DEFAULT.
func alterOrigin(d *syntax.ColumnDef, typ types.Type) (string, error) {
	switch {
	case d.Generated != nil || d.AutoIncrement:
		return "", notRunForm("ADD COLUMN of a generated or AUTO_INCREMENT column")
	case d.Default == nil && !typ.Nullable():
		return "", fmt.Errorf("the column %s does not allow NULL, and has no DEFAULT", d.Name.Name)
	case d.Default == nil:
		return rowText([]Value{NullValue()}), nil
	case strings.EqualFold(strings.TrimSpace(d.DefaultText), "NOW()"):
		return originNow, nil
	}
	ev := evaluator{ids: anyVolatile{}}
	o, err := ev.eval(d.Default, typ)
	if err != nil {
		return "", err
	}
	if !o.ok {
		return "", fmt.Errorf("the DEFAULT of the column %s fails with %s", d.Name.Name, o.fails)
	}
	v, err := storeValue(o.v, typ)
	if err != nil {
		return "", err
	}
	return rowText([]Value{v}), nil
}

// checkAlters checks the definitions that the entry at lsn with the changes
// ch writes for the tables that the ALTER TABLE statements of the batch b
// change, against their shapes, and adds the deletes of the ranges of the
// keys that the changes take away to the ranges of b. A column that ADD
// COLUMN added with the DEFAULT NOW() holds a time not after the leader time
// of the entry in the rows from before it, which the serial run gives the
// column (nowOrigins). add adds a violation about the entry.
func (c *txChecker) checkAlters(lsn logentry.LSN, b *batchRun, ch *entryChanges, add func(invariant, format string, args ...any)) {
	for _, id := range slices.Sorted(maps.Keys(b.altered)) {
		a := b.altered[id]
		def := ch.tables[id]
		if def == nil {
			add("TX-2", "does not write the definition of the table %d of its ALTER TABLE statements", id)
			continue
		}
		got, err := shapeOf(def)
		if err != nil {
			add("TX-2", "writes the definition of the table %d, whose columns do not decode: %v", id, err)
			continue
		}
		want := a.shape.clone()
		want.unlink(b.unlinked(id, ch))
		want.link(b.addedLinks(id, ch))
		for k := range want.columns {
			w := &want.columns[k]
			if w.origin != originNow {
				continue
			}
			pos := slices.IndexFunc(got.columns, func(g shapeColumn) bool { return g.id == w.id })
			if pos < 0 {
				continue
			}
			v, err := originValue(def.Columns[pos])
			if err != nil || v.Timestamp == nil {
				add("TX-3", "gives the column %s, which ADD COLUMN added with the DEFAULT NOW(), the value %s in the rows from before it, which is no time", w.name, got.columns[pos].origin)
				continue
			}
			at, err := parseTimestamp(*v.Timestamp)
			if err != nil || at.After(c.leaderTime[lsn].Truncate(time.Microsecond).Add(time.Microsecond)) {
				add("TX-7", "gives the column %s, which ADD COLUMN added with the DEFAULT NOW(), the time %s in the rows from before it, after the leader time %s of the entry", w.name, *v.Timestamp, c.leaderTime[lsn])
			}
			w.origin = got.columns[pos].origin
			c.nowOrigins[lsn] = append(c.nowOrigins[lsn], v)
		}
		if d := diffShapes(want, got); d != "" {
			add("TX-2", "writes a definition of the table %d that its ALTER TABLE statements do not give: %s", id, d)
			continue
		}
		spans, err := catalog.DroppedSpans(a.before, def)
		if err != nil {
			add("TX-2", "writes a definition of the table %d whose dropped keys have no ranges: %v", id, err)
			continue
		}
		for _, s := range spans {
			b.ranges = append(b.ranges, logentry.TableDeleteRange{Lower: s.Start, Upper: s.End})
		}
	}
}

// unlinked returns the links to the table id that the ALTER TABLE
// statements of b take away: each link of a table that they change, which
// the definition of that table in the entry with the changes ch no longer
// has, because a statement dropped the link.
func (b *batchRun) unlinked(id catalog.ObjectID, ch *entryChanges) []catalog.IncomingTableLink {
	var out []catalog.IncomingTableLink
	for _, aid := range slices.Sorted(maps.Keys(b.altered)) {
		after := ch.tables[aid]
		for _, l := range b.altered[aid].before.Links {
			if l.TargetTable != id {
				continue
			}
			if after != nil {
				if _, ok := after.LinkByID(l.ID); ok {
					continue
				}
			}
			out = append(out, catalog.IncomingTableLink{Table: aid, Link: l.ID})
		}
	}
	return out
}

// addedLinks returns the links to the table id that the ALTER TABLE ADD LINK
// or CREATE TABLE statements of b added.
func (b *batchRun) addedLinks(id catalog.ObjectID, ch *entryChanges) []catalog.IncomingTableLink {
	var out []catalog.IncomingTableLink
	for _, aid := range slices.Sorted(maps.Keys(b.altered)) {
		after := ch.tables[aid]
		if after == nil {
			continue
		}
		before := b.altered[aid].before
		for _, l := range after.Links {
			if l.TargetTable != id {
				continue
			}
			if _, existed := before.LinkByID(l.ID); existed {
				continue
			}
			out = append(out, catalog.IncomingTableLink{Table: aid, Link: l.ID})
		}
	}
	for _, name := range slices.Sorted(maps.Keys(b.created)) {
		cid, ok := ch.names[name]
		if !ok {
			continue
		}
		after := ch.tables[cid]
		if after == nil {
			continue
		}
		for _, l := range after.Links {
			if l.TargetTable == id {
				out = append(out, catalog.IncomingTableLink{Table: cid, Link: l.ID})
			}
		}
	}
	return out
}

// checkUnlinked checks the definition after of a table that the entry writes
// because the statements of its batch took the links unlinked to the table
// away or added links to it. add adds a violation about the entry.
func checkUnlinked(before, after *catalog.Table, unlinked, added []catalog.IncomingTableLink, add func(invariant, format string, args ...any)) {
	verb := "take away"
	if len(added) > 0 {
		verb = "change"
	}
	if before == nil {
		add("TX-2", "writes the definition of the table %d, whose links the statements of the batch %s, and which the state before the entry does not have", after.ID, verb)
		return
	}
	want, err := shapeOf(before)
	if err != nil {
		add("TX-2", "writes the definition of the table %d, whose columns before the entry do not decode: %v", after.ID, err)
		return
	}
	got, err := shapeOf(after)
	if err != nil {
		add("TX-2", "writes the definition of the table %d, whose columns do not decode: %v", after.ID, err)
		return
	}
	want.unlink(unlinked)
	want.link(added)
	if d := diffShapes(want, got); d != "" {
		add("TX-2", "writes a definition of the table %d, whose links the statements of the batch %s, that they do not give: %s", after.ID, verb, d)
	}
}

// projectRows returns the rows of the definition before, as the definition
// after gives them, which keeps the IDs of the columns of before: a column of
// after that before has holds the value of the column of the same ID, with
// the fields of each Struct moved by their IDs (projectValue), and a column
// that before does not have holds the value of the rows from before it.
func projectRows(before, after *catalog.Table, rows map[string]storedRow) (map[string]storedRow, error) {
	from := map[catalog.ColumnID]int{}
	for i, c := range before.Columns {
		from[c.ID] = i
	}
	added := map[int]Value{}
	for i, c := range after.Columns {
		if _, ok := from[c.ID]; ok {
			continue
		}
		v := NullValue()
		if c.HasOriginDefault {
			var err error
			if v, err = originValue(c); err != nil {
				return nil, fmt.Errorf("the column %s of the table %d: %w", c.Name, after.ID, err)
			}
		}
		added[i] = v
	}
	out := make(map[string]storedRow, len(rows))
	for key, r := range rows {
		values := make([]Value, len(after.Columns))
		for i, c := range after.Columns {
			j, ok := from[c.ID]
			if !ok {
				values[i] = added[i]
				continue
			}
			values[i] = projectValue(r.values[j], before.Columns[j].Type, c.Type)
		}
		r.values = values
		out[key] = r
	}
	return out, nil
}

// projectKeyed returns the rows rows of the definition before, as the
// definition after gives them, as projectRows does.
func projectKeyed(before, after *catalog.Table, rows []keyedRow) ([]keyedRow, error) {
	in := make(map[string]storedRow, len(rows))
	for i, r := range rows {
		in[fmt.Sprint(i)] = storedRow{key: r.key, values: r.row}
	}
	projected, err := projectRows(before, after, in)
	if err != nil {
		return nil, err
	}
	out := make([]keyedRow, len(rows))
	for i := range rows {
		r := projected[fmt.Sprint(i)]
		out[i] = keyedRow{key: r.key, row: r.values}
	}
	return out, nil
}

// projectValue returns the value v of the type from as a value of the type
// to: a Struct holds the value of each field of to whose ID from has, and
// NULL in the others. A field of from that to does not have is dropped.
func projectValue(v Value, from, to types.Type) Value {
	if v.isNull() {
		return v
	}
	//exhaustive:ignore
	switch to.Kind() {
	case types.Struct:
		if v.Struct == nil || from.Kind() != types.Struct {
			return v
		}
		old := from.Fields()
		var fields []Value
		for _, f := range to.Fields() {
			k := slices.IndexFunc(old, func(o types.Field) bool { return o.ID == f.ID })
			if k < 0 || k >= len(*v.Struct) {
				fields = append(fields, NullValue())
				continue
			}
			fields = append(fields, projectValue((*v.Struct)[k], old[k].Type, f.Type))
		}
		return StructValue(fields...)
	case types.Array:
		if v.Array == nil || from.Kind() != types.Array {
			return v
		}
		var elems []Value
		for _, e := range *v.Array {
			elems = append(elems, projectValue(e, from.Elem(), to.Elem()))
		}
		return ArrayValue(elems...)
	case types.Map:
		if v.Map == nil || from.Kind() != types.Map {
			return v
		}
		var entries []MapEntry
		for _, e := range *v.Map {
			entries = append(entries, MapEntry{Key: e.Key, Value: projectValue(e.Value, from.Value(), to.Value())})
		}
		return MapValue(entries...)
	}
	return v
}

// rename is a change of a name of a table or of a column that a committed
// entry made.
type rename struct {
	lsn      logentry.LSN
	from, to string
}

// renamesOf returns the renames that the entry with the changes ch makes on
// the state of m: of the tables whose names it moves, and of the columns
// whose names the definitions that it writes change.
func (m *txModel) renamesOf(lsn logentry.LSN, ch *entryChanges) []rename {
	var out []rename
	for _, key := range ch.deletes {
		ns, name, err := catalog.DecodeNameKey(key)
		if err != nil || ns != catalog.PublicID {
			continue
		}
		id, ok := m.names[name]
		if !ok {
			continue
		}
		for to, toID := range ch.names {
			if toID == id && to != name {
				out = append(out, rename{lsn: lsn, from: name, to: to})
			}
		}
	}
	for id, def := range ch.tables {
		old := m.tables[id]
		if old == nil {
			continue
		}
		for _, c := range def.Columns {
			if i, ok := old.ColumnIndex(c.ID); ok && old.Columns[i].Name != c.Name {
				out = append(out, rename{lsn: lsn, from: old.Columns[i].Name, to: c.Name})
			}
		}
	}
	slices.SortFunc(out, func(a, b rename) int { return strings.Compare(a.from, b.from) })
	return out
}

// lowerOf returns the LSN of the latest commit so far of an operation that
// succeeded before operation i started: the state of the snapshot of
// operation i is not before it.
func (c *txChecker) lowerOf(i int) logentry.LSN {
	var lower logentry.LSN
	for d, op := range c.ops {
		if d == i || op.Outcome != OK || op.Ended < 0 || op.Ended > c.ops[i].Invoked || len(c.committed[d]) != 1 {
			continue
		}
		lower = max(lower, c.committed[d][0])
	}
	return lower
}

// renameCandidates returns the maps of the names that operation i, whose
// entry is at lsn, can have used to the names of the state before the
// entry: for each rename after the start of the operation, the names before
// it, through it and the renames after it, from the latest rename to the
// earliest.
func (c *txChecker) renameCandidates(i int, lsn logentry.LSN) []map[string]string {
	lower := c.lowerOf(i)
	var events []rename
	for _, r := range c.model.renames {
		if r.lsn > lower && r.lsn < lsn {
			events = append(events, r)
		}
	}
	var out []map[string]string
	for k := len(events) - 1; k >= 0; k-- {
		cur := map[string]string{}
		for _, e := range events[k:] {
			matched := false
			for orig, now := range cur {
				if now == e.from {
					cur[orig], matched = e.to, true
				}
			}
			if _, ok := cur[e.from]; !ok && !matched {
				cur[e.from] = e.to
			}
		}
		maps.DeleteFunc(cur, func(orig, now string) bool { return orig == now })
		if len(cur) > 0 && !slices.ContainsFunc(out, func(m map[string]string) bool { return maps.Equal(m, cur) }) {
			out = append(out, cur)
		}
	}
	return out
}

// renameSteps returns the statements steps with the names of names put in
// place of the whole words of their keys.
func renameSteps(steps []Step, names map[string]string) []Step {
	keys := slices.Sorted(maps.Keys(names))
	for k := range keys {
		keys[k] = regexp.QuoteMeta(keys[k])
	}
	re := regexp.MustCompile(`\b(` + strings.Join(keys, "|") + `)\b`)
	out := slices.Clone(steps)
	for j := range out {
		out[j].SQL = re.ReplaceAllStringFunc(out[j].SQL, func(w string) string { return names[w] })
	}
	return out
}

// The Streams and the Queues of the changes (alterload.go) have names that
// begin with altEventsPrefix. Their events have the columns of their
// definitions, which ALTER STREAM and ALTER QUEUE change while the workers
// emit and read, so the checks of the Streams leave the parts of these
// objects that depend on a definition to the checks here:
//
//   - The model of the events (eventModel) keeps each definition of each
//     such object that a committed entry writes, with its LSN, and the
//     names of the objects. A batch of ALTER STREAM or ALTER QUEUE
//     statements changes the shape of the events (altershape.go) and the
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
const altEventsPrefix = "alt_ev_"

// isAlterEventsName reports whether name is the name of a Stream or a Queue
// of the changes.
func isAlterEventsName(name string) bool { return strings.HasPrefix(name, altEventsPrefix) }

// eventDef is a definition of a Stream or of a Queue: one of the two is set.
type eventDef struct {
	stream *catalog.Stream
	queue  *catalog.Queue
}

// id returns the object ID of d.
func (d eventDef) id() catalog.ObjectID {
	if d.stream != nil {
		return d.stream.ID
	}
	return d.queue.ID
}

// kind returns KindStream or KindQueue.
func (d eventDef) kind() catalog.ObjectKind {
	if d.stream != nil {
		return catalog.KindStream
	}
	return catalog.KindQueue
}

// schema returns the definition of the events of d.
func (d eventDef) schema() catalog.EventSchema {
	if d.stream != nil {
		return d.stream.Schema
	}
	return d.queue.Schema
}

// clone returns a copy of d that a change can edit.
func (d eventDef) clone() eventDef {
	if d.stream != nil {
		return eventDef{stream: d.stream.Clone()}
	}
	return eventDef{queue: d.queue.Clone()}
}

// settings returns the text of the settings of d: its definition without
// its events and its Consumers.
func (d eventDef) settings() string {
	if d.stream != nil {
		s := *d.stream
		s.Schema, s.Consumers = catalog.EventSchema{}, nil
		return fmt.Sprintf("%+v", s)
	}
	q := *d.queue
	q.Schema = catalog.EventSchema{}
	return fmt.Sprintf("%+v", q)
}

// limits returns the max_size and the max_size_per_tenant of d in bytes, or
// 0 for no limit.
func (d eventDef) limits() (size, perTenant uint64) {
	if d.stream != nil {
		return d.stream.MaxSizeBytes, d.stream.MaxSizePerTenantBytes
	}
	return d.queue.MaxSizeBytes, d.queue.MaxSizePerTenantBytes
}

// dropsOldest reports whether d deletes its oldest visible events to make
// room for an event.
func (d eventDef) dropsOldest() bool {
	return d.stream != nil && d.stream.OnFull == catalog.OnFullDropOldest
}

// eventVersion is a definition of an object of the changes from the entry
// at lsn on, with the table of its events (eventTable).
type eventVersion struct {
	lsn   logentry.LSN
	def   eventDef
	table *catalog.Table
}

// eventName is a name of an object of the changes from the entry at from
// up to the entry at to, or 0 while the object has it.
type eventName struct {
	name     string
	id       catalog.ObjectID
	from, to logentry.LSN
}

// eventValues are the columns of the definition of an event at its commit,
// and the values that the event has in them.
type eventValues struct {
	cols   []catalog.Column
	values []Value
}

// eventModel holds the definitions of the Streams and the Queues of the
// changes that the committed entries wrote so far, their names, and the
// values of their events.
type eventModel struct {
	versions map[catalog.ObjectID][]eventVersion
	names    map[string]catalog.ObjectID
	named    []eventName
	values   map[[16]byte]eventValues
	// byObject holds the committed events of each object, in the commit
	// order.
	byObject map[catalog.ObjectID][]*committedEvent
}

func newEventModel() *eventModel {
	return &eventModel{versions: map[catalog.ObjectID][]eventVersion{}, names: map[string]catalog.ObjectID{}, values: map[[16]byte]eventValues{}, byObject: map[catalog.ObjectID][]*committedEvent{}}
}

// owns reports whether id is an object of the changes.
func (m *eventModel) owns(id catalog.ObjectID) bool { return len(m.versions[id]) > 0 }

// current returns the last definition of the object id.
func (m *eventModel) current(id catalog.ObjectID) (eventVersion, bool) {
	vs := m.versions[id]
	if len(vs) == 0 {
		return eventVersion{}, false
	}
	return vs[len(vs)-1], true
}

// within returns the definitions of the object id that hold at some LSN
// from lower to upper.
func (m *eventModel) within(id catalog.ObjectID, lower, upper logentry.LSN) []eventVersion {
	var out []eventVersion
	vs := m.versions[id]
	for k, v := range vs {
		if v.lsn > upper {
			break
		}
		if k+1 < len(vs) && vs[k+1].lsn <= lower {
			continue
		}
		out = append(out, v)
	}
	return out
}

// idsOf returns the objects that had the name from lower to upper.
func (m *eventModel) idsOf(name string, lower, upper logentry.LSN) []catalog.ObjectID {
	var out []catalog.ObjectID
	for _, n := range m.named {
		if n.name == name && n.from <= upper && (n.to == 0 || n.to > lower) && !slices.Contains(out, n.id) {
			out = append(out, n.id)
		}
	}
	return out
}

// apply applies the changes ch of the committed entry at lsn to the
// definitions and the names of the objects of the changes.
func (m *eventModel) apply(lsn logentry.LSN, ch *entryChanges) error {
	for _, key := range ch.deletes {
		if !bytes.HasPrefix(key, keys.Name.Tag()) {
			continue
		}
		ns, name, err := catalog.DecodeNameKey(key)
		if err != nil {
			return err
		}
		if _, ok := m.names[name]; !ok || ns != catalog.PublicID {
			continue
		}
		delete(m.names, name)
		for k := range m.named {
			if m.named[k].name == name && m.named[k].to == 0 {
				m.named[k].to = lsn
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(ch.streamNames)) {
		if !isAlterEventsName(name) {
			continue
		}
		id := ch.streamNames[name]
		m.names[name] = id
		m.named = append(m.named, eventName{name: name, id: id, from: lsn})
		if !m.owns(id) {
			m.versions[id] = []eventVersion{}
		}
	}
	defs := map[catalog.ObjectID]eventDef{}
	for id, s := range ch.streams {
		defs[id] = eventDef{stream: s}
	}
	for id, q := range ch.queues {
		defs[id] = eventDef{queue: q}
	}
	for _, id := range slices.Sorted(maps.Keys(defs)) {
		if _, ours := m.versions[id]; ours {
			d := defs[id]
			m.versions[id] = append(m.versions[id], eventVersion{lsn: lsn, def: d, table: eventTable(id, d.schema())})
		}
	}
	return nil
}

// eventBatch holds what the statements of a batch do to the objects of the
// changes: the statements that create them, by their names, the changes of
// their definitions, by their IDs, and the names that RENAME TO moves, with
// 0 for a name that the batch takes away.
type eventBatch struct {
	created map[string]syntax.Statement
	altered map[catalog.ObjectID]*alteredEvents
	names   map[string]catalog.ObjectID
}

func newEventBatch() *eventBatch {
	return &eventBatch{created: map[string]syntax.Statement{}, altered: map[catalog.ObjectID]*alteredEvents{}, names: map[string]catalog.ObjectID{}}
}

// alteredEvents is an object of the changes whose definition the ALTER
// STREAM or ALTER QUEUE statements of a batch change: its definition before
// the batch, its name after the statements so far, the shape of its events,
// and its settings after them. added holds the columns that ADD COLUMN of
// the batch added, with the values of the events from before them, which
// ADD CHECK of the batch checks.
type alteredEvents struct {
	before   eventDef
	from, to string
	shape    *tableShape
	settings eventDef
	added    []catalog.Column
	origins  []Value
}

// eventObject returns the ID of the object of the changes of the name on
// the state of the batch b, and its definition before the batch.
func (b *batchRun) eventObject(name string) (catalog.ObjectID, eventDef, bool) {
	id, ok := b.events.names[name]
	if !ok {
		id, ok = b.m.events.names[name]
	}
	if !ok || id == 0 {
		return 0, eventDef{}, false
	}
	if a := b.events.altered[id]; a != nil {
		return id, a.before, true
	}
	v, ok := b.m.events.current(id)
	return id, v.def, ok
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
	b.events.created[name] = s
	delete(b.keyDeletes, string(catalog.NameKey(catalog.PublicID, name)))
	return nil
}

// alterEvents runs the ALTER STREAM or the ALTER QUEUE s, of the kind kind.
func (b *batchRun) alterEvents(kind catalog.ObjectKind, s *syntax.AlterEvents) error {
	name := s.Name.Name.Name
	if _, created := b.events.created[name]; created {
		return notRunForm("ALTER of a Stream or a Queue that the batch creates")
	}
	id, def, ok := b.eventObject(name)
	if !ok || def.kind() != kind {
		return fmt.Errorf("%w %s of the kind %s", errNoTable, name, kind)
	}
	a := b.events.altered[id]
	if a == nil {
		shape, err := shapeOf(eventTable(id, def.schema()))
		if err != nil {
			return err
		}
		a = &alteredEvents{before: def, from: name, to: name, shape: shape, settings: def.clone()}
		b.events.altered[id] = a
	}
	if s.Alter == nil {
		return applyEventSettings(a.settings, s.Settings)
	}
	//exhaustive:ignore
	switch s.Alter.Action {
	case syntax.AlterRenameTable:
		to := s.Alter.NewName.Name
		if _, _, taken := b.eventObject(to); taken {
			return fmt.Errorf("an object of the changes has the name %s", to)
		}
		b.events.names[name], b.events.names[to], a.to = 0, id, to
		b.keyDeletes[string(catalog.NameKey(catalog.PublicID, name))] = true
		delete(b.keyDeletes, string(catalog.NameKey(catalog.PublicID, to)))
		return nil
	case syntax.AlterAddConstraint:
		return a.addCheck(s.Alter.Constraint, name)
	}
	next := a.shape.clone()
	if err := next.alter(s.Alter, alterOrigin, b.resolveType, b.table); err != nil {
		return err
	}
	if s.Alter.Action == syntax.AlterAddColumn {
		d := s.Alter.ColumnDef
		typ, err := typeOfWith(d.Type, b.resolveType)
		if err != nil {
			return err
		}
		v := NullValue()
		if d.Default != nil && !strings.EqualFold(strings.TrimSpace(d.DefaultText), "NOW()") {
			ev := evaluator{ids: anyVolatile{}}
			o, err := ev.eval(d.Default, typ)
			if err != nil {
				return fmt.Errorf("the DEFAULT of the column %s: %w", d.Name.Name, err)
			}
			if !o.ok {
				return fmt.Errorf("the DEFAULT of the column %s fails with %s", d.Name.Name, o.fails)
			}
			if v, err = storeValue(o.v, typ); err != nil {
				return err
			}
		}
		a.added = append(a.added, catalog.Column{ID: next.maxColumn, Name: d.Name.Name, Type: typ})
		a.origins = append(a.origins, v)
	}
	a.shape = next
	return nil
}

// addCheck applies ADD CONSTRAINT ck of the object name to the shape of its
// events. Its condition reads only columns that ADD COLUMN of the batch
// added, and holds for the values of the events from before them, or the
// statement fails with CHECK_VIOLATION.
func (a *alteredEvents) addCheck(ck *syntax.Constraint, name string) error {
	if ck.Kind != syntax.ConstraintCheck || ck.Name == nil {
		return notRunForm("ADD CONSTRAINT of another kind than a named CHECK")
	}
	t := &catalog.Table{Columns: a.added}
	ev := rowEvaluator(t, slices.Clone(a.origins))
	o, err := ev.eval(ck.Check, boolType)
	if err != nil {
		return fmt.Errorf("the condition of the CHECK constraint %s: %w", ck.Name.Name, err)
	}
	if !o.ok || o.v.Bool != nil && !*o.v.Bool {
		return &failError{fails: o.fails | failCheck, what: fmt.Sprintf("the CHECK constraint %s of %s on the values of the events from before its columns", ck.Name.Name, name)}
	}
	a.shape.checks = append(a.shape.checks, ck.Name.Name+": "+ck.CheckText)
	return nil
}

// applyEventSettings applies the settings of SET (...) to d. A setting that
// the load does not send fails with errNotRun.
func applyEventSettings(d eventDef, settings []*syntax.Setting) error {
	for _, st := range settings {
		lit, ok := st.Value.(*syntax.Literal)
		if !ok {
			return notRunForm("the setting %s of another value than a literal", st.Name.Name)
		}
		isNull := lit.Kind == syntax.LiteralNull
		size := func() (bool, uint64, error) {
			if isNull {
				return false, 0, nil
			}
			n, err := settingBytes(lit.Text)
			return true, n, err
		}
		var err error
		switch q, name := d.queue, st.Name.Name; {
		case name == "max_size" && q != nil:
			q.HasMaxSize, q.MaxSizeBytes, err = size()
		case name == "max_size" && q == nil:
			d.stream.HasMaxSize, d.stream.MaxSizeBytes, err = size()
		case name == "max_size_per_tenant" && q != nil:
			q.HasMaxSizePerTenant, q.MaxSizePerTenantBytes, err = size()
		case name == "max_size_per_tenant" && q == nil:
			d.stream.HasMaxSizePerTenant, d.stream.MaxSizePerTenantBytes, err = size()
		case name == "max_age" && q == nil && isNull:
			d.stream.HasMaxAge, d.stream.MaxAgeMicros = false, 0
		case name == "max_age" && q == nil:
			d.stream.HasMaxAge = true
			d.stream.MaxAgeMicros, err = settingMicros(lit.Text)
		case name == "on_full" && q == nil && lit.Text == "REJECT":
			d.stream.OnFull = catalog.OnFullReject
		case name == "on_full" && q == nil && lit.Text == "DROP_OLDEST":
			d.stream.OnFull = catalog.OnFullDropOldest
		case name == "max_inflight" && q != nil:
			q.MaxInflight, err = strconv.ParseUint(lit.Text, 10, 64)
		case name == "max_inflight_per_tenant" && q != nil:
			q.MaxInflightPerTenant, err = strconv.ParseUint(lit.Text, 10, 64)
		case name == "max_deliver" && q != nil:
			q.MaxDeliver, err = strconv.ParseUint(lit.Text, 10, 64)
		case name == "ack_wait" && q != nil:
			q.AckWaitMicros, err = settingMicros(lit.Text)
		default:
			return notRunForm("the setting %s = %s of a %s", name, lit.Text, d.kind())
		}
		if err != nil {
			return fmt.Errorf("the setting %s: %w", st.Name.Name, err)
		}
	}
	return nil
}

// settingBytes returns the bytes of a size of the load, such as '4 MiB'.
func settingBytes(text string) (uint64, error) {
	n, unit, ok := strings.Cut(text, " ")
	shift := map[string]uint{"B": 0, "KiB": 10, "MiB": 20, "GiB": 30}[unit]
	v, err := strconv.ParseUint(n, 10, 64)
	if !ok || err != nil || (shift == 0 && unit != "B") {
		return 0, fmt.Errorf("the size %q is not one of the load", text)
	}
	return v << shift, nil
}

// settingMicros returns the microseconds of a period of the load, such as
// '10 seconds' or '1 hour'.
func settingMicros(text string) (int64, error) {
	n, unit, ok := strings.Cut(text, " ")
	per := map[string]time.Duration{"second": time.Second, "seconds": time.Second, "hour": time.Hour, "hours": time.Hour}[unit]
	v, err := strconv.ParseInt(n, 10, 64)
	if !ok || err != nil || per == 0 {
		return 0, fmt.Errorf("the period %q is not one of the load", text)
	}
	return (time.Duration(v) * per).Microseconds(), nil
}

// eventDefIn returns the definition of the Stream or the Queue id that the
// entry with the changes ch writes.
func eventDefIn(ch *entryChanges, id catalog.ObjectID) (eventDef, bool) {
	if s := ch.streams[id]; s != nil {
		return eventDef{stream: s}, true
	}
	if q := ch.queues[id]; q != nil {
		return eventDef{queue: q}, true
	}
	return eventDef{}, false
}

// checkEventAlters checks the definitions of the objects of the changes that
// the entry at lsn with the changes ch writes against the CREATE and the
// ALTER statements of the objects in the batch b. add adds a violation
// about the entry.
func (c *txChecker) checkEventAlters(lsn logentry.LSN, b *batchRun, ch *entryChanges, add func(invariant, format string, args ...any)) {
	e := b.events
	explained := map[catalog.ObjectID]bool{}
	for _, name := range slices.Sorted(maps.Keys(e.created)) {
		id := ch.streamNames[name]
		explained[id] = true
		d, ok := eventDefIn(ch, id)
		if !ok {
			add("TX-2", "does not write the definition of the object %s of its statement", name)
			continue
		}
		if err := sameCreatedEvents(e.created[name], d); err != nil {
			add("TX-2", "creates the object %s with another definition than its statement: %v", name, err)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(e.altered)) {
		a := e.altered[id]
		explained[id] = true
		got, ok := eventDefIn(ch, id)
		if !ok {
			add("TX-2", "does not write the definition of the %s %s of its ALTER statements", a.before.kind(), a.from)
			continue
		}
		if got.kind() != a.before.kind() {
			add("TX-2", "writes the %s %s as a %s", a.before.kind(), a.from, got.kind())
			continue
		}
		gotShape, err := shapeOf(eventTable(id, got.schema()))
		if err != nil {
			add("TX-2", "writes the definition of the %s %s, whose columns do not decode: %v", got.kind(), a.from, err)
			continue
		}
		want := a.shape.clone()
		for k := range want.columns {
			w := &want.columns[k]
			if w.origin != originNow {
				continue
			}
			pos := slices.IndexFunc(gotShape.columns, func(g shapeColumn) bool { return g.id == w.id })
			if pos < 0 {
				continue
			}
			v, err := originValue(got.schema().Columns[pos])
			if err != nil || v.Timestamp == nil {
				add("TX-3", "gives the column %s of the %s %s, which ADD COLUMN added with the DEFAULT NOW(), the value %s in the events from before it, which is no time", w.name, got.kind(), a.from, gotShape.columns[pos].origin)
				continue
			}
			at, err := parseTimestamp(*v.Timestamp)
			if err != nil || at.After(c.leaderTime[lsn].Truncate(time.Microsecond).Add(time.Microsecond)) {
				add("TX-7", "gives the column %s of the %s %s, which ADD COLUMN added with the DEFAULT NOW(), the time %s in the events from before it, after the leader time %s of the entry", w.name, got.kind(), a.from, *v.Timestamp, c.leaderTime[lsn])
			}
			w.origin = gotShape.columns[pos].origin
			c.nowOrigins[lsn] = append(c.nowOrigins[lsn], v)
		}
		if d := diffShapes(want, gotShape); d != "" {
			add("TX-2", "writes a definition of the %s %s that its ALTER statements do not give: %s", got.kind(), a.from, d)
		}
		if w, g := a.settings.settings(), got.settings(); w != g {
			add("TX-2", "writes the settings %s of the %s %s, and its ALTER statements give %s", g, got.kind(), a.from, w)
		}
		if a.to != a.from && ch.streamNames[a.to] != id {
			add("TX-2", "does not give the %s %s the name %s of its RENAME TO", got.kind(), a.from, a.to)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(ch.streamNames)) {
		id := ch.streamNames[name]
		if !isAlterEventsName(name) {
			continue
		}
		if _, created := e.created[name]; !created && e.names[name] != id {
			add("TX-2", "gives the object %d the name %s, which no statement of the batch gives it", id, name)
		}
	}
	written := slices.Concat(slices.Collect(maps.Keys(ch.queues)), slices.Collect(maps.Keys(ch.streams)))
	slices.Sort(written)
	for _, id := range written {
		if _, isQueue := ch.queues[id]; (isQueue || c.model.events.owns(id)) && !explained[id] && !createdLoadQueue(b, ch, id) {
			add("TX-2", "writes the definition of the object %d, which no statement of the batch creates or changes", id)
		}
	}
}

// createdLoadQueue reports whether a CREATE QUEUE of a Queue of the load
// (streamSpecOf) of the batch b, whose entry has the changes ch, creates the
// object id: the checks of the Streams compare its definition (sameQueue).
func createdLoadQueue(b *batchRun, ch *entryChanges, id catalog.ObjectID) bool {
	for name := range b.createdQueues {
		if ch.streamNames[name] == id {
			return true
		}
	}
	return false
}

// sameCreatedEvents returns an error when d is not the definition that the
// CREATE STREAM or the CREATE QUEUE s of the load gives: the kind, the names
// of the columns in their order, TENANT KEY, and the settings that the
// statement writes.
func sameCreatedEvents(s syntax.Statement, d eventDef) error {
	var def *syntax.EventDef
	kind := catalog.KindStream
	switch s := s.(type) {
	case *syntax.CreateStream:
		def = &s.EventDef
	case *syntax.CreateQueue:
		def, kind = &s.EventDef, catalog.KindQueue
	}
	if d.kind() != kind {
		return fmt.Errorf("the definition is of a %s, and the statement creates a %s", d.kind(), kind)
	}
	var want, got []string
	for _, c := range def.Columns {
		want = append(want, c.Name.Name)
	}
	schema := d.schema()
	for _, c := range schema.Columns {
		got = append(got, c.Name)
	}
	if !slices.Equal(want, got) {
		return fmt.Errorf("the events have the columns %v, and the statement gives %v", got, want)
	}
	tenant := ""
	if pos, ok := eventTable(d.id(), schema).ColumnIndex(schema.TenantColumn); ok && schema.HasTenant() {
		tenant = schema.Columns[pos].Name
	}
	if def.TenantKey != nil && def.TenantKey.Name != tenant || def.TenantKey == nil && tenant != "" {
		return fmt.Errorf("the events have the TENANT KEY %q, and the statement gives another", tenant)
	}
	set := d.clone()
	if err := applyEventSettings(set, def.Settings); err != nil {
		return err
	}
	if w, g := set.settings(), d.settings(); w != g {
		return fmt.Errorf("the settings are %s, and the statement gives %s", g, w)
	}
	return nil
}

// versionAt returns the definition of the object id at lsn.
func (m *eventModel) versionAt(id catalog.ObjectID, lsn logentry.LSN) (eventVersion, bool) {
	vs := m.versions[id]
	k, _ := slices.BinarySearchFunc(vs, lsn+1, func(v eventVersion, at logentry.LSN) int { return cmp.Compare(v.lsn, at) })
	if k == 0 {
		return eventVersion{}, false
	}
	return vs[k-1], true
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
func (c *txChecker) alterEmits(i, j int, w wantEvent, s *syntax.Emit, params []Value) ([]wantEvent, error) {
	op := c.ops[i]
	at := logentry.LSN(math.MaxUint64 - 1)
	if lsns := c.committed[i]; len(lsns) > 0 {
		at = lsns[len(lsns)-1] - 1
	}
	ids := c.model.events.idsOf(w.stream, 0, at)
	v, ok := eventVersion{}, len(ids) > 0
	if ok {
		v, ok = c.model.events.versionAt(ids[len(ids)-1], at)
	}
	if !ok {
		w.payload = fmt.Sprintf("<an EMIT to %s, which no definition at LSN %d names>", w.stream, at)
		return []wantEvent{w}, nil
	}
	if s.OnRowErrorSkip {
		rows, err := c.emitRowOutcomes(v.table, s, params, op.Request.Tenant)
		if err != nil {
			return nil, fmt.Errorf("statement %d of operation %d: %w", j, op.ID, err)
		}
		var out []wantEvent
		for k, r := range rows {
			if r.failed {
				continue
			}
			e := w
			e.stream, e.typ, e.payload = eventStreamName(v.def.id()), "", eventValuesText(v.table.Columns, r.row)
			e.vis.row, e.vis.skips = k, true
			out = append(out, e)
		}
		return out, nil
	}
	rows, err := c.emitRows(v.table, s, params, op.Request.Tenant)
	if errors.Is(err, errNotRun) {
		return nil, fmt.Errorf("statement %d of operation %d: %w", j, op.ID, err)
	}
	if err != nil {
		w.stream, w.payload = eventStreamName(v.def.id()), fmt.Sprintf("<an EMIT that fails on the definition at LSN %d: %v>", v.lsn, err)
		return []wantEvent{w}, nil
	}
	out := make([]wantEvent, 0, len(rows))
	for _, row := range rows {
		e := w
		e.stream, e.typ, e.payload = eventStreamName(v.def.id()), "", eventValuesText(v.table.Columns, row)
		out = append(out, e)
	}
	return out, nil
}

// emitRows returns the values of the columns of t of each row of the EMIT s
// with the parameters params in a batch of the tenant ref tn: the values
// that the EMIT gives, the DEFAULT of each column that it leaves out, the
// tenant ID in the TENANT KEY column that it leaves out, NULL in the
// others, and the values of the generated columns. The CHECK constraints
// hold for each row. A row that fails returns a failError. The rows are the
// rows of its VALUES, the rows of its FROM, which reads no table, or one row
// for an EMIT without columns.
func (c *txChecker) emitRows(t *catalog.Table, s *syntax.Emit, params []Value, tn string) ([][]Value, error) {
	rows, err := c.emitRowOutcomes(t, s, params, tn)
	if err != nil {
		return nil, err
	}
	out := make([][]Value, 0, len(rows))
	for _, r := range rows {
		if r.failed {
			return nil, &failError{fails: r.fails, what: "a row of the EMIT"}
		}
		out = append(out, r.row)
	}
	return out, nil
}

// emitRow is a row of an EMIT, as emitRows gives it, or the reasons of the
// error of the row when failed, with the column whose NOT NULL the row
// breaks, or "".
type emitRow struct {
	row    []Value
	fails  failures
	failed bool
	column string
}

// emitRowOutcomes returns each row of the EMIT s with the parameters params
// in a batch of the tenant ref tn, as emitRows gives it, or the error of the
// row: of each row of its VALUES, of each element of the array of a
// standalone unnest of its FROM, whose input rows have positions, or of the
// one row of an EMIT without columns. An error of the rows of another FROM
// is the error of the statement.
func (c *txChecker) emitRowOutcomes(t *catalog.Table, s *syntax.Emit, params []Value, tn string) ([]emitRow, error) {
	rules, err := c.model.rulesOf(t)
	if err != nil {
		return nil, err
	}
	var out []emitRow
	var tuples [][]func(types.Type) (outcome, error)
	fromTuples := func(params []Value) ([][]func(types.Type) (outcome, error), error) {
		items := make([]*syntax.SelectItem, len(s.Values[0]))
		for k, e := range s.Values[0] {
			items[k] = &syntax.SelectItem{Expr: e}
		}
		ins := &syntax.Insert{Columns: s.Columns, Query: &syntax.Query{Selects: []*syntax.Select{{Items: items, From: s.From, Where: s.Where}}, OrderBy: s.OrderBy}}
		qr := newQueryRun(func(name string) (*catalog.Table, []keyedRow, error) {
			return nil, nil, notRunForm("an EMIT with FROM the table %s", name)
		}, evaluator{params: params, ids: anyVolatile{}})
		return insertTuples(t, ins, qr.ev)
	}
	switch _, indexed := rowInputs(s, params); {
	case s.Columns == nil && s.From == nil:
		tuples = [][]func(types.Type) (outcome, error){nil}
	case s.Columns == nil:
		return nil, notRunForm("an EMIT with FROM and without the names of its columns")
	case s.From != nil && len(s.Values) != 1:
		return nil, notRunForm("an EMIT with FROM and %d rows of VALUES", len(s.Values))
	case s.From != nil && indexed:
		p := s.From.First.(*syntax.TableFunc).Args[0].(*syntax.Param)
		k, _ := paramIndex(p.Name, len(params))
		for _, elem := range *params[k].Array {
			one := slices.Clone(params)
			one[k] = ArrayValue(elem)
			ts, err := fromTuples(one)
			if fe, ok := errors.AsType[*failError](err); ok {
				out = append(out, emitRow{fails: fe.fails, failed: true})
				continue
			}
			if err != nil {
				return nil, err
			}
			for _, tuple := range ts {
				r, err := c.emitRowOf(t, rules, s, tuple, tn)
				if err != nil {
					return nil, err
				}
				out = append(out, r)
			}
		}
		return out, nil
	case s.From != nil:
		if tuples, err = fromTuples(params); err != nil {
			return nil, err
		}
	default:
		for _, tuple := range s.Values {
			fs := make([]func(types.Type) (outcome, error), len(tuple))
			for k, e := range tuple {
				fs[k] = func(want types.Type) (outcome, error) {
					return (&evaluator{params: params, ids: anyVolatile{}}).eval(e, want)
				}
			}
			tuples = append(tuples, fs)
		}
	}
	for _, tuple := range tuples {
		r, err := c.emitRowOf(t, rules, s, tuple, tn)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, nil
}

// emitRowOf returns the row of the EMIT s into the object of the table t,
// whose rules are rules, with the values tuple, in a batch of the tenant
// ref tn, as emitRowOutcomes says.
func (c *txChecker) emitRowOf(t *catalog.Table, rules *tableRules, s *syntax.Emit, tuple []func(types.Type) (outcome, error), tn string) (emitRow, error) {
	row := make([]Value, len(t.Columns))
	given := make([]bool, len(t.Columns))
	for k := range row {
		row[k] = NullValue()
	}
	if pos, ok := t.ColumnIndex(t.TenantColumn); ok && t.HasTenant() && tn != "" {
		v, err := tenantValue(t.Columns[pos], tn)
		if err != nil {
			return emitRow{}, err
		}
		row[pos], given[pos] = v, true
	}
	var fails failures
	for k, e := range tuple {
		pos, found := t.ColumnIndexByName(s.Columns[k].Name)
		if !found {
			return emitRow{}, fmt.Errorf("%w %s", errNoColumn, s.Columns[k].Name)
		}
		if _, generated := rules.generated[pos]; generated {
			return emitRow{}, notRunForm("an EMIT of the generated column %s", s.Columns[k].Name)
		}
		o, err := e(t.Columns[pos].Type)
		if err != nil {
			return emitRow{}, err
		}
		fails |= o.fails
		row[pos], given[pos] = o.v, true
	}
	for _, pos := range slices.Sorted(maps.Keys(rules.defaults)) {
		if given[pos] {
			continue
		}
		o, err := (&evaluator{ids: anyVolatile{}}).eval(rules.defaults[pos], t.Columns[pos].Type)
		if err != nil {
			return emitRow{}, err
		}
		fails |= o.fails
		row[pos] = o.v
	}
	if fails != 0 {
		return emitRow{fails: fails, failed: true}, nil
	}
	for pos, col := range t.Columns {
		if _, generated := rules.generated[pos]; generated {
			continue
		}
		v, err := storeValue(row[pos], col.Type)
		if se, ok := errors.AsType[*storeError](err); ok {
			r := emitRow{fails: se.fail, failed: true}
			if se.fail == failNotNull {
				r.column = col.Name
			}
			return r, nil
		}
		if err != nil {
			return emitRow{}, err
		}
		row[pos] = v
	}
	f, failed, err := rules.complete(row)
	if err != nil {
		return emitRow{}, err
	}
	if failed {
		return emitRow{fails: f | failCheck, failed: true}, nil
	}
	return emitRow{row: row}, nil
}

// eventValuesText returns the text of the values of the columns cols, by
// their IDs, which the checks of the Streams compare as the payload.
func eventValuesText(cols []catalog.Column, values []Value) string {
	var b strings.Builder
	for k, col := range cols {
		fmt.Fprintf(&b, "%d=%s;", col.ID, rowText([]Value{values[k]}))
	}
	return b.String()
}

// alterEventContent returns w, the content of the event ce of the object of
// the changes that the committed entry at lsn appended, with the values of
// its columns as the definition of the object before the entry decodes
// them, in its payload. It keeps those values for the reads.
func (c *txChecker) alterEventContent(lsn logentry.LSN, ce *committedEvent, w wantEvent) wantEvent {
	id := catalog.ObjectID(ce.stream)
	w.stream, w.typ = eventStreamName(id), ""
	v, ok := c.model.events.versionAt(id, lsn-1)
	if !ok {
		w.payload = "<an event of an object with no definition>"
		return w
	}
	values, err := decodeEventValues(v.table.Columns, ce.event.Payload)
	if err != nil {
		w.payload = fmt.Sprintf("<columns that do not decode: %v>", err)
		return w
	}
	c.model.events.values[ce.event.EventID] = eventValues{cols: v.table.Columns, values: values}
	c.model.events.byObject[id] = append(c.model.events.byObject[id], ce)
	w.payload = eventValuesText(v.table.Columns, values)
	return w
}

// decodeEventValues returns the values of the columns cols of the event
// whose columns are the bytes data.
func decodeEventValues(cols []catalog.Column, data []byte) ([]Value, error) {
	typed := make([]types.Value, len(cols))
	if err := access.DecodeEventColumnsInto(cols, nil, data, typed); err != nil {
		return nil, err
	}
	out := make([]Value, len(cols))
	for k, col := range cols {
		var err error
		if out[k], err = valueOf(typed[k], col.Type); err != nil {
			return nil, fmt.Errorf("the column %s: %w", col.Name, err)
		}
	}
	return out, nil
}

// checkEventLimits checks EV-9 on the objects of the changes that the
// committed entry at lsn appended the events appended to: after the entry,
// the events of the object on the shard, and of the tenant of each event,
// have at most the limits of its definition. An append that deleted the
// oldest events of an object whose definition says DROP_OLDEST is a scene.
func (c *txChecker) checkEventLimits(lsn logentry.LSN, appended []*committedEvent) {
	sc := c.streams
	seen := map[heldScope]bool{}
	for _, ce := range appended {
		id := catalog.ObjectID(ce.stream)
		v, ok := c.model.events.versionAt(id, lsn-1)
		if !ok {
			continue
		}
		size, perTenant := v.def.limits()
		for _, s := range scopesOf(ce) {
			if seen[s] {
				continue
			}
			seen[s] = true
			n := sc.bytes[s]
			switch {
			case !s.tenant && size > 0 && n > size:
				c.add("EV-9", "after the committed entry at LSN %d, which appends the event %s, the %s %d holds %d bytes of events on the shard %q, more than its max_size of %d bytes", lsn, eventIDText(ce.event.EventID), v.def.kind(), id, n, s.shard, size)
			case s.tenant && s.hasTenant && perTenant > 0 && n > perTenant:
				c.add("EV-9", "after the committed entry at LSN %d, which appends the event %s, the %s %d holds %d bytes of events of the tenant %s, more than its max_size_per_tenant of %d bytes", lsn, eventIDText(ce.event.EventID), v.def.kind(), id, n, s.id, perTenant)
			}
		}
		if v.def.dropsOldest() && slices.ContainsFunc(c.model.events.byObject[id], func(o *committedEvent) bool { return o.removedAt == lsn && o.lsn < lsn }) {
			c.scenes[SceneEventsDropOldest]++
		}
	}
}

// checkAlterEventReads checks the reads of the objects of the changes that
// the server answered: FROM <stream> and scheduled_events(<stream|queue>).
func (c *txChecker) checkAlterEventReads() {
	done := c.done()
	for i, op := range c.ops {
		res := results(op)
		if op.Outcome != OK {
			continue
		}
		lower, upper, _ := c.window(i, done)
		for j, s := range c.statements[i] {
			name, scheduled, ok := streamRead(s)
			if !ok || !isAlterEventsName(name) || j >= len(res) {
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
func readColumnsOf(res StepResult) readColumns {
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
func (c *txChecker) checkAlterEventRead(i, j int, name string, scheduled bool, q *syntax.Query, res StepResult, lower, upper logentry.LSN) {
	op := c.ops[i]
	m := c.model.events
	ids := m.idsOf(name, lower, upper)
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
	read := make([]*committedEvent, len(res.Rows))
	order := make([]readEvent, len(res.Rows))
	seen := map[*committedEvent]bool{}
	for k, row := range res.Rows {
		ce, err := c.readEventOf(row[idPos])
		if err != nil {
			c.add("TX-2", "statement %d of operation %d reads the event %v of %s: %v", j, op.ID, row[idPos], name, err)
			return
		}
		if catalog.ObjectID(ce.stream) != id {
			c.add("TX-2", "statement %d of operation %d reads %s, and returns the event %s of the object %d", j, op.ID, name, eventIDText(ce.event.EventID), ce.stream)
			return
		}
		if seen[ce] {
			c.add("EV-1", "statement %d of operation %d reads %s, and returns the event %s twice", j, op.ID, name, eventIDText(ce.event.EventID))
		}
		read[k], seen[ce] = ce, true
		order[k] = readEvent{seq: ce.event.Seq, visible: ce.event.VisibleAt}
		c.checkReadEvent(i, j, row, rc, ce, scheduled, lower, upper)
	}
	c.checkReadOrder(i, j, name, order)
	// A definition that the read can have used gives each event the values
	// that it returned.
	var why string
	matched := false
	versions := m.within(id, lower, upper)
	all := selectsAll(q)
	for k := len(versions) - 1; k >= 0 && !matched; k-- {
		d := c.readValuesDiff(versions[k].table, rc, res.Rows, read, all)
		if matched = d == ""; !matched && why == "" {
			why = d
		}
		if matched {
			c.countReadScenes(op, versions[k].table, rc, all, read, scheduled)
		}
	}
	if !matched {
		c.add("EV-1", "statement %d of operation %d reads the events of %s with values that no definition of it from LSN %d to LSN %d gives: %s", j, op.ID, name, lower, upper, why)
	}
	seq, bySeq := seqEqualRead(q, op.Request.Steps[j])
	bySeq = bySeq && !scheduled
	if bySeq {
		for _, ce := range read {
			if ce.event.Seq != seq {
				c.add("TX-3", "statement %d of operation %d reads the event of the sequence number %d of %s, and returns the event %s of the sequence number %d", j, op.ID, seq, name, eventIDText(ce.event.EventID), ce.event.Seq)
			}
		}
	}
	if !bySeq && !wholeRead(q, op.Request.Steps[j]) {
		return
	}
	for _, ce := range m.byObject[id] {
		if bySeq && ce.event.Seq != seq {
			continue
		}
		held := ce.heldThrough(lower, upper)
		if scheduled {
			held = ce.scheduledThrough(lower, upper)
		}
		if tn := op.Request.Tenant; held && !seen[ce] && (tn == "" || ce.event.HasTenant && ce.event.Tenant == tn) {
			c.add("TX-2", "statement %d of operation %d reads %s, and does not return its event %s of the committed entry at LSN %d, which it held from LSN %d to LSN %d", j, op.ID, name, eventIDText(ce.event.EventID), ce.lsn, lower, upper)
		}
	}
}

// seqEqualRead returns the sequence number of the statement q of the step
// when it reads the events of one sequence number on one page: its WHERE is
// _seq = <integer>, and it has no LIMIT, no parameter, and no page size.
// ok is false for another statement.
func seqEqualRead(q *syntax.Query, step Step) (seq uint64, ok bool) {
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
func (c *txChecker) readEventOf(v Value) (*committedEvent, error) {
	if v.UUID == nil {
		return nil, errors.New("the _event_id is not a UUID")
	}
	id, err := uuidvalue.Parse(*v.UUID)
	if err != nil {
		return nil, err
	}
	ce := c.streams.byID[id]
	if ce == nil {
		return nil, errors.New("no committed entry appends it")
	}
	return ce, nil
}

// checkReadEvent checks the system columns of the row of the event ce that
// statement j of operation i returned, and that the event is one that the
// read can see: of the tenant of the operation, and visible, or scheduled
// when scheduled says so, at some LSN from lower to upper.
func (c *txChecker) checkReadEvent(i, j int, row []Value, rc readColumns, ce *committedEvent, scheduled bool, lower, upper logentry.LSN) {
	op := c.ops[i]
	tag := eventIDText(ce.event.EventID)
	if k, ok := rc.system["_seq"]; ok && (row[k].Uint64 == nil || *row[k].Uint64 != ce.event.Seq) {
		c.add("EV-1", "statement %d of operation %d reads the event %s with the _seq %s, and its entry gives it %d", j, op.ID, tag, rowText([]Value{row[k]}), ce.event.Seq)
	}
	for col, want := range map[string]int64{"_emitted_at": ce.event.EmittedAt, "_visible_at": ce.event.VisibleAt} {
		k, ok := rc.system[col]
		if !ok {
			continue
		}
		var got time.Time
		var err error
		if row[k].Timestamp != nil {
			got, err = parseTimestamp(*row[k].Timestamp)
		}
		if row[k].Timestamp == nil || err != nil || got.UnixMicro() != want {
			c.add("EV-1", "statement %d of operation %d reads the event %s with the %s %s, and its entry gives it %d", j, op.ID, tag, col, rowText([]Value{row[k]}), want)
		}
	}
	if tn := op.Request.Tenant; tn != "" && (!ce.event.HasTenant || ce.event.Tenant != tn) {
		c.add("TN-1", "statement %d of operation %d with the tenant %s reads the event %s %s", j, op.ID, tn, tag, describeTenant(ce.event.HasTenant, ce.event.Tenant))
	}
	switch {
	case scheduled && !ce.scheduledIn(lower, upper):
		c.add("EV-5", "statement %d of operation %d reads the scheduled event %s, which the scheduled index did not hold from LSN %d to LSN %d", j, op.ID, tag, lower, upper)
	case !scheduled && !ce.heldIn(lower, upper):
		c.add("EV-5", "statement %d of operation %d reads the event %s, which was not visible from LSN %d to LSN %d", j, op.ID, tag, lower, upper)
	}
}

// readValuesDiff returns how the values of the columns of the definition
// t that the rows of a read with the columns rc returned differ from the
// values that t gives the events read, or "". The columns of the result are
// in the order of t, and a read of all the columns, which all says, has
// each column of t.
func (c *txChecker) readValuesDiff(t *catalog.Table, rc readColumns, rows [][]Value, read []*committedEvent, all bool) string {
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
		ev, ok := c.model.events.values[read[k].event.EventID]
		if !ok {
			return fmt.Sprintf("the event %s has no values of its commit", eventIDText(read[k].event.EventID))
		}
		for n, col := range cols {
			want, err := projectEventValue(ev, col)
			if err != nil {
				return err.Error()
			}
			if got := row[rc.pos[n]]; rowText([]Value{got}) != rowText([]Value{want}) {
				return fmt.Sprintf("the event %s has %s in the column %s, and the definition gives %s", eventIDText(read[k].event.EventID), rowText([]Value{got}), col.Name, rowText([]Value{want}))
			}
		}
	}
	return ""
}

// projectEventValue returns the value that the column col gives the event
// whose columns at its commit had the values ev: the value of the column of
// the same ID through the changes of its type, or the value that ADD COLUMN
// gave the events from before the column.
func projectEventValue(ev eventValues, col catalog.Column) (Value, error) {
	k := slices.IndexFunc(ev.cols, func(c catalog.Column) bool { return c.ID == col.ID })
	if k >= 0 {
		return projectValue(ev.values[k], ev.cols[k].Type, col.Type), nil
	}
	if !col.HasOriginDefault {
		return NullValue(), nil
	}
	return originValue(col)
}

// countReadScenes counts the scenes of a read by op of the events read with
// the definition t, which returned the columns rc, and every column of t
// when all says so: an event from before a column that ADD COLUMN added and
// the read returned, an event from before the drop of a column that it had,
// read with every column, and an event that a life of the server before the
// read committed, from before a column that the read returned.
func (c *txChecker) countReadScenes(op Op, t *catalog.Table, rc readColumns, all bool, read []*committedEvent, scheduled bool) {
	for _, ce := range read {
		ev := c.model.events.values[ce.event.EventID]
		added := slices.ContainsFunc(t.Columns, func(col catalog.Column) bool {
			return col.HasOriginDefault && slices.Contains(rc.names, col.Name) && !slices.ContainsFunc(ev.cols, func(o catalog.Column) bool { return o.ID == col.ID })
		})
		dropped := all && slices.ContainsFunc(ev.cols, func(o catalog.Column) bool {
			_, ok := t.ColumnIndex(o.ID)
			return !ok
		})
		switch {
		case added && scheduled:
			c.scenes[SceneEventsScheduledOrigin]++
		case added:
			c.scenes[SceneEventsOriginRead]++
		}
		if dropped {
			c.scenes[SceneEventsDroppedHidden]++
		}
		if life, ok := c.lifeOf(ce.lsn); added && ok && life < op.Request.Life {
			c.scenes[SceneEventsOriginAfterRestart]++
		}
	}
}

// lifeOf returns the life of the server whose operation committed the
// entry at lsn.
func (c *txChecker) lifeOf(lsn logentry.LSN) (int, bool) {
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
func eventStraddleOf(ops []Op, i int) (straddleRun, bool) {
	tx := ops[i]
	if tx.Request == nil || tx.Request.Straddle == "" || tx.Outcome == Unknown || tx.Ended < 0 || tx.Cut {
		return straddleRun{}, false
	}
	for _, op := range ops {
		if op.Worker != tx.Worker || op.Invoked <= tx.Invoked || op.Invoked >= tx.Ended || op.Request == nil || op.Request.Method == MethodTransaction || !eventAlters(op.Request.Steps) {
			continue
		}
		return straddleRun{tx: tx, change: op}, op.Outcome == OK
	}
	return straddleRun{}, false
}

// eventAlters reports whether steps are ALTER STREAM and ALTER QUEUE
// statements of the objects of the changes.
func eventAlters(steps []Step) bool {
	if len(steps) == 0 {
		return false
	}
	for _, st := range steps {
		p, err := syntax.Parse(st.SQL)
		if err != nil {
			return false
		}
		switch s := p.Statement.(type) {
		case *syntax.AlterStream:
			if !isAlterEventsName(s.Name.Name.Name) {
				return false
			}
		case *syntax.AlterQueue:
			if !isAlterEventsName(s.Name.Name.Name) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// checkEventStraddles checks the Transactions across a change of an object
// of the changes: each ends as the change gives it, as checkStraddles says
// for a change of a table, and counts the scene of each that does.
func (c *txChecker) checkEventStraddles() {
	for i := range c.ops {
		st, ok := eventStraddleOf(c.ops, i)
		if !ok {
			continue
		}
		want, got := st.expect(), st.got()
		switch {
		case got == want:
			c.scenes[eventStraddleScenes[st.tx.Request.Straddle]]++
		case got == committed:
			c.add("TX-3", "operation %d, a Transaction of the kind %s across the change of operation %d of an object of the changes, committed, and the change gives it %s, as its run after the change in the commit order fails or gives another result", st.tx.ID, st.tx.Request.Straddle, st.change.ID, want)
		case noAnswer(got):
		default:
			c.add("OP-1", "operation %d, a Transaction of the kind %s across the change of operation %d of an object of the changes, failed with %s, and the change gives it %s: %s", st.tx.ID, st.tx.Request.Straddle, st.change.ID, got, want, strings.TrimSpace(st.tx.Error))
		}
	}
}

// eventPeers reports whether the ALTER statements of the objects of the
// changes of the batch b explain the definition t of the table id that the
// entry with the changes ch writes: a link of such an object names the
// table before or after the batch, so the definition of the table lists the
// links that name it. It checks that the definition only changes those
// links. add adds a violation about the entry.
func (c *txChecker) eventPeers(b *batchRun, id catalog.ObjectID, t *catalog.Table, ch *entryChanges, add func(invariant, format string, args ...any)) bool {
	var unlinked, added []catalog.IncomingTableLink
	names := false
	for _, eid := range slices.Sorted(maps.Keys(b.events.altered)) {
		a := b.events.altered[eid]
		after, ok := eventDefIn(ch, eid)
		if !ok {
			continue
		}
		before, now := a.before.schema().Links, after.schema().Links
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
