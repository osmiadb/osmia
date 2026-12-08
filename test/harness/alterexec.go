package harness

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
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
		spans, err := access.DroppedSpans(a.before, def)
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
