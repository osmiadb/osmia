package txn

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// When the catalog changed after the snapshot of a transaction, its commit
// builds its writes again with the definitions of the catalog of the
// commit, and reads nothing again. A Builder, which package access gives,
// turns the change of each row into its writes: the row, the entries of the
// unique constraints and of the indexes, and the row ID map. The commit
// builds the writes of a table again only when the definition of the table
// changed, and keeps the writes of the other tables as the statements made
// them.
//
// The change of a row is the change from the row before the transaction to
// its last write. A transaction keeps, with the write of a row, the key at
// the snapshot of the row that the write comes from, its origin, so that
// the commit knows an UPDATE from an INSERT also after an UPDATE moved a row
// to another key. A column that the definition of the commit added has the
// value of the rows that were there when it was added in a row that an
// UPDATE wrote, and the DEFAULT of the column in a row that an INSERT wrote,
// as a statement after the change of the definition writes them.
//
// A change of a definition that the commit cannot follow without reads
// makes the commit conflict on the definition of the table, as a drop of
// the table does: the batch runs again on a newer snapshot, and an
// interactive transaction fails with TX_CONFLICT. One such change is a rule
// that the new definition puts on the writes of the transaction, of each
// kind: a link that points to a table whose rows the transaction removed by
// their keys, or whose rows it truncated, which the statement checked with
// the links of the definition at the snapshot. The other is a change of a
// part of the definition of a column that a statement of the transaction
// used: in the order of the commits, the statement runs after the change,
// and fails, or gives another result. A statement uses the type of each
// column that it reads or writes, the DEFAULT of each column that an
// INSERT leaves out, and the expression of each generated column of the
// rows that it writes. It also uses each column that it reads or writes by
// its name, which a drop takes away. A dropped column that a statement
// wrote by its name fails the commit with OBJECT_NOT_FOUND, as the
// statement would fail after the drop, and the transaction does not run
// again. A dropped column whose DEFAULT or expression alone a statement
// used is no conflict: after the drop, the statement writes no value of
// the column, and neither does the commit.
//
// The columns and the LINKs of the events of a Stream or a Queue follow the
// same rules as those of a table: a statement uses the columns of the
// events that it reads, writes, or computes, and the LINKs of the events
// that it follows. The events that a transaction emitted are no rows: the
// commit builds them again with the operations on the Streams.
//
// A transaction that wrote nothing but the record of its idempotency key
// completes on its snapshot, as a transaction that wrote nothing does: its
// commit builds nothing again, and a change of a definition is no conflict.

// RowChange is the last write of a transaction to the key of a row of one
// table, which BuildAgain gives a Builder.
type RowChange struct {
	// Key is the key of the row, and Value the value of a put, both built
	// with the definition of the Rows of the write.
	Key, Value []byte
	// Deleted is true for a delete.
	Deleted bool
	// Origin is the key at the snapshot of the row that the write comes
	// from, or nil for a row that the transaction inserted.
	Origin []byte
}

// RowWriter takes the writes that a Builder builds again. PutRow and
// DeleteRow keep the From of their Rows as the origin of the row: the key at
// the snapshot of the row that the write comes from.
type RowWriter interface {
	Put(key, value []byte)
	Delete(key []byte)
	PutRow(key, value []byte, rows Rows)
	DeleteRow(key []byte, rows Rows)
	SetBitmapBit(chunkKey []byte, offset uint16) error
	ClearBitmapBit(chunkKey []byte, offset uint16) error
}

// Builder builds the writes of a transaction again with the definitions of
// a newer catalog. Package access implements it, and the commit gives it to
// BuildAgain.
type Builder interface {
	// Rows writes to w the writes of the changes of the rows of one table,
	// which rows encoded, built with the definition def of the table: the
	// deletes and the puts of the rows, the entries of the unique
	// constraints and of the indexes, and the row ID map. before returns
	// the value at a key before the transaction. It fails with ErrNewRule
	// when def has a rule on the changes that the definition of rows does
	// not have, and that a commit cannot check without reads.
	Rows(rows Rows, def *catalog.Table, changes []RowChange, before func(key []byte) ([]byte, bool, error), w RowWriter) error
	// Counter reports whether the table def keeps the counter at key: the
	// counter of an AUTO_INCREMENT column, or the counter of the row IDs
	// of the table.
	Counter(def *catalog.Table, key []byte) (bool, error)
	// Truncation fails with ErrNewRule when def has a rule on the
	// truncation of the rows of the table that old, the definition that
	// the truncation checked, does not have, and that a commit checks only
	// with reads.
	Truncation(old, def *catalog.Table) error
	// Event returns the event e of the Stream or the Queue s, whose typed
	// columns the definition old of its events built, built again with the
	// definition s.Events: the event has the value of each column of
	// s.Events, and no value of a column that s.Events does not have. It
	// fails with ErrNewRule when s.Events has a CHECK constraint that old
	// does not have, and with SIZE_LIMIT_EXCEEDED when the event grows over
	// the limit of an event.
	Event(old *catalog.EventSchema, s catalog.StreamRef, e logentry.StreamEvent) (logentry.StreamEvent, error)
}

// ErrNewRule is the failure of Builder.Rows for a definition with a rule on
// the changes of the rows that the definition that built them does not
// have, and that a commit checks only with reads.
var ErrNewRule = errors.New("the definition of the table at the commit has a rule on the writes of the transaction that the definition at its snapshot does not have, and the commit checks it only with reads")

// DefinitionChanged is the failure of BuildAgain when a change of the
// definition of a table after the snapshot conflicts with the transaction.
// Read names the definition of the table, with the statement whose use of
// the table the change breaks.
type DefinitionChanged struct {
	Read Conflicted
}

func (e DefinitionChanged) Error() string {
	n := e.Read.Name
	switch n.ObjectType {
	case catalog.ObjectNominalType:
		return fmt.Sprintf("the definition of the type %s.%s changed after the snapshot of the transaction in a way that its commit cannot follow without reads", n.Schema, n.Object)
	case catalog.ObjectLink:
		return fmt.Sprintf("the definition of the link %s.%s changed after the snapshot of the transaction in a way that its commit cannot follow without reads", n.Schema, n.Object)
	}
	return fmt.Sprintf("the definition of the table %s.%s changed after the snapshot of the transaction in a way that its commit cannot follow without reads", n.Schema, n.Object)
}

// ColumnUse is the use of the columns of one table by a statement, by
// their IDs.
type ColumnUse struct {
	// Read holds the columns that the statement reads, and Written the
	// columns that it writes by their names.
	Read, Written []catalog.ColumnID
	// Defaults holds the columns whose DEFAULT the statement uses: the
	// columns that an INSERT leaves out, other than its generated columns.
	// Generated holds the generated columns whose expressions the statement
	// uses: each generated column of a table whose rows it inserts or
	// updates.
	Defaults, Generated []catalog.ColumnID
}

// part is the part of the definition of a column that a use of the column
// uses besides its type, as columnUse.changed says.
type part uint8

const (
	// byName is the use of a column that a statement reads or writes by its
	// name. It uses the column itself, which a drop takes away.
	byName part = iota
	// byDefault is the use of the DEFAULT of a column.
	byDefault
	// byGenerated is the use of the expression of a generated column.
	byGenerated
)

// usedPart is a part of a column of a table that a statement used.
type usedPart struct {
	table  catalog.ObjectID
	column catalog.ColumnID
	part   part
}

// columnUse is a use of a part of a column of a table by the statement
// step, with the definition column of the column that the statement used.
type columnUse struct {
	step   int
	table  catalog.ObjectID
	column catalog.Column
	part   part
}

// changed reports whether now, the definition of the column of u at the
// commit, has another part that u uses than the definition that the
// statement used: another DEFAULT, another expression of a generated
// column, or another type.
//
// A column with no DEFAULT gets NULL in each type, so a use of no DEFAULT
// does not use the type. The text of the expression of a generated column
// changes with the names of the columns that it reads, and what it computes
// stays; no change of a definition gives a generated column another
// expression. So a use of the expression compares whether the column has
// one.
func (u columnUse) changed(now catalog.Column) bool {
	// byName uses the type alone.
	//exhaustive:ignore
	switch u.part {
	case byDefault:
		if !sameExpression(u.column.Default, now.Default) {
			return true
		}
		if u.column.Default == nil {
			return false
		}
	case byGenerated:
		if (u.column.Generated == nil) != (now.Generated == nil) {
			return true
		}
	}
	return !u.column.Type.Identical(now.Type)
}

// sameExpression reports whether a and b are the same kept expression, or
// both nil.
func sameExpression(a, b *catalog.Expression) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.SQL == b.SQL
}

// UseColumns records that the statement that runs uses the columns of the
// table def, whose namespace has the name schema, and which has the name
// object, as use says. The statement also uses the definition of the table,
// as UseTable records it.
//
// When t wrote, its commit conflicts on the definition of the table when a
// change of the definition after the snapshot took away a column that a
// statement read or wrote by its name, or changed a part of the definition
// of a column that a statement used: its type, the DEFAULT that the
// statement used, or the expression of the generated column that the
// statement used. In the order of the commits, the statement runs after the
// change, and fails, or gives another result. When t wrote rows of the
// table, the condition of the commit that the table still exists, which a
// WriteCondition is, also requires the columns that t wrote by their names:
// the commit after a drop of one fails with OBJECT_NOT_FOUND, which names
// the column, as the statement would, and t does not run again.
func (t *Tx) UseColumns(def *catalog.Table, schema, object string, use ColumnUse) {
	t.useColumns(def.ID, def.Columns, schema+"."+object, use)
}

// UseEventColumns records that the statement that runs uses the columns of
// events, the events of the Stream or the Queue id, whose namespace has the
// name schema, and which has the name object, as use says, as UseColumns
// does for a table. The statement also uses the definition of the object,
// as UseStream or UseQueue records it. The columns that t wrote by their
// names are a condition of the commit when t wrote events of the object,
// as the condition that the object still exists.
func (t *Tx) UseEventColumns(id catalog.ObjectID, events *catalog.EventSchema, schema, object string, use ColumnUse) {
	t.useColumns(id, events.Columns, schema+"."+object, use)
}

// useColumns records the use of the columns cols of the object id, whose
// name with its namespace is name, as UseColumns says.
func (t *Tx) useColumns(id catalog.ObjectID, cols []catalog.Column, name string, use ColumnUse) {
	t.useParts(id, cols, byName, slices.Concat(use.Read, use.Written))
	t.useParts(id, cols, byDefault, use.Defaults)
	t.useParts(id, cols, byGenerated, use.Generated)
	if len(use.Written) == 0 {
		return
	}
	if t.written == nil {
		t.written = map[catalog.ObjectID]*columnsWritten{}
	}
	w, ok := t.written[id]
	if !ok {
		w = &columnsWritten{object: name}
		t.written[id] = w
	}
	for _, c := range use.Written {
		pos, found := columnIndex(cols, c)
		if !found || slices.Contains(w.columns, c) {
			continue
		}
		w.columns = append(w.columns, c)
		w.names = append(w.names, cols[pos].Name)
	}
}

// useParts records the use of the part p of each column of cols, the
// columns of the object id, whose ID is in ids by the statement that runs.
// t keeps each part of a column once, with the first statement that used
// it.
func (t *Tx) useParts(id catalog.ObjectID, cols []catalog.Column, p part, ids []catalog.ColumnID) {
	for _, c := range ids {
		k := usedPart{table: id, column: c, part: p}
		if _, ok := t.usedParts[k]; ok {
			continue
		}
		pos, found := columnIndex(cols, c)
		if !found {
			continue
		}
		if t.usedParts == nil {
			t.usedParts = map[usedPart]struct{}{}
		}
		t.usedParts[k] = struct{}{}
		t.columnUses = append(t.columnUses, columnUse{step: t.step, table: id, column: cols[pos], part: p})
	}
}

// columnIndex returns the position of the column id in cols. found is false
// when cols has no such column.
func columnIndex(cols []catalog.Column, id catalog.ColumnID) (pos int, found bool) {
	pos = slices.IndexFunc(cols, func(c catalog.Column) bool { return c.ID == id })
	return pos, pos >= 0
}

// columnsOf returns the columns of d, the definition of a table, a Stream,
// or a Queue. ok is false for another object.
func columnsOf(d catalog.Descriptor) (cols []catalog.Column, ok bool) {
	switch d := d.(type) {
	case *catalog.Table:
		return d.Columns, true
	case *catalog.Stream:
		return d.Schema.Columns, true
	case *catalog.Queue:
		return d.Schema.Columns, true
	}
	return nil, false
}

// hasLink reports whether d, the definition of a table, a Stream, or a
// Queue, has the LINK id. It is false for another object.
func hasLink(d catalog.Descriptor, id catalog.LinkID) bool {
	var links []catalog.Link
	switch d := d.(type) {
	case *catalog.Table:
		links = d.Links
	case *catalog.Stream:
		links = d.Schema.Links
	case *catalog.Queue:
		links = d.Schema.Links
	}
	return slices.ContainsFunc(links, func(l catalog.Link) bool { return l.ID == id })
}

// WriteCondition is the condition of the commit of a transaction that wrote
// rows of the table Object, or events of the Stream or the Queue Object:
// that the object still exists.
type WriteCondition interface {
	Precondition
	Object() catalog.ObjectID
}

// columnsWritten is the columns of a table, a Stream, or a Queue that the
// statements of a transaction wrote, with their names at the snapshot.
type columnsWritten struct {
	// object is the name of the object with its namespace.
	object  string
	columns []catalog.ColumnID
	names   []string
}

// withColumns is a WriteCondition that also requires the columns that the
// transaction wrote of its object.
type withColumns struct {
	WriteCondition
	written *columnsWritten
}

// Check returns the error of the condition of the object, and else
// OBJECT_NOT_FOUND for the first column that the definition of the object
// in state does not have.
func (c withColumns) Check(state State) error {
	if err := c.WriteCondition.Check(state); err != nil {
		return err
	}
	d, found, err := catalog.Get(state.Get).Descriptor(c.Object())
	if err != nil {
		return err
	}
	cols, ok := columnsOf(d)
	if !found || !ok {
		return nil
	}
	for i, id := range c.written.columns {
		if _, has := columnIndex(cols, id); !has {
			return catalog.NotFound(catalog.ObjectColumn, c.written.object+"."+c.written.names[i])
		}
	}
	return nil
}

// definitionRead returns the read of the definition of the table id by the
// statement step, as a conflict names it: the name that UseTable recorded
// for the table.
func (t *Tx) definitionRead(id catalog.ObjectID, step int) Conflicted {
	key := catalog.DescriptorKey(id)
	for _, r := range t.definitions {
		if bytes.Equal(r.Lower, key) {
			c := Conflicted{Step: step, InStep: step >= 0}
			c.Name, c.Named = t.reads.named(r)
			return c
		}
	}
	return Conflicted{Step: step, InStep: step >= 0}
}

// defectUsedPartKept is the defect of the test-only build that makes a
// change of a part of the definition of a column that a statement used no
// conflict: the commit builds the writes again with the new definition, as
// for a change of a part that no statement used. A column that a statement
// read or wrote by its name, and that a change dropped, still conflicts.
const defectUsedPartKept = "used_column_part_kept"

// changedUse returns the conflict of the first use of a column by a
// statement of t that the catalog c breaks, and false when c breaks none: a
// column of a table, a Stream, or a Queue that a statement read or wrote by
// its name and that c does not have, or a column whose definition in c
// changed a part that a statement used, as columnUse.changed says. An
// object that c does not have is the drop of the object, which conflicts on
// its definition.
func (t *Tx) changedUse(c catalog.Reader) (Conflicted, bool, error) {
	kept := testport.Enabled && testport.Defect(defectUsedPartKept)
	for _, u := range t.columnUses {
		d, found, err := c.Descriptor(u.table)
		if err != nil {
			return Conflicted{}, false, err
		}
		cols, ok := columnsOf(d)
		if !found || !ok {
			continue
		}
		pos, has := columnIndex(cols, u.column.ID)
		if !has && u.part != byName {
			continue
		}
		if !has || !kept && u.changed(cols[pos]) {
			return t.definitionRead(u.table, u.step), true, nil
		}
	}
	return Conflicted{}, false, nil
}

// usedLink identifies one LINK of a table, a Stream, or a Queue used by a
// transaction.
type usedLink struct {
	table catalog.ObjectID
	link  catalog.LinkID
}

// linkUse records the first statement that traversed or checked a LINK of a
// table, a Stream, or a Queue. table is the object of the LINK, and
// tableName its name with its namespace.
type linkUse struct {
	step      int
	table     catalog.ObjectID
	link      catalog.LinkID
	tableName string
	linkName  string
}

// readName returns the name of the read of the definition of the link of
// lu.
func (lu linkUse) readName() catalog.ReadName {
	schema, table := catalog.SplitName(lu.tableName)
	return catalog.ReadName{Definition: true, ObjectType: catalog.ObjectLink, Schema: schema, Object: table + "." + lu.linkName}
}

// changedLinks returns the conflict of the first LINK of a table, a Stream,
// or a Queue used by a statement of t that no longer exists in catalog c, and
// false when every used link still exists.
func (t *Tx) changedLinks(c catalog.Reader) (Conflicted, bool, error) {
	for _, lu := range t.linkUses {
		d, found, err := c.Descriptor(lu.table)
		if err != nil {
			return Conflicted{}, false, err
		}
		if !found || !hasLink(d, lu.link) {
			return Conflicted{
				Step:   lu.step,
				InStep: lu.step >= 0,
				Named:  true,
				Name:   lu.readName(),
			}, true, nil
		}
	}
	return Conflicted{}, false, nil
}

// firstUse returns the first statement that used the definition of the
// table id, or -1 when none did.
func (t *Tx) firstUse(id catalog.ObjectID) int {
	key := catalog.DescriptorKey(id)
	for _, r := range t.definitions {
		if bytes.Equal(r.Lower, key) {
			return r.Step
		}
	}
	return -1
}

// truncatedDef is a table whose rows a statement truncated: the definition
// whose links the statement checked, and the statement.
type truncatedDef struct {
	def  *catalog.Table
	step int
}

// checkTruncations fails with DefinitionChanged when the definition in c of
// a table whose rows a statement of t truncated has a rule on the
// truncation that the definition that the statement checked does not have,
// as b tells. A table that c does not have is the drop of the table, which
// conflicts on its definition.
func (t *Tx) checkTruncations(c catalog.Reader, b Builder) error {
	for _, d := range t.truncatedDefs {
		desc, found, err := c.Descriptor(d.def.ID)
		if err != nil {
			return err
		}
		def, ok := desc.(*catalog.Table)
		if !found || !ok {
			continue
		}
		same, err := sameDefinition(d.def, def)
		if err != nil {
			return err
		}
		if same {
			continue
		}
		if err := b.Truncation(d.def, def); err != nil {
			if errors.Is(err, ErrNewRule) {
				return DefinitionChanged{Read: t.definitionRead(d.def.ID, d.step)}
			}
			return err
		}
	}
	return nil
}

// rowGroup is the writes of the rows of one table by a transaction, in the
// order of their keys, with the Rows of the last of them.
type rowGroup struct {
	rows    Rows
	changes []RowChange
}

// buildRows builds again, through b, the writes of the rows of each table
// whose definition in c is not the definition that built them, with the
// entries and the row ID map of those rows. The writes of the other tables
// stay. before returns the value at a key before the transaction. It fails
// with DefinitionChanged when the change of a definition conflicts with the
// rows, and fails when a row does not build or the writes grow over their
// limit: t then keeps a part of the writes, and must not commit.
func (t *Tx) buildRows(c catalog.Reader, before func([]byte) ([]byte, bool, error), b Builder) error {
	groups := map[catalog.ObjectID]*rowGroup{}
	for _, k := range t.writes.keys(nil, nil) {
		w := t.writes.writes[k]
		if w.rows == nil {
			continue
		}
		id := w.rows.Def().ID
		g, ok := groups[id]
		if !ok {
			g = &rowGroup{}
			groups[id] = g
		}
		g.rows = w.rows
		g.changes = append(g.changes, RowChange{Key: []byte(k), Value: w.value, Deleted: w.deleted, Origin: w.origin})
	}
	for _, id := range slices.Sorted(maps.Keys(groups)) {
		g := groups[id]
		d, found, err := c.Descriptor(id)
		if err != nil {
			return err
		}
		def, ok := d.(*catalog.Table)
		if !found || !ok {
			return fmt.Errorf("build the rows of the table %d again: the catalog of the commit has no such table", id)
		}
		same, err := sameDefinition(g.rows.Def(), def)
		if err != nil {
			return err
		}
		if same {
			continue
		}
		t.writes.forgetTable(id, g.changes)
		w := &rebuilt{b: &t.writes}
		if err := b.Rows(g.rows, def, g.changes, before, w); err != nil {
			if errors.Is(err, ErrNewRule) {
				return DefinitionChanged{Read: t.definitionRead(id, t.firstUse(id))}
			}
			return err
		}
		if w.err != nil {
			return w.err
		}
		testport.Scene(sceneRowsBuiltAgain)
	}
	return nil
}

// sceneRowsBuiltAgain is the scene of the test-only build in which buildRows
// builds the rows of a table again, because a change of its definition
// committed after the snapshot. The leader counts it in the commit of a
// transaction that ran across an ALTER TABLE of a table that it wrote.
const sceneRowsBuiltAgain = "alter_rows_built_again"

// sameDefinition reports whether a and b are the same definition.
func sameDefinition(a, b catalog.Descriptor) (bool, error) {
	if a == b {
		return true, nil
	}
	ea, err := catalog.EncodeDescriptor(a)
	if err != nil {
		return false, err
	}
	eb, err := catalog.EncodeDescriptor(b)
	if err != nil {
		return false, err
	}
	return bytes.Equal(ea, eb), nil
}

// forgetTable forgets the writes of the rows changes of the table id, and
// the writes of the entries of its unique constraints and of its indexes and
// of its row ID map, which the rows gave. The account no longer counts them.
func (b *buffer) forgetTable(id catalog.ObjectID, changes []RowChange) {
	for _, ch := range changes {
		k := string(ch.Key)
		b.acct.Unwrite(ch.Key, b.writes[k].value)
		delete(b.writes, k)
	}
	for _, span := range []keyspace.Span{keyspace.IndexEntryGroupSpan(uint64(id)), keyspace.UniqueEntryGroupSpan(uint64(id)), keyspace.RowIdMapGroupSpan(uint64(id))} {
		for _, k := range b.keys(span.Start, span.End) {
			b.acct.Unwrite([]byte(k), b.writes[k].value)
			delete(b.writes, k)
		}
		for _, k := range b.bitmapKeys(span.Start, span.End) {
			b.acct.UnwriteOfSize([]byte(k), bitmap.ChunkBitmapEncodedBytes)
			delete(b.bitmaps, k)
		}
		b.bitmapOrder.remove(string(span.Start), span.End)
	}
	b.order = keyOrder{base: slices.Sorted(maps.Keys(b.writes))}
}

// rebuilt is the RowWriter of the writes that a Builder builds again into the
// buffer b. It keeps the first failure of a write.
type rebuilt struct {
	b   *buffer
	err error
}

func (r *rebuilt) keep(err error) {
	if r.err == nil {
		r.err = err
	}
}

func (r *rebuilt) Put(key, value []byte) { r.keep(r.b.put(key, value)) }
func (r *rebuilt) Delete(key []byte)     { r.keep(r.b.del(key)) }

func (r *rebuilt) PutRow(key, value []byte, rows Rows) {
	r.keep(r.b.set(key, write{value: value, rows: rows, origin: rows.From()}))
}

func (r *rebuilt) DeleteRow(key []byte, rows Rows) {
	r.keep(r.b.set(key, write{deleted: true, rows: rows, origin: rows.From()}))
}

func (r *rebuilt) SetBitmapBit(chunkKey []byte, offset uint16) error {
	return r.b.editBitmap(chunkKey, offset, true)
}

func (r *rebuilt) ClearBitmapBit(chunkKey []byte, offset uint16) error {
	return r.b.editBitmap(chunkKey, offset, false)
}

// survivingMarks returns marks without the marks of the counters that the
// catalog c does not keep: of an AUTO_INCREMENT column that c does not have,
// and of the row IDs of a table that has no row IDs in c, as b tells. A change of the definition deleted such a counter, and a
// mark would write it again.
func survivingMarks(c catalog.Reader, b Builder, marks []commitrequest.Mark) ([]commitrequest.Mark, error) {
	out := marks[:0:0]
	for _, m := range marks {
		kind, id, ok := keyspace.GroupID(m.Key)
		if !ok || kind != keys.AutoIncrement && kind != keys.RowIdCounter {
			out = append(out, m)
			continue
		}
		d, found, err := c.Descriptor(catalog.ObjectID(id))
		if err != nil {
			return nil, err
		}
		def, isTable := d.(*catalog.Table)
		if !found || !isTable {
			continue
		}
		keep, err := b.Counter(def, m.Key)
		if err != nil {
			return nil, err
		}
		if keep {
			out = append(out, m)
		}
	}
	return out, nil
}
