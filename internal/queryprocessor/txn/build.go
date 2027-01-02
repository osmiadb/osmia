package txn

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// When the catalog changed after the snapshot of a transaction, its commit
// builds its writes again with the definitions of the catalog of the
// commit. A Builder, which package access gives, turns the change of each
// row into its writes: the row, the entries of the unique constraints and of
// the indexes, and the row ID map. The commit builds the writes of a table
// again only when the definition of the table changed, and keeps the writes
// of the other tables as the statements made them.
//
// The statements of the transaction are not run again, and their reads
// stay. A rule that the definition of the commit newly puts on the rows can
// need a read that no statement made: of the entries of a new unique
// constraint, or of the rows of the other end of a new ENFORCED link. The
// Builder probes them on the state that BuildAgain gets, and each probe is
// a range of RebuildReads, so a commit after that state that wrote into one
// is a conflict. Each BuildAgain replaces the ranges of the one before. It
// compares the definitions with those of the snapshot, which the buffer
// keeps across calls, and not with those of the previous call, so a rule
// that an earlier call met is checked again.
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
// A change of a definition that the commit cannot follow makes the commit
// conflict on the definition of the table, as a drop of the table does: the
// batch runs again on a newer snapshot, and an interactive transaction fails
// with TX_CONFLICT. One such change is a new rule that the probes do not
// decide, which is ErrNewRule: a new incoming ENFORCED link that matches a
// child row when a parent row is removed or loses its referenced key, a new
// ENFORCED link whose other end is a table that the transaction wrote, a new
// ENFORCED link that points to a table whose rows it truncated, or a new rule
// whose check needs a function that the Builder was not given. The other is a
// change of a part of the
// definition of a column that a statement of the transaction used: in the
// order of the commits, the statement runs after the change, and fails, or
// gives another result. A statement uses the type of each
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

// CellPut is one buffered out-of-line row_cell payload belonging to a RowChange.
type CellPut struct {
	ColumnID ids.ColumnID
	Payload  []byte
}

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
	// Step is the batch statement index that wrote this row, or none when
	// written outside a batch step or by an interactive transaction.
	Step opt.Val[int]
	// Cells holds buffered non-deleted row_cell payloads written for Key by
	// the transaction and removed by forgetTable before BuildAgain runs.
	Cells []CellPut
}

// RowWriter takes the writes that a Builder builds again. PutRow and
// DeleteRow keep the From of their Rows as the origin of the row: the key at
// the snapshot of the row that the write comes from.
type RowWriter interface {
	Put(key, value []byte) error
	Delete(key []byte) error
	PutRow(key, value []byte, rows Rows) error
	DeleteRow(key []byte, rows Rows) error
	SetBitmapBit(chunkKey []byte, offset uint16) error
	ClearBitmapBit(chunkKey []byte, offset uint16) error
	RecordRebuildRead(src catalog.ReadSource, rng commitrequest.Range, step opt.Val[int]) error
	// IsDropped reports whether the transaction deleted a range that holds
	// key, so that a probe does not see the value of the state at key.
	IsDropped(key []byte) bool
	// TouchesTable reports whether the transaction wrote a row of the table
	// id, which a probe of the state does not see. It covers the writes of
	// rows only: checkTruncations covers TRUNCATE TABLE.
	TouchesTable(id catalog.ObjectID) bool
}

// Builder builds the writes of a transaction again with the definitions of
// a newer catalog. Package access implements it, and the commit gives it to
// BuildAgain.
type Builder interface {
	// Rows writes to w the writes of the changes of the rows of one table,
	// which rows encoded, built with the definition def of the table: the
	// deletes and the puts of the rows, the entries of the unique
	// constraints and of the indexes, and the row ID map. def is nil when
	// the catalog of the commit no longer has the table. before returns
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
	// EventLog returns the event e of EVENT log s, whose typed columns old
	// built, built again with s.Def. It fails with ErrNewRule when s.Def has a
	// CHECK constraint that old does not have, and with SIZE_LIMIT_EXCEEDED
	// when the event grows over the limit of an event.
	EventLog(old *catalog.Event, s catalog.EventRef, e logentry.StreamEvent) (logentry.StreamEvent, error)
}

// ErrNewRule is the failure of a Builder for a definition with a rule that
// the definition that built the writes does not have, and that the commit
// cannot check.
var ErrNewRule = errors.New("the definition of the table at the commit has a rule on the writes of the transaction that the definition at its snapshot does not have, and the commit checks it only with reads")

// DefinitionChanged is the failure of BuildAgain when a change of the
// definition of an object after the snapshot conflicts with the
// transaction: a table, a Stream, a Queue, a type, or a link. Read names the
// definition of the object, with the statement whose use of the object the
// change breaks.
type DefinitionChanged struct {
	Read Conflicted
}

func (e DefinitionChanged) Error() string {
	n := e.Read.Name
	kind := "table"
	switch n.ObjectType {
	case catalog.ObjectNominalType:
		kind = "type"
	case catalog.ObjectLink:
		kind = "link"
	case catalog.ObjectStream:
		kind = "stream"
	case catalog.ObjectQueue:
		kind = "queue"
	case catalog.ObjectEvent:
		kind = "event"
	}
	return fmt.Sprintf("the definition of the %s %s.%s changed after the snapshot of the transaction in a way that its commit cannot follow without reads", kind, n.Schema, n.Object)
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
	case byName:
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

// UseTable records that a statement of t used the definition of the table
// id, whose namespace has the name schema, and which has the name object.
// The commit of t conflicts when an entry after the snapshot of t dropped
// the table, or changed its definition, and t wrote. The conflict names the
// table.
func (t *Tx) UseTable(id catalog.ObjectID, schema, object string, nameIdent dberr.Ident) {
	useObject(t, id, catalog.ReadName{ObjectType: catalog.ObjectTable, Schema: schema, Object: object, FullIdent: nameIdent})
}

// UseType records that a statement of t used the nominal type id, whose
// namespace has the name schema, and which has the name object. The commit of
// t conflicts when an entry after the snapshot of t dropped the type and t
// wrote. The conflict names the type (objectType="TYPE",
// objectName="<schema>.<object>").
func (t *Tx) UseType(id catalog.ObjectID, schema, object string, nameIdent dberr.Ident) {
	useObject(t, id, catalog.ReadName{ObjectType: catalog.ObjectNominalType, Schema: schema, Object: object, FullIdent: nameIdent})
}

// useObject records that a statement of t used the definition of the object
// id, which has the name name.
func useObject(t *Tx, id catalog.ObjectID, name catalog.ReadName) {
	if _, ok := t.schema.used[id]; ok {
		return
	}
	if t.schema.used == nil {
		t.schema.used = map[catalog.ObjectID]struct{}{}
	}
	t.schema.used[id] = struct{}{}
	t.sp.recordAddedUsed(id)
	name.Definition = true
	t.occ.reads.names = append(t.occ.reads.names, name)
	t.schema.definitions = append(t.schema.definitions, pointRead(t.step, int32(len(t.occ.reads.names)), catalog.DescriptorKey(id)))
}

// UseLink records that a statement of t traversed or checked the LINK link
// of table, a table, a Stream, or a Queue, whose name with its namespace is
// tableName and link name is linkName. When t wrote and a commit after the
// snapshot dropped the link, BuildAgain conflicts naming the link
// (objectType="LINK", objectName="<tableName>.<linkName>", with the namespace
// of the table).
func (t *Tx) UseLink(table catalog.ObjectID, link catalog.LinkID, tableName, linkName string, nameIdent dberr.Ident) {
	k := usedLink{table: table, link: link}
	if _, ok := t.schema.usedLinks[k]; ok {
		return
	}
	if t.schema.usedLinks == nil {
		t.schema.usedLinks = map[usedLink]struct{}{}
	}
	t.schema.usedLinks[k] = struct{}{}
	t.sp.recordAddedUsedLink(k)
	t.schema.linkUses = append(t.schema.linkUses, linkUse{
		step:      t.step,
		table:     table,
		link:      link,
		tableName: tableName,
		linkName:  linkName,
		nameIdent: nameIdent,
	})
}

// ddlCheck is an end-of-DDL-transaction validation registered by a DDL
// statement.
type ddlCheck struct {
	step int
	fn   func(catalog.Reader) error
}

// DeferDDLCheck registers fn to run at the end of a DDL transaction against
// the transaction's final catalog view before committing.
func (t *Tx) DeferDDLCheck(fn func(catalog.Reader) error) {
	t.schema.ddlChecks = append(t.schema.ddlChecks, ddlCheck{step: t.step, fn: fn})
}

// RunDDLChecks runs all deferred DDL checks in registration order against
// t.Catalog(). If a check fails, it returns the step that registered it and
// its error.
func (t *Tx) RunDDLChecks() (int, error) {
	if len(t.schema.ddlChecks) == 0 {
		return 0, nil
	}
	c := t.Catalog()
	for _, chk := range t.schema.ddlChecks {
		if err := chk.fn(c); err != nil {
			return chk.step, err
		}
	}
	return 0, nil
}

// schemaUseTracker tracks catalog definitions, truncations, column parts,
// written columns, links, catalog writes, and deferred DDL checks of a
// transaction.
type schemaUseTracker struct {
	// used holds the IDs of the tables whose definitions the statements used,
	// and definitions the read of each of those definitions, in the order of
	// their first uses. The account does not count them.
	used        map[catalog.ObjectID]struct{}
	definitions []Read
	// truncated holds the tables whose rows a statement truncated, and of
	// which the transaction wrote no row after that, with the tenants of the
	// rows that it truncated. truncatedDefs holds each table whose rows a
	// statement truncated, with the definition whose links the statement
	// checked, and the first such statement.
	truncated     map[catalog.ObjectID]truncation
	truncatedDefs []truncatedDef
	// wroteCatalog is true when the transaction wrote or deleted a key of a
	// kind of the catalog. Its statements then read the catalog from its
	// writes.
	wroteCatalog bool
	// columnUses holds the parts of the columns that the statements used,
	// each with the first statement that used it and the definition of the
	// column that it used, in the order of their first uses, and usedParts
	// the same as a set. written holds the columns that the statements wrote
	// of each table by their names.
	columnUses []columnUse
	usedParts  map[usedPart]struct{}
	written    map[catalog.ObjectID]*columnsWritten
	// linkUses holds the table-level LINKs that the statements traversed or
	// checked, in the order of their first uses, and usedLinks the same as a
	// set.
	linkUses  []linkUse
	usedLinks map[usedLink]struct{}
	// ddlChecks holds end-of-DDL-transaction checks registered by DDL
	// statements, run before commit against the transaction's catalog.
	ddlChecks []ddlCheck
}

// wrote records that a mutation m was added, so that statements read the
// catalog from the writes of the transaction when m changes the catalog.
func (s *schemaUseTracker) wrote(m logentry.Mutation) {
	if !s.wroteCatalog && logentry.ChangesCatalog(m) {
		s.wroteCatalog = true
	}
}

// clearTruncated forgets the truncation record of any table whose row span
// holds key.
func (s *schemaUseTracker) clearTruncated(key []byte, sp *Savepoint) {
	for id := range s.truncated {
		if span := catalog.RowSpan(id); bytes.Compare(key, span.Start) >= 0 && bytes.Compare(key, span.End) < 0 {
			sp.beforeTruncated(s, id)
			delete(s.truncated, id)
		}
	}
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
func (t *Tx) UseColumns(def *catalog.Table, schema, object string, objectIdent dberr.Ident, use ColumnUse) {
	useColumns(t, def.ID, def.Columns, schema+"."+object, objectIdent, use)
}

// UseStreamColumns records that the statement that runs uses the columns of
// the events of ref, whose namespace has the name schema, and which has the
// name object, as use says, as UseColumns does for a table. The statement
// also uses the definition of the object, as UseStream or UseQueue records
// it. The columns that t wrote by their names are a condition of the commit
// when t wrote events of the object, as the condition that the object still
// exists.
func (t *Tx) UseStreamColumns(ref catalog.StreamRef, schema, object string, objectIdent dberr.Ident, use ColumnUse) {
	useColumns(t, ref.ID, ref.Events.Columns, schema+"."+object, objectIdent, use)
}

// UseDeadLettersColumns records that the statement that runs uses the columns
// of the events of the DLQ or unsettled-event owner dl, whose event object's
// namespace has the name schema and name is object, as use says, as
// UseColumns does for a table.
func (t *Tx) UseDeadLettersColumns(dl catalog.DeadLetters, schema, object string, objectIdent dberr.Ident, use ColumnUse) {
	useColumns(t, dl.EventsObjectID, dl.Events.Columns, schema+"."+object, objectIdent, use)
}

func useColumns(t *Tx, id catalog.ObjectID, cols []catalog.Column, name string, objectIdent dberr.Ident, use ColumnUse) {
	useParts(t, id, cols, byName, slices.Concat(use.Read, use.Written))
	useParts(t, id, cols, byDefault, use.Defaults)
	useParts(t, id, cols, byGenerated, use.Generated)
	if len(use.Written) == 0 {
		return
	}
	t.sp.beforeWritten(&t.schema, id)
	if t.schema.written == nil {
		t.schema.written = map[catalog.ObjectID]*columnsWritten{}
	}
	w, ok := t.schema.written[id]
	if !ok {
		w = &columnsWritten{object: name, objectIdent: objectIdent}
		t.schema.written[id] = w
	}
	for _, c := range use.Written {
		pos, found := columnIndex(cols, c)
		if !found || slices.Contains(w.columns, c) {
			continue
		}
		w.columns = append(w.columns, c)
		w.names = append(w.names, cols[pos].Name)
		w.idents = append(w.idents, dberr.IdentOf(cols[pos]))
	}
}

// useParts records the use of the part p of each column of cols, the
// columns of the object id, whose ID is in ids by the statement that runs.
// t keeps each part of a column once, with the first statement that used
// it.
func useParts(t *Tx, id catalog.ObjectID, cols []catalog.Column, p part, ids []catalog.ColumnID) {
	for _, c := range ids {
		k := usedPart{table: id, column: c, part: p}
		if _, ok := t.schema.usedParts[k]; ok {
			continue
		}
		pos, found := columnIndex(cols, c)
		if !found {
			continue
		}
		if t.schema.usedParts == nil {
			t.schema.usedParts = map[usedPart]struct{}{}
		}
		t.schema.usedParts[k] = struct{}{}
		t.sp.recordAddedUsedPart(k)
		t.schema.columnUses = append(t.schema.columnUses, columnUse{step: t.step, table: id, column: cols[pos], part: p})
	}
}

// columnIndex returns the position of the column id in cols. found is false
// when cols has no such column.
func columnIndex(cols []catalog.Column, id catalog.ColumnID) (pos int, found bool) {
	pos = slices.IndexFunc(cols, func(c catalog.Column) bool { return c.ID == id })
	return pos, pos >= 0
}

// hasLink reports whether d, the definition of a table, a Stream, or a
// Queue, has the LINK id. It is false for another object.
func hasLink(d catalog.Descriptor, id catalog.LinkID) bool {
	s, ok := catalog.ColumnSchemaOf(d)
	return ok && slices.ContainsFunc(s.Links, func(l catalog.Link) bool { return l.ID == id })
}

// Precondition is a sealed condition on the state at the commit of a
// transaction. The commit checks each condition of the transaction on the last
// committed state, and fails with the error of the first condition that does
// not hold.
type Precondition interface {
	precondition()
	Check(state State) error
}

// Required is a precondition that the commit of a transaction requires, and
// the statement that added it.
type Required struct {
	Precondition
	// Step is the index of the statement that added the condition.
	Step int
}

// WriteCondition is the condition of the commit of a transaction that wrote
// rows of the table Object, or events of the Stream or the Queue Object:
// that the object still exists.
type WriteCondition interface {
	Precondition
	Object() catalog.ObjectID
}

// ObjectExists returns a WriteCondition that checks that the descriptor
// descID still exists at commit, reporting OBJECT_NOT_FOUND with kind and name
// when missing, while attributing column write checks to object.
func ObjectExists(object, descID catalog.ObjectID, kind catalog.ObjectKind, name dberr.Ident) WriteCondition {
	return objectExistsCond{object: object, descID: descID, kind: kind, name: name}
}

type objectExistsCond struct {
	object catalog.ObjectID
	descID catalog.ObjectID
	kind   catalog.ObjectKind
	name   dberr.Ident
}

func (objectExistsCond) precondition() {}

func (c objectExistsCond) Object() catalog.ObjectID { return c.object }

func (c objectExistsCond) Check(state State) error {
	_, found, err := state.Get(catalog.DescriptorKey(c.descID))
	if err != nil {
		return err
	}
	if !found {
		return catalog.NotFoundKind(c.kind, c.name)
	}
	return nil
}

// columnsWritten is the columns of a table, a Stream, or a Queue that the
// statements of a transaction wrote, with their names at the snapshot.
type columnsWritten struct {
	// object is the name of the object with its namespace.
	object      string
	objectIdent dberr.Ident
	columns     []catalog.ColumnID
	names       []string
	idents      []dberr.Ident
}

// withColumns is a WriteCondition that also requires the columns that the
// transaction wrote of its object.
type withColumns struct {
	WriteCondition
	written *columnsWritten
}

func columnsOfDesc(d catalog.Descriptor) ([]catalog.Column, bool) {
	if cs, ok := catalog.ColumnSchemaOf(d); ok {
		return cs.Columns, true
	}
	if ev, ok := d.(*catalog.Event); ok {
		return ev.Columns, true
	}
	return nil, false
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
	if !found {
		return nil
	}
	cols, ok := columnsOfDesc(d)
	if !ok {
		return nil
	}
	for i, id := range c.written.columns {
		if _, has := columnIndex(cols, id); !has {
			return catalog.NotFound(catalog.ObjectColumn, dberr.Qualified(c.written.objectIdent, c.written.idents[i]))
		}
	}
	return nil
}

// definitionRead returns the read of the definition of the object id by the
// statement step, as a conflict names it: the name that UseTable, UseType,
// UseStream, UseQueue, or UseSchedule recorded for the object.
func (t *Tx) definitionRead(id catalog.ObjectID, step int) Conflicted {
	key := catalog.DescriptorKey(id)
	for _, r := range t.schema.definitions {
		if bytes.Equal(r.Lower, key) {
			c := Conflicted{Step: step, InStep: step >= 0}
			c.Name, c.Named = t.occ.reads.named(r)
			return c
		}
	}
	return Conflicted{Step: step, InStep: step >= 0}
}

// changedUse returns the conflict of the first use of a column by a
// statement of t that the catalog c breaks, and false when c breaks none: a
// column of a table, a Stream, or a Queue that a statement read or wrote by
// its name and that c does not have, or a column whose definition in c
// changed a part that a statement used, as columnUse.changed says. An
// object that c does not have is the drop of the object, which conflicts on
// its definition.
func (t *Tx) changedUse(c catalog.Reader) (Conflicted, bool, error) {
	kept := defectOn(defectUsedPartKept)
	for _, u := range t.schema.columnUses {
		d, found, err := c.Descriptor(u.table)
		if err != nil {
			return Conflicted{}, false, err
		}
		if !found {
			continue
		}
		cols, ok := columnsOfDesc(d)
		if !ok {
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
	nameIdent dberr.Ident
}

// readName returns the name of the read of the definition of the link of
// lu.
func (lu linkUse) readName() catalog.ReadName {
	schema, table := catalog.SplitName(lu.tableName)
	return catalog.ReadName{Definition: true, ObjectType: catalog.ObjectLink, Schema: schema, Object: table + "." + lu.linkName, FullIdent: lu.nameIdent}
}

// changedLinks returns the conflict of the first LINK of a table, a Stream,
// or a Queue used by a statement of t that no longer exists in catalog c, and
// false when every used link still exists.
func (t *Tx) changedLinks(c catalog.Reader) (Conflicted, bool, error) {
	for _, lu := range t.schema.linkUses {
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
	for _, r := range t.schema.definitions {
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
	for _, d := range t.schema.truncatedDefs {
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
// whose definition in c is not the definition that built them (or that carries
// active PendingDDL entries, which may receive non-conflicting backfill writes
// without advancing the catalog version), with the entries and the row ID map
// of those rows. The writes of the other tables stay. before returns the value
// at a key before the transaction. It returns the RebuildReads ranges recorded
// while probing constraints and links, and fails with DefinitionChanged when
// the change of a definition conflicts with the rows, or when a row does not
// build or the writes grow over their limit: t then keeps a part of the
// writes, and must not commit.
func (t *Tx) buildRows(c catalog.Reader, before func([]byte) ([]byte, bool, error), b Builder) ([]commitrequest.Range, error) {
	groups := map[catalog.ObjectID]*rowGroup{}
	for _, k := range t.writes.keys(everyKey) {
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
		g.changes = append(g.changes, RowChange{Key: []byte(k), Value: w.value, Deleted: w.deleted, Origin: w.origin, Step: w.step})
	}
	touched := make(map[catalog.ObjectID]bool, len(groups))
	for id := range groups {
		touched[id] = true
	}
	var probes []rebuildProbe
	for _, id := range slices.Sorted(maps.Keys(groups)) {
		g := groups[id]
		d, found, err := c.Descriptor(id)
		if err != nil {
			return nil, err
		}
		def, ok := d.(*catalog.Table)
		if !found || !ok {
			w := newRebuilt(&t.writes.buffer, touched, &probes, g.changes)
			if err := b.Rows(g.rows, nil, g.changes, before, w); err != nil {
				if errors.Is(err, ErrNewRule) {
					return nil, DefinitionChanged{Read: t.definitionRead(id, t.firstUse(id))}
				}
				return nil, err
			}
			return nil, fmt.Errorf("build the rows of the table %d again: the catalog of the commit has no such table", id)
		}
		base, hasBase := t.writes.baseRows[id]
		if !hasBase {
			base = g.rows
		}
		sameBase, err := sameDefinition(base.Def(), def)
		if err != nil {
			return nil, err
		}
		sameEnc := sameBase
		if hasBase {
			sameEnc, err = sameDefinition(g.rows.Def(), def)
			if err != nil {
				return nil, err
			}
		}
		if sameBase && sameEnc && len(def.PendingDDL) == 0 {
			continue
		}
		if !hasBase {
			if t.writes.baseRows == nil {
				t.writes.baseRows = map[catalog.ObjectID]Rows{}
			}
			t.writes.baseRows[id] = base
		}
		if err := t.writes.forgetTable(id, g.changes); err != nil {
			return nil, err
		}
		w := newRebuilt(&t.writes.buffer, touched, &probes, g.changes)
		if err := b.Rows(base, def, g.changes, before, w); err != nil {
			if errors.Is(err, ErrNewRule) {
				return nil, DefinitionChanged{Read: t.definitionRead(id, t.firstUse(id))}
			}
			return nil, err
		}
		testport.Scene(sceneRowsBuiltAgain)
	}
	return t.occ.keepProbes(probes), nil
}

// CompareSteps orders the steps of rows and of probes: ascending, with the
// ones that no step made after all others. A stable sort by it keeps the order
// of the ones of one step.
func CompareSteps(a, b opt.Val[int]) int {
	x, okA := a.Get()
	y, okB := b.Get()
	switch {
	case okA && okB:
		return cmp.Compare(x, y)
	case okA:
		return -1
	case okB:
		return 1
	}
	return 0
}

// rebuildProbe is one range of RebuildReads with its metadata.
type rebuildProbe struct {
	rng  commitrequest.Range
	read rebuildRead
}

// keepProbes sorts probes stably by step across the tables, so the first
// range that a later commit wrote into is one of the earliest statement. It
// keeps their metadata, and returns their ranges, each at the index of its
// metadata.
func (s *occReadSet) keepProbes(probes []rebuildProbe) []commitrequest.Range {
	slices.SortStableFunc(probes, func(a, b rebuildProbe) int { return CompareSteps(a.read.step, b.read.step) })
	var ranges []commitrequest.Range
	for _, p := range probes {
		ranges = append(ranges, p.rng)
		s.rebuildReads = append(s.rebuildReads, p.read)
	}
	return ranges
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
// the writes of the entries of its unique constraints and of its indexes,
// row_cell entries, and row ID map, which the rows gave. Non-deleted row_cell
// puts are attached to their matching RowChange.Cells so BuildAgain can read
// transaction-buffered payloads. The account no longer counts the forgotten
// writes.
func (b *buffer) forgetTable(id catalog.ObjectID, changes []RowChange) error {
	for _, ch := range changes {
		k := string(ch.Key)
		b.acct.Unwrite(ch.Key, b.writes[k].value)
		delete(b.writes, k)
	}
	var cellMap map[string][]CellPut
	var rowKeyBuf []byte
	for _, span := range catalog.SecondaryRowSpans(id) {
		s := keyspaceSpan(span)
		isCellSpan := false
		if kind, ok := keys.KindOf(span.Start); ok && kind == keys.RowCell {
			isCellSpan = true
		}
		for _, k := range b.keys(s) {
			w := b.writes[k]
			if isCellSpan && !w.deleted && w.value != nil {
				var colID uint32
				var err error
				rowKeyBuf, colID, err = rowvalue.WriteRowKeyFromCellKey(rowKeyBuf, []byte(k))
				if err != nil {
					return err
				}
				if cellMap == nil {
					cellMap = map[string][]CellPut{}
				}
				rk := string(rowKeyBuf)
				cellMap[rk] = append(cellMap[rk], CellPut{ColumnID: ids.ColumnID(colID), Payload: w.value})
			}
			b.acct.Unwrite([]byte(k), w.value)
			delete(b.writes, k)
		}
		for _, k := range b.bitmapKeys(s) {
			b.acct.UnwriteOfSize([]byte(k), bitmap.ChunkBitmapEncodedBytes)
			delete(b.bitmaps, k)
		}
		b.bitmapOrder.remove(s)
	}
	if len(cellMap) > 0 {
		for i := range changes {
			if cells, ok := cellMap[string(changes[i].Key)]; ok {
				changes[i].Cells = cells
			}
		}
	}
	b.order = keyOrder{base: slices.Sorted(maps.Keys(b.writes))}
	return nil
}

// rebuilt is the RowWriter of the writes that a Builder builds again into the
// buffer b. It preserves each change's batch step index across rebuild rounds.
type rebuilt struct {
	b           *buffer
	touched     map[catalog.ObjectID]bool
	probes      *[]rebuildProbe
	steps       map[string]opt.Val[int]
	originSteps map[string]opt.Val[int]
}

func newRebuilt(b *buffer, touched map[catalog.ObjectID]bool, probes *[]rebuildProbe, changes []RowChange) *rebuilt {
	r := &rebuilt{b: b, touched: touched, probes: probes}
	for _, ch := range changes {
		if !ch.Step.IsSome() {
			continue
		}
		if r.steps == nil {
			r.steps = make(map[string]opt.Val[int], len(changes))
		}
		r.steps[string(ch.Key)] = ch.Step
		if ch.Origin != nil {
			if r.originSteps == nil {
				r.originSteps = make(map[string]opt.Val[int])
			}
			r.originSteps[string(ch.Origin)] = ch.Step
		}
	}
	return r
}

func (r *rebuilt) stepOf(key []byte, rows Rows) opt.Val[int] {
	if s, ok := r.steps[string(key)]; ok {
		return s
	}
	if from := rows.From(); from != nil {
		if s, ok := r.originSteps[string(from)]; ok {
			return s
		}
	}
	return opt.None[int]()
}

func (r *rebuilt) IsDropped(key []byte) bool { return r.b.dropped(key) }

func (r *rebuilt) TouchesTable(id catalog.ObjectID) bool { return r.touched[id] }

func (r *rebuilt) Put(key, value []byte) error { return r.b.put(key, value) }
func (r *rebuilt) Delete(key []byte) error     { return r.b.del(key) }

func (r *rebuilt) PutRow(key, value []byte, rows Rows) error {
	return r.b.set(key, write{value: value, rows: rows, origin: rows.From(), step: r.stepOf(key, rows)})
}

func (r *rebuilt) DeleteRow(key []byte, rows Rows) error {
	return r.b.set(key, write{deleted: true, rows: rows, origin: rows.From(), step: r.stepOf(key, rows)})
}

func (r *rebuilt) SetBitmapBit(chunkKey []byte, offset uint16) error {
	return r.b.editBitmap(chunkKey, offset, true)
}

func (r *rebuilt) ClearBitmapBit(chunkKey []byte, offset uint16) error {
	return r.b.editBitmap(chunkKey, offset, false)
}

func (r *rebuilt) RecordRebuildRead(src catalog.ReadSource, rng commitrequest.Range, step opt.Val[int]) error {
	if err := r.b.acct.ReadRange(rng.Lower, rng.Upper); err != nil {
		return err
	}
	rr := rebuildRead{size: account.RangeReadSize(rng.Lower, rng.Upper), step: step}
	if src != nil {
		rr.name, rr.named = src.ReadName(), true
	}
	*r.probes = append(*r.probes, rebuildProbe{rng: rng, read: rr})
	return nil
}

// survivingMarks returns marks without the marks of the counters that the
// catalog c does not keep: of an AUTO_INCREMENT column that c does not have,
// and of the row IDs of a table that has no row IDs in c, as b tells. A change of the definition deleted such a counter, and a
// mark would write it again.
func survivingMarks(c catalog.Reader, b Builder, marks []commitrequest.Mark) ([]commitrequest.Mark, error) {
	out := marks[:0:0]
	for _, m := range marks {
		kind, id, ok := keyspace.GroupID(m.Key)
		if !ok || !catalog.IsCounterKind(kind) {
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

// survivingRaises returns the raises of raises whose counters marks still
// writes, after survivingMarks dropped the marks of the counters that the
// catalog does not keep.
func survivingRaises(raises []commitrequest.CounterRaise, marks []commitrequest.Mark) []commitrequest.CounterRaise {
	out := raises[:0:0]
	for _, r := range raises {
		if slices.ContainsFunc(marks, func(m commitrequest.Mark) bool { return bytes.Equal(m.Key, r.Key) }) {
			out = append(out, r)
		}
	}
	return out
}
