package catalog

import (
	"cmp"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// TableRef is a table as one statement reads and writes it: the definition
// and the name that the statement resolved. It holds no tenant: a bound
// statement serves the requests of every tenant, and its run gives the
// tenant of its transaction.
type TableRef struct {
	// Def is the definition of the table. It can be shared, so no user of a
	// TableRef changes it.
	Def *Table
	// Name is the name of the table with its namespace, for the errors.
	// NameIdent carries the validated name for errors and logs.
	Name      string
	NameIdent dberr.Ident
	// Links holds what the checks of the links of a write to the table
	// read, or nil for a statement that only reads the table, or whose
	// table has no link and is the target of none.
	Links *Links
}

// TableDefinition is the definition of a table that a statement writes, with the
// name of the table and its namespace.
type TableDefinition struct {
	Def  *Table
	Name string
}

// Definition is the definition of an object of any kind that a statement
// writes, with the name of the object and its namespace.
type Definition struct {
	Def  Descriptor
	Name string
}

// Links holds what the checks of the links of a write to a table read: the
// targets of the links of the table, and the links that point to the
// table. bind fills it for a statement that writes the table.
type Links struct {
	// TableTargets holds the target of each table-level LINK of the table.
	TableTargets []TableTarget
	// TableIncoming holds each table-level LINK that points to the table.
	TableIncoming []TableIncoming
}

// TableTarget is the target of a table-level LINK of a table: the target table
// whose key that the link names (Link.TargetUnique) the constituent columns at
// positions Columns match.
type TableTarget struct {
	Link      Link
	Columns   []int
	Def       *Table
	Name      string
	NameIdent dberr.Ident
}

// TableIncoming is a table-level LINK of child table Def (qualified Name) that
// points to a parent table. Key holds the positions in the parent table of the
// columns of the key that the link names, in their order.
type TableIncoming struct {
	Def       *Table
	Name      string
	NameIdent dberr.Ident
	Link      Link
	Columns   []int
	Key       []int
}

// Touches reports whether a write of the columns at the positions written of
// the parent table can change the key of a row that in names. A write never
// changes the primary key in place: a link to it is touched only when the
// write removes the row.
func (in *TableIncoming) Touches(written []int) bool {
	return in.Link.TargetUnique != 0 && slices.ContainsFunc(in.Key, func(pos int) bool { return slices.Contains(written, pos) })
}

// LinkName returns the canonical name of the link, the column, the index,
// or the constraint name of the table table, whose name has its namespace,
// as the errors give it: "<namespace>.<table>.<name>".
func LinkName(table, name string) string { return table + "." + name }

// ReadName returns the name of the read of the check of the target of a
// table-level LINK: the key of the target table that the link names.
func (t *TableTarget) ReadName() ReadName {
	n := ReadName{ObjectType: ObjectTable}
	n.Schema, n.Object = SplitName(t.Name)
	n.SchemaIdent, n.ObjectIdent = splitIdent(t.Name)
	n.KeyType, n.KeyName, n.RangeColumns = KeyName(t.Def, t.Link.TargetKeyOf(), -1)
	n.KeyNameIdent, n.RangeColumnIdents = KeyNameIdent(t.Def, t.Link.TargetKeyOf(), -1)
	return n
}

// TargetKeyOf returns the key of the target of l that l names: the primary
// key, or the UNIQUE constraint TargetUnique.
func (l Link) TargetKeyOf() Key {
	if l.TargetUnique == 0 {
		return Key{Kind: PrimaryKeyKind}
	}
	return Key{Kind: UniqueKeyKind, ID: uint32(l.TargetUnique)}
}

// ReadNames returns the EXPLAIN / OCC read names for checking an incoming
// ENFORCED table-level LINK on parent DELETE. The tenant column of the child
// table is in no read name, because the check reads one tenant:
//   - a single PRIMARY_KEY read (range_columns = the other constituent
//     columns) when the link is covered by the child table's primary key;
//   - otherwise, PRIMARY_KEY first for any constituent that is the sole column
//     of a 1-column PK, followed by INDEX reads for the remaining constituent
//     columns ordered by key_name (column name) in UTF-8 byte order.
func (in *TableIncoming) ReadNames() []ReadName {
	if in.Def.LinkCoveredByKey(in.Link) {
		return []ReadName{in.PKPrefixReadName()}
	}
	var pk []ReadName
	var idx []ReadName
	solePK := ColumnID(0)
	if len(in.Def.PrimaryKey.Columns) == 1 {
		solePK = in.Def.PrimaryKey.Columns[0]
	}
	for _, pos := range in.Columns {
		if in.Def.HasTenant() && in.Def.Columns[pos].ID == in.Def.TenantColumn {
			continue
		}
		if in.Def.Columns[pos].ID == solePK {
			pk = append(pk, in.ColumnReadName(pos, true))
		} else {
			idx = append(idx, in.ColumnReadName(pos, false))
		}
	}
	slices.SortFunc(idx, func(a, b ReadName) int { return cmp.Compare(a.KeyName, b.KeyName) })
	return append(pk, idx...)
}

// PKPrefixReadName returns the name of the read of the check of in when the
// link is covered by the primary key of the child table: one read of the
// primary key, narrowed by the columns of the link other than the tenant
// column.
func (in *TableIncoming) PKPrefixReadName() ReadName {
	var cols []string
	var colIdents []dberr.Ident
	for _, pos := range in.Columns {
		if c := in.Def.Columns[pos]; !in.Def.HasTenant() || c.ID != in.Def.TenantColumn {
			cols = append(cols, c.Name)
			colIdents = append(colIdents, dberr.IdentOf(c))
		}
	}
	n := ReadName{ObjectType: ObjectTable, KeyType: KeyTypePrimaryKey, RangeColumns: cols, RangeColumnIdents: colIdents}
	n.Schema, n.Object = SplitName(in.Name)
	n.SchemaIdent, n.ObjectIdent = splitIdent(in.Name)
	return n
}

// ColumnReadName returns the name of the read of the check of in by the
// column at the position pos of the child table: of the primary key when
// isPK is true, and of the index of the column otherwise.
func (in *TableIncoming) ColumnReadName(pos int, isPK bool) ReadName {
	col := in.Def.Columns[pos]
	colID := dberr.IdentOf(col)
	n := ReadName{ObjectType: ObjectTable, KeyType: KeyTypeIndex, KeyName: col.Name, KeyNameIdent: colID, RangeColumns: []string{col.Name}, RangeColumnIdents: []dberr.Ident{colID}}
	if isPK {
		n.KeyType, n.KeyName, n.KeyNameIdent = KeyTypePrimaryKey, "", dberr.Ident{}
	}
	n.Schema, n.Object = SplitName(in.Name)
	n.SchemaIdent, n.ObjectIdent = splitIdent(in.Name)
	return n
}

func splitIdent(full string) (schema, object dberr.Ident) {
	s, o := SplitName(full)
	if sv, err := types.ParseName("schema", s); err == nil {
		schema = dberr.IdentOf(sv)
	}
	if ov, err := types.ParseName("object", o); err == nil {
		object = dberr.IdentOf(ov)
	}
	return schema, object
}

// StreamRef is a Stream or a Queue as one statement reads or writes its
// events.
type StreamRef struct {
	// Kind is KindStream or KindQueue, and ID the object ID of the object.
	// It is KindConsumer for the events that a statement writes to the DLQ
	// of a Consumer, with the ID of its Stream: the errors of the events
	// then name the Consumer.
	Kind ObjectKind
	ID   ObjectID
	// Events is the definition of the events of the object. It can be
	// shared, so no user of it changes it.
	Events *EventSchema
	// Name is the name of the object with its namespace, for the errors.
	// NameIdent carries the validated name for errors and logs.
	Name      string
	NameIdent dberr.Ident
	// Tenant is the tenant ID of the transaction of the statement, or the
	// zero ID when the transaction has none. With a tenant ID, the
	// statement reads and writes the events of that tenant alone. Without
	// one, it reads and writes the events with no tenant, unless Every is
	// true. A bound statement leaves it zero, as it serves the requests of
	// every tenant: the run of the statement sets it.
	Tenant tenant.Key
	// Every is true when the statement reads the events of every tenant: a
	// CROSS TENANT query.
	Every bool
}

// ObjectType returns the type of the object of s, as an error names it:
// STREAM, QUEUE, CONSUMER, or SCHEDULE.
func (s StreamRef) ObjectType() string { return s.Kind.ObjectType() }

// DeadLetters is the DLQ of one Consumer, one Queue, or one Schedule, as
// one statement reads it.
type DeadLetters struct {
	// Kind is KindConsumer, KindQueue, or KindSchedule, ID the object ID of
	// the Consumer, the Queue, or the Schedule, and EventsObjectID the object
	// ID of the object of its events: the Stream of a Consumer, and the
	// Queue or the Schedule itself.
	Kind           ObjectKind
	ID             ObjectID
	EventsObjectID ObjectID
	// Events is the definition of the events of the Stream or the Queue. It
	// can be shared, so the package does not change it.
	Events *EventSchema
}

// EventIndex is an index of the events of a Stream or a Queue that a read of
// its visible or its scheduled events takes.
type EventIndex uint8

// The indexes of the events.
const (
	// IndexEventSeq is the index by sequence number, of the visible events
	// and of the scheduled events.
	IndexEventSeq EventIndex = iota
	// IndexEmittedAt is the index by emitted_at, of the visible events and
	// of the scheduled events.
	IndexEmittedAt
	// IndexVisibleAt is the index of the scheduled events by visible_at.
	IndexVisibleAt
	// IndexEventName is the index of the scheduled events by name, and
	// IndexEventID the index of the scheduled events by event ID. A read of
	// each takes one key.
	IndexEventName
	IndexEventID
)
