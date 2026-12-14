package catalog

import (
	"cmp"
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// TableRef is a table as one statement reads and writes it: the definition
// and the name that the statement resolved, and the tenant of its
// transaction.
type TableRef struct {
	// Def is the definition of the table. It can be shared, so no user of a
	// TableRef changes it.
	Def *Table
	// Name is the name of the table with its namespace, for the errors.
	Name string
	// Tenant is the tenant ID of the transaction of the statement, or the
	// zero ID when the transaction has none. In a table with a tenant
	// column, the statement reads and writes only the rows of Tenant, and
	// with the zero ID the rows of every tenant. A table without a tenant
	// column has no tenants, so the statement reads and writes each of its
	// rows.
	Tenant tenant.Key
	// Links holds what the checks of the links of a write to the table
	// read, or nil for a statement that only reads the table, or whose
	// table has no link and is the target of none.
	Links *Links
}

// EveryTenant reports whether the statement reads the rows of every tenant
// of t: t has a tenant column, and the request has no tenant, which a CROSS
// TENANT query is. The key
// of a row has the tenant ID before the primary key, so these rows are not in
// the order of the primary key, and a range of the primary key is no range
// of their keys.
func (t TableRef) EveryTenant() bool { return t.Def.HasTenant() && t.Tenant == tenant.Key{} }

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
// whose primary key the constituent columns at positions Columns match.
type TableTarget struct {
	Link    Link
	Columns []int
	Def     *Table
	Name    string
}

// TableIncoming is a table-level LINK of child table Def (qualified Name) that
// points to a parent table.
type TableIncoming struct {
	Def     *Table
	Name    string
	Link    Link
	Columns []int
}

// LinkName returns the canonical name of the link, the column, the index,
// or the constraint name of the table table, whose name has its namespace,
// as the errors give it: "<namespace>.<table>.<name>".
func LinkName(table, name string) string { return table + "." + name }

// ReadName returns the name of the read of the check of the target of a
// table-level LINK: the primary key of the target table.
func (t *TableTarget) ReadName() ReadName {
	n := ReadName{ObjectType: ObjectTable}
	n.Schema, n.Object = SplitName(t.Name)
	n.KeyType, n.KeyName, n.RangeColumns = KeyName(t.Def, Key{Kind: PrimaryKeyKind}, -1)
	return n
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
	for _, pos := range in.Columns {
		if c := in.Def.Columns[pos]; !in.Def.HasTenant() || c.ID != in.Def.TenantColumn {
			cols = append(cols, c.Name)
		}
	}
	n := ReadName{ObjectType: ObjectTable, KeyType: KeyTypePrimaryKey, RangeColumns: cols}
	n.Schema, n.Object = SplitName(in.Name)
	return n
}

// ColumnReadName returns the name of the read of the check of in by the
// column at the position pos of the child table: of the primary key when
// isPK is true, and of the index of the column otherwise.
func (in *TableIncoming) ColumnReadName(pos int, isPK bool) ReadName {
	col := in.Def.Columns[pos].Name
	n := ReadName{ObjectType: ObjectTable, KeyType: KeyTypeIndex, KeyName: col, RangeColumns: []string{col}}
	if isPK {
		n.KeyType, n.KeyName = KeyTypePrimaryKey, ""
	}
	n.Schema, n.Object = SplitName(in.Name)
	return n
}

// StreamRef is a Stream as one statement reads or writes it.
type StreamRef struct {
	// Def is the definition of the Stream. It can be shared, so no user of
	// it changes it.
	Def *Stream
	// Name is the name of the Stream with its namespace, for the errors.
	Name string
	// Tenant is the tenant ID of the transaction of the statement, or the
	// zero ID when the transaction has none. With a tenant ID, the
	// statement reads and writes the events of that tenant alone. Without
	// one, it reads and writes the events with no tenant, unless Every is
	// true.
	Tenant tenant.Key
	// Every is true when the statement reads the events of every tenant: a
	// CROSS TENANT query.
	Every bool
}

// DeadLetters is the DLQ of one Consumer, as one statement reads it.
type DeadLetters struct {
	// Consumer is the definition of the Consumer. It can be shared, so the
	// package does not change it.
	Consumer *Consumer
}
