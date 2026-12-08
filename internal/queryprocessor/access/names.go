package access

import (
	"cmp"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
)

// A read of a statement has a name, which the record of the reads of the
// transaction keeps, so that a conflict names the read that a later commit
// wrote into. The name has the items of the row of EXPLAIN that shows the
// read. The functions of this file give the names of the reads that the
// package makes for a write and for the checks of links, and the parts of
// a name that every read of a key shares, so that EXPLAIN and a conflict
// name a read alike.

// The kinds of the keys that a read uses, as EXPLAIN shows them.
const (
	KeyTypePrimaryKey = "PRIMARY_KEY"
	KeyTypeUnique     = "UNIQUE"
	KeyTypeIndex      = "INDEX"
	KeyTypeRef        = "REF"
	KeyTypeTimeIndex  = "TIME_INDEX"
)

// KeyName returns the kind of the key k of the table def, as EXPLAIN shows
// it, the name of the key, and the names of its first n columns, or of all
// its columns when n is negative. The name of the primary key is empty, and
// the name of the key of a REF column is the name of the column. It returns
// no kind when def has no such key.
func KeyName(def *catalog.Table, k Key, n int) (kind, name string, columns []string) {
	var ids []catalog.ColumnID
	switch k.Kind {
	case PrimaryKey:
		kind, ids = KeyTypePrimaryKey, def.PrimaryKey.Columns
	case UniqueKey:
		for _, u := range def.Uniques {
			if uint32(u.ID) == k.ID {
				kind, name, ids = KeyTypeUnique, u.Name, u.Columns
			}
		}
	case IndexKey:
		for _, ix := range def.Indexes {
			if uint32(ix.ID) == k.ID {
				kind, ids = KeyTypeIndex, []catalog.ColumnID{ix.Column}
				name = columnName(def, ix.Column)
			}
		}
	case RefKey:
		for _, r := range def.RefKeys {
			if uint32(r.ID) == k.ID {
				kind, ids = KeyTypeRef, []catalog.ColumnID{r.Column}
				name = columnName(def, r.Column)
			}
		}
	case TimeIndexKey:
		if def.AppendOnly {
			kind, ids = KeyTypeTimeIndex, []catalog.ColumnID{def.TimeIndexColumn}
		}
	}
	if n < 0 || n > len(ids) {
		n = len(ids)
	}
	if n > 0 {
		columns = make([]string, n)
		for i, id := range ids[:n] {
			columns[i] = columnName(def, id)
		}
	}
	return kind, name, columns
}

// columnName returns the name of the column id of def, or "" when def has
// no such column.
func columnName(def *catalog.Table, id catalog.ColumnID) string {
	if pos, found := def.ColumnIndex(id); found {
		return def.Columns[pos].Name
	}
	return ""
}

// SplitName returns the name of the namespace and the name of the object of
// full, the name of an object with its namespace. A name has no ".", so the
// last "." ends the name of the namespace.
func SplitName(full string) (schema, object string) {
	if i := strings.LastIndexByte(full, '.'); i >= 0 {
		return full[:i], full[i+1:]
	}
	return catalog.PublicName, full
}

// unnamed returns the reads of tx with no source, as the statements that
// change the definitions read the catalog.
func unnamed(tx Txn) catalog.Get {
	return func(key []byte) ([]byte, bool, error) { return tx.Get(nil, key) }
}

// keyRead is the source of a read of the key k of a table: the read that a
// write makes of the key of its row, or of the entries of a unique
// constraint with the values of its row, to find that no other row has
// them. The table has the definition def and the name name, with its
// namespace. Its name has every column of the key, and no path: EXPLAIN shows
// no row for it.
type keyRead struct {
	def  *catalog.Table
	name string
	key  Key
}

// keyOf returns the source of a read of the key k of t.
func keyOf(t Table, k Key) keyRead { return keyRead{def: t.Def, name: t.Name, key: k} }

func (r keyRead) ReadName() txn.ReadName {
	n := txn.ReadName{}
	n.Schema, n.Object = SplitName(r.name)
	n.KeyType, n.KeyName, n.RangeColumns = KeyName(r.def, r.key, -1)
	return n
}

// ReadName returns the name of the read of the check of the target of a
// link: the key of the row that a value of the link names.
func (t *Target) ReadName() txn.ReadName {
	n := txn.ReadName{KeyType: KeyTypePrimaryKey}
	n.Schema, n.Object = SplitName(t.Name)
	if len(t.Def.PrimaryKey.Columns) > 0 {
		n.RangeColumns = []string{columnName(t.Def, t.Def.PrimaryKey.Columns[0])}
	}
	return n
}

// ReadName returns the name of the read of the check of a link that points
// to a table: the range of the rows whose value of the link names a row
// that the statement took away. The rows of a table whose primary key
// begins with the link are a range of its primary key.
func (in *Incoming) ReadName() txn.ReadName {
	col := in.Def.Columns[in.Column]
	n := txn.ReadName{KeyType: KeyTypeRef, KeyName: col.Name, RangeColumns: []string{col.Name}}
	if in.Def.KeyLeads(col.ID) {
		n.KeyType, n.KeyName = KeyTypePrimaryKey, ""
	}
	n.Schema, n.Object = SplitName(in.Name)
	return n
}

// ReadName returns the name of the read of the check of the target of a
// table-level LINK: the primary key of the target table.
func (t *TableTarget) ReadName() txn.ReadName {
	n := txn.ReadName{}
	n.Schema, n.Object = SplitName(t.Name)
	n.KeyType, n.KeyName, n.RangeColumns = KeyName(t.Def, Key{Kind: PrimaryKey}, -1)
	return n
}

// ReadNames returns the EXPLAIN / OCC read names for checking an incoming
// table-level LINK on parent DELETE or PK-updating UPDATE:
//   - a single PRIMARY_KEY read (range_columns = link constituent columns) when
//     the link matches a prefix of the child table's primary key;
//   - otherwise, PRIMARY_KEY first for any constituent that is the sole column
//     of a 1-column PK, followed by INDEX reads for the remaining constituent
//     columns ordered by key_name (column name) in UTF-8 byte order.
func (in *TableIncoming) ReadNames() []txn.ReadName {
	if in.Def.LinkMatchesPKPrefix(in.Link) {
		return []txn.ReadName{in.pkPrefixReadName()}
	}
	var pk []txn.ReadName
	var idx []txn.ReadName
	solePK := catalog.ColumnID(0)
	if len(in.Def.PrimaryKey.Columns) == 1 {
		solePK = in.Def.PrimaryKey.Columns[0]
	}
	for _, pos := range in.Columns {
		if in.Def.Columns[pos].ID == solePK {
			pk = append(pk, in.columnReadName(pos, true))
		} else {
			idx = append(idx, in.columnReadName(pos, false))
		}
	}
	slices.SortFunc(idx, func(a, b txn.ReadName) int { return cmp.Compare(a.KeyName, b.KeyName) })
	return append(pk, idx...)
}

func (in *TableIncoming) pkPrefixReadName() txn.ReadName {
	cols := make([]string, len(in.Columns))
	for i, pos := range in.Columns {
		cols[i] = in.Def.Columns[pos].Name
	}
	n := txn.ReadName{KeyType: KeyTypePrimaryKey, RangeColumns: cols}
	n.Schema, n.Object = SplitName(in.Name)
	return n
}

func (in *TableIncoming) columnReadName(pos int, isPK bool) txn.ReadName {
	col := in.Def.Columns[pos].Name
	n := txn.ReadName{KeyType: KeyTypeIndex, KeyName: col, RangeColumns: []string{col}}
	if isPK {
		n.KeyType, n.KeyName = KeyTypePrimaryKey, ""
	}
	n.Schema, n.Object = SplitName(in.Name)
	return n
}
