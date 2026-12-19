package access

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// A read of a statement has a name, which the record of the reads of the
// transaction keeps, so that a conflict names the read that a later commit
// wrote into. The name has the items of the row of EXPLAIN that shows the
// read. This file gives the names of the reads of the keys that the
// package makes for a write. They take the parts of a name that every read
// of a key shares from catalog, so that EXPLAIN and a conflict name a read
// alike.

// keyRead is the source of a read of the key k of a table: the read that a
// write makes of the key of its row, or of the entries of a unique
// constraint with the values of its row, to find that no other row has
// them. The table has the definition def and the name name, with its
// namespace. Its name has every column of the key, and no path: EXPLAIN shows
// no row for it.
type keyRead struct {
	def       *catalog.Table
	name      string
	nameIdent dberr.Ident
	key       catalog.Key
}

// keyOf returns the source of a read of the key k of t.
func keyOf(t Table, k catalog.Key) keyRead {
	return keyRead{def: t.Def, name: t.Name, nameIdent: t.NameIdent, key: k}
}

func (r keyRead) ReadName() catalog.ReadName {
	n := catalog.ReadName{ObjectType: catalog.ObjectTable, FullIdent: r.nameIdent}
	n.Schema, n.Object = catalog.SplitName(r.name)
	n.KeyType, n.KeyName, n.RangeColumns = catalog.KeyName(r.def, r.key, -1)
	n.KeyNameIdent, n.RangeColumnIdents = catalog.KeyNameIdent(r.def, r.key, -1)
	return n
}
