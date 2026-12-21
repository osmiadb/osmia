package codec

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// KeyRead is the source of a read of the key k of a table: the read that a
// write makes of the key of its row, or of the entries of a unique constraint
// with the values of its row, to find that no other row has them. Its name
// has every column of the key, and no path: EXPLAIN shows no row for it.
type KeyRead struct {
	def       *catalog.Table
	name      string
	nameIdent dberr.Ident
	key       catalog.Key
}

// KeyOf returns the source of a read of the key k of t.
func KeyOf(t Table, k catalog.Key) KeyRead {
	return KeyRead{def: t.Def, name: t.Name, nameIdent: t.NameIdent, key: k}
}

// ReadName returns the catalog read name of r.
func (r KeyRead) ReadName() catalog.ReadName {
	n := catalog.ReadName{ObjectType: catalog.ObjectTable, FullIdent: r.nameIdent}
	n.Schema, n.Object = catalog.SplitName(r.name)
	n.KeyType, n.KeyName, n.RangeColumns = catalog.KeyName(r.def, r.key, -1)
	n.KeyNameIdent, n.RangeColumnIdents = catalog.KeyNameIdent(r.def, r.key, -1)
	return n
}
