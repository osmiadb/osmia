package catalog

import (
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
)

// The kinds of the keys that a read uses, as EXPLAIN shows them.
const (
	KeyTypePrimaryKey = "PRIMARY_KEY"
	KeyTypeUnique     = "UNIQUE"
	KeyTypeIndex      = "INDEX"
	// KeyTypeEventSeq is the key of the events of a Stream, in the order of
	// their sequence numbers or of their times.
	KeyTypeEventSeq = "EVENT_SEQ"
	// KeyTypeVisibleAt is the key of the scheduled events of a Stream.
	KeyTypeVisibleAt = "VISIBLE_AT"
	// KeyTypeDeadLetteredAt is the key of the DLQ of a Consumer.
	KeyTypeDeadLetteredAt = "DEAD_LETTERED_AT"
	// KeyTypeOrderingKey and KeyTypeDeliveryState are the keys of the
	// unsettled events of a Consumer or a Queue by ordering key and by the
	// state of their delivery. A read of the unsettled events by sequence
	// number has the key KeyTypeEventSeq.
	KeyTypeOrderingKey   = "ORDERING_KEY"
	KeyTypeDeliveryState = "DELIVERY_STATE"
)

// KeyName returns the kind of the key k of the table def, as EXPLAIN shows
// it, the name of the key, and the names of its first n columns, or of all
// its columns when n is negative. The name of the primary key is empty. It
// returns no kind when def has no such key.
func KeyName(def *Table, k Key, n int) (kind, name string, columns []string) {
	var ids []ColumnID
	switch k.Kind {
	case PrimaryKeyKind:
		kind, ids = KeyTypePrimaryKey, def.PrimaryKey.Columns
	case UniqueKeyKind:
		for _, u := range def.Uniques {
			if uint32(u.ID) == k.ID {
				kind, name, ids = KeyTypeUnique, u.Name, u.Columns
			}
		}
	case IndexKeyKind:
		for _, ix := range def.Indexes {
			if uint32(ix.ID) == k.ID {
				kind, ids = KeyTypeIndex, []ColumnID{ix.Column}
				name = columnName(def, ix.Column)
			}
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

// KeyNameIdent returns the validated identifiers for the key name and the
// first n range columns of key k of table def (or all columns when n < 0).
func KeyNameIdent(def *Table, k Key, n int) (name dberr.Ident, columns []dberr.Ident) {
	var ids []ColumnID
	switch k.Kind {
	case PrimaryKeyKind:
		ids = def.PrimaryKey.Columns
	case UniqueKeyKind:
		for _, u := range def.Uniques {
			if uint32(u.ID) == k.ID {
				name, ids = dberr.IdentOf(u), u.Columns
			}
		}
	case IndexKeyKind:
		for _, ix := range def.Indexes {
			if uint32(ix.ID) == k.ID {
				ids = []ColumnID{ix.Column}
				if pos, found := def.ColumnIndex(ix.Column); found {
					name = dberr.IdentOf(def.Columns[pos])
				}
			}
		}
	}
	if n < 0 || n > len(ids) {
		n = len(ids)
	}
	if n > 0 {
		columns = make([]dberr.Ident, n)
		for i, id := range ids[:n] {
			if pos, found := def.ColumnIndex(id); found {
				columns[i] = dberr.IdentOf(def.Columns[pos])
			}
		}
	}
	return name, columns
}

// columnName returns the name of the column id of def, or "" when def has
// no such column.
func columnName(def *Table, id ColumnID) string {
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
	return PublicName, full
}

// KeyKind is the kind of a key of a table that a scan reads with.
type KeyKind uint8

// The kinds of the keys.
const (
	// PrimaryKeyKind is the primary key of the table.
	PrimaryKeyKind KeyKind = iota
	// UniqueKeyKind is a unique constraint of the table.
	UniqueKeyKind
	// IndexKeyKind is an index of the table.
	IndexKeyKind
)

// Key is a key of a table that a scan reads the rows with. ID is the ID of
// the unique constraint or of the index, and 0 for the primary key. The zero
// Key is the primary key.
type Key struct {
	Kind KeyKind
	ID   uint32
}

// HasRowIDs reports whether def gives each row an internal row ID: the
// prefix of the value of the row, the row ID counter of each tenant, and
// the row ID map. Every table that is not SHARED has row IDs, and so does a
// SHARED table with an INDEX (<col>).
func HasRowIDs(def *Table) bool {
	return !def.Shared || HasBitmapIndexes(def)
}

// HasBitmapIndexes reports whether def has single-column bitmap indexes: an
// INDEX (<col>). A table with bitmap indexes has row IDs.
func HasBitmapIndexes(def *Table) bool {
	return len(def.Indexes) > 0
}
