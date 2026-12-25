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
	// KeyTypeCompletedAt is the key of completed_events() of a Consumer, a
	// Queue, or a Schedule, ordered by (_completed_at, _event_id).
	KeyTypeCompletedAt = "COMPLETED_AT"
)

// KeyName returns the kind of the key k of the table def, as EXPLAIN shows
// it, the name of the key, and the names of its first n columns, or of all
// its columns when n is negative. The name of the primary key is empty. It
// returns no kind when def has no such key.
func KeyName(def *Table, k Key, n int) (kind, name string, columns []string) {
	var ids []ColumnID
	switch k.kind {
	case PrimaryKeyKind:
		kind, ids = KeyTypePrimaryKey, def.PrimaryKey.Columns
	case UniqueKeyKind:
		for _, u := range def.Uniques {
			if u.Stage == StagePublic && u.ID == k.constraint {
				kind, name, ids = KeyTypeUnique, u.Name, u.Columns
			}
		}
	case IndexKeyKind:
		for _, ix := range def.Indexes {
			if ix.Stage == StagePublic && ix.ID == k.index {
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
	switch k.kind {
	case PrimaryKeyKind:
		ids = def.PrimaryKey.Columns
	case UniqueKeyKind:
		for _, u := range def.Uniques {
			if u.Stage == StagePublic && u.ID == k.constraint {
				name, ids = dberr.IdentOf(u), u.Columns
			}
		}
	case IndexKeyKind:
		for _, ix := range def.Indexes {
			if ix.Stage == StagePublic && ix.ID == k.index {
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

// Key is a key of a table that a scan reads the rows with. Construct it with
// PKKey, UniqueKey, or IndexKey; the zero Key is the primary key.
type Key struct {
	kind       KeyKind
	constraint ConstraintID
	index      IndexID
}

// PKKey returns the primary key.
func PKKey() Key { return Key{kind: PrimaryKeyKind} }

// UniqueKey returns the key for the unique constraint id.
func UniqueKey(id ConstraintID) Key { return Key{kind: UniqueKeyKind, constraint: id} }

// IndexKey returns the key for the single-column index id.
func IndexKey(id IndexID) Key { return Key{kind: IndexKeyKind, index: id} }

// Kind returns the kind of k.
func (k Key) Kind() KeyKind { return k.kind }

// Unique returns the constraint ID of k when k is a unique constraint key.
func (k Key) Unique() (ConstraintID, bool) { return k.constraint, k.kind == UniqueKeyKind }

// Index returns the index ID of k when k is a single-column index key.
func (k Key) Index() (IndexID, bool) { return k.index, k.kind == IndexKeyKind }

// HasRowIDs reports whether def gives each row an internal row ID: the
// prefix of the value of the row, the row ID counter of each tenant, and
// the row ID map. Every table that is not SHARED has row IDs, and so does a
// SHARED table with an INDEX (<col>).
func HasRowIDs(def *Table) bool {
	return !def.Shared || HasMaintenanceBitmapIndexes(def)
}

// HasMaintenanceBitmapIndexes reports whether def has single-column bitmap
// indexes in any stage, including non-public indexes maintained by writes.
// Read paths must call HasPublicBitmapIndexes instead.
func HasMaintenanceBitmapIndexes(def *Table) bool {
	return len(def.Indexes) > 0
}

// HasPublicBitmapIndexes reports whether def has at least one single-column
// bitmap index in StagePublic.
func HasPublicBitmapIndexes(def *Table) bool {
	for _, ix := range def.Indexes {
		if ix.Stage == StagePublic {
			return true
		}
	}
	return false
}
