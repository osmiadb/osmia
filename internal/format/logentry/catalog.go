package logentry

import (
	"bytes"

	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// ChangesCatalog reports whether m writes or deletes a key of a kind whose
// keys are a part of the catalog, as the definition file of the keys gives
// the kinds. It looks only at the kinds of the keys, and decodes no value.
//
// The catalog version of a state is the LSN of the last entry with such a
// mutation. The Query Processor, which tells the Adjudicator that its entry
// changes the catalog, and the State Machine, which keeps the catalog
// version, both decide it with this function, so they agree.
//
// A TableDeleteRange changes the catalog when its range holds a key of such
// a kind: the range overlaps the keys from the tag of the kind up to its end.
func ChangesCatalog(m Mutation) bool {
	switch m := m.(type) {
	case TablePut:
		return catalogKey(m.Key)
	case TableDelete:
		return catalogKey(m.Key)
	case TableDeleteRange:
		for _, k := range keys.Kinds() {
			if k.Catalog() && bytes.Compare(m.Lower, k.End()) < 0 && bytes.Compare(k.Tag(), m.Upper) < 0 {
				return true
			}
		}
	case StreamAppend, StreamDelete, ColumnarAppend, ColumnarDelete, ExpireColumnarParts, ColumnarAlterTable:
	}
	return false
}

// catalogKey reports whether key is a key of a kind of the catalog.
func catalogKey(key []byte) bool {
	k, found := keys.KindOf(key)
	return found && k.Catalog()
}
