package checkcore

import (
	"bytes"
	"cmp"
	"strings"

	"github.com/osmiadb/osmia/internal/format/keyspace"
)

// CompareTenant orders tenants with no tenant first, then by tenant type ID,
// and then by tenant ID.
func CompareTenant(a, b keyspace.Tenant) int {
	ia, ha := a.ID()
	ib, hb := b.ID()
	if ha != hb {
		if !ha {
			return -1
		}
		return 1
	}
	return cmp.Or(cmp.Compare(a.TypeID(), b.TypeID()), strings.Compare(ia, ib))
}

// CompareEventID orders 16-byte event IDs lexicographically.
func CompareEventID(a, b [16]byte) int {
	return bytes.Compare(a[:], b[:])
}
