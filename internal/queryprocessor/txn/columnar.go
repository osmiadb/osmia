package txn

import (
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
)

// Columnar returns the columnar projection of the state that t reads, and
// false when its snapshot has none. It fails when t failed before, its
// request context ended, or its snapshot expired.
func (t *Tx) Columnar() (Columnar, bool, error) {
	s, err := t.snaps.Live()
	if err != nil {
		return nil, false, err
	}
	if _, ok := s.Columnar(); !ok {
		return nil, false, nil
	}
	return t, true, nil
}

// ColumnarView returns the projection of the snapshot that t reads, which
// holds the rows of the tenant kt of the table tableID, and false when the
// snapshot has none, when the table is SHARED, or when t wrote a key of the
// catalog: the statements of t then read tables whose definitions can
// differ from the definitions of the projection.
func (t *Tx) ColumnarView(tableID ids.ObjectID, kt keyspace.Tenant) (ColumnarReader, bool, error) {
	s, err := t.snaps.Live()
	if err != nil {
		return nil, false, err
	}
	cr, ok := s.Columnar()
	if !ok || t.schema.wroteCatalog {
		return nil, false, nil
	}
	prefix, err := tablekey.TableRowPrefix(tableID, kt)
	if err != nil {
		return nil, false, err
	}
	if shared, err := t.isSharedKey(prefix); err != nil || shared {
		return nil, false, err
	}
	return cr, true, nil
}

// Projected reports whether the projection of the snapshot that t reads
// holds a file of the table tableID, as ColumnarView gives it. It fails
// when the projection fails to read the files.
func (t *Tx) Projected(tableID ids.ObjectID) (bool, error) {
	cr, ok, err := t.ColumnarView(tableID, keyspace.NoTenant())
	if err != nil || !ok {
		return false, err
	}
	proj, err := cr.TableProjection(tableID)
	if err != nil {
		return false, err
	}
	return len(proj.Parts()) > 0, nil
}
