package access

import (
	"bytes"
	"errors"

	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A row that an INSERT ... ON CONFLICT would insert conflicts with a row of
// the table that has the values of the new row in the columns of a key of
// the statement: the primary key, or a unique constraint. Conflict finds
// that row with the reads that a write of the new row makes: the key of the
// row for the primary key, and the range of the entries with the values of
// the new row for a unique constraint, in the tenant of the new row. These
// reads are reads of the transaction, and a conflict on them names the key.
// A transaction that commits a row with those values after the snapshot of
// this one wrote into them, so this one conflicts at its commit, and its
// next run finds that row.

// Conflict returns the row of t that has the values of the row row, from
// Encode, in the columns of the key k of t: the primary key, or a unique
// constraint. found is false when t has no such row. A row with NULL in a
// column of a unique constraint conflicts with no row: two NULL values are
// different. The row that Conflict returns has no value to write. It passes
// each key that it reads through acct.
func Conflict(tx TableWriter, acct *account.Statement, t Table, k catalog.Key, row Row) (old Row, found bool, err error) {
	key := row.key
	if k.Kind() != catalog.PrimaryKeyKind {
		if key, err = uniqueRowKey(tx, acct, t, k, row); key == nil || err != nil {
			return Row{}, false, err
		}
	}
	value, found, err := tx.Get(keyOf(t, k), key)
	if !found || err != nil {
		return Row{}, false, err
	}
	if err := acct.Pass(len(key) + len(value)); err != nil {
		return Row{}, false, err
	}
	values, rowID, err := t.DecodeRowWithID(key, value)
	if err != nil {
		return Row{}, false, err
	}
	return Row{Values: values, key: bytes.Clone(key), rowID: rowID}, true, nil
}

// uniqueRowKey returns the key of the row of t whose entry of the unique
// constraint k has the values of the row row, or nil when no row has them.
// It reads the range of those entries in the tenant of row.
func uniqueRowKey(tx TableWriter, acct *account.Statement, t Table, k catalog.Key, row Row) ([]byte, error) {
	id, err := rowTenant(t.Def, t.NameIdent, row.Values)
	if err != nil {
		return nil, err
	}
	t.Tenant = id
	e, err := t.entryKeysOf(k)
	if err != nil {
		return nil, err
	}
	vs := make([]types.Value, len(e.columns))
	for i, c := range e.columns {
		if vs[i] = row.Values[c.pos]; vs[i].IsNull() {
			return nil, nil
		}
	}
	span, err := e.span(vs)
	if err != nil {
		return nil, err
	}
	var key []byte
	err = tx.Scan(keyOf(t, k), span.Start, span.End, func(entry, _ []byte) error {
		if err := acct.Pass(len(entry)); err != nil {
			return err
		}
		rk, err := e.rowKey(entry)
		if err != nil {
			return err
		}
		key = rk
		return errRecorded
	})
	if err != nil && !errors.Is(err, errRecorded) {
		return nil, err
	}
	return key, nil
}

// Key returns the key of the row r, which no other row of its table has.
// The caller does not change it.
func (r Row) Key() []byte { return r.key }
