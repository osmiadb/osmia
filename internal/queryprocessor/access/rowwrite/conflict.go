package rowwrite

import (
	"bytes"
	"errors"

	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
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

// Conflict returns the KV-decoded row of t that has the values of the row
// row, from Encode, in the columns of the key k of t: the primary key, or a
// unique constraint, decoding only the columns requested by need. found is
// false when t has no such row. It passes each key that it reads through acct.
func Conflict(tx TableWriter, acct *account.Statement, t codec.Table, k catalog.Key, row codec.Row, need codec.Need) (old codec.KVRow, found bool, err error) {
	key := row.Key()
	if k.Kind() != catalog.PrimaryKeyKind {
		if key, err = uniqueRowKey(tx, acct, t, k, row); key == nil || err != nil {
			return codec.KVRow{}, false, err
		}
	}
	value, found, err := tx.Get(codec.KeyOf(t, k), key)
	if !found || err != nil {
		return codec.KVRow{}, false, err
	}
	if err := acct.Pass(len(key) + len(value)); err != nil {
		return codec.KVRow{}, false, err
	}
	acct.AddScanBytes(uint64(rowvalue.CountedSize(key, value)))
	st, err := t.DecodeStored(bytes.Clone(key), value)
	if err != nil {
		return codec.KVRow{}, false, err
	}
	kv, err := st.Row(tableWriterLookup{w: tx, src: codec.KeyOf(t, k), acct: acct}, need)
	if err != nil {
		return codec.KVRow{}, false, err
	}
	return kv, true, nil
}

// uniqueRowKey returns the key of the row of t whose entry of the unique
// constraint k has the values of the row row, or nil when no row has them.
// It reads the range of those entries in the tenant of row.
func uniqueRowKey(tx TableWriter, acct *account.Statement, t codec.Table, k catalog.Key, row codec.Row) ([]byte, error) {
	id, err := codec.RowTenant(t.Def, t.NameIdent, row.Values)
	if err != nil {
		return nil, err
	}
	t.Tenant = id
	e, err := t.EntryKeysOf(k)
	if err != nil {
		return nil, err
	}
	vs := make([]types.Value, e.Len())
	for i := range e.Len() {
		if vs[i] = row.Values[e.Column(i).Pos]; vs[i].IsNull() {
			return nil, nil
		}
	}
	span, err := e.Span(vs)
	if err != nil {
		return nil, err
	}
	var key []byte
	err = tx.Scan(codec.KeyOf(t, k), span.Start, span.End, func(entry, _ []byte) error {
		if err := acct.Pass(len(entry)); err != nil {
			return err
		}
		acct.AddScanBytes(uint64(len(entry)))
		rk, err := e.RowKey(entry)
		if err != nil {
			return err
		}
		key = rk
		return errConflictFound
	})
	if err != nil && !errors.Is(err, errConflictFound) {
		return nil, err
	}
	return key, nil
}

var errConflictFound = errors.New("conflict row found")
