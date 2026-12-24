package rowwrite

import (
	"bytes"
	"errors"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// A unique constraint holds when no two rows of a tenant part have the same
// values in its columns. Two rows with NULL in a column of the constraint
// are different, so an entry with a NULL value collides with no entry.
//
// The entries of a unique constraint have the primary key of their row
// after the values of the columns, so the rows with the same values have
// their entries next to each other, in one span. After a call of Apply
// wrote the entries of every change, uniqueCheck reads the span of the
// values of each entry that the call added: another key in the span is the
// entry of another row with the same values. Apply removes the entries of
// all its changes before it writes any, so a statement that moves values
// among its rows, such as UPDATE t SET n = n + 1, meets only the state at
// its end. ApplyRow, which writes one row at a time and leaves no write of
// a row that fails, reads the span of each entry before it writes the row:
// a key in the span is then the entry of another row.
//
// The read of the span is a read of the transaction. A transaction that
// commits an entry with the same values after the snapshot of this one
// wrote into the span, so this one conflicts at its commit, and its run on
// the state with that commit meets the entry.

// uniqueCheck returns the verify of the entries of the unique constraint u
// of the table def.
func uniqueCheck(def *catalog.Table, u catalog.Unique) func(tx TableWriter, acct *account.Statement, t codec.Table, e writtenEntry) error {
	return func(tx TableWriter, acct *account.Statement, t codec.Table, e writtenEntry) error {
		for _, v := range e.values {
			if v.IsNull() {
				return nil
			}
		}
		span, err := tablekey.UniqueEntryValuesSpan(def.ID, u.ID, e.kt, e.values)
		if err != nil {
			return err
		}
		err = tx.Scan(codec.KeyOf(t, catalog.UniqueKey(u.ID)), span.Start, span.End, func(key, _ []byte) error {
			if err := acct.Pass(len(key)); err != nil {
				return err
			}
			acct.AddScanBytes(uint64(len(key)))
			if !bytes.Equal(key, e.key) {
				return errDuplicateEntry
			}
			return nil
		})
		if errors.Is(err, errDuplicateEntry) {
			return uniqueViolation(t, u)
		}
		return err
	}
}

// errDuplicateEntry stops the scan of uniqueCheck at the entry of another
// row.
var errDuplicateEntry = errors.New("another row has the values of the entry")

// uniqueViolation returns the UNIQUE_VIOLATION error of two rows of the
// table t with the same values in the columns of the unique constraint u.
func uniqueViolation(t codec.Table, u catalog.Unique) error {
	var names dberr.Msg
	first := true
	for _, id := range u.Columns {
		var col dberr.Ident
		if pos, found := t.Def.ColumnIndex(id); found {
			col = dberr.IdentOf(t.Def.Columns[pos])
		}
		if first {
			names = dberr.Sprintf("%s", col)
			first = false
		} else {
			names = dberr.Sprintf("%s, %s", names, col)
		}
	}
	return dberr.NewMsg(reasons.UniqueViolation, dberr.Sprintf("two rows of the table %s have the same values in the columns %s; the constraint %s keeps them unique", t.NameIdent, names, dberr.IdentOf(u)),
		dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable), dberr.FieldIdent(reasons.MetadataObjectName, t.NameIdent),
		dberr.FieldIdent(reasons.MetadataConstraint, dberr.IdentOf(u)))
}
