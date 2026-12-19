package access

import (
	"bytes"
	"errors"
	"fmt"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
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
func uniqueCheck(def *catalog.Table, u catalog.Unique) func(tx TableWriter, acct *account.Statement, t Table, e writtenEntry) error {
	return func(tx TableWriter, acct *account.Statement, t Table, e writtenEntry) error {
		for _, v := range e.values {
			if v.IsNull() {
				return nil
			}
		}
		span, err := tablekey.UniqueEntryValuesSpan(def.ID, u.ID, e.kt, e.values)
		if err != nil {
			return err
		}
		err = tx.Scan(keyOf(t, catalog.Key{Kind: catalog.UniqueKeyKind, ID: uint32(u.ID)}), span.Start, span.End, func(key, _ []byte) error {
			if err := acct.Pass(len(key)); err != nil {
				return err
			}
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
func uniqueViolation(t Table, u catalog.Unique) error {
	names := make([]string, len(u.Columns))
	for i, id := range u.Columns {
		if pos, found := t.Def.ColumnIndex(id); found {
			names[i] = t.Def.Columns[pos].Name
		}
	}
	//msgcheck:allow the message and the metadata hold the names of a table, of columns, and of a constraint, which the rule allows
	return dberr.New(reasons.UniqueViolation, fmt.Sprintf("two rows of the table %s have the same values in the columns %s; the constraint %s keeps them unique", t.Name, strings.Join(names, ", "), u.Name),
		//msgcheck:allow the name of a table is allowed in an error
		dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable), dberr.Field(reasons.MetadataObjectName, t.Name),
		//msgcheck:allow the name of a constraint is allowed in an error
		dberr.Field(reasons.MetadataConstraint, u.Name))
}
