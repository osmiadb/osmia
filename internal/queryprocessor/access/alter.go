package access

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// AlterTable writes def, the definition of a table that an ALTER TABLE
// changed from old, whose name with its namespace is full, and the
// definition of each table of peers, which the change writes too, such as
// the target of a link that the change removes. Each definition passes the
// limits of the catalog, as putDefinition checks them: a definition that
// grows over its limit, or a catalog that grows over its limit, fails with
// SIZE_LIMIT_EXCEEDED, and a change that does not make the catalog larger
// passes. Then AlterTable removes the keys that the change takes away, as
// DroppedSpans gives them.
func AlterTable(tx Txn, old, def *catalog.Table, full string, peers []catalog.TableDefinition) error {
	if err := putDefinition(tx, def, full); err != nil {
		return err
	}
	for _, p := range peers {
		if err := putDefinition(tx, p.Def, p.Name); err != nil {
			return err
		}
	}
	if err := syncAlteredTypeUsers(tx, old, def, full); err != nil {
		return err
	}
	spans, err := catalog.DroppedSpans(old, def)
	if err != nil {
		return err
	}
	deleteSpans(tx, spans)
	return nil
}

// RenameTable moves the name of the table id in the namespace ns from from
// to to.
func RenameTable(tx Txn, ns catalog.ObjectID, from, to string, id catalog.ObjectID) error {
	target, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindTable, ID: id})
	if err != nil {
		return err
	}
	tx.Delete(catalog.NameKey(ns, from))
	tx.Put(catalog.NameKey(ns, to), target)
	return nil
}

// OriginDefault returns the bytes of catalog.Column.OriginDefault for v, the
// value that the column c, which ADD COLUMN adds to the table t, has in
// the rows that are there: empty for NULL, and otherwise the field of v in
// a row after the column ID. v fits c as the value that a statement writes
// does, or OriginDefault fails with the error of Encode, such as
// NOT_NULL_VIOLATION.
func OriginDefault(t Table, c catalog.Column, v types.Value) ([]byte, error) {
	if v.IsNull() {
		if !allowsNull(c) {
			//msgcheck:allow the message and the metadata hold the names of a table and a column, which the rule allows
			return nil, dberr.New(reasons.NotNullViolation, fmt.Sprintf("the DEFAULT of the column %s of the table %s is NULL, and the column does not allow NULL", c.Name, t.Name),
				//msgcheck:allow the name of a table is allowed in an error
				dberr.Field(reasons.MetadataTable, t.Name),
				//msgcheck:allow the name of a column is allowed in an error
				dberr.Field(reasons.MetadataColumn, c.Name))
		}
		return nil, nil
	}
	if err := c.Type.Check(v); err != nil {
		return nil, columnError(err, t, c)
	}
	return appendField(nil, c, v)[uvarintLen(uint64(c.ID)):], nil
}
