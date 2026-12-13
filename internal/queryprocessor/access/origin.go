package access

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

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
				dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable), dberr.Field(reasons.MetadataObjectName, t.Name),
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
