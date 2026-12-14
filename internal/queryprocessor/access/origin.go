package access

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// OriginDefault returns the bytes of catalog.Column.OriginDefault for v, the
// value that the column c, which ADD COLUMN adds to the object name of the
// kind objectType, such as catalog.ObjectTable, has in the rows or the events
// that are there: empty for NULL, and otherwise the field of v in a row
// after the column ID. v fits c as the value that a statement writes does,
// or OriginDefault fails with the error of the check of the type, such as
// INVALID_VALUE, or with NOT_NULL_VIOLATION.
func OriginDefault(objectType, name string, c catalog.Column, v types.Value) ([]byte, error) {
	word := catalog.KindWords(objectType)
	if v.IsNull() {
		if !allowsNull(c) {
			//msgcheck:allow the message and the metadata hold the names of an object and a column, and the kind of the object, which the rule allows
			return nil, dberr.New(reasons.NotNullViolation, fmt.Sprintf("the DEFAULT of the column %s of the %s %s is NULL, and the column does not allow NULL", c.Name, word, name),
				//msgcheck:allow the type of an object is a constant of the callers, and the name of an object is allowed in an error
				dberr.Field(reasons.MetadataObjectType, objectType), dberr.Field(reasons.MetadataObjectName, name),
				//msgcheck:allow the name of a column is allowed in an error
				dberr.Field(reasons.MetadataColumn, c.Name))
		}
		return nil, nil
	}
	if err := c.Type.Check(v); err != nil {
		var e *dberr.Error
		if !errors.As(err, &e) {
			return nil, fmt.Errorf("the DEFAULT of the column %q of the %s %s: %w", c.Name, word, name, err)
		}
		//msgcheck:allow the text holds the names of a column and an object, and the kind of the object, which the rule allows
		return nil, e.Within(fmt.Sprintf("the value of the column %s of the %s %s", c.Name, word, name))
	}
	return appendField(nil, c, v)[uvarintLen(uint64(c.ID)):], nil
}
