package access

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// OriginDefaultIdent returns the bytes of catalog.Column.OriginDefault for v,
// the value that the column c, which ADD COLUMN adds to the object name (with
// validated identifier nameIdent) of the kind kind, such as catalog.KindTable,
// has in the rows or the events that are there: empty for NULL, and otherwise
// the field of v in a row after the column ID. v fits c as the value that a
// statement writes does, or OriginDefaultIdent fails with the error of the
// check of the type, such as INVALID_VALUE, or with NOT_NULL_VIOLATION.
func OriginDefaultIdent(kind catalog.ObjectKind, name string, nameIdent dberr.Ident, c catalog.Column, v types.Value) ([]byte, error) {
	word := dberr.IdentOf(kind)
	if v.IsNull() {
		if !allowsNull(c) {
			fields := []dberr.FieldValue{
				dberr.FieldIdent(reasons.MetadataObjectName, nameIdent),
				dberr.FieldIdent(reasons.MetadataColumn, dberr.IdentOf(c)),
			}
			if fv, ok := catalog.ObjectTypeField(kind.ObjectType()); ok {
				fields = append(fields, fv)
			}
			return nil, dberr.NewMsg(reasons.NotNullViolation, dberr.Sprintf("the DEFAULT of the column %s of the %s %s is NULL, and the column does not allow NULL", dberr.IdentOf(c), word, nameIdent), fields...)
		}
		return nil, nil
	}
	if err := c.Type.Check(v); err != nil {
		var e *dberr.Error
		if !errors.As(err, &e) {
			return nil, fmt.Errorf("the DEFAULT of the column %q of the %s %s: %w", c.Name, word, name, err)
		}
		return nil, e.WithinMsg(dberr.Sprintf("the value of the column %s of the %s %s", dberr.IdentOf(c), word, nameIdent))
	}
	return appendField(nil, c, v)[uvarintLen(uint64(c.ID)):], nil
}
