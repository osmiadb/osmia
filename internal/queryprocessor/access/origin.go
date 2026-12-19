package access

import (
	"errors"
	"fmt"
	"strings"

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
func OriginDefault(objectType dberr.ConstMsg, name string, c catalog.Column, v types.Value) ([]byte, error) {
	var nameIdent dberr.Ident
	if schema, object, ok := strings.Cut(name, "."); ok {
		s, serr := types.ParseName("schema", schema)
		o, oerr := types.ParseName("object", object)
		if serr == nil && oerr == nil {
			nameIdent = dberr.Qualified(dberr.IdentOf(s), dberr.IdentOf(o))
		}
	} else if o, err := types.ParseName("object", name); err == nil {
		nameIdent = dberr.IdentOf(o)
	}
	return OriginDefaultIdent(objectType, name, nameIdent, c, v)
}

// OriginDefaultIdent behaves like OriginDefault using a pre-validated
// qualified identifier nameIdent for errors.
func OriginDefaultIdent(objectType dberr.ConstMsg, name string, nameIdent dberr.Ident, c catalog.Column, v types.Value) ([]byte, error) {
	word := catalog.KindWordsMsg(string(objectType))
	if v.IsNull() {
		if !allowsNull(c) {
			return nil, dberr.NewMsg(reasons.NotNullViolation, dberr.Sprintf("the DEFAULT of the column %s of the %s %s is NULL, and the column does not allow NULL", dberr.IdentOf(c), word, nameIdent),
				objectTypeField(string(objectType)), dberr.FieldIdent(reasons.MetadataObjectName, nameIdent),
				dberr.FieldIdent(reasons.MetadataColumn, dberr.IdentOf(c)))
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

func objectTypeField(objectType string) dberr.FieldValue {
	switch objectType {
	case catalog.ObjectSchema:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectSchema)
	case catalog.ObjectNominalType:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectNominalType)
	case catalog.ObjectTable:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable)
	case catalog.ObjectStream:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectStream)
	case catalog.ObjectQueue:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectQueue)
	case catalog.ObjectConsumer:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectConsumer)
	case catalog.ObjectSchedule:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectSchedule)
	case catalog.ObjectColumn:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectColumn)
	case catalog.ObjectLink:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectLink)
	case catalog.ObjectIndex:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectIndex)
	case catalog.ObjectConstraint:
		return dberr.Field(reasons.MetadataObjectType, catalog.ObjectConstraint)
	}
	return dberr.Field(reasons.MetadataObjectType, "")
}
