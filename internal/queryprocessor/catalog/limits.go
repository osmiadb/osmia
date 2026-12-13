package catalog

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// The limits of the catalog. A statement that creates or changes a
// definition checks them on the definition and on the catalog after it
// applies.
const (
	// ColumnsMax is the limit of the number of the columns of a table.
	ColumnsMax = 1000
	// DefinitionMaxBytes is the limit of the size of one definition, counted
	// in the bytes of its encoded definition, the value of its descriptor
	// key.
	DefinitionMaxBytes = 1 << 20
	// MaxBytes is the limit of the size of the catalog: the sum of the
	// sizes of the encoded definitions of every object of every tenant.
	MaxBytes = 64 << 20
	// TenantTypesMax is the limit of the number of the tenant types of the
	// instance.
	TenantTypesMax = 64
)

// CheckDefinition checks the limits of one definition on d, the definition
// of the object name, which a statement creates or changes, and value, its
// encoded definition. A table with more than ColumnsMax columns gives
// INVALID_VALUE, and a value larger than DefinitionMaxBytes gives
// SIZE_LIMIT_EXCEEDED with the limit definition.
func CheckDefinition(d Descriptor, name string, value []byte) error {
	kind := d.Object().Kind
	if t, ok := d.(*Table); ok && len(t.Columns) > ColumnsMax {
		//msgcheck:allow the message holds the name of a table and counts, which the rule allows
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the table %s would have %d columns, more than the limit of %d columns of a table", name, len(t.Columns), ColumnsMax))
	}
	if len(value) > DefinitionMaxBytes {
		//msgcheck:allow the message holds the kind and the name of an object and sizes, which the rule allows
		return dberr.New(reasons.SizeLimitExceeded, fmt.Sprintf("the definition of the %s %s would have %d bytes, more than the limit of %d bytes of a definition", kind, name, len(value), DefinitionMaxBytes),
			dberr.Field(reasons.MetadataLimit, "definition"))
	}
	return nil
}

// CheckGrowth checks the limit of the size of the catalog on a change of the
// catalog from before bytes to after bytes. A change that makes the catalog
// larger than MaxBytes gives SIZE_LIMIT_EXCEEDED with the limit catalog. A
// change that does not make the catalog larger passes, also over the limit,
// so that a user can drop objects to make space.
func CheckGrowth(before, after int64) error {
	if after > MaxBytes && after > before {
		return dberr.New(reasons.SizeLimitExceeded, fmt.Sprintf("the catalog would have %d bytes, more than the limit of %d bytes of the catalog", after, MaxBytes),
			dberr.Field(reasons.MetadataLimit, "catalog"))
	}
	return nil
}

// CheckTenantTypes checks the limit of the number of the tenant types on a
// change of the catalog from before tenant types to after tenant types. A
// change that makes the number larger than TenantTypesMax gives
// INVALID_VALUE. A change that does not make the number larger passes.
func CheckTenantTypes(before, after int) error {
	if after > TenantTypesMax && after > before {
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the instance would have %d tenant types, more than the limit of %d tenant types of an instance", after, TenantTypesMax))
	}
	return nil
}
