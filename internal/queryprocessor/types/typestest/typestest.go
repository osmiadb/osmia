// Package typestest helps the tests of the packages that use the types and
// the values of package types. It builds types that a test writes as
// constants, and makes values of a type from a source of random numbers.
package typestest

import (
	"strings"

	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
)

// Nullable returns Nullable(t). It panics when t cannot be Nullable, so a
// test writes it only for a type that can.
func Nullable(t types.Type) types.Type {
	n, err := types.NullableOf(t)
	if err != nil {
		panic(err)
	}
	return n
}

// Must returns t, and panics when err is not nil. A test wraps the call of a
// function that builds a type that the test knows to be valid.
func Must(t types.Type, err error) types.Type {
	if err != nil {
		panic(err)
	}
	return t
}

// TenantTypeID is the object ID of the tenant types that Tenant returns.
const TenantTypeID = 900

// Tenant returns the tenant type public.tk_<kind> with the object ID
// TenantTypeID over base, a type of STRING, UUID, INT64, or UINT64.
func Tenant(base types.Type) types.Type {
	name := "tk_" + strings.ToLower(base.String())
	return types.NominalOf(types.NominalTarget{ID: TenantTypeID, Schema: "public", Name: name, IsTenant: true}, base)
}

// JSON returns the JSON value of the document text. It panics when text is
// not a document, a mistake of the test.
func JSON(text string) types.Value {
	doc, err := jsonvalue.Parse(text)
	if err != nil {
		panic(err)
	}
	return types.JSONValue(doc)
}
