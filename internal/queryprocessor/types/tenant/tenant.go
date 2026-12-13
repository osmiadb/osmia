// Package tenant holds the tenant key: the value that puts a row of a table
// with TENANT KEY, and a transaction, in one tenant. A tenant key is the
// pair of a tenant type and a tenant ID: two keys with the same tenant ID and
// different types are different tenants.
//
// A tenant key comes from two places. A request gives the tenant of its
// transaction as a type name and a string. The server parses it once, with
// Parse, and passes the key on. A row gives the tenant ID of its tenant
// column: Of converts the value of the column, and Value converts a tenant
// key back to a value of the column. A Key exists only after one of these
// checks, so no code below the server checks the rule again.
//
// The bootstrap tenant type is the tenant type of a table whose tenant
// column is not of a declared tenant type, and of a request that names it.
// ForBootstrap returns its keys.
package tenant

import (
	"fmt"
	"strconv"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/numeric"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
)

// MaxBytes is the limit of the size of a tenant ID, in bytes.
const MaxBytes = 128

// The bootstrap tenant type: its ID and its name with its namespace.
const (
	BootstrapTypeID   uint64 = 1
	BootstrapTypeName        = "public._bootstrap_tenant"
)

// Key is a tenant key: a tenant type, and a tenant ID that follows the rule
// of tenant IDs: 1 to MaxBytes bytes, each an ASCII letter, a digit, '.',
// '_', ':', or '-'. The zero Key is no tenant: the tenant of a transaction
// that does not specify one. Two Keys are equal with == when they are the
// same tenant.
//
// Key has no String method, so that a tenant ID does not reach the text of
// an error or a log line through fmt.
type Key struct {
	typeID   uint64
	typeName string
	id       string
}

// Parse returns the Key of the tenant ID s of the tenant type typeID, whose
// name is typeName. It fails with INVALID_VALUE when s breaks the rule of
// tenant IDs. of names s in the message, such as "the field tenant of the
// request".
func Parse(typeID uint64, typeName, s, of string) (Key, error) {
	if len(s) == 0 {
		//msgcheck:allow the callers pass names built from constants and the names of objects
		return Key{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("%s is empty, and a tenant ID has 1 to %d bytes", of, MaxBytes))
	}
	if len(s) > MaxBytes {
		//msgcheck:allow the callers pass names built from constants and the names of objects
		return Key{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("%s has %d bytes, more than the limit of %d bytes of a tenant ID", of, len(s), MaxBytes))
	}
	for i := range len(s) {
		if !allowed(s[i]) {
			//msgcheck:allow the callers pass names built from constants and the names of objects
			return Key{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("%s has a byte at the position %d that a tenant ID does not allow; a tenant ID has only ASCII letters, digits, '.', '_', ':', and '-'", of, i))
		}
	}
	return Key{typeID: typeID, typeName: typeName, id: s}, nil
}

// ForBootstrap returns the Key of the tenant ID id of the bootstrap tenant
// type. It fails as Parse does when id breaks the rule of tenant IDs.
func ForBootstrap(id string) (Key, error) {
	return Parse(BootstrapTypeID, BootstrapTypeName, id, "the tenant ID")
}

// allowed reports whether a tenant ID can have the byte c.
func allowed(c byte) bool {
	switch {
	case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9':
		return true
	}
	return c == '.' || c == '_' || c == ':' || c == '-'
}

// Get returns the tenant ID as a string. ok is false for the zero Key.
func (k Key) Get() (s string, ok bool) { return k.id, k.id != "" }

// TypeID returns the ID of the tenant type, or 0 for the zero Key.
func (k Key) TypeID() uint64 { return k.typeID }

// TypeName returns the name of the tenant type with its namespace, or "" for
// the zero Key.
func (k Key) TypeName() string { return k.typeName }

// Of returns the tenant key of the value v of a tenant column of the tenant
// type typeID, whose name is typeName. The tenant ID is a STRING as it is, a UUID in the lowercase standard form, and an INT64 or a UINT64 in
// decimal without leading zeros. It fails with INVALID_VALUE when a STRING
// breaks the rule of tenant IDs, with of in the message as Parse does. It
// fails when v is NULL, or of a kind that a tenant column does not have.
func Of(typeID uint64, typeName string, v types.Value, of string) (Key, error) {
	// A tenant column is STRING, UUID, INT64, or UINT64. The other kinds fail after the switch.
	//exhaustive:ignore
	switch v.Kind() {
	case types.String:
		return Parse(typeID, typeName, v.AsString(), of)
	case types.UUID:
		return Key{typeID: typeID, typeName: typeName, id: v.AsUUID().String()}, nil
	case types.Int64:
		return Key{typeID: typeID, typeName: typeName, id: strconv.FormatInt(v.AsInt64(), 10)}, nil
	case types.Uint64:
		return Key{typeID: typeID, typeName: typeName, id: strconv.FormatUint(v.AsUint64(), 10)}, nil
	}
	if v.IsNull() {
		return Key{}, fmt.Errorf("%s is NULL, and a tenant column does not allow NULL", of)
	}
	return Key{}, fmt.Errorf("%s is of the kind %s, and a tenant column is STRING, UUID, INT64, or UINT64", of, v.Kind())
}

// Value returns the value of a tenant column of the kind kind whose tenant
// ID is the tenant ID of k: Of of the value gives the tenant ID of k. ok is
// false when no value of the kind has the tenant ID: k is the zero Key, the
// kind is not STRING, UUID, INT64, or UINT64, the ID is not a UUID in the
// lowercase standard form, such as an uppercase UUID, or the ID is not the
// decimal of an INT64 or a UINT64, such as "007" or "abc".
func (k Key) Value(kind types.Kind) (v types.Value, ok bool) {
	if k.id == "" {
		return types.Value{}, false
	}
	// A tenant column is STRING, UUID, INT64, or UINT64. No value of the other kinds has a tenant ID.
	//exhaustive:ignore
	switch kind {
	case types.String:
		return types.StringValue(k.id), true
	case types.UUID:
		u, err := uuidvalue.Parse(k.id)
		if err != nil {
			return types.Value{}, false
		}
		return types.UUIDValue(u), true
	case types.Int64:
		n, err := strconv.ParseInt(k.id, 10, 64)
		if err != nil || strconv.FormatInt(n, 10) != k.id {
			return types.Value{}, false
		}
		return types.Int64Value(n), true
	case types.Uint64:
		n, err := numeric.ParseUint64(k.id)
		if err != nil || strconv.FormatUint(n, 10) != k.id {
			return types.Value{}, false
		}
		return types.Uint64Value(n), true
	}
	return types.Value{}, false
}

// ColumnKind reports whether a tenant column can have the kind k.
func ColumnKind(k types.Kind) bool {
	return k == types.String || k == types.UUID || k == types.Int64 || k == types.Uint64
}
