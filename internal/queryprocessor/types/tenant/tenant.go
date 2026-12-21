// Package tenant holds the tenant key: the value that puts a row of a table
// with TENANT KEY, and a transaction, in one tenant. A tenant key is the
// pair of a tenant type and a tenant ID: two keys with the same tenant ID and
// different types are different tenants.
//
// A tenant key comes from two places. A request gives the tenant of its
// transaction as the name of a tenant type and a string. Resolve finds the
// tenant type in the catalog, and takes only the canonical string of its
// base type, with ParseOfKind, which also reads a UUID with uppercase digits
// and keeps it in lowercase. A row gives the tenant ID of its tenant
// column: Of converts the value of the column, and Value converts a tenant
// key back to a value of the column. A Key exists only after one of these
// checks, so no code below the server checks the rule again.
//
// # Names for errors and logs
//
// Key implements dberr.Named. Its id field is unexported and holds only a
// validated tenant ID (1..128 bytes of [a-zA-Z0-9._:-]) produced by Resolve,
// Parse, ParseOfKind, or Of. Key has no String method so tenant IDs do not
// reach fmt-formatted errors or logs implicitly.
package tenant

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/numeric"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
)

// MaxBytes is the limit of the size of a tenant ID, in bytes.
const MaxBytes = types.TenantIDMaxBytes

// Key is a tenant key: a tenant type, and a tenant ID that follows the rule
// of tenant IDs: 1 to MaxBytes bytes, each an ASCII letter, a digit, '.',
// '_', ':', or '-'. The zero Key is no tenant: the tenant of a transaction
// that does not specify one. Two Keys are equal with == when they are the
// same tenant.
//
// Key has no String method, so that a tenant ID does not reach the text of
// an error or a log line through fmt. Key implements dberr.Named with
// IdentName so validated tenant IDs flow into structured metadata fields
// (such as TENANT_FENCED metadata) through dberr.IdentOf.
type Key struct {
	typeID ids.TenantTypeID
	id     string
}

// IdentName returns the validated tenant ID for errors and logs.
func (k Key) IdentName() string { return k.id }

// Parse returns the Key of the tenant ID s of the tenant type typeID over
// STRING. It fails with INVALID_VALUE when s breaks the rule of tenant IDs.
// of names s in the message, such as "the field tenant of the request".
func Parse(typeID ids.TenantTypeID, s string, of dberr.ConstMsg) (Key, error) {
	return ParseOfKind(typeID, types.String, s, of)
}

// ParseOfKind returns the Key of the tenant ID s of the tenant type typeID,
// whose base type has the kind base. s is the
// canonical string of a value of the base type:
//
//   - STRING: the rule of tenant IDs, as types.CheckTenantID says.
//   - UUID: the standard form of 36 characters, with hyphens. The Key holds
//     the form in lowercase, so that one UUID is one tenant whatever the case
//     of the digits of s.
//   - INT64 and UINT64: decimal digits in the range of the type, with '-'
//     before a negative INT64, and no '+', no zero before another digit, no
//     "-0", and no space.
//
// It fails with INVALID_VALUE when s is not canonical, with of naming s in
// the message. It fails with an internal error when base is no kind of the
// base type of a tenant type.
func ParseOfKind(typeID ids.TenantTypeID, base types.Kind, s string, of dberr.ConstMsg) (Key, error) {
	return parseOfKind(typeID, base, s, dberr.Const(of))
}

func parseOfKind(typeID ids.TenantTypeID, base types.Kind, s string, of dberr.Msg) (Key, error) {
	if err := types.CheckTenantID(s, of); err != nil {
		return Key{}, err
	}
	// A tenant type is over STRING, UUID, INT64, or UINT64. The other kinds fail after the switch.
	switch base {
	case types.String:
		return Key{typeID: typeID, id: s}, nil
	case types.UUID:
		u, err := uuidvalue.Parse(s)
		if err != nil {
			return Key{}, err.DBError(of)
		}
		return Key{typeID: typeID, id: u.String()}, nil
	case types.Int64:
		if n, err := strconv.ParseInt(s, 10, 64); err != nil || strconv.FormatInt(n, 10) != s {
			return Key{}, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("%s is not the canonical decimal of an INT64, which a tenant ID of a tenant type over INT64 is: digits in the range of INT64, with '-' before a negative number, and no '+', no zero before another digit, and no -0", of))
		}
		return Key{typeID: typeID, id: s}, nil
	case types.Uint64:
		if n, err := numeric.ParseUint64(s); err != nil || strconv.FormatUint(n, 10) != s {
			return Key{}, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("%s is not the canonical decimal of a UINT64, which a tenant ID of a tenant type over UINT64 is: digits in the range of UINT64, with no sign and no zero before another digit", of))
		}
		return Key{typeID: typeID, id: s}, nil
	case types.Bool, types.Decimal, types.Float64, types.Bytes, types.Timestamp,
		types.Date, types.Interval, types.JSON, types.Array, types.Struct,
		types.Map, types.Nominal:
	}
	return Key{}, fmt.Errorf("the tenant type %d has a base type of the kind %s, and a tenant type is over STRING, UUID, INT64, or UINT64", typeID, base)
}

// Get returns the tenant ID as a string. ok is false for the zero Key.
func (k Key) Get() (s string, ok bool) { return k.id, k.id != "" }

// TypeID returns the ID of the tenant type, or ids.NoTenantType for the zero Key.
func (k Key) TypeID() ids.TenantTypeID { return k.typeID }

// Of returns the tenant key of the value v of a tenant column of the tenant
// type typeID. The tenant ID is a STRING as it is, a UUID in the lowercase standard form, and an INT64 or a UINT64 in
// decimal without leading zeros. It fails with INVALID_VALUE when a STRING
// breaks the rule of tenant IDs, with of in the message as Parse does. It
// fails when v is NULL, or of a kind that a tenant column does not have.
func Of(typeID ids.TenantTypeID, v types.Value, of dberr.ConstMsg) (Key, error) {
	return OfMsg(typeID, v, dberr.Const(of))
}

// OfMsg behaves like Of with a pre-built dberr.Msg describing the source.
func OfMsg(typeID ids.TenantTypeID, v types.Value, of dberr.Msg) (Key, error) {
	// A tenant column is STRING, UUID, INT64, or UINT64. The other kinds fail after the switch.
	switch v.Kind() {
	case types.String:
		return parseOfKind(typeID, types.String, v.AsString(), of)
	case types.UUID:
		return Key{typeID: typeID, id: v.AsUUID().String()}, nil
	case types.Int64:
		return Key{typeID: typeID, id: strconv.FormatInt(v.AsInt64(), 10)}, nil
	case types.Uint64:
		return Key{typeID: typeID, id: strconv.FormatUint(v.AsUint64(), 10)}, nil
	case types.Bool, types.Decimal, types.Float64, types.Bytes, types.Timestamp,
		types.Date, types.Interval, types.JSON, types.Array, types.Struct,
		types.Map, types.Nominal:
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
	switch kind {
	case types.String:
		return types.StringValue(k.id), true
	case types.UUID:
		u, err := uuidvalue.Parse(k.id)
		if err != nil || u.String() != k.id {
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
	case types.Bool, types.Decimal, types.Float64, types.Bytes, types.Timestamp,
		types.Date, types.Interval, types.JSON, types.Array, types.Struct,
		types.Map, types.Nominal:
	}
	return types.Value{}, false
}

// ColumnKind reports whether a tenant column can have the kind k.
func ColumnKind(k types.Kind) bool {
	return k == types.String || k == types.UUID || k == types.Int64 || k == types.Uint64
}

// Type is a type of the catalog, as Resolve finds it by its name.
type Type struct {
	// ID is the object ID of the type.
	ID ids.ObjectID
	// Tenant is true for a tenant type, which CREATE TENANT TYPE defines,
	// and Base is the kind of the base type of the type.
	Tenant bool
	Base   types.Kind
}

// TenantType returns the TenantTypeID of t when t is a tenant type.
func (t Type) TenantType() (ids.TenantTypeID, bool) {
	if !t.Tenant {
		return ids.NoTenantType, false
	}
	return ids.TenantTypeID(t.ID), true
}

// Types finds the types of the catalog for Resolve.
type Types interface {
	// Type returns the type that has the name name in the namespace
	// schema. It fails with OBJECT_NOT_FOUND when the namespace does not
	// exist, with the object type SCHEMA, and when no type has the name,
	// with the object type TYPE.
	Type(schema, name types.ValidName) (Type, error)
	// OnlyTenantType returns the number n of the tenant types of the
	// catalog, and the tenant type when n is 1.
	OnlyTenantType() (t Type, n int, err error)
}

// Resolve returns the tenant that a request names with the name of a tenant
// type, rawType, and a tenant ID, rawID: the zero Key when both are empty.
// rawType is <namespace>.<type>, or <type> in the namespace public. cat
// finds the type. A request that gives rawID and no rawType names the only
// tenant type of the catalog. of names the field of the request in the
// messages, such as "the field tenant of QueryRequest".
//
// It fails with INVALID_REQUEST when rawID is empty and rawType is not, or
// when rawType is empty and the catalog does not have exactly one tenant
// type, with INVALID_VALUE when rawType is not a name of the form, with
// OBJECT_NOT_FOUND when the namespace or the type does not exist, with
// INVALID_REQUEST when the type is a built-in type or a nominal type that is
// not a tenant type, and with INVALID_VALUE when rawID is not the canonical
// string of a value of the base type of the tenant type.
func Resolve(cat Types, rawType, rawID string, of dberr.Msg) (Key, error) {
	switch {
	case rawType == "" && rawID == "":
		return Key{}, nil
	case rawType == "":
		t, n, err := cat.OnlyTenantType()
		if err != nil {
			return Key{}, err
		}
		if n != 1 {
			return Key{}, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s has an id and no type, and the instance has %d tenant types, so the id names no one tenant type; set the type", of, n))
		}
		tid, ok := t.TenantType()
		if !ok {
			return Key{}, fmt.Errorf("the only type %d returned by catalog is not a tenant type", t.ID)
		}
		return parseOfKind(tid, t.Base, rawID, dberr.Sprintf("the id of %s", of))
	case rawID == "":
		return Key{}, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s has a type and no id; a tenant has both", of))
	}
	schema, name, qualified := strings.Cut(rawType, ".")
	if !qualified {
		schema, name = "public", rawType
	}
	if bt, ok := builtIn(name); ok {
		return Key{}, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the type of %s is the built-in type %s; name a tenant type, which CREATE TENANT TYPE defines", of, bt))
	}
	if strings.Contains(name, ".") {
		return Key{}, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the type of %s is not the name of a type, <namespace>.<type> or <type>, each name of lowercase letters, digits, and _", of))
	}
	schemaName, serr := types.ParseName("namespace", schema)
	typeName, terr := types.ParseName("type", name)
	if serr != nil || terr != nil {
		return Key{}, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the type of %s is not the name of a type, <namespace>.<type> or <type>, each name of lowercase letters, digits, and _", of))
	}
	t, err := cat.Type(schemaName, typeName)
	if err != nil {
		return Key{}, err
	}
	tid, ok := t.TenantType()
	if !ok {
		fullID := dberr.Qualified(dberr.IdentOf(schemaName), dberr.IdentOf(typeName))
		return Key{}, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the type %s of %s is not a tenant type; name a tenant type, which CREATE TENANT TYPE defines", fullID, of))
	}
	return parseOfKind(tid, t.Base, rawID, dberr.Sprintf("the id of %s", of))
}

// builtIn reports whether name is the name of a built-in type, or
// Nullable, in any case, and returns its canonical uppercase name.
func builtIn(name string) (dberr.Msg, bool) {
	if strings.EqualFold(name, "Nullable") {
		return dberr.Sprintf("NULLABLE"), true
	}
	for _, t := range sqltypes.All() {
		if strings.EqualFold(name, t.Name()) {
			return dberr.Sprintf("%s", dberr.IdentOf(t)), true
		}
	}
	return dberr.Msg{}, false
}
