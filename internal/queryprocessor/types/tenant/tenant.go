// Package tenant holds the tenant ID: the value that puts a row of a table
// with TENANT KEY, and a transaction, in one tenant.
//
// A tenant ID comes from two places. A request gives the tenant ID of its
// transaction as a string. The server parses it once, with Parse, and passes
// the ID on. A row gives the tenant ID of its tenant column: Of converts the
// value of the column, and Value converts a tenant ID back to a value of the
// column. An ID exists only after one of these checks, so no code below the
// server checks the rule again.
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

// ID is a tenant ID that follows the rule of tenant IDs: 1 to MaxBytes
// bytes, each an ASCII letter, a digit, '.', '_', ':', or '-'. The zero ID
// is no tenant ID: the tenant ID of a transaction that does not specify one.
// Two IDs are equal with == when they are the same tenant ID.
//
// ID has no String method, so that a tenant ID does not reach the text of an
// error or a log line through fmt.
type ID struct{ s string }

// Parse returns the tenant ID s. It fails with INVALID_VALUE when s breaks
// the rule of tenant IDs. of names s in the message, such as "the field
// tenant of the request".
func Parse(s, of string) (ID, error) {
	if len(s) == 0 {
		//msgcheck:allow the callers pass names built from constants and the names of objects
		return ID{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("%s is empty, and a tenant ID has 1 to %d bytes", of, MaxBytes))
	}
	if len(s) > MaxBytes {
		//msgcheck:allow the callers pass names built from constants and the names of objects
		return ID{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("%s has %d bytes, more than the limit of %d bytes of a tenant ID", of, len(s), MaxBytes))
	}
	for i := range len(s) {
		if !allowed(s[i]) {
			//msgcheck:allow the callers pass names built from constants and the names of objects
			return ID{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("%s has a byte at the position %d that a tenant ID does not allow; a tenant ID has only ASCII letters, digits, '.', '_', ':', and '-'", of, i))
		}
	}
	return ID{s: s}, nil
}

// allowed reports whether a tenant ID can have the byte c.
func allowed(c byte) bool {
	switch {
	case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9':
		return true
	}
	return c == '.' || c == '_' || c == ':' || c == '-'
}

// Get returns the tenant ID as a string. ok is false for the zero ID.
func (id ID) Get() (s string, ok bool) { return id.s, id.s != "" }

// Of returns the tenant ID of the value v of a tenant column: a STRING as it
// is, a UUID in the lowercase standard form, and an INT64 or a UINT64 in
// decimal without leading zeros. It fails with INVALID_VALUE when a STRING
// breaks the rule of tenant IDs, with of in the message as Parse does. It
// fails when v is NULL, or of a kind that a tenant column does not have.
func Of(v types.Value, of string) (ID, error) {
	// A tenant column is STRING, UUID, INT64, or UINT64. The other kinds fail after the switch.
	//exhaustive:ignore
	switch v.Kind() {
	case types.String:
		return Parse(v.AsString(), of)
	case types.UUID:
		return ID{s: v.AsUUID().String()}, nil
	case types.Int64:
		return ID{s: strconv.FormatInt(v.AsInt64(), 10)}, nil
	case types.Uint64:
		return ID{s: strconv.FormatUint(v.AsUint64(), 10)}, nil
	}
	if v.IsNull() {
		return ID{}, fmt.Errorf("%s is NULL, and a tenant column does not allow NULL", of)
	}
	return ID{}, fmt.Errorf("%s is of the kind %s, and a tenant column is STRING, UUID, INT64, or UINT64", of, v.Kind())
}

// Value returns the value of a tenant column of the kind kind whose tenant
// ID is id: Of of the value gives id. ok is false when no value of the kind
// has the tenant ID id: id is the zero ID, the kind is not STRING, UUID,
// INT64, or UINT64, id is not a UUID in the lowercase standard form, such as
// an uppercase UUID, or id is not the decimal of an INT64 or a UINT64, such
// as "007" or "abc".
func (id ID) Value(kind types.Kind) (v types.Value, ok bool) {
	if id.s == "" {
		return types.Value{}, false
	}
	// A tenant column is STRING, UUID, INT64, or UINT64. No value of the other kinds has a tenant ID.
	//exhaustive:ignore
	switch kind {
	case types.String:
		return types.StringValue(id.s), true
	case types.UUID:
		u, err := uuidvalue.Parse(id.s)
		if err != nil {
			return types.Value{}, false
		}
		return types.UUIDValue(u), true
	case types.Int64:
		n, err := strconv.ParseInt(id.s, 10, 64)
		if err != nil || strconv.FormatInt(n, 10) != id.s {
			return types.Value{}, false
		}
		return types.Int64Value(n), true
	case types.Uint64:
		n, err := numeric.ParseUint64(id.s)
		if err != nil || strconv.FormatUint(n, 10) != id.s {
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
