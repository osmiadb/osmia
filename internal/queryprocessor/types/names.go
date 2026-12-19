package types

import (
	"fmt"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// NameMaxBytes is the limit of the length of the name of an object, in
// bytes. The name of a field of a Struct has the same limit.
const NameMaxBytes = 63

// ValidName is a name that passed ParseName or ParseOutputName. Its zero
// value is the empty name.
type ValidName struct {
	s string
}

// String returns the name.
func (n ValidName) String() string { return n.s }

// IdentName returns the name, as String returns it.
// An error or a log line names the object or column with it.
func (n ValidName) IdentName() string { return n.s }

// ParseName checks name as CheckName does and returns it as a ValidName.
func ParseName(objectType, name string) (ValidName, error) {
	if err := checkName(objectType, name, false); err != nil {
		return ValidName{}, err
	}
	return ValidName{s: name}, nil
}

// ParseOutputName checks name as CheckOutputName does and returns it as a
// ValidName.
func ParseOutputName(name string, quoted bool) (ValidName, error) {
	if err := checkName("output column", name, quoted); err != nil {
		return ValidName{}, err
	}
	return ValidName{s: name}, nil
}

// CheckName returns INVALID_VALUE when name, the name that a statement gives
// to a new object of the type objectType, breaks the rule of the names of
// objects: at most NameMaxBytes bytes of lowercase letters, digits, and _,
// with a lowercase letter or _ first. The rule holds for a name in quotes
// too, and the server does not read an uppercase letter as its lowercase
// letter. The name of a field of a Struct follows the same rule.
func CheckName(objectType, name string) error {
	return checkName(objectType, name, false)
}

// CheckOutputName returns INVALID_VALUE when name, the name that AS gives to
// an item of a SELECT or of RETURNING, breaks its rule. A name without quotes
// follows the rule of the names of objects. A name in quotes may also have
// uppercase letters, and the column of the result keeps the name as the
// statement writes it, so that a client can name a column in the case that
// its own language uses.
func CheckOutputName(name string, quoted bool) error {
	return checkName("output column", name, quoted)
}

// checkName checks name as CheckName does, and allows uppercase letters
// when upper is true.
func checkName(objectType, name string, upper bool) error {
	first := "lowercase letter"
	if upper {
		first = "letter"
	}
	if name == "" {
		//msgcheck:allow the type of an object is a constant of the callers
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the name of the %s is empty", objectType))
	}
	if len(name) > NameMaxBytes {
		start := name[:NameMaxBytes]
		for !utf8.ValidString(start) {
			start = start[:len(start)-1]
		}
		//msgcheck:allow the type of an object is a constant of the callers, and the message holds the start of the name of an object, which the rule allows
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the name of the %s that begins with %q has %d bytes, more than the limit of %d bytes of a name", objectType, start, len(name), NameMaxBytes))
	}
	for i := 0; i < len(name); i++ {
		switch c := name[i]; {
		case 'a' <= c && c <= 'z', c == '_', '0' <= c && c <= '9' && i > 0, upper && 'A' <= c && c <= 'Z':
		case '0' <= c && c <= '9':
			//msgcheck:allow the type of an object is a constant of the callers, and the name of an object is allowed in an error
			return dberr.New(reasons.InvalidValue, fmt.Sprintf("the name of the %s %q begins with a digit; a name begins with a %s or _", objectType, name, first))
		case 'A' <= c && c <= 'Z':
			//msgcheck:allow the type of an object is a constant of the callers, and the name of an object is allowed in an error
			return dberr.New(reasons.InvalidValue, fmt.Sprintf("the name of the %s %q has an uppercase letter; write the name in lowercase", objectType, name))
		case upper:
			//msgcheck:allow the name of an object is allowed in an error
			return dberr.New(reasons.InvalidValue, fmt.Sprintf("the name of the %s %q has a character that is not a letter, a digit, or _", objectType, name))
		default:
			//msgcheck:allow the type of an object is a constant of the callers, and the name of an object is allowed in an error
			return dberr.New(reasons.InvalidValue, fmt.Sprintf("the name of the %s %q has a character that is not a lowercase letter, a digit, or _", objectType, name))
		}
	}
	return nil
}

// TenantIDMaxBytes is the limit of the size of a tenant ID, in bytes.
const TenantIDMaxBytes = 128

// CheckTenantID returns INVALID_VALUE when s breaks the rule of tenant IDs:
// 1 to TenantIDMaxBytes bytes, each an ASCII letter, a digit, '.', '_', ':',
// or '-'. of names s in the message, such as "the field tenant of the
// request". The message holds no byte of s.
func CheckTenantID(s, of string) error {
	if len(s) == 0 {
		//msgcheck:allow the callers pass names built from constants and the names of objects
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("%s is empty, and a tenant ID has 1 to %d bytes", of, TenantIDMaxBytes))
	}
	if len(s) > TenantIDMaxBytes {
		//msgcheck:allow the callers pass names built from constants and the names of objects
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("%s has %d bytes, more than the limit of %d bytes of a tenant ID", of, len(s), TenantIDMaxBytes))
	}
	for i := range len(s) {
		if !tenantIDByte(s[i]) {
			//msgcheck:allow the callers pass names built from constants and the names of objects
			return dberr.New(reasons.InvalidValue, fmt.Sprintf("%s has a byte at the position %d that a tenant ID does not allow; a tenant ID has only ASCII letters, digits, '.', '_', ':', and '-'", of, i))
		}
	}
	return nil
}

// tenantIDByte reports whether a tenant ID can have the byte c.
func tenantIDByte(c byte) bool {
	switch {
	case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9':
		return true
	}
	return c == '.' || c == '_' || c == ':' || c == '-'
}

// CheckTenantValue returns INVALID_VALUE when t is a tenant type over STRING,
// Nullable or not, and v is a STRING that breaks the rule of tenant IDs, as
// CheckTenantID says. It returns nil for the other types and for NULL. It
// does not look into the parts of an Array, a Struct, or a Map: Check does.
func CheckTenantValue(t Type, v Value) error {
	if t.kind != Nominal || !t.nominal.IsTenant || v.kind != String {
		return nil
	}
	return CheckTenantID(v.s, "a value of the tenant type "+t.nominal.FullName())
}
