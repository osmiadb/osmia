package model

import (
	"fmt"
	"go/token"
	"go/types"
	"maps"
	"strconv"
	"strings"
	"unicode"

	"google.golang.org/protobuf/reflect/protoreflect"
)

// CasesIdent is the identifier of the struct that has one field for each
// item of a token list.
const CasesIdent = "Cases"

// TokenTableNames holds the package-level identifiers that a generated token
// table declares besides Cases and the token methods.
type TokenTableNames struct {
	count    string
	newTable string
	table    string
}

// Count returns the identifier for the token count constant.
func (t TokenTableNames) Count() string { return t.count }

// NewTable returns the identifier for the table constructor function.
func (t TokenTableNames) NewTable() string { return t.newTable }

// Table returns the identifier for the token table type.
func (t TokenTableNames) Table() string { return t.table }

// Reserved returns the identifiers reserved by the generated token table.
func (t TokenTableNames) Reserved() []string {
	return []string{t.count, CasesIdent, t.newTable, t.table}
}

// DefaultTokenNames returns the token table identifiers for packages where no
// item collides with them.
func DefaultTokenNames() TokenTableNames {
	return TokenTableNames{count: "Count", newTable: "NewTable", table: "Table"}
}

// FunctionTokenNames returns the token table identifiers for package functions,
// where count and Table are already taken.
func FunctionTokenNames() TokenTableNames {
	return TokenTableNames{count: "FunctionCount", newTable: "NewFunctionTable", table: "FunctionTable"}
}

// GoName returns the exported Go identifier for a name. Each part between the
// separators "_", "-", and "." becomes one word.
func GoName(name string) string {
	var b strings.Builder
	for part := range strings.FieldsFuncSeq(name, func(r rune) bool { return r == '_' || r == '-' || r == '.' }) {
		lower := strings.ToLower(part)
		b.WriteString(strings.ToUpper(lower[:1]) + lower[1:])
	}
	return b.String()
}

// CamelName returns the exported Go identifier for a name in camel case,
// preserving interior casing while uppercasing the start of each separated part.
func CamelName(name string) string {
	var b strings.Builder
	for part := range strings.FieldsFuncSeq(name, func(r rune) bool { return r == '_' || r == '-' || r == '.' }) {
		b.WriteString(strings.ToUpper(part[:1]) + part[1:])
	}
	return b.String()
}

// StatementIdent returns the exported Go identifier for a statement name.
func StatementIdent(name string) string {
	var b strings.Builder
	for part := range strings.FieldsFuncSeq(name, func(r rune) bool { return r == ' ' || r == '_' || r == '(' || r == ')' }) {
		lower := strings.ToLower(part)
		b.WriteString(strings.ToUpper(lower[:1]) + lower[1:])
	}
	return b.String()
}

// LowerFirst returns s with its first byte lowercased.
func LowerFirst(s string) string {
	return strings.ToLower(s[:1]) + s[1:]
}

// eventBodyNames are identifiers used inside generated event functions besides
// their parameters.
var eventBodyNames = map[string]bool{"slog": true, "slices": true, "dberr": true, "msgStrings": true, "r": true}

// ParamName returns the Go parameter name for a snake_case field name. It
// turns a non-initial "id" into "ID" and appends "_" when the result collides
// with a Go keyword, predeclared identifier, or eventBodyNames entry.
func ParamName(field string) string {
	parts := strings.Split(field, "_")
	for i := 1; i < len(parts); i++ {
		if parts[i] == "id" {
			parts[i] = "ID"
		} else {
			parts[i] = strings.ToUpper(parts[i][:1]) + parts[i][1:]
		}
	}
	name := strings.Join(parts, "")
	if token.IsKeyword(name) || types.Universe.Lookup(name) != nil || eventBodyNames[name] {
		name += "_"
	}
	return name
}

// EnumPrefix returns the upper snake-case prefix (including trailing "_")
// required on values of enum e.
func EnumPrefix(e protoreflect.EnumDescriptor) string {
	var b strings.Builder
	name := string(e.Name())
	for i, r := range name {
		if i > 0 && unicode.IsUpper(r) && !unicode.IsUpper(rune(name[i-1])) {
			b.WriteByte('_')
		}
		b.WriteRune(unicode.ToUpper(r))
	}
	return b.String() + "_"
}

// ShortName returns the name of an enum value without its enum prefix, in
// lowercase.
func ShortName(ev protoreflect.EnumValueDescriptor) string {
	return strings.ToLower(strings.TrimPrefix(string(ev.Name()), EnumPrefix(ev.Parent().(protoreflect.EnumDescriptor))))
}

// EnumValues returns the non-zero values of enum e in declaration order.
func EnumValues(e protoreflect.EnumDescriptor) []protoreflect.EnumValueDescriptor {
	var out []protoreflect.EnumValueDescriptor
	for i := range e.Values().Len() {
		if ev := e.Values().Get(i); ev.Number() != 0 {
			out = append(out, ev)
		}
	}
	return out
}

// EnumType returns the Go type name for enum e.
func EnumType(e protoreflect.EnumDescriptor) string {
	name := string(e.Name())
	return strings.ToUpper(name[:1]) + name[1:]
}

// EnumConst returns the Go constant name for enum value ev.
func EnumConst(ev protoreflect.EnumValueDescriptor) string {
	return EnumType(ev.Parent().(protoreflect.EnumDescriptor)) + GoName(ShortName(ev))
}

// checkItemNames checks that item names are valid, unique, and map to distinct
// Go identifiers that do not collide with idents.
func checkItemNames(p string, names []string, idents map[string]string) error {
	idents = maps.Clone(idents)
	seen := map[string]bool{}
	for i, name := range names {
		if !itemNameRE.MatchString(name) {
			return fmt.Errorf("%s: item %d: the name %q must be letters and digits, with one \"_\", \"-\", or \".\" between them", p, i+1, name)
		}
		if seen[name] {
			return fmt.Errorf("%s: item %d: the name %q is not unique", p, i+1, name)
		}
		seen[name] = true
		id := GoName(name)
		if other, ok := idents[id]; ok {
			return fmt.Errorf("%s: item %d: the name %q gives the Go identifier %s, which %s also gives", p, i+1, name, id, other)
		}
		idents[id] = strconv.Quote(name)
	}
	return nil
}
