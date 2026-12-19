package types_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// withIDs returns t with the IDs of a column that gave its fields the IDs
// from 1 up, and the highest ID.
func withIDs(t *testing.T, typ types.Type) (types.Type, types.FieldID) {
	t.Helper()
	out, last, err := typ.GiveFieldIDs(0)
	if err != nil {
		t.Fatal(err)
	}
	return out, last
}

// ids returns the names and the IDs of the fields of each Struct in typ, in
// the order of a walk of the type, such as "a:1 b:2 [c:3]".
func ids(typ types.Type) string {
	var b strings.Builder
	var walk func(types.Type)
	walk = func(typ types.Type) {
		switch typ.Kind() {
		case types.Array:
			walk(typ.Elem())
		case types.Map:
			walk(typ.Value())
		case types.Struct:
			b.WriteString("[")
			for i, f := range typ.Fields() {
				if i > 0 {
					b.WriteString(" ")
				}
				fmt.Fprintf(&b, "%s:%d", f.Name, f.ID)
				walk(f.Type)
			}
			b.WriteString("]")
		case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
			types.String, types.Bytes, types.UUID, types.Timestamp, types.Date,
			types.Interval, types.JSON, types.Nominal:
		}
	}
	walk(typ)
	return b.String()
}

var nullInt64 = typestest.Nullable(int64Type)

// A field that AddStructField adds is the last field of its Struct, with
// the ID after the highest ID of the column, and its own Structs get the IDs
// after that. The path passes through Nullable, the elements of an Array,
// and the values of a Map. The other fields keep their IDs.
func TestAddStructFieldGivesTheNewFieldTheNextID(t *testing.T) {
	address := structOf(field("city", stringType), field("zip", nullInt64))
	for _, c := range []struct {
		name string
		typ  types.Type
		path []string
		add  types.Type
		want string
		last types.FieldID
	}{
		{"a Struct", structOf(field("a", int64Type), field("b", nullInt64)), []string{"c"}, nullInt64, "[a:1 b:2 c:3]", 3},
		{"a Nullable Struct", typestest.Nullable(structOf(field("a", int64Type))), []string{"c"}, nullInt64, "[a:1 c:2]", 2},
		{"a nested Struct", structOf(field("id", int64Type), field("address", address)), []string{"address", "country"}, typestest.Nullable(stringType), "[id:1 address:2[city:3 zip:4 country:5]]", 5},
		{"an Array of Structs", arrayOf(address), []string{"country"}, typestest.Nullable(stringType), "[city:1 zip:2 country:3]", 3},
		{"a Map of Structs", mapOf(stringType, structOf(field("n", int64Type))), []string{"m"}, nullInt64, "[n:1 m:2]", 2},
		{"a field with a Struct", structOf(field("a", int64Type)), []string{"s"}, typestest.Nullable(structOf(field("x", int64Type), field("y", int64Type))), "[a:1 s:2[x:3 y:4]]", 4},
	} {
		typ, last := withIDs(t, c.typ)
		got, gotLast, err := typ.AddStructField(c.path, c.add, last)
		if err != nil {
			t.Errorf("%s: AddStructField: %v", c.name, err)
			continue
		}
		if ids(got) != c.want || gotLast != c.last {
			t.Errorf("%s: AddStructField gives %s with the highest ID %d, want %s and %d", c.name, ids(got), gotLast, c.want, c.last)
		}
		if got.Nullable() != c.typ.Nullable() {
			t.Errorf("%s: AddStructField gives %s, which changed whether the column allows NULL", c.name, got)
		}
	}
}

// A field that is renamed keeps its ID, and a dropped field leaves its ID
// unused: a field that takes its name later gets a new ID.
func TestRenameAndDropStructFieldKeepTheIDs(t *testing.T) {
	typ, last := withIDs(t, arrayOf(structOf(field("a", int64Type), field("b", nullInt64), field("c", stringType))))
	renamed, err := typ.RenameStructField([]string{"b"}, "bb")
	if err != nil {
		t.Fatal(err)
	}
	if got := ids(renamed); got != "[a:1 bb:2 c:3]" {
		t.Errorf("after RENAME FIELD b TO bb, the fields are %s", got)
	}
	dropped, err := renamed.DropStructField([]string{"bb"})
	if err != nil {
		t.Fatal(err)
	}
	if got := ids(dropped); got != "[a:1 c:3]" {
		t.Errorf("after DROP FIELD bb, the fields are %s", got)
	}
	again, last, err := dropped.AddStructField([]string{"bb"}, nullInt64, last)
	if err != nil {
		t.Fatal(err)
	}
	if got := ids(again); got != "[a:1 c:3 bb:4]" || last != 4 {
		t.Errorf("after ADD FIELD bb again, the fields are %s with the highest ID %d, want [a:1 c:3 bb:4] and 4", got, last)
	}
}

// The helpers refuse a path that names no field or no Struct, a field
// that does not allow NULL, a field of a type that no column can have, a second field with one name, a name that breaks
// the rule of names, a Struct without fields, and a type over the limits.
func TestTheStructFieldHelpersRefuseWhatBreaksARule(t *testing.T) {
	address := structOf(field("city", stringType))
	typ, last := withIDs(t, structOf(field("id", int64Type), field("address", address)))
	many := make([]types.Field, types.MaxFields)
	for i := range many {
		many[i] = field(fmt.Sprintf("f%d", i), int64Type)
	}
	full, fullLast := withIDs(t, structOf(many...))
	deep := nullInt64
	for range types.MaxDepth - 1 {
		deep = typestest.Nullable(structOf(field("d", deep)))
	}
	add := func(typ types.Type, path []string, add types.Type, last types.FieldID) func() error {
		return func() error { _, _, err := typ.AddStructField(path, add, last); return err }
	}
	for _, c := range []struct {
		name string
		run  func() error
		want reasons.Error
	}{
		{"an added field that does not allow NULL", add(typ, []string{"n"}, int64Type, last), reasons.InvalidRequest},
		{"an added field of the type Nullable(Array)", add(typ, []string{"n"}, typestest.Nullable(arrayOf(int64Type)), last), reasons.InvalidRequest},
		{"an added field of the type Nullable(Map)", add(typ, []string{"n"}, typestest.Nullable(mapOf(stringType, int64Type)), last), reasons.InvalidRequest},
		{"an added field whose Struct holds a Nullable(Array) field", add(typ, []string{"n"}, typestest.Nullable(structOf(field("a", typestest.Nullable(arrayOf(int64Type))))), last), reasons.InvalidRequest},
		{"an added field with the name of a field", add(typ, []string{"address", "city"}, nullInt64, last), reasons.InvalidRequest},
		{"an added field in a field that is no Struct", add(typ, []string{"id", "x"}, nullInt64, last), reasons.InvalidRequest},
		{"an added field in a field that does not exist", add(typ, []string{"nowhere", "x"}, nullInt64, last), reasons.InvalidRequest},
		{"an added field of a column that holds no Struct", add(arrayOf(int64Type), []string{"x"}, nullInt64, 0), reasons.InvalidRequest},
		{"an added field whose name breaks the rule", add(typ, []string{"Bad Name"}, nullInt64, last), reasons.InvalidValue},
		{"an added field over the limit of fields", add(full, []string{"x"}, nullInt64, fullLast), reasons.InvalidValue},
		{"an added field over the limit of the nesting", add(typ, []string{"address", "deep"}, deep, last), reasons.InvalidValue},
		{"a field renamed to the name of a field", func() error { _, err := typ.RenameStructField([]string{"id"}, "address"); return err }, reasons.InvalidRequest},
		{"a field renamed that does not exist", func() error { _, err := typ.RenameStructField([]string{"address", "zip"}, "z"); return err }, reasons.InvalidRequest},
		{"a field renamed to a name that breaks the rule", func() error { _, err := typ.RenameStructField([]string{"id"}, "Bad Name"); return err }, reasons.InvalidValue},
		{"a dropped field that does not exist", func() error { _, err := typ.DropStructField([]string{"zip"}); return err }, reasons.InvalidRequest},
		{"a dropped field that is the only field", func() error { _, err := typ.DropStructField([]string{"address", "city"}); return err }, reasons.InvalidRequest},
	} {
		if got := reasonOf(c.run()); got != c.want {
			t.Errorf("%s: the reason is %v, want %v", c.name, got, c.want)
		}
	}
	if _, _, err := typ.AddStructField([]string{"x"}, nullInt64, ^types.FieldID(0)); err == nil {
		t.Error("AddStructField after the column gave every field ID: no error")
	}
}
