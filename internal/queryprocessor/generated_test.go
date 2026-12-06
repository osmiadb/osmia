package queryprocessor

import (
	"reflect"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A generated column can take a field out of a Struct and a value out of a
// Map, and an index of it has an entry with the value of the expression
// for each row: INSERT, UPDATE of the columns that the expression reads,
// and INSERT ... SELECT keep the entries in step with the rows.
func TestTheIndexOfAGeneratedColumnHasTheValuesOfItsExpression(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l,
		step("CREATE TABLE people (id INT64, addr Struct(city STRING, zip Nullable(STRING)), attrs Map(STRING, STRING), "+
			"city STRING AS (addr.city) STORED, color Nullable(STRING) AS (attrs['color']) STORED, PRIMARY KEY (id), INDEX (city), INDEX (color))"),
	)
	batch(t, l,
		step("INSERT INTO people (id, addr, attrs) VALUES (1, STRUCT('Tokyo', NULL), MAP['color' => 'red'])"),
		step("INSERT INTO people (attrs, id, addr) VALUES (MAP[], 2, STRUCT('Osaka', '530'))"),
	)
	check := func(when string, want ...[]types.Value) {
		t.Helper()
		checkTableBitmapState(t, when, lastState(t, e), "people")
		res := query(t, l, "SELECT id, city, color FROM people ORDER BY id")
		if !reflect.DeepEqual(res.Rows, want) {
			t.Errorf("%s: the rows of people have the generated values %v, want %v", when, res.Rows, want)
		}
	}
	red, null := types.StringValue("red"), types.Null()
	check("after INSERT",
		row(types.Int64Value(1), types.StringValue("Tokyo"), red),
		row(types.Int64Value(2), types.StringValue("Osaka"), null))
	batch(t, l, step("UPDATE people SET addr = STRUCT('Kyoto', '600') WHERE id = 1"), step("UPDATE people SET attrs = MAP['color' => 'blue'] WHERE id = 2"))
	check("after UPDATE",
		row(types.Int64Value(1), types.StringValue("Kyoto"), red),
		row(types.Int64Value(2), types.StringValue("Osaka"), types.StringValue("blue")))
	batch(t, l, step("INSERT INTO people (id, addr, attrs) SELECT id + 10, addr, attrs FROM people"))
	check("after INSERT ... SELECT",
		row(types.Int64Value(1), types.StringValue("Kyoto"), red),
		row(types.Int64Value(2), types.StringValue("Osaka"), types.StringValue("blue")),
		row(types.Int64Value(11), types.StringValue("Kyoto"), red),
		row(types.Int64Value(12), types.StringValue("Osaka"), types.StringValue("blue")))
}
