package sqltypes

import "testing"

// names gives each type its name, as Name returns it.
var names = Cases[string]{
	Bool:      "BOOL",
	Int64:     "INT64",
	Uint64:    "UINT64",
	Decimal:   "DECIMAL",
	Float64:   "FLOAT64",
	String:    "STRING",
	Bytes:     "BYTES",
	Uuid:      "UUID",
	Timestamp: "TIMESTAMP",
	Date:      "DATE",
	Interval:  "INTERVAL",
	Json:      "JSON",
	Array:     "Array",
	Struct:    "Struct",
	Map:       "Map",
}

// The table, Match, and IdentName give each type the value of its own field,
// and the zero Type the zero value.
func TestTheTableAndMatchGiveTheFieldOfEachType(t *testing.T) {
	all := All()
	if len(all) != Count {
		t.Fatalf("All returns %d types, but Count is %d", len(all), Count)
	}
	table := NewTable(names)
	for _, typ := range all {
		if got := table.Get(typ); got != typ.Name() {
			t.Errorf("the table gives %q for the type %s", got, typ.Name())
		}
		if got := typ.Match(names); got != typ.Name() {
			t.Errorf("Match gives %q for the type %s", got, typ.Name())
		}
		if got := typ.IdentName(); got != typ.Name() {
			t.Errorf("IdentName returns %q for the type %s", got, typ.Name())
		}
	}
	if got := table.Get(Type{}); got != "" {
		t.Errorf("the table gives %q for the zero Type, want the zero value", got)
	}
	if got := (Type{}).Match(names); got != "" {
		t.Errorf("Match gives %q for the zero Type, want the zero value", got)
	}
}
