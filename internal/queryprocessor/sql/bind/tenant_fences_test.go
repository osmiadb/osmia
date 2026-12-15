package bind

import (
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// FENCE TENANT REPLACE takes the fence ID, a UUID: a bare parameter takes
// UUID, NULL binds and fails when the statement runs, and an expression of
// another type fails with TYPE_MISMATCH. FENCE TENANT and UNFENCE TENANT
// bind with their forms.
func TestFenceTenantTakesAUUID(t *testing.T) {
	var n int
	c := oneTable{t: items(t), reads: &n}
	b, err := bindInBound(t, "FENCE TENANT REPLACE $id", c, c)
	if err != nil {
		t.Fatal(err)
	}
	if len(b.Params) != 1 || b.Params[0].Type.ValueType().Kind() != types.UUID {
		t.Fatalf("the parameter of FENCE TENANT REPLACE has the specs %+v, want UUID", b.Params)
	}
	for sql, want := range map[string]reasons.Error{
		"FENCE TENANT REPLACE NULL":                                                 {},
		"FENCE TENANT REPLACE '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'":               {},
		"FENCE TENANT REPLACE CAST('0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091' AS UUID)": {},
		"FENCE TENANT REPLACE 1":                                                    reasons.TypeMismatch,
		"FENCE TENANT REPLACE TRUE":                                                 reasons.TypeMismatch,
	} {
		if _, err := bindIn(t, sql, c, c); reasonOf(err) != want || (want == reasons.Error{}) && err != nil {
			t.Errorf("bind %q = %v, want the reason %v", sql, err, want)
		}
	}
	for sql, want := range map[string]Statement{
		"FENCE TENANT":         &FenceTenant{},
		"FENCE TENANT FORCE":   &FenceTenant{Force: true},
		"UNFENCE TENANT":       &UnfenceTenant{},
		"UNFENCE TENANT FORCE": &UnfenceTenant{Force: true},
	} {
		got, err := bindIn(t, sql, c, c)
		if err != nil {
			t.Fatalf("bind %q: %v", sql, err)
		}
		switch w := want.(type) {
		case *FenceTenant:
			if f, ok := got.(*FenceTenant); !ok || f.Force != w.Force || f.Replace != nil {
				t.Errorf("bind %q = %#v, want %#v", sql, got, want)
			}
		case *UnfenceTenant:
			if u, ok := got.(*UnfenceTenant); !ok || *u != *w {
				t.Errorf("bind %q = %#v, want %#v", sql, got, want)
			}
		}
	}
}
