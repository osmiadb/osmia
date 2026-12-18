package opt_test

import (
	"encoding/json/v2"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
)

func TestTheZeroValHoldsNoValueAndEqualsNone(t *testing.T) {
	var zero opt.Val[int]
	if zero.IsSome() {
		t.Error("the zero Val holds a value")
	}
	if v, ok := zero.Get(); ok || v != 0 {
		t.Errorf("zero.Get() = %d, %t; want 0, false", v, ok)
	}
	if zero != opt.None[int]() {
		t.Error("the zero Val is not None")
	}
}

func TestSomeHoldsItsValueAlsoTheZeroValue(t *testing.T) {
	for _, x := range []int{0, -1, 7} {
		v := opt.Some(x)
		if got, ok := v.Get(); !ok || got != x || !v.IsSome() {
			t.Errorf("Some(%d).Get() = %d, %t", x, got, ok)
		}
	}
	if opt.Some("") == opt.None[string]() {
		t.Error(`Some("") equals None`)
	}
}

func TestValsCompareByPresenceAndValue(t *testing.T) {
	vals := []opt.Val[int]{opt.None[int](), opt.Some(0), opt.Some(1)}
	for i, a := range vals {
		for j, b := range vals {
			if (a == b) != (i == j) {
				t.Errorf("vals[%d] == vals[%d] is %t", i, j, a == b)
			}
		}
	}
	if a, b := opt.Some(3), opt.Some(1+2); a != b {
		t.Errorf("%+v != %+v", a, b)
	}
}

type record struct {
	A opt.Val[int64]    `json:"a"`
	B opt.Val[string]   `json:"b"`
	C opt.Val[[]string] `json:"c"`
}

func TestJSONKeepsThePresenceOfEachValue(t *testing.T) {
	cases := []struct {
		in   record
		want string
	}{
		{record{}, `{"a":null,"b":null,"c":null}`},
		{record{A: opt.Some[int64](0), B: opt.Some(""), C: opt.Some([]string{})}, `{"a":0,"b":"","c":[]}`},
		{record{A: opt.Some[int64](-9), B: opt.Some("x"), C: opt.Some([]string{"y"})}, `{"a":-9,"b":"x","c":["y"]}`},
	}
	for _, c := range cases {
		b, err := json.Marshal(c.in)
		if err != nil {
			t.Fatal(err)
		}
		if string(b) != c.want {
			t.Errorf("Marshal(%+v) = %s; want %s", c.in, b, c.want)
		}
		var out record
		if err := json.Unmarshal(b, &out); err != nil {
			t.Fatalf("Unmarshal(%s): %v", b, err)
		}
		for name, pair := range map[string][2]bool{
			"a": {c.in.A.IsSome(), out.A.IsSome()},
			"b": {c.in.B.IsSome(), out.B.IsSome()},
			"c": {c.in.C.IsSome(), out.C.IsSome()},
		} {
			if pair[0] != pair[1] {
				t.Errorf("the presence of %s of %s: %t after the round trip, want %t", name, b, pair[1], pair[0])
			}
		}
		if out.A != c.in.A || out.B != c.in.B {
			t.Errorf("Unmarshal(%s) = %+v; want %+v", b, out, c.in)
		}
	}
}

func TestUnmarshalOfNullClearsAValueThatWasThere(t *testing.T) {
	v := opt.Some(5)
	if err := json.Unmarshal([]byte("null"), &v); err != nil {
		t.Fatal(err)
	}
	if v != opt.None[int]() {
		t.Errorf("after null, v = %+v; want None", v)
	}
}

func TestUnmarshalFailsOnAValueOfAnotherType(t *testing.T) {
	var v opt.Val[int]
	if err := json.Unmarshal([]byte(`"x"`), &v); err == nil {
		t.Errorf("Unmarshal of a string into Val[int]: no error, v = %+v", v)
	}
}

func TestValMakesNoAllocation(t *testing.T) {
	var sink int
	n := testing.AllocsPerRun(100, func() {
		v := opt.Some(sink + 1)
		if x, ok := v.Get(); ok {
			sink = x
		}
		if opt.None[int]().IsSome() {
			sink++
		}
	})
	if n != 0 {
		t.Errorf("Some, Get, None, and IsSome make %v allocations; want 0", n)
	}
}
