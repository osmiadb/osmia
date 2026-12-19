package jsonvalue

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// mustPath returns the steps of the path text.
func mustPath(t *testing.T, text string) Path {
	t.Helper()
	p, err := ParsePath(text)
	if err != nil {
		t.Fatalf("ParsePath(%q): %v", text, err)
	}
	return p
}

// A path is $ and the steps .key, ."key", and [n].
func TestParsePathReadsTheSteps(t *testing.T) {
	for _, c := range []struct {
		in   string
		want Path
	}{
		{`$`, nil},
		{`$.a`, Path{{Key: "a"}}},
		{`$._a1.B_2`, Path{{Key: "_a1"}, {Key: "B_2"}}},
		{`$."a.b"`, Path{{Key: "a.b"}}},
		{`$.""`, Path{{Key: ""}}},
		{`$."A\"\n😀"`, Path{{Key: "A\"\n😀"}}},
		{`$[0]`, Path{{IsIndex: true}}},
		{`$[12][007]`, Path{{Index: 12, IsIndex: true}, {Index: 7, IsIndex: true}}},
		{`$.a[1]."b c"[2]`, Path{{Key: "a"}, {Index: 1, IsIndex: true}, {Key: "b c"}, {Index: 2, IsIndex: true}}},
		{`$[99999999999999999999999]`, Path{{Index: math.MaxInt, IsIndex: true}}},
	} {
		got, err := ParsePath(c.in)
		if err != nil || !slices.Equal(got, c.want) {
			t.Errorf("ParsePath(%q) = %v, %v, want %v", c.in, got, err, c.want)
		}
	}
}

// Every other form, and every malformed path, is INVALID_VALUE.
func TestParsePathRefusesOtherForms(t *testing.T) {
	for _, in := range []string{
		``, `a`, `.a`, ` $`, `$ `, `$. a`, `$.a b`, `lax $.a`, `strict $.a`,
		`$[*]`, `$.*`, `$..a`, `$[last]`, `$[1 to 3]`, `$[0,1]`, `$.a?(@.b == 1)`, `$.a.size()`, `$.type()`,
		`$.1a`, `$.é`, `$.a-b`, `$.`, `$[`, `$[]`, `$[-1]`, `$[1`, `$[1]]`, `$[ 1]`, `$[+1]`, `$[1.0]`,
		`$."a`, `$."a\"`, `$."\x"`, `$."\ud800"`, "$.\"a\x01\"", `$a`, `$$`,
	} {
		p, err := ParsePath(in)
		if err == nil {
			t.Errorf("ParsePath(%q) = %v, want an error", in, p)
			continue
		}
		e := err.DBError(dberr.Sprintf("the path of x"))
		if e.Reason() != reasons.InvalidValue || !strings.HasPrefix(e.Error(), "the path of x is not valid: it ") {
			t.Errorf("ParsePath(%q): %v, want INVALID_VALUE", in, e)
		}
	}
}

// A path follows the document as it is. A step that does not fit the
// document matches nothing: a key of a value that is not an object, a
// missing key, an element of a value that is not an array, and an element
// past the end. An array is not unwrapped.
func TestFindFollowsThePath(t *testing.T) {
	doc := `{"a":{"b":[10,{"c":"x"},[true]],"d.e":null},"f":"s","g":1.50,"h\n":{}}`
	for _, c := range []struct {
		path string
		want string
		ok   bool
	}{
		{`$`, doc, true},
		{`$.a.b[0]`, `10`, true},
		{`$.a.b[1].c`, `"x"`, true},
		{`$.a.b[2]`, `[true]`, true},
		{`$.a.b[2][0]`, `true`, true},
		{`$.a."d.e"`, `null`, true},
		{`$.g`, `1.50`, true},
		{`$."h\n"`, `{}`, true},
		{`$."f"`, `"s"`, true},
		// Nothing matches.
		{`$.x`, "", false},
		{`$.a.d`, "", false},
		{`$.f.x`, "", false},
		{`$.a.b.c`, "", false},
		{`$.a.b[3]`, "", false},
		{`$.a.b[99999999999999999999]`, "", false},
		{`$[0]`, "", false},
		{`$.a.b[1][0]`, "", false},
		// No unwrapping: .c of the array is not .c of its element.
		{`$.a.b.c`, "", false},
		{`$.g[0]`, "", false},
	} {
		got, ok := Find(doc, mustPath(t, c.path))
		if got.Text() != c.want || ok != c.ok {
			t.Errorf("Find(%s) = %q, %v, want %q, %v", c.path, got, ok, c.want, c.ok)
		}
	}
	// A string with brackets and escaped quotes does not end the value.
	tricky := mustParse(t, `[{"a":"]}\"{["},"x"]`)
	if got, ok := Find(tricky, mustPath(t, `$[1]`)); !ok || got.Text() != `"x"` {
		t.Errorf("Find($[1]) of %s = %q, %v", tricky, got, ok)
	}
}

// json_value gives the characters of a string, a number as written, and
// true or false; null, an object, and an array give nothing.
func TestScalar(t *testing.T) {
	for _, c := range []struct {
		in, want string
		ok       bool
	}{
		{`"a\"\nb"`, "a\"\nb", true},
		{`""`, "", true},
		{`1.50`, "1.50", true},
		{`-1E5`, "-1E5", true},
		{`true`, "true", true},
		{`false`, "false", true},
		{`null`, "", false},
		{`{}`, "", false},
		{`[1]`, "", false},
	} {
		got, ok := Scalar(c.in)
		if got != c.want || ok != c.ok {
			t.Errorf("Scalar(%s) = %q, %v, want %q, %v", c.in, got, ok, c.want, c.ok)
		}
	}
}

// json_set replaces what is there, adds a missing key in the order of the
// keys with empty objects for the missing keys before it, and never makes an
// array longer.
func TestSetFollowsTheTable(t *testing.T) {
	for _, c := range []struct {
		doc, path, value, want string
	}{
		{`{}`, `$.a.b`, `1`, `{"a":{"b":1}}`},
		{`{"a":1}`, `$.a`, `2`, `{"a":2}`},
		{`{"a":1,"c":3}`, `$.b`, `2`, `{"a":1,"b":2,"c":3}`},
		{`{"b":1}`, `$.a`, `0`, `{"a":0,"b":1}`},
		{`{"a":1}`, `$.b`, `2`, `{"a":1,"b":2}`},
		{`{"a":{"x":1}}`, `$.a.y.z`, `"v"`, `{"a":{"x":1,"y":{"z":"v"}}}`},
		{`{"a":[1,2,3]}`, `$.a[1]`, `{"k":null}`, `{"a":[1,{"k":null},3]}`},
		{`[[1],[2]]`, `$[1][0]`, `[]`, `[[1],[[]]]`},
		{`[1]`, `$`, `"all"`, `"all"`},
		{`{"a":1}`, `$."a.b"`, `2`, `{"a":1,"a.b":2}`},
		// The order of the keys is the order of their characters, not of
		// their escapes: "\n" is before "A".
		{`{"A":1}`, `$."\n"`, `2`, `{"\n":2,"A":1}`},
	} {
		got, err := Set(mustParse(t, c.doc), mustPath(t, c.path), c.value)
		if err != nil || got.Text() != c.want {
			t.Errorf("Set(%s, %s, %s) = %q, %v, want %q", c.doc, c.path, c.value, got, err, c.want)
			continue
		}
		if canon := mustParse(t, got.Text()); canon != got.Text() {
			t.Errorf("Set(%s, %s, %s) = %q, which is not a text form (%q)", c.doc, c.path, c.value, got, canon)
		}
	}
}

// json_set fails for a missing element, for a key of a value that is not
// an object, and for an element of a value that is not an array. JSON
// null is neither an object nor an array.
func TestSetFails(t *testing.T) {
	for _, c := range []struct {
		doc, path, problem string
	}{
		{`[1]`, `$[1]`, "has the step 1 [n], and the array there has no element n"},
		{`{"a":[]}`, `$.a[0]`, "has the step 2 [n], and the array there has no element n"},
		{`[1]`, `$.a`, "has the step 1 .key, and the value there is not an object"},
		{`{"a":null}`, `$.a.b`, "has the step 2 .key, and the value there is not an object"},
		{`{"a":1}`, `$[0]`, "has the step 1 [n], and the value there is not an array"},
		{`{"a":null}`, `$.a[0]`, "has the step 2 [n], and the value there is not an array"},
		// A missing key gets an empty object, which is not an array.
		{`{}`, `$.a.b[0]`, "has the step 3 [n], and the value there is not an array"},
		{`{}`, `$.a[0].b`, "has the step 2 [n], and the value there is not an array"},
	} {
		got, err := Set(mustParse(t, c.doc), mustPath(t, c.path), `1`)
		if err == nil {
			t.Errorf("Set(%s, %s) = %q, want an error", c.doc, c.path, got)
			continue
		}
		e := err.DBError(dberr.Sprintf("the function json_set"))
		if e.Reason() != reasons.InvalidValue || !strings.Contains(e.Error(), c.problem) {
			t.Errorf("Set(%s, %s): %v, want INVALID_VALUE with %q", c.doc, c.path, e, c.problem)
		}
	}
}

// The result of json_set nests at most MaxDepth levels: the steps of the
// path and the levels of the value.
func TestSetKeepsTheDepth(t *testing.T) {
	value := strings.Repeat("[", MaxDepth-2) + strings.Repeat("]", MaxDepth-2)
	if got, err := Set(`{}`, mustPath(t, `$.a.b`), value); err != nil || Depth(got.Text()) != MaxDepth {
		t.Errorf("Set at depth %d: %v, depth %d", MaxDepth, err, Depth(got.Text()))
	}
	if got, err := Set(`{}`, mustPath(t, `$.a.b.c`), value); err == nil || !strings.Contains(err.Error(), "limit of 100 levels") {
		t.Errorf("Set at depth %d = %d levels, %v, want an error", MaxDepth+1, Depth(got.Text()), err)
	}
}

// json_remove removes a member or an element, keeps a document that the
// path does not match, and refuses $ alone.
func TestRemove(t *testing.T) {
	for _, c := range []struct {
		doc, path, want string
	}{
		{`{"a":1,"b":2}`, `$.a`, `{"b":2}`},
		{`{"a":1,"b":2}`, `$.b`, `{"a":1}`},
		{`{"a":1,"b":2,"c":3}`, `$.b`, `{"a":1,"c":3}`},
		{`{"a":1}`, `$.a`, `{}`},
		{`["a","b","c"]`, `$[1]`, `["a","c"]`},
		{`["a","b","c"]`, `$[0]`, `["b","c"]`},
		{`["a","b","c"]`, `$[2]`, `["a","b"]`},
		{`[[1]]`, `$[0][0]`, `[[]]`},
		{`{"a":{"b":[1,{"c":2,"d":3}]}}`, `$.a.b[1].c`, `{"a":{"b":[1,{"d":3}]}}`},
		{`{"a":"x,y","b":2}`, `$.a`, `{"b":2}`},
		// Nothing matches.
		{`{"a":1}`, `$.b`, `{"a":1}`},
		{`{"a":1}`, `$.a.b`, `{"a":1}`},
		{`{"a":1}`, `$.x.y`, `{"a":1}`},
		{`[1]`, `$[1]`, `[1]`},
		{`[1]`, `$.a`, `[1]`},
	} {
		got, err := Remove(mustParse(t, c.doc), mustPath(t, c.path))
		if err != nil || got.Text() != c.want {
			t.Errorf("Remove(%s, %s) = %q, %v, want %q", c.doc, c.path, got, err, c.want)
		}
	}
	if got, err := Remove(`{"a":1}`, nil); err == nil {
		t.Errorf("Remove($) = %q, want an error", got)
	}
}

// Containment follows the table of the kinds.
func TestContains(t *testing.T) {
	for _, c := range []struct {
		doc, candidate string
		want           bool
	}{
		{`{"a":1,"b":2}`, `{}`, true},
		{`{"a":1,"b":2}`, `{"a":1}`, true},
		{`{"a":1,"b":2}`, `{"a":1.0}`, true},
		{`{"a":1}`, `{"a":1,"b":2}`, false},
		{`{"a":1}`, `{"a":2}`, false},
		{`{"a":{"b":1,"c":2}}`, `{"a":{"c":2}}`, true},
		{`{"items":[{"sku":"x","n":1},{"sku":"y"}]}`, `{"items":[{"sku":"x"}]}`, true},
		{`{"items":[{"sku":"y"}]}`, `{"items":[{"sku":"x"}]}`, false},
		{`[1,2]`, `[2]`, true},
		{`[1,2]`, `[2,1,2]`, true},
		{`[1,2]`, `[]`, true},
		{`[]`, `[]`, true},
		{`[1,2]`, `[3]`, false},
		{`[1,2]`, `2`, false},
		{`[[1,2],3]`, `[[1]]`, true},
		{`[[1,2],3]`, `[1]`, false},
		{`"a"`, `"a"`, true},
		{`"a"`, `"b"`, false},
		{`1`, `1.0`, true},
		{`null`, `null`, true},
		{`true`, `false`, false},
		{`{}`, `[]`, false},
		{`[]`, `{}`, false},
		{`1`, `[1]`, false},
		{`{"a":1}`, `1`, false},
		{`null`, `{}`, false},
		{`[1.0,"a",true,null,false]`, `[1e0,"a",null,true,10e-1,false]`, true},
		{`[0]`, `[-0.0,0e5]`, true},
		{`[1,2]`, `[1,3]`, false},
		{`["1"]`, `[1]`, false},
		{`[1]`, `["1"]`, false},
		{`[true]`, `[false]`, false},
		{`[null]`, `["null"]`, false},
		{`["a\u0000"]`, `["a\u0000"]`, true},
		{`[{"a":1},[1]]`, `[[1],{"a":1}]`, true},
		{`[{"a":1}]`, `[[1]]`, false},
		{`[[1]]`, `[{"a":1}]`, false},
		{`[1,{"a":1}]`, `[{}]`, true},
		{`[1,[2,[3]]]`, `[[[3]],1]`, true},
	} {
		got, err := Contains(mustParse(t, c.doc), mustParse(t, c.candidate), unlimited{})
		if err != nil || got != c.want {
			t.Errorf("Contains(%s, %s) = %v, %v, want %v", c.doc, c.candidate, got, err, c.want)
		}
	}
}

// unlimited is a Work that never stops Contains.
type unlimited struct{}

func (unlimited) Pass(int) error { return nil }

// errStopped is the error with which a stopAt stops Contains.
var errStopped = errors.New("the account stopped Contains")

// stopAt is a Work that counts the passes and their sizes, and stops
// Contains from the pass number at, counted from 1.
type stopAt struct {
	at, passes, size int
}

func (w *stopAt) Pass(size int) error {
	w.passes++
	w.size += size
	if w.passes >= w.at {
		return errStopped
	}
	return nil
}

// arrayOf returns the array of the elements that elem gives for 0 to n-1,
// in the reverse order when reverse is true.
func arrayOf(n int, reverse bool, elem func(i int) string) string {
	parts := make([]string, n)
	for i := range parts {
		k := i
		if reverse {
			k = n - 1 - i
		}
		parts[i] = elem(k)
	}
	return "[" + strings.Join(parts, ",") + "]"
}

// Contains finds the scalars of an array by a hash: for two arrays of
// scalars, it counts a pass for each element and the arrays, with their
// bytes, also when each element of the candidate is at the other end of the
// document. It compares the objects of two arrays in pairs, counts a pass
// for each pair, and stops with the error of its account.
func TestContainsCountsItsWork(t *testing.T) {
	const n = 2000
	numbers := func(i int) string { return fmt.Sprintf("%d.0", i) }
	doc, candidate := arrayOf(n, false, numbers), arrayOf(n, true, strconv.Itoa)
	w := &stopAt{at: math.MaxInt}
	if in, err := Contains(doc, candidate, w); err != nil || !in {
		t.Fatalf("Contains of the numbers = %v, %v, want true", in, err)
	}
	if want := 1 + 2*n; w.passes != want || w.size >= 2*(len(doc)+len(candidate)) {
		t.Errorf("Contains of two arrays of %d numbers counted %d passes of %d bytes, want %d passes of less than twice the %d bytes of both", n, w.passes, w.size, want, len(doc)+len(candidate))
	}
	object := func(i int) string { return fmt.Sprintf(`{"k":%d}`, i) }
	doc, candidate = arrayOf(n/10, false, object), arrayOf(n/10, true, object)
	w = &stopAt{at: math.MaxInt}
	if in, err := Contains(doc, candidate, w); err != nil || !in {
		t.Fatalf("Contains of the objects = %v, %v, want true", in, err)
	}
	// The object k of the candidate is the object k of the document, which
	// Contains reaches after k other objects.
	if pairs := (n / 10) * (n/10 + 1) / 2; w.passes < pairs {
		t.Errorf("Contains of two arrays of %d objects counted %d passes, want a pass for each of the %d pairs that it compares", n/10, w.passes, pairs)
	}
	w = &stopAt{at: 10}
	if in, err := Contains(doc, candidate, w); !errors.Is(err, errStopped) || in || w.passes != 10 {
		t.Errorf("Contains in an account that stops at the pass 10 = %v, %v after %d passes, want the error of the account at once", in, err, w.passes)
	}
}

func TestDepth(t *testing.T) {
	for _, c := range []struct {
		in   string
		want int
	}{
		{`1`, 0}, {`"[{"`, 0}, {`[]`, 1}, {`{"a":[{}]}`, 3}, {`[[1],{"b":"]]]"}]`, 2},
	} {
		if got := Depth(c.in); got != c.want {
			t.Errorf("Depth(%s) = %d, want %d", c.in, got, c.want)
		}
	}
}
