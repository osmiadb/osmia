package bind

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// unlimited is a Work that never stops an evaluation.
type unlimited struct{}

func (unlimited) Pass(int) error { return nil }

// errStopped is the error with which a stopAt stops an evaluation.
var errStopped = errors.New("the account stopped the evaluation")

// stopAt is a Work that counts the passes and their sizes, and stops the
// evaluation from the pass number at, counted from 1.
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

// evalWith binds SELECT expr with the values params of its parameters, and
// evaluates expr in an Env whose account is w.
func evalWith(t *testing.T, expr string, params []types.Value, w Work) (types.Value, error) {
	t.Helper()
	var n int
	cat := oneTable{t: items(t), reads: &n}
	s, err := bindIn(t, "SELECT "+expr+" AS v", cat, cat)
	if err != nil {
		t.Fatalf("bind %s: %v", expr, err)
	}
	return s.(*Select).Items[0].Eval(nil, &Env{Params: params, Work: w})
}

// The values of the parameters of the steps whose time grows with their
// size.
var (
	long      = types.StringValue(strings.Repeat("a", 64<<10))
	longJSON  = types.JSONValue("[" + strings.Repeat("1,", 8<<10) + "1]")
	longArray = types.ArrayValue(slices.Repeat([]types.Value{types.StringValue("a")}, 8<<10))
)

// Each step whose time grows with the size of its values counts at least
// that size in the account before it gives its value, and stops with the
// error of the account. A step of small values counts nothing.
func TestEachStepCountsTheSizeOfItsValues(t *testing.T) {
	str := types.StringValue
	for _, c := range []struct {
		expr   string
		params []types.Value
	}{
		{"CAST(? AS STRING) = ?", []types.Value{long, long}},
		{"? IN ('b', ?)", []types.Value{long, long}},
		{"CASE CAST(? AS STRING) WHEN ? THEN 1 END", []types.Value{long, long}},
		{"nullif(CAST(? AS STRING), ?)", []types.Value{long, long}},
		{"CAST(? AS STRING) BETWEEN ? AND ?", []types.Value{long, long, long}},
		{"? LIKE ?", []types.Value{long, str("%")}},
		{"CAST(? AS STRING) || ?", []types.Value{long, long}},
		{"lower(?)", []types.Value{long}},
		{"upper(?)", []types.Value{long}},
		{"char_length(?)", []types.Value{long}},
		{"trim(?)", []types.Value{long}},
		{"trim(?, ?)", []types.Value{long, long}},
		{"substring(?, 2)", []types.Value{long}},
		{"CAST(CAST(? AS STRING) AS JSON)", []types.Value{str(longJSON.AsJSON())}},
		{"CAST(? AS JSON) = ?", []types.Value{longJSON, longJSON}},
		{"?->'a'", []types.Value{longJSON}},
		{"?->>'a'", []types.Value{longJSON}},
		{"json_value(?, '$[0]')", []types.Value{longJSON}},
		{"json_query(?, '$[0]')", []types.Value{longJSON}},
		{"json_exists(?, '$[0]')", []types.Value{longJSON}},
		{"json_contains(?, ?)", []types.Value{longJSON, longJSON}},
		{"json_set(?, '$[0]', 2)", []types.Value{longJSON}},
		{"json_remove(?, '$[0]')", []types.Value{longJSON}},
		{"json_array(CAST(? AS STRING))", []types.Value{long}},
		{"json_object('k', CAST(? AS JSON))", []types.Value{longJSON}},
		{"has(?, 'b')", []types.Value{longArray}},
		{"has_any(CAST(? AS Array(STRING)), ?)", []types.Value{longArray, longArray}},
		{"has_all(CAST(? AS Array(STRING)), ?)", []types.Value{longArray, longArray}},
		{"CAST(? AS Array(STRING)) = ?", []types.Value{longArray, longArray}},
	} {
		want := 0
		for _, v := range c.params {
			want += v.Len()
		}
		counted := &stopAt{at: math.MaxInt}
		if _, err := evalWith(t, c.expr, c.params, counted); err != nil {
			t.Fatalf("%s: %v", c.expr, err)
		}
		if counted.size < want {
			t.Errorf("%s counted %d in the account, want at least %d, the size of its values", c.expr, counted.size, want)
		}
		if _, err := evalWith(t, c.expr, c.params, &stopAt{at: 1}); !errors.Is(err, errStopped) {
			t.Errorf("%s in an account that stops at once = %v, want the error of the account", c.expr, err)
		}
	}
	short := types.StringValue(strings.Repeat("a", smallStep-1))
	if _, err := evalWith(t, "CAST(? AS STRING) = ?", []types.Value{short, types.StringValue("")}, &stopAt{at: 1}); err != nil {
		t.Errorf("a comparison of values of %d bytes in an account that stops at once = %v, want no count", smallStep-1, err)
	}
}

// A loop whose time can grow faster than the size of its values counts its
// turns as it goes, and stops in the middle with the error of the account.
func TestALongLoopStopsWithTheAccount(t *testing.T) {
	objects := func(n int, reverse bool) types.Value {
		parts := make([]string, n)
		for i := range parts {
			k := i
			if reverse {
				k = n - 1 - i
			}
			parts[i] = fmt.Sprintf(`{"k":%d}`, k)
		}
		return types.JSONValue("[" + strings.Join(parts, ",") + "]")
	}
	// Structs that differ only in a JSON field have one hash.
	structs := func(n int, reverse bool) types.Value {
		elems := make([]types.Value, n)
		for i := range elems {
			k := i
			if reverse {
				k = n - 1 - i
			}
			elems[i] = types.StructValue([]types.Value{types.JSONValue(fmt.Sprint(k))})
		}
		return types.ArrayValue(elems)
	}
	for _, c := range []struct {
		expr   string
		params []types.Value
	}{
		{"? LIKE ?", []types.Value{types.StringValue(strings.Repeat("a", 4<<10)), types.StringValue("%b")}},
		{"json_contains(?, ?)", []types.Value{objects(100, false), objects(100, true)}},
		{"has_all(CAST(? AS Array(Struct(j JSON))), ?)", []types.Value{structs(100, false), structs(100, true)}},
	} {
		counted := &stopAt{at: math.MaxInt}
		if _, err := evalWith(t, c.expr, c.params, counted); err != nil {
			t.Fatalf("%s: %v", c.expr, err)
		}
		if counted.passes < 3 {
			t.Fatalf("%s counted %d passes, want a pass for each turn or batch of turns of its loop", c.expr, counted.passes)
		}
		stopped := &stopAt{at: 2}
		if _, err := evalWith(t, c.expr, c.params, stopped); !errors.Is(err, errStopped) || stopped.passes != 2 {
			t.Errorf("%s in an account that stops at the second pass = %v after %d passes, want the error of the account at once", c.expr, err, stopped.passes)
		}
	}
}

// trim removes the characters of a long cutset as it removes those of a
// short one, which strings.Trim takes.
func TestTrimWithALongCutset(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	alphabet := []rune("abcé日本\u0000 ")
	word := func(n int) string {
		w := make([]rune, n)
		for i := range w {
			w[i] = alphabet[r.IntN(len(alphabet))]
		}
		return string(w)
	}
	for range 2000 {
		s, cut := word(r.IntN(12)), word(r.IntN(40))
		// x is in no word, so the long cutset removes what cut removes.
		longCut := cut + strings.Repeat("x", shortCut)
		if got, want := trimmed(s, longCut), strings.Trim(s, cut); got != want {
			t.Fatalf("trimmed(%q, %q) = %q, want %q", s, longCut, got, want)
		}
		if got, want := trimmed(s, cut), strings.Trim(s, cut); got != want {
			t.Fatalf("trimmed(%q, %q) = %q, want %q", s, cut, got, want)
		}
	}
}
