package bind

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// unlimited is a Work that never stops an evaluation.
type unlimited struct{}

func (unlimited) Pass(int) error          { return nil }
func (unlimited) RecordComputedValue(int) {}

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

func (*stopAt) RecordComputedValue(int) {}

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
	longJSON  = typestest.JSON("[" + strings.Repeat("1,", 8<<10) + "1]")
	longArray = types.ArrayValue(slices.Repeat([]types.Value{types.StringValue("a")}, 8<<10))
)

// Each step whose time grows with the size of its values counts at least
// that size in the account before it gives its value, and stops with the
// error of the account. Steps smaller than smallStep accumulate on Env and
// flush once they reach smallStep.
func TestEachStepCountsTheSizeOfItsValues(t *testing.T) {
	str := types.StringValue
	for _, c := range []struct {
		expr   string
		params []types.Value
	}{
		{"CAST($p1 AS STRING) = $p2", []types.Value{long, long}},
		{"$p1 IN ('b', $p2)", []types.Value{long, long}},
		{"CASE CAST($p1 AS STRING) WHEN $p2 THEN 1 END", []types.Value{long, long}},
		{"nullif(CAST($p1 AS STRING), $p2)", []types.Value{long, long}},
		{"CAST($p1 AS STRING) BETWEEN $p2 AND $p3", []types.Value{long, long, long}},
		{"$p1 LIKE $p2", []types.Value{long, str("%")}},
		{"CAST($p1 AS STRING) || $p2", []types.Value{long, long}},
		{"lower($p1)", []types.Value{long}},
		{"upper($p1)", []types.Value{long}},
		{"char_length($p1)", []types.Value{long}},
		{"trim($p1)", []types.Value{long}},
		{"trim($p1, $p2)", []types.Value{long, long}},
		{"substring($p1, 2)", []types.Value{long}},
		{"CAST(CAST($p1 AS STRING) AS JSON)", []types.Value{str(longJSON.AsJSON())}},
		{"CAST($p1 AS JSON) = $p2", []types.Value{longJSON, longJSON}},
		{"$p1->'a'", []types.Value{longJSON}},
		{"$p1->>'a'", []types.Value{longJSON}},
		{"json_value($p1, '$[0]')", []types.Value{longJSON}},
		{"json_query($p1, '$[0]')", []types.Value{longJSON}},
		{"json_exists($p1, '$[0]')", []types.Value{longJSON}},
		{"json_contains($p1, $p2)", []types.Value{longJSON, longJSON}},
		{"json_set($p1, '$[0]', 2)", []types.Value{longJSON}},
		{"json_remove($p1, '$[0]')", []types.Value{longJSON}},
		{"json_array(CAST($p1 AS STRING))", []types.Value{long}},
		{"json_object('k', CAST($p1 AS JSON))", []types.Value{longJSON}},
		{"has($p1, 'b')", []types.Value{longArray}},
		{"has_any(CAST($p1 AS Array(STRING)), $p2)", []types.Value{longArray, longArray}},
		{"has_all(CAST($p1 AS Array(STRING)), $p2)", []types.Value{longArray, longArray}},
		{"CAST($p1 AS Array(STRING)) = $p2", []types.Value{longArray, longArray}},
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
	if _, err := evalWith(t, "CAST($p1 AS STRING) = $p2", []types.Value{short, types.StringValue("")}, &stopAt{at: 1}); !errors.Is(err, errStopped) {
		t.Errorf("a comparison of values of %d bytes in an account that stops at once = %v, want the error of the account", smallStep-1, err)
	}
	var tinyEnv Env
	tinyW := &stopAt{at: math.MaxInt}
	tinyEnv.Work = tinyW
	if err := tinyEnv.Step(0); err != nil || tinyW.passes != 0 {
		t.Fatalf("first Step(0) = %v with %d passes, want nil and 0", err, tinyW.passes)
	}
	if err := tinyEnv.Step(-100); err != nil || tinyW.passes != 0 {
		t.Fatalf("Step(-100) = %v with %d passes, want nil and 0", err, tinyW.passes)
	}
	steps := 2
	for ; tinyW.passes == 0 && steps <= smallStep; steps++ {
		if err := tinyEnv.Step(0); err != nil {
			t.Fatal(err)
		}
	}
	if tinyW.passes != 1 || steps > smallStep/smallStepBase {
		t.Errorf("tiny steps flushed after %d calls (%d passes), want 1 flush within %d calls", steps, tinyW.passes, smallStep/smallStepBase)
	}
}

func TestSmallJSONValueStepsReachAccountChecksAndAbort(t *testing.T) {
	const (
		rows  = 4000
		terms = 100
	)
	parts := make([]string, terms)
	for i := range parts {
		parts[i] = "json_value(CAST($p1 AS JSON), '$.k') IS NULL"
	}
	sql := "SELECT " + strings.Join(parts, " OR ") + " AS v"
	var n int
	cat := oneTable{t: items(t), reads: &n}
	s, err := bindIn(t, sql, cat, cat)
	if err != nil {
		t.Fatalf("bind: %v", err)
	}
	expr := s.(*Select).Items[0]
	doc := typestest.JSON(`{"k":"` + strings.Repeat("a", 790) + `"}`)
	if doc.Len() >= smallStep {
		t.Fatalf("doc length %d must be below smallStep %d", doc.Len(), smallStep)
	}
	params := []types.Value{doc}

	// (a) Counting bind.Work observes >= (rows * terms) / 32 Pass calls.
	spy := &stopAt{at: math.MaxInt}
	env := &Env{Params: params, Work: spy}
	for range rows {
		if _, err := expr.Eval(nil, env); err != nil {
			t.Fatal(err)
		}
	}
	if want := (rows * terms) / 32; spy.passes < want {
		t.Errorf("json_value Pass calls = %d, want >= %d", spy.passes, want)
	}

	// (b) Real account observes >= (rows * terms) / 2048 expiry checks.
	checks := 0
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error {
		checks++
		return nil
	}).Statement()
	env = &Env{Params: params, Work: acct}
	for range rows {
		if _, err := expr.Eval(nil, env); err != nil {
			t.Fatal(err)
		}
	}
	if want := (rows * terms) / 2048; checks < want {
		t.Errorf("json_value real account expiry checks = %d, want >= %d", checks, want)
	}

	// (c) Error on first Work.Pass stops within 1 row.
	failFirst := &stopAt{at: 1}
	env = &Env{Params: params, Work: failFirst}
	stoppedAt := 0
	for r := range rows {
		stoppedAt = r + 1
		if _, err := expr.Eval(nil, env); err != nil {
			if !errors.Is(err, errStopped) {
				t.Fatalf("err = %v, want %v", err, errStopped)
			}
			break
		}
	}
	if stoppedAt != 1 || failFirst.passes != 1 {
		t.Errorf("failFirst stopped on row %d after %d passes, want row 1 and 1 pass", stoppedAt, failFirst.passes)
	}

	// (d) Real account expiring on first expiry check stops on that row.
	expired := dberr.New(reasons.SnapshotExpired, "snapshot expired")
	realChecks := 0
	acctExp := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error {
		realChecks++
		return expired
	}).Statement()
	env = &Env{Params: params, Work: acctExp}
	var gotErr error
	for range rows {
		if _, gotErr = expr.Eval(nil, env); gotErr != nil {
			break
		}
	}
	if !errors.Is(gotErr, expired) || realChecks != 1 {
		t.Errorf("real expiry = %v after %d checks, want expired after 1 check", gotErr, realChecks)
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
		return typestest.JSON("[" + strings.Join(parts, ",") + "]")
	}
	// Structs that differ only in a JSON field have one hash.
	structs := func(n int, reverse bool) types.Value {
		elems := make([]types.Value, n)
		for i := range elems {
			k := i
			if reverse {
				k = n - 1 - i
			}
			elems[i] = types.StructValue([]types.Value{typestest.JSON(fmt.Sprint(k))})
		}
		return types.ArrayValue(elems)
	}
	for _, c := range []struct {
		expr   string
		params []types.Value
	}{
		{"$p1 LIKE $p2", []types.Value{types.StringValue(strings.Repeat("a", 4<<10)), types.StringValue("%b")}},
		{"json_contains($p1, $p2)", []types.Value{objects(100, false), objects(100, true)}},
		{"has_all(CAST($p1 AS Array(Struct(j JSON))), $p2)", []types.Value{structs(100, false), structs(100, true)}},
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

func TestEnvCopyForChildAndAbsorbPreserveSmallWorkWithoutDoubleCount(t *testing.T) {
	w := &stopAt{at: math.MaxInt}
	parent := Env{Work: w}

	if err := parent.Absorb(nil); err != nil || w.passes != 0 {
		t.Fatalf("Absorb(nil) = (%v, passes=%d), want (nil, 0)", err, w.passes)
	}
	// Seed parent with 600 bytes (< smallStep = 1024).
	if err := parent.Step(600 - smallStepBase); err != nil || w.passes != 0 {
		t.Fatalf("parent.Step = (%v, passes=%d), want (nil, 0)", err, w.passes)
	}
	child := parent.CopyForChild()
	if child.smallWork != 0 {
		t.Fatalf("CopyForChild smallWork = %d, want 0", child.smallWork)
	}
	// Child adds 300 bytes: parent + child = 900 (< 1024), must not flush or double-count.
	if err := child.Step(300 - smallStepBase); err != nil || w.passes != 0 {
		t.Fatalf("child.Step(300) = (%v, passes=%d), want (nil, 0)", err, w.passes)
	}
	if err := parent.Absorb(&child); err != nil || w.passes != 0 || child.smallWork != 0 || parent.smallWork != 900 {
		t.Fatalf("first Absorb = (%v, passes=%d, child=%d, parent=%d), want (nil, 0, 0, 900)", err, w.passes, child.smallWork, parent.smallWork)
	}
	// Second child adds 200 bytes: 900 + 200 = 1100 (>= 1024), flushes once on Absorb.
	child2 := parent.CopyForChild()
	if err := child2.Step(200 - smallStepBase); err != nil || w.passes != 0 {
		t.Fatalf("child2.Step(200) = (%v, passes=%d), want (nil, 0)", err, w.passes)
	}
	if err := parent.Absorb(&child2); err != nil || w.passes != 1 || w.size != 1100 || child2.smallWork != 0 || parent.smallWork != 0 {
		t.Fatalf("second Absorb = (%v, passes=%d, size=%d, child=%d, parent=%d), want (nil, 1, 1100, 0, 0)", err, w.passes, w.size, child2.smallWork, parent.smallWork)
	}
	// Absorb propagates errors returned by Work.Pass on flush.
	stopW := &stopAt{at: 1}
	failParent := Env{Work: stopW}
	if err := failParent.Step(600 - smallStepBase); err != nil {
		t.Fatal(err)
	}
	failChild := failParent.CopyForChild()
	if err := failChild.Step(500 - smallStepBase); err != nil {
		t.Fatal(err)
	}
	if err := failParent.Absorb(&failChild); !errors.Is(err, errStopped) || stopW.passes != 1 {
		t.Fatalf("failing Absorb = (%v, passes=%d), want (errStopped, 1)", err, stopW.passes)
	}
}
