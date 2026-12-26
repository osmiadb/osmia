package exec

import (
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// groupOf returns the Group of the plan of sql, a SELECT of the table t (id
// INT64, k Nullable(JSON), v Nullable(INT64), w Nullable(STRING)), with the
// rows rows as its input, each with the size 10: the values of id, k, v,
// and w.
func groupOf(t *testing.T, sql string, rows ...[]types.Value) *plan.Group {
	t.Helper()
	tbl := catalog.NewTable(7)
	k, _ := types.NullableOf(types.Of(types.JSON))
	v, _ := types.NullableOf(types.Of(types.Int64))
	w, _ := types.NullableOf(types.Of(types.String))
	for _, c := range []catalog.Column{{Name: "id", Type: types.Of(types.Int64)}, {Name: "k", Type: k}, {Name: "v", Type: v}, {Name: "w", Type: w}} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatal(perr)
	}
	c := oneTable{t: tbl}
	s, err := bind.Bind(p, bind.Catalog{Uses: c, Reads: c}, bind.Request{})
	if err != nil {
		t.Fatal(err)
	}
	n := plan.Build(s.Statement).(*plan.Select).Root
	for {
		if g, ok := n.(*plan.Group); ok {
			g.Input = &probe{rows: func([]types.Value) [][]types.Value { return rows }, width: 4, size: 10}
			return g
		}
		n = n.Inputs()[0]
	}
}

// row returns a row of the table t of groupOf: k is a JSON text, or NULL
// when it is "", and v is NULL when it is nil. w is NULL.
func row(id int64, k string, v *int64) []types.Value {
	out := []types.Value{types.Int64Value(id), types.Null(), types.Null(), types.Null()}
	if k != "" {
		out[1] = typestest.JSON(k)
	}
	if v != nil {
		out[2] = types.Int64Value(*v)
	}
	return out
}

func ptr(v int64) *int64 { return &v }

// groupText returns the values of a row of a Group: each JSON as its text,
// each STRING as its length, and each other value as text does.
func groupText(r []types.Value) string {
	parts := make([]string, len(r))
	for i, v := range r {
		switch {
		case !v.IsNull() && v.Kind() == types.JSON:
			parts[i] = v.AsJSON()
		case !v.IsNull() && v.Kind() == types.String:
			parts[i] = "len " + strconv.Itoa(len(v.AsString()))
		default:
			parts[i] = text([]types.Value{v})
		}
	}
	return strings.Join(parts, ",")
}

// runGroup runs the Group n in r, and returns its rows, each as groupText
// gives it and its size.
func runGroup(t *testing.T, r *run, n *plan.Group) ([]string, error) {
	t.Helper()
	var got []string
	err := r.rows(n, &bind.Env{Work: r.acct, Queries: testQueriesOf(r)}, nil, func(row []types.Value, size int) (bool, error) {
		got = append(got, groupText(row)+"/"+strconv.Itoa(size))
		return true, nil
	})
	return got, err
}

// A Group gives one row for each group of the rows of its input, in the
// order of the first rows of the groups: the values of the keys, and then
// the value of each aggregate. NULLs are one group, and JSON values with
// equal content are one group, with the value of the first row. count(*)
// counts the rows, count(v) the values that are not NULL, and count(DISTINCT
// v) each value once; sum ignores NULL, and is NULL for a group with no
// value. Each row has the size of a row of a result. The Group holds the
// values of the keys of each group, and each value that an aggregate with
// DISTINCT took, with the size of a row of a result.
func TestAGroupGivesARowForEachGroup(t *testing.T) {
	rows := [][]types.Value{
		row(1, `{"a":1}`, ptr(5)),
		row(2, "", ptr(7)),
		row(3, `{"a":1.0}`, ptr(5)),
		row(4, "", nil),
		row(5, `[2]`, nil),
		row(6, `{"a":1}`, ptr(6)),
	}
	n := groupOf(t, "SELECT k, count(*) AS c, count(v) AS cv, count(DISTINCT v) AS d, sum(v) AS s FROM t GROUP BY k", rows...)
	r := newRunOf(t)
	var peakMem int64
	var got []string
	err := r.rows(n, &bind.Env{Work: r.acct, Queries: testQueriesOf(r)}, nil, func(row []types.Value, size int) (bool, error) {
		if len(got) == 0 {
			peakMem = r.acct.Memory()
		}
		got = append(got, groupText(row)+"/"+strconv.Itoa(size))
		return true, nil
	})
	sizeOf := func(vs ...types.Value) string { return "/" + strconv.Itoa(account.ValuesMemorySize(vs)) }
	i := types.Int64Value
	want := []string{
		`{"a":1},3,3,2,16` + sizeOf(typestest.JSON(`{"a":1}`), i(3), i(3), i(2), i(16)),
		"NULL,2,1,1,7" + sizeOf(types.Null(), i(2), i(1), i(1), i(7)),
		"[2],1,0,0,NULL" + sizeOf(typestest.JSON("[2]"), i(1), i(0), i(0), types.Null()),
	}
	if err != nil || !slices.Equal(got, want) {
		t.Errorf("the Group = %v with %q, want %q", err, got, want)
	}
	held := account.GroupMemorySize([]types.Value{typestest.JSON(`{"a":1}`)}, 4, 1) +
		account.GroupMemorySize([]types.Value{types.Null()}, 4, 1) +
		account.GroupMemorySize([]types.Value{typestest.JSON("[2]")}, 4, 1)
	held += account.HashEntrySize([]types.Value{i(5)}) + account.HashEntrySize([]types.Value{i(6)}) + account.HashEntrySize([]types.Value{i(7)})
	if peakMem != int64(held) || r.acct.Memory() != 0 {
		t.Errorf("the Group peaked at %d bytes and left %d bytes, want %d and 0", peakMem, r.acct.Memory(), held)
	}
}

// A Group with no keys has one group of every row, and gives its row also
// for no row: count is 0, and sum NULL. A Group with keys gives no row for
// no row. A Group stops when its receiver takes no more row.
func TestAGroupWithNoKeysGivesOneRow(t *testing.T) {
	got, err := runGroup(t, newRunOf(t), groupOf(t, "SELECT count(*) AS c, sum(v) AS s FROM t"))
	if want := "0,NULL/" + strconv.Itoa(account.ValuesMemorySize([]types.Value{types.Int64Value(0), types.Null()})); err != nil || !slices.Equal(got, []string{want}) {
		t.Errorf("the Group with no keys of no row = %v with %q, want the row %s", err, got, want)
	}
	got, err = runGroup(t, newRunOf(t), groupOf(t, "SELECT count(*) AS c FROM t GROUP BY v"))
	if err != nil || len(got) != 0 {
		t.Errorf("the Group with a key of no row = %v with %q, want no row", err, got)
	}
	n := groupOf(t, "SELECT count(*) AS c FROM t GROUP BY v", row(1, "", ptr(1)), row(2, "", ptr(2)))
	count := 0
	err = newRunOf(t).rows(n, &bind.Env{}, nil, func([]types.Value, int) (bool, error) {
		count++
		return false, nil
	})
	if err != nil || count != 1 {
		t.Errorf("the Group whose receiver stops = %v after %d rows, want 1 row", err, count)
	}
}

// A Group evaluates the keys and the argument of each aggregate for each
// row of its input, so the failure of an argument fails the Group, whatever
// the group of the row. A sum out of the range of its type fails when the
// Group computes it.
func TestAGroupEvaluatesEachArgumentForEachRow(t *testing.T) {
	n := groupOf(t, "SELECT k, sum(10 / v) AS s FROM t GROUP BY k", row(1, "1", ptr(1)), row(2, "2", ptr(0)))
	if _, err := runGroup(t, newRunOf(t), n); reasonOf(err) != reasons.DivisionByZero {
		t.Errorf("the Group with a division by 0 in an argument = %v, want DIVISION_BY_ZERO", err)
	}
	n = groupOf(t, "SELECT sum(v) AS s FROM t", row(1, "", ptr(9223372036854775807)), row(2, "", ptr(1)))
	if _, err := runGroup(t, newRunOf(t), n); reasonOf(err) != reasons.ValueOutOfRange {
		t.Errorf("the Group with a sum over INT64 = %v, want VALUE_OUT_OF_RANGE", err)
	}
}

// A Group finds the group of a row by the hash of its keys, and compares
// the keys only with the groups of the same hash. Each comparison passes its
// turn through the account, so a run whose transaction ended stops after
// the comparisons of one check. The loop that passes the groups passes its
// turns too. Each group that the Group holds counts, and a group over the
// limit fails.
func TestAGroupComparesTheKeysWithTheGroupsOfTheirHash(t *testing.T) {
	end := errors.New("the snapshot ended")
	var distinct, same [][]types.Value
	for i := range 3000 {
		distinct = append(distinct, row(int64(i), `{"n":`+strconv.Itoa(i)+`}`, nil))
		same = append(same, row(int64(i), `{"n":1.0}`, nil))
	}
	n := groupOf(t, "SELECT count(*) AS c FROM t GROUP BY k", distinct...)
	if _, err := runGroup(t, sortRun(t, func() error { return end }), n); !errors.Is(err, end) || n.Input.(*probe).passed != 3000 {
		t.Errorf("the Group of 3000 JSON values that are not equal in an ended transaction = %v after %d rows, want the end after every row, as it passes its groups", err, n.Input.(*probe).passed)
	}
	n = groupOf(t, "SELECT count(*) AS c FROM t GROUP BY k", same...)
	if _, err := runGroup(t, sortRun(t, func() error { return end }), n); !errors.Is(err, end) || n.Input.(*probe).passed != 1025 {
		t.Errorf("the Group of equal JSON values in an ended transaction = %v after %d rows, want the end after the row 1025", err, n.Input.(*probe).passed)
	}
	half := `"` + strings.Repeat("a", account.MemoryMax/2) + `"`
	n = groupOf(t, "SELECT count(*) AS c FROM t GROUP BY k", row(1, half, nil), row(2, half, nil), row(3, half[:len(half)-2]+`b"`, nil))
	_, err := runGroup(t, newRunOf(t), n)
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.SizeLimitExceeded || n.Input.(*probe).passed != 3 {
		t.Errorf("the Group of keys over the limit = %v after %d rows, want SIZE_LIMIT_EXCEEDED at the row 3", err, n.Input.(*probe).passed)
	}
}

// textRow returns a row of the table t of groupOf whose w is the text w.
func textRow(id int64, w string) []types.Value {
	return []types.Value{types.Int64Value(id), types.Null(), types.Null(), types.StringValue(w)}
}

// The value that min or max keeps counts in the working memory of the
// statement until it keeps another value, and until the Group ends: max of
// three values of about half the limit in one group, each greater than the
// one before, runs, and so does min of three values, each less than the one
// before. The values of half the limit that two groups keep fail with
// SIZE_LIMIT_EXCEEDED.
func TestAGroupCountsTheValueThatMinOrMaxKeeps(t *testing.T) {
	half := account.MemoryMax / 2
	for sql, letters := range map[string]string{"SELECT max(w) AS m FROM t": "bcd", "SELECT min(w) AS m FROM t": "dcb"} {
		var rows [][]types.Value
		for i, c := range letters {
			rows = append(rows, textRow(int64(i+1), strings.Repeat(string(c), half-i)))
		}
		r := newRunOf(t)
		got, err := runGroup(t, r, groupOf(t, sql, rows...))
		if err != nil || len(got) != 1 || r.acct.Memory() != 0 {
			t.Errorf("%s of three values of about half the limit = %v with %d rows, and holds %d bytes after the run; want one row, and 0 bytes", sql, err, len(got), r.acct.Memory())
		}
	}
	rows := [][]types.Value{textRow(1, strings.Repeat("b", half)), textRow(2, strings.Repeat("c", half)), textRow(3, "d")}
	n := groupOf(t, "SELECT id, max(w) AS m FROM t GROUP BY id", rows...)
	_, err := runGroup(t, newRunOf(t), n)
	if reasonOf(err) != reasons.SizeLimitExceeded || n.Input.(*probe).passed != 2 {
		t.Errorf("max of values of half the limit in two groups = %v after %d rows, want SIZE_LIMIT_EXCEEDED at the row 2", err, n.Input.(*probe).passed)
	}
}

// A Distinct passes the first row of each set of equal rows, and holds each
// row that it passed, with the size of a row of a result. It stops its
// input when its receiver takes no more row.
func TestADistinctPassesEachRowOnce(t *testing.T) {
	r := newRunOf(t)
	n := &plan.Distinct{Input: fixed(1, 2, 1, 3, 2)}
	held := int64(0)
	for _, v := range []int64{1, 2, 3} {
		held += int64(account.HashEntrySize([]types.Value{types.Int64Value(v)}))
	}
	if got := collect(t, r, n); !slices.Equal(got, []string{"1/10", "2/10", "3/10"}) || r.acct.Memory() != held {
		t.Errorf("the Distinct passes %q and holds %d bytes, want 1, 2, and 3, and %d bytes", got, r.acct.Memory(), held)
	}
	input := fixed(1, 2, 3)
	err := newRunOf(t).rows(&plan.Distinct{Input: input}, &bind.Env{}, nil, func([]types.Value, int) (bool, error) { return false, nil })
	if err != nil || input.passed != 1 {
		t.Errorf("the Distinct whose receiver stops = %v after %d rows, want 1 row", err, input.passed)
	}
}

// reasonOf returns the reason of err, or the zero reason.
func reasonOf(err error) reasons.Error {
	if e, ok := errors.AsType[*dberr.Error](err); ok {
		return e.Reason()
	}
	return reasons.Error{}
}

// percentile counts 8 bytes for each value that it keeps, as it takes it,
// and the Group gives them back when it ends. With all but 24 bytes of the
// working memory held, percentile of three values runs, and of four values
// fails with SIZE_LIMIT_EXCEEDED at the fourth. A NULL is no value.
func TestAGroupCountsTheValuesThatPercentileKeeps(t *testing.T) {
	others := account.MemoryMax - account.GroupMemorySize(nil, 1, 0) - 3*8
	for _, c := range []struct {
		vs     []*int64
		passed int
		fails  bool
	}{
		{[]*int64{ptr(3), ptr(1), ptr(2)}, 3, false},
		{[]*int64{ptr(3), nil, ptr(1), nil, ptr(2)}, 5, false},
		{[]*int64{ptr(3), ptr(1), ptr(2), ptr(4)}, 4, true},
		{[]*int64{ptr(3), ptr(1), ptr(2), nil, ptr(4), ptr(5)}, 5, true},
	} {
		var rows [][]types.Value
		for i, v := range c.vs {
			rows = append(rows, row(int64(i+1), "", v))
		}
		n := groupOf(t, "SELECT percentile(v, 0.5) AS p FROM t", rows...)
		r := newRunOf(t)
		if err := r.acct.Hold(others); err != nil {
			t.Fatal(err)
		}
		var got []float64
		err := r.rows(n, &bind.Env{Work: r.acct, Queries: testQueriesOf(r)}, nil, func(row []types.Value, _ int) (bool, error) {
			got = append(got, row[0].AsFloat64())
			return true, nil
		})
		passed := n.Input.(*probe).passed
		switch {
		case c.fails && (reasonOf(err) != reasons.SizeLimitExceeded || passed != c.passed):
			t.Errorf("percentile of %d rows = %v after %d rows, want SIZE_LIMIT_EXCEEDED at the row %d", len(c.vs), err, passed, c.passed)
		case !c.fails && (err != nil || !slices.Equal(got, []float64{2})):
			t.Errorf("percentile of %d rows = %v with %v, want the median 2", len(c.vs), err, got)
		}
		if r.acct.Memory() != int64(others) {
			t.Errorf("after percentile of %d rows, the statement holds %d bytes, want %d", len(c.vs), r.acct.Memory(), int64(others))
		}
	}
}

func TestGroupPercentileResultAbortsWhenSnapshotExpires(t *testing.T) {
	const count = 50_000
	rows := make([][]types.Value, count)
	for i := range rows {
		v := int64((i * 7919) % count)
		rows[i] = row(int64(i+1), "", &v)
	}
	expired := dberr.New(reasons.SnapshotExpired, "snapshot expired")
	var end error
	checks := 0
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error {
		checks++
		return end
	}).Statement()
	r := newIsolatedRun(Transactional(newPageTestTxn(oneTable{})), acct, &pageTestLeader{}, nil, nil, newTableCache(tenant.Key{}), false)
	g := groupOf(t, "SELECT percentile(v, 0.5) AS p FROM t")
	src := &probe{rows: func([]types.Value) [][]types.Value { return rows }, width: 4, size: 10}
	g.Input = src
	// Override runRows so we expire right after the final input row is delivered.
	origRunRows := r.groups.runRows
	r.groups.runRows = func(n plan.Node, env *bind.Env, left []types.Value, out emit) error {
		if n != src {
			return origRunRows(n, env, left, out)
		}
		seen := 0
		return origRunRows(n, env, left, func(row []types.Value, size int) (bool, error) {
			more, err := out(row, size)
			seen++
			if seen == count {
				end = expired
			}
			return more, err
		})
	}
	var got int
	err := r.rows(g, &bind.Env{Work: acct, Queries: testQueriesOf(r)}, nil, func([]types.Value, int) (bool, error) {
		got++
		return true, nil
	})
	if !errors.Is(err, expired) || got != 0 || checks == 0 {
		t.Errorf("group percentile after expiry = (err=%v, got=%d, checks=%d), want (SNAPSHOT_EXPIRED, 0, >0)", err, got, checks)
	}
}
