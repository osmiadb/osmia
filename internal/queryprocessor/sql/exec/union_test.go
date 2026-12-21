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
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// jsonRows returns a probe that passes one row for each text of texts, a
// JSON value, each with the size 10.
func jsonRows(texts ...string) *probe {
	rows := make([][]types.Value, len(texts))
	for i, s := range texts {
		rows[i] = []types.Value{typestest.JSON(s)}
	}
	return &probe{rows: func([]types.Value) [][]types.Value { return rows }, size: 10}
}

// A Union passes the rows of its parts in their order. The rows of the
// first Dedup parts pass once each, and it holds each of them, with the size
// of a row of a result; the rows of the parts after them pass as they are,
// and it holds none of them. It stops its parts when its receiver takes no
// more row.
func TestAUnionGivesTheRowsOfItsFirstPartsOnce(t *testing.T) {
	held := int64(0)
	for _, v := range []int64{1, 2, 3} {
		held += int64(account.HashEntrySize([]types.Value{types.Int64Value(v)}))
	}
	for _, c := range []struct {
		dedup int
		want  []string
		held  int64
	}{
		{0, []string{"1/10", "2/10", "1/10", "2/10", "2/10", "3/10", "1/10"}, 0},
		{2, []string{"1/10", "2/10", "3/10", "1/10"}, held},
		{3, []string{"1/10", "2/10", "3/10"}, held},
	} {
		r := newRunOf(t)
		n := &plan.Union{Parts: []plan.Node{fixed(1, 2, 1), fixed(2, 2, 3), fixed(1)}, Dedup: c.dedup}
		if got := collect(t, r, n); !slices.Equal(got, c.want) || r.acct.Memory() != c.held {
			t.Errorf("the Union that dedups %d parts passes %q and holds %d bytes, want %q and %d", c.dedup, got, r.acct.Memory(), c.want, c.held)
		}
	}
	last := fixed(9)
	n := &plan.Union{Parts: []plan.Node{fixed(1, 2), last}, Dedup: 2}
	var got []string
	err := newRunOf(t).rows(n, &bind.Env{}, nil, func(row []types.Value, _ int) (bool, error) {
		got = append(got, text(row))
		return false, nil
	})
	if err != nil || !slices.Equal(got, []string{"1"}) || last.starts != 0 {
		t.Errorf("the Union whose receiver stops = %v with %q, and starts its last part %d times; want the row 1, and no start", err, got, last.starts)
	}
}

// A Union finds the equal JSON values by their content, and compares a row
// only with the rows of the same hash: JSON values that are not equal do not
// compare. Each comparison passes its turn through the account, so a run
// whose transaction ended stops after the comparisons of one check. Each
// row that the Union holds counts with the size of its values, and a row
// over the limit fails.
func TestAUnionComparesARowWithTheRowsOfItsHash(t *testing.T) {
	end := errors.New("the snapshot ended")
	ended := func() *run {
		r := sortRun(t, func() error { return end })
		return r
	}
	var distinct, same []string
	for i := range 3000 {
		distinct = append(distinct, `{"n":`+strconv.Itoa(i)+`}`)
		same = append(same, `{"n":1.0}`)
	}
	n := &plan.Union{Parts: []plan.Node{jsonRows(distinct...), jsonRows(`{"n":1}`, `{"n":1.00}`, `{"n":2}`)}, Dedup: 2}
	count := 0
	err := ended().rows(n, &bind.Env{}, nil, func([]types.Value, int) (bool, error) {
		count++
		return true, nil
	})
	if err != nil || count != 3000 {
		t.Errorf("the Union of 3000 JSON values that are not equal = %v with %d rows, want 3000 rows and no check of the account", err, count)
	}
	dup := jsonRows(same...)
	err = ended().rows(&plan.Union{Parts: []plan.Node{dup}, Dedup: 1}, &bind.Env{}, nil, func([]types.Value, int) (bool, error) { return true, nil })
	if !errors.Is(err, end) || dup.passed != 1025 {
		t.Errorf("the Union of equal JSON values in an ended transaction = %v after %d rows, want the end after the row 1025", err, dup.passed)
	}
	half := types.StringValue(strings.Repeat("a", account.MemoryMax/2))
	big := &probe{rows: func([]types.Value) [][]types.Value {
		return [][]types.Value{{half, types.Int64Value(1)}, {half, types.Int64Value(2)}, {half, types.Int64Value(3)}}
	}, width: 2, size: 10}
	err = newRunOf(t).rows(&plan.Union{Parts: []plan.Node{big}, Dedup: 1}, &bind.Env{}, nil, func([]types.Value, int) (bool, error) { return true, nil })
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.SizeLimitExceeded || big.passed != 2 {
		t.Errorf("the Union of rows over the limit = %v after %d rows, want SIZE_LIMIT_EXCEEDED at the row 2", err, big.passed)
	}
}

// arrayOf returns the Array of the INT64 values vs.
func arrayOf(vs ...int64) types.Value {
	elems := make([]types.Value, len(vs))
	for i, v := range vs {
		elems[i] = types.Int64Value(v)
	}
	return types.ArrayValue(elems)
}

// unnestOf runs in r the Unnest of the Array in the slot 0 of the left row
// left, and returns its rows, each as the text of its values and its size,
// and the error of the run.
func unnestOf(r *run, left []types.Value) ([]string, error) {
	var got []string
	err := r.rows(&plan.Unnest{Array: slot(0)}, &bind.Env{Work: r.acct}, left, func(row []types.Value, size int) (bool, error) {
		got = append(got, text(row)+"/"+strconv.Itoa(size))
		return true, nil
	})
	return got, err
}

// Unnest passes one row for each element of the Array that it evaluates
// for its left row, in their order, each with the size of the element in a
// row of a result. A NULL Array passes no row. Each element passes its turn
// through the account, so a run whose transaction ended stops after the
// elements of one check.
func TestUnnestGivesTheElementsInTheirOrder(t *testing.T) {
	size := "/" + strconv.Itoa(account.ValuesMemorySize([]types.Value{types.Int64Value(3)}))
	got, err := unnestOf(newRunOf(t), []types.Value{arrayOf(3, 1, 2)})
	if err != nil || !slices.Equal(got, []string{"3" + size, "1" + size, "2" + size}) {
		t.Errorf("the Unnest = %v with %q, want 3, 1, and 2", err, got)
	}
	if got, err := unnestOf(newRunOf(t), []types.Value{types.Null()}); err != nil || len(got) != 0 {
		t.Errorf("the Unnest of NULL = %v with %q, want no row", err, got)
	}
	end := errors.New("the snapshot ended")
	got, err = unnestOf(sortRun(t, func() error { return end }), []types.Value{arrayOf(make([]int64, 3000)...)})
	if !errors.Is(err, end) || len(got) >= 3000 {
		t.Errorf("the Unnest in an ended transaction = %v after %d rows, want the end before the last row", err, len(got))
	}
}

// A WithScan runs the node of its query again at each run, in a run of its
// own: the query reads the frames of the levels around the level of the
// WITH, and the rows that it holds count until the run ends.
func TestAWithScanRunsItsQueryAgainAtEachRun(t *testing.T) {
	query := fixed(5, 6)
	query.hold, query.trace = 100, true
	r := newRunOf(t, query)
	far := &bind.Frame{Row: []types.Value{types.Int64Value(99)}}
	near := &bind.Frame{Row: []types.Value{types.Int64Value(11)}, Outer: far}
	env := &bind.Env{Work: r.acct, Outer: near, Queries: testQueriesOf(r)}
	for up, want := range []*bind.Frame{nil, near, far} {
		var got []string
		err := r.rows(&plan.WithScan{Query: 0, Up: up, Columns: 1}, env, nil, func(row []types.Value, _ int) (bool, error) {
			got = append(got, text(row))
			return true, nil
		})
		if err != nil || !slices.Equal(got, []string{"5", "6"}) || r.acct.Memory() != 0 {
			t.Fatalf("the WithScan %d levels up = %v with %q, and holds %d bytes after it; want 5 and 6, and 0 bytes", up, err, got, r.acct.Memory())
		}
		e, f := query.envs[len(query.envs)-1], query.frames[len(query.frames)-1]
		switch {
		case up == 0 && (e.Outer == nil || f.Row != nil || f.Outer != near):
			t.Errorf("the query of a WithScan in the level of the WITH has the frame %+v, want a frame with no row, and then the frames of the level", f)
		case up > 0 && e.Outer != want:
			t.Errorf("the query of a WithScan %d levels up has the frame %+v, want %+v", up, e.Outer, want)
		}
	}
	if query.starts != 3 {
		t.Errorf("the query ran %d times, want 3", query.starts)
	}
}
