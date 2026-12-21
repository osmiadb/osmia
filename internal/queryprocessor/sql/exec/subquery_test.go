package exec

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A statement keeps what a subquery builds for it: the first call of Keep
// for a subquery builds the result, and each later call returns it, also
// from a run of another subquery of the statement. The rows that the result
// holds count in the working memory of the statement until it ends, after
// the run in which it was built. A build that fails keeps nothing, and the
// statement then holds none of its rows: the next call builds again.
func TestAStatementKeepsWhatASubqueryBuildsForIt(t *testing.T) {
	node := fixed(1)
	node.trace = true
	r := newRunOf(t, node)
	r.sub.subs = bind.NewSubqueryCache(r.acct)
	q := bind.SubqueryRef{Index: 1}
	slot := bind.ValueSlot(q)
	builds := 0
	build := func(hold func(int) error) (types.Value, error) {
		builds++
		return types.Int64Value(int64(builds)), hold(100)
	}
	// The run of the subquery 0 builds the result of the subquery 1, through
	// the QueryRunner of its own Env.
	var inside types.Value
	err := r.sub.Run(bind.SubqueryRef{Index: 0}, nil, &bind.Env{Work: r.acct, Queries: testQueriesOf(r)}, func(_ []types.Value, _ int) (bool, error) {
		var err error
		inside, err = bind.Keep(node.envs[0].Queries.SubqueryCache(), slot, build)
		return true, err
	})
	if err != nil || inside.AsInt64() != 1 {
		t.Fatalf("Keep in the run of a subquery = %v, %v, want the first build", inside, err)
	}
	for range 2 {
		if v, err := bind.Keep(r.sub.SubqueryCache(), slot, build); err != nil || v.AsInt64() != 1 || builds != 1 || r.acct.Memory() != 100 {
			t.Errorf("Keep after the run = %v, %v after %d builds, and the statement holds %d bytes; want the first build, and 100", v, err, builds, r.acct.Memory())
		}
	}

	failed := errors.New("the build failed")
	other := bind.ValueSlot(bind.SubqueryRef{Index: 2})
	calls := 0
	_, err = bind.Keep(r.sub.SubqueryCache(), other, func(hold func(int) error) (types.Value, error) {
		calls++
		if err := hold(50); err != nil {
			return types.Null(), err
		}
		return types.Null(), failed
	})
	if !errors.Is(err, failed) || r.acct.Memory() != 100 {
		t.Errorf("Keep with a build that fails = %v, and the statement holds %d bytes; want the error, and 100", err, r.acct.Memory())
	}
	_, err = bind.Keep(r.sub.SubqueryCache(), other, func(hold func(int) error) (types.Value, error) {
		calls++
		return types.Null(), hold(account.MemoryMax)
	})
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.SizeLimitExceeded || calls != 2 || r.acct.Memory() != 100 {
		t.Errorf("Keep over the limit after a failed build = %v after %d builds, and the statement holds %d bytes; want SIZE_LIMIT_EXCEEDED after 2, and 100", err, calls, r.acct.Memory())
	}
}

// The results of one subquery in slots of two shapes are two results: a bool
// and a Value kept for the same Index do not read each other.
func TestSlotsOfOneSubqueryOfTwoShapesKeepTwoResults(t *testing.T) {
	r := newRunOf(t, fixed(1))
	r.sub.subs = bind.NewSubqueryCache(r.acct)
	q := bind.SubqueryRef{Index: 3}
	ok, err := bind.Keep(r.sub.SubqueryCache(), bind.BoolSlot(q), func(func(int) error) (bool, error) { return true, nil })
	if err != nil || !ok {
		t.Fatalf("Keep of a BoolSlot = %v, %v, want true", ok, err)
	}
	want := types.Int64Value(7)
	v, err := bind.Keep(r.sub.SubqueryCache(), bind.ValueSlot(q), func(func(int) error) (types.Value, error) { return want, nil })
	if err != nil || v.AsInt64() != 7 {
		t.Errorf("Keep of a ValueSlot after a BoolSlot of the same subquery = %v, %v, want its own build", v, err)
	}
	ok, err = bind.Keep(r.sub.SubqueryCache(), bind.BoolSlot(q), func(func(int) error) (bool, error) { return false, nil })
	if err != nil || !ok {
		t.Errorf("Keep of the BoolSlot again = %v, %v, want the first result", ok, err)
	}
}

// The executor passes each row of a subquery with its size.
func TestARunOfASubqueryPassesTheSizeOfEachRow(t *testing.T) {
	r := newRunOf(t, fixed(4, 5))
	var sizes []int
	err := r.sub.Run(bind.SubqueryRef{Index: 0}, nil, &bind.Env{Work: r.acct, Queries: testQueriesOf(r)}, func(_ []types.Value, size int) (bool, error) {
		sizes = append(sizes, size)
		return true, nil
	})
	if err != nil || len(sizes) != 2 || sizes[0] != 10 || sizes[1] != 10 {
		t.Errorf("the run of the subquery = %v with the sizes %v, want 10 for each row", err, sizes)
	}
}

// again is a node of the tests. Each run holds hold bytes and passes the
// first of its rows. The first run alone then runs the subquery query for
// the row with, which can run the node again inside it, and then each run
// passes the rest of its rows. log records the rows of the frames of each
// run as it starts, and of the first run after the run inside it, with the
// bytes that the account of the first run then holds. inside holds the rows
// of the run inside.
type again struct {
	rows   [][]types.Value
	hold   int
	query  bind.SubqueryRef
	with   []types.Value
	runs   int
	log    []string
	inside []string
}

func (*again) Inputs() []plan.Node { return nil }
func (*again) Width() int          { return 1 }

// frames returns the rows of the frames of env, from the first.
func frames(env *bind.Env) string {
	var out []string
	for f := env.Outer; f != nil; f = f.Outer {
		out = append(out, text(f.Row))
	}
	return fmt.Sprint(out)
}

func init() {
	testNodeRunners = append(testNodeRunners, func(r *run, node plan.Node, env *bind.Env, _ []types.Value, out emit) (bool, error) {
		n, ok := node.(*again)
		if !ok {
			return false, nil
		}
		n.runs++
		first := n.runs == 1
		if err := r.acct.Hold(n.hold); err != nil {
			return true, err
		}
		n.log = append(n.log, "start "+frames(env))
		for i, row := range n.rows {
			if i == 1 && first {
				err := env.Queries.Run(n.query, n.with, env, func(row []types.Value, _ int) (bool, error) {
					n.inside = append(n.inside, text(row))
					return true, nil
				})
				if err != nil {
					return true, err
				}
				n.log = append(n.log, fmt.Sprintf("after %s %d", frames(env), r.acct.Memory()))
			}
			if more, err := out(row, 10); err != nil || !more {
				return true, err
			}
		}
		return true, nil
	})
}

// A run of a subquery inside a run of the same subquery, such as a run of
// the query of a WITH that a join reads twice, is a run of its own: it has
// its own frame, after the frames of the run around it, and its own
// account. The run around it keeps its frame and the rows that it holds,
// and a sort in it keeps the rows that it took before. The rows of each run
// count in the working memory of the statement until the run ends.
func TestARunOfASubqueryInsideARunOfItselfIsARunOfItsOwn(t *testing.T) {
	node := &again{rows: [][]types.Value{{types.Int64Value(3)}, {types.Int64Value(1)}}, hold: 100, query: bind.SubqueryRef{Index: 0}, with: []types.Value{types.Int64Value(9)}}
	r := newRunOf(t, node)
	if err := r.acct.Hold(7); err != nil {
		t.Fatal(err)
	}
	env := &bind.Env{Work: r.acct, Queries: testQueriesOf(r)}
	var got []string
	err := r.sub.Run(bind.SubqueryRef{Index: 0}, []types.Value{types.Int64Value(5)}, env, func(row []types.Value, _ int) (bool, error) {
		got = append(got, text(row))
		return true, nil
	})
	want := []string{"start [5]", "start [9 5]", "after [5] 100"}
	if err != nil || !slices.Equal(got, []string{"3", "1"}) || !slices.Equal(node.inside, []string{"3", "1"}) || !slices.Equal(node.log, want) || r.acct.Memory() != 7 {
		t.Errorf("the runs = %v with the rows %q and %q inside, the log %q, and %d bytes after them; want 3 and 1 in each, the log %q, and 7 bytes", err, got, node.inside, node.log, r.acct.Memory(), want)
	}

	node = &again{rows: [][]types.Value{{types.Int64Value(3)}, {types.Int64Value(1)}}, query: bind.SubqueryRef{Index: 0}}
	r = newRunOf(t, &plan.Sort{Input: node, Keys: []plan.OrderKey{{Expr: slot(0), DirectSlot: opt.Some(0)}}})
	got = nil
	err = r.sub.Run(bind.SubqueryRef{Index: 0}, nil, &bind.Env{Work: r.acct, Queries: testQueriesOf(r)}, func(row []types.Value, _ int) (bool, error) {
		got = append(got, text(row))
		return true, nil
	})
	if err != nil || !slices.Equal(got, []string{"1", "3"}) || !slices.Equal(node.inside, []string{"1", "3"}) {
		t.Errorf("the sorts = %v with the rows %q and %q inside, want 1 and 3 in each", err, got, node.inside)
	}
}
