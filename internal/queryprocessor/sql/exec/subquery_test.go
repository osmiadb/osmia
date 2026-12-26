package exec

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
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

type callbackNode struct {
	fn func(r *run, env *bind.Env) error
}

func (*callbackNode) Inputs() []plan.Node { return nil }
func (*callbackNode) Width() int          { return 1 }

func init() {
	testNodeRunners = append(testNodeRunners, func(r *run, node plan.Node, env *bind.Env, _ []types.Value, _ emit) (bool, error) {
		n, ok := node.(*callbackNode)
		if !ok {
			return false, nil
		}
		return true, n.fn(r, env)
	})
}

type fenceRecordTxn struct {
	*pageTestTxn
	fenceLookups  int
	fenceRecorded int
}

func (f *fenceRecordTxn) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	if k, ok := keys.KindOf(lower); ok && k == keys.TenantFence {
		f.fenceLookups++
	}
	return f.pageTestTxn.LookupRange(lower, upper, fn)
}

func (f *fenceRecordTxn) RecordReadRange(src catalog.ReadSource, lower, upper []byte) error {
	if k, ok := keys.KindOf(lower); ok && k == keys.TenantFence {
		f.fenceRecorded++
	}
	return f.pageTestTxn.RecordReadRange(src, lower, upper)
}

// Statement-lived caches populated from inside a child subquery (lazy
// semi-join memos and followed LINK path rows) remain charged to the root
// statement account after subRun.exit releases the child scope, and are
// released cleanly when forgotten or when the root account is released.
func TestSubqueryCachesChargeRootAccount(t *testing.T) {
	t.Run("semi-join memo", func(t *testing.T) {
		id := bind.SemiJoinID(42)
		node := &callbackNode{fn: func(_ *run, env *bind.Env) error {
			mode, err := env.Queries.SemiMode(id, env)
			if err != nil {
				return err
			}
			if mode != bind.SemiLazy {
				return fmt.Errorf("got semi mode %v, want SemiLazy", mode)
			}
			return nil
		}}
		txAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil })
		r := newIsolatedRun(nil, txAcct.Statement(), nil, []plan.Node{node}, nil, newTableCache(tenant.Key{}), false)
		r.semis.owned = map[bind.SemiJoinID]bool{id: true}
		if err := r.sub.Run(bind.SubqueryRef{Index: 0}, nil, &bind.Env{Work: r.acct, Queries: testQueriesOf(r)}, func([]types.Value, int) (bool, error) { return true, nil }); err != nil {
			t.Fatal(err)
		}
		if got := r.sub.runs[0].run.acct.Memory(); got != 0 {
			t.Errorf("child scope still holds %d bytes after exit, want 0", got)
		}
		if got := r.acct.ActiveScopes(); got != 0 {
			t.Errorf("active scopes after subquery exit = %d, want 0", got)
		}
		memoBytes := r.acct.Memory()
		if memoBytes <= 0 {
			t.Fatalf("root account holds %d bytes after subquery created semi-join memo, want > 0", memoBytes)
		}
		if mode, err := r.semis.SemiMode(id, &bind.Env{Work: r.acct, Queries: testQueriesOf(r)}); err != nil || mode != bind.SemiLazy || r.acct.Memory() != memoBytes {
			t.Errorf("repeated SemiMode = (%v, %v) holding %d bytes, want (SemiLazy, nil) holding %d", mode, err, r.acct.Memory(), memoBytes)
		}
		if next := txAcct.Statement(); next.Memory() != 0 {
			t.Errorf("next statement account holds %d bytes, want 0", next.Memory())
		}
	})

	t.Run("link path cache", func(t *testing.T) {
		tbl, tx := memTable(t, nil, [][]types.Value{{types.Int64Value(1)}})
		p := &bind.Path{
			Index:      0,
			Name:       "t.target",
			Target:     bind.Table{Def: tbl, Name: "public.t"},
			Key:        catalog.PKKey(),
			AllColumns: true,
		}
		node := &callbackNode{fn: func(_ *run, env *bind.Env) error {
			row, found, err := env.Queries.Follow(p.Ref(), []types.Value{types.Int64Value(1)}, "")
			if err != nil {
				return err
			}
			if !found || len(row) != 1 || row[0].AsInt64() != 1 {
				return fmt.Errorf("Follow = (%v, %v), want ([1], true)", row, found)
			}
			return nil
		}}
		txAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil })
		r := newIsolatedRun(Transactional(tx), txAcct.Statement(), nil, []plan.Node{node}, []*bind.Path{p}, newTableCache(tenant.Key{}), false)
		runSub := func() {
			t.Helper()
			if err := r.sub.Run(bind.SubqueryRef{Index: 0}, nil, &bind.Env{Work: r.acct, Queries: testQueriesOf(r)}, func([]types.Value, int) (bool, error) { return true, nil }); err != nil {
				t.Fatal(err)
			}
			if got := r.sub.runs[0].run.acct.Memory(); got != 0 {
				t.Errorf("child scope still holds %d bytes after exit, want 0", got)
			}
		}
		runSub()
		if got := r.acct.Memory(); got <= 0 {
			t.Fatalf("root account holds %d bytes after subquery followed path, want > 0", got)
		}
		if got := r.acct.ActiveScopes(); got != 1 {
			t.Errorf("active scopes while path row cached = %d, want 1", got)
		}
		r.paths.forget()
		if got := r.acct.Memory(); got != 0 {
			t.Errorf("root account holds %d bytes after paths.forget, want 0", got)
		}
		if got := r.acct.ActiveScopes(); got != 0 {
			t.Errorf("active scopes after paths.forget = %d, want 0", got)
		}
		runSub()
		if got := r.acct.Memory(); got <= 0 {
			t.Fatalf("root account holds %d bytes after second subquery follow, want > 0", got)
		}
		if next := txAcct.Statement(); next.Memory() != 0 {
			t.Errorf("next statement account holds %d bytes, want 0", next.Memory())
		}
	})
}

// An unrecorded semi-join pull runs with its own isolated fenceState backed by
// tx.unrecorded(), so reading fenced-tenant metadata inside pull neither
// records on the main transaction nor populates r.fences.sets or charges
// r.acct; the main statement subsequently performs and caches its own fence
// read on r.fences.
func TestPullFenceIsolationKeepsMainFenceState(t *testing.T) {
	_, base := memTable(t, nil, nil)
	tx := &fenceRecordTxn{pageTestTxn: base}
	key, err := keyspace.TenantFenceKey(keyspace.ForTenant(typestest.TenantTypeID, "b"))
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Put(key, keyspace.EncodeTenantFence(keyspace.TenantFence{FenceID: [16]byte{15: 1}})); err != nil {
		t.Fatal(err)
	}
	span, err := keyspace.TenantFenceTypeSpan(typestest.TenantTypeID)
	if err != nil {
		t.Fatal(err)
	}
	pullNode := &callbackNode{fn: func(pr *run, _ *bind.Env) error {
		if _, err := pr.fences.fencedSet(ids.TenantTypeID(typestest.TenantTypeID), tenantSet{}, nil); err != nil {
			return err
		}
		return pr.fences.tx.scanSource().RecordReadRange(nil, span.Start, span.End)
	}}
	txAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil })
	acct := txAcct.Statement()
	r := newIsolatedRun(Transactional(tx), acct, nil, []plan.Node{pullNode}, nil, newTableCache(tenant.Key{}), false)
	scope := acct.Scope()
	if err := r.semis.pull(0, &bind.Env{Work: scope, Queries: testQueriesOf(r)}, scope, func([]types.Value, int) (bool, error) { return true, nil }); err != nil {
		t.Fatal(err)
	}
	scope.Release()
	if tx.fenceRecorded != 0 {
		t.Errorf("unrecorded pull recorded %d fence range reads, want 0", tx.fenceRecorded)
	}
	if tx.fenceLookups != 1 {
		t.Errorf("unrecorded pull ran %d fence lookups, want 1", tx.fenceLookups)
	}
	if len(r.fences.sets) != 0 {
		t.Errorf("main fenceState cached %d entries after pull, want 0", len(r.fences.sets))
	}
	if got := r.acct.Memory(); got != 0 {
		t.Errorf("root account holds %d bytes after pull scope release, want 0", got)
	}
	if got := r.acct.ActiveScopes(); got != 0 {
		t.Errorf("active scopes after pull scope release = %d, want 0", got)
	}
	if _, err := r.fences.fencedSet(ids.TenantTypeID(typestest.TenantTypeID), tenantSet{}, nil); err != nil {
		t.Fatal(err)
	}
	if tx.fenceLookups != 2 {
		t.Errorf("main fencedSet after pull ran total %d fence lookups, want 2", tx.fenceLookups)
	}
	if len(r.fences.sets) != 1 {
		t.Errorf("main fenceState holds %d entries after main fencedSet, want 1", len(r.fences.sets))
	}
	if got := r.acct.Memory(); got <= 0 {
		t.Errorf("root account holds %d bytes after main fencedSet, want > 0", got)
	}
	if _, err := r.fences.fencedSet(ids.TenantTypeID(typestest.TenantTypeID), tenantSet{}, nil); err != nil {
		t.Fatal(err)
	}
	if tx.fenceLookups != 2 {
		t.Errorf("repeated main fencedSet ran total %d fence lookups, want 2 (cached)", tx.fenceLookups)
	}
	if next := txAcct.Statement(); next.Memory() != 0 {
		t.Errorf("next statement account holds %d bytes, want 0", next.Memory())
	}
}

func TestCorrelatedScalarSubqueryPreservesSmallWork(t *testing.T) {
	const (
		totalRows = 4000
		terms     = 100
	)
	conds := make([]string, terms)
	for i := range conds {
		conds[i] = "(SELECT t.s LIKE '%z%')"
	}
	sql := "SELECT id FROM t WHERE " + strings.Join(conds, " OR ")

	for _, tc := range []struct {
		name      string
		strLen    int
		minChecks int
	}{
		// 900 + 3 + 64 = 967 < 1024 so each subquery makes 0 internal Work.Pass calls.
		{name: "sub-1KiB", strLen: 900, minChecks: 195},
		// 10 + 3 + 64 = 77 < 1024 so short values rely on parent Absorb across calls.
		{name: "short", strLen: 10, minChecks: 25},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := make([][]types.Value, totalRows)
			val := types.StringValue(strings.Repeat("a", tc.strLen))
			for i := range rows {
				rows[i] = []types.Value{types.Int64Value(int64(i + 1)), val, types.Null()}
			}
			_, tx := execTableWithNullable(t, rows)
			parsed := planSQL(t, tx, sql, nil, false)

			checks := 0
			acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error {
				checks++
				return nil
			}).Statement()
			res, err := Execute(tx, acct, parsed, bind.Values(), &pageTestLeader{})
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			if len(res.Rows) != 0 {
				t.Fatalf("got %d rows, want 0", len(res.Rows))
			}
			if checks < tc.minChecks {
				t.Errorf("%s expiry checks = %d, want >= %d", tc.name, checks, tc.minChecks)
			}

			expired := dberr.New(reasons.SnapshotExpired, "snapshot expired")
			expChecks := 0
			expAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error {
				expChecks++
				return expired
			}).Statement()
			res, err = Execute(tx, expAcct, parsed, bind.Values(), &pageTestLeader{})
			if !errors.Is(err, expired) || expChecks != 1 || len(res.Rows) != 0 {
				t.Errorf("%s after expiry = (err=%v, checks=%d, rows=%d), want (SNAPSHOT_EXPIRED, 1, 0)", tc.name, err, expChecks, len(res.Rows))
			}
		})
	}
}

// Each nested query level returns its small steps to the level that encloses
// it, when the nested level fails too, and returns the error of the flush that
// this causes unless the nested level has an error of its own.
func TestNestedLevelsAbsorbSmallWork(t *testing.T) {
	discard := func([]types.Value, int) (bool, error) { return true, nil }
	for _, level := range []struct {
		name string
		run  func(r *run, env *bind.Env) error
	}{
		{
			name: "Run",
			run: func(r *run, env *bind.Env) error {
				return r.sub.Run(bind.SubqueryRef{Index: 0}, nil, env, discard)
			},
		},
		{
			name: "withScan",
			run: func(r *run, env *bind.Env) error {
				return r.withScan(&plan.WithScan{Query: 0}, env, nil, discard)
			},
		},
		{
			name: "pull",
			run: func(r *run, env *bind.Env) error {
				scope := r.acct.Scope()
				defer scope.Release()
				return r.semis.pull(0, env, scope, discard)
			},
		},
	} {
		passErr, childErr := errors.New("pass"), errors.New("child")
		for _, tc := range []struct {
			name          string
			child         error
			first, second error
		}{
			{name: "flush error", child: nil, first: nil, second: passErr},
			{name: "child error", child: childErr, first: childErr, second: childErr},
		} {
			t.Run(level.name+"/"+tc.name, func(t *testing.T) {
				node := &callbackNode{fn: func(_ *run, env *bind.Env) error {
					if err := env.Step(600); err != nil {
						return err
					}
					return tc.child
				}}
				acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
				r := newIsolatedRun(Transactional(newPageTestTxn(oneTable{t: catalog.NewTable(1)})), acct, nil, []plan.Node{node}, nil, newTableCache(tenant.Key{}), false)
				spy := &countingWork{at: 1, err: passErr}
				env := &bind.Env{Work: spy, Queries: testQueriesOf(r)}
				if err := level.run(r, env); !errors.Is(err, tc.first) || spy.passes != 0 {
					t.Fatalf("first call = (%v, passes=%d), want (%v, 0)", err, spy.passes, tc.first)
				}
				// The second call reaches the small step through Absorb.
				if err := level.run(r, env); !errors.Is(err, tc.second) || spy.passes != 1 {
					t.Fatalf("second call = (%v, passes=%d), want (%v, 1)", err, spy.passes, tc.second)
				}
			})
		}
	}
}
