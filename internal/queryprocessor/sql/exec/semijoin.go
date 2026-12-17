package exec

import (
	"hash/maphash"
	"slices"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A statement chooses once how it reads the inner rows of each semi-join of
// its scans (plan.Scan.Semis), and keeps the choice until it ends. A scan
// in a bitmap plan that narrows by the semi-join gives it to the access
// layer as a BitmapSemiJoin, whose driver is a semiDriver: the access layer
// chooses by the number of the rows that the other conditions of the scan
// leave. Another scan, and an expression of a semi-join whose scan has not
// chosen, choose as a scan without other conditions does, when they first
// need the choice. The choice of each semi-join is in semiState.
//
// PullUpTo runs the Pull of the semi-join in a statement of its own, whose
// transaction reads the keys through LookupRange and records no read, and
// stops past the limit. Pullback runs Pull in the statement itself, which
// keeps its keys, and records its reads once. A Lazy-probe runs the Probe of
// the semi-join for each key, and keeps what it found in an
// access.SemiJoinMemo.

// semiState is the choice of a statement for a semi-join, and the memo of
// its probes when it reads lazily.
type semiState struct {
	mode bind.SemiMode
	memo *access.SemiJoinMemo
}

// semi returns the state of the semi-join s in the statement of r.
func (r *run) semi(s *bind.SemiJoin) *semiState {
	if r.semis == nil {
		r.semis = map[*bind.SemiJoin]*semiState{}
	}
	st := r.semis[s]
	if st == nil {
		st = &semiState{}
		r.semis[s] = st
	}
	return st
}

// ownSemis records the semi-joins of the scans of the plan p, which the
// statement chooses for.
func (r *run) ownSemis(p plan.Plan) {
	for _, sc := range plan.Scans(p) {
		for _, s := range sc.Semis {
			if r.owned == nil {
				r.owned = map[*bind.SemiJoin]bool{}
			}
			r.owned[s] = true
		}
	}
}

// SemiMode returns the choice of the statement for the semi-join s. For a
// semi-join of a scan of the statement that has not chosen, it chooses as a
// scan without other conditions does: env is the Env of the level of s. A
// semi-join of no scan of the statement has no choice.
func (r *run) SemiMode(s *bind.SemiJoin, env *bind.Env) (bind.SemiMode, error) {
	st := r.semi(s)
	if st.mode != bind.SemiUnchosen || !r.owned[s] {
		return st.mode, nil
	}
	_, _, err := access.ChooseSemiJoin(&semiDriver{r: r, s: s, env: env}, 0, false)
	return st.mode, err
}

// ProbeSemi reports whether the inner rows of the semi-join s have the key
// key, through a run of its Probe for the row row in env. A statement that
// probes s lazily keeps what each probe found in its memo.
func (r *run) ProbeSemi(s *bind.SemiJoin, key, row []types.Value, env *bind.Env) (bool, error) {
	mode, err := r.SemiMode(s, env)
	if err != nil {
		return false, err
	}
	st := r.semi(s)
	if mode == bind.SemiLazy {
		if found, ok := st.memo.Get(key); ok {
			return found, r.acct.Pass(0)
		}
	}
	found := false
	err = r.Run(s.Probe, s.ProbeFrame(key, row), env, func([]types.Value, int) (bool, error) {
		found = true
		return false, nil
	})
	if err != nil {
		return false, err
	}
	if mode == bind.SemiLazy {
		st.memo.Put(slices.Clone(key), found)
	}
	return found, nil
}

// semiDriver is the access.SemiJoinDriver of the semi-join s of a scan,
// whose leaf narrows the rows of the scan by the keys of its inner rows, or
// is nil when the scan does not narrow by them. env is the Env of the level
// of the scan, and left, acct, rowSource, and hasBM what evalBitmapExpr
// takes for leaf.
type semiDriver struct {
	r         *run
	s         *bind.SemiJoin
	env       *bind.Env
	leaf      *plan.BitmapExpr
	left      []types.Value
	acct      func() *account.Statement
	rowSource catalog.ReadSource
	hasBM     bool
}

// PullUpTo counts the inner keys of the semi-join, up to limit + 1, in a
// statement of its own whose reads record nothing. A statement that chose
// before answers by its choice.
func (d *semiDriver) PullUpTo(limit uint64) (bool, error) {
	if mode := d.r.semi(d.s).mode; mode != bind.SemiUnchosen {
		return mode == bind.SemiPullback, nil
	}
	return d.r.pullUpTo(d.s, limit, d.env)
}

// Pullback makes the statement read the inner keys by Pull, which records
// the read once, and returns the leaf of the scan for them.
func (d *semiDriver) Pullback() (*access.BitmapExpr, error) {
	st := d.r.semi(d.s)
	if st.mode == bind.SemiUnchosen {
		st.mode = bind.SemiPullback
	}
	if _, err := d.s.In.Values(d.env); err != nil {
		return nil, err
	}
	if d.leaf == nil {
		return nil, nil
	}
	return d.r.evalBitmapExpr(d.leaf, d.left, d.env, d.acct, d.rowSource, d.hasBM)
}

// Lazy makes the statement probe the semi-join lazily, with a memo, unless
// it chose before.
func (d *semiDriver) Lazy() error {
	st := d.r.semi(d.s)
	if st.mode != bind.SemiUnchosen {
		return nil
	}
	memo, err := access.NewSemiJoinMemo(d.r.acct)
	if err != nil {
		return err
	}
	st.mode, st.memo = bind.SemiLazy, memo
	return nil
}

// chooseRangeSemis makes the statement choose for each semi-join of the
// scan s by a key that narrows the ranges of s, when it has not chosen: by
// the number of the rows of s in the ranges of its other conditions, for
// the row left of the items before s in env. It counts them through a
// transaction whose reads record nothing, up to SmallCandidateLimit + 1, so
// that a scan of few rows probes lazily, and another chooses as a scan
// without other conditions does.
func (r *run) chooseRangeSemis(s *plan.Scan, left []types.Value, env *bind.Env) error {
	var pending []*bind.SemiJoin
	for _, sj := range s.Semis {
		if st := r.semi(sj); st.mode == bind.SemiUnchosen && rangeNarrows(s.Range, sj) {
			pending = append(pending, sj)
		}
	}
	if len(pending) == 0 {
		return nil
	}
	// The ranges of the other conditions are those of a statement that
	// probes the pending semi-joins lazily.
	for _, sj := range pending {
		r.semi(sj).mode = bind.SemiLazy
	}
	scope := r.acct.Scope()
	defer scope.Release()
	rng, ok, err := values(s.Range, left, env, func() *account.Statement { return scope }, &rangeBuffer{})
	for _, sj := range pending {
		r.semi(sj).mode = bind.SemiUnchosen
	}
	if err != nil {
		return err
	}
	limit := access.SmallCandidateLimit()
	var n uint64
	if ok {
		err := access.Scan(unrecordedTxn{r.tx}, scope, r.table(s.Table.TableRef), rng, []int{}, s, func(access.Row, int) (bool, error) {
			n++
			return n <= limit, nil
		})
		if err != nil {
			return err
		}
	}
	for _, sj := range pending {
		if _, _, err := access.ChooseSemiJoin(&semiDriver{r: r, s: sj, env: env}, n, n <= limit); err != nil {
			return err
		}
	}
	return nil
}

// rangeNarrows reports whether the semi-join s narrows the ranges r: its
// condition In is a condition of a column of r.
func rangeNarrows(r plan.Range, s *bind.SemiJoin) bool {
	for _, c := range r.Columns {
		if slices.ContainsFunc(c.Queries, func(x *bind.Expr) bool { return x.Semi == s }) || c.Tuple != nil && c.Tuple.Query != nil && c.Tuple.Query.Semi == s {
			return true
		}
	}
	return false
}

// pullUpTo runs the Pull of s for env in a statement whose transaction
// records no read, and reports whether its rows have at most limit keys
// without NULL, which an outer key can equal, that hold at most
// access.SemiPullMaxBytes. It holds the keys that it counts in a scope of
// the account of r, which it releases.
func (r *run) pullUpTo(s *bind.SemiJoin, limit uint64, env *bind.Env) (bool, error) {
	st := *r.statement
	st.tx = unrecordedTxn{r.tx}
	st.kept, st.followed, st.cursors = map[int]any{}, map[int]*followed{}, map[any]*cursor{}
	st.runs, st.sorts, st.wants = make([]*subRun, len(st.subqueries)), map[*plan.Sort]*sortBuffer{}, map[*plan.Scan]scanWant{}
	st.pathBatch, st.semis, st.owned = nil, nil, nil
	pr := &run{statement: &st, acct: r.acct.Scope()}
	defer pr.acct.Release()
	penv := *env
	penv.Outer, penv.Queries, penv.Work = nil, pr, pr.acct
	seen := map[uint64][]types.Value{}
	var n uint64
	held := 0
	err := pr.rows(pr.subqueries[s.Pull.Index], &penv, nil, func(row []types.Value, _ int) (bool, error) {
		v := s.RowKey(row)
		if types.Eq(v, v) != types.True {
			return true, nil
		}
		var h maphash.Hash
		h.SetSeed(pullSeed)
		types.WriteHash(&h, v)
		sum := h.Sum64()
		if slices.ContainsFunc(seen[sum], func(w types.Value) bool { return types.Identical(v, w) }) {
			return true, nil
		}
		size := account.HashEntryOverhead + account.ValueMemorySize(v)
		if held += size; held > access.SemiPullMaxBytes {
			n = limit + 1
			return false, nil
		}
		if err := pr.acct.Hold(size); err != nil {
			return false, err
		}
		seen[sum] = append(seen[sum], v)
		n++
		return n <= limit, nil
	})
	return n <= limit, err
}

// pullSeed is the seed of the hashes of the keys that pullUpTo counts. A
// hash only finds the keys to compare, so the seed changes no count.
var pullSeed = maphash.MakeSeed()

// unrecordedTxn is the transaction of a statement whose reads record nothing:
// each read is a read through LookupRange or Lookup.
type unrecordedTxn struct{ Txn }

func (t unrecordedTxn) Get(_ catalog.ReadSource, key []byte) ([]byte, bool, error) {
	return t.Lookup(key)
}

func (t unrecordedTxn) Scan(_ catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	return t.LookupRange(lower, upper, fn)
}

func (t unrecordedTxn) ScanReverse(_ catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	return t.LookupRangeReverse(lower, upper, fn)
}

func (unrecordedTxn) RecordReadRange(catalog.ReadSource, []byte, []byte) error { return nil }

func (unrecordedTxn) RecordReadKey(catalog.ReadSource, []byte) error { return nil }

func (unrecordedTxn) RecordReadReverseBitmap(catalog.ReadSource, uint64, uint64, keyspace.Tenant, *bitmap.RoaringBitmap) error {
	return nil
}
