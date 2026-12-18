package exec

import (
	"fmt"
	"hash/maphash"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A statement chooses once how it reads the inner rows of each semi-join of
// its scans (plan.Scan.Semis), and keeps the choice until it ends. A scan
// chooses for each of its semi-joins before it reads a row, by the number
// of its candidates: the rows that it reads with the semi-joins that it
// probes lazily left out. It counts them by reading them through a
// transaction whose reads record nothing, up to
// access.SemiNoLocalPullLimit + 1, so the count takes each condition of the
// scan, a range of a key, a bound of the order of the scan, the boundary
// of a page, and a condition across a link, as the scan itself does. A
// count that can pass over rows that are not candidates stops at the cutoff
// of a page, so that it reads no more than a page reads, also for a scan
// without a page: it then knows only that the scan has at least the
// candidates that it read, so a scan with more inner keys than that probes
// lazily. A scan whose candidates are the rows of the bitmap of its
// predicate, without a condition across a link, takes their number from
// the bitmap instead. A scan by a key counts the rows of its ranges
// (chooseRangeSemis, and choosePageRangeSemis for a page), and a scan in a
// bitmap plan the rows of the scan of the access layer that it
// runs (chooseBitmapSemis). There, a semi-join that narrows the scan is a
// BitmapSemiJoin, whose driver is a semiDriver: the scan puts the leaf of
// its Pullback in its place, or leaves it out for a Lazy-probe, which
// narrows no read, so the access layer reads no row for it. An expression
// of a semi-join whose scan has not chosen probes lazily. The choice of
// each semi-join is in semiState.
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

// SemiMode returns the choice of the statement for the semi-join s. A
// semi-join of a scan of the statement that has not chosen probes lazily,
// which reads no inner row of a key that no row probes: env is the Env of
// the level of s. A semi-join of no scan of the statement has no choice.
func (r *run) SemiMode(s *bind.SemiJoin, env *bind.Env) (bind.SemiMode, error) {
	st := r.semi(s)
	if st.mode != bind.SemiUnchosen || !r.owned[s] {
		return st.mode, nil
	}
	err := (&semiDriver{r: r, s: s, env: env}).Lazy()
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
// takes for leaf. pulled is the leaf of Pullback, which the scan holds in
// acct once, whichever count or read of the scan asks for it.
type semiDriver struct {
	r         *run
	s         *bind.SemiJoin
	env       *bind.Env
	leaf      *plan.BitmapExpr
	left      []types.Value
	acct      func() *account.Statement
	rowSource catalog.ReadSource
	hasBM     bool
	pulled    *access.BitmapExpr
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
	if d.leaf == nil || d.pulled != nil {
		return d.pulled, nil
	}
	leaf, err := d.r.evalBitmapExpr(d.leaf, d.left, d.env, d.acct, d.rowSource, d.hasBM)
	d.pulled = leaf
	return leaf, err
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

// pendingSemis returns the semi-joins of the scan s that the statement has
// not chosen for.
func (r *run) pendingSemis(s *plan.Scan) []*bind.SemiJoin {
	var pending []*bind.SemiJoin
	for _, sj := range s.Semis {
		if r.semi(sj).mode == bind.SemiUnchosen {
			pending = append(pending, sj)
		}
	}
	return pending
}

// semiCount counts the candidates of a scan, up to limit + 1, and reports
// whether the scan has at least n candidates: n is at most limit, or the
// count knows their number from the bitmap of the candidates without
// reading them. A count that stops at the cutoff of its read before it
// reads them all gives the candidates that it read.
type semiCount func(limit uint64) (n uint64, known bool, err error)

// chooseSemis makes the statement choose for the semi-joins pending, one by
// one, in env: count counts the candidates of the scan with the pending
// semi-joins that it has not chosen for left out, which it probes lazily
// while it counts. A Pullback can narrow the candidates of the next
// semi-join, so it counts them again for each.
func (r *run) chooseSemis(pending []*bind.SemiJoin, env *bind.Env, count semiCount) error {
	for i, sj := range pending {
		for _, p := range pending[i:] {
			r.semi(p).mode = bind.SemiLazy
		}
		n, known, err := count(access.SemiNoLocalPullLimit)
		for _, p := range pending[i:] {
			r.semi(p).mode = bind.SemiUnchosen
		}
		if err != nil {
			return err
		}
		if _, _, err := access.ChooseSemiJoin(&semiDriver{r: r, s: sj, env: env}, n, known); err != nil {
			return err
		}
	}
	return nil
}

// rowCount returns the semiCount of the scan scan, which calls row for each
// candidate of the scan, and stops when row returns false.
func rowCount(scan func(row func() bool) error) semiCount {
	return func(limit uint64) (uint64, bool, error) {
		var n uint64
		err := scan(func() bool {
			n++
			return n <= limit
		})
		return n, n <= limit, err
	}
}

// chooseRangeSemis makes the statement choose for each semi-join of the
// scan s by a key, when it has not chosen: by the number of the rows of s
// in the ranges of its other conditions, for the row left of the items
// before s in env. It counts them through a transaction whose reads record
// nothing.
func (r *run) chooseRangeSemis(s *plan.Scan, left []types.Value, env *bind.Env) error {
	pending := r.pendingSemis(s)
	if len(pending) == 0 {
		return nil
	}
	return r.chooseSemis(pending, env, rowCount(func(row func() bool) error {
		scope := r.acct.Scope()
		defer scope.Release()
		rng, ok, err := values(s.Range, left, env, func() *account.Statement { return scope }, &rangeBuffer{})
		if err != nil || !ok {
			return err
		}
		return access.Scan(unrecordedTxn{r.tx}, scope, r.table(s.Table.TableRef), rng, []int{}, s, func(access.Row, int) (bool, error) {
			return row(), nil
		})
	}))
}

// choosePageRangeSemis makes the statement choose for each semi-join of the
// scan of the page pp by a key, when it has not chosen, as chooseRangeSemis
// does, by the rows of the page: past the boundary of the token tok when
// hasTok, in the reverse order of the key when reverse is true, up to the
// cutoff scanLimit of the page.
func (r *run) choosePageRangeSemis(pp *plan.PagePlan, left []types.Value, env *bind.Env, hasTok bool, tok decodedPageToken, reverse bool, scanLimit int64) error {
	s := pp.Scan
	pending := r.pendingSemis(s)
	if len(pending) == 0 {
		return nil
	}
	return r.chooseSemis(pending, env, rowCount(func(row func() bool) error {
		scope := r.acct.Scope()
		defer scope.Release()
		rng, ok, err := values(s.Range, left, env, func() *account.Statement { return scope }, &rangeBuffer{})
		if err != nil || !ok {
			return err
		}
		opts := access.PageScanOptions{Reverse: reverse, ScanLimit: scanLimit}
		if hasTok {
			if b, ok := buildPageBoundary(pp, rng, tok); ok {
				opts.Boundary = b
			}
		}
		_, err = access.ScanPage(unrecordedTxn{r.tx}, scope, r.table(s.Table.TableRef), rng, s, opts, func(access.Row, int) (access.PageAction, error) {
			return pageAction(row()), nil
		})
		return err
	}))
}

// bitmapCount counts the candidates of a scan in a bitmap plan with the
// predicate where, through the transaction tx, whose reads record nothing,
// in the account acct, as a semiCount does.
type bitmapCount func(tx access.Reader, acct *account.Statement, where *access.BitmapExpr, limit uint64) (n uint64, exact bool, err error)

// scanCount returns the bitmapCount of the scan scan of the access layer with
// a predicate, which calls row for each row, and stops when row returns
// false.
func scanCount(scan func(tx access.Reader, acct *account.Statement, where *access.BitmapExpr, row func() bool) error) bitmapCount {
	return func(tx access.Reader, acct *account.Statement, where *access.BitmapExpr, limit uint64) (uint64, bool, error) {
		return rowCount(func(row func() bool) error { return scan(tx, acct, where, row) })(limit)
	}
}

// chooseBitmapSemis makes the statement choose for each semi-join of the
// scan s in a bitmap plan, when it has not chosen, and returns where, the
// predicate of the scan for the access layer, as semiWhere does. count
// counts the candidates of the scan with a predicate.
func (r *run) chooseBitmapSemis(s *plan.Scan, where *access.BitmapExpr, env *bind.Env, count bitmapCount) (*access.BitmapExpr, error) {
	if pending := r.pendingSemis(s); len(pending) > 0 {
		err := r.chooseSemis(pending, env, func(limit uint64) (uint64, bool, error) {
			scope := r.acct.Scope()
			defer scope.Release()
			w, err := r.semiWhere(where)
			if err != nil {
				return 0, false, err
			}
			return count(unrecordedTxn{r.tx}, scope, w, limit)
		})
		if err != nil {
			return nil, err
		}
	}
	return r.semiWhere(where)
}

// semiWhere returns the predicate where of a scan with each BitmapSemiJoin
// of its top-level AND in the place of the way that the statement chose for
// its semi-join: the leaf of its Pullback, or nothing for a Lazy-probe, or
// for a Pullback without a leaf. It returns nil when nothing is left.
func (r *run) semiWhere(where *access.BitmapExpr) (*access.BitmapExpr, error) {
	if where == nil {
		return nil, nil
	}
	conjuncts := []*access.BitmapExpr{where}
	if where.Kind == scanplan.BitmapAnd {
		conjuncts = where.Children
	}
	isSemi := func(e *access.BitmapExpr) bool { return e.Kind == scanplan.BitmapSemiJoin }
	if !slices.ContainsFunc(conjuncts, isSemi) {
		return where, nil
	}
	var out []*access.BitmapExpr
	for _, ch := range conjuncts {
		if !isSemi(ch) {
			out = append(out, ch)
			continue
		}
		d, ok := ch.Semi.(*semiDriver)
		if !ok {
			return nil, fmt.Errorf("a BitmapSemiJoin of a scan has the driver %T", ch.Semi)
		}
		mode, err := r.SemiMode(d.s, d.env)
		if err != nil {
			return nil, err
		}
		if mode != bind.SemiPullback {
			continue
		}
		leaf, err := d.Pullback()
		if err != nil {
			return nil, err
		}
		if leaf != nil {
			out = append(out, leaf)
		}
	}
	switch len(out) {
	case 0:
		return nil, nil
	case 1:
		return out[0], nil
	}
	return &access.BitmapExpr{Kind: scanplan.BitmapAnd, Children: out}, nil
}

// pullUpTo runs the Pull of s for env in a statement whose transaction
// records no read, and reports whether its rows have at most limit keys
// without NULL, which an outer key can equal, that hold at most
// access.SemiPullMaxBytes. It holds the keys that it counts in a scope of
// the account of r, which it releases.
func (r *run) pullUpTo(s *bind.SemiJoin, limit uint64, env *bind.Env) (bool, error) {
	st := *r.statement
	st.tx = unrecordedTxn{r.tx}
	pr := &run{statement: &st, acct: r.acct.Scope()}
	st.subs, st.followed, st.cursors = bind.NewSubqueryCache(pr.acct), map[int]*followed{}, map[CursorKey]*cursor{}
	st.runs, st.sorts, st.wants = make([]*subRun, len(st.subqueries)), map[*plan.Sort]*sortBuffer{}, map[*plan.Scan]scanWant{}
	st.pathBatch, st.semis, st.owned = nil, nil, nil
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
type unrecordedTxn struct{ ReadContext }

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

func (unrecordedTxn) RecordReadReverseBitmap(catalog.ReadSource, ids.ObjectID, ids.IndexID, keyspace.Tenant, *bitmap.RoaringBitmap) error {
	return nil
}

// bitmapPageCount returns the scan of chooseBitmapSemis for the scan s by
// access.ScanBitmapPage with the options opts.
func (r *run) bitmapPageCount(s *plan.Scan, opts access.BitmapPageOptions) bitmapCount {
	return scanCount(func(tx access.Reader, acct *account.Statement, where *access.BitmapExpr, row func() bool) error {
		o := opts
		o.Where, o.ScanLimit, o.Want, o.Residual, o.Columns, o.Columnar = where, countScanLimit(o.ScanLimit), 0, false, []int{}, nil
		_, err := access.ScanBitmapPage(tx, acct, r.table(s.Table.TableRef), o, func(access.Row, int) (access.PageAction, error) {
			return pageAction(row()), nil
		})
		return err
	})
}

// crossLinkPageCount returns the scan of chooseBitmapSemis for the scan s by
// access.ScanCrossLinkPage with the options opts.
func (r *run) crossLinkPageCount(s *plan.Scan, opts access.CrossLinkPageOptions) bitmapCount {
	return scanCount(func(tx access.Reader, acct *account.Statement, where *access.BitmapExpr, row func() bool) error {
		o := opts
		o.Where, o.ScanLimit = where, countScanLimit(o.ScanLimit)
		_, err := access.ScanCrossLinkPage(tx, acct, r.table(s.Table.TableRef), o, func(access.Row, types.Value, int) (access.PageAction, error) {
			return pageAction(row()), nil
		})
		return err
	})
}

// pageCount returns the scan of chooseBitmapSemis for the scan s by
// access.ScanPage of the range rng through the source src, with the
// options opts.
func (r *run) pageCount(s *plan.Scan, rng access.Range, src catalog.ReadSource, opts access.PageScanOptions) bitmapCount {
	return scanCount(func(tx access.Reader, acct *account.Statement, where *access.BitmapExpr, row func() bool) error {
		o := opts
		o.Where, o.ScanLimit = where, countScanLimit(o.ScanLimit)
		_, err := access.ScanPage(tx, acct, r.table(s.Table.TableRef), rng, src, o, func(access.Row, int) (access.PageAction, error) {
			return pageAction(row()), nil
		})
		return err
	})
}

// countScanLimit returns the ScanLimit of the count of the candidates of a
// scan whose ScanLimit is limit: the count of a page stops where the page
// stops, and the count of a scan without a cutoff stops at the cutoff of a
// page.
func countScanLimit(limit int64) int64 {
	if limit == access.PageScanNoLimit {
		return 0
	}
	return limit
}

// pageAction returns PageContinue for more, and PageStop otherwise.
func pageAction(more bool) access.PageAction {
	if more {
		return access.PageContinue
	}
	return access.PageStop
}
