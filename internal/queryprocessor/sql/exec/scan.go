package exec

import (
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// tableScanner executes table reads over KV ranges, bitmaps, cross-links, and
// columnar projections, owns per-scan LIMIT wants and late-column markers,
// and lowers planned bitmap predicates and order-scan options.
//
// # Invariants
//
//   - tableScanner holds only ReadContext and never writes.
//   - wants entries are managed exclusively through withWant and are restored
//     or deleted when fn returns.
//   - lacksLate records every scan that emitted at least one row missing a late
//     column so Materialize above it knows when to fetch late values from KV.
//
//exhaustruct:enforce
type tableScanner struct {
	tx        ReadContext
	acct      *account.Statement
	tables    *tableCache
	cursors   *cursorPool
	fences    *fenceState
	semis     *semiPlanner
	wants     map[*plan.Scan]scanWant
	lacksLate map[*plan.Scan]bool
}

// withWant sets the LIMIT row want for s while fn runs, and restores any
// previous entry or deletes it on return.
func (sc *tableScanner) withWant(s *plan.Scan, want uint64, residual bool, fn func() error) error {
	prev, had := sc.wants[s]
	sc.wants[s] = scanWant{n: want, residual: residual}
	defer func() {
		if had {
			sc.wants[s] = prev
			return
		}
		delete(sc.wants, s)
	}()
	return fn()
}

func (sc *tableScanner) newSemiDriver(s bind.SemiJoinRef, leaf plan.BitmapPredicate, left []types.Value, env *bind.Env, acct func() *account.Statement, rowSource catalog.ReadSource) *semiDriver {
	var evalLeaf func() (access.BitmapPredicate, error)
	if leaf != nil {
		evalLeaf = func() (access.BitmapPredicate, error) {
			return sc.evalBitmapExpr(leaf, left, env, acct, rowSource)
		}
	}
	return &semiDriver{
		semis:    sc.semis,
		s:        s,
		env:      env,
		evalLeaf: evalLeaf,
		pulled:   nil,
	}
}

// values returns the ranges of the key that pr gives for the row left of
// the items of FROM before the scan, in the environment env. It evaluates
// the values of the columns of the key in its order. ok is false when no
// row can be in the ranges: a condition of equality has no value but NULL,
// or a bound is NULL. The values after it are not evaluated. A NULL of '='
// and of IN equals no value, so the ranges leave it out, and IS NULL takes
// the NULL of its column. IS NOT DISTINCT FROM takes its value, NULL too,
// and has(<array>, <column>) takes the elements of its Array that are not
// NULL: a NULL Array is UNKNOWN for each row, and gives no row.
//
// A value of the ranges only skips rows for which a condition of the
// statement does not hold: the statement evaluates its conditions on each
// row in the ranges. A condition with a value whose evaluation fails
// narrows nothing: the scan then reads the rows that the condition would
// skip, and the statement evaluates the term of the condition in the order
// of its terms. So the error of a term that the statement does not reach,
// after a term that is FALSE, fails no statement, as for a term that reads
// a column. A column of the key that keeps no condition of equality ends
// the ranges: its bounds still narrow them, and the columns after it do
// not. The planner takes no Volatile expression for a value of a range, so
// its evaluation here leaves no trace.
//
// The values of the list of an IN and of the Array of a has grow with the
// statement, and the scan holds them until it ends, so values counts them in
// the account that acct gives,
// which the scan releases at its end. So does the set of the values of the
// query of an IN (<query>): the statement keeps the set for the IN, and the
// scan holds the ranges of its values too. A condition of one value holds one
// value, as '=' does, and counts nothing. The query of an IN runs when the
// scan starts, and a run that fails narrows nothing: the evaluation of the IN
// in its term then runs it again.
func values(pr plan.Range, left []types.Value, env *bind.Env, acct func() *account.Statement, buf *rangeBuffer) (r access.Range, ok bool, err error) {
	r.Key = pr.Key
	buf.columns = buf.columns[:0]
	for i := 0; i < len(pr.Columns); i++ {
		c := pr.Columns[i]
		if c.Tuple != nil {
			rows, ok, err := tupleValues(c.Tuple, left, env, acct)
			switch {
			case err != nil:
				return access.Range{}, false, err
			case ok && len(rows) == 0:
				return access.Range{}, false, nil
			case ok:
				buf.columns = append(buf.columns, access.Column{Tuples: rows})
				for range len(c.Tuple.Order) - 1 {
					buf.columns = append(buf.columns, access.Column{})
				}
				i += len(c.Tuple.Order) - 1
				continue
			}
			// A condition of tuples that narrows nothing leaves the column
			// its own conditions.
		}
		var col access.Column
		first := len(buf.equal)
		for _, eq := range c.Equal {
			vs, ok, err := equalValues(eq, left, env, acct, buf)
			switch {
			case err != nil:
				return access.Range{}, false, err
			case !ok:
				continue
			case len(vs) == 0:
				return access.Range{}, false, nil
			}
			buf.equal = append(buf.equal, vs)
		}
		for _, qc := range c.Queries {
			if lazy, err := lazySemi(qc.Semi, env); err != nil || lazy {
				if err != nil {
					return access.Range{}, false, err
				}
				continue
			}
			vs, err := qc.Expr.Values(env)
			switch {
			case err != nil:
				continue
			case len(vs) == 0:
				return access.Range{}, false, nil
			case len(vs) > 1:
				if err := acct().Hold(account.ValuesMemorySize(vs)); err != nil {
					return access.Range{}, false, err
				}
			}
			buf.equal = append(buf.equal, vs)
		}
		for _, x := range c.Arrays {
			vs, ok, err := arrayValues(x, left, env, acct, buf)
			switch {
			case err != nil:
				return access.Range{}, false, err
			case !ok:
				continue
			case len(vs) == 0:
				return access.Range{}, false, nil
			}
			buf.equal = append(buf.equal, vs)
		}
		for _, x := range c.Same {
			v, err := x.Eval(left, env)
			if err != nil {
				continue
			}
			at := len(buf.values)
			buf.values = append(buf.values, v)
			buf.equal = append(buf.equal, buf.values[at:len(buf.values):len(buf.values)])
		}
		if n := len(buf.equal); n > first {
			col.Equal = buf.equal[first:n:n]
		}
		bounds := func(ends []scanplan.Bound[bind.EvalExpr]) ([]scanplan.Bound[types.Value], bool) {
			var out []scanplan.Bound[types.Value]
			for _, b := range ends {
				v, err := b.Value.Eval(left, env)
				switch {
				case err != nil:
					continue
				case v.IsNull():
					return nil, false
				}
				out = append(out, scanplan.Bound[types.Value]{Value: v, Inclusive: b.Inclusive})
			}
			return out, true
		}
		if col.Lower, ok = bounds(c.Lower); !ok {
			return access.Range{}, false, nil
		}
		if col.Upper, ok = bounds(c.Upper); !ok {
			return access.Range{}, false, nil
		}
		if len(c.Arith) > 0 && len(col.Equal) == 0 {
			var empty bool
			if col.Within, empty = arithWithin(c.Arith, left, env); empty {
				return access.Range{}, false, nil
			}
		}
		if len(col.Equal)+len(col.Lower)+len(col.Upper)+len(col.Within) == 0 {
			break
		}
		buf.columns = append(buf.columns, col)
		if len(col.Equal) == 0 {
			break
		}
	}
	if len(buf.columns) > 0 {
		r.Columns = buf.columns
	}
	return r, true, nil
}

// tupleValues returns the tuples of the condition te for the row left, in
// the environment env, with their values in the order of the columns of the
// key: the tuples of its list, or of the rows of its query, that hold no
// NULL, as a NULL equals no value. ok is false when the evaluation of a
// tuple of the list, or the run of the query, fails: the condition then
// narrows nothing. It counts more than one tuple in the account that acct
// gives.
func tupleValues(te *plan.TupleEq, left []types.Value, env *bind.Env, acct func() *account.Statement) (rows [][]types.Value, ok bool, err error) {
	keyOrder := func(vs []types.Value) []types.Value {
		out := make([]types.Value, len(te.Order))
		for j, at := range te.Order {
			out[j] = vs[at]
		}
		return out
	}
	if q, ok := te.Query.Get(); ok {
		if lazy, err := lazySemi(te.Semi, env); err != nil || lazy {
			return nil, false, err
		}
		vs, err := q.Values(env)
		if err != nil {
			return nil, false, nil
		}
		for _, v := range vs {
			rows = append(rows, keyOrder(v.Fields()))
		}
	} else {
	list:
		for _, xs := range te.List {
			vs := make([]types.Value, len(xs))
			for j, x := range xs {
				v, err := x.Eval(left, env)
				if err != nil {
					return nil, false, nil
				}
				vs[j] = v
			}
			for _, v := range vs {
				if v.IsNull() {
					continue list
				}
			}
			rows = append(rows, keyOrder(vs))
		}
	}
	if len(rows) > 1 {
		size := 0
		for _, r := range rows {
			size += account.ValuesMemorySize(r)
		}
		if err := acct().Hold(size); err != nil {
			return nil, false, err
		}
	}
	return rows, true, nil
}

// lazySemi reports whether the semi-join id is one that the statement probes
// lazily, which narrows no read: the statement chooses for it, when it has
// not, in env.
func lazySemi(semi opt.Val[bind.SemiJoinID], env *bind.Env) (bool, error) {
	id, ok := semi.Get()
	if !ok {
		return false, nil
	}
	mode, err := env.Queries.SemiMode(id, env)
	return mode == bind.SemiLazy, err
}

// equalValues returns the values of a condition of equality for the row
// left, in the environment env: NULL for IS NULL, and the values of the
// expressions of '=' and of IN that are not NULL. ok is false when the
// evaluation of one of them fails: the condition then narrows nothing. It
// counts a list of more than one value in the account that acct gives. It
// appends the values to the values of buf, and returns them in a slice of it.
func equalValues(eq plan.EqConstraint, left []types.Value, env *bind.Env, acct func() *account.Statement, buf *rangeBuffer) (vs []types.Value, ok bool, err error) {
	first := len(buf.values)
	if eq.IsNull {
		buf.values = append(buf.values, types.Null())
		return buf.values[first:len(buf.values):len(buf.values)], true, nil
	}
	for _, x := range eq.Values {
		v, err := x.Eval(left, env)
		if err != nil {
			buf.values = buf.values[:first]
			return nil, false, nil
		}
		if !v.IsNull() {
			buf.values = append(buf.values, v)
		}
	}
	vs = buf.values[first:len(buf.values):len(buf.values)]
	if len(eq.Values) > 1 {
		if err := acct().Hold(account.ValuesMemorySize(vs)); err != nil {
			return nil, false, err
		}
	}
	return vs, true, nil
}

// arrayValues returns the values of the condition has(x, <column>) for the
// row left, in the environment env, as equalValues does for IN: the elements
// of the Array that are not NULL, and no value for a NULL Array.
func arrayValues(x bind.EvalExpr, left []types.Value, env *bind.Env, acct func() *account.Statement, buf *rangeBuffer) (vs []types.Value, ok bool, err error) {
	v, err := x.Eval(left, env)
	if err != nil {
		return nil, false, nil
	}
	first := len(buf.values)
	if !v.IsNull() {
		for _, e := range v.Elems() {
			if !e.IsNull() {
				buf.values = append(buf.values, e)
			}
		}
	}
	vs = buf.values[first:len(buf.values):len(buf.values)]
	if len(vs) > 1 {
		if err := acct().Hold(account.ValuesMemorySize(vs)); err != nil {
			return nil, false, err
		}
	}
	return vs, true, nil
}

// scan reads the rows of s and calls fn with each row and its size. It
// evaluates the scan bounds for the row left of the items of FROM before s, in
// the environment env, each time it runs. fn returns false to stop the scan.
// A row holds every column of the table, or, when s.Columns is not nil and
// the keys of the read hold each of its columns, those columns alone, and its
// size is then the bytes of those keys.
func (sc *tableScanner) scan(s *plan.Scan, env *bind.Env, left []types.Value, fn func(row codec.Row, size int) (bool, error)) error {
	return sc.scanCols(s, env, left, nil, fn)
}

// scanCols reads the rows of s as scan does, and reads the sealed rows of
// the columnar projection of its table, when the transaction has one: for
// each candidate of a bitmap that it reads without an order, and for each
// row of a scan of every row of a tenant when the caller does not need the
// order of the keys, which hook can say (access/colscan).
func (sc *tableScanner) scanCols(s *plan.Scan, env *bind.Env, left []types.Value, hook *colHook, fn func(row codec.Row, size int) (bool, error)) error {
	return sc.scanColsWithAcct(sc.acct, s, env, left, hook, fn)
}

func (sc *tableScanner) scanColsWithAcct(scanAcct *account.Statement, s *plan.Scan, env *bind.Env, left []types.Value, hook *colHook, fn func(row codec.Row, size int) (bool, error)) error {
	c := sc.cursors.claim(scanCursor{s})
	defer c.release()
	var scope *account.Statement
	defer func() {
		if scope != nil {
			scope.Release()
		}
	}()
	getAcct := func() *account.Statement {
		if scope == nil {
			scope = sc.acct.Scope()
		}
		return scope
	}
	var tenants access.Tenants
	switch {
	case s.Table.EveryTenant():
		ts, ok, err := sc.foldTenants(s, left, env, getAcct)
		if err != nil || !ok {
			return err
		}
		tenants = ts
	case s.Fold != nil:
		row, skip, err := sc.foldRow(s, left, env)
		if err != nil || skip {
			return err
		}
		left = row
	}
	if s.Bitmap != nil {
		return sc.scanBitmap(scanAcct, s, c, env, left, getAcct, hook, fn)
	}
	buf := &rangeBuffer{}
	if c != nil {
		buf = &c.ranges
	}
	if err := sc.semis.chooseRange(s, left, env, sc.acct); err != nil {
		return err
	}
	rng, ok, err := values(s.Range, left, env, getAcct, buf)
	if err != nil || !ok {
		return err
	}
	rng.Tenants = tenants
	if done, err := sc.scanColumnar(s, rng, hook, env, fn); done {
		return err
	}
	tx, err := sc.cursors.reader(c)
	if err != nil {
		return err
	}
	scan := access.Scan
	if s.Reverse {
		scan = access.ScanReverse
	}
	return scan(tx, scanAcct, sc.tables.table(s.Table.TableRef), rng, s.ColumnsIn(env), readNeed(s, env), s, func(row codec.Row, size int) (bool, error) {
		more, err := fn(row, size)
		if err != nil || !more {
			return false, err
		}
		return true, sc.acct.Pass(size)
	})
}

func (sc *tableScanner) scanKVWhere(s *plan.Scan, where opt.Val[bind.EvalExpr], need codec.Need, env *bind.Env, fn func(row codec.KVRow, size int) (bool, error)) error {
	return sc.scanKVCols(sc.acct, s, need, env, nil, func(row codec.KVRow, size int) (bool, error) {
		ok, err := holds(where, row.Values(), env)
		if err != nil || !ok {
			return err == nil, err
		}
		return fn(row, size)
	})
}

func (sc *tableScanner) scanKVCols(scanAcct *account.Statement, s *plan.Scan, need codec.Need, env *bind.Env, left []types.Value, fn func(row codec.KVRow, size int) (bool, error)) error {
	c := sc.cursors.claim(scanCursor{s})
	defer c.release()
	var scope *account.Statement
	defer func() {
		if scope != nil {
			scope.Release()
		}
	}()
	getAcct := func() *account.Statement {
		if scope == nil {
			scope = sc.acct.Scope()
		}
		return scope
	}
	var tenants access.Tenants
	switch {
	case s.Table.EveryTenant():
		ts, ok, err := sc.foldTenants(s, left, env, getAcct)
		if err != nil || !ok {
			return err
		}
		tenants = ts
	case s.Fold != nil:
		row, skip, err := sc.foldRow(s, left, env)
		if err != nil || skip {
			return err
		}
		left = row
	}
	if s.Bitmap != nil {
		return sc.scanBitmapKV(scanAcct, s, c, need, env, left, getAcct, fn)
	}
	buf := &rangeBuffer{}
	if c != nil {
		buf = &c.ranges
	}
	if err := sc.semis.chooseRange(s, left, env, sc.acct); err != nil {
		return err
	}
	rng, ok, err := values(s.Range, left, env, getAcct, buf)
	if err != nil || !ok {
		return err
	}
	rng.Tenants = tenants
	tx, err := sc.cursors.reader(c)
	if err != nil {
		return err
	}
	scan := access.ScanKV
	if s.Reverse {
		scan = access.ScanReverseKV
	}
	return scan(tx, scanAcct, sc.tables.table(s.Table.TableRef), rng, need, s, func(row codec.KVRow, size int) (bool, error) {
		more, err := fn(row, size)
		if err != nil || !more {
			return false, err
		}
		return true, sc.acct.Pass(size)
	})
}

func (sc *tableScanner) scanBitmapKV(scanAcct *account.Statement, s *plan.Scan, c *cursor, need codec.Need, env *bind.Env, left []types.Value, getAcct func() *account.Statement, fn func(row codec.KVRow, size int) (bool, error)) error {
	tx, err := sc.cursors.reader(c)
	if err != nil {
		return err
	}
	bp := s.Bitmap
	rowSource := bitmapRowSource(bp)
	baseHasBM := catalog.HasPublicBitmapIndexes(s.Table.Def)
	where := usedWhere(bp.Where, env)

	if clo := bp.CrossLinkOrder; clo != nil {
		opts, semis, scope, empty, err := sc.crossLinkOrderOptions(s, left, env, false)
		defer scope.release()
		if err != nil || empty {
			return err
		}
		opts.ScanLimit = access.UnlimitedPageScan()
		opts.Need = need
		if opts.Where, err = sc.semis.chooseBitmap(s, opts.Where, semis, env, sc.acct, sc.semis.crossLinkPageCount(s, opts)); err != nil {
			return err
		}
		if w, ok := sc.wants[s]; ok {
			opts.Want, opts.Residual = opt.Some(w.n), w.residual
		}
		_, err = access.ScanCrossLinkPageKV(tx, sc.acct, sc.tables.table(s.Table.TableRef), opts, func(row codec.KVRow, _ types.Value, size int) (access.PageAction, error) {
			if more, err := fn(row, size); err != nil || !more {
				return access.PageStop, err
			}
			if err := sc.acct.Pass(0); err != nil {
				return access.PageStop, err
			}
			return access.PageContinue, nil
		})
		return err
	}

	if len(bp.OrderBy) > 0 {
		opts, semis, scope, empty, err := sc.bitmapOrderOptions(s, left, env, false)
		defer scope.release()
		if err != nil || empty {
			return err
		}
		opts.ScanLimit = access.UnlimitedPageScan()
		opts.Need = need
		if opts.Where, err = sc.semis.chooseBitmap(s, opts.Where, semis, env, sc.acct, sc.semis.bitmapPageCount(s, opts)); err != nil {
			return err
		}
		if w, ok := sc.wants[s]; ok {
			opts.Want, opts.Residual = opt.Some(w.n), w.residual
		}
		_, err = access.ScanBitmapPageKV(tx, sc.acct, sc.tables.table(s.Table.TableRef), opts, func(row codec.KVRow, size int) (access.PageAction, error) {
			if more, err := fn(row, size); err != nil || !more {
				return access.PageStop, err
			}
			if err := sc.acct.Pass(0); err != nil {
				return access.PageStop, err
			}
			return access.PageContinue, nil
		})
		return err
	}

	whereExpr, semis, err := sc.evalTopLevelBitmap(where, left, env, getAcct, rowSource)
	if err != nil {
		return err
	}
	localWhere, lazyLinks := splitTopLevelAdaptiveLinks(whereExpr)

	keyRange := access.Range{Key: bp.OrderKey}
	wholeKey := bp.OrderKey.Kind() == catalog.PrimaryKeyKind
	if bp.OrderByKey {
		r, empty, rest := splitTopLevelKeyRange(localWhere, bp.OrderKey)
		if empty {
			return nil
		}
		if r != nil {
			keyRange, wholeKey = *r, false
		}
		localWhere = rest
	}

	opts := access.BitmapScanOptions{
		LazyLinks:   lazyLinks,
		OrderByKey:  bp.OrderByKey,
		OrderPKDesc: bp.OrderPKDesc,
		KeyRange:    keyRange,
		KeySource:   bp.OrderSource,
		PKSource:    bp.PKSource,
		RowSource:   rowSource,
		Need:        need,
	}
	withWhere := func(where access.BitmapPredicate) access.BitmapScanOptions {
		o := opts
		switch {
		case where != nil || len(lazyLinks) > 0 || bp.OrderByKey:
			o.Where = where
		case localWhere != nil || len(semis) > 0:
			o.OrderByKey, o.KeyRange, o.KeySource = true, access.Range{Key: catalog.PKKey()}, rowSource
		default:
			o.Where = access.AllRowsPred{Source: rowSource}
		}
		return o
	}
	rows := scanCount(func(tx source.ScanSource, acct *account.Statement, where access.BitmapPredicate, row func() bool) error {
		rng, src := access.Range{Key: catalog.PKKey()}, rowSource
		if bp.OrderByKey {
			rng = keyRange
			if bp.OrderSource != nil {
				src = bp.OrderSource
			}
		}
		opts := access.PageScanOptions{Where: where, LazyLinks: lazyLinks, NonNullKey: rng.Key.Kind() == catalog.UniqueKeyKind, Need: codec.None()}
		_, err := access.ScanPage(tx, acct, sc.tables.table(s.Table.TableRef), rng, src, opts, func(codec.Row, int) (access.PageAction, error) {
			return pageAction(row()), nil
		})
		return err
	})
	chosen, err := sc.semis.chooseBitmap(s, localWhere, semis, env, sc.acct, func(tx source.ScanSource, acct *account.Statement, where access.BitmapPredicate, limit uint64) (uint64, bool, error) {
		if !baseHasBM || where == nil || len(lazyLinks) > 0 || bp.OrderByKey && !wholeKey {
			return rows(tx, acct, where, limit)
		}
		res, err := access.EvalBitmap(tx, acct, sc.tables.table(s.Table.TableRef), where)
		if err != nil {
			return 0, false, err
		}
		defer res.Release()
		acct.AddScanBytes(uint64(res.ScannedBytes))
		return res.Rows.Cardinality(), true, nil
	})
	if err != nil {
		return err
	}
	opts = withWhere(chosen)
	return access.ScanBitmapKV(tx, scanAcct, sc.tables.table(s.Table.TableRef), opts, func(row codec.KVRow, size int) (bool, error) {
		if more, err := fn(row, size); err != nil || !more {
			return false, err
		}
		return true, sc.acct.Pass(0)
	})
}

// scanBitmap reads the rows of a scan through its Bitmap. A scan in the
// order of bitmap indexes is never the heap read of a page, so it counts on
// sc.acct; the other one counts on scanAcct.
func (sc *tableScanner) scanBitmap(scanAcct *account.Statement, s *plan.Scan, c *cursor, env *bind.Env, left []types.Value, getAcct func() *account.Statement, hook *colHook, fn func(row codec.Row, size int) (bool, error)) error {
	tx, err := sc.cursors.reader(c)
	if err != nil {
		return err
	}
	bp := s.Bitmap
	rowSource := bitmapRowSource(bp)
	baseHasBM := catalog.HasPublicBitmapIndexes(s.Table.Def)
	where := usedWhere(bp.Where, env)

	if clo := bp.CrossLinkOrder; clo != nil {
		opts, semis, scope, empty, err := sc.crossLinkOrderOptions(s, left, env, false)
		defer scope.release()
		if err != nil || empty {
			return err
		}
		opts.ScanLimit = access.UnlimitedPageScan()
		opts.Need = readNeed(s, env)
		if opts.Where, err = sc.semis.chooseBitmap(s, opts.Where, semis, env, sc.acct, sc.semis.crossLinkPageCount(s, opts)); err != nil {
			return err
		}
		if w, ok := sc.wants[s]; ok {
			opts.Want, opts.Residual = opt.Some(w.n), w.residual
		}
		_, err = access.ScanCrossLinkPage(tx, sc.acct, sc.tables.table(s.Table.TableRef), opts, func(row codec.Row, _ types.Value, size int) (access.PageAction, error) {
			if more, err := fn(row, size); err != nil || !more {
				return access.PageStop, err
			}
			if err := sc.acct.Pass(0); err != nil {
				return access.PageStop, err
			}
			return access.PageContinue, nil
		})
		return err
	}

	if len(bp.OrderBy) > 0 {
		// A scan in the order of bitmap indexes, without a per-page byte
		// cutoff, taking the rows that a Limit above it wants.
		opts, semis, scope, empty, err := sc.bitmapOrderOptions(s, left, env, false)
		defer scope.release()
		if err != nil || empty {
			return err
		}
		opts.ScanLimit = access.UnlimitedPageScan()
		opts.Need = readNeed(s, env)
		if opts.Where, err = sc.semis.chooseBitmap(s, opts.Where, semis, env, sc.acct, sc.semis.bitmapPageCount(s, opts)); err != nil {
			return err
		}
		opts.Columns = s.ColumnsIn(env)
		if w, ok := sc.wants[s]; ok {
			opts.Want, opts.Residual = opt.Some(w.n), w.residual
		}
		_, err = access.ScanBitmapPage(tx, sc.acct, sc.tables.table(s.Table.TableRef), opts, func(row codec.Row, size int) (access.PageAction, error) {
			if more, err := fn(row, size); err != nil || !more {
				return access.PageStop, err
			}
			if err := sc.acct.Pass(0); err != nil {
				return access.PageStop, err
			}
			return access.PageContinue, nil
		})
		return err
	}

	whereExpr, semis, err := sc.evalTopLevelBitmap(where, left, env, getAcct, rowSource)
	if err != nil {
		return err
	}
	localWhere, lazyLinks := splitTopLevelAdaptiveLinks(whereExpr)

	keyRange := access.Range{Key: bp.OrderKey}
	// wholeKey is true when the scan reads each live row: no range narrows
	// the order of the primary key.
	wholeKey := bp.OrderKey.Kind() == catalog.PrimaryKeyKind
	if bp.OrderByKey {
		r, empty, rest := splitTopLevelKeyRange(localWhere, bp.OrderKey)
		if empty {
			return nil
		}
		if r != nil {
			keyRange, wholeKey = *r, false
		}
		localWhere = rest
	}

	opts := access.BitmapScanOptions{
		LazyLinks:   lazyLinks,
		OrderByKey:  bp.OrderByKey,
		OrderPKDesc: bp.OrderPKDesc,
		KeyRange:    keyRange,
		KeySource:   bp.OrderSource,
		PKSource:    bp.PKSource,
		RowSource:   rowSource,
	}
	// withWhere returns opts with the predicate where. A scan without a
	// predicate, a link, or an order reads every live row: in the order of
	// the primary key when a semi-join that it probes lazily was its
	// predicate, so that it reads the rows that the statement takes alone,
	// as a scan by the key would.
	withWhere := func(where access.BitmapPredicate) access.BitmapScanOptions {
		o := opts
		switch {
		case where != nil || len(lazyLinks) > 0 || bp.OrderByKey:
			o.Where = where
		case localWhere != nil || len(semis) > 0:
			o.OrderByKey, o.KeyRange, o.KeySource = true, access.Range{Key: catalog.PKKey()}, rowSource
		default:
			// A run that omits each term of WHERE reads every live row.
			o.Where = access.AllRowsPred{Source: rowSource}
		}
		return o
	}
	// rows counts the candidates of the scan in the order of its key, or of
	// the primary key for a scan in another order, up to the cutoff of a
	// page: the candidates are the same in each order.
	rows := scanCount(func(tx source.ScanSource, acct *account.Statement, where access.BitmapPredicate, row func() bool) error {
		rng, src := access.Range{Key: catalog.PKKey()}, rowSource
		if bp.OrderByKey {
			rng = keyRange
			if bp.OrderSource != nil {
				src = bp.OrderSource
			}
		}
		opts := access.PageScanOptions{Where: where, LazyLinks: lazyLinks, NonNullKey: rng.Key.Kind() == catalog.UniqueKeyKind, Need: codec.None()}
		_, err := access.ScanPage(tx, acct, sc.tables.table(s.Table.TableRef), rng, src, opts, func(codec.Row, int) (access.PageAction, error) {
			return pageAction(row()), nil
		})
		return err
	})
	chosen, err := sc.semis.chooseBitmap(s, localWhere, semis, env, sc.acct, func(tx source.ScanSource, acct *account.Statement, where access.BitmapPredicate, limit uint64) (uint64, bool, error) {
		if !baseHasBM || where == nil || len(lazyLinks) > 0 || bp.OrderByKey && !wholeKey {
			return rows(tx, acct, where, limit)
		}
		// The candidates of a scan of each live row, in the order of its
		// row IDs or of its primary key, are the rows of the bitmap of its
		// predicate.
		res, err := access.EvalBitmap(tx, acct, sc.tables.table(s.Table.TableRef), where)
		if err != nil {
			return 0, false, err
		}
		defer res.Release()
		acct.AddScanBytes(uint64(res.ScannedBytes))
		return res.Rows.Cardinality(), true, nil
	})
	if err != nil {
		return err
	}
	opts = withWhere(chosen)
	opts.Columns = s.ColumnsIn(env)
	opts.Need = readNeed(s, env)
	opts.Unordered = s.Unordered || hook != nil && hook.unordered
	col, err := sc.columnar(s, false, !opts.Unordered)
	if err != nil {
		return err
	}
	opts.Columnar = colOpts(col, s, nil, env)
	return access.ScanBitmap(tx, scanAcct, sc.tables.table(s.Table.TableRef), opts, func(row codec.Row, size int) (bool, error) {
		if more, err := fn(row, size); err != nil || !more {
			return false, err
		}
		return true, sc.acct.Pass(0)
	})
}

// scanRows runs the Scan n: it passes the rows of its ranges, each with the
// size of its key and of its value as the table stores them.
func (sc *tableScanner) scanRows(n *plan.Scan, env *bind.Env, left []types.Value, out emit) error {
	return sc.scan(n, env, left, func(row codec.Row, size int) (bool, error) {
		sc.markLate(n, row)
		return out(row.Values, size)
	})
}

// scanWhere reads the rows of the ranges of s, the scan of a statement that
// reads one table, and calls fn with each row for which where holds, and
// its size. fn returns false to stop the scan.
func (sc *tableScanner) scanWhere(s *plan.Scan, where opt.Val[bind.EvalExpr], env *bind.Env, fn func(row codec.Row, size int) (bool, error)) error {
	return sc.scanWhereWithAcct(sc.acct, s, where, env, fn)
}

func (sc *tableScanner) scanWhereWithAcct(scanAcct *account.Statement, s *plan.Scan, where opt.Val[bind.EvalExpr], env *bind.Env, fn func(row codec.Row, size int) (bool, error)) error {
	return sc.scanColsWithAcct(scanAcct, s, env, nil, nil, func(row codec.Row, size int) (bool, error) {
		ok, err := holds(where, row.Values, env)
		if err != nil || !ok {
			return err == nil, err
		}
		return fn(row, size)
	})
}
