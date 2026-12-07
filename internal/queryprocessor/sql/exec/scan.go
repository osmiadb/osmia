package exec

import (
	"fmt"
	"math"

	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func init() { register((*run).scanRows) }

// values returns the ranges of the key that pr gives for the row left of
// the items of FROM before the scan, in the environment env. It evaluates
// the values of the columns of the key in its order. ok is false when no
// row can be in the ranges: a condition of equality has no value but NULL,
// or a bound is NULL. The values after it are not evaluated. A NULL of '='
// and of IN equals no value, so the ranges leave it out, and IS NULL takes
// the NULL of its column.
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
// The values of the list of an IN grow with the statement, and the scan holds
// them until it ends, so values counts them in the account that acct gives,
// which the scan releases at its end. So does the set of the values of the
// query of an IN (<query>): the statement keeps the set for the IN, and the
// scan holds the ranges of its values too. A condition of one value holds one
// value, as '=' does, and counts nothing. The query of an IN runs when the
// scan starts, and a run that fails narrows nothing: the evaluation of the IN
// in its term then runs it again.
func values(pr plan.Range, left []types.Value, env *bind.Env, acct func() *account.Statement, buf *rangeBuffer) (r access.Range, ok bool, err error) {
	r.Key = pr.Key
	buf.columns = buf.columns[:0]
	for _, c := range pr.Columns {
		var col access.Column
		first := len(buf.equal)
		for _, xs := range c.Equal {
			vs, ok, err := equalValues(xs, left, env, acct, buf)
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
		for _, x := range c.Queries {
			vs, err := x.Values(env)
			switch {
			case err != nil:
				continue
			case len(vs) == 0:
				return access.Range{}, false, nil
			case len(vs) > 1:
				if err := acct().Hold(access.ValuesMemorySize(vs)); err != nil {
					return access.Range{}, false, err
				}
			}
			buf.equal = append(buf.equal, vs)
		}
		if n := len(buf.equal); n > first {
			col.Equal = buf.equal[first:n:n]
		}
		bounds := func(ends []plan.Bound) ([]access.Bound, bool) {
			var out []access.Bound
			for _, b := range ends {
				v, err := b.Value.Eval(left, env)
				switch {
				case err != nil:
					continue
				case v.IsNull():
					return nil, false
				}
				out = append(out, access.Bound{Value: v, Inclusive: b.Inclusive})
			}
			return out, true
		}
		if col.Lower, ok = bounds(c.Lower); !ok {
			return access.Range{}, false, nil
		}
		if col.Upper, ok = bounds(c.Upper); !ok {
			return access.Range{}, false, nil
		}
		if len(col.Equal)+len(col.Lower)+len(col.Upper) == 0 {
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

// equalValues returns the values of a condition of equality for the row
// left, in the environment env: NULL for IS NULL, which has no expression,
// and the values of the expressions xs of '=' and of IN that are not NULL.
// ok is false when the evaluation of one of them fails: the condition then
// narrows nothing. It counts a list of more than one value in the account
// that acct gives. It appends the values to the values of buf, and returns
// them in a slice of it.
func equalValues(xs []*bind.Expr, left []types.Value, env *bind.Env, acct func() *account.Statement, buf *rangeBuffer) (vs []types.Value, ok bool, err error) {
	first := len(buf.values)
	if xs == nil {
		buf.values = append(buf.values, types.Null())
		return buf.values[first:len(buf.values):len(buf.values)], true, nil
	}
	for _, x := range xs {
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
	if len(xs) > 1 {
		if err := acct().Hold(access.ValuesMemorySize(vs)); err != nil {
			return nil, false, err
		}
	}
	return vs, true, nil
}

// evalBitmapExpr evaluates all fixed bound expressions in a planned BitmapExpr
// tree into an access.BitmapExpr ready for access.EvalBitmap. If evaluating a
// fixed expression fails at runtime (and the statement account has not failed),
// that leaf falls back to access.BitmapAllRows so per-row WHERE evaluation
// preserves short-circuit error semantics.
func (r *run) evalBitmapExpr(e *plan.BitmapExpr, left []types.Value, env *bind.Env, acct func() *account.Statement) (*access.BitmapExpr, error) {
	fallback := func(leaf *plan.BitmapExpr) (*access.BitmapExpr, error) {
		if err := r.acct.Pass(0); err != nil {
			return nil, err
		}
		return &access.BitmapExpr{Kind: access.BitmapAllRows, Source: leaf.Source}, nil
	}
	switch e.Kind {
	case plan.BitmapAnd, plan.BitmapOr, plan.BitmapNot:
		kind := access.BitmapNot
		if e.Kind == plan.BitmapAnd {
			kind = access.BitmapAnd
		}
		if e.Kind == plan.BitmapOr {
			kind = access.BitmapOr
		}
		ch := make([]*access.BitmapExpr, len(e.Children))
		for i, c := range e.Children {
			ev, err := r.evalBitmapExpr(c, left, env, acct)
			if err != nil {
				return nil, err
			}
			ch[i] = ev
		}
		return &access.BitmapExpr{Kind: kind, Children: ch}, nil

	case plan.BitmapEq:
		v, err := e.Value.Eval(left, env)
		if err != nil {
			return fallback(e)
		}
		return &access.BitmapExpr{Kind: access.BitmapEq, IndexID: e.Key.ID, Source: e.Source, Value: v}, nil

	case plan.BitmapIn:
		vs := make([]types.Value, len(e.Values))
		for i, x := range e.Values {
			v, err := x.Eval(left, env)
			if err != nil {
				return fallback(e)
			}
			vs[i] = v
		}
		if len(vs) > 1 {
			if err := acct().Hold(access.ValuesMemorySize(vs)); err != nil {
				return nil, err
			}
		}
		return &access.BitmapExpr{Kind: access.BitmapIn, IndexID: e.Key.ID, Source: e.Source, Values: vs}, nil

	case plan.BitmapInQuery:
		vs, hasNull, err := e.Value.ValuesWithNull(env)
		if err != nil {
			return fallback(e)
		}
		if hasNull {
			vs = append(vs, types.Null())
		}
		if len(vs) > 1 {
			if err := acct().Hold(access.ValuesMemorySize(vs)); err != nil {
				return nil, err
			}
		}
		return &access.BitmapExpr{Kind: access.BitmapIn, IndexID: e.Key.ID, Source: e.Source, Values: vs}, nil

	case plan.BitmapRange:
		lo := make([]access.Bound, 0, len(e.Lower))
		for _, b := range e.Lower {
			v, err := b.Value.Eval(left, env)
			if err != nil {
				return fallback(e)
			}
			lo = append(lo, access.Bound{Value: v, Inclusive: b.Inclusive})
		}
		hi := make([]access.Bound, 0, len(e.Upper))
		for _, b := range e.Upper {
			v, err := b.Value.Eval(left, env)
			if err != nil {
				return fallback(e)
			}
			hi = append(hi, access.Bound{Value: v, Inclusive: b.Inclusive})
		}
		return &access.BitmapExpr{Kind: access.BitmapRange, IndexID: e.Key.ID, Source: e.Source, Lower: lo, Upper: hi}, nil

	case plan.BitmapIsNull:
		return &access.BitmapExpr{Kind: access.BitmapIsNull, IndexID: e.Key.ID, Source: e.Source}, nil

	case plan.BitmapHas:
		v, err := e.Value.Eval(left, env)
		if err != nil {
			return fallback(e)
		}
		return &access.BitmapExpr{Kind: access.BitmapHas, IndexID: e.Key.ID, Source: e.Source, Value: v}, nil

	case plan.BitmapHasAny, plan.BitmapHasAll:
		kind := access.BitmapHasAny
		if e.Kind == plan.BitmapHasAll {
			kind = access.BitmapHasAll
		}
		v, err := e.Value.Eval(left, env)
		if err != nil {
			return fallback(e)
		}
		if v.IsNull() {
			return &access.BitmapExpr{Kind: kind, IndexID: e.Key.ID, Source: e.Source, NullOperand: true}, nil
		}
		vs := v.Elems()
		if len(vs) > 1 {
			if err := acct().Hold(access.ValuesMemorySize(vs)); err != nil {
				return nil, err
			}
		}
		return &access.BitmapExpr{Kind: kind, IndexID: e.Key.ID, Source: e.Source, Values: vs}, nil
	}
	return nil, fmt.Errorf("unknown planned bitmap expression kind %d", e.Kind)
}

// scan reads the rows of s and calls fn with each row and its size. It
// evaluates the scan bounds for the row left of the items of FROM before s, in
// the environment env, each time it runs. fn returns false to stop the scan.
// A row holds every column of the table, or, when s.Columns is not nil and
// the keys of the read hold each of its columns, those columns alone, and its
// size is then the bytes of those keys.
func (r *run) scan(s *plan.Scan, env *bind.Env, left []types.Value, fn func(row access.Row, size int) (bool, error)) error {
	c := r.claim(s)
	defer c.release()
	var scope *account.Statement
	defer func() {
		if scope != nil {
			scope.Release()
		}
	}()
	getAcct := func() *account.Statement {
		if scope == nil {
			scope = r.acct.Scope()
		}
		return scope
	}
	if s.Time != nil {
		return r.scanTime(s, env, left, getAcct, fn)
	}
	if s.Bitmap != nil {
		return r.scanBitmap(s, c, env, left, getAcct, fn)
	}
	buf := &rangeBuffer{}
	if c != nil {
		buf = &c.ranges
	}
	rng, ok, err := values(s.Range, left, env, getAcct, buf)
	if err != nil || !ok {
		return err
	}
	tx, err := r.reader(c)
	if err != nil {
		return err
	}
	return access.Scan(tx, r.acct, s.Table.Table, rng, s.Columns, s, func(row access.Row, size int) (bool, error) {
		more, err := fn(row, size)
		if err != nil || !more {
			return false, err
		}
		return true, r.acct.Pass(size)
	})
}

// scanTime reads the rows of the Append-Only table of s, the scan of its
// TIME INDEX, through the transaction, which opens no cursor of the keys,
// in the range of the time index values of its conditions, as
// values evaluates the ranges of a key: a condition whose evaluation fails
// narrows nothing, and a NULL bound or a condition of equality with no value
// but NULL gives no row. A value of a condition that is not a TIMESTAMP
// narrows nothing. The values of the conditions of equality on the indexed
// columns let the scan skip row groups; a list of more than one value counts
// in the account that getAcct gives.
//
// The scan reads the columns that the statement reads, and evaluates the
// terms of its WHERE, by column first, as vector.go says, and then on each
// row. A row of a scan with Time.Seq holds its sequence number after its
// columns.
func (r *run) scanTime(s *plan.Scan, env *bind.Env, left []types.Value, getAcct func() *account.Statement, fn func(row access.Row, size int) (bool, error)) error {
	ts, ok, err := r.timeScan(s, env, left, getAcct)
	if err != nil || !ok {
		return err
	}
	rest := r.pushTimeWhere(s, env, &ts)
	return access.ScanTime(r.tx, s.Table.Table, ts, s, func(row access.Row, size int) (bool, error) {
		values := row.Values
		if s.Time.Seq {
			values = append(values, types.Uint64Value(row.Seq()))
		}
		ok, err := allHold(rest, values, env)
		if err != nil || !ok {
			return err == nil, err
		}
		more, err := fn(access.Row{Values: values}, size)
		if err != nil || !more {
			return false, err
		}
		return true, r.acct.Pass(size)
	})
}

// timeScan returns the range of the scan s of an Append-Only table, with
// the hints of the conditions of equality on its indexed columns, its order,
// and the columns that the statement reads. ok is false when no row can be
// in the range.
func (r *run) timeScan(s *plan.Scan, env *bind.Env, left []types.Value, getAcct func() *account.Statement) (access.TimeScan, bool, error) {
	ts, ok := timeBounds(s.Time.Time, left, env)
	if !ok {
		return ts, false, nil
	}
	def := s.Table.Def
	for _, f := range s.Time.Filters {
		vs, ok, err := equalValues(f.Values, left, env, getAcct, &rangeBuffer{})
		if err != nil {
			return ts, false, err
		}
		if !ok {
			continue
		}
		if ts.Equal == nil {
			ts.Equal = map[uint32][][]byte{}
		}
		col := def.Columns[f.Pos]
		ts.Equal[uint32(col.ID)] = access.EqualPayloads(col, vs)
	}
	ts.Reverse = s.Time.Reverse
	ts.Columns = s.Table.Reads.Positions()
	return ts, true, nil
}

// pushTimeWhere sets the selection of ts to the terms of the WHERE of the
// scan s that it evaluates by column, and returns the terms after them,
// which the scan evaluates on each row.
func (r *run) pushTimeWhere(s *plan.Scan, env *bind.Env, ts *access.TimeScan) []*bind.Expr {
	pred, cols, rest := pushdown(s.Time.Where, len(s.Table.Def.Columns), env)
	if pred == nil {
		return rest
	}
	ts.Filter = cols
	ts.Select = func(b *access.ColBatch) error {
		for _, i := range b.Sel {
			if err := r.acct.Pass(b.Bytes[i]); err != nil {
				return err
			}
		}
		return selectRows(pred, b, env)
	}
	return rest
}

// allHold reports whether each term of terms, the terms of an AND, is TRUE
// for the row row. It evaluates them in their order, as AND does: it stops
// at the first FALSE, and evaluates the terms after an UNKNOWN.
func allHold(terms []*bind.Expr, row []types.Value, env *bind.Env) (bool, error) {
	unknown := false
	for _, x := range terms {
		v, err := x.Eval(row, env)
		switch {
		case err != nil:
			return false, err
		case v.IsNull():
			unknown = true
		case !v.AsBool():
			return false, nil
		}
	}
	return !unknown, nil
}

// timeBounds returns the range of the time index values that the conditions
// tc, or nil for none, give for the row left, in the environment env, as
// scanTime says. ok is false when no row can be in the range.
func timeBounds(tc *plan.Column, left []types.Value, env *bind.Env) (ts access.TimeScan, ok bool) {
	ts = access.FullTimeScan
	if tc == nil {
		return ts, true
	}
	// micros returns the microseconds of the value of x. valid is false when
	// the evaluation fails or gives no TIMESTAMP: the condition then
	// narrows nothing.
	micros := func(x *bind.Expr) (m int64, valid, null bool) {
		v, err := x.Eval(left, env)
		switch {
		case err != nil || (!v.IsNull() && v.Kind() != types.Timestamp):
			return 0, false, false
		case v.IsNull():
			return 0, true, true
		}
		return v.AsTimestamp().Micros(), true, false
	}
	for _, xs := range tc.Equal {
		lo, hi, some, valid := int64(math.MaxInt64), int64(math.MinInt64), false, true
		for _, x := range xs {
			m, ok, null := micros(x)
			if !ok {
				valid = false
				break
			}
			if !null {
				lo, hi, some = min(lo, m), max(hi, m), true
			}
		}
		switch {
		case !valid:
			continue
		case !some:
			return ts, false
		}
		ts.Lo, ts.Hi = max(ts.Lo, lo), min(ts.Hi, hi)
	}
	for _, b := range tc.Lower {
		m, valid, null := micros(b.Value)
		switch {
		case !valid:
			continue
		case null, !b.Inclusive && m == math.MaxInt64:
			return ts, false
		case !b.Inclusive:
			m++
		}
		ts.Lo = max(ts.Lo, m)
	}
	for _, b := range tc.Upper {
		m, valid, null := micros(b.Value)
		switch {
		case !valid:
			continue
		case null, !b.Inclusive && m == math.MinInt64:
			return ts, false
		case !b.Inclusive:
			m--
		}
		ts.Hi = min(ts.Hi, m)
	}
	return ts, true
}

func (r *run) scanBitmap(s *plan.Scan, c *cursor, env *bind.Env, left []types.Value, getAcct func() *account.Statement, fn func(row access.Row, size int) (bool, error)) error {
	tx, err := r.reader(c)
	if err != nil {
		return err
	}
	bp := s.Bitmap
	if bp.Where == nil {
		// Priority 3 ORDER BY-only bitmap scan walks 0x00 in order without a
		// per-page byte cutoff.
		oc := bp.OrderBy[0]
		opts := access.BitmapPageOptions{
			OrderIndexID: oc.Key.ID,
			Desc:         oc.Desc,
			NullsFirst:   oc.NullsFirst,
			PKDesc:       bp.OrderPKDesc,
			ScanLimit:    access.PageScanNoLimit,
			OrderSource:  oc.Source,
			RowSource:    oc.Source,
			Columns:      s.Columns,
		}
		_, err = access.ScanBitmapPage(tx, r.acct, s.Table.Table, opts, func(row access.Row, size int) (access.PageAction, error) {
			more, err := fn(row, size)
			if err != nil || !more {
				return access.PageStop, err
			}
			if err := r.acct.Pass(0); err != nil {
				return access.PageStop, err
			}
			return access.PageContinue, nil
		})
		return err
	}
	whereExpr, err := r.evalBitmapExpr(bp.Where, left, env, getAcct)
	if err != nil {
		return err
	}
	orderCols := make([]access.BitmapOrderCol, len(bp.OrderBy))
	for i, oc := range bp.OrderBy {
		orderCols[i] = access.BitmapOrderCol{
			IndexID:    oc.Key.ID,
			Desc:       oc.Desc,
			NullsFirst: oc.NullsFirst,
			Source:     oc.Source,
		}
	}
	opts := access.BitmapScanOptions{
		Where:     whereExpr,
		OrderBy:   orderCols,
		RowSource: bp.Reads[0],
		Columns:   s.Columns,
	}
	return access.ScanBitmap(tx, r.acct, s.Table.Table, opts, func(row access.Row, size int) (bool, error) {
		more, err := fn(row, size)
		if err != nil || !more {
			return false, err
		}
		return true, r.acct.Pass(0)
	})
}

// scanRows runs the Scan n: it passes the rows of its ranges, each with the
// size of its key and of its value as the table stores them.
func (r *run) scanRows(n *plan.Scan, env *bind.Env, left []types.Value, out emit) error {
	return r.scan(n, env, left, func(row access.Row, size int) (bool, error) { return out(row.Values, size) })
}

// scanWhere reads the rows of the ranges of s, the scan of a statement that
// reads one table, and calls fn with each row for which where holds, and
// its size. fn returns false to stop the scan.
func (r *run) scanWhere(s *plan.Scan, where *bind.Expr, env *bind.Env, fn func(row access.Row, size int) (bool, error)) error {
	return r.scan(s, env, nil, func(row access.Row, size int) (bool, error) {
		ok, err := holds(where, row.Values, env)
		if err != nil || !ok {
			return err == nil, err
		}
		return fn(row, size)
	})
}
