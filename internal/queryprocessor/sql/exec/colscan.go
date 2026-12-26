package exec

import (
	"slices"

	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/colscan"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A scan of a table that is not SHARED reads the sealed rows of the
// columnar projection of the table, when the transaction has one
// (access/colscan). A scan through the candidates of a bitmap without an
// order reads them in the order of their Row IDs, as it does from the KV
// Store, so any scan does so. A scan of every row of a tenant reads them in
// the order of their Row IDs, not of their keys: only a scan that the plan
// marks Unordered does so, and the scan of the input of a Group whose
// result does not depend on the order of its rows (colgroup.go).
//
// A Filter over such a scan evaluates the batch terms of its condition on
// the values of each batch of rows of a file, and the whole condition only
// on the rows that need it (bind/colbatch.go). The batch terms also skip
// the Row Groups whose ZoneMaps hold no value that a term keeps.

// The scan reads the columns that the nodes above it read in the run
// (plan.Scan.Needed): a column that only an OPTIONAL item that the run omits
// reads, and a column that nothing reads, holds NULL. A scan whose rows a
// Sort holds counts the size of the whole row, which the files store, so
// the values that it leaves out count as they do in the KV Store.
//
// The batch terms of the first term of WHERE can compare a column with a
// value that reads the table through its tenant column alone, in a scan
// of one tenant: the run evaluates it on the row of the tenant, once, and
// only when the tenant has a row, as the evaluation of WHERE on that row
// does. The first term of WHERE after the batch terms that is a comparison
// of arithmetic of a column (plan.ArithBound) skips the Row Groups whose
// ZoneMaps hold no value of the intervals of the column that it keeps or
// fails on: the rows of such a Row Group are FALSE for it, and no earlier
// term fails.

// colHook is what the caller of scanCols does with the rows of a columnar
// scan: unordered is true when it does not need the order of the keys, and
// batch, when it is not nil, takes the batches of rows of the files, in
// place of the function of the rows. zones skip Row Groups.
type colHook struct {
	unordered bool
	batch     func(b *colscan.ColBatch) (bool, error)
	zones     []colscan.ZoneBound
}

// columnar returns the columnar projection of r.tx for s when s is eligible
// to read it, or nil when s reads the KV Store alone: the table is SHARED,
// the transaction has no projection, !allowSized and a node above holds its
// rows by the size of the row in the table, or needProjected and the table
// has no projection file. It propagates failures from Txn.Columnar and
// Columnar.Projected.
func (sc *tableScanner) columnar(s *plan.Scan, allowSized, needProjected bool) (source.ColumnarSource, error) {
	if sc.kvOnly {
		return nil, nil
	}
	col, ok, err := sc.tx.Columnar()
	if err != nil || !ok || s.Table.Def.Shared || !allowSized && s.SizedColumns {
		return nil, err
	}
	if !needProjected {
		return col, nil
	}
	ok, err = col.Projected(s.Table.Def.ID)
	if err != nil || !ok {
		return nil, err
	}
	return col, nil
}

// scanColumnar runs the columnar scan for s when eligible, and reports
// whether it handled the scan or failed while checking eligibility.
func (sc *tableScanner) scanColumnar(s *plan.Scan, rng access.Range, hook *colHook, env *bind.Env, fn func(row codec.Row, size int) (bool, error)) (bool, error) {
	if len(rng.Columns) > 0 || !s.Unordered && (hook == nil || !hook.unordered) {
		return false, nil
	}
	col, err := sc.columnar(s, false, true)
	if err != nil || col == nil {
		return err != nil, err
	}
	t := sc.tables.table(s.Table.TableRef)
	req, err := rng.SpanRequest(t, sc.acct)
	if err != nil {
		return true, err
	}
	return true, colscan.ScanColumnar(sc.tx.scanSource(), sc.acct, t, req, s, colOpts(col, s, hook, env), func(row codec.Row, size int) (bool, error) {
		more, err := fn(row, size)
		if err != nil || !more {
			return false, err
		}
		return true, sc.acct.Pass(size)
	})
}

// colOpts returns the columns that the scan s reads from the projection of
// col in a run in env, or nil when col is nil.
func colOpts(col source.ColumnarSource, s *plan.Scan, hook *colHook, env *bind.Env) *colscan.Options {
	if col == nil {
		return nil
	}
	opts := &colscan.Options{Columnar: col, Columns: s.ColumnsIn(env), Late: s.LateIn(env), Whole: s.Columns == nil}
	if needed, ok := s.Needed(env); ok {
		opts.Columns = needed
		opts.Late = slices.DeleteFunc(opts.Late, func(pos int) bool { return !slices.Contains(needed, pos) })
	}
	if hook != nil {
		opts.Batch, opts.Zones = hook.batch, hook.zones
	}
	return opts
}

// batchCols gives the batch terms of a condition the values of a batch of
// a scan whose row is the row of the table.
type batchCols struct{ b *colscan.ColBatch }

func (c batchCols) Vec(slot int) (*colpart.Vec, bool) { return c.b.Vec(slot) }

// batchFilter returns the batch terms of the condition cond of the rows of
// the scan s, or nil when cond has none, and the bounds of the ZoneMaps
// that they and the first term of arithmetic after them give.
func (sc *tableScanner) batchFilter(s *plan.Scan, cond bind.EvalExpr, env *bind.Env) (*bind.BatchFilter, []colscan.ZoneBound, error) {
	def := s.Table.Def
	fold := sc.tenantFold(s, env)
	var foldErr error
	f := bind.CompileBatchFilter(cond, env, func(slot int) bool {
		return slot < len(def.Columns) && colscan.Projected(def.Columns[slot].Type)
	}, func(x bind.EvalExpr) (types.Value, bool) {
		if foldErr != nil {
			return types.Value{}, false
		}
		row, err := fold.row()
		if err != nil {
			foldErr = err
			return types.Value{}, false
		}
		if row == nil || !s.Folded(x) {
			return types.Value{}, false
		}
		v, err := x.Eval(row, env)
		return v, err == nil
	})
	if foldErr != nil {
		return nil, nil, foldErr
	}
	var zones []colscan.ZoneBound
	n := 0
	if f != nil {
		n = f.Terms()
		for _, b := range f.Bounds() {
			t := def.Columns[b.Slot].Type
			z := colscan.ZoneBound{Pos: b.Slot, NoNulls: f.Rest}
			var ok bool
			if b.Lo != nil {
				if z.Lo, ok = colscan.ZoneValue(t, *b.Lo); !ok {
					continue
				}
				z.LoIncl = b.LoIncl
			}
			if b.Hi != nil {
				if z.Hi, ok = colscan.ZoneValue(t, *b.Hi); !ok {
					continue
				}
				z.HiIncl = b.HiIncl
			}
			zones = append(zones, z)
		}
	}
	z, ok, err := sc.arithZone(s, n, fold, env)
	if err != nil {
		return nil, nil, err
	}
	if ok {
		zones = append(zones, z)
	}
	return f, zones, nil
}

// arithZone returns the bound of the ZoneMaps that the term n of the
// top-level AND of the scan's WHERE gives, the first term after the batch
// terms, when it is a comparison of arithmetic of a column of the files: the
// intervals of the values of the column for which it is TRUE or fails. ok is
// false when it gives none: when the value of an operand is NULL, for which
// the term is NULL and not FALSE outside the intervals, or when it reads the
// row of the tenant and is not the first term.
func (sc *tableScanner) arithZone(s *plan.Scan, n int, fold *tenantFoldRow, env *bind.Env) (colscan.ZoneBound, bool, error) {
	if n >= len(s.TermBounds) || s.TermBounds[n] == nil {
		return colscan.ZoneBound{}, false, nil
	}
	ab := s.TermBounds[n]
	def := s.Table.Def
	pos := ab.Slot
	if pos >= len(def.Columns) || !colscan.Projected(def.Columns[pos].Type) {
		return colscan.ZoneBound{}, false, nil
	}
	row := make([]types.Value, len(def.Columns))
	for i := range row {
		row[i] = types.Null()
	}
	if !ab.PlainOperands {
		if n > 0 {
			return colscan.ZoneBound{}, false, nil
		}
		var err error
		if row, err = fold.row(); err != nil || row == nil {
			return colscan.ZoneBound{}, false, err
		}
	}
	if other, err := ab.Other.Eval(row, env); err != nil || other.IsNull() {
		return colscan.ZoneBound{}, false, nil
	}
	ivs, ok := ab.Solve(row, env)
	if !ok || len(ivs) == 0 {
		return colscan.ZoneBound{}, false, nil
	}
	t := def.Columns[pos].Type
	var bounds []colscan.ZoneBound
	for _, iv := range ivs {
		lo, ok1 := colscan.ZoneValue(t, iv.Lo)
		hi, ok2 := colscan.ZoneValue(t, iv.Hi)
		if !ok1 || !ok2 {
			return colscan.ZoneBound{}, false, nil
		}
		bounds = append(bounds, colscan.ZoneBound{Pos: pos, Lo: lo, Hi: hi, LoIncl: true, HiIncl: true})
	}
	z := bounds[0]
	z.NoNulls, z.Also = ab.HasMoreTerms, bounds[1:]
	return z, true, nil
}

// tenantFoldRow is the row on which a scan of one tenant evaluates the
// values that read the table through its tenant column alone: the tenant ID
// in the tenant column, and NULL in each other column. It holds no row
// when the scan reads no row of the tenant: the terms that the scan
// settles for the tenant (plan.Scan.Fold) do not keep it, or it has no row
// in the state of the transaction. So the scan reads nothing that the
// evaluation of WHERE on the rows does not.
type tenantFoldRow struct {
	scanner *tableScanner
	s       *plan.Scan
	env     *bind.Env
	done    bool
	vals    []types.Value
}

// tenantFold returns the tenantFoldRow of the scan s in env.
func (sc *tableScanner) tenantFold(s *plan.Scan, env *bind.Env) *tenantFoldRow {
	return &tenantFoldRow{scanner: sc, s: s, env: env}
}

// row returns the row, or nil when no row applies. A failed read is returned
// directly and never cached.
func (f *tenantFoldRow) row() ([]types.Value, error) {
	if f.done {
		return f.vals, nil
	}
	s, def := f.s, f.s.Table.Def
	if !def.HasTenant() || s.Table.EveryTenant() {
		f.done = true
		return nil, nil
	}
	if _, skip, err := f.scanner.foldRow(s, nil, f.env); err != nil || skip {
		if err != nil {
			return nil, err
		}
		f.done = true
		return nil, nil
	}
	has, err := colscan.HasRows(f.scanner.tx.scanSource(), f.scanner.tables.table(s.Table.TableRef))
	if err != nil || !has {
		if err != nil {
			return nil, err
		}
		f.done = true
		return nil, nil
	}
	pos, _ := def.ColumnIndex(def.TenantColumn)
	fold := &plan.TenantFold{Width: len(def.Columns), TenantPos: int(pos)}
	cache := NewTenantConstCache(fold, def.Columns[pos].Type.ValueType().Kind(), nil, f.env, f.scanner.acct)
	if _, err := cache.Settle(f.scanner.tables.table(s.Table.TableRef).Tenant); err != nil {
		return nil, err
	}
	f.vals, f.done = cache.Row(), true
	return f.vals, nil
}

// colFilter runs the Filter n over the scan s whose rows it reads from the
// columnar projection, as filter does: it evaluates the batch terms of its
// condition on the batches of rows of the files, and the condition on each
// other row. done is false when the scan does not read the projection: the
// caller runs the Filter then.
func (sc *tableScanner) colFilter(n *plan.Filter, s *plan.Scan, env *bind.Env, left []types.Value, out emit) (done bool, err error) {
	cond, hasCond := n.Cond.Get()
	if !hasCond || !s.Unordered || s.Bitmap != nil || len(left) > 0 || len(s.Range.Columns) > 0 {
		return false, nil
	}
	if col, err := sc.columnar(s, false, true); err != nil || col == nil {
		return err != nil, err
	}
	f, zones, err := sc.batchFilter(s, cond, env)
	if err != nil {
		return true, err
	}
	if f == nil && len(zones) == 0 {
		return false, nil
	}
	hook := &colHook{unordered: true, zones: zones}
	var eval colpart.Bitset
	hook.batch = func(b *colscan.ColBatch) (bool, error) {
		if err := sc.acct.PassRows(len(b.Sel), colBatchBytes(b)); err != nil {
			return false, err
		}
		if f != nil {
			f.Apply(batchCols{b}, &b.Sel, &eval)
		} else {
			eval = colpart.Bitset{}
			for _, i := range b.Sel {
				eval.Set(int(i))
			}
		}
		for _, i := range b.Sel {
			row, size, err := b.Row(int(i))
			if err != nil {
				return false, err
			}
			if eval.Test(int(i)) {
				ok, err := holds(n.Cond, row.Values, env)
				if err != nil {
					return false, err
				}
				if !ok {
					continue
				}
			}
			sc.markLate(s, row)
			if more, err := out(row.Values, size); err != nil || !more {
				return false, err
			}
			if err := sc.acct.Pass(size); err != nil {
				return false, err
			}
		}
		return true, nil
	}
	return true, sc.scanCols(s, env, left, hook, func(row codec.Row, size int) (bool, error) {
		ok, err := holds(opt.Some(cond), row.Values, env)
		if err != nil || !ok {
			return err == nil, err
		}
		sc.markLate(s, row)
		return out(row.Values, size)
	})
}

// colBatchBytes returns the total KV byte size of the selected rows in b.
func colBatchBytes(b *colscan.ColBatch) int {
	var total int
	for _, i := range b.Sel {
		total += int(b.KVBytes[i])
	}
	return total
}

// markLate records that the scan s gave a row without the value of a late
// column, when row is one.
func (sc *tableScanner) markLate(s *plan.Scan, row codec.Row) {
	if row.LacksLate() {
		sc.lacksLate[s] = true
	}
}

// materialize runs the Materialize n: it passes each row of its input with
// the values of its late columns, which it reads from the row in the table
// for a row of a .cpart file that does not hold them. A scan marks such a
// row before the row reaches the Materialize, and the rows lose the mark on
// the way, so the Materialize reads each row with NULL in a late column
// once the scan marked one (colscan.Materialize). A scan that marked none,
// such as a scan of the KV Store or of the keys of an index, which can
// leave out the primary key, gives each row with its values.
func (sc *tableScanner) materialize(n *plan.Materialize, env *bind.Env, left []types.Value, runNode func(plan.Node, *bind.Env, []types.Value, emit) error, out emit) error {
	t := sc.tables.table(n.Scan.Table.TableRef)
	return runNode(n.Input, env, left, func(row []types.Value, size int) (bool, error) {
		if sc.lacksLate[n.Scan] {
			if err := colscan.Materialize(sc.tx.scanSource(), t, row, n.Late); err != nil {
				return false, err
			}
		}
		return out(row, size)
	})
}
