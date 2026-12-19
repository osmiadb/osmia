package exec

import (
	"slices"

	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func init() { register((*run).materialize) }

// A scan of a table that is not SHARED reads the sealed rows of the
// columnar projection of the table, when the transaction has one
// (access/colscan.go). A scan through the candidates of a bitmap without an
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
	batch     func(b *access.ColBatch) (bool, error)
	zones     []access.ZoneBound
}

// colScan returns how the scan s reads the columnar projection of its
// table, or nil when it reads the KV Store alone: the table is SHARED, the
// transaction has no projection, every is false because the ranges of the
// scan are narrower than every row of a tenant, the caller needs the order
// of the keys, or a node above holds its rows by the size of the row in the
// table.
func (r *run) colScan(s *plan.Scan, hook *colHook, every bool, env *bind.Env) *access.ColumnarScan {
	col, ok := r.tx.Columnar()
	if !ok || s.Table.Def.Shared || s.SizedColumns || !every || !s.Unordered && (hook == nil || !hook.unordered) || !r.projected(col, s) {
		return nil
	}
	opts := colOpts(col, s, env)
	if hook != nil {
		opts.Batch, opts.Zones = hook.batch, hook.zones
	}
	return opts
}

// colOpts returns the columns that the scan s reads from the projection of
// col in a run in env.
func colOpts(col txn.Columnar, s *plan.Scan, env *bind.Env) *access.ColumnarScan {
	opts := &access.ColumnarScan{Columnar: col, Columns: s.ColumnsIn(env), Late: s.LateIn(env), Whole: s.Columns == nil}
	if needed, ok := s.Needed(env); ok {
		opts.Columns = needed
		opts.Late = slices.DeleteFunc(opts.Late, func(pos int) bool { return !slices.Contains(needed, pos) })
	}
	return opts
}

// columnarScan reports whether the scan s, through the candidates of a
// bitmap or of every row of a tenant, can read the projection of its table:
// the table is not SHARED and has a file, and no node above holds its rows
// by the size of the row in the table.
func (r *run) columnarScan(s *plan.Scan) bool {
	col, ok := r.tx.Columnar()
	return ok && (s.Bitmap != nil || len(s.Range.Columns) == 0) && !s.Table.Def.Shared && !s.SizedColumns && r.projected(col, s)
}

// projected reports whether the projection of col holds a file of the
// table of s. A failure of the read reads the KV Store alone, whose read
// gives the failure again.
func (r *run) projected(col txn.Columnar, s *plan.Scan) bool {
	ok, err := col.Projected(s.Table.Def.ID)
	return ok && err == nil
}

// colBitmap returns how a scan through the candidates of a bitmap of s
// reads the columnar projection of its table, or nil when it reads the KV
// Store alone: when the table has no projection, and the caller needs the
// order of the Row IDs, which an unordered scan of many candidates of the
// KV Store does not keep, and when a node above holds its rows by the size
// of the row in the table.
func (r *run) colBitmap(s *plan.Scan, unordered bool, env *bind.Env) *access.ColumnarScan {
	col, ok := r.tx.Columnar()
	if !ok || s.Table.Def.Shared || s.SizedColumns || !unordered && !r.projected(col, s) {
		return nil
	}
	return colOpts(col, s, env)
}

// batchCols gives the batch terms of a condition the values of a batch of
// a scan whose row is the row of the table.
type batchCols struct{ b *access.ColBatch }

func (c batchCols) Vec(slot int) (*colpart.Vec, bool) { return c.b.Vec(slot) }

// batchFilter returns the batch terms of the condition cond of the rows of
// the scan s, or nil when cond has none, and the bounds of the ZoneMaps
// that they and the first term of arithmetic after them give.
func (r *run) batchFilter(s *plan.Scan, cond *bind.Expr, env *bind.Env) (*bind.BatchFilter, []access.ZoneBound, error) {
	def := s.Table.Def
	fold := r.tenantFold(s, env)
	f := bind.CompileBatchFilter(cond, env, func(slot int) bool {
		return slot < len(def.Columns) && access.Projected(def.Columns[slot].Type)
	}, func(x *bind.Expr) (types.Value, bool) {
		row := fold.row()
		if row == nil || !s.Folded(x) {
			return types.Value{}, false
		}
		v, err := x.Eval(row, env)
		return v, err == nil
	})
	if fold.err != nil {
		return nil, nil, fold.err
	}
	var zones []access.ZoneBound
	n := 0
	if f != nil {
		n = f.Terms()
		for _, b := range f.Bounds() {
			t := def.Columns[b.Slot].Type
			z := access.ZoneBound{Pos: b.Slot, NoNulls: f.Rest}
			var ok bool
			if b.Lo != nil {
				if z.Lo, ok = access.ZoneValue(t, *b.Lo); !ok {
					continue
				}
				z.LoIncl = b.LoIncl
			}
			if b.Hi != nil {
				if z.Hi, ok = access.ZoneValue(t, *b.Hi); !ok {
					continue
				}
				z.HiIncl = b.HiIncl
			}
			zones = append(zones, z)
		}
	}
	z, ok, err := r.arithZone(s, cond, n, fold, env)
	if err != nil {
		return nil, nil, err
	}
	if ok {
		zones = append(zones, z)
	}
	return f, zones, nil
}

// arithZone returns the bound of the ZoneMaps that the term n of the
// top-level AND of cond gives, the first term after the batch terms, when it
// is a comparison of arithmetic of a column of the files: the intervals of
// the values of the column for which it is TRUE or fails. ok is false when it gives none: when the value of an
// operand is NULL, for which the term is NULL and not FALSE outside the
// intervals, or when it reads the row of the tenant and is not the first
// term.
func (r *run) arithZone(s *plan.Scan, cond *bind.Expr, n int, fold *tenantFoldRow, env *bind.Env) (access.ZoneBound, bool, error) {
	terms := bind.MatchExprForm(cond.Form(), bind.ExprFormCases[[]*bind.Expr]{
		And:          func(f bind.AndForm) []*bind.Expr { return f.Terms },
		Other:        func(bind.OtherForm) []*bind.Expr { return []*bind.Expr{cond} },
		Compare:      func(bind.CompareForm) []*bind.Expr { return []*bind.Expr{cond} },
		Or:           func(bind.OrForm) []*bind.Expr { return []*bind.Expr{cond} },
		Not:          func(bind.NotForm) []*bind.Expr { return []*bind.Expr{cond} },
		Between:      func(bind.BetweenForm) []*bind.Expr { return []*bind.Expr{cond} },
		In:           func(bind.InForm) []*bind.Expr { return []*bind.Expr{cond} },
		IsNull:       func(bind.IsNullForm) []*bind.Expr { return []*bind.Expr{cond} },
		Negated:      func(bind.NegatedForm) []*bind.Expr { return []*bind.Expr{cond} },
		Has:          func(bind.HasForm) []*bind.Expr { return []*bind.Expr{cond} },
		Optional:     func(bind.OptionalForm) []*bind.Expr { return []*bind.Expr{cond} },
		TupleIn:      func(bind.TupleInForm) []*bind.Expr { return []*bind.Expr{cond} },
		InQuery:      func(bind.InQueryForm) []*bind.Expr { return []*bind.Expr{cond} },
		TupleInQuery: func(bind.TupleInQueryForm) []*bind.Expr { return []*bind.Expr{cond} },
		Exists:       func(bind.ExistsForm) []*bind.Expr { return []*bind.Expr{cond} },
		Subquery:     func(bind.SubqueryForm) []*bind.Expr { return []*bind.Expr{cond} },
		Const:        func(bind.ConstLeaf) []*bind.Expr { return []*bind.Expr{cond} },
		Param:        func(bind.ParamLeaf) []*bind.Expr { return []*bind.Expr{cond} },
	})
	if n >= len(terms) || n >= len(s.TermBounds) || s.TermBounds[n] == nil {
		return access.ZoneBound{}, false, nil
	}
	ab := s.TermBounds[n]
	def := s.Table.Def
	pos := ab.Slot
	if pos >= len(def.Columns) || !access.Projected(def.Columns[pos].Type) {
		return access.ZoneBound{}, false, nil
	}
	row := make([]types.Value, len(def.Columns))
	for i := range row {
		row[i] = types.Null()
	}
	if !plainOperands(ab) {
		if n > 0 {
			return access.ZoneBound{}, false, nil
		}
		if row = fold.row(); fold.err != nil || row == nil {
			return access.ZoneBound{}, false, fold.err
		}
	}
	if other, err := ab.Other.Eval(row, env); err != nil || other.IsNull() {
		return access.ZoneBound{}, false, nil
	}
	ivs, ok := ab.Solve(row, env)
	if !ok || len(ivs) == 0 {
		return access.ZoneBound{}, false, nil
	}
	t := def.Columns[pos].Type
	var bounds []access.ZoneBound
	for _, iv := range ivs {
		lo, ok1 := access.ZoneValue(t, iv.Lo)
		hi, ok2 := access.ZoneValue(t, iv.Hi)
		if !ok1 || !ok2 {
			return access.ZoneBound{}, false, nil
		}
		bounds = append(bounds, access.ZoneBound{Pos: pos, Lo: lo, Hi: hi, LoIncl: true, HiIncl: true})
	}
	z := bounds[0]
	z.NoNulls, z.Also = n+1 < len(terms), bounds[1:]
	return z, true, nil
}

// plainOperands reports whether the operands of ab other than its column
// read no row.
func plainOperands(ab *plan.ArithBound) bool {
	var reads func(x *bind.Expr) bool
	reads = func(x *bind.Expr) bool {
		if slot, ok := x.LocalSlot(); ok && slot == ab.Slot {
			return false
		}
		if x.Deps.None() && !x.Volatile && !x.Queries {
			return false
		}
		ops := x.Operands()
		if len(ops) == 0 {
			return true
		}
		return slices.ContainsFunc(ops, reads)
	}
	return !reads(ab.Sum) && !reads(ab.Other)
}

// tenantFoldRow is the row on which a scan of one tenant evaluates the
// values that read the table through its tenant column alone: the tenant ID
// in the tenant column, and NULL in each other column. It holds no row
// when the scan reads no row of the tenant: the terms that the scan
// settles for the tenant (plan.Scan.Fold) do not keep it, or it has no row
// in the state of the transaction. So the scan reads nothing that the
// evaluation of WHERE on the rows does not.
type tenantFoldRow struct {
	r    *run
	s    *plan.Scan
	env  *bind.Env
	done bool
	vals []types.Value
	err  error
}

// tenantFold returns the tenantFoldRow of the scan s in env.
func (r *run) tenantFold(s *plan.Scan, env *bind.Env) *tenantFoldRow {
	return &tenantFoldRow{r: r, s: s, env: env}
}

// row returns the row, or nil.
func (f *tenantFoldRow) row() []types.Value {
	if f.done {
		return f.vals
	}
	f.done = true
	s, def := f.s, f.s.Table.Def
	if !def.HasTenant() || s.Table.EveryTenant() {
		return nil
	}
	if _, skip, err := f.r.foldRow(s, nil, f.env); err != nil || skip {
		f.err = err
		return nil
	}
	has, err := access.HasRows(f.r.tx, f.r.table(s.Table.TableRef))
	if err != nil || !has {
		f.err = err
		return nil
	}
	pos, _ := def.ColumnIndex(def.TenantColumn)
	fold := &plan.TenantFold{Width: len(def.Columns), TenantPos: pos}
	cache := NewTenantConstCache(fold, def.Columns[pos].Type.ValueType().Kind(), nil, f.env, f.r.acct)
	if _, err := cache.Settle(f.r.table(s.Table.TableRef).Tenant); err != nil {
		f.err = err
		return nil
	}
	f.vals = cache.Row()
	return f.vals
}

// colFilter runs the Filter n over the scan s whose rows it reads from the
// columnar projection, as filter does: it evaluates the batch terms of its
// condition on the batches of rows of the files, and the condition on each
// other row. done is false when the scan does not read the projection: the
// caller runs the Filter then.
func (r *run) colFilter(n *plan.Filter, s *plan.Scan, env *bind.Env, left []types.Value, out emit) (done bool, err error) {
	if !s.Unordered || s.Bitmap != nil || len(left) > 0 || !r.columnarScan(s) {
		return false, nil
	}
	f, zones, err := r.batchFilter(s, n.Cond, env)
	if err != nil {
		return true, err
	}
	if f == nil && len(zones) == 0 {
		return false, nil
	}
	hook := &colHook{unordered: true, zones: zones}
	var eval colpart.Bitset
	hook.batch = func(b *access.ColBatch) (bool, error) {
		if f != nil {
			f.Apply(batchCols{b}, &b.Sel, &eval)
		} else {
			eval = colpart.Bitset{}
			for _, i := range b.Sel {
				eval.Set(int(i))
			}
		}
		if err := r.acct.Pass(0); err != nil {
			return false, err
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
			r.markLate(s, row)
			if more, err := out(row.Values, size); err != nil || !more {
				return false, err
			}
			if err := r.acct.Pass(size); err != nil {
				return false, err
			}
		}
		return true, nil
	}
	return true, r.scanCols(s, env, left, hook, func(row access.Row, size int) (bool, error) {
		ok, err := holds(n.Cond, row.Values, env)
		if err != nil || !ok {
			return err == nil, err
		}
		r.markLate(s, row)
		return out(row.Values, size)
	})
}

// markLate records that the scan s gave a row without the value of a late
// column, when row is one.
func (r *run) markLate(s *plan.Scan, row access.Row) {
	if row.LacksLate() {
		r.lacksLate[s] = true
	}
}

// materialize runs the Materialize n: it passes each row of its input with
// the values of its late columns, which it reads from the row in the table
// for a row of a .cpart file that does not hold them. A scan marks such a
// row before the row reaches the Materialize, and the rows lose the mark on
// the way, so the Materialize reads each row with NULL in a late column
// once the scan marked one (access.Materialize). A scan that marked none,
// such as a scan of the KV Store or of the keys of an index, which can
// leave out the primary key, gives each row with its values.
func (r *run) materialize(n *plan.Materialize, env *bind.Env, left []types.Value, out emit) error {
	t := r.table(n.Scan.Table.TableRef)
	return r.rows(n.Input, env, left, func(row []types.Value, size int) (bool, error) {
		if r.lacksLate[n.Scan] {
			if err := access.Materialize(r.tx, t, row, n.Late); err != nil {
				return false, err
			}
		}
		return out(row, size)
	})
}
