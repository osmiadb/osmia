package exec

import (
	"slices"

	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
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

// colHook is what the caller of scanCols does with the rows of a columnar
// scan: unordered is true when it does not need the order of the keys, and
// batch, when it is not nil, takes the batches of rows of the files, in
// place of the function of the rows. zones skip Row Groups.
type colHook struct {
	unordered bool
	batch     func(b *access.ColBatch) (bool, error)
	zones     []access.ZoneBound
}

// columnar returns the columnar projection of the transaction of r, or nil
// when it has none.
func (r *run) columnar() access.Columnar {
	c, _ := r.tx.(access.Columnar)
	return c
}

// colScan returns how the scan s reads the columnar projection of its
// table, or nil when it reads the KV Store alone: the table is SHARED, the
// transaction has no projection, every is false because the ranges of the
// scan are narrower than every row of a tenant, or the caller needs the
// order of the keys.
func (r *run) colScan(s *plan.Scan, hook *colHook, every bool) *access.ColumnarScan {
	col := r.columnar()
	if col == nil || s.Table.Def.Shared || !every || !s.Unordered && (hook == nil || !hook.unordered) || !r.projected(col, s) {
		return nil
	}
	opts := &access.ColumnarScan{Columnar: col, Columns: s.Columns, Late: lateOf(s)}
	if hook != nil {
		opts.Batch, opts.Zones = hook.batch, hook.zones
	}
	return opts
}

// projected reports whether the projection of col holds a file of the
// table of s. A failure of the read reads the KV Store alone, whose read
// gives the failure again.
func (r *run) projected(col access.Columnar, s *plan.Scan) bool {
	ok, err := col.Projected(uint64(s.Table.Def.ID))
	return ok && err == nil
}

// colBitmap returns how a scan through the candidates of a bitmap of s
// reads the columnar projection of its table, or nil when it reads the KV
// Store alone: when the table has no projection, and the caller needs the
// order of the Row IDs, which an unordered scan of many candidates of the
// KV Store does not keep.
func (r *run) colBitmap(s *plan.Scan, unordered bool) *access.ColumnarScan {
	col := r.columnar()
	if col == nil || s.Table.Def.Shared || !unordered && !r.projected(col, s) {
		return nil
	}
	return &access.ColumnarScan{Columnar: col, Columns: s.Columns, Late: lateOf(s)}
}

// lateOf returns the late columns of the rows of the scan s: the columns of
// a Materialize above it, and, when s gives whole rows to a node that holds
// them, each column that the statement does not read, which nothing above
// the scan reads.
func lateOf(s *plan.Scan) []int {
	read := s.Table.Reads.Positions()
	if len(s.Late) == 0 || s.Columns != nil || read == nil {
		return s.Late
	}
	late := slices.Clone(s.Late)
	for pos := range s.Table.Def.Columns {
		if !slices.Contains(read, pos) {
			late = append(late, pos)
		}
	}
	return late
}

// batchCols gives the batch terms of a condition the values of a batch of
// a scan whose row is the row of the table.
type batchCols struct{ b *access.ColBatch }

func (c batchCols) Vec(slot int) (*colpart.Vec, bool) { return c.b.Vec(slot) }

// batchFilter returns the batch terms of the condition cond of the rows of
// the scan s, and the bounds of the ZoneMaps that they give, or nil when
// cond has no batch term.
func batchFilter(s *plan.Scan, cond *bind.Expr, env *bind.Env) (*bind.BatchFilter, []access.ZoneBound) {
	def := s.Table.Def
	f := bind.CompileBatchFilter(cond, env, func(slot int) bool {
		return slot < len(def.Columns) && access.Projected(def.Columns[slot].Type)
	})
	if f == nil {
		return nil, nil
	}
	var zones []access.ZoneBound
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
	return f, zones
}

// colFilter runs the Filter n over the scan s whose rows it reads from the
// columnar projection, as filter does: it evaluates the batch terms of its
// condition on the batches of rows of the files, and the condition on each
// other row. done is false when the scan does not read the projection: the
// caller runs the Filter then.
func (r *run) colFilter(n *plan.Filter, s *plan.Scan, env *bind.Env, left []types.Value, out emit) (done bool, err error) {
	if !s.Unordered || s.Bitmap != nil || len(left) > 0 || r.columnar() == nil || s.Table.Def.Shared {
		return false, nil
	}
	f, zones := batchFilter(s, n.Cond, env)
	if f == nil {
		return false, nil
	}
	hook := &colHook{unordered: true, zones: zones}
	var eval colpart.Bitset
	hook.batch = func(b *access.ColBatch) (bool, error) {
		f.Apply(batchCols{b}, &b.Sel, &eval)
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
		return out(row.Values, size)
	})
}

// materialize runs the Materialize n: it passes each row of its input with
// the values of its late columns, which it reads from the row in the table
// for a row of a .cpart file that does not hold them.
func (r *run) materialize(n *plan.Materialize, env *bind.Env, left []types.Value, out emit) error {
	t := r.table(n.Scan.Table.TableRef)
	return r.rows(n.Input, env, left, func(row []types.Value, size int) (bool, error) {
		if err := access.Materialize(r.tx, t, row, n.Late); err != nil {
			return false, err
		}
		return out(row, size)
	})
}
