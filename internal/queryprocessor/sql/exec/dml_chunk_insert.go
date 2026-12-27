package exec

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

type insertChunkSource struct {
	scan        *plan.Scan
	srcWhere    []bind.EvalExpr
	unnest      *plan.Unnest
	unnestWhere []bind.EvalExpr
	items       []bind.EvalExpr
}

func extractInsertChunkSource(srcNode plan.Node) (insertChunkSource, error) {
	proj, ok := srcNode.(*plan.Project)
	if !ok {
		return insertChunkSource{}, dberr.Internal(fmt.Errorf("execute INSERT ... SELECT chunk: unexpected query root %T", srcNode))
	}
	cs := insertChunkSource{items: proj.Items}
	switch in := proj.Input.(type) {
	case *plan.Scan:
		cs.scan = in
	case *plan.Filter:
		sc, ok := in.Input.(*plan.Scan)
		if !ok {
			return insertChunkSource{}, dberr.Internal(fmt.Errorf("execute INSERT ... SELECT chunk: unexpected filter input %T", in.Input))
		}
		cs.scan = sc
		if cond, has := in.Cond.Get(); has {
			cs.srcWhere = []bind.EvalExpr{cond}
		}
	case *plan.Join:
		if len(in.Items) != 2 {
			return insertChunkSource{}, dberr.Internal(fmt.Errorf("execute INSERT ... SELECT chunk: expected 2 FROM items in join, got %d", len(in.Items)))
		}
		sc, ok := in.Items[0].Input.(*plan.Scan)
		if !ok {
			return insertChunkSource{}, dberr.Internal(fmt.Errorf("execute INSERT ... SELECT chunk: first FROM item is %T, want *plan.Scan", in.Items[0].Input))
		}
		un, ok := in.Items[1].Input.(*plan.Unnest)
		if !ok {
			return insertChunkSource{}, dberr.Internal(fmt.Errorf("execute INSERT ... SELECT chunk: second FROM item is %T, want *plan.Unnest", in.Items[1].Input))
		}
		cs.scan = sc
		cs.srcWhere = in.Items[0].Where
		cs.unnest = un
		cs.unnestWhere = in.Items[1].Where
	default:
		return insertChunkSource{}, dberr.Internal(fmt.Errorf("execute INSERT ... SELECT chunk: unexpected source input %T", proj.Input))
	}
	return cs, nil
}

func allTermsHold(terms []bind.EvalExpr, row []types.Value, env *bind.Env) (bool, error) {
	for _, term := range terms {
		ok, err := holds(opt.Some(term), row, env)
		if err != nil || !ok {
			return false, err
		}
	}
	return true, nil
}

func evalProjectItems(items []bind.EvalExpr, row []types.Value, env *bind.Env) ([]types.Value, error) {
	vals := make([]types.Value, len(items))
	for j, x := range items {
		v, err := x.Eval(row, env)
		if err != nil {
			return nil, err
		}
		vals[j] = v
	}
	return vals, nil
}

func (d *tableDML) insertSelectChunk(
	r *run,
	src source.ScanSource,
	lookupRange func(lower, upper []byte, fn func(key, value []byte) error) error,
	p *plan.Insert,
	env *bind.Env,
	opts DMLChunkOptions,
) (DMLChunkResult, error) {
	dst := d.tables.table(p.Table.TableRef)
	if len(dst.Def.OnDeleteEmits) > 0 {
		return DMLChunkResult{}, dberr.New(reasons.Unimplemented, "this server does not run DML jobs on tables with ON DELETE EMIT INTO hooks")
	}
	d.uses.UseTable(dst.Def.ID, p.Table.Schema, p.Table.Object, p.Table.NameIdent)
	fill, err := fillTenant(d.tenant, &p.Table.Def.ColumnSchema, p.Table.NameIdent, p.FillsTenant)
	if err != nil {
		return DMLChunkResult{}, err
	}
	cs, err := extractInsertChunkSource(p.Source)
	if err != nil {
		return DMLChunkResult{}, err
	}
	srcTable := d.tables.table(cs.scan.Table.TableRef)
	need := readNeed(cs.scan, env)
	writeFactor := int64(1 + len(dst.Def.Indexes) + len(dst.Def.Uniques))
	of := rowsOf(p)

	var (
		checks       rowwrite.Checks
		pending      pendingRaises
		inserted     uint64
		rowIdx       int
		u            upserted
		upsertUsed   []int
		upsertNeed   = codec.None()
		mixed        *mixedUpsert
		preScope     *account.Statement
		mixedStarted bool
	)
	if p.OnConflict != nil {
		if isMixedUpsert(p, env) {
			mixed = newMixedUpsert(d, p, fill, dst, env)
			preScope = d.acct.Scope()
			defer preScope.Release()
			mixedStarted = true
		} else {
			u = upserted{acct: d.acct, returned: nil}
			if p.OnConflict.Update != nil {
				u.keys = map[string]bool{}
				upsertUsed = usedAssignments(p.OnConflict.Update.Optional, env)
				upsertNeed = upsertOldNeed(p, upsertUsed, dst, env)
			}
		}
	}

	applyOut := func(outVals []types.Value) (int64, int64, error) {
		if mixedStarted {
			base, ferr := d.fillDefaults(p, fill, outVals, env)
			if ferr != nil {
				return 0, 0, ferr
			}
			held := account.RowMemorySize(0, base)
			if herr := preScope.Hold(held); herr != nil {
				return 0, 0, herr
			}
			mixed.preRows = append(mixed.preRows, slices.Clone(base))
			rowIdx++
			return int64(held), int64(held), nil
		}
		var rowRaises pendingRaises
		next, ierr := d.insertRow(p, fill, outVals, env, &rowRaises)
		if ierr != nil {
			return 0, 0, ierr
		}
		held := account.RowMemorySize(next.Size(), next.Values)
		if herr := d.acct.Hold(held); herr != nil {
			return 0, 0, herr
		}
		if p.OnConflict != nil {
			if uerr := d.upsertRow(p, &dst, &u, next, rowIdx, of, upsertUsed, upsertNeed, env, rowRaises, &pending, &pending); uerr != nil {
				return 0, 0, uerr
			}
		} else {
			if aerr := checks.Apply(d.tx, d.acct, &dst, of, rowwrite.Change{New: &next, N: rowIdx}); aerr != nil {
				return 0, 0, aerr
			}
			pending.merge(rowRaises)
			d.paths.forget()
			inserted++
		}
		rowIdx++
		return int64(next.Size()), int64(held), nil
	}

	lastPK, reachedEnd, err := d.scanChunkRows(src, lookupRange, srcTable, need, opt.None[bind.EvalExpr](), env, opts, writeFactor, func(old codec.KVRow, _ int) (int64, int64, error) {
		ok, werr := allTermsHold(cs.srcWhere, old.Values(), env)
		if werr != nil || !ok {
			return 0, 0, werr
		}
		if cs.unnest == nil {
			outVals, eerr := evalProjectItems(cs.items, old.Values(), env)
			if eerr != nil {
				return 0, 0, eerr
			}
			return applyOut(outVals)
		}
		var estTotal, heldTotal int64
		uerr := r.unnest(cs.unnest, env, old.Values(), func(uRow []types.Value, _ int) (bool, error) {
			joined := slices.Concat(old.Values(), uRow)
			uok, fwerr := allTermsHold(cs.unnestWhere, joined, env)
			if fwerr != nil || !uok {
				return fwerr == nil, fwerr
			}
			outVals, eerr := evalProjectItems(cs.items, joined, env)
			if eerr != nil {
				return false, eerr
			}
			est, held, aerr := applyOut(outVals)
			if aerr != nil {
				return false, aerr
			}
			estTotal += est
			heldTotal += held
			return true, nil
		})
		return estTotal, heldTotal, uerr
	})
	if err != nil {
		return DMLChunkResult{}, err
	}

	if mixedStarted {
		if len(mixed.preRows) == 0 {
			return DMLChunkResult{ProcessedRows: 0, LastPK: lastPK, ReachedEnd: reachedEnd}, nil
		}
		res, merr := mixed.executePreRows(preScope)
		if merr != nil {
			return DMLChunkResult{}, merr
		}
		changed, _ := res.ChangedCount.Get()
		return DMLChunkResult{ProcessedRows: changed, LastPK: lastPK, ReachedEnd: reachedEnd}, nil
	}
	if p.OnConflict != nil {
		if err := u.checks.Finish(d.tx, d.acct); err != nil {
			return DMLChunkResult{}, err
		}
		if err := pending.apply(d.tx); err != nil {
			return DMLChunkResult{}, err
		}
		if u.wrote {
			rowwrite.Wrote(d.tx, dst)
		}
		return DMLChunkResult{ProcessedRows: u.changed, LastPK: lastPK, ReachedEnd: reachedEnd}, nil
	}
	if err := checks.Finish(d.tx, d.acct); err != nil {
		return DMLChunkResult{}, err
	}
	if err := pending.apply(d.tx); err != nil {
		return DMLChunkResult{}, err
	}
	if inserted > 0 {
		rowwrite.Wrote(d.tx, dst)
	}
	return DMLChunkResult{ProcessedRows: inserted, LastPK: lastPK, ReachedEnd: reachedEnd}, nil
}
