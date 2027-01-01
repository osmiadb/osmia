package exec

import (
	"bytes"
	"errors"
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// DMLChunkOptions bounds one single-partition DML job chunk and supplies the
// resume cursor and frozen NOW() timestamp.
//
//exhaustruct:enforce
type DMLChunkOptions struct {
	AfterPK       opt.Val[[]byte]
	MaxRows       int
	MaxReadBytes  int64
	MaxWriteBytes int64
	FrozenNow     time.Time
}

// DMLChunkResult describes the outcome of executing one single-partition DML
// job chunk inside a transaction.
//
//exhaustruct:enforce
type DMLChunkResult struct {
	ProcessedRows uint64
	LastPK        opt.Val[[]byte]
	ReachedEnd    bool
}

// ExecuteDMLChunk executes at most one primary-key-ordered chunk of p
// (*plan.Update, *plan.Delete, or *plan.Insert for INSERT ... SELECT) strictly
// after opts.AfterPK, applying row/index/link writes inside tx while
// evaluating NOW() as opts.FrozenNow.
func ExecuteDMLChunk(tx Txn, acct *account.Statement, p plan.Plan, params *bind.ParamValues, lead Leader, opts DMLChunkOptions) (res DMLChunkResult, retErr error) {
	if opts.MaxRows <= 0 {
		return DMLChunkResult{}, fmt.Errorf("execute DML chunk: max rows %d must be positive", opts.MaxRows)
	}
	r, env := newRun(Transactional(tx), tx, acct, p, params, lead)
	defer func() {
		if cerr := r.cursors.close(); cerr != nil {
			retErr = errors.Join(retErr, cerr)
		}
	}()
	env.Now = opts.FrozenNow.Truncate(time.Microsecond)
	d := newTableDML(tx, r)
	src := Transactional(tx).scanSource()
	switch st := p.(type) {
	case *plan.Update:
		return d.updateChunk(src, tx.LookupRange, st, env, opts)
	case *plan.Delete:
		return d.deleteChunk(src, tx.LookupRange, st, env, opts)
	case *plan.Insert:
		return d.insertSelectChunk(r, src, tx.LookupRange, st, env, opts)
	default:
		return DMLChunkResult{}, dberr.Internal(fmt.Errorf("execute DML chunk: unsupported plan %T", p))
	}
}

// resolveChunkKeySet returns the primary-key KeySet to scan for one DML job
// chunk. Non-bleed chunks call primaryKeySet fresh on every chunk and verify
// that returned Some(got) matches rowSpace even when got.IsEmpty() is true.
func resolveChunkKeySet(
	t codec.Table,
	tn tenant.Key,
	sc *plan.Scan,
	env *bind.Env,
	afterPK opt.Val[[]byte],
	primaryKeySet func(*plan.Scan, *bind.Env) (opt.Val[scanplan.KeySet], error),
) (scanplan.KeySet, error) {
	kt, err := codec.KeyTenant(t.Def, tn)
	if err != nil {
		return scanplan.KeySet{}, err
	}
	rowSpace, err := tablekey.TableRowSpan(t.Def.ID, kt.Scope())
	if err != nil {
		return scanplan.KeySet{}, err
	}
	var lastRowKey []byte
	if pk, hasPK := afterPK.Get(); hasPK {
		lastRowKey, err = codec.TableRowKeyFromPK(t.Def.ID, kt, pk)
		if err != nil {
			return scanplan.KeySet{}, err
		}
	}
	if t.Def.HasTenant() && testport.Enabled && testport.Defect(testport.DefectDMLChunkCrossTenantBleed) {
		groupSpace := tablekey.TableRowGroupSpan(t.Def.ID)
		startKey := rowSpace.Start
		if lastRowKey != nil {
			startKey = codec.KeyAfter(lastRowKey)
		}
		if bytes.Compare(startKey, groupSpace.End) >= 0 {
			return scanplan.EmptyKeySet(groupSpace), nil
		}
		ks, err := scanplan.KeySetOf(groupSpace, keyspace.Span{Start: startKey, End: groupSpace.End})
		if err != nil {
			return scanplan.KeySet{}, dberr.Internal(err)
		}
		return ks, nil
	}
	ksOpt, err := primaryKeySet(sc, env)
	if err != nil {
		return scanplan.KeySet{}, err
	}
	var ks scanplan.KeySet
	if got, ok := ksOpt.Get(); ok {
		gotSpace := got.Space()
		if !bytes.Equal(gotSpace.Start, rowSpace.Start) || !bytes.Equal(gotSpace.End, rowSpace.End) {
			return scanplan.KeySet{}, dberr.Internal(fmt.Errorf("DML chunk key set space does not match row space of table %d", t.Def.ID))
		}
		ks = got
	} else {
		ks, err = scanplan.KeySetOf(rowSpace, rowSpace)
		if err != nil {
			return scanplan.KeySet{}, dberr.Internal(err)
		}
	}
	if lastRowKey != nil {
		ks = ks.ResumeAfter(codec.KeyAfter(lastRowKey))
	}
	return ks, nil
}

// scanChunkRows calls onMatch with each row of the next chunk for which where
// holds, decoded for the columns that need requests. onMatch returns the
// row write estimate (scaled by writeFactor) and the memory held for that row.
func (d *tableDML) scanChunkRows(
	src source.ScanSource,
	lookupRange func(lower, upper []byte, fn func(key, value []byte) error) error,
	sc *plan.Scan,
	t codec.Table,
	need codec.Need,
	where opt.Val[bind.EvalExpr],
	env *bind.Env,
	opts DMLChunkOptions,
	writeFactor int64,
	onMatch func(old codec.KVRow, size int) (estWrite int64, heldBytes int64, err error),
) (lastPK opt.Val[[]byte], reachedEnd bool, err error) {
	ks, err := resolveChunkKeySet(t, d.tenant, sc, env, opts.AfterPK, d.scanner.primaryKeySet)
	if err != nil {
		return opt.None[[]byte](), false, err
	}
	whereExpr, hasWhere := where.Get()
	res, err := access.ScanChunk(access.ScanChunkConfig{
		Source:             src,
		LookupRange:        lookupRange,
		Get:                d.tx.Get,
		Account:            d.acct,
		Table:              t,
		KeySet:             ks,
		Need:               need,
		MaxRows:            opt.Some(opts.MaxRows),
		SubBatchCap:        opt.None[int](),
		MaxReadBytes:       opts.MaxReadBytes,
		MaxWriteBytes:      opts.MaxWriteBytes,
		MaxHeldBytes:       opt.Some[int64](account.MemoryMax / 2),
		MinStatementMemory: opt.None[int64](),
		ReadRecordReserve:  opt.None[int64](),
		CountScanBytes:     true,
	}, func(old codec.KVRow, _ []byte, size int) (access.ScanChunkVisitResult, error) {
		if hasWhere {
			wv, werr := whereExpr.Eval(old.Values(), env)
			if werr != nil {
				return nil, werr
			}
			if wv.IsNull() || !wv.AsBool() {
				return access.ScanChunkAccept{WriteBytes: 0, HeldBytes: 0}, nil
			}
		}
		est, held, merr := onMatch(old, size)
		if merr != nil {
			return nil, merr
		}
		return access.ScanChunkAccept{WriteBytes: est * writeFactor, HeldBytes: held}, nil
	})
	if err != nil {
		return opt.None[[]byte](), false, err
	}
	return res.LastPK, res.ReachedEnd, nil
}

func (d *tableDML) updateChunk(src source.ScanSource, lookupRange func(lower, upper []byte, fn func(key, value []byte) error) error, p *plan.Update, env *bind.Env, opts DMLChunkOptions) (DMLChunkResult, error) {
	t := d.tables.table(p.Scan.Table.TableRef)
	if t.Def.HasTenant() && testport.Enabled && testport.Defect(testport.DefectDMLChunkCrossTenantBleed) {
		t.Tenant = tenant.Key{}
	}
	set := usedAssignments(p.Optional, env)
	if len(set) == 0 {
		return DMLChunkResult{}, dberr.New(reasons.InvalidRequest, "START JOB UPDATE cannot omit every OPTIONAL assignment of SET; send at least one assignment parameter")
	}
	auto := usedAutoColumns(p.AutoIncrement, p.Targets, set)
	writeFactor := int64(1 + len(t.Def.Indexes) + len(t.Def.Uniques))
	var (
		changes []rowwrite.Change
		pending pendingRaises
		changed uint64
	)
	need := updateNeed(p, set, t, env)
	look := access.CellLookup(src, d.acct)
	lastPK, reachedEnd, err := d.scanChunkRows(src, lookupRange, &p.Scan, t, need, p.Where, env, opts, writeFactor, func(old codec.KVRow, size int) (int64, int64, error) {
		rw, err := rewriteRow(p, set, t, old, env, look)
		if err != nil {
			return 0, 0, err
		}
		if !rw.write {
			return 0, 0, nil
		}
		next, publicChanged := rw.next, rw.publicChanged
		var rowRaises pendingRaises
		if publicChanged {
			if err := d.number(t, auto, next.Values(), &rowRaises); err != nil {
				return 0, 0, err
			}
		}
		held := account.RowMemorySize(size, old.Values()) + account.RowMemorySize(next.Size(), next.Values())
		if err := d.acct.Hold(held); err != nil {
			return 0, 0, err
		}
		pending.merge(rowRaises)
		// The encode of next was the last reader of the raw fields, so
		// the chunk does not hold them.
		changes = append(changes, rowwrite.Change{Old: opt.Some(old.WithoutRaw()), New: opt.Some(next), N: len(changes)})
		if publicChanged {
			changed++
		}
		return int64(size + next.Size()), int64(held), nil
	})
	if err != nil {
		return DMLChunkResult{}, err
	}
	if len(changes) > 0 {
		if testport.Enabled && testport.Defect(testport.DefectDMLChunkDropLastRow) {
			changes = changes[:len(changes)-1]
		}
	}
	if len(changes) > 0 {
		if err := rowwrite.Apply(d.tx, d.acct, &t, "the rows that the job changes", changes...); err != nil {
			return DMLChunkResult{}, err
		}
		if err := pending.apply(d.tx); err != nil {
			return DMLChunkResult{}, err
		}
		d.paths.forget()
		rowwrite.Wrote(d.tx, t)
	}
	return DMLChunkResult{
		ProcessedRows: changed,
		LastPK:        lastPK,
		ReachedEnd:    reachedEnd,
	}, nil
}

func (d *tableDML) deleteChunk(src source.ScanSource, lookupRange func(lower, upper []byte, fn func(key, value []byte) error) error, p *plan.Delete, env *bind.Env, opts DMLChunkOptions) (DMLChunkResult, error) {
	t := d.tables.table(p.Scan.Table.TableRef)
	if t.Def.HasTenant() && testport.Enabled && testport.Defect(testport.DefectDMLChunkCrossTenantBleed) {
		t.Tenant = tenant.Key{}
	}
	writeFactor := int64(1 + len(t.Def.Indexes) + len(t.Def.Uniques))
	var removed []rowwrite.Change
	need := deleteNeed(p, t, env)
	lastPK, reachedEnd, err := d.scanChunkRows(src, lookupRange, &p.Scan, t, need, p.Where, env, opts, writeFactor, func(old codec.KVRow, size int) (int64, int64, error) {
		held := account.RowMemorySize(size, old.Values())
		if err := d.acct.Hold(held); err != nil {
			return 0, 0, err
		}
		// A removal encodes no row, so the chunk does not hold the raw fields.
		removed = append(removed, rowwrite.Change{Old: opt.Some(old.WithoutRaw()), New: opt.None[rowwrite.CheckedRow](), N: len(removed)})
		return int64(size), int64(held), nil
	})
	if err != nil {
		return DMLChunkResult{}, err
	}
	if len(removed) > 0 && testport.Enabled && testport.Defect(testport.DefectDMLChunkDropLastRow) {
		removed = removed[:len(removed)-1]
	}
	if len(removed) > 0 {
		if err := rowwrite.Apply(d.tx, d.acct, &t, "the rows that the job removes", removed...); err != nil {
			return DMLChunkResult{}, err
		}
		d.paths.forget()
		rowwrite.Wrote(d.tx, t)
	}
	return DMLChunkResult{
		ProcessedRows: uint64(len(removed)),
		LastPK:        lastPK,
		ReachedEnd:    reachedEnd,
	}, nil
}
