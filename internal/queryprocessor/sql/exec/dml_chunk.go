package exec

import (
	"bytes"
	"errors"
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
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

var errDMLChunkDone = errors.New("DML chunk limit reached")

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

func (d *tableDML) chunkSpan(t codec.Table, afterPK opt.Val[[]byte]) (startKey, endKey []byte, err error) {
	kt, err := codec.KeyTenant(t.Def, d.tenant)
	if err != nil {
		return nil, nil, err
	}
	span, err := tablekey.TableRowSpan(t.Def.ID, kt.Scope())
	if err != nil {
		return nil, nil, err
	}
	startKey, endKey = span.Start, span.End
	if t.Def.HasTenant() && testport.Enabled && testport.Defect(testport.DefectDMLChunkCrossTenantBleed) {
		endKey = tablekey.TableRowGroupSpan(t.Def.ID).End
	}
	if pk, hasPK := afterPK.Get(); hasPK {
		lastKey, kerr := codec.TableRowKeyFromPK(t.Def.ID, kt, pk)
		if kerr != nil {
			return nil, nil, kerr
		}
		startKey = codec.KeyAfter(lastKey)
	}
	return startKey, endKey, nil
}

// scanChunkRows calls onMatch with each row of the next chunk for which where
// holds, decoded for the columns that need requests. onMatch returns the
// row write estimate (scaled by writeFactor), the unscaled event emit write
// estimate, and the memory held for that row.
func (d *tableDML) scanChunkRows(
	src source.ScanSource,
	lookupRange func(lower, upper []byte, fn func(key, value []byte) error) error,
	t codec.Table,
	need codec.Need,
	where opt.Val[bind.EvalExpr],
	env *bind.Env,
	opts DMLChunkOptions,
	writeFactor int64,
	onMatch func(old codec.KVRow, size int) (estWrite int64, emitWrite int64, heldBytes int64, err error),
) (lastPK opt.Val[[]byte], reachedEnd bool, err error) {
	startKey, endKey, err := d.chunkSpan(t, opts.AfterPK)
	if err != nil {
		return opt.None[[]byte](), false, err
	}
	reachedEnd = true
	if bytes.Compare(startKey, endKey) >= 0 {
		return opt.None[[]byte](), true, nil
	}
	var (
		scannedRows         int
		readBytes           int64
		writeBytes          int64
		heldBytes           int64
		lastPKBytes         []byte
		whereExpr, hasWhere = where.Get()
	)
	limitHit := func() bool {
		return writeBytes >= opts.MaxWriteBytes || heldBytes >= account.MemoryMax/2
	}
	type candidateRow struct {
		key      []byte
		size     int64
		physSize int64
	}
	curStart := startKey
	for {
		var batch []candidateRow
		batchLimit := opts.MaxRows - scannedRows
		if batchLimit <= 0 {
			reachedEnd = false
			break
		}
		batchFull := false
		scanErr := lookupRange(curStart, endKey, func(key, value []byte) error {
			rowSize := rowvalue.CountedSize(key, value)
			if len(batch) >= batchLimit || ((scannedRows+len(batch)) > 0 && readBytes+rowSize > opts.MaxReadBytes) {
				batchFull = true
				return errDMLChunkDone
			}
			batch = append(batch, candidateRow{
				key:      bytes.Clone(key),
				size:     rowSize,
				physSize: int64(len(key) + len(value)),
			})
			readBytes += rowSize
			return nil
		})
		if scanErr != nil && !errors.Is(scanErr, errDMLChunkDone) {
			return opt.None[[]byte](), false, scanErr
		}
		if len(batch) == 0 {
			if batchFull {
				reachedEnd = false
			}
			break
		}
		hitWriteLimit := false
		for i, cand := range batch {
			if scannedRows > 0 && limitHit() {
				reachedEnd = false
				hitWriteLimit = true
				break
			}
			if err := d.acct.Pass(int(cand.physSize)); err != nil {
				return opt.None[[]byte](), false, err
			}
			// Record a point read on each visited row so concurrent writes inside
			// the scanned chunk boundary abort and retry rather than silently
			// missing a row that flips into the WHERE predicate.
			curVal, exists, gerr := d.tx.Get(nil, cand.key)
			if gerr != nil {
				return opt.None[[]byte](), false, gerr
			}
			if !exists {
				if i == len(batch)-1 && batchFull {
					reachedEnd = false
				}
				continue
			}
			d.acct.AddScanBytes(uint64(rowvalue.CountedSize(cand.key, curVal)))
			old, derr := access.DecodeKVRow(src, d.acct, t, cand.key, curVal, need)
			if derr != nil {
				return opt.None[[]byte](), false, derr
			}
			row := old.Row()
			_, pkBytes, kerr := codec.RowKeyTenantAndPK(t.Def, &row)
			if kerr != nil {
				return opt.None[[]byte](), false, kerr
			}
			scannedRows++
			lastPKBytes = bytes.Clone(pkBytes)
			if hasWhere {
				wv, werr := whereExpr.Eval(old.Values(), env)
				if werr != nil {
					return opt.None[[]byte](), false, werr
				}
				if wv.IsNull() || !wv.AsBool() {
					continue
				}
			}
			est, emitEst, held, merr := onMatch(old, int(cand.size))
			if merr != nil {
				return opt.None[[]byte](), false, merr
			}
			writeBytes += est*writeFactor + emitEst
			heldBytes += held
		}
		if hitWriteLimit {
			break
		}
		if !batchFull {
			break
		}
		if scannedRows >= opts.MaxRows || limitHit() {
			reachedEnd = false
			break
		}
		curStart = codec.KeyAfter(batch[len(batch)-1].key)
	}
	if lastPKBytes != nil {
		lastPK = opt.Some(lastPKBytes)
	}
	return lastPK, reachedEnd, nil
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
	lastPK, reachedEnd, err := d.scanChunkRows(src, lookupRange, t, need, p.Where, env, opts, writeFactor, func(old codec.KVRow, size int) (int64, int64, int64, error) {
		rw, err := rewriteRow(p, set, t, old, env, look)
		if err != nil {
			return 0, 0, 0, err
		}
		if err := d.validateDeleteHooks(p.Scan.Table, t, rw.next, env); err != nil {
			return 0, 0, 0, err
		}
		if !rw.write {
			return 0, 0, 0, nil
		}
		next, publicChanged := rw.next, rw.publicChanged
		var rowRaises pendingRaises
		if publicChanged {
			if err := d.number(t, auto, next.Values, &rowRaises); err != nil {
				return 0, 0, 0, err
			}
		}
		held := account.RowMemorySize(size, old.Values()) + account.RowMemorySize(next.Size(), next.Values)
		if err := d.acct.Hold(held); err != nil {
			return 0, 0, 0, err
		}
		pending.merge(rowRaises)
		// The encode of next was the last reader of the raw fields, so
		// the chunk does not hold them.
		changes = append(changes, rowwrite.Change{Old: opt.Some(old.WithoutRaw()), New: &next, N: len(changes)})
		if publicChanged {
			changed++
		}
		return int64(size + next.Size()), 0, int64(held), nil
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
	var (
		removed       []rowwrite.Change
		stagedEmits   []stagedDeleteHookEmit
		lastEmitStart int
	)
	need := deleteNeed(p, t, env)
	lastPK, reachedEnd, err := d.scanChunkRows(src, lookupRange, t, need, p.Where, env, opts, writeFactor, func(old codec.KVRow, size int) (int64, int64, int64, error) {
		held := account.RowMemorySize(size, old.Values())
		if err := d.acct.Hold(held); err != nil {
			return 0, 0, 0, err
		}
		emitStart := len(stagedEmits)
		var emitBytes int64
		if len(p.Scan.Table.DeleteHooks) > 0 {
			emits, eb, _, eerr := buildRowDeleteHookEvents(d.acct, d.lead, p.Scan.Table, t, old.Row(), d.tenant, env, nil)
			if eerr != nil {
				return 0, 0, 0, eerr
			}
			emitBytes = eb
			if len(emits) > 0 {
				if err := d.acct.Hold(int(emitBytes)); err != nil {
					return 0, 0, 0, err
				}
				stagedEmits = append(stagedEmits, emits...)
			}
		}
		if testport.Enabled {
			lastEmitStart = emitStart
		}
		// A removal encodes no row, so the chunk does not hold the raw fields.
		removed = append(removed, rowwrite.Change{Old: opt.Some(old.WithoutRaw()), N: len(removed)})
		return int64(size), emitBytes, int64(held) + emitBytes, nil
	})
	if err != nil {
		return DMLChunkResult{}, err
	}
	if len(removed) > 0 && testport.Enabled && testport.Defect(testport.DefectDMLChunkDropLastRow) {
		stagedEmits = stagedEmits[:lastEmitStart]
		removed = removed[:len(removed)-1]
	}
	if len(removed) > 0 {
		if err := rowwrite.Apply(d.tx, d.acct, &t, "the rows that the job removes", removed...); err != nil {
			return DMLChunkResult{}, err
		}
		if len(p.Scan.Table.DeleteHooks) > 0 {
			recordDeleteHookUses(d.uses, p.Scan.Table)
			if err := stageDeleteHookEmits(d.events, d.precond, d.lead, stagedEmits, map[catalog.ObjectID]bool{}); err != nil {
				return DMLChunkResult{}, err
			}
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
