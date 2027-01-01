package exec

import (
	"bytes"
	"errors"
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

const (
	// TTLChunkDefaultReadBytes targets at most 4 MiB read per TTL chunk.
	TTLChunkDefaultReadBytes int64 = 4 << 20
	// TTLChunkDefaultWriteBytes targets at most 64 MiB written per TTL chunk.
	TTLChunkDefaultWriteBytes int64 = 64 << 20
	// ttlPhase1ReadRecordReserve reserves read-record headroom for phase 2
	// checks and writes so phase 1 stops before hitting account.ReadRecordMax.
	ttlPhase1ReadRecordReserve int64 = account.ReadRecordMax / 4
	// ttlPhase2ReadRecordReserve stops phase 2 before additional index or link
	// checks cross account.ReadRecordMax.
	ttlPhase2ReadRecordReserve int64 = 64 << 10
)

// TTLChunkOptions configures one table TTL chunk execution inside a transaction.
type TTLChunkOptions struct {
	// Now is NOW() of the transaction of the chunk.
	Now time.Time
	// Cutoff is the latest TTL deadline that the chunk acts on.
	Cutoff               time.Time
	MaxReadBytes         int64
	MaxWriteBytes        int64
	MaxScanRows          opt.Val[int]
	AfterPK              opt.Val[[]byte]
	ExpireBeforeDeadline bool
}

// TTLAppliedRow describes one row deleted within a TTL chunk.
type TTLAppliedRow struct {
	PK       []byte
	Deadline opt.Val[time.Time]
}

// TTLSkippedRow describes one row left untouched because TTL evaluation
// or row write failed with a skippable reason.
type TTLSkippedRow struct {
	PK       []byte
	Reason   metrics.TableTTLSkipReason
	Deadline opt.Val[time.Time]
}

// TTLChunkResult reports the outcome of running one table TTL chunk inside tx.
type TTLChunkResult struct {
	Applied            []TTLAppliedRow
	Skipped            []TTLSkippedRow
	OldestOverdue      opt.Val[time.Time]
	NextFutureDeadline opt.Val[time.Time]
	LastPK             opt.Val[[]byte]
	ReachedEnd         bool
	UsedIndex          bool
	VisitedRows        int
	FailedPK           opt.Val[[]byte]
}

// IsTTLChunkSplitErr reports whether err is a TX_TOO_LARGE or
// SIZE_LIMIT_EXCEEDED(statement_memory) failure that can be retried with a
// smaller TTL chunk down to a single row.
func IsTTLChunkSplitErr(err error) bool {
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		return false
	}
	if de.Reason() == reasons.TxTooLarge {
		return true
	}
	if de.Reason() == reasons.SizeLimitExceeded {
		lim, _ := de.Value(reasons.MetadataLimit)
		return lim == "statement_memory"
	}
	return false
}

var ttlSkipReasonMap = reasons.NewTable(reasons.Cases[metrics.TableTTLSkipReason]{
	ValueOutOfRange:       metrics.TableTTLSkipValueOutOfRange,
	NotNullViolation:      metrics.TableTTLSkipNotNullViolation,
	SizeLimitExceeded:     metrics.TableTTLSkipSizeLimit,
	DivisionByZero:        metrics.TableTTLSkipDivisionByZero,
	InvalidValue:          metrics.TableTTLSkipInvalidValue,
	CheckViolation:        "",
	UniqueViolation:       "",
	BufferFull:            "",
	TenantQuotaExceeded:   "",
	DependentsExist:       "",
	TxConflict:            "",
	LeaderUnavailable:     "",
	IssuerKeysUnavailable: "",
	CommitResultUnknown:   "",
	QueryKilled:           "",
	AssertionFailed:       "",
	ReceiptInvalid:        "",
	WatermarkInvalid:      "",
	IdempotencyKeyReused:  "",
	JobInProgress:         "",
	InvalidState:          "",
	TenantNotDrained:      "",
	TenantFenced:          "",
	ReferenceViolation:    "",
	NamedEventExists:      "",
	ObjectAlreadyExists:   "",
	ObjectNotFound:        "",
	SqlSyntax:             "",
	TypeMismatch:          "",
	TenantMismatch:        "",
	InvalidRequest:        "",
	DiskFull:              "",
	TxTooLarge:            "",
	SnapshotExpired:       "",
	ServerBusy:            "",
	DeadlineExceeded:      "",
	Cancelled:             "",
	PermissionDenied:      "",
	Unauthenticated:       "",
	Unimplemented:         "",
	Internal:              "",
})

// TTLSkipReasonOf maps err to its TableTTLSkipReason label, or returns false
// when err must not be skipped per row (such as conflicts, leader loss,
// statement_memory, TX_TOO_LARGE, or internal defects).
func TTLSkipReasonOf(err error) (metrics.TableTTLSkipReason, bool) {
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		return "", false
	}
	if de.Reason() == reasons.SizeLimitExceeded {
		lim, _ := de.Value(reasons.MetadataLimit)
		switch lim {
		case "statement_memory", "shared_data_size":
			return "", false
		default:
			return metrics.TableTTLSkipSizeLimit, true
		}
	}
	r := ttlSkipReasonMap.Get(de.Reason())
	return r, r != ""
}

func minTimeOpt(cur opt.Val[time.Time], next time.Time) opt.Val[time.Time] {
	if prev, ok := cur.Get(); ok && !next.Before(prev) {
		return cur
	}
	return opt.Some(next)
}

func mergeMinTimeOpt(cur, other opt.Val[time.Time]) opt.Val[time.Time] {
	t, ok := other.Get()
	if !ok {
		return cur
	}
	return minTimeOpt(cur, t)
}

func extractTTLSelectParts(sel *plan.Select) (*plan.Scan, []bind.EvalExpr, error) {
	proj, ok := sel.Root.(*plan.Project)
	if !ok {
		return nil, nil, dberr.Internal(fmt.Errorf("TTL select plan root = %T, want *plan.Project", sel.Root))
	}
	cur := proj.Input
	for {
		switch n := cur.(type) {
		case *plan.Sort:
			cur = n.Input
		case *plan.Filter:
			cur = n.Input
		case *plan.Scan:
			return n, proj.Items, nil
		default:
			return nil, nil, dberr.Internal(fmt.Errorf("TTL select plan input = %T, want *plan.Scan", cur))
		}
	}
}

func ttlScanIsPKOrdered(s *plan.Scan) bool {
	if s.Reverse {
		return false
	}
	if s.Bitmap != nil {
		return s.Bitmap.OrderByKey && s.Bitmap.OrderKey.Kind() == catalog.PrimaryKeyKind && !s.Bitmap.OrderPKDesc
	}
	if len(s.Range.Columns) > 0 {
		return s.Range.Key.Kind() == catalog.PrimaryKeyKind
	}
	return false
}

func ttlNeed(scanNode *plan.Scan, t codec.Table, env *bind.Env) codec.Need {
	if scanNode.Table.Reads == nil {
		return codec.Every()
	}
	nb := codec.NewNeed(len(t.Def.Columns)).Values(scanNode.ReadColumnsIn(env))
	rowwrite.AddWriteOldColumns(nb, t)
	return nb.Build()
}

type ttlCandidate struct {
	old           codec.KVRow
	pk            []byte
	size          int
	visitedBefore int
	rowExpired    bool
	oldestExpired opt.Val[time.Time]
	nextFuture    opt.Val[time.Time]
	skipReason    opt.Val[metrics.TableTTLSkipReason]
}

// ExecuteTTLChunk scans and evaluates at most one bounded chunk of row TTL
// deletions on tx using sel.
//
// Phase 1 evaluates the row TTL expression on the pre-change snapshot so
// self-links observe pre-change rows and link target reads enter tx's read set
// (including SHARED reads). Phase 2 deletes each expired row under its own
// Savepoint so build-time failures skip only the offending row.
func ExecuteTTLChunk(
	tx Txn,
	acct *account.Statement,
	sel *plan.Select,
	selParams *bind.ParamValues,
	lead Leader,
	opts TTLChunkOptions,
) (res TTLChunkResult, retErr error) {
	if opts.MaxReadBytes <= 0 {
		opts.MaxReadBytes = TTLChunkDefaultReadBytes
	}
	if opts.MaxWriteBytes <= 0 {
		opts.MaxWriteBytes = TTLChunkDefaultWriteBytes
	}
	cutoff := opts.Cutoff.Truncate(time.Microsecond)
	scanNode, ttlExprs, err := extractTTLSelectParts(sel)
	if err != nil {
		return TTLChunkResult{}, err
	}
	if len(ttlExprs) != 1 {
		return TTLChunkResult{}, dberr.Internal(fmt.Errorf("TTL select returned %d expressions, want 1", len(ttlExprs)))
	}
	rowExpr := ttlExprs[0]
	r, env := newRun(Transactional(tx), tx, acct, sel, selParams, lead)
	defer func() {
		if cerr := r.cursors.close(); cerr != nil {
			retErr = errors.Join(retErr, cerr)
		}
	}()
	env.Now = opts.Now.Truncate(time.Microsecond)
	t := r.tables.table(scanNode.Table.TableRef)
	need := ttlNeed(scanNode, t, env)
	src := Transactional(tx).scanSource()

	writeFactor := int64(1 + len(t.Def.Indexes) + len(t.Def.Uniques))
	var (
		cands          []ttlCandidate
		readBytes      int64
		estWriteBytes  int64
		heldBytes      int64
		lastPKBytes    []byte
		failedPK       opt.Val[[]byte]
		visitedRows    int
		reachedEnd     = true
		usedIndex      bool
		nextFuture     opt.Val[time.Time]
		oldestOverdue  opt.Val[time.Time]
		afterPK, hasAF = opts.AfterPK.Get()
		maxScan, hasMS = opts.MaxScanRows.Get()
	)
	phase1BudgetReached := func(nextRowBytes int64) bool {
		if visitedRows == 0 {
			return false
		}
		if hasMS && visitedRows >= maxScan {
			return true
		}
		if readBytes+nextRowBytes > opts.MaxReadBytes || estWriteBytes >= opts.MaxWriteBytes {
			return true
		}
		if heldBytes >= account.MemoryMax/2 || acct.Available() <= account.MemoryMax/2 {
			return true
		}
		return src.RemainingReadRecord() <= ttlPhase1ReadRecordReserve
	}
	scanErrResult := func(err error) (TTLChunkResult, error) {
		if IsTTLChunkSplitErr(err) {
			return TTLChunkResult{
				VisitedRows: visitedRows,
				FailedPK:    failedPK,
			}, err
		}
		return TTLChunkResult{}, err
	}
	evalCandidate := func(old codec.KVRow, pkBytes []byte, size int) (stop bool, err error) {
		if hasAF && bytes.Compare(pkBytes, afterPK) <= 0 {
			return false, nil
		}
		if phase1BudgetReached(int64(size)) {
			reachedEnd = false
			return true, nil
		}
		failedPK = opt.Some(bytes.Clone(pkBytes))

		cand := ttlCandidate{
			pk:            bytes.Clone(pkBytes),
			size:          size,
			visitedBefore: visitedRows,
		}
		oldVals := old.Values()
		v, eerr := rowExpr.Eval(oldVals, env)
		if eerr != nil {
			if sr, ok := TTLSkipReasonOf(eerr); ok {
				cand.skipReason = opt.Some(sr)
			} else {
				return false, eerr
			}
		} else if !v.IsNull() {
			d := time.UnixMicro(v.AsTimestamp().Micros()).UTC()
			if d.After(cutoff) {
				cand.nextFuture = minTimeOpt(cand.nextFuture, d)
				if opts.ExpireBeforeDeadline {
					cand.oldestExpired = minTimeOpt(cand.oldestExpired, d)
					cand.rowExpired = true
				}
			} else {
				cand.oldestExpired = minTimeOpt(cand.oldestExpired, d)
				cand.rowExpired = true
			}
		}
		rowEstWrite := int64(0)
		if !cand.skipReason.IsSome() && cand.rowExpired {
			rowEstWrite = int64(size) * writeFactor
			if visitedRows > 0 && estWriteBytes+rowEstWrite > opts.MaxWriteBytes {
				reachedEnd = false
				return true, nil
			}
		}
		if !cand.skipReason.IsSome() && !cand.rowExpired {
			visitedRows++
			readBytes += int64(size)
			lastPKBytes = bytes.Clone(pkBytes)
			failedPK = opt.None[[]byte]()
			nextFuture = mergeMinTimeOpt(nextFuture, cand.nextFuture)
			return false, nil
		}
		rowMem := account.RowMemorySize(size, oldVals)
		if visitedRows > 0 && (int64(rowMem) > acct.Available() || heldBytes+int64(rowMem) > account.MemoryMax/2) {
			reachedEnd = false
			return true, nil
		}
		if err := acct.Hold(rowMem); err != nil {
			return false, err
		}
		visitedRows++
		readBytes += int64(size)
		lastPKBytes = bytes.Clone(pkBytes)
		failedPK = opt.None[[]byte]()
		heldBytes += int64(rowMem)
		cand.old = old.WithoutRaw()
		estWriteBytes += rowEstWrite
		cands = append(cands, cand)
		return false, nil
	}

	visitKey := func(rowKey []byte) (stop bool, res TTLChunkResult, err error) {
		val, exists, gerr := tx.Get(nil, rowKey)
		if gerr != nil {
			res, err = scanErrResult(gerr)
			return true, res, err
		}
		if !exists {
			failedPK = opt.None[[]byte]()
			return false, TTLChunkResult{}, nil
		}
		old, derr := access.DecodeKVRow(src, acct, t, rowKey, val, need)
		if derr != nil {
			return true, TTLChunkResult{}, derr
		}
		row := old.Row()
		_, pkBytes, kerr := codec.RowKeyTenantAndPK(t.Def, &row)
		if kerr != nil {
			return true, TTLChunkResult{}, kerr
		}
		stop, eerr := evalCandidate(old, pkBytes, int(rowvalue.CountedSize(rowKey, val)))
		if eerr != nil {
			res, err = scanErrResult(eerr)
			return true, res, err
		}
		return stop, TTLChunkResult{}, nil
	}

	switch {
	case !opts.ExpireBeforeDeadline && ttlScanIsPKOrdered(scanNode):
		usedIndex = true
		fullScan := *scanNode
		fullScan.Columns = nil
		err = r.scanner.scanKVWhereByPK(&fullScan, need, opts.AfterPK, env, func(old codec.KVRow, size int) (bool, error) {
			row := old.Row()
			_, pkBytes, kerr := codec.RowKeyTenantAndPK(t.Def, &row)
			if kerr != nil {
				return false, kerr
			}
			stop, eerr := evalCandidate(old, pkBytes, size)
			return !stop && eerr == nil, eerr
		})
		if err != nil {
			return scanErrResult(err)
		}
	default:
		if scanNode.Fold != nil && len(scanNode.Fold.Filter) > 0 && !opts.ExpireBeforeDeadline {
			cache := NewTenantConstCache(scanNode.Fold, tenantKind(scanNode), nil, env, r.acct)
			verdict, ferr := cache.Settle(tx.Tenant())
			if ferr != nil {
				return TTLChunkResult{}, ferr
			}
			if verdict == TenantSkip {
				// Record the earliest future deadline from any tenant-constant
				// TTL expression so idle shards wake exactly when it expires.
				v, eerr := rowExpr.Eval(cache.Row(), env)
				if eerr != nil {
					if _, ok := TTLSkipReasonOf(eerr); !ok {
						return TTLChunkResult{}, eerr
					}
				} else if !v.IsNull() {
					d := time.UnixMicro(v.AsTimestamp().Micros()).UTC()
					if d.After(cutoff) {
						nextFuture = minTimeOpt(nextFuture, d)
					}
				}
				return TTLChunkResult{ReachedEnd: true, NextFutureDeadline: nextFuture}, nil
			}
		}
		kt, kerr := codec.KeyTenant(t.Def, tx.Tenant())
		if kerr != nil {
			return TTLChunkResult{}, kerr
		}
		span, serr := tablekey.TableRowSpan(t.Def.ID, kt.Scope())
		if serr != nil {
			return TTLChunkResult{}, serr
		}
		startKey, endKey := span.Start, span.End
		if hasAF {
			lastKey, lerr := codec.TableRowKeyFromPK(t.Def.ID, kt, afterPK)
			if lerr != nil {
				return TTLChunkResult{}, lerr
			}
			startKey = codec.KeyAfter(lastKey)
		}
		if bytes.Compare(startKey, endKey) < 0 {
			type keyRef struct {
				key  []byte
				size int
			}
			curStart := startKey
			for {
				var batch []keyRef
				batchBytes := int64(0)
				batchFull := false
				scanErr := tx.LookupRange(curStart, endKey, func(key, value []byte) error {
					rowSize := int(rowvalue.CountedSize(key, value))
					if len(batch) > 0 && (batchBytes+int64(rowSize) > opts.MaxReadBytes || len(batch) >= 1024) {
						batchFull = true
						return errDMLChunkDone
					}
					batch = append(batch, keyRef{key: bytes.Clone(key), size: rowSize})
					batchBytes += int64(rowSize)
					return nil
				})
				if scanErr != nil && !errors.Is(scanErr, errDMLChunkDone) {
					return TTLChunkResult{}, scanErr
				}
				if len(batch) == 0 {
					if batchFull {
						reachedEnd = false
					}
					break
				}
				stopScan := false
				for _, ref := range batch {
					if phase1BudgetReached(int64(ref.size)) {
						reachedEnd = false
						stopScan = true
						break
					}
					if _, _, pkPrefix, perr := tablekey.DecodeTableRowPrefix(ref.key, t.Def.TenantTypeID()); perr == nil {
						failedPK = opt.Some(bytes.Clone(pkPrefix))
					}
					if err := acct.Pass(ref.size); err != nil {
						return scanErrResult(err)
					}
					stop, errRes, verr := visitKey(ref.key)
					if verr != nil {
						return errRes, verr
					}
					if stop {
						stopScan = true
						break
					}
				}
				if stopScan || !batchFull {
					break
				}
				curStart = codec.KeyAfter(batch[len(batch)-1].key)
			}
		}
	}

	// Phase 2: apply each candidate inside its own Savepoint so build-time
	// failures leave the row untouched and let the rest of the chunk commit.
	var (
		applied          []TTLAppliedRow
		skipped          []TTLSkippedRow
		wroteTable       bool
		phase2WriteBytes int64
		lastHandledPK    []byte
	)
	stopPhase2 := func() {
		reachedEnd = false
		if lastHandledPK != nil {
			lastPKBytes = bytes.Clone(lastHandledPK)
		} else {
			lastPKBytes = bytes.Clone(applied[len(applied)-1].PK)
		}
	}
	recordHandled := func(cand ttlCandidate) {
		nextFuture = mergeMinTimeOpt(nextFuture, cand.nextFuture)
		lastHandledPK = cand.pk
	}
	recordSkip := func(cand ttlCandidate, sr metrics.TableTTLSkipReason) {
		skipped = append(skipped, TTLSkippedRow{PK: cand.pk, Reason: sr, Deadline: cand.oldestExpired})
		oldestOverdue = mergeMinTimeOpt(oldestOverdue, cand.oldestExpired)
		recordHandled(cand)
	}
	handlePhase2Err := func(cand ttlCandidate, err error) (stop bool, res TTLChunkResult, retErr error) {
		if IsTTLChunkSplitErr(err) {
			if len(applied) > 0 {
				stopPhase2()
				return true, TTLChunkResult{}, nil
			}
			return true, TTLChunkResult{
				VisitedRows: cand.visitedBefore,
				FailedPK:    opt.Some(bytes.Clone(cand.pk)),
			}, err
		}
		if sr, ok := TTLSkipReasonOf(err); ok {
			recordSkip(cand, sr)
			return false, TTLChunkResult{}, nil
		}
		return true, TTLChunkResult{}, err
	}
	for _, cand := range cands {
		if sr, isSkip := cand.skipReason.Get(); isSkip {
			recordSkip(cand, sr)
			continue
		}
		if len(applied) > 0 && src.RemainingReadRecord() <= ttlPhase2ReadRecordReserve {
			stopPhase2()
			break
		}
		sp, serr := tx.Savepoint()
		if serr != nil {
			return TTLChunkResult{}, serr
		}
		rowAcct := acct.Scope()
		rowWrite := int64(cand.size) * writeFactor
		if len(applied) > 0 && phase2WriteBytes+rowWrite > opts.MaxWriteBytes {
			rowAcct.Release()
			sp.Rollback()
			stopPhase2()
			break
		}
		aerr := rowwrite.Apply(tx, rowAcct, &t, "the row that table TTL deletes", rowwrite.Change{Old: opt.Some(cand.old.WithoutRaw()), New: opt.None[rowwrite.CheckedRow](), N: 0})
		rowAcct.Release()
		if aerr != nil {
			sp.Rollback()
			stop, errRes, retErr := handlePhase2Err(cand, aerr)
			if retErr != nil {
				return errRes, retErr
			}
			if stop {
				break
			}
			continue
		}
		sp.Commit()
		wroteTable = true
		phase2WriteBytes += rowWrite
		applied = append(applied, TTLAppliedRow{
			PK:       cand.pk,
			Deadline: cand.oldestExpired,
		})
		lastHandledPK = cand.pk
	}
	if wroteTable {
		rowwrite.Wrote(tx, t)
	}
	var lastPK opt.Val[[]byte]
	if lastPKBytes != nil {
		lastPK = opt.Some(lastPKBytes)
	}
	return TTLChunkResult{
		Applied:            applied,
		Skipped:            skipped,
		OldestOverdue:      oldestOverdue,
		NextFutureDeadline: nextFuture,
		LastPK:             lastPK,
		ReachedEnd:         reachedEnd,
		UsedIndex:          usedIndex,
	}, nil
}

// EvalTTLFutureDeadline evaluates the earliest non-NULL TTL deadline strictly
// after cutoff returned by sel (planned with ORDER BY ... LIMIT 1) on tx.
func EvalTTLFutureDeadline(tx Txn, acct *account.Statement, sel *plan.Select, selParams *bind.ParamValues, lead Leader, cutoff time.Time) (res opt.Val[time.Time], retErr error) {
	r, env := newRun(Transactional(tx), tx, acct, sel, selParams, lead)
	defer func() {
		if cerr := r.cursors.close(); cerr != nil {
			retErr = errors.Join(retErr, cerr)
		}
	}()
	cutoff = cutoff.Truncate(time.Microsecond)
	out := collected{acct: acct, rows: [][]types.Value{}}
	if _, err := r.selectRows(sel, env, &out); err != nil {
		return opt.None[time.Time](), err
	}
	var best opt.Val[time.Time]
	for _, row := range out.rows {
		for _, v := range row {
			if v.IsNull() {
				continue
			}
			d := time.UnixMicro(v.AsTimestamp().Micros()).UTC()
			if d.After(cutoff) {
				best = minTimeOpt(best, d)
			}
		}
	}
	return best, nil
}

// EvalTTLFutureDeadlineScan scans sel row by row, skips rows whose TTL
// expression fails with a skippable TTL reason, returns non-skippable errors,
// and reports the earliest non-NULL deadline strictly after cutoff.
func EvalTTLFutureDeadlineScan(tx Txn, acct *account.Statement, sel *plan.Select, selParams *bind.ParamValues, lead Leader, cutoff time.Time) (res opt.Val[time.Time], retErr error) {
	scanNode, ttlExprs, err := extractTTLSelectParts(sel)
	if err != nil {
		return opt.None[time.Time](), err
	}
	r, env := newRun(Transactional(tx), tx, acct, sel, selParams, lead)
	defer func() {
		if cerr := r.cursors.close(); cerr != nil {
			retErr = errors.Join(retErr, cerr)
		}
	}()
	cutoff = cutoff.Truncate(time.Microsecond)
	var best opt.Val[time.Time]
	err = r.scanner.scan(scanNode, env, nil, func(row codec.Row, _ int) (bool, error) {
		for _, expr := range ttlExprs {
			v, eerr := expr.Eval(row.Values, env)
			if eerr != nil {
				if _, ok := TTLSkipReasonOf(eerr); ok {
					continue
				}
				return false, eerr
			}
			if v.IsNull() {
				continue
			}
			d := time.UnixMicro(v.AsTimestamp().Micros()).UTC()
			if d.After(cutoff) {
				best = minTimeOpt(best, d)
			}
		}
		return true, nil
	})
	if err != nil {
		return opt.None[time.Time](), err
	}
	return best, nil
}

var errTTLTenantFound = errors.New("TTL tenant found")

// ListTTLTableTenants returns every distinct tenant holding at least one row of
// tableID using one range seek per tenant.
func ListTTLTableTenants(scan func(lower, upper []byte, fn func(key, value []byte) error) error, tableID ids.ObjectID, tenantTypeID ids.TenantTypeID) ([]keyspace.Tenant, error) {
	group := tablekey.TableRowGroupSpan(tableID)
	cur := group.Start
	var out []keyspace.Tenant
	for bytes.Compare(cur, group.End) < 0 {
		var (
			found bool
			tn    keyspace.Tenant
		)
		err := scan(cur, group.End, func(key, _ []byte) error {
			_, decTn, _, derr := tablekey.DecodeTableRowPrefix(key, tenantTypeID)
			if derr != nil {
				return derr
			}
			found = true
			tn = decTn
			return errTTLTenantFound
		})
		if err != nil && !errors.Is(err, errTTLTenantFound) {
			return nil, err
		}
		if !found {
			break
		}
		out = append(out, tn)
		nextSpan, serr := tablekey.TableRowSpan(tableID, tn.Scope())
		if serr != nil {
			return nil, serr
		}
		if bytes.Compare(nextSpan.End, cur) <= 0 {
			return nil, dberr.Internal(fmt.Errorf("TTL tenant span for table %d did not advance past cursor", tableID))
		}
		cur = nextSpan.End
	}
	return out, nil
}
