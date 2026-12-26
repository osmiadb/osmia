package exec

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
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
)

// TTLColumnTarget describes one public column TTL evaluated by ExecuteTTLChunk.
type TTLColumnTarget struct {
	Pos     catalog.ColPos
	Name    string
	ExprIdx int
	SetIdx  int
}

// TTLChunkOptions configures one table TTL chunk execution inside a transaction.
type TTLChunkOptions struct {
	HasRowTTL            bool
	RowExprIdx           int
	ColTTLs              []TTLColumnTarget
	LeaderNow            time.Time
	MaxReadBytes         int64
	MaxWriteBytes        int64
	AfterPK              opt.Val[[]byte]
	SkipPKs              map[string]bool
	OnlyPKs              map[string]bool
	ExpireBeforeDeadline bool
}

// TTLAppliedRow describes one row deleted or updated within a TTL chunk.
type TTLAppliedRow struct {
	PK          []byte
	EstDelta    int64
	Deleted     bool
	ClearedCols []string
	Deadline    opt.Val[time.Time]
}

// TTLSkippedRow describes one row left untouched because TTL evaluation,
// constraint validation, or row write failed with a skippable reason.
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
}

var ttlSkipReasonMap = reasons.NewTable(reasons.Cases[metrics.TableTTLSkipReason]{
	ValueOutOfRange:       metrics.TableTTLSkipValueOutOfRange,
	CheckViolation:        metrics.TableTTLSkipCheckViolation,
	UniqueViolation:       metrics.TableTTLSkipUniqueViolation,
	NotNullViolation:      metrics.TableTTLSkipNotNullViolation,
	SizeLimitExceeded:     metrics.TableTTLSkipSizeLimit,
	BufferFull:            metrics.TableTTLSkipBufferFull,
	TenantQuotaExceeded:   metrics.TableTTLSkipBufferFull,
	DivisionByZero:        metrics.TableTTLSkipDivisionByZero,
	InvalidValue:          metrics.TableTTLSkipInvalidValue,
	DependentsExist:       metrics.TableTTLSkipDependentsExist,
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
		case "statement_memory":
			return "", false
		case "shared_data_size":
			return metrics.TableTTLSkipSharedDataSize, true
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

type ttlCandidate struct {
	old           codec.Row
	pk            []byte
	size          int
	rowExpired    bool
	expiredCols   []int
	oldestExpired opt.Val[time.Time]
	skipReason    opt.Val[metrics.TableTTLSkipReason]
}

// ExecuteTTLChunk scans and evaluates at most one bounded chunk of row and
// column TTLs on tx using sel (and optional upd for column TTL replacements,
// generated columns, and CHECK constraints).
//
// Phase 1 evaluates every TTL expression on the pre-change snapshot so
// self-links observe pre-change rows and link target reads enter tx's read set
// (including SHARED reads). Phase 2 applies each actionable row under its own
// Savepoint so build-time failures skip only the offending row.
func ExecuteTTLChunk(
	tx Txn,
	acct *account.Statement,
	sel *plan.Select,
	selParams *bind.ParamValues,
	upd *plan.Update,
	lead Leader,
	opts TTLChunkOptions,
) (res TTLChunkResult, retErr error) {
	if opts.MaxReadBytes <= 0 {
		opts.MaxReadBytes = TTLChunkDefaultReadBytes
	}
	if opts.MaxWriteBytes <= 0 {
		opts.MaxWriteBytes = TTLChunkDefaultWriteBytes
	}
	leaderNow := opts.LeaderNow.Truncate(time.Microsecond)
	scanNode, ttlExprs, err := extractTTLSelectParts(sel)
	if err != nil {
		return TTLChunkResult{}, err
	}
	r, env := newRun(Transactional(tx), tx, acct, sel, selParams, lead)
	defer func() {
		if cerr := r.cursors.close(); cerr != nil {
			retErr = errors.Join(retErr, cerr)
		}
	}()
	env.Now = leaderNow
	if upd != nil {
		useTables(tx, upd)
	}
	t := r.tables.table(scanNode.Table.TableRef)
	if len(t.Def.OnDeleteEmits) > 0 {
		return TTLChunkResult{}, dberr.New(reasons.Unimplemented, "this server does not run table TTL on tables with ON DELETE EMIT INTO delete hooks")
	}
	replVals := make([]types.Value, 0, len(opts.ColTTLs))
	if upd != nil {
		replVals = make([]types.Value, len(upd.Values))
		for i, vx := range upd.Values {
			v, verr := vx.Eval(nil, env)
			if verr != nil {
				return TTLChunkResult{}, verr
			}
			replVals[i] = v
		}
	}

	writeFactor := int64(1 + len(t.Def.Indexes) + len(t.Def.Uniques))
	var (
		cands          []ttlCandidate
		readBytes      int64
		estWriteBytes  int64
		heldBytes      int64
		lastPKBytes    []byte
		visitedRows    int
		reachedEnd     = true
		usedIndex      bool
		nextFuture     opt.Val[time.Time]
		oldestOverdue  opt.Val[time.Time]
		afterPK, hasAF = opts.AfterPK.Get()
	)
	evalCandidate := func(old codec.Row, pkBytes []byte, size int) (stop bool, err error) {
		if opts.SkipPKs != nil && opts.SkipPKs[string(pkBytes)] {
			return false, nil
		}
		if opts.OnlyPKs == nil && hasAF && bytes.Compare(pkBytes, afterPK) <= 0 {
			return false, nil
		}
		if visitedRows > 0 && (readBytes+int64(size) > opts.MaxReadBytes || estWriteBytes >= opts.MaxWriteBytes || heldBytes >= account.MemoryMax/2) {
			reachedEnd = false
			return true, nil
		}
		visitedRows++
		readBytes += int64(size)
		lastPKBytes = bytes.Clone(pkBytes)

		cand := ttlCandidate{
			old:  old,
			pk:   bytes.Clone(pkBytes),
			size: size,
		}
		evalOne := func(exprIdx int, isRow bool, colIdx int) error {
			v, eerr := ttlExprs[exprIdx].Eval(old.Values, env)
			if eerr != nil {
				if sr, ok := TTLSkipReasonOf(eerr); ok {
					if !cand.skipReason.IsSome() {
						cand.skipReason = opt.Some(sr)
					}
					return nil
				}
				return eerr
			}
			if v.IsNull() {
				return nil
			}
			d := time.UnixMicro(v.AsTimestamp().Micros()).UTC()
			if d.After(leaderNow) {
				nextFuture = minTimeOpt(nextFuture, d)
				if !opts.ExpireBeforeDeadline {
					return nil
				}
			}
			cand.oldestExpired = minTimeOpt(cand.oldestExpired, d)
			if isRow {
				cand.rowExpired = true
			} else {
				cand.expiredCols = append(cand.expiredCols, colIdx)
			}
			return nil
		}
		if opts.HasRowTTL {
			if err := evalOne(opts.RowExprIdx, true, -1); err != nil {
				return false, err
			}
		}
		for i, ct := range opts.ColTTLs {
			if err := evalOne(ct.ExprIdx, false, i); err != nil {
				return false, err
			}
		}
		if !cand.skipReason.IsSome() && !cand.rowExpired && len(cand.expiredCols) == 0 {
			return false, nil
		}
		rowMem := account.RowMemorySize(size, old.Values)
		if err := acct.Hold(rowMem); err != nil {
			return false, err
		}
		heldBytes += int64(rowMem)
		if !cand.skipReason.IsSome() {
			estWriteBytes += int64(size) * writeFactor
		}
		cands = append(cands, cand)
		return false, nil
	}

	switch {
	case opts.OnlyPKs != nil:
		kt, kerr := codec.KeyTenant(t.Def, tx.Tenant())
		if kerr != nil {
			return TTLChunkResult{}, kerr
		}
		pks := make([]string, 0, len(opts.OnlyPKs))
		for pk := range opts.OnlyPKs {
			pks = append(pks, pk)
		}
		slices.Sort(pks)
		for _, pkStr := range pks {
			pkBytes := []byte(pkStr)
			rowKey, rerr := codec.TableRowKeyFromPK(t.Def.ID, kt, pkBytes)
			if rerr != nil {
				return TTLChunkResult{}, rerr
			}
			val, found, gerr := tx.Get(nil, rowKey)
			if gerr != nil {
				return TTLChunkResult{}, gerr
			}
			if !found {
				continue
			}
			values, rowID, missing, derr := t.DecodeRowWithMissing(rowKey, val)
			if derr != nil {
				return TTLChunkResult{}, derr
			}
			old := codec.NewRow(values, rowKey, rowID, false, nil).WithMissing(missing)
			stop, eerr := evalCandidate(old, pkBytes, len(rowKey)+len(val))
			if eerr != nil {
				return TTLChunkResult{}, eerr
			}
			if stop {
				break
			}
		}
	case scanNode.Bitmap != nil || len(scanNode.Range.Columns) > 0:
		usedIndex = true
		fullScan := *scanNode
		fullScan.Columns = nil
		// When running defect mode, scan the whole key span so rows before
		// deadline are visible.
		if opts.ExpireBeforeDeadline {
			fullScan.Bitmap = nil
			fullScan.Range = plan.Range{Key: catalog.PKKey()}
			usedIndex = false
		}
		err = r.scanner.withKVOnly(hasWriteOnlyColumn(t.Def), func() error {
			return r.scanner.scan(&fullScan, env, nil, func(old codec.Row, size int) (bool, error) {
				_, pkBytes, kerr := codec.RowKeyTenantAndPK(t.Def, &old)
				if kerr != nil {
					return false, kerr
				}
				stop, eerr := evalCandidate(old, pkBytes, size)
				return !stop && eerr == nil, eerr
			})
		})
		if err != nil {
			return TTLChunkResult{}, err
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
				row := cache.Row()
				if opts.HasRowTTL {
					if v, eerr := ttlExprs[opts.RowExprIdx].Eval(row, env); eerr == nil && !v.IsNull() {
						d := time.UnixMicro(v.AsTimestamp().Micros()).UTC()
						if d.After(leaderNow) {
							nextFuture = minTimeOpt(nextFuture, d)
						}
					}
				}
				for _, ct := range opts.ColTTLs {
					if v, eerr := ttlExprs[ct.ExprIdx].Eval(row, env); eerr == nil && !v.IsNull() {
						d := time.UnixMicro(v.AsTimestamp().Micros()).UTC()
						if d.After(leaderNow) {
							nextFuture = minTimeOpt(nextFuture, d)
						}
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
					rowSize := len(key) + len(value)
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
					if err := acct.Pass(ref.size); err != nil {
						return TTLChunkResult{}, err
					}
					curVal, exists, gerr := tx.Get(nil, ref.key)
					if gerr != nil {
						return TTLChunkResult{}, gerr
					}
					if !exists {
						continue
					}
					values, rowID, missing, derr := t.DecodeRowWithMissing(ref.key, curVal)
					if derr != nil {
						return TTLChunkResult{}, derr
					}
					old := codec.NewRow(values, ref.key, rowID, false, nil).WithMissing(missing)
					_, pkBytes, kerr := codec.RowKeyTenantAndPK(t.Def, &old)
					if kerr != nil {
						return TTLChunkResult{}, kerr
					}
					stop, eerr := evalCandidate(old, pkBytes, len(ref.key)+len(curVal))
					if eerr != nil {
						return TTLChunkResult{}, eerr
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
		applied    []TTLAppliedRow
		skipped    []TTLSkippedRow
		wroteTable bool
	)
	for _, cand := range cands {
		if sr, isSkip := cand.skipReason.Get(); isSkip {
			skipped = append(skipped, TTLSkippedRow{PK: cand.pk, Reason: sr, Deadline: cand.oldestExpired})
			oldestOverdue = mergeMinTimeOpt(oldestOverdue, cand.oldestExpired)
			continue
		}
		sp, serr := tx.Savepoint()
		if serr != nil {
			return TTLChunkResult{}, serr
		}
		rowAcct := acct.Scope()
		if cand.rowExpired {
			oldCopy := cand.old
			aerr := rowwrite.Apply(tx, rowAcct, &t, "the row that table TTL deletes", rowwrite.Change{Old: &oldCopy, N: 0})
			rowAcct.Release()
			if aerr != nil {
				sp.Rollback()
				if de, isDB := errors.AsType[*dberr.Error](aerr); isDB && de.Reason() == reasons.TxTooLarge && len(applied) > 0 {
					reachedEnd = false
					lastPKBytes = bytes.Clone(applied[len(applied)-1].PK)
					break
				}
				if sr, ok := TTLSkipReasonOf(aerr); ok {
					skipped = append(skipped, TTLSkippedRow{PK: cand.pk, Reason: sr, Deadline: cand.oldestExpired})
					oldestOverdue = mergeMinTimeOpt(oldestOverdue, cand.oldestExpired)
					continue
				}
				return TTLChunkResult{}, aerr
			}
			sp.Commit()
			wroteTable = true
			applied = append(applied, TTLAppliedRow{
				PK:       cand.pk,
				EstDelta: -int64(len(cand.old.Key()) + len(cand.old.Value())),
				Deleted:  true,
				Deadline: cand.oldestExpired,
			})
			continue
		}

		// Row survives: apply every expired column TTL in a single update,
		// recompute generated columns, and check CHECK/UNIQUE constraints.
		if upd == nil {
			rowAcct.Release()
			sp.Rollback()
			return TTLChunkResult{}, dberr.Internal(errors.New("column TTL expired without an update plan"))
		}
		nextVals := slices.Clone(cand.old.Values)
		for _, colIdx := range cand.expiredCols {
			ct := opts.ColTTLs[colIdx]
			nextVals[ct.Pos] = replVals[ct.SetIdx]
		}
		omit := writeOnlyOmitted(t.Def, cand.old)
		nextRow, eerr := encodeRowOmit(t, nextVals, upd.Generated, omit, env)
		if eerr != nil {
			rowAcct.Release()
			sp.Rollback()
			if sr, ok := TTLSkipReasonOf(eerr); ok {
				skipped = append(skipped, TTLSkippedRow{PK: cand.pk, Reason: sr, Deadline: cand.oldestExpired})
				oldestOverdue = mergeMinTimeOpt(oldestOverdue, cand.oldestExpired)
				continue
			}
			return TTLChunkResult{}, eerr
		}
		publicChanged := !samePublicStoredRow(cand.old.Values, nextRow.Values, t.Def.Columns)
		if !publicChanged && !hasMissingWriteOnlyGen(t.Def, cand.old) {
			// Idempotent no-rewrite: replacement values and generated columns already agree.
			rowAcct.Release()
			sp.Rollback()
			continue
		}
		if cerr := checkRow(upd.Scan.Table, nextRow.Values, env); cerr != nil {
			rowAcct.Release()
			sp.Rollback()
			if sr, ok := TTLSkipReasonOf(cerr); ok {
				skipped = append(skipped, TTLSkippedRow{PK: cand.pk, Reason: sr, Deadline: cand.oldestExpired})
				oldestOverdue = mergeMinTimeOpt(oldestOverdue, cand.oldestExpired)
				continue
			}
			return TTLChunkResult{}, cerr
		}
		oldCopy := cand.old
		nextCopy := nextRow
		if aerr := rowwrite.ApplyRow(tx, rowAcct, &t, "the row that table TTL updates", rowwrite.Change{Old: &oldCopy, New: &nextCopy, N: 0}); aerr != nil {
			rowAcct.Release()
			sp.Rollback()
			if de, isDB := errors.AsType[*dberr.Error](aerr); isDB && de.Reason() == reasons.TxTooLarge && len(applied) > 0 {
				reachedEnd = false
				lastPKBytes = bytes.Clone(applied[len(applied)-1].PK)
				break
			}
			if sr, ok := TTLSkipReasonOf(aerr); ok {
				skipped = append(skipped, TTLSkippedRow{PK: cand.pk, Reason: sr, Deadline: cand.oldestExpired})
				oldestOverdue = mergeMinTimeOpt(oldestOverdue, cand.oldestExpired)
				continue
			}
			return TTLChunkResult{}, aerr
		}
		rowAcct.Release()
		sp.Commit()
		wroteTable = true
		var cleared []string
		for _, colIdx := range cand.expiredCols {
			ct := opts.ColTTLs[colIdx]
			if !types.SameStoredValue(cand.old.Values[ct.Pos], nextRow.Values[ct.Pos]) {
				cleared = append(cleared, ct.Name)
			}
		}
		delta := int64(len(nextRow.Key())+len(nextRow.Value())) - int64(len(cand.old.Key())+len(cand.old.Value()))
		applied = append(applied, TTLAppliedRow{
			PK:          cand.pk,
			EstDelta:    delta,
			ClearedCols: cleared,
			Deadline:    cand.oldestExpired,
		})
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
// after leaderNow returned by sel (planned with ORDER BY ... LIMIT 1) on tx.
func EvalTTLFutureDeadline(tx Txn, acct *account.Statement, sel *plan.Select, selParams *bind.ParamValues, lead Leader, leaderNow time.Time) (res opt.Val[time.Time], retErr error) {
	r, env := newRun(Transactional(tx), tx, acct, sel, selParams, lead)
	defer func() {
		if cerr := r.cursors.close(); cerr != nil {
			retErr = errors.Join(retErr, cerr)
		}
	}()
	env.Now = leaderNow.Truncate(time.Microsecond)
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
			if d.After(env.Now) {
				best = minTimeOpt(best, d)
			}
		}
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
