package access

import (
	"bytes"
	"errors"
	"fmt"
	"math"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
)

// ScanChunkVisitResult is the sealed outcome returned by the row visitor of
// ScanChunk: ScanChunkAccept advances the chunk cursor and adds write and
// held-memory byte deltas, while ScanChunkStopBefore stops immediately before
// the row without advancing VisitedRows or LastPK.
//
//sumtype:decl
type ScanChunkVisitResult interface {
	scanChunkVisitResult()
}

// ScanChunkAccept accepts the visited row, advancing VisitedRows and LastPK
// and adding WriteBytes and HeldBytes to the chunk budgets.
type ScanChunkAccept struct {
	WriteBytes int64
	HeldBytes  int64
}

func (ScanChunkAccept) scanChunkVisitResult() {}

// ScanChunkStopBefore stops the chunk immediately before the current row
// without advancing VisitedRows or LastPK so the next chunk resumes at that
// row. Callers must not return ScanChunkStopBefore for the first visited row
// of a chunk.
type ScanChunkStopBefore struct{}

func (ScanChunkStopBefore) scanChunkVisitResult() {}

// ScanChunkConfig configures one stateless bounded chunk scan over the
// primary-key rows selected by KeySet.
//
// Invariants:
//   - KeySet holds the remaining spans to scan; callers resuming after a prior
//     chunk advance KeySet via KeySet.ResumeAfter(codec.KeyAfter(lastRowKey)),
//     never with raw primary-key bytes or lastRowKey itself.
//   - Source, LookupRange, Get, and Account are non-nil.
//   - MaxRows and SubBatchCap, when present, are positive.
//   - The first non-phantom row of a chunk is always passed to visit
//     regardless of MaxReadBytes, MaxWriteBytes, MaxHeldBytes,
//     MinStatementMemory, or ReadRecordReserve.
//   - CountScanBytes charges logical scanned bytes from Get to Account when
//     true and skips AddScanBytes when false.
//
//exhaustruct:enforce
type ScanChunkConfig struct {
	Source             source.ScanSource
	LookupRange        func(lower, upper []byte, fn func(key, value []byte) error) error
	Get                func(src catalog.ReadSource, key []byte) (value []byte, found bool, err error)
	Account            *account.Statement
	Table              codec.Table
	KeySet             scanplan.KeySet
	Need               codec.Need
	MaxRows            opt.Val[int]
	SubBatchCap        opt.Val[int]
	MaxReadBytes       int64
	MaxWriteBytes      int64
	MaxHeldBytes       opt.Val[int64]
	MinStatementMemory opt.Val[int64]
	ReadRecordReserve  opt.Val[int64]
	CountScanBytes     bool
}

// ScanChunkResult reports the outcome of one ScanChunk call.
//
// LastPK and FailedPK are freshly cloned primary-key byte slices unaliased
// from cursor buffers and visitor slices.
type ScanChunkResult struct {
	VisitedRows int
	LastPK      opt.Val[[]byte]
	FailedPK    opt.Val[[]byte]
	ReachedEnd  bool
}

var errChunkScanDone = errors.New("chunk scan limit reached")

// ScanChunk scans at most one bounded chunk of primary-key row entries from
// cfg.KeySet in ascending key order.
//
// For each yielded span, ScanChunk collects a sub-batch of candidate keys via
// cfg.LookupRange (bounded by cfg.MaxRows, cfg.SubBatchCap, and
// cfg.MaxReadBytes after at least one row), checks pre-visit stop budgets when
// VisitedRows > 0, charges cfg.Account.Pass with the candidate's physical key
// and value bytes, reads and records the point OCC read via cfg.Get(nil, key)
// (skipping keys deleted since LookupRange), optionally charges
// cfg.Account.AddScanBytes, decodes the row with DecodeKVRow and cfg.Need, and
// invokes visit with the decoded row, primary-key bytes, and counted row size.
//
// VisitedRows and LastPK advance only when visit returns ScanChunkAccept. On
// ScanChunkStopBefore, ScanChunk stops immediately with ReachedEnd false and
// without advancing VisitedRows or LastPK. Returning ReachedEnd false without
// advancing LastPK is reported as an internal error.
//
// On error, VisitedRows, LastPK, and FailedPK reflect the last accepted row
// and the candidate row being processed when the failure occurred (cleared
// when a phantom absent row is skipped).
func ScanChunk(cfg ScanChunkConfig, visit func(old codec.KVRow, pkBytes []byte, size int) (ScanChunkVisitResult, error)) (ScanChunkResult, error) {
	if cfg.Source == nil || cfg.LookupRange == nil || cfg.Get == nil || cfg.Account == nil || visit == nil {
		return ScanChunkResult{}, dberr.Internal(errors.New("chunk scan: required callback or account is nil"))
	}
	if maxRows, has := cfg.MaxRows.Get(); has && maxRows <= 0 {
		return ScanChunkResult{}, fmt.Errorf("chunk scan: max rows %d must be positive", maxRows)
	}
	if subCap, has := cfg.SubBatchCap.Get(); has && subCap <= 0 {
		return ScanChunkResult{}, fmt.Errorf("chunk scan: sub-batch cap %d must be positive", subCap)
	}
	if cfg.KeySet.IsEmpty() {
		return ScanChunkResult{ReachedEnd: true}, nil
	}

	var (
		visitedRows      int
		visitedReadBytes int64
		writeBytes       int64
		heldBytes        int64
		lastPKBytes      []byte
		failedPK         opt.Val[[]byte]
		reachedEnd       = true
	)
	limitHit := func() bool {
		if writeBytes >= cfg.MaxWriteBytes {
			return true
		}
		if maxHeld, has := cfg.MaxHeldBytes.Get(); has && heldBytes >= maxHeld {
			return true
		}
		if minMem, has := cfg.MinStatementMemory.Get(); has && cfg.Account.Available() <= minMem {
			return true
		}
		if reserve, has := cfg.ReadRecordReserve.Get(); has && cfg.Source.RemainingReadRecord() <= reserve {
			return true
		}
		return false
	}
	budgetExhausted := func() bool {
		if maxRows, has := cfg.MaxRows.Get(); has && visitedRows >= maxRows {
			return true
		}
		return visitedRows > 0 && limitHit()
	}
	preVisitBudgetExhausted := func(nextRowBytes int64) bool {
		if visitedRows == 0 {
			return false
		}
		if maxRows, has := cfg.MaxRows.Get(); has && visitedRows >= maxRows {
			return true
		}
		if visitedReadBytes+nextRowBytes > cfg.MaxReadBytes {
			return true
		}
		return limitHit()
	}

	type candidateRow struct {
		key      []byte
		size     int64
		physSize int64
	}
	eachErr := cfg.KeySet.Each(false, func(sp keyspace.Span) error {
		if err := cfg.Account.Pass(0); err != nil {
			return err
		}
		if budgetExhausted() {
			reachedEnd = false
			return errChunkScanDone
		}
		curStart := sp.Start
		for {
			batchLimit := math.MaxInt
			if maxRows, has := cfg.MaxRows.Get(); has {
				batchLimit = maxRows - visitedRows
			}
			if subCap, has := cfg.SubBatchCap.Get(); has {
				batchLimit = min(batchLimit, subCap)
			}
			var (
				batch      []candidateRow
				batchBytes int64
				batchFull  bool
			)
			scanErr := cfg.LookupRange(curStart, sp.End, func(key, value []byte) error {
				rowSize := rowvalue.CountedSize(key, value)
				if len(batch) >= batchLimit || ((visitedRows+len(batch)) > 0 && visitedReadBytes+batchBytes+rowSize > cfg.MaxReadBytes) {
					batchFull = true
					return errChunkScanDone
				}
				batch = append(batch, candidateRow{
					key:      bytes.Clone(key),
					size:     rowSize,
					physSize: int64(len(key) + len(value)),
				})
				batchBytes += rowSize
				return nil
			})
			if scanErr != nil && !errors.Is(scanErr, errChunkScanDone) {
				return scanErr
			}
			if len(batch) == 0 {
				if batchFull {
					reachedEnd = false
					return errChunkScanDone
				}
				return nil
			}
			for _, cand := range batch {
				if preVisitBudgetExhausted(cand.size) {
					reachedEnd = false
					return errChunkScanDone
				}
				if _, _, pkPrefix, perr := tablekey.DecodeTableRowPrefix(cand.key, cfg.Table.Def.TenantTypeID()); perr == nil {
					failedPK = opt.Some(bytes.Clone(pkPrefix))
				}
				if err := cfg.Account.Pass(int(cand.physSize)); err != nil {
					return err
				}
				// Record a point read on each visited row so concurrent writes
				// inside the scanned chunk boundary abort and retry rather than
				// silently missing a row whose predicate changes concurrently.
				curVal, exists, gerr := cfg.Get(nil, cand.key)
				if gerr != nil {
					return gerr
				}
				if !exists {
					failedPK = opt.None[[]byte]()
					continue
				}
				actualSize := rowvalue.CountedSize(cand.key, curVal)
				if cfg.CountScanBytes {
					cfg.Account.AddScanBytes(uint64(actualSize))
				}
				old, derr := DecodeKVRow(cfg.Source, cfg.Account, cfg.Table, cand.key, curVal, cfg.Need)
				if derr != nil {
					return derr
				}
				row := old.Row()
				_, pkBytes, kerr := codec.RowKeyTenantAndPK(cfg.Table.Def, &row)
				if kerr != nil {
					return kerr
				}
				pkClone := bytes.Clone(pkBytes)
				failedPK = opt.Some(pkClone)
				vr, verr := visit(old, pkBytes, int(actualSize))
				if verr != nil {
					return verr
				}
				switch v := vr.(type) {
				case ScanChunkAccept:
					visitedRows++
					visitedReadBytes += actualSize
					writeBytes += v.WriteBytes
					heldBytes += v.HeldBytes
					lastPKBytes = pkClone
					failedPK = opt.None[[]byte]()
				case ScanChunkStopBefore:
					failedPK = opt.None[[]byte]()
					reachedEnd = false
					return errChunkScanDone
				case nil:
					return dberr.Internal(errors.New("chunk scan: visitor returned nil result"))
				default:
					return dberr.Internal(fmt.Errorf("chunk scan: visitor returned unsupported result %T", vr))
				}
			}
			if !batchFull {
				return nil
			}
			if budgetExhausted() {
				reachedEnd = false
				return errChunkScanDone
			}
			curStart = codec.KeyAfter(batch[len(batch)-1].key)
		}
	})
	var lastPK opt.Val[[]byte]
	if lastPKBytes != nil {
		lastPK = opt.Some(lastPKBytes)
	}
	if eachErr != nil && !errors.Is(eachErr, errChunkScanDone) {
		return ScanChunkResult{
			VisitedRows: visitedRows,
			LastPK:      lastPK,
			FailedPK:    failedPK,
			ReachedEnd:  false,
		}, eachErr
	}
	if !reachedEnd && lastPKBytes == nil {
		return ScanChunkResult{}, dberr.Internal(errors.New("chunk scan stopped before reaching end without advancing cursor"))
	}
	return ScanChunkResult{
		VisitedRows: visitedRows,
		LastPK:      lastPK,
		FailedPK:    opt.None[[]byte](),
		ReachedEnd:  reachedEnd,
	}, nil
}
