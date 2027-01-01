package rowwrite

import (
	"bytes"
	"errors"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// ErrChunkFenceChanged is returned by ChunkBuilder on BuildAgain whenever the
// target table was dropped, Expected.Paused is true, or no PendingDDL entry on
// the table matches Expected (JobID, StopSeq, Stage, Paused: false).
var ErrChunkFenceChanged = errors.New("the pending DDL stop fence of the table changed")

// ChunkBuilder wraps Builder with a data-shard stop fence for background DDL
// backfill chunk commits.
type ChunkBuilder struct {
	Builder
	Expected catalog.PendingDDLHeader
}

var _ txn.Builder = ChunkBuilder{}

// CheckChunkFence returns ErrChunkFenceChanged when def is nil,
// expected.Paused is true, or no PendingDDL entry on def matches expected.
func CheckChunkFence(def *catalog.Table, expected catalog.PendingDDLHeader) error {
	if def == nil || expected.Paused {
		return ErrChunkFenceChanged
	}
	for _, p := range def.PendingDDL {
		if p != nil && p.DDLHeader() == expected {
			return nil
		}
	}
	return ErrChunkFenceChanged
}

// Rows aborts immediately with ErrChunkFenceChanged when the table's pending
// DDL fence no longer matches Expected, and otherwise delegates to Builder.
func (b ChunkBuilder) Rows(r txn.Rows, def *catalog.Table, changes []txn.RowChange, before func([]byte) ([]byte, bool, error), w txn.RowWriter) error {
	if err := CheckChunkFence(def, b.Expected); err != nil {
		return err
	}
	return b.Builder.Rows(r, def, changes, before, w)
}

// Truncation aborts immediately with ErrChunkFenceChanged when the table's
// pending DDL fence no longer matches Expected, and otherwise delegates to
// Builder.
func (b ChunkBuilder) Truncation(old, def *catalog.Table) error {
	if err := CheckChunkFence(def, b.Expected); err != nil {
		return err
	}
	return b.Builder.Truncation(old, def)
}

// RowRef returns the txn.Rows association for a backfill rewrite of rowKey in ct.
func RowRef(ct *codec.Table, rowKey []byte) txn.Rows {
	return &rows{t: ct, from: rowKey}
}

// WriteBackfillIndexRow writes the backfill entries of one scanned row for the
// single-column bitmap index spec into tx. For a SHARED table row with
// oldRowID == 0, it allocates a monotonic row ID via tx.TakeRowID, rewrites
// rowKey with the prepended row ID through tx.PutRow (so ChunkBuilder guards
// BuildAgain), and sets rewroteRow to true. For a SHARED table row with
// oldRowID != 0, it restores RowIdMapKey when absent or mismatched. It checks
// each forward index key against codec.KeyMaxBytes using lastBitmapChunk
// before writing any key or allocating any row ID.
func WriteBackfillIndexRow(tx TableWriter, get func([]byte) ([]byte, bool, error), ct *codec.Table, spec codec.BitmapIndexSpec, rowKey, rawVal []byte, values []types.Value, oldRowID ids.RowID, kt keyspace.Tenant, pkBytes []byte, which dberr.Msg) (rewroteRow bool, writeBytes int, err error) {
	enc, err := spec.Encode(values)
	if err != nil {
		return false, 0, err
	}
	tableID := ct.Def.ID
	for _, encVal := range enc.FwdVals {
		maxKey, err := tablekey.BitmapForwardKeyEncoded(tableID, spec.ID, kt, encVal, lastBitmapChunk)
		if err != nil {
			return false, 0, err
		}
		if err := codec.CheckBitmapKeySize(*ct, spec.What, maxKey, which); err != nil {
			return false, 0, err
		}
	}
	rowID := oldRowID
	if rowID == 0 {
		allocated, err := tx.TakeRowID(tableID, kt)
		if err != nil {
			return false, 0, err
		}
		rowID = ids.RowID(allocated)
		newVal := codec.PrependRowID(rawVal, rowID)
		if err := tx.PutRow(rowKey, newVal, &rows{t: ct, from: rowKey}); err != nil {
			return false, 0, err
		}
		rewroteRow = true
		writeBytes += int(account.WriteSize(rowKey, newVal))
	}
	if ct.Def.Shared {
		mapKey, err := tablekey.RowIdMapKey(tableID, kt, rowID)
		if err != nil {
			return false, 0, err
		}
		writeMap := oldRowID == 0
		if !writeMap {
			existing, found, gerr := get(mapKey)
			if gerr != nil {
				return false, 0, gerr
			}
			writeMap = !found || !bytes.Equal(existing, pkBytes)
		}
		if writeMap {
			if err := tx.Put(mapKey, bytes.Clone(pkBytes)); err != nil {
				return false, 0, err
			}
			writeBytes += len(mapKey) + len(pkBytes)
		}
	}
	chunkID := tablekey.BitmapChunkID(rowID)
	offset := tablekey.BitmapChunkOffset(rowID)
	for _, encVal := range enc.FwdVals {
		fwdKey, err := tablekey.BitmapForwardKeyEncoded(tableID, spec.ID, kt, encVal, chunkID)
		if err != nil {
			return false, 0, err
		}
		if err := tx.SetBitmapBit(fwdKey, offset); err != nil {
			return false, 0, err
		}
		writeBytes += len(fwdKey)
	}
	revKey, err := tablekey.BitmapReverseKey(tableID, spec.ID, kt, rowID)
	if err != nil {
		return false, 0, err
	}
	if err := tx.Put(revKey, enc.RevVal); err != nil {
		return false, 0, err
	}
	writeBytes += len(revKey) + len(enc.RevVal)
	return rewroteRow, writeBytes, nil
}

// WriteBackfillColumnRow writes one column-backfill row rewrite through
// changeWriter so out-of-line row_cell entries stay paired with table_row.
// It returns the counted write bytes charged toward BackfillTargetWriteBytes.
func WriteBackfillColumnRow(tx TableWriter, ct *codec.Table, old codec.KVRow, next CheckedRow) (int, error) {
	if !next.valid {
		return 0, dberr.Internal(errors.New("write backfill column row with unvalidated checked row"))
	}
	cw, err := newChangeWriter(tx, nil, ct, nil)
	if err != nil {
		return 0, err
	}
	ops, err := cw.cells(Change{Old: opt.Some(old), New: opt.Some(next)}, tableWriterLookup{w: tx}, nil, nil)
	if err != nil {
		return 0, err
	}
	raw := next.Value()
	if catalog.HasRowIDs(ct.Def) {
		raw = codec.PrependRowID(raw, old.RowID())
	}
	if err := tx.PutRow(next.Key(), raw, &rows{t: ct, from: next.Key()}); err != nil {
		return 0, err
	}
	if err := cw.removeCellOps(ops); err != nil {
		return 0, err
	}
	if err := cw.addCellOps(ops); err != nil {
		return 0, err
	}
	return int(account.WriteSize(next.Key(), raw)), nil
}

// WriteBackfillUniqueRow writes the unique constraint backfill entry of one
// scanned row for u into tx. It checks the encoded key against
// codec.KeyMaxBytes before reading or writing. For a row with any NULL column
// in u, it skips the duplicate check and writes the entry only when absent.
// Otherwise it scans the tuple value span for entries of other primary keys
// (returning UNIQUE_VIOLATION if one exists) and skips Put when this row's own
// entry is already present.
func WriteBackfillUniqueRow(tx TableWriter, get func([]byte) ([]byte, bool, error), ct *codec.Table, u catalog.Unique, rowValues []types.Value, which dberr.Msg) (writeBytes int, err error) {
	s, err := uniqueEntries(ct.Def, u)
	if err != nil {
		return 0, err
	}
	er, err := codec.EntryRowOf(*ct, rowValues)
	if err != nil {
		return 0, err
	}
	es, err := s.entries(er, nil, nil)
	if err != nil {
		return 0, err
	}
	e := es[0]
	if err := s.checkSize(*ct, e, which); err != nil {
		return 0, err
	}
	hasNull := false
	for _, v := range e.values {
		if v.IsNull() {
			hasNull = true
			break
		}
	}
	alreadyPresent := false
	if hasNull {
		_, alreadyPresent, err = get(e.key)
		if err != nil {
			return 0, err
		}
	} else {
		span, err := tablekey.UniqueEntryValuesSpan(ct.Def.ID, u.ID, e.kt, e.values)
		if err != nil {
			return 0, err
		}
		err = tx.Scan(nil, span.Start, span.End, func(key, _ []byte) error {
			if bytes.Equal(key, e.key) {
				alreadyPresent = true
				return nil
			}
			return errDuplicateEntry
		})
		if errors.Is(err, errDuplicateEntry) {
			return 0, uniqueViolation(*ct, u)
		}
		if err != nil {
			return 0, err
		}
	}
	if alreadyPresent {
		return 0, nil
	}
	if err := tx.Put(e.key, nil); err != nil {
		return 0, err
	}
	return len(e.key), nil
}
