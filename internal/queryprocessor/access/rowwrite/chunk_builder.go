package rowwrite

import (
	"errors"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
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

func (b ChunkBuilder) checkFence(def *catalog.Table) error {
	if def == nil || b.Expected.Paused {
		return ErrChunkFenceChanged
	}
	for _, p := range def.PendingDDL {
		if p != nil && p.DDLHeader() == b.Expected {
			return nil
		}
	}
	return ErrChunkFenceChanged
}

// Rows aborts immediately with ErrChunkFenceChanged when the table's pending
// DDL fence no longer matches Expected, and otherwise delegates to Builder.
func (b ChunkBuilder) Rows(r txn.Rows, def *catalog.Table, changes []txn.RowChange, before func([]byte) ([]byte, bool, error), w txn.RowWriter) error {
	if err := b.checkFence(def); err != nil {
		return err
	}
	return b.Builder.Rows(r, def, changes, before, w)
}

// Truncation aborts immediately with ErrChunkFenceChanged when the table's
// pending DDL fence no longer matches Expected, and otherwise delegates to
// Builder.
func (b ChunkBuilder) Truncation(old, def *catalog.Table) error {
	if err := b.checkFence(def); err != nil {
		return err
	}
	return b.Builder.Truncation(old, def)
}
