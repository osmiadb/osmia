package exec

import (
	"errors"

	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A statement reads the ranges of each scan and of each path through a
// cursor of its own, which the statement keeps until it ends: a scan of a
// subquery, of an item of a join after the first, and a path run once for
// each outer row, and the cursor keeps the blocks that it read between the
// runs. The outer rows of a page in the order of a key name the related
// rows in the order of their keys too, so the runs read them in one
// forward pass. A cursor reads as the transaction reads, so the rows, the
// read ranges, and the working memory of each run are those of a read
// without it.

// cursor is the cursor of one scan or path of a statement, which the first
// read of the scan or the path opens, and the slices in which the reads of
// a scan build their ranges.
type cursor struct {
	// tx is the ScanSource whose scans read through the cursor c, or nil
	// before the first read.
	tx access.ScanSource
	c  txn.ReadCursor
	// ranges holds the slices of the ranges of a read of a scan. A read
	// reuses the slices of the read before it.
	ranges rangeBuffer
	// busy is true while a read of the scan or the path runs. A read of the
	// same scan or path inside it, such as a scan of the query of a WITH
	// that a join reads twice, reads without the cursor, and builds its
	// ranges in slices of its own.
	busy bool
}

// cursorSnapshot is a SnapshotReader whose range reads use the cursor c.
// A re-entrant read inside the callback falls back to SnapshotReader.
type cursorSnapshot struct {
	access.SnapshotReader
	c    txn.ReadCursor
	busy bool
}

func (s *cursorSnapshot) SnapshotLookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	if s.busy {
		return s.SnapshotReader.SnapshotLookupRange(lower, upper, fn)
	}
	s.busy = true
	defer s.idle()
	return s.c.LookupRange(lower, upper, fn)
}

func (s *cursorSnapshot) SnapshotLookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	if s.busy {
		return s.SnapshotReader.SnapshotLookupRangeReverse(lower, upper, fn)
	}
	s.busy = true
	defer s.idle()
	return s.c.LookupRangeReverse(lower, upper, fn)
}

func (s *cursorSnapshot) idle() { s.busy = false }

// cursorOverlay is an OverlayReader whose range reads use the cursor c.
// A re-entrant read inside the callback falls back to OverlayReader.
type cursorOverlay struct {
	access.OverlayReader
	occ  access.OCCRecorder
	c    txn.ReadCursor
	busy bool
}

func (t *cursorOverlay) Scan(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	if err := t.occ.RecordReadRange(src, lower, upper); err != nil {
		return err
	}
	return t.LookupRange(lower, upper, fn)
}

func (t *cursorOverlay) ScanReverse(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	if err := t.occ.RecordReadRange(src, lower, upper); err != nil {
		return err
	}
	return t.LookupRangeReverse(lower, upper, fn)
}

func (t *cursorOverlay) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	if t.busy {
		return t.OverlayReader.LookupRange(lower, upper, fn)
	}
	t.busy = true
	defer t.idle()
	return t.c.LookupRange(lower, upper, fn)
}

func (t *cursorOverlay) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	if t.busy {
		return t.OverlayReader.LookupRangeReverse(lower, upper, fn)
	}
	t.busy = true
	defer t.idle()
	return t.c.LookupRangeReverse(lower, upper, fn)
}

func (t *cursorOverlay) idle() { t.busy = false }

// CursorKey names a cursor in the cursors of a statement: the cursor of a
// scan, scanCursor, or of a path, pathCursor. Each is a comparable value.
type CursorKey interface{ cursorKey() }

// scanCursor is the key of the cursor of the scan s.
type scanCursor struct{ s *plan.Scan }

// pathCursor is the key of the cursor of the path with an Index.
type pathCursor int

func (scanCursor) cursorKey() {}
func (pathCursor) cursorKey() {}

// claim starts a read of the scan or the path key, and returns its cursor,
// or nil when a read of key runs: the read inside it reads without the
// cursor. release ends the read.
func (r *run) claim(key CursorKey) *cursor {
	c := r.cursors[key]
	switch {
	case c == nil:
		c = &cursor{}
		r.cursors[key] = c
	case c.busy:
		return nil
	}
	c.busy = true
	return c
}

// release ends the read that claimed c, which is nil for a read without a
// cursor: c keeps no value of the ranges of the read.
func (c *cursor) release() {
	if c != nil {
		c.ranges.reset()
		c.busy = false
	}
}

// reader returns the ScanSource through which the read that claimed c reads:
// the cursor, which the first read opens, or the ReadContext of the statement
// when c is nil.
func (r *run) reader(c *cursor) (access.ScanSource, error) {
	if c == nil {
		return r.tx.scanSource(), nil
	}
	if c.tx == nil {
		tc, err := r.tx.Cursor()
		if err != nil {
			return nil, err
		}
		c.c, c.tx = tc, r.tx.cursorScanSource(tc)
	}
	return c.tx, nil
}

// closeCursors closes the cursors of the statement of r, and returns the
// first error of a close.
func (r *run) closeCursors() error {
	var errs []error
	for key, c := range r.cursors {
		if c.c != nil {
			errs = append(errs, c.c.Close())
		}
		delete(r.cursors, key)
	}
	return errors.Join(errs...)
}

// rangeBuffer holds the slices in which values builds the ranges of a scan:
// the columns, the lists of the values of their conditions of equality, and
// those values. A read of the scan reuses them, unless they grew over
// rangeBufferValues values: they are not in the working memory of the
// statement after the read.
type rangeBuffer struct {
	columns []access.Column
	equal   [][]types.Value
	values  []types.Value
}

// rangeBufferValues is the most values for which a rangeBuffer keeps its
// slices for the next read.
const rangeBufferValues = 64

// reset empties b for the next read.
func (b *rangeBuffer) reset() {
	if cap(b.values) > rangeBufferValues {
		*b = rangeBuffer{}
		return
	}
	clear(b.columns)
	clear(b.equal)
	clear(b.values)
	b.columns, b.equal, b.values = b.columns[:0], b.equal[:0], b.values[:0]
}
