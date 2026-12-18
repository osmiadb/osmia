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
	// tx is the Reader whose Scan reads through the cursor c, or nil before
	// the first read.
	tx access.Reader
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

// cursorTxn is the ReadContext whose reads of ranges read through the cursor c. c
// reads one range at a time: a read of a range inside the fn of a read
// through c, as a page of a link reads its target for each group of its
// index, reads through the ReadContext.
type cursorTxn struct {
	ReadContext
	c txn.ReadCursor
	// busy is true while a read through c runs.
	busy bool
}

// Scan records the read of the range from lower up to upper, as the Scan of
// the ReadContext does, and calls fn with each key of the range and its value, as
// LookupRange does.
func (t *cursorTxn) Scan(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	if err := t.RecordReadRange(src, lower, upper); err != nil {
		return err
	}
	return t.LookupRange(lower, upper, fn)
}

// ScanReverse records the read of the range, as Scan does, and calls fn with
// each key of the range and its value in reverse key order, as
// LookupRangeReverse does.
func (t *cursorTxn) ScanReverse(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	if err := t.RecordReadRange(src, lower, upper); err != nil {
		return err
	}
	return t.LookupRangeReverse(lower, upper, fn)
}

// LookupRange calls fn with each key from lower up to upper and its value,
// through the cursor, or through the ReadContext inside a read through the cursor,
// and records no read.
func (t *cursorTxn) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	if t.busy {
		return t.ReadContext.LookupRange(lower, upper, fn)
	}
	t.busy = true
	defer t.idle()
	return t.c.LookupRange(lower, upper, fn)
}

// LookupRangeReverse calls fn with each key from lower up to upper and its
// value, in reverse key order, as LookupRange does.
func (t *cursorTxn) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	if t.busy {
		return t.ReadContext.LookupRangeReverse(lower, upper, fn)
	}
	t.busy = true
	defer t.idle()
	return t.c.LookupRangeReverse(lower, upper, fn)
}

// idle ends a read through the cursor.
func (t *cursorTxn) idle() { t.busy = false }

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

// reader returns the Reader through which the read that claimed c reads: the
// cursor, which the first read opens, or the ReadContext of the statement when c is
// nil.
func (r *run) reader(c *cursor) (access.Reader, error) {
	if c == nil {
		return r.tx, nil
	}
	if c.tx == nil {
		tc, err := r.tx.Cursor()
		if err != nil {
			return nil, err
		}
		c.c, c.tx = tc, &cursorTxn{ReadContext: r.tx, c: tc}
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
