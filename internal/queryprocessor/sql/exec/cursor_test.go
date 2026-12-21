package exec

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// reentryCursor is a ReadCursor that fails a read that starts inside the fn
// of another of its reads, and gives the key "c" to each read.
type reentryCursor struct {
	busy  bool
	reads []string
}

func (c *reentryCursor) read(name string, fn func(key, value []byte) error) error {
	if c.busy {
		return fmt.Errorf("%s starts inside a read of the cursor", name)
	}
	c.busy = true
	defer func() { c.busy = false }()
	c.reads = append(c.reads, name)
	return fn([]byte("c"), nil)
}

func (c *reentryCursor) LookupRange(_, _ []byte, fn func(key, value []byte) error) error {
	return c.read("LookupRange", fn)
}

func (c *reentryCursor) LookupRangeReverse(_, _ []byte, fn func(key, value []byte) error) error {
	return c.read("LookupRangeReverse", fn)
}

func (c *reentryCursor) Close() error { return nil }

// lookupTxn is a Txn whose reads of ranges give the key "t", and which
// counts the ranges that it records.
type lookupTxn struct {
	Txn
	recorded int
}

func (t *lookupTxn) LookupRange(_, _ []byte, fn func(key, value []byte) error) error {
	return fn([]byte("t"), nil)
}

func (t *lookupTxn) LookupRangeReverse(_, _ []byte, fn func(key, value []byte) error) error {
	return fn([]byte("t"), nil)
}

func (t *lookupTxn) RecordReadRange(catalog.ReadSource, []byte, []byte) error {
	t.recorded++
	return nil
}

// lookupSnap is a SnapshotReader whose reads of ranges give the key "s".
type lookupSnap struct {
	source.SnapshotReader
}

func (lookupSnap) SnapshotLookupRange(_, _ []byte, fn func(key, value []byte) error) error {
	return fn([]byte("s"), nil)
}

func (lookupSnap) SnapshotLookupRangeReverse(_, _ []byte, fn func(key, value []byte) error) error {
	return fn([]byte("s"), nil)
}

// A read of a range inside the fn of a read through the cursor of a
// cursorOverlay reads through the overlay: the cursor reads one range at a
// time. The read after them reads through the cursor again, also after an
// error.
func TestCursorTxnReadsARangeInsideAReadThroughTheTxn(t *testing.T) {
	type read func(tx *cursorOverlay, fn func(key, value []byte) error) error
	reads := map[string]read{
		"LookupRange": func(tx *cursorOverlay, fn func(key, value []byte) error) error {
			return tx.LookupRange(nil, nil, fn)
		},
		"LookupRangeReverse": func(tx *cursorOverlay, fn func(key, value []byte) error) error {
			return tx.LookupRangeReverse(nil, nil, fn)
		},
	}
	names := []string{"LookupRange", "LookupRangeReverse"}
	errStop := errors.New("stop")
	for _, outer := range names {
		for _, inner := range names {
			for _, fail := range []bool{false, true} {
				c := &reentryCursor{}
				base := &lookupTxn{}
				tx := &cursorOverlay{OverlayReader: base, c: c}
				var keys []string
				collect := func(key, _ []byte) error {
					keys = append(keys, string(key))
					return nil
				}
				err := reads[outer](tx, func(key, _ []byte) error {
					keys = append(keys, string(key))
					if err := reads[inner](tx, collect); err != nil {
						return err
					}
					if fail {
						return errStop
					}
					return nil
				})
				if fail && !errors.Is(err, errStop) || !fail && err != nil {
					t.Fatalf("%s inside %s (fail %v): %v", inner, outer, fail, err)
				}
				if err := reads[inner](tx, collect); err != nil {
					t.Fatalf("%s after %s (fail %v): %v", inner, outer, fail, err)
				}
				if want := []string{"c", "t", "c"}; !slices.Equal(keys, want) {
					t.Errorf("%s inside %s, then %s (fail %v) read the keys %v, want %v", inner, outer, inner, fail, keys, want)
				}
				if len(c.reads) != 2 {
					t.Errorf("%s inside %s, then %s (fail %v) read %v through the cursor, want 2 reads", inner, outer, inner, fail, c.reads)
				}
				if base.recorded != 0 {
					t.Errorf("%s inside %s, then %s (fail %v) recorded %d ranges, want 0", inner, outer, inner, fail, base.recorded)
				}
			}
		}
	}
}

// A read of a range inside the fn of a read through the cursor of a
// cursorSnapshot reads through the SnapshotReader: the cursor reads one range
// at a time. The read after them reads through the cursor again, also after
// an error.
func TestCursorSnapshotReadsARangeInsideAReadThroughTheSnapshot(t *testing.T) {
	type read func(s *cursorSnapshot, fn func(key, value []byte) error) error
	reads := map[string]read{
		"SnapshotLookupRange": func(s *cursorSnapshot, fn func(key, value []byte) error) error {
			return s.SnapshotLookupRange(nil, nil, fn)
		},
		"SnapshotLookupRangeReverse": func(s *cursorSnapshot, fn func(key, value []byte) error) error {
			return s.SnapshotLookupRangeReverse(nil, nil, fn)
		},
	}
	names := []string{"SnapshotLookupRange", "SnapshotLookupRangeReverse"}
	errStop := errors.New("stop")
	for _, outer := range names {
		for _, inner := range names {
			for _, fail := range []bool{false, true} {
				c := &reentryCursor{}
				s := &cursorSnapshot{SnapshotReader: lookupSnap{}, c: c}
				var keys []string
				collect := func(key, _ []byte) error {
					keys = append(keys, string(key))
					return nil
				}
				err := reads[outer](s, func(key, _ []byte) error {
					keys = append(keys, string(key))
					if err := reads[inner](s, collect); err != nil {
						return err
					}
					if fail {
						return errStop
					}
					return nil
				})
				if fail && !errors.Is(err, errStop) || !fail && err != nil {
					t.Fatalf("%s inside %s (fail %v): %v", inner, outer, fail, err)
				}
				if err := reads[inner](s, collect); err != nil {
					t.Fatalf("%s after %s (fail %v): %v", inner, outer, fail, err)
				}
				if want := []string{"c", "s", "c"}; !slices.Equal(keys, want) {
					t.Errorf("%s inside %s, then %s (fail %v) read the keys %v, want %v", inner, outer, inner, fail, keys, want)
				}
				if len(c.reads) != 2 {
					t.Errorf("%s inside %s, then %s (fail %v) read %v through the cursor, want 2 reads", inner, outer, inner, fail, c.reads)
				}
			}
		}
	}
}
