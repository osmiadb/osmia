// Package trackedbm pairs a RoaringBitmap with its exact ByteSize charge in a
// statement memory account.
//
// Invariant: charged always equals the number of bytes held in acct for bm.
// Every mutator synchronizes the charge with acct automatically; call Release
// when done to return the charge.
package trackedbm

import (
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
)

// Bitmap pairs a RoaringBitmap with its exact ByteSize charge in an
// account.Statement.
type Bitmap struct {
	bm      *bitmap.RoaringBitmap
	acct    *account.Statement
	charged int64
}

// New returns an empty Bitmap charged to acct (or untracked when acct is nil).
func New(acct *account.Statement) *Bitmap {
	return &Bitmap{bm: bitmap.NewRoaring(), acct: acct}
}

// sync adjusts the charge held in acct to match tb.bm.ByteSize().
func (tb *Bitmap) sync() error {
	if tb == nil || tb.acct == nil {
		return nil
	}
	cur := tb.bm.ByteSize()
	delta := cur - tb.charged
	if delta > 0 {
		if err := tb.acct.Hold(int(delta)); err != nil {
			return err
		}
		tb.charged = cur
	} else if delta < 0 {
		tb.acct.ReleaseBytes(int(-delta))
		tb.charged = cur
	}
	return nil
}

// Add inserts v into tb and updates its memory charge.
func (tb *Bitmap) Add(v uint64) error {
	tb.bm.Add(v)
	return tb.sync()
}

// AddChunk merges the encoded bitmap chunk at chunkID into tb and updates its
// memory charge.
func (tb *Bitmap) AddChunk(chunkID uint64, data []byte) error {
	if err := tb.bm.AddChunk(chunkID, data); err != nil {
		return err
	}
	return tb.sync()
}

// Remove deletes v from tb and updates its memory charge.
func (tb *Bitmap) Remove(v uint64) error {
	tb.bm.Remove(v)
	return tb.sync()
}

// And intersects tb with other and updates tb's memory charge.
func (tb *Bitmap) And(other *Bitmap) error {
	tb.bm.And(other.bm)
	return tb.sync()
}

// Or unions tb with other and updates tb's memory charge.
func (tb *Bitmap) Or(other *Bitmap) error {
	tb.bm.Or(other.bm)
	return tb.sync()
}

// AndNot subtracts other from tb and updates tb's memory charge.
func (tb *Bitmap) AndNot(other *Bitmap) error {
	tb.bm.AndNot(other.bm)
	return tb.sync()
}

// Clear empties tb and releases its memory charge.
func (tb *Bitmap) Clear() error {
	tb.bm = bitmap.NewRoaring()
	return tb.sync()
}

// Filter replaces tb with the subset of its values for which keep returns true
// and updates tb's memory charge.
func (tb *Bitmap) Filter(keep func(uint64) (bool, error)) error {
	kept := bitmap.NewRoaring()
	var loopErr error
	tb.bm.ForEach(func(v uint64) bool {
		ok, err := keep(v)
		if err != nil {
			loopErr = err
			return false
		}
		if ok {
			kept.Add(v)
		}
		return true
	})
	if loopErr != nil {
		return loopErr
	}
	tb.bm = kept
	return tb.sync()
}

// IsEmpty reports whether tb is nil, released, or holds no values.
func (tb *Bitmap) IsEmpty() bool {
	return tb == nil || tb.bm == nil || tb.bm.IsEmpty()
}

// Cardinality returns the number of values in tb (0 when nil or released).
func (tb *Bitmap) Cardinality() uint64 {
	if tb == nil || tb.bm == nil {
		return 0
	}
	return tb.bm.Cardinality()
}

// CountRange returns the number of values in [lo, hi) held by tb.
func (tb *Bitmap) CountRange(lo, hi uint64) uint64 {
	if tb == nil || tb.bm == nil {
		return 0
	}
	return tb.bm.CountRange(lo, hi)
}

// Contains reports whether v is in tb.
func (tb *Bitmap) Contains(v uint64) bool {
	return tb != nil && tb.bm != nil && tb.bm.Contains(v)
}

// ByteSize returns the encoded in-memory size of tb (0 when nil or released).
func (tb *Bitmap) ByteSize() int64 {
	if tb == nil || tb.bm == nil {
		return 0
	}
	return tb.bm.ByteSize()
}

// ForEach calls fn for each value in tb in ascending order while fn returns
// true.
func (tb *Bitmap) ForEach(fn func(uint64) bool) {
	if tb == nil || tb.bm == nil {
		return
	}
	tb.bm.ForEach(fn)
}

// Clone returns an independent copy of tb's underlying RoaringBitmap so callers
// cannot mutate tb without accounting.
func (tb *Bitmap) Clone() *bitmap.RoaringBitmap {
	if tb == nil || tb.bm == nil {
		return nil
	}
	return tb.bm.Clone()
}

// CloneInto clones tb into a new Bitmap charged to acct.
func (tb *Bitmap) CloneInto(acct *account.Statement) (*Bitmap, error) {
	cp := &Bitmap{bm: tb.bm.Clone(), acct: acct}
	if err := cp.sync(); err != nil {
		return nil, err
	}
	return cp, nil
}

// TransferTo moves the memory charge held by tb from its current account to
// acct. If acct rejects the charge, tb's charge is cleared and its account
// switches to acct so Release will not double-release the source account.
func (tb *Bitmap) TransferTo(acct *account.Statement) error {
	if tb == nil {
		return nil
	}
	n := tb.charged
	if n > 0 {
		if tb.acct != nil {
			tb.acct.ReleaseBytes(int(n))
		}
		if acct != nil {
			if err := acct.Hold(int(n)); err != nil {
				tb.charged = 0
				tb.acct = acct
				return err
			}
		}
	}
	tb.acct = acct
	return nil
}

// Release frees the charge held by tb and clears tb.bm. It is safe on a nil
// receiver.
func (tb *Bitmap) Release() {
	if tb == nil {
		return
	}
	if tb.acct != nil && tb.charged > 0 {
		tb.acct.ReleaseBytes(int(tb.charged))
		tb.charged = 0
	}
	tb.bm = nil
}
