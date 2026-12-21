// Package trackedbm pairs a RoaringBitmap with its exact ByteSize charge in a
// statement memory account.
//
// Invariant: charged always equals the number of bytes held in acct for bm.
// Call Sync after mutating bm and Release when done to return the charge.
package trackedbm

import (
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
)

// Bitmap pairs a RoaringBitmap with its exact ByteSize charge in an
// account.Statement.
type Bitmap struct {
	BM      *bitmap.RoaringBitmap
	acct    *account.Statement
	charged int64
}

// New returns an empty Bitmap charged to acct (or untracked when acct is nil).
func New(acct *account.Statement) *Bitmap {
	return &Bitmap{BM: bitmap.NewRoaring(), acct: acct}
}

// Sync adjusts the charge held in acct to match tb.BM.ByteSize().
func (tb *Bitmap) Sync() error {
	if tb == nil || tb.acct == nil {
		return nil
	}
	cur := tb.BM.ByteSize()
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

// CloneInto clones tb into a new Bitmap charged to acct.
func (tb *Bitmap) CloneInto(acct *account.Statement) (*Bitmap, error) {
	cp := &Bitmap{BM: tb.BM.Clone(), acct: acct}
	if err := cp.Sync(); err != nil {
		return nil, err
	}
	return cp, nil
}

// TransferTo moves the memory charge held by tb from its current account to
// acct.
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

// Release frees the charge held by tb and clears tb.BM. It is safe on a nil
// receiver.
func (tb *Bitmap) Release() {
	if tb == nil {
		return
	}
	if tb.acct != nil && tb.charged > 0 {
		tb.acct.ReleaseBytes(int(tb.charged))
		tb.charged = 0
	}
	tb.BM = nil
}
