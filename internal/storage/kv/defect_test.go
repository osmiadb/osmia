package kv_test

// The stores with a deliberate defect. Each wraps a Store and breaks one
// property of the contract. The model test fails for each of them, so the
// tests show that the model test can fail. The defects of this file change
// what a read returns. model_disk_test.go has the defect that only a stop
// shows.

import (
	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/kv/kvtest"
)

// withDefect returns the function that opens a Store with f, and wraps it
// with defect.
func withDefect(f kvtest.Factory, defect func(kv.Store) kv.Store) kvtest.Factory {
	return func(fsys vfs.FS, dir string, o kv.Options) (kv.Store, error) {
		s, err := f(fsys, dir, o)
		if err != nil {
			return nil, err
		}
		return defect(s), nil
	}
}

// liveViews is a Store whose Views read the Store as it is at each read,
// and not as it was when the View was opened. So a View reads the batches
// that a Write made after the View.
type liveViews struct{ kv.Store }

func (s liveViews) View() (kv.View, error) { return liveView(s), nil }

// liveView is a View of liveViews. Its reads are the reads of the Store.
type liveView struct{ kv.Store }

func (liveView) Close() error { return nil }

func (v liveView) Cursor() (cursor.RangeCursor, error) { return liveCursor(v), nil }

// liveCursor is a RangeCursor of liveView. Its reads are the reads of the Store.
type liveCursor struct{ kv.Store }

func (c liveCursor) Close() error { return nil }

// rangeDeletionsLast is a Store that makes the deletes of ranges of a batch
// after the other writes of the batch. So a delete of a range removes a
// set of a key in the range that comes after it in the same batch.
type rangeDeletionsLast struct{ kv.Store }

func (s rangeDeletionsLast) Write(b *kv.Batch) error {
	return s.Store.Write(kv.RangeDeletionsLast(b))
}
