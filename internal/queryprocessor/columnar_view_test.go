package queryprocessor

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/accesstest"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
)

// projectionView is a View with a columnar projection.
type projectionView struct {
	View
	*accesstest.Projection
}

// The files of a table of a columnar view that fails to read its view, as
// a query that a kill or the expiry of its snapshot ended does, are a
// FailedProjection with the failure of the read, which the read of the
// files returns. A view that reads gives the files of a table under its
// lock, once: none for a table that has none.
func TestAColumnarViewGivesTheFailureOfItsRead(t *testing.T) {
	for _, reason := range []reasons.Error{reasons.QueryKilled, reasons.SnapshotExpired} {
		want := dberr.New(reason, "the query ended")
		read := func(func(View) error) error { return want }
		cv := &viewColumnar{read: read, decode: read}
		f, ok := cv.TableProjection(7).(txn.FailedProjection)
		if !ok || !errors.Is(f.Err, want) || len(f.Parts()) != 0 {
			t.Errorf("the files of a view that fails with %v are %#v, want a FailedProjection with the failure", reason, cv.TableProjection(7))
		}
	}
	locked := 0
	read := func(fn func(View) error) error {
		locked++
		return fn(projectionView{Projection: accesstest.New()})
	}
	cv := &viewColumnar{read: read, decode: read}
	if p := cv.TableProjection(7); p == nil || len(p.Parts()) != 0 {
		t.Errorf("the files of a table with none are %#v, want none", p)
	}
	if _, failed := cv.TableProjection(7).(txn.FailedProjection); failed {
		t.Error("the files of a view that reads are a FailedProjection")
	}
	if locked != 2 {
		t.Errorf("two reads of the files took the lock of the view %d times, want 2", locked)
	}
}

// probeView is a View with the columnar projection of one file of one Row
// Group, whose read of the values of the Row Group calls probe.
type probeView struct {
	View
	*accesstest.Projection
	probe func() error
}

func (v probeView) TableProjection(ids.ObjectID) colpart.TableProjection {
	return probeParts{probePart{probe: v.probe}}
}

// closingView is a View whose close does nothing.
type closingView struct{ View }

func (closingView) Close() error { return nil }

type probeParts []colpart.PartView

func (p probeParts) Parts() []colpart.PartView { return p }

type probePart struct {
	colpart.PartView
	probe func() error
}

func (p probePart) RowGroup(int) (colpart.RowGroupReader, error) { return probeReader(p), nil }

type probeReader struct {
	colpart.PartView
	probe func() error
}

func (probeReader) Rows() int { return 1 }

func (r probeReader) Read(*colpart.ColBatch, int, int, []ids.ColumnID, colpart.Sys) error {
	return r.probe()
}

// The read of the values of a Row Group of a shard holds the read lock of
// the snapshot: another decode of the snapshot can run at the same time,
// and its close waits for the read. A read of the keys of the snapshot
// holds its lock alone.
func TestADecodeOfAShardSharesTheLockOfTheSnapshot(t *testing.T) {
	sn := &shardSnap{}
	sn.view = probeView{View: closingView{}, Projection: accesstest.New(), probe: func() error {
		if !sn.mu.TryRLock() {
			return errors.New("a decode keeps the other decodes out")
		}
		sn.mu.RUnlock()
		if sn.mu.TryLock() {
			sn.mu.Unlock()
			return errors.New("the close of the snapshot can run during a decode")
		}
		return nil
	}}
	r, err := sn.columnar().TableProjection(7).Parts()[0].RowGroup(0)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Read(&colpart.ColBatch{}, 0, 1, nil, colpart.SysAll); err != nil {
		t.Error(err)
	}
	if first := sn.columnar(); sn.columnar() != first {
		t.Error("two columnar projections of one snapshot are two values")
	}
	if err := sn.read(func(View) error {
		if sn.mu.TryRLock() {
			sn.mu.RUnlock()
			return errors.New("a decode can run during a read of the keys")
		}
		return nil
	}); err != nil {
		t.Error(err)
	}
	closed := errors.New("the snapshot closed")
	sn.closeView(closed)
	if err := r.Read(&colpart.ColBatch{}, 0, 1, nil, colpart.SysAll); !errors.Is(err, closed) {
		t.Errorf("a decode after the close gives %v, want %v", err, closed)
	}
}
