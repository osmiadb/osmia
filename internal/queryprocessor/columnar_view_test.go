package queryprocessor

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/accesstest"
)

// The files of a table of a columnar view that fails to read its view, as
// a query that a kill or the expiry of its snapshot ended does, are the
// failure of the read. A view that reads gives the files of a table under
// its lock, once: none for a table that has none.
func TestAColumnarViewGivesTheFailureOfItsRead(t *testing.T) {
	for _, reason := range []reasons.Error{reasons.QueryKilled, reasons.SnapshotExpired} {
		want := dberr.New(reason, "the query ended")
		read := func(func(View) error) error { return want }
		cv := &viewColumnar{state: accesstest.New(), read: read, decode: read}
		if p, err := cv.TableProjection(7); !errors.Is(err, want) {
			t.Errorf("the files of a view that fails with %v are %#v, %v; want the failure", reason, p, err)
		}
	}
	locked := 0
	read := func(fn func(View) error) error {
		locked++
		return fn(nil)
	}
	cv := &viewColumnar{state: accesstest.New(), read: read, decode: read}
	for range 2 {
		if p, err := cv.TableProjection(7); err != nil || len(p.Parts()) != 0 {
			t.Errorf("the files of a table with none are %#v, %v; want none", p, err)
		}
	}
	if locked != 2 {
		t.Errorf("two reads of the files took the lock of the view %d times, want 2", locked)
	}
}

// Projected of a MultiView gives the failure of the read of the files of a
// snapshot, such as the end of the snapshot, and does not report that the
// snapshot holds no file, which would make a scan read the KV Store alone.
// A snapshot that reads gives whether it holds a file of the table, and a
// snapshot without a projection holds none.
func TestProjectedOfAMultiViewGivesTheFailureOfTheReadOfTheFiles(t *testing.T) {
	ended := errors.New("the snapshot ended")
	snap := func(v View) *shardSnap { return &shardSnap{view: v} }
	closed := snap(closingView{})
	closed.closeView(ended)
	// A snapshot that built its projection before it ended fails in the read
	// of the files, not in the read of its view.
	late := snap(projectionView{View: closingView{}, Projection: accesstest.New()})
	if _, ok, err := late.columnar(); err != nil || !ok {
		t.Fatalf("columnar of a snapshot with a projection = %v, %v; want it", ok, err)
	}
	late.closeView(ended)
	withFile := snap(probeView{View: closingView{}, Projection: accesstest.New()})
	noFile := snap(projectionView{View: closingView{}, Projection: accesstest.New()})
	for _, c := range []struct {
		name  string
		snaps []*shardSnap
		want  bool
		err   error
	}{
		{"ended", []*shardSnap{noFile, closed}, false, ended},
		{"ended after its projection", []*shardSnap{noFile, late}, false, ended},
		{"a file", []*shardSnap{noFile, withFile}, true, nil},
		{"no file", []*shardSnap{noFile, snap(closingView{})}, false, nil},
	} {
		mv := &MultiView{dataShards: c.snaps}
		got, err := mv.SnapshotProjected(7)
		if got != c.want || !errors.Is(err, c.err) || (c.err == nil) != (err == nil) {
			t.Errorf("%s: SnapshotProjected = %v, %v; want %v, %v", c.name, got, err, c.want, c.err)
		}
	}
}

// projectionView is a View with the columnar projection of Projection.
type projectionView struct {
	View
	*accesstest.Projection
}

func (v projectionView) Columnar() (colpart.State, bool) { return v.Projection, true }

// probeView is a View with the columnar projection of one file of one Row
// Group, whose read of the values of the Row Group calls probe.
type probeView struct {
	View
	*accesstest.Projection
	probe func() error
}

func (v probeView) Columnar() (colpart.State, bool) { return v, true }

func (v probeView) TableProjection(ids.ObjectID) colpart.TableProjection {
	return probeParts{probePart{probe: v.probe}}
}

// closingView is a View without a columnar projection, whose close does
// nothing.
type closingView struct{ View }

func (closingView) Columnar() (colpart.State, bool) { return nil, false }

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
	cv, ok, err := sn.columnar()
	if err != nil || !ok {
		t.Fatalf("the columnar projection of the snapshot = %v, %v", ok, err)
	}
	proj, err := cv.TableProjection(7)
	if err != nil {
		t.Fatal(err)
	}
	r, err := proj.Parts()[0].RowGroup(0)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Read(&colpart.ColBatch{}, 0, 1, nil, colpart.SysAll); err != nil {
		t.Error(err)
	}
	if again, _, _ := sn.columnar(); again != cv {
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
