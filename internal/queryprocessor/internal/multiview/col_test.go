package multiview

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/accesstest"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
)

func TestAColumnarViewGivesTheFailureOfItsRead(t *testing.T) {
	for _, reason := range []reasons.Error{reasons.QueryKilled, reasons.SnapshotExpired} {
		want := dberr.New(reason, "the query ended")
		read := func(func(snapshots.View) error) error { return want }
		cv := &viewColumnar{state: accesstest.New(), read: read, decode: read}
		if p, err := cv.TableProjection(7); !errors.Is(err, want) {
			t.Errorf("the files of a view that fails with %v are %#v, %v; want the failure", reason, p, err)
		}
	}
	locked := 0
	read := func(fn func(snapshots.View) error) error {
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

func TestProjectedOfAMultiViewGivesTheFailureOfTheReadOfTheFiles(t *testing.T) {
	ended := errors.New("the snapshot ended")
	snap := func(v snapshots.View) *shardSnap { return &shardSnap{view: v} }
	closed := snap(closingView{})
	closed.CloseView(ended)
	late := snap(projectionView{View: closingView{}, Projection: accesstest.New()})
	if _, ok, err := late.columnar(); err != nil || !ok {
		t.Fatalf("columnar of a snapshot with a projection = %v, %v; want it", ok, err)
	}
	late.CloseView(ended)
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

type projectionView struct {
	snapshots.View
	*accesstest.Projection
}

func (v projectionView) Columnar() (colpart.State, bool) { return v.Projection, true }

type probeView struct {
	snapshots.View
	*accesstest.Projection
	probe func() error
}

func (v probeView) Columnar() (colpart.State, bool) { return v, true }

func (v probeView) TableProjection(ids.ObjectID) colpart.TableProjection {
	return probeParts{probePart{probe: v.probe}}
}

type closingView struct{ snapshots.View }

func (closingView) Columnar() (colpart.State, bool) { return nil, false }
func (closingView) Close() error                    { return nil }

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
	if err := sn.read(func(snapshots.View) error {
		if sn.mu.TryRLock() {
			sn.mu.RUnlock()
			return errors.New("a decode can run during a read of the keys")
		}
		return nil
	}); err != nil {
		t.Error(err)
	}
	closed := errors.New("the snapshot closed")
	sn.CloseView(closed)
	if err := r.Read(&colpart.ColBatch{}, 0, 1, nil, colpart.SysAll); !errors.Is(err, closed) {
		t.Errorf("a decode after the close gives %v, want %v", err, closed)
	}
}
