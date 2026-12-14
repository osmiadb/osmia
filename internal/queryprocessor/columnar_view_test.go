package queryprocessor

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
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
		cv := viewColumnar{read: func(func(View) error) error { return want }}
		f, ok := cv.TableProjection(7).(txn.FailedProjection)
		if !ok || !errors.Is(f.Err, want) || len(f.Parts()) != 0 {
			t.Errorf("the files of a view that fails with %v are %#v, want a FailedProjection with the failure", reason, cv.TableProjection(7))
		}
	}
	locked := 0
	cv := viewColumnar{read: func(fn func(View) error) error {
		locked++
		return fn(projectionView{Projection: accesstest.New()})
	}}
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
