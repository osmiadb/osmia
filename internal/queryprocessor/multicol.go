package queryprocessor

import (
	"slices"

	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
)

// Columnar returns the columnar projection of the snapshots of mv. A
// snapshot without a projection has none of its own.
func (mv *MultiView) Columnar() (txn.Columnar, bool, error) { return mv, true, nil }

// ColumnarView returns the columnar projection of the snapshot that holds
// the rows of the tenant kt of the table tableID, and false when the
// snapshot has none, or mv reads no row of the tenant.
func (mv *MultiView) ColumnarView(tableID ids.ObjectID, kt keyspace.Tenant) (txn.ColumnarReader, bool, error) {
	sn := mv.shared
	if kt.HasTenant() {
		var err error
		if sn, err = mv.viewShard(kt); err != nil {
			return nil, false, err
		}
	}
	if sn == nil {
		return nil, false, nil
	}
	cv, ok, err := sn.columnar()
	if err != nil || !ok {
		return nil, false, err
	}
	return cv, true, nil
}

// Projected reports whether the projection of a snapshot of mv that holds
// rows of the table tableID holds a file of the table. It fails when a
// snapshot fails to read its files.
func (mv *MultiView) Projected(tableID ids.ObjectID) (bool, error) {
	snaps := mv.dataShards
	if mv.only != nil {
		snaps = []*shardSnap{mv.only}
	}
	for _, sn := range append(slices.Clip(snaps), mv.shared) {
		if sn == nil {
			continue
		}
		cv, ok, err := sn.columnar()
		if err != nil {
			return false, err
		}
		if !ok {
			continue
		}
		proj, err := cv.TableProjection(tableID)
		if err != nil {
			return false, err
		}
		if len(proj.Parts()) > 0 {
			return true, nil
		}
	}
	return false, nil
}

// Written calls fn with no key: a MultiView writes nothing.
func (mv *MultiView) Written([]byte, opt.Val[[]byte], func([]byte, bool) error) (bool, error) {
	return false, nil
}

// viewColumnar is the columnar projection of a view that read reads:
// the snapshot of a shard of a MultiView, or the view of a Query. Each of
// its reads runs under the lock of the view, as the reads of the keys do,
// so the end of the view does not release the files during a read, and a
// read after the end fails as the reads of the keys do. The read of the
// values of a Row Group runs under decode: a lock that other decodes of
// the view share, when the view has one, and read otherwise. A decode
// keeps its state in the call, not in the file or in the Row Group, so the
// decodes of a view run at one time, and the end of the view waits for
// each. A view has one viewColumnar, so that a scan of several tenants of a
// view reads its files once.
type viewColumnar struct {
	state  colpart.State
	read   func(fn func(v View) error) error
	decode func(fn func(v View) error) error
}

var _ txn.ColumnarReader = (*viewColumnar)(nil)

func (s *viewColumnar) TableProjection(tableID ids.ObjectID) (colpart.TableProjection, error) {
	var out shardProjection
	if err := s.read(func(View) error {
		parts := s.state.TableProjection(tableID).Parts()
		out = make(shardProjection, len(parts))
		for i, pv := range parts {
			out[i] = shardPart{PartView: pv, read: s.read, decode: s.decode}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *viewColumnar) ColumnarWatermark(tableID ids.ObjectID, tn keyspace.Tenant) (wm *internalv1.ColumnarWatermark, err error) {
	err = s.read(func(View) error {
		wm, err = s.state.ColumnarWatermark(tableID, tn)
		return err
	})
	return wm, err
}

func (s *viewColumnar) ColumnarMarks(tableID ids.ObjectID, tn keyspace.Tenant) (marks *bitmap.RoaringBitmap, err error) {
	err = s.read(func(View) error {
		marks, err = s.state.ColumnarMarks(tableID, tn)
		return err
	})
	return marks, err
}

// shardProjection is the files of a table of a viewColumnar.
type shardProjection []colpart.PartView

func (p shardProjection) Parts() []colpart.PartView { return p }

// shardPart is a file of a viewColumnar, whose reads run under the lock of
// the view.
type shardPart struct {
	colpart.PartView
	read, decode func(fn func(v View) error) error
}

func (p shardPart) RowGroup(rg int) (r colpart.RowGroupReader, err error) {
	err = p.read(func(View) error {
		r, err = p.PartView.RowGroup(rg)
		return err
	})
	if err != nil {
		return nil, err
	}
	return shardRowGroup{RowGroupReader: r, decode: p.decode}, nil
}

// shardRowGroup is a Row Group of a file of a viewColumnar, whose reads run
// under the decode lock of the view.
type shardRowGroup struct {
	colpart.RowGroupReader
	decode func(fn func(v View) error) error
}

func (r shardRowGroup) Read(dst *colpart.ColBatch, start, n int, cols []ids.ColumnID, sys colpart.Sys) error {
	return r.decode(func(View) error { return r.RowGroupReader.Read(dst, start, n, cols, sys) })
}
