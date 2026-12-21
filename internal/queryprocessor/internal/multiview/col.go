package multiview

import (
	"slices"

	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
)

var _ txn.ColumnarSnapshot = (*MultiView)(nil)

// SnapshotColumnar returns the columnar projection of the snapshots of mv.
func (mv *MultiView) SnapshotColumnar() (txn.ColumnarSnapshot, bool, error) { return mv, true, nil }

// SnapshotColumnarView returns the columnar projection of the snapshot holding
// rows of tenant kt of tableID, or false when none exists or mv excludes kt.
func (mv *MultiView) SnapshotColumnarView(tableID ids.ObjectID, kt keyspace.Tenant) (txn.ColumnarReader, bool, error) {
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

// SnapshotProjected reports whether any snapshot of mv holding rows of tableID
// contains a columnar part file for that table.
func (mv *MultiView) SnapshotProjected(tableID ids.ObjectID) (bool, error) {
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

// viewColumnar wraps a colpart.State so metadata calls run under read and row
// group decodes run under decode.
type viewColumnar struct {
	state  colpart.State
	read   func(fn func(v snapshots.View) error) error
	decode func(fn func(v snapshots.View) error) error
}

var _ txn.ColumnarReader = (*viewColumnar)(nil)

func (s *viewColumnar) TableProjection(tableID ids.ObjectID) (colpart.TableProjection, error) {
	var out shardProjection
	if err := s.read(func(snapshots.View) error {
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
	err = s.read(func(snapshots.View) error {
		wm, err = s.state.ColumnarWatermark(tableID, tn)
		return err
	})
	return wm, err
}

func (s *viewColumnar) ColumnarMarks(tableID ids.ObjectID, tn keyspace.Tenant) (marks *bitmap.RoaringBitmap, err error) {
	err = s.read(func(snapshots.View) error {
		marks, err = s.state.ColumnarMarks(tableID, tn)
		return err
	})
	return marks, err
}

type shardProjection []colpart.PartView

func (p shardProjection) Parts() []colpart.PartView { return p }

type shardPart struct {
	colpart.PartView
	read, decode func(fn func(v snapshots.View) error) error
}

func (p shardPart) RowGroup(rg int) (r colpart.RowGroupReader, err error) {
	err = p.read(func(snapshots.View) error {
		r, err = p.PartView.RowGroup(rg)
		return err
	})
	if err != nil {
		return nil, err
	}
	return shardRowGroup{RowGroupReader: r, decode: p.decode}, nil
}

type shardRowGroup struct {
	colpart.RowGroupReader
	decode func(fn func(v snapshots.View) error) error
}

func (r shardRowGroup) Read(dst *colpart.ColBatch, start, n int, cols []ids.ColumnID, sys colpart.Sys) error {
	return r.decode(func(snapshots.View) error { return r.RowGroupReader.Read(dst, start, n, cols, sys) })
}
