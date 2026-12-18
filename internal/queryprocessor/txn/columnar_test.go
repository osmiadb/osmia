package txn

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
)

// columnarSnapshot is a memSnapshot with the columnar projection cr.
type columnarSnapshot struct {
	*memSnapshot
	cr ColumnarReader
}

func (s columnarSnapshot) Columnar() (ColumnarReader, bool) { return s.cr, true }

// fakeColumnar is a ColumnarReader whose read of the files gives parts, or
// fails with err.
type fakeColumnar struct {
	parts []colpart.PartView
	err   error
}

type fakeProjection []colpart.PartView

func (p fakeProjection) Parts() []colpart.PartView { return p }

func (c fakeColumnar) TableProjection(ids.ObjectID) (colpart.TableProjection, error) {
	if c.err != nil {
		return nil, c.err
	}
	return fakeProjection(c.parts), nil
}

func (fakeColumnar) ColumnarWatermark(ids.ObjectID, keyspace.Tenant) (*internalv1.ColumnarWatermark, error) {
	return &internalv1.ColumnarWatermark{}, nil
}

func (fakeColumnar) ColumnarMarks(ids.ObjectID, keyspace.Tenant) (*bitmap.RoaringBitmap, error) {
	return bitmap.NewRoaring(), nil
}

// Projected gives the failure of the read of the files of the projection,
// and does not report that the projection holds no file, which would make
// a scan read the KV Store alone. A projection that reads gives whether it
// holds a file of the table, and a snapshot without one holds none.
func TestProjectedGivesTheFailureOfTheReadOfTheFiles(t *testing.T) {
	failed := errors.New("the read of the files failed")
	cases := []struct {
		name string
		s    Snapshot
		want bool
		err  error
	}{
		{"failed", columnarSnapshot{newSnapshot(1), fakeColumnar{err: failed}}, false, failed},
		{"a file", columnarSnapshot{newSnapshot(1), fakeColumnar{parts: []colpart.PartView{nil}}}, true, nil},
		{"no file", columnarSnapshot{newSnapshot(1), fakeColumnar{}}, false, nil},
		{"no projection", newSnapshot(1), false, nil},
	}
	for _, c := range cases {
		tx := New(c.s, &counter{}, request(t))
		got, err := tx.Projected(7)
		if got != c.want || !errors.Is(err, c.err) || (c.err == nil) != (err == nil) {
			t.Errorf("%s: Projected = %v, %v; want %v, %v", c.name, got, err, c.want, c.err)
		}
		if err := tx.Close(); err != nil {
			t.Error(err)
		}
	}
}
