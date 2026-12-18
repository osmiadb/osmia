package commitrequest_test

import (
	"bytes"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
)

// A reverse bitmap read holds its prefix and its rows, and its range is the
// span from the key of its smallest row up to and including the key of its
// largest, so that a check of the range alone holds every key of the rows. A
// point and a plain range have no rows.
func TestAReverseReadHoldsTheSpanOfItsRows(t *testing.T) {
	prefix, err := tablekey.BitmapReversePrefix(4, 2, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	rows := bitmap.NewRoaring()
	for _, r := range []uint64{300, 7, 1 << 33} {
		rows.Add(r)
	}
	r := commitrequest.ReverseRead(prefix, rows)
	want := tablekey.BitmapReverseRowSpan(prefix, 7, 1<<33)
	if !bytes.Equal(r.Lower, want.Start) || !bytes.Equal(r.Upper, want.End) {
		t.Fatalf("the reverse read has the range %x to %x, want %x to %x", r.Lower, r.Upper, want.Start, want.End)
	}
	if !bytes.Equal(r.ReversePrefix, prefix) || r.ReverseRows != rows {
		t.Fatalf("the reverse read holds the prefix %x and the rows %p, want %x and %p", r.ReversePrefix, r.ReverseRows, prefix, rows)
	}
	for _, row := range []uint64{7, 300, 1 << 33} {
		k, err := tablekey.BitmapReverseKey(4, 2, keyspace.NoTenant(), ids.RowID(row))
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Compare(k, r.Lower) < 0 || bytes.Compare(k, r.Upper) >= 0 {
			t.Fatalf("the range of the reverse read does not hold the key of the row %d", row)
		}
	}
	if p := commitrequest.Point([]byte("k")); p.ReversePrefix != nil || p.ReverseRows != nil {
		t.Fatalf("a point read has the reverse rows %v under %x", p.ReverseRows, p.ReversePrefix)
	}
}
