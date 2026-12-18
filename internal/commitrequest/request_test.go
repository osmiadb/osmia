package commitrequest_test

import (
	"bytes"
	"encoding/binary"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/opt"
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

// A mark of LeaderTime fills Prefix, the time and the time plus each number
// of Plus as 8 bytes each in big-endian order, and the suffix that the fill
// gives, or Suffix when it gives none. Its EncodedLen is the size of its
// value, and DecodeLeaderTime reads each number back.
func TestAMarkOfTheLeaderTimeFillsItsNumbersInEightBytes(t *testing.T) {
	m := commitrequest.Mark{Key: []byte("k"), Prefix: []byte{0xaa}, Value: commitrequest.LeaderTime, Plus: []uint64{0, 1000, 1 << 40}, Suffix: []byte("sfx")}
	at := time.Unix(1_800_000_000, 123_456_789)
	value := m.FillLeaderTime(at, opt.None[[]byte]())
	if len(value) != m.EncodedLen() {
		t.Fatalf("the value has %d bytes, want EncodedLen %d", len(value), m.EncodedLen())
	}
	if value[0] != 0xaa || !bytes.Equal(value[len(value)-3:], []byte("sfx")) {
		t.Fatalf("the value %x does not hold the prefix and the suffix of the mark", value)
	}
	for i, plus := range append([]uint64{0}, m.Plus...) {
		got := commitrequest.DecodeLeaderTime([commitrequest.LeaderTimeBytes]byte(value[1+i*commitrequest.LeaderTimeBytes:]))
		if want := at.Add(time.Duration(plus)); !got.Equal(want) {
			t.Errorf("the number %d of the value is %v, want %v", i, got, want)
		}
	}
	for _, tc := range []struct {
		suffix opt.Val[[]byte]
		want   []byte
	}{{opt.Some([]byte("response")), []byte("response")}, {opt.Some([]byte{}), nil}} {
		got := m.FillLeaderTime(at, tc.suffix)
		if head := value[:len(value)-len(m.Suffix)]; !bytes.Equal(got, append(bytes.Clone(head), tc.want...)) {
			t.Errorf("the value with the suffix %q is %x, want %x and then the suffix", tc.want, got, head)
		}
	}
}

// EncodedLen of a mark of another value counts the longest varint of each
// number, so no value that the mark fills is longer.
func TestEncodedLenOfAMarkOfAVarintCountsTheLongestVarint(t *testing.T) {
	m := commitrequest.Mark{Prefix: []byte("p"), Value: commitrequest.Counter, Plus: []uint64{1, 2}, Suffix: []byte("ss")}
	if got, want := m.EncodedLen(), 1+3*binary.MaxVarintLen64+2; got != want {
		t.Fatalf("EncodedLen = %d, want %d", got, want)
	}
}
