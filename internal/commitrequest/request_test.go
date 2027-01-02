package commitrequest_test

import (
	"bytes"
	"encoding/binary"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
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
	got := m.EncodeCounter(300)
	if len(got) > m.EncodedLen() {
		t.Fatalf("EncodeCounter length = %d, exceeds EncodedLen %d", len(got), m.EncodedLen())
	}
	if !bytes.HasPrefix(got, m.Prefix) || !bytes.HasSuffix(got, m.Suffix) {
		t.Fatalf("EncodeCounter = %x, want prefix %x and suffix %x", got, m.Prefix, m.Suffix)
	}
	rest := got[len(m.Prefix) : len(got)-len(m.Suffix)]
	for _, want := range []uint64{300, 301, 302} {
		v, n := binary.Uvarint(rest)
		if n <= 0 || v != want {
			t.Fatalf("decoded varint = (%d, %d), want (%d, >0)", v, n, want)
		}
		rest = rest[n:]
	}
	if len(rest) != 0 {
		t.Fatalf("trailing bytes after varints: %x", rest)
	}
}

func TestSimulateCounterTakes(t *testing.T) {
	ma := commitrequest.Mark{Key: []byte("a"), Value: commitrequest.Counter}
	mb := commitrequest.Mark{Key: []byte("b"), Value: commitrequest.Counter}

	out := commitrequest.SimulateCounterTakes(nil, nil, commitrequest.UseTakeLimit)
	if matched, ok := out.(commitrequest.CounterTakesMatched); !ok || len(matched.Values) != 0 {
		t.Fatalf("empty = %#v, want CounterTakesMatched with empty Values", out)
	}

	base := map[string]uint64{"a": 1, "b": 4}
	out = commitrequest.SimulateCounterTakes([]commitrequest.CounterTake{
		{Mark: ma, Limit: 100, Floor: 0, Want: 2},
		{Mark: ma, Limit: 100, Floor: 10, Want: 11},
		{Mark: mb, Limit: 100, Floor: 0, Want: 5},
	}, base, commitrequest.UseTakeLimit)
	matched, ok := out.(commitrequest.CounterTakesMatched)
	if !ok {
		t.Fatalf("match outcome = %T, want CounterTakesMatched", out)
	}
	if matched.Values["a"] != 11 || matched.Values["b"] != 5 || base["a"] != 1 || base["b"] != 4 {
		t.Fatalf("values = %v, base = %v; want values={a:11 b:5} and unmodified base", matched.Values, base)
	}

	out = commitrequest.SimulateCounterTakes([]commitrequest.CounterTake{
		{Mark: ma, Limit: 100, Floor: 0, Want: 2},
		{Mark: mb, Limit: 100, Floor: 0, Want: 9},
		{Mark: ma, Limit: 100, Floor: 0, Want: 3},
	}, base, commitrequest.UseTakeLimit)
	mismatch, ok := out.(commitrequest.CounterTakesMismatch)
	if !ok || !slices.Equal(mismatch.Observed, []uint64{1, 4, 1}) {
		t.Fatalf("mismatch outcome = %#v, want Observed=[1 4 1]", out)
	}

	out = commitrequest.SimulateCounterTakes([]commitrequest.CounterTake{
		{Mark: ma, Limit: 100, Floor: 0, Want: 2},
		{Mark: mb, Limit: 100, Floor: 0, Want: 5},
	}, base, func(key string, takeLimit uint64) uint64 {
		if key == "b" {
			return 4
		}
		return takeLimit
	})
	if full, ok := out.(commitrequest.CounterTakesFull); !ok || full.Index != 1 {
		t.Fatalf("full outcome = %#v, want CounterTakesFull{Index: 1}", out)
	}
}

func TestCommitPosAndMarkCommitPos(t *testing.T) {
	if commitrequest.CommitPosBytes != 41 {
		t.Fatalf("CommitPosBytes = %d, want 41", commitrequest.CommitPosBytes)
	}
	for _, ref := range []opt.Val[logentry.LSN]{
		opt.None[logentry.LSN](),
		opt.Some(logentry.LSN(0)),
		opt.Some(logentry.LSN(42)),
	} {
		for _, st := range []ids.Stamp{-123456, 0, 987654321} {
			pos := commitrequest.CommitPos{
				LSN:            17,
				RefLSN:         ref,
				CatalogVersion: 9,
				ShardMapEpoch:  3,
				Stamp:          st,
			}
			enc := commitrequest.EncodeCommitPos(pos)
			if len(enc) != commitrequest.CommitPosBytes {
				t.Fatalf("len(EncodeCommitPos) = %d, want %d", len(enc), commitrequest.CommitPosBytes)
			}
			got, err := commitrequest.DecodeCommitPos([commitrequest.CommitPosBytes]byte(enc))
			if err != nil || got != pos {
				t.Fatalf("DecodeCommitPos(%+v) = (%+v, %v)", pos, got, err)
			}
		}
	}

	var badFlag [commitrequest.CommitPosBytes]byte
	badFlag[8] = 2
	if _, err := commitrequest.DecodeCommitPos(badFlag); err == nil {
		t.Fatal("invalid has_ref flag unexpectedly decoded")
	}
	var nonzeroAbsent [commitrequest.CommitPosBytes]byte
	nonzeroAbsent[16] = 1
	if _, err := commitrequest.DecodeCommitPos(nonzeroAbsent); err == nil {
		t.Fatal("absent RefLSN with non-zero payload unexpectedly decoded")
	}

	m := commitrequest.Mark{
		Key:    []byte("k"),
		Prefix: []byte{0xbb},
		Value:  commitrequest.MarkCommitPos,
		Plus:   []uint64{1000},
		Suffix: []byte("sfx"),
	}
	at := time.Unix(1_800_000_000, 123_456_789).UTC()
	pos := commitrequest.CommitPos{LSN: 5, RefLSN: opt.Some(logentry.LSN(2)), CatalogVersion: 4, ShardMapEpoch: 1, Stamp: ids.StampOf(at)}
	val := m.FillCommitPos(at, pos, opt.None[[]byte]())
	if len(val) != m.EncodedLen() {
		t.Fatalf("len(FillCommitPos) = %d, want EncodedLen %d", len(val), m.EncodedLen())
	}
	if val[0] != 0xbb || !bytes.Equal(val[len(val)-3:], []byte("sfx")) {
		t.Fatalf("FillCommitPos = %x missing prefix/suffix", val)
	}
	off := 1
	if got := commitrequest.DecodeLeaderTime([commitrequest.LeaderTimeBytes]byte(val[off:])); !got.Equal(at) {
		t.Fatalf("commit time = %v, want %v", got, at)
	}
	off += commitrequest.LeaderTimeBytes
	if got := commitrequest.DecodeLeaderTime([commitrequest.LeaderTimeBytes]byte(val[off:])); !got.Equal(at.Add(1000)) {
		t.Fatalf("expiry time = %v, want %v", got, at.Add(1000))
	}
	off += commitrequest.LeaderTimeBytes
	gotPos, err := commitrequest.DecodeCommitPos([commitrequest.CommitPosBytes]byte(val[off:]))
	if err != nil || gotPos != pos {
		t.Fatalf("decoded CommitPos = (%+v, %v), want %+v", gotPos, err, pos)
	}
	replaced := m.FillCommitPos(at, pos, opt.Some([]byte("override")))
	if !bytes.HasSuffix(replaced, []byte("override")) || len(replaced) != len(val)-3+len("override") {
		t.Fatalf("FillCommitPos with override suffix = %q", replaced)
	}
}
