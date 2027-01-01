package access

import (
	"bytes"
	"encoding/binary"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"maps"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// sortedTxn reads the keys of a bitmapMemTxn, which do not change, in an
// order that it sorts once, and counts the reads of the keys with the
// prefix counted.
type sortedTxn struct {
	*bitmapMemTxn
	sorted  []string
	counted string
	reads   int
}

func (*sortedTxn) Columnar() (txn.Columnar, bool, error) { return nil, false, nil }
func (*sortedTxn) Written([]byte, opt.Val[[]byte], func([]byte, bool) error) (bool, error) {
	return false, nil
}

func newSortedTxn(m *bitmapMemTxn, counted []byte) *sortedTxn {
	return &sortedTxn{bitmapMemTxn: m, sorted: slices.Sorted(maps.Keys(m.keys)), counted: string(counted)}
}

func (s *sortedTxn) Lookup(key []byte) ([]byte, bool, error) {
	if strings.HasPrefix(string(key), s.counted) {
		s.reads++
	}
	v, ok := s.keys[string(key)]
	return bytes.Clone(v), ok, nil
}

func (s *sortedTxn) Get(_ catalog.ReadSource, key []byte) ([]byte, bool, error) { return s.Lookup(key) }

func (s *sortedTxn) Scan(_ catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	return s.LookupRange(lower, upper, fn)
}

func (s *sortedTxn) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	for i := sort.SearchStrings(s.sorted, string(lower)); i < len(s.sorted); i++ {
		k := s.sorted[i]
		if upper != nil && k >= string(upper) {
			break
		}
		if strings.HasPrefix(k, s.counted) {
			s.reads++
		}
		if err := fn([]byte(k), bytes.Clone(s.keys[k])); err != nil {
			return err
		}
	}
	return nil
}

func (s *sortedTxn) Cursor() (txn.ReadCursor, error) { return rangeCursor{s}, nil }

// A scan in the order of an index whose caller drops most of the rows that
// it passes selects the candidates of CandidateTopK again for each Want rows
// that the caller dropped only while the capacity of its selections stays
// small: each selection keeps twice as many candidates as the one before,
// so the scan reads the values of the candidates a number of times that
// grows with the logarithm of the rows that it passes. Over 100,000
// candidates of which one in 1,000 passes the condition of the caller, and
// a Want of 10, the selections read the 0x01 entries of the candidates at
// most 20 times, rather than about 1,000 times with selections of Want
// candidates each. The scan gives the rows in the order of the index.
func TestResidualCandidateTopKGrowsItsSelections(t *testing.T) {
	def, idxA, idxB := bitmapMemoryTestTable(t)
	tbl := codec.Prepare(catalog.TableRef{Def: def, Name: "public.t"})
	m := newBitmapMemTxn()
	const n = 100_000
	var changes []rowwrite.Change
	for id := range int64(n) {
		// b orders the rows in the reverse of their ids.
		changes = append(changes, rowwrite.Change{New: checkedRow(t, tbl, []types.Value{types.Int64Value(id), types.Int64Value(1), types.Int64Value(n - id)}), N: int(id)})
		if len(changes) == 5000 || id == n-1 {
			if err := rowwrite.Apply(m, statement(t), &tbl, "VALUES", changes...); err != nil {
				t.Fatal(err)
			}
			changes = changes[:0]
		}
	}
	counter, err := tablekey.RowIdCounterKey(def.ID, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	// Row IDs that the tenant used make the candidates sparse.
	m.keys[string(counter)] = binary.AppendUvarint([]byte{0x08}, 20*n*SparseOrderDenom)
	prefix, err := tablekey.BitmapReversePrefix(def.ID, idxB, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	tx := newSortedTxn(m, prefix)
	var got []int64
	res, err := ScanBitmapPage(source.TransactionalScan(tx, tx), statement(t), tbl, codec.Every(), BitmapPageOptions{
		OrderIndexID:   idxB,
		Desc:           false,
		NullsFirst:     false,
		PKDesc:         false,
		Reverse:        false,
		Boundary:       nil,
		Keys:           opt.None[scanplan.KeySet](),
		Where:          EqPred{IndexID: idxA, Value: types.Int64Value(1)},
		LazyLinks:      nil,
		OrderSource:    nil,
		RowSource:      nil,
		ScanLimit:      UnlimitedPageScan(),
		Want:           opt.Some(uint64(10)),
		Residual:       true,
		Columnar:       nil,
		ThenBy:         nil,
		ExtraNullWhere: nil,
		Columns:        nil,
	}, func(row codec.Row, _ int) (PageAction, error) {
		if id := row.Values[0].AsInt64(); id%1000 == 999 {
			got = append(got, id)
		}
		if len(got) == 10 {
			return PageStop, nil
		}
		return PageContinue, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []int64{99999, 98999, 97999, 96999, 95999, 94999, 93999, 92999, 91999, 90999}
	if !slices.Equal(got, want) {
		t.Errorf("the scan gives %v, want %v", got, want)
	}
	if res.CutOff {
		t.Errorf("the scan with no ScanLimit stopped at a cutoff")
	}
	// A scan that walks the 0x00 entries of b reads no 0x01 entry of b.
	if rounds := float64(tx.reads) / n; rounds > 20 || rounds < 1 {
		t.Errorf("the selections read %d 0x01 entries of %d candidates: %.1f times each, want between 1 and 20", tx.reads, n, rounds)
	}
}
