package access

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

type countingLookupReader struct {
	Reader
	lookups int
	data    map[string][]byte
}

func (r *countingLookupReader) Lookup(key []byte) ([]byte, bool, error) {
	r.lookups++
	v, ok := r.data[string(key)]
	return v, ok, nil
}

func TestOrderScanUsedRowIDsCachesMissingCounterAndValue(t *testing.T) {
	missing := &countingLookupReader{data: map[string][]byte{}}
	sMissing := &orderScan{tx: source.TransactionalScan(missing, missing), tableID: 11, kt: keyspace.NoTenant()}
	got, err := sMissing.usedRowIDs()
	if err != nil || got != 0 || missing.lookups != 1 {
		t.Fatalf("first missing usedRowIDs = (%d, %v), lookups=%d; want (0, nil), 1", got, err, missing.lookups)
	}
	got, err = sMissing.usedRowIDs()
	if err != nil || got != 0 || missing.lookups != 1 {
		t.Fatalf("second missing usedRowIDs = (%d, %v), lookups=%d; want (0, nil), 1", got, err, missing.lookups)
	}

	key, err := tablekey.RowIdCounterKey(11, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	rawCounter, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: 9})
	if err != nil {
		t.Fatal(err)
	}
	present := &countingLookupReader{data: map[string][]byte{string(key): rawCounter}}
	sPresent := &orderScan{tx: source.TransactionalScan(present, present), tableID: 11, kt: keyspace.NoTenant()}
	got, err = sPresent.usedRowIDs()
	if err != nil || got != 9 || present.lookups != 1 {
		t.Fatalf("first present usedRowIDs = (%d, %v), lookups=%d; want (9, nil), 1", got, err, present.lookups)
	}
	got, err = sPresent.usedRowIDs()
	if err != nil || got != 9 || present.lookups != 1 {
		t.Fatalf("second present usedRowIDs = (%d, %v), lookups=%d; want (9, nil), 1", got, err, present.lookups)
	}
}

func TestSelectorRawSkipsOptionalAfterAndWorstCache(t *testing.T) {
	vk, _ := codec.KeyKindOf(types.Int64)
	col := orderCol{
		spec:    codec.BitmapIndexSpec{ColType: types.Of(types.Int64)},
		valKind: vk,
	}
	enc := func(n int64) []byte {
		t.Helper()
		b, err := encodedValue(col.spec, types.Int64Value(n))
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	afterKey, ok := rawKeyOf(col, enc(10))
	if !ok {
		t.Fatal("rawKeyOf(10) failed")
	}
	vec := &colpart.Vec{Kind: colpart.KindInt64, Int64s: []int64{5, 10, 15, 25}}

	sel := &selector{
		cols:     []orderCol{col},
		fixed:    true,
		capacity: 1,
		heap:     []topEntry{{vals: [][]byte{enc(20)}}},
	}
	if sel.rawSkips(vec, 0) {
		t.Fatal("rawSkips(5) skipped without rawAfter")
	}
	sel.rawAfter = opt.Some(afterKey)
	if !sel.rawSkips(vec, 0) {
		t.Fatal("rawSkips(5) did not skip below rawAfter=10")
	}
	if sel.rawSkips(vec, 1) {
		t.Fatal("rawSkips(10) skipped value equal to rawAfter=10")
	}
	if sel.rawSkips(vec, 2) {
		t.Fatal("rawSkips(15) skipped value below worst=20")
	}
	if !sel.rawSkips(vec, 3) {
		t.Fatal("rawSkips(25) did not skip value above worst=20")
	}
	if !sel.rawWorst.IsSome() {
		t.Fatal("expected rawWorst cache to be populated")
	}
}
