package exec

import (
	"reflect"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
)

type spyReadRecorder struct {
	keys, ranges, reverse, remaining int
}

func (r *spyReadRecorder) RecordReadRange(catalog.ReadSource, []byte, []byte) error {
	r.ranges++
	return nil
}
func (r *spyReadRecorder) RecordReadKey(catalog.ReadSource, []byte) error {
	r.keys++
	return nil
}
func (r *spyReadRecorder) RecordReadReverseBitmap(catalog.ReadSource, ids.ObjectID, ids.IndexID, keyspace.Tenant, *bitmap.RoaringBitmap) error {
	r.reverse++
	return nil
}
func (r *spyReadRecorder) RemainingReadRecord() int64 {
	r.remaining++
	return 99
}

func TestReadContextContractAndNonSubstitutability(t *testing.T) {
	txType := reflect.TypeFor[*txn.Tx]()
	for _, tc := range []struct {
		name  string
		iface reflect.Type
	}{
		{"SnapshotContext", reflect.TypeFor[SnapshotContext]()},
		{"ShardedSnapshotContext", reflect.TypeFor[ShardedSnapshotContext]()},
	} {
		if txType.Implements(tc.iface) {
			t.Errorf("(*txn.Tx).Implements(%s) = true, want false", tc.name)
		}
	}

	kv := newPageTestTxn(oneTable{t: makePageTestTable(t)})
	views := []ShardView{{Txn: testSnap{tx: kv}}, {Txn: testSnap{tx: kv}}}
	if got := ReadOnly(testSnap{tx: kv}).ShardViews(); got != nil {
		t.Fatalf("ReadOnly.ShardViews = %d views, want nil", len(got))
	}
	if got := Transactional(kv).ShardViews(); got != nil {
		t.Fatalf("Transactional.ShardViews = %d views, want nil", len(got))
	}
	sh := ShardedReadOnly(shardedTestSnap{testSnap: testSnap{tx: kv}, views: views})
	if got := sh.ShardViews(); len(got) != 2 {
		t.Fatalf("ShardedReadOnly.ShardViews = %d views, want 2", len(got))
	}
	if got := sh.unrecorded().ShardViews(); len(got) != 2 {
		t.Fatalf("ShardedReadOnly.unrecorded.ShardViews = %d views, want 2", len(got))
	}

	occ := &spyReadRecorder{}
	rec := RecordedReadOnly(testSnap{tx: kv}, occ)
	if _, _, err := rec.scanSource().Get(nil, []byte("k")); err != nil {
		t.Fatal(err)
	}
	if err := rec.scanSource().Scan(nil, []byte("a"), []byte("z"), nil); err != nil {
		t.Fatal(err)
	}
	if err := rec.eventSource().Scan(nil, []byte("a"), []byte("z"), nil); err != nil {
		t.Fatal(err)
	}
	cur, err := rec.Cursor()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cur.Close() }()
	cs := rec.cursorScanSource(cur)
	if _, _, err := cs.Get(nil, []byte("k")); err != nil {
		t.Fatal(err)
	}
	if err := cs.Scan(nil, []byte("a"), []byte("z"), nil); err != nil {
		t.Fatal(err)
	}
	if rem := cs.RemainingReadRecord(); rem != 99 {
		t.Fatalf("cursorScanSource.RemainingReadRecord = %d, want 99", rem)
	}
	if occ.keys != 2 || occ.ranges != 3 || occ.remaining != 1 {
		t.Fatalf("unexpected recorder counts: %+v", *occ)
	}
	if _, _, err := rec.unrecorded().scanSource().Get(nil, []byte("k")); err != nil {
		t.Fatal(err)
	}
	if occ.keys != 2 || occ.ranges != 3 {
		t.Fatalf("RecordedReadOnly.unrecorded() recorded reads: %+v", *occ)
	}
}
