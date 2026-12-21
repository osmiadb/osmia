package exec

import (
	"reflect"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
)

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
}
