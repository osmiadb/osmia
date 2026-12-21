package queryprocessor

import (
	"reflect"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
)

// TestPureSnapshotTypesCarryNoDummyMethods checks that MultiView and queryRead
// satisfy pure snapshot interfaces, reject transactional interfaces, and expose
// none of the OCC or uncommitted-write overlay methods.
func TestPureSnapshotTypesCarryNoDummyMethods(t *testing.T) {
	forbidden := []string{
		"RecordReadRange",
		"RecordReadKey",
		"RecordReadReverseBitmap",
		"RemainingReadRecord",
		"Written",
		"Scan",
		"ScanReverse",
	}
	for _, tc := range []struct {
		name      string
		typ       reflect.Type
		forbidGet bool
		forbidSh  bool
	}{
		{"*MultiView", reflect.TypeFor[*MultiView](), true, false},
		{"*queryRead", reflect.TypeFor[*queryRead](), false, true},
	} {
		for _, iface := range []struct {
			name string
			typ  reflect.Type
			want bool
		}{
			{"source.SnapshotReader", reflect.TypeFor[source.SnapshotReader](), true},
			{"source.EventSnapshotReader", reflect.TypeFor[source.EventSnapshotReader](), true},
			{"txn.ColumnarSnapshot", reflect.TypeFor[txn.ColumnarSnapshot](), true},
			{"exec.SnapshotContext", reflect.TypeFor[exec.SnapshotContext](), true},
			{"source.OverlayReader", reflect.TypeFor[source.OverlayReader](), false},
			{"source.OCCRecorder", reflect.TypeFor[source.OCCRecorder](), false},
			{"access.Reader", reflect.TypeFor[access.Reader](), false},
			{"txn.Columnar", reflect.TypeFor[txn.Columnar](), false},
			{"exec.Txn", reflect.TypeFor[exec.Txn](), false},
		} {
			if got := tc.typ.Implements(iface.typ); got != iface.want {
				t.Errorf("%s.Implements(%s) = %t, want %t", tc.name, iface.name, got, iface.want)
			}
		}
		check := append([]string(nil), forbidden...)
		if tc.forbidGet {
			check = append(check, "Get")
		}
		if tc.forbidSh {
			check = append(check, "ShardViews")
		}
		for _, method := range check {
			if _, ok := tc.typ.MethodByName(method); ok {
				t.Errorf("%s unexpectedly implements %s", tc.name, method)
			}
		}
	}
	if !reflect.TypeFor[*MultiView]().Implements(reflect.TypeFor[exec.ShardedSnapshotContext]()) {
		t.Error("*MultiView must implement exec.ShardedSnapshotContext")
	}
}
