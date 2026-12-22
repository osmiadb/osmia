package workload_test

import (
	"os"
	"reflect"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

func TestNewTxLoadIsDeterministic(t *testing.T) {
	first := workload.NewTxLoad(1, sqlmodel.DefaultTenantLayout())
	second := workload.NewTxLoad(1, sqlmodel.DefaultTenantLayout())
	if !reflect.DeepEqual(first.Tables, second.Tables) || !reflect.DeepEqual(first.Tenants, second.Tenants) {
		t.Fatalf("NewTxLoad(1) tables/tenants differed across calls")
	}
	if len(first.Setup) != len(second.Setup) || len(first.Workers) != len(second.Workers) {
		t.Fatalf("NewTxLoad(1) shape differed: setup %d vs %d, workers %d vs %d", len(first.Setup), len(second.Setup), len(first.Workers), len(second.Workers))
	}
	if len(first.Workers) == 0 || len(first.Setup) == 0 {
		t.Fatalf("NewTxLoad(1) returned empty setup=%d or workers=%d", len(first.Setup), len(first.Workers))
	}
	for i := range first.Workers {
		if first.Workers[i].Entry != second.Workers[i].Entry || len(first.Workers[i].Ops) != len(second.Workers[i].Ops) {
			t.Fatalf("worker %d differed across calls", i)
		}
	}
}

func TestStreamSpecOfFindsDeclaredStreams(t *testing.T) {
	for _, spec := range slices.Concat(workload.LoadStreams, workload.OtherStreams) {
		got, ok := workload.StreamSpecOf(spec.Name)
		if !ok || got.Name != spec.Name {
			t.Errorf("StreamSpecOf(%q) = (%+v, %v), want spec", spec.Name, got, ok)
		}
	}
}
