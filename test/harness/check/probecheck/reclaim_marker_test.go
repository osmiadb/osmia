package probecheck

import (
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func TestReadRequestsExtractsReclaimAndDDLMarkers(t *testing.T) {
	op := func(id int, tn opt.Val[string], key string) history.Op {
		return history.Op{
			ID:      id,
			Outcome: history.OK,
			Request: &history.Request{
				Tenant: tn,
				Body: history.ExecuteTxRequest{
					Key:   opt.Some(key),
					Steps: []history.Step{{SQL: "TRUNCATE TABLE t"}},
				},
			},
		}
	}
	ops := []history.Op{
		op(0, opt.None[string](), workload.ReclaimMarkerKey(11)),
		op(1, opt.Some("tenant-a"), workload.ReclaimMarkerKey(22)),
		op(2, opt.None[string](), workload.DDLMarkerKey(33)),
		op(3, opt.Some("tenant-a"), workload.DDLMarkerKey(44)),
	}
	c := NewChecker(len(ops))
	idx := &checkcore.IdempotencyIndex{Marker: make([]int64, len(ops)), ByMarker: map[int64]int{}}
	var f checkcore.Findings
	noRefusal := func(*history.Request, []syntax.Statement) (string, string) { return "", "" }
	if err := c.ReadRequests(ops, idx, &f, noRefusal); err != nil {
		t.Fatalf("ReadRequests: %v", err)
	}
	want := []int64{11, 22, 33, 0}
	for i, w := range want {
		if idx.Marker[i] != w {
			t.Errorf("op %d: idx.Marker = %d, want %d (tenant-scoped ddl-m- must be ignored)", i, idx.Marker[i], w)
		}
	}
}
