package checkcore_test

import (
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func TestSentMarkerReclaimAndDDLScope(t *testing.T) {
	op := func(tn opt.Val[string], key string) history.Op {
		return history.Op{
			Request: &history.Request{
				Tenant: tn,
				Body:   history.ExecuteTxRequest{Key: opt.Some(key)},
			},
		}
	}
	ops := []history.Op{
		op(opt.None[string](), workload.ReclaimMarkerKey(11)),
		op(opt.Some("tenant-a"), workload.ReclaimMarkerKey(22)),
		op(opt.None[string](), workload.DDLMarkerKey(33)),
		op(opt.Some("tenant-a"), workload.DDLMarkerKey(44)),
		op(opt.Some("tenant-a"), workload.ReclaimMarkerKey(55)),
	}
	idx := &checkcore.IdempotencyIndex{Marker: []int64{11, 22, 33, 44, 99}}
	wants := []bool{true, true, true, false, false}
	for i, want := range wants {
		if got := idx.SentMarker(ops, nil, i); got != want {
			t.Errorf("case %d: SentMarker = %t, want %t", i, got, want)
		}
	}
}
