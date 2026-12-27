package workload_test

import (
	"encoding/hex"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func TestTTLLoadParsesAndUsesExternalCells(t *testing.T) {
	steps := workload.TTLCreateSteps()
	if len(steps) != 4 {
		t.Fatalf("TTLCreateSteps len = %d, want 4", len(steps))
	}
	for _, st := range steps {
		if _, err := syntax.Parse(st.SQL); err != nil {
			t.Fatalf("syntax.Parse(%q): %v", st.SQL, err)
		}
	}
	if _, ok := workload.StreamSpecOf(workload.TTLHookStream); !ok {
		t.Fatalf("StreamSpecOf(%q) missing", workload.TTLHookStream)
	}
	big := workload.TTLBigBytes('a')
	if big.Bytes == nil {
		t.Fatal("TTLBigBytes returned non-BYTES value")
	}
	raw, err := hex.DecodeString(*big.Bytes)
	if err != nil || len(raw) <= 512 {
		t.Fatalf("TTLBigBytes decoded len = %d err = %v, want > 512", len(raw), err)
	}
	bigStr := workload.TTLBigString("k")
	if bigStr.String == nil || len(*bigStr.String) <= 512 {
		t.Fatalf("TTLBigString len = %v, want > 512", bigStr.String)
	}
	qs := workload.TTLQuiesceSteps(1, "2020-01-01T00:00:00Z")
	if len(qs) != 3 || !qs[0].IsControl || qs[1].IsControl || !qs[2].IsControl {
		t.Fatalf("TTLQuiesceSteps = %+v, want [pause, row insert, resume]", qs)
	}
	defaultLoad := workload.NewTxLoad(1, sqlmodel.DefaultTenantLayout())
	for _, op := range defaultLoad.Setup {
		for _, st := range op.Steps() {
			if st.SQL == steps[1].SQL || st.SQL == steps[2].SQL || st.SQL == steps[3].SQL {
				t.Fatalf("NewTxLoad unexpectedly includes TTL DDL %q", st.SQL)
			}
		}
	}
	l, _ := workload.NewTxLoadWithTTL(1, sqlmodel.DefaultTenantLayout())
	ops := l.Workers[len(l.Workers)-1].Ops
	if len(ops) < 2 {
		t.Fatalf("TTLPlan len = %d, want >= 2", len(ops))
	}
	for _, op := range ops {
		for _, st := range op.Steps() {
			if _, err := syntax.Parse(st.SQL); err != nil {
				t.Fatalf("syntax.Parse(%q): %v", st.SQL, err)
			}
		}
	}
}
