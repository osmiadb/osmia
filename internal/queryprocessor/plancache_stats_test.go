//go:build osmiatest

package queryprocessor

import (
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

func TestPlanCacheHitsRecordMaxValueBytesAndSysviewRecordsZeroScanBytes(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	plans := &plancache.Cache{}

	cases := []struct {
		sql  string
		want uint64
	}{
		{"SELECT 'hello' || 'world' AS v", uint64(account.BytesMemorySize(len("helloworld")))},
		{"SELECT STRUCT('abc' AS a, 1 AS b) AS v", uint64(account.ValueSlotBytes + account.BytesMemorySize(3) + account.ValueSlotBytes)},
		{"SELECT CAST(12345 AS STRING) AS v", uint64(account.BytesMemorySize(len("12345")))},
		{"SELECT lower('abȺ') AS v", uint64(account.BytesMemorySize(len("abⱥ")))},
	}
	for _, c := range cases {
		t.Run(c.sql, func(t *testing.T) {
			parsed, err := syntax.Parse(c.sql)
			if err != nil {
				t.Fatal(err)
			}
			for runIdx := range 2 {
				tx := begin(t, l)
				cp, err := plans.LookupPlan(tx, parsed, bind.Request{Scope: bind.ScopeOf(tx.Tenant()), ReadOnly: true}, nil)
				if err != nil {
					t.Fatalf("run %d lookup: %v", runIdx, err)
				}
				if !cp.Cached {
					t.Fatalf("run %d expected cacheable plan", runIdx)
				}
				acct, err := tx.BeginStatement(1)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := exec.Execute(tx, acct, cp.Bound.Plan, bind.Values(), l.lead); err != nil {
					t.Fatalf("run %d exec: %v", runIdx, err)
				}
				if got := acct.MaxValueBytes(); got != c.want {
					t.Errorf("run %d MaxValueBytes() = %d, want %d", runIdx, got, c.want)
				}
			}
		})
	}
	if stats := plans.ReadStats(); stats.Misses != uint64(len(cases)) || stats.Hits != uint64(len(cases)) {
		t.Errorf("plancache stats = %+v, want misses=%d hits=%d", stats, len(cases), len(cases))
	}

	// system.* views must record ScannedBytes() == 0.
	parsed, perr := syntax.Parse("SELECT * FROM system.tables")
	if perr != nil {
		t.Fatal(perr)
	}
	tx := begin(t, l)
	cp, err := plans.LookupPlan(tx, parsed, bind.Request{Scope: bind.ScopeOf(tx.Tenant()), Query: true, ReadOnly: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	acct, err := tx.BeginStatement(1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := exec.Execute(tx, acct, cp.Bound.Plan, bind.Values(), l.lead); err != nil {
		t.Fatal(err)
	}
	if got := acct.ScannedBytes(); got != 0 {
		t.Errorf("system.tables ScannedBytes() = %d, want 0", got)
	}
}
