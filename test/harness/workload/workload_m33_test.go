package workload

import (
	"reflect"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/history"
)

func TestM33CompletedAndStatsLoadsDeterminismAndSyntax(t *testing.T) {
	c1 := NewCompletedLoad(CompletedLoadConfig{Seed: 42, Steps: 18})
	c2 := NewCompletedLoad(CompletedLoadConfig{Seed: 42, Steps: 18})
	if !reflect.DeepEqual(c1, c2) {
		t.Fatal("NewCompletedLoad is not deterministic for identical seeds")
	}
	var sawAlter, sawSettle, sawRead bool
	for i, step := range c1 {
		if _, err := syntax.Parse(step.SQL); err != nil {
			t.Fatalf("completed step %d invalid SQL %q: %v", i, step.SQL, err)
		}
		req := CompletedStepRequest(history.EntryGRPC, 0, step)
		if tag, ok := req.Tag.Get(); !ok || tag == "" {
			t.Fatalf("completed step %d missing pre-send Tag", i)
		}
		switch step.Kind {
		case CompletedOpAlter:
			sawAlter = true
		case CompletedOpSettleAndEmit:
			sawSettle = true
			if len(step.CausalSettlements) < 2 || len(step.CausalEmits) == 0 {
				t.Fatalf("completed step %d missing causal metadata: %+v", i, step)
			}
		case CompletedOpRead:
			sawRead = true
		}
	}
	if !sawAlter || !sawSettle || !sawRead {
		t.Fatalf("completed load coverage: alter=%t settle=%t read=%t", sawAlter, sawSettle, sawRead)
	}

	s1 := NewStatsLoad(StatsLoadConfig{Seed: 99, Steps: 20})
	s2 := NewStatsLoad(StatsLoadConfig{Seed: 99, Steps: 20})
	if !reflect.DeepEqual(s1, s2) {
		t.Fatal("NewStatsLoad is not deterministic for identical seeds")
	}
	var sawQ, sawQueries, sawKill, sawStmt, sawTenant bool
	for i, step := range s1 {
		if _, err := syntax.Parse(step.SQL); err != nil {
			t.Fatalf("stats step %d invalid SQL %q: %v", i, step.SQL, err)
		}
		req := StatsStepRequest(history.EntryGRPC, 0, step)
		if tag, ok := req.Tag.Get(); !ok || tag == "" {
			t.Fatalf("stats step %d missing pre-send Tag", i)
		}
		switch step.Kind {
		case StatsOpTaggedQuery:
			sawQ = true
		case StatsOpReadQueries:
			sawQueries = true
		case StatsOpKillQuery:
			sawKill = true
			if !req.KillTargetUUID.IsSome() {
				t.Fatalf("stats kill step %d missing KillTargetUUID", i)
			}
		case StatsOpReadStatementStats:
			sawStmt = true
		case StatsOpReadTenantStats:
			sawTenant = true
		}
	}
	if !sawQ || !sawQueries || !sawKill || !sawStmt || !sawTenant {
		t.Fatalf("stats load coverage: q=%t queries=%t kill=%t stmt=%t tenant=%t", sawQ, sawQueries, sawKill, sawStmt, sawTenant)
	}
}
