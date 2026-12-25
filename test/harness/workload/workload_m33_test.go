package workload

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/history"
)

func TestM33CompletedAndStatsLoadsDeterminismAndStructure(t *testing.T) {
	c1 := NewCompletedLoad(CompletedLoadConfig{Seed: 42, Steps: 18, Tenants: []string{"t0", "t1"}})
	c2 := NewCompletedLoad(CompletedLoadConfig{Seed: 42, Steps: 18, Tenants: []string{"t0", "t1"}})
	if !reflect.DeepEqual(c1, c2) {
		t.Fatal("NewCompletedLoad is not deterministic for identical seeds")
	}
	var sawAlter, sawSettle, sawRead, sawAsync, sawSchedule bool
	for i, step := range c1 {
		if len(step.Steps) == 0 {
			t.Fatalf("completed step %d has no SQL steps", i)
		}
		for j, s := range step.Steps {
			if _, err := syntax.Parse(s.SQL); err != nil {
				t.Fatalf("completed step %d.%d invalid SQL %q: %v", i, j, s.SQL, err)
			}
		}
		req := CompletedStepRequest(history.EntryGRPC, 0, step)
		if tag, ok := req.Tag.Get(); !ok || tag == "" {
			t.Fatalf("completed step %d missing pre-send Tag", i)
		}
		switch step.Kind {
		case CompletedOpAlter:
			sawAlter = true
			if len(step.Steps) != 1 {
				t.Fatalf("alter step %d has %d steps, want 1", i, len(step.Steps))
			}
		case CompletedOpSettleAndEmit:
			sawSettle = true
			if len(step.CausalSettlements) < 2 || len(step.CausalEmits) != 1 {
				t.Fatalf("completed step %d missing causal metadata: %+v", i, step)
			}
			// Every causal settlement must correspond 1-to-1 to a real SQL
			// settlement step (never fabricated, never SettleExtend).
			if len(step.Steps) != len(step.CausalSettlements)+1 {
				t.Fatalf("completed step %d has %d SQL steps for %d settlements", i, len(step.Steps), len(step.CausalSettlements))
			}
			for j, cs := range step.CausalSettlements {
				if cs.Action == history.SettleExtend || cs.Action == history.SettleExtendScheduled {
					t.Fatalf("completed step %d settlement %d uses non-causal action %q", i, j, cs.Action)
				}
				wantPrefix := strings.ToUpper(cs.Action) + " ON " + cs.Target + " '"
				if !strings.HasPrefix(step.Steps[j].SQL, wantPrefix) {
					t.Fatalf("completed step %d.%d SQL %q does not match settlement %+v", i, j, step.Steps[j].SQL, cs)
				}
				if cs.Target == "m33_sched" {
					sawSchedule = true
					if cs.Tenant != "" || step.Tenant != "" {
						t.Fatalf("schedule step %d carried tenant %q / %q, want empty", i, step.Tenant, cs.Tenant)
					}
				}
			}
			emitSQL := step.Steps[len(step.Steps)-1].SQL
			em := step.CausalEmits[0]
			if !em.Kind.Valid() {
				t.Fatalf("completed step %d has invalid emit kind %q", i, em.Kind)
			}
			if em.Kind == history.CausalEmitOutbox {
				sawAsync = true
				wantSub := "VALUES ('" + em.Tenant + "', 'm33'"
				if !strings.HasPrefix(emitSQL, "EMIT ASYNC INTO ") || !strings.Contains(emitSQL, wantSub) {
					t.Fatalf("EMIT ASYNC step %d SQL %q does not match emit destination %+v", i, emitSQL, em)
				}
			}
		case CompletedOpRead:
			sawRead = true
		}
	}
	if !sawAlter || !sawSettle || !sawRead || !sawAsync || !sawSchedule {
		t.Fatalf("completed load coverage: alter=%t settle=%t read=%t async=%t schedule=%t", sawAlter, sawSettle, sawRead, sawAsync, sawSchedule)
	}

	// Verify custom real deliveries are consumed verbatim without fabrication.
	real := []CompletedDelivery{
		{EventID: "019512ef-0000-7000-8000-aaaaaaaaaaa1", Receipt: "real-r1", Target: CwFanName, Tenant: "t0"},
		{EventID: "019512ef-0000-7000-8000-aaaaaaaaaaa2", Receipt: "real-r2", Target: CwFanName, Tenant: "t0"},
	}
	withReal := NewCompletedLoad(CompletedLoadConfig{Seed: 1, Steps: 30, Tenants: []string{"t0"}, Deliveries: real})
	var (
		foundFan bool
		gotIDs   []string
	)
	for _, step := range withReal {
		if step.Kind != CompletedOpSettleAndEmit {
			continue
		}
		var stepIDs []string
		for _, cs := range step.CausalSettlements {
			if cs.Target == CwFanName {
				stepIDs = append(stepIDs, cs.EventID)
			}
		}
		if len(stepIDs) > 0 {
			foundFan = true
			gotIDs = stepIDs
			break
		}
	}
	if !foundFan {
		t.Fatalf("NewCompletedLoad generated no settle step targeting %q", CwFanName)
	}
	if len(gotIDs) != 2 {
		t.Fatalf("real deliveries count = %d, want 2: got %v", len(gotIDs), gotIDs)
	}
	slices.Sort(gotIDs)
	if gotIDs[0] != real[0].EventID || gotIDs[1] != real[1].EventID {
		t.Fatalf("real deliveries not used verbatim: got %v, want %v", gotIDs, []string{real[0].EventID, real[1].EventID})
	}

	s1 := NewStatsLoad(StatsLoadConfig{Seed: 99, Steps: 20})
	s2 := NewStatsLoad(StatsLoadConfig{Seed: 99, Steps: 20})
	if !reflect.DeepEqual(s1, s2) {
		t.Fatal("NewStatsLoad is not deterministic for identical seeds")
	}
	tenantSpec := catalog.SystemViewSpecOf(systemviews.TenantStats)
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
			if req.Method() != history.MethodQuery {
				t.Fatalf("stats query step %d has method %q, want Query", i, req.Method())
			}
		case StatsOpReadQueries:
			sawQueries = true
		case StatsOpKillQuery:
			sawKill = true
			ctrl, ok := req.Control()
			if !ok || req.Method() != history.MethodControl {
				t.Fatalf("stats kill step %d has method %q, want Control", i, req.Method())
			}
			if !ctrl.KillTargetUUID.IsSome() {
				t.Fatalf("stats kill step %d missing KillTargetUUID", i)
			}
		case StatsOpReadStatementStats:
			sawStmt = true
		case StatsOpReadTenantStats:
			sawTenant = true
			var mode catalog.QueryMode
			switch {
			case strings.HasPrefix(strings.ToUpper(step.SQL), "CROSS TENANT "):
				mode = catalog.ModeCrossTenant
			case step.Tenant != "":
				mode = catalog.ModeTenant
			default:
				mode = catalog.ModeNoTenant
			}
			if !step.FailsWith.IsSome() && !tenantSpec.Allows(mode) {
				t.Fatalf("stats tenant_stats step %d mode %d is disallowed by catalog spec (SQL=%q Tenant=%q)", i, mode, step.SQL, step.Tenant)
			}
			if step.Tenant != "" {
				t.Fatalf("stats tenant_stats step %d set Tenant=%q, want empty for ModeCrossTenant", i, step.Tenant)
			}
		}
	}
	if !sawQ || !sawQueries || !sawKill || !sawStmt || !sawTenant {
		t.Fatalf("stats load coverage: q=%t queries=%t kill=%t stmt=%t tenant=%t", sawQ, sawQueries, sawKill, sawStmt, sawTenant)
	}
}
