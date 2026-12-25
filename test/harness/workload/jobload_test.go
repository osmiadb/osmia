package workload

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/history"
)

func TestJobLoadGeneratesAllValidOnlineDDLAndControlStatements(t *testing.T) {
	p := &Planner{Tables: []string{"orders", "customers"}}
	steps := NewJobLoad(p, JobLoadConfig{Seed: 42})

	wantKinds := slices.Concat(
		OnlineDDLJobKinds(),
		[]JobOpKind{JobOpPause, JobOpResume, JobOpKill, JobOpQuerySystemJobs},
	)
	if len(steps) != len(wantKinds) {
		t.Fatalf("NewJobLoad len = %d, want %d", len(steps), len(wantKinds))
	}

	seen := map[JobOpKind]bool{}
	for i, sp := range steps {
		seen[sp.Kind] = true
		parsed, err := syntax.Parse(sp.SQL)
		if err != nil {
			t.Fatalf("step %d (%d) SQL %q failed to parse: %v", i, sp.Kind, sp.SQL, err)
		}
		switch sp.Kind {
		case JobOpAddIndex, JobOpAddUnique, JobOpRebuildIndex, JobOpRebuildConstraint,
			JobOpAddCheck, JobOpSetNotNull, JobOpSetTenantType, JobOpAddColumn, JobOpAddLink:
			sj, ok := parsed.Statement.(*syntax.StartJob)
			if !ok {
				t.Fatalf("step %d (%s) parsed as %T, want *syntax.StartJob", i, sp.SQL, parsed.Statement)
			}
			if _, ok := sj.Statement.(*syntax.AlterTable); !ok {
				t.Fatalf("step %d (%s) StartJob body is %T, want *syntax.AlterTable", i, sp.SQL, sj.Statement)
			}
			rec, ok := JobStepInvokeRecord(i, i+1, i+1, 0, 0, sp)
			if !ok {
				t.Fatalf("step %d (%s) returned no JobRecord", i, sp.SQL)
			}
			if _, err := rec.MarshalJSON(); err != nil {
				t.Fatalf("step %d MarshalJSON: %v", i, err)
			}
		case JobOpPause, JobOpResume, JobOpKill:
			if _, ok := parsed.Statement.(*syntax.JobControl); !ok {
				t.Fatalf("step %d (%s) parsed as %T, want *syntax.JobControl", i, sp.SQL, parsed.Statement)
			}
			rec, ok := JobStepInvokeRecord(i, i+1, i+1, 0, 0, sp)
			if !ok {
				t.Fatalf("step %d (%s) returned no JobRecord", i, sp.SQL)
			}
			if _, err := rec.MarshalJSON(); err != nil {
				t.Fatalf("step %d MarshalJSON: %v", i, err)
			}
		case JobOpQuerySystemJobs:
			if _, ok := parsed.Statement.(*syntax.Query); !ok {
				t.Fatalf("step %d (%s) parsed as %T, want *syntax.Query", i, sp.SQL, parsed.Statement)
			}
			if _, ok := JobStepInvokeRecord(i, i+1, i+1, 0, 0, sp); ok {
				t.Fatalf("system.jobs query should not emit a JobRecord")
			}
		}
	}
	for _, k := range wantKinds {
		if !seen[k] {
			t.Errorf("missing job op kind %d", k)
		}
	}

	dry, ok := PlanJobStart(p, JobOpAddIndex, JobLoadConfig{}, history.JobProtocolHTTPJSON, true)
	if !ok || !dry.DryRun || dry.IdempotencyKey.IsSome() || dry.IdempotencyTTL.IsSome() {
		t.Fatalf("dry run spec = (%+v, %v), want DryRun=true with no idempotency key/ttl", dry, ok)
	}
	allSys := PlanJobSystemQuery(p, opt.None[string](), history.JobProtocolGRPC)
	if _, err := syntax.Parse(allSys.SQL); err != nil {
		t.Fatalf("unfiltered system.jobs SQL %q failed to parse: %v", allSys.SQL, err)
	}
}
