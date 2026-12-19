package consumercheck

import (
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func TestARefusedPurgeNamesTheCategoryOfItsEvents(t *testing.T) {
	for _, got := range []string{"outbox", "pending"} {
		cc := NewChecker()
		var f checkcore.Findings
		env := Env{Findings: &f}
		rec := history.ConsumeRecord{Kind: workload.ConsumeRefusal, Probe: &history.ProbeRecord{
			Step: workload.RefusalPurgeOutbox, Want: reasons.TenantNotDrained.Reason(), WantCategory: "outbox",
			Outcome: history.Fail, Reason: reasons.TenantNotDrained.Reason(), Category: got,
		}}
		cc.checkRefusal(env, rec)
		switch {
		case got == "outbox" && (len(f.Violations()) != 0 || cc.scenes[workload.RefusalPurgeOutbox] != 1):
			t.Errorf("a refusal with its category gave the violations %v and the scenes %v, want none and the scene", f.Violations(), cc.scenes)
		case got != "outbox" && (len(f.Violations()) != 1 || f.Violations()[0].Invariant != "TN-2"):
			t.Errorf("a refusal with the category %q gave the violations %v, want one of TN-2", got, f.Violations())
		}
	}
}
