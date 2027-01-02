package consumercheck

import (
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func TestARefusedPurgeNamesTheCategoryOfItsEvents(t *testing.T) {
	for _, tc := range []struct {
		step     string
		want     string
		mismatch string
	}{
		{workload.RefusalPurgePending, "pending", "dlq"},
		{workload.RefusalPurgeDLQ, "dlq", "scheduled"},
		{workload.RefusalPurgeScheduled, "scheduled", "pending"},
		{workload.RefusalPurgeOutbox, "outbox", "pending"},
	} {
		for _, got := range []string{tc.want, tc.mismatch} {
			cc := NewChecker()
			var f checkcore.Findings
			env := Env{Findings: &f}
			rec := history.ConsumeRecord{Kind: workload.ConsumeRefusal, Probe: &history.ProbeRecord{
				Step: tc.step, Want: reasons.TenantNotDrained.Reason(), WantCategory: tc.want,
				Outcome: history.Fail, Reason: reasons.TenantNotDrained.Reason(), Category: got,
			}}
			cc.checkRefusal(env, rec)
			switch {
			case got == tc.want && (len(f.Violations()) != 0 || cc.scenes[tc.step] != 1):
				t.Errorf("%s with its category %q gave the violations %v and the scenes %v, want none and the scene", tc.step, got, f.Violations(), cc.scenes)
			case got != tc.want && (len(f.Violations()) != 1 || f.Violations()[0].Invariant != "TN-2" || cc.scenes[tc.step] != 0):
				t.Errorf("%s with the category %q gave the violations %v and the scenes %v, want one of TN-2 and no scene", tc.step, got, f.Violations(), cc.scenes)
			}
		}
	}
}

func TestCheckRefusalAllowsSnapshotExpiredOnlyWhenSnapshotCanExpire(t *testing.T) {
	const life, sent = 0, 3
	for _, tc := range []struct {
		name    string
		invoked opt.Val[int]
		can     bool
		wantErr bool
	}{
		{"can expire", opt.Some(sent), true, false},
		{"cannot expire", opt.Some(sent), false, true},
		{"no invoked position", opt.None[int](), true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cc := NewChecker()
			var f checkcore.Findings
			env := Env{
				Findings: &f,
				CanSnapshotExpire: func(gotLife, gotSent, recorded int) bool {
					if gotLife != life || gotSent != sent || recorded != sent+2 {
						t.Errorf("CanSnapshotExpire window = (%d, %d, %d), want (%d, %d, %d)", gotLife, gotSent, recorded, life, sent, sent+2)
					}
					return tc.can
				},
			}
			rec := history.ConsumeRecord{
				Life: life,
				At:   sent + 2,
				Kind: workload.ConsumeRefusal,
				Probe: &history.ProbeRecord{
					Step:    workload.RefusalUnsettledInTransaction,
					Invoked: tc.invoked,
					Want:    reasons.InvalidRequest.Reason(),
					Outcome: history.Fail,
					Reason:  reasons.SnapshotExpired.Reason(),
				},
			}
			cc.checkRefusal(env, rec)
			vs := f.Violations()
			if !tc.wantErr {
				if len(vs) != 0 {
					t.Errorf("got violations %v, want none", vs)
				}
				if cc.scenes[workload.RefusalUnsettledInTransaction] != 0 {
					t.Errorf("scene count = %d, want 0", cc.scenes[workload.RefusalUnsettledInTransaction])
				}
				return
			}
			expectOnly(t, vs, "TX-3", "SNAPSHOT_EXPIRED")
		})
	}
}
