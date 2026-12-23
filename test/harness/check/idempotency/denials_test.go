package idempotency_test

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/idempotency"
	"github.com/osmiadb/osmia/test/harness/history"
)

func TestCheckKeysWithAuthSuppressesOnlyVerifiedDenials(t *testing.T) {
	t0 := time.Unix(100, 0).UTC()
	step1 := history.Step{SQL: "INSERT INTO t (id) VALUES (1)"}
	ops := []history.Op{
		{
			Invoked:  1,
			Ended:    2,
			Request:  &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k"), TTLSeconds: opt.Some[int64](3600), Steps: []history.Step{step1}}, TokenName: opt.Some("tok_app"), RoleNames: []string{"app"}},
			Outcome:  history.OK,
			Response: &history.Response{Results: []history.StepResult{{ChangedCount: 1}}},
		},
		{
			Invoked: 3,
			Ended:   4,
			Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k"), TTLSeconds: opt.Some[int64](3600), Steps: []history.Step{step1}}, TokenName: opt.Some("tok_app"), RoleNames: []string{"app"}},
			Outcome: history.Fail,
			Code:    "permission_denied",
			Reason:  "PERMISSION_DENIED_TEST",
		},
	}
	h, idx, fVerified := newTestState(ops, map[int][]logentry.LSN{0: {1}}, map[logentry.LSN]int{1: 0}, []logentry.LSN{1, 2}, map[logentry.LSN]time.Time{1: t0, 2: t0.Add(time.Second)}, nil)
	parseAndGroup(t, h, idx)
	verified := map[int]checkcore.AuthDenial{
		1: {Code: "permission_denied", Reason: "PERMISSION_DENIED_TEST", Basis: checkcore.DenialBasisInsufficientPrivilege},
	}
	idempotency.CheckKeysWithAuth(h, idx, checkcore.NewPurgeIndex(h), fVerified, h.Done(), verified)
	if len(fVerified.Violations()) != 0 {
		t.Fatalf("verified denial produced TX-6 violations: %v", fVerified.Violations())
	}

	_, idx2, fUnverified := newTestState(ops, map[int][]logentry.LSN{0: {1}}, map[logentry.LSN]int{1: 0}, []logentry.LSN{1, 2}, map[logentry.LSN]time.Time{1: t0, 2: t0.Add(time.Second)}, nil)
	parseAndGroup(t, h, idx2)
	idempotency.CheckKeysWithAuth(h, idx2, checkcore.NewPurgeIndex(h), fUnverified, h.Done(), nil)
	if len(fUnverified.Violations()) == 0 {
		t.Fatal("unverified denial must still trigger TX-6 violation")
	}
}
