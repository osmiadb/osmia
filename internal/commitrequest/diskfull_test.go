package commitrequest

import "testing"

func TestDefaultDiskFullPolicyClassifiesAllStreamOps(t *testing.T) {
	cases := []struct {
		name string
		op   StreamOp
		want DiskFullPolicy
	}{
		{"StreamEmit", StreamEmit{}, DiskFullRejectClient},
		{"StreamTruncate", StreamTruncate{}, DiskFullAdmitClient},
		{"StreamPurgeTenant", StreamPurgeTenant{}, DiskFullAdmitClient},
		{"StreamExpire", StreamExpire{}, DiskFullAllowInternal},
		{"StreamPromote", StreamPromote{}, DiskFullAllowInternal},
		{"StreamCancel", StreamCancel{}, DiskFullAdmitClient},
		{"StreamExtend", StreamExtend{}, DiskFullAdmitClient},
		{"ConsumerDeliver", ConsumerDeliver{}, DiskFullAllowInternal},
		{"ConsumerSettle", ConsumerSettle{}, DiskFullAdmitClient},
		{"ConsumerExpire", ConsumerExpire{}, DiskFullAllowInternal},
		{"ConsumerBackfill", ConsumerBackfill{}, DiskFullAllowInternal},
		{"ConsumerRedrive", ConsumerRedrive{}, DiskFullRejectClient},
		{"ConsumerDeleteDLQ", ConsumerDeleteDLQ{}, DiskFullRejectClient},
		{"ConsumerSeek", ConsumerSeek{}, DiskFullRejectClient},
		{"ConsumerInsertDLQ", ConsumerInsertDLQ{}, DiskFullRejectClient},
		{"ScheduleFire", ScheduleFire{}, DiskFullAllowInternal},
		{"ScheduleLiquidate", ScheduleLiquidate{}, DiskFullAllowInternal},
		{"OutboxEmit", OutboxEmit{}, DiskFullRejectClient},
		{"OutboxDeliver", OutboxDeliver{}, DiskFullRejectClient},
		{"OutboxAck", OutboxAck{}, DiskFullAllowInternal},
		{"OutboxRetireDedup", OutboxRetireDedup{}, DiskFullAllowInternal},
		{"OutboxClearPendingRetire", OutboxClearPendingRetire{}, DiskFullAllowInternal},
		{"OutboxDiscard", OutboxDiscard{}, DiskFullAllowInternal},
		{"OutboxDrop", OutboxDrop{}, DiskFullAdmitClient},
		{"OutboxRecordCutoff", OutboxRecordCutoff{}, DiskFullAllowInternal},
		{"OutboxSweep", OutboxSweep{}, DiskFullAllowInternal},
		{"TenantPurge", TenantPurge{}, DiskFullAdmitClient},
	}
	if len(cases) != 27 {
		t.Fatalf("got %d StreamOp cases, want 27", len(cases))
	}
	for _, tc := range cases {
		if got := tc.op.DefaultDiskFullPolicy(); got != tc.want {
			t.Errorf("%s.DefaultDiskFullPolicy() = %s, want %s", tc.name, got, tc.want)
		}
		if got := DefaultDiskFullPolicy([]StreamOp{tc.op}); got != tc.want {
			t.Errorf("DefaultDiskFullPolicy([%s]) = %s, want %s", tc.name, got, tc.want)
		}
	}
	if got := DefaultDiskFullPolicy(nil); got != DiskFullPolicyUnset {
		t.Fatalf("DefaultDiskFullPolicy(nil) = %s, want unset", got)
	}
	if got := DefaultDiskFullPolicy([]StreamOp{StreamTruncate{}, StreamEmit{}}); got != DiskFullRejectClient {
		t.Fatalf("mixed [Truncate, Emit] = %s, want reject_client", got)
	}
	if got := StrictestDiskFullPolicy(DiskFullRejectClient, DiskFullPolicyUnset); got != DiskFullPolicyUnset {
		t.Fatalf("StrictestDiskFullPolicy(reject, unset) = %s, want unset", got)
	}
}
