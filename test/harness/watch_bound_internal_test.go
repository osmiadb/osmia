package harness

import (
	"slices"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
)

func TestWatchObservedBoundOf(t *testing.T) {
	sm := shardmap.Default()

	t.Run("global_watch_sets_local_global_and_ref", func(t *testing.T) {
		b, err := watchObservedBoundOf(1, "", history.DecodedWatermark{LSN: 9}, sm)
		if err != nil {
			t.Fatal(err)
		}
		loc, ok := b.Local.Get()
		if !ok || loc.ShardID != shardmap.GlobalID || loc.UpperLSN != 9 {
			t.Fatalf("Local = (%+v, %t), want (%q, 9)", loc, ok, shardmap.GlobalID)
		}
		if got, ok := b.UpperRefLSN.Get(); !ok || got != 9 {
			t.Fatalf("UpperRefLSN = (%d, %t), want (9, true)", got, ok)
		}
	})

	t.Run("shared_commit_for_tenant_watch_sets_only_upper_ref_lsn", func(t *testing.T) {
		b, err := watchObservedBoundOf(2, "watch-loop-t0", history.DecodedWatermark{
			PartitionHasTenant: false,
			TenantTypeID:       0,
			LSN:                7,
		}, sm)
		if err != nil {
			t.Fatal(err)
		}
		if b.Local.IsSome() {
			t.Fatalf("Local must be unset for Global Shard commit on tenant Watch, got %+v", b.Local)
		}
		if got, ok := b.UpperRefLSN.Get(); !ok || got != 7 {
			t.Fatalf("UpperRefLSN = (%d, %t), want (7, true)", got, ok)
		}
	})

	t.Run("tenant_commit_sets_local_shard_and_ref", func(t *testing.T) {
		b, err := watchObservedBoundOf(3, "watch-loop-t0", history.DecodedWatermark{
			PartitionHasTenant: true,
			TenantTypeID:       100,
			LSN:                12,
			RefLSN:             opt.Some[logentry.LSN](7),
		}, sm)
		if err != nil {
			t.Fatal(err)
		}
		wantShard := sm.ShardForTenant(100, "watch-loop-t0")
		loc, ok := b.Local.Get()
		if !ok || loc.ShardID != wantShard || loc.UpperLSN != 12 {
			t.Fatalf("Local = (%+v, %t), want (%q, 12)", loc, ok, wantShard)
		}
		if got, ok := b.UpperRefLSN.Get(); !ok || got != 7 {
			t.Fatalf("UpperRefLSN = (%d, %t), want (7, true)", got, ok)
		}
	})

	t.Run("tenant_commit_with_zero_tenant_type_fails", func(t *testing.T) {
		if _, err := watchObservedBoundOf(4, "watch-loop-t0", history.DecodedWatermark{
			PartitionHasTenant: true,
			TenantTypeID:       0,
			LSN:                12,
		}, sm); err == nil {
			t.Fatal("expected error for zero tenant type ID on tenant partition watermark")
		}
	})
}

func TestWatchEndOf(t *testing.T) {
	t.Run("canceled_without_reason_when_client_cancelled", func(t *testing.T) {
		rec := watchEndOf(1, 2, connect.NewError(connect.CodeCanceled, "canceled"), true)
		if !rec.ClientCancelled {
			t.Fatalf("ClientCancelled = false, want true (rec=%+v)", rec)
		}
		if rec.Reason.IsSome() {
			t.Fatalf("Reason = %+v, want none", rec.Reason)
		}
		if code, ok := rec.Code.Get(); !ok || code != connect.CodeCanceled.String() {
			t.Fatalf("Code = (%q, %t), want (%q, true)", code, ok, connect.CodeCanceled.String())
		}
	})

	t.Run("canceled_without_reason_when_not_client_cancelled", func(t *testing.T) {
		rec := watchEndOf(1, 2, connect.NewError(connect.CodeCanceled, "canceled"), false)
		if rec.ClientCancelled {
			t.Fatalf("ClientCancelled = true, want false (rec=%+v)", rec)
		}
	})

	t.Run("canceled_with_reason_when_client_cancelled", func(t *testing.T) {
		err := remoteReasonErr(t, connect.CodeCanceled, reasons.TenantFenced.Reason())
		rec := watchEndOf(1, 2, err, true)
		if rec.ClientCancelled {
			t.Fatalf("ClientCancelled = true, want false when server returned a reason (rec=%+v)", rec)
		}
		if r, ok := rec.Reason.Get(); !ok || r != reasons.TenantFenced.Reason() {
			t.Fatalf("Reason = (%q, %t), want (%q, true)", r, ok, reasons.TenantFenced.Reason())
		}
		if code, ok := rec.Code.Get(); !ok || code != connect.CodeCanceled.String() {
			t.Fatalf("Code = (%q, %t), want (%q, true)", code, ok, connect.CodeCanceled.String())
		}
	})

	t.Run("nil_error_not_client_cancelled", func(t *testing.T) {
		rec := watchEndOf(1, 2, nil, true)
		if rec.Outcome != history.OK || rec.ClientCancelled {
			t.Fatalf("Outcome=%q ClientCancelled=%t, want (OK, false)", rec.Outcome, rec.ClientCancelled)
		}
	})
}

func TestActiveWatchFromCallResult(t *testing.T) {
	base := watchCallResult{
		watchID:      7,
		watchingMark: opt.Some(2),
		frameMarks:   []int{2, 4},
		changedMarks: []int{4},
		changedLSN:   opt.Some[logentry.LSN](11),
		endedMark:    6,
	}

	t.Run("finished_not_cancelled_sets_ended_mark", func(t *testing.T) {
		res := base
		res.end = history.WatchEndRecord{Reason: opt.Some(reasons.TenantFenced.Reason())}
		got := activeWatchFromCallResult(7, "t0", res, true, 9)
		if got.WatchID != 7 || got.Tenant != "t0" {
			t.Fatalf("WatchID/Tenant = (%d, %q), want (7, %q)", got.WatchID, got.Tenant, "t0")
		}
		if w, ok := got.WatchingAt.Get(); !ok || w != 2 {
			t.Fatalf("WatchingAt = (%d, %t), want (2, true)", w, ok)
		}
		if !slices.Equal(got.FrameMarks, []int{2, 4}) || !slices.Equal(got.ChangedMarks, []int{4}) {
			t.Fatalf("FrameMarks=%v ChangedMarks=%v, want [2 4] [4]", got.FrameMarks, got.ChangedMarks)
		}
		if lsn, ok := got.ChangedLSN.Get(); !ok || lsn != 11 {
			t.Fatalf("ChangedLSN = (%d, %t), want (11, true)", lsn, ok)
		}
		if mark, ok := got.EndedMark.Get(); !ok || mark != 6 {
			t.Fatalf("EndedMark = (%d, %t), want (6, true)", mark, ok)
		}
		if r, ok := got.EndedReason.Get(); !ok || r != reasons.TenantFenced.Reason() {
			t.Fatalf("EndedReason = (%q, %t), want (%q, true)", r, ok, reasons.TenantFenced.Reason())
		}
		if pm, ok := got.PostFenceMark.Get(); !ok || pm != 9 {
			t.Fatalf("PostFenceMark = (%d, %t), want (9, true)", pm, ok)
		}
	})

	t.Run("client_cancelled_clears_ended_mark", func(t *testing.T) {
		res := base
		res.end = history.WatchEndRecord{ClientCancelled: true}
		got := activeWatchFromCallResult(7, "t0", res, true, 9)
		if got.EndedMark.IsSome() {
			t.Fatalf("EndedMark = %+v, want none when ClientCancelled is true", got.EndedMark)
		}
	})

	t.Run("unfinished_clears_ended_mark", func(t *testing.T) {
		res := base
		res.end = history.WatchEndRecord{Reason: opt.Some(reasons.TenantFenced.Reason())}
		got := activeWatchFromCallResult(7, "t0", res, false, 9)
		if got.EndedMark.IsSome() {
			t.Fatalf("EndedMark = %+v, want none when finished is false", got.EndedMark)
		}
	})
}
