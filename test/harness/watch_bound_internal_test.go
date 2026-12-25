package harness

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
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
