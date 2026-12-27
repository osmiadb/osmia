package watchreg

import (
	"encoding/binary"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/process/memlimit"
)

func memTestWatchID(n uint64) ids.WatchID {
	var b [ids.WatchIDSize]byte
	binary.BigEndian.PutUint64(b[8:], n)
	id, err := ids.WatchIDFromBytes(b[:])
	if err != nil {
		panic(err)
	}
	return id
}

func TestWatchReadRecordsAccounting(t *testing.T) {
	for _, tc := range []struct {
		name   string
		budget int64
	}{
		{name: "limited", budget: 1 << 30},
		{name: "unlimited", budget: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := memlimit.NewBudget(tc.budget)
			r := New(Config{
				Shards:        []ShardInit{{ID: "shard_1", Pos: ShardPos{LSN: 5, CatalogVersion: 1}}},
				ShardMapEpoch: 1,
				Budget:        b,
			})
			key1 := []byte("tbl/row/1")
			key2 := []byte("tbl/row/2")
			h1, _, err := r.RegisterProvisional(t.Context(), Spec{
				ID:              memTestWatchID(1),
				ShardID:         "shard_1",
				BasePos:         Pos{LSN: 5, CatalogVersion: 1, ShardMapEpoch: 1},
				LocalReads:      []commitrequest.Range{commitrequest.Point(key1)},
				ReadRecordBytes: 4096,
			})
			if err != nil {
				t.Fatal(err)
			}
			if got := b.Used(memlimit.WatchReadRecords); got != 4096 {
				t.Fatalf("after RegisterProvisional(h1): Used = %d, want 4096", got)
			}
			if !h1.Promote() {
				t.Fatal("Promote(h1) = false, want true")
			}
			if got := b.Used(memlimit.WatchReadRecords); got != 4096 {
				t.Fatalf("after Promote(h1): Used = %d, want 4096", got)
			}
			h2, _, err := r.RegisterProvisional(t.Context(), Spec{
				ID:              memTestWatchID(2),
				ShardID:         "shard_1",
				BasePos:         Pos{LSN: 5, CatalogVersion: 1, ShardMapEpoch: 1},
				LocalReads:      []commitrequest.Range{commitrequest.Point(key2)},
				ReadRecordBytes: 1024,
			})
			if err != nil {
				t.Fatal(err)
			}
			if got := b.Used(memlimit.WatchReadRecords); got != 5120 {
				t.Fatalf("after RegisterProvisional(h2): Used = %d, want 5120", got)
			}
			h1.Close()
			h1.Close()
			if got := b.Used(memlimit.WatchReadRecords); got != 1024 {
				t.Fatalf("after h1.Close: Used = %d, want 1024", got)
			}
			r.OnShardApplied("shard_1", ShardPos{LSN: 6, CatalogVersion: 1}, []commitrequest.Range{commitrequest.Point(key2)})
			<-h2.Wake()
			if got := b.Used(memlimit.WatchReadRecords); got != 0 {
				t.Fatalf("after h2 invalidated: Used = %d, want 0", got)
			}
			if _, _, err := r.RegisterProvisional(t.Context(), Spec{
				ID:              memTestWatchID(3),
				ShardID:         "shard_1",
				BasePos:         Pos{LSN: 6, CatalogVersion: 1, ShardMapEpoch: 1},
				LocalReads:      []commitrequest.Range{commitrequest.Point(key1)},
				ReadRecordBytes: 2048,
			}); err != nil {
				t.Fatal(err)
			}
			if got := b.Used(memlimit.WatchReadRecords); got != 2048 {
				t.Fatalf("after provisional h3: Used = %d, want 2048", got)
			}
			r.Close()
			if got := b.Used(memlimit.WatchReadRecords); got != 0 {
				t.Fatalf("after Registry.Close: Used = %d, want 0", got)
			}
		})
	}
}
