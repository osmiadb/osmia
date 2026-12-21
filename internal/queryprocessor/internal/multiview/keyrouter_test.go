package multiview

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
)

type stubShard struct{ id ids.ShardID }

func (s stubShard) ID() ids.ShardID                       { return s.id }
func (stubShard) Storage() snapshots.Storage              { return nil }
func (stubShard) Journal() snapshots.Journal              { return nil }
func (stubShard) LeaderTime() time.Time                   { return time.Time{} }
func (stubShard) BeginInFlight() (func(), error)          { return func() {}, nil }
func (stubShard) Snapshots() (*snapshots.Registry, bool)  { return nil, false }
func (stubShard) WaitAllRefTickets(context.Context) error { return nil }

type stubRouter struct {
	data  []Shard
	route map[string]Shard
}

func (r stubRouter) Meta() Shard         { return nil }
func (r stubRouter) Global() Shard       { return nil }
func (r stubRouter) DataShards() []Shard { return r.data }
func (r stubRouter) ShardForTenant(_ ids.TenantTypeID, tenantID string) (Shard, error) {
	sh, ok := r.route[tenantID]
	if !ok {
		return nil, errors.New("unknown tenant")
	}
	return sh, nil
}
func (stubRouter) MetaCatalogVersion(context.Context) (logentry.LSN, error)           { return 0, nil }
func (stubRouter) CatchUpCatalog(context.Context, logentry.LSN, ...ids.ShardID) error { return nil }

func TestColumnarKeysOfATenantRouteToItsShard(t *testing.T) {
	sh1, sh2 := stubShard{id: "shard_1"}, stubShard{id: "shard_2"}
	router := stubRouter{
		data:  []Shard{sh1, sh2},
		route: map[string]Shard{"a": sh1, "tn_0001": sh2, "tn_0042": sh1},
	}
	typeID := ids.TenantTypeID(7)
	byID := map[ids.ShardID]*shardSnap{
		sh1.id: {id: sh1.id, shard: sh1},
		sh2.id: {id: sh2.id, shard: sh2},
	}
	mv := &MultiView{router: router, byID: byID, tableType: map[catalog.ObjectID]ids.TenantTypeID{9: typeID}}
	for _, tn := range []string{"a", "tn_0001", "tn_0042"} {
		kt := keyspace.ForTenant(typeID, tn)
		sh, err := router.ShardForTenant(typeID, tn)
		if err != nil {
			t.Fatal(err)
		}
		w, _ := tablekey.ColumnarWatermarkKey(9, kt)
		m, _ := tablekey.ColumnarMarkKey(9, kt, 3)
		for _, key := range [][]byte{w, m} {
			if sn, err := mv.shardForKey(key); err != nil || sn != byID[sh.ID()] {
				t.Fatalf("the key %x of the tenant %s goes to %v (%v), want %s", key, tn, sn, err, sh.ID())
			}
		}
		ws, _ := tablekey.ColumnarWatermarkSpan(9, kt.Scope())
		ms, _ := tablekey.ColumnarMarkSpan(9, kt.Scope())
		for k, span := range map[keys.Kind]keyspace.Span{keys.ColumnarWatermark: ws, keys.ColumnarMark: ms} {
			if got, single := singleTenantRange(k, span.Start, span.End, typeID); !single || got != kt {
				t.Fatalf("the range of the %s keys of the tenant %s is in the tenant: %t", k.Name(), tn, single)
			}
		}
	}
}

func TestShardViewsReturnsNilUnlessCrossTenantWithMultipleShards(t *testing.T) {
	snaps := []*shardSnap{{id: "shard_1"}, {id: "shard_2"}}
	single := &MultiView{ctx: t.Context(), cross: true, dataShards: snaps[:1]}
	nonCross := &MultiView{ctx: t.Context(), cross: false, dataShards: snaps}
	if single.ShardViews() != nil {
		t.Fatal("single-shard CROSS TENANT MultiView must return nil ShardViews")
	}
	if nonCross.ShardViews() != nil {
		t.Fatal("non-CROSS TENANT MultiView must return nil ShardViews")
	}
}

func TestExpireClosesUnlockedShardAndRecordsError(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	sn := &shardSnap{id: "shard_1", view: closingView{}}
	mv := &MultiView{ctx: ctx, cancel: cancel, all: []*shardSnap{sn}}
	boom := errors.New("expired")
	mv.expire(boom)
	if !errors.Is(ctx.Err(), context.Canceled) {
		t.Fatalf("after expire: ctx.Err() = %v, want context.Canceled", ctx.Err())
	}
	if !sn.closed || !errors.Is(sn.err, boom) {
		t.Fatalf("after expire: closed=%t err=%v, want true, %v", sn.closed, sn.err, boom)
	}
	if err := mv.checkExpired(); !errors.Is(err, boom) {
		t.Fatalf("checkExpired = %v, want %v", err, boom)
	}
}
