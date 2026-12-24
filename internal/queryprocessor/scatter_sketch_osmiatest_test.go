//go:build osmiatest

package queryprocessor

import (
	"errors"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/multiview"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// Each view of ShardViews reads the keys of the tenants of its shard alone:
// a scan of the range of one tenant, a reverse scan of it, and a read of one
// key give the rows of the tenant on the view of its shard, and nothing on
// the other views. A scan of all the tenants gives each view the rows of its
// shard, and the views together each row once.
func TestShardViewsReadTheKeysOfTheirShardAlone(t *testing.T) {
	e := newMultiEnv(t)
	byShard, n := populateObs(e, 4)
	typeID := tkStringID(t, e.query)
	router := mvRouterAdapter{r: e.router, admission: SlotCounted}
	metaSnap, err := multiview.OpenShardSnapshot(t.Context(), router.Meta())
	if err != nil {
		t.Fatal(err)
	}
	var snaps []*multiview.ShardSnap
	for _, sh := range router.DataShards() {
		sn, err := multiview.OpenShardSnapshot(t.Context(), sh)
		if err != nil {
			metaSnap.CloseView(multiview.ErrQueryEnded)
			t.Fatal(err)
		}
		snaps = append(snaps, sn)
	}
	var tableID uint64
	rawView, err := e.router.DataShards()[0].Storage().View()
	if err != nil {
		t.Fatal(err)
	}
	err = rawView.Scan(keys.TableRow.Tag(), keys.TableRow.End(), func(key, _ []byte) error {
		_, tableID, _ = keyspace.GroupID(key)
		return multiview.ErrChunkFull
	})
	_ = rawView.Close()
	if err != nil && !errors.Is(err, multiview.ErrChunkFull) || tableID == 0 {
		t.Fatalf("find the table obs: %v", err)
	}
	mv := multiview.Open(t.Context(), multiview.OpenConfig{
		Router:   router,
		Meta:     metaSnap,
		Global:   nil,
		Shared:   nil,
		Data:     snaps,
		Cross:    true,
		Taken:    t0,
		Catalogs: e.catalogs,
		Request:  account.NewRequest(t.Context(), tenant.Key{}, account.User),
	})
	t.Cleanup(func() { _ = mv.Close() })
	views := mv.ShardViews()
	if len(views) != len(snaps) {
		t.Fatalf("ShardViews gives %d views, want %d", len(views), len(snaps))
	}
	count := func(scan func(lower, upper []byte, fn func(key, value []byte) error) error, span keyspace.Span) (int, [][]byte) {
		var got [][]byte
		if err := scan(span.Start, span.End, func(key, _ []byte) error {
			got = append(got, slices.Clone(key))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return len(got), got
	}
	all, err := tablekey.TableRowSpan(ids.ObjectID(tableID), keyspace.AllTenants())
	if err != nil {
		t.Fatal(err)
	}
	total := 0
	for _, sid := range shardmap.DefaultDataShardIDs() {
		tn := byShard[sid][0]
		span, err := tablekey.TableRowSpan(ids.ObjectID(tableID), keyspace.ForTenant(ids.TenantTypeID(typeID), tn).Scope())
		if err != nil {
			t.Fatal(err)
		}
		for i, v := range views {
			own := snaps[i].ID() == sid
			fwd := v.Txn.(*multiview.MultiView)
			got, rows := count(fwd.SnapshotLookupRange, span)
			rev, _ := count(fwd.SnapshotLookupRangeReverse, span)
			if want := map[bool]int{true: 4, false: 0}[own]; got != want || rev != want {
				t.Fatalf("the view of %s reads %d and %d rows of the tenant %s of %s, want %d", snaps[i].ID(), got, rev, tn, sid, want)
			}
			if own {
				if _, found, err := fwd.SnapshotLookup(rows[0]); err != nil || !found {
					t.Fatalf("the view of %s does not read a row of its tenant: %v", sid, err)
				}
				for j, other := range views {
					if j == i {
						continue
					}
					if _, found, err := other.Txn.SnapshotLookup(rows[0]); err != nil || found {
						t.Fatalf("the view of %s reads a row of the shard %s: %t, %v", snaps[j].ID(), sid, found, err)
					}
				}
			}
		}
	}
	for i, v := range views {
		got, _ := count(v.Txn.SnapshotLookupRange, all)
		if got != 12 {
			t.Fatalf("the view of %s reads %d rows of all the tenants, want 12", snaps[i].ID(), got)
		}
		total += got
	}
	if total != n {
		t.Fatalf("the views read %d rows together, want %d", total, n)
	}
}
