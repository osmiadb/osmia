package multiview

import (
	"bytes"
	"cmp"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type memKV struct {
	k, v []byte
}

func newEdgeHookView(entries []memKV) *hookView {
	sorted := slices.Clone(entries)
	slices.SortFunc(sorted, func(a, b memKV) int { return bytes.Compare(a.k, b.k) })
	inRange := func(k, lower, upper []byte) bool {
		return bytes.Compare(k, lower) >= 0 && (len(upper) == 0 || bytes.Compare(k, upper) < 0)
	}
	return &hookView{
		scan: func(lower, upper []byte, fn func(key, value []byte) error) error {
			for _, e := range sorted {
				if bytes.Compare(e.k, lower) < 0 {
					continue
				}
				if len(upper) > 0 && bytes.Compare(e.k, upper) >= 0 {
					break
				}
				if err := fn(e.k, e.v); err != nil {
					return err
				}
			}
			return nil
		},
		scanReverse: func(lower, upper []byte, fn func(key, value []byte) error) error {
			for i := len(sorted) - 1; i >= 0; i-- {
				e := sorted[i]
				if !inRange(e.k, lower, upper) {
					continue
				}
				if err := fn(e.k, e.v); err != nil {
					return err
				}
			}
			return nil
		},
	}
}

func TestEdgeLookupsOnSingleViewAndMultiView(t *testing.T) {
	const evID = ids.ObjectID(90)
	noTen := keyspace.NoTenant()
	k1, err := eventkey.EventBySeqKey(evID, noTen, 1)
	if err != nil {
		t.Fatal(err)
	}
	k2, err := eventkey.EventBySeqKey(evID, noTen, 2)
	if err != nil {
		t.Fatal(err)
	}
	k3, err := eventkey.EventBySeqKey(evID, noTen, 3)
	if err != nil {
		t.Fatal(err)
	}
	whole, err := eventkey.EventBySeqSpan(evID, noTen)
	if err != nil {
		t.Fatal(err)
	}
	emptyLo, err := eventkey.EventBySeqKey(evID, noTen, 10)
	if err != nil {
		t.Fatal(err)
	}
	emptyHi, err := eventkey.EventBySeqKey(evID, noTen, 20)
	if err != nil {
		t.Fatal(err)
	}
	entries := []memKV{
		{k: k1, v: []byte("v1")},
		{k: k2, v: []byte("v2")},
		{k: k3, v: []byte("v3")},
	}

	check := func(t *testing.T, label string, firstFn, lastFn func(lo, hi []byte) ([]byte, []byte, bool, error)) {
		t.Helper()
		k, v, found, err := firstFn(whole.Start, whole.End)
		if err != nil || !found || !bytes.Equal(k, k1) || string(v) != "v1" {
			t.Errorf("%s first = (%x, %q, %v, %v), want (%x, v1, true, nil)", label, k, v, found, err, k1)
		}
		k, v, found, err = lastFn(whole.Start, whole.End)
		if err != nil || !found || !bytes.Equal(k, k3) || string(v) != "v3" {
			t.Errorf("%s last = (%x, %q, %v, %v), want (%x, v3, true, nil)", label, k, v, found, err, k3)
		}
		if k, v, found, err := firstFn(emptyLo, emptyHi); err != nil || found || k != nil || v != nil {
			t.Errorf("%s empty first = (%x, %q, %v, %v), want empty", label, k, v, found, err)
		}
		if k, v, found, err := lastFn(emptyLo, emptyHi); err != nil || found || k != nil || v != nil {
			t.Errorf("%s empty last = (%x, %q, %v, %v), want empty", label, k, v, found, err)
		}
	}

	// SingleView.
	hv := newEdgeHookView(entries)
	reg := snapshots.NewRegistry(func() clock.Mono { return clock.MonoFromElapsed(0) })
	handle := snapshots.OpenHandle(hv, reg, time.Unix(10, 0), clock.MonoFromElapsed(0), catalog.NewVersions())
	t.Cleanup(func() { _ = handle.Close() })
	sv := NewSingleView(handle, nil, account.NewRequest(t.Context(), tenant.Key{}, account.User))
	check(t, "SingleView", sv.SnapshotLookupFirst, sv.SnapshotLookupLast)

	// MultiView (single shard for NoTenant; multi-shard for EventEntryGroupSpan).
	globalSh := stubShard{id: "global"}
	dataSh := stubShard{id: "shard_1"}
	globalSnap := &shardSnap{id: globalSh.id, shard: globalSh, view: newEdgeHookView(entries)}
	dataSnap := &shardSnap{id: dataSh.id, shard: dataSh, view: newEdgeHookView(nil)}
	router := stubRouter{global: globalSh, data: []Shard{dataSh}}
	mv := newExpiryMultiView(t, t.Context(), globalSnap, dataSnap)
	mv.router = router
	mv.global = globalSnap
	mv.dataShards = []*shardSnap{dataSnap}
	check(t, "MultiView", mv.SnapshotLookupFirst, mv.SnapshotLookupLast)

	multiSpan := eventkey.EventEntryGroupSpan(evID)
	if _, _, found, err := mv.SnapshotLookupFirst(multiSpan.Start, multiSpan.End); err == nil || found || cmp.Compare(err.Error(), "") == 0 {
		t.Fatalf("MultiView.SnapshotLookupFirst multi-shard = (found=%v, err=%v), want error", found, err)
	}
	if _, _, found, err := mv.SnapshotLookupLast(multiSpan.Start, multiSpan.End); err == nil || found || cmp.Compare(err.Error(), "") == 0 {
		t.Fatalf("MultiView.SnapshotLookupLast multi-shard = (found=%v, err=%v), want error", found, err)
	}
}
