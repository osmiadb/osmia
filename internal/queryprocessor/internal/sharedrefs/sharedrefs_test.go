package sharedrefs

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type stubBarrier struct {
	waits  int
	err    error
	lastTn keyspace.Tenant
}

func (b *stubBarrier) WaitRefTickets(_ context.Context, tn keyspace.Tenant) error {
	b.waits++
	b.lastTn = tn
	return b.err
}

func (b *stubBarrier) WaitAllRefTickets(context.Context) error { return b.err }

type stubView struct {
	snapshots.View
	lsn    logentry.LSN
	catVer logentry.LSN
	closed bool
}

func (v *stubView) LSN() logentry.LSN              { return v.lsn }
func (v *stubView) CatalogVersion() logentry.LSN   { return v.catVer }
func (v *stubView) LeaderTime() opt.Val[ids.Stamp] { return opt.None[ids.Stamp]() }
func (v *stubView) Close() error                   { v.closed = true; return nil }

type stubRef struct {
	views []*stubView
	idx   int
}

func (r *stubRef) ReadIndex(context.Context) (logentry.LSN, error) { return 0, nil }
func (r *stubRef) View() (snapshots.View, error) {
	v := r.views[r.idx]
	r.idx++
	return v, nil
}
func (r *stubRef) PublishedLSN() logentry.LSN               { return 0 }
func (r *stubRef) Wait(context.Context, logentry.LSN) error { return nil }
func (r *stubRef) Check(logentry.LSN, []commitrequest.Range) (commitrequest.Reason, int, bool) {
	return 0, 0, false
}

func TestAlignRetriesOnCatalogMismatchAndClosesStaleSnapshots(t *testing.T) {
	m0 := clock.MonoFromElapsed(0)
	reg := snapshots.NewRegistry(func() clock.Mono { return m0 })
	cats := catalog.NewVersions()
	barrier := &stubBarrier{}
	d1 := &stubView{lsn: 1, catVer: 10}
	g1 := &stubView{lsn: 2, catVer: 11}
	d2 := &stubView{lsn: 3, catVer: 11}
	g2 := &stubView{lsn: 4, catVer: 11}
	ref := &stubRef{views: []*stubView{g1, g2}}
	dataViews := []*stubView{d2}
	dataIdx := 0
	var caughtCalls [][]ids.ShardID
	var caughtTargets []logentry.LSN
	tenantRole, err := TenantShard(TenantAccess{
		ShardID: "shard_1",
		Barrier: barrier,
		Ref:     ref,
	})
	if err != nil {
		t.Fatal(err)
	}
	coord := NewCoordinator(Deps{
		Role:      tenantRole,
		Snapshots: reg,
		Catalogs:  cats,
		Now:       func() time.Time { return time.Unix(10, 0) },
		MonoNow:   func() clock.Mono { return m0 },
		ReadLSN:   func(context.Context) (logentry.LSN, error) { return 1, nil },
		ConfirmedSnapshot: func(context.Context, logentry.LSN) (*snapshots.Handle, error) {
			v := dataViews[dataIdx]
			dataIdx++
			return snapshots.OpenHandle(v, reg, time.Unix(10, 0), m0, cats), nil
		},
		SnapshotAt: func(context.Context, logentry.LSN, bool) (*snapshots.Handle, error) {
			return nil, errors.New("unexpected SnapshotAt")
		},
		CatchUpCatalog: func(_ context.Context, target logentry.LSN, shardIDs ...ids.ShardID) error {
			caughtTargets = append(caughtTargets, target)
			caughtCalls = append(caughtCalls, append([]ids.ShardID(nil), shardIDs...))
			return nil
		},
		MinCatalogVersion: func(context.Context) (logentry.LSN, bool) { return 0, false },
	})
	s := snapshots.OpenHandle(d1, reg, time.Unix(10, 0), m0, cats)
	data, shared, err := coord.Align(t.Context(), tenant.Key{}, s, 0, func(*snapshots.Handle) (bool, error) { return true, nil })
	if err != nil {
		t.Fatal(err)
	}
	if !d1.closed || !g1.closed {
		t.Fatalf("stale handles must be closed on retry: d1=%t g1=%t", d1.closed, g1.closed)
	}
	if len(caughtCalls) < 2 || caughtTargets[1] != 11 || len(caughtCalls[1]) != 2 || caughtCalls[1][0] != "shard_1" || caughtCalls[1][1] != shardmap.GlobalID {
		t.Fatalf("catchUp calls = (%v, %v), want retry targeting 11 on [shard_1 global]", caughtTargets, caughtCalls)
	}
	if data.CatalogVersion() != 11 || shared.CatalogVersion() != 11 {
		t.Fatalf("aligned versions = (%d, %d), want (11, 11)", data.CatalogVersion(), shared.CatalogVersion())
	}
	if barrier.waits != 3 {
		t.Fatalf("barrier waits = %d, want 3", barrier.waits)
	}
	if err := errors.Join(data.Close(), shared.Close()); err != nil {
		t.Fatal(err)
	}
}

func TestTenantSnapshotPropagatesBarrierError(t *testing.T) {
	want := errors.New("barrier failed")
	tenantRole, err := TenantShard(TenantAccess{
		ShardID: "shard_1",
		Barrier: &stubBarrier{err: want},
		Ref:     &stubRef{},
	})
	if err != nil {
		t.Fatal(err)
	}
	coord := NewCoordinator(Deps{
		Role:      tenantRole,
		Snapshots: nil,
		Catalogs:  nil,
		Now:       nil,
		MonoNow:   nil,
		ReadLSN:   nil,
		ConfirmedSnapshot: func(context.Context, logentry.LSN) (*snapshots.Handle, error) {
			t.Fatal("ConfirmedSnapshot must not run when barrier fails")
			return nil, nil
		},
		SnapshotAt:        nil,
		CatchUpCatalog:    nil,
		MinCatalogVersion: nil,
	})
	if _, err := coord.TenantSnapshot(t.Context(), tenant.Key{}, 0); !errors.Is(err, want) {
		t.Fatalf("TenantSnapshot = %v, want %v", err, want)
	}
}

func TestShardRoleTopologyAndRefAccess(t *testing.T) {
	ref := &stubRef{}
	barrier := &stubBarrier{}
	metaRole, err := MetaShard(ref)
	if err != nil {
		t.Fatal(err)
	}
	tenantRole, err := TenantShard(TenantAccess{ShardID: "shard_1", Barrier: barrier, Ref: ref})
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name      string
		role      ShardRole
		multi     bool
		hasCross  bool
		hasTenant bool
	}{
		{"single", SingleShard(), false, false, false},
		{"global", GlobalShard(), true, false, false},
		{"meta", metaRole, true, true, false},
		{"tenant", tenantRole, true, true, true},
	}
	for _, tc := range cases {
		coord := NewCoordinator(Deps{
			Role:              tc.role,
			Snapshots:         nil,
			Catalogs:          nil,
			Now:               nil,
			MonoNow:           nil,
			ReadLSN:           nil,
			ConfirmedSnapshot: nil,
			SnapshotAt:        nil,
			CatchUpCatalog:    nil,
			MinCatalogVersion: nil,
		})
		if got := coord.IsMultiShard(); got != tc.multi {
			t.Errorf("%s: IsMultiShard = %t, want %t", tc.name, got, tc.multi)
		}
		if ra, ok := coord.CrossRef(); ok != tc.hasCross || (ok && ra.Ref() != ref) {
			t.Errorf("%s: CrossRef = (%v, %t), want has=%t", tc.name, ra, ok, tc.hasCross)
		}
		if ta, ok := coord.TenantAccess(); ok != tc.hasTenant || (ok && (ta.Barrier != barrier || ta.Ref() != ref)) {
			t.Errorf("%s: TenantAccess = (%v, %t), want has=%t", tc.name, ta, ok, tc.hasTenant)
		}
	}
	for _, tc := range []struct {
		name string
		fn   func() (ShardRole, error)
	}{
		{"meta nil ref", func() (ShardRole, error) { return MetaShard(nil) }},
		{"tenant empty shard ID", func() (ShardRole, error) { return TenantShard(TenantAccess{ShardID: "", Barrier: barrier, Ref: ref}) }},
		{"tenant nil barrier", func() (ShardRole, error) {
			return TenantShard(TenantAccess{ShardID: "shard_1", Barrier: nil, Ref: ref})
		}},
		{"tenant nil ref", func() (ShardRole, error) {
			return TenantShard(TenantAccess{ShardID: "shard_1", Barrier: barrier, Ref: nil})
		}},
	} {
		role, err := tc.fn()
		if err == nil || role != nil {
			t.Errorf("%s: got (%v, %v), want (nil, error)", tc.name, role, err)
		}
	}
}

func TestWalkStmtNilIsConservative(t *testing.T) {
	got, err := walkStmt(nil, nil)
	if err != nil || !got {
		t.Fatalf("walkStmt(nil) = (%t, %v), want (true, nil)", got, err)
	}
}

func TestWalkStmtFollowsRefLinkPathToSharedTable(t *testing.T) {
	c := newSharedDLQCatalog()
	for _, tc := range []struct {
		sql  string
		want bool
	}{
		{"SELECT t.plan.lim FROM tasks AS t", true},
		{"SELECT t.proj.tier.lim FROM tasks AS t", true},
		{"SELECT t.proj.name FROM tasks AS t", false},
	} {
		p, perr := syntax.Parse(tc.sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", tc.sql, perr)
		}
		got, err := walkStmt(p.Statement, c)
		if err != nil || got != tc.want {
			t.Fatalf("walkStmt(%q) = (%t, %v), want (%t, nil)", tc.sql, got, err, tc.want)
		}
	}
}
