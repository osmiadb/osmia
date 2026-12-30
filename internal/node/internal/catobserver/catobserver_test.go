package catobserver

import (
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

type funcObserver func(authz.Snapshot, ids.CatalogVersion, clock.Wall)

func (f funcObserver) OnCatalogApplied(snap authz.Snapshot, ver ids.CatalogVersion, now clock.Wall) {
	f(snap, ver, now)
}

type stubSnapshot struct{ tag ids.CatalogVersion }

func (s stubSnapshot) AuthEnabled() bool { return false }
func (s stubSnapshot) LookupTokenByDigest(authz.TokenDigest) (authz.TokenEntry, bool) {
	return authz.TokenEntry{}, false
}
func (s stubSnapshot) TokenByID(ids.ObjectID) (authz.TokenEntry, bool) {
	return authz.TokenEntry{}, false
}
func (stubSnapshot) IssuerByID(ids.ObjectID) (authz.IssuerEntry, bool) {
	return authz.IssuerEntry{}, false
}
func (stubSnapshot) IssuersByClaim(string) []authz.IssuerEntry { return nil }
func (stubSnapshot) Issuers() []authz.IssuerEntry              { return nil }
func (s stubSnapshot) ExpandRoles(direct []authz.RoleName) []authz.RoleName {
	return direct
}
func (s stubSnapshot) HasPrivilege([]authz.RoleName, authz.RequiredPrivilege) bool { return false }
func (stubSnapshot) SchemaTargetByID(ids.ObjectID) (authz.PrivilegeTarget, bool) {
	return authz.PrivilegeTarget{}, false
}
func (stubSnapshot) ObjectIdentityByID(ids.ObjectID) (authz.CatalogObjectIdentity, bool) {
	return authz.CatalogObjectIdentity{}, false
}

func TestRegistryDeduplicatesAndAllowsReentrantNotify(t *testing.T) {
	r := New()
	type event struct {
		snap authz.Snapshot
		ver  ids.CatalogVersion
		now  clock.Wall
	}
	var seen []event
	r.Register(nil)
	r.Register(funcObserver(func(snap authz.Snapshot, ver ids.CatalogVersion, now clock.Wall) {
		seen = append(seen, event{snap: snap, ver: ver, now: now})
		// Re-entrant call with the same version must not deadlock or duplicate.
		r.Notify(snap, ver, now)
	}))
	t0 := clock.WallOf(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	t1 := t0.Add(time.Minute)
	r.Notify(stubSnapshot{tag: 0}, 0, t0)
	if len(seen) != 0 {
		t.Fatalf("version 0 notified observers: %+v", seen)
	}
	r.Notify(stubSnapshot{tag: 5}, 5, t0)
	if len(seen) != 1 {
		t.Fatalf("after version 5, seen len = %d, want 1: %+v", len(seen), seen)
	}
	r.Notify(stubSnapshot{tag: 5}, 5, t1)
	r.Notify(stubSnapshot{tag: 3}, 3, t1)
	if len(seen) != 1 {
		t.Fatalf("duplicate/older versions notified observers: %+v", seen)
	}
	r.Notify(stubSnapshot{tag: 7}, 7, t1)
	if len(seen) != 2 {
		t.Fatalf("seen len = %d, want 2: %+v", len(seen), seen)
	}
	if seen[0].ver != 5 || seen[0].snap.(stubSnapshot).tag != 5 || !seen[0].now.Equal(t0) {
		t.Fatalf("seen[0] = %+v, want (snap=5, ver=5, now=%v)", seen[0], t0)
	}
	if seen[1].ver != 7 || seen[1].snap.(stubSnapshot).tag != 7 || !seen[1].now.Equal(t1) {
		t.Fatalf("seen[1] = %+v, want (snap=7, ver=7, now=%v)", seen[1], t1)
	}
}

func TestRegistryConcurrentNotify(t *testing.T) {
	r := New()
	var (
		mu   sync.Mutex
		seen []ids.CatalogVersion
	)
	r.Register(funcObserver(func(_ authz.Snapshot, ver ids.CatalogVersion, _ clock.Wall) {
		mu.Lock()
		seen = append(seen, ver)
		mu.Unlock()
	}))
	now := clock.WallOf(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	if err := testworkers.Start(8, func(i int) error {
		version := ids.CatalogVersion(i + 1)
		r.Notify(stubSnapshot{tag: version}, version, now)
		r.Notify(stubSnapshot{tag: version}, version, now)
		return nil
	}).Wait(); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) == 0 {
		t.Fatal("expected at least one notification")
	}
	if !slices.Contains(seen, ids.CatalogVersion(8)) {
		t.Fatalf("expected highest version 8 to be observed, got %v", seen)
	}
}
