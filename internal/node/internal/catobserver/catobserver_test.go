package catobserver

import (
	"os"
	"slices"
	"sync"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

type funcObserver func(ids.CatalogVersion)

func (f funcObserver) OnAuthCatalogChanged(v ids.CatalogVersion) { f(v) }

func TestRegistryDeduplicatesAndAllowsReentrantNotify(t *testing.T) {
	r := New()
	var seen []ids.CatalogVersion
	r.Register(nil)
	r.Register(funcObserver(func(v ids.CatalogVersion) {
		seen = append(seen, v)
		// Re-entrant call with the same version must not deadlock or duplicate.
		r.Notify(v)
	}))
	if r.Notify(0) {
		t.Fatal("version 0 should not notify")
	}
	if !r.Notify(5) {
		t.Fatal("version 5 should notify")
	}
	if r.Notify(5) || r.Notify(3) {
		t.Fatal("duplicate/older versions should not notify")
	}
	if !r.Notify(7) {
		t.Fatal("version 7 should notify")
	}
	if !slices.Equal(seen, []ids.CatalogVersion{5, 7}) {
		t.Fatalf("seen = %v, want [5 7]", seen)
	}
}

func TestRegistryConcurrentNotify(t *testing.T) {
	r := New()
	var (
		mu   sync.Mutex
		seen []ids.CatalogVersion
	)
	r.Register(funcObserver(func(v ids.CatalogVersion) {
		mu.Lock()
		seen = append(seen, v)
		mu.Unlock()
	}))
	if err := testworkers.Start(8, func(i int) error {
		version := ids.CatalogVersion(i + 1)
		r.Notify(version)
		r.Notify(version)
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
