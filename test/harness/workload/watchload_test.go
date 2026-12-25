package workload

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/history"
)

func TestNewWatchLoadDeterministicAndParseable(t *testing.T) {
	cfg := WatchLoadConfig{Seed: 42}
	a := NewWatchLoad(cfg)
	b := NewWatchLoad(cfg)
	if len(a) != len(b) || len(a) != 16 {
		t.Fatalf("len(a)=%d len(b)=%d, want 16", len(a), len(b))
	}
	seen := map[WatchSpecKind]bool{}
	for i := range a {
		if a[i].Kind != b[i].Kind || a[i].SQL != b[i].SQL || a[i].Protocol != b[i].Protocol || a[i].Tag != b[i].Tag {
			t.Fatalf("spec %d differed between runs: %+v vs %+v", i, a[i], b[i])
		}
		if !slices.EqualFunc(a[i].Params, b[i].Params, func(x, y history.Value) bool {
			return history.RowText([]history.Value{x}) == history.RowText([]history.Value{y})
		}) {
			t.Fatalf("spec %d params differed between runs", i)
		}
		seen[a[i].Kind] = true
		if _, err := syntax.Parse(a[i].SQL); err != nil {
			t.Errorf("spec %d (%s) SQL failed to parse: %v (sql=%q)", i, a[i].Tag, err, a[i].SQL)
		}
		for _, ddl := range a[i].DDLSteps {
			if _, err := syntax.Parse(ddl); err != nil {
				t.Errorf("spec %d (%s) DDL failed to parse: %v (sql=%q)", i, a[i].Tag, err, ddl)
			}
		}
		inv := WatchInvokeOf(i, 0, a[i], opt.None[string](), opt.None[history.DecodedWatermark]())
		if inv.SQL != a[i].SQL || inv.Tag != opt.Some(a[i].Tag) {
			t.Fatalf("WatchInvokeOf mismatch for %s", a[i].Tag)
		}
	}
	wantKinds := []WatchSpecKind{
		WatchSpecTenantTable,
		WatchSpecGlobalTable,
		WatchSpecMultiHopLink,
		WatchSpecSharedJoin,
		WatchSpecSubquery,
		WatchSpecLimitPage,
		WatchSpecOrderBySwitch,
		WatchSpecStream,
		WatchSpecScheduledEvents,
		WatchSpecDeadLetters,
		WatchSpecBaseUnnest,
		WatchSpecKillWatch,
		WatchSpecAuthRevoke,
		WatchSpecFenceChange,
		WatchSpecDropRecreate,
		WatchSpecRename,
	}
	for _, k := range wantKinds {
		if !seen[k] {
			t.Errorf("missing WatchSpecKind %d", k)
		}
	}
}
