package queryprocessor

import (
	"context"
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

type eventWorkAdj struct {
	Adjudicator
	writes uint64
}

func (a *eventWorkAdj) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	a.writes += uint64(len(req.Mutations))
	return a.Adjudicator.Commit(ctx, req)
}

func (a *eventWorkAdj) Alone(ctx context.Context) (Alone, error) {
	al, err := a.Adjudicator.Alone(ctx)
	if err != nil {
		return nil, err
	}
	return &eventWorkAlone{Alone: al, parent: a}, nil
}

type eventWorkAlone struct {
	Alone
	parent *eventWorkAdj
}

func (a *eventWorkAlone) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	a.parent.writes += uint64(len(req.Mutations))
	return a.Alone.Commit(ctx, req)
}

type eventWorkStorage struct {
	Storage
	reads uint64
}

func (s *eventWorkStorage) View() (View, error) {
	v, err := s.Storage.View()
	if err != nil {
		return nil, err
	}
	return eventWorkView{View: v, s: s}, nil
}

type eventWorkView struct {
	View
	s *eventWorkStorage
}

func (v eventWorkView) Get(key []byte) ([]byte, bool, error) {
	if k, ok := keys.KindOf(key); ok && k.Catalog() {
		v.s.reads++
	}
	return v.View.Get(key)
}

func (v eventWorkView) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	return v.View.Scan(lower, upper, func(key, value []byte) error {
		v.s.reads++
		return fn(key, value)
	})
}

func (v eventWorkView) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return v.View.ScanReverse(lower, upper, func(key, value []byte) error {
		v.s.reads++
		return fn(key, value)
	})
}

func seedSiblingCatalog(t *testing.T, p *Processor, n int) {
	t.Helper()
	const batch = 20
	for start := 0; start < n; start += batch {
		end := min(start+batch, n)
		steps := make([]Step, 0, (end-start)*2)
		for i := start; i < end; i++ {
			steps = append(steps,
				step(fmt.Sprintf("CREATE TABLE sib_tbl_%d (id INT64, PRIMARY KEY (id))", i)),
				step(fmt.Sprintf("CREATE EVENT sib_ev_%d (k INT64)", i)),
			)
		}
		if _, _, err := p.ExecuteCatalogTx(t.Context(), steps, nil, nil); err != nil {
			t.Fatalf("seed siblings [%d,%d): %v", start, end, err)
		}
	}
}

func seedSiblingEventGrants(t *testing.T, p *Processor, n int) {
	t.Helper()
	if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{step("CREATE ROLE sib_reader")}, nil, nil); err != nil {
		t.Fatalf("create sib_reader: %v", err)
	}
	const batch = 20
	for start := 0; start < n; start += batch {
		end := min(start+batch, n)
		steps := make([]Step, 0, end-start)
		for i := start; i < end; i++ {
			steps = append(steps, step(fmt.Sprintf("GRANT SELECT ON EVENT sib_ev_%d TO sib_reader", i)))
		}
		if _, _, err := p.ExecuteCatalogTx(t.Context(), steps, nil, nil); err != nil {
			t.Fatalf("seed sibling grants [%d,%d): %v", start, end, err)
		}
	}
}

func TestWorkEventDDLIsolatedFromSiblingCatalogSize(t *testing.T) {
	sizes := workmeter.Sizes{Small: 10, Large: 100}
	type ddlOp struct {
		name string
		prep string
		sql  string
	}
	measure := func(t *testing.T, n int, op ddlOp, withGrants, prewarmBytes bool) uint64 {
		t.Helper()
		e := newEnv(t, true)
		p := e.start(t, &fixedClock{t0})
		seedSiblingCatalog(t, p, n)
		if withGrants {
			seedSiblingEventGrants(t, p, n)
		}
		if op.prep != "" {
			if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{step(op.prep)}, nil, nil); err != nil {
				t.Fatalf("prep %q: %v", op.prep, err)
			}
		}
		if prewarmBytes {
			// ddl.putDefinition calls tx.CatalogBytes() -> catalog.Version.Bytes,
			// which scans catalog.SizeSpans() once per catalog version and caches
			// the sum. Pre-warming the current version isolates EVENT DDL work
			// outside that shared size scan.
			if _, err := p.CatalogBytes(); err != nil {
				t.Fatalf("warm CatalogBytes (n=%d): %v", n, err)
			}
		}
		st := &eventWorkStorage{Storage: p.storage}
		adj := &eventWorkAdj{Adjudicator: p.adj}
		p.storage = st
		p.adj = adj
		if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{step(op.sql)}, nil, nil); err != nil {
			t.Fatalf("exec %q (n=%d): %v", op.sql, n, err)
		}
		if st.reads == 0 || adj.writes == 0 {
			t.Fatalf("%s n=%d non-vacuous baseline failed: reads=%d writes=%d", op.name, n, st.reads, adj.writes)
		}
		return st.reads + adj.writes
	}

	// With catalog.Version.Bytes pre-warmed and zero sibling grants, EVENT DDL
	// itself performs O(1) KV work independent of sibling catalog objects.
	for _, op := range []ddlOp{
		{name: "CreateEvent", sql: "CREATE EVENT probe_ev (a INT64, b STRING)"},
		{name: "AlterEvent", prep: "CREATE EVENT probe_ev (a INT64, b STRING)", sql: "ALTER EVENT probe_ev SET max_age = 1d"},
		{name: "RenameEvent", prep: "CREATE EVENT probe_ev (a INT64, b STRING)", sql: "ALTER EVENT probe_ev RENAME TO probe_ev_2"},
		{name: "DropEvent", prep: "CREATE EVENT probe_ev (a INT64, b STRING)", sql: "DROP EVENT probe_ev"},
	} {
		t.Run("isolated_from_size_and_grant_scans/"+op.name, func(t *testing.T) {
			workmeter.Check(t, op.name+"/meta_reads_plus_writes", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
				return measure(t, n, op, false, true)
			})
		})
	}

	// On an un-warmed catalog version, txn.catalogBytes scans catalog.SizeSpans()
	// once, scaling linearly with sibling catalog entries.
	for _, op := range []ddlOp{
		{name: "CreateEvent", sql: "CREATE EVENT probe_ev (a INT64, b STRING)"},
		{name: "AlterEvent", prep: "CREATE EVENT probe_ev (a INT64, b STRING)", sql: "ALTER EVENT probe_ev SET max_age = 1d"},
	} {
		t.Run("catalog_size_scan/"+op.name, func(t *testing.T) {
			workmeter.Check(t, op.name+"/meta_reads_plus_writes", sizes, workmeter.Proportional{Factor: 10}, func(n int) uint64 {
				return measure(t, n, op, false, false)
			})
		})
	}

	// With one grant per sibling EVENT, ddl.renameObjectGrants and
	// ddl.deleteObjectGrants scan all grant keys (0x0e), scaling linearly with
	// sibling grants.
	for _, op := range []ddlOp{
		{name: "RenameEvent", prep: "CREATE EVENT probe_ev (a INT64, b STRING)", sql: "ALTER EVENT probe_ev RENAME TO probe_ev_2"},
		{name: "DropEvent", prep: "CREATE EVENT probe_ev (a INT64, b STRING)", sql: "DROP EVENT probe_ev"},
	} {
		t.Run("sibling_grant_scan/"+op.name, func(t *testing.T) {
			workmeter.Check(t, op.name+"/meta_reads_plus_writes", sizes, workmeter.Proportional{Factor: 10}, func(n int) uint64 {
				return measure(t, n, op, true, true)
			})
		})
	}
}
