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

func TestWorkEventDDLIsolatedFromSiblingCatalogSize(t *testing.T) {
	sizes := workmeter.Sizes{Small: 10, Large: 100}
	type ddlOp struct {
		name string
		sql  string
		prep string
	}
	ops := []ddlOp{
		{name: "CreateEvent", sql: "CREATE EVENT probe_ev (a INT64, b STRING)"},
		{name: "AlterEvent", prep: "CREATE EVENT probe_ev (a INT64, b STRING)", sql: "ALTER EVENT probe_ev SET max_age = 1d"},
		{name: "DropEvent", prep: "CREATE EVENT probe_ev (a INT64, b STRING)", sql: "DROP EVENT probe_ev"},
	}

	for _, cache := range []string{"cold", "warm"} {
		for _, op := range ops {
			t.Run(cache+"/"+op.name, func(t *testing.T) {
				var lastReads, lastWrites uint64
				workmeter.Check(t, cache+"/"+op.name+"/meta_reads_plus_writes", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
					e := newEnv(t, true)
					p := e.start(t, &fixedClock{t0})
					seedSiblingCatalog(t, p, n)
					if op.prep != "" {
						if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{step(op.prep)}, nil, nil); err != nil {
							t.Fatalf("prep %q: %v", op.prep, err)
						}
					}
					if cache == "warm" {
						warmSQL := "CREATE EVENT warm_ev (a INT64, b STRING)"
						switch op.name {
						case "AlterEvent":
							if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{step(warmSQL)}, nil, nil); err != nil {
								t.Fatalf("warm prep: %v", err)
							}
							warmSQL = "ALTER EVENT warm_ev SET max_age = 1d"
						case "DropEvent":
							if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{step(warmSQL)}, nil, nil); err != nil {
								t.Fatalf("warm prep: %v", err)
							}
							warmSQL = "DROP EVENT warm_ev"
						}
						if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{step(warmSQL)}, nil, nil); err != nil {
							t.Fatalf("warm %q: %v", warmSQL, err)
						}
					}
					// Pre-warm catalog.Version.Bytes for the current catalog version.
					// On a cold catalog version, origin/main's ddl.putDefinition calls
					// tx.CatalogBytes() -> v.Bytes(s.Scan), which scans SizeSpans()
					// once per catalog version across all CREATE/ALTER DDL kinds and
					// caches the sum. Warming it here isolates EVENT DDL itself from
					// that shared pre-existing cold-cache scan.
					if _, err := p.CatalogBytes(); err != nil {
						t.Fatalf("warm CatalogBytes (n=%d): %v", n, err)
					}
					st := &eventWorkStorage{Storage: p.storage}
					adj := &eventWorkAdj{Adjudicator: p.adj}
					p.storage = st
					p.adj = adj
					if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{step(op.sql)}, nil, nil); err != nil {
						t.Fatalf("exec %q (n=%d): %v", op.sql, n, err)
					}
					lastReads, lastWrites = st.reads, adj.writes
					if lastReads == 0 || lastWrites == 0 {
						t.Fatalf("%s/%s n=%d non-vacuous baseline failed: reads=%d writes=%d", cache, op.name, n, lastReads, lastWrites)
					}
					return lastReads + lastWrites
				})
			})
		}
	}
}
