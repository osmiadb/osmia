package sysview

import (
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func TestSystemQueriesRendersColumnsAndPreservesOrder(t *testing.T) {
	s := newState()
	s.object(t, catalog.NoNamespace, catalog.PublicName, &catalog.Namespace{ID: catalog.PublicID})
	s.tenantType(t)

	tnA, err := tenant.Parse(typestest.TenantTypeID, "acme", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	tnDropped, err := tenant.Parse(typestest.TenantTypeID+99, "gone", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	tag, err := ids.ParseTag("checkout.read")
	if err != nil {
		t.Fatal(err)
	}
	id1 := uuid.MustParse("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8001")
	id2 := uuid.MustParse("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8002")
	id3 := uuid.MustParse("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8003")
	t1 := time.Unix(100, 0).UTC()
	t2 := time.Unix(200, 0).UTC()

	c := s.context(t, "")
	c.Server.Queries = func() []QueryStat {
		return []QueryStat{
			{
				ID:              id1,
				Kind:            "BATCH_TX",
				RoleNames:       []string{"app", "monitor"},
				TokenIssuerName: opt.Some("idp"),
				Subject:         opt.Some("alice"),
				StartedAt:       t1,
				State:           "RUNNING",
				Statement:       opt.Some("INSERT INTO t (id) VALUES (?)"),
			},
			{
				ID:        id2,
				Kind:      "INTERACTIVE_TX",
				Tenant:    opt.Some(QueryTenant{Key: tnA, TypeName: "public.tk_string"}),
				Tag:       opt.Some(tag),
				RoleNames: []string{"app"},
				StartedAt: t1,
				State:     "IDLE",
				// Unset statement forces statement_truncated = FALSE even if caller set true.
				StatementTruncated: true,
			},
			{
				ID:                 id3,
				Kind:               "QUERY",
				Tenant:             opt.Some(QueryTenant{Key: tnDropped, TypeName: "public.tk_dropped"}),
				RoleNames:          []string{"admin"},
				TokenName:          opt.Some("ops"),
				StartedAt:          t2,
				State:              "RUNNING",
				Statement:          opt.Some("SELECT ?"),
				StatementTruncated: true,
			},
		}
	}

	got := read(t, systemviews.Queries, c)
	want := []string{
		"UUID '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8001' | 'BATCH_TX' | NULL | NULL | NULL | ['app', 'monitor'] | NULL | 'idp' | 'alice' | TIMESTAMP 100000000 µs | 'RUNNING' | 'INSERT INTO t (id) VALUES (?)' | FALSE",
		"UUID '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8002' | 'INTERACTIVE_TX' | 'public.tk_string' | 'acme' | 'checkout.read' | ['app'] | NULL | NULL | NULL | TIMESTAMP 100000000 µs | 'IDLE' | NULL | FALSE",
		"UUID '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8003' | 'QUERY' | 'public.tk_dropped' | 'gone' | NULL | ['admin'] | 'ops' | NULL | NULL | TIMESTAMP 200000000 µs | 'RUNNING' | 'SELECT ?' | TRUE",
	}
	if len(got) != len(want) {
		t.Fatalf("got %d rows:\n%v\nwant %d rows:\n%v", len(got), got, len(want), want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("row %d:\n got %s\nwant %s", i, got[i], want[i])
		}
	}

	// Verify readQueries does not re-sort rows returned by Registry.List.
	c.Server.Queries = func() []QueryStat {
		return []QueryStat{
			{ID: id3, Kind: "QUERY", State: "RUNNING", StartedAt: t2},
			{ID: id1, Kind: "QUERY", State: "RUNNING", StartedAt: t1},
		}
	}
	orderGot := read(t, systemviews.Queries, c)
	if len(orderGot) != 2 || orderGot[0] == orderGot[1] || orderGot[0][:44] != "UUID '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8003' " {
		t.Fatalf("readQueries re-sorted caller order: %v", orderGot)
	}

	stop := errors.New("stop")
	n := 0
	if err := Read(systemviews.Queries, c, func([]types.Value) error { n++; return stop }); !errors.Is(err, stop) || n != 1 {
		t.Errorf("yield error = %v after %d rows, want stop after 1", err, n)
	}

	expired := dberr.New(reasons.SnapshotExpired, "expired")
	c.Acct = statementOf(t, expired)
	c.Server.Queries = func() []QueryStat {
		out := make([]QueryStat, 1100)
		for i := range out {
			out[i] = QueryStat{ID: id1, Kind: "QUERY", State: "RUNNING", StartedAt: t1}
		}
		return out
	}
	if err := Read(systemviews.Queries, c, func([]types.Value) error { return nil }); !errors.Is(err, expired) {
		t.Errorf("expired account read = %v, want SNAPSHOT_EXPIRED", err)
	}
}
