package bind

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// A Query reads a view of the namespace system only in the modes of the
// view: a view of the catalog or of totals without a tenant alone, and a
// view of the tenants with a tenant or with CROSS TENANT. Each other mode
// fails with INVALID_REQUEST.
func TestAQueryReadsASystemViewInItsModes(t *testing.T) {
	cat := modeTables(t)
	tn, err := tenant.Parse(typestest.TenantTypeID, "a", "the tenant ID")
	if err != nil {
		t.Fatal(err)
	}
	bindReq := func(sql string, req Request) reasons.Error {
		t.Helper()
		p, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", sql, perr)
		}
		_, err := Bind(p, Catalog{Uses: cat, Reads: cat}, req)
		return reasonOf(err)
	}
	type modes struct{ tenant, none, cross bool }
	for view, want := range map[string]modes{
		"schemas":          {none: true},
		"types":            {none: true},
		"tables":           {none: true},
		"columns":          {none: true},
		"indexes":          {none: true},
		"links":            {none: true},
		"constraints":      {none: true},
		"streams":          {none: true},
		"queues":           {none: true},
		"consumers":        {none: true},
		"schedules":        {none: true},
		"server":           {none: true},
		"table_stats":      {none: true},
		"event_stats":      {none: true},
		"stream_stats":     {none: true},
		"queue_stats":      {none: true},
		"consumer_stats":   {none: true},
		"schedule_stats":   {none: true},
		"table_tenants":    {tenant: true, cross: true},
		"event_tenants":    {tenant: true, cross: true},
		"stream_tenants":   {tenant: true, cross: true},
		"queue_tenants":    {tenant: true, cross: true},
		"consumer_tenants": {tenant: true, cross: true},
		"tenant_fences":    {cross: true},
		"outbox":           {cross: true},
		"jobs":             {tenant: true, none: true, cross: true},
	} {
		sql := "SELECT * FROM system." + view
		for _, c := range []struct {
			sql  string
			req  Request
			read bool
		}{
			{sql, Request{Scope: ScopeOf(tn), Query: true}, want.tenant},
			{sql, Request{Query: true}, want.none},
			{"CROSS TENANT " + sql, Request{Query: true}, want.cross},
			{"SELECT 1 WHERE 1 IN (SELECT 1 FROM system." + view + ")", Request{Query: true}, want.none},
		} {
			wantReason := reasons.Error{}
			if !c.read {
				wantReason = reasons.InvalidRequest
			}
			if got := bindReq(c.sql, c.req); got != wantReason {
				t.Errorf("bind %q with %+v: reason %v, want %v", c.sql, c.req, got, wantReason)
			}
		}
		if want.cross {
			if got := bindReq("CROSS TENANT EXCLUDING FENCED "+sql, Request{Query: true}); got != reasons.InvalidRequest {
				t.Errorf("bind CROSS TENANT EXCLUDING FENCED %s: reason %v, want INVALID_REQUEST", sql, got)
			}
		}
	}
}

// No statement of a transaction reads a view of the namespace system, in a
// subquery, in WITH, or in INSERT ... SELECT, with a tenant or without one:
// each fails with INVALID_REQUEST.
func TestATransactionReadsNoSystemView(t *testing.T) {
	cat := modeTables(t)
	tn, err := tenant.Parse(typestest.TenantTypeID, "a", "the tenant ID")
	if err != nil {
		t.Fatal(err)
	}
	for _, view := range []string{"schemas", "tables", "table_stats", "table_tenants", "consumer_tenants", "queue_tenants", "schedules", "server", "tenant_fences", "outbox", "jobs"} {
		for _, sql := range []string{
			"SELECT * FROM system." + view,
			"SELECT 1 WHERE 1 IN (SELECT 1 FROM system." + view + ")",
			"WITH v AS (SELECT * FROM system." + view + ") SELECT 1 FROM v",
			"INSERT INTO g (k) SELECT 1 FROM system." + view,
			"INSERT INTO ta (k, v) SELECT 1, 2 FROM system." + view,
		} {
			p, perr := syntax.Parse(sql)
			if perr != nil {
				t.Fatalf("parse %q: %v", sql, perr)
			}
			for _, req := range []Request{{}, {Scope: ScopeOf(tn)}, {ReadOnly: true}, {Scope: ScopeOf(tn), ReadOnly: true}} {
				_, err := Bind(p, Catalog{Uses: cat, Reads: cat}, req)
				if got := reasonOf(err); got != reasons.InvalidRequest {
					t.Errorf("bind %q in a transaction with %+v: reason %v, want INVALID_REQUEST", sql, req, got)
				}
			}
		}
	}
}

func TestSystemViewErrorsKeepSystemPrefix(t *testing.T) {
	cat := modeTables(t)
	for _, c := range []struct {
		sql  string
		req  Request
		want string
	}{
		{"SELECT * FROM system.tables", Request{}, "system.tables"},
		{"SELECT * FROM system.tenant_fences", Request{Query: true}, "system.tenant_fences"},
	} {
		p, perr := syntax.Parse(c.sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", c.sql, perr)
		}
		_, err := Bind(p, Catalog{Uses: cat, Reads: cat}, c.req)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("bind %q: err = %v, want message containing %q", c.sql, err, c.want)
		}
	}
}
